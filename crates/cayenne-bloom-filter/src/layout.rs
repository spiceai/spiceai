/*
Copyright 2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! The layout a column with filters is stored as, and its reader.

use std::any::Any;
use std::fmt;
use std::num::NonZeroU32;
use std::ops::{BitAnd as _, Range};
use std::sync::{Arc, OnceLock};

use futures::future::{BoxFuture, Shared};
use futures::{FutureExt as _, TryFutureExt as _};
use vortex::array::arrays::VarBinViewArray;
use vortex::array::{
    ArrayRef, DeserializeMetadata, MaskFuture, SerializeMetadata, VortexSessionExecute as _,
};
use vortex::buffer::BitBufferMut;
use vortex::dtype::{DType, FieldMask, Nullability};
use vortex::error::{SharedVortexResult, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex::expr::{BoundExpression, root};
use vortex::layout::plan::physical::PlanRef;
use vortex::layout::segments::SegmentSource;
use vortex::layout::{
    ArrayFuture, Layout, LayoutChildType, LayoutDeserializeArgs, LayoutId, LayoutReader,
    LayoutReaderContext, LayoutReaderRef, LayoutRef, RowSplits, SplitRange, VTable,
};
use vortex::mask::Mask;
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;

use crate::filter::is_supported;
use crate::lookup::Lookup;

/// The id files hold the filters under, for good (see the crate's *Format*).
pub const LAYOUT_ID: &str = "spice.bloom_filter.sbbf.v1";

/// How many zones' filters one segment holds, and a lookup reads at a time: 256 KiB.
pub(crate) const SEGMENT_ZONES: usize = 32;

/// The filters' type: one binary value for each zone.
pub(crate) const FILTERS: DType = DType::Binary(Nullability::NonNullable);

/// A column's data, and a filter of each of its zones.
#[derive(Clone, Debug)]
pub(crate) struct Filtered;

/// The size of a column's zones and of their filters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sizes {
    pub(crate) zone_rows: NonZeroU32,
    pub(crate) blocks: NonZeroU32,
}

impl SerializeMetadata for Sizes {
    fn serialize(self) -> Vec<u8> {
        [self.zone_rows, self.blocks]
            .iter()
            .flat_map(|size| size.get().to_le_bytes())
            .collect()
    }
}

impl DeserializeMetadata for Sizes {
    type Output = Self;

    fn deserialize(metadata: &[u8]) -> VortexResult<Self> {
        let sizes = match metadata.as_chunks::<4>() {
            ([zone_rows, blocks], []) => NonZeroU32::new(u32::from_le_bytes(*zone_rows))
                .zip(NonZeroU32::new(u32::from_le_bytes(*blocks))),
            _ => None,
        };
        let (zone_rows, blocks) = sizes.ok_or_else(|| {
            vortex_err!("{LAYOUT_ID} metadata is not a zone length and a block count: {metadata:?}")
        })?;
        Ok(Self { zone_rows, blocks })
    }
}

impl VTable for Filtered {
    type LayoutData = Sizes;
    type Metadata = Sizes;

    fn id(&self) -> LayoutId {
        static ID: CachedId = CachedId::new(LAYOUT_ID);
        *ID
    }

    fn metadata(layout: &Layout<Self>) -> Sizes {
        *layout.data()
    }

    fn deserialize(&self, args: &LayoutDeserializeArgs<'_>, sizes: &Sizes) -> VortexResult<Sizes> {
        vortex_ensure!(
            is_supported(args.dtype),
            "a column of {} cannot hold Bloom filters",
            args.dtype
        );
        vortex_ensure!(
            args.children.nchildren() == 2,
            "a column with Bloom filters has 2 children, not {}",
            args.children.nchildren()
        );
        let zones = args.row_count.div_ceil(u64::from(sizes.zone_rows.get()));
        let (rows, filters) = (
            args.children.child_row_count(0),
            args.children.child_row_count(1),
        );
        // A filter of the wrong zone would skip rows that match.
        vortex_ensure!(
            rows == args.row_count && filters == zones,
            "a column of {} rows has {rows} rows of data and {filters} Bloom filters, not {zones}",
            args.row_count
        );
        Ok(*sizes)
    }

    fn child_dtype(layout: &Layout<Self>, slot: usize) -> VortexResult<DType> {
        match slot {
            0 => Ok(layout.dtype().clone()),
            1 => Ok(FILTERS),
            _ => vortex_bail!("a column with Bloom filters has no child {slot}"),
        }
    }

    fn child_type(_: &Layout<Self>, slot: usize) -> LayoutChildType {
        if slot == 0 {
            LayoutChildType::Transparent("data".into())
        } else {
            LayoutChildType::Auxiliary("filters".into())
        }
    }

    fn new_reader(
        layout: &Layout<Self>,
        name: Arc<str>,
        segments: Arc<dyn SegmentSource>,
        session: &VortexSession,
        ctx: &LayoutReaderContext,
    ) -> VortexResult<LayoutReaderRef> {
        let filters_name = format!("{name}.filters").into();
        let zones = usize::try_from(layout.children().child_row_count(1))?;
        Ok(Arc::new(FilteredReader {
            data: child(layout, 0)?.new_reader(name, Arc::clone(&segments), session, ctx)?,
            filters: Filters {
                reader: child(layout, 1)?.new_reader(filters_name, segments, session, ctx)?,
                loaded: (0..zones.div_ceil(SEGMENT_ZONES))
                    .map(|_| OnceLock::new())
                    .collect(),
                zones,
                sizes: *layout.data(),
                session: session.clone(),
            }
            .into(),
        }))
    }

    fn new_plan(layout: &Layout<Self>) -> VortexResult<PlanRef> {
        child(layout, 0)?.new_plan()
    }
}

fn child(layout: &Layout<Filtered>, slot: usize) -> VortexResult<LayoutRef> {
    layout
        .slot(slot)?
        .ok_or_else(|| vortex_err!("a column with Bloom filters has no child {slot}"))
}

type Loaded = Shared<BoxFuture<'static, SharedVortexResult<VarBinViewArray>>>;

/// The filters of a column, loaded [`SEGMENT_ZONES`] at a time when a lookup first
/// needs one of them.
struct Filters {
    reader: LayoutReaderRef,
    loaded: Box<[OnceLock<Loaded>]>,
    zones: usize,
    sizes: Sizes,
    session: VortexSession,
}

impl Filters {
    /// The filters `segment * SEGMENT_ZONES..`, up to [`SEGMENT_ZONES`] of them.
    fn load(&self, segment: usize) -> VortexResult<Loaded> {
        let slot = &self.loaded[segment];
        if let Some(loaded) = slot.get() {
            return Ok(loaded.clone());
        }
        let first = segment * SEGMENT_ZONES;
        let zones = first..self.zones.min(first + SEGMENT_ZONES);
        let read = self.reader.projection_evaluation(
            &(zones.start as u64..zones.end as u64),
            &root().bind(self.reader.dtype())?,
            MaskFuture::new_true(zones.len()),
        )?;
        let session = self.session.clone();
        let loaded = async move {
            read.await?
                .execute::<VarBinViewArray>(&mut session.create_execution_ctx())
        }
        .map_err(Arc::new)
        .boxed()
        .shared();
        Ok(slot.get_or_init(|| loaded).clone())
    }

    /// `mask`, over the rows `rows` of the column, without the zones that hold no row
    /// `lookup` is true of. The filters of a zone `mask` has no row of are not read.
    async fn exclude(&self, lookup: &Lookup, rows: Range<u64>, mask: Mask) -> VortexResult<Mask> {
        let zone_rows = u64::from(self.sizes.zone_rows.get());
        let mut left = BitBufferMut::with_capacity(mask.len());
        let mut start = rows.start;
        while start < rows.end {
            let zone = start / zone_rows;
            let end = rows.end.min((zone + 1) * zone_rows);
            let in_mask = usize::try_from(start - rows.start)?..usize::try_from(end - rows.start)?;
            let mut keep = !mask.slice(in_mask.clone()).all_false();
            if keep {
                let zone = usize::try_from(zone)?;
                let filters = self.load(zone / SEGMENT_ZONES)?.await?;
                let filter = filters.bytes_at(zone % SEGMENT_ZONES);
                keep = lookup.may_match(&filter, self.sizes.blocks)?;
            }
            left.append_n(keep, in_mask.len());
            start = end;
        }
        Ok(mask.bitand(&Mask::from(left.freeze())))
    }
}

struct FilteredReader {
    data: LayoutReaderRef,
    filters: Arc<Filters>,
}

impl fmt::Debug for FilteredReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilteredReader")
            .field("name", self.data.name())
            .finish_non_exhaustive()
    }
}

impl LayoutReader for FilteredReader {
    fn name(&self) -> &Arc<str> {
        self.data.name()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn dtype(&self) -> &DType {
        self.data.dtype()
    }

    fn row_count(&self) -> u64 {
        self.data.row_count()
    }

    fn register_splits(
        &self,
        field_mask: &[FieldMask],
        split_range: &SplitRange,
        splits: &mut RowSplits,
    ) -> VortexResult<()> {
        self.data.register_splits(field_mask, split_range, splits)
    }

    fn pruning_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: Mask,
    ) -> VortexResult<MaskFuture> {
        let data = self
            .data
            .pruning_evaluation(row_range, expr, mask.clone())?;
        let Some(lookup) = Lookup::of(expr)? else {
            return Ok(data);
        };
        let (filters, rows) = (Arc::clone(&self.filters), row_range.clone());
        Ok(MaskFuture::new(mask.len(), async move {
            let mask = mask.bitand(&data.await?);
            if mask.all_false() {
                return Ok(mask);
            }
            filters.exclude(&lookup, rows, mask).await
        }))
    }

    fn filter_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<MaskFuture> {
        self.data.filter_evaluation(row_range, expr, mask)
    }

    fn projection_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<ArrayFuture> {
        self.data.projection_evaluation(row_range, expr, mask)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_are_read_back_and_zeros_and_other_lengths_are_errors() {
        let sizes = Sizes {
            zone_rows: NonZeroU32::new(8_192).expect("not zero"),
            blocks: NonZeroU32::new(256).expect("not zero"),
        };
        let stored = sizes.serialize();
        assert_eq!(stored, [0, 0x20, 0, 0, 0, 1, 0, 0]);
        assert_eq!(Sizes::deserialize(&stored).expect("sizes"), sizes);
        for other in [&stored[..7], &[&stored[..], &[0]].concat(), &[], &[0; 8]] {
            assert!(Sizes::deserialize(other).is_err(), "{other:?}");
        }
    }
}
