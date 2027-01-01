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

//! Finding a file's filters from its footer, and skipping zones by them.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::ops::{BitAnd as _, Range};
use std::sync::Arc;

use futures::future::try_join_all;
use parking_lot::Mutex;
use vortex::array::{ArrayRef, MaskFuture};
use vortex::buffer::{BitBufferMut, ByteBuffer};
use vortex::dtype::{DType, FieldMask, FieldName};
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::expr::BoundExpression;
use vortex::file::{Footer, VortexFile};
use vortex::layout::scan::scan_builder::ScanBuilder;
use vortex::layout::segments::{SegmentId, SegmentSource};
use vortex::layout::{ArrayFuture, LayoutReader, LayoutReaderRef, RowSplits, SplitRange};
use vortex::mask::Mask;
use vortex::scalar_fn::builtin::get_item::GetItem;

use crate::lookup::Lookup;
use crate::{FILTER_BYTES, METADATA_KEY, SEGMENT_ZONES, ZONE_ROWS};

/// The most lookups of a file whose answers are kept at a time. A scan has a few.
const KEPT_LOOKUPS: usize = 64;

/// The reader of `file`, which skips the zones its filters exclude, if it has any.
///
/// # Errors
///
/// When the file's layout cannot be read, or its footer does not describe its filters.
pub fn layout_reader(file: &VortexFile) -> VortexResult<LayoutReaderRef> {
    let rows = file.layout_reader()?;
    let Some(stored) = Stored::of(file.footer())? else {
        return Ok(rows);
    };
    Ok(Arc::new(FilteredReader {
        rows,
        filters: Arc::new(Filters {
            stored,
            segments: file.segment_source(),
            answers: Mutex::default(),
        }),
    }))
}

/// A scan of `file` that skips the zones its filters exclude, if it has any.
///
/// # Errors
///
/// As [`layout_reader`].
pub fn scan(file: &VortexFile) -> VortexResult<ScanBuilder<ArrayRef>> {
    Ok(ScanBuilder::new(
        file.session().clone(),
        layout_reader(file)?,
    ))
}

/// The columns the file `footer` is of has filters for, in its order.
///
/// # Errors
///
/// When the footer does not describe the filters it says the file has.
pub fn filtered_columns(footer: &Footer) -> VortexResult<Vec<FieldName>> {
    let Some(stored) = Stored::of(footer)? else {
        return Ok(Vec::new());
    };
    let names = field_names(footer.dtype()).into_iter().flatten();
    Ok(names
        .zip(stored.first_segments)
        .filter_map(|(name, segment)| segment.map(|_| name.clone()))
        .collect())
}

fn field_names(dtype: &DType) -> Option<impl Iterator<Item = &FieldName>> {
    match dtype {
        DType::Struct(fields, _) => Some(fields.names().iter()),
        _ => None,
    }
}

/// Where a file's filters are.
struct Stored {
    /// For each top-level column, the first of its segments of filters, if it has any.
    first_segments: Vec<Option<u32>>,
    row_count: u64,
}

impl Stored {
    /// Those of the file `footer` is of, or `None` when it has no filters.
    fn of(footer: &Footer) -> VortexResult<Option<Self>> {
        if footer.metadata_segment(METADATA_KEY).is_none() {
            return Ok(None);
        }
        let row_count = footer.row_count();
        let malformed = || {
            vortex_err!("the footer of a file of {row_count} rows does not describe its filters")
        };
        let (end, segments) = footer.segment_map().split_last().ok_or_else(malformed)?;
        if end.length == 0 {
            return Ok(None);
        }
        let columns = field_names(footer.dtype()).ok_or_else(malformed)?.count();
        let for_each = usize::try_from(row_count.div_ceil(ZONE_ROWS as u64 * SEGMENT_ZONES))?;
        let first = columns
            .checked_mul(for_each)
            .and_then(|filters| segments.len().checked_sub(filters))
            .ok_or_else(malformed)?;
        let mut stored = Self {
            first_segments: Vec::with_capacity(columns),
            row_count,
        };
        for column in 0..columns {
            let first = first + column * for_each;
            let of_column = &segments[first..first + for_each];
            let has_filters = of_column.iter().any(|segment| segment.length > 0);
            // A filter of the wrong zone would skip rows that match.
            for (number, segment) in (0..).zip(of_column) {
                let expected = if has_filters {
                    stored.segment_bytes(number)
                } else {
                    0
                };
                vortex_ensure!(u64::from(segment.length) == expected, "{}", malformed());
            }
            let first = has_filters.then(|| u32::try_from(first)).transpose()?;
            stored.first_segments.push(first);
        }
        Ok(Some(stored))
    }

    /// The bytes of a column's segment `number` of filters.
    fn segment_bytes(&self, number: u64) -> u64 {
        let zones = self.row_count.div_ceil(ZONE_ROWS as u64) - number * SEGMENT_ZONES;
        zones.min(SEGMENT_ZONES) * FILTER_BYTES as u64
    }
}

struct Filters {
    stored: Stored,
    segments: Arc<dyn SegmentSource>,
    /// For each lookup, by the number of its segments of filters, which of the zones
    /// may match: the first is the lowest bit.
    answers: Mutex<HashMap<Lookup, HashMap<u64, u32>>>,
}

impl Filters {
    /// What `expr`, over the file's rows, needs of a zone, or `None` when the filters
    /// cannot tell.
    fn lookup(&self, expr: &BoundExpression) -> VortexResult<Option<Lookup>> {
        Lookup::of(expr, &|column| {
            let name = column.as_opt::<GetItem>()?;
            let DType::Struct(fields, _) = column.child(0).dtype() else {
                return None;
            };
            if !column.child(0).is_root() {
                return None;
            }
            *self.stored.first_segments.get(fields.find(name)?)?
        })
    }

    /// Which zones of the segments numbered `number` may hold a row `lookup` is true
    /// of, the first in the lowest bit.
    async fn answer(&self, lookup: &Lookup, number: u64) -> VortexResult<u32> {
        let known = |answers: &HashMap<Lookup, HashMap<u64, u32>>| {
            answers.get(lookup)?.get(&number).copied()
        };
        if let Some(zones) = known(&self.answers.lock()) {
            return Ok(zones);
        }
        let columns = lookup.columns();
        let filters: HashMap<u32, ByteBuffer> = columns
            .iter()
            .copied()
            .zip(try_join_all(columns.iter().map(|&column| self.load(column, number))).await?)
            .collect();
        let zones = usize::try_from(self.stored.segment_bytes(number))? / FILTER_BYTES;
        let mut answer = 0;
        for zone in 0..zones {
            let bytes = zone * FILTER_BYTES..(zone + 1) * FILTER_BYTES;
            if lookup.may_match(&|column| &filters[&column][bytes.clone()])? {
                answer |= 1 << zone;
            }
        }
        let mut answers = self.answers.lock();
        if answers.len() == KEPT_LOOKUPS && !answers.contains_key(lookup) {
            answers.clear();
        }
        answers
            .entry(lookup.clone())
            .or_default()
            .insert(number, answer);
        Ok(answer)
    }

    /// Segment `number` of the filters of the column whose first is `column`.
    async fn load(&self, column: u32, number: u64) -> VortexResult<ByteBuffer> {
        let id = SegmentId::from(column + u32::try_from(number)?);
        let bytes = self.segments.request(id).await?.try_into_host()?.await?;
        let expected = self.stored.segment_bytes(number);
        vortex_ensure!(
            bytes.len() as u64 == expected,
            "a segment of Bloom filters has {} bytes, not {expected}",
            bytes.len()
        );
        Ok(bytes)
    }

    /// `mask`, over the rows `rows` of the file, without the zones that hold no row
    /// `lookup` is true of. The filters of a zone `mask` has no row of are not read.
    async fn exclude(&self, lookup: &Lookup, rows: Range<u64>, mask: Mask) -> VortexResult<Mask> {
        let zone_rows = ZONE_ROWS as u64;
        let mut left = BitBufferMut::with_capacity(mask.len());
        let mut answered = None;
        let mut start = rows.start;
        while start < rows.end {
            let zone = start / zone_rows;
            let end = rows.end.min((zone + 1) * zone_rows);
            let in_mask = usize::try_from(start - rows.start)?..usize::try_from(end - rows.start)?;
            let mut keep = !mask.slice(in_mask.clone()).all_false();
            if keep {
                let number = zone / SEGMENT_ZONES;
                let zones = match answered {
                    Some((of, zones)) if of == number => zones,
                    _ => self.answer(lookup, number).await?,
                };
                answered = Some((number, zones));
                keep = zones & (1 << (zone % SEGMENT_ZONES)) != 0;
            }
            left.append_n(keep, in_mask.len());
            start = end;
        }
        Ok(mask.bitand(&Mask::from(left.freeze())))
    }
}

struct FilteredReader {
    rows: LayoutReaderRef,
    filters: Arc<Filters>,
}

impl FilteredReader {
    /// `pruned`, what `rows` leaves of `mask` for `expr`, without the zones the filters
    /// exclude.
    fn exclude(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: Mask,
        pruned: MaskFuture,
    ) -> VortexResult<MaskFuture> {
        let Some(lookup) = self.filters.lookup(expr)? else {
            return Ok(pruned);
        };
        let (filters, row_range) = (Arc::clone(&self.filters), row_range.clone());
        Ok(MaskFuture::new(mask.len(), async move {
            let mask = mask.bitand(&pruned.await?);
            if mask.all_false() {
                return Ok(mask);
            }
            filters.exclude(&lookup, row_range, mask).await
        }))
    }
}

impl fmt::Debug for FilteredReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilteredReader")
            .field("name", self.rows.name())
            .finish_non_exhaustive()
    }
}

#[deny(clippy::missing_trait_methods)]
impl LayoutReader for FilteredReader {
    fn name(&self) -> &Arc<str> {
        self.rows.name()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn dtype(&self) -> &DType {
        self.rows.dtype()
    }

    fn row_count(&self) -> u64 {
        self.rows.row_count()
    }

    fn register_splits(
        &self,
        field_mask: &[FieldMask],
        split_range: &SplitRange,
        splits: &mut RowSplits,
    ) -> VortexResult<()> {
        self.rows.register_splits(field_mask, split_range, splits)
    }

    fn pruning_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: Mask,
    ) -> VortexResult<MaskFuture> {
        let pruned = self
            .rows
            .pruning_evaluation(row_range, expr, mask.clone())?;
        self.exclude(row_range, expr, mask, pruned)
    }

    fn can_prune_file(&self, expr: &BoundExpression) -> VortexResult<bool> {
        self.rows.can_prune_file(expr)
    }

    fn split_pruning_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: Mask,
    ) -> VortexResult<MaskFuture> {
        let pruned = self
            .rows
            .split_pruning_evaluation(row_range, expr, mask.clone())?;
        self.exclude(row_range, expr, mask, pruned)
    }

    fn split_pruning_is_statistics(&self, expr: &BoundExpression) -> VortexResult<bool> {
        self.rows.split_pruning_is_statistics(expr)
    }

    fn filter_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<MaskFuture> {
        self.rows.filter_evaluation(row_range, expr, mask)
    }

    fn projection_evaluation(
        &self,
        row_range: &Range<u64>,
        expr: &BoundExpression,
        mask: MaskFuture,
    ) -> VortexResult<ArrayFuture> {
        self.rows.projection_evaluation(row_range, expr, mask)
    }
}
