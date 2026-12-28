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

//! Writing filters for the columns whose values are worth one.

use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;

use async_trait::async_trait;
use futures::{StreamExt as _, stream};
use parking_lot::Mutex;
use vortex::array::arrays::VarBinViewArray;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::array::{
    ArrayRef, Canonical, ExecutionCtx, IntoArray as _, VortexSessionExecute as _,
    match_each_integer_ptype,
};
use vortex::dtype::{DType, FieldName, FieldPath};
use vortex::error::{VortexError, VortexResult, vortex_ensure};
use vortex::file::WriteStrategyBuilder;
use vortex::io::session::RuntimeSessionExt as _;
use vortex::layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::layout::layouts::repartition::{RepartitionStrategy, RepartitionWriterOptions};
use vortex::layout::segments::SegmentSinkRef;
use vortex::layout::sequence::{
    SendableSequentialStream, SequenceId, SequencePointer, SequentialArrayStreamExt as _,
    SequentialStreamAdapter, SequentialStreamExt as _,
};
use vortex::layout::{
    BufferedBytesReservation, LayoutParts, LayoutRef, LayoutStrategy, LayoutWriterContext,
    layout_children,
};
use vortex::session::VortexSession;

use crate::filter::{Filter, PlainInteger, hash, is_integer, is_supported};
use crate::layout::{FILTERS, Filtered, SEGMENT_ZONES, Sizes};
use crate::values::{for_each_hash, for_each_value, valid_rows};

/// The rows of one zone: those of a zone of Vortex's own statistics.
pub const ZONE_ROWS: usize = 8_192;

/// One byte for each row of a zone. A filter of a zone of distinct values then holds
/// about 1 in 30 absent ones.
const SIZES: Sizes = Sizes {
    zone_rows: NonZeroU32::new(8_192).expect("not zero"),
    blocks: NonZeroU32::new(256).expect("not zero"),
};
const _: () = assert!(SIZES.zone_rows.get() as usize == ZONE_ROWS);

/// How many zones' filters are computed at a time, ahead of the column's writer.
const CONCURRENT_ZONES: usize = 4;

/// How many zones are held back, at most, to find one with enough values to judge a
/// column by. One that starts with more NULLs than that gets no filters.
const JUDGED_ZONES: usize = 16;

/// The fewest values of a zone a column is judged by.
const ENOUGH_VALUES: usize = 64;

/// The longest values, on average, a filter is written for. Identifiers and hashes
/// are looked up by equality; longer text, such as a log message or a document,
/// is searched.
const MAX_VALUE_BYTES: usize = 128;

/// How many rows a column has for each distinct value, in the zone it is judged by,
/// from which it gets no filter: a dictionary answers a lookup of so few values.
const FEW_VALUES_REPEATS: usize = 8;

/// One value in how many may be out of order in a column that still counts as
/// ordered, whose zones' minimum and maximum already tell them apart.
const OUT_OF_ORDER: usize = 16;

/// `table`, a file's write strategy, with a filter for each zone of the top-level
/// string, binary and integer columns whose first zone with values shows they are worth
/// storing: a full zone, of mostly distinct, short values in no order. Every other
/// column is written as `table` writes it, and so are those named in `except`, the ones `table`
/// has a writer of their own for.
#[must_use]
pub fn with_zone_filters<'a>(
    table: WriteStrategyBuilder,
    except: impl IntoIterator<Item = &'a str>,
) -> Arc<dyn LayoutStrategy> {
    Arc::new(FilteredTable {
        column: filtered_column(table.clone().build()),
        except: except.into_iter().map(FieldName::from).collect(),
        table,
    })
}

/// Writes a file whose columns are known only when its rows arrive.
struct FilteredTable {
    table: WriteStrategyBuilder,
    /// The writer of a column that can have filters.
    column: Arc<dyn LayoutStrategy>,
    except: HashSet<FieldName>,
}

#[async_trait]
impl LayoutStrategy for FilteredTable {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let mut table = self.table.clone();
        if let DType::Struct(fields, _) = stream.dtype() {
            for (name, dtype) in fields.names().iter().zip(fields.fields()) {
                if is_supported(&dtype) && !self.except.contains(name) {
                    table = table.with_field_writer(
                        FieldPath::from_name(name.clone()),
                        Arc::clone(&self.column),
                    );
                }
            }
        }
        table
            .build()
            .write_stream(ctx, segment_sink, stream, eof, session)
            .await
    }
}

/// `column`, a column's writer, with a filter for each zone when they are worth it.
fn filtered_column(column: Arc<dyn LayoutStrategy>) -> Arc<dyn LayoutStrategy> {
    Arc::new(RepartitionStrategy::new(
        FilterWhenWorthIt { column },
        RepartitionWriterOptions {
            block_size_minimum: 0,
            block_len_multiple: ZONE_ROWS,
            block_size_target: None,
            canonicalize: false,
        },
    ))
}

/// Writes a column whose chunks are its zones.
struct FilterWhenWorthIt {
    column: Arc<dyn LayoutStrategy>,
}

#[async_trait]
impl LayoutStrategy for FilterWhenWorthIt {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        mut stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let dtype = stream.dtype().clone();
        let mut judged = Vec::new();
        // The place of the last zone judged, which stands for all of them: a segment is
        // written once no earlier place is held.
        let mut place = None;
        let mut worth_it = None;
        while worth_it.is_none()
            && judged.len() < JUDGED_ZONES
            && let Some(next) = stream.next().await
        {
            let (id, zone) = next?;
            worth_it = if zone.len() == ZONE_ROWS {
                let (zone, session) = (zone.clone(), session.clone());
                session
                    .handle()
                    .spawn_cpu(move || {
                        is_worth_filtering(&zone, &mut session.create_execution_ctx())
                    })
                    .await?
            } else {
                Some(false)
            };
            judged.push((ctx.reserve_buffered_bytes(zone.nbytes()), zone));
            place = Some(id);
        }
        let judged = place.into_iter().flat_map(move |place: SequenceId| {
            let mut places = place.descend();
            std::mem::take(&mut judged)
                .into_iter()
                .map(move |(_, zone)| Ok((places.advance(), zone)))
        });
        let stream =
            SequentialStreamAdapter::new(dtype, stream::iter(judged).chain(stream)).sendable();
        if worth_it == Some(true) {
            write_filtered(&self.column, ctx, segment_sink, stream, eof, session).await
        } else {
            self.column
                .write_stream(ctx, segment_sink, stream, eof, session)
                .await
        }
    }
}

/// Write `stream`, whose chunks are a column's zones, by `column`, and after it the
/// filter of each zone.
async fn write_filtered(
    column: &Arc<dyn LayoutStrategy>,
    ctx: LayoutWriterContext,
    segment_sink: SegmentSinkRef,
    stream: SendableSequentialStream,
    mut eof: SequencePointer,
    session: &VortexSession,
) -> VortexResult<LayoutRef> {
    let dtype = stream.dtype().clone();
    let filters = Arc::new(Mutex::new(Segments::new(ctx.clone())));
    let (computed, compute) = (Arc::clone(&filters), session.clone());
    let mut ended = false;
    let zones = stream
        .map(move |item| {
            let session = compute.clone();
            compute.handle().spawn_cpu(move || {
                let (id, zone) = item?;
                let filter = filter_of(&zone, &mut session.create_execution_ctx())?;
                Ok::<_, VortexError>((id, zone, filter))
            })
        })
        .buffered(CONCURRENT_ZONES)
        .map(move |item| {
            let (id, zone, filter) = item?;
            // A reader finds a row's zone by its number, so only the last may be short.
            vortex_ensure!(
                !ended && zone.len() <= ZONE_ROWS,
                "a zone of {} rows follows a short one or is too long",
                zone.len()
            );
            ended = zone.len() < ZONE_ROWS;
            computed.lock().push(filter);
            Ok((id, zone))
        });
    let data = column
        .write_stream(
            ctx.clone(),
            Arc::clone(&segment_sink),
            SequentialStreamAdapter::new(dtype.clone(), zones).sendable(),
            eof.split_off(),
            session,
        )
        .await?;

    let segments = filters.lock().finish();
    let filters = ChunkedLayoutStrategy::new(FlatLayoutStrategy::default())
        .write_stream(
            ctx,
            segment_sink,
            ArrayStreamAdapter::new(FILTERS, stream::iter(segments.map(Ok)))
                .sequenced(eof.split_off()),
            eof,
            session,
        )
        .await?;
    Ok(LayoutParts::new(
        Filtered,
        dtype,
        data.row_count(),
        Vec::new(),
        layout_children(vec![data, filters]),
        SIZES,
    )
    .into_layout())
}

/// The filters of a column until its data is written, a byte for each row, in the
/// segments they are stored in.
struct Segments {
    ctx: LayoutWriterContext,
    full: Vec<(ArrayRef, BufferedBytesReservation)>,
    last: Vec<Vec<u8>>,
}

impl Segments {
    fn new(ctx: LayoutWriterContext) -> Self {
        Self {
            ctx,
            full: Vec::new(),
            last: Vec::new(),
        }
    }

    fn push(&mut self, filter: Vec<u8>) {
        self.last.push(filter);
        if self.last.len() as u64 == SEGMENT_ZONES {
            self.end_segment();
        }
    }

    fn end_segment(&mut self) {
        let filters = std::mem::take(&mut self.last);
        let bytes: usize = filters.iter().map(Vec::len).sum();
        let segment = VarBinViewArray::from_iter_bin(filters).into_array();
        self.full
            .push((segment, self.ctx.reserve_buffered_bytes(bytes as u64)));
    }

    /// Each segment, counted as buffered until it is taken.
    fn finish(&mut self) -> impl Iterator<Item = ArrayRef> + Send + use<> {
        if !self.last.is_empty() {
            self.end_segment();
        }
        std::mem::take(&mut self.full)
            .into_iter()
            .map(|(segment, _)| segment)
    }
}

/// The stored filter of `zone`: no bytes when it has no values.
fn filter_of(zone: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<u8>> {
    let mut filter = None;
    let values = zone.clone().execute::<Canonical>(ctx)?;
    for_each_hash(&values, ctx, |hash| {
        filter
            .get_or_insert_with(|| Filter::empty(SIZES.blocks))
            .insert_hash(hash);
    })?;
    Ok(filter.map_or_else(Vec::new, |filter| filter.to_bytes()))
}

/// Whether the column `zone` is of gets filters, or `None` when the zone has too few
/// values to tell.
fn is_worth_filtering(zone: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<bool>> {
    let mut seen = Seen::default();
    match zone.clone().execute::<Canonical>(ctx)? {
        Canonical::VarBinView(array) => {
            let mut last: Option<Vec<u8>> = None;
            let mut bytes = 0;
            for_each_value(&array, ctx, |value| {
                bytes += value.len();
                let order = last.as_deref().map(|last| last.cmp(value));
                seen.add(hash(value), order);
                let last = last.get_or_insert_default();
                last.clear();
                last.extend_from_slice(value);
            })?;
            let short = bytes <= seen.values * MAX_VALUE_BYTES;
            Ok(seen.calls_for_filter().map(|calls| calls && short))
        }
        Canonical::Primitive(array) if is_integer(array.ptype()) => {
            let valid = valid_rows(zone, ctx)?;
            match_each_integer_ptype!(array.ptype(), |T| {
                let mut last: Option<T> = None;
                for (row, value) in array.as_slice::<T>().iter().enumerate() {
                    if valid.value(row) {
                        seen.add(PlainInteger::hash(*value), last.map(|last| last.cmp(value)));
                        last = Some(*value);
                    }
                }
            });
            Ok(seen.calls_for_filter())
        }
        _ => Ok(Some(false)),
    }
}

/// What a zone's non-null values are like.
#[derive(Default)]
struct Seen {
    values: usize,
    distinct: HashSet<u64>,
    rises: usize,
    falls: usize,
}

impl Seen {
    /// Count a value by its hash and how the one before it compares with it.
    fn add(&mut self, hash: u64, order: Option<std::cmp::Ordering>) {
        self.values += 1;
        self.distinct.insert(hash);
        match order {
            Some(std::cmp::Ordering::Less) => self.rises += 1,
            Some(std::cmp::Ordering::Greater) => self.falls += 1,
            Some(std::cmp::Ordering::Equal) | None => {}
        }
    }

    fn calls_for_filter(&self) -> Option<bool> {
        (self.values >= ENOUGH_VALUES).then(|| {
            self.distinct.len() * FEW_VALUES_REPEATS > self.values
                && self.rises.min(self.falls) * OUT_OF_ORDER > self.values
        })
    }
}
