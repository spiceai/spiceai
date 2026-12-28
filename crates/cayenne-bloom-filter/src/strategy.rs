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

use std::collections::{HashMap, HashSet};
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

use crate::filter::{Filter, PlainInteger, hash, is_integer, is_supported, may_hold_any};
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
/// are looked up by equality, up to a SHA-256 in hexadecimal; longer text, such as a
/// log message, is searched.
const MAX_VALUE_BYTES: usize = 64;

/// How many rows a column has for each distinct value, in the zone it is judged by,
/// from which it gets no filter: it then has no more values than a filter has blocks,
/// and is stored in less than its filters would be.
const FEW_VALUES_REPEATS: usize = 32;

/// How many values of the zone a column is judged by, at most, are looked for in the
/// others.
const SAMPLED_VALUES: usize = 256;

/// One change of value in how many may go against the others in a column that still
/// counts as ordered, whose zones' minimum and maximum already tell them apart.
const OUT_OF_ORDER: usize = 16;

/// `table`, a file's write strategy, with a filter for each zone of the top-level
/// string, binary and integer columns they are worth storing for: the first zone with
/// values is full, its values are short and in no order, and most other zones do not
/// hold them. Every other column is written as `table` writes it.
///
/// `own` names the columns `table` has a writer of their own for: with that writer, for
/// one that can have filters, or `None`, for one that cannot.
#[must_use]
pub fn with_zone_filters<'a>(
    table: WriteStrategyBuilder,
    own: impl IntoIterator<Item = (&'a str, Option<Arc<dyn LayoutStrategy>>)>,
) -> Arc<dyn LayoutStrategy> {
    Arc::new(FilteredTable {
        column: filtered_column(table.clone().build()),
        own: own
            .into_iter()
            .map(|(name, writer)| (FieldName::from(name), writer.map(filtered_column)))
            .collect(),
        table,
    })
}

/// Writes a file whose columns are known only when its rows arrive.
struct FilteredTable {
    table: WriteStrategyBuilder,
    /// The writer of a column that can have filters and is not in `own`.
    column: Arc<dyn LayoutStrategy>,
    /// Those of the columns `table` has a writer of their own for, if they can have
    /// filters.
    own: HashMap<FieldName, Option<Arc<dyn LayoutStrategy>>>,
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
                let writer = match self.own.get(name) {
                    Some(own) => own.as_ref(),
                    None => Some(&self.column),
                };
                if let Some(writer) = writer.filter(|_| is_supported(&dtype)) {
                    table = table
                        .with_field_writer(FieldPath::from_name(name.clone()), Arc::clone(writer));
                }
            }
        }
        table
            .build()
            .write_stream(ctx, segment_sink, stream, eof, session)
            .await
    }
}

/// `column`, a column's writer, with a filter for each zone when they are worth storing.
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
        let mut shows = Shows::TooLittle;
        while matches!(shows, Shows::TooLittle)
            && judged.len() < JUDGED_ZONES
            && let Some(next) = stream.next().await
        {
            let (id, zone) = next?;
            shows = if zone.len() == ZONE_ROWS {
                let (zone, session) = (zone.clone(), session.clone());
                session
                    .handle()
                    .spawn_cpu(move || shown_by(&zone, &mut session.create_execution_ctx()))
                    .await?
            } else {
                Shows::NoUse
            };
            judged.push((ctx.reserve_buffered_bytes(zone.nbytes()), zone));
            place = Some(id);
        }
        let by_zone = judged.len().saturating_sub(1);
        let judged = place.into_iter().flat_map(move |place: SequenceId| {
            let mut places = place.descend();
            std::mem::take(&mut judged)
                .into_iter()
                .map(move |(_, zone)| Ok((places.advance(), zone)))
        });
        let stream =
            SequentialStreamAdapter::new(dtype, stream::iter(judged).chain(stream)).sendable();
        if let Shows::Candidate(candidate) = shows {
            let filters = Segments::new(ctx.clone(), by_zone, candidate);
            write_filtered(
                &self.column,
                filters,
                ctx,
                segment_sink,
                stream,
                eof,
                session,
            )
            .await
        } else {
            self.column
                .write_stream(ctx, segment_sink, stream, eof, session)
                .await
        }
    }
}

/// Write `stream`, whose chunks are a column's zones, by `column`, and after it the
/// filter of each zone, if they turn out to be worth storing.
async fn write_filtered(
    column: &Arc<dyn LayoutStrategy>,
    filters: Segments,
    ctx: LayoutWriterContext,
    segment_sink: SegmentSinkRef,
    stream: SendableSequentialStream,
    mut eof: SequencePointer,
    session: &VortexSession,
) -> VortexResult<LayoutRef> {
    let dtype = stream.dtype().clone();
    let filters = Arc::new(Mutex::new(filters));
    let (computed, compute) = (Arc::clone(&filters), session.clone());
    let wanted = Arc::clone(&filters);
    let mut ended = false;
    let zones = stream
        .map(move |item| {
            let (session, filters) = (compute.clone(), Arc::clone(&wanted));
            compute.handle().spawn_cpu(move || {
                let (id, zone) = item?;
                let filter = if filters.lock().dropped {
                    Vec::new()
                } else {
                    filter_of(&zone, &mut session.create_execution_ctx())?
                };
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
            computed.lock().push(filter)?;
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

    let Some(segments) = filters.lock().finish()? else {
        return Ok(data);
    };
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
    /// The number of the zone the column was judged by, and what it showed, until the
    /// first segment ends and decides.
    candidate: Option<(usize, Candidate)>,
    /// Whether the filters turned out not to be worth storing.
    dropped: bool,
    full: Vec<(ArrayRef, BufferedBytesReservation)>,
    last: Vec<Vec<u8>>,
}

impl Segments {
    fn new(ctx: LayoutWriterContext, by_zone: usize, candidate: Candidate) -> Self {
        Self {
            ctx,
            candidate: Some((by_zone, candidate)),
            dropped: false,
            full: Vec::new(),
            last: Vec::new(),
        }
    }

    fn push(&mut self, filter: Vec<u8>) -> VortexResult<()> {
        if self.dropped {
            return Ok(());
        }
        self.last.push(filter);
        if self.last.len() as u64 == SEGMENT_ZONES {
            self.end_segment()?;
        }
        Ok(())
    }

    fn end_segment(&mut self) -> VortexResult<()> {
        let filters = std::mem::take(&mut self.last);
        if let Some((by_zone, candidate)) = self.candidate.take()
            && !candidate.is_worth_filtering(by_zone, &filters)?
        {
            self.dropped = true;
            return Ok(());
        }
        let bytes: usize = filters.iter().map(Vec::len).sum();
        let segment = VarBinViewArray::from_iter_bin(filters).into_array();
        self.full
            .push((segment, self.ctx.reserve_buffered_bytes(bytes as u64)));
        Ok(())
    }

    /// Each segment, counted as buffered until it is taken, or `None` when the filters
    /// are not worth storing.
    fn finish(&mut self) -> VortexResult<Option<impl Iterator<Item = ArrayRef> + Send + use<>>> {
        if !self.last.is_empty() {
            self.end_segment()?;
        }
        Ok((!self.dropped).then(|| {
            std::mem::take(&mut self.full)
                .into_iter()
                .map(|(segment, _)| segment)
        }))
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

/// What a zone shows of its column.
enum Shows {
    /// The zone has too few values to tell.
    TooLittle,
    /// The column gets no filters.
    NoUse,
    /// The column gets filters if other zones hold other values.
    Candidate(Candidate),
}

fn shown_by(zone: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Shows> {
    let mut seen = Seen::default();
    match zone.clone().execute::<Canonical>(ctx)? {
        Canonical::VarBinView(array) => {
            let is_text = matches!(array.dtype(), DType::Utf8(_));
            let mut last: Option<Vec<u8>> = None;
            let (mut bytes, mut documents) = (0, 0);
            for_each_value(&array, ctx, |value| {
                bytes += value.len();
                documents += usize::from(is_text && starts_json(value));
                let order = last.as_deref().map(|last| last.cmp(value));
                seen.add(hash(value), order);
                let last = last.get_or_insert_default();
                last.clear();
                last.extend_from_slice(value);
            })?;
            let values = seen.hashes.len();
            let looked_up = bytes <= values * MAX_VALUE_BYTES && documents * 2 <= values;
            Ok(match seen.shows() {
                Shows::Candidate(_) if !looked_up => Shows::NoUse,
                shows => shows,
            })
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
            Ok(seen.shows())
        }
        _ => Ok(Shows::NoUse),
    }
}

/// Whether `value` starts as a JSON object or an array of strings, objects or arrays
/// does, which an identifier in braces or brackets does not.
fn starts_json(value: &[u8]) -> bool {
    let next = |rest: &[u8]| rest.trim_ascii_start().first().copied();
    match value {
        [b'{', rest @ ..] => matches!(next(rest), Some(b'"' | b'}')),
        [b'[', rest @ ..] => matches!(next(rest), Some(b'"' | b'{' | b'[' | b']')),
        _ => false,
    }
}

/// What a zone shows of a column that may get filters.
struct Candidate {
    /// The hashes of some of its distinct values.
    sample: Vec<u64>,
    /// Whether most values of its second half are not in its first.
    turns_over: bool,
}

impl Candidate {
    /// Whether most of the zones `filters` are of, other than the one this is of, do
    /// not hold its values: a lookup then skips them. A lone zone decides by its halves.
    fn is_worth_filtering(&self, by_zone: usize, filters: &[Vec<u8>]) -> VortexResult<bool> {
        let (mut looked_for, mut held) = (0, 0);
        for (zone, filter) in filters.iter().enumerate() {
            if zone == by_zone || filter.is_empty() {
                continue;
            }
            for &value in &self.sample {
                looked_for += 1;
                held += usize::from(may_hold_any(filter, SIZES.blocks, &[value])?);
            }
        }
        Ok(if looked_for == 0 {
            self.turns_over
        } else {
            held * 2 < looked_for
        })
    }
}

/// What a zone's non-null values are like.
#[derive(Default)]
struct Seen {
    /// The hash of each, in order.
    hashes: Vec<u64>,
    rises: usize,
    falls: usize,
}

impl Seen {
    /// Count a value by its hash and how the one before it compares with it.
    fn add(&mut self, hash: u64, order: Option<std::cmp::Ordering>) {
        self.hashes.push(hash);
        match order {
            Some(std::cmp::Ordering::Less) => self.rises += 1,
            Some(std::cmp::Ordering::Greater) => self.falls += 1,
            Some(std::cmp::Ordering::Equal) | None => {}
        }
    }

    fn shows(&self) -> Shows {
        let values = self.hashes.len();
        if values < ENOUGH_VALUES {
            return Shows::TooLittle;
        }
        let ordered = self.rises.min(self.falls) * OUT_OF_ORDER <= self.rises + self.falls;
        if ordered {
            return Shows::NoUse;
        }
        let (first, second) = self.hashes.split_at(values / 2);
        let first: HashSet<u64> = first.iter().copied().collect();
        let second: HashSet<u64> = second.iter().copied().collect();
        let new = second.difference(&first).count();
        // Each value once: the one that stands for "none" may be in most rows.
        let mut distinct: Vec<u64> = first.union(&second).copied().collect();
        if distinct.len() * FEW_VALUES_REPEATS <= values {
            return Shows::NoUse;
        }
        distinct.sort_unstable();
        let step = distinct.len().div_ceil(SAMPLED_VALUES);
        Shows::Candidate(Candidate {
            sample: distinct.into_iter().step_by(step).collect(),
            turns_over: new * 4 >= second.len() * 3,
        })
    }
}
