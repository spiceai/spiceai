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

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures::{StreamExt as _, stream};
use parking_lot::Mutex;
use vortex::array::{
    ArrayRef, Canonical, ExecutionCtx, VortexSessionExecute as _, match_each_integer_ptype,
};
use vortex::buffer::ByteBuffer;
use vortex::dtype::{DType, FieldName, FieldPath};
use vortex::error::{VortexError, VortexResult, vortex_ensure};
use vortex::file::{VortexWriteOptions, WriteStrategyBuilder};
use vortex::io::BackpressureReservation;
use vortex::io::session::RuntimeSessionExt as _;
use vortex::layout::layouts::repartition::{RepartitionStrategy, RepartitionWriterOptions};
use vortex::layout::segments::SegmentSinkRef;
use vortex::layout::sequence::{
    SendableSequentialStream, SequenceId, SequencePointer, SequentialChunk,
    SequentialStreamAdapter, SequentialStreamExt as _,
};
use vortex::layout::{LayoutRef, LayoutStrategy, LayoutWriterContext};
use vortex::session::VortexSession;

use crate::filter::{Filter, is_integer, is_supported};
use crate::values::{for_each_hash, for_each_value, valid_rows};
use crate::{FILTER_BYTES, METADATA_KEY, SEGMENT_ZONES, ZONE_ROWS};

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

/// How many rows a column of strings has for each distinct value, in the zone it is
/// judged by, from which it gets no filter: it then has no more values than a filter has
/// blocks, and is stored in less than its filters would be.
const FEW_VALUES_REPEATS: usize = 32;

/// How many bytes the distinct integers of a zone take for each of its rows, at least,
/// in a column that gets filters. Integers are read about as fast as filters are, so a
/// column stored in little more than its filters gains little by them.
const INTEGER_BYTES: usize = 3;

/// How many leading bytes the integers of a zone have, at least, in a column that gets
/// filters. Hashes have many. Times, counters and numbered ids have a few: they are
/// looked up by range or stored in few bits.
const LEADING_BYTES: usize = 16;

/// How many values of the zone a column is judged by, at most, are looked for in the
/// others.
const SAMPLED_VALUES: usize = 256;

/// One change of value in how many may go against the others in a column that still
/// counts as ordered, whose zones' minimum and maximum already tell them apart.
const OUT_OF_ORDER: usize = 16;

/// `table`, a file's write strategy, with a filter for each zone of the top-level
/// string, binary and integer columns they are worth storing for: the first zone with
/// values is full, its values are short and in no order, and most other zones do not
/// hold them. Integers also have to be like hashes: spread over their type's range
/// (`LEADING_BYTES`), and seldom repeated (`INTEGER_BYTES`). Every column is stored
/// as `table` stores it.
///
/// `own` names the columns `table` has a writer of their own for: with that writer, for
/// one that can have filters, or `None`, for one that cannot.
#[must_use]
pub fn with_zone_filters<'a>(
    table: WriteStrategyBuilder,
    own: impl IntoIterator<Item = (&'a str, Option<Arc<dyn LayoutStrategy>>)>,
) -> FilteredTable {
    FilteredTable(Arc::new(TableWriter {
        column: table.clone().build(),
        own: own
            .into_iter()
            .map(|(name, writer)| (FieldName::from(name), writer))
            .collect(),
        table,
    }))
}

/// How to write a file with filters.
#[derive(Clone)]
pub struct FilteredTable(Arc<TableWriter>);

impl FilteredTable {
    /// `options`, writing a file this way. A reader finds the filters by what this adds
    /// to the file's metadata.
    #[must_use]
    pub fn configure(&self, options: VortexWriteOptions) -> VortexWriteOptions {
        // For a person reading the file: readers decide on the key alone.
        let described = format!("{FILTER_BYTES} bytes for each {ZONE_ROWS} rows");
        options
            .with_strategy(Arc::clone(&self.0) as Arc<dyn LayoutStrategy>)
            .with_metadata_segment(METADATA_KEY, ByteBuffer::from(described.into_bytes()))
    }
}

/// A segment of filters, counted as buffered until it is written.
type Segment = (ByteBuffer, BackpressureReservation);

/// The filters of a file's columns, by the columns' numbers.
type FileFilters = Arc<Mutex<HashMap<usize, Vec<Segment>>>>;

/// Writes a file whose columns are known only when its rows arrive.
struct TableWriter {
    table: WriteStrategyBuilder,
    /// The writer of a column that is not in `own`.
    column: Arc<dyn LayoutStrategy>,
    /// Those of the columns `table` has a writer of their own for, if they can have
    /// filters.
    own: HashMap<FieldName, Option<Arc<dyn LayoutStrategy>>>,
}

#[async_trait]
impl LayoutStrategy for TableWriter {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        mut eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let mut table = self.table.clone();
        let filters = FileFilters::default();
        let mut columns = 0;
        if let DType::Struct(fields, _) = stream.dtype() {
            columns = fields.nfields();
            for (number, (name, dtype)) in fields.names().iter().zip(fields.fields()).enumerate() {
                let writer = match self.own.get(name) {
                    Some(own) => own.as_ref(),
                    None => Some(&self.column),
                };
                if let Some(writer) = writer.filter(|_| is_supported(&dtype)) {
                    let writer = filtered_column(Arc::clone(writer), number, Arc::clone(&filters));
                    table = table.with_field_writer(FieldPath::from_name(name.clone()), writer);
                }
            }
        }
        let rows = table
            .build()
            .write_stream(
                ctx,
                Arc::clone(&segment_sink),
                stream,
                eof.split_off(),
                session,
            )
            .await?;
        let filters = std::mem::take(&mut *filters.lock());
        write_filters(filters, columns, rows.row_count(), &segment_sink, eof).await?;
        Ok(rows)
    }
}

/// Write the filters of a file of `columns` columns and `row_count` rows after its rows
/// (see the crate's *Format*).
async fn write_filters(
    mut filters: HashMap<usize, Vec<Segment>>,
    columns: usize,
    row_count: u64,
    segment_sink: &SegmentSinkRef,
    mut eof: SequencePointer,
) -> VortexResult<()> {
    if filters.is_empty() {
        segment_sink.write(eof.advance(), Vec::new()).await?;
        return Ok(());
    }
    let for_each = usize::try_from(row_count.div_ceil(ZONE_ROWS as u64 * SEGMENT_ZONES))?;
    for column in 0..columns {
        let Some(segments) = filters.remove(&column) else {
            for _ in 0..for_each {
                segment_sink.write(eof.advance(), Vec::new()).await?;
            }
            continue;
        };
        // A reader finds the filter of a zone by its place.
        vortex_ensure!(
            segments.len() == for_each,
            "a column of {row_count} rows has {} segments of Bloom filters, not {for_each}",
            segments.len()
        );
        for (segment, _buffered) in segments {
            segment_sink.write(eof.advance(), vec![segment]).await?;
        }
    }
    let end = ByteBuffer::from(vec![1]);
    segment_sink.write(eof.advance(), vec![end]).await?;
    Ok(())
}

/// `column`, the writer of the column of number `number`, which adds the filters of its
/// zones to `filters` when they are worth storing.
fn filtered_column(
    column: Arc<dyn LayoutStrategy>,
    number: usize,
    filters: FileFilters,
) -> Arc<dyn LayoutStrategy> {
    Arc::new(RepartitionStrategy::new(
        FilterWhenWorthIt {
            column,
            number,
            filters,
        },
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
    number: usize,
    filters: FileFilters,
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
            let (id, zone, defined) = next?.into_parts();
            shows = if zone.len() == ZONE_ROWS {
                let (zone, session) = (zone.clone(), session.clone());
                session
                    .handle()
                    .spawn_cpu(move || shown_by(&zone, &mut session.create_execution_ctx()))
                    .await?
            } else {
                Shows::NoUse
            };
            let pending = ctx.backpressure().reserve_pending(zone.nbytes());
            judged.push((pending, zone, defined));
            place = Some(id);
        }
        let by_zone = judged.len().saturating_sub(1);
        let judged = place.into_iter().flat_map(move |place: SequenceId| {
            let mut places = place.descend();
            std::mem::take(&mut judged)
                .into_iter()
                .map(move |(_, zone, defined)| {
                    SequentialChunk::try_new(places.advance(), zone, defined)
                })
        });
        let stream =
            SequentialStreamAdapter::new(dtype, stream::iter(judged).chain(stream)).sendable();
        if let Shows::Candidate(candidate) = shows {
            let filters = Segments::new(ctx.clone(), by_zone, candidate);
            let (rows, filters) = write_filtered(
                &self.column,
                filters,
                ctx,
                segment_sink,
                stream,
                eof,
                session,
            )
            .await?;
            if let Some(filters) = filters {
                self.filters.lock().insert(self.number, filters);
            }
            Ok(rows)
        } else {
            self.column
                .write_stream(ctx, segment_sink, stream, eof, session)
                .await
        }
    }
}

/// Write `stream`, whose chunks are a column's zones, by `column`, and return the
/// filters of the zones, if they turn out to be worth storing.
async fn write_filtered(
    column: &Arc<dyn LayoutStrategy>,
    filters: Segments,
    ctx: LayoutWriterContext,
    segment_sink: SegmentSinkRef,
    stream: SendableSequentialStream,
    eof: SequencePointer,
    session: &VortexSession,
) -> VortexResult<(LayoutRef, Option<Vec<Segment>>)> {
    let dtype = stream.dtype().clone();
    let filters = Arc::new(Mutex::new(filters));
    let (computed, compute) = (Arc::clone(&filters), session.clone());
    let wanted = Arc::clone(&filters);
    let mut ended = false;
    let zones = stream
        .map(move |item| {
            let (session, filters) = (compute.clone(), Arc::clone(&wanted));
            compute.handle().spawn_cpu(move || {
                let zone: SequentialChunk = item?;
                let filter = if filters.lock().dropped {
                    None
                } else {
                    filter_of(zone.array(), &mut session.create_execution_ctx())?
                };
                Ok::<_, VortexError>((zone, filter))
            })
        })
        .buffered(CONCURRENT_ZONES)
        .map(move |item| {
            let (zone, filter) = item?;
            let rows = zone.array().len();
            // A reader finds a row's zone by its number, so only the last may be short.
            vortex_ensure!(
                !ended && rows <= ZONE_ROWS,
                "a zone of {rows} rows follows a short one or is too long"
            );
            ended = rows < ZONE_ROWS;
            computed.lock().push(filter);
            Ok(zone)
        });
    let stream = SequentialStreamAdapter::new(dtype, zones).sendable();
    let rows = column
        .write_stream(ctx, segment_sink, stream, eof, session)
        .await?;
    let filters = filters.lock().finish();
    Ok((rows, filters))
}

/// The filters of a column until its rows are written, a byte for each row, in the
/// segments they are stored in.
struct Segments {
    ctx: LayoutWriterContext,
    /// The number of the zone the column was judged by, and what it showed, until the
    /// first segment ends and decides.
    candidate: Option<(usize, Candidate)>,
    /// Whether the filters turned out not to be worth storing.
    dropped: bool,
    full: Vec<Segment>,
    /// The filter of each zone since, or `None` for a zone without values.
    last: Vec<Option<Filter>>,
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

    fn push(&mut self, filter: Option<Filter>) {
        if self.dropped {
            return;
        }
        self.last.push(filter);
        if self.last.len() as u64 == SEGMENT_ZONES {
            self.end_segment();
        }
    }

    fn end_segment(&mut self) {
        let filters = std::mem::take(&mut self.last);
        if let Some((by_zone, candidate)) = self.candidate.take()
            && !candidate.is_worth_filtering(by_zone, &filters)
        {
            self.dropped = true;
            return;
        }
        let mut segment = Vec::with_capacity(filters.len() * FILTER_BYTES);
        for filter in &filters {
            match filter {
                Some(filter) => segment.extend(filter.bytes()),
                None => segment.resize(segment.len() + FILTER_BYTES, 0),
            }
        }
        let buffered = self
            .ctx
            .backpressure()
            .reserve_buffered(segment.len() as u64);
        self.full.push((ByteBuffer::from(segment), buffered));
    }

    /// Each segment, or `None` when the filters are not worth storing.
    fn finish(&mut self) -> Option<Vec<Segment>> {
        if !self.last.is_empty() {
            self.end_segment();
        }
        (!self.dropped).then(|| std::mem::take(&mut self.full))
    }
}

/// The filter of `zone`, or `None` when it has no values.
fn filter_of(zone: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<Filter>> {
    let mut filter = None;
    let values = zone.clone().execute::<Canonical>(ctx)?;
    for_each_hash(&values, ctx, |hash| {
        filter.get_or_insert_with(Filter::empty).insert_hash(hash);
    })?;
    Ok(filter)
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
    let values = zone.clone().execute::<Canonical>(ctx)?;
    let mut order = Order::default();
    // How many distinct values the column needs, if it can get filters at all.
    let enough = match &values {
        Canonical::VarBinView(array) => {
            let is_text = matches!(array.dtype(), DType::Utf8(_));
            let mut last: Option<&[u8]> = None;
            let (mut bytes, mut documents) = (0, 0);
            for_each_value(array, ctx, |value| {
                bytes += value.len();
                documents += usize::from(is_text && starts_json(value));
                order.add(last.map(|last| last.cmp(value)));
                last = Some(value);
            })?;
            let looked_up =
                bytes <= order.values * MAX_VALUE_BYTES && documents * 2 <= order.values;
            looked_up.then_some(order.values / FEW_VALUES_REPEATS + 1)
        }
        Canonical::Primitive(array) if is_integer(array.ptype()) => {
            let valid = valid_rows(zone, ctx)?;
            let mut leading = [false; 1 << u8::BITS];
            match_each_integer_ptype!(array.ptype(), |T| {
                let mut last: Option<T> = None;
                for (row, value) in array.as_slice::<T>().iter().enumerate() {
                    if valid.value(row) {
                        order.add(last.map(|last| last.cmp(value)));
                        leading[usize::from(value.to_be_bytes()[0])] = true;
                        last = Some(*value);
                    }
                }
            });
            let leading = leading.into_iter().filter(|&found| found).count();
            (leading >= LEADING_BYTES)
                .then(|| (zone.len() * INTEGER_BYTES).div_ceil(array.ptype().byte_width()))
        }
        _ => return Ok(Shows::NoUse),
    };
    if order.values < ENOUGH_VALUES {
        return Ok(Shows::TooLittle);
    }
    let Some(enough) = enough.filter(|_| !order.is_ordered()) else {
        return Ok(Shows::NoUse);
    };
    let mut hashes = Vec::with_capacity(order.values);
    for_each_hash(&values, ctx, |hash| hashes.push(hash))?;
    Ok(Candidate::of(&hashes, enough).map_or(Shows::NoUse, Shows::Candidate))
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
    /// What a zone whose values have `hashes`, in order, shows of a column that needs
    /// `enough` distinct ones to get filters.
    fn of(hashes: &[u64], enough: usize) -> Option<Self> {
        let distinct = |hashes: &[u64]| {
            let mut distinct = hashes.to_vec();
            distinct.sort_unstable();
            distinct.dedup();
            distinct
        };
        let (first, second) = hashes.split_at(hashes.len() / 2);
        // Each value once: the one that stands for "none" may be in most rows.
        let (first, second) = (distinct(first), distinct(second));
        let distinct = distinct(&[&first[..], &second].concat());
        let new = distinct.len() - first.len();
        if distinct.len() < enough {
            return None;
        }
        let step = distinct.len().div_ceil(SAMPLED_VALUES);
        Some(Self {
            sample: distinct.into_iter().step_by(step).collect(),
            turns_over: new * 4 >= second.len() * 3,
        })
    }

    /// Whether most of the zones `filters` are of, other than the one this is of, do
    /// not hold its values: a lookup then skips them. A lone zone decides by its halves.
    fn is_worth_filtering(&self, by_zone: usize, filters: &[Option<Filter>]) -> bool {
        let (mut looked_for, mut held) = (0, 0);
        for (zone, filter) in filters.iter().enumerate() {
            let Some(filter) = filter.as_ref().filter(|_| zone != by_zone) else {
                continue;
            };
            looked_for += self.sample.len();
            held += self
                .sample
                .iter()
                .filter(|&&hash| filter.may_hold(hash))
                .count();
        }
        if looked_for == 0 {
            self.turns_over
        } else {
            held * 2 < looked_for
        }
    }
}

/// How a zone's non-null values follow each other.
#[derive(Default)]
struct Order {
    values: usize,
    rises: usize,
    falls: usize,
}

impl Order {
    /// Count a value by how the one before it compares with it.
    fn add(&mut self, order: Option<std::cmp::Ordering>) {
        self.values += 1;
        match order {
            Some(std::cmp::Ordering::Less) => self.rises += 1,
            Some(std::cmp::Ordering::Greater) => self.falls += 1,
            Some(std::cmp::Ordering::Equal) | None => {}
        }
    }

    fn is_ordered(&self) -> bool {
        self.rises.min(self.falls) * OUT_OF_ORDER <= self.rises + self.falls
    }
}
