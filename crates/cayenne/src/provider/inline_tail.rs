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

//! Rows that wait inline until one flush can write them as files of the target
//! size, which compaction then leaves alone, and the memory all tables of one
//! query memory pool may hold them in.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::{Duration, Instant};

use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, Rows, SortField};
use arrow_schema::{ArrowError, SchemaRef};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion_common::{DataFusionError, Result as DataFusionResult};
use datafusion_execution::SendableRecordBatchStream;
use datafusion_physical_expr::LexOrdering;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use parking_lot::Mutex;

use crate::catalog::DataWriteGate;
use crate::metadata::InlinedDataStats;

/// Most decoded bytes one flush takes.
const MAX_SLICE_BYTES: usize = 2381 * 1024 * 1024;

/// Fewest decoded bytes a flush is worth waiting for: fewer make files under half
/// the default target size, which compaction rewrites.
const MIN_SLICE_BYTES: usize = 1280 * 1024 * 1024;

/// How many slices of inline rows the tables of a pool hold together: the slice a
/// flush is writing, and the rows that arrive meanwhile. Past that, more of them need
/// memory the pool grants, and a write goes to data files
/// ([`InlineTail::tables_hold_all_slices`]).
const ADMITTED_SLICES: usize = 2;

/// How many slices of inline rows the tables of a pool hold when a writer refuses a
/// batch that carries more ([`InlineTail::tables_hold_refused_slices`]). The instances
/// that stage for it stop at [`ADMITTED_SLICES`] once they have read its commits, and
/// what they staged before that still commits.
const REFUSED_SLICES: usize = ADMITTED_SLICES + 1;

/// How long rows wait for a slice to fill before the flush caps apply to them.
const MAX_WAIT: Duration = Duration::from_secs(300);

/// Most times its target size the first file of a flush holds uncompressed, however
/// well the rows compress: a stalled upload keeps that much in memory.
const MAX_FIRST_FILE_RATIO: u64 = 16;

/// The part of the target size below which a flush's files say nothing about how the
/// table's rows compress: they are mostly footer.
const MEASURED_FILE_PART: u64 = 64;

/// Most rows, and about how many bytes, of one batch [`gather_sorted`] returns.
const GATHER_ROWS: usize = 8192;
const GATHER_BYTES: u64 = 64 * 1024 * 1024;

/// The tails of every table whose queries share one memory pool.
///
/// It is that pool for the inline rows of its tables: it counts what they reserve,
/// whoever holds it, and grants them up to [`ADMITTED_SLICES`] whatever the pool
/// has left. Past that the pool decides.
#[derive(Debug)]
pub(crate) struct InlineTails {
    pool: Arc<dyn MemoryPool>,
    slice_bytes: usize,
    held: AtomicUsize,
    tables: Mutex<Vec<Weak<InlineTail>>>,
}

static TAILS: LazyLock<Mutex<Vec<Weak<InlineTails>>>> = LazyLock::new(Mutex::default);

impl InlineTails {
    /// The tails of `pool`, or `None` when a quarter of it, which one slice may
    /// take, is less than [`MIN_SLICE_BYTES`], or the pool does not tell its size.
    pub(crate) fn of(pool: &Arc<dyn MemoryPool>) -> Option<Arc<Self>> {
        let mut all = TAILS.lock();
        all.retain(|tails| tails.strong_count() > 0);
        let known = all
            .iter()
            .filter_map(Weak::upgrade)
            .find(|tails| Arc::ptr_eq(&tails.pool, pool));
        if known.is_some() {
            return known;
        }
        let slice_bytes = match pool.memory_limit() {
            MemoryLimit::Finite(limit) => MAX_SLICE_BYTES.min(limit / 4),
            MemoryLimit::Infinite => MAX_SLICE_BYTES,
            MemoryLimit::Unknown => return None,
        };
        (slice_bytes >= MIN_SLICE_BYTES).then(|| Self::register(&mut all, pool, slice_bytes))
    }

    /// The tails of `pool` with slices of `slice_bytes`, for the tables opened
    /// while the caller holds them.
    #[cfg(test)]
    pub(crate) fn with_slice(pool: &Arc<dyn MemoryPool>, slice_bytes: usize) -> Arc<Self> {
        Self::register(&mut TAILS.lock(), pool, slice_bytes)
    }

    /// What the inline rows of all its tables have reserved.
    #[cfg(test)]
    pub(crate) fn held(&self) -> usize {
        self.held.load(Ordering::Relaxed)
    }

    fn register(
        all: &mut Vec<Weak<Self>>,
        pool: &Arc<dyn MemoryPool>,
        slice_bytes: usize,
    ) -> Arc<Self> {
        let tails = Arc::new(Self {
            pool: Arc::clone(pool),
            slice_bytes,
            held: AtomicUsize::new(0),
            tables: Mutex::default(),
        });
        all.push(Arc::downgrade(&tails));
        tails
    }

    /// The decoded rows of all tables that wait for a flush.
    fn waiting_bytes(&self) -> u64 {
        self.sum(InlineTail::waiting_bytes)
    }

    /// `bytes` of every table, added up.
    fn sum(&self, bytes: impl Fn(&InlineTail) -> u64) -> u64 {
        let mut tables = self.tables.lock();
        tables.retain(|table| table.strong_count() > 0);
        tables
            .iter()
            .filter_map(Weak::upgrade)
            .map(|table| bytes(&table))
            .fold(0, u64::saturating_add)
    }

    /// The decoded rows that wait in the table where the most do.
    fn most_waiting_bytes(&self) -> u64 {
        let tables = self.tables.lock();
        let tables = tables.iter().filter_map(Weak::upgrade);
        tables.map(|table| table.waiting_bytes()).max().unwrap_or(0)
    }
}

impl std::fmt::Display for InlineTails {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "InlineTails({})", self.pool)
    }
}

impl MemoryPool for InlineTails {
    fn name(&self) -> &'static str {
        "inline_tails"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.pool.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.pool.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.held.fetch_add(additional, Ordering::Relaxed);
        self.pool.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.held.fetch_sub(shrink, Ordering::Relaxed);
        self.pool.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DataFusionResult<()> {
        let admitted = self.slice_bytes.saturating_mul(ADMITTED_SLICES);
        let counted = self
            .held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                held.checked_add(additional)
                    .filter(|held| *held <= admitted)
            });
        if counted.is_ok() {
            self.pool.grow(reservation, additional);
            return Ok(());
        }
        self.pool.try_grow(reservation, additional)?;
        self.held.fetch_add(additional, Ordering::Relaxed);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.pool.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.pool.memory_limit()
    }
}

/// What one capture measured of the rows it took.
#[derive(Debug, Clone, Copy)]
struct Measured {
    rows: u64,
    stored_bytes: u64,
    decoded_bytes: u64,
}

impl Measured {
    /// The decoded size of `amount`, of which the capture took `of`.
    fn decoded(&self, amount: i64, of: u64) -> u64 {
        let amount = u128::try_from(amount).unwrap_or(0);
        let decoded = amount * u128::from(self.decoded_bytes) / u128::from(of.max(1));
        u64::try_from(decoded).unwrap_or(u64::MAX)
    }
}

/// The inline rows of one table that waits for large flushes.
#[derive(Debug)]
pub(crate) struct InlineTail {
    tails: Arc<InlineTails>,
    /// The table's inline rows, those a running flush captured included.
    rows: Arc<AtomicI64>,
    /// The rows a running flush captured.
    captured_rows: AtomicI64,
    /// What the last capture measured; `None` before the first.
    measured: Mutex<Option<Measured>>,
    /// The rows inline when the table opened, by their stored size.
    opened: Measured,
    /// The rows and the bytes of all batches staged here or added here to the inline rows.
    arrived: (AtomicU64, AtomicU64),
    /// Whether this instance writes the table, and whether its maintenance is closed.
    writes: DataWriteGate,
    closed: Arc<AtomicBool>,
    /// When a batch was last staged here.
    last_staged: Mutex<Option<Instant>>,
    /// The uncompressed bytes of a slice whose files are encoded, until
    /// [`Self::wrote`] takes them.
    encoded_bytes: AtomicU64,
    /// The uncompressed and the file bytes of the last slice; `None` before the
    /// first.
    written: Mutex<Option<(u64, u64)>>,
    /// When the oldest row that waits was first seen, or the last flush captured
    /// its rows. `None` with no row inline.
    waiting_since: Mutex<Option<Instant>>,
    /// Held by a flush that lets appends through while it encodes a slice.
    flush_turn: Arc<tokio::sync::Mutex<()>>,
}

impl InlineTail {
    /// A table's tail among `tails`, whose inline rows `rows` counts and which opens
    /// with an inline tier of size `stats`. This instance
    /// flushes them while `writes` allows it and its maintenance is not `closed`.
    pub(crate) fn new(
        tails: Arc<InlineTails>,
        rows: Arc<AtomicI64>,
        stats: &InlinedDataStats,
        writes: DataWriteGate,
        closed: Arc<AtomicBool>,
    ) -> Arc<Self> {
        let tail = Arc::new(Self {
            tails,
            rows,
            captured_rows: AtomicI64::new(0),
            measured: Mutex::default(),
            opened: Measured {
                rows: u64::try_from(stats.record_count).unwrap_or(0),
                stored_bytes: 0,
                decoded_bytes: u64::try_from(stats.ipc_bytes).unwrap_or(0),
            },
            arrived: Default::default(),
            writes,
            closed,
            last_staged: Mutex::default(),
            encoded_bytes: AtomicU64::new(0),
            written: Mutex::default(),
            waiting_since: Mutex::default(),
            flush_turn: Arc::default(),
        });
        tail.tails.tables.lock().push(Arc::downgrade(&tail));
        tail
    }

    /// Waits until no other flush of the table takes a slice.
    pub(crate) async fn flush_turn(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.flush_turn).lock_owned().await
    }

    /// The pool the table's inline rows are reserved in.
    pub(crate) fn pool(&self) -> Arc<dyn MemoryPool> {
        Arc::clone(&self.tails) as Arc<dyn MemoryPool>
    }

    /// Decoded bytes one flush takes.
    pub(crate) fn slice_bytes(&self) -> usize {
        self.tails.slice_bytes
    }

    /// The decoded size of an inline tier of size `stats`: the larger of what its
    /// rows and its stored bytes suggest, so rows that turn wider count as such.
    /// `None` until a flush has measured the table's rows.
    pub(crate) fn decoded_bytes(&self, stats: &InlinedDataStats) -> Option<u64> {
        let measured = (*self.measured.lock())?;
        Some(
            measured
                .decoded(stats.record_count, measured.rows)
                .max(measured.decoded(stats.ipc_bytes, measured.stored_bytes)),
        )
    }

    /// The decoded size of all inline rows, those a running flush captured included.
    pub(crate) fn inline_bytes(&self) -> u64 {
        self.bytes_of(self.rows.load(Ordering::Relaxed))
    }

    /// The decoded size of the rows that wait for a flush of this instance.
    fn waiting_bytes(&self) -> u64 {
        if self.closed.load(Ordering::Acquire) || !self.writes.allows() {
            return 0;
        }
        self.bytes_of(
            self.rows.load(Ordering::Relaxed) - self.captured_rows.load(Ordering::Relaxed),
        )
    }

    /// The decoded size of `rows` inline rows, by those the last flush measured, or
    /// before the first by the batches that arrived here. Until one arrives, only the
    /// rows the table opened with count, by their stored size: a few of them say nothing
    /// about the size of rows another instance adds.
    fn bytes_of(&self, rows: i64) -> u64 {
        if let Some(measured) = *self.measured.lock() {
            return measured.decoded(rows, measured.rows);
        }
        let arrived = Measured {
            rows: self.arrived.0.load(Ordering::Relaxed),
            stored_bytes: 0,
            decoded_bytes: self.arrived.1.load(Ordering::Relaxed),
        };
        if arrived.rows > 0 {
            return arrived.decoded(rows, arrived.rows);
        }
        let opened = self.opened;
        opened.decoded(rows, opened.rows).min(opened.decoded_bytes)
    }

    /// Whether the rows waiting in all tables of the pool fill a slice.
    pub(crate) fn tables_fill_a_slice(&self) -> bool {
        self.tails.waiting_bytes() >= self.tails.slice_bytes as u64
    }

    /// Whether the rows waiting in all tables of the pool fill a slice, and no table
    /// has more of them than this one, by their size.
    pub(crate) fn leads_a_full_slice(&self) -> bool {
        self.tables_fill_a_slice() && self.waiting_bytes() >= self.tails.most_waiting_bytes()
    }

    /// Whether the inline rows of the tables that share this one's pool, those a flush
    /// is writing included, already hold the [`ADMITTED_SLICES`].
    pub(crate) fn tables_hold_all_slices(&self) -> bool {
        self.tables_hold(ADMITTED_SLICES)
    }

    /// Whether they hold so many ([`REFUSED_SLICES`]) that a batch another instance
    /// staged as rows is refused.
    pub(crate) fn tables_hold_refused_slices(&self) -> bool {
        self.tables_hold(REFUSED_SLICES)
    }

    fn tables_hold(&self, slices: usize) -> bool {
        self.tails.sum(InlineTail::inline_bytes)
            >= self.tails.slice_bytes.saturating_mul(slices) as u64
    }

    /// Note that a batch is staged here, whatever its form.
    pub(crate) fn staging(&self) {
        *self.last_staged.lock() = Some(Instant::now());
    }

    /// Whether a batch was staged here within the last `period`.
    pub(crate) fn staged_within(&self, period: Duration) -> bool {
        (*self.last_staged.lock()).is_some_and(|at| at.elapsed() <= period)
    }

    /// Count a batch of `rows` rows staged here or added here to the inline rows,
    /// `ipc_len` bytes as an Arrow stream.
    pub(crate) fn arrived(&self, rows: u64, ipc_len: usize) {
        self.arrived.0.fetch_add(rows, Ordering::Relaxed);
        self.arrived.1.fetch_add(ipc_len as u64, Ordering::Relaxed);
    }

    /// Whether the oldest row has waited [`MAX_WAIT`].
    pub(crate) fn waited_long(&self) -> bool {
        let mut since = self.waiting_since.lock();
        if self.rows.load(Ordering::Relaxed) <= 0 {
            *since = None;
            return false;
        }
        since.get_or_insert_with(Instant::now).elapsed() >= MAX_WAIT
    }

    /// Record that a slice's files hold `uncompressed` bytes of rows, the columns
    /// they add to the table's included.
    pub(crate) fn encoded(&self, uncompressed: u64) {
        self.encoded_bytes.store(uncompressed, Ordering::Relaxed);
    }

    /// Record that a flush wrote `file_bytes`. One that was no slice changes nothing.
    pub(crate) fn wrote(&self, file_bytes: u64) {
        let uncompressed = self.encoded_bytes.swap(0, Ordering::Relaxed);
        if uncompressed > 0 && file_bytes > 0 {
            *self.written.lock() = Some((uncompressed, file_bytes));
        }
    }

    /// The uncompressed bytes that fill a file of `target` bytes, going by the
    /// table's last slice. `None` before the first, and after one too small to tell.
    pub(crate) fn first_file_bytes(&self, target: u64) -> Option<u64> {
        let (uncompressed, file_bytes) = (*self.written.lock())?;
        if file_bytes < target / MEASURED_FILE_PART {
            return None;
        }
        let filled = u128::from(target) * u128::from(uncompressed) / u128::from(file_bytes);
        let most = target.saturating_mul(MAX_FIRST_FILE_RATIO);
        Some(u64::try_from(filled).unwrap_or(u64::MAX).min(most))
    }

    /// Record a capture that began `at` and took inline entries of size `stats`
    /// that hold `decoded_bytes`.
    pub(crate) fn capture(
        self: &Arc<Self>,
        at: Instant,
        stats: &InlinedDataStats,
        decoded_bytes: usize,
    ) -> InlineTailCapture {
        if let (Ok(rows), Ok(stored_bytes)) = (
            u64::try_from(stats.record_count),
            u64::try_from(stats.ipc_bytes),
        ) && rows > 0
        {
            *self.measured.lock() = Some(Measured {
                rows,
                stored_bytes,
                decoded_bytes: decoded_bytes as u64,
            });
        }
        self.captured_rows
            .store(stats.record_count, Ordering::Relaxed);
        InlineTailCapture {
            tail: Arc::clone(self),
            at,
        }
    }

    /// Count the rows inline as waiting since `since`.
    #[cfg(test)]
    pub(crate) fn set_waiting_since(&self, since: Instant) {
        *self.waiting_since.lock() = Some(since);
    }
}

/// The rows a flush took from its table's tail, which do not wait while it lives.
#[derive(Debug)]
pub(crate) struct InlineTailCapture {
    tail: Arc<InlineTail>,
    at: Instant,
}

impl InlineTailCapture {
    /// The captured rows left the inline tier: those still there arrived after the
    /// capture began, or were left by it and wait on from then.
    pub(crate) fn published(&self) {
        self.tail.captured_rows.store(0, Ordering::Relaxed);
        *self.tail.waiting_since.lock() =
            (self.tail.rows.load(Ordering::Relaxed) > 0).then_some(self.at);
    }
}

impl Drop for InlineTailCapture {
    fn drop(&mut self) {
        self.tail.captured_rows.store(0, Ordering::Relaxed);
    }
}

/// `batches` as one stream in `order`, equal rows in the order given.
///
/// It orders the rows' encoded keys and gathers each batch it returns when the
/// stream is read, so the rows are never held twice. What it holds beside them is
/// reserved in `memory` first, and it fails when that is refused.
pub(crate) fn gather_sorted(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    order: &LexOrdering,
    memory: MemoryReservation,
) -> DataFusionResult<SendableRecordBatchStream> {
    let batches = batches
        .into_iter()
        .map(|batch| {
            arrow_tools::record_batch::try_cast_to(batch, Arc::clone(schema))
                .map_err(|error| DataFusionError::External(Box::new(error)))
        })
        .collect::<DataFusionResult<Vec<_>>>()?;
    let converter = RowConverter::new(
        order
            .iter()
            .map(|sort| {
                Ok(SortField::new_with_options(
                    sort.expr.data_type(schema)?,
                    sort.options,
                ))
            })
            .collect::<DataFusionResult<Vec<_>>>()?,
    )?;
    let total_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    let place_bytes = total_rows.saturating_mul(size_of::<(u32, u32)>());
    // A stable sort copies up to half of what it sorts.
    memory.try_grow(place_bytes.saturating_add(place_bytes / 2))?;
    let mut places: Vec<(u32, u32)> = Vec::with_capacity(total_rows);
    let mut keys: Vec<Rows> = Vec::with_capacity(batches.len());
    for (at, batch) in (0_u32..).zip(&batches) {
        let columns = order
            .iter()
            .map(|sort| sort.expr.evaluate(batch)?.into_array(batch.num_rows()))
            .collect::<DataFusionResult<Vec<_>>>()?;
        let rows = converter.convert_columns(&columns)?;
        memory.try_grow(rows.size())?;
        // Each batch's rows are ordered while its keys are in cache; the sort
        // below then merges those runs.
        let first = places.len();
        places.extend((0_u32..).take(batch.num_rows()).map(|row| (at, row)));
        places[first..].sort_by(|a, b| rows.row(a.1 as usize).cmp(&rows.row(b.1 as usize)));
        keys.push(rows);
    }
    places.sort_by(|a, b| {
        let key = |place: &(u32, u32)| keys[place.0 as usize].row(place.1 as usize);
        key(a).cmp(&key(b))
    });
    drop(keys);
    memory.shrink(memory.size() - place_bytes);
    let row_bytes = arrow_tools::batch_bytes::RetainedBytes::of(&batches)
        / u64::try_from(total_rows).unwrap_or(u64::MAX).max(1);
    let gather_rows = usize::try_from(GATHER_BYTES / row_bytes.max(1))
        .unwrap_or(usize::MAX)
        .clamp(1, GATHER_ROWS);
    let mut next = 0;
    let gathered = std::iter::from_fn(move || {
        let _places_counted = &memory;
        let from: Vec<&RecordBatch> = batches.iter().collect();
        let mut rows: Vec<(usize, usize)> = places[next..]
            .iter()
            .take(gather_rows)
            .map(|&(batch, row)| (batch as usize, row as usize))
            .collect();
        if rows.is_empty() {
            return None;
        }
        // Rows far wider than most may need more bytes than one array can index,
        // and those of many dictionaries more keys than the merged one can hold.
        let batch = loop {
            match arrow::compute::interleave_record_batch(&from, &rows) {
                Err(
                    ArrowError::OffsetOverflowError(_) | ArrowError::DictionaryKeyOverflowError,
                ) if rows.len() > 1 => rows.truncate(rows.len() / 2),
                gathered => break gathered,
            }
        };
        next += rows.len();
        Some(batch.map_err(DataFusionError::from))
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(schema),
        futures::stream::iter(gathered),
    )))
}
