/*
Copyright 2024-2026 The Spice.ai OSS Authors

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

//! Rows a stager acknowledged to its client before the table committed them.
//!
//! A stager that keeps an ingest log ([`super::CayenneTableProvider::ingest_log`]) answers
//! a write once its log holds it, and commits it afterwards in a staged batch whose checkpoint
//! ([`super::StagedCheckpoint`], named [`INGEST_LOG_CHECKPOINT`]) covers the write's position
//! in the log. Between the two the write's rows are held here by that position, and a query
//! reads them beside the table's committed rows: each row once, from here until the batch
//! that holds it is published to scans and from the table after.
//!
//! [`HeldRows`] is the dataset's: every table of the dataset in this process reads the same
//! writes. [`TableHeldRows`] is one table's: the positions its scans' views cover.
//!
//! A scan reads the held writes first ([`HeldRows::held`]) and takes its view of the table
//! second, then keeps the writes the view does not cover ([`HeldCovered`], recorded when the
//! view is captured, under the listing fence). A publish, under the listing fence held for
//! writing, invalidates the cached views before it moves the table's position
//! ([`TableHeldRows::published`]), which releases the writes it covers. So a view a scan is
//! served after it read the writes either covers a write or was captured with it still held.
//!
//! A batch of data files is listed by a capture once its commit is accepted, before it is
//! published. Such a batch is announced before its commit ([`TableHeldRows::committing`]), and
//! a view that lists its first file covers its writes.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_tools::batch_bytes::RetainedBatches;
use datafusion::execution::memory_pool::MemoryReservation;

use crate::json_shred::KeptJsonKeys;

/// The name of the checkpoint a batch of an ingest log's writes commits with.
pub const INGEST_LOG_CHECKPOINT: &str = "ingest-wal";

/// The held rows of each dataset of this process that keeps an ingest log, by the log's
/// directory, for as long as a table or a stager of the dataset has them.
static HELD: LazyLock<parking_lot::Mutex<HashMap<PathBuf, Weak<HeldRows>>>> =
    LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

/// One acknowledged write: the rows at one position of the log.
pub(crate) struct HeldWrite {
    pub(crate) batches: Vec<RecordBatch>,
    /// For each batch, the JSON key columns scans computed from it.
    pub(crate) json_keys: Vec<Arc<KeptJsonKeys>>,
    pub(crate) rows: usize,
    /// When the write was first held.
    held_at: Instant,
    /// Counts the batches in the query memory pool until the write is released.
    _memory: MemoryReservation,
}

impl std::fmt::Debug for HeldWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldWrite")
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
struct State {
    writes: BTreeMap<u64, Arc<HeldWrite>>,
    /// Every write through here was released.
    released: u64,
    rows: usize,
}

/// The rows a dataset's stager acknowledged and its tables have not published.
#[derive(Debug)]
pub struct HeldRows {
    /// One capture per directory even when several scans start together.
    capture: Arc<tokio::sync::Mutex<()>>,
    /// An UPDATE reserves every permit while it drains acknowledged rows and
    /// writes its replacement. Each WAL append takes one permit until its
    /// durable acknowledgement is represented here.
    acknowledgements: Arc<tokio::sync::Semaphore>,
    /// Serialize updates before they reserve the acknowledgement permits, so
    /// one update's write time cannot be reported as an ingest commit timeout
    /// by another update.
    updates: Arc<tokio::sync::Mutex<()>>,
    state: parking_lot::RwLock<State>,
    released: tokio::sync::watch::Sender<u64>,
    /// Set once the dataset's stager acknowledges writes at the ingest log.
    logged: AtomicBool,
    /// A damaged acknowledged record makes every table of this dataset
    /// refuse a query until the log is repaired or explicitly discarded.
    read_error: parking_lot::RwLock<Option<Arc<str>>>,
    /// Counted with the table's rows in memory, in the pool that counts them.
    memory: MemoryReservation,
}

impl HeldRows {
    fn new(memory: MemoryReservation) -> Self {
        Self {
            capture: Arc::default(),
            acknowledgements: Arc::new(tokio::sync::Semaphore::new(u32::MAX as usize)),
            updates: Arc::default(),
            state: parking_lot::RwLock::new(State::default()),
            released: tokio::sync::watch::Sender::new(0),
            logged: AtomicBool::new(false),
            read_error: parking_lot::RwLock::default(),
            memory,
        }
    }

    /// The held rows of the dataset whose ingest log is in `dir`, counted in `memory`'s pool
    /// when this is the first table of the dataset to ask.
    pub(crate) fn of(dir: &Path, memory: impl FnOnce() -> MemoryReservation) -> Arc<Self> {
        let mut held = HELD.lock();
        held.retain(|_, rows| rows.strong_count() != 0);
        if let Some(rows) = held.get(dir).and_then(Weak::upgrade) {
            return rows;
        }
        let rows = Arc::new(Self::new(memory()));
        held.insert(dir.to_path_buf(), Arc::downgrade(&rows));
        rows
    }

    pub(super) async fn capture_guard(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.capture).lock_owned().await
    }

    /// The dataset's admission permits, shared by every table opened for its
    /// ingest log. An update reserves them while it writes its replacement.
    #[must_use]
    pub fn acknowledgement_permits(&self) -> Arc<tokio::sync::Semaphore> {
        Arc::clone(&self.acknowledgements)
    }

    /// Keep other updates outside the timed ingest drain until this update
    /// has finished its write.
    pub(crate) async fn update_guard(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.updates).lock_owned().await
    }

    /// An in-process writer can deliver groups out of order. Only skip the
    /// contiguous prefix already in memory or covered by a publication.
    pub(super) fn captured_through(&self, checkpoint: u64) -> u64 {
        let state = self.state.read();
        let mut through = checkpoint.max(state.released);
        while let Some(next) = through.checked_add(1) {
            if !state.writes.contains_key(&next) {
                break;
            }
            through = next;
        }
        through
    }

    /// Holds the rows of the write at `position`, acknowledged and not committed. A write at
    /// or below a released position is in the table already and is not held.
    pub fn hold(&self, position: u64, batches: Vec<RecordBatch>) {
        let bytes = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        self.hold_counted(position, batches, bytes);
    }

    /// Keep each allocation charged once per decoded IPC write until the last
    /// held snapshot releases it. The decoder already measured the batches.
    pub fn hold_replayed(&self, position: u64, replayed: RetainedBatches) {
        let (batches, bytes) = replayed.into_parts();
        self.hold_counted(position, batches, bytes);
    }

    fn hold_counted(&self, position: u64, batches: Vec<RecordBatch>, bytes: usize) {
        let rows = batches.iter().map(RecordBatch::num_rows).sum();
        let counted = self.memory.new_empty();
        counted.grow(bytes);
        let mut write = HeldWrite {
            json_keys: batches
                .iter()
                .map(|_| Arc::new(KeptJsonKeys::counted_in(&self.memory)))
                .collect(),
            batches,
            rows,
            held_at: Instant::now(),
            _memory: counted,
        };
        let mut state = self.state.write();
        if position <= state.released {
            return;
        }
        if let Some(held) = state.writes.get(&position) {
            write.held_at = held.held_at;
        }
        if let Some(replaced) = state.writes.insert(position, Arc::new(write)) {
            state.rows -= replaced.rows;
        }
        state.rows += rows;
    }

    /// The dataset's ingest log is open: its stager acknowledges writes there from now on.
    pub fn log_attached(&self) {
        self.logged.store(true, Ordering::Release);
    }

    /// How long the oldest held write has waited for its commit: zero while none is held, and
    /// `None` for a dataset whose writes are not acknowledged at an ingest log.
    pub(crate) fn commit_lag(&self) -> Option<Duration> {
        self.logged.load(Ordering::Acquire).then(|| {
            self.state
                .read()
                .writes
                .first_key_value()
                .map_or(Duration::ZERO, |(_, oldest)| oldest.held_at.elapsed())
        })
    }

    /// The position of the last write held, and `None` while none is.
    fn last_held(&self) -> Option<u64> {
        self.state
            .read()
            .writes
            .last_key_value()
            .map(|(position, _)| *position)
    }

    /// Whether every write through `position` is released.
    fn has_released(&self, position: u64) -> bool {
        position <= self.state.read().released
    }

    /// The released and acknowledged prefixes, captured together so a
    /// concurrent publish cannot hide the last held write.
    pub(crate) fn prefixes(&self) -> (u64, u64) {
        let state = self.state.read();
        let required = state
            .writes
            .keys()
            .next_back()
            .copied()
            .unwrap_or(state.released);
        (state.released, required)
    }

    /// Releases every write through `position`: each is committed, and every table that
    /// serves queries reads it from its own rows.
    pub fn release_through(&self, position: u64) {
        {
            let mut state = self.state.write();
            if position <= state.released {
                return;
            }
            state.released = position;
            let kept = match position.checked_add(1) {
                Some(next) => state.writes.split_off(&next),
                None => BTreeMap::new(),
            };
            let released = std::mem::replace(&mut state.writes, kept);
            state.rows -= released.values().map(|write| write.rows).sum::<usize>();
        }
        self.released.send_replace(position);
    }

    /// Returns once every write held when this is called is released: the table then holds
    /// each of them.
    pub(crate) async fn released_what_is_held(&self) {
        let (_, required) = self.prefixes();
        self.wait_for_release(required).await;
    }

    /// Wait only for the captured prefix, even if later writes keep arriving.
    pub(crate) async fn wait_for_release(&self, position: u64) {
        if self.has_released(position) {
            return;
        }
        let mut released = self.released.subscribe();
        // Releases may notify out of order. The state holds the monotone prefix.
        let _ = released.wait_for(|_| self.has_released(position)).await;
    }

    /// The position every write is released through, and the held writes in position order.
    /// A scan reads them before it takes its view of the table.
    pub(crate) fn held(&self) -> (u64, Vec<(u64, Arc<HeldWrite>)>) {
        let state = self.state.read();
        (
            state.released,
            state
                .writes
                .iter()
                .map(|(position, write)| (*position, Arc::clone(write)))
                .collect(),
        )
    }

    /// How many rows are held.
    pub(crate) fn rows(&self) -> usize {
        self.state.read().rows
    }
}

/// A batch of data files whose commit is in progress: the writes past `after` through
/// `position`, and its first file.
#[derive(Debug)]
struct Committing {
    after: u64,
    position: u64,
    file: String,
}

#[derive(Debug, Default)]
struct Published {
    /// Every write through here is in the table as a scan captures it now.
    through: u64,
    committing: Vec<Committing>,
}

/// The held writes a view of a table covers: those through a position, and those of batches
/// of data files the view lists ahead of their publish, as `(after, position)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct HeldCovered {
    through: u64,
    listed: Vec<(u64, u64)>,
}

impl HeldCovered {
    pub(crate) fn position(&self) -> u64 {
        self.through
    }

    /// A follower reads one committed catalog version. The corresponding
    /// checkpoint covers exactly its prefix, without any local in-flight files.
    pub(crate) fn committed(through: u64) -> Self {
        Self {
            through,
            listed: Vec::new(),
        }
    }

    /// Whether the view holds the write at `position`.
    pub(crate) fn covers(&self, position: u64) -> bool {
        position <= self.through
            || self
                .listed
                .iter()
                .any(|(after, through)| *after < position && position <= *through)
    }

    /// Whether the view holds every write through `position`.
    pub(crate) fn covers_through(&self, position: u64) -> bool {
        position <= self.through
    }
}

/// A table can refuse reads before inspecting its log or after finding damage.
#[derive(Debug)]
enum ReplayRefusal {
    Pending(String),
    Inspected(String),
}

impl ReplayRefusal {
    fn message(&self) -> &str {
        match self {
            Self::Pending(message) | Self::Inspected(message) => message,
        }
    }
}

/// One table's side of its dataset's held rows: which of them its scans read from the table.
#[derive(Debug)]
pub struct TableHeldRows {
    rows: Arc<HeldRows>,
    /// A previous table's replica snapshot may cover only a prefix of the
    /// exports this table must replay after acquiring the writer lease.
    refusal: parking_lot::RwLock<Option<ReplayRefusal>>,
    /// A successful inspection can establish that an earlier failure was
    /// repaired, but cannot cover a failure concurrent with the inspection.
    prior_error: Option<Arc<str>>,
    verified_replay: parking_lot::RwLock<Option<(String, u64)>>,
    published: parking_lot::RwLock<Published>,
    /// The position of the last write that was held when a retention pass was put off, which
    /// the next pass waits for; 0 when no pass is put off.
    retention_after: AtomicU64,
}

impl TableHeldRows {
    /// For a table opened on a dataset that has committed its log's writes through
    /// `committed`.
    pub(crate) fn new(rows: Arc<HeldRows>, committed: u64, refusal: Option<String>) -> Self {
        rows.release_through(committed);
        let prior_error = rows.read_error.read().clone();
        Self {
            rows,
            prior_error,
            verified_replay: parking_lot::RwLock::new(None),
            refusal: parking_lot::RwLock::new(refusal.map(ReplayRefusal::Pending)),
            published: parking_lot::RwLock::new(Published {
                through: committed,
                committing: Vec::new(),
            }),
            retention_after: AtomicU64::new(0),
        }
    }

    /// A failed replica inspection only closes this table. A complete
    /// snapshot can observe a repair by another process. Compare by
    /// identity: a new failure can have exactly the same message.
    pub fn finish_inspection(&self, error: Option<String>) {
        if error.is_none()
            && let Some(prior) = &self.prior_error
        {
            let mut shared = self.rows.read_error.write();
            if shared
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, prior))
            {
                *shared = None;
            }
        }
        *self.refusal.write() = error.map(ReplayRefusal::Inspected);
    }

    /// Publish the result of replay while holding the exclusive log lock.
    /// Only its owner can establish a dataset-wide refusal. Take
    /// the shared lock first here and in [`Self::read_error`].
    pub fn finish_replay(
        &self,
        error: Option<String>,
        verified_through: u64,
        replay_slice: Option<&str>,
    ) {
        let mut shared = self.rows.read_error.write();
        *self.verified_replay.write() = if error.is_some() {
            replay_slice.map(|slice| (slice.to_owned(), verified_through))
        } else {
            None
        };
        *shared = error.map(Arc::from);
        *self.refusal.write() = None;
    }

    /// Whether this batch is from this table's writer and within the readable prefix.
    #[must_use]
    pub(crate) fn verified_replay(&self, slice: &str, after: u64, position: u64) -> bool {
        self.verified_replay
            .read()
            .as_ref()
            .is_some_and(|(prefix, through)| {
                slice
                    .strip_prefix(prefix)
                    .and_then(|suffix| suffix.parse::<u64>().ok())
                    .is_some()
                    && position > after
                    && position <= *through
            })
    }

    /// Queries and writes need both a readable log and this table's replay.
    #[must_use]
    pub fn read_error(&self) -> Option<String> {
        self.rows
            .read_error
            .read()
            .as_deref()
            .map(str::to_owned)
            .or_else(|| {
                self.refusal
                    .read()
                    .as_ref()
                    .map(|refusal| refusal.message().to_owned())
            })
    }

    /// A completed failed inspection or replay, excluding a table's initial
    /// refusal while it still awaits its first log inspection.
    #[must_use]
    pub fn inspection_error(&self) -> Option<String> {
        self.rows
            .read_error
            .read()
            .as_deref()
            .map(str::to_owned)
            .or_else(|| match self.refusal.read().as_ref() {
                Some(ReplayRefusal::Inspected(error)) => Some(error.clone()),
                Some(ReplayRefusal::Pending(_)) | None => None,
            })
    }

    /// The prefix already represented by this table's listing at open.
    #[must_use]
    pub fn published_through(&self) -> u64 {
        self.published.read().through
    }

    /// The acknowledged writes shared by all providers of this dataset.
    #[must_use]
    pub fn rows(&self) -> &Arc<HeldRows> {
        &self.rows
    }

    /// Whether a retention pass may delete now. A pass applies to the rows acknowledged
    /// before it, so one that finds writes held is put off until the last of them is
    /// released; the writes acknowledged while it is put off are not waited for. One pass
    /// asks at a time.
    pub(crate) fn retention_may_run(&self) -> bool {
        let mut after = self.retention_after.load(Ordering::Acquire);
        if after == 0 {
            let Some(last) = self.rows.last_held() else {
                return true;
            };
            self.retention_after.store(last, Ordering::Release);
            after = last;
        }
        if !self.rows.has_released(after) {
            return false;
        }
        self.retention_after.store(0, Ordering::Release);
        true
    }

    /// What a view of the table captured now covers, under the listing fence: `lists` tells
    /// whether the view lists a data file.
    pub(crate) fn covered(&self, lists: impl Fn(&str) -> bool) -> HeldCovered {
        let published = self.published.read();
        HeldCovered {
            through: published.through,
            listed: published
                .committing
                .iter()
                .filter(|batch| lists(&batch.file))
                .map(|batch| (batch.after, batch.position))
                .collect(),
        }
    }

    /// A batch of data files that holds the writes past `after` through `position`, and whose
    /// first file is `file`, is about to be committed.
    pub(crate) fn committing(&self, after: u64, position: u64, file: String) {
        let mut published = self.published.write();
        if position > published.through {
            published.committing.push(Committing {
                after,
                position,
                file,
            });
        }
    }

    /// The batch announced through `position` did not commit.
    pub(crate) fn not_committed(&self, position: u64) {
        self.published
            .write()
            .committing
            .retain(|batch| batch.position != position);
    }

    /// Every write through `position` is in the table as scans capture it from now on. Called
    /// under the listing fence held for writing, after the cached views are invalidated.
    pub(crate) fn published(&self, position: u64) {
        {
            let mut published = self.published.write();
            if position <= published.through {
                return;
            }
            published.through = position;
            published
                .committing
                .retain(|batch| batch.position > position);
        }
        self.rows.release_through(position);
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

    use super::*;

    fn rows(ids: &[i64]) -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        vec![
            RecordBatch::try_new(
                schema,
                vec![Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef],
            )
            .expect("batch"),
        ]
    }

    fn pool() -> Arc<dyn MemoryPool> {
        Arc::new(GreedyMemoryPool::new(1 << 30))
    }

    fn held_in(pool: &Arc<dyn MemoryPool>) -> Arc<HeldRows> {
        Arc::new(HeldRows::new(MemoryConsumer::new("held").register(pool)))
    }

    fn positions(held: &HeldRows) -> Vec<(u64, usize)> {
        held.held()
            .1
            .iter()
            .map(|(position, write)| (*position, write.rows))
            .collect()
    }

    #[test]
    fn replay_counts_each_ipc_body_once_per_held_write_and_retained_snapshot() {
        use arrow::array::AsArray;
        use arrow::datatypes::Int64Type;
        use arrow_ipc::{reader::StreamReader, writer::StreamWriter};

        fn values(batch: &RecordBatch, index: usize) -> &arrow::buffer::Buffer {
            batch
                .column(index)
                .as_primitive::<Int64Type>()
                .values()
                .inner()
        }

        let original = RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(vec![1; 4096])) as ArrayRef),
            ("b", Arc::new(Int64Array::from(vec![2; 4096])) as ArrayRef),
        ])
        .expect("two columns");
        let mut writer = StreamWriter::try_new(Vec::new(), &original.schema()).expect("IPC writer");
        writer.write(&original).expect("export");
        let payload = writer.into_inner().expect("complete export");
        let replay = || {
            let batch = StreamReader::try_new(payload.as_slice(), None)
                .expect("IPC reader")
                .next()
                .expect("one batch")
                .expect("decoded export");
            assert_eq!(batch, original);
            batch
        };
        let first = replay();
        let other = replay();
        let second = replay();
        let a = values(&first, 0);
        let b = values(&first, 1);
        assert_eq!(a.data_ptr(), b.data_ptr());
        assert_ne!(a.as_ptr(), b.as_ptr());
        assert_ne!(a.data_ptr(), values(&second, 0).data_ptr());
        assert_ne!(a.data_ptr(), values(&other, 0).data_ptr());
        // Two columns of one IPC body, and another independently decoded body.
        let first_bytes = a.capacity() + values(&other, 0).capacity() + 4 * size_of::<Int64Array>();
        let last = replay();
        let second_bytes = values(&second, 0).capacity()
            + values(&last, 0).capacity()
            + 4 * size_of::<Int64Array>();
        let pool = pool();
        let held = held_in(&pool);
        held.hold_replayed(
            1,
            RetainedBatches::from_ipc_decoded(vec![first.clone(), other]),
        );
        drop(first);
        assert_eq!(pool.reserved(), first_bytes);
        // A replica replays the same position while a query holds the earlier copy.
        let view = held.held();
        held.hold_replayed(1, RetainedBatches::from_ipc_decoded(vec![second, last]));
        assert_eq!(positions(&held), [(1, 8192)]);
        assert_eq!(pool.reserved(), first_bytes + second_bytes);
        held.release_through(1);
        assert_eq!(pool.reserved(), first_bytes);
        drop(view);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn a_live_export_keeps_its_validity_allocation_even_if_the_slice_has_no_nulls() {
        use arrow::array::Array;

        let parent = Int64Array::from(vec![Some(1), None]);
        let first = parent.slice(0, 1);
        assert_eq!(first.null_count(), 0);
        let validity = first.nulls().expect("parent bitmap").buffer().capacity();
        assert!(validity > 0);
        let expected = first.values().inner().capacity() + validity + size_of::<Int64Array>();
        let batch =
            RecordBatch::try_from_iter([("id", Arc::new(first) as ArrayRef)]).expect("one value");
        let pool = pool();
        let held = held_in(&pool);
        held.hold(1, vec![batch]);
        assert_eq!(pool.reserved(), expected);
        held.release_through(1);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn a_write_is_held_and_counted_until_it_is_released() {
        let pool = pool();
        let held = held_in(&pool);
        held.hold(2, rows(&[20, 21]));
        held.hold(1, rows(&[10]));
        held.hold(3, rows(&[30, 31, 32]));
        assert_eq!(held.held().0, 0);
        assert_eq!(positions(&held), vec![(1, 1), (2, 2), (3, 3)]);
        assert_eq!(held.rows(), 6);
        let counted = pool.reserved();
        assert!(counted > 0, "held rows are counted in the pool");

        held.release_through(2);
        assert_eq!(held.held().0, 2);
        assert_eq!(positions(&held), vec![(3, 3)]);
        assert_eq!(held.rows(), 3);
        assert!(
            pool.reserved() < counted,
            "{} of {counted}",
            pool.reserved()
        );
        // A write the table already holds is not held again, and a release does not go back.
        held.hold(2, rows(&[20, 21]));
        held.release_through(1);
        assert_eq!((held.held().0, positions(&held)), (2, vec![(3, 3)]));

        held.release_through(u64::MAX);
        assert_eq!(positions(&held), Vec::new());
        assert_eq!(held.rows(), 0);
        assert_eq!(pool.reserved(), 0, "a released write is counted no more");
    }

    #[test]
    fn replay_belongs_to_the_open_table_and_cannot_clear_newer_damage() {
        let pool = pool();
        let shared = held_in(&pool);
        let replica = TableHeldRows::new(Arc::clone(&shared), 0, None);
        let writer = TableHeldRows::new(shared, 0, Some("pending".into()));
        assert_eq!(writer.inspection_error(), None);
        replica.finish_inspection(None);
        assert_eq!(writer.read_error().as_deref(), Some("pending"));
        replica.finish_inspection(Some("busy".into()));
        assert_eq!(replica.inspection_error().as_deref(), Some("busy"));
        writer.finish_replay(None, 0, None);
        assert_eq!(writer.read_error(), None);
        assert_eq!(writer.inspection_error(), None);
        assert_eq!(replica.read_error().as_deref(), Some("busy"));
        writer.finish_replay(Some("damaged".into()), 3, Some("current-"));
        assert_eq!(writer.inspection_error().as_deref(), Some("damaged"));
        assert!(writer.verified_replay("current-7", 1, 3));
        assert!(writer.verified_replay("current-8", 1, 3));
        assert!(!writer.verified_replay("former-7", 1, 3));
        assert!(!writer.verified_replay("current-7-extra", 1, 3));
        assert!(!writer.verified_replay("current-7", 1, 4));
        assert!(!writer.verified_replay("current-7", 3, 3));
        replica.finish_inspection(None);
        assert_eq!(replica.read_error().as_deref(), Some("damaged"));
        assert_eq!(writer.read_error().as_deref(), Some("damaged"));
        let inspecting =
            || TableHeldRows::new(Arc::clone(writer.rows()), 0, Some("pending".into()));
        let stale = inspecting();
        assert!(!stale.verified_replay("current-7", 0, 1));
        writer.finish_replay(Some("damaged".into()), 0, Some("current-"));
        stale.finish_inspection(None);
        assert_eq!(stale.read_error().as_deref(), Some("damaged"));
        let repaired = inspecting();
        assert!(!repaired.verified_replay("current-7", 0, 1));
        repaired.finish_inspection(None);
        assert_eq!(repaired.read_error(), None);
        assert_eq!(repaired.inspection_error(), None);
        writer.finish_replay(None, 0, None);
        replica.finish_inspection(Some("busy".into()));
        assert_eq!(writer.read_error(), None);
        assert_eq!(replica.read_error().as_deref(), Some("busy"));
    }

    #[test]
    fn a_view_covers_what_is_published_and_the_committing_batches_it_lists() {
        let pool = pool();
        let table = TableHeldRows::new(held_in(&pool), 1, None);
        for position in 1..=7 {
            table.rows().hold(position, rows(&[0]));
        }
        assert_eq!(
            positions(table.rows()),
            (2..=7).map(|position| (position, 1)).collect::<Vec<_>>(),
            "the dataset had committed position 1 when the table opened"
        );
        let covered_positions = |covered: &HeldCovered| -> Vec<u64> {
            (1..=8).filter(|at| covered.covers(*at)).collect()
        };
        table.committing(3, 5, "b".to_string());
        table.committing(5, 6, "c".to_string());

        let none = table.covered(|_| false);
        assert_eq!(covered_positions(&none), vec![1]);
        assert!(none.covers_through(1) && !none.covers_through(2));
        assert_eq!(
            covered_positions(&table.covered(|file| file == "b")),
            vec![1, 4, 5]
        );
        assert_eq!(
            covered_positions(&table.covered(|file| file == "b" || file == "c")),
            vec![1, 4, 5, 6]
        );
        assert_eq!(
            positions(table.rows()).len(),
            6,
            "a committing batch's writes stay held"
        );

        table.not_committed(5);
        assert_eq!(covered_positions(&table.covered(|_| true)), vec![1, 6]);

        table.published(3);
        assert_eq!(covered_positions(&table.covered(|_| false)), vec![1, 2, 3]);
        assert_eq!(
            positions(table.rows()),
            vec![(4, 1), (5, 1), (6, 1), (7, 1)],
            "a publish releases the writes it covers"
        );
        table.published(6);
        // A batch at or below what is published is not announced, and a publish does not go
        // back.
        table.committing(5, 6, "late".to_string());
        assert_eq!(table.covered(|_| true), table.covered(|_| false));
        table.published(2);
        assert_eq!(
            covered_positions(&table.covered(|_| true)),
            (1..=6).collect::<Vec<_>>()
        );
        assert_eq!(positions(table.rows()), vec![(7, 1)]);
    }

    #[tokio::test]
    async fn a_wait_for_what_is_held_ends_once_it_is_released() {
        let pool = pool();
        let held = held_in(&pool);
        held.released_what_is_held().await;
        held.hold(1, rows(&[1]));
        held.hold(2, rows(&[2]));
        let waiter = tokio::spawn({
            let held = Arc::clone(&held);
            async move { held.released_what_is_held().await }
        });
        tokio::task::yield_now().await;
        // A write held after the wait began is not waited for.
        held.hold(3, rows(&[3]));
        held.release_through(1);
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "position 2 is not released");
        held.release_through(2);
        waiter.await.expect("the wait ends");
        assert_eq!(positions(&held), vec![(3, 1)]);
    }

    #[test]
    fn the_tables_of_one_log_directory_share_its_rows() {
        let pool = pool();
        let dir = tempfile::tempdir().expect("directory");
        let other = tempfile::tempdir().expect("directory");
        let memory = || MemoryConsumer::new("held").register(&pool);
        let stager = HeldRows::of(dir.path(), memory);
        stager.hold(1, rows(&[1]));
        stager.hold(2, rows(&[2]));
        assert_eq!(
            positions(&HeldRows::of(dir.path(), memory)),
            vec![(1, 1), (2, 1)]
        );
        assert_eq!(positions(&HeldRows::of(other.path(), memory)), Vec::new());
        // A table that opens on what the dataset committed releases it for every table.
        let reopened = TableHeldRows::new(HeldRows::of(dir.path(), memory), 1, None);
        assert_eq!(positions(reopened.rows()), vec![(2, 1)]);
        assert_eq!(positions(&stager), vec![(2, 1)]);
        // Once no table and no stager of the dataset has them, the directory starts again.
        drop((stager, reopened));
        assert_eq!(pool.reserved(), 0);
        let again = HeldRows::of(dir.path(), memory);
        assert_eq!((again.held().0, positions(&again)), (0, Vec::new()));
        again.hold(1, rows(&[1]));
        assert_eq!(positions(&again), vec![(1, 1)]);
    }
}
