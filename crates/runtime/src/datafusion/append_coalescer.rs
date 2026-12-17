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

//! Group commit for concurrent appends to one accelerated dataset.
//!
//! A write to an accelerated dataset holds the dataset's accelerator write lock
//! for its whole length, so concurrent appends to one dataset are written one at
//! a time, and a small append pays the accelerator's fixed cost of a write for
//! few rows. An append (`DataFusion::write_data`) that finds another append to
//! the same dataset being written queues its rows here instead of waiting with
//! them. The queued append that next takes the dataset's turn writes a group of
//! queued appends, in queue order, as one append, and tells each member the
//! outcome. An append that finds none being written or queued is written at
//! once, exactly as it would be without the queue. Every other append to the
//! dataset queues, even one that cannot share a write (it is written in a group
//! of its own), so no append is written ahead of one queued before it.
//!
//! A group never holds two appends that share a value of the dataset's key
//! (`AcceleratedTable::append_group_key`): the first queued append that shares
//! one with an earlier member starts the next group, which is written after this
//! one. Inside a group, then, each key value comes from one append, so the
//! accelerator keeps and counts what it would for that append alone, and the
//! group stores what the appends would store written one after another in queue
//! order. Nothing about which rows are stored depends on the key being the one
//! the accelerator resolves: a key it does not resolve only splits groups more
//! often.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::{Schema, SchemaRef};
use arrow_row::{RowConverter, SortField};
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::error::DataFusionError;
use parking_lot::Mutex as ParkingMutex;
use tokio::sync::{OwnedRwLockReadGuard, oneshot};

use crate::accelerated::AppendGrouping;

/// The most rows one append may bring to a group. A larger append is written in
/// a group of its own, in queue order.
const MEMBER_MAX_ROWS: usize = 8_192;

/// The most bytes one append may bring to a group, as written ([`measure_append`]).
const MEMBER_MAX_BYTES: usize = 8 * 1024 * 1024;

/// The most rows of an append whose keys are encoded at once, so that encoding
/// them allocates little past what is left of its share of a group.
const KEY_CHUNK_ROWS: usize = 1_024;

/// What the queue keeps for each key of an append beside its bytes: its
/// pointer and length, and the set's control byte.
const KEY_OVERHEAD: usize = std::mem::size_of::<Box<[u8]>>() + 1;

/// The most rows one small group writes. A group always takes the append at
/// the head of the queue, so no append waits on a bound behind more than the
/// groups ahead of it.
///
/// A small group is what the accelerator of a dataset whose rows arrive only as
/// appends keeps inline for one write, to move into data files later, many
/// writes to a file. Every group of a keyed dataset is small: forming a group
/// looks up every key of each append in the keys the group already holds, and
/// adds them, while the queue is locked, and a small group keeps that to a few
/// milliseconds.
const SMALL_GROUP_MAX_ROWS: usize = 32_768;

/// The most bytes one small group writes, as written ([`measure_append`]). A
/// keyed group's keys are counted in them.
const SMALL_GROUP_MAX_BYTES: usize = 64 * 1024 * 1024;

/// The queued rows from which a dataset with no key writes a large group.
///
/// A dataset writes one group at a time. While appends queue faster than small
/// groups store them, the backlog grows; from this size it is written as one
/// group, which is the size of a data file and is stored as data files, so the
/// write's fixed cost (its commit, and for a store over a network its upload)
/// is paid once for all of it. A smaller backlog is still written in small
/// groups: stored as data files, it would leave a small file for each group,
/// and one for each partition key of each group, for compaction to merge.
const LARGE_GROUP_MIN_ROWS: usize = 262_144;

/// The queued bytes, as written, from which a dataset with no key writes a
/// large group ([`LARGE_GROUP_MIN_ROWS`]).
const LARGE_GROUP_MIN_BYTES: usize = 32 * 1024 * 1024;

/// The most rows one large group writes. Its bytes
/// ([`large_group_max_bytes`]) bound what one write holds in memory; this only
/// keeps a group of narrow rows from taking far more rows than a group of wide
/// ones.
const LARGE_GROUP_MAX_ROWS: usize = 1_048_576;

/// The most bytes one large group writes, as written, on a host with
/// `total_memory` bytes (its container's limit, where it has one): 1/64 of
/// them, between 64 MiB and 256 MiB.
///
/// It is what one write of a dataset holds in memory at once, beside its
/// encoded files, and every dataset with a backlog holds its own. A host of
/// 4 GiB or less keeps the bytes of a small group.
fn large_group_max_bytes(total_memory: u64) -> usize {
    const MEMORY_SHARE: u64 = 64;
    const CEILING: usize = 256 * 1024 * 1024;
    usize::try_from(total_memory / MEMORY_SHARE)
        .unwrap_or(CEILING)
        .clamp(SMALL_GROUP_MAX_BYTES, CEILING)
}

/// This host's memory ([`crate::resource_monitor::get_total_memory`]), read once.
static HOST_TOTAL_MEMORY: std::sync::LazyLock<u64> =
    std::sync::LazyLock::new(crate::resource_monitor::get_total_memory);

/// Which step of an insert failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InsertStage {
    /// Building the insert's plan.
    Plan,
    /// Running it.
    Execute,
}

/// An insert's failure, shareable by every append its rows came from.
#[derive(Debug, Clone)]
pub(crate) struct InsertFailure {
    pub(crate) stage: InsertStage,
    pub(crate) error: Arc<DataFusionError>,
}

impl InsertFailure {
    pub(crate) fn new(stage: InsertStage, error: DataFusionError) -> Self {
        Self {
            stage,
            error: Arc::new(error),
        }
    }

    /// The error, unwrapped when no other append shares it.
    pub(crate) fn into_error(self) -> DataFusionError {
        Arc::try_unwrap(self.error).unwrap_or_else(DataFusionError::Shared)
    }
}

/// What a queued append is told once its group's write returns.
pub(crate) type MemberOutcome = std::result::Result<(), InsertFailure>;

/// The key values an append's rows carry, which no other member of its group
/// may carry.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RowKeys {
    /// The dataset has no key: any appends may share a group.
    Unkeyed,
    /// The append is written in a group of its own, still in queue order: it is
    /// too large to share a write, or holds rows the accelerator refuses (see
    /// [`measure_append`]), which in a group would fail every member.
    Alone,
    /// The encoded key of each row.
    Keyed(HashSet<Box<[u8]>>),
}

/// An append's keys with its size as written ([`column_bytes`]), which bounds
/// the groups it may join; see [`measure_append`].
#[derive(Debug)]
pub(crate) struct MeasuredAppend {
    pub(crate) keys: RowKeys,
    pub(crate) bytes: usize,
}

/// A dataset's turn to write, taken without waiting.
pub(crate) enum FreeTurn {
    /// No append is queued: the append that took the turn is written at once,
    /// on its own.
    Idle(tokio::sync::OwnedMutexGuard<()>),
    /// Appends are queued, and were queued first: the append that took the turn
    /// queues behind them and, holding the turn, writes the groups ahead of it
    /// before its own, so it cannot overtake an earlier append of a key.
    Behind(tokio::sync::OwnedMutexGuard<()>),
}

/// The appends waiting for one dataset's turn to write.
pub(crate) struct AppendQueue {
    /// Held by the append to this dataset being written through this queue,
    /// alone or as a group, until its write returns.
    turn: Arc<tokio::sync::Mutex<()>>,
    pending: ParkingMutex<Pending>,
    /// Groups claimed from the queue, for tests to tell a shared write ran.
    groups: AtomicU64,
    /// Appends written as members of those groups.
    members: AtomicU64,
    /// Notified when a queued append is measured or withdrawn, for a turn
    /// waiting on an append at the head that is still being measured.
    changed: tokio::sync::Notify,
    /// The most bytes one large group writes ([`large_group_max_bytes`]).
    large_group_max_bytes: usize,
}

impl Default for AppendQueue {
    fn default() -> Self {
        Self::for_host_memory(*HOST_TOTAL_MEMORY)
    }
}

#[derive(Default)]
struct Pending {
    next_id: u64,
    appends: VecDeque<PendingAppend>,
}

struct PendingAppend {
    id: u64,
    /// The name the append's caller wrote to, for its follow-up work.
    table_reference: TableReference,
    provider: Arc<dyn TableProvider>,
    schema: SchemaRef,
    data: Arc<Vec<RecordBatch>>,
    rows: usize,
    /// Its keys and size, or `None` while it is still being measured: no group
    /// is formed past it until it is.
    measured: Option<MeasuredAppend>,
    /// The append's hold on the dataset's provider, released once its rows are
    /// written, as an append written alone releases it.
    rebind_guard: OwnedRwLockReadGuard<()>,
    claimed: oneshot::Sender<()>,
    outcome: oneshot::Sender<MemberOutcome>,
}

/// An append waiting in a dataset's queue.
///
/// Dropping it while its rows are still queued withdraws them, so they are never
/// written, as an append dropped while waiting for its turn is never written.
/// Once a group has claimed them, the group's write owns them and writes them
/// whether or not this handle is still alive.
pub(crate) struct QueuedAppend {
    queue: Arc<AppendQueue>,
    id: u64,
    /// Resolves when a group claims this append, whichever append leads it.
    pub(crate) claimed: oneshot::Receiver<()>,
    /// Resolves with this append's outcome once its group's write returns.
    pub(crate) outcome: oneshot::Receiver<MemberOutcome>,
}

impl Drop for QueuedAppend {
    fn drop(&mut self) {
        let withdrawn = {
            let mut pending = self.queue.pending.lock();
            pending
                .appends
                .iter()
                .position(|append| append.id == self.id)
                .and_then(|position| pending.appends.remove(position))
        };
        // Released outside the queue's lock: it hands the dataset's provider back
        // to a schema change that may be waiting for it.
        let was_queued = withdrawn.is_some();
        drop(withdrawn);
        if was_queued {
            // A turn waiting on this append, still being measured at the head
            // of the queue, need wait no more.
            self.queue.changed.notify_waiters();
        }
    }
}

/// Appends claimed from a queue to be written as one append, in queue order.
pub(crate) struct AppendGroup {
    pub(crate) provider: Arc<dyn TableProvider>,
    pub(crate) schema: SchemaRef,
    pub(crate) batches: Vec<RecordBatch>,
    pub(crate) rows: usize,
    /// Each member's own rows and name, in queue order, for the work that
    /// follows its committed write.
    pub(crate) members: Vec<MemberWrite>,
    /// The members' holds on the dataset's provider, to release once the group's
    /// write returns, as an append written alone releases its own.
    pub(crate) rebind_guards: Vec<OwnedRwLockReadGuard<()>>,
    pub(crate) completion: GroupCompletion,
}

/// One member's own write, as its caller made it.
pub(crate) struct MemberWrite {
    pub(crate) table_reference: TableReference,
    pub(crate) data: Arc<Vec<RecordBatch>>,
}

/// Delivers a group's outcome to each of its members.
///
/// Dropped without [`Self::complete`] (the group's write panicked), every member
/// is told its outcome is unknown.
pub(crate) struct GroupCompletion {
    outcomes: Vec<oneshot::Sender<MemberOutcome>>,
}

impl GroupCompletion {
    /// Tell every member the outcome of the group's write: each the same
    /// success, or each the same failure, so no member of a failed write is told
    /// it succeeded.
    pub(crate) fn complete(self, result: &MemberOutcome) {
        for outcome in self.outcomes {
            // A member that stopped waiting has no one to tell; its rows were
            // written with the group's.
            let _ = outcome.send(result.clone());
        }
    }
}

impl AppendQueue {
    /// The dataset's turn to write, if no append to it is being written through
    /// this queue now.
    pub(crate) fn try_take_turn(&self) -> Option<FreeTurn> {
        let turn = Arc::clone(&self.turn).try_lock_owned().ok()?;
        // Read while holding the turn. Only a turn holder claims appends, so an
        // append queued before this read is still queued and is seen here.
        if self.pending.lock().appends.is_empty() {
            Some(FreeTurn::Idle(turn))
        } else {
            Some(FreeTurn::Behind(turn))
        }
    }

    /// The dataset's turn to write, once the append holding it is written.
    pub(crate) async fn take_turn(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.turn).lock_owned().await
    }

    /// Queue an append's rows in their place before they are measured, so no
    /// later append overtakes them while they are; [`Self::fill`] gives them
    /// their measurement. No group forms past them until then, and a turn that
    /// finds them at the head waits for it ([`Self::changed`]).
    pub(crate) fn reserve(
        self: &Arc<Self>,
        table_reference: TableReference,
        provider: Arc<dyn TableProvider>,
        schema: SchemaRef,
        data: Arc<Vec<RecordBatch>>,
        rebind_guard: OwnedRwLockReadGuard<()>,
    ) -> QueuedAppend {
        let rows = data.iter().map(RecordBatch::num_rows).sum();
        let (claimed_tx, claimed_rx) = oneshot::channel();
        let (outcome_tx, outcome_rx) = oneshot::channel();
        let id = {
            let mut pending = self.pending.lock();
            let id = pending.next_id;
            pending.next_id = pending.next_id.wrapping_add(1);
            pending.appends.push_back(PendingAppend {
                id,
                table_reference,
                provider,
                schema,
                data,
                rows,
                measured: None,
                rebind_guard,
                claimed: claimed_tx,
                outcome: outcome_tx,
            });
            id
        };
        QueuedAppend {
            queue: Arc::clone(self),
            id,
            claimed: claimed_rx,
            outcome: outcome_rx,
        }
    }

    /// Give a reserved append its measurement, and wake a turn waiting on it.
    pub(crate) fn fill(&self, queued: &QueuedAppend, measured: MeasuredAppend) {
        {
            let mut pending = self.pending.lock();
            if let Some(append) = pending
                .appends
                .iter_mut()
                .find(|append| append.id == queued.id)
            {
                append.measured = Some(measured);
            }
        }
        self.changed.notify_waiters();
    }

    /// Whether `queued` is still waiting in the queue, unclaimed.
    pub(crate) fn is_queued(&self, queued: &QueuedAppend) -> bool {
        self.pending
            .lock()
            .appends
            .iter()
            .any(|append| append.id == queued.id)
    }

    /// Resolves once a queued append is measured or withdrawn. Enable it before
    /// [`Self::claim`] finds the head still being measured, so a measurement
    /// that lands between the two still wakes it.
    pub(crate) fn changed(&self) -> tokio::sync::futures::Notified<'_> {
        self.changed.notified()
    }

    /// Claim the group at the head of the queue for an append that holds the
    /// dataset's turn while `queued` is still waiting, or `None` when a group has
    /// already claimed `queued`.
    ///
    /// The group takes appends from the head while they go to the head's
    /// provider with the head's schema, share no key value with an append already
    /// taken, and fit the group's bounds. Those are a large group's when the
    /// head has no key and the appends it could take are a backlog the size of
    /// a data file ([`LARGE_GROUP_MIN_ROWS`]), and a small group's otherwise.
    /// It always takes the head, and it may
    /// stop before `queued`, which then waits for a later group. It takes
    /// nothing while the head is still being measured, and stops before a
    /// member that is, so appends are written in the order they were queued:
    /// `None` with `queued` still queued ([`Self::is_queued`]) means the head
    /// is still being measured.
    pub(crate) fn claim(&self, queued: &QueuedAppend) -> Option<AppendGroup> {
        let taken = {
            let mut pending = self.pending.lock();
            if !pending.appends.iter().any(|append| append.id == queued.id) {
                return None;
            }
            let MeasuredAppend {
                keys: mut group_keys,
                mut bytes,
            } = pending
                .appends
                .front_mut()
                .and_then(|head| head.measured.take())?;
            let head = pending.appends.pop_front()?;
            let mut rows = head.rows;
            let provider = Arc::clone(&head.provider);
            let schema = Arc::clone(&head.schema);
            // Whether the appends this group could take are a backlog the size
            // of a data file. The count stops once they are.
            let file_sized = |rows: usize, bytes: usize| {
                rows >= LARGE_GROUP_MIN_ROWS || bytes >= LARGE_GROUP_MIN_BYTES
            };
            let large = matches!(group_keys, RowKeys::Unkeyed) && {
                let (mut backlog_rows, mut backlog_bytes) = (rows, bytes);
                for next in &pending.appends {
                    if file_sized(backlog_rows, backlog_bytes) {
                        break;
                    }
                    let Some(next_measured) = next.measured.as_ref() else {
                        break;
                    };
                    let joins = matches!(next_measured.keys, RowKeys::Unkeyed)
                        && same_provider(&provider, &next.provider)
                        && (Arc::ptr_eq(&schema, &next.schema) || schema == next.schema);
                    if !joins {
                        break;
                    }
                    backlog_rows = backlog_rows.saturating_add(next.rows);
                    backlog_bytes = backlog_bytes.saturating_add(next_measured.bytes);
                }
                file_sized(backlog_rows, backlog_bytes)
            };
            let (max_rows, max_bytes) = if large {
                (LARGE_GROUP_MAX_ROWS, self.large_group_max_bytes)
            } else {
                (SMALL_GROUP_MAX_ROWS, SMALL_GROUP_MAX_BYTES)
            };
            let mut taken = vec![head];
            while let Some(next) = pending.appends.front() {
                let Some(next_measured) = next.measured.as_ref() else {
                    break;
                };
                let fits = rows.saturating_add(next.rows) <= max_rows
                    && bytes.saturating_add(next_measured.bytes) <= max_bytes;
                let same_table = same_provider(&provider, &next.provider)
                    && (Arc::ptr_eq(&schema, &next.schema) || schema == next.schema);
                let disjoint = match (&group_keys, &next_measured.keys) {
                    (RowKeys::Keyed(group), RowKeys::Keyed(keys)) => {
                        keys.iter().all(|key| !group.contains(key))
                    }
                    (RowKeys::Unkeyed, RowKeys::Unkeyed) => true,
                    // An append written alone shares a group with none, and one
                    // table's other appends are all keyed or all not.
                    _ => false,
                };
                if !fits || !same_table || !disjoint {
                    break;
                }
                let Some(mut next) = pending.appends.pop_front() else {
                    break;
                };
                rows = rows.saturating_add(next.rows);
                if let Some(MeasuredAppend {
                    keys,
                    bytes: next_bytes,
                }) = next.measured.take()
                {
                    bytes = bytes.saturating_add(next_bytes);
                    if let (RowKeys::Keyed(group), RowKeys::Keyed(keys)) = (&mut group_keys, keys) {
                        group.extend(keys);
                    }
                }
                taken.push(next);
            }
            taken
        };

        self.groups.fetch_add(1, Ordering::Relaxed);
        self.members
            .fetch_add(taken.len() as u64, Ordering::Relaxed);
        let provider = Arc::clone(&taken[0].provider);
        let schema = Arc::clone(&taken[0].schema);
        let mut rows = 0;
        let mut batches = Vec::with_capacity(taken.iter().map(|append| append.data.len()).sum());
        let mut members = Vec::with_capacity(taken.len());
        let mut outcomes = Vec::with_capacity(taken.len());
        let mut rebind_guards = Vec::with_capacity(taken.len());
        for append in taken {
            // A member that stopped waiting is written anyway: it was claimed.
            let _ = append.claimed.send(());
            rows += append.rows;
            batches.extend(append.data.iter().cloned());
            members.push(MemberWrite {
                table_reference: append.table_reference,
                data: append.data,
            });
            outcomes.push(append.outcome);
            rebind_guards.push(append.rebind_guard);
        }
        Some(AppendGroup {
            provider,
            schema,
            batches,
            rows,
            members,
            rebind_guards,
            completion: GroupCompletion { outcomes },
        })
    }

    /// A queue on a host with `total_memory` bytes, which sizes its large
    /// groups ([`large_group_max_bytes`]).
    fn for_host_memory(total_memory: u64) -> Self {
        Self {
            turn: Arc::default(),
            pending: ParkingMutex::default(),
            groups: AtomicU64::new(0),
            members: AtomicU64::new(0),
            changed: tokio::sync::Notify::new(),
            large_group_max_bytes: large_group_max_bytes(total_memory),
        }
    }

    /// How many appends wait, measured, to be claimed. One still being measured
    /// is not counted: no group takes it yet, so a caller that waits for this
    /// count before it lets a group form sees the appends that group can take.
    #[must_use]
    pub(crate) fn queued(&self) -> usize {
        self.pending
            .lock()
            .appends
            .iter()
            .filter(|append| append.measured.is_some())
            .count()
    }

    /// How many groups have been claimed, and how many appends they held.
    #[must_use]
    pub(crate) fn claimed(&self) -> (u64, u64) {
        (
            self.groups.load(Ordering::Relaxed),
            self.members.load(Ordering::Relaxed),
        )
    }
}

/// Whether two handles name the same provider.
fn same_provider(a: &Arc<dyn TableProvider>, b: &Arc<dyn TableProvider>) -> bool {
    std::ptr::eq(Arc::as_ptr(a).cast::<()>(), Arc::as_ptr(b).cast::<()>())
}

/// The key values `data` brings to a group, with its size as written, counted
/// once for both: [`RowKeys::Alone`] when it is too large to share a write or
/// [`member_keys`] finds rows it cannot group. It is sized as the accelerator
/// writes it to `table` ([`as_written`]), so a column the table widens counts
/// at its width and one the append lacks as the nulls written for it. Each
/// column is sized before it is converted or its nulls are made, and an append
/// is written alone as soon as it passes a member's share, so measuring one
/// never allocates or walks much more than that share. An append written alone
/// before it is sized, because it has more rows than a member may bring, it
/// passes a member's share, or a batch does not convert, is counted larger
/// than any group, which it never joins.
pub(crate) fn measure_append(
    grouping: &AppendGrouping,
    table: &Schema,
    data: &[RecordBatch],
) -> MeasuredAppend {
    let alone = || MeasuredAppend {
        keys: RowKeys::Alone,
        bytes: usize::MAX,
    };
    let rows: usize = data.iter().map(RecordBatch::num_rows).sum();
    if rows > MEMBER_MAX_ROWS {
        return alone();
    }
    let mut written = Vec::with_capacity(data.len());
    let mut bytes = 0_usize;
    for batch in data {
        let Some((batch, size)) = as_written(table, batch, MEMBER_MAX_BYTES.saturating_sub(bytes))
        else {
            return alone();
        };
        bytes = bytes.saturating_add(size);
        written.push(batch);
    }
    let (keys, key_bytes) = member_keys(grouping, &written, MEMBER_MAX_BYTES.saturating_sub(bytes))
        .unwrap_or((RowKeys::Alone, 0));
    MeasuredAppend {
        keys,
        bytes: bytes.saturating_add(key_bytes),
    }
}

/// The encoded value of `grouping.key` in each row of `data`, to keep appends
/// that share one out of a group, or `None` when the append cannot join a group
/// and is written alone because one of its rows would fail the write, and in a
/// group would fail every member, or because checking it would cost more than
/// its share of a group: a batch does not convert to `table`, the schema the
/// accelerator converts every batch it writes to ([`as_written`]); a column of
/// `grouping.non_null` is missing or holds a null, which the accelerator
/// refuses; the partition key fails on a row ([`computes_partition_key`]); or a
/// key column is dictionary-encoded, whose values encoding the key copies once
/// per row, past what [`column_bytes`] counts; or its keys pass `budget`. The
/// keys are read from the rows as written, with the bytes the queue keeps for
/// them. They are encoded [`KEY_CHUNK_ROWS`] rows at a time, each chunk and the
/// keys kept from it counted against `budget` as they are made, so encoding the
/// keys of an append written alone for its keys allocates little past it.
fn member_keys(
    grouping: &AppendGrouping,
    data: &[RecordBatch],
    budget: usize,
) -> Option<(RowKeys, usize)> {
    let Some(schema) = data.first().map(RecordBatch::schema) else {
        return Some(if grouping.key.is_empty() {
            (RowKeys::Unkeyed, 0)
        } else {
            (RowKeys::Keyed(HashSet::new()), 0)
        });
    };
    let schema = &schema;
    if data.iter().any(|batch| batch.schema() != *schema) {
        return None;
    }
    let non_null = grouping
        .non_null
        .iter()
        .map(|column| schema.index_of(column).ok())
        .collect::<Option<Vec<usize>>>()?;
    if data.iter().any(|batch| {
        non_null
            .iter()
            .any(|&index| batch.column(index).null_count() > 0)
    }) {
        return None;
    }
    if !computes_partition_key(&grouping.partition_key, schema, data) {
        return None;
    }
    if grouping.key.is_empty() {
        return Some((RowKeys::Unkeyed, 0));
    }
    let indices = grouping
        .key
        .iter()
        .map(|column| schema.index_of(column).ok())
        .collect::<Option<Vec<usize>>>()?;
    if indices.iter().any(|&index| {
        matches!(
            schema.field(index).data_type(),
            arrow::datatypes::DataType::Dictionary(_, _)
        )
    }) {
        return None;
    }
    let converter = RowConverter::new(
        indices
            .iter()
            .map(|&index| SortField::new(schema.field(index).data_type().clone()))
            .collect(),
    )
    .ok()?;
    let mut left = budget;
    let mut keys = HashSet::with_capacity(data.iter().map(RecordBatch::num_rows).sum());
    for batch in data {
        let mut start = 0;
        while start < batch.num_rows() {
            let len = KEY_CHUNK_ROWS.min(batch.num_rows() - start);
            let columns: Vec<ArrayRef> = indices
                .iter()
                .map(|&index| batch.column(index).slice(start, len))
                .collect();
            if columns.iter().any(|column| column.null_count() > 0) {
                return None;
            }
            let rows = converter.convert_columns(&columns).ok()?;
            if rows.size() > left {
                return None;
            }
            for row in &rows {
                let key = Box::<[u8]>::from(row.as_ref());
                let kept = key.len().saturating_add(KEY_OVERHEAD);
                if keys.insert(key) {
                    left = left.checked_sub(kept)?;
                }
            }
            start += len;
        }
    }
    Some((RowKeys::Keyed(keys), budget.saturating_sub(left)))
}

/// The bytes a column brings to a group, as the accelerator writes them: its
/// buffers, and for strings or binary values held as views, at any depth, its
/// values laid out once per row, as the table stores them. A view may share
/// its bytes with every row, so its buffers can be a small part of what the
/// write holds. `None` once either passes `budget`: its views are walked only
/// once its buffers are within it.
fn column_bytes(column: &ArrayRef, budget: usize) -> Option<usize> {
    let buffers = column.get_array_memory_size();
    let left = budget.checked_sub(buffers)?;
    let views = view_value_bytes(column);
    (views <= left).then_some(buffers.saturating_add(views))
}

/// About the bytes of a column of `rows` nulls of `data_type`, as
/// [`arrow::array::new_null_array`] makes it, counted without making it.
fn null_column_bytes(data_type: &arrow::datatypes::DataType, rows: usize) -> usize {
    use arrow::datatypes::DataType;
    let width = |width: i32| usize::try_from(width).unwrap_or(usize::MAX);
    let offsets = |width: usize| rows.saturating_add(1).saturating_mul(width);
    let bytes = match data_type {
        DataType::Null => 0,
        DataType::Boolean => rows.div_ceil(8),
        DataType::Utf8 | DataType::Binary | DataType::List(_) | DataType::Map(_, _) => offsets(4),
        DataType::LargeUtf8 | DataType::LargeBinary | DataType::LargeList(_) => offsets(8),
        DataType::Utf8View | DataType::BinaryView => rows.saturating_mul(16),
        DataType::FixedSizeBinary(size) => rows.saturating_mul(width(*size)),
        DataType::FixedSizeList(field, size) => {
            null_column_bytes(field.data_type(), rows.saturating_mul(width(*size)))
        }
        DataType::Struct(fields) => fields
            .iter()
            .map(|field| null_column_bytes(field.data_type(), rows))
            .fold(0, usize::saturating_add),
        DataType::Dictionary(keys, _) => null_column_bytes(keys, rows),
        other => rows.saturating_mul(other.primitive_width().unwrap_or(16)),
    };
    bytes.saturating_add(rows.div_ceil(8))
}

/// The bytes of the string or binary values `column` holds as views, in it or
/// in a struct, list, map, dictionary or other array it nests them in, counted
/// once per row that holds them; zero when it holds none. A list or map counts
/// the values its rows cover; a union, list view or run-end encoded array every
/// value its children hold, once.
fn view_value_bytes(column: &ArrayRef) -> usize {
    use arrow::array::AsArray;
    use arrow::datatypes::DataType;
    if !holds_views(column.data_type()) {
        return 0;
    }
    let lengths = match column.data_type() {
        DataType::Utf8View => column.as_string_view().lengths().map(u64::from).sum(),
        DataType::BinaryView => column.as_binary_view().lengths().map(u64::from).sum(),
        DataType::Struct(_) => columns_view_bytes(column.as_struct().columns()),
        DataType::List(_) => {
            let list = column.as_list::<i32>();
            let (start, len) = offset_range(list.value_offsets());
            sized(view_value_bytes(&list.values().slice(start, len)))
        }
        DataType::LargeList(_) => {
            let list = column.as_list::<i64>();
            let (start, len) = offset_range(list.value_offsets());
            sized(view_value_bytes(&list.values().slice(start, len)))
        }
        DataType::FixedSizeList(_, _) => {
            sized(view_value_bytes(column.as_fixed_size_list().values()))
        }
        DataType::Map(_, _) => {
            let map = column.as_map();
            let (start, len) = offset_range(map.value_offsets());
            columns_view_bytes(map.entries().slice(start, len).columns())
        }
        DataType::Dictionary(_, _) => dictionary_view_bytes(column),
        // Unions, list views and run-end encoded arrays: every value their
        // children hold, once.
        _ => column
            .to_data()
            .child_data()
            .iter()
            .map(|child| sized(view_value_bytes(&arrow::array::make_array(child.clone()))))
            .fold(0, u64::saturating_add),
    };
    usize::try_from(lengths).unwrap_or(usize::MAX)
}

/// [`view_value_bytes`] of each of `columns`, summed.
fn columns_view_bytes(columns: &[ArrayRef]) -> u64 {
    columns
        .iter()
        .map(|column| sized(view_value_bytes(column)))
        .fold(0, u64::saturating_add)
}

/// [`view_value_bytes`] of a dictionary `column`, counted once per row that
/// holds its values: a string or binary value once for each key that points
/// at it, read from the key and view buffers as they are, and nested values
/// once each.
fn dictionary_view_bytes(column: &ArrayRef) -> u64 {
    use arrow::array::{AsArray, downcast_dictionary_array};
    use arrow::datatypes::DataType;
    downcast_dictionary_array!(
        column => {
            let values = column.values();
            let views = match values.data_type() {
                DataType::Utf8View => values.as_string_view().views(),
                DataType::BinaryView => values.as_binary_view().views(),
                _ => return sized(view_value_bytes(values)),
            };
            column
                .keys()
                .iter()
                .map(|key| {
                    key.and_then(arrow::datatypes::ArrowNativeType::to_usize)
                        .and_then(|key| views.get(key))
                        // A view's low 32 bits are its value's length.
                        .map_or(0, |view| {
                            u64::try_from(view & u128::from(u32::MAX)).unwrap_or(0)
                        })
                })
                .fold(0, u64::saturating_add)
        }
        _ => 0
    )
}

/// The start and length of the child values a list's or map's offsets cover.
fn offset_range<O: arrow::array::OffsetSizeTrait>(offsets: &[O]) -> (usize, usize) {
    let bound = |offset: Option<&O>| offset.and_then(|offset| offset.to_usize()).unwrap_or(0);
    let start = bound(offsets.first());
    (start, bound(offsets.last()).saturating_sub(start))
}

/// `bytes` as a `u64`, saturating.
fn sized(bytes: usize) -> u64 {
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

/// Whether `data_type` holds strings or binary values as views, at any depth.
fn holds_views(data_type: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType;
    match data_type {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => holds_views(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| holds_views(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| holds_views(field.data_type())),
        DataType::Dictionary(_, values) => holds_views(values),
        DataType::RunEndEncoded(_, values) => holds_views(values.data_type()),
        _ => false,
    }
}

/// `batch` as the accelerator writes it to `table`, with the bytes it brings to
/// a group, for the checks an append takes before it joins one, without copying
/// its values; or `None` when one of its values would fail the write's
/// conversion, the check cannot tell without copying them, or its bytes pass
/// `budget`. A group holds the batch as it came and the write converts it, so a
/// converted column counts both as it came and as written, and a missing one as
/// its nulls, each with the memory of its arrays. Each column is counted before
/// it is converted or its nulls are made, so a batch that passes `budget`
/// allocates little past it.
///
/// A column of the table's type is kept as it is, as is one whose type differs
/// only in allowing nulls the table's allows too, which the write relabels. A
/// fixed-width column of another type, such as a decimal of another precision
/// or a timestamp of another unit, is converted, which costs no more than the
/// column, and a value the conversion refuses fails the check. A string or
/// binary column of another layout, such as `Utf8View` for `Utf8`, is kept as
/// it is: converting it copies every value, as many times as rows share it, and
/// it is counted at its size as written, far below what 32-bit offsets hold. A column the append lacks is written as nulls. A null
/// in a NOT NULL column, or a column of any other type to convert, fails the
/// check.
fn as_written(table: &Schema, batch: &RecordBatch, budget: usize) -> Option<(RecordBatch, usize)> {
    fn spend(left: &mut usize, bytes: usize) -> Option<()> {
        *left = left.checked_sub(bytes)?;
        Some(())
    }
    let rows = batch.num_rows();
    let mut left = budget;
    let mut fields = Vec::with_capacity(table.fields().len());
    let mut columns = Vec::with_capacity(table.fields().len());
    for field in table.fields() {
        let Some(column) = batch.column_by_name(field.name()) else {
            if !field.is_nullable() {
                return None;
            }
            let estimate = null_column_bytes(field.data_type(), rows);
            spend(&mut left, estimate)?;
            let nulls = arrow::array::new_null_array(field.data_type(), rows);
            spend(
                &mut left,
                nulls.get_array_memory_size().saturating_sub(estimate),
            )?;
            fields.push(arrow::datatypes::Field::new(
                field.name(),
                field.data_type().clone(),
                true,
            ));
            columns.push(nulls);
            continue;
        };
        if !field.is_nullable() && column.null_count() > 0 {
            return None;
        }
        let written = if column.data_type() == field.data_type()
            || same_layout_family(column.data_type(), field.data_type())
            || arrow_tools::record_batch::is_nullability_relaxing_relabel(
                column.data_type(),
                field.data_type(),
            ) {
            let bytes = column_bytes(column, left)?;
            spend(&mut left, bytes)?;
            // A string or binary column the write lays out anew takes new
            // offsets or views beside the values already counted.
            if same_layout_family(column.data_type(), field.data_type())
                && column.data_type() != field.data_type()
            {
                spend(&mut left, null_column_bytes(field.data_type(), rows))?;
            }
            Arc::clone(column)
        } else if let (Some(_), Some(width)) = (
            column.data_type().primitive_width(),
            field.data_type().primitive_width(),
        ) {
            let came = column_bytes(column, left)?;
            spend(&mut left, came)?;
            let estimate = rows.saturating_mul(width).saturating_add(rows.div_ceil(8));
            spend(&mut left, estimate)?;
            let converted = arrow::compute::cast_with_options(
                column,
                field.data_type(),
                &arrow::compute::CastOptions {
                    safe: false,
                    ..arrow::compute::CastOptions::default()
                },
            )
            .ok()?;
            spend(
                &mut left,
                converted.get_array_memory_size().saturating_sub(estimate),
            )?;
            converted
        } else {
            return None;
        };
        fields.push(arrow::datatypes::Field::new(
            field.name(),
            written.data_type().clone(),
            true,
        ));
        columns.push(written);
    }
    let written = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        columns,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .ok()?;
    Some((written, budget.saturating_sub(left)))
}

/// Whether `a` and `b` hold the same values in different layouts: both
/// strings or both binary, with 32-bit, 64-bit or view offsets.
fn same_layout_family(a: &arrow::datatypes::DataType, b: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType::{Binary, BinaryView, LargeBinary, LargeUtf8, Utf8, Utf8View};
    matches!(
        (a, b),
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View)
            | (
                Binary | LargeBinary | BinaryView,
                Binary | LargeBinary | BinaryView
            )
    )
}

/// Whether a group may compute the partition key `expr` for an append before
/// the append joins it: a key whose value for a row is no larger than a fixed
/// width or the row's own value, so computing it on the caller is cheap and
/// bounded. That is a column, `date_trunc` with a literal unit over a
/// timestamp, or `bucket` with a literal count, of such a key. Any other
/// expression, such as one whose output can grow past its input or whose result
/// depends on its input's type rather than its value, is not computed there.
pub(crate) fn partition_key_is_bounded(
    expr: &datafusion::logical_expr::Expr,
    schema: &datafusion::common::DFSchema,
) -> bool {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{Expr, ExprSchemable};
    match expr {
        Expr::Column(_) => true,
        Expr::Alias(alias) => partition_key_is_bounded(&alias.expr, schema),
        Expr::ScalarFunction(function) => match (function.func.name(), function.args.as_slice()) {
            ("date_trunc", [Expr::Literal(unit, _), value]) => {
                matches!(
                    unit,
                    ScalarValue::Utf8(Some(_))
                        | ScalarValue::Utf8View(Some(_))
                        | ScalarValue::LargeUtf8(Some(_))
                ) && matches!(
                    value.get_type(schema),
                    Ok(arrow::datatypes::DataType::Timestamp(_, _))
                ) && partition_key_is_bounded(value, schema)
            }
            ("bucket", [Expr::Literal(count, _), value]) => {
                count.data_type().is_integer()
                    && !count.is_null()
                    && partition_key_is_bounded(value, schema)
            }
            _ => false,
        },
        _ => false,
    }
}

/// Whether every expression of `partition_key` computes a value for every row
/// of `data`, as the accelerator does for each row it writes: planned over
/// `schema`, the columns it writes, with the default execution properties, as
/// the write plans them. One that cannot be planned over them counts as
/// failing. True when there is no partition key.
fn computes_partition_key(
    partition_key: &[datafusion::logical_expr::Expr],
    schema: &SchemaRef,
    data: &[RecordBatch],
) -> bool {
    if partition_key.is_empty() {
        return true;
    }
    let Ok(df_schema) = datafusion::common::DFSchema::try_from(Arc::clone(schema)) else {
        return false;
    };
    let props = datafusion::execution::context::ExecutionProps::new();
    let planning =
        datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default();
    let Ok(exprs) = partition_key
        .iter()
        .map(|expr| {
            datafusion::physical_expr::create_physical_expr(expr, &df_schema, &props, &planning)
        })
        .collect::<Result<Vec<_>, _>>()
    else {
        return false;
    };
    data.iter().all(|batch| {
        exprs.iter().all(|expr| {
            expr.evaluate(batch)
                .and_then(|value| value.into_array(batch.num_rows()))
                .is_ok()
        })
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::catalog::TableProvider;
    use datafusion::common::TableReference;
    use datafusion::datasource::MemTable;
    use datafusion::error::DataFusionError;

    use super::{
        AppendQueue, FreeTurn, InsertFailure, InsertStage, MeasuredAppend, QueuedAppend, RowKeys,
        large_group_max_bytes, measure_append,
    };
    use crate::accelerated::AppendGrouping;

    fn row_keys(grouping: &AppendGrouping, table: &Schema, data: &[RecordBatch]) -> RowKeys {
        measure_append(grouping, table, data).keys
    }

    /// Partition keys a group computes before an append joins are bounded in
    /// what they allocate; any other expression is not computed there, so a
    /// dataset partitioned by one writes each append alone.
    #[test]
    fn only_bounded_partition_keys_are_computed_before_an_append_joins() {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(
            runtime_datafusion_udfs::bucket::Bucket::new(),
        ));
        let schema = datafusion::common::DFSchema::try_from(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new(
                "at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
                false,
            ),
            Field::new("s", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]))
        .expect("schema");
        let bounded = |sql: &str| {
            let partition = runtime_table_partition::expression::partition_by_expressions(
                &[spicepod::partitioning::PartitionedBy {
                    name: "key".to_string(),
                    expression: sql.to_string(),
                }],
                &ctx,
                &schema,
            )
            .unwrap_or_else(|error| panic!("parse '{sql}': {error}"));
            super::partition_key_is_bounded(&partition[0].expression, &schema)
        };
        for sql in [
            "s",
            "v",
            "date_trunc('hour', ts)",
            "date_trunc('day', at)",
            "bucket(16, s)",
            "bucket(8, date_trunc('day', ts))",
        ] {
            assert!(bounded(sql), "'{sql}' is computed before an append joins");
        }
        for sql in [
            "1000 / v",
            "CAST(s AS BIGINT)",
            "repeat(s, 65536)",
            "upper(s)",
            "arrow_typeof(s)",
        ] {
            assert!(
                !bounded(sql),
                "'{sql}' is not computed before an append joins"
            );
        }
    }

    /// A table of `id`, `value` and a string `s`.
    fn table_with_strings() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("value", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
        ]))
    }

    /// `rows` rows whose `s` is one string of `bytes` bytes, stored once and
    /// viewed by every row.
    fn shared_string_batch(rows: usize, bytes: usize) -> RecordBatch {
        let text = "x".repeat(bytes);
        let mut strings = arrow::array::StringViewBuilder::new().with_deduplicate_strings();
        for _ in 0..rows {
            strings.append_value(&text);
        }
        let ids: Vec<i64> = (0..i64::try_from(rows).expect("rows")).collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("value", DataType::Int64, false),
                Field::new("s", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Int64Array::from(ids)),
                Arc::new(strings.finish()),
            ],
        )
        .expect("batch")
    }

    /// How `row_keys` lets an append join a group, without its keys, which
    /// may be large: `alone`, `unkeyed`, or `keyed`.
    fn kind_of_keys(key: &[&str], table: &SchemaRef, data: &[RecordBatch]) -> &'static str {
        let grouping = AppendGrouping {
            key: key.iter().map(ToString::to_string).collect(),
            non_null: key.iter().map(ToString::to_string).collect(),
            partition_key: Arc::from([]),
        };
        match row_keys(&grouping, table, data) {
            RowKeys::Alone => "alone",
            RowKeys::Unkeyed => "unkeyed",
            RowKeys::Keyed(_) => "keyed",
        }
    }

    /// An append's strings are counted at their size as written, which for
    /// views a row shares is far more than their buffers, and checked against
    /// the table's schema without copying them: an append whose strings, laid
    /// out as the table stores them, exceed its share of a group is written
    /// alone, and one whose strings fit joins a group, keyed or not.
    #[test]
    fn an_append_is_sized_as_written_without_copying_its_strings() {
        const ROWS: usize = 8_192;
        let table = table_with_strings();
        let fitting = vec![shared_string_batch(ROWS, 256)];
        assert_eq!(
            kind_of_keys(&[], &table, &fitting),
            "unkeyed",
            "rows whose strings fit its share join a group"
        );
        assert_eq!(
            kind_of_keys(&["id", "s"], &table, &fitting),
            "keyed",
            "and carry their keys into it"
        );
        let shared = vec![shared_string_batch(ROWS, 64 * 1024)];
        assert!(
            shared
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                < super::MEMBER_MAX_BYTES,
            "premise: the append's buffers are within its share of a group"
        );
        assert_eq!(
            kind_of_keys(&[], &table, &shared),
            "alone",
            "an append whose strings, laid out as written, exceed its share of a group is written alone"
        );
        assert_eq!(
            kind_of_keys(&["id", "s"], &table, &shared),
            "alone",
            "keyed or not"
        );
    }

    /// Views nested in a struct, a list, a map or a dictionary are counted at
    /// their size as written too, once per row that holds them: an append whose
    /// nested strings, laid out as the table stores them, exceed its share of a
    /// group is written alone, as one whose top-level strings do, and one whose
    /// nested strings fit joins a group. A sliced list counts only the values
    /// its rows cover.
    #[test]
    fn an_append_is_sized_as_written_with_its_nested_strings() {
        use arrow::array::{
            Array, ArrayRef, DictionaryArray, Int32Array, ListArray, MapArray, StringViewArray,
            StructArray,
        };
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::Fields;

        const ROWS: usize = 8_192;
        const SLICED: usize = 64;
        let shared = |bytes: usize| -> ArrayRef {
            let text = "x".repeat(bytes);
            let mut strings = arrow::array::StringViewBuilder::new().with_deduplicate_strings();
            for _ in 0..ROWS {
                strings.append_value(&text);
            }
            Arc::new(strings.finish())
        };
        let one_per_row = || OffsetBuffer::<i32>::from_lengths(std::iter::repeat_n(1, ROWS));
        let in_struct = |strings: ArrayRef| -> ArrayRef {
            Arc::new(StructArray::new(
                Fields::from(vec![Field::new("s", DataType::Utf8View, true)]),
                vec![strings],
                None,
            ))
        };
        let in_list = |strings: ArrayRef| -> ArrayRef {
            Arc::new(ListArray::new(
                Arc::new(Field::new_list_field(DataType::Utf8View, true)),
                one_per_row(),
                strings,
                None,
            ))
        };
        let in_map = |strings: ArrayRef| -> ArrayRef {
            let entries = StructArray::new(
                Fields::from(vec![
                    Field::new("keys", DataType::Utf8View, false),
                    Field::new("values", DataType::Utf8View, true),
                ]),
                vec![Arc::new(StringViewArray::from(vec!["k"; ROWS])), strings],
                None,
            );
            Arc::new(MapArray::new(
                Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                one_per_row(),
                entries,
                None,
                false,
            ))
        };
        // Every row's key points at the one value.
        let in_dictionary = |strings: ArrayRef| -> ArrayRef {
            Arc::new(DictionaryArray::<arrow::datatypes::Int32Type>::new(
                Int32Array::from(vec![0; ROWS]),
                strings.slice(0, 1),
            ))
        };
        let nestings: [(&str, &dyn Fn(ArrayRef) -> ArrayRef); 4] = [
            ("struct", &in_struct),
            ("list", &in_list),
            ("map", &in_map),
            ("dictionary", &in_dictionary),
        ];
        let mut kinds = Vec::with_capacity(nestings.len());
        for (nesting, nest) in nestings {
            let batch = |bytes: usize| {
                let nested = nest(shared(bytes));
                let ids: Vec<i64> = (0..i64::try_from(ROWS).expect("rows")).collect();
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("id", DataType::Int64, true),
                        Field::new("value", DataType::Int64, false),
                        Field::new("n", nested.data_type().clone(), true),
                    ])),
                    vec![
                        Arc::new(Int64Array::from(ids.clone())),
                        Arc::new(Int64Array::from(ids)),
                        nested,
                    ],
                )
                .expect("batch")
            };
            let fitting = vec![batch(256)];
            let table = fitting[0].schema();
            let shared = vec![batch(64 * 1024)];
            assert!(
                shared
                    .iter()
                    .map(RecordBatch::get_array_memory_size)
                    .sum::<usize>()
                    < super::MEMBER_MAX_BYTES,
                "{nesting}: premise: the append's buffers are within its share of a group"
            );
            kinds.push((
                nesting,
                kind_of_keys(&[], &table, &fitting),
                kind_of_keys(&[], &table, &shared),
            ));
        }
        assert_eq!(
            kinds,
            [
                ("struct", "unkeyed", "alone"),
                ("list", "unkeyed", "alone"),
                ("map", "unkeyed", "alone"),
                ("dictionary", "unkeyed", "alone"),
            ],
            "rows whose nested strings fit join a group; an append whose nested strings, laid out as written, exceed its share of a group is written alone"
        );

        // 64 rows of a list whose child holds 8,192 values of 64 KiB: its rows
        // cover 4 MiB of them, within its share.
        let list = in_list(shared(64 * 1024)).slice(0, SLICED);
        let ids: Vec<i64> = (0..i64::try_from(SLICED).expect("rows")).collect();
        let sliced = vec![
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, true),
                    Field::new("value", DataType::Int64, false),
                    Field::new("n", list.data_type().clone(), true),
                ])),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(Int64Array::from(ids)),
                    list,
                ],
            )
            .expect("batch"),
        ];
        assert_eq!(
            kind_of_keys(&[], &sliced[0].schema(), &sliced),
            "unkeyed",
            "a sliced list counts only the values its rows cover"
        );
    }

    /// An append is sized as the accelerator writes it to the table: a column
    /// the table widens counts at the table's width, and a nullable column the
    /// append lacks counts as the nulls written for it. Either can take an
    /// append whose own buffers fit its share of a group past it.
    #[test]
    fn an_append_is_sized_as_the_table_writes_its_columns() {
        const ROWS: usize = 8_192;
        const COLUMNS: usize = 200;
        let names: Vec<String> = (0..COLUMNS).map(|column| format!("c{column}")).collect();
        let table_of = |data_type: &DataType| -> SchemaRef {
            Arc::new(Schema::new(
                names
                    .iter()
                    .map(|name| Field::new(name, data_type.clone(), true))
                    .collect::<Vec<_>>(),
            ))
        };
        let narrow = vec![
            RecordBatch::try_new(
                table_of(&DataType::Int32),
                names
                    .iter()
                    .map(|_| {
                        Arc::new(arrow::array::Int32Array::from(vec![1; ROWS]))
                            as arrow::array::ArrayRef
                    })
                    .collect(),
            )
            .expect("batch"),
        ];
        assert!(
            narrow
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                < super::MEMBER_MAX_BYTES,
            "premise: the append's buffers are within its share of a group"
        );
        let mut sparse_fields = vec![Field::new("c0", DataType::Int32, true)];
        sparse_fields.extend(
            names
                .iter()
                .skip(1)
                .map(|name| Field::new(name, DataType::Int64, true)),
        );
        let sparse: SchemaRef = Arc::new(Schema::new(sparse_fields));
        let one_column = vec![
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, true)])),
                vec![Arc::new(arrow::array::Int32Array::from(vec![1; ROWS]))],
            )
            .expect("batch"),
        ];
        assert_eq!(
            [
                kind_of_keys(&[], &table_of(&DataType::Int32), &narrow),
                kind_of_keys(&[], &table_of(&DataType::Int64), &narrow),
                kind_of_keys(&[], &sparse, &one_column),
            ],
            ["unkeyed", "alone", "alone"],
            "as stored it fits; widened to 64 bits, or with 199 columns of nulls written for it, it does not"
        );
    }

    /// A string column the write lays out anew counts its new offsets or views
    /// as well: empty strings that fit a member's share as they come pass it
    /// once given a view each, so the append is written alone into a table of
    /// views and joins a group in one of offsets.
    #[test]
    fn an_append_counts_the_layout_its_strings_are_written_in() {
        const ROWS: usize = 4_096;
        const COLUMNS: usize = 400;
        let names: Vec<String> = (0..COLUMNS).map(|column| format!("s{column}")).collect();
        let table_of = |data_type: &DataType| -> SchemaRef {
            Arc::new(Schema::new(
                names
                    .iter()
                    .map(|name| Field::new(name, data_type.clone(), true))
                    .collect::<Vec<_>>(),
            ))
        };
        let strings = vec![
            RecordBatch::try_new(
                table_of(&DataType::Utf8),
                names
                    .iter()
                    .map(|_| {
                        Arc::new(arrow::array::StringArray::from(vec![""; ROWS]))
                            as arrow::array::ArrayRef
                    })
                    .collect(),
            )
            .expect("batch"),
        ];
        assert!(
            strings
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                < super::MEMBER_MAX_BYTES,
            "premise: the append's buffers are within its share of a group"
        );
        assert_eq!(
            [
                kind_of_keys(&[], &table_of(&DataType::Utf8), &strings),
                kind_of_keys(&[], &table_of(&DataType::Utf8View), &strings),
            ],
            ["unkeyed", "alone"],
            "written with offsets it fits; given a view each it does not"
        );
    }

    /// An append's keys count within its share of a group, as the queue keeps
    /// them: rows whose wide composite key encodes past that share, though
    /// their columns are small, are written alone, and the same rows keyed by
    /// a narrow key join a group, keyed.
    #[test]
    fn an_append_whose_keys_pass_its_share_is_written_alone() {
        const ROWS: usize = 8_192;
        const COLUMNS: usize = 1_024;
        // Distinct rows: the first 13 columns spell out each row's number.
        const SPELLED: usize = 13;
        let names: Vec<String> = (0..COLUMNS).map(|column| format!("b{column}")).collect();
        let table: SchemaRef = Arc::new(Schema::new(
            names
                .iter()
                .map(|name| Field::new(name, DataType::Boolean, false))
                .collect::<Vec<_>>(),
        ));
        let data = vec![
            RecordBatch::try_new(
                Arc::clone(&table),
                (0..COLUMNS)
                    .map(|column| {
                        Arc::new(arrow::array::BooleanArray::from(
                            (0..ROWS)
                                .map(|row| (row >> (column % SPELLED)) & 1 == 1)
                                .collect::<Vec<_>>(),
                        )) as arrow::array::ArrayRef
                    })
                    .collect(),
            )
            .expect("batch"),
        ];
        assert!(
            data.iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>()
                < super::MEMBER_MAX_BYTES,
            "premise: the append's buffers are within its share of a group"
        );
        let wide: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_eq!(
            [
                kind_of_keys(&wide[..SPELLED], &table, &data),
                kind_of_keys(&wide, &table, &data),
            ],
            ["keyed", "alone"],
            "a narrow key fits its share; one encoding two bytes for each of 1,024 columns in every row does not"
        );
    }

    /// An append whose key has a dictionary-encoded column is written alone:
    /// encoding the key copies the column's values once per row, which its
    /// size does not count. A dictionary column outside the key does not keep
    /// it out.
    #[test]
    fn an_append_with_a_dictionary_key_is_written_alone() {
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let table: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("value", DataType::Int64, false),
            Field::new("s", dictionary, true),
        ]));
        let strings: arrow::array::DictionaryArray<arrow::datatypes::Int32Type> =
            ["a", "b", "a"].into_iter().collect();
        let data = vec![
            RecordBatch::try_new(
                Arc::clone(&table),
                vec![
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                    Arc::new(Int64Array::from(vec![10, 20, 30])),
                    Arc::new(strings),
                ],
            )
            .expect("batch"),
        ];
        assert_eq!(kind_of_keys(&["id", "s"], &table, &data), "alone");
        assert_eq!(
            kind_of_keys(&["id"], &table, &data),
            "keyed",
            "a dictionary column outside the key keeps no append out"
        );
    }

    fn grouping(key: &[&str], non_null: &[&str]) -> AppendGrouping {
        AppendGrouping {
            key: key.iter().map(ToString::to_string).collect(),
            non_null: non_null.iter().map(ToString::to_string).collect(),
            partition_key: Arc::from([]),
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn batch(rows: &[(Option<i64>, i64)]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch")
    }

    fn provider() -> Arc<dyn TableProvider> {
        Arc::new(MemTable::try_new(schema(), vec![vec![]]).expect("mem table"))
    }

    fn values(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("value column")
                    .values()
                    .to_vec()
            })
            .collect()
    }

    async fn enqueue(
        queue: &Arc<AppendQueue>,
        provider: &Arc<dyn TableProvider>,
        rows: &[(Option<i64>, i64)],
    ) -> QueuedAppend {
        let data = vec![batch(rows)];
        let measured = measure_append(&grouping(&["id"], &["id"]), &schema(), &data);
        let guard = Arc::new(tokio::sync::RwLock::new(())).read_owned().await;
        let queued = queue.reserve(
            TableReference::bare("t"),
            Arc::clone(provider),
            schema(),
            Arc::new(data),
            guard,
        );
        queue.fill(&queued, measured);
        queued
    }

    /// A large group's bytes are 1/64 of the host's memory, between the bytes of
    /// a small group and 256 MiB.
    #[test]
    fn a_large_group_is_sized_from_the_hosts_memory() {
        const MIB: usize = 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;
        for (total_memory, expected, why) in [
            (0, 64 * MIB, "no memory reported"),
            (
                GIB,
                64 * MIB,
                "a small host keeps the bytes of a small group",
            ),
            (4 * GIB, 64 * MIB, "the largest host at the floor"),
            (4 * GIB + GIB / 16, 65 * MIB, "1/64 of the memory past it"),
            (8 * GIB, 128 * MIB, "1/64 of the memory"),
            (16 * GIB, 256 * MIB, "the smallest host at the ceiling"),
            (512 * GIB, 256 * MIB, "a large host stays at the ceiling"),
            (u64::MAX, 256 * MIB, "more memory than a size can hold"),
        ] {
            assert_eq!(large_group_max_bytes(total_memory), expected, "{why}");
        }
    }

    /// A dataset's queue takes its large groups' bytes from this host's memory,
    /// as the process read it once.
    #[test]
    fn a_queue_is_sized_from_this_hosts_memory() {
        assert_eq!(
            AppendQueue::default().large_group_max_bytes,
            large_group_max_bytes(*super::HOST_TOTAL_MEMORY)
        );
    }

    /// Queue `members` appends of `rows` rows and `bytes` bytes each, with no
    /// key, and return the rows and appends of each group claimed until none
    /// is left.
    async fn groups_of(
        queue: &Arc<AppendQueue>,
        members: usize,
        rows: usize,
        bytes: usize,
    ) -> Vec<(usize, usize)> {
        let table = provider();
        let member_rows: Vec<(Option<i64>, i64)> = (0..rows).map(|_| (None, 1)).collect();
        let data = Arc::new(vec![batch(&member_rows)]);
        let mut queued = Vec::with_capacity(members);
        for _ in 0..members {
            let append = queue.reserve(
                TableReference::bare("t"),
                Arc::clone(&table),
                schema(),
                Arc::clone(&data),
                Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            );
            queue.fill(
                &append,
                MeasuredAppend {
                    keys: RowKeys::Unkeyed,
                    bytes,
                },
            );
            queued.push(append);
        }
        let last = queued.last().expect("the last append");
        let mut groups = Vec::new();
        while let Some(group) = queue.claim(last) {
            groups.push((group.rows, group.members.len()));
        }
        groups
    }

    /// A backlog smaller than a data file is written in small groups, which the
    /// accelerator keeps inline: written as one, it would be stored as a small
    /// data file. From the size of a data file, in rows or in bytes, it is
    /// written as one group.
    #[tokio::test]
    async fn only_a_backlog_the_size_of_a_data_file_is_written_as_a_large_group() {
        const MEMBER_ROWS: usize = 8_192;
        const MIB: usize = 1024 * 1024;
        const SIXTEEN_GIB: u64 = 16 * 1024 * 1024 * 1024;
        for (members, bytes, expected, why) in [
            (
                6,
                1,
                vec![(32_768, 4), (16_384, 2)],
                "49,152 rows: more than a small group, fewer than a data file",
            ),
            (
                31,
                1,
                vec![
                    (32_768, 4),
                    (32_768, 4),
                    (32_768, 4),
                    (32_768, 4),
                    (32_768, 4),
                    (32_768, 4),
                    (32_768, 4),
                    (24_576, 3),
                ],
                "253,952 rows: one append short of a data file",
            ),
            (32, 1, vec![(262_144, 32)], "262,144 rows: a data file"),
            (
                5,
                6 * MIB,
                vec![(32_768, 4), (8_192, 1)],
                "30 MiB: fewer bytes than a data file",
            ),
            (5, 8 * MIB, vec![(40_960, 5)], "40 MiB: a data file"),
        ] {
            let queue = Arc::new(AppendQueue::for_host_memory(SIXTEEN_GIB));
            assert_eq!(
                groups_of(&queue, members, MEMBER_ROWS, bytes).await,
                expected,
                "{why}"
            );
        }
    }

    /// A group takes queued appends up to 1,048,576 rows, and no row more: the
    /// append that would pass it starts the next group.
    #[tokio::test]
    async fn a_group_takes_appends_up_to_its_row_bound() {
        const MEMBER_ROWS: usize = 8_192;
        const MEMBERS_IN_A_FULL_GROUP: usize = 1_048_576 / MEMBER_ROWS;
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let rows: Vec<(Option<i64>, i64)> = (0..MEMBER_ROWS).map(|_| (None, 1)).collect();
        let data = Arc::new(vec![batch(&rows)]);
        let mut queued = Vec::with_capacity(MEMBERS_IN_A_FULL_GROUP + 1);
        for _ in 0..=MEMBERS_IN_A_FULL_GROUP {
            let append = queue.reserve(
                TableReference::bare("t"),
                Arc::clone(&table),
                schema(),
                Arc::clone(&data),
                Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            );
            queue.fill(
                &append,
                MeasuredAppend {
                    keys: RowKeys::Unkeyed,
                    bytes: 1,
                },
            );
            queued.push(append);
        }
        let last = queued.last().expect("the last append");
        let group = queue.claim(last).expect("the last append is queued");
        assert_eq!(
            (group.rows, group.members.len()),
            (1_048_576, MEMBERS_IN_A_FULL_GROUP),
            "a group holds as many appends as fit its row bound"
        );
        let group = queue.claim(last).expect("the last append is still queued");
        assert_eq!(
            (group.rows, group.members.len()),
            (MEMBER_ROWS, 1),
            "the append past the bound is written next"
        );
    }

    /// A group of a keyed dataset takes queued appends up to 32,768 rows: every
    /// key of a member is looked up in the group's keys while the queue is
    /// locked, so a keyed group stays at the size that takes a few milliseconds.
    #[tokio::test]
    async fn a_keyed_group_takes_appends_up_to_its_own_row_bound() {
        const MEMBER_ROWS: i64 = 8_192;
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let mut queued = Vec::with_capacity(5);
        for member in 0..5_i64 {
            let rows: Vec<(Option<i64>, i64)> = (0..MEMBER_ROWS)
                .map(|row| (Some(member * MEMBER_ROWS + row), member))
                .collect();
            queued.push(enqueue(&queue, &table, &rows).await);
        }
        let last = queued.last().expect("the last append");
        let group = queue.claim(last).expect("the last append is queued");
        assert_eq!(
            (group.rows, group.members.len()),
            (32_768, 4),
            "a keyed group holds as many appends as fit 32,768 rows"
        );
        let group = queue.claim(last).expect("the last append is still queued");
        assert_eq!(
            (group.rows, group.members.len()),
            (8_192, 1),
            "the append past the bound is written next"
        );
    }

    /// A group of a keyed dataset takes queued appends up to 64 MiB as written:
    /// its keys are counted in those bytes, and hashed while the queue is locked.
    #[tokio::test]
    async fn a_keyed_group_takes_appends_up_to_its_own_byte_bound() {
        const MEMBER_BYTES: usize = 8 * 1024 * 1024;
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let mut queued = Vec::with_capacity(9);
        for member in 0..9_i64 {
            let data = Arc::new(vec![batch(&[(Some(member), member)])]);
            let append = queue.reserve(
                TableReference::bare("t"),
                Arc::clone(&table),
                schema(),
                data,
                Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            );
            let key: Box<[u8]> = member.to_be_bytes().into();
            queue.fill(
                &append,
                MeasuredAppend {
                    keys: RowKeys::Keyed(std::iter::once(key).collect()),
                    bytes: MEMBER_BYTES,
                },
            );
            queued.push(append);
        }
        let last = queued.last().expect("the last append");
        let group = queue.claim(last).expect("the last append is queued");
        assert_eq!(
            group.members.len(),
            8,
            "a keyed group holds as many 8 MiB appends as fit 64 MiB"
        );
        let group = queue.claim(last).expect("the last append is still queued");
        assert_eq!(
            group.members.len(),
            1,
            "the append past the bound is written next"
        );
    }

    /// A large group takes queued appends up to the bytes its queue's host
    /// allows, and no byte more: the append that would pass them starts the
    /// next group.
    #[tokio::test]
    async fn a_group_takes_appends_up_to_its_hosts_byte_bound() {
        const MIB: usize = 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;
        for (total_memory, first, second, why) in [
            (
                16 * GIB,
                32,
                1,
                "256 MiB of 8 MiB appends, then the one left",
            ),
            (8 * GIB, 16, 16, "128 MiB, twice"),
            (4 * GIB, 8, 8, "64 MiB, twice"),
        ] {
            let queue = Arc::new(AppendQueue::for_host_memory(total_memory));
            let groups = groups_of(&queue, 33, 1, 8 * MIB).await;
            assert_eq!(
                (groups[0].1, groups[1].1),
                (first, second),
                "{why}: {groups:?}"
            );
            assert_eq!(
                groups.iter().map(|group| group.1).sum::<usize>(),
                33,
                "every append is in one group: {groups:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_group_stops_before_an_append_sharing_a_key_with_a_member() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let first = enqueue(&queue, &table, &[(Some(1), 10), (Some(2), 20)]).await;
        let second = enqueue(&queue, &table, &[(Some(3), 30)]).await;
        let third = enqueue(&queue, &table, &[(Some(2), 21)]).await;
        let fourth = enqueue(&queue, &table, &[(Some(4), 40)]).await;

        let group = queue.claim(&second).expect("second is queued");
        assert_eq!(values(&group.batches), vec![10, 20, 30]);
        assert_eq!(group.members.len(), 2);
        assert!(queue.claim(&first).is_none(), "first was claimed");

        let group = queue.claim(&fourth).expect("fourth is queued");
        assert_eq!(values(&group.batches), vec![21, 40]);
        assert!(queue.claim(&third).is_none(), "third was claimed");
        assert_eq!(queue.claimed(), (2, 4));
    }

    #[tokio::test]
    async fn a_group_stops_at_another_provider() {
        let queue = Arc::new(AppendQueue::default());
        let (one, other) = (provider(), provider());
        let first = enqueue(&queue, &one, &[(Some(1), 10)]).await;
        let _second = enqueue(&queue, &other, &[(Some(2), 20)]).await;
        let group = queue.claim(&first).expect("first is queued");
        assert_eq!(values(&group.batches), vec![10]);
        assert_eq!(queue.queued(), 1);
    }

    #[tokio::test]
    async fn dropping_a_queued_append_withdraws_its_rows() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let kept = enqueue(&queue, &table, &[(Some(1), 10)]).await;
        let dropped = enqueue(&queue, &table, &[(Some(2), 20)]).await;
        drop(dropped);
        assert_eq!(queue.queued(), 1);
        let group = queue.claim(&kept).expect("kept is queued");
        assert_eq!(values(&group.batches), vec![10]);
    }

    #[tokio::test]
    async fn a_failed_group_gives_every_member_the_same_error() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let mut first = enqueue(&queue, &table, &[(Some(1), 10)]).await;
        let mut second = enqueue(&queue, &table, &[(Some(2), 20)]).await;
        let group = queue.claim(&first).expect("first is queued");
        group.completion.complete(&Err(InsertFailure::new(
            InsertStage::Execute,
            DataFusionError::Execution("disk full".to_string()),
        )));
        for queued in [&mut first, &mut second] {
            let failure = queued
                .outcome
                .try_recv()
                .expect("outcome delivered")
                .expect_err("a failed group fails every member");
            assert_eq!(failure.stage, InsertStage::Execute);
            assert_eq!(
                failure.into_error().to_string(),
                "Execution error: disk full"
            );
        }
    }

    #[tokio::test]
    async fn a_turn_free_while_appends_wait_puts_the_newcomer_behind_them() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        assert!(
            matches!(queue.try_take_turn(), Some(FreeTurn::Idle(_))),
            "with nothing queued the newcomer is written at once"
        );

        // Queued, and not yet waiting for the turn when the turn comes free.
        let older = enqueue(&queue, &table, &[(Some(1), 10)]).await;
        let Some(FreeTurn::Behind(turn)) = queue.try_take_turn() else {
            panic!("a newcomer must not be written ahead of an append queued before it");
        };
        let newer = enqueue(&queue, &table, &[(Some(1), 20)]).await;
        let group = queue.claim(&newer).expect("the newcomer is queued");
        assert_eq!(
            values(&group.batches),
            vec![10],
            "the older append is written first"
        );
        let group = queue.claim(&newer).expect("the newcomer is still queued");
        assert_eq!(
            values(&group.batches),
            vec![20],
            "then the newer copy of key 1"
        );
        assert!(queue.claim(&older).is_none());
        drop(turn);
    }

    #[tokio::test]
    async fn an_append_written_alone_keeps_its_place_and_shares_no_group() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let first = enqueue(&queue, &table, &[(Some(1), 10)]).await;
        let data = vec![batch(&[(None, 20)])];
        let measured = measure_append(&grouping(&["id"], &["id"]), &schema(), &data);
        assert!(
            measured.keys == RowKeys::Alone && measured.bytes <= 64 * 1024,
            "premise: a null key keeps the append out of groups, and its size would fit beside its neighbors: {measured:?}"
        );
        let alone = queue.reserve(
            TableReference::bare("t"),
            Arc::clone(&table),
            schema(),
            Arc::new(data),
            Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
        );
        queue.fill(&alone, measured);
        let third = enqueue(&queue, &table, &[(Some(3), 30)]).await;

        let group = queue.claim(&third).expect("third is queued");
        assert_eq!(values(&group.batches), vec![10]);
        assert!(queue.claim(&first).is_none());
        let group = queue.claim(&third).expect("third is still queued");
        assert_eq!(values(&group.batches), vec![20], "written by itself");
        assert!(queue.claim(&alone).is_none());
        let group = queue.claim(&third).expect("third is still queued");
        assert_eq!(values(&group.batches), vec![30]);
    }

    /// An append queued before it is measured keeps its place: no group forms
    /// past it while it is measured, a turn that finds it at the head claims
    /// nothing until it is, and once measured it is written before the appends
    /// queued after it. Withdrawn instead, it wakes the waiting turn and holds
    /// up nothing.
    #[tokio::test]
    async fn an_append_being_measured_keeps_its_place() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let reserve = |data: &Arc<Vec<RecordBatch>>| {
            let queue = Arc::clone(&queue);
            let table = Arc::clone(&table);
            let data = Arc::clone(data);
            async move {
                queue.reserve(
                    TableReference::bare("t"),
                    table,
                    schema(),
                    data,
                    Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
                )
            }
        };
        let first = enqueue(&queue, &table, &[(Some(1), 10)]).await;
        let second_rows = Arc::new(vec![batch(&[(Some(2), 20)])]);
        let second = reserve(&second_rows).await;
        let third = enqueue(&queue, &table, &[(Some(3), 30)]).await;

        let group = queue.claim(&first).expect("first is queued");
        assert_eq!(
            values(&group.batches),
            vec![10],
            "a group stops before an append still being measured"
        );
        assert!(
            queue.claim(&third).is_none() && queue.is_queued(&third),
            "nothing is claimed while the head is being measured"
        );
        let changed = queue.changed();
        tokio::pin!(changed);
        changed.as_mut().enable();
        queue.fill(
            &second,
            measure_append(&grouping(&["id"], &["id"]), &schema(), &second_rows),
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), changed)
            .await
            .expect("measuring the head wakes a waiting turn");
        let group = queue.claim(&third).expect("third is queued");
        assert_eq!(
            values(&group.batches),
            vec![20, 30],
            "once measured it is written first, with the appends after it"
        );

        let fourth_rows = Arc::new(vec![batch(&[(Some(4), 40)])]);
        let fourth = reserve(&fourth_rows).await;
        let fifth = enqueue(&queue, &table, &[(Some(5), 50)]).await;
        assert!(queue.claim(&fifth).is_none() && queue.is_queued(&fifth));
        let changed = queue.changed();
        tokio::pin!(changed);
        changed.as_mut().enable();
        drop(fourth);
        tokio::time::timeout(std::time::Duration::from_secs(5), changed)
            .await
            .expect("withdrawing the head wakes a waiting turn");
        let group = queue.claim(&fifth).expect("fifth is queued");
        assert_eq!(
            values(&group.batches),
            vec![50],
            "a withdrawn append holds up nothing"
        );
    }

    #[test]
    fn rows_with_a_null_key_are_written_alone() {
        let data = vec![batch(&[(Some(1), 10), (None, 20)])];
        assert_eq!(
            row_keys(&grouping(&["id"], &["id"]), &schema(), &data),
            RowKeys::Alone
        );
        assert_eq!(
            row_keys(&grouping(&["missing"], &["missing"]), &schema(), &data),
            RowKeys::Alone,
            "a key column the rows lack keeps them out of groups too"
        );
        assert_eq!(
            row_keys(&grouping(&[], &[]), &schema(), &data),
            RowKeys::Unkeyed,
            "a dataset without a key groups any rows"
        );
        assert_eq!(
            row_keys(&grouping(&["value"], &["value", "id"]), &schema(), &data),
            RowKeys::Alone,
            "a null in a column another possible key names keeps the rows out too"
        );
        assert_eq!(
            row_keys(&grouping(&[], &["id"]), &schema(), &data),
            RowKeys::Alone,
            "even when the grouping key is empty"
        );
    }
}
