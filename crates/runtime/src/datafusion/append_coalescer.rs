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
//!
//! A caller that is told its append is stored usually sends its next one at
//! once: an exporter under load sends batch after batch. The write that follows
//! a group therefore starts just before that group's callers are back, takes
//! only the appends that queued while the group was written, and the callers
//! settle into two groups that alternate, each append waiting for two writes.
//! So a write tells the queue how many appends it stored and how long it took
//! ([`AppendQueue::written`]), and the queue times how long callers then take
//! to queue their next appends. While they are back within half of what a
//! write usually takes, the write that next takes the turn may wait for them
//! ([`AppendQueue::fill_deadline`]): for as many appends as were answered and
//! were already queued, and for twice the time callers have been taking, which
//! is then no longer than a usual write.
//!
//! Whether that wait is worth taking is measured, not assumed: callers that
//! come back one after another, or a write that costs more the more it holds,
//! can make the wait cost what it saves. The queue writes in trials of
//! [`TRIAL_WRITES`] writes, with the wait or without it, and measures how many
//! appends each stores in the time it takes. It counts appends stored and not
//! how long an append queues, because the wait also changes what the queue
//! cannot see: callers answered together come back together, and may take
//! longer to. A trial's time is its writes and the time before each. Neither
//! counts whole when it is far longer than usual: a write counts for at most
//! half as long again as a usual one ([`LONG_WRITE_HALVES`]), because a flush
//! or a checkpoint among short commits comes when the accelerator is due one,
//! whichever way the trial writes; and the time before a write counts up to
//! the longest wait, because longer than that nothing was arriving. A trial
//! of the other way is compared with the trials of the kept way before and
//! after it, so a load that is speeding up or slowing down decides nothing.
//! The wait must be clearly ahead, by one part in [`WAIT_MUST_GAIN`], and the
//! kept way changes only when [`COMPARISONS_TO_CHANGE`] comparisons in a row
//! say so: two trials of one way differ by nearly as much. The queue tries
//! the other way again after a number of trials that doubles each time the
//! same way wins; a trial of the other way that is clearly behind ends early.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::{DataType, Schema, SchemaRef};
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
/// writes to a file.
const SMALL_GROUP_MAX_ROWS: usize = 32_768;

/// The most rows one group of a partitioned dataset with a key writes.
///
/// Past what the accelerator keeps inline for one write, a group is stored as
/// data files, so its rows are written once rather than inline and then again by
/// the flush. A group no larger than this keeps every write about as long as the
/// last while appends queue: an append waits for the whole write it is in, so
/// larger groups, or a wait for a larger backlog, make some appends wait for much
/// longer than others.
///
/// Only rows of one partition fill it. Each partition of a group stored as data
/// files is a file of its own, so a group of more, as a backfill's rows make, or a
/// few late ones among the rest, would leave small files for queries to open and
/// compaction to merge: it writes a small group's rows. So does one of a dataset
/// that is not partitioned: its accelerator splits a write to data files by key
/// among its encoders, which leaves several small files where the flush of a
/// small group leaves one.
const KEYED_GROUP_MAX_ROWS: usize = 65_536;

/// The most bytes an encoded partition is kept in. Partitions are compared with
/// the queue locked, so an append in one with a longer key, which only a long
/// string column makes, counts as in more than one.
const PARTITION_MAX_BYTES: usize = 64;

/// The most bytes one small group, or one group of a dataset with a key, writes,
/// as written ([`measure_append`]). A keyed group's keys are counted in them.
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

/// The share of a write's usual duration within which nearly all of a write's
/// callers must be back for the next write to wait for them: one part in this
/// many. The wait itself is twice the time they have been taking
/// ([`AppendQueue::written`]), so it may take a whole usual write, and no
/// more: a caller gathered by it is written one write sooner than it would be
/// without the wait, which repays a wait of up to that write. The wait is not
/// cut shorter than that, because a wait that ends with callers still out
/// costs its length and leaves them a write behind all the same.
const FILL_WAIT_DIVISOR: u32 = 2;

/// The writes whose durations give a write's usual duration: their median
/// ([`Fill::usual_write`]). The wait is repaid by the write a caller no longer
/// waits behind, so it is sized by what a write usually takes, not by the last
/// one: after one long write among short ones (a flush among inline appends)
/// the next writes are short again, and a wait would cost more than it saves.
const WRITE_TIMES_KEPT: usize = 8;

/// The longest the next write waits for its group to fill.
const FILL_WAIT_MAX: Duration = Duration::from_millis(20);

/// The shortest wait the queue asks for: the resolution of the runtime's
/// timers, which end a shorter wait up to this much late. After a write so
/// short that its share is under this, the queue asks for none: two such
/// writes cost little more than one.
const FILL_WAIT_MIN: Duration = Duration::from_millis(1);

/// The weight of a newly timed return in the time callers take to come back
/// ([`Fill::return_time`]): one part in this many.
const RETURN_TIME_SMOOTHING: u32 = 8;

/// The writes of one trial of writing with the wait, or without it.
const TRIAL_WRITES: u32 = 16;

/// The first writes of a trial that are not measured: their groups are still
/// the ones the other way of writing left.
const TRIAL_SETTLING_WRITES: u32 = 2;

/// How much less time a trial with the wait must take for each append it
/// stores than the trials without it, for a comparison to go to the wait: one
/// part in this many. Without it nothing waits, so a tie keeps that, and so
/// does a gain no larger than the difference between two trials of one way.
const WAIT_MUST_GAIN: u32 = 10;

/// The comparisons in a row that must go against the kept way for the queue
/// to keep the other. After the first, the other way is tried again at once.
/// One comparison is a few writes against a few writes, and goes the wrong
/// way too often to change how every write is written.
const COMPARISONS_TO_CHANGE: u32 = 2;

/// The most a write counts for in a trial: this many halves of what a write
/// usually takes ([`Fill::usual_write`]). A write several times longer than
/// the ones around it is the accelerator's own work coming due, a flush or a
/// checkpoint among short commits. It comes as often with the wait as
/// without it, and counted whole, the one or two that fall in a trial would
/// decide it.
const LONG_WRITE_HALVES: u32 = 3;

/// How far behind a way is clearly behind: one part in this many of the time
/// it takes for each append. A trial of the way that is not kept ends once it
/// is this far behind the kept one ([`TRIAL_EARLY_WRITES`]), and a kept wait
/// this far behind its own time when it last won is tried against no wait at
/// once.
const CLEARLY_BEHIND: u32 = 10;

/// The measured writes after which a trial of the way that is not kept ends
/// if it is clearly behind ([`CLEARLY_BEHIND`]): a way that stores fewer
/// appends costs every write of its trial.
const TRIAL_EARLY_WRITES: u32 = 4;

/// The most trials the queue writes the way that won before it tries the other
/// way again. The number doubles, up to this, each time the same way wins.
const MAX_TRIALS_HELD: u32 = 64;

/// Nearly all of the `answered` appends of a write: seven in eight, rounded up.
///
/// The queue times a write's callers as back once this many appends have
/// queued since it returned.
/// Callers that send as soon as they are answered are back together, within
/// their turnaround. Appends that arrive at their own pace bring this many
/// only after most of another write, longer than any wait the queue asks
/// for, so they are told apart. The share is high because a wait that ends
/// with a quarter of the callers still out costs a write its length and
/// still leaves two groups: the wait is asked for only where it gathers the
/// callers. One caller in eight may be late without hiding the rest.
fn most_of(answered: usize) -> usize {
    answered - answered / 8
}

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
    /// The encoded key of each row, shared with the job that compares them with
    /// other appends' ([`AppendQueue::plan`]).
    Keyed(MemberKeys),
}

/// An append's keys with its size as written ([`column_bytes`]), which bounds
/// the groups it may join; see [`measure_append`].
#[derive(Debug)]
pub(crate) struct MeasuredAppend {
    pub(crate) keys: RowKeys,
    /// The encoded partition all its rows are in, for a partitioned dataset with a
    /// key ([`only_partition`]).
    pub(crate) partition: Option<Box<[u8]>>,
    pub(crate) bytes: usize,
}

/// A dataset's turn to write, taken without waiting.
pub(crate) enum FreeTurn {
    /// No append is queued: the append that took the turn is written at once,
    /// on its own.
    Idle(tokio::sync::OwnedMutexGuard<()>),
    /// Appends are queued, and were queued first: the append that took the turn
    /// queues behind them and, holding the turn, writes the groups ahead of it
    /// before its own, so it cannot overtake an earlier append of a key. Also
    /// when none is queued but the write that last held the turn left a group
    /// to fill ([`AppendQueue::written`]): the append queues, to be written with
    /// the appends that follow it.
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
    /// What the write that last held the turn left for the next one to wait
    /// for. Never locked together with `pending`.
    fill: ParkingMutex<Fill>,
}

/// Whether the writes of a trial wait for their groups to fill.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Way {
    #[default]
    Plain,
    Waiting,
}

/// The wait for a group to fill: the write whose callers the queue is watching
/// come back, how long callers and writes have been taking, and the trials
/// that decide whether the wait is taken.
#[derive(Default)]
struct Fill {
    /// The write that last held the turn.
    last: Option<LastWrite>,
    /// How long after a write returns nearly all its callers' next appends are
    /// queued ([`most_of`]), smoothed over the writes watched
    /// ([`RETURN_TIME_SMOOTHING`]). `None` until the first is timed.
    return_time: Option<Duration>,
    /// What the last writes took, the newest over the oldest.
    write_times: [Duration; WRITE_TIMES_KEPT],
    /// The writes counted in `write_times` so far.
    writes: usize,
    /// The way the current trial writes.
    way: Way,
    /// The way that won the last comparison: the queue writes this way but for
    /// the trials that try the other.
    kept: Way,
    /// The writes of the current trial so far.
    trial_writes: u32,
    /// The appends the measured writes of the current trial stored, and the
    /// time they took: each write and the time before it
    /// ([`AppendQueue::written`]).
    trial_appends: u32,
    trial_time: Duration,
    /// The time the last trial of each way took for each append it stored.
    plain_time: Option<Duration>,
    waiting_time: Option<Duration>,
    /// A trial of the other way that is over, to be compared once the kept
    /// way has written one more trial.
    tried: Option<Tried>,
    /// The time the kept way took for each append in the trial that closed
    /// the last comparison.
    won_with: Option<Duration>,
    /// The trials left of the kept way before the other is tried, and how
    /// many comparisons in a row the kept way has won: the number of trials
    /// it is held doubles with each ([`Self::count_write`]).
    held: u32,
    wins: u32,
    /// The comparisons in a row that have gone against the kept way
    /// ([`COMPARISONS_TO_CHANGE`]).
    against: u32,
}

/// A trial of the way that is not kept, waiting to be compared.
struct Tried {
    /// The time it took for each append it stored.
    time: Option<Duration>,
    /// The time the kept way's trial before it took for each append.
    kept_before: Option<Duration>,
}

impl Fill {
    /// Count `took` as the time the callers of a write took to come back.
    fn time_return(&mut self, took: Duration) {
        self.return_time = Some(match self.return_time {
            None => took,
            Some(smoothed) => {
                smoothed.saturating_sub(smoothed / RETURN_TIME_SMOOTHING)
                    + took / RETURN_TIME_SMOOTHING
            }
        });
    }

    /// Count `took` as what a write took, and return what a write usually
    /// takes: the median of the last [`WRITE_TIMES_KEPT`].
    fn usual_write(&mut self, took: Duration) -> Duration {
        self.write_times[self.writes % WRITE_TIMES_KEPT] = took;
        self.writes = self.writes.wrapping_add(1).max(1);
        let kept = self.writes.min(WRITE_TIMES_KEPT);
        let mut times = self.write_times;
        let times = &mut times[..kept];
        times.sort_unstable();
        times[kept / 2]
    }

    /// Count a write that stored `appends` appends in the current trial, and
    /// took `cycle` with the time before it. At the end of a trial, choose the
    /// way the next one writes; `may_wait` says whether callers are back soon
    /// enough for the wait to be tried.
    ///
    /// The queue writes the kept way for `held` trials, then tries the other
    /// for one, then writes the kept way for one more and compares: the trial
    /// of the other way against the mean of the kept way's trials before and
    /// after it, so that a load speeding up or slowing down through the three
    /// favours neither. The wait wins only if its time for each append stored
    /// is less by one part in [`WAIT_MUST_GAIN`]. A comparison that goes
    /// against the kept way changes nothing by itself: the other way is tried
    /// again at once, and is kept only if that comparison goes its way too
    /// ([`COMPARISONS_TO_CHANGE`]). A way that wins again is held for twice as
    /// many trials, up to [`MAX_TRIALS_HELD`]. A trial of the other way ends
    /// once it is clearly behind the kept way's last trial, after
    /// [`TRIAL_EARLY_WRITES`] measured writes. A kept wait whose trial is
    /// clearly behind its own time when it last won is tried against a trial
    /// without it at once.
    fn count_write(&mut self, appends: usize, cycle: Duration, may_wait: bool) {
        self.trial_writes += 1;
        if self.trial_writes <= TRIAL_SETTLING_WRITES {
            return;
        }
        self.trial_appends = self
            .trial_appends
            .saturating_add(u32::try_from(appends).unwrap_or(u32::MAX));
        self.trial_time = self.trial_time.saturating_add(cycle);
        let took = (self.trial_appends > 0).then(|| self.trial_time / self.trial_appends);
        let trying = self.way != self.kept;
        let kept_time = match self.kept {
            Way::Plain => self.plain_time,
            Way::Waiting => self.waiting_time,
        };
        let behind = trying
            && self.trial_writes >= TRIAL_SETTLING_WRITES + TRIAL_EARLY_WRITES
            && matches!((took, kept_time), (Some(took), Some(kept)) if clearly_behind(took, kept));
        if self.trial_writes < TRIAL_WRITES && !behind {
            return;
        }
        self.trial_writes = 0;
        self.trial_appends = 0;
        self.trial_time = Duration::ZERO;
        match self.way {
            Way::Plain => self.plain_time = took,
            Way::Waiting => self.waiting_time = took,
        }
        if trying {
            // Compared after the kept way's next trial.
            self.tried = Some(Tried {
                time: took,
                kept_before: kept_time,
            });
            self.way = self.kept;
            return;
        }
        let Some(tried) = self.tried.take() else {
            self.held = self.held.saturating_sub(1);
            // A wait that has fallen clearly behind its own time is checked
            // against a trial without it now, however long it was to be held:
            // callers that have become slow to come back cost every write a
            // wait.
            let lapsed = self.kept == Way::Waiting
                && matches!((took, self.won_with), (Some(now), Some(won)) if clearly_behind(now, won));
            if self.held == 0 || lapsed {
                // Try the other way, if it can be tried now.
                match self.kept {
                    Way::Plain if may_wait => self.way = Way::Waiting,
                    Way::Plain => {}
                    Way::Waiting => self.way = Way::Plain,
                }
            }
            return;
        };
        // The kept way's trial after a trial of the other way: compare the two.
        let kept_around = match (tried.kept_before, took) {
            (Some(before), Some(after)) => Some((before + after) / 2),
            (before, after) => before.or(after),
        };
        let (waiting, plain) = match self.kept {
            Way::Plain => (tried.time, kept_around),
            Way::Waiting => (kept_around, tried.time),
        };
        let waiting_wins = matches!(
            (waiting, plain),
            (Some(waiting), Some(plain)) if waiting <= plain.saturating_sub(plain / WAIT_MUST_GAIN)
        );
        let winner = if waiting_wins {
            Way::Waiting
        } else {
            Way::Plain
        };
        if winner == self.kept {
            self.against = 0;
            self.wins = self.wins.saturating_add(1);
            self.won_with = took;
        } else if self.against + 1 < COMPARISONS_TO_CHANGE {
            // One comparison against the kept way: try the other again now.
            self.against += 1;
            self.way = winner;
            return;
        } else {
            self.against = 0;
            self.kept = winner;
            self.wins = 0;
            self.won_with = tried.time;
        }
        self.held = 1_u32
            .checked_shl(self.wins)
            .unwrap_or(MAX_TRIALS_HELD)
            .min(MAX_TRIALS_HELD);
        self.way = winner;
    }
}

/// Whether a way that takes `time` for each append it stores is clearly behind
/// one that takes `other`: slower by more than one part in [`CLEARLY_BEHIND`]
/// of its own time.
fn clearly_behind(time: Duration, other: Duration) -> bool {
    other < time.saturating_sub(time / CLEARLY_BEHIND)
}

/// A write that held the turn, as the queue watches its callers come back.
struct LastWrite {
    returned: tokio::time::Instant,
    /// The appends queued when it returned.
    queued: usize,
    /// The appends it answered.
    answered: usize,
    /// The id of the first append queued after it returned: appends from this
    /// one on count as its callers coming back.
    first_new: u64,
    /// The appends queued and measured since it returned.
    back: usize,
    /// Whether most of its callers were back, and timed.
    timed: bool,
    /// Until when the next turn waits for its group to fill, or `None` when it
    /// does not wait, or no longer.
    deadline: Option<tokio::time::Instant>,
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

/// What woke an append waiting to be written together with others.
enum Woken {
    Outcome(std::result::Result<MemberOutcome, oneshot::error::RecvError>),
    Claimed,
    Turn(tokio::sync::OwnedMutexGuard<()>),
}

impl QueuedAppend {
    /// Wait until this append is written, and return its outcome, or the error
    /// of an outcome its write never sent.
    ///
    /// The append takes the dataset's turn when it comes free, lets the group
    /// at the head of the queue fill ([`AppendQueue::fill_deadline`]), plans and
    /// claims it ([`AppendQueue::plan`], [`AppendQueue::claim`]), and hands it
    /// with the turn to `write`, which writes the group on a task of its own,
    /// tells the queue and the members the outcome ([`AppendQueue::written`],
    /// [`GroupCompletion::complete`]) and releases the turn. It does so for each
    /// group ahead of its own, until a group holds this append.
    pub(crate) async fn until_written<W>(
        &mut self,
        mut write: W,
    ) -> std::result::Result<MemberOutcome, oneshot::error::RecvError>
    where
        W: FnMut(AppendGroup, tokio::sync::OwnedMutexGuard<()>),
    {
        let queue = Arc::clone(&self.queue);
        let mut turn = None;
        loop {
            let woken = if let Some(turn) = turn.take() {
                Woken::Turn(turn)
            } else {
                tokio::select! {
                    biased;
                    outcome = &mut self.outcome => Woken::Outcome(outcome),
                    _ = &mut self.claimed => Woken::Claimed,
                    turn = queue.take_turn() => Woken::Turn(turn),
                }
            };
            match woken {
                Woken::Outcome(outcome) => return outcome,
                Woken::Claimed => break,
                Woken::Turn(held) => {
                    // Let the group fill: the callers the last write answered
                    // are sending their next appends now.
                    loop {
                        let arrived = queue.changed();
                        tokio::pin!(arrived);
                        arrived.as_mut().enable();
                        let Some(deadline) = queue.fill_deadline() else {
                            break;
                        };
                        tokio::select! {
                            () = &mut arrived => {}
                            () = tokio::time::sleep_until(deadline) => {}
                        }
                    }
                    // Registered before the plan, so a measurement that lands
                    // between the two still wakes this turn.
                    let changed = queue.changed();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    let plan = queue.plan(self).await;
                    // Claiming the group and handing it to its write happen
                    // with no `.await` between them, so a cancelled caller
                    // cannot leave claimed rows unwritten.
                    match plan.and_then(|plan| queue.claim(&plan)) {
                        Some(group) => write(group, held),
                        // The append at the head is still being measured, and
                        // nothing may be written before it, or every append
                        // planned was withdrawn: hold the turn until an append
                        // is measured or withdrawn, then plan again.
                        None if queue.is_queued(self) => {
                            changed.await;
                            turn = Some(held);
                        }
                        // Another append's group holds these rows; its outcome
                        // follows. Hand the turn to the next group.
                        None => break,
                    }
                }
            }
        }
        (&mut self.outcome).await
    }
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
        let idle = self.pending.lock().appends.is_empty();
        // With none queued, an append still queues while the last write's
        // callers are due back: it is written with them.
        if idle && self.fill_deadline().is_none() {
            Some(FreeTurn::Idle(turn))
        } else {
            Some(FreeTurn::Behind(turn))
        }
    }

    /// Tell the queue that the write holding the turn stored `appends` appends
    /// in `took`, before their callers are told and the turn is released. The queue then
    /// watches those callers come back ([`Self::came_back`]), and the write
    /// that next takes the turn may wait for its group to fill
    /// ([`Self::fill_deadline`]): for the appends this write answered, whose
    /// callers send their next ones now, beside those already queued.
    ///
    /// The write counts in the current trial with the time before it
    /// ([`Fill::count_write`]), for at most [`LONG_WRITE_HALVES`] halves of a
    /// usual write. It asks for the wait only in a trial that writes with it
    /// ([`Fill::count_write`]) and while callers have been coming back within
    /// half of what a write usually takes ([`Fill::usual_write`]), at most
    /// [`FILL_WAIT_MAX`]: for twice the time they have been taking, at least
    /// [`FILL_WAIT_MIN`] and at most [`FILL_WAIT_MAX`]. It asks for none
    /// after a write that answered one append with none queued (a single
    /// caller is a group by itself), while half a usual write is under what a
    /// timer resolves, and before any caller has been timed.
    pub(crate) fn written(&self, appends: usize, took: Duration) {
        let (waiting, first_new) = {
            let pending = self.pending.lock();
            (pending.appends.len(), pending.next_id)
        };
        let now = tokio::time::Instant::now();
        let mut fill = self.fill.lock();
        // The time before this write that counts in a trial: since the write
        // before it returned, less the write itself. None after a write that
        // failed, which is neither's doing, and no more than the longest wait:
        // longer than that, nothing was arriving.
        let mut before = Duration::ZERO;
        if let Some(last) = fill.last.take() {
            let since = now.saturating_duration_since(last.returned);
            before = since.saturating_sub(took).min(FILL_WAIT_MAX);
            // Nearly all callers of the write before are still not back: their
            // return takes at least the time since it returned.
            if !last.timed {
                fill.time_return(since);
            }
        }
        let usual = fill.usual_write(took);
        let soon = (usual / FILL_WAIT_DIVISOR).min(FILL_WAIT_MAX);
        let back_in_time = fill
            .return_time
            .filter(|back| soon >= FILL_WAIT_MIN && *back <= soon);
        // A write far longer than usual counts in a trial as a long one, not
        // for all it took.
        let counted = took.min(usual.saturating_mul(LONG_WRITE_HALVES) / 2);
        fill.count_write(
            appends,
            counted.saturating_add(before),
            back_in_time.is_some(),
        );
        let wait = back_in_time
            .filter(|_| fill.way == Way::Waiting && appends.saturating_add(waiting) >= 2)
            .map(|back| back.saturating_mul(2).clamp(FILL_WAIT_MIN, FILL_WAIT_MAX));
        fill.last = Some(LastWrite {
            returned: now,
            queued: waiting,
            answered: appends,
            first_new,
            back: 0,
            timed: false,
            deadline: wait.map(|wait| now + wait),
        });
    }

    /// Tell the queue that the write holding the turn failed: its callers are
    /// neither waited for nor timed.
    pub(crate) fn write_failed(&self) {
        self.fill.lock().last = None;
    }

    /// Count the append `id`, now queued and measured, as a caller of the last
    /// write coming back, if it queued after that write returned. Once most of
    /// the appends that write answered are back ([`most_of`]), the time they
    /// took is counted in the time callers take ([`Fill::return_time`]).
    fn came_back(&self, id: u64) {
        let mut fill = self.fill.lock();
        let took = {
            let Some(last) = fill.last.as_mut() else {
                return;
            };
            if id < last.first_new {
                return;
            }
            last.back += 1;
            if last.timed || last.back < most_of(last.answered) {
                return;
            }
            last.timed = true;
            tokio::time::Instant::now().saturating_duration_since(last.returned)
        };
        fill.time_return(took);
    }

    /// Whether the trial being written waits for its groups to fill.
    #[cfg(test)]
    fn waits(&self) -> bool {
        self.fill.lock().way == Way::Waiting
    }

    /// Until when the holder of the turn waits before it claims a group, for
    /// the group to fill, or `None` to claim now: when the last write asked for
    /// no wait ([`Self::written`]), when the appends it waited for are queued
    /// and measured, when the queued appends already fill a group that is not
    /// large ([`GroupPartition::max_rows`], [`SMALL_GROUP_MAX_BYTES`]), or when
    /// the wait is over. A holder that gets a deadline waits for it or for
    /// [`Self::changed`], whichever is first, and asks again.
    pub(crate) fn fill_deadline(&self) -> Option<tokio::time::Instant> {
        let (measured, enough) = {
            let pending = self.pending.lock();
            let (mut measured, mut rows, mut bytes) = (0_usize, 0_usize, 0_usize);
            let mut partition = GroupPartition::default();
            for append in &pending.appends {
                if let Some(append_measured) = &append.measured {
                    measured += 1;
                    rows = rows.saturating_add(append.rows);
                    bytes = bytes.saturating_add(append_measured.bytes);
                    partition.add(append.rows, append_measured);
                }
            }
            let enough = rows >= partition.max_rows() || bytes >= SMALL_GROUP_MAX_BYTES;
            (measured, enough)
        };
        let mut fill = self.fill.lock();
        let last = fill.last.as_mut()?;
        let deadline = last.deadline?;
        let filled = measured >= last.queued.saturating_add(last.answered) || enough;
        if !filled && tokio::time::Instant::now() < deadline {
            return Some(deadline);
        }
        last.deadline = None;
        None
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
        let found = {
            let mut pending = self.pending.lock();
            let append = pending
                .appends
                .iter_mut()
                .find(|append| append.id == queued.id);
            let found = append.is_some();
            if let Some(append) = append {
                append.measured = Some(measured);
            }
            found
        };
        if found {
            self.came_back(queued.id);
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

    /// Choose the group at the head of the queue, for an append that holds the
    /// dataset's turn while `queued` waits: the appends [`Self::claim`] then
    /// takes. `None` when a group has already claimed `queued`, or while the
    /// head is still being measured, which `queued` still being queued
    /// ([`Self::is_queued`]) tells apart.
    ///
    /// The group takes appends from the head while they go to the head's
    /// provider with the head's schema, share no key value with an append already
    /// taken, and fit the group's bounds. With a key those are
    /// [`KEYED_GROUP_MAX_ROWS`] in one partition, or a small group's rows
    /// otherwise, and a small group's bytes. Without one they are a large
    /// group's when the appends it could take are a backlog the size of a data
    /// file ([`LARGE_GROUP_MIN_ROWS`]), and a small group's otherwise. It always
    /// takes the head, and it may stop before `queued`, which then waits for a
    /// later group. It stops before an append still being measured, so appends
    /// are written in the order they were queued.
    ///
    /// Keys are compared on the CPU pool with the queue unlocked, because that
    /// takes milliseconds and appends keep queueing meanwhile. Only the holder of
    /// the turn claims appends, so a planned append leaves the queue before the
    /// claim only when it is withdrawn.
    pub(crate) async fn plan(&self, queued: &QueuedAppend) -> Option<GroupPlan> {
        let (mut ids, keys) = self.candidates(queued)?;
        if keys.len() > 1 {
            // A job that failed leaves the head alone, which shares no key.
            ids.truncate(
                on_cpu_pool(move || members_sharing_no_key(&keys))
                    .await
                    .unwrap_or(1),
            );
        }
        Some(GroupPlan(ids))
    }

    /// The appends the group at the head of the queue may take, before their
    /// keys are compared: their ids and, for a dataset with a key, their keys,
    /// in queue order. `None` as for [`Self::plan`].
    fn candidates(&self, queued: &QueuedAppend) -> Option<(Vec<u64>, Vec<MemberKeys>)> {
        let pending = self.pending.lock();
        if !pending.appends.iter().any(|append| append.id == queued.id) {
            return None;
        }
        let head = pending.appends.front()?;
        let head_measured = head.measured.as_ref()?;
        // The measured appends that may share a write with the head, from it on.
        let joinable = || {
            pending.appends.iter().map_while(|next| {
                let measured = next.measured.as_ref()?;
                let joins = next.id == head.id
                    || matches!(
                        (&head_measured.keys, &measured.keys),
                        (RowKeys::Keyed(_), RowKeys::Keyed(_))
                            | (RowKeys::Unkeyed, RowKeys::Unkeyed)
                    ) && same_provider(&head.provider, &next.provider)
                        && (Arc::ptr_eq(&head.schema, &next.schema) || head.schema == next.schema);
                joins.then_some((next, measured))
            })
        };
        // Whether they are a backlog the size of a data file. The count stops
        // once they are.
        let file_sized = || {
            let (mut rows, mut bytes) = (0_usize, 0_usize);
            joinable().any(|(next, measured)| {
                rows = rows.saturating_add(next.rows);
                bytes = bytes.saturating_add(measured.bytes);
                rows >= LARGE_GROUP_MIN_ROWS || bytes >= LARGE_GROUP_MIN_BYTES
            })
        };
        let large = matches!(head_measured.keys, RowKeys::Unkeyed) && file_sized();
        let max_bytes = if large {
            self.large_group_max_bytes
        } else {
            SMALL_GROUP_MAX_BYTES
        };
        let (mut rows, mut bytes) = (0_usize, 0_usize);
        let mut ids = Vec::new();
        let mut keys = Vec::new();
        let mut partition = GroupPartition::default();
        for (next, measured) in joinable() {
            rows = rows.saturating_add(next.rows);
            bytes = bytes.saturating_add(measured.bytes);
            partition.add(next.rows, measured);
            let max_rows = if large {
                LARGE_GROUP_MAX_ROWS
            } else {
                partition.max_rows()
            };
            if !ids.is_empty() && (rows > max_rows || bytes > max_bytes) {
                break;
            }
            ids.push(next.id);
            if let RowKeys::Keyed(member) = &measured.keys {
                keys.push(Arc::clone(member));
            }
        }
        Some((ids, keys))
    }

    /// Claim the appends of `plan` still queued, for the append that planned it
    /// and still holds the dataset's turn, or `None` when all were withdrawn.
    pub(crate) fn claim(&self, plan: &GroupPlan) -> Option<AppendGroup> {
        let mut taken = Vec::new();
        let mut keys = Vec::new();
        {
            let mut pending = self.pending.lock();
            for id in &plan.0 {
                // Appends stay in the order planned, less those withdrawn.
                let Some(mut append) = pending.appends.pop_front_if(|append| append.id == *id)
                else {
                    continue;
                };
                if let Some(MeasuredAppend {
                    keys: RowKeys::Keyed(member),
                    ..
                }) = append.measured.take()
                {
                    keys.push(member);
                }
                taken.push(append);
            }
        }
        if taken.is_empty() {
            return None;
        }
        if !keys.is_empty() {
            // Freeing the keys takes a call for each.
            rayon::spawn(move || drop(keys));
        }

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
            fill: ParkingMutex::default(),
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

/// The encoded keys of one append's rows.
type MemberKeys = Arc<HashSet<Box<[u8]>>>;

/// The ids of the appends in the group [`AppendQueue::plan`] chose, in queue
/// order.
pub(crate) struct GroupPlan(Vec<u64>);

/// The partition every row of the appends added so far is in.
#[derive(Default)]
enum GroupPartition<'a> {
    #[default]
    Empty,
    One(&'a [u8]),
    /// The rows are in several, or in one that was not counted, as none is for a
    /// dataset that has no key or is not partitioned.
    Other,
}

impl<'a> GroupPartition<'a> {
    fn add(&mut self, rows: usize, append: &'a MeasuredAppend) {
        if rows == 0 {
            return;
        }
        *self = match (&*self, append.partition.as_deref()) {
            (Self::Empty, Some(partition)) => Self::One(partition),
            (Self::One(held), Some(partition)) if *held == partition => Self::One(partition),
            _ => Self::Other,
        };
    }

    /// The most rows a group of the appends added writes, unless it is large.
    fn max_rows(&self) -> usize {
        match self {
            Self::One(_) => KEYED_GROUP_MAX_ROWS,
            Self::Empty | Self::Other => SMALL_GROUP_MAX_ROWS,
        }
    }
}

/// How many of `members`, from the first, share no key with one before them.
/// The first shares none, so it is at least one.
fn members_sharing_no_key(members: &[MemberKeys]) -> usize {
    let mut held: HashSet<&[u8]> =
        HashSet::with_capacity(members.iter().map(|keys| keys.len()).sum());
    for (position, keys) in members.iter().enumerate() {
        // Each append's own keys are distinct, so one already held is another's.
        if !keys.iter().all(|key| held.insert(key)) {
            return position.max(1);
        }
    }
    members.len()
}

/// `work`'s result, run on the CPU pool, or `None` when it panicked. It does not
/// run once the caller is gone.
async fn on_cpu_pool<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (send, receive) = oneshot::channel();
    rayon::spawn(move || {
        if send.is_closed() {
            return;
        }
        let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
        // The receiver is gone only when the caller was cancelled.
        let _ = send.send(done.ok());
    });
    receive.await.ok().flatten()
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
        partition: None,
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
    let mut measured = member_keys(grouping, &written, MEMBER_MAX_BYTES.saturating_sub(bytes))
        .unwrap_or(MeasuredAppend {
            keys: RowKeys::Alone,
            partition: None,
            bytes: 0,
        });
    measured.bytes = measured.bytes.saturating_add(bytes);
    measured
}

/// The encoded value of `grouping.key` in each row of `data`, to keep appends
/// that share one out of a group, or `None` when the append cannot join a group
/// and is written alone because one of its rows would fail the write, and in a
/// group would fail every member, or because checking it would cost more than
/// its share of a group: a batch does not convert to `table`, the schema the
/// accelerator converts every batch it writes to ([`as_written`]); a column of
/// `grouping.non_null` is missing or holds a null, which the accelerator
/// refuses; the partition key fails on a row ([`partition_values`]); or a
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
) -> Option<MeasuredAppend> {
    let unkeyed = MeasuredAppend {
        keys: RowKeys::Unkeyed,
        partition: None,
        bytes: 0,
    };
    let Some(schema) = data.first().map(RecordBatch::schema) else {
        return Some(if grouping.key.is_empty() {
            unkeyed
        } else {
            MeasuredAppend {
                keys: RowKeys::Keyed(Arc::default()),
                partition: None,
                bytes: 0,
            }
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
    let partition_values = partition_values(&grouping.partition_key, schema, data)?;
    if grouping.key.is_empty() {
        return Some(unkeyed);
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
    Some(MeasuredAppend {
        keys: RowKeys::Keyed(Arc::new(keys)),
        partition: only_partition(&partition_values),
        bytes: budget.saturating_sub(left),
    })
}

/// The encoded partition every row of `batches`, each batch's partition key columns,
/// is in. `None` when they are in more than one, there are no rows or no columns, it
/// is longer than [`PARTITION_MAX_BYTES`], or a column is a dictionary, which
/// encoding would copy once per row. Encoding stops at the first row in another, so
/// an append of many partitions costs one chunk.
fn only_partition(batches: &[Vec<ArrayRef>]) -> Option<Box<[u8]>> {
    let first = batches.first().filter(|columns| !columns.is_empty())?;
    if first
        .iter()
        .any(|column| matches!(column.data_type(), DataType::Dictionary(_, _)))
    {
        return None;
    }
    let converter = RowConverter::new(
        first
            .iter()
            .map(|column| SortField::new(column.data_type().clone()))
            .collect(),
    )
    .ok()?;
    let mut only: Option<Box<[u8]>> = None;
    for columns in batches {
        let len = columns.first().map_or(0, |column| column.len());
        for start in (0..len).step_by(KEY_CHUNK_ROWS) {
            let chunk: Vec<ArrayRef> = columns
                .iter()
                .map(|column| column.slice(start, KEY_CHUNK_ROWS.min(len - start)))
                .collect();
            for row in &converter.convert_columns(&chunk).ok()? {
                match &only {
                    Some(partition) if **partition == *row.as_ref() => {}
                    None if row.as_ref().len() <= PARTITION_MAX_BYTES => {
                        only = Some(row.as_ref().into());
                    }
                    _ => return None,
                }
            }
        }
    }
    only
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
/// timestamp, `bucket` with a literal count, or an integer divided by a positive
/// integer constant, as an epoch column divided into hours is, of such a key.
/// Any other expression, such as one whose output can grow past its input or
/// whose result depends on its input's type rather than its value, is not
/// computed there.
pub(crate) fn partition_key_is_bounded(
    expr: &datafusion::logical_expr::Expr,
    schema: &datafusion::common::DFSchema,
) -> bool {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, Operator};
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
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            *op == Operator::Divide
                && left
                    .get_type(schema)
                    .is_ok_and(|data_type| data_type.is_integer())
                && is_positive_integer_constant(right)
                && partition_key_is_bounded(left, schema)
        }
        _ => false,
    }
}

/// Whether `expr` is an integer literal above zero. A `partition_by` constant
/// cast to a type is one by now: its expression is simplified when it is parsed.
fn is_positive_integer_constant(expr: &datafusion::logical_expr::Expr) -> bool {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Expr;
    matches!(expr, Expr::Literal(value, _)
        if value.data_type().is_integer()
            && !value.is_null()
            && ScalarValue::new_zero(&value.data_type()).is_ok_and(|zero| *value > zero))
}

/// The columns each batch of `data` has for `partition_key`, or `None` when one
/// of its expressions fails on a row, as it would for the accelerator, which
/// computes them for each row it writes: planned over `schema`, the columns it
/// writes, with the default execution properties, as the write plans them. One
/// that cannot be planned over them counts as failing. Without a partition key,
/// no columns.
fn partition_values(
    partition_key: &[datafusion::logical_expr::Expr],
    schema: &SchemaRef,
    data: &[RecordBatch],
) -> Option<Vec<Vec<ArrayRef>>> {
    if partition_key.is_empty() {
        return Some(Vec::new());
    }
    let df_schema = datafusion::common::DFSchema::try_from(Arc::clone(schema)).ok()?;
    let props = datafusion::execution::context::ExecutionProps::new();
    let planning =
        datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default();
    let exprs = partition_key
        .iter()
        .map(|expr| {
            datafusion::physical_expr::create_physical_expr(expr, &df_schema, &props, &planning)
        })
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    data.iter()
        .map(|batch| {
            exprs
                .iter()
                .map(|expr| {
                    expr.evaluate(batch)
                        .and_then(|value| value.into_array(batch.num_rows()))
                        .ok()
                })
                .collect()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::catalog::TableProvider;
    use datafusion::common::TableReference;
    use datafusion::datasource::MemTable;
    use datafusion::error::DataFusionError;

    use super::{
        AppendGroup, AppendQueue, FreeTurn, InsertFailure, InsertStage, MeasuredAppend,
        QueuedAppend, RowKeys, large_group_max_bytes, measure_append,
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
            Field::new("TimeUnixNano", DataType::UInt64, false),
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
            "v / 3600000000000",
            "\"TimeUnixNano\" / CAST(3600000000000 AS BIGINT UNSIGNED)",
            "bucket(8, v / 24)",
        ] {
            assert!(bounded(sql), "'{sql}' is computed before an append joins");
        }
        for sql in [
            "1000 / v",
            "v / v",
            "v / 0",
            "v / -1",
            "CAST(s AS BIGINT) / 24",
            "v * 24",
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

    /// Claim the group at the head of `queue` for `queued`, as the holder of the
    /// turn does.
    async fn claim(queue: &AppendQueue, queued: &QueuedAppend) -> Option<AppendGroup> {
        let plan = queue.plan(queued).await?;
        queue.claim(&plan)
    }

    /// Queue `members` appends of `rows` rows and `bytes` bytes each, with a key
    /// no other holds when `keyed` and no key otherwise, and return the rows and
    /// appends of each group claimed until none is left.
    async fn groups_of(
        queue: &Arc<AppendQueue>,
        keyed: bool,
        members: usize,
        rows: usize,
        bytes: usize,
    ) -> Vec<(usize, usize)> {
        let table = provider();
        let member_rows: Vec<(Option<i64>, i64)> = (0..rows).map(|_| (None, 1)).collect();
        let data = Arc::new(vec![batch(&member_rows)]);
        let mut queued = Vec::with_capacity(members);
        for member in 0..members {
            let keys = if keyed {
                let key: Box<[u8]> = member.to_be_bytes().into();
                RowKeys::Keyed(Arc::new(std::iter::once(key).collect()))
            } else {
                RowKeys::Unkeyed
            };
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
                    keys,
                    partition: keyed.then(|| Box::from([0])),
                    bytes,
                },
            );
            queued.push(append);
        }
        let last = queued.last().expect("the last append");
        let mut groups = Vec::new();
        while let Some(group) = claim(queue, last).await {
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
                groups_of(&queue, false, members, MEMBER_ROWS, bytes).await,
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
        assert_eq!(
            groups_of(&queue, false, MEMBERS_IN_A_FULL_GROUP + 1, MEMBER_ROWS, 1).await,
            vec![(1_048_576, MEMBERS_IN_A_FULL_GROUP), (MEMBER_ROWS, 1)],
        );
    }

    /// A group of a keyed dataset takes queued appends up to 65,536 rows and 64
    /// MiB as written, however large the backlog and the host's memory: an
    /// append waits for the whole write it is in, so even writes keep the
    /// longest wait short.
    #[tokio::test]
    async fn a_keyed_group_takes_appends_up_to_its_own_bounds() {
        const MEMBER_ROWS: usize = 8_192;
        const MIB: usize = 1024 * 1024;
        const SIXTEEN_GIB: u64 = 16 * 1024 * 1024 * 1024;
        for (members, bytes, expected, why) in [
            (
                9,
                1,
                vec![(65_536, 8), (8_192, 1)],
                "one append past the row bound",
            ),
            (
                33,
                1,
                vec![
                    (65_536, 8),
                    (65_536, 8),
                    (65_536, 8),
                    (65_536, 8),
                    (8_192, 1),
                ],
                "a backlog past the size of a data file",
            ),
            (
                7,
                12 * MIB,
                vec![(40_960, 5), (16_384, 2)],
                "60 MiB fit the byte bound and 72 MiB do not",
            ),
        ] {
            let queue = Arc::new(AppendQueue::for_host_memory(SIXTEEN_GIB));
            assert_eq!(
                groups_of(&queue, true, members, MEMBER_ROWS, bytes).await,
                expected,
                "{why}"
            );
        }
    }

    /// Queue `count` appends keyed by `id` to a table partitioned by
    /// `partition_by`, or not partitioned when it is empty, the `first` with the ids from 8,192 times it, and each
    /// with the 8,192 ids after the one before it.
    async fn enqueue_partitioned(
        queue: &Arc<AppendQueue>,
        table: &Arc<dyn TableProvider>,
        partition_by: &str,
        first: i64,
        count: i64,
    ) -> Vec<QueuedAppend> {
        const ROWS: i64 = 8_192;
        let partition_by =
            (!partition_by.is_empty()).then(|| spicepod::partitioning::PartitionedBy {
                name: "key".to_string(),
                expression: partition_by.to_string(),
            });
        let partition = runtime_table_partition::expression::partition_by_expressions(
            partition_by.as_slice(),
            &datafusion::prelude::SessionContext::new(),
            &datafusion::common::DFSchema::try_from(schema()).expect("schema"),
        )
        .expect("a partition expression");
        let grouping = AppendGrouping {
            partition_key: partition.into_iter().map(|by| by.expression).collect(),
            ..grouping(&["id"], &["id"])
        };
        let mut queued = Vec::new();
        for append in first..first + count {
            let rows: Vec<(Option<i64>, i64)> = (append * ROWS..(append + 1) * ROWS)
                .map(|id| (Some(id), append))
                .collect();
            let data = vec![batch(&rows)];
            let measured = measure_append(&grouping, &schema(), &data);
            let append = queue.reserve(
                TableReference::bare("t"),
                Arc::clone(table),
                schema(),
                Arc::new(data),
                Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            );
            queue.fill(&append, measured);
            queued.push(append);
        }
        queued
    }

    /// A keyed group passes a small group's rows only with rows of one partition.
    #[tokio::test]
    async fn a_keyed_group_of_many_partitions_takes_a_small_groups_rows() {
        for (partition_by, expected, why) in [
            ("", vec![4, 4, 1], "not partitioned"),
            ("id / 1000000", vec![8, 1], "one partition"),
            (
                "id / 40960",
                vec![5, 4],
                "the sixth append is the first in a second partition",
            ),
            (
                "id / 24576",
                vec![4, 4, 1],
                "no four appends in a row are in one partition",
            ),
            (
                "(id + 1) / 32768",
                vec![4, 4, 1],
                "one row of the first four appends is in a second partition",
            ),
            ("id / 8192", vec![4, 4, 1], "a partition for each append"),
            (
                "id / 100",
                vec![4, 4, 1],
                "82 partitions or more in each append",
            ),
            (
                "lpad(CAST(id / 1000000 AS VARCHAR), 65, '0')",
                vec![4, 4, 1],
                "one partition, with too long a key to compare",
            ),
        ] {
            let queue = Arc::new(AppendQueue::default());
            let queued = enqueue_partitioned(&queue, &provider(), partition_by, 0, 9).await;
            let last = queued.last().expect("the last append");
            let mut groups = Vec::new();
            while let Some(group) = claim(&queue, last).await {
                groups.push(group.members.len());
            }
            assert_eq!(groups, expected, "{partition_by}: {why}");
        }
    }

    /// An append without rows is in no partition, so a group holds the rows of
    /// one partition with it as without it.
    #[tokio::test]
    async fn an_append_without_rows_leaves_a_keyed_group_in_one_partition() {
        for (first, next) in [(0, 8), (4, 4)] {
            let queue = Arc::new(AppendQueue::default());
            let table = provider();
            let mut queued = enqueue_partitioned(&queue, &table, "id / 1000000", 0, first).await;
            let data = vec![batch(&[])];
            let empty = queue.reserve(
                TableReference::bare("t"),
                Arc::clone(&table),
                schema(),
                Arc::new(data.clone()),
                Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            );
            queue.fill(
                &empty,
                measure_append(&grouping(&["id"], &["id"]), &schema(), &data),
            );
            queued.push(empty);
            queued.extend(enqueue_partitioned(&queue, &table, "id / 1000000", first, next).await);
            let last = queued.last().expect("the last append");
            let group = claim(&queue, last).await.expect("a group");
            assert_eq!(
                (group.members.len(), group.rows),
                (9, 65_536),
                "the empty append is after {first} others"
            );
        }
    }

    /// The wait for callers ends when the queued appends fill the group they
    /// make: a small group's rows, or a keyed group's when they are in one
    /// partition.
    #[tokio::test(start_paused = true)]
    async fn a_keyed_group_is_waited_for_until_it_is_full() {
        for (partition_by, full, why) in [
            ("id / 1000000", 8, "one partition: 65,536 rows"),
            ("id / 100", 4, "many partitions: 32,768 rows"),
            ("", 4, "not partitioned: 32,768 rows"),
        ] {
            let (queue, table) = queue_after_a_trial(2 * MS, 20 * MS).await;
            let now = tokio::time::Instant::now();
            queue.written(16, 20 * MS);
            let mut queued = enqueue_partitioned(&queue, &table, partition_by, 0, full - 1).await;
            assert_eq!(
                queue.fill_deadline(),
                Some(now + 4 * MS),
                "{why}: one append short"
            );
            queued.extend(enqueue_partitioned(&queue, &table, partition_by, full - 1, 1).await);
            assert_eq!(queue.fill_deadline(), None, "{why}: full");
        }

        let (queue, table) = queue_after_a_trial(2 * MS, 20 * MS).await;
        let now = tokio::time::Instant::now();
        queue.written(16, 20 * MS);
        let mut queued = Vec::new();
        for id in 0..8 {
            assert_eq!(
                queue.fill_deadline(),
                Some(now + 4 * MS),
                "{id} appends of 8 MiB"
            );
            let data = vec![batch(&[(Some(id), 0)])];
            let mut measured = measure_append(&grouping(&["id"], &["id"]), &schema(), &data);
            let append = queue.reserve(
                TableReference::bare("t"),
                Arc::clone(&table),
                schema(),
                Arc::new(data),
                Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            );
            measured.bytes = 8 * 1024 * 1024;
            queue.fill(&append, measured);
            queued.push(append);
        }
        assert_eq!(queue.fill_deadline(), None, "64 MiB fill any keyed group");
    }

    /// A group of a keyed dataset holds no key twice, however far apart the
    /// appends that share it: it stops before the second, which starts the next
    /// group.
    #[tokio::test]
    async fn a_full_keyed_group_stops_before_a_key_it_holds() {
        const MEMBER_ROWS: i64 = 8_192;
        const REPEATS_THE_FIRST_KEY: i64 = 3;
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let mut queued = Vec::new();
        for member in 0..9_i64 {
            let mut rows: Vec<(Option<i64>, i64)> = (0..MEMBER_ROWS)
                .map(|row| (Some(member * MEMBER_ROWS + row), member))
                .collect();
            if member == REPEATS_THE_FIRST_KEY {
                rows[8_191].0 = Some(0);
            }
            queued.push(enqueue(&queue, &table, &rows).await);
        }
        let last = queued.last().expect("the last append");
        let mut groups = Vec::new();
        while let Some(group) = claim(&queue, last).await {
            let values = values(&group.batches);
            groups.push((values[0], group.members.len()));
        }
        assert_eq!(
            groups,
            vec![(0, 3), (REPEATS_THE_FIRST_KEY, 4), (7, 2)],
            "each group's first append and how many it holds"
        );
    }

    /// Appends queued or withdrawn between a group's plan and its claim: the
    /// group holds those planned and still queued, in order, and none queued
    /// since, whose keys were not compared.
    #[tokio::test]
    async fn a_claim_takes_only_planned_appends_still_queued() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let first = enqueue(&queue, &table, &[(Some(1), 10)]).await;
        let second = enqueue(&queue, &table, &[(Some(2), 20)]).await;
        let third = enqueue(&queue, &table, &[(Some(3), 30)]).await;
        let plan = queue.plan(&third).await.expect("third is queued");
        let fourth = enqueue(&queue, &table, &[(Some(3), 31)]).await;
        drop(second);
        let group = queue.claim(&plan).expect("two planned appends are queued");
        assert_eq!(values(&group.batches), vec![10, 30]);
        assert!(!queue.is_queued(&first) && !queue.is_queued(&third));

        let plan = queue.plan(&fourth).await.expect("fourth is queued");
        drop(fourth);
        let fifth = enqueue(&queue, &table, &[(Some(5), 50)]).await;
        assert!(
            queue.claim(&plan).is_none(),
            "every planned append was withdrawn"
        );
        assert!(queue.is_queued(&fifth), "none queued since is claimed");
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
            let groups = groups_of(&queue, false, 33, 1, 8 * MIB).await;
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

        let group = claim(&queue, &second).await.expect("second is queued");
        assert_eq!(values(&group.batches), vec![10, 20, 30]);
        assert_eq!(group.members.len(), 2);
        assert!(claim(&queue, &first).await.is_none(), "first was claimed");

        let group = claim(&queue, &fourth).await.expect("fourth is queued");
        assert_eq!(values(&group.batches), vec![21, 40]);
        assert!(claim(&queue, &third).await.is_none(), "third was claimed");
        assert_eq!(queue.claimed(), (2, 4));
    }

    #[tokio::test]
    async fn a_group_stops_at_another_provider() {
        let queue = Arc::new(AppendQueue::default());
        let (one, other) = (provider(), provider());
        let first = enqueue(&queue, &one, &[(Some(1), 10)]).await;
        let _second = enqueue(&queue, &other, &[(Some(2), 20)]).await;
        let group = claim(&queue, &first).await.expect("first is queued");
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
        let group = claim(&queue, &kept).await.expect("kept is queued");
        assert_eq!(values(&group.batches), vec![10]);
    }

    #[tokio::test]
    async fn a_failed_group_gives_every_member_the_same_error() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let mut first = enqueue(&queue, &table, &[(Some(1), 10)]).await;
        let mut second = enqueue(&queue, &table, &[(Some(2), 20)]).await;
        let group = claim(&queue, &first).await.expect("first is queued");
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
        let group = claim(&queue, &newer).await.expect("the newcomer is queued");
        assert_eq!(
            values(&group.batches),
            vec![10],
            "the older append is written first"
        );
        let group = claim(&queue, &newer)
            .await
            .expect("the newcomer is still queued");
        assert_eq!(
            values(&group.batches),
            vec![20],
            "then the newer copy of key 1"
        );
        assert!(claim(&queue, &older).await.is_none());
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

        let group = claim(&queue, &third).await.expect("third is queued");
        assert_eq!(values(&group.batches), vec![10]);
        assert!(claim(&queue, &first).await.is_none());
        let group = claim(&queue, &third).await.expect("third is still queued");
        assert_eq!(values(&group.batches), vec![20], "written by itself");
        assert!(claim(&queue, &alone).await.is_none());
        let group = claim(&queue, &third).await.expect("third is still queued");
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

        let group = claim(&queue, &first).await.expect("first is queued");
        assert_eq!(
            values(&group.batches),
            vec![10],
            "a group stops before an append still being measured"
        );
        assert!(
            claim(&queue, &third).await.is_none() && queue.is_queued(&third),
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
        let group = claim(&queue, &third).await.expect("third is queued");
        assert_eq!(
            values(&group.batches),
            vec![20, 30],
            "once measured it is written first, with the appends after it"
        );

        let fourth_rows = Arc::new(vec![batch(&[(Some(4), 40)])]);
        let fourth = reserve(&fourth_rows).await;
        let fifth = enqueue(&queue, &table, &[(Some(5), 50)]).await;
        assert!(claim(&queue, &fifth).await.is_none() && queue.is_queued(&fifth));
        let changed = queue.changed();
        tokio::pin!(changed);
        changed.as_mut().enable();
        drop(fourth);
        tokio::time::timeout(std::time::Duration::from_secs(5), changed)
            .await
            .expect("withdrawing the head wakes a waiting turn");
        let group = claim(&queue, &fifth).await.expect("fifth is queued");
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

    /// Queue one append of `rows` rows with no key, measured.
    async fn enqueue_unkeyed(
        queue: &Arc<AppendQueue>,
        table: &Arc<dyn TableProvider>,
        rows: usize,
    ) -> QueuedAppend {
        let member_rows: Vec<(Option<i64>, i64)> = (0..rows).map(|_| (None, 1)).collect();
        let append = queue.reserve(
            TableReference::bare("t"),
            Arc::clone(table),
            schema(),
            Arc::new(vec![batch(&member_rows)]),
            Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
        );
        queue.fill(
            &append,
            MeasuredAppend {
                keys: RowKeys::Unkeyed,
                partition: None,
                bytes: rows * 16,
            },
        );
        append
    }

    const MS: Duration = Duration::from_millis(1);

    /// Tell `queue` of a write of two appends that took `took`, bring its two
    /// callers back `back_after` later, and move the clock to `cycle` after the
    /// write returned, when the next one does. Returns the wait the queue asked
    /// for after the write.
    async fn write_then_callers_back(
        queue: &Arc<AppendQueue>,
        table: &Arc<dyn TableProvider>,
        took: Duration,
        cycle: Duration,
        back_after: Duration,
    ) -> Option<Duration> {
        let now = tokio::time::Instant::now();
        queue.written(2, took);
        let wait = queue.fill_deadline().map(|deadline| deadline - now);
        tokio::time::advance(back_after).await;
        for _ in 0..2 {
            drop(enqueue_unkeyed(queue, table, 1).await);
        }
        tokio::time::advance(cycle.saturating_sub(back_after)).await;
        wait
    }

    /// A queue that has written its first trial, without the wait: writes of
    /// two appends that took `took`, one after another, whose callers were back
    /// `back_after` after each. Its next trial tries the wait, if callers
    /// were back soon enough for one.
    async fn queue_after_a_trial(
        back_after: Duration,
        took: Duration,
    ) -> (Arc<AppendQueue>, Arc<dyn TableProvider>) {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let mut waits = Vec::new();
        for _ in 0..super::TRIAL_WRITES {
            waits.push(write_then_callers_back(&queue, &table, took, took, back_after).await);
        }
        // The last write of a trial already asks as the next trial writes.
        waits.pop();
        assert!(
            waits.iter().all(Option::is_none),
            "the first trial writes without the wait: {waits:?}"
        );
        (queue, table)
    }

    /// The write that follows a group waits for as many appends as that group
    /// answered beside those already queued, for twice the time callers have
    /// been taking, and stops waiting once they are queued.
    #[tokio::test(start_paused = true)]
    async fn the_next_write_waits_for_the_callers_the_last_write_answered() {
        let (queue, table) = queue_after_a_trial(2 * MS, 20 * MS).await;

        // Three appends queued while a group of four was written.
        let mut queued = Vec::new();
        for _ in 0..3 {
            queued.push(enqueue_unkeyed(&queue, &table, 1).await);
        }
        let now = tokio::time::Instant::now();
        queue.written(4, 20 * MS);
        assert_eq!(
            queue.fill_deadline(),
            Some(now + 4 * MS),
            "twice the 2 ms callers have been taking"
        );
        for back in 1..=3 {
            queued.push(enqueue_unkeyed(&queue, &table, 1).await);
            assert_eq!(
                queue.fill_deadline(),
                Some(now + 4 * MS),
                "{back} of the 4 answered callers are back"
            );
        }
        // Reserved, not yet measured: a group would stop before it.
        let last = queue.reserve(
            TableReference::bare("t"),
            Arc::clone(&table),
            schema(),
            Arc::new(vec![batch(&[(None, 1)])]),
            Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
        );
        assert_eq!(queue.fill_deadline(), Some(now + 4 * MS));
        queue.fill(
            &last,
            MeasuredAppend {
                keys: RowKeys::Unkeyed,
                partition: None,
                bytes: 16,
            },
        );
        assert_eq!(queue.fill_deadline(), None, "all seven are queued");
        let group = claim(&queue, &last).await.expect("the group");
        assert_eq!(group.members.len(), 7);
    }

    /// One caller is a group by itself: its next append is written at once.
    #[tokio::test(start_paused = true)]
    async fn a_single_caller_is_never_kept_waiting() {
        let (queue, _table) = queue_after_a_trial(MS, 20 * MS).await;
        queue.written(1, 20 * MS);
        assert_eq!(queue.fill_deadline(), None);
        assert!(matches!(queue.try_take_turn(), Some(FreeTurn::Idle(_))));
    }

    /// An append that finds the turn free and nothing queued still queues while
    /// the last write's callers are due back, and is written at once after it.
    #[tokio::test(start_paused = true)]
    async fn an_append_queues_while_the_last_writes_callers_are_due_back() {
        let (queue, _table) = queue_after_a_trial(MS, 20 * MS).await;
        queue.written(8, 20 * MS);
        assert!(
            matches!(queue.try_take_turn(), Some(FreeTurn::Behind(_))),
            "the first caller back waits for the others"
        );
        tokio::time::advance(2 * MS).await;
        assert!(
            matches!(queue.try_take_turn(), Some(FreeTurn::Idle(_))),
            "none came back within twice the time callers had been taking"
        );
    }

    /// The wait is twice the time callers have been taking, between 1 ms and
    /// 20 ms, and none when callers take longer than half of what a write
    /// usually takes (or 20 ms) or that half is under the 1 ms the runtime's
    /// timers resolve.
    #[tokio::test(start_paused = true)]
    async fn the_wait_is_twice_the_return_time_of_callers_back_within_half_the_write() {
        for (back_after, took, wait, why) in [
            (2 * MS, 20 * MS, Some(4 * MS), "twice the return time"),
            (
                8 * MS,
                20 * MS,
                Some(16 * MS),
                "twice the return time, past half the write",
            ),
            (
                Duration::ZERO,
                20 * MS,
                Some(MS),
                "no less than a timer resolves",
            ),
            (
                10 * MS,
                20 * MS,
                Some(20 * MS),
                "callers back in half the write: the wait may take a whole write",
            ),
            (
                11 * MS,
                20 * MS,
                None,
                "callers back later than half the write",
            ),
            (
                15 * MS,
                Duration::from_secs(1),
                Some(20 * MS),
                "the longest wait",
            ),
            (
                25 * MS,
                Duration::from_secs(1),
                None,
                "later than the longest wait",
            ),
            (
                Duration::ZERO,
                Duration::from_micros(1_998),
                None,
                "half the write is under 1 ms",
            ),
            (Duration::ZERO, 2 * MS, Some(MS), "half the write is 1 ms"),
        ] {
            let (queue, _table) = queue_after_a_trial(back_after, took).await;
            let now = tokio::time::Instant::now();
            queue.written(2, took);
            assert_eq!(queue.fill_deadline(), wait.map(|wait| now + wait), "{why}");
        }
        let (queue, _table) = queue_after_a_trial(MS, 20 * MS).await;
        queue.written(2, 20 * MS);
        queue.write_failed();
        assert_eq!(
            queue.fill_deadline(),
            None,
            "a failed write's callers are not waited for"
        );
    }

    /// A write's usual duration is the median of the last eight, so one long
    /// write among short ones does not make it long, and one short write
    /// among long ones does not make it short.
    #[test]
    fn a_usual_write_is_the_median_of_the_last_eight() {
        let mut fill = super::Fill::default();
        for _ in 0..8 {
            assert_eq!(fill.usual_write(2 * MS), 2 * MS);
        }
        for long_writes in 1..=3 {
            assert_eq!(
                fill.usual_write(60 * MS),
                2 * MS,
                "{long_writes} of the last eight took 60 ms"
            );
        }
        assert_eq!(
            fill.usual_write(60 * MS),
            60 * MS,
            "four of the last eight took 60 ms"
        );
        for _ in 0..4 {
            assert_eq!(fill.usual_write(60 * MS), 60 * MS);
        }
        assert_eq!(fill.usual_write(MS), 60 * MS, "one short write");
    }

    /// Callers back 5 ms after writes that usually take 2 ms are never waited
    /// for, a 60 ms write in every eight included: the writes that follow it
    /// are short again, and a wait could not be repaid.
    #[tokio::test(start_paused = true)]
    async fn one_long_write_among_short_ones_asks_for_no_wait() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        for write in 1..=80 {
            let took = if write % 8 == 0 { 60 * MS } else { 2 * MS };
            assert_eq!(
                write_then_callers_back(&queue, &table, took, took, 5 * MS).await,
                None,
                "write {write} asks for no wait"
            );
        }
    }

    /// The wait is tried only where it gathers the callers: with six of eight
    /// back in 2 ms and the other two out for a whole write, the callers are
    /// timed by the seventh, and no wait is asked for.
    #[tokio::test(start_paused = true)]
    async fn callers_of_whom_a_quarter_stay_out_are_not_waited_for() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        for write in 1..=48 {
            queue.written(8, 20 * MS);
            assert_eq!(
                queue.fill_deadline(),
                None,
                "write {write} asks for no wait"
            );
            tokio::time::advance(2 * MS).await;
            for _ in 0..6 {
                drop(enqueue_unkeyed(&queue, &table, 1).await);
            }
            tokio::time::advance(18 * MS).await;
            for _ in 0..2 {
                drop(enqueue_unkeyed(&queue, &table, 1).await);
            }
        }
    }

    /// Queued appends that already fill a small group are written without
    /// waiting for more.
    #[tokio::test(start_paused = true)]
    async fn a_backlog_that_fills_a_group_is_not_kept_waiting() {
        let (queue, table) = queue_after_a_trial(MS, 20 * MS).await;
        let mut queued = Vec::new();
        for _ in 0..3 {
            queued.push(enqueue_unkeyed(&queue, &table, 8_192).await);
        }
        queue.written(4, 20 * MS);
        assert!(queue.fill_deadline().is_some(), "24,576 rows queued");
        queued.push(enqueue_unkeyed(&queue, &table, 8_192).await);
        assert_eq!(
            queue.fill_deadline(),
            None,
            "32,768 rows fill a small group, with 3 of the 7 awaited appends missing"
        );
    }

    /// Appends that arrive at their own pace, one every 5 ms whatever was
    /// answered, are never waited for: a 20 ms write answers four, and four
    /// more take 20 ms to arrive, longer than half a write.
    #[tokio::test(start_paused = true)]
    async fn appends_arriving_at_their_own_pace_are_not_waited_for() {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        for write in 1..=48 {
            queue.written(4, 20 * MS);
            assert_eq!(
                queue.fill_deadline(),
                None,
                "write {write} asks for no wait"
            );
            for _ in 0..4 {
                tokio::time::advance(5 * MS).await;
                drop(enqueue_unkeyed(&queue, &table, 1).await);
            }
        }
    }

    /// What a test tells the queue of one write: the appends it stored, how
    /// long it took, and how long after the write before it returned it began.
    /// `failed_first` reports a write that failed, as long, ahead of it.
    #[derive(Clone, Copy)]
    struct Wrote {
        appends: usize,
        took: Duration,
        after: Duration,
        failed_first: bool,
    }

    /// A write without the wait: two appends in 20 ms, begun as the write
    /// before it returned. A trial of them takes 10 ms for each append.
    const PLAIN: Wrote = Wrote {
        appends: 2,
        took: Duration::from_millis(20),
        after: Duration::ZERO,
        failed_first: false,
    };

    /// A write of `appends` appends that took `took` and began `after` after
    /// the write before it returned.
    const fn wrote(appends: usize, took: Duration, after: Duration) -> Wrote {
        Wrote {
            appends,
            took,
            after,
            failed_first: false,
        }
    }

    /// Tell a queue of `writes` writes, one after another. `write` gives each
    /// from its number (the first is 1) and whether its trial waits. The
    /// callers of a write are back 2 ms after it returned. Returns the way of
    /// each run of writes, `W` with the wait and `P` without, and how many
    /// writes the run had.
    async fn ways_of(writes: usize, write: impl Fn(usize, bool) -> Wrote) -> String {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let mut runs: Vec<(char, usize)> = Vec::new();
        let mut callers = 0;
        for number in 1..=writes {
            let waits = queue.waits();
            let way = if waits { 'W' } else { 'P' };
            match runs.last_mut() {
                Some((last, count)) if *last == way => *count += 1,
                _ => runs.push((way, 1)),
            }
            let this = write(number, waits);
            let begins_and_takes = this.after + this.took;
            let back_after = (2 * MS).min(begins_and_takes);
            tokio::time::advance(back_after).await;
            for _ in 0..callers {
                drop(enqueue_unkeyed(&queue, &table, 1).await);
            }
            tokio::time::advance(begins_and_takes.saturating_sub(back_after)).await;
            if this.failed_first {
                queue.write_failed();
                tokio::time::advance(begins_and_takes).await;
            }
            queue.written(this.appends, this.took);
            callers = this.appends;
        }
        runs.iter()
            .map(|(way, count)| format!("{way}{count}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// A write with the wait that pays: four appends in 22 ms, begun 8 ms
    /// after the write before it returned. Its trial takes 7.5 ms for each
    /// append, against the 10 ms of [`PLAIN`], though each of its writes
    /// comes later than a plain one.
    const PAYS: Wrote = wrote(4, Duration::from_millis(22), Duration::from_millis(8));

    /// The wait is kept while more appends are stored with it. After its first
    /// trial the queue tries the wait, writes one more trial without it, and
    /// compares the wait with both; the wait wins, so it does all of that once
    /// more, and keeps the wait when it wins again. A trial without the wait
    /// is then clearly behind, so it ends after its sixth write, and the wait
    /// is held for twice as many trials each time: 2, 4, 8, then 16.
    #[tokio::test(start_paused = true)]
    async fn the_wait_is_kept_while_more_appends_are_stored_with_it() {
        assert_eq!(
            ways_of(664, |_, waits| if waits { PAYS } else { PLAIN }).await,
            "P16 W16 P16 W16 P16 W16 P6 W48 P6 W80 P6 W144 P6 W272"
        );
    }

    /// One comparison does not change the kept way. A wait that stores more
    /// appends in its first trial and no more in its second is not kept; and
    /// a kept wait is not dropped for one trial without it that stores as
    /// many appends as fast, when the trial that follows at once does not.
    #[tokio::test(start_paused = true)]
    async fn one_comparison_does_not_change_the_kept_way() {
        assert_eq!(
            ways_of(144, |number, waits| if waits && number <= 32 {
                PAYS
            } else {
                PLAIN
            })
            .await,
            "P16 W16 P16 W16 P48 W16 P16"
        );
        let as_many = wrote(4, 22 * MS, Duration::ZERO);
        assert_eq!(
            ways_of(182, |number, waits| {
                match (waits, (97..=112).contains(&number)) {
                    (true, _) => PAYS,
                    (false, true) => as_many,
                    (false, false) => PLAIN,
                }
            })
            .await,
            "P16 W16 P16 W16 P16 W16 P16 W16 P6 W48"
        );
    }

    /// A write far longer than usual does not decide a trial. One write in
    /// every trial without the wait takes ten times as long as the rest, and
    /// the wait stores no more appends than writing without it: counted for
    /// all it took, each long write would make the wait look half as fast
    /// again, and the wait would be kept.
    #[tokio::test(start_paused = true)]
    async fn a_long_write_does_not_decide_a_trial() {
        assert_eq!(
            ways_of(352, |number, waits| if !waits && number % 16 == 8 {
                wrote(2, 200 * MS, Duration::ZERO)
            } else {
                PLAIN
            })
            .await,
            "P16 W16 P48 W16 P80 W16 P144 W16"
        );
    }

    /// The wait is dropped when no more appends are stored with it, and tried
    /// again after two trials, then four, then eight.
    #[tokio::test(start_paused = true)]
    async fn the_wait_is_dropped_when_no_more_appends_are_stored_with_it() {
        // Four appends in 24 ms, begun 16 ms late: 10 ms for each, as without.
        let ties = wrote(4, 24 * MS, 16 * MS);
        assert_eq!(
            ways_of(352, |_, waits| if waits { ties } else { PLAIN }).await,
            "P16 W16 P48 W16 P80 W16 P144 W16"
        );
        // Less time for each append by less than one part in ten is not less.
        let barely = wrote(4, 24 * MS, Duration::from_micros(12_400));
        assert_eq!(
            ways_of(96, |_, waits| if waits { barely } else { PLAIN }).await,
            "P16 W16 P48 W16"
        );
        let just = wrote(4, 24 * MS, 12 * MS);
        assert_eq!(
            ways_of(176, |_, waits| if waits { just } else { PLAIN }).await,
            "P16 W16 P16 W16 P16 W16 P16 W48 P16",
            "9 ms against 10 ms for each append is one part in ten: the wait is kept, \
             and a trial without it, not clearly behind, runs all its writes"
        );
    }

    /// A trial of the wait that stores clearly fewer appends ends after its
    /// sixth write: three appends in 22 ms, begun 14 ms late, are 12 ms for
    /// each against 10 ms. A trial cut short only doubles the trials before
    /// the wait is tried again: so few writes may hold one long one.
    #[tokio::test(start_paused = true)]
    async fn a_trial_of_the_wait_that_is_clearly_behind_ends_early() {
        let behind = wrote(3, 22 * MS, 14 * MS);
        assert_eq!(
            ways_of(312, |_, waits| if waits { behind } else { PLAIN }).await,
            "P16 W6 P48 W6 P80 W6 P144 W6"
        );
        // Behind by less than one part in ten of its own time is not clearly
        // behind: the trial runs all its writes.
        let a_little = wrote(4, 24 * MS, 20 * MS);
        assert_eq!(
            ways_of(96, |_, waits| if waits { a_little } else { PLAIN }).await,
            "P16 W16 P48 W16"
        );
    }

    /// A kept wait that stops paying is tried against writing without it at
    /// once, not after the trials it was to be held for. From write 181 a
    /// write with the wait takes 11 ms for each append: the trial that holds
    /// writes 173 to 188 is clearly behind the wait's own time when it last
    /// won, so a trial without the wait follows it. It wins, is tried again
    /// at once, and wins again: the wait is dropped.
    #[tokio::test(start_paused = true)]
    async fn a_kept_wait_that_stops_paying_is_tried_against_no_wait_at_once() {
        let no_longer = wrote(4, 24 * MS, 20 * MS);
        assert_eq!(
            ways_of(268, |number, waits| match (waits, number > 180) {
                (false, _) => PLAIN,
                (true, false) => PAYS,
                (true, true) => no_longer,
            })
            .await,
            "P16 W16 P16 W16 P16 W16 P6 W48 P6 W32 P16 W16 P16 W16 P16"
        );
    }

    /// A load that speeds up does not make the later trial win. Every write
    /// begins sooner than the one before, with the wait or without it, until
    /// none waits to begin: the first trial of the wait takes a fifth less
    /// time for each append than the trial before it, and as much as the mean
    /// of that trial and the one after. It is compared with both, and stores
    /// no more appends than they do.
    #[tokio::test(start_paused = true)]
    async fn a_load_that_speeds_up_does_not_make_the_later_trial_win() {
        assert_eq!(
            ways_of(112, |number, _| {
                let sooner = u64::try_from(number).expect("a small number") * 420;
                wrote(
                    2,
                    20 * MS,
                    Duration::from_micros(20_000_u64.saturating_sub(sooner)),
                )
            })
            .await,
            "P16 W16 P48 W16 P16"
        );
    }

    /// Time in which nothing arrives is not the wait's doing: a write that
    /// begins two seconds after the one before it does not end a kept wait.
    #[tokio::test(start_paused = true)]
    async fn an_idle_gap_does_not_end_a_kept_wait() {
        assert_eq!(
            ways_of(268, |number, waits| match (waits, number == 200) {
                (false, _) => PLAIN,
                (true, false) => PAYS,
                (true, true) => wrote(4, 22 * MS, Duration::from_secs(2)),
            })
            .await,
            "P16 W16 P16 W16 P16 W16 P6 W48 P6 W80 P6 W26"
        );
    }

    /// Nor are writes that fail: six of them among the writes of one trial do
    /// not end a kept wait.
    #[tokio::test(start_paused = true)]
    async fn failed_writes_do_not_end_a_kept_wait() {
        assert_eq!(
            ways_of(268, |number, waits| {
                match (waits, (195..=200).contains(&number)) {
                    (false, _) => PLAIN,
                    (true, false) => PAYS,
                    (true, true) => Wrote {
                        failed_first: true,
                        ..PAYS
                    },
                }
            })
            .await,
            "P16 W16 P16 W16 P16 W16 P6 W48 P6 W80 P6 W26"
        );
    }

    /// Run `callers` callers that each send `rounds` appends, the next one
    /// `turnaround` after the last was answered, to a dataset whose every write
    /// takes `write_takes`. Returns the appends each write stored, in order.
    /// Both are whole milliseconds: the paused clock moves in steps of one.
    async fn closed_loop(
        callers: usize,
        rounds: usize,
        write_takes: Duration,
        turnaround: Duration,
    ) -> Vec<usize> {
        let queue = Arc::new(AppendQueue::default());
        let table = provider();
        let writes = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for _ in 0..callers {
            let queue = Arc::clone(&queue);
            let table = Arc::clone(&table);
            let writes = Arc::clone(&writes);
            tasks.push(tokio::spawn(async move {
                for _ in 0..rounds {
                    match queue.try_take_turn() {
                        Some(FreeTurn::Idle(turn)) => {
                            tokio::time::sleep(write_takes).await;
                            writes.lock().push(1);
                            queue.written(1, write_takes);
                            drop(turn);
                        }
                        turn => {
                            let mut queued = enqueue_unkeyed(&queue, &table, 1).await;
                            drop(turn);
                            let outcome = queued
                                .until_written(|group, turn| {
                                    let queue = Arc::clone(&queue);
                                    let writes = Arc::clone(&writes);
                                    tokio::spawn(async move {
                                        tokio::time::sleep(write_takes).await;
                                        let appends = group.members.len();
                                        writes.lock().push(appends);
                                        queue.written(appends, write_takes);
                                        group.completion.complete(&Ok(()));
                                        drop(turn);
                                    });
                                })
                                .await;
                            assert!(matches!(outcome, Ok(Ok(()))), "the append is stored");
                        }
                    }
                    tokio::time::sleep(turnaround).await;
                }
            }));
        }
        for task in tasks {
            task.await.expect("caller");
        }
        writes.lock().clone()
    }

    /// Callers that each send their next append as soon as the last is answered
    /// come to be all written by every write, not by every second one. Eight
    /// callers' 480 appends: the first trial writes one append and seven in
    /// turn, 16 writes for 64 appends; the queue then tries the wait, and every
    /// write holds one append of each caller, 16 writes for 128; it writes one
    /// more trial without the wait to compare the wait with, 16 writes for 64;
    /// the wait won, so it does both once more; and it keeps the wait: 4
    /// writes for the last 32. Without the wait they would take 8.
    #[tokio::test(start_paused = true)]
    async fn callers_that_come_straight_back_share_every_write() {
        for turnaround in [MS, 6 * MS, 9 * MS] {
            let started = tokio::time::Instant::now();
            let writes = closed_loop(8, 60, 20 * MS, turnaround).await;
            let mut expected = [1, 7].repeat(8);
            expected.extend([8; 16]);
            expected.extend([1, 7].repeat(8));
            expected.extend([8; 16]);
            expected.extend([1, 7].repeat(8));
            expected.extend([8; 4]);
            assert_eq!(writes, expected, "callers back after {turnaround:?}");
            // 84 writes, and a turnaround before each of the 36 that waited
            // for the callers, before the first of each of the two trials
            // that followed a trial of the wait, and after the last.
            assert_eq!(
                started.elapsed(),
                84 * 20 * MS + 39 * turnaround,
                "callers back after {turnaround:?}"
            );
        }
    }

    /// Two callers that alternate, each written alone while the other waits,
    /// are written together once the queue has tried the wait.
    #[tokio::test(start_paused = true)]
    async fn two_callers_that_alternate_come_to_share_a_write() {
        let writes = closed_loop(2, 24, 20 * MS, MS).await;
        let mut expected = vec![1; 16];
        expected.extend([2; 16]);
        assert_eq!(writes, expected);
    }

    /// One caller's appends are each written at once, alone: 10 writes and 10
    /// turnarounds, with no wait.
    #[tokio::test(start_paused = true)]
    async fn one_caller_writes_each_append_at_once() {
        let started = tokio::time::Instant::now();
        let writes = closed_loop(1, 10, 20 * MS, MS).await;
        assert_eq!(writes, vec![1; 10]);
        assert_eq!(started.elapsed(), 10 * (20 * MS + MS));
    }

    /// Callers that come back later than half a write are never waited for:
    /// they keep alternating, one append in a write and seven in the next, and
    /// 40 writes and the last turnaround are all the time taken.
    #[tokio::test(start_paused = true)]
    async fn callers_that_come_back_late_are_not_waited_for() {
        let started = tokio::time::Instant::now();
        let writes = closed_loop(8, 20, 20 * MS, 15 * MS).await;
        assert_eq!(writes, [1, 7].repeat(20));
        assert_eq!(started.elapsed(), 40 * 20 * MS + 15 * MS);
    }
}
