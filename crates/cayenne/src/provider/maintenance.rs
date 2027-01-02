/*
Copyright 2025-2026 The Spice.ai OSS Authors
Licensed under the Apache License, Version 2.0 (the "License");
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Post-write maintenance scheduling state and protected-snapshot maintenance
//! triggers.
//!
//! Holds the coalescing [`PostWriteMaintenance`] debounce state plus the
//! count/age-based [`SnapshotMaintenanceTrigger`] evaluation over the protected
//! snapshot set (with bounded, de-duplicated warning emission via
//! [`BoundedFifoSet`]). The provider drives these from its write path.

use super::column_stats::ColumnStatsAccumulator;
use crate::bounded_fifo::BoundedFifoSet;
use parking_lot::Mutex as ParkingMutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Cap on the number of distinct protected-snapshot warning keys retained, to
/// bound the dedup set used by age-based maintenance warnings.
pub(crate) const PROTECTED_SNAPSHOT_AGE_WARNING_KEY_LIMIT: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SnapshotMaintenanceTrigger {
    ProtectedSnapshotCount {
        protected_snapshot_count: usize,
        trigger_count: usize,
    },
    ProtectedSnapshotAge {
        protected_snapshot_count: usize,
        oldest_snapshot_age: Duration,
        trigger_age: Duration,
    },
    SmallFileCount {
        number_picker_candidate_files: usize,
        compaction_trigger_files: usize,
    },
    /// The in-memory key deletion index has grown past the point where it must be
    /// reclaimed, on a table whose only reclaiming pass is the current-snapshot
    /// full rewrite. `over_memory_ceiling` distinguishes the routine size trigger
    /// from the OOM backstop, which is worth a WARN.
    DeletionIndexSize {
        deletion_index_len: usize,
        trigger_len: usize,
        over_memory_ceiling: bool,
    },
    /// Key deletion vectors have accumulated past their trigger on a key-delete
    /// table whose current snapshot holds rows they may hide. A change stream
    /// writes one a commit, and none of them is reclaimed while those rows are
    /// unrewritten, however small the deletion index stays.
    DeletionVectorFiles {
        deletion_vector_files: usize,
        trigger_files: usize,
    },
}

fn should_warn_protected_snapshot_age(
    warning_keys: &ParkingMutex<BoundedFifoSet>,
    snapshot_id: &str,
    warning_kind: &'static str,
) -> bool {
    warning_keys
        .lock()
        .insert_new(format!("{warning_kind}:{snapshot_id}"))
}

fn protected_snapshot_age(
    warning_keys: &ParkingMutex<BoundedFifoSet>,
    snapshot_id: &str,
    now: SystemTime,
) -> Option<Duration> {
    // Protected snapshot ids are generated as UUIDv7 values by
    // `commit_on_conflict_publish`; imported or future ids that
    // do not preserve that invariant are ignored for age-triggered maintenance
    // and still participate in count-triggered maintenance.
    let Ok(snapshot_uuid) = uuid::Uuid::parse_str(snapshot_id) else {
        if should_warn_protected_snapshot_age(warning_keys, snapshot_id, "invalid_uuid") {
            tracing::warn!(
                snapshot_id,
                "Cayenne protected snapshot id is not a valid UUID; ignoring it for age-based maintenance"
            );
        }
        return None;
    };
    let Some(timestamp) = snapshot_uuid.get_timestamp() else {
        if should_warn_protected_snapshot_age(warning_keys, snapshot_id, "missing_uuid_timestamp") {
            tracing::warn!(
                snapshot_id,
                "Cayenne protected snapshot id does not contain a UUID timestamp; ignoring it for age-based maintenance"
            );
        }
        return None;
    };
    let (seconds, nanos) = timestamp.to_unix();
    let Some(snapshot_time) = UNIX_EPOCH.checked_add(Duration::new(seconds, nanos)) else {
        if should_warn_protected_snapshot_age(warning_keys, snapshot_id, "timestamp_overflow") {
            tracing::warn!(
                snapshot_id,
                "Cayenne protected snapshot timestamp overflowed SystemTime; ignoring it for age-based maintenance"
            );
        }
        return None;
    };
    if let Ok(age) = now.duration_since(snapshot_time) {
        Some(age)
    } else {
        if should_warn_protected_snapshot_age(warning_keys, snapshot_id, "future_timestamp") {
            tracing::warn!(
                snapshot_id,
                "Cayenne protected snapshot timestamp is in the future; ignoring it for age-based maintenance"
            );
        }
        None
    }
}

/// Can a bake that would otherwise have fewer than two inputs include its
/// recent snapshots? An active stream keeps its tail, even if the oldest
/// snapshot alone would already have triggered post-write maintenance.
pub(super) fn bake_tail_has_settled(
    warning_keys: &ParkingMutex<BoundedFifoSet>,
    protected: &HashMap<String, i64>,
    keep_recent: usize,
    trigger_age: Option<Duration>,
    now: SystemTime,
) -> bool {
    let Some(age) = trigger_age else {
        return false;
    };
    // Only inspect the small set the normal count gate would turn away.
    (2..keep_recent + 2).contains(&protected.len())
        && protected.keys().all(|id| {
            protected_snapshot_age(warning_keys, id, now).is_some_and(|elapsed| elapsed >= age)
        })
}

fn oldest_protected_snapshot_age(
    warning_keys: &ParkingMutex<BoundedFifoSet>,
    protected_snapshots: &HashMap<String, i64>,
    now: SystemTime,
) -> Option<Duration> {
    protected_snapshots
        .keys()
        .filter_map(|snapshot_id| protected_snapshot_age(warning_keys, snapshot_id, now))
        .max()
}

pub(crate) fn duration_millis_saturating(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

pub(crate) fn protected_snapshot_maintenance_trigger(
    warning_keys: &ParkingMutex<BoundedFifoSet>,
    protected_snapshots: &HashMap<String, i64>,
    trigger_count: usize,
    trigger_age: Option<Duration>,
    now: SystemTime,
) -> Option<SnapshotMaintenanceTrigger> {
    let protected_snapshot_count = protected_snapshots.len();
    let trigger_count = trigger_count.max(1);
    if protected_snapshot_count >= trigger_count {
        return Some(SnapshotMaintenanceTrigger::ProtectedSnapshotCount {
            protected_snapshot_count,
            trigger_count,
        });
    }

    // Age parsing only runs below the count trigger; above it, the cheaper
    // count trigger short-circuits before scanning snapshot ids.
    let trigger_age = trigger_age?;
    let oldest_snapshot_age =
        oldest_protected_snapshot_age(warning_keys, protected_snapshots, now)?;
    if oldest_snapshot_age >= trigger_age {
        Some(SnapshotMaintenanceTrigger::ProtectedSnapshotAge {
            protected_snapshot_count,
            oldest_snapshot_age,
            trigger_age,
        })
    } else {
        None
    }
}

/// The statistics and live-row deltas of the coalesced writes whose rows were
/// published under one statistics epoch.
#[derive(Default)]
pub(crate) struct QueuedStatistics {
    pub(crate) stats: Option<Arc<ColumnStatsAccumulator>>,
    /// The statistics of rows an inline flush moved into a data file. The
    /// writes that buffered those rows queue their own statistics, in
    /// `stats`, which count the rows and their nulls; these add what the
    /// flush alone has, the rows' distinct-value sketches, and widen the
    /// bounds to the rows.
    pub(crate) flushed: Option<Arc<ColumnStatsAccumulator>>,
    /// Net change to the live row count across the coalesced writes
    /// (`inserted - superseded - deleted`). Accumulated alongside `stats` and
    /// applied as a [`RowCountUpdate::Delta`] when the stats are persisted.
    pub(crate) live_rows_delta: i64,
    /// How many separate deltas were folded into `live_rows_delta`, carried
    /// with the state so a drain can retire exactly the ones it persisted from
    /// [`PostWriteMaintenance::outstanding_live_rows_deltas`].
    pub(crate) live_rows_delta_count: u64,
}

impl QueuedStatistics {
    /// Fold `other` into this one. `live_schema` is the table's live logical
    /// schema: bounds accumulated under different logical schemas cannot be
    /// merged, so when the two disagree the one that does not match
    /// `live_schema` is kept, and persistence then rejects the whole coalesced
    /// update and taints its row-count deltas.
    pub(crate) fn merge(&mut self, other: Self, live_schema: &arrow_schema::Schema) {
        if let Some(stats) = other.stats {
            match &self.stats {
                Some(existing) if existing.schema() == stats.schema() => {
                    existing.merge_from(&stats);
                }
                // An old-schema publisher can queue after a new one. Its stale
                // schema must invalidate this entire update too.
                Some(existing) if existing.schema() == live_schema => {
                    self.stats = Some(stats);
                }
                Some(_) => {}
                None => self.stats = Some(stats),
            }
        }
        // No count rides on a flush's statistics, so one at another schema
        // invalidates nothing: the one at the live schema is kept, and what
        // the other held is not recorded.
        if let Some(flushed) = other.flushed {
            match &self.flushed {
                Some(existing) if existing.schema() == flushed.schema() => {
                    existing.merge_from(&flushed);
                }
                Some(existing) if existing.schema() == live_schema => {}
                Some(_) | None => self.flushed = Some(flushed),
            }
        }
        self.live_rows_delta = self.live_rows_delta.saturating_add(other.live_rows_delta);
        self.live_rows_delta_count = self
            .live_rows_delta_count
            .saturating_add(other.live_rows_delta_count);
    }
}

#[derive(Default)]
pub(crate) struct PostWriteMaintenanceState {
    /// Queued statistics keyed by the statistics epoch their rows were
    /// published under, so the ones an overwrite or a full rewrite has since
    /// counted can be dropped without the ones it has not.
    pub(crate) statistics: BTreeMap<u64, QueuedStatistics>,
    pub(crate) refresh_listing: bool,
    /// Set when the writer wants retention filters applied. Coalesces — multiple
    /// writes scheduling retention collapse to one scan per debounce window.
    pub(crate) retention_requested: bool,
    /// Set when a write wants the metastore WAL drained but has no other
    /// maintenance to contribute. Every pass ends in a WAL checkpoint, so this
    /// only has to keep the pass from being skipped as empty. Coalesces with the
    /// rest of the debounce window: a burst of writes drains the WAL once.
    pub(crate) wal_checkpoint_requested: bool,
}

impl PostWriteMaintenanceState {
    pub(crate) fn is_empty(&self) -> bool {
        self.statistics.is_empty()
            && !self.refresh_listing
            && !self.retention_requested
            && !self.wal_checkpoint_requested
    }
}

/// What one retention pass did.
///
/// `Deferred` is not a failure and not an empty delete: the pass declined to run because
/// materializing the inline corpus while a staged inline-conflict tombstone, a mem-tier
/// seal shadow, or an append finalization is in flight would resurrect a superseded row
/// or serve a live one twice. Keeping it distinct from `Deleted(0)` is what lets each
/// caller pick its own retry — the background loop has a debounce to retry after, the
/// synchronous drain does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetentionPass {
    Deleted(u64),
    /// Deferred behind something that publishes within milliseconds — an unpublished
    /// inline-conflict tombstone or a staged append mid-finalize. Worth re-arming: the
    /// next debounce almost certainly finds the window closed.
    DeferredTransient,
    /// Deferred behind a mem-tier seal shadow, which is NOT transient: it stands until
    /// the next full checkpoint — 10s by default, and indefinitely when the age trigger
    /// is off and the size gate is unmet. Re-arming would poll at the debounce interval
    /// for that whole span, dragging `run_maintenance_state`'s metastore vacuum and WAL
    /// checkpoint tail along on every pass. The checkpoint that clears a shadow arms
    /// retention itself (see `checkpoint_mem_tier_inner`), so waiting for it costs one
    /// checkpoint of latency and no polling.
    DeferredUntilCheckpoint,
    /// Deferred behind writes that the dataset's ingest log acknowledged and the table has
    /// not committed: the pass applies to the rows acknowledged before it, so it runs once
    /// they are in the table. Not re-armed: the commit that adds them requests retention
    /// itself, and a pass before it would find the same writes waiting.
    DeferredUntilCommitted,
}

/// Spacing between background retention passes after consecutive failures.
///
/// A retention pass that fails for a reason that does not clear on its own (a
/// `retention_sql` whose implicit cast cannot convert a stored value, say)
/// would otherwise be retried on every post-write debounce, about ten times a
/// second, each logging an error. The delay doubles from
/// [`Self::BASE_DELAY`] per consecutive failure up to [`Self::MAX_DELAY`], and
/// resets once a pass completes.
///
/// Each failure arms a one-shot retry timer tagged with the backoff's
/// `generation`. Any later failure or success moves the generation on, so a
/// timer armed for an earlier failure finds itself obsolete when it wakes and
/// does not queue a pass: a synchronous drain that already ran the owed retry
/// is not followed by a stray pass from the old timer, and an old timer cannot
/// fire a newer failure's retry ahead of that failure's own backoff.
#[derive(Debug, Default)]
pub(crate) struct RetentionBackoff {
    consecutive_failures: u32,
    retry_at: Option<tokio::time::Instant>,
    /// Bumped on every failure and success; never reset, so a stale timer's
    /// tag cannot come back into use.
    generation: u64,
}

impl RetentionBackoff {
    pub(crate) const BASE_DELAY: Duration = Duration::from_secs(1);
    pub(crate) const MAX_DELAY: Duration = Duration::from_secs(300);

    /// Delay before the retry that follows the `failures`-th consecutive failure.
    pub(crate) fn delay_after(failures: u32) -> Duration {
        let doublings = failures.saturating_sub(1).min(16);
        Self::BASE_DELAY
            .saturating_mul(1_u32 << doublings)
            .min(Self::MAX_DELAY)
    }

    /// Record a failed pass at `now`; returns the attempt number and the delay
    /// before the next one. The retry timer armed for this failure should be
    /// tagged with [`Self::generation`] read under the same lock.
    pub(crate) fn record_failure(&mut self, now: tokio::time::Instant) -> (u32, Duration) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let delay = Self::delay_after(self.consecutive_failures);
        self.retry_at = Some(now + delay);
        self.generation = self.generation.wrapping_add(1);
        (self.consecutive_failures, delay)
    }

    /// Record a completed pass: clears the owed retry and invalidates any retry
    /// timer still sleeping.
    pub(crate) fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.retry_at = None;
        self.generation = self.generation.wrapping_add(1);
    }

    /// Tag for the retry timer armed by the most recent failure.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Whether a retry timer tagged `generation` still owns the owed retry,
    /// i.e. no pass has completed or failed since it was armed.
    pub(crate) fn timer_is_current(&self, generation: u64) -> bool {
        self.retry_at.is_some() && self.generation == generation
    }

    /// Whether a background pass at `now` should leave retention to the
    /// scheduled retry.
    pub(crate) fn is_waiting(&self, now: tokio::time::Instant) -> bool {
        self.retry_at.is_some_and(|retry_at| now < retry_at)
    }

    /// Failures since the last completed pass.
    #[cfg(test)]
    pub(crate) fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

    /// Whether a failed pass still owes a retry.
    pub(crate) fn retry_owed(&self) -> bool {
        self.retry_at.is_some()
    }
}

pub(crate) enum RetentionFailureAction {
    Requeue,
    ReturnError,
}

#[derive(Default)]
pub(crate) struct PostWriteMaintenance {
    pub(crate) state: ParkingMutex<PostWriteMaintenanceState>,
    pub(crate) scheduled: AtomicBool,
    /// Held while a pass takes the queued state and applies it, so that a drain
    /// waits for a pass already applying some of what it is to wait for.
    pub(crate) pass: tokio::sync::Mutex<()>,
    /// Backoff after failed background retention passes.
    pub(crate) retention_backoff: ParkingMutex<RetentionBackoff>,
    /// How many live-row deltas the persisted `num_rows` does not include yet.
    ///
    /// Shared with every outstanding [`OutstandingLiveRowsDelta`], which is what
    /// lets a writer mark its delta outstanding before the commit that publishes
    /// its rows and release it again if that commit never happens.
    outstanding_live_rows_deltas: Arc<AtomicU64>,
    /// The epoch each write stamps its delta with when it makes its rows
    /// visible. Advanced by an overwrite when it replaces the table's rows and
    /// by a full rewrite when it captures its input, each while holding every
    /// lock a write stamps under (`write_lock`, or the visibility lock), so a
    /// delta stamped below an advance belongs to rows visible before it.
    statistics_epoch: AtomicU64,
    /// Deltas stamped below this epoch are already in the persisted count: an
    /// overwrite or a full rewrite has written a count that includes or
    /// replaces their rows. Raised under the statistics persistence lock and
    /// the `state` lock, and read under either.
    counted_below_epoch: AtomicU64,
}

impl PostWriteMaintenance {
    /// The current statistics epoch. Every reader reads it under a lock held
    /// by whatever advances it, so it needs no ordering of its own.
    pub(crate) fn statistics_epoch(&self) -> u64 {
        self.statistics_epoch.load(Ordering::Relaxed)
    }

    /// The epoch below which queued deltas are already in the persisted count.
    pub(crate) fn counted_below_epoch(&self) -> u64 {
        self.counted_below_epoch.load(Ordering::Relaxed)
    }

    /// Take the queued state.
    pub(crate) fn take_state(&self) -> PostWriteMaintenanceState {
        std::mem::take(&mut *self.state.lock())
    }

    /// Start a new statistics epoch for a full rewrite about to capture its
    /// input, and return it. Call it holding `write_lock` and the visibility
    /// lock until the capture is taken: every write stamped below the returned
    /// epoch then has its rows in the input, and none stamped with it does.
    /// Nothing is dropped until the rewrite writes its count and calls
    /// [`Self::count_below_epoch`].
    pub(crate) fn start_statistics_epoch_for_rewrite(&self) -> u64 {
        let _state = self.state.lock();
        self.statistics_epoch.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Start a new statistics epoch for an overwrite that has just replaced the
    /// table's rows, dropping the queued statistics and live-row deltas.
    ///
    /// Every queued delta, and every delta stamped with an earlier epoch that
    /// is queued later, describes rows the overwrite replaced; added to the
    /// overwrite's count, it would count them again. Retention and listing
    /// requests stay queued.
    pub(crate) fn start_statistics_epoch_after_overwrite(&self) {
        let discarded = {
            let mut guard = self.state.lock();
            let epoch = self.statistics_epoch.fetch_add(1, Ordering::Relaxed) + 1;
            self.count_below_epoch_locked(&mut guard, epoch)
        };
        self.retire_applied_live_rows_deltas(discarded);
    }

    /// Record that the persisted count includes the rows of every write
    /// stamped below `epoch`, dropping their queued statistics and deltas.
    /// Call it holding the statistics persistence lock, right after writing
    /// that count. Deltas stamped later stay queued.
    pub(crate) fn count_below_epoch(&self, epoch: u64) {
        let discarded = self.count_below_epoch_locked(&mut self.state.lock(), epoch);
        self.retire_applied_live_rows_deltas(discarded);
    }

    /// Raise the counted floor to `epoch` and drop the queued statistics below
    /// it. Returns how many queued deltas were dropped; the caller retires
    /// them once the `state` lock is released, since the persisted count now
    /// includes them.
    fn count_below_epoch_locked(&self, state: &mut PostWriteMaintenanceState, epoch: u64) -> u64 {
        self.counted_below_epoch.fetch_max(epoch, Ordering::Relaxed);
        let kept = state.statistics.split_off(&epoch);
        std::mem::replace(&mut state.statistics, kept)
            .into_values()
            .map(|queued| queued.live_rows_delta_count)
            .sum()
    }

    /// Whether a live-row delta has been queued that the persisted `num_rows`
    /// does not yet include.
    ///
    /// The rows themselves are visible to scans the moment the write commits;
    /// the count that describes them lands later, on the maintenance task. Any
    /// reader deciding whether the maintained count is a *provably exact* live
    /// count has to treat that gap as drift, because the in-memory proxies for
    /// it (resident inline rows, mem-tier tombstones) are cleared by a
    /// checkpoint that does not drain this queue.
    ///
    /// Errs toward reporting drift: a delta stays outstanding until a persist
    /// folds it into `num_rows`, or until an overwrite or a full rewrite writes
    /// a count that already includes its rows and drops it.
    pub(crate) fn has_unapplied_live_rows_delta(&self) -> bool {
        self.outstanding_live_rows_deltas.load(Ordering::Acquire) > 0
    }

    /// Mark a live-row delta outstanding *before* the commit that publishes the
    /// rows it describes.
    ///
    /// Queueing the delta is what normally marks it outstanding, and that
    /// happens once the commit has returned. Rows are visible to scans from the
    /// moment the commit publishes them, so between those two points every
    /// proxy for "rows the persisted count does not describe yet" reads false
    /// and the short count is served as a provably exact one — which the
    /// coordinator folds straight into a `COUNT(*)` answer. Reserving first
    /// means the count is already reported as drifting by the reader's first
    /// opportunity to see the rows.
    ///
    /// Dropping the reservation releases it, which is what a publish that fails
    /// needs: no rows became visible, so no delta is outstanding. Handing it to
    /// the maintenance queue with [`OutstandingLiveRowsDelta::queue`] keeps it
    /// outstanding until a persist retires it through
    /// [`Self::retire_applied_live_rows_deltas`].
    ///
    /// This is the only way to mark a delta outstanding, so that a commit cannot
    /// stake its claim after publishing the rows the claim is about.
    pub(crate) fn reserve_live_rows_delta(&self) -> OutstandingLiveRowsDelta {
        self.outstanding_live_rows_deltas
            .fetch_add(1, Ordering::AcqRel);
        OutstandingLiveRowsDelta {
            outstanding: Some(Arc::clone(&self.outstanding_live_rows_deltas)),
            _counted: crate::catalog::HeldChanges::count_hold(),
        }
    }

    /// Retire the `count` deltas a persist folded into `num_rows`.
    ///
    /// A count rather than a high-water mark, so a drain can only ever retire
    /// what it actually persisted. A drain whose persist abandoned its update
    /// retires nothing, and its deltas stay outstanding — otherwise a later
    /// drain's success would declare the count exact over a gap it never
    /// filled, which is the same `Exact`-and-short answer this gate exists to
    /// refuse. Being a count also makes it order-independent: two drains that
    /// finish out of order retire the same total either way.
    pub(crate) fn retire_applied_live_rows_deltas(&self, count: u64) {
        release_outstanding_live_rows_deltas(&self.outstanding_live_rows_deltas, count);
    }
}

/// Take `count` deltas off the outstanding tally.
///
/// `saturating_sub` for the arithmetic alone: every release pairs with a
/// reservation, but wrapping here would read as a permanently outstanding queue
/// and strand the table on `Inexact` for the life of the process.
fn release_outstanding_live_rows_deltas(outstanding: &AtomicU64, count: u64) {
    if count == 0 {
        return;
    }
    let _ = outstanding.try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
        Some(remaining.saturating_sub(count))
    });
}

/// A live-row delta counted as outstanding before the rows it describes become
/// visible, from [`PostWriteMaintenance::reserve_live_rows_delta`].
///
/// Held across the commit that publishes those rows, so the maintained row
/// count is never reported as a provably exact live count while it is short by
/// this delta. It is released on drop and kept by [`Self::queue`]: a commit that
/// fails publishes nothing, and one that succeeds owes the count a delta until
/// maintenance persists it.
#[must_use = "dropping the reservation releases it, reopening the window between the publish and the queued delta"]
pub(crate) struct OutstandingLiveRowsDelta {
    /// `None` once the reservation has been handed to the maintenance queue,
    /// which is what stops the drop from releasing a delta that is still owed.
    outstanding: Option<Arc<AtomicU64>>,
    _counted: Option<crate::catalog::CountedHold>,
}

impl OutstandingLiveRowsDelta {
    /// The rows this delta describes are now visible to scans.
    ///
    /// From here the claim stops being released implicitly. A commit that is
    /// cancelled or fails *after* publishing has left rows the persisted count
    /// does not describe and will never queue a delta for them, so releasing on
    /// drop would restore the pre-write count to `Exact` while short — the wrong
    /// answer this whole gate exists to refuse. Holding the claim instead costs
    /// that table the metadata `COUNT(*)` fold until a full-rewrite `Set`
    /// re-baselines it, which is a scan rather than a wrong number.
    ///
    /// Call it as soon as the publish returns, since every suspension point
    /// between the publish and this call is a cancellation that loses the claim.
    ///
    /// `statistics_epoch` is [`PostWriteMaintenance::statistics_epoch`] read
    /// while the lock that made the rows visible was still held: the visibility
    /// lock, or `write_lock` held from before the publish. An overwrite and a
    /// full rewrite advance the epoch under both, so the stamp tells which
    /// side of either the rows were published on.
    pub(crate) fn published(mut self, statistics_epoch: u64) -> PublishedLiveRowsDelta {
        let outstanding = self
            .outstanding
            .take()
            .unwrap_or_else(|| Arc::new(AtomicU64::new(0)));
        PublishedLiveRowsDelta {
            outstanding,
            statistics_epoch,
        }
    }
}

impl Drop for OutstandingLiveRowsDelta {
    fn drop(&mut self) {
        if let Some(outstanding) = self.outstanding.take() {
            release_outstanding_live_rows_deltas(&outstanding, 1);
        }
    }
}

/// A live-row delta whose rows are visible to scans, from
/// [`OutstandingLiveRowsDelta::published`].
///
/// Deliberately has **no** `Drop`: the only way to reach one implicitly is a
/// commit cancelled or failed between its publish and its
/// `schedule_post_write_maintenance` call, and that commit really has left the
/// persisted count short. The two explicit outcomes are [`Self::queue`] — the
/// delta is on its way to a persist that will retire it — and [`Self::release`],
/// for a commit whose net row count did not move and so owes the count nothing.
#[must_use = "a published claim must be queued or released; dropping it holds the table on Inexact"]
pub(crate) struct PublishedLiveRowsDelta {
    outstanding: Arc<AtomicU64>,
    statistics_epoch: u64,
}

/// Keeps post-write maintenance from starting while held; see
/// `CayenneTableProvider::hold_post_write_maintenance`.
pub(crate) struct PostWriteMaintenanceHold {
    pub(crate) maintenance: Arc<PostWriteMaintenance>,
}

impl Drop for PostWriteMaintenanceHold {
    fn drop(&mut self) {
        self.maintenance.scheduled.store(false, Ordering::Release);
    }
}

impl PublishedLiveRowsDelta {
    /// The statistics epoch the rows were published under.
    pub(crate) fn statistics_epoch(&self) -> u64 {
        self.statistics_epoch
    }

    /// Hand the claim to the maintenance queue that will persist the delta.
    ///
    /// Nothing to do: the claim is already counted, and
    /// [`PostWriteMaintenance::retire_applied_live_rows_deltas`] is what clears
    /// it once a persist has folded the delta into `num_rows`. Call it under the
    /// same lock that folds the delta into the queued state, so the claim and
    /// the `live_rows_delta_count` that retires it stay paired.
    pub(crate) fn queue(self) {
        drop(self);
    }

    /// Release the claim for a commit that moved no net row count.
    ///
    /// The persisted count already describes this commit's rows, so there is no
    /// delta to persist and nothing would ever retire the claim.
    pub(crate) fn release(self) {
        release_outstanding_live_rows_deltas(&self.outstanding, 1);
    }
}

#[cfg(test)]
mod post_write_maintenance_tests {
    use super::{PostWriteMaintenance, QueuedStatistics, RetentionBackoff};
    use crate::provider::column_stats::ColumnStatsAccumulator;
    use arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion_common::{ScalarValue, stats::Precision};
    use std::sync::Arc;
    use std::time::Duration;

    fn queued_statistics(
        data_type: &DataType,
        values: [i32; 2],
        delta: i64,
        count: u64,
    ) -> QueuedStatistics {
        let schema = Schema::new(vec![Field::new("v", data_type.clone(), false)]);
        let values: ArrayRef = match data_type {
            DataType::Int32 => Arc::new(Int32Array::from(values.to_vec())),
            DataType::Int64 => Arc::new(Int64Array::from(values.map(i64::from).to_vec())),
            _ => panic!("test supports only Int32 and Int64"),
        };
        let batch =
            RecordBatch::try_new(Arc::new(schema.clone()), vec![values]).expect("statistics batch");
        let stats = Arc::new(ColumnStatsAccumulator::new(&schema).expect("supported schema"));
        stats.update(&batch);
        QueuedStatistics {
            stats: Some(stats),
            flushed: None,
            live_rows_delta: delta,
            live_rows_delta_count: count,
        }
    }

    #[test]
    fn queued_statistics_merge_equal_schemas_merges_bounds_and_deltas() {
        let mut queued = queued_statistics(&DataType::Int64, [3, 7], 5, 2);
        let live = queued.stats.as_ref().expect("statistics").schema().clone();
        queued.merge(queued_statistics(&DataType::Int64, [-4, 19], -2, 3), &live);

        let stats = queued.stats.as_ref().expect("retained statistics");
        assert_eq!(stats.schema(), &live);
        let (blob, rows) = stats
            .to_file_statistics_blob_with_row_count()
            .expect("persisted bounds");
        assert_eq!(rows, 4);
        let restored = crate::stats::statistics_from_persisted_blob(&blob, &live, rows)
            .expect("restored statistics");
        assert_eq!(
            restored.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(-4)))
        );
        assert_eq!(
            restored.column_statistics[0].max_value,
            Precision::Exact(ScalarValue::Int64(Some(19)))
        );
        assert_eq!(queued.live_rows_delta, 3);
        assert_eq!(queued.live_rows_delta_count, 5);
    }

    #[test]
    fn queued_statistics_merge_live_then_stale_retains_stale_schema_and_deltas() {
        let mut queued = queued_statistics(&DataType::Int64, [3, 7], 5, 2);
        let live = queued
            .stats
            .as_ref()
            .expect("live statistics")
            .schema()
            .clone();
        let stale = queued_statistics(&DataType::Int32, [-4, 19], -2, 3);
        let stale_schema = stale
            .stats
            .as_ref()
            .expect("stale statistics")
            .schema()
            .clone();
        queued.merge(stale, &live);

        assert_eq!(
            queued.stats.as_ref().expect("retained statistics").schema(),
            &stale_schema
        );
        assert_eq!(queued.live_rows_delta, 3);
        assert_eq!(queued.live_rows_delta_count, 5);
    }

    #[test]
    fn queued_statistics_merge_stale_then_live_retains_stale_schema_and_deltas() {
        let mut queued = queued_statistics(&DataType::Int32, [-4, 19], -2, 3);
        let stale_schema = queued
            .stats
            .as_ref()
            .expect("stale statistics")
            .schema()
            .clone();
        let incoming = queued_statistics(&DataType::Int64, [3, 7], 5, 2);
        let live = incoming
            .stats
            .as_ref()
            .expect("live statistics")
            .schema()
            .clone();
        queued.merge(incoming, &live);

        assert_eq!(
            queued.stats.as_ref().expect("retained statistics").schema(),
            &stale_schema
        );
        assert_eq!(queued.live_rows_delta, 3);
        assert_eq!(queued.live_rows_delta_count, 5);
    }

    /// The retry spacing doubles per consecutive failure and stops at the cap,
    /// so a pass that can never succeed logs a bounded number of lines.
    #[test]
    fn retention_backoff_doubles_to_the_cap_and_resets() {
        let delays: Vec<u64> = (1..=12)
            .map(|n| RetentionBackoff::delay_after(n).as_secs())
            .collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300, 300]);
        assert_eq!(
            RetentionBackoff::delay_after(u32::MAX),
            RetentionBackoff::MAX_DELAY
        );

        let now = tokio::time::Instant::now();
        let mut backoff = RetentionBackoff::default();
        assert!(!backoff.is_waiting(now));
        assert_eq!(backoff.record_failure(now), (1, Duration::from_secs(1)));
        assert_eq!(backoff.record_failure(now), (2, Duration::from_secs(2)));
        assert!(backoff.is_waiting(now));
        assert!(!backoff.is_waiting(now + Duration::from_secs(2)));
        assert!(backoff.retry_owed());
        backoff.record_success();
        assert!(!backoff.retry_owed());
        assert_eq!(backoff.record_failure(now), (1, Duration::from_secs(1)));
    }

    /// A retry timer armed for one failure is invalidated by any later success
    /// or failure, so it neither queues a pass after a drain already ran the
    /// owed retry nor fires a newer failure's retry early.
    #[test]
    fn retention_retry_timer_is_invalidated_by_later_outcomes() {
        let now = tokio::time::Instant::now();
        let mut backoff = RetentionBackoff::default();

        backoff.record_failure(now);
        let first = backoff.generation();
        assert!(backoff.timer_is_current(first));

        // A synchronous drain ran the owed retry and it completed.
        backoff.record_success();
        assert!(!backoff.timer_is_current(first));

        // A newer failure arms its own timer; the old one stays obsolete.
        backoff.record_failure(now);
        let second = backoff.generation();
        assert_ne!(first, second);
        assert!(!backoff.timer_is_current(first));
        assert!(backoff.timer_is_current(second));

        // Consecutive failures without a success also retire the earlier timer.
        backoff.record_failure(now);
        assert!(!backoff.timer_is_current(second));
        assert!(backoff.timer_is_current(backoff.generation()));
    }

    /// A table that has never queued a delta has nothing outstanding, so its
    /// maintained count starts eligible to be served `Exact`.
    #[test]
    fn a_fresh_queue_has_nothing_outstanding() {
        let maintenance = PostWriteMaintenance::default();
        assert!(!maintenance.has_unapplied_live_rows_delta());
    }

    /// The signal spans the whole window between a commit queueing its delta
    /// and the persist that folds it into `num_rows`.
    #[test]
    fn a_queued_delta_stays_outstanding_until_it_is_applied() {
        let maintenance = PostWriteMaintenance::default();

        maintenance.reserve_live_rows_delta().published(0).queue();
        assert!(maintenance.has_unapplied_live_rows_delta());

        maintenance.retire_applied_live_rows_deltas(1);
        assert!(!maintenance.has_unapplied_live_rows_delta());
    }

    /// Maintenance coalesces: one drain persists every delta queued since the
    /// last one, and retiring that many clears them all.
    #[test]
    fn one_drain_retires_every_delta_it_coalesced() {
        let maintenance = PostWriteMaintenance::default();

        maintenance.reserve_live_rows_delta().published(0).queue();
        maintenance.reserve_live_rows_delta().published(0).queue();
        assert!(maintenance.has_unapplied_live_rows_delta());

        maintenance.retire_applied_live_rows_deltas(2);
        assert!(!maintenance.has_unapplied_live_rows_delta());
    }

    /// A drain whose persist abandoned its update retires nothing. A later
    /// drain that succeeds must not clear the gap that left, or the count is
    /// served `Exact` while short by the abandoned delta — the very answer
    /// this gate refuses.
    #[test]
    fn a_later_success_does_not_cover_an_abandoned_delta() {
        let maintenance = PostWriteMaintenance::default();

        maintenance.reserve_live_rows_delta().published(0).queue();
        // Its drain's persist failed, so nothing is retired for it.
        maintenance.reserve_live_rows_delta().published(0).queue();
        maintenance.retire_applied_live_rows_deltas(1);

        assert!(maintenance.has_unapplied_live_rows_delta());
    }

    /// Two drains can finish out of order. Retiring a count rather than a
    /// high-water mark makes the total the same either way, so neither
    /// re-opens a window the other closed.
    #[test]
    fn out_of_order_drains_retire_the_same_total() {
        let maintenance = PostWriteMaintenance::default();

        maintenance.reserve_live_rows_delta().published(0).queue();
        maintenance.reserve_live_rows_delta().published(0).queue();

        maintenance.retire_applied_live_rows_deltas(1);
        assert!(maintenance.has_unapplied_live_rows_delta());
        maintenance.retire_applied_live_rows_deltas(1);

        assert!(!maintenance.has_unapplied_live_rows_delta());
    }

    /// A write that lands while a drain is in flight is not covered by it, so
    /// the signal re-arms rather than staying clear.
    #[test]
    fn a_write_after_a_drain_re_arms_the_signal() {
        let maintenance = PostWriteMaintenance::default();

        maintenance.reserve_live_rows_delta().published(0).queue();
        maintenance.retire_applied_live_rows_deltas(1);

        maintenance.reserve_live_rows_delta().published(0).queue();
        assert!(maintenance.has_unapplied_live_rows_delta());
    }

    /// A reservation counts from the moment it is taken, which is what lets a
    /// writer claim its delta before publishing the rows the delta describes.
    #[test]
    fn a_reservation_is_outstanding_before_it_is_queued() {
        let maintenance = PostWriteMaintenance::default();

        let reserved = maintenance.reserve_live_rows_delta();
        assert!(
            maintenance.has_unapplied_live_rows_delta(),
            "a reservation that only counts once queued cannot cover the publish that precedes \
             the queueing",
        );

        reserved.published(0).queue();
        assert!(
            maintenance.has_unapplied_live_rows_delta(),
            "queueing hands the reservation on; only a persist retires it",
        );

        maintenance.retire_applied_live_rows_deltas(1);
        assert!(!maintenance.has_unapplied_live_rows_delta());
    }

    /// A commit that never publishes owes the count nothing, so dropping its
    /// reservation has to release it — otherwise a failed write strands the
    /// table on `Inexact` with no delta to drain and nothing to retire it.
    #[test]
    fn a_dropped_reservation_is_released() {
        let maintenance = PostWriteMaintenance::default();

        drop(maintenance.reserve_live_rows_delta());

        assert!(!maintenance.has_unapplied_live_rows_delta());
    }

    /// Reservations are independent: releasing one must not clear another
    /// commit's claim.
    #[test]
    fn dropping_one_reservation_leaves_the_others_outstanding() {
        let maintenance = PostWriteMaintenance::default();

        let kept = maintenance.reserve_live_rows_delta();
        drop(maintenance.reserve_live_rows_delta());

        assert!(maintenance.has_unapplied_live_rows_delta());

        kept.published(0).queue();
        maintenance.retire_applied_live_rows_deltas(1);
        assert!(!maintenance.has_unapplied_live_rows_delta());
    }

    /// A commit cancelled or failed *after* its publish has left rows the
    /// persisted count does not describe and will never queue a delta for them,
    /// so its claim must survive being dropped. Releasing it would restore the
    /// pre-write count to `Exact` while short, which is the wrong `COUNT(*)`
    /// this gate exists to refuse.
    #[test]
    fn a_published_claim_survives_a_commit_that_never_queues_it() {
        let maintenance = PostWriteMaintenance::default();

        drop(maintenance.reserve_live_rows_delta().published(0));

        assert!(
            maintenance.has_unapplied_live_rows_delta(),
            "a claim dropped after the rows were published must stay outstanding: the count is \
             short by a delta nothing will ever queue",
        );
    }

    /// The counterpart: a commit whose net row count did not move owes the
    /// count nothing, and nothing would ever retire a claim it left behind — so
    /// that one is released explicitly rather than stranding the table on
    /// `Inexact` for a delta that does not exist.
    #[test]
    fn a_published_claim_for_an_unmoved_count_is_released() {
        let maintenance = PostWriteMaintenance::default();

        maintenance.reserve_live_rows_delta().published(0).release();

        assert!(!maintenance.has_unapplied_live_rows_delta());
    }

    /// Retiring more than is outstanding must not wrap: a wrapped counter
    /// reads as a permanently outstanding queue and strands the table on
    /// `Inexact` for the life of the process.
    #[test]
    fn retiring_more_than_is_outstanding_does_not_wrap() {
        let maintenance = PostWriteMaintenance::default();

        maintenance.reserve_live_rows_delta().published(0).queue();
        maintenance.retire_applied_live_rows_deltas(5);

        assert!(!maintenance.has_unapplied_live_rows_delta());
    }
}
