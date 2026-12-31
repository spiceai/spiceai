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

//! Merges of protected snapshots, seq-prefix bakes, and merges of the current
//! snapshot's small files, that other instances run for the dataset's writer
//! ([#16250](https://github.com/spiceai/spiceai/issues/16250)). The writer
//! chooses the inputs, claims them and commits the result; the other instance
//! reads, merges and uploads. The protocol and its checks are in
//! `docs/design/object-native-metastore-technical.md` (*Maintenance beside the
//! writer*).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use snafu::ensure;
use tokio::time::Instant;

use self::small_files::{HeldFiles, PickedFiles, SmallFileMerges};
use super::{
    BakeOutput, BakePlan, CayenneTableProvider, CommitOutcomeGuard, MaintenanceTickRunning,
    MergePlanPurpose, PkDeletionSnapshot, ProtectedMergePlan, ProtectedRewrite, file_name_of,
    unresolved_commit_error,
};
use crate::catalog::SnapshotManifest;
use crate::provider::compaction::CompactionBackoff;
use crate::provider::maintenance_metrics::{self, CompactionKind, CompactionOutcome, RanOn};
use crate::provider::protected_merge_claims::ProtectedMergeClaimGuard;
use crate::provider::staged_files::StagedFile;
use crate::provider::staged_files::merged_snapshot::{
    HandedOutMerge, MergeInput, MergeInputFile, MergedSnapshot,
};
use crate::provider::{Error, HandedOutMergeSnafu, Result};

/// How long a returned merge waits for a write's commit to carry it.
const COMMIT_JOINS_FOR: Duration = Duration::from_secs(1);

/// The shortest interval another instance is given, several times what it takes
/// to ask again, and the one of a table without a periodic compactor.
const SHORTEST_INTERVAL: Duration = Duration::from_secs(30);

/// The slowest merge a claim waits for, past one compaction interval.
const SLOWEST_BYTES_PER_SEC: u64 = 16 * 1024 * 1024;

/// The longest a claim lasts, well within the orphan sweep's age floor.
const LONGEST_CLAIM: Duration = Duration::from_mins(20);

/// What the writer did with a merge another instance returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeCommitOutcome {
    /// The dataset reads the merged files.
    Committed,
    /// An earlier call committed it.
    AlreadyCommitted,
    /// Not committed: another change took one of its inputs since.
    Overtaken,
    /// Not committed, for what it is; sending it again does not commit it.
    Refused {
        /// Why, for a log.
        reason: String,
    },
    /// This instance does not write the dataset.
    NotWriter,
}

/// What keeps other merges off a merge's inputs until it is dropped.
#[expect(dead_code, reason = "held for their drop")]
enum Claim {
    Snapshots(ProtectedMergeClaimGuard),
    Files(HeldFiles),
}

/// A merge the writer handed out, by the id its output snapshot gets, kept until it was answered or lost an input.
struct Assigned {
    /// Gone once the merge ran out of time, when its inputs are the writer's to
    /// merge and a late return commits only if the writer has not merged them yet,
    /// or once an input left the dataset.
    claim: Option<Claim>,
    input_ids: Vec<String>,
    cutoff: i64,
    /// For a bake, the highest sequence of a row in its inputs.
    bake_prefix: Option<i64>,
    /// For a merge of small files, those of the current snapshot, the one input.
    files: Option<PickedFiles>,
    expires_at: Instant,
    /// Whether how it ended is counted, so that a late return is not.
    counted: bool,
    /// Whether a return of it is being committed.
    committing: bool,
}

/// What a merge that `bake_prefix` marks as a bake is counted as.
fn kind_of(bake_prefix: Option<i64>) -> CompactionKind {
    if bake_prefix.is_some() {
        CompactionKind::Bake
    } else {
        CompactionKind::ProtectedSubset
    }
}

/// How often one ask plans again when another took what its plan chose.
const PLANS_PER_ASK: usize = 4;

enum BakeChoice {
    Due(ChosenMerge),
    /// The instance that asks cannot take it now, so these snapshots, which it
    /// needs, go out in no other merge.
    Reserved(HashSet<String>),
    /// Merges that are out hold the oldest snapshots, so it waits for them, and
    /// nothing else goes out before it.
    Blocked,
    NotDue,
}

/// The inputs of a merge the writer hands out, chosen and not yet claimed.
struct ChosenMerge {
    inputs: Vec<(String, i64)>,
    bytes: u64,
    cutoff: i64,
    deletion_snapshot: PkDeletionSnapshot,
    bake_prefix: Option<i64>,
}

impl From<BakePlan> for ChosenMerge {
    fn from(plan: BakePlan) -> Self {
        Self {
            inputs: plan.selected,
            bytes: plan.input_bytes,
            cutoff: plan.fence_max_delete_seq,
            deletion_snapshot: plan.deletion_snapshot,
            bake_prefix: Some(plan.prefix_cutoff),
        }
    }
}

impl Assigned {
    fn kind(&self) -> CompactionKind {
        if self.files.is_some() {
            CompactionKind::SubsetCurrent
        } else {
            kind_of(self.bake_prefix)
        }
    }

    /// Releases the claim, so that the writer merges the inputs.
    fn leave_to_writer(&mut self, writers: &mut WritersOwn) {
        self.claim = None;
        self.counted = true;
        writers.take(self.bake_prefix, &self.input_ids, self.files.as_ref());
    }
}

/// What other instances did not merge, or not validly, and the writer does.
#[derive(Default)]
pub(super) struct WritersOwn {
    snapshots: HashSet<String>,
    /// The inputs of a lost bake, until the writer's turn ends or one of them left.
    bake: HashSet<String>,
    /// Whether the next bake is the writer's to try. From another instance's loss of a
    /// bake until the writer tried one, put its own off for its writes, or none is due.
    /// So a bake that fits in no instance's memory goes out once for each try of the
    /// writer, whose pause (#18570) grows with each.
    bake_turn: bool,
    /// Keeps bakes from other instances for a time that grows with each they lose in a
    /// row: a writer that keeps putting its own off gives its turn away each time.
    lost_bakes: CompactionBackoff,
    /// Small files of the current snapshot.
    files: HashSet<String>,
}

impl WritersOwn {
    /// Whether no other instance gets a bake now.
    fn keep_bakes(&self) -> bool {
        self.bake_turn || self.lost_bakes.current_pause().is_some()
    }

    pub(super) fn ids(&self) -> impl Iterator<Item = &String> {
        self.snapshots.iter().chain(&self.bake)
    }

    fn take(
        &mut self,
        bake_prefix: Option<i64>,
        input_ids: &[String],
        files: Option<&PickedFiles>,
    ) {
        if let Some(files) = files {
            self.files.extend(files.names.iter().cloned());
        } else if bake_prefix.is_some() {
            self.bake.extend(input_ids.iter().cloned());
            if !self.bake_turn {
                let now = std::time::Instant::now();
                let handed_out = now.checked_sub(SHORTEST_INTERVAL).unwrap_or(now);
                self.lost_bakes.record(&Err::<bool, ()>(()), handed_out);
            }
            self.bake_turn = true;
        } else {
            self.snapshots.extend(input_ids.iter().cloned());
        }
    }
}

/// The writer's record, in memory only, of the merges it handed out.
#[derive(Default)]
pub(crate) struct HandedOutMerges {
    assigned: HashMap<String, Assigned>,
    pub(super) writers: WritersOwn,
    small_files: SmallFileMerges,
    last_asked: Option<Instant>,
    /// Since when a merge is due that no instance took.
    due_since: Option<Instant>,
    /// Since when a bake is due that no instance took.
    bake_due_since: Option<Instant>,
    /// When [`CayenneTableProvider::wake_for_handed_out_merges`] runs next.
    wakes_at: Option<Instant>,
}

impl std::fmt::Debug for HandedOutMerges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandedOutMerges")
            .field("assigned", &self.assigned.len())
            .finish_non_exhaustive()
    }
}

impl HandedOutMerges {
    /// Releases the claims that ran out by `now`, and says what they were for.
    fn expire(&mut self, now: Instant) -> Vec<CompactionKind> {
        let mut expired = Vec::new();
        for assigned in self.assigned.values_mut() {
            if assigned.committing || assigned.counted || assigned.expires_at > now {
                continue;
            }
            expired.push(assigned.kind());
            if assigned.claim.is_some() {
                assigned.leave_to_writer(&mut self.writers);
            } else {
                // Its inputs left before: there is nothing to merge.
                assigned.counted = true;
            }
        }
        expired
    }

    /// Releases the claims, and forgets the snapshots and the late merges, that are
    /// no longer live by `now`. Says whether it released a claim.
    fn retain_live(&mut self, live: &HashMap<String, i64>, now: Instant) -> bool {
        self.writers.snapshots.retain(|id| live.contains_key(id));
        if !self.writers.bake.iter().all(|id| live.contains_key(id)) {
            self.writers.bake.clear();
        }
        let mut released = false;
        self.assigned.retain(|_, assigned| {
            if assigned.committing {
                return true;
            }
            if assigned.files.is_some() || assigned.input_ids.iter().all(|id| live.contains_key(id))
            {
                // The inputs can stay for good, and be handed out again and again.
                return assigned.expires_at + LONGEST_CLAIM > now;
            }
            released |= assigned.claim.take().is_some();
            // Until then its return is told that another change overtook it.
            assigned.expires_at > now
        });
        released
    }

    pub(super) fn bake_committed(&mut self) {
        let now = std::time::Instant::now();
        self.writers.lost_bakes.record(&Ok::<_, ()>(true), now);
        self.end_bake_turn();
    }

    /// Ends the wait for another instance's bake and the writer's own turn.
    fn end_bake_turn(&mut self) {
        self.bake_due_since = None;
        self.writers.bake.clear();
        self.writers.bake_turn = false;
    }

    fn holds_bake(&self) -> bool {
        self.assigned
            .values()
            .any(|assigned| assigned.bake_prefix.is_some() && assigned.claim.is_some())
    }

    fn next_expiry(&self) -> Option<Instant> {
        self.assigned
            .values()
            .filter(|assigned| assigned.claim.is_some() && !assigned.committing)
            .map(|assigned| assigned.expires_at)
            .min()
    }
}

impl CayenneTableProvider {
    fn merge_hand_out_interval(&self) -> Duration {
        self.context
            .compaction_background_interval()
            .map_or(SHORTEST_INTERVAL, |interval| {
                interval.max(SHORTEST_INTERVAL)
            })
    }

    /// Whether another instance can merge this table's files: they and their
    /// deletes are in the object-native location, and it keeps no index of row
    /// positions that a merge must rebuild. Of a table whose deletes name keys,
    /// it merges the protected snapshots; of one without a primary key, the
    /// current snapshot's small files.
    #[must_use]
    pub fn merges_on_other_instances(&self) -> bool {
        self.data_in_object_native_location()
            && self.data_in_store()
            && (!self.pk_deletion_strategy.is_position_based()
                || self.small_files_merge_on_other_instances())
            && !self.should_capture_positions()
            && self.lookup_index.is_none()
            && self.full_text_write.is_none()
            && !self.follows_late_arrival()
            && !self.table_writes.is_read_only()
    }

    /// How long the writer waits for a merge that reads `bytes`.
    #[must_use]
    pub fn handed_out_merge_claim(&self, bytes: u64) -> Duration {
        self.merge_hand_out_interval()
            .saturating_add(Duration::from_secs(bytes / SLOWEST_BYTES_PER_SEC))
            .min(LONGEST_CLAIM)
    }

    /// Runs the merges handed out so far out of time.
    #[cfg(test)]
    pub(super) fn expire_every_handed_out_merge(&self) {
        for assigned in self.handed_out_merges.lock().assigned.values_mut() {
            assigned.expires_at = Instant::now();
        }
        self.expire_handed_out_merges();
    }

    /// Lets other instances have a bake again after they lost some.
    #[cfg(test)]
    pub(super) fn end_wait_after_lost_bakes(&self) {
        self.handed_out_merges.lock().writers.lost_bakes.end_pause();
    }

    fn expire_handed_out_merges(&self) {
        let (expired, released) = {
            let now = Instant::now();
            let mut handed_out = self.handed_out_merges.lock();
            let expired = handed_out.expire(now);
            let released = handed_out.retain_live(&self.protected_snapshots.load(), now);
            (expired, released)
        };
        if released || !expired.is_empty() {
            self.ask_for_held_back_pass_if_owed();
        }
        for kind in expired {
            maintenance_metrics::track_compaction_on(
                self.table_name(),
                kind,
                CompactionOutcome::Expired,
                RanOn::Replica,
            );
        }
    }

    /// Asks for the pass that merges what an instance did not. A bake can be due
    /// when no merge is.
    fn schedule_returned_merge(&self) {
        self.schedule_compaction_pass_if(|table| {
            table.post_write_compaction_due() || table.bake_owed_now()
        });
    }

    /// Whether a due bake that did not start must be tried again: this table may
    /// have left it to an instance that is gone, and no timer runs its compactor.
    pub(super) fn tries_bake_again(&self) -> bool {
        self.context.compaction_background_interval().is_none()
            && self.merges_on_other_instances()
            && self.bake_owed_now()
    }

    pub(super) fn try_bake_again_later(&self) {
        if self.tries_bake_again() {
            self.wake_for_handed_out_merges(Instant::now() + SHORTEST_INTERVAL);
        }
    }

    /// Runs the pass that takes a merge back at `at`, on a table whose compactor
    /// no timer runs: without a write after that, nothing else would.
    fn wake_for_handed_out_merges(&self, at: Instant) {
        if self.context.compaction_background_interval().is_some() {
            return;
        }
        {
            let mut handed_out = self.handed_out_merges.lock();
            // The earlier wake sets the next one.
            if handed_out.wakes_at.is_some_and(|earlier| earlier <= at) {
                return;
            }
            handed_out.wakes_at = Some(at);
        }
        let table = self.clone_for_write();
        let mut closed = self.maintenance_close.subscribe();
        crate::provider::compaction::try_spawn_compaction(
            self.maintenance_runtime.as_ref(),
            async move {
                tokio::select! {
                    biased;
                    _ = closed.wait_for(|closed| *closed) => return,
                    () = tokio::time::sleep_until(at) => {}
                }
                {
                    let mut handed_out = table.handed_out_merges.lock();
                    if handed_out.wakes_at != Some(at) {
                        return;
                    }
                    handed_out.wakes_at = None;
                }
                table.expire_handed_out_merges();
                table.schedule_returned_merge();
                let next = table.handed_out_merges.lock().next_expiry();
                if let Some(next) = next {
                    table.wake_for_handed_out_merges(next);
                }
            },
        );
    }

    /// Whether the writer leaves a due protected-snapshot merge to another
    /// instance: one asks for merges, and the merge has not been due for longer
    /// than one compaction interval.
    pub(super) fn leaves_merge_to_other_instances(&self) -> bool {
        self.leaves_to_other_instances(CompactionKind::ProtectedSubset)
    }

    /// [`Self::leaves_merge_to_other_instances`] for a due bake, which the writer
    /// also leaves for as long as an instance runs it: a bake of its own would
    /// read the same snapshots.
    pub(super) fn leaves_bake_to_other_instances(&self) -> bool {
        self.expire_handed_out_merges();
        {
            let handed_out = self.handed_out_merges.lock();
            if handed_out.holds_bake() {
                return true;
            }
            if handed_out.writers.keep_bakes() {
                return false;
            }
        }
        self.leaves_to_other_instances(CompactionKind::Bake)
    }

    /// The writer's turn to bake is over: no bake is due, or it puts its own off.
    pub(super) fn end_bake_turn(&self) {
        self.handed_out_merges.lock().end_bake_turn();
    }

    /// Takes the writer's turn to bake, with the compaction lock held alone. `false`
    /// when another instance took the bake while this one waited for its slot.
    pub(super) fn begin_own_bake(&self) -> bool {
        if self.leaves_bake_to_its_holder() {
            return false;
        }
        self.end_bake_turn();
        true
    }

    /// Whether another instance runs the bake, and this one can wait for it.
    pub(super) fn leaves_bake_to_its_holder(&self) -> bool {
        self.handed_out_merges.lock().holds_bake() && !self.deletion_index_over_memory_ceiling()
    }

    /// How long ago another instance last asked for a merge. `None` when none
    /// asks.
    fn other_instances_silent_for(&self) -> Option<Duration> {
        let mut handed_out = self.handed_out_merges.lock();
        let silent_for = Instant::now().duration_since(handed_out.last_asked?);
        // An instance asks for nothing while it merges, for no longer than a claim.
        if silent_for <= LONGEST_CLAIM {
            return Some(silent_for);
        }
        handed_out.last_asked = None;
        handed_out.due_since = None;
        handed_out.bake_due_since = None;
        drop(handed_out);
        tracing::info!(
            "Dataset '{}' (cayenne) has its files merged by this instance again, because no other instance is asking to merge them.",
            self.table_name()
        );
        None
    }

    fn leaves_to_other_instances(&self, kind: CompactionKind) -> bool {
        let bake = kind == CompactionKind::Bake;
        self.expire_handed_out_merges();
        let interval = self.merge_hand_out_interval();
        let silent_for = self.other_instances_silent_for();
        if silent_for.is_none_or(|silent_for| silent_for > interval * 2) {
            return false;
        }
        let now = Instant::now();
        let mut handed_out = self.handed_out_merges.lock();
        // It hands out no merge of these either.
        let writers = &handed_out.writers;
        let held_for_writer = !writers.snapshots.is_empty() || !writers.bake.is_empty();
        if !bake && held_for_writer {
            return false;
        }
        let due = if bake {
            &mut handed_out.bake_due_since
        } else {
            &mut handed_out.due_since
        };
        let due_since = *due.get_or_insert(now);
        if now.duration_since(due_since) < interval {
            drop(handed_out);
            self.wake_for_handed_out_merges(due_since + interval);
            return true;
        }
        // A bake can be turned away yet, and is then the writer's to try again.
        if !bake {
            *due = None;
        }
        false
    }

    /// The bake that is due, chosen as the writer chooses its own, but without
    /// the snapshots other merges hold.
    async fn choose_bake(&self, max_bytes: Option<u64>, can_bake: bool) -> BakeChoice {
        // Over the ceiling the writer bakes at once, unless it lacks the memory.
        let paused = self.bake_backoff.current_pause().is_some();
        if !self.bake_owed_now() || (self.deletion_index_over_memory_ceiling() && !paused) {
            return BakeChoice::NotDue;
        }
        {
            let handed_out = self.handed_out_merges.lock();
            if handed_out.holds_bake() || handed_out.writers.keep_bakes() {
                return BakeChoice::NotDue;
            }
        }
        // The writer's own bake claims no snapshot, but holds this lock alone.
        if self.compaction_lock.lock.try_read().is_err() {
            return BakeChoice::NotDue;
        }
        let claimed = self.protected_merge_claims.lock().view();
        if can_bake {
            match Box::pin(self.plan_bake(Some((&claimed, max_bytes)), &mut false)).await {
                Ok(plan) => return BakeChoice::Due(plan.into()),
                Err(CompactionOutcome::DeclinedLockBusy) => return BakeChoice::Blocked,
                Err(CompactionOutcome::DeclinedOverPassBudget) => {}
                Err(_) => return BakeChoice::NotDue,
            }
        }
        match Box::pin(self.plan_bake(Some((&claimed, None)), &mut false)).await {
            Ok(plan) => BakeChoice::Reserved(plan.selected_set),
            Err(CompactionOutcome::DeclinedLockBusy) => BakeChoice::Blocked,
            Err(_) => BakeChoice::NotDue,
        }
    }

    async fn choose_subset_merge(
        &self,
        max_bytes: Option<u64>,
        reserved: &HashSet<String>,
    ) -> Option<ChosenMerge> {
        if self.protected_snapshots.load().len() < self.protected_merge_min_inputs() {
            return None;
        }
        let ProtectedMergePlan {
            inputs,
            sized_candidates,
            fence_max_delete_seq,
            deletion_snapshot,
            ..
        } = self
            .plan_protected_snapshot_merge(
                usize::MAX,
                MergePlanPurpose::HandOut {
                    max_bytes,
                    reserved,
                },
            )
            .await
            .ok()?;
        Some(ChosenMerge {
            bytes: sized_candidates
                .iter()
                .filter(|(id, _, _)| inputs.iter().any(|(input, _)| input == id))
                .map(|(_, _, bytes)| *bytes)
                .sum(),
            inputs,
            cutoff: fence_max_delete_seq,
            deletion_snapshot,
            bake_prefix: None,
        })
    }

    /// Claims `chosen`'s inputs. `None` when another merge is in the way, or the
    /// writer keeps one of them.
    fn claim_chosen(&self, chosen: &ChosenMerge) -> Option<ProtectedMergeClaimGuard> {
        let input_ids: Vec<String> = chosen.inputs.iter().map(|(id, _)| id.clone()).collect();
        let claim = ProtectedMergeClaimGuard::try_claim_for_another_instance(
            &self.protected_merge_claims,
            input_ids.clone(),
            |id| self.protected_snapshots.load().contains_key(id),
        )?;
        // Read after the claim: a merge that lost these inputs since they were
        // chosen gave them to the writer as it released its own.
        let writers_own = {
            let writers = &self.handed_out_merges.lock().writers;
            if chosen.bake_prefix.is_some() {
                writers.keep_bakes()
            } else {
                writers.ids().any(|id| input_ids.contains(id))
            }
        };
        if writers_own {
            drop(claim);
            self.ask_for_held_back_pass_if_owed();
            return None;
        }
        Some(claim)
    }

    /// Chooses and claims the bake that is due, or else a merge.
    async fn choose_merge(
        &self,
        max_bytes: Option<u64>,
        can_bake: bool,
    ) -> Option<(ChosenMerge, ProtectedMergeClaimGuard)> {
        for _ in 0..PLANS_PER_ASK {
            let reserved = match self.choose_bake(max_bytes, can_bake).await {
                BakeChoice::Due(bake) => Err(bake),
                BakeChoice::Reserved(reserved) => Ok(reserved),
                BakeChoice::Blocked => return None,
                BakeChoice::NotDue => Ok(HashSet::new()),
            };
            let chosen = match reserved {
                Err(bake) => bake,
                Ok(reserved) => self.choose_subset_merge(max_bytes, &reserved).await?,
            };
            if let Some(claim) = self.claim_chosen(&chosen) {
                return Some((chosen, claim));
            }
        }
        None
    }

    /// The most bytes of files that the merges this process runs for other
    /// instances may read together: the budget of one pass, which bounds the
    /// encode memory that the pool does not account.
    #[must_use]
    pub fn merge_budget_bytes(&self) -> Option<u64> {
        self.protected_merge_input_budget_bytes()
    }

    /// Chooses and claims files for an instance that asks for a merge and can read
    /// `max_bytes` for it: protected snapshots, or, when it merges
    /// `current_files`, small files of the current snapshot. `None` when no merge
    /// that fits is due or this instance cannot hand one out.
    ///
    /// # Errors
    ///
    /// The catalog's error, when what the merge needs is not committed.
    pub async fn hand_out_merge(
        &self,
        max_bytes: Option<u64>,
        can_bake: bool,
        current_files: bool,
    ) -> Result<Option<HandedOutMerge>> {
        let _running = MaintenanceTickRunning::enter(&self.maintenance_ticks_running);
        let small_files = self.pk_deletion_strategy.is_position_based();
        if !self.maintenance_still_admitted()
            || !self.table_writes.allows()
            || (small_files && !current_files)
            || !self.merges_on_other_instances()
            || self.ensure_publication_outcome_known().is_err()
        {
            return Ok(None);
        }
        let first_ask = self
            .handed_out_merges
            .lock()
            .last_asked
            .replace(Instant::now())
            .is_none();
        if first_ask {
            tracing::info!(
                "Dataset '{}' (cayenne) now has its files merged by other instances, and this instance commits the merged files.",
                self.table_name()
            );
        }
        self.expire_handed_out_merges();
        if small_files {
            return self.hand_out_small_files(max_bytes).await;
        }
        let Some((chosen, claim)) = self.choose_merge(max_bytes, can_bake).await else {
            return Ok(None);
        };
        let ChosenMerge {
            inputs,
            bytes,
            cutoff,
            deletion_snapshot,
            bake_prefix,
            ..
        } = chosen;
        let input_ids: Vec<String> = inputs.iter().map(|(id, _)| id.clone()).collect();
        let handed_inputs = match self.committed_merge_inputs(inputs).await {
            Ok(Some(handed_inputs)) => handed_inputs,
            unusable => {
                drop(claim);
                self.ask_for_held_back_pass_if_owed();
                return unusable.map(|_| None);
            }
        };
        let id = uuid::Uuid::now_v7().to_string();
        let outstanding = self
            .handed_out_merges
            .lock()
            .assigned
            .values()
            .filter(|assigned| assigned.claim.is_some())
            .count()
            + 1;
        tracing::debug!(
            target: "cayenne::compaction",
            table = self.table_name(),
            merge = id.as_str(),
            kind = kind_of(bake_prefix).as_str(),
            input_count = handed_inputs.len(),
            bytes,
            outstanding,
            "Handed out a protected-snapshot merge to another instance"
        );
        let expires_at = Instant::now() + self.handed_out_merge_claim(bytes);
        {
            let mut handed_out = self.handed_out_merges.lock();
            if bake_prefix.is_some() {
                handed_out.bake_due_since = None;
            } else {
                handed_out.due_since = None;
            }
            handed_out.assigned.insert(
                id.clone(),
                Assigned {
                    claim: Some(Claim::Snapshots(claim)),
                    input_ids,
                    cutoff,
                    bake_prefix,
                    files: None,
                    expires_at,
                    counted: false,
                    committing: false,
                },
            );
        }
        self.wake_for_handed_out_merges(expires_at);
        // Deletes up to every input's threshold hide none of their rows, and can be
        // gone from the location while this instance still holds them.
        let hides_after = handed_inputs.iter().map(|input| input.threshold).min();
        Ok(Some(HandedOutMerge::new(
            id,
            handed_inputs,
            cutoff,
            deletion_snapshot
                .max_sequence_number()
                .filter(|newest| *newest <= cutoff && Some(*newest) > hides_after),
            crate::stats::schema_identity(&self.table_schema()),
            bake_prefix.is_some(),
        )))
    }

    /// `inputs` with their files, once every snapshot and delete the plan saw is
    /// committed: the other instance reads committed state only. `None` when a
    /// merge of a file could not be checked, as it has no recorded rows.
    async fn committed_merge_inputs(
        &self,
        inputs: Vec<(String, i64)>,
    ) -> Result<Option<Vec<MergeInput>>> {
        self.catalog
            .commit_pending_for(self.table_id())
            .await
            .map_err(|source| Error::Catalog { source })?;
        let mut handed_inputs = Vec::with_capacity(inputs.len());
        for (snapshot_id, threshold) in inputs {
            let files = self
                .catalog
                .get_snapshot_files(self.table_id(), &snapshot_id)
                .await
                .map_err(|source| Error::Catalog { source })?;
            if files.iter().any(|file| file.recorded_statistics.is_none()) {
                return Ok(None);
            }
            let mut files: Vec<MergeInputFile> = files
                .into_iter()
                .map(|file| MergeInputFile {
                    size: u64::try_from(file.file_size_bytes).unwrap_or(0),
                    name: file.file_path,
                })
                .collect();
            files.sort_unstable();
            handed_inputs.push(MergeInput {
                snapshot_id,
                threshold,
                files,
            });
        }
        Ok(Some(handed_inputs))
    }

    /// Merges the files the dataset's writer handed out, into files no commit
    /// names yet, or into none when every row was deleted. `None` when the dataset
    /// changed so that the merge could not commit. Nothing uploaded is deleted here:
    /// a merge that is sent may commit at any time later, and the writer's orphan
    /// sweep takes the rest.
    ///
    /// # Errors
    ///
    /// The read, merge or upload that failed.
    pub async fn run_handed_out_merge(
        &self,
        merge: HandedOutMerge,
    ) -> Result<Option<MergedSnapshot>> {
        // Leaves the rest of the writer's claim for the merge.
        let start_by = Instant::now() + self.merge_hand_out_interval().min(LONGEST_CLAIM / 2);
        let permit = crate::provider::compaction_budget().acquire_owned();
        let Ok(Ok(permit)) = tokio::time::timeout_at(start_by, permit).await else {
            return Ok(None);
        };
        let table = self.clone_for_write();
        crate::provider::compaction::spawn_compaction(async move {
            let _permit = permit;
            let Some(_pass) = crate::provider::compaction::try_track_compaction_pass() else {
                return Ok(None);
            };
            // As for a bake of this instance's own: one at a time in the process, and
            // the slot after the permit, since a pass that waits for it holds one.
            let _bake_slot = if merge.bake {
                let slot = tokio::time::timeout_at(start_by, table.wait_for_bake_slot());
                let Ok(Some(slot)) = slot.await else {
                    return Ok(None);
                };
                Some(slot)
            } else {
                None
            };
            table.merge_handed_out(&merge).await
        })
        .await
        .map_err(|error| {
            HandedOutMergeSnafu {
                table: self.table_name(),
                reason: format!("the merge stopped: {error}"),
            }
            .build()
        })?
    }

    async fn merge_handed_out(&self, merge: &HandedOutMerge) -> Result<Option<MergedSnapshot>> {
        let _running = MaintenanceTickRunning::enter(&self.maintenance_ticks_running);
        if !self.maintenance_still_admitted()
            || !self.serves_from_writer()
            || !self.merges_on_other_instances()
        {
            return Ok(None);
        }
        // Reads the head after the hand-out arrived, so the state it adopts holds
        // every commit the writer made before it answered.
        self.follow_committed_revision().await?;
        if merge.current_files {
            let merged = self.merge_small_files(merge, RanOn::Replica).await?;
            // Returned empty, so that the writer hands out the files that are left.
            let merged = merged.or_else(|| Some(MergedSnapshot::of_changed_files(merge)));
            // This instance became the writer: its table reopens, and merges itself.
            return Ok(merged.filter(|_| self.serves_from_writer()));
        }
        let Some((captures, deletion_snapshot)) = self.capture_handed_out_merge(merge).await?
        else {
            return Ok(None);
        };
        let started = std::time::Instant::now();
        let kind = if merge.bake {
            CompactionKind::Bake
        } else {
            CompactionKind::ProtectedSubset
        };
        let inputs: Vec<(String, i64)> = merge
            .inputs
            .iter()
            .map(|input| (input.snapshot_id.clone(), input.threshold))
            .collect();
        let input_bytes = merge.input_bytes();
        let snapshot_id = &merge.id;
        let rewrite = if merge.bake {
            let ctx = self.create_compaction_session_context();
            Box::pin(self.rewrite_bake(
                &ctx.state(),
                &inputs,
                &captures,
                None,
                &deletion_snapshot,
                input_bytes,
                snapshot_id,
            ))
            .await
            .map(|baked| (baked.rows, baked.rows_deleted))
        } else {
            self.rewrite_protected_snapshots(
                &inputs,
                &captures,
                &deletion_snapshot,
                input_bytes,
                false,
                snapshot_id,
            )
            .await
            .map(
                |ProtectedRewrite {
                     rows, rows_deleted, ..
                 }| (rows, rows_deleted),
            )
        };
        let outputs = self.take_merged_files(snapshot_id);
        maintenance_metrics::track_compaction_duration(
            self.table_name(),
            kind,
            RanOn::Replica,
            started.elapsed(),
            rewrite.is_ok(),
        );
        let (rows, rows_deleted) = rewrite?;
        // This instance became the writer: its table reopens, and merges itself.
        if !self.serves_from_writer() {
            return Ok(None);
        }
        maintenance_metrics::track_compaction_merged_bytes(
            self.table_name(),
            kind,
            RanOn::Replica,
            outputs.iter().map(|file| file.size).sum(),
        );
        Ok(Some(MergedSnapshot {
            id: merge.id.clone(),
            input_ids: inputs.into_iter().map(|(id, _)| id).collect(),
            cutoff: merge.cutoff,
            rows_written: rows,
            rows_deleted,
            outputs,
            partition_spec: self
                .partition_key()
                .map_or_default(crate::provider::partition_key::PartitionKey::spec),
            current_files: None,
        }))
    }

    /// The files a merge wrote into `snapshot_id`, which this instance no longer
    /// keeps from its orphan sweep.
    fn take_merged_files(&self, snapshot_id: &str) -> Vec<StagedFile> {
        let files = self
            .uncommitted_files
            .files(snapshot_id)
            .into_iter()
            .map(|(name, size)| {
                let record = self
                    .uncommitted_files
                    .written_record(&name)
                    .unwrap_or_default();
                StagedFile {
                    name,
                    size,
                    e_tag: record.e_tag,
                    statistics: record.statistics,
                    partition_values: record.partition_values,
                }
            })
            .collect();
        self.uncommitted_files.forget(snapshot_id);
        files
    }

    /// The inputs' files and the deletes on them, from one adopted version of
    /// the dataset. `None` when it no longer holds the inputs as handed out.
    async fn capture_handed_out_merge(
        &self,
        merge: &HandedOutMerge,
    ) -> Result<Option<(Vec<super::CapturedSnapshotFiles>, PkDeletionSnapshot)>> {
        // A follow adopts a version holding both, in this order.
        let _follow = self.write_lock.lock().await;
        let _build = self.scan_view_cache.build_lock.lock().await;
        ensure!(
            !self
                .replica_catalog_reload_incomplete
                .load(Ordering::Acquire),
            HandedOutMergeSnafu {
                table: self.table_name(),
                reason: "its state was not read completely",
            }
        );
        if merge.schema != crate::stats::schema_identity(&self.table_schema()) {
            return Ok(None);
        }
        let _fence = self.listing_fence.read().await;
        let protected = self.protected_snapshots.load_full();
        let deletion_snapshot = self.pk_deletion_snapshot();
        let mut captures = Vec::with_capacity(merge.inputs.len());
        for input in &merge.inputs {
            if protected.get(&input.snapshot_id) != Some(&input.threshold) {
                return Ok(None);
            }
            let files = self.capture_warm_files(&input.snapshot_id).await?;
            let mut named: Vec<MergeInputFile> = files
                .files
                .iter()
                .map(|file| MergeInputFile {
                    name: file_name_of(file.object_meta.location.as_ref()).to_string(),
                    size: file.object_meta.size,
                })
                .collect();
            named.sort_unstable();
            if named != input.files {
                return Ok(None);
            }
            captures.push(files);
        }
        // The delete the writer saw is gone when it reclaimed it since.
        if merge.newest_delete > deletion_snapshot.max_sequence_number() {
            return Ok(None);
        }
        Ok(Some((captures, deletion_snapshot)))
    }

    /// Commits a merge another instance ran, in the next write's commit when one
    /// comes within [`COMMIT_JOINS_FOR`], unless its inputs changed.
    ///
    /// # Errors
    ///
    /// An error when the merge may or may not have committed; sending it again
    /// is safe.
    ///
    /// Run it on a task of its own: dropped while it commits, it leaves the
    /// table refusing work until the table reads its state back.
    pub async fn commit_handed_out_merge(
        &self,
        merged: &MergedSnapshot,
    ) -> Result<MergeCommitOutcome> {
        let outcome = self.commit_returned_merge(merged).await;
        // The inputs of a merge that did not commit are due again, and no write or
        // timer may come that has the writer hand them out or merge them.
        if matches!(
            outcome,
            Ok(MergeCommitOutcome::Refused { .. } | MergeCommitOutcome::Overtaken) | Err(_)
        ) {
            self.schedule_returned_merge();
        }
        outcome
    }

    async fn commit_returned_merge(&self, merged: &MergedSnapshot) -> Result<MergeCommitOutcome> {
        let _running = MaintenanceTickRunning::enter(&self.maintenance_ticks_running);
        if !self.maintenance_still_admitted() || !self.table_writes.allows() {
            return Ok(MergeCommitOutcome::NotWriter);
        }
        self.ensure_publication_outcome_known()?;
        if self.committed_merged_snapshot(merged) {
            return Ok(MergeCommitOutcome::AlreadyCommitted);
        }
        // Before the wait for the lock, so that its time does not run out there.
        let Some(committing) = self.begin_committing(merged)? else {
            let committed = match &merged.current_files {
                Some(files) => self.committed_small_files(merged, files).await?,
                None => self.committed_merged_snapshot(merged),
            };
            // The record goes after the merge is published.
            ensure!(
                committed,
                HandedOutMergeSnafu {
                    table: self.table_name(),
                    reason: "its writer has no record of it, so whether it committed is not known",
                }
            );
            return Ok(MergeCommitOutcome::AlreadyCommitted);
        };
        // Before the lock too, which would keep other merges from committing while the
        // settle waits for writes. It does not depend on this bake: no delete up to the
        // cutoff is still to be published, and an inline row written later is newer.
        if let Some(prefix_cutoff) = committing.bake_prefix {
            let cutoff = committing.cutoff.min(prefix_cutoff);
            Box::pin(self.settle_inline_rows(cutoff)).await;
            self.ensure_publication_outcome_known()?;
        }
        // Shared, as a local merge holds it: a bake or full rewrite replaces the
        // protected set as a whole. A returned bake holds it alone as well, since no
        // merge may commit between its check of the live snapshots and its prune.
        let _compaction = if committing.bake_prefix.is_some() {
            self.compaction_lock_exclusive().await
        } else {
            self.compaction_lock_shared().await
        };
        // Bound after the lock, so that the claim is released before it.
        let committing = committing;
        let outcome = match &committing.files {
            Some(picked) => {
                self.commit_merged_small_files(merged, picked, RanOn::Replica)
                    .await
            }
            None => self.commit_merged_snapshot(merged, &committing).await,
        };
        let recorded = match &outcome {
            Ok(MergeCommitOutcome::Committed) => Some(CompactionOutcome::Committed),
            // Counted as expired already.
            _ if committing.late => None,
            Ok(MergeCommitOutcome::Overtaken) => Some(CompactionOutcome::AbortedConcurrentChange),
            Ok(MergeCommitOutcome::Refused { .. }) | Err(_) => Some(CompactionOutcome::Failed),
            Ok(MergeCommitOutcome::AlreadyCommitted | MergeCommitOutcome::NotWriter) => None,
        };
        if let Some(recorded) = recorded {
            maintenance_metrics::track_compaction_on(
                self.table_name(),
                committing.kind,
                recorded,
                RanOn::Replica,
            );
        }
        if let Ok(outcome) = &outcome {
            committing.answered(matches!(outcome, MergeCommitOutcome::Refused { .. }));
        }
        outcome
    }

    fn committed_merged_snapshot(&self, merged: &MergedSnapshot) -> bool {
        self.protected_snapshots.load().contains_key(&merged.id)
    }

    /// Marks `merged` as being committed. `None` when this writer has no record
    /// of it: another instance handed it out, or it was answered already.
    fn begin_committing<'a>(
        &'a self,
        merged: &'a MergedSnapshot,
    ) -> Result<Option<Committing<'a>>> {
        let mut handed_out = self.handed_out_merges.lock();
        let Some(assigned) = handed_out.assigned.get_mut(&merged.id) else {
            return Ok(None);
        };
        // The first return may commit yet, so this one has no definite answer.
        ensure!(
            !assigned.committing,
            HandedOutMergeSnafu {
                table: self.table_name(),
                reason: "it is being committed; send it again",
            }
        );
        assigned.committing = true;
        Ok(Some(Committing {
            handed_out: &self.handed_out_merges,
            id: &merged.id,
            input_ids: assigned.input_ids.clone(),
            cutoff: assigned.cutoff,
            kind: assigned.kind(),
            bake_prefix: assigned.bake_prefix,
            files: assigned.files.clone(),
            late: assigned.counted,
        }))
    }

    async fn commit_merged_snapshot(
        &self,
        merged: &MergedSnapshot,
        assigned: &Committing<'_>,
    ) -> Result<MergeCommitOutcome> {
        let refused = |reason: String| Ok(MergeCommitOutcome::Refused { reason });
        if !self.maintenance_still_admitted() {
            return Ok(MergeCommitOutcome::NotWriter);
        }
        if self.committed_merged_snapshot(merged) {
            return Ok(MergeCommitOutcome::AlreadyCommitted);
        }
        if !self.merges_on_other_instances() {
            return refused("the dataset's merges now run on its writer".to_string());
        }
        if merged.input_ids != assigned.input_ids || merged.cutoff != assigned.cutoff {
            return refused("it is not the merge that was handed out".to_string());
        }
        let snapshot_at_capture = self.get_current_snapshot_id();
        let _held = match self.hold_merged_snapshot(merged).await? {
            Ok(held) => held,
            Err(reason) => return refused(reason),
        };
        let mut rows = 0_u64;
        let mut range: Option<(i64, i64)> = None;
        for id in &merged.input_ids {
            for file in self
                .catalog
                .get_snapshot_files(self.table_id(), id)
                .await
                .map_err(|source| Error::Catalog { source })?
            {
                let recorded = file
                    .recorded_statistics
                    .and_then(|statistics| u64::try_from(statistics.rows).ok());
                rows = rows.saturating_add(recorded.unwrap_or(u64::MAX));
                range = Some(
                    range.map_or((file.min_sequence, file.max_sequence), |(min, max)| {
                        (min.min(file.min_sequence), max.max(file.max_sequence))
                    }),
                );
            }
        }
        // Read after the entries: a snapshot that left meanwhile may have had none.
        if self.newest_live_threshold(merged).is_none() {
            return Ok(MergeCommitOutcome::Overtaken);
        }
        let read = merged.rows_written.saturating_add(merged.rows_deleted);
        if rows != read {
            return refused(format!(
                "it read {read} rows, and its snapshots hold {rows}"
            ));
        }
        // As a local merge of snapshots without files.
        let range = range.unwrap_or((0, merged.cutoff));
        let manifest = self
            .uniform_snapshot_manifest_rows(&merged.id, range.0, range.1)
            .await
            .map_err(|source| Error::Catalog { source })?;
        if self.deletes_overtook(merged).await? {
            return Ok(MergeCommitOutcome::Overtaken);
        }
        if !self
            .swap_merged_snapshot(merged, &manifest, &snapshot_at_capture)
            .await?
        {
            return Ok(MergeCommitOutcome::Overtaken);
        }
        if let Some(prefix_cutoff) = assigned.bake_prefix {
            self.handed_out_merges.lock().bake_committed();
            self.prune_after_returned_bake(merged, prefix_cutoff, &snapshot_at_capture)
                .await;
        } else {
            self.reclaim_yield_inputs
                .record_rows_removed_before_reclaim(merged.rows_deleted);
        }
        self.schedule_retired_file_sweep();
        self.schedule_orphan_dv_sweep();
        Ok(MergeCommitOutcome::Committed)
    }

    /// Prunes the deletes that a committed bake applied, as the writer does after a
    /// bake of its own. The merge stands whether or not they can be pruned.
    async fn prune_after_returned_bake(
        &self,
        merged: &MergedSnapshot,
        prefix_cutoff: i64,
        snapshot_at_capture: &str,
    ) {
        // An overwrite that committed since emptied the protected set.
        if !self.committed_merged_snapshot(merged) {
            return;
        }
        // The merged rows at or below the prefix are those no delete hides.
        let merged_away = merged
            .input_ids
            .iter()
            .chain(std::iter::once(&merged.id))
            .cloned()
            .collect();
        let mut prune = self
            .bake_prune(&merged_away, prefix_cutoff, merged.cutoff)
            .await;
        // Settled before the commit, where they could be.
        prune.cutoff = self.cutoff_the_inline_rows_allow(prune.cutoff).await;
        let bake = BakeOutput {
            snapshot_at_capture,
            merged_snapshot_id: &merged.id,
            input_ids: &merged.input_ids,
            cutoff: self.key_vector_spans.lock().unsplit_cutoff(prune.cutoff),
        };
        let held = self.pk_deletion_snapshot().delete_len();
        let pruned = Box::pin(self.prune_after_bake(
            &prune,
            &bake,
            merged.rows_deleted,
            self.holds_position_deletes(),
        ))
        .await;
        if let Err(error) = pruned {
            tracing::warn!(
                "Dataset '{}' (cayenne) could not drop deletes from memory that a merge had applied, so it holds them until a later merge drops them. Queries and writes are not affected. Cause: {error}",
                self.table_name()
            );
        }
        let left = self.pk_deletion_snapshot().delete_len();
        tracing::debug!(
            target: "cayenne::compaction",
            table = self.table_name(),
            merge = merged.id.as_str(),
            prefix_cutoff,
            tombstones_reclaimed = held.saturating_sub(left),
            "Committed a seq-prefix bake another instance ran"
        );
        self.context.record_bake_residual(left);
    }

    /// The newest deletion threshold of `merged`'s inputs. `None` when one left.
    fn newest_live_threshold(&self, merged: &MergedSnapshot) -> Option<i64> {
        let live = self.protected_snapshots.load();
        let thresholds = merged.input_ids.iter().map(|id| live.get(id).copied());
        thresholds.collect::<Option<Vec<i64>>>()?.into_iter().max()
    }

    /// Whether an input left, or a delete surfaced that the merged rows would be
    /// under and an input was not. They get the threshold `cutoff`, so a delete
    /// above it that an input was exempt from would hide that input's rows, and
    /// one at or below it that is only in memory would never apply to them.
    async fn deletes_overtook(&self, merged: &MergedSnapshot) -> Result<bool> {
        let Some(newest_input) = self.newest_live_threshold(merged) else {
            return Ok(true);
        };
        let cutoff = merged.cutoff;
        if self
            .oldest_unpublished_delete()
            .is_some_and(|pending| pending <= newest_input.max(cutoff))
        {
            return Ok(true);
        }
        if newest_input <= cutoff {
            return Ok(false);
        }
        // A prune since may have dropped such a delete from memory. Its vector stays
        // in storage, and an instance that opens the table applies it.
        if self.pruned_delete_sequence.load(Ordering::Acquire) > cutoff {
            return Ok(true);
        }
        let deletes = self.pk_deletion_snapshot();
        if deletes.max_sequence_number() <= Some(cutoff) {
            return Ok(false);
        }
        // Reads up to the whole index.
        let (answer, read) = tokio::sync::oneshot::channel();
        rayon::spawn(move || {
            // The receiver is gone only when the commit was dropped.
            let _ = answer.send(deletes.holds_delete_between(cutoff, newest_input));
        });
        read.await.map_err(|error| {
            HandedOutMergeSnafu {
                table: self.table_name(),
                reason: format!("the check of its deletes stopped: {error}"),
            }
            .build()
        })
    }

    /// Commits and publishes the swap. `false` when an input is gone.
    async fn swap_merged_snapshot(
        &self,
        merged: &MergedSnapshot,
        manifest: &[crate::metadata::SnapshotFile],
        snapshot_at_capture: &str,
    ) -> Result<bool> {
        let table_id = self.table_id();
        let guard = CommitOutcomeGuard::arm(self);
        // Receipts of its own, so a write's commit carries the swap but no write
        // fails with it.
        let swapped = crate::catalog::CommitReceipts::separate()
            .within(crate::catalog::with_deferred_commits(async {
                let swapped = self
                    .catalog
                    .swap_protected_snapshots(
                        table_id,
                        &merged.input_ids,
                        &merged.id,
                        merged.cutoff,
                        Some(SnapshotManifest {
                            files: manifest,
                            full_text_runs: &[],
                            lookup_runs: &[],
                        }),
                    )
                    .await?;
                if swapped {
                    self.catalog
                        .commit_pending_for_joining(table_id, COMMIT_JOINS_FOR)
                        .await?;
                }
                Ok(swapped)
            }))
            .await;
        let landed = match swapped {
            Ok(swapped) => swapped,
            Err(crate::catalog::CatalogError::ChangeOvertaken { .. }) => false,
            Err(error) => {
                let committed = crate::provider::append_commit::once_readable(|| {
                    self.catalog.get_all_snapshot_sequences(table_id)
                })
                .await;
                match committed {
                    Ok(sequences) if sequences.contains_key(&merged.id) => true,
                    Ok(_) => {
                        guard.disarm();
                        return Err(Error::Catalog { source: error });
                    }
                    Err(read_error) => {
                        // Dropped armed, the guard has the table read its state back.
                        return Err(unresolved_commit_error(
                            self.table_name().to_string(),
                            "a compaction",
                            &error,
                            &read_error,
                            true,
                        ));
                    }
                }
            }
        };
        if landed {
            let _fence = self.listing_fence.write().await;
            // An overwrite that committed after the swap emptied the protected set.
            if self.get_current_snapshot_id() == snapshot_at_capture {
                self.publish_merged_protected_snapshot(
                    &merged.input_ids,
                    &merged.id,
                    merged.cutoff,
                );
            }
        }
        guard.disarm();
        Ok(landed)
    }
}

/// A returned merge being committed, and what the writer handed out for it.
/// Dropped before [`Self::answered`], it leaves the merge to the writer, which
/// still takes another return of it until it merged the inputs.
struct Committing<'a> {
    handed_out: &'a parking_lot::Mutex<HandedOutMerges>,
    id: &'a str,
    input_ids: Vec<String>,
    cutoff: i64,
    kind: CompactionKind,
    /// [`Assigned::bake_prefix`].
    bake_prefix: Option<i64>,
    /// [`Assigned::files`].
    files: Option<PickedFiles>,
    /// Whether its claim had run out.
    late: bool,
}

impl Committing<'_> {
    /// Ends the merge, whose inputs the writer merges when `refused`.
    fn answered(self, refused: bool) {
        let mut handed_out = self.handed_out.lock();
        handed_out.assigned.remove(self.id);
        if refused {
            handed_out
                .writers
                .take(self.bake_prefix, &self.input_ids, self.files.as_ref());
        }
    }
}

impl Drop for Committing<'_> {
    fn drop(&mut self) {
        let mut handed_out = self.handed_out.lock();
        let HandedOutMerges {
            assigned, writers, ..
        } = &mut *handed_out;
        if let Some(assigned) = assigned.get_mut(self.id) {
            assigned.committing = false;
            assigned.leave_to_writer(writers);
        }
    }
}

mod small_files;

pub(super) use small_files::Picker;

#[cfg(test)]
mod tests;
