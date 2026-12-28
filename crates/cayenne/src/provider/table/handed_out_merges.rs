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

//! Merges of protected snapshots that other instances run for the dataset's
//! writer ([#16250](https://github.com/spiceai/spiceai/issues/16250)). The
//! writer chooses the inputs, claims them and commits the result; the other
//! instance reads, merges and uploads. The protocol and its checks are in
//! `docs/design/object-native-metastore-technical.md` (*Maintenance beside the
//! writer*).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use snafu::ensure;
use tokio::time::Instant;

use super::{
    CayenneTableProvider, CommitOutcomeGuard, MaintenanceTickRunning, MergePlanPurpose,
    PROTECTED_TIER_BASE_BYTES, PROTECTED_TIER_GROWTH, ProtectedMergePlan, ProtectedRewrite,
    file_name_of, protected_snapshot_size_tier, unresolved_commit_error,
};
use crate::catalog::SnapshotManifest;
use crate::provider::maintenance_metrics::{self, CompactionKind, CompactionOutcome, RanOn};
use crate::provider::protected_merge_claims::ProtectedMergeClaimGuard;
use crate::provider::staged_files::StagedFile;
use crate::provider::staged_files::merged_snapshot::{
    HandedOutMerge, MergeInput, MergeInputFile, MergedSnapshot,
};
use crate::provider::{Error, HandedOutMergeSnafu, Result};

/// How long a returned merge waits for a write's commit to carry it.
const COMMIT_JOINS_FOR: Duration = Duration::from_secs(1);

/// The interval assumed for a table without a periodic compactor.
const DEFAULT_INTERVAL: Duration = Duration::from_secs(30);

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

struct Claimed {
    /// Held for its drop, which releases the claim.
    _claim: ProtectedMergeClaimGuard,
    input_ids: Vec<String>,
    expires_at: Instant,
}

/// The writer's record, in memory only, of the merges it handed out.
#[derive(Default)]
pub(crate) struct HandedOutMerges {
    claimed: HashMap<String, Claimed>,
    /// Returned merges being committed.
    committing: HashSet<String>,
    /// Snapshots whose merge was not returned in time or was not valid: the
    /// writer merges them.
    writer_merges: HashSet<String>,
    last_asked: Option<Instant>,
    /// Since when a merge is due that no instance took.
    due_since: Option<Instant>,
}

impl std::fmt::Debug for HandedOutMerges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandedOutMerges")
            .field("claimed", &self.claimed.len())
            .finish_non_exhaustive()
    }
}

impl HandedOutMerges {
    /// Takes out the claims that ran out by `now`.
    fn take_expired(&mut self, now: Instant) -> usize {
        let expired: Vec<Claimed> = self
            .claimed
            .extract_if(|_, claimed| claimed.expires_at <= now)
            .map(|(_, claimed)| claimed)
            .collect();
        for claimed in &expired {
            self.writer_merges.extend(claimed.input_ids.iter().cloned());
        }
        expired.len()
    }
}

impl CayenneTableProvider {
    fn merge_hand_out_interval(&self) -> Duration {
        self.context
            .compaction_background_interval()
            .unwrap_or(DEFAULT_INTERVAL)
    }

    /// Whether another instance can merge this table's protected snapshots: its
    /// files and deletes are in the object-native location, its deletes name
    /// keys, and it keeps no index of row positions that a merge must rebuild.
    #[must_use]
    pub fn merges_on_other_instances(&self) -> bool {
        self.data_in_object_native_location()
            && self.data_in_store()
            && !self.pk_deletion_strategy.is_position_based()
            && !self.should_capture_positions()
            && self.lookup_index.is_none()
            && self.full_text_write.is_none()
            && !self.follows_late_arrival()
            && !self.table_writes.is_read_only()
    }

    fn expire_handed_out_merges(&self) {
        let expired = self.handed_out_merges.lock().take_expired(Instant::now());
        for _ in 0..expired {
            maintenance_metrics::track_compaction_on(
                self.table_name(),
                CompactionKind::ProtectedSubset,
                CompactionOutcome::Expired,
                RanOn::Replica,
            );
        }
    }

    /// Whether the writer leaves a due protected-snapshot merge to another
    /// instance: one asks for merges, and the merge has not been due for longer
    /// than one compaction interval.
    pub(super) fn leaves_merge_to_other_instances(&self) -> bool {
        self.expire_handed_out_merges();
        let interval = self.merge_hand_out_interval();
        let now = Instant::now();
        let mut handed_out = self.handed_out_merges.lock();
        let Some(last_asked) = handed_out.last_asked else {
            return false;
        };
        let silent_for = now.duration_since(last_asked);
        // An instance asks for nothing while it merges, for no longer than a claim.
        if silent_for > LONGEST_CLAIM {
            handed_out.last_asked = None;
            handed_out.due_since = None;
            drop(handed_out);
            tracing::info!(
                "Dataset '{}' (cayenne) has its files merged by this instance again, because no other instance is asking to merge them.",
                self.table_name()
            );
            return false;
        }
        if silent_for > interval * 2 {
            return false;
        }
        let live = self.protected_snapshots.load();
        handed_out.writer_merges.retain(|id| live.contains_key(id));
        if !handed_out.writer_merges.is_empty() {
            return false;
        }
        let due_since = *handed_out.due_since.get_or_insert(now);
        if now.duration_since(due_since) < interval {
            return true;
        }
        handed_out.due_since = None;
        false
    }

    /// Chooses and claims protected snapshots for an instance that asks for a
    /// merge. `None` when no merge is due or this instance cannot hand one out.
    ///
    /// # Errors
    ///
    /// The catalog's error, when what the merge needs is not committed.
    pub async fn hand_out_merge(&self) -> Result<Option<HandedOutMerge>> {
        let _running = MaintenanceTickRunning::enter(&self.maintenance_ticks_running);
        if !self.maintenance_still_admitted()
            || !self.table_writes.allows()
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
        if self.protected_snapshots.load().len() < self.protected_merge_min_inputs() {
            return Ok(None);
        }
        let Ok(plan) = self
            .plan_protected_snapshot_merge(usize::MAX, MergePlanPurpose::Check)
            .await
        else {
            return Ok(None);
        };
        let ProtectedMergePlan {
            inputs,
            sized_candidates,
            fence_max_delete_seq,
            deletion_snapshot,
            max_pass_bytes,
            ..
        } = plan;
        let input_ids: Vec<String> = inputs.iter().map(|(id, _)| id.clone()).collect();
        {
            let writer_merges = &self.handed_out_merges.lock().writer_merges;
            if input_ids.iter().any(|id| writer_merges.contains(id)) {
                return Ok(None);
            }
        }
        let chosen = || {
            sized_candidates
                .iter()
                .filter(|(id, _, _)| input_ids.contains(id))
                .map(|(_, _, bytes)| *bytes)
        };
        let bytes: u64 = chosen().sum();
        let tier = protected_snapshot_size_tier(
            chosen().max().unwrap_or(0),
            PROTECTED_TIER_BASE_BYTES,
            PROTECTED_TIER_GROWTH,
        );
        let Some(claim) = ProtectedMergeClaimGuard::try_claim(
            &self.protected_merge_claims,
            input_ids.clone(),
            tier,
            bytes,
            max_pass_bytes,
            |id| self.protected_snapshots.load().contains_key(id),
        ) else {
            return Ok(None);
        };
        // The other instance reads committed state only, so every snapshot and
        // delete the plan saw must be committed before it reads the head.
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
            // Without its rows a merge of the file cannot be checked.
            if files.is_empty() || files.iter().any(|file| file.recorded_statistics.is_none()) {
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
        let id = uuid::Uuid::now_v7().to_string();
        tracing::debug!(
            target: "cayenne::compaction",
            table = self.table_name(),
            merge = id.as_str(),
            input_count = handed_inputs.len(),
            bytes,
            "Handed out a protected-snapshot merge to another instance"
        );
        let lasts = self
            .merge_hand_out_interval()
            .saturating_add(Duration::from_secs(bytes / SLOWEST_BYTES_PER_SEC))
            .min(LONGEST_CLAIM);
        {
            let mut handed_out = self.handed_out_merges.lock();
            handed_out.due_since = None;
            handed_out.claimed.insert(
                id.clone(),
                Claimed {
                    _claim: claim,
                    input_ids,
                    expires_at: Instant::now() + lasts,
                },
            );
        }
        Ok(Some(HandedOutMerge::new(
            id,
            handed_inputs,
            fence_max_delete_seq,
            deletion_snapshot
                .max_sequence_number()
                .filter(|newest| *newest <= fence_max_delete_seq),
            crate::stats::schema_identity(&self.table_schema()),
        )))
    }

    /// Merges the protected snapshots the dataset's writer handed out, into
    /// files no commit names yet. `None` when the dataset changed so that the
    /// merge could not commit, or when every row was deleted, which the writer
    /// handles itself. Nothing uploaded is deleted here: a merge that is sent may
    /// commit at any time later, and the writer's orphan sweep takes the rest.
    ///
    /// # Errors
    ///
    /// The read, merge or upload that failed.
    pub async fn run_handed_out_merge(
        &self,
        merge: HandedOutMerge,
    ) -> Result<Option<MergedSnapshot>> {
        let Ok(permit) = crate::provider::compaction_budget().acquire_owned().await else {
            return Ok(None);
        };
        let table = self.clone_for_write();
        crate::provider::compaction::spawn_compaction(async move {
            let _permit = permit;
            let Some(_pass) = crate::provider::compaction::try_track_compaction_pass() else {
                return Ok(None);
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
        let Some((captures, deletion_snapshot)) = self.capture_handed_out_merge(merge).await?
        else {
            return Ok(None);
        };
        let started = std::time::Instant::now();
        let inputs: Vec<(String, i64)> = merge
            .inputs
            .iter()
            .map(|input| (input.snapshot_id.clone(), input.threshold))
            .collect();
        let input_bytes = merge
            .inputs
            .iter()
            .flat_map(|input| &input.files)
            .map(|file| file.size)
            .sum();
        let snapshot_id = uuid::Uuid::now_v7().to_string();
        let rewrite = self
            .rewrite_protected_snapshots(
                &inputs,
                &captures,
                &deletion_snapshot,
                input_bytes,
                false,
                &snapshot_id,
            )
            .await;
        let outputs: Vec<StagedFile> = self
            .uncommitted_files
            .files(&snapshot_id)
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
        self.uncommitted_files.forget(&snapshot_id);
        maintenance_metrics::track_compaction_duration(
            self.table_name(),
            CompactionKind::ProtectedSubset,
            RanOn::Replica,
            started.elapsed(),
            rewrite.is_ok(),
        );
        let ProtectedRewrite {
            rows, rows_deleted, ..
        } = rewrite?;
        // This instance became the writer: its table reopens, and merges itself.
        if rows == 0 || !self.serves_from_writer() {
            return Ok(None);
        }
        maintenance_metrics::track_compaction_merged_bytes(
            self.table_name(),
            CompactionKind::ProtectedSubset,
            RanOn::Replica,
            outputs.iter().map(|file| file.size).sum(),
        );
        Ok(Some(MergedSnapshot {
            id: merge.id.clone(),
            snapshot_id,
            input_ids: inputs.into_iter().map(|(id, _)| id).collect(),
            cutoff: merge.cutoff,
            rows_read: rows.saturating_add(rows_deleted),
            outputs,
            partition_spec: self
                .partition_key()
                .map_or_default(crate::provider::partition_key::PartitionKey::spec),
        }))
    }

    /// The inputs' files and the deletes on them, from one adopted version of
    /// the dataset. `None` when it no longer holds the inputs as handed out.
    async fn capture_handed_out_merge(
        &self,
        merge: &HandedOutMerge,
    ) -> Result<Option<(Vec<super::CapturedSnapshotFiles>, super::PkDeletionSnapshot)>> {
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
        // Its claim is held until it committed, and its expiry no longer counted.
        let (_committing, _claim) = {
            let mut handed_out = self.handed_out_merges.lock();
            if !handed_out.committing.insert(merged.id.clone()) {
                return Ok(MergeCommitOutcome::Overtaken);
            }
            (
                Committing {
                    handed_out: &self.handed_out_merges,
                    id: &merged.id,
                },
                handed_out.claimed.remove(&merged.id),
            )
        };
        let outcome = self.commit_merged_snapshot(merged).await;
        if matches!(outcome, Ok(MergeCommitOutcome::Refused { .. })) {
            self.handed_out_merges
                .lock()
                .writer_merges
                .extend(merged.input_ids.iter().cloned());
        }
        let recorded = match &outcome {
            Ok(MergeCommitOutcome::Committed) => Some(CompactionOutcome::Committed),
            Ok(MergeCommitOutcome::Overtaken) => Some(CompactionOutcome::AbortedConcurrentChange),
            Ok(MergeCommitOutcome::Refused { .. }) | Err(_) => Some(CompactionOutcome::Failed),
            Ok(MergeCommitOutcome::AlreadyCommitted | MergeCommitOutcome::NotWriter) => None,
        };
        if let Some(recorded) = recorded {
            maintenance_metrics::track_compaction_on(
                self.table_name(),
                CompactionKind::ProtectedSubset,
                recorded,
                RanOn::Replica,
            );
        }
        outcome
    }

    async fn commit_merged_snapshot(&self, merged: &MergedSnapshot) -> Result<MergeCommitOutcome> {
        let refused = |reason: String| Ok(MergeCommitOutcome::Refused { reason });
        let _running = MaintenanceTickRunning::enter(&self.maintenance_ticks_running);
        if !self.maintenance_still_admitted() || !self.table_writes.allows() {
            return Ok(MergeCommitOutcome::NotWriter);
        }
        self.ensure_publication_outcome_known()?;
        if !self.merges_on_other_instances() {
            return refused("the dataset's merges now run on its writer".to_string());
        }
        // Shared, as a local merge holds it: a bake or full rewrite replaces the
        // protected set as a whole.
        let _compaction = self.compaction_lock_shared().await;
        if !self.maintenance_still_admitted() {
            return Ok(MergeCommitOutcome::NotWriter);
        }
        let snapshot_at_capture = self.get_current_snapshot_id();
        if self
            .protected_snapshots
            .load()
            .contains_key(&merged.snapshot_id)
        {
            return Ok(MergeCommitOutcome::AlreadyCommitted);
        }
        let input_ids: BTreeSet<&String> = merged.input_ids.iter().collect();
        if input_ids.len() < 2 || input_ids.len() != merged.input_ids.len() {
            return refused("it does not name two or more snapshots".to_string());
        }
        let _held = match self.hold_merged_snapshot(merged).await? {
            Ok(held) => held,
            Err(reason) => return refused(reason),
        };
        // The merge gave its rows the threshold `cutoff`, so a delete above it that
        // an input was exempt from would now hide that input's rows.
        let newest_input = {
            let live = self.protected_snapshots.load();
            let thresholds = merged.input_ids.iter().map(|id| live.get(id).copied());
            match thresholds.collect::<Option<Vec<i64>>>() {
                Some(thresholds) => thresholds.into_iter().max().unwrap_or(merged.cutoff),
                None => return Ok(MergeCommitOutcome::Overtaken),
            }
        };
        if self
            .min_pending_mem_tier_delete_sequence()
            .is_some_and(|pending| pending <= newest_input)
            || self
                .pk_deletion_snapshot()
                .holds_delete_between(merged.cutoff, newest_input)
        {
            return Ok(MergeCommitOutcome::Overtaken);
        }
        let rows_kept = merged.rows();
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
        let replaced = |id: &String| !self.protected_snapshots.load().contains_key(id);
        if merged.input_ids.iter().any(replaced) {
            return Ok(MergeCommitOutcome::Overtaken);
        }
        if rows != merged.rows_read {
            return refused(format!(
                "it read {} rows, and its snapshots hold {rows}",
                merged.rows_read
            ));
        }
        let Some(range) = range else {
            return Ok(MergeCommitOutcome::Overtaken);
        };
        let manifest = self
            .uniform_snapshot_manifest_rows(&merged.snapshot_id, range.0, range.1)
            .await
            .map_err(|source| Error::Catalog { source })?;
        if !self
            .swap_merged_snapshot(merged, &manifest, &snapshot_at_capture)
            .await?
        {
            return Ok(MergeCommitOutcome::Overtaken);
        }
        self.reclaim_yield_inputs
            .record_rows_removed_before_reclaim(merged.rows_read.saturating_sub(rows_kept));
        self.schedule_retired_file_sweep();
        self.schedule_orphan_dv_sweep();
        Ok(MergeCommitOutcome::Committed)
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
                        &merged.snapshot_id,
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
                    Ok(sequences) if sequences.contains_key(&merged.snapshot_id) => true,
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
                    &merged.snapshot_id,
                    merged.cutoff,
                );
            }
        }
        guard.disarm();
        Ok(landed)
    }
}

/// Marks a returned merge as being committed, until dropped.
struct Committing<'a> {
    handed_out: &'a parking_lot::Mutex<HandedOutMerges>,
    id: &'a str,
}

impl Drop for Committing<'_> {
    fn drop(&mut self) {
        self.handed_out.lock().committing.remove(self.id);
    }
}

#[cfg(test)]
mod tests;
