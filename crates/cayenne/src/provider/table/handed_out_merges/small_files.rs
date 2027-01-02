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

//! Merges of the current snapshot's small files, for a table without a primary
//! key. While other instances ask for them, the writer merges its share the
//! same way: it holds the files it picked, merges without the compaction lock,
//! and commits as it commits a merge another instance returned.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;
use snafu::ensure;
use tokio::time::Instant;

use super::super::{
    CapturedSnapshotFiles, CayenneTableProvider, SubsetEncode, SubsetInPlace, file_name_of,
    file_shape, picked_position_delete_lengths, picked_position_deletes_keyed_at,
};
use super::{Assigned, Claim, MergeCommitOutcome};
use crate::provider::compaction::{CompactionCandidate, Tier};
use crate::provider::maintenance_metrics::{self, CompactionKind, CompactionOutcome, RanOn};
use crate::provider::staged_files::merged_snapshot::{
    HandedOutMerge, MergeInputFile, MergedCurrentFiles, MergedSnapshot,
};
use crate::provider::{Error, HandedOutMergeSnafu, Result};

/// Who runs the small-file merge a pick is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::provider::table) enum Picker {
    /// The writer, holding the compaction lock alone.
    WriterAlone,
    /// The writer, beside the merges other instances run.
    WriterBesideOthers,
    OtherInstance,
}

/// The writer's record, in memory only, of the small-file merges that run.
#[derive(Default)]
pub(super) struct SmallFileMerges {
    /// The current snapshot's files they read, here and on other instances.
    pub(super) held: Arc<Mutex<HashSet<String>>>,
    /// Held from a pick until its files are held, so that instances that ask
    /// together get different files.
    picking: Arc<tokio::sync::Mutex<()>>,
    /// Whether the writer runs one beside other instances now.
    writer_merges: bool,
}

/// Files of the current snapshot that a running merge reads. No other merge
/// picks them until this is dropped.
#[derive(Debug)]
pub(in crate::provider::table) struct HeldFiles {
    held: Arc<Mutex<HashSet<String>>>,
    names: Vec<String>,
}

impl HeldFiles {
    /// `None` when another merge reads one of `names`.
    fn try_hold(held: &Arc<Mutex<HashSet<String>>>, names: Vec<String>) -> Option<Self> {
        let mut all = held.lock();
        if names.iter().any(|name| all.contains(name)) {
            return None;
        }
        all.extend(names.iter().cloned());
        drop(all);
        Some(Self {
            held: Arc::clone(held),
            names,
        })
    }
}

impl Drop for HeldFiles {
    fn drop(&mut self) {
        let mut all = self.held.lock();
        for name in &self.names {
            all.remove(name);
        }
    }
}

/// The files of a merge of the current snapshot's small files.
#[derive(Debug, Clone)]
pub(super) struct PickedFiles {
    snapshot_id: String,
    pub(super) names: Vec<String>,
    tier: Tier,
    bytes: u64,
    /// The dataset's, as [`crate::stats::schema_identity`] names it.
    schema: Option<u64>,
    picked_at: std::time::Instant,
}

struct ChosenFiles {
    merge: HandedOutMerge,
    picked: PickedFiles,
    held: HeldFiles,
}

/// The files of a merge as one version of the dataset holds them.
struct CapturedFiles {
    files: CapturedSnapshotFiles,
    rows: u64,
    applied_deletes: BTreeMap<String, u64>,
}

/// Marks that the writer runs a merge beside other instances, one at a time.
struct OwnMerge<'a>(&'a Mutex<super::HandedOutMerges>);

impl Drop for OwnMerge<'_> {
    fn drop(&mut self) {
        self.0.lock().small_files.writer_merges = false;
    }
}

impl super::HandedOutMerges {
    /// Forgets what the writer had to merge of files that are not `listed`, the
    /// current snapshot's, and releases the claims on merges that lost a file:
    /// their return is told that another change overtook it.
    fn keep_listed(&mut self, listed: &[(String, u64)]) {
        let claimed = |assigned: &Assigned| assigned.files.is_some() && assigned.claim.is_some();
        if self.writers.files.is_empty() && !self.assigned.values().any(claimed) {
            return;
        }
        let listed: HashSet<&str> = listed.iter().map(|(path, _)| file_name_of(path)).collect();
        let is_listed = |name: &String| listed.contains(name.as_str());
        self.writers.files.retain(is_listed);
        for assigned in self.assigned.values_mut() {
            if let Some(picked) = &assigned.files
                && !assigned.committing
                && !picked.names.iter().all(is_listed)
            {
                assigned.claim = None;
            }
        }
    }
}

impl CayenneTableProvider {
    /// Whether other instances can merge the small files of this table, one
    /// without a primary key: a merge may replace some of its files, and nothing
    /// but its commits takes files out of the current snapshot.
    pub(super) fn small_files_merge_on_other_instances(&self) -> bool {
        self.pk_deletion_strategy.is_position_based()
            && !self.subset_rewrite_breaks_the_table_order()
            && !self.table_metadata.vortex_config.cold_tier_enabled()
    }

    /// Whether other instances merge this table's small files now: one asked for
    /// a merge lately, or has one it may still return.
    pub(in crate::provider::table) fn other_instances_merge_small_files(&self) -> bool {
        if !self.pk_deletion_strategy.is_position_based() || !self.merges_on_other_instances() {
            return false;
        }
        self.expire_handed_out_merges();
        let lately = self
            .other_instances_silent_for()
            .is_some_and(|silent_for| silent_for <= self.merge_hand_out_interval() * 2);
        lately
            || self
                .handed_out_merges
                .lock()
                .assigned
                .values()
                .any(|assigned| assigned.claim.is_some())
    }

    /// Holds `names`, files of the current snapshot, for a merge. `None` when
    /// another merge reads one of them.
    pub(in crate::provider::table) fn hold_current_files(
        &self,
        names: &[&str],
    ) -> Option<HeldFiles> {
        let held = Arc::clone(&self.handed_out_merges.lock().small_files.held);
        HeldFiles::try_hold(
            &held,
            names
                .iter()
                .map(|name| file_name_of(name).to_string())
                .collect(),
        )
    }

    /// `files`, the current snapshot's, without those another merge reads and
    /// those `picker` does not merge, and whether that left any out.
    pub(in crate::provider::table) fn without_files_of_other_merges<'a>(
        &self,
        files: Cow<'a, [(String, u64)]>,
        snapshot_id: &str,
        picker: Picker,
    ) -> (Cow<'a, [(String, u64)]>, bool) {
        let mut left_out: HashSet<String> = HashSet::new();
        {
            let mut handed_out = self.handed_out_merges.lock();
            // Its pick does not wait for the others', so a claim may be newer than
            // its listing.
            if picker != Picker::WriterAlone {
                handed_out.keep_listed(&files);
            }
            left_out.extend(handed_out.small_files.held.lock().iter().cloned());
            if picker == Picker::OtherInstance {
                left_out.extend(handed_out.writers.files.iter().cloned());
            }
        }
        // A file no commit names is not one a merge can replace yet.
        if picker != Picker::WriterAlone {
            left_out.extend(
                self.uncommitted_files
                    .files(snapshot_id)
                    .into_iter()
                    .map(|(name, _)| name),
            );
        }
        if left_out.is_empty() {
            return (files, false);
        }
        let offered: Vec<(String, u64)> = files
            .iter()
            .filter(|(path, _)| !left_out.contains(file_name_of(path)))
            .cloned()
            .collect();
        let any = offered.len() < files.len();
        (Cow::Owned(offered), any)
    }

    /// Picks and holds small files, of `max_bytes` together, for a merge that
    /// `picker` runs, or says why there is none.
    async fn choose_current_files(
        &self,
        picker: Picker,
        max_bytes: Option<u64>,
    ) -> Result<std::result::Result<ChosenFiles, CompactionOutcome>> {
        if !self.new_current_files_above_compaction_threshold() {
            return Ok(Err(CompactionOutcome::DeclinedBelowTrigger));
        }
        let one_at_a_time = Arc::clone(&self.handed_out_merges.lock().small_files.picking);
        let one_at_a_time = one_at_a_time.lock().await;
        let chosen = match self.pick_small_files(picker).await? {
            Ok(chosen) => chosen,
            Err(declined) => return Ok(Err(declined)),
        };
        let sizes: HashMap<&str, u64> = chosen
            .files
            .iter()
            .map(|(path, size)| (path.as_str(), *size))
            .collect();
        let most = max_bytes.unwrap_or(u64::MAX);
        let mut total_bytes = 0_u64;
        let paths: Vec<&str> = chosen
            .candidate
            .paths
            .iter()
            .map(String::as_str)
            .take_while(|path| {
                let with = total_bytes.saturating_add(sizes.get(path).copied().unwrap_or(0));
                let fits = with <= most;
                if fits {
                    total_bytes = with;
                }
                fits
            })
            .collect();
        if paths.len() < 2 {
            return Ok(Err(CompactionOutcome::DeclinedOverPassBudget));
        }
        let candidate = CompactionCandidate {
            tier: chosen.candidate.tier,
            paths,
            total_bytes,
        };
        // Only the full rewrite can merge these, which the writer runs alone.
        if !self.can_subset_rewrite_current_small_files(&candidate, &chosen.files) {
            return Ok(Err(CompactionOutcome::DeclinedNotConfigured));
        }
        let Some(held) = self.hold_current_files(&candidate.paths) else {
            return Ok(Err(CompactionOutcome::DeclinedLockBusy));
        };
        drop(one_at_a_time);
        // Another instance reads committed state only.
        self.catalog
            .commit_pending_for(self.table_id())
            .await
            .map_err(|source| Error::Catalog { source })?;
        let rows = self.snapshot_rows_by_name(&chosen.snapshot_id).await?;
        let mut files = Vec::with_capacity(held.names.len());
        for name in &held.names {
            let Some(row) = rows.get(name) else {
                return Ok(Err(CompactionOutcome::AbortedConcurrentChange));
            };
            // Without its rows, a merge of the file could not be checked.
            if file_shape(row).is_none() {
                return Ok(Err(CompactionOutcome::DeclinedNotConfigured));
            }
            files.push(MergeInputFile {
                name: name.clone(),
                size: u64::try_from(row.file_size_bytes).unwrap_or(0),
            });
        }
        let schema = crate::stats::schema_identity(&self.table_schema());
        let inputs = PickedFiles {
            snapshot_id: chosen.snapshot_id.clone(),
            names: held.names.clone(),
            tier: candidate.tier,
            bytes: candidate.total_bytes,
            schema,
            picked_at: std::time::Instant::now(),
        };
        let merge = HandedOutMerge::of_current_files(
            uuid::Uuid::now_v7().to_string(),
            chosen.snapshot_id.clone(),
            files,
            schema,
        );
        Ok(Ok(ChosenFiles {
            merge,
            picked: inputs,
            held,
        }))
    }

    // A wide pick never adds files outside its tier. Recover the tier
    // from the existing file list so the hand-out format stays unchanged.
    fn handed_out_tier(&self, merge: &HandedOutMerge) -> Tier {
        let tiers = self.context.compaction_picker_config().tiers;
        if tiers.wide_last_merge
            && merge.current_files
            && merge
                .inputs
                .iter()
                .flat_map(|input| &input.files)
                .all(|file| Tier::classify(file.size, &tiers) == Some(Tier::Mid))
        {
            Tier::Mid
        } else {
            Tier::Small
        }
    }

    /// The writer and the instance running the merge use the same claim window.
    #[must_use]
    pub fn claim_for_merge(&self, merge: &HandedOutMerge) -> std::time::Duration {
        let claim = self.handed_out_merge_claim(merge.input_bytes());
        if self.handed_out_tier(merge) == Tier::Mid {
            claim.max(std::time::Duration::from_mins(3))
        } else {
            claim
        }
    }

    /// Chooses and holds small files for an instance that asks for a merge.
    pub(super) async fn hand_out_small_files(
        &self,
        max_bytes: Option<u64>,
    ) -> Result<Option<HandedOutMerge>> {
        let Ok(ChosenFiles {
            merge,
            picked,
            held,
        }) = self
            .choose_current_files(Picker::OtherInstance, max_bytes)
            .await?
        else {
            return Ok(None);
        };
        tracing::debug!(
            target: "cayenne::compaction",
            table = self.table_name(),
            merge = merge.id.as_str(),
            input_count = picked.names.len(),
            bytes = picked.bytes,
            "Handed out a small-file merge to another instance"
        );
        let expires_at = Instant::now() + self.claim_for_merge(&merge);
        self.handed_out_merges.lock().assigned.insert(
            merge.id.clone(),
            Assigned {
                claim: Some(Claim::Files(held)),
                input_ids: vec![picked.snapshot_id.clone()],
                cutoff: merge.cutoff,
                bake_prefix: None,
                files: Some(picked),
                expires_at,
                counted: false,
                committing: false,
            },
        );
        self.wake_for_handed_out_merges(expires_at);
        Ok(Some(merge))
    }

    /// Runs one small-file merge on the writer beside those other instances run,
    /// and says whether it committed. `None` when it cannot merge the files it
    /// picked this way, so that the pass holding the compaction lock alone must.
    pub(in crate::provider::table) async fn merge_small_files_beside_others(
        &self,
    ) -> Result<Option<bool>> {
        let track = |outcome| {
            maintenance_metrics::track_compaction(
                self.table_name(),
                CompactionKind::SubsetCurrent,
                outcome,
            );
        };
        let running = std::mem::replace(
            &mut self.handed_out_merges.lock().small_files.writer_merges,
            true,
        );
        if running {
            track(CompactionOutcome::DeclinedLockBusy);
            return Ok(Some(false));
        }
        let own = OwnMerge(&self.handed_out_merges);
        let started = std::time::Instant::now();
        let ended = self.run_own_small_file_merge().await;
        // As the pass that holds the compaction lock alone: only running out of
        // memory pauses the ones after it.
        match &ended {
            Err(error) if !error.is_resources_exhausted() => {}
            Err(error) => self.compaction_backoff.record(&Err(error), started),
            Ok(outcome) => self
                .compaction_backoff
                .record::<()>(&Ok(*outcome == CompactionOutcome::Committed), started),
        }
        drop(own);
        if matches!(ended, Ok(CompactionOutcome::DeclinedNotConfigured)) {
            // The pass that runs instead records how it ends.
            return Ok(None);
        }
        track(*ended.as_ref().unwrap_or(&CompactionOutcome::Failed));
        let outcome = ended?;
        let committed = outcome == CompactionOutcome::Committed;
        let lost = self.lost_small_file_pass.lost.swap(false, Ordering::AcqRel)
            || outcome == CompactionOutcome::AbortedConcurrentChange;
        if let Some(delay) = self.next_small_file_pass(committed, lost, started.elapsed()) {
            self.schedule_lost_pass_retry(delay);
        }
        Ok(Some(committed))
    }

    async fn run_own_small_file_merge(&self) -> Result<CompactionOutcome> {
        let ChosenFiles {
            merge,
            picked,
            held: _held,
        } = match self
            .choose_current_files(Picker::WriterBesideOthers, None)
            .await?
        {
            Ok(chosen) => chosen,
            Err(declined) => return Ok(declined),
        };
        let Some(merged) = self.merge_small_files(&merge, RanOn::Writer).await? else {
            return Ok(CompactionOutcome::AbortedConcurrentChange);
        };
        let _compaction = self.compaction_lock_shared().await;
        Ok(
            match self
                .commit_merged_small_files(&merged, &picked, RanOn::Writer)
                .await?
            {
                MergeCommitOutcome::Committed => CompactionOutcome::Committed,
                _ => CompactionOutcome::AbortedConcurrentChange,
            },
        )
    }

    /// Merges the files `merge` names into files no commit names yet. `None` when
    /// the dataset no longer holds them as they were handed out.
    pub(super) async fn merge_small_files(
        &self,
        merge: &HandedOutMerge,
        ran_on: RanOn,
    ) -> Result<Option<MergedSnapshot>> {
        let (_, _, _source_pin) = self.pin_current_snapshot_for_compaction();
        let Some(CapturedFiles {
            files,
            rows,
            applied_deletes,
        }) = self.capture_small_files(merge).await?
        else {
            return Ok(None);
        };
        #[cfg(test)]
        self.run_test_subset_rewrite_pre_scan_hook().await;
        let started = std::time::Instant::now();
        let input = &merge.inputs[0];
        let rows_deleted: u64 = applied_deletes.values().sum();
        let encoded = self
            .encode_subset_rewrite(SubsetEncode {
                tier: self.handed_out_tier(merge),
                picked_files: files,
                picked_bytes: input.files.iter().map(|file| file.size).sum(),
                picked_row_count: Some(rows),
                positions_applied: rows_deleted,
                layout: None,
                scan_snapshot_id: &input.snapshot_id,
                new_snapshot_id: &merge.id,
            })
            .await;
        // Another instance deletes nothing it uploaded.
        if encoded.is_err() && ran_on == RanOn::Writer {
            self.cleanup_failed_compaction_snapshot(&merge.id).await;
        }
        let outputs = self.take_merged_files(&merge.id);
        maintenance_metrics::track_compaction_duration(
            self.table_name(),
            CompactionKind::SubsetCurrent,
            ran_on,
            started.elapsed(),
            encoded.is_ok(),
        );
        let encoded = encoded?;
        maintenance_metrics::track_compaction_merged_bytes(
            self.table_name(),
            CompactionKind::SubsetCurrent,
            ran_on,
            outputs.iter().map(|file| file.size).sum(),
        );
        Ok(Some(MergedSnapshot {
            id: merge.id.clone(),
            input_ids: vec![input.snapshot_id.clone()],
            cutoff: merge.cutoff,
            rows_written: encoded.rows_written,
            rows_deleted,
            outputs,
            partition_spec: self
                .partition_key()
                .map_or_default(crate::provider::partition_key::PartitionKey::spec),
            current_files: Some(MergedCurrentFiles {
                names: input.files.iter().map(|file| file.name.clone()).collect(),
                applied_deletes,
            }),
        }))
    }

    async fn capture_small_files(&self, merge: &HandedOutMerge) -> Result<Option<CapturedFiles>> {
        // A follow adopts a version's files and its deletes in this order.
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
        let [input] = merge.inputs.as_slice() else {
            return Ok(None);
        };
        if !self.pk_deletion_strategy.is_position_based()
            || merge.schema != crate::stats::schema_identity(&self.table_schema())
            || self.get_current_snapshot_id() != input.snapshot_id
            || !self.protected_snapshots.load().is_empty()
        {
            return Ok(None);
        }
        let names: Vec<&str> = input.files.iter().map(|file| file.name.as_str()).collect();
        let Some((files, _, Some(shapes))) = self
            .committed_rows_named(&input.snapshot_id, &names, &[])
            .await?
        else {
            return Ok(None);
        };
        let mut rows = 0_u64;
        for (file, shape) in input.files.iter().zip(shapes) {
            let Some((file_rows, size)) = shape else {
                return Ok(None);
            };
            if u64::try_from(size).ok() != Some(file.size) {
                return Ok(None);
            }
            rows = rows.saturating_add(file_rows);
        }
        let picked: HashSet<&str> = names.into_iter().collect();
        if !picked_position_deletes_keyed_at(&files.positions, &picked, &files.files) {
            return Ok(None);
        }
        let applied_deletes = picked_position_delete_lengths(&files.positions, &picked)
            .into_iter()
            .map(|(name, length)| (name.to_string(), length))
            .collect();
        Ok(Some(CapturedFiles {
            files,
            rows,
            applied_deletes,
        }))
    }

    /// Whether the dataset reads `merged`'s files in place of those it merged. A
    /// merge that wrote none leaves nothing to show it.
    pub(super) async fn committed_small_files(
        &self,
        merged: &MergedSnapshot,
        files: &MergedCurrentFiles,
    ) -> Result<bool> {
        let rows = self
            .snapshot_rows_by_name(&self.get_current_snapshot_id())
            .await?;
        Ok(!merged.outputs.is_empty()
            && merged
                .outputs
                .iter()
                .all(|file| rows.contains_key(&file.name))
            && !files.names.iter().any(|name| rows.contains_key(name)))
    }

    /// Commits a merge of `picked` that ran on `ran_on`. Callers hold the
    /// compaction lock shared.
    pub(super) async fn commit_merged_small_files(
        &self,
        merged: &MergedSnapshot,
        picked: &PickedFiles,
        ran_on: RanOn,
    ) -> Result<MergeCommitOutcome> {
        let refused = |reason: String| Ok(MergeCommitOutcome::Refused { reason });
        if !self.maintenance_still_admitted() || !self.table_writes.allows() {
            return Ok(MergeCommitOutcome::NotWriter);
        }
        if !self.merges_on_other_instances() {
            return refused("the dataset's merges now run on its writer".to_string());
        }
        let Some(files) = merged
            .current_files
            .as_ref()
            .filter(|files| files.names == picked.names)
            .filter(|_| merged.input_ids == [picked.snapshot_id.as_str()])
        else {
            return refused("it is not the merge that was handed out".to_string());
        };
        if self.get_current_snapshot_id() != picked.snapshot_id
            || crate::stats::schema_identity(&self.table_schema()) != picked.schema
        {
            return Ok(MergeCommitOutcome::Overtaken);
        }
        // Writers do not wait for the store's answers about the files.
        let _held = match self.hold_merged_snapshot(merged).await? {
            Ok(held) => held,
            Err(reason) => return refused(reason),
        };
        self.catalog
            .commit_pending_for(self.table_id())
            .await
            .map_err(|source| Error::Catalog { source })?;
        let live = self.snapshot_rows_by_name(&picked.snapshot_id).await?;
        let Some(inputs) = picked
            .names
            .iter()
            .map(|name| live.get(name))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(if self.committed_small_files(merged, files).await? {
                MergeCommitOutcome::AlreadyCommitted
            } else {
                MergeCommitOutcome::Overtaken
            });
        };
        // The log would refuse a record that adds a file it holds, and stop.
        if let Some(file) = merged
            .outputs
            .iter()
            .find(|file| live.contains_key(&file.name))
        {
            return refused(format!(
                "the dataset already reads its file '{}'",
                file.name
            ));
        }
        let shapes: Vec<Option<(u64, i64)>> = inputs.iter().map(|row| file_shape(row)).collect();
        let rows = shapes.iter().fold(0_u64, |rows, shape| {
            rows.saturating_add(shape.map_or(u64::MAX, |(rows, _)| rows))
        });
        let applied: HashMap<&str, u64> = files
            .applied_deletes
            .iter()
            .map(|(name, length)| (name.as_str(), *length))
            .collect();
        let deleted = applied
            .values()
            .fold(0_u64, |sum, length| sum.saturating_add(*length));
        let read = merged.rows_written.saturating_add(deleted);
        if rows != read || merged.rows_deleted != deleted {
            return refused(format!("it read {read} rows, and its files hold {rows}"));
        }
        drop(live);
        let candidate = CompactionCandidate {
            tier: picked.tier,
            paths: picked.names.iter().map(String::as_str).collect(),
            total_bytes: picked.bytes,
        };
        // `FileAggregateCache::merged_states` answers for the merged file only when it is
        // the one output and holds every row of the files it replaces.
        let sizes: Option<Vec<(&str, u64)>> = picked
            .names
            .iter()
            .zip(&shapes)
            .map(|(name, shape)| Some((name.as_str(), u64::try_from((*shape)?.1).ok()?)))
            .collect();
        let merged_states = match sizes {
            Some(sizes) if deleted == 0 && merged.outputs.len() == 1 => Some(
                self.context
                    .file_aggregate_cache()
                    .merged_states(&sizes, &self.create_compaction_session_context().task_ctx())
                    .await,
            ),
            _ => None,
        };
        let committed = self
            .commit_subset_rewrite_in_place(SubsetInPlace {
                pass_start: picked.picked_at,
                write_turnover: self.write_admission.turnover(),
                candidate: &candidate,
                picked_shapes: Some(&shapes),
                files: None,
                source_snapshot_id: &picked.snapshot_id,
                new_snapshot_id: &merged.id,
                picked_names: &candidate.paths.iter().copied().collect(),
                applied_lengths: &applied,
                rows_deleted_by_filters: 0,
                credits_seen: 0,
                merged_states,
                keep_outputs: ran_on == RanOn::Replica,
            })
            .await?;
        Ok(if committed {
            MergeCommitOutcome::Committed
        } else if self.table_writes.allows() {
            MergeCommitOutcome::Overtaken
        } else {
            MergeCommitOutcome::NotWriter
        })
    }
}
