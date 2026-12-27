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

//! The writer's commit of a swap of committed data files for files another
//! instance merged them into: one record on the current snapshot, the one a
//! compaction of a keyless table commits in place.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use snafu::ensure;

use super::{
    CayenneTableProvider, CommitOutcomeGuard, file_name_of, picked_position_delete_lengths,
};
use crate::catalog::{CatalogError, CommitReceipts, SnapshotManifest, with_deferred_commits};
use crate::metadata::SnapshotFile;
use crate::provider::staged_files::replaced_files::ReplacedFiles;
use crate::provider::{
    Error, ReplacedFilesConflictSnafu, ReplacedFilesRefusedSnafu, Result,
    StagedBatchNotPublisherSnafu, StagedCommit, StagedCommitStoppedSnafu,
};

impl CayenneTableProvider {
    /// Take `swap`'s inputs out of the current snapshot and put its outputs in
    /// their place, as one change. The rows the dataset holds do not change:
    /// the outputs are tagged with the inputs' sequence range, and the swap
    /// commits only while every input is a file of the current snapshot with
    /// no row deleted from it and the outputs hold as many rows as the inputs.
    ///
    /// Answers [`StagedCommit::Committed`] with 0 rows, as a swap adds none,
    /// and [`StagedCommit::AlreadyCommitted`], at position 0 as a swap has
    /// none, when the snapshot names every output and not every input: the
    /// swap was sent before and landed.
    ///
    /// # Errors
    ///
    /// - [`Error::ReplacedFilesRefused`] when the declaration does not hold: an
    ///   output is missing or of another size, the outputs' rows are not as
    ///   many as the inputs', or the dataset takes no swap.
    /// - [`Error::ReplacedFilesConflict`] when the dataset changed under the
    ///   swap: an input is gone or has deleted rows. The dataset's files are
    ///   merged again as they are.
    /// - [`Error::StagedBatchNotPublisher`] when this instance does not write
    ///   the dataset.
    ///
    /// No answer deletes a file: outputs no commit named are left to the
    /// orphan sweep.
    pub async fn commit_replaced_files(&self, swap: ReplacedFiles) -> Result<StagedCommit> {
        // Before anything is read or checked, as for a staged batch: a table
        // that does not write the dataset commits nothing, and the sender
        // looks for the one that does. It is asked again once the swap holds
        // the write lock; a table that stops writing it after that is
        // refused by the log.
        ensure!(
            self.writes_dataset(),
            StagedBatchNotPublisherSnafu {
                table: self.table_name(),
            }
        );
        ensure!(
            self.full_text_write.is_none() && self.lookup_index.is_none(),
            ReplacedFilesRefusedSnafu {
                table: self.table_name(),
                reason: "the dataset keeps an index of its rows, which only its own compaction \
                         writes for merged files",
            }
        );
        self.check_replaced_names(&swap)?;
        // Held until the swap is answered, as a staged batch's is: a table
        // opened over this one's pins waits for it.
        let admitted = self.admit_write()?;
        // The commit runs to its end in a task of its own, even when the
        // caller stops waiting: a commit whose outcome is unknown must still
        // read it back.
        let table = self.clone_for_write();
        let answer = tokio::spawn(async move {
            let inputs = swap.inputs.len();
            let outputs = swap.outputs.len();
            let answer = admitted.within(table.commit_swap_alone(&swap)).await;
            match &answer {
                Ok(committed) => tracing::debug!(
                    target: "cayenne::compaction",
                    table = table.table_name(),
                    inputs,
                    outputs,
                    ?committed,
                    "Answered a swap of committed files"
                ),
                Err(error) => tracing::debug!(
                    target: "cayenne::compaction",
                    table = table.table_name(),
                    inputs,
                    outputs,
                    %error,
                    "Refused a swap of committed files"
                ),
            }
            answer
        });
        answer.await.map_err(|_| {
            StagedCommitStoppedSnafu {
                table: self.table_name(),
            }
            .build()
        })?
    }

    /// Refuse a swap that is no merge (it replaces fewer than two files, or
    /// puts none in their place) or that names a file twice or on both sides.
    /// Names are compared as the record's own checks compare them, by the last
    /// segment of a path: a record those checks refuse for such a name stops
    /// the dataset's log, so none is sent.
    fn check_replaced_names(&self, swap: &ReplacedFiles) -> Result<()> {
        let table = self.table_name();
        let refused = |reason: String| ReplacedFilesRefusedSnafu { table, reason }.build();
        if swap.inputs.len() < 2 || swap.outputs.is_empty() {
            return Err(refused(format!(
                "it replaces {} file(s) with {}, and a merge replaces two or more files with at \
                 least one",
                swap.inputs.len(),
                swap.outputs.len()
            )));
        }
        let mut inputs = HashSet::with_capacity(swap.inputs.len());
        for (name, _) in &swap.inputs {
            if !inputs.insert(file_name_of(name)) {
                return Err(refused(format!("it replaces file '{name}' twice")));
            }
        }
        let mut outputs = HashSet::with_capacity(swap.outputs.len());
        for file in &swap.outputs {
            let name = file_name_of(&file.name);
            if inputs.contains(name) {
                return Err(refused(format!(
                    "its file '{}' is both replaced and a replacement",
                    file.name
                )));
            }
            if !outputs.insert(name) {
                return Err(refused(format!("it declares file '{}' twice", file.name)));
            }
        }
        Ok(())
    }

    async fn commit_swap_alone(&self, swap: &ReplacedFiles) -> Result<StagedCommit> {
        let table = self.table_name();
        let conflict = |reason: &str| ReplacedFilesConflictSnafu { table, reason }.build();
        let refused = |reason: String| ReplacedFilesRefusedSnafu { table, reason }.build();

        // Alone on the compaction lock, as each compaction is: a rewrite of the
        // whole snapshot, a rebuild of its manifests and the barrier of a
        // hand-over exclude a change of the snapshot's files only through it.
        let waited = Instant::now();
        let alone = self.compaction_lock_exclusive().await;
        tracing::debug!(
            target: "cayenne::compaction",
            table,
            waited_ms = u64::try_from(waited.elapsed().as_millis()).unwrap_or(u64::MAX),
            "A swap of committed files waited for the dataset's compaction lock"
        );
        // Held only now: the same swap sent again while this one waits or
        // commits waits here in its turn, finds the key free and is answered
        // by what the snapshot names then.
        let held = self.hold_replaced_outputs(swap).await?;
        // Writers held from the checks through the record, in the order they
        // take the locks: none commits a delete on an input, or replaces the
        // snapshot, between a check below and the record.
        let write = self.write_lock_arc().lock_owned().await;
        // The waits can outlast this table's turn at writing the dataset.
        ensure!(
            self.writes_dataset(),
            StagedBatchNotPublisherSnafu { table }
        );
        // It takes the visibility lock itself, so it runs before this does.
        self.ensure_no_incomplete_write().await?;
        let visibility = self.visibility_lock_arc().lock_owned().await;

        let current = self.get_current_snapshot_id();
        let named = self.snapshot_rows_by_name(&current).await?;
        let inputs: Option<Vec<&SnapshotFile>> = swap
            .inputs
            .iter()
            .map(|(name, size)| {
                named
                    .get(name)
                    .filter(|row| u64::try_from(row.file_size_bytes).ok() == Some(*size))
            })
            .collect();
        let Some(inputs) = inputs else {
            // An output is named only by a commit of this swap, which took the
            // inputs out: sent again, it finds them gone and its outputs live.
            let still_named = swap.inputs.iter().any(|(name, _)| named.contains_key(name));
            if !still_named
                && swap
                    .outputs
                    .iter()
                    .all(|file| named.contains_key(&file.name))
            {
                return Ok(StagedCommit::AlreadyCommitted { position: 0 });
            }
            return Err(conflict(
                "a file it replaces is no longer a file of the dataset",
            ));
        };
        // Answered only now: a swap that landed is answered as landed however
        // long ago its outputs were written.
        if let Some(reason) = held.swept.clone() {
            return Err(refused(reason));
        }
        // The manifest's own count of the inputs' rows against the outputs'
        // recorded count: a swap in which they differ would add or drop rows,
        // and one whose inputs carry no count cannot be checked.
        let Some(recorded) = inputs.iter().try_fold(0_i64, |total, row| {
            (row.row_count > 0).then(|| total.saturating_add(row.row_count))
        }) else {
            return Err(refused(
                "the dataset records no row count for a file it replaces".to_string(),
            ));
        };
        if u64::try_from(recorded).ok() != Some(held.rows) {
            return Err(refused(format!(
                "the files it replaces hold {recorded} row(s), and its files hold {}",
                held.rows
            )));
        }
        // A reader of a protected snapshot reads its files by name, so none of
        // them is replaced while one exists.
        if !self.protected_snapshots.load().is_empty() {
            return Err(conflict("the dataset has a protected snapshot"));
        }
        // The merged files were read without the deletes of their inputs, so a
        // delete on one would return its rows. Writers are held, so no delete
        // lands after this read; one only the catalog holds fails the record's
        // own guard.
        let input_names: HashSet<&str> = swap
            .inputs
            .iter()
            .map(|(name, _)| file_name_of(name))
            .collect();
        let positions = self.pk_deletion_strategy.position_cache().load_full();
        if !picked_position_delete_lengths(&positions, &input_names).is_empty() {
            return Err(conflict("rows were deleted from a file it replaces"));
        }
        // A change of the table that waits in the catalog's buffer is
        // committed first: it would leave the committed files unsettled.
        self.catalog
            .commit_pending_for(&self.table_metadata.table_id)
            .await
            .map_err(|source| Error::Catalog { source })?;
        // The record adds its outputs as new files: one the catalog already
        // names or has retired, or a table a prepared transaction reserves,
        // fails a check of the record that stops the dataset's log. Writers
        // are held, so what is read here is what the record meets.
        let Some(committed_keys) = self.committed_data_file_keys().await? else {
            return Err(conflict("the dataset's committed files are not settled"));
        };
        if let Some(file) = swap
            .outputs
            .iter()
            .find(|file| committed_keys.contains(&self.data_file_key(&current, &file.name)))
        {
            return Err(refused(format!(
                "its file '{}' is already a file of the dataset",
                file.name
            )));
        }

        // The outputs cover the inputs' sequence range, so every reader that
        // orders or filters rows by sequence treats their rows as it did.
        let (min_sequence, max_sequence) =
            inputs.iter().fold((i64::MAX, i64::MIN), |(min, max), row| {
                (min.min(row.min_sequence), max.max(row.max_sequence))
            });
        let files: Vec<(String, u64)> = swap
            .outputs
            .iter()
            .map(|file| (file.name.clone(), file.size))
            .collect();
        let mut outputs = self
            .snapshot_file_rows(&current, &files, Some(max_sequence))
            .await?;
        for row in &mut outputs {
            row.min_sequence = min_sequence;
        }
        let replaced: Vec<String> = swap.inputs.iter().map(|(name, _)| name.clone()).collect();

        // The outputs are in no order the dataset's sorted runs know.
        self.current_sorted_snapshot.store(Arc::new(None));
        let outcome = CommitOutcomeGuard::arm(self);
        let table_id = &self.table_metadata.table_id;
        let committed = CommitReceipts::separate()
            .within(with_deferred_commits(async {
                self.catalog
                    .commit_replace_files(
                        table_id,
                        &current,
                        &replaced,
                        &[],
                        SnapshotManifest {
                            files: &outputs,
                            full_text_runs: &[],
                            lookup_runs: &[],
                        },
                    )
                    .await?;
                self.catalog.commit_pending_for(table_id).await
            }))
            .await;
        if let Err(error) = committed {
            let landed = match &error {
                CatalogError::ChangeOvertaken { .. } => false,
                _ => match self
                    .replace_in_place_landed(&current, &replaced, &outputs, &error)
                    .await
                {
                    Ok(landed) => landed,
                    Err(unresolved) => {
                        outcome.disarm();
                        return Err(unresolved);
                    }
                },
            };
            if !landed {
                outcome.disarm();
                return Err(match error {
                    CatalogError::ChangeOvertaken { .. } => {
                        conflict("another change took a file it replaces")
                    }
                    source => Error::Catalog { source },
                });
            }
        }
        {
            let _fence = self.listing_fence.write().await;
            // Before the compaction lock is given up: the swap sent again
            // finds the key free.
            drop(held);
            self.invalidate_scan_views_before_file_removal();
            // A removal evicts the cached listing rather than adding to it.
            drop(self.last_moved_snapshot_files.lock().take());
            self.publish_current_snapshot_files_changed_under_held_fence();
            outcome.disarm();
        }
        drop(visibility);
        drop(write);
        drop(alone);
        self.schedule_old_snapshot_cleanup();
        Ok(StagedCommit::Committed { rows: 0 })
    }
}
