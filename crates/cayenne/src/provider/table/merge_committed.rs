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

//! A merge of committed data files by an instance that does not write the
//! dataset: it writes their rows as whole files at final keys with the plan
//! of the writer's own compaction, and declares the swap for the writer to
//! commit.

use super::CayenneTableProvider;
use crate::provider::delta_encoding::WritePolicy;
use crate::provider::partition_key::PartitionKey;
use crate::provider::sorted_runs::{MAX_REWRITE_SORTED_RUNS, SortedScanOrdering};
use crate::provider::staged_files::replaced_files::ReplacedFiles;
use crate::provider::uncommitted_files::FinalKeyWriteGuard;
use crate::provider::{Error, Result, StagedAppendUnsupportedSnafu, StagedBatch, StagedFile};

/// Files this instance merged, with the swap that declares them. The
/// instance's cleanup of files no commit names leaves them alone until this is
/// dropped; dropping it deletes nothing.
pub struct MergedFiles {
    swap: ReplacedFiles,
    _held: FinalKeyWriteGuard,
}

impl MergedFiles {
    /// The swap to send to the dataset's writer.
    #[must_use]
    pub fn swap(&self) -> &ReplacedFiles {
        &self.swap
    }
}

/// How many files of the target size an instance remembers committed files
/// for. It forgets the oldest beyond that, and the writer's compaction takes
/// them.
const REMEMBERED_TARGETS: u64 = 4;

/// The committed data files an instance staged and has not merged, oldest
/// first. Kept in memory only: an instance that restarts merges none of the
/// files it staged before, and the writer's compaction takes them.
#[derive(Debug, Default)]
pub(super) struct OwnCommittedFiles {
    files: parking_lot::Mutex<std::collections::VecDeque<(String, u64)>>,
}

impl OwnCommittedFiles {
    /// Remember `files`, each a name with its size, except a file that
    /// already holds `target` bytes; then forget the oldest while the rest
    /// hold more than [`REMEMBERED_TARGETS`] times `target`.
    pub(super) fn remember(&self, files: impl IntoIterator<Item = (String, u64)>, target: u64) {
        let mut remembered = self.files.lock();
        remembered.extend(files.into_iter().filter(|(_, size)| *size < target));
        let most = target.saturating_mul(REMEMBERED_TARGETS);
        let mut bytes: u64 = remembered.iter().map(|(_, size)| *size).sum();
        while bytes > most
            && let Some((_, size)) = remembered.pop_front()
        {
            bytes -= size;
        }
    }

    /// Take the oldest files that together hold `target` bytes, or none
    /// while all of them hold less. A file taken is not remembered again,
    /// whatever its merge comes to.
    pub(super) fn take(&self, target: u64) -> Option<Vec<(String, u64)>> {
        if target == 0 {
            return None;
        }
        let mut remembered = self.files.lock();
        let mut bytes = 0_u64;
        let last = remembered.iter().position(|(_, size)| {
            bytes = bytes.saturating_add(*size);
            bytes >= target
        })?;
        Some(remembered.drain(..=last).collect())
    }
}

impl CayenneTableProvider {
    /// Remember the files of the staged batch `batch`, which the dataset's
    /// writer answered that it committed, for
    /// [`Self::merge_remembered_files`].
    ///
    /// # Errors
    ///
    /// Returns an error when `batch` is not an encoded staged batch.
    pub fn remember_committed_staged_batch(&self, batch: &[u8]) -> Result<()> {
        let batch = StagedBatch::decode(batch)?;
        self.own_committed_files.remember(
            batch.files.into_iter().map(|file| (file.name, file.size)),
            self.merge_target_bytes(),
        );
        Ok(())
    }

    /// Merge the oldest remembered files once they hold one file of the
    /// target size ([`Self::merge_committed_files`]), and return the swap
    /// that declares the merge. The files are forgotten as their merge
    /// starts, so a merge that fails, or whose swap the writer does not
    /// commit, is not tried again: the writer's compaction takes its files,
    /// and the next call merges the files after them.
    ///
    /// Returns `None` while the remembered files hold less, on the dataset's
    /// writer and for a dataset that keeps an index of its rows, and when
    /// [`Self::merge_committed_files`] does.
    ///
    /// # Errors
    ///
    /// Returns the error of [`Self::merge_committed_files`].
    pub async fn merge_remembered_files(&self) -> Result<Option<MergedFiles>> {
        self.merge_remembered_files_holding(self.merge_target_bytes())
            .await
    }

    /// [`Self::merge_remembered_files`] for files that hold `target` bytes.
    pub(super) async fn merge_remembered_files_holding(
        &self,
        target: u64,
    ) -> Result<Option<MergedFiles>> {
        if !self.merges_committed_files() {
            return Ok(None);
        }
        let Some(files) = self.own_committed_files.take(target) else {
            return Ok(None);
        };
        self.merge_committed_files(&files).await
    }

    /// Whether this instance merges the files it staged: it does not write
    /// the dataset, whose writer compacts them itself, and the dataset keeps
    /// no index of its rows, which only the writer's compaction writes.
    fn merges_committed_files(&self) -> bool {
        !self.writes_dataset() && self.full_text_write.is_none() && self.lookup_index.is_none()
    }

    fn merge_target_bytes(&self) -> u64 {
        u64::try_from(self.target_file_size_bytes()).unwrap_or(u64::MAX)
    }

    /// Merge the committed data files `inputs`, each a name with its size,
    /// into files of the target size at final keys, and return the swap that
    /// declares them. A dataset with a sort order gets its rows in that
    /// order; any other keeps each file's rows together, in the file's order.
    ///
    /// Returns `None` when the writer would take no swap of these files: the
    /// dataset's snapshot does not name every one of them, or their merge
    /// wrote another number of rows than the dataset records for them, as it
    /// does once a row of one is deleted. The files of such a merge are
    /// deleted.
    ///
    /// # Errors
    ///
    /// Returns an error when the dataset writes no file at its final key, or
    /// when the read or the write fails; the files written until then are
    /// deleted.
    pub async fn merge_committed_files(
        &self,
        inputs: &[(String, u64)],
    ) -> Result<Option<MergedFiles>> {
        self.follow_committed_revision().await?;
        let snapshot = self.get_current_snapshot_id();
        let names: Vec<&str> = inputs.iter().map(|(name, _)| name.as_str()).collect();
        let Some((picked, _, Some(shapes))) =
            self.committed_rows_named(&snapshot, &names, &[]).await?
        else {
            return Ok(None);
        };
        // The rows the dataset records for the files, which their merge must
        // account for; one without a count cannot be checked.
        let Some(recorded) = shapes.iter().try_fold(0_u64, |total, shape| {
            shape.map(|(rows, _)| total.saturating_add(rows))
        }) else {
            return Ok(None);
        };

        let write_key = Self::new_staging_snapshot_id();
        let Some(target) = self.staged_batch_write_target() else {
            return StagedAppendUnsupportedSnafu {
                table: self.table_name(),
                reason: "it does not write its appends at their final keys",
            }
            .fail();
        };
        let held = self.begin_staged_batch_write(&write_key, target);

        let state = self.create_compaction_session_context().state();
        let order = self.subset_rewrite_order();
        let sorted = self.rewrite_writes_sorted_runs(&order);
        let scan_ordering = match sorted
            .then(|| self.sorted_file_order(&self.table_schema()))
            .flatten()
        {
            Some(order) => SortedScanOrdering::Runs {
                order,
                max_partitions: MAX_REWRITE_SORTED_RUNS,
            },
            None => SortedScanOrdering::None,
        };
        let policy = if sorted {
            WritePolicy::MAINTENANCE_SERIAL.with_sorted_input()
        } else {
            WritePolicy::MAINTENANCE_SERIAL
        };
        let written = async {
            let (plans, _, _) = self
                .plan_subset_merge_groups(
                    &state,
                    &snapshot,
                    &scan_ordering,
                    &order,
                    std::slice::from_ref(&picked),
                )
                .await?;
            let mut rows = 0_u64;
            for plan in plans {
                let stream = datafusion_physical_plan::execute_stream(plan, state.task_ctx())
                    .map_err(|source| Error::DataFusion { source })?;
                let (written, _, _) = self
                    .write_to_snapshot(
                        stream,
                        self.target_file_size_bytes(),
                        &write_key,
                        1,
                        None,
                        policy,
                    )
                    .await?;
                rows = rows.saturating_add(written);
            }
            Ok(rows)
        }
        .await;
        match written {
            Ok(rows) if rows == recorded => {}
            Ok(_) => {
                self.delete_merged_files(&write_key).await;
                return Ok(None);
            }
            Err(error) => {
                self.delete_merged_files(&write_key).await;
                return Err(error);
            }
        }

        let outputs = self
            .uncommitted_files()
            .files(&write_key)
            .into_iter()
            .map(|(name, size)| {
                let record = self
                    .uncommitted_files()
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
        Ok(Some(MergedFiles {
            swap: ReplacedFiles {
                write_key,
                inputs: inputs.to_vec(),
                outputs,
                partition_spec: self.partition_key().map_or_default(PartitionKey::spec),
            },
            _held: held,
        }))
    }

    async fn delete_merged_files(&self, write_key: &str) {
        if let Err(error) = self.clear_staging_snapshot_dir(write_key).await {
            tracing::debug!(
                table = self.table_name(),
                %error,
                "Failed to delete the files of a merge that is not declared; the orphan sweep reclaims them"
            );
        }
    }
}
