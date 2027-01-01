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

//! Overwrite-mode two-phase commit lifecycle for `CayenneTableProvider`.
//!
//! For issue #10125 (synchronize Cayenne partition commits across partitions),
//! the per-partition write path needs to be decomposable so that a coordinator
//! can stage every participating partition independently and then commit them
//! all atomically by batching their catalog mutations into one
//! `MetastoreTransaction`.
//!
//! [`PreparedOverwrite`] is the overwrite-side counterpart to
//! [`super::staging_wal::PreparedStagedAppend`]:
//!
//! - [`CayenneTableProvider::begin_overwrite`] writes the new snapshot's data
//!   to disk in a fresh snapshot directory and returns a `PreparedOverwrite`
//!   handle. The catalog is untouched.
//! - [`PreparedOverwrite::apply_in_txn`] flips the catalog
//!   `current_snapshot_id` pointer (and clears delete files, insert records,
//!   snapshot sequences) inside the caller's [`MetastoreTransaction`].
//! - [`PreparedOverwrite::finish`] updates the table's in-memory state to
//!   match the new catalog state and triggers old-snapshot GC.
//! - [`PreparedOverwrite::rollback`] discards the staged snapshot directory.
//!
//! The legacy one-shot overwrite (`CayenneDataSink::write_all_overwrite`) is
//! reimplemented in terms of this lifecycle by opening its own
//! single-partition transaction.
//!
//! # Inlined overwrites
//!
//! A refresh small enough to clear the inline-admission caps skips the Vortex
//! encode entirely and rides in the metastore instead (the same
//! `cayenne_inlined_data` tier the CDC write path uses). This is the common
//! shape for a full refresh of a small dimension table: without it every refresh
//! writes `write_concurrency` tiny Vortex files that no compaction pass will
//! ever merge, because a whole-table replace leaves nothing to consolidate.
//!
//! The inline rows are inserted by the SAME transaction that clears the old
//! inline corpus and flips the snapshot pointer, so the replace is atomic; see
//! [`CayenneCatalog::commit_overwrite_in_txn`]. Everything else in the lifecycle
//! is unchanged — including the (empty) snapshot directory, which is still
//! created so the listing table and old-snapshot GC behave exactly as they do
//! for a zero-row overwrite.
//!
//! Visibility across the commit is the subtle part, because the catalog
//! transaction and the in-memory publish are two atomic units with a scan-sized
//! gap between them:
//! [`CayenneTableProvider::prepublish_inlined_overwrite`] admits the replacement
//! rows BEFORE the transaction runs, and
//! [`CayenneTableProvider::warm_inlined_cache_for_overwrite`] holds the
//! pre-overwrite corpus in memory when the refresh is NOT inlined. Both are
//! documented at length on those methods; between them, a scan in the gap sees
//! either the complete pre-overwrite table or the complete post-overwrite one.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use datafusion::execution::SendableRecordBatchStream;
use futures::{StreamExt, TryStreamExt};
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit};

use super::Result;
use super::column_stats::ColumnStatsAccumulator;
use super::delta_encoding::{ShardRouting, WriteClass, WritePolicy};
use super::mutation_writer::InlineBatchBuffer;
use super::overwrite_postpass::CopyOrder;
use super::table::{
    CayenneTableProvider, EncodeFanOut, InlinedOverwritePublish, OverwriteRangePlan,
    OverwriteRouting, RangePartitioning, serialize_batches_to_ipc,
};
use crate::CayenneCatalog;
use crate::catalog::CatalogResult;
use crate::metadata::{DeleteFile, InlinedData, SnapshotFile, TableStatistics};
use crate::metastore::MetastoreTransaction;

/// A prepared overwrite: data has been written to a new snapshot directory
/// but the catalog still points at the old snapshot.
///
/// See the module-level documentation for the full lifecycle. The handle owns
/// the table's write guard, so concurrent writers on the same table block
/// until this handle is either committed via
/// [`Self::apply_in_txn`] + [`Self::finish`] or dropped/rolled back.
pub struct PreparedOverwrite {
    table: CayenneTableProvider,
    write_guard: Option<OwnedMutexGuard<()>>,
    /// The table's `mem_checkpoint_lock`, held from `begin_overwrite` until the
    /// overwrite is finished or rolled back; see `begin_overwrite`.
    checkpoint_guard: Option<OwnedMutexGuard<()>>,
    new_snapshot_id: String,
    row_count: u64,
    write_stats_acc: Arc<ColumnStatsAccumulator>,
    /// `Some` when the overwrite's rows live in the metastore rather than in
    /// Vortex files under `new_snapshot_id` (whose directory is then empty): the
    /// row to insert, atomically with the snapshot flip that clears its
    /// predecessors.
    inlined: Option<InlinedData>,
    /// The context's inline-admission slot, held from the moment the payload is
    /// buffered until it is committed and published — the whole span over which
    /// the buffered batches and the serialized blob are resident.
    _inline_admission: Option<OwnedSemaphorePermit>,
    /// Position deletion vectors hiding the copies of keys the incoming data
    /// repeated across record batches, on a table that deletes by position; see
    /// [`super::overwrite_postpass`].
    delete_files: Vec<DeleteFile>,
    /// The file-local positions `delete_files` hide, per data file.
    position_deletions: HashMap<String, Vec<u32>>,
    /// The new snapshot's manifest, for the commit to record; `None` when it is
    /// recorded already, or there is none.
    manifest: Option<Vec<SnapshotFile>>,
    full_text_runs: Vec<crate::metadata::IndexRunRecord>,
    /// The statistics record [`Self::apply_owned_txn`] committed with the flip
    /// (`Some(None)`: the commit left the table with no record), for
    /// [`Self::finish`] to publish. Unset when the caller committed through
    /// [`Self::apply_in_txn`], which records no statistics.
    committed_statistics: OnceLock<Option<TableStatistics>>,
    /// What the write prepared outside the table (a full-text index), for the
    /// flip in [`Self::finish`] to publish with the new snapshot. Dropped with the
    /// overwrite, which abandons it, when the overwrite does not commit.
    prepared_publication: Option<data_publication_api::PreparedSet>,
    /// The overwrite's admission as a write of its table, held until it is
    /// published or rolled back (see [`super::hand_over`]).
    _permit: super::hand_over::WritePermit,
    _uncommitted_files: PreparedSnapshotFiles,
    /// How far [`Self::apply_owned_txn`] got, held for the whole of each call
    /// so two calls on one handle never overlap.
    publication: tokio::sync::Mutex<Publication>,
}

/// What a prepared overwrite's own publication has done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Publication {
    /// No commit has been tried, so nothing can name the overwrite's files.
    Unattempted,
    /// Publication started, so a commit may have been tried and accepted: its
    /// files stay, and the handle publishes no more. Once the commit returns, the files are no
    /// longer held as in flight, so a retry could name files the orphan sweep
    /// removed after a refused commit.
    Attempted,
    /// A lookup-index upload failed before any commit and the overwrite's
    /// files were removed: the handle can no longer publish.
    Abandoned,
}

/// Releasing a prepared handle makes any unpublished files available to the
/// ordinary orphan sweep. Committed and uncertain publications keep the
/// existing catalog protections; this guard deletes no objects.
struct PreparedSnapshotFiles {
    _snapshot: super::uncommitted_files::SnapshotFilesGuard,
    storage: Option<Arc<crate::dataset_storage::DatasetStorage>>,
    deletion_paths: Vec<std::path::PathBuf>,
}

impl Drop for PreparedSnapshotFiles {
    fn drop(&mut self) {
        super::delete::vector_io::release_deletion_files(
            self.storage.as_deref(),
            self.deletion_paths.iter().map(std::path::PathBuf::as_path),
        );
    }
}

impl std::fmt::Debug for PreparedOverwrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedOverwrite")
            .field("table", &self.table.table_name())
            .field("new_snapshot_id", &self.new_snapshot_id)
            .field("row_count", &self.row_count)
            .field("has_write_guard", &self.write_guard.is_some())
            .field("inlined", &self.inlined.is_some())
            .field("position_deleted_files", &self.position_deletions.len())
            .finish_non_exhaustive()
    }
}

impl PreparedOverwrite {
    /// Number of rows that have been written into the new snapshot.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// The new snapshot id that [`Self::apply_in_txn`] will publish.
    #[must_use]
    pub fn new_snapshot_id(&self) -> &str {
        &self.new_snapshot_id
    }

    /// The table id whose catalog pointer this overwrite will flip.
    #[must_use]
    pub fn table_id(&self) -> &str {
        self.table.table_id()
    }

    /// Apply the catalog mutation for this overwrite inside the caller's
    /// transaction.
    ///
    /// Executes the SQL batch from
    /// [`crate::CayenneCatalog::commit_overwrite_in_txn`] — the per-snapshot
    /// delete/insert/sequence tables are cleared, the inlined memtable and
    /// table statistics are dropped (everything keyed on the old snapshot),
    /// and the snapshot pointer is advanced — all against the caller's `txn`
    /// instead of opening a new transaction.
    ///
    /// The atomic inlined-data clear is what differentiates this from
    /// `commit_compaction_in_txn`: scans UNION the listing table with
    /// inlined data, so if the pointer flip committed but a subsequent
    /// (non-transactional) clear failed mid-flight, stale inlined rows
    /// would re-appear in scans of the new snapshot. Bundling them into
    /// the same transaction closes that consistency window.
    ///
    /// The caller owns the transaction lifecycle: this method does not
    /// commit, roll back, or retry. Cross-partition coordinators batch every
    /// participating partition's `apply_in_txn` inside one shared transaction
    /// so the pointer flips happen atomically.
    ///
    /// Single-partition callers can use [`Self::apply_owned_txn`] instead,
    /// which goes through the trait-based [`crate::MetadataCatalog::commit_overwrite`]
    /// (own transaction, retry-on-conflict, no concrete-catalog dependency).
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL batch fails against the borrowed
    /// transaction. UUID validation errors are surfaced as
    /// `CatalogError::InvalidOperationNoSource`.
    pub async fn apply_in_txn(
        &self,
        catalog: &CayenneCatalog,
        txn: &mut dyn MetastoreTransaction,
    ) -> CatalogResult<()> {
        if let Some(manifest) = &self.manifest {
            catalog
                .replace_snapshot_files_in_txn(
                    txn,
                    self.table_id(),
                    &self.new_snapshot_id,
                    manifest,
                )
                .await?;
        }
        catalog
            .commit_overwrite_in_txn(
                txn,
                self.table_id(),
                &self.new_snapshot_id,
                self.inlined.as_ref(),
                &self.delete_files,
            )
            .await
    }

    /// Publishes `prepared` inside this overwrite's flip, so a reader that sees
    /// the new snapshot also sees the state the write filled outside the table.
    /// Call it once the input is written and before the overwrite commits.
    pub(crate) fn publish_with(&mut self, prepared: data_publication_api::PreparedSet) {
        self.prepared_publication = Some(prepared);
    }

    /// Apply the catalog mutation by opening a dedicated single-partition
    /// transaction.
    ///
    /// Convenience for callers that don't need to batch with other partitions
    /// (e.g. [`super::sink::CayenneDataSink::write_all`] in overwrite mode).
    /// Delegates to [`crate::MetadataCatalog::commit_overwrite`] which opens
    /// its own transaction with retry-on-conflict and atomically clears the
    /// inlined data, inlined deletes, and table statistics along with the
    /// snapshot pointer flip, and records the overwrite's statistics.
    ///
    /// The statistics persistence lock is held from before the commit until the
    /// replaced rows' statistics are dropped: a statistics update for those rows
    /// either commits before this commit, which replaces its record, or runs
    /// after it and finds them dropped.
    ///
    /// A handle publishes once: a call made after an earlier one started its
    /// commit, whatever that commit's outcome, is refused, and the caller runs
    /// the overwrite again.
    ///
    /// # Errors
    ///
    /// Returns any error surfaced by the catalog's `commit_overwrite`, and an
    /// error when this handle already started publishing or was abandoned.
    pub async fn apply_owned_txn(&self) -> CatalogResult<()> {
        let mut publication = self.publication.lock().await;
        // Upload index objects only for a write entering publication. A prepared
        // overwrite can be discarded without leaving unregistered run objects.
        match *publication {
            Publication::Unattempted => {}
            Publication::Attempted => {
                return Err(crate::catalog::CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "The overwrite of table {} already started publishing, so it cannot publish again (its outcome may be unknown); run the overwrite again",
                        self.table.table_name()
                    ),
                });
            }
            Publication::Abandoned => {
                return Err(crate::catalog::CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "The overwrite of table {} was abandoned after its lookup index could not be uploaded; run the overwrite again",
                        self.table.table_name()
                    ),
                });
            }
        }
        let lookup_runs = if self.manifest.is_some() {
            match self
                .table
                .stage_lookup_runs(
                    &self.new_snapshot_id,
                    &self.table.uncommitted_files().files(&self.new_snapshot_id),
                )
                .await
            {
                Ok(runs) => runs,
                Err(source) => {
                    // Before any commit nothing names these files, so remove
                    // them now, as a failed prepare would, rather than leave a
                    // whole snapshot to the orphan sweep. The handle holds the
                    // table's write guard, so no other commit can name them.
                    *publication = Publication::Abandoned;
                    self.table
                        .remove_unpublished_snapshot_dir(&self.new_snapshot_id)
                        .await;
                    remove_deletion_vectors(
                        &self.delete_files,
                        self.table.dataset_storage().map(AsRef::as_ref),
                    )
                    .await;
                    return Err(crate::catalog::CatalogError::InvalidOperation {
                        message: "Could not prepare the overwrite's lookup index".to_string(),
                        source: Box::new(source),
                    });
                }
            }
        } else {
            Vec::new()
        };
        *publication = Publication::Attempted;
        let _stats_persistence_guard = self.table.lock_table_statistics_persistence().await;
        let table_statistics = self
            .table
            .overwrite_table_stats_locked(&self.write_stats_acc, self.live_rows())
            .await;
        let committed = self
            .table
            .catalog()
            .commit_overwrite(
                self.table_id(),
                &self.new_snapshot_id,
                self.inlined.as_ref(),
                &self.delete_files,
                self.manifest
                    .as_deref()
                    .map(|files| crate::catalog::SnapshotManifest {
                        files,
                        full_text_runs: &self.full_text_runs,
                        lookup_runs: &lookup_runs,
                    }),
                table_statistics.as_ref(),
            )
            .await;
        // A failed publication can still have replaced the snapshot. Read its
        // durable outcome before discarding the prepared view; if it remains
        // unreadable, the old view must refuse work until the dataset reloads.
        let committed = match committed {
            Err(error) if self.table.data_in_object_native_location() => {
                match super::append_commit::once_readable(|| {
                    self.table.catalog().get_table(self.table.table_name())
                })
                .await
                {
                    Ok(metadata) if metadata.current_snapshot_id == self.new_snapshot_id => Ok(()),
                    Ok(_) => Err(error),
                    Err(_) => {
                        self.table.mark_publication_outcome_unknown();
                        Err(error)
                    }
                }
            }
            outcome => outcome,
        };
        if committed.is_ok() {
            self.table.drop_replaced_table_stats_locked();
            let _ = self.committed_statistics.set(table_statistics);
        }
        if self.manifest.is_some() {
            // Once the commit returns, the files are no longer a write in flight
            // on either outcome: the orphan sweep reclaims them only if no commit
            // names them, so a commit accepted despite an error keeps them. A
            // failed commit is never retried with this snapshot, and deleting its
            // files here could remove the files of a commit that was accepted.
            self.table.uncommitted_files().forget(&self.new_snapshot_id);
        }
        committed
    }

    /// Publish the new snapshot in memory after the caller's transaction has
    /// committed.
    ///
    /// The catalog-side clears (inlined data, inlined deletes, table stats,
    /// delete files, insert records, snapshot sequences) happen ATOMICALLY
    /// with the snapshot pointer flip inside `apply_in_txn` / `apply_owned_txn`
    /// — see [`crate::CayenneCatalog::commit_overwrite_in_txn`]. This method
    /// only has to sync the in-memory state to match what the catalog now
    /// reflects:
    ///
    /// - Update the in-memory `current_snapshot_id`.
    /// - Clear all deletion caches (the new snapshot has no pending deletions).
    /// - Atomically swap the in-memory `ListingTable` to the new snapshot
    ///   (under [`CayenneTableProvider::listing_fence`] write — §6.4).
    /// - Invalidate the in-memory optimizer cache (the catalog stats row was
    ///   already dropped by `commit_overwrite_in_txn`).
    /// - Serve the statistics `apply_owned_txn` committed, or persist them
    ///   after an `apply_in_txn` commit, which records none.
    /// - Trigger background cleanup of old snapshot directories.
    ///
    /// If `finish` itself fails or the process crashes between
    /// `apply_*_txn` and `finish`, the next `CayenneTableProviderBuilder::open`
    /// will reconstruct the same in-memory state from the catalog (which
    /// already reflects the new snapshot), so durability is preserved.
    ///
    /// The steps start when `finish` is called and run on their own task, so
    /// they complete even if the caller stops waiting. The catalog already points
    /// at the new snapshot: a caller cancelled part-way through would leave the
    /// in-memory tier's replaced rows readable over it, where the next
    /// checkpoint makes them durable, and a retention pass the new rows are owed
    /// unscheduled.
    ///
    /// # Errors
    ///
    /// Returns an error if swapping the listing table fails. Other steps are best-effort.
    pub fn finish(self) -> impl Future<Output = Result<u64>> + Send + 'static {
        let table = self.table.table_name().to_string();
        let publish = tokio::spawn(self.publish());
        async move {
            publish
                .await
                .map_err(|source| super::Error::TaskPanicked { table, source })?
        }
    }

    /// Publish every overwrite of one committed multi-table transaction, such as
    /// a partitioned table's overwrite, and return each one's result with its
    /// table id, in input order.
    ///
    /// Every publish starts before any is awaited. A publish can wait on its
    /// table's listing fence, on the catalog, or on the source commits its
    /// discarded in-memory rows release, while the transaction has already
    /// committed every table: awaited one at a time, each table after a waiting
    /// one would keep serving the rows the transaction replaced until it
    /// finished.
    pub async fn finish_all(prepared: Vec<Self>) -> Vec<(String, Result<u64>)> {
        let publishes: Vec<_> = prepared
            .into_iter()
            .map(|prep| (prep.table_id().to_string(), prep.finish()))
            .collect();
        let mut results = Vec::with_capacity(publishes.len());
        for (table_id, publish) in publishes {
            results.push((table_id, publish.await));
        }
        results
    }

    /// The rows the overwrite leaves live, when position deletes hide some of
    /// those it wrote; `None` when every written row is live. The statistics
    /// accumulator counts every written row.
    fn live_rows(&self) -> Option<u64> {
        let hidden: u64 = self
            .position_deletions
            .values()
            .map(|rows| rows.len() as u64)
            .sum();
        (hidden > 0).then(|| {
            u64::try_from(self.write_stats_acc.row_count())
                .unwrap_or(0)
                .saturating_sub(hidden)
        })
    }

    /// The steps of [`Self::finish`], run on their own task.
    async fn publish(mut self) -> Result<u64> {
        // Publish the new snapshot as a single atomic visibility flip under the listing
        // fence (snapshot id + deletion caches + inline cache + listing swap), so a
        // concurrent scan never observes a torn state. Full rationale on
        // `CayenneTableProvider::publish_overwrite_snapshot`.
        //
        // An inlined overwrite's replacement rows move into that same flip: the
        // catalog clear and insert already committed together, so the in-memory
        // inline counters must go from "old corpus" to "these rows" without a
        // window in which the new snapshot is paired with an empty inline view.
        let publication = self.prepared_publication.take();
        let discarded_epoch = self
            .table
            .publish_overwrite_snapshot(
                &self.new_snapshot_id,
                self.inlined
                    .as_ref()
                    .map(|inlined| InlinedOverwritePublish {
                        row_count: inlined.record_count,
                        stored_bytes: inlined.data_ipc.len(),
                        sequence_number: inlined.sequence_number,
                    }),
                &self.position_deletions,
                publication,
            )
            .await?;

        // Arm retention the moment the flip commits, the same way an append does (see
        // `AppendMutationWriter::write_prepared_stream`). An overwrite reloads every
        // source row, so a `retention_sql` predicate has to run again over the new
        // snapshot — otherwise the rows it deletes come straight back on each full
        // refresh and the acceleration keeps data the user asked to be deleted.
        // `retention_period` is untouched by this: it is a scan-time keep filter, so a
        // reloaded expired row is hidden from every read without anything deleting it,
        // and the gate below (`has_retention_delete_filters`) matches that split.
        //
        // Scheduled HERE and not at the end: every step below this awaits, and the task
        // running them still ends with its runtime, so a request armed later could be lost
        // after the new rows were already visible, leaving the matching ones queryable
        // until some later refresh happened to arm a pass. Only the flip has to have
        // succeeded for the request to be owed. Arming is a synchronous flag plus a debounced task, and that task
        // takes `write_lock` itself, so it simply waits out the guard still held here.
        if self.table.has_retention_delete_filters() {
            // Arming only: the flip re-baselines `num_rows` itself, so this call carries
            // no live-row delta and the claim it must supply is released rather than
            // queued. Reserving one anyway is how a caller with nothing to persist
            // satisfies the gate that stops a real delta being claimed after its publish.
            self.table.schedule_post_write_maintenance(
                None,
                false,
                true,
                0,
                self.table
                    .reserve_live_rows_delta()
                    .published(self.table.statistics_epoch()),
            );
        }

        // The flip discarded the in-memory tier; release the source commits that
        // were waiting on its rows, as `TRUNCATE` does. After retention is armed,
        // because this awaits.
        if let Some(epoch) = discarded_epoch {
            self.table.fire_slot_advancer(epoch).await;
        }

        // Drain the metastore WAL on the debounced maintenance tick. An inlined
        // overwrite's whole payload is an Arrow IPC BLOB written straight into
        // the metastore, and with the inline auto-checkpoint disabled by default
        // that tick is the only WAL drain — a table refreshed on a schedule would
        // otherwise grow its WAL by one blob per refresh forever. Scheduled here,
        // AFTER the commit: a checkpoint inside the transaction would land an
        // fsync in its WAL-write-locked window.
        self.table.schedule_wal_checkpoint();

        // Manifest snapshot model: the catalog flip is committed, so the OLD
        // snapshot's manifest rows are now dead — prune everything but the new
        // snapshot's rows (authored in `begin_overwrite` with `[S, S]`; an inlined
        // overwrite writes no files and so has no rows of its own, leaving the
        // prune to simply clear the old snapshot's). Deferred
        // to here (post-commit), matching the full-rewrite path: a crash between
        // the flip and this prune leaves only stale rows for a non-live snapshot,
        // which the GC live-set filter already excludes and a scan never reads.
        // Best-effort — a failure cannot resurrect rows or lose the overwrite.
        if let Err(error) = self
            .table
            .prune_snapshot_manifest_to(&self.new_snapshot_id)
            .await
        {
            tracing::warn!(
                table = self.table.table_name(),
                %error,
                new_snapshot_id = self.new_snapshot_id.as_str(),
                "Failed to prune stale snapshot manifest rows after overwrite commit"
            );
        }

        self.table.schedule_old_snapshot_cleanup();

        // Serve the overwrite's statistics now that its rows are visible; the
        // flip has cleared the cached ones. A commit made through
        // `apply_in_txn` recorded none, so they are persisted here.
        if let Some(committed) = self.committed_statistics.take() {
            self.table.publish_overwrite_table_stats(committed).await;
        } else {
            let live_rows = self.live_rows();
            self.table
                .reset_table_stats_after_overwrite(&self.write_stats_acc, live_rows)
                .await;
        }

        // All visibility-related updates above happen under exclusive table access; the
        // retention pass takes this same lock, so it can only proceed once this drops.
        let _ = self.write_guard;

        Ok(self.row_count)
    }

    /// Discard a prepared overwrite that has not been committed.
    ///
    /// Removes the new snapshot directory on disk (best-effort). The catalog
    /// is unaffected: either `apply_in_txn` was never called, or the caller's
    /// `MetastoreTransaction` was rolled back without committing.
    ///
    /// # Errors
    ///
    /// Currently returns `Ok` even if the directory removal fails (logged as
    /// a warning) — the orphan directory will be cleaned by the next
    /// `trigger_old_snapshot_cleanup` cycle on a successful overwrite.
    pub async fn rollback(self) -> Result<()> {
        // Hold the per-table write guard for the whole cleanup so another
        // writer can't acquire the lock and start a new commit while the
        // staged snapshot directory is mid-deletion.
        let _write_guard = self.write_guard;
        let _checkpoint_guard = self.checkpoint_guard;

        // Best-effort cleanup of the new snapshot's files and the deletion
        // vectors written for it, on a local directory as in an object store:
        // nothing committed names them, and nothing else would ever remove the
        // deletion vectors.
        self.table
            .remove_unpublished_snapshot_dir(&self.new_snapshot_id)
            .await;
        remove_deletion_vectors(
            &self.delete_files,
            self.table.dataset_storage().map(AsRef::as_ref),
        )
        .await;
        Ok(())
    }
}

/// An overwrite that cleared the inline-admission caps: the metastore row to
/// insert, plus what the caller still needs to build a [`PreparedOverwrite`].
struct BufferedInlineOverwrite {
    data: InlinedData,
    row_count: u64,
    stats: Arc<ColumnStatsAccumulator>,
    admission: OwnedSemaphorePermit,
}

/// Outcome of the overwrite's inline-admission probe.
///
/// An enum rather than `(stream, Option<payload>)` so the inline arm cannot hand
/// back a live-but-already-drained stream that a caller might try to write.
enum OverwriteAdmission {
    /// The whole refresh fits in the metastore. The input stream was consumed to
    /// build this payload; there is nothing left to write.
    Inlined(Box<BufferedInlineOverwrite>),
    /// The refresh goes to Vortex. Carries the original stream reconstituted —
    /// the buffered head replayed ahead of the untouched remainder — so the
    /// caller writes exactly the rows it would have without the probe.
    Fallback(SendableRecordBatchStream),
}

impl CayenneTableProvider {
    /// Buffer the head of an overwrite stream and decide whether the whole thing
    /// can live in the metastore instead of in Vortex files.
    ///
    /// Buffering stops at `inline_max_buffer_bytes`, so the memory cost is
    /// bounded however large the refresh turns out to be, and the buffer is
    /// admitted through the context's single inline slot so N partition children
    /// cannot hold N buffers at once. Inlining is off (`inline_max_rows` /
    /// `inline_max_bytes` = 0) for refresh profiles that should not use the tier,
    /// in which case this is a cheap no-op.
    async fn try_admit_overwrite_inline(
        &self,
        mut stream: SendableRecordBatchStream,
    ) -> Result<OverwriteAdmission> {
        let inline_max_rows = self.context().inline_max_rows();
        let inline_max_bytes = self.context().inline_max_bytes();
        let inline_max_buffer_bytes = self.context().inline_max_buffer_bytes();
        if inline_max_rows == 0 || inline_max_bytes == 0 || !self.inline_overwrite_admissible() {
            return Ok(OverwriteAdmission::Fallback(stream));
        }
        let Some(admission) = self.context().try_acquire_overwrite_inline_admission() else {
            self.track_overwrite_inline_fallback("admission_busy");
            return Ok(OverwriteAdmission::Fallback(stream));
        };

        let mut buffer =
            InlineBatchBuffer::new(stream.schema(), inline_max_rows, inline_max_buffer_bytes);
        while let Some(batch) = StreamExt::next(&mut stream).await {
            buffer.push(batch?);
            if !buffer.should_continue_buffering() {
                break;
            }
        }

        if let Some(reason) = buffer.overflow_reason() {
            self.track_overwrite_inline_fallback(reason);
            return Ok(OverwriteAdmission::Fallback(
                buffer.into_chained_stream(stream),
            ));
        }

        let collapsed = self.collapse_buffered_write(buffer.batches().to_vec())?;
        let mut resolved =
            InlineBatchBuffer::new(stream.schema(), inline_max_rows, inline_max_buffer_bytes);
        for batch in collapsed {
            resolved.push(batch);
        }
        buffer = resolved;

        // A zero-row overwrite takes the normal path: it writes no files anyway,
        // and the commit's clear alone is the correct end state (an empty table).
        // An inline entry with no rows would just be a row to read back and drop.
        if buffer.total_rows() == 0 {
            return Ok(OverwriteAdmission::Fallback(
                buffer.into_chained_stream(stream),
            ));
        }

        // Rows whose partition key cannot be computed are never kept inline (see
        // `try_inline_batches_with_inlined_deletions`): the overwrite writes them
        // to files, where computing the key fails it.
        if !self
            .partition_keys_compute(buffer.batches(), buffer.total_rows())
            .await
        {
            return Ok(OverwriteAdmission::Fallback(
                buffer.into_chained_stream(stream),
            ));
        }

        let ipc_bytes = serialize_batches_to_ipc(buffer.batches())
            .map_err(|e| super::Error::Arrow { source: e })?;
        if ipc_bytes.len() > inline_max_bytes {
            self.track_overwrite_inline_fallback("ipc_bytes_cap");
            return Ok(OverwriteAdmission::Fallback(
                buffer.into_chained_stream(stream),
            ));
        }

        // Past this point the overwrite WILL be inlined. Collect the same column
        // statistics the Vortex write path accumulates, so the published table
        // stats do not depend on which path a refresh took. NDV is included:
        // unlike a CDC delta, this batch IS the whole table, so its distinct
        // counts are exact and there is no later checkpoint to fold them in.
        let stats = Arc::new(
            ColumnStatsAccumulator::new_with_ndv(buffer.schema().as_ref(), true).map_err(|e| {
                super::Error::Vortex {
                    operation: "derive the column statistics types from the table schema",
                    table: self.table_name().to_string(),
                    source: Box::new(e),
                }
            })?,
        );
        for batch in buffer.batches() {
            stats.update(batch);
        }
        let total_rows = buffer.total_rows();

        // One sequence for the inline row, from the same monotone allocator every
        // other write uses, so the entry sorts above anything the old snapshot
        // held and the inline visibility watermark advances monotonically across
        // overwrites.
        let sequence_number = self.reserve_sequences_local(1).await?;
        let mut data = InlinedData::pending_catalog_insert(
            self.table_id().to_string(),
            None,
            crate::inline_payload::Stored::raw(ipc_bytes),
            i64::try_from(total_rows).unwrap_or(i64::MAX),
        );
        // Fixing the identity here (rather than letting the insert mint one per
        // attempt) is what makes a retried `commit_overwrite` idempotent.
        data.inlined_id = uuid::Uuid::now_v7().to_string();
        data.sequence_number = sequence_number;

        Ok(OverwriteAdmission::Inlined(Box::new(
            BufferedInlineOverwrite {
                data,
                row_count: u64::try_from(total_rows).unwrap_or(u64::MAX),
                stats,
                admission,
            },
        )))
    }

    fn track_overwrite_inline_fallback(&self, reason: &'static str) {
        telemetry::cayenne::track_inline_fallback(&[
            telemetry::KeyValue::new("table", self.table_name().to_string()),
            telemetry::KeyValue::new("reason", reason),
        ]);
    }

    /// Stage an overwrite without committing it.
    ///
    /// Writes the input stream into a fresh `<table_id>/<new_snapshot>/`
    /// directory and returns a [`PreparedOverwrite`] handle. The catalog is
    /// untouched; the caller must complete the commit via
    /// [`PreparedOverwrite::apply_in_txn`] (inside a transaction the caller
    /// owns) + [`PreparedOverwrite::finish`], or abandon it via
    /// [`PreparedOverwrite::rollback`].
    ///
    /// Acquires the per-table write lock for the duration of the prepared
    /// state, so concurrent writes (inserts, overwrites, sort rewrites) block
    /// until this handle is finished or rolled back. The lock is taken once
    /// every append staged before this call has published or been abandoned:
    /// a keyed change-stream append publishes without the write lock, so one
    /// published after the overwrite would land on the replacement with
    /// deletes resolved against the replaced snapshot, and an unkeyed one
    /// would find its target snapshot gone.
    ///
    /// # Errors
    ///
    /// Returns an error if the appends staged before this call have not
    /// published within the drain timeout, the snapshot directory cannot be
    /// created, the stream write fails, or directory sync fails.
    pub async fn begin_overwrite(
        &self,
        data: SendableRecordBatchStream,
        target_partitions: usize,
    ) -> Result<PreparedOverwrite> {
        // Read the split points off the table being replaced before taking the
        // write lock, so the sampling scan never holds it. A replace that lands
        // in the inline tier below ignores the plan.
        let routing = self.overwrite_range_plan(target_partitions).await;

        let write_guard = self
            .lock_write_after_staged_appends("the full refresh or INSERT OVERWRITE")
            .await?;
        // Key resolution reads columns by position and the sort compares their
        // values, so both need the rows as the table holds them. A schema change
        // takes the write lock, so the schema read here is the one written.
        let data = super::table::cast_stream(data, self.table_schema());
        let permit = self.admit_write()?;
        // Before the commit: one that reports an error can still have landed.
        self.left_keys().note_unknown();
        // Also hold `mem_checkpoint_lock` until the overwrite is published or
        // rolled back. A checkpoint or seal of the in-memory CDC tier takes only
        // this lock at one shard, and the rows it would make durable are rows this
        // overwrite replaces: one committing after the overwrite's catalog
        // transaction would record them again, where a restart finds them. Waiting
        // here also lets a checkpoint already in flight finish first, so its
        // snapshot is one the overwrite's commit supersedes. `write_lock` →
        // `mem_checkpoint_lock` is the order every other holder of both takes.
        let checkpoint_guard = self.mem_checkpoint_lock_for_writer().lock_owned().await;

        let new_snapshot_id = uuid::Uuid::now_v7().to_string();
        let is_s3 = self.data_in_store();

        if !is_s3 {
            let snapshot_dir = self.snapshot_dir_path_for(&new_snapshot_id);
            Self::ensure_snapshot_dir_exists(&snapshot_dir).await?;
        }

        // Try to take the whole overwrite into the metastore inline tier. Buffers
        // at most `inline_max_buffer_bytes` before giving up, so a large refresh
        // pays one bounded buffer and then streams to Vortex as before. The
        // snapshot directory stays created-but-empty on the inline path — the
        // same shape a zero-row overwrite already produces.
        let data = match self.try_admit_overwrite_inline(data).await? {
            OverwriteAdmission::Inlined(inlined) => {
                // Admit the replacement rows before the caller's transaction runs,
                // so the gap between that transaction and `finish` cannot serve an
                // empty table. See `prepublish_inlined_overwrite`.
                self.prepublish_inlined_overwrite(InlinedOverwritePublish {
                    row_count: inlined.data.record_count,
                    stored_bytes: inlined.data.data_ipc.len(),
                    sequence_number: inlined.data.sequence_number,
                });
                return Ok(PreparedOverwrite {
                    table: self.clone_for_write(),
                    _uncommitted_files: PreparedSnapshotFiles {
                        _snapshot: super::uncommitted_files::SnapshotFilesGuard::new(
                            self.uncommitted_files_shared(),
                            &new_snapshot_id,
                        ),
                        storage: self.dataset_storage().cloned(),
                        deletion_paths: Vec::new(),
                    },
                    write_guard: Some(write_guard),
                    checkpoint_guard: Some(checkpoint_guard),
                    new_snapshot_id,
                    row_count: inlined.row_count,
                    write_stats_acc: inlined.stats,
                    inlined: Some(inlined.data),
                    _inline_admission: Some(inlined.admission),
                    delete_files: Vec::new(),
                    position_deletions: HashMap::new(),
                    manifest: None,
                    full_text_runs: Vec::new(),
                    committed_statistics: OnceLock::new(),
                    prepared_publication: None,
                    _permit: permit,
                    publication: tokio::sync::Mutex::new(Publication::Unattempted),
                });
            }
            OverwriteAdmission::Fallback(stream) => stream,
        };

        // The commit clears the inline corpus and puts nothing back on this path,
        // so materialize the pre-overwrite view first: it is what a scan landing
        // between the commit and `finish` must still see. See
        // `warm_inlined_cache_for_overwrite`.
        self.warm_inlined_cache_for_overwrite().await;

        // Resolve the keys the incoming data repeats after writing it
        // (`overwrite_postpass`): each batch resolves its own repeats and stamps
        // its rows with its arrival sequence, and once the files are written a
        // query finds every copy of a key but its last.
        // A writer that supplies row times (a refresh with a `time_column`) orders
        // the copies by time, then arrival.
        let mut postpass: Option<(CopyOrder, Vec<String>)> = None;
        let mut dedup_share: Option<super::overwrite_postpass::DedupShare> = None;
        let data: SendableRecordBatchStream = match self.key_resolver()? {
            None => data,
            Some(resolver) => {
                let indices = self.primary_key_indices()?.unwrap_or_default();
                let order = match &self.row_versions {
                    Some(_) => CopyOrder::Version,
                    None => CopyOrder::Arrival,
                };
                dedup_share = Some(super::overwrite_postpass::DedupShare::claim());
                postpass = Some((
                    order,
                    super::overwrite_postpass::key_column_names(&self.table_schema(), &indices),
                ));
                let table_schema = self.table_schema();
                let arrival = super::overwrite_postpass::ArrivalStream::new(
                    data,
                    resolver,
                    &super::overwrite_postpass::arrival_column(&table_schema),
                );
                match &self.row_versions {
                    Some(versions) => Box::pin(arrival.with_versions(
                        Arc::clone(versions),
                        &super::overwrite_postpass::version_column(&table_schema),
                    )),
                    None => Box::pin(arrival),
                }
            }
        };

        // Order the replacement before it is written, when the table asks for
        // one. This is the only write a full-refresh table makes, and it is the
        // only chance to establish that order — see `sort_overwrite_input`.
        let (data, target_partitions, write_policy) =
            self.sort_overwrite_input(data, target_partitions)?;
        // An overwrite's files hold new rows: they are unsketched until the
        // record of the overwrite's statistics, which sketched them all,
        // names them, so a stop before that record leaves them for the next
        // open to sketch.
        let write_policy = write_policy.marking_unsketched();

        // A first load has no rows of its own to cut split points from; it may
        // take them from the head of its input instead (`input_range_plan`).
        let (data, range_plan) = match routing {
            OverwriteRouting::Range(plan) => (data, Some(plan)),
            OverwriteRouting::NothingToSample => {
                self.input_range_plan(data, target_partitions).await?
            }
            OverwriteRouting::Hash => (data, None),
        };

        let target_size_bytes = self.target_file_size_bytes();
        // A key-deletion table rewrites files containing superseded copies.
        // Per-file statistics preserve exact counts for the surviving files.
        let file_stats = (postpass.is_some() && !self.hides_repeated_keys_with_position_deletes())
            .then(|| {
                FileStatsObserver::new(self.table_name(), &self.table_schema(), None).map(Arc::new)
            })
            .transpose()?;
        // Overwrite replaces the entire table, and anything that reached here did
        // not fit the inline caps, so it is large by definition; shard across the
        // full write concurrency (no size cap on the fan-out). Deliberately NOT
        // sized from the bytes the probe buffered: that is only a lower bound, and
        // under-sharding a multi-GB refresh to one writer would serialize the encode.
        //
        // The shards cover the key ranges `overwrite_range_plan` (or, for a first
        // load, `input_range_plan`) chose, when it found a key to split; both
        // decline for the sorted and clustered replaces above, which keep their
        // single serial writer. Without split points the shards hash the key and
        // each still sorts its rows by it, so an equality on the key reads about
        // one zone of every file instead of all of them.
        let write_schema = match &postpass {
            Some((order, _)) => {
                let table_schema = self.table_schema();
                let arrival = super::overwrite_postpass::arrival_column(&table_schema);
                if matches!(order, CopyOrder::Version) {
                    super::overwrite_postpass::with_versions(
                        &table_schema,
                        &arrival,
                        &super::overwrite_postpass::version_column(&table_schema),
                    )
                } else {
                    super::overwrite_postpass::with_arrival(&table_schema, &arrival)
                }
            }
            None => self.table_schema(),
        };
        let written: Result<_> = async {
            let written = self
                .write_to_snapshot_with_schema(
                    data,
                    target_size_bytes,
                    &new_snapshot_id,
                    target_partitions,
                    None,
                    write_policy,
                    Some(range_plan.as_ref().map_or_else(
                        RangePartitioning::hashed_run_sorted,
                        OverwriteRangePlan::partitioning,
                    )),
                    file_stats.as_ref().map(|stats| Arc::clone(stats) as _),
                    write_schema,
                )
                .await?;
            self.sync_local_snapshot_dir(&new_snapshot_id)
                .await
                .map_err(|source| super::Error::Catalog { source })?;
            Ok(written)
        }
        .await;
        let (row_count, _files_written, write_stats_acc) = written?;

        // Hide the copies the refresh repeated before the manifest below, which
        // must list the final files: a table that deletes by position hides them
        // with position deletes, one that deletes by key rewrites the files that
        // hold them without them and so publishes no deletes at all.
        let (position_deletions, write_stats_acc) = match postpass.take() {
            None => (HashMap::new(), write_stats_acc),
            Some((order, key_columns)) => {
                let resolved: Result<_> = async {
                    let superseded = self
                        .find_superseded_by_arrival(
                            &new_snapshot_id,
                            order,
                            &key_columns,
                            row_count,
                        )
                        .await?;
                    match file_stats.as_deref() {
                        Some(file_stats) if !superseded.is_empty() => {
                            let stats = self
                                .fold_superseded_copies(
                                    &new_snapshot_id,
                                    &superseded,
                                    WriteShape {
                                        target_size_bytes,
                                        target_partitions,
                                        write_policy,
                                    },
                                    file_stats,
                                    &write_stats_acc,
                                )
                                .await?;
                            Ok((HashMap::new(), stats))
                        }
                        _ => Ok((superseded, Arc::clone(&write_stats_acc))),
                    }
                }
                .await;
                match resolved {
                    Ok(resolved) => resolved,
                    Err(error) => {
                        self.abandon_overwrite_snapshot(&new_snapshot_id).await;
                        return Err(error);
                    }
                }
            }
        };
        // The copies are resolved: free this write's share of the duplicate query.
        drop(dedup_share);

        // Manifest snapshot model: reserve ONE sequence `S` for this overwrite
        // and AUTHOR the new snapshot's manifest with `[S, S]` — every file was
        // written by this single commit, so that range is exact. Reserving `S`
        // also advances the monotonic counter past it, so no later write reuses
        // it. The old snapshot's now-dead manifest rows are pruned in
        // `PreparedOverwrite::finish` (after the catalog flip commits), mirroring
        // the full-rewrite path's publish-before-clear ordering. Best-effort: a
        // failure leaves the scan on directory listing and never loses rows.
        // On reservation failure do NOT fabricate a sequence: authoring a manifest
        // with a bogus `[0, 0]` range would make seq-based decisions (the
        // seq-prefix bake) treat this snapshot as "very old" and risk an unsafe
        // prune. Skip authoring entirely and leave the scan on directory listing.
        //
        // A table in the object-native location scans only its manifest, so an
        // overwrite does not commit a snapshot the manifest lacks, and records
        // the manifest in the commit that makes the snapshot current.
        let in_location = self.data_in_object_native_location();
        let mut manifest = None;
        match self.reserve_sequences_local(1).await {
            Ok(overwrite_sequence) => {
                let recorded = match self
                    .uniform_snapshot_manifest_rows(
                        &new_snapshot_id,
                        overwrite_sequence,
                        overwrite_sequence,
                    )
                    .await
                {
                    Ok(rows) if in_location => {
                        manifest = Some(rows);
                        Ok(())
                    }
                    Ok(rows) => self.record_snapshot_manifest(&new_snapshot_id, &rows).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = recorded {
                    if in_location {
                        self.abandon_overwrite_snapshot(&new_snapshot_id).await;
                        return Err(super::Error::Catalog { source: error });
                    }
                    tracing::warn!(
                        table = self.table_name(),
                        %error,
                        new_snapshot_id = new_snapshot_id.as_str(),
                        "Failed to author overwrite snapshot manifest before commit; \
                         scan falls back to directory listing"
                    );
                }
            }
            Err(error) if in_location => {
                self.abandon_overwrite_snapshot(&new_snapshot_id).await;
                return Err(super::Error::Catalog { source: error });
            }
            Err(error) => {
                tracing::warn!(
                    table = self.table_name(),
                    %error,
                    new_snapshot_id = new_snapshot_id.as_str(),
                    "Failed to reserve a sequence for the overwrite snapshot manifest; \
                     skipping manifest authoring — scan falls back to directory listing"
                );
            }
        }

        // The position deletes, at a sequence above the main snapshot's `S`, like
        // every delete a later write records against it.
        let delete_files = if position_deletions.is_empty() {
            Vec::new()
        } else {
            match self
                .write_position_deletion_vectors(&new_snapshot_id, &position_deletions)
                .await
            {
                Ok(files) => files,
                Err(error) => {
                    self.abandon_overwrite_snapshot(&new_snapshot_id).await;
                    return Err(error);
                }
            }
        };

        let full_text_runs = match self
            .stage_full_text_run(
                &new_snapshot_id,
                &new_snapshot_id,
                &self.uncommitted_files().files(&new_snapshot_id),
            )
            .await
        {
            Ok(run) => run,
            Err(error) => {
                self.abandon_overwrite_snapshot(&new_snapshot_id).await;
                return Err(error);
            }
        };
        Ok(PreparedOverwrite {
            table: self.clone_for_write(),
            _uncommitted_files: PreparedSnapshotFiles {
                _snapshot: super::uncommitted_files::SnapshotFilesGuard::new(
                    self.uncommitted_files_shared(),
                    &new_snapshot_id,
                ),
                storage: self.dataset_storage().cloned(),
                deletion_paths: delete_files
                    .iter()
                    .map(|file| std::path::PathBuf::from(&file.path))
                    .collect(),
            },
            write_guard: Some(write_guard),
            checkpoint_guard: Some(checkpoint_guard),
            new_snapshot_id,
            row_count,
            write_stats_acc,
            inlined: None,
            _inline_admission: None,
            delete_files,
            position_deletions,
            manifest,
            full_text_runs,
            committed_statistics: OnceLock::new(),
            prepared_publication: None,
            _permit: permit,
            publication: tokio::sync::Mutex::new(Publication::Unattempted),
        })
    }

    /// Write position deletion vectors for `position_deletions`, at a fresh
    /// sequence, into `snapshot_id`, the snapshot the overwrite commits them with:
    /// the snapshot it replaces is retired, and an overwrite that fails removes
    /// only its own directory.
    async fn write_position_deletion_vectors(
        &self,
        snapshot_id: &str,
        position_deletions: &HashMap<String, Vec<u32>>,
    ) -> Result<Vec<crate::metadata::DeleteFile>> {
        let sequence = self.reserve_sequences_local(1).await?;
        let mut metadata = self.metadata().clone();
        metadata.current_sequence_number = sequence;
        metadata.current_snapshot_id = snapshot_id.to_string();
        let specs = position_deletions
            .iter()
            .map(|(file, rows)| {
                super::delete::DeletionVectorWriteSpec::new_position_based_sorted(
                    file.clone(),
                    rows.iter().map(|&row| u64::from(row)).collect(),
                )
            })
            .collect();
        Ok(
            super::delete::DeletionVectorWriter::new(&metadata, self.dataset_storage())
                .write(specs)
                .await?
                .into_iter()
                .map(|written| written.delete_file)
                .collect(),
        )
    }

    /// Remove an unpublished snapshot's files, best-effort: a file left behind
    /// is an object no commit names. In an object store, the snapshot's own
    /// prefix is listed and deleted in batched requests, and any manifest rows
    /// recorded for it are dropped; the caller guarantees that no commit made
    /// the snapshot live.
    async fn remove_unpublished_snapshot_dir(&self, snapshot_id: &str) {
        if self.data_in_store() {
            self.remove_unpublished_snapshot_objects(snapshot_id).await;
            // Discarded: what its writer recorded is no longer a write in flight,
            // and anything left under it is the orphan sweep's.
            self.uncommitted_files().forget(snapshot_id);
            return;
        }
        let snapshot_dir = self.snapshot_dir_path_for(snapshot_id);
        match tokio::fs::remove_dir_all(&snapshot_dir).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                tracing::warn!(
                    "Failed to clean up unpublished snapshot dir {} for table {}: {e}",
                    snapshot_dir.display(),
                    self.table_name()
                );
            }
        }
    }

    /// The object-store half of [`Self::remove_unpublished_snapshot_dir`].
    async fn remove_unpublished_snapshot_objects(&self, snapshot_id: &str) {
        let table_name = self.table_name().to_string();
        let removed: Result<()> = async {
            // A table in the object-native location deletes by name the files
            // its writer recorded, never the snapshot's prefix: anything else is
            // the orphan sweep's.
            if self.data_in_object_native_location() {
                self.clear_snapshot_dir(snapshot_id).await?;
                return self
                    .catalog()
                    .clear_snapshot_cached_metadata(self.table_id(), snapshot_id)
                    .await
                    .map_err(|source| super::Error::Catalog { source });
            }
            let Some(prefix) = self.snapshot_object_store_prefix(snapshot_id)? else {
                return Ok(());
            };
            let store = Arc::clone(&self.require_object_store()?.store);
            let listed: Vec<object_store::ObjectMeta> = store
                .list(Some(&prefix))
                .try_collect()
                .await
                .map_err(|source| super::Error::ObjectStore {
                    operation: "list an unpublished snapshot's files",
                    table: table_name.clone(),
                    source,
                })?;
            let outcome = crate::dataset_storage::delete_in_batches(
                &store,
                listed.into_iter().map(|meta| meta.location).collect(),
            )
            .await;
            if let Some(source) = outcome.first_error {
                return Err(super::Error::ObjectStore {
                    operation: "delete an unpublished snapshot's files",
                    table: table_name.clone(),
                    source,
                });
            }
            self.catalog()
                .clear_snapshot_cached_metadata(self.table_id(), snapshot_id)
                .await
                .map_err(|source| super::Error::Catalog { source })
        }
        .await;
        if let Err(error) = removed {
            tracing::warn!(
                "Failed to delete the files of a write to table '{table_name}' that was not committed, so they keep using storage; no data is lost. Cause: {error}"
            );
        }
    }

    /// Drop an overwrite's unpublished snapshot after a failure before it is
    /// prepared, which never reaches `rollback`.
    async fn abandon_overwrite_snapshot(&self, snapshot_id: &str) {
        self.remove_unpublished_snapshot_dir(snapshot_id).await;
    }

    /// Rewrite the files of an unpublished snapshot that hold the superseded
    /// copies at `superseded`, each without them, and return the statistics of
    /// the snapshot that results: the files left as written, plus the rewritten
    /// ones.
    ///
    /// `written` describes every row written to the snapshot; a rewrite that
    /// leaves anything but those rows less the superseded copies is an error.
    pub(crate) async fn fold_superseded_copies(
        &self,
        snapshot_id: &str,
        superseded: &HashMap<String, Vec<u32>>,
        write: WriteShape,
        file_stats: &FileStatsObserver,
        written: &ColumnStatsAccumulator,
    ) -> Result<Arc<ColumnStatsAccumulator>> {
        let rewritten_names: std::collections::HashSet<String> = superseded
            .keys()
            .filter_map(|location| {
                object_store::path::Path::from(location.as_str())
                    .filename()
                    .map(str::to_string)
            })
            .collect();
        // Each file folds on its own, through one writer, so no two source
        // files' rows are merged. The writer still rolls to a new file at the
        // target size, so one source file may fold into several, and its rows
        // need not keep their order: the scan may split a large file into
        // ranges. Merging every file's
        // survivors into one stream would feed the rewrite from a single task,
        // however many encoders it had. Each write holds one encode permit. A
        // maintenance fold (a load into an empty table) runs as many files at
        // once as maintenance may hold, and the maintenance gate bounds that
        // across every table. A delta fold takes its permits outside that
        // gate, so it runs no more files at once than the table's own writes
        // have shards, the permits one sharded write of the survivors would
        // hold. A coupled writer (a partition child) takes no permits and
        // keeps to one encode stream, so it folds one file at a time: its
        // siblings fold alongside.
        let policy = WritePolicy {
            fan_out: EncodeFanOut::PerCaller,
            routing: ShardRouting::Key,
            // The survivors arrive out of order (see above), whatever order
            // the replace was written in. A maintenance fold therefore writes
            // no sorted run; a delta fold sorts its survivors as every delta
            // write does.
            sorted_input: false,
            ..write.write_policy
        };
        let in_flight = if self.context().is_coupled_writer() {
            1
        } else if write.write_policy.class == WriteClass::Maintenance {
            super::write_budget::encode_budget_snapshot()
                .and_then(|budget| usize::try_from(budget.total).ok())
                .map_or(
                    write.target_partitions,
                    super::write_budget::maintenance_gate_cap,
                )
                .max(1)
        } else {
            self.snapshot_write_concurrency(write.target_partitions)
        };
        let folds: Vec<FileFold<'_>> = superseded
            .iter()
            .map(|(location, positions)| {
                let file = HashMap::from([(location.clone(), positions.clone())]);
                let fold: FileFold<'_> = Box::pin(async move {
                    let survivors = self
                        .scan_snapshot_files_excluding(snapshot_id, &file)
                        .await?;
                    let (rows, _files, stats) = self
                        .write_to_snapshot_range_partitioned(
                            survivors,
                            write.target_size_bytes,
                            snapshot_id,
                            1,
                            None,
                            policy,
                            None,
                        )
                        .await?;
                    Ok((rows, stats))
                });
                fold
            })
            .collect();
        // Every fold runs to its end before the first error is returned: a
        // fold dropped mid-write could leave its writer finishing files in the
        // snapshot while the caller's error path removes it.
        let outcomes: Vec<Result<(u64, Arc<ColumnStatsAccumulator>)>> =
            futures::stream::iter(folds)
                .buffer_unordered(in_flight)
                .collect()
                .await;
        let rewritten = outcomes.into_iter().collect::<Result<Vec<_>>>()?;
        let rewritten_rows: u64 = rewritten.iter().map(|(rows, _)| rows).sum();
        self.remove_snapshot_files(
            snapshot_id,
            superseded
                .keys()
                .map(|location| object_store::path::Path::from(location.as_str()))
                .collect(),
        )
        .await?;
        self.sync_local_snapshot_dir(snapshot_id)
            .await
            .map_err(|source| super::Error::Catalog { source })?;

        let folded = file_stats.empty.empty_like();
        let mut superseded_file_rows: u64 = 0;
        for (name, stats) in file_stats.take() {
            if rewritten_names.contains(&name) {
                superseded_file_rows = superseded_file_rows
                    .saturating_add(u64::try_from(stats.row_count()).unwrap_or(0));
            } else {
                folded.merge_from(&stats);
            }
        }
        for (_, stats) in &rewritten {
            folded.merge_from(stats);
        }
        // Distinct counts are estimates whichever rows they cover, and the copies
        // the fold dropped share their keys with copies it kept.
        folded.merge_ndv_from(written);
        // The write's sketches cover every file it wrote, so the record of
        // these statistics names them all; a file the fold replaced is gone
        // from the snapshot, and naming it changes nothing.
        folded.record_sketched_files(written.sketched_files());
        let dropped: u64 = superseded.values().map(|rows| rows.len() as u64).sum();
        let live_rows = u64::try_from(written.row_count())
            .unwrap_or(0)
            .saturating_sub(dropped);
        let folded_rows = u64::try_from(folded.row_count()).unwrap_or(0);
        if rewritten_rows != superseded_file_rows.saturating_sub(dropped)
            || folded_rows != live_rows
        {
            return Err(super::Error::Internal {
                table: self.table_name().to_string(),
                message: format!(
                    "folding the copies a write superseded left {folded_rows} rows where \
                     {live_rows} were expected (rewrote {rewritten_rows} of {superseded_file_rows} \
                     rows, dropping {dropped})"
                ),
            });
        }
        Ok(Arc::new(folded))
    }
}

/// One file's fold in `fold_superseded_copies`: the rows it wrote and their
/// statistics.
type FileFold<'f> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<(u64, Arc<ColumnStatsAccumulator>)>> + Send + 'f>,
>;

/// How a write that rewrites files of an unpublished snapshot shapes them.
#[derive(Clone, Copy)]
pub(crate) struct WriteShape {
    pub(crate) target_size_bytes: usize,
    pub(crate) target_partitions: usize,
    pub(crate) write_policy: super::delta_encoding::WritePolicy,
}

/// Records the statistics of each file a write produces, by file name, and
/// forwards every batch to `inner`.
#[derive(Debug)]
pub(crate) struct FileStatsObserver {
    /// An empty accumulator for the table schema, copied for each new file.
    empty: ColumnStatsAccumulator,
    inner: Option<Arc<dyn vortex_datafusion::VortexWriteObserver>>,
    files: parking_lot::Mutex<HashMap<String, Arc<ColumnStatsAccumulator>>>,
}

impl FileStatsObserver {
    /// # Errors
    ///
    /// Returns an error for a column whose Arrow type Vortex cannot represent.
    pub(crate) fn new(
        table: &str,
        schema: &arrow_schema::Schema,
        inner: Option<Arc<dyn vortex_datafusion::VortexWriteObserver>>,
    ) -> Result<Self> {
        let empty = ColumnStatsAccumulator::new_with_ndv(schema, false).map_err(|e| {
            super::Error::Vortex {
                operation: "derive the column statistics types from the table schema",
                table: table.to_string(),
                source: Box::new(e),
            }
        })?;
        Ok(Self {
            empty,
            inner,
            files: parking_lot::Mutex::new(HashMap::new()),
        })
    }

    /// Each file's statistics, by file name.
    fn take(&self) -> HashMap<String, Arc<ColumnStatsAccumulator>> {
        std::mem::take(&mut *self.files.lock())
    }
}

impl vortex_datafusion::VortexWriteObserver for FileStatsObserver {
    fn file_written(
        &self,
        file_path: &object_store::path::Path,
        size: u64,
        footer: &vortex::file::Footer,
        partition: Option<&[datafusion::scalar::ScalarValue]>,
        digest: Option<u128>,
        e_tag: Option<&str>,
    ) {
        if let Some(inner) = &self.inner {
            inner.file_written(file_path, size, footer, partition, digest, e_tag);
        }
    }

    fn file_staged(&self, file_path: &object_store::path::Path, footer: &vortex::file::Footer) {
        if let Some(inner) = &self.inner {
            inner.file_staged(file_path, footer);
        }
    }

    fn batch_written(
        &self,
        file_path: &object_store::path::Path,
        first_row_position: u64,
        batch: &arrow::array::RecordBatch,
    ) {
        if let Some(name) = file_path.filename() {
            // Each writer appends to its own file, so the map is held only to find
            // the file's accumulator, not while the batch is measured.
            let stats = {
                let mut files = self.files.lock();
                if let Some(stats) = files.get(name) {
                    Arc::clone(stats)
                } else {
                    let stats = Arc::new(self.empty.empty_like());
                    files.insert(name.to_string(), Arc::clone(&stats));
                    stats
                }
            };
            stats.update(batch);
        }
        if let Some(inner) = &self.inner {
            inner.batch_written(file_path, first_row_position, batch);
        }
    }
}

/// Best-effort removal of deletion-vector files that were never committed; a
/// file left behind is swept as an orphan.
async fn remove_deletion_vectors<'a>(
    files: impl IntoIterator<Item = &'a crate::metadata::DeleteFile>,
    storage: Option<&crate::dataset_storage::DatasetStorage>,
) {
    let paths: Vec<std::path::PathBuf> = files
        .into_iter()
        .map(|file| std::path::PathBuf::from(&file.path))
        .collect();
    super::delete::cleanup_uncommitted_delete_paths(&paths, storage).await;
}

#[cfg(test)]
mod tests {
    //! Visibility of an overwrite across the gap between its catalog transaction
    //! and its in-memory publish.
    //!
    //! The catalog transaction (clear the inline corpus, insert any replacement
    //! row, flip the durable snapshot pointer) and the in-memory publish (snapshot
    //! id, deletion caches, inline counters, listing table — all under
    //! `listing_fence.write()`) are two atomic units, and a scan holds
    //! `listing_fence.read()`, so it can land between them. These tests drive the
    //! `PreparedOverwrite` lifecycle by hand to put a scan exactly there and assert
    //! it sees a COMPLETE table: either every pre-overwrite row or every
    //! post-overwrite row, never a partial set and above all never zero.
    //!
    //! Zero is the case worth naming. It needs three things at once, all of which
    //! an inlined overwrite of an already-inlined table produces: the pre-overwrite
    //! snapshot directory is empty (its rows lived in the metastore), the catalog's
    //! inline corpus now holds only the replacement row, and the inline read is
    //! taking the metastore rebuild path rather than a warm cache. An empty inline
    //! view unioned with an empty directory is an empty table — reported as a
    //! successful query, which is why this is a correctness test and not a
    //! performance one.

    use std::collections::HashSet;
    use std::sync::Arc;

    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use arrow::record_batch::RecordBatch;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::prelude::SessionContext;
    use datafusion_common::DataFusionError;
    use tempfile::TempDir;

    use super::{PreparedOverwrite, SendableRecordBatchStream};
    use crate::metadata::{CreateTableOptions, VortexConfig};
    use crate::provider::context::CayenneContext;
    use crate::provider::table::{CayenneTableProvider, CayenneTableProviderBuilder};
    use crate::{CayenneCatalog, MetadataCatalog};

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn id_stream(ids: &[i64]) -> SendableRecordBatchStream {
        let schema = test_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(ids.to_vec()))],
        )
        .expect("batch");
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(vec![Ok::<_, DataFusionError>(batch)]),
        ))
    }

    /// A catalog plus `count` independent Cayenne tables sharing it — the same
    /// shape `cross_partition_overwrite_test.rs` uses to stand in for the
    /// partition children of one dataset. Each table gets its own
    /// `CayenneContext`, so each holds its own inline-admission slot and every
    /// partition takes the inline path; that maximizes the number of tables
    /// sitting in the commit/publish gap at once, which is what these tests are
    /// about.
    async fn setup(count: usize) -> (TempDir, Arc<CayenneCatalog>, Vec<CayenneTableProvider>) {
        let temp_dir = TempDir::new().expect("tempdir");
        let data_dir = temp_dir.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let connection_string = format!(
            "sqlite://{}",
            temp_dir.path().join("cayenne.db").to_string_lossy()
        );
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"));
        catalog.init().await.expect("catalog init");

        let ctx = SessionContext::new();
        let mut tables = Vec::with_capacity(count);
        for i in 0..count {
            let provider = CayenneTableProviderBuilder::new(
                Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
            )
            .create(CreateTableOptions {
                table_name: format!("overwrite_window_{i}"),
                schema: test_schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: data_dir.to_string_lossy().to_string(),
                partition_column: None,
                // Stock config: the inline-admission caps are non-zero by default,
                // which is what the whole-table-replace refresh profile resolves to.
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("create table");
            tables.push(provider);
        }
        (temp_dir, catalog, tables)
    }

    /// A table whose `sort_columns` an operator configured explicitly.
    async fn setup_sorted(sort_columns: Vec<String>) -> (TempDir, CayenneTableProvider) {
        let temp_dir = TempDir::new().expect("tempdir");
        let data_dir = temp_dir.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let connection_string = format!(
            "sqlite://{}",
            temp_dir.path().join("cayenne.db").to_string_lossy()
        );
        let catalog = Arc::new(CayenneCatalog::new(connection_string).expect("catalog"));
        catalog.init().await.expect("catalog init");
        let ctx = SessionContext::new();
        let provider = CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .create(CreateTableOptions {
            table_name: "sorted_overwrite".to_string(),
            schema: test_schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_dir.to_string_lossy().to_string(),
            partition_column: None,
            vortex_config: VortexConfig {
                sort_columns,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create table");
        (temp_dir, provider)
    }

    /// A replace whose columns arrive in another order and with another type
    /// keeps every distinct key: keys are resolved, and rows sorted, as the
    /// table holds them.
    #[tokio::test]
    async fn an_overwrite_with_reordered_and_retyped_columns_keeps_every_key() {
        use arrow::array::{AsArray, StringArray};
        use arrow::datatypes::Int64Type;
        use datafusion_table_providers::util::{
            column_reference::ColumnReference, on_conflict::OnConflict,
        };

        let temp_dir = TempDir::new().expect("tempdir");
        let data_dir = temp_dir.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let catalog = Arc::new(
            CayenneCatalog::new(format!(
                "sqlite://{}",
                temp_dir.path().join("cayenne.db").to_string_lossy()
            ))
            .expect("catalog"),
        );
        catalog.init().await.expect("catalog init");
        let ctx = SessionContext::new();
        let int = |name: &str| Field::new(name, DataType::Int64, false);
        let provider = CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .create(CreateTableOptions {
            table_name: "reordered_overwrite".to_string(),
            schema: Arc::new(Schema::new(vec![int("id"), int("v"), int("n")])),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: data_dir.to_string_lossy().to_string(),
            partition_column: None,
            vortex_config: VortexConfig {
                sort_columns: vec!["n".to_string()],
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create table");

        let reordered = Arc::new(Schema::new(vec![
            int("v"),
            int("id"),
            Field::new("n", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&reordered),
            vec![
                Arc::new(Int64Array::from(vec![7, 7, 8])),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["9", "9", "10"])),
            ],
        )
        .expect("batch");
        let prepared = provider
            .begin_overwrite(
                Box::pin(RecordBatchStreamAdapter::new(
                    reordered,
                    futures::stream::iter(vec![Ok(batch)]),
                )),
                1,
            )
            .await
            .expect("begin_overwrite");
        prepared.apply_owned_txn().await.expect("apply_owned_txn");
        prepared.finish().await.expect("finish");

        let batches = ctx
            .read_table(Arc::new(provider))
            .expect("read the table")
            .collect()
            .await
            .expect("collect");
        let mut rows: Vec<[i64; 3]> = batches
            .iter()
            .flat_map(|batch| {
                let column = |i: usize| batch.column(i).as_primitive::<Int64Type>().values();
                (0..batch.num_rows())
                    .map(|row| [column(0)[row], column(1)[row], column(2)[row]])
                    .collect::<Vec<_>>()
            })
            .collect();
        rows.sort_unstable();
        assert_eq!(rows, [[1, 7, 9], [2, 7, 9], [3, 8, 10]]);
    }

    /// A replace that waits while the table gains a column writes that column's
    /// values.
    #[tokio::test]
    async fn an_overwrite_that_waits_for_a_schema_change_keeps_the_new_column() {
        use arrow::array::AsArray;
        use arrow::datatypes::Int64Type;
        use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};

        let (_temp_dir, table) = setup_sorted(vec!["id".to_string()]).await;
        let table = Arc::new(table);
        let stored = table.table_schema();
        let mut fields: Vec<_> = stored.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("added", DataType::Int64, true)));
        let widened = Arc::new(Schema::new(fields));
        let SchemaEvolution::Widening(plan) = classify(
            &stored,
            &widened,
            &EvolutionContext {
                constraint_columns: &[],
            },
        ) else {
            panic!("an added nullable column is a widening");
        };
        let batch = RecordBatch::try_new(
            Arc::clone(&widened),
            vec![
                Arc::new(Int64Array::from(vec![2, 1])),
                Arc::new(Int64Array::from(vec![20, 10])),
            ],
        )
        .expect("batch");

        let held = table.write_lock_arc().lock_owned().await;
        let mut evolve = std::pin::pin!(table.evolve_schema_live(&plan));
        assert!(futures::poll!(&mut evolve).is_pending());
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let mut overwrite = std::pin::pin!(table.begin_overwrite(
            Box::pin(RecordBatchStreamAdapter::new(
                widened,
                futures::stream::iter(vec![Ok(batch)]),
            )),
            1,
        ));
        assert!(futures::poll!(&mut overwrite).is_pending());
        drop(held);
        let (evolved, prepared) = futures::join!(evolve, overwrite);
        evolved.expect("the schema change");
        let prepared = prepared.expect("begin_overwrite");
        prepared.apply_owned_txn().await.expect("apply_owned_txn");
        prepared.finish().await.expect("finish");

        let batches = SessionContext::new()
            .read_table(Arc::clone(&table) as _)
            .expect("read the table")
            .collect()
            .await
            .expect("collect");
        let mut rows: Vec<(i64, Option<i64>)> = batches
            .iter()
            .flat_map(|batch| {
                let column = |name: &str| {
                    batch
                        .column_by_name(name)
                        .expect("the column")
                        .as_primitive::<Int64Type>()
                        .clone()
                };
                let (id, added) = (column("id"), column("added"));
                (0..batch.num_rows())
                    .map(|row| (id.value(row), added.iter().nth(row).flatten()))
                    .collect::<Vec<_>>()
            })
            .collect();
        rows.sort_unstable();
        assert_eq!(rows, [(1, Some(10)), (2, Some(20))]);
    }

    /// A sorted whole-table replace must emit ONE sequence of files.
    ///
    /// Ordering the stream is not enough by itself: the encode fan-out is
    /// decided by the write policy, not by the shard count the caller passes.
    /// Under a `Sized` policy the sorted stream is re-sharded round-robin and
    /// every output file ends up spanning the whole key range — the layout the
    /// sort exists to avoid, and one a scan cannot prune.
    #[tokio::test]
    async fn sorted_overwrite_writes_one_sequence_of_files() {
        let (_dir, provider) = setup_sorted(vec!["id".to_string()]).await;
        let (_stream, shards, policy) = provider
            .sort_overwrite_input(id_stream(&[3, 1, 2]), 8)
            .expect("sorted overwrite input");
        assert_eq!(shards, 1, "a sorted replace must not fan its encode out");
        assert_eq!(
            policy.fan_out,
            crate::provider::table::EncodeFanOut::Serial,
            "the policy is what the writer honours, not the shard count"
        );
    }

    /// A sorted replace arrives as one stream and is dealt over the session's
    /// partitions to sort in parallel, then merged. Draining what it returns
    /// must give every input row exactly once, in one ascending order, however
    /// many batches the source sends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sorted_overwrite_input_returns_every_row_in_one_order() {
        use futures::TryStreamExt;
        let (_dir, provider) = setup_sorted(vec!["id".to_string()]).await;
        // 60 batches of scrambled ids: more batches than partitions, so every
        // partition gets several and the merge sees them all.
        let n = 60_000_i64;
        let ids: Vec<i64> = (0..n).map(|i| (i * 7_919) % n).collect();
        let batches: Vec<Result<RecordBatch, DataFusionError>> = ids
            .chunks(1_000)
            .map(|chunk| {
                Ok(RecordBatch::try_new(
                    test_schema(),
                    vec![Arc::new(Int64Array::from(chunk.to_vec()))],
                )
                .expect("batch"))
            })
            .collect();
        let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            test_schema(),
            futures::stream::iter(batches),
        ));
        let (stream, _shards, _policy) = provider
            .sort_overwrite_input(input, 8)
            .expect("sorted overwrite input");
        let out: Vec<RecordBatch> = stream.try_collect().await.expect("drain");
        let got: Vec<i64> = out
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64 ids")
                    .values()
                    .to_vec()
            })
            .collect();
        assert!(
            got == (0..n).collect::<Vec<_>>(),
            "a sorted replace must return every id once, ascending"
        );
    }

    /// An unsorted replace keeps the fan-out it was given: nothing about its
    /// output order is load-bearing, so serializing it would only cost encode
    /// throughput.
    #[tokio::test]
    async fn unsorted_overwrite_keeps_its_fan_out() {
        let (_dir, provider) = setup_sorted(vec![]).await;
        let (_stream, shards, policy) = provider
            .sort_overwrite_input(id_stream(&[3, 1, 2]), 8)
            .expect("unsorted overwrite input");
        assert_eq!(shards, 8);
        assert_eq!(policy.fan_out, crate::provider::table::EncodeFanOut::Sized);
    }

    /// Every id the table currently serves, sorted. Reads through a fresh
    /// `SessionContext` so nothing about the plan is cached between calls.
    async fn scan_ids(provider: &CayenneTableProvider) -> Vec<i64> {
        let ctx = SessionContext::new();
        let batches = ctx
            .read_table(Arc::new(provider.clone_for_write()))
            .expect("read_table")
            .collect()
            .await
            .expect("scan");
        let mut ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64 ids")
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Run a whole overwrite through the single-partition lifecycle.
    async fn overwrite(provider: &CayenneTableProvider, ids: &[i64]) {
        let prepared = provider
            .begin_overwrite(id_stream(ids), 1)
            .await
            .expect("begin_overwrite");
        prepared.apply_owned_txn().await.expect("apply_owned_txn");
        prepared.finish().await.expect("finish");
    }

    async fn inline_row_count(catalog: &CayenneCatalog, provider: &CayenneTableProvider) -> i64 {
        catalog
            .get_inlined_data_count(provider.table_id())
            .await
            .expect("get_inlined_data_count")
    }

    /// The window scan must return one of the two COMPLETE row sets. Anything
    /// else — above all an empty table — is silent data loss.
    fn assert_complete(observed: &[i64], old: &[i64], new: &[i64], context: &str) {
        // Row counts, not the sets themselves: one of these is deliberately
        // larger than the inline-admission cap, and dumping it buries the failure.
        let shape = |ids: &[i64]| match (ids.first(), ids.last()) {
            (Some(first), Some(last)) => format!("{} row(s) {first}..={last}", ids.len()),
            _ => "0 row(s)".to_string(),
        };
        assert!(
            !observed.is_empty(),
            "{context}: a scan between an overwrite's commit and its publish returned ZERO rows; \
             expected either the complete pre-overwrite set ({}) or the complete post-overwrite \
             set ({})",
            shape(old),
            shape(new)
        );
        assert!(
            observed == old || observed == new,
            "{context}: a scan between an overwrite's commit and its publish returned {}, which \
             is neither the complete pre-overwrite set ({}) nor the complete post-overwrite set ({})",
            shape(observed),
            shape(old),
            shape(new)
        );
    }

    /// A small overwrite lands in the metastore instead of writing tiny Vortex
    /// files, and each refresh REPLACES the previous corpus rather than adding to
    /// it — in the catalog and in what a scan returns.
    #[tokio::test]
    async fn small_overwrite_is_inlined_and_replaced() {
        let (_tmp, catalog, tables) = setup(1).await;
        let provider = &tables[0];

        overwrite(provider, &[1, 2, 3, 4, 5]).await;
        assert_eq!(
            inline_row_count(&catalog, provider).await,
            5,
            "a small whole-table replace must inline rather than write Vortex files"
        );
        assert_eq!(scan_ids(provider).await, vec![1, 2, 3, 4, 5]);

        overwrite(provider, &[7, 8]).await;
        assert_eq!(
            inline_row_count(&catalog, provider).await,
            2,
            "each refresh replaces the inline corpus rather than appending to it"
        );
        assert_eq!(
            scan_ids(provider).await,
            vec![7, 8],
            "a survivor of the previous corpus here is silent data corruption"
        );

        // An empty refresh empties the table and leaves nothing inline behind.
        let prepared = provider
            .begin_overwrite(id_stream(&[]), 1)
            .await
            .expect("begin_overwrite");
        prepared.apply_owned_txn().await.expect("apply_owned_txn");
        prepared.finish().await.expect("finish");
        assert_eq!(inline_row_count(&catalog, provider).await, 0);
        assert_eq!(scan_ids(provider).await, Vec::<i64>::new());
    }

    /// Regression for the partition children of a partitioned dataset: they must
    /// never inline, however small the refresh.
    ///
    /// A child carries `partition_column: None` — the partition-column rule reads
    /// the *table's* own metadata, and a partition is not itself partitioned — so
    /// that rule alone leaves every child admissible. But the children share one
    /// `CayenneContext` and therefore its single `try_acquire`-only admission
    /// slot, and they overwrite concurrently under one routing demux, so exactly
    /// one of them would take the slot and inline while its siblings wrote Vortex
    /// files: a whole-table replace split across both tiers, with the inlined
    /// partition decided by whichever task reached admission first. The
    /// coupled-writer flag is what actually bars them.
    ///
    /// The contrast half of this test is the point — both tables run the same
    /// refresh through the same caps on the same catalog, so a failure here is the
    /// flag no longer being consulted, not inlining having been switched off.
    #[tokio::test]
    async fn partition_child_overwrite_is_never_inlined() {
        let (tmp, catalog, tables) = setup(1).await;
        let ordinary = &tables[0];

        let ctx = SessionContext::new();
        let child_context = CayenneContext::new_for_partition_child(
            &VortexConfig::default(),
            ctx.runtime_env(),
            "partitioned_parent",
        );
        assert!(
            child_context.is_coupled_writer(),
            "the partition-child context must be marked coupled — the bar below reads this flag"
        );
        let child = CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_context(child_context)
        .create(CreateTableOptions {
            table_name: "partitioned_parent_p0".to_string(),
            schema: test_schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: tmp.path().join("data").to_string_lossy().to_string(),
            // Exactly how the partition creators build a child: a partition is not
            // itself partitioned, so the partition-column rule cannot see this.
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create partition child table");

        overwrite(&child, &[1, 2, 3, 4, 5]).await;
        assert_eq!(
            inline_row_count(&catalog, &child).await,
            0,
            "a partition child must write Vortex files, not inline: its siblings share one \
             admission slot, so an inlined child leaves the replace split across both tiers with \
             the inlined partition picked by a race"
        );
        assert_eq!(
            scan_ids(&child).await,
            vec![1, 2, 3, 4, 5],
            "taking the Vortex path must still serve the whole replacement set"
        );

        // Same refresh, same caps, same catalog — only the coupled-writer flag differs.
        overwrite(ordinary, &[1, 2, 3, 4, 5]).await;
        assert_eq!(
            inline_row_count(&catalog, ordinary).await,
            5,
            "an unpartitioned table on the same caps must still inline — otherwise this test \
             would pass with inlining disabled outright"
        );
    }

    /// The acceptance test for the commit/publish gap: an inlined overwrite of an
    /// already-inlined table, scanned from inside the gap with a cold inline
    /// cache. Fails (zero rows) without the pre-commit visibility publish in
    /// `begin_overwrite`.
    #[tokio::test]
    async fn scan_between_commit_and_publish_sees_a_complete_table() {
        let (_tmp, catalog, tables) = setup(1).await;
        let provider = &tables[0];

        // Pre-state: inlined, so the snapshot directory this scan will read is
        // EMPTY and the inline corpus is the table's entire contents.
        overwrite(provider, &[1, 2, 3, 4, 5]).await;
        assert_eq!(inline_row_count(&catalog, provider).await, 5);
        assert_eq!(scan_ids(provider).await, vec![1, 2, 3, 4, 5]);

        let prepared = provider
            .begin_overwrite(id_stream(&[7, 8]), 1)
            .await
            .expect("begin_overwrite");
        prepared.apply_owned_txn().await.expect("apply_owned_txn");

        // The gap is only observable when the inline read reaches the metastore.
        // A provider that has served a scan holds a generation-current view and
        // answers from it; a freshly opened one does not. Reproduce the latter —
        // it is what any restart, and any structural cache invalidation, leaves
        // behind — without disturbing the generation, epoch, watermark or counts.
        provider.drop_inlined_cache_for_test();

        let in_window = scan_ids(provider).await;
        assert_complete(&in_window, &[1, 2, 3, 4, 5], &[7, 8], "inlined overwrite");

        prepared.finish().await.expect("finish");
        assert_eq!(scan_ids(provider).await, vec![7, 8]);
    }

    /// The same gap for an overwrite that does NOT inline. Its transaction clears
    /// the inline corpus and puts nothing back, so a rebuild inside the gap sees
    /// an empty corpus; paired with the pre-overwrite snapshot's empty directory
    /// that is again an empty table. Fails without the pre-commit cache warm in
    /// `begin_overwrite`.
    #[tokio::test]
    async fn scan_between_commit_and_publish_of_a_file_backed_overwrite() {
        let (_tmp, catalog, tables) = setup(1).await;
        let provider = &tables[0];

        overwrite(provider, &[1, 2, 3]).await;
        assert_eq!(inline_row_count(&catalog, provider).await, 3);
        assert_eq!(scan_ids(provider).await, vec![1, 2, 3]);

        // Cold inline cache going INTO the overwrite — a freshly opened provider
        // that has not yet served a scan. Unlike the inlined case, this one is
        // dropped before `begin_overwrite` rather than after the commit, because
        // the pre-overwrite rows only exist in the catalog until the commit
        // deletes them: memory is the only place they can come from afterwards,
        // so the overwrite has to capture them on the way in. Losing the cache
        // mid-window is not a hazard this has to survive — that only happens on a
        // restart, which also loses the unpublished overwrite, and the reopened
        // provider reads a consistent catalog.
        provider.drop_inlined_cache_for_test();

        // Past the row-count admission cap, so this one writes Vortex files.
        let big: Vec<i64> = (0..2000).collect();
        let prepared = provider
            .begin_overwrite(id_stream(&big), 1)
            .await
            .expect("begin_overwrite");
        prepared.apply_owned_txn().await.expect("apply_owned_txn");

        let in_window = scan_ids(provider).await;
        assert_complete(&in_window, &[1, 2, 3], &big, "file-backed overwrite");

        prepared.finish().await.expect("finish");
        assert_eq!(scan_ids(provider).await, big);
    }

    #[tokio::test]
    async fn committed_overwrite_invalidates_retired_segments_after_cleanup() {
        let (_tmp, _catalog, tables) = setup(1).await;
        let provider = &tables[0];
        let old: Vec<i64> = (0..2_000).collect();
        overwrite(provider, &old).await;
        assert_eq!(scan_ids(provider).await, old);

        let old_cache_entries = provider
            .context()
            .file_format()
            .segment_cache_entry_count()
            .await
            .expect("the file-backed test enables the segment cache");
        assert!(
            old_cache_entries > 0,
            "the old snapshot scan must populate the cache"
        );
        let old_snapshot = provider.get_current_snapshot_id();

        let rollback_rows: Vec<i64> = (2_000..4_000).collect();
        let rolled_back = provider
            .begin_overwrite(id_stream(&rollback_rows), 1)
            .await
            .expect("begin rolled-back overwrite");
        rolled_back.rollback().await.expect("rollback overwrite");
        assert_eq!(
            provider
                .context()
                .file_format()
                .segment_cache_entry_count()
                .await,
            Some(old_cache_entries),
            "rolling back an unpublished overwrite must not invalidate live inputs"
        );

        let new: Vec<i64> = (4_000..6_000).collect();
        let prepared = provider
            .begin_overwrite(id_stream(&new), 1)
            .await
            .expect("begin committed overwrite");
        prepared.apply_owned_txn().await.expect("commit overwrite");
        assert_eq!(
            provider
                .context()
                .file_format()
                .segment_cache_entry_count()
                .await,
            Some(old_cache_entries),
            "the catalog commit alone must not invalidate a snapshot an in-flight scan can still use"
        );

        prepared.finish().await.expect("publish overwrite");
        provider
            .drain_in_flight_maintenance()
            .await
            .expect("drain post-overwrite maintenance");
        assert_eq!(scan_ids(provider).await, new);
        let entries_before_cleanup = provider
            .context()
            .file_format()
            .segment_cache_entry_count()
            .await
            .expect("segment cache remains enabled");
        assert!(
            entries_before_cleanup > old_cache_entries,
            "scanning the replacement must cache live segments alongside the retired snapshot"
        );

        let current_snapshot = provider.get_current_snapshot_id();
        provider
            .cleanup_old_snapshots_with_protected_now_for_test(
                &current_snapshot,
                HashSet::from([old_snapshot]),
            )
            .await
            .expect("protected cleanup pass");
        assert_eq!(
            provider
                .context()
                .file_format()
                .segment_cache_entry_count()
                .await,
            Some(entries_before_cleanup),
            "protected overwrite inputs must remain cached"
        );
        provider
            .cleanup_old_snapshots_with_protected_now_for_test(&current_snapshot, HashSet::new())
            .await
            .expect("cleanup committed retired snapshots after protection is released");
        let entries_after_cleanup = provider
            .context()
            .file_format()
            .segment_cache_entry_count()
            .await
            .expect("segment cache remains enabled");
        assert!(
            entries_after_cleanup > 0 && entries_after_cleanup < entries_before_cleanup,
            "cleanup must remove retired entries while preserving the replacement snapshot cache"
        );
    }

    /// Repeated inline overwrites must not grow the metastore WAL without bound.
    ///
    /// Every inlined refresh writes an Arrow IPC blob straight into the
    /// metastore, and the inline auto-checkpoint is disabled by default
    /// (`wal_autocheckpoint_pages = 0`), so the debounced maintenance tick is the
    /// only thing that ever drains the WAL. A refresh that queues no maintenance
    /// queues no drain either, and a table refreshed on a schedule then
    /// accumulates one un-drained blob per refresh forever.
    /// Asserted as a PLATEAU rather than an absolute size: a drained WAL keeps
    /// reusing the space it reclaims, so its file settles at the high-water mark
    /// of the traffic rather than at any particular byte count, while an
    /// un-drained one grows with the refresh count. Tripling the refreshes and
    /// requiring the file not to double separates the two cleanly.
    #[tokio::test]
    async fn repeated_inline_overwrites_keep_the_wal_bounded() {
        /// Refreshes before the baseline measurement; 3x that many after it.
        const SETTLE_REFRESHES: usize = 16;
        const ROWS: i64 = 1000;

        let (tmp, catalog, tables) = setup(1).await;
        let provider = &tables[0];
        let wal_path = tmp.path().join("cayenne.db-wal");
        let ids: Vec<i64> = (0..ROWS).collect();

        let refresh = async |count: usize| {
            for _ in 0..count {
                overwrite(provider, &ids).await;
                // Drain synchronously so the measurement is the steady state
                // rather than a race with the 100 ms debounce.
                provider
                    .flush_pending_maintenance()
                    .await
                    .expect("flush_pending_maintenance");
            }
            std::fs::metadata(&wal_path).map_or(0, |m| m.len())
        };

        let settled = refresh(SETTLE_REFRESHES).await;
        let after = refresh(SETTLE_REFRESHES * 3).await;
        assert_eq!(inline_row_count(&catalog, provider).await, ROWS);

        assert!(
            after <= settled.saturating_mul(2),
            "the metastore WAL grew from {settled} to {after} bytes when the refresh count \
             tripled; with the inline auto-checkpoint off, a WAL that tracks the refresh count \
             means the overwrite never scheduled a drain"
        );
    }

    /// The partitioned shape: the coordinator commits every partition in ONE
    /// transaction and only then publishes them one at a time, so the gap spans
    /// all of them and each partition sits in it for a different span. Every
    /// partition must still read as a complete table throughout.
    #[tokio::test]
    async fn cross_partition_overwrite_window_sees_complete_partitions() {
        const PARTITIONS: usize = 3;
        let (_tmp, catalog, tables) = setup(PARTITIONS).await;

        let old_ids: Vec<Vec<i64>> = (0..PARTITIONS)
            .map(|p| {
                let base = i64::try_from(p).expect("partition index fits i64") * 100;
                vec![base + 1, base + 2]
            })
            .collect();
        let new_ids: Vec<Vec<i64>> = (0..PARTITIONS)
            .map(|p| {
                let base = i64::try_from(p).expect("partition index fits i64") * 100;
                vec![base + 7, base + 8, base + 9]
            })
            .collect();

        for (provider, ids) in tables.iter().zip(&old_ids) {
            overwrite(provider, ids).await;
            assert_eq!(inline_row_count(&catalog, provider).await, 2);
        }

        let mut prepared: Vec<PreparedOverwrite> = Vec::with_capacity(PARTITIONS);
        for (provider, ids) in tables.iter().zip(&new_ids) {
            prepared.push(
                provider
                    .begin_overwrite(id_stream(ids), 1)
                    .await
                    .expect("begin_overwrite"),
            );
        }

        // One shared transaction: every partition's pointer flip is atomic with
        // every other's, and none of them has published yet.
        let mut txn = catalog
            .begin_transaction()
            .await
            .expect("begin_transaction");
        for prep in &prepared {
            prep.apply_in_txn(&catalog, &mut *txn)
                .await
                .expect("apply_in_txn");
        }
        txn.commit().await.expect("shared txn commit");

        for provider in &tables {
            provider.drop_inlined_cache_for_test();
        }

        // Publish one partition at a time, re-reading every partition after each
        // step: the partitions behind the cursor are published, the ones ahead are
        // still in the gap, and all of them must read complete.
        for published in 0..=PARTITIONS {
            for (p, provider) in tables.iter().enumerate() {
                let observed = scan_ids(provider).await;
                assert_complete(
                    &observed,
                    &old_ids[p],
                    &new_ids[p],
                    &format!("partition {p} with {published} partition(s) published"),
                );
                if p < published {
                    assert_eq!(
                        observed, new_ids[p],
                        "partition {p} must serve its replacement rows once published"
                    );
                }
            }
            if published < PARTITIONS {
                prepared.remove(0).finish().await.expect("finish");
            }
        }

        for (p, provider) in tables.iter().enumerate() {
            assert_eq!(scan_ids(provider).await, new_ids[p]);
        }
    }
}
