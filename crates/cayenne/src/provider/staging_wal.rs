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

//! Staging Write-Ahead Log (WAL) for crash-safe staged appends.
//!
//! When a Cayenne table performs a staged append, data files are first written
//! to a `_staging/` directory and then moved to the target snapshot. The target
//! can be either the active snapshot or a protected snapshot that is published
//! later. The move is **not** atomic as a batch (individual renames are atomic
//! on local FS, but the loop over files is not).
//!
//! The staging WAL bridges this gap:
//!
//! 1. After all data files are written to `_staging/`, a `_wal.json` file is
//!    created that records which files need to be moved and to which snapshot.
//! 2. The files are then moved to the snapshot directory.
//! 3. On success, the WAL file is removed.
//!
//! If the process crashes during step 2, the WAL file survives and is detected
//! on the next table open or write attempt, alerting the operator to a potentially inconsistent
//! state.
//!
//! # Two-phase commit lifecycle
//!
//! For cross-partition coordination (issue #10125), the staged-append surface is
//! split into a three-phase lifecycle:
//!
//! - [`CayenneStagedAppend::prepare`] writes the staging WAL and returns a
//!   [`PreparedStagedAppend`] receipt.
//! - [`PreparedStagedAppend::apply_under_barrier`] performs the file move,
//!   WAL removal, and listing-table refresh that make the staged rows visible.
//!   For single-partition use the receipt acquires the listing-table write lock
//!   itself; the cross-partition coordinator (future work) will own the lock
//!   externally.
//! - [`PreparedStagedAppend::apply_in_txn`] is reserved for the overwrite path,
//!   where the visibility flip is a catalog pointer mutation inside a shared
//!   [`crate::metastore::MetastoreTransaction`]. For the append lifecycle it is
//!   a no-op.
//! - [`PreparedStagedAppend::finish`] completes the typestate transition and
//!   returns the row count.
//!
//! The legacy one-shot [`CayenneStagedAppend::commit`] is reimplemented in terms
//! of this lifecycle and remains observably identical to the previous behavior.

use super::PartitionedWal;
use super::Result;
use super::column_stats::ColumnStatsAccumulator;
use super::constants::{STAGING_DIR_NAME, STAGING_WAL_FILENAME, STAGING_WAL_TMP_FILENAME};
use super::maintenance::OutstandingLiveRowsDelta;
use super::on_conflict::{PostValidationState, PreparedOnConflictDeletionPublish};
use super::table::{CayenneTableProvider, PreparedAppendSnapshotPublish};
use super::uncommitted_files::DiscardedFinalKeyWrite;
use crate::metadata::SnapshotFile;
use crate::metastore::MetastoreTransaction;
use crate::provider::{Error, InternalSnafu};
use arrow::record_batch::RecordBatch;
use datafusion::execution::SendableRecordBatchStream;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectStorePath;
use snafu::ensure;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::OwnedMutexGuard;

/// The message of the error a staged append gets on a table in the
/// object-native location
/// ([`CayenneTableProvider::begin_deferred_snapshot_append`]).
const STAGED_APPEND_IN_OBJECT_NATIVE_LOCATION: &str = "A staged append was begun on a table in the object-native location, which never stages, copies or moves data files, so the append was refused and nothing was written";

/// Coordinates staged writes and the staging WAL lifecycle for a Cayenne table.
///
/// This struct supports two usage patterns:
/// - One-shot orchestration via `finalize_staged_write`
/// - Two-phase commit via [`CayenneStagedAppend::prepare`] →
///   [`PreparedStagedAppend::apply_under_barrier`] → [`PreparedStagedAppend::finish`].
///   The two-phase API is what the cross-partition coordinator uses; for single-partition
///   callers it is equivalent to [`CayenneStagedAppend::commit`].
///
/// `begin_staged_append` returns this handle after writing data into `_staging/`
/// so external consumers can synchronize writes and call `commit` only when ready.
pub struct CayenneStagedAppend {
    table: CayenneTableProvider,
    write_guard: Option<OwnedMutexGuard<()>>,
    staging_snapshot_id: String,
    source_snapshot_id: Option<String>,
    target_snapshot_id: String,
    target_kind: StagingWalTargetKind,
    row_count: u64,
    /// The append's write at final keys, until [`Self::prepare`] hands it to the
    /// prepared append; dropped with this handle, it ends the write.
    final_key_write: Option<super::uncommitted_files::FinalKeyWriteGuard>,
    /// The append's admission as a write of its table, held until it commits
    /// or is dropped (see [`super::hand_over`]); `None` for an append that is
    /// part of a write holding one.
    permit: Option<super::hand_over::WritePermit>,
    /// The statistics of the rows it staged, recorded once they are visible;
    /// `None` for an append whose write records its own.
    statistics: Option<Arc<ColumnStatsAccumulator>>,
}

impl std::fmt::Debug for CayenneStagedAppend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneStagedAppend")
            .field("table", &self.table.table_name())
            .field("has_write_guard", &self.write_guard.is_some())
            .field("staging_snapshot_id", &self.staging_snapshot_id)
            .field("source_snapshot_id", &self.source_snapshot_id)
            .field("target_snapshot_id", &self.target_snapshot_id)
            .field("target_kind", &self.target_kind)
            .field("row_count", &self.row_count)
            .field("writes_at_final_keys", &self.final_key_write.is_some())
            .field("admitted", &self.permit.is_some())
            .field("has_statistics", &self.statistics.is_some())
            .finish()
    }
}

/// RAII guard for the in-flight staging-append registration taken out at the
/// start of [`CayenneStagedAppend::prepare`].
///
/// `prepare` must register the append as in-flight BEFORE awaiting the WAL write
/// so a concurrent recovery pass cannot treat the not-yet-durable WAL as a crash
/// leftover. If that `await` is cancelled (the `prepare` future is dropped),
/// neither the method's error path nor [`PreparedStagedAppend`]'s `Drop` runs —
/// so without this guard the registration would leak forever, permanently
/// blocking compaction (`has_inflight_staging_appends`) and skewing recovery
/// cleanup. The guard unregisters on drop and is [disarmed](Self::disarm) once a
/// `PreparedStagedAppend` has taken over the registration (its own `Drop` then
/// owns the unregister).
struct InflightStagingAppendGuard<'a> {
    table: &'a CayenneTableProvider,
    staging_snapshot_id: &'a str,
    armed: bool,
}

impl<'a> InflightStagingAppendGuard<'a> {
    /// Register `staging_snapshot_id` as in-flight and return an armed guard.
    fn register(table: &'a CayenneTableProvider, staging_snapshot_id: &'a str) -> Self {
        table.register_inflight_staging_append(staging_snapshot_id);
        Self {
            table,
            staging_snapshot_id,
            armed: true,
        }
    }

    /// Hand the registration off to a constructed `PreparedStagedAppend` so the
    /// guard no longer unregisters on drop.
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for InflightStagingAppendGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.table
                .unregister_inflight_staging_append(self.staging_snapshot_id);
        }
    }
}

impl CayenneStagedAppend {
    pub(crate) fn from_staged_append_in(
        table: CayenneTableProvider,
        write_guard: Option<OwnedMutexGuard<()>>,
        staging_snapshot_id: String,
        row_count: u64,
    ) -> Self {
        // An append at its final keys commits to the snapshot it wrote into, or
        // to one a compaction rewrite published in its place while it wrote
        // (`PreparedStagedAppend::snapshot_to_commit_into`).
        let target_snapshot_id = table
            .uncommitted_files()
            .final_key_directory(&staging_snapshot_id)
            .unwrap_or_else(|| table.get_current_snapshot_id());
        Self {
            table,
            write_guard,
            staging_snapshot_id,
            source_snapshot_id: None,
            target_snapshot_id,
            target_kind: StagingWalTargetKind::CurrentSnapshot,
            row_count,
            final_key_write: None,
            permit: None,
            statistics: None,
        }
    }

    pub(crate) fn from_staged_append_to_snapshot(
        table: CayenneTableProvider,
        write_guard: Option<OwnedMutexGuard<()>>,
        staging_snapshot_id: String,
        source_snapshot_id: String,
        target_snapshot_id: String,
        target_kind: StagingWalTargetKind,
        row_count: u64,
    ) -> Self {
        Self {
            table,
            write_guard,
            staging_snapshot_id,
            source_snapshot_id: Some(source_snapshot_id),
            target_snapshot_id,
            target_kind,
            row_count,
            final_key_write: None,
            permit: None,
            statistics: None,
        }
    }

    /// Records `statistics`, the staged rows' statistics, in the table's
    /// statistics once the append makes them visible.
    #[must_use]
    pub(crate) fn with_statistics(mut self, statistics: Arc<ColumnStatsAccumulator>) -> Self {
        self.statistics = Some(statistics);
        self
    }

    /// Holds the append's write at final keys (its guard from
    /// [`CayenneTableProvider::begin_append_into_current_snapshot`] or
    /// [`CayenneTableProvider::begin_append_into_new_snapshot`]), so that
    /// dropping this handle before it is prepared or finalized ends the write
    /// rather than leaving it to block compaction of its snapshot.
    #[must_use]
    pub(crate) fn holding_final_key_write(
        mut self,
        write: Option<super::uncommitted_files::FinalKeyWriteGuard>,
    ) -> Self {
        self.final_key_write = write;
        self
    }

    /// Holds the append's admission as a write of its table until it commits or
    /// is dropped, for an append that is a write of its own.
    #[must_use]
    pub(crate) fn holding_permit(mut self, permit: super::hand_over::WritePermit) -> Self {
        self.permit = Some(permit);
        self
    }

    /// Returns the number of rows staged for commit.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// Returns the local filesystem path to this append's staging WAL.
    #[must_use]
    pub fn staging_wal_path(&self) -> std::path::PathBuf {
        self.table
            .staging_wal_path_for_recovery_for(&self.staging_snapshot_id)
    }

    /// Writes the staging WAL for the current `_staging/` files.
    ///
    /// # Errors
    ///
    /// Returns an error if writing the WAL file fails.
    pub async fn write_wal(&self) -> Result<()> {
        if self.target_kind == StagingWalTargetKind::CurrentSnapshot {
            self.table
                .write_staging_wal_for(&self.staging_snapshot_id)
                .await
        } else {
            self.table
                .write_staging_wal_for_target(
                    &self.staging_snapshot_id,
                    &self.target_snapshot_id,
                    self.target_kind,
                )
                .await
        }
    }

    async fn stage_lookup_runs(&self) -> Result<Vec<crate::metadata::IndexRunRecord>> {
        self.table
            .stage_final_key_lookup_runs(&self.staging_snapshot_id)
            .await
    }

    async fn move_staged_files_with_lookup_runs(
        &self,
        lookup_runs: &[crate::metadata::IndexRunRecord],
    ) -> Result<()> {
        let target = if self.target_kind == StagingWalTargetKind::CurrentSnapshot {
            self.table.get_current_snapshot_id()
        } else {
            self.target_snapshot_id.clone()
        };
        self.table
            .move_staged_files_to_snapshot(
                &self.staging_snapshot_id,
                &target,
                self.target_kind,
                lookup_runs,
            )
            .await
    }

    /// Removes the staging WAL after a successful move.
    ///
    /// # Errors
    ///
    /// Returns an error if removing the WAL file fails.
    pub async fn remove_wal(&self) -> Result<()> {
        self.table
            .remove_staging_wal_for(&self.staging_snapshot_id)
            .await
    }

    /// Publishes current snapshot file changes so newly committed files become visible.
    ///
    pub async fn refresh_listing_table(&self) {
        self.table.publish_current_snapshot_files_changed().await;
    }

    /// Executes the full WAL finalize sequence in order.
    ///
    /// # Errors
    ///
    /// Returns an error if any fallible step in the finalize sequence (write WAL, move files,
    /// or remove WAL) fails.
    pub async fn finalize_staged_write(&self) -> Result<()> {
        use super::table::record_cayenne_write_phase;

        // Carve the single `publish` phase into its four cost centers so the
        // metastore WAL, lock contention, object-store moves, and final commit can
        // be attributed separately. Under concurrent writes the `publish_lock_wait`
        // bucket (acquiring the visibility lock + listing fence) is the one that
        // grows: publishes serialize across the table, so a high lock-wait vs a
        // high move/commit distinguishes lock-bound from work-bound finalization.
        // Before the WAL: recovery rolls a staged append forward once its WAL is
        // written, so a participant that cannot prepare fails the write while
        // nothing names its files. Also before the locks: the slow part of the
        // index's commit must not hold readers or this table's other writers
        // back. Dropped, and so abandoned, if a step below fails. Empty inside
        // a held change, whose owner suspends the slot.
        let publication = super::publication::prepare(self.table.publication_slot()).await?;

        let wal_start = Instant::now();
        self.write_wal().await?;
        record_cayenne_write_phase(self.table.table_name(), "publish_wal_write", wal_start);

        // The appended files' digests, hashed before the locks scans also take
        // and recorded below before the append is acknowledged.
        let staged_digests = if self.target_kind == StagingWalTargetKind::CurrentSnapshot {
            self.table
                .hash_staged_plain_append(&self.staging_snapshot_id)
                .await
        } else {
            Vec::new()
        };

        let lookup_runs = self.stage_lookup_runs().await?;

        let lock_start = Instant::now();
        let visibility_guard = self.table.visibility_lock_arc().lock_owned().await;
        let fence = self.table.lock_listing_fence_write_owned().await;
        record_cayenne_write_phase(self.table.table_name(), "publish_lock_wait", lock_start);
        let moved_into = self.table.get_current_snapshot_id();

        // Whether the move renames files rather than naming files already at
        // their final keys.
        let renames_files = !self.table.data_in_object_native_location()
            && !self.table.write_is_at_final_keys(&self.staging_snapshot_id);
        let move_start = Instant::now();
        self.move_staged_files_with_lookup_runs(&lookup_runs)
            .await?;
        record_cayenne_write_phase(self.table.table_name(), "publish_move_files", move_start);

        let commit_start = Instant::now();
        self.remove_wal().await?;
        if crate::catalog::held_changes().is_some() {
            // Outside the object-native location the move renamed the files
            // into the current snapshot's directory, and nothing renames them
            // back if the held change is dropped, so it keeps the unknown-
            // outcome mark and the table reloads from what committed.
            if renames_files && let Some(count) = crate::catalog::HeldChanges::count_hold() {
                std::mem::forget(count);
            }
            // The move's catalog change is held for the scope's owner, so the
            // files are not committed yet: they become visible only once the
            // owner commits it, under the publish fences the owner then holds.
            drop(fence);
            drop(visibility_guard);
            record_cayenne_write_phase(self.table.table_name(), "publish_commit", commit_start);
            let table = self.table.clone_for_write();
            self.table
                .publish_when_committed(async move {
                    let visibility_guard = table.visibility_for_publish().await;
                    let fence = table.listing_fence_for_publish().await;
                    table.publish_current_snapshot_files_changed_under_held_fence();
                    table.mark_maintained_aggregates_stale();
                    drop(fence);
                    drop(visibility_guard);
                    // The owner runs this publish with the table's scans
                    // fenced, so the digests are recorded after it lets go of
                    // the write lock, as a write of their own.
                    tokio::spawn(async move {
                        let _write = table.write_lock().lock().await;
                        record_staged_append_digests(&table, &moved_into, staged_digests).await;
                    });
                })
                .await;
            return Ok(());
        }
        self.table
            .publish_current_snapshot_files_changed_under_held_fence();
        self.table.mark_maintained_aggregates_stale();
        // Still under the fence: no scan sees the appended files before the
        // state the write filled outside the table is published with them.
        super::publication::publish(self.table.table_name(), publication).await;
        record_cayenne_write_phase(self.table.table_name(), "publish_commit", commit_start);
        drop(fence);
        drop(visibility_guard);

        record_staged_append_digests(&self.table, &moved_into, staged_digests).await;
        Ok(())
    }

    /// Commits the staged append, making the new rows visible to readers.
    ///
    /// Equivalent to [`Self::prepare`] → [`PreparedStagedAppend::apply_under_barrier`]
    /// → [`PreparedStagedAppend::finish`], run sequentially. Single-partition
    /// callers should use this; the cross-partition coordinator drives the
    /// three phases explicitly so it can hold a cross-partition barrier across
    /// every prepared partition's `apply_under_barrier` call.
    ///
    /// # Errors
    ///
    /// Returns an error if the finalize sequence fails.
    pub async fn commit(self) -> Result<u64> {
        let prepared = self.prepare().await?;
        prepared.apply_under_barrier().await?;
        prepared.finish().await
    }

    /// Prepare the staged append for commit.
    ///
    /// Writes the staging WAL: a durable record of the intent to move the
    /// already-staged files into the configured target snapshot directory. After this
    /// returns, the caller owns the lifecycle: it must either complete the
    /// commit via [`PreparedStagedAppend::apply_under_barrier`] (and then
    /// [`PreparedStagedAppend::finish`]) or [`PreparedStagedAppend::rollback`]
    /// the receipt. Dropping the receipt without finishing leaves the WAL on
    /// disk and will block subsequent writes via
    /// [`CayenneTableProvider::ensure_no_incomplete_write`].
    ///
    /// # Errors
    ///
    /// Returns an error if writing the staging WAL fails.
    pub async fn prepare(self) -> Result<PreparedStagedAppend> {
        // Empty-table probe (see `maybe_install_warm_pk_caches`): a staged
        // append can be a fresh table's very first write, and its committed
        // keys must land in live caches for the warm-index invariant to hold.
        self.table.maybe_install_warm_pk_caches().await;
        let lookup_runs = self.stage_lookup_runs().await?;
        // Register the in-flight append BEFORE its WAL becomes discoverable on
        // disk. Recovery treats any committed WAL whose id is not in the
        // in-flight set as a crash leftover; writing the WAL first opened a
        // window where a concurrent recovery pass could "recover" — move and
        // delete — an append that was still being prepared.
        //
        // The guard reverts the registration on every early exit that does NOT
        // hand it to a `PreparedStagedAppend`: a WAL-write error AND cancellation
        // of this future mid-`await` (when neither the error path below nor
        // `PreparedStagedAppend::drop` would run, which would otherwise leak the
        // entry forever and permanently block compaction/recovery cleanup). It is
        // disarmed once the receipt is built, handing the unregister to its `Drop`.
        let inflight_guard =
            InflightStagingAppendGuard::register(&self.table, &self.staging_snapshot_id);
        let wal_write = if self.target_kind == StagingWalTargetKind::CurrentSnapshot {
            self.table
                .write_staging_wal_for(&self.staging_snapshot_id)
                .await
        } else {
            self.table
                .write_staging_wal_for_target(
                    &self.staging_snapshot_id,
                    &self.target_snapshot_id,
                    self.target_kind,
                )
                .await
        };
        // On a WAL-write error the `?` returns early here and `inflight_guard`
        // drops, reverting the registration.
        wal_write?;
        // WAL is durable; hand the in-flight registration to the receipt, whose
        // `Drop` now owns the unregister.
        inflight_guard.disarm();
        // Likewise the write at final keys: the receipt's `Drop` ends it.
        if let Some(write) = self.final_key_write {
            write.disarm();
        }
        // Reserved before the rows are published, as a write's claim is.
        let statistics = self
            .statistics
            .map(|statistics| (statistics, self.table.reserve_live_rows_delta()));
        Ok(PreparedStagedAppend {
            table: self.table,
            // Retain the per-table write guard through finalize ONLY for the
            // deferred / protected-snapshot path (the cross-partition coordinator
            // in `begin_deferred_snapshot_append` and the on-conflict deferred
            // publish), which finalizes via `apply_under_held_barrier` and holds
            // the lock across the coordinated commit. A single-table
            // current-snapshot append finalizes via `finish` → `apply_under_barrier`,
            // which takes `write_lock` in `lock_current_snapshot_for_apply` via
            // `acquire_or_share` (an outer UPDATE hold is reused; a local hold
            // that is not in `write_lock_held` would still self-deadlock). Drop
            // the local guard here so the non-UPDATE path can re-acquire, then
            // release when `self` is consumed.
            write_guard: if self.target_kind == StagingWalTargetKind::CurrentSnapshot {
                None
            } else {
                self.write_guard
            },
            staging_snapshot_id: self.staging_snapshot_id,
            source_snapshot_id: self.source_snapshot_id,
            target_snapshot_id: self.target_snapshot_id,
            target_kind: self.target_kind,
            row_count: self.row_count,
            // Default: no incremental IVM feed. The write path attaches captured
            // batches via `set_ivm_feed_batches` only for IVM tables.
            ivm_feed_batches: None,
            prepared_on_conflict: None,
            deferred_manifest: None,
            lookup_runs,
            validated_file_keys: None,
            append_sequence: None,
            overlay: false,
            permit: self.permit,
            statistics,
            published_epoch: parking_lot::Mutex::new(None),
        })
    }

    /// Discards the staged append and removes any staged files.
    ///
    /// # Errors
    ///
    /// Returns an error if clearing the staging directory fails.
    pub async fn rollback(self) -> Result<()> {
        // Hold the per-table write guard until after the staging directory is
        // cleared. Dropping the guard first would let another writer acquire
        // the lock mid-cleanup and transiently observe an `IncompleteWrite`
        // or leftover WAL.
        let _write_guard = self.write_guard;
        self.table
            .clear_staging_snapshot_dir(&self.staging_snapshot_id)
            .await
        // _write_guard drops here, after cleanup completes.
    }
}

/// A staged append that has been [prepared](CayenneStagedAppend::prepare) for
/// commit.
///
/// Holds the staging WAL on disk. Completing the commit is a two-step dance:
///
/// 1. [`Self::apply_under_barrier`] (append path) or [`Self::apply_in_txn`]
///    (overwrite path, future work) performs the visibility flip.
/// 2. [`Self::finish`] returns the row count.
///
/// Dropping a `PreparedStagedAppend` without calling `finish` or `rollback`
/// leaves the staging WAL on disk; the next write attempt will fail at
/// [`CayenneTableProvider::ensure_no_incomplete_write`].
pub struct PreparedStagedAppend {
    table: CayenneTableProvider,
    write_guard: Option<OwnedMutexGuard<()>>,
    staging_snapshot_id: String,
    source_snapshot_id: Option<String>,
    target_snapshot_id: String,
    target_kind: StagingWalTargetKind,
    row_count: u64,
    /// IVM feed: the insert `RecordBatches` captured at Stage A, present ONLY when
    /// this table has a registered maintained aggregate AND the write is
    /// incrementally feedable (set by the write path; `None` for non-IVM tables —
    /// the common case, zero cost — or when the write must fall back to a full
    /// rebuild). Consumed under the publish fence by
    /// [`CayenneTableProvider::feed_staged_ivm_under_fence`]: `Some` feeds the
    /// registry incrementally, `None` marks it stale (if IVM is registered).
    ivm_feed_batches: Option<Arc<Vec<RecordBatch>>>,
    prepared_on_conflict: Option<PreparedOnConflictDeletionPublish>,
    deferred_manifest: Option<Vec<SnapshotFile>>,
    pub(crate) lookup_runs: Vec<crate::metadata::IndexRunRecord>,
    validated_file_keys: Option<super::pk_index::PkDigestSet>,
    append_sequence: Option<i64>,
    /// The target holds only this append's rows and publishes as a protected
    /// snapshot over the unchanged current snapshot, rather than replacing the
    /// current snapshot. See [`CayenneTableProvider::begin_deferred_snapshot_append`].
    overlay: bool,
    /// The append's admission as a write of its table, until the prepared
    /// append drops (see [`super::hand_over`]).
    permit: Option<super::hand_over::WritePermit>,
    /// The staged rows' statistics, with the live-rows claim reserved before
    /// they are published, queued by [`Self::finish`].
    statistics: Option<(Arc<ColumnStatsAccumulator>, OutstandingLiveRowsDelta)>,
    /// The statistics epoch the rows were published in, set under the
    /// listing fence that publishes them.
    published_epoch: parking_lot::Mutex<Option<u64>>,
}

/// Object-store handle, table-level WAL prefix, and canonical backend identity.
pub type PartitionedWalObjectStore = (Arc<dyn object_store::ObjectStore>, ObjectStorePath, String);

impl std::fmt::Debug for PreparedStagedAppend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedStagedAppend")
            .field("table", &self.table.table_name())
            .field("staging_snapshot_id", &self.staging_snapshot_id)
            .field("source_snapshot_id", &self.source_snapshot_id)
            .field("target_snapshot_id", &self.target_snapshot_id)
            .field("target_kind", &self.target_kind)
            .field("row_count", &self.row_count)
            .field("has_write_guard", &self.write_guard.is_some())
            .field("has_ivm_feed", &self.ivm_feed_batches.is_some())
            .field("has_on_conflict", &self.prepared_on_conflict.is_some())
            .field("has_deferred_manifest", &self.deferred_manifest.is_some())
            .field("lookup_run_count", &self.lookup_runs.len())
            .field(
                "has_validated_file_keys",
                &self.validated_file_keys.is_some(),
            )
            .field("append_sequence", &self.append_sequence)
            .field("overlay", &self.overlay)
            .field("admitted", &self.permit.is_some())
            .field("has_statistics", &self.statistics.is_some())
            .field("published_epoch", &*self.published_epoch.lock())
            .finish()
    }
}

impl Drop for PreparedStagedAppend {
    fn drop(&mut self) {
        self.table
            .unregister_inflight_staging_append(&self.staging_snapshot_id);
        // An append at its final keys that ends here without being discarded
        // keeps its files: committed, they are the table's; otherwise they are
        // orphans for the orphan sweep.
        let ended = self
            .table
            .uncommitted_files()
            .discard_final_key_write(&self.staging_snapshot_id);
        // A keyed write into a new protected snapshot recorded its keys in the
        // primary-key cache when it prepared, so that the next write validates
        // against them. Ending uncommitted, those keys are not the table's.
        if self.target_kind == StagingWalTargetKind::ProtectedSnapshot
            && matches!(ended, DiscardedFinalKeyWrite::Uncommitted { .. })
        {
            self.table.clear_cached_pk_keyset();
        }
    }
}

impl PreparedStagedAppend {
    /// Returns the number of rows staged for commit.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// Whether this is a keyed write into a new protected snapshot that wrote
    /// its files at their final keys: it commits once, in one record that names
    /// the files and makes the snapshot live
    /// ([`super::table::CayenneCdcWrite::finish`]).
    pub(crate) fn writes_new_protected_snapshot_at_final_keys(&self) -> bool {
        self.target_kind == StagingWalTargetKind::ProtectedSnapshot
            && self.table.is_final_key_write(&self.staging_snapshot_id)
    }

    /// Whether this write publishes into the current snapshot, which it does
    /// under `write_lock`.
    #[cfg(test)]
    pub(crate) fn publishes_into_current_snapshot(&self) -> bool {
        self.target_kind == StagingWalTargetKind::CurrentSnapshot
    }

    /// The files this write put at their final keys, with their sizes.
    pub(crate) fn final_key_files(&self) -> Vec<(String, u64)> {
        self.table
            .uncommitted_files()
            .files(&self.staging_snapshot_id)
    }

    /// Record that the commit naming this write's final-key files was accepted.
    pub(crate) fn mark_final_key_files_committed(&self) {
        self.table
            .uncommitted_files()
            .mark_final_key_write_committed(&self.staging_snapshot_id);
    }

    /// Feed the maintained-aggregate registry from this write, under the
    /// listing fence the caller holds (see [`Self::apply_under_held_barrier`]).
    pub(crate) fn feed_ivm_under_held_fence(&self) {
        self.table
            .feed_staged_ivm_under_fence(self.ivm_feed_batches.as_ref());
    }

    /// Attach the IVM insert batches captured at Stage A (write path → receipt),
    /// to be fed to the maintained-aggregate registry under the publish fence in
    /// `apply_under_barrier` / `apply_under_held_barrier`. `None` (the default)
    /// means no incremental feed — the registry is marked stale if IVM is
    /// registered, falling queries back to a base scan.
    pub(crate) fn set_ivm_feed_batches(&mut self, batches: Option<Arc<Vec<RecordBatch>>>) {
        self.ivm_feed_batches = batches;
    }

    pub(crate) fn set_prepared_on_conflict(&mut self, prepared: PreparedOnConflictDeletionPublish) {
        self.prepared_on_conflict = Some(prepared);
    }

    pub(crate) fn set_validated_file_keys(&mut self, keys: super::pk_index::PkDigestSet) {
        self.validated_file_keys = Some(keys);
    }

    /// Publish primary-key digests validated while the staged snapshot was private.
    ///
    /// `on_conflict_sequence` is the publish sequence when this append carries a
    /// prepared on-conflict deletion (whose `prepared_on_conflict` was moved out
    /// before publication). It takes precedence because an on-conflict append has
    /// no `append_sequence` — stamping the fallback `0` would let a later
    /// transaction that read these keys miss the conflict (silent lost update).
    pub fn publish_validated_file_keys(&self, on_conflict_sequence: Option<i64>) {
        if let Some(keys) = &self.validated_file_keys {
            // Stamp the appended keys with this append's commit sequence for the
            // per-key optimistic-concurrency check (a transaction that read these
            // keys before the append sees them advance and conflicts).
            if let Some(sequence) = on_conflict_sequence.or(self.append_sequence) {
                self.table.record_file_pk_keys(keys, sequence);
            } else {
                // Neither sequence is available. Stamping the fallback `0` would
                // fail OPEN for per-key OCC — a transaction that read these keys
                // would see stamp 0 <= its begin token and MISS the conflict
                // (silent lost update). Degrade per-key OCC to the per-table
                // fallback, and do it BEFORE publishing the stamp-0 keys: a reader
                // observes the keys only after acquiring the pk_keyset_cache lock
                // that `record_file_pk_keys` releases, and that lock's
                // release/acquire chains after this `Release` store, so any reader
                // that sees a stamp-0 entry is guaranteed to also see degraded and
                // take the per-table fallback (setting the flag after the publish
                // would leave a window where the untrustworthy stamp is trusted).
                self.table.mark_pk_keyset_occ_degraded();
                self.table.record_file_pk_keys(keys, 0);
            }
        }
    }

    /// Remove and return deferred on-conflict publication state from this receipt.
    pub fn take_prepared_on_conflict(&mut self) -> Option<PreparedOnConflictDeletionPublish> {
        self.prepared_on_conflict.take()
    }

    /// Restore deferred on-conflict state after durable-outcome reconciliation.
    pub fn restore_prepared_on_conflict(
        &mut self,
        prepared: Option<PreparedOnConflictDeletionPublish>,
    ) {
        self.prepared_on_conflict = prepared;
    }

    /// Preserve physical deletion files for top-level WAL recovery while
    /// relinquishing process-local cleanup bookkeeping.
    pub fn retain_files_for_wal_recovery(&mut self) {
        if let Some(prepared) = self.prepared_on_conflict.as_mut() {
            prepared.retain_files_for_wal_recovery();
        }
    }

    /// Resolve abort-cleanup ownership after a cancelled shared commit.
    /// Recovery calls this only after the durable snapshot pointer proves the
    /// transaction committed, then verifies every generated delete-file path is
    /// present in the committed catalog payload before disarming cleanup.
    ///
    /// # Errors
    ///
    /// Returns an error if committed deletion metadata cannot be loaded or does
    /// not exactly contain every prepared deletion-vector path.
    pub async fn reconcile_committed_on_conflict_cleanup(&mut self) -> Result<()> {
        let Some(prepared) = self.prepared_on_conflict.as_mut() else {
            return Ok(());
        };
        let committed_paths = self
            .table
            .metadata_catalog()
            .get_table_delete_files(self.table.table_id())
            .await?
            .into_iter()
            .map(|file| file.path)
            .collect::<std::collections::HashSet<_>>();
        if !prepared.mark_catalog_committed_if_paths_match(&committed_paths) {
            return Err(Error::IncompleteWrite {
                table: self.table.table_name().to_string(),
                message: format!(
                    "Catalog committed deferred snapshot '{}', but its prepared deletion-vector files do not exactly match the committed metadata; retaining cleanup ownership and requiring manual recovery",
                    self.target_snapshot_id
                ),
            });
        }
        Ok(())
    }

    /// Reconcile this receipt's table from its durable staging WAL and catalog
    /// pointer while the receipt still owns its write guard.
    ///
    /// # Errors
    ///
    /// Returns an error if staged-write recovery cannot converge safely.
    pub async fn recover_committed_snapshot(&self) -> Result<()> {
        self.table.ensure_no_incomplete_write().await
    }

    /// Return the exact manifest prepared for this deferred snapshot.
    #[must_use]
    pub fn deferred_manifest(&self) -> Option<&[SnapshotFile]> {
        self.deferred_manifest.as_deref()
    }

    /// Whether this deferred append publishes its target as a protected snapshot
    /// over the partition's unchanged current snapshot. Its commit is the
    /// target's snapshot-sequence record, not a current-snapshot pointer.
    #[must_use]
    pub fn publishes_overlay(&self) -> bool {
        self.overlay
    }

    /// Build and validate the target snapshot's exact durable manifest.
    ///
    /// # Errors
    ///
    /// Returns an error if source or target files cannot be listed, metadata
    /// cannot be loaded, or the target manifest is inconsistent.
    pub async fn prepare_deferred_manifest(&mut self) -> Result<()> {
        if self.overlay {
            return self.prepare_overlay_manifest().await;
        }
        let source_snapshot_id =
            self.source_snapshot_id
                .as_ref()
                .ok_or_else(|| Error::Internal {
                    table: self.table.table_name().to_string(),
                    message: "Deferred manifest preparation requires a source snapshot".to_string(),
                })?;
        let source_manifest = self
            .table
            .metadata_catalog()
            .get_snapshot_files(self.table.table_id(), source_snapshot_id)
            .await?;
        let source_names = self
            .table
            .list_snapshot_files_with_sizes(source_snapshot_id)
            .await?
            .into_iter()
            .map(|(file, _)| file)
            .collect::<std::collections::HashSet<_>>();
        let new_sequence = self.manifest_sequence()?;
        let listed_files = self
            .table
            .list_snapshot_files_with_sizes(&self.target_snapshot_id)
            .await?;
        let target_names = listed_files
            .iter()
            .map(|(file, _)| file.clone())
            .collect::<std::collections::HashSet<_>>();
        let listed_file_count = listed_files.len();
        if target_names.len() != listed_files.len() {
            return Err(Error::Internal {
                table: self.table.table_name().to_string(),
                message: format!(
                    "Deferred snapshot '{}' contains duplicate data-file names",
                    self.target_snapshot_id
                ),
            });
        }
        let mut manifest = source_manifest
            .into_iter()
            .filter(|file| {
                source_names.contains(&file.file_path) && target_names.contains(&file.file_path)
            })
            .map(|mut file| {
                file.snapshot_id.clone_from(&self.target_snapshot_id);
                file
            })
            .collect::<Vec<_>>();
        let manifest_names = manifest
            .iter()
            .map(|file| file.file_path.clone())
            .collect::<std::collections::HashSet<_>>();
        manifest.extend(
            listed_files
                .iter()
                .filter(|(name, _)| source_names.contains(name) && !manifest_names.contains(name))
                .map(|(file_path, file_size_bytes)| {
                    let record = self.table.file_record_to_commit(file_path, None);
                    SnapshotFile {
                        table_id: self.table.table_id().to_string(),
                        snapshot_id: self.target_snapshot_id.clone(),
                        file_path: file_path.clone(),
                        row_count: record.rows,
                        file_size_bytes: i64::try_from(*file_size_bytes).unwrap_or(i64::MAX),
                        min_sequence: 0,
                        max_sequence: new_sequence,
                        digest: None,
                        e_tag: record.e_tag,
                        recorded_statistics: record.statistics,
                        partition_values: record.partition_values,
                        sketch_pending: record.sketch_pending,
                        layout: record.layout,
                    }
                }),
        );
        manifest.extend(
            listed_files
                .into_iter()
                .filter(|(name, _)| !source_names.contains(name))
                .map(|(file_path, file_size_bytes)| {
                    let record = self.table.file_record_to_commit(&file_path, None);
                    SnapshotFile {
                        table_id: self.table.table_id().to_string(),
                        snapshot_id: self.target_snapshot_id.clone(),
                        row_count: record.rows,
                        file_path,
                        file_size_bytes: i64::try_from(file_size_bytes).unwrap_or(i64::MAX),
                        min_sequence: new_sequence,
                        max_sequence: new_sequence,
                        digest: None,
                        e_tag: record.e_tag,
                        recorded_statistics: record.statistics,
                        partition_values: record.partition_values,
                        sketch_pending: record.sketch_pending,
                        layout: record.layout,
                    }
                }),
        );
        manifest.sort_unstable_by(|left, right| left.file_path.cmp(&right.file_path));
        if manifest.len() != listed_file_count {
            return Err(Error::Internal {
                table: self.table.table_name().to_string(),
                message: format!(
                    "Deferred manifest for snapshot '{}' has {} rows for {} physical files",
                    self.target_snapshot_id,
                    manifest.len(),
                    listed_file_count
                ),
            });
        }
        if self.table.records_data_file_digests() {
            // Only the files this append wrote are hashed. A file the source
            // snapshot already had keeps the digest its row records, or none when
            // it was written before digests were recorded: hashing it now would
            // take whatever it holds at this moment as its true contents.
            for file in manifest
                .iter_mut()
                .filter(|file| file.digest.is_none() && !source_names.contains(&file.file_path))
            {
                file.digest = self
                    .table
                    .data_file_digest(&self.target_snapshot_id, &file.file_path)
                    .await;
            }
        }
        self.deferred_manifest = Some(manifest);
        Ok(())
    }

    /// The sequence this append's files are tagged with in its manifest.
    fn manifest_sequence(&self) -> Result<i64> {
        if let Some(prepared) = &self.prepared_on_conflict {
            Ok(prepared.snapshot_sequence)
        } else if let Some(sequence) = self.append_sequence {
            Ok(sequence)
        } else {
            Err(Error::Internal {
                table: self.table.table_name().to_string(),
                message: "Deferred append manifest has no reserved append sequence".to_string(),
            })
        }
    }

    /// The manifest of an overlay's protected snapshot, which holds only the files
    /// this append wrote, each tagged `[sequence, sequence]` as the post-write
    /// rebuild tags a protected snapshot. A table that records data-file digests
    /// commits it with the overlay, so the open-time check has a digest for every
    /// file the append added from the moment it is visible; a table that does not
    /// records no manifest here, and the post-write rebuild lists the snapshot's
    /// directory.
    async fn prepare_overlay_manifest(&mut self) -> Result<()> {
        self.deferred_manifest = None;
        if !self.table.records_data_file_digests() {
            return Ok(());
        }
        let sequence = self.manifest_sequence()?;
        let mut manifest = Vec::new();
        for (file_path, file_size_bytes) in self
            .table
            .list_snapshot_files_with_sizes(&self.target_snapshot_id)
            .await?
        {
            let record = self.table.file_record_to_commit(&file_path, None);
            let digest = self
                .table
                .data_file_digest(&self.target_snapshot_id, &file_path)
                .await;
            manifest.push(SnapshotFile {
                table_id: self.table.table_id().to_string(),
                snapshot_id: self.target_snapshot_id.clone(),
                row_count: record.rows,
                file_path,
                file_size_bytes: i64::try_from(file_size_bytes).unwrap_or(i64::MAX),
                min_sequence: sequence,
                max_sequence: sequence,
                digest,
                e_tag: record.e_tag,
                recorded_statistics: record.statistics,
                partition_values: record.partition_values,
                sketch_pending: record.sketch_pending,
                layout: record.layout,
            });
        }
        manifest.sort_unstable_by(|left, right| left.file_path.cmp(&right.file_path));
        self.deferred_manifest = Some(manifest);
        Ok(())
    }

    /// Publish prepared on-conflict state while the caller holds the listing fence.
    /// For an overlay this is what makes its rows visible.
    pub fn publish_on_conflict_under_held_fence(
        &self,
        prepared: PreparedOnConflictDeletionPublish,
    ) {
        self.table.publish_prepared_on_conflict_deletions(prepared);
        if self.overlay {
            self.table.invalidate_statistics_after_overlay_publish();
        }
    }

    async fn lock_current_snapshot_for_apply(&self) -> Option<OwnedMutexGuard<()>> {
        if self.target_kind == StagingWalTargetKind::CurrentSnapshot {
            // Autocommit UPDATE already holds `write_lock`. A second acquire
            // deadlocks after Stage A. `acquire_or_share` reuses that hold.
            Some(super::write_lock_held::acquire_or_share(&self.table.write_lock_arc()).await)
        } else {
            None
        }
    }

    fn try_lock_current_snapshot_for_held_barrier(&self) -> Result<Option<OwnedMutexGuard<()>>> {
        if self.target_kind != StagingWalTargetKind::CurrentSnapshot || self.write_guard.is_some() {
            return Ok(None);
        }
        if super::write_lock_held::is_held() {
            return Ok(Some(super::write_lock_held::dummy_owned_guard()));
        }

        self.table.write_lock_arc().try_lock_owned().map(Some).map_err(|_| Error::Internal {
            table: self.table.table_name().to_string(),
            message: "Failed to acquire write_lock while applying a current-snapshot staged append under a held listing fence".to_string(),
        })
    }

    fn mark_inflight_complete(&self) {
        self.table
            .unregister_inflight_staging_append(&self.staging_snapshot_id);
        if !self.table.has_inflight_staging_appends() {
            self.table
                .staging_wal_present()
                .store(false, Ordering::Release);
            self.table
                .staging_may_have_files()
                .store(false, Ordering::Release);
        }
    }

    /// The snapshot this append commits into, read under the caller's
    /// `write_lock` and listing fence: its target, or for a current-snapshot
    /// append at its final keys whose target a compaction rewrite replaced while
    /// it wrote ([`CayenneTableProvider::final_key_write_may_follow`]) the
    /// snapshot current now. A current-snapshot append whose target was
    /// replaced any other way is refused: one at its final keys conflicts and
    /// can be retried, and one with a staging WAL needs it resolved.
    fn snapshot_to_commit_into(&self) -> Result<String> {
        if self.target_kind != StagingWalTargetKind::CurrentSnapshot {
            return Ok(self.target_snapshot_id.clone());
        }

        let current_snapshot_id = self.table.get_current_snapshot_id();
        if current_snapshot_id == self.target_snapshot_id {
            return Ok(current_snapshot_id);
        }
        // An append at its final keys has no staging WAL to resolve. It commits
        // into a snapshot a rewrite published while it wrote; after any other
        // replacement it is not committed, its files are orphans, and it can be
        // retried.
        if self.table.is_final_key_write(&self.staging_snapshot_id) {
            if self
                .table
                .final_key_write_may_follow(&self.staging_snapshot_id, &current_snapshot_id)
            {
                return Ok(current_snapshot_id);
            }
            return Err(Error::WriteConflict {
                table: self.table.table_name().to_string(),
            });
        }

        Err(Error::IncompleteWrite {
            table: self.table.table_name().to_string(),
            message: format!(
                "Refusing to apply staged append WAL '{}' because it targets current snapshot '{}', but the current snapshot is now '{}'. Manual resolution is required.",
                self.staging_wal_path().display(),
                self.target_snapshot_id,
                current_snapshot_id,
            ),
        })
    }

    /// Apply the staged write under the caller's append-side barrier.
    ///
    /// Performs, in order: move staged files into the target snapshot
    /// directory; remove the staging WAL; invalidate the list-files cache for
    /// current-snapshot targets. Current-snapshot targets hold `write_lock`
    /// while moving files so background compaction cannot interleave with the
    /// snapshot directory mutation.
    /// The WAL is removed *before* the listing-table refresh to preserve the
    /// existing crash-safety invariant ("WAL absent ⇒ files moved
    /// successfully"); a crash between WAL removal and listing refresh leaves
    /// the data on disk and is self-healing on the next listing refresh
    /// trigger.
    ///
    /// Single-partition path. Acquires this partition's `listing_fence` for
    /// write internally. The cross-partition append coordinator (#10125 step
    /// 6) uses [`Self::apply_under_held_barrier`] instead so it can hold the
    /// fences on every participating partition for one shared barrier window.
    ///
    /// Returns the statistics epoch the files were published under.
    ///
    /// # Errors
    ///
    /// Returns an error if moving the staged files or removing the WAL fails.
    pub async fn apply_under_barrier(&self) -> Result<u64> {
        let _write_guard = self.lock_current_snapshot_for_apply().await;
        let _visibility_guard = self.table.visibility_lock_arc().lock_owned().await;
        // Hold the listing fence for the entire move + WAL removal + listing
        // swap sequence. Without this, `CayenneTableProvider::scan()` (which
        // holds `listing_fence.read()` across DataFusion's listing call) can
        // interleave with the move and observe a torn directory snapshot.
        let _fence = self.table.lock_listing_fence_write_owned().await;
        let target_snapshot_id = self.snapshot_to_commit_into()?;
        self.table
            .move_staged_files_to_snapshot(
                &self.staging_snapshot_id,
                &target_snapshot_id,
                self.target_kind,
                &self.lookup_runs,
            )
            .await?;
        if self.target_kind == StagingWalTargetKind::CurrentSnapshot {
            self.table
                .remove_staging_wal_for(&self.staging_snapshot_id)
                .await?;
            self.table
                .publish_current_snapshot_files_changed_under_held_fence();
        }
        // IVM: feed the maintained-aggregate registry from this staged publish,
        // atomically with the held listing fence (the serializer for concurrent
        // finish() tasks) so applier-enqueue order == epoch order. `None` feed
        // (non-IVM table, or a non-incremental write) marks stale instead.
        self.table
            .feed_staged_ivm_under_fence(self.ivm_feed_batches.as_ref());
        let epoch = self.table.statistics_epoch();
        *self.published_epoch.lock() = Some(epoch);
        Ok(epoch)
    }

    /// Apply the staged write ASSUMING the caller already holds this
    /// partition's `listing_fence` for write.
    ///
    /// Same observable effect as [`Self::apply_under_barrier`] but skips the
    /// internal fence acquisition. For current-snapshot targets, this method
    /// still requires `write_lock` to protect against background compaction.
    /// It attempts a non-blocking acquisition because the caller already holds
    /// the listing fence. Used by the cross-partition append
    /// coordinator (#10125 step 6), which locks fences on every participating
    /// partition (sorted to keep concurrent coordinators deadlock-free) for
    /// the duration of one barrier window, calls this method on each, and
    /// releases the fences together. Readers going through `scan()` either
    /// see the pre-barrier state on every partition or the post-barrier
    /// state on every partition.
    ///
    /// # Errors
    ///
    /// Returns an error if moving the staged files or removing the WAL fails.
    pub async fn apply_under_held_barrier(&self) -> Result<()> {
        let _write_guard = self.try_lock_current_snapshot_for_held_barrier()?;
        let target_snapshot_id = self.snapshot_to_commit_into()?;
        self.table
            .move_staged_files_to_snapshot(
                &self.staging_snapshot_id,
                &target_snapshot_id,
                self.target_kind,
                &self.lookup_runs,
            )
            .await?;
        if self.target_kind == StagingWalTargetKind::CurrentSnapshot {
            self.table
                .remove_staging_wal_for(&self.staging_snapshot_id)
                .await?;
            self.table
                .publish_current_snapshot_files_changed_under_held_fence();
        }
        // IVM: feed the maintained-aggregate registry from this staged publish,
        // atomically with the held listing fence (the serializer for concurrent
        // finish() tasks) so applier-enqueue order == epoch order. `None` feed
        // (non-IVM table, or a non-incremental write) marks stale instead.
        self.table
            .feed_staged_ivm_under_fence(self.ivm_feed_batches.as_ref());
        *self.published_epoch.lock() = Some(self.table.statistics_epoch());
        Ok(())
    }

    /// Returns the partition's catalog `table_id`. Used by the cross-partition
    /// coordinator to populate the top-level WAL.
    #[must_use]
    pub fn table_id(&self) -> &str {
        self.table.table_id()
    }

    /// The snapshot containing this prepared append's complete post-commit
    /// contents. A current-snapshot append at its final keys that may follow a
    /// rewrite commits into the snapshot a rewrite published meanwhile instead
    /// (`Self::snapshot_to_commit_into`); the cross-partition barrier, which
    /// records this snapshot, pins its appends to it.
    #[must_use]
    pub fn target_snapshot_id(&self) -> &str {
        &self.target_snapshot_id
    }

    /// The private staging directory this append's files sit in until it
    /// publishes — also the key its in-flight registration is held under
    /// (`CayenneTableProvider::attach_inflight_staged_pk_keys`).
    #[must_use]
    pub(crate) fn staging_snapshot_id(&self) -> &str {
        &self.staging_snapshot_id
    }

    /// Build the fallible listing-table state needed to publish this deferred
    /// append. Call before the cross-partition catalog transaction commits.
    ///
    /// # Errors
    ///
    /// Returns an error if the receipt is not a protected-snapshot append or
    /// listing-table publication state cannot be prepared.
    pub fn prepare_deferred_snapshot_publish(&self) -> Result<PreparedAppendSnapshotPublish> {
        if self.target_kind != StagingWalTargetKind::ProtectedSnapshot {
            return Err(Error::Internal {
                table: self.table.table_name().to_string(),
                message: "Deferred snapshot preparation requires a protected-snapshot target"
                    .to_string(),
            });
        }
        if self.overlay {
            return Err(Error::Internal {
                table: self.table.table_name().to_string(),
                message: "An overlay append never replaces the current snapshot".to_string(),
            });
        }
        self.table
            .prepare_append_snapshot_publish(&self.target_snapshot_id)
    }

    /// Publish a prebuilt deferred-snapshot append after the cross-partition
    /// catalog transaction has atomically advanced every partition pointer.
    /// This is deliberately synchronous: once the durable commit decision has
    /// been recorded, cancellation must not interrupt publication midway.
    pub fn publish_deferred_snapshot_under_held_fence(
        &self,
        prepared: PreparedAppendSnapshotPublish,
    ) {
        self.table
            .publish_append_snapshot_under_held_fence(prepared);
    }

    /// Remove this append's staging WAL after its committed protected-snapshot
    /// has been finalized (replacement files durably in the target snapshot).
    /// Called by the cross-partition coordinator after its multi-partition
    /// commit and by the single-table CDC upsert finalize (`CayenneCdcWrite::finish`),
    /// since `apply_under_held_barrier` removes the WAL only for `CurrentSnapshot`
    /// targets.
    ///
    /// Callers treat failure as best-effort recoverable maintenance: the append
    /// is already durably committed, so a failed WAL removal must NOT turn it
    /// into a client-visible failure — the leftover WAL is rolled forward
    /// idempotently by the next write's `ensure_no_incomplete_write`.
    ///
    /// # Errors
    ///
    /// Returns an error if the local or object-store WAL cannot be removed.
    pub async fn remove_committed_staging_wal(&self) -> Result<()> {
        self.table
            .remove_staging_wal_for(&self.staging_snapshot_id)
            .await
    }

    /// Run best-effort maintenance after the deferred snapshot is visible.
    pub fn finish_deferred_snapshot_maintenance(&self) {
        self.table.finish_deferred_append_snapshot();
        // An overlay leaves the current snapshot in place, so its source is still
        // the snapshot every read starts from.
        if !self.overlay
            && let Some(source_snapshot_id) = &self.source_snapshot_id
        {
            if self.table.reclaims_retired_files() {
                self.table.schedule_retired_file_sweep();
            } else {
                self.table
                    .retire_snapshot_dirs(std::iter::once(source_snapshot_id.as_str()));
            }
        }
    }

    /// Make a committed overlay visible after the shared catalog transaction
    /// reported an ambiguous outcome: reload the partition's deletions and
    /// protected snapshots from the catalog, leaving its current snapshot as it
    /// is. Call after [`Self::recover_committed_snapshot`] has moved the staged
    /// files into the target.
    ///
    /// # Errors
    ///
    /// Returns an error if the catalog state cannot be loaded.
    pub async fn publish_recovered_overlay(&self) -> Result<()> {
        self.table.publish_recovered_protected_snapshots().await
    }

    /// Returns this partition's absolute staging-WAL path, used by the
    /// cross-partition coordinator to record what the top-level WAL refers
    /// to.
    #[must_use]
    pub fn staging_wal_path(&self) -> std::path::PathBuf {
        self.table
            .staging_wal_path_for_recovery_for(&self.staging_snapshot_id)
    }

    /// Return the object store and table-level prefix used for a top-level
    /// cross-partition WAL. Local tables return `Ok(None)`.
    ///
    /// # Errors
    ///
    /// Returns an error if object-store configuration or the canonical table
    /// prefix cannot be resolved.
    pub fn partitioned_wal_object_store(&self) -> Result<Option<PartitionedWalObjectStore>> {
        self.table.partitioned_wal_object_store()
    }

    /// Acquire this partition's listing fence for write, returning an owned
    /// guard the coordinator holds across the cross-partition barrier.
    pub async fn lock_listing_fence_write_owned(&self) -> tokio::sync::OwnedRwLockWriteGuard<()> {
        self.table.lock_listing_fence_write_owned().await
    }

    /// Apply the staged write inside the caller's metastore transaction.
    ///
    /// Reserved for the cross-partition overwrite path (future work for issue
    /// #10125), where the visibility flip is a catalog pointer mutation that
    /// must be batched with other partitions' mutations inside a shared
    /// [`MetastoreTransaction`]. The append-mode lifecycle has no catalog
    /// mutation, so this is a no-op today; it is exposed now to fix the API
    /// shape that the coordinator will consume.
    ///
    /// # Errors
    ///
    /// Returns an error if the catalog mutation fails. The append-mode
    /// implementation never returns an error.
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "API symmetry / forward-compat — see body"
    )]
    pub async fn apply_in_txn(&self, _txn: &mut dyn MetastoreTransaction) -> Result<()> {
        // Async kept for API symmetry with `PreparedOverwrite::apply_in_txn`
        // and for forward-compat: any future append-mode catalog mutation
        // would live here and need `.await`.
        Ok(())
    }

    /// Finish a prepared append after [`Self::apply_under_barrier`] or
    /// [`Self::apply_in_txn`] has succeeded.
    ///
    /// Returns the row count. For the append path, all visibility work has
    /// already happened in `apply_under_barrier`; this is purely a typestate
    /// transition for callers that drive the staged lifecycle explicitly.
    ///
    /// # Errors
    ///
    /// Currently infallible. Returns a `Result` for symmetry with future
    /// extensions (e.g. publishing per-partition statistics inside `finish`)
    /// and for forward-compatibility with the cross-partition coordinator.
    #[expect(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "API symmetry / forward-compat — see body"
    )]
    pub async fn finish(mut self) -> Result<u64> {
        // Async kept so a future cross-partition coordinator can call
        // `prep.finish().await` uniformly without callers having to know
        // whether finish is sync or async for this mode.
        self.mark_inflight_complete();
        // The rows are visible: queue their statistics and their count,
        // stamped with the epoch they were published in, so an overwrite or
        // full rewrite since then drops them. `row_count` is the rows the
        // append made live, after its repeats of one key were folded; the
        // drain counts it exact only on a table without `on_conflict`, where
        // an append supersedes no stored row.
        if let Some((statistics, reserved)) = self.statistics.take()
            && let Some(epoch) = *self.published_epoch.lock()
        {
            self.table.schedule_post_write_maintenance(
                Some(statistics),
                false,
                false,
                i64::try_from(self.row_count).unwrap_or(i64::MAX),
                reserved.published(epoch),
            );
        }
        Ok(self.row_count)
    }

    /// Discards the prepared append.
    ///
    /// Clears the staging directory (which removes the WAL along with the
    /// staged files). Use this when, after [`CayenneStagedAppend::prepare`]
    /// returns successfully, downstream coordination determines the commit
    /// must not proceed (e.g. another partition's prepare failed).
    ///
    /// # Errors
    ///
    /// Returns an error if clearing the staging directory fails.
    pub async fn rollback(self) -> Result<()> {
        // A write at its final keys deletes exactly the files it wrote when it
        // is discarded; its target directory holds nothing else to clear.
        let final_keys = self.table.is_final_key_write(&self.staging_snapshot_id);
        self.table
            .clear_staging_snapshot_dir(&self.staging_snapshot_id)
            .await?;
        if self.target_kind == StagingWalTargetKind::ProtectedSnapshot && !final_keys {
            self.table
                .clear_snapshot_dir(&self.target_snapshot_id)
                .await?;
        }
        self.mark_inflight_complete();
        Ok(())
    }
}

/// Staging WAL (Write-Ahead Log) entry.
///
/// Written to `_staging/<id>/_wal.json` after all data files are staged but
/// before the move-to-snapshot operation begins. Records the intent so that
/// an interrupted move can be detected on the next table open. Stored as a
/// [`StagingWalRecord`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(into = "StagingWalRecord", try_from = "StagingWalRecord")]
pub(crate) struct StagingWal {
    /// The table this WAL entry belongs to.
    pub table_name: String,
    /// The snapshot directory the staged files should be moved to.
    pub target_snapshot: String,
    /// Whether `target_snapshot` is the table's active snapshot or a protected
    /// replacement snapshot that will be published separately after recovery or finalize.
    pub target_kind: StagingWalTargetKind,
    /// Names of the data files in the staging directory.
    pub staged_files: Vec<String>,
    /// ISO-8601 timestamp when this WAL entry was created.
    pub created_at: String,
    /// The inline entries whose rows the staged files hold, when they are an
    /// inline flush's file: the metastore transaction that commits it removes
    /// them. Empty for every other append.
    pub replaces_inlined: Vec<String>,
    /// Whether the append commits with a metastore transaction that names the
    /// staged files in the target's manifest, as an inline flush and a
    /// transaction's write do, and not with the move: recovery moves the files
    /// only when that manifest names them, and discards them otherwise.
    pub commits_in_manifest: bool,
}

/// What makes a staged append part of its table.
#[derive(Clone, Copy, Debug)]
pub(crate) enum StagingWalCommit<'a> {
    /// The move of its files, which recovery finishes.
    Move,
    /// The metastore transaction that names `files` in the target's manifest,
    /// and removes the inline entries `replaces_inlined` when the files hold
    /// their rows ([`StagingWal::commits_in_manifest`]).
    Manifest {
        files: &'a [String],
        replaces_inlined: &'a [String],
    },
}

impl<'a> StagingWalCommit<'a> {
    fn replaces_inlined(self) -> &'a [String] {
        match self {
            Self::Move => &[],
            Self::Manifest {
                replaces_inlined, ..
            } => replaces_inlined,
        }
    }
}

/// A [`StagingWal`] as `_wal.json` stores it.
///
/// An append that commits in the manifest names a target kind of its own,
/// `inline_flush` or `transaction`, which a build that does not know it cannot
/// read. Such a build would take the record for an append to finish, and publish
/// files that may never have committed. It refuses the table's writes instead, as
/// it does for any record it cannot read, until a build that reads the record
/// recovers it.
#[derive(serde::Serialize, serde::Deserialize)]
struct StagingWalRecord {
    table_name: String,
    target_snapshot: String,
    #[serde(default)]
    target_kind: StagingWalRecordKind,
    staged_files: Vec<String>,
    created_at: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    replaces_inlined: Vec<String>,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum StagingWalRecordKind {
    #[default]
    CurrentSnapshot,
    ProtectedSnapshot,
    /// [`StagingWalTargetKind::CurrentSnapshot`], for an inline flush's file.
    InlineFlush,
    /// [`StagingWalTargetKind::CurrentSnapshot`], for a transaction's files.
    Transaction,
}

impl From<StagingWal> for StagingWalRecord {
    fn from(wal: StagingWal) -> Self {
        let target_kind = match wal.target_kind {
            StagingWalTargetKind::CurrentSnapshot if !wal.replaces_inlined.is_empty() => {
                StagingWalRecordKind::InlineFlush
            }
            StagingWalTargetKind::CurrentSnapshot if wal.commits_in_manifest => {
                StagingWalRecordKind::Transaction
            }
            StagingWalTargetKind::CurrentSnapshot => StagingWalRecordKind::CurrentSnapshot,
            StagingWalTargetKind::ProtectedSnapshot => StagingWalRecordKind::ProtectedSnapshot,
        };
        Self {
            table_name: wal.table_name,
            target_snapshot: wal.target_snapshot,
            target_kind,
            staged_files: wal.staged_files,
            created_at: wal.created_at,
            replaces_inlined: wal.replaces_inlined,
        }
    }
}

impl TryFrom<StagingWalRecord> for StagingWal {
    type Error = &'static str;

    fn try_from(record: StagingWalRecord) -> std::result::Result<Self, Self::Error> {
        let inline_flush = matches!(record.target_kind, StagingWalRecordKind::InlineFlush);
        if inline_flush == record.replaces_inlined.is_empty() {
            return Err(
                "a staging WAL names inline entries if and only if it is an inline flush's",
            );
        }
        let commits_in_manifest =
            inline_flush || matches!(record.target_kind, StagingWalRecordKind::Transaction);
        // Recovery decides such an append's commit by its files: with none
        // named, every manifest would name them all.
        if commits_in_manifest && record.staged_files.is_empty() {
            return Err("a staging WAL whose append commits in the manifest names no staged file");
        }
        let target_kind = match record.target_kind {
            StagingWalRecordKind::CurrentSnapshot
            | StagingWalRecordKind::InlineFlush
            | StagingWalRecordKind::Transaction => StagingWalTargetKind::CurrentSnapshot,
            StagingWalRecordKind::ProtectedSnapshot => StagingWalTargetKind::ProtectedSnapshot,
        };
        Ok(Self {
            table_name: record.table_name,
            target_snapshot: record.target_snapshot,
            target_kind,
            staged_files: record.staged_files,
            created_at: record.created_at,
            replaces_inlined: record.replaces_inlined,
            commits_in_manifest,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StagingWalTargetKind {
    #[default]
    CurrentSnapshot,
    ProtectedSnapshot,
}

/// One child of a local table's `_staging/`, as recovery sees it.
#[derive(Debug)]
struct LocalStagingEntry {
    /// `_staging/<name>`, the id a live writer registers under.
    staging_snapshot_id: String,
    is_dir: bool,
}

#[derive(Debug)]
struct LocatedStagingWal {
    staging_snapshot_id: String,
    outcome: StagingWalOutcome,
    location: String,
}

/// The bytes of a staging WAL file, as recovery reads them.
#[derive(Debug)]
pub(crate) enum StagingWalRead {
    /// A record that read back and (when framed) passed its checksum.
    Parsed(StagingWal),
    /// A checksum-framed record that failed its integrity check, with the
    /// reason. Recovery discards the write it belongs to.
    Corrupt(String),
    /// Intact bytes that are not a record this build reads. Recovery refuses
    /// the table, and moves no file, rather than drop a write that may have
    /// committed.
    Unreadable(serde_json::Error),
}

/// Read the bytes of a staging WAL file. The checksum envelope is detected, so
/// a framed record and a plain JSON one both read. Recovery reads every WAL
/// through this, and so does the check of a table's files that runs before the
/// table, and its recovery, exists.
pub(crate) fn read_staging_wal(bytes: &[u8]) -> StagingWalRead {
    match super::wal_checksum::verify(bytes) {
        Ok(payload) => match serde_json::from_slice::<StagingWal>(payload.bytes()) {
            Ok(wal) => StagingWalRead::Parsed(wal),
            Err(source) => StagingWalRead::Unreadable(source),
        },
        Err(checksum) => StagingWalRead::Corrupt(checksum.to_string()),
    }
}

/// The result of reading one staging-WAL record on recovery.
#[derive(Debug)]
enum StagingWalOutcome {
    /// A record that read back and (when framed) passed its checksum.
    Parsed(StagingWal),
    /// A checksum-framed record that failed its integrity check (bit-rot or a
    /// torn write). Carries a human-readable reason for logs. Recovery discards
    /// it — its staged files were never durably committed into a snapshot (the
    /// metastore visibility commit, not this marker, is the durable commit
    /// point; see `write_staging_wal_local`), so dropping them converges to the
    /// last committed snapshot rather than replaying corrupted move
    /// instructions.
    Corrupt(String),
}

impl CayenneTableProvider {
    /// Return the object store and table-level prefix used for top-level
    /// cross-partition WALs. Local tables return `Ok(None)`.
    ///
    /// # Errors
    ///
    /// Returns an error if object-store configuration or the canonical table
    /// prefix cannot be resolved.
    pub fn partitioned_wal_object_store(&self) -> Result<Option<PartitionedWalObjectStore>> {
        if !self.data_in_store() {
            return Ok(None);
        }
        let config = self.require_object_store()?;
        // Partitions are compared by the storage service their data lives in, not by
        // their own store's URL, which is per table.
        let backend = self.dataset_storage().map_or_else(
            || config.url.to_string(),
            |storage| storage.recorded_authority().to_string(),
        );
        let snapshot_id = self.get_current_snapshot_id();
        let partition_prefix = self
            .snapshot_object_store_prefix(&snapshot_id)?
            .ok_or_else(|| Error::Internal {
                table: self.table_name().to_string(),
                message: "Missing object-store snapshot prefix".to_string(),
            })?;
        let suffix = format!("{}/{snapshot_id}", self.table_id());
        let prefix = partition_prefix
            .as_ref()
            .strip_suffix(&suffix)
            .ok_or_else(|| Error::Internal {
                table: self.table_name().to_string(),
                message: format!(
                    "Snapshot prefix '{partition_prefix}' does not end with expected suffix '{suffix}'"
                ),
            })?;
        Ok(Some((
            Arc::clone(&config.store),
            ObjectStorePath::from(prefix),
            backend,
        )))
    }

    /// Stage an append into Cayenne without making the new rows visible.
    ///
    /// This path supports append-only semantics and returns a handle that allows
    /// callers to commit or roll back once external coordination succeeds.
    ///
    /// # Errors
    ///
    /// Returns an error if the table has an incomplete write, uses a non-position-based
    /// deletion strategy, has pending deletions, the incoming stream contains upsert or
    /// on-conflict writes, or if writing the staged data fails.
    pub async fn begin_staged_append(
        &self,
        data: SendableRecordBatchStream,
        target_partitions: usize,
    ) -> Result<CayenneStagedAppend> {
        let lock_wait_start = Instant::now();
        let write_guard = self.write_lock_arc().lock_owned().await;
        let lock_wait_elapsed = lock_wait_start.elapsed();
        if lock_wait_elapsed > Duration::from_millis(10) {
            tracing::debug!(
                table = self.table_name(),
                duration_ms = lock_wait_elapsed.as_millis(),
                "Cayenne write lock acquisition exceeded threshold in begin_staged_append"
            );
        }
        // Held by the returned append until it commits or is dropped.
        let permit = self.admit_write()?;

        self.ensure_no_incomplete_write().await?;

        if !self.pk_deletion_strategy().is_position_based() {
            return Err(Error::Unsupported {
                operation: "staged append for Cayenne tables with primary-key deletion handling",
            });
        }

        if self.has_pending_deletions() {
            return Err(Error::Unsupported {
                operation: "staged append for Cayenne tables with pending deletions",
            });
        }

        let prepared_insert = self.prepare_stream_for_insert(data).await?;

        if prepared_insert.may_have_on_conflict_deletions() {
            return Err(Error::Unsupported {
                operation: "staged append for Cayenne upsert or on-conflict writes",
            });
        }

        let staging_snapshot_id = Self::new_staging_snapshot_id();
        // Its caller may publish it through a cross-partition barrier that
        // records the snapshot it commits into, so it stays pinned to that one.
        let (_, final_key_write) = self
            .begin_append_into_current_snapshot(
                &staging_snapshot_id,
                super::uncommitted_files::FinalKeyTarget::Pinned,
            )
            .await;
        if final_key_write.is_none() {
            self.clear_new_staging_snapshot_dir(&staging_snapshot_id)
                .await?;
            self.mark_staging_may_have_files(&staging_snapshot_id);
        }

        let (row_count, _writer_ops, statistics) = match self
            .write_to_snapshot(
                prepared_insert.stream,
                self.target_file_size_bytes(),
                &staging_snapshot_id,
                target_partitions,
                // The prepared insert is a lazily-consumed stream of unknown
                // size; shard across the full write concurrency (prior behavior).
                None,
                super::delta_encoding::WritePolicy::DELTA,
            )
            .await
        {
            Ok(result) => result,
            Err(e) => {
                if let Err(cleanup_err) =
                    self.clear_staging_snapshot_dir(&staging_snapshot_id).await
                {
                    tracing::warn!(
                        "Failed to clean staging dir after staged append write error for table {}: {cleanup_err}",
                        self.table_name(),
                    );
                }
                return Err(e);
            }
        };

        Ok(CayenneStagedAppend::from_staged_append_in(
            self.clone_for_write(),
            Some(write_guard),
            staging_snapshot_id,
            row_count,
        )
        .with_statistics(statistics)
        .holding_final_key_write(final_key_write)
        .holding_permit(permit))
    }

    /// Begin a staged append whose visibility a cross-partition commit decides.
    ///
    /// A table with a primary key supersedes a stored key by tombstoning it, so
    /// an append that supersedes keys, or lands among tombstones, is staged into
    /// a protected snapshot holding only its rows, the layout the single-table
    /// write gives an upsert: the stored copies it supersedes stay in the current
    /// snapshot behind their tombstones, and the shared catalog transaction
    /// commits the snapshot by recording its sequence. A key-level tombstone could
    /// not tell a stored copy from its replacement if both sat in one snapshot.
    ///
    /// Any other append stages into a fresh snapshot cloned from the current one,
    /// which the shared transaction commits by pointing the table at it.
    ///
    /// Either target stays invisible until the transaction commits and the
    /// coordinator publishes it.
    ///
    /// # Errors
    ///
    /// Returns an error if the table is in the object-native location, where no
    /// write is staged, or if the source snapshot cannot be cloned, the append
    /// cannot be staged, or its exact target manifest cannot be prepared.
    pub async fn begin_deferred_snapshot_append(
        &self,
        data: SendableRecordBatchStream,
        target_partitions: usize,
    ) -> Result<PreparedStagedAppend> {
        struct DeferredSetupCleanup {
            table: CayenneTableProvider,
            snapshots: Vec<String>,
            armed: bool,
        }
        impl Drop for DeferredSetupCleanup {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                let table = self.table.clone_for_write_operations();
                let snapshots = std::mem::take(&mut self.snapshots);
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    runtime.spawn(async move {
                        for snapshot in snapshots {
                            let _ = table.clear_snapshot_dir(&snapshot).await;
                            let _ = table.clear_staging_snapshot_dir(&snapshot).await;
                        }
                    });
                } else {
                    std::thread::spawn(move || {
                        let runtime = match tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                        {
                            Ok(runtime) => runtime,
                            Err(error) => {
                                tracing::warn!(
                                    table = table.table_name(),
                                    %error,
                                    "Failed to start cleanup runtime for deferred snapshot setup"
                                );
                                return;
                            }
                        };
                        runtime.block_on(async move {
                            for snapshot in snapshots {
                                let _ = table.clear_snapshot_dir(&snapshot).await;
                                let _ = table.clear_staging_snapshot_dir(&snapshot).await;
                            }
                        });
                    });
                }
            }
        }
        // This append stages its files under `_staging/` and is published by
        // moving them, which in an object store is a copy of every object and a
        // delete. A table in the object-native location never stages: its writes
        // put their files at their final keys.
        ensure!(
            !self.data_in_object_native_location(),
            InternalSnafu {
                table: self.table_name().to_string(),
                message: STAGED_APPEND_IN_OBJECT_NATIVE_LOCATION.to_string(),
            }
        );
        let write_guard = self.write_lock_arc().lock_owned().await;
        // Held by the returned append until it is published or dropped.
        let permit = self.admit_write()?;
        self.ensure_no_incomplete_write().await?;

        let current_snapshot_id = self.get_current_snapshot_id();
        let (_, target_snapshot_id) = Self::new_staging_snapshot_id_pair();
        let mut setup_cleanup = DeferredSetupCleanup {
            table: self.clone_for_write_operations(),
            snapshots: vec![target_snapshot_id.clone()],
            armed: true,
        };

        let staging_snapshot_id = Self::new_staging_snapshot_id();
        setup_cleanup.snapshots.push(staging_snapshot_id.clone());
        self.clear_new_staging_snapshot_dir(&staging_snapshot_id)
            .await?;
        // A partition's append is one statement over its whole input: the keys
        // it repeats are resolved after it is staged. Its staged files move into
        // the target snapshot when it publishes, so the copies the policy does
        // not keep are folded out of them rather than hidden by position deletes
        // on paths that will change.
        let (resolution, data) = match self.key_resolver()? {
            None => (None, data),
            Some(resolver) => {
                let (resolution, data) =
                    super::append_stage::ResolveAfterWrite::start(self, data, resolver)?;
                (Some(resolution), data)
            }
        };
        let prepared_insert = match if resolution.is_some() {
            self.prepare_stream_for_insert_resolving_repeats(data).await
        } else {
            self.prepare_stream_for_insert(data).await
        } {
            Ok(prepared) => prepared,
            Err(error) => {
                self.clear_snapshot_dir(&target_snapshot_id).await?;
                return Err(error);
            }
        };
        let may_have_on_conflict_deletions = prepared_insert.may_have_on_conflict_deletions();
        // An append that supersedes stored keys, or lands on a table already
        // holding tombstones, publishes on-conflict state: tombstones and
        // re-insert records keyed by primary key, plus the target's sequence.
        // That state separates the two copies of a key only across snapshots, so
        // the target is an overlay. A table without a primary key hides a deleted
        // row by its position in a file (`is_position_based`), and its deletes
        // follow the files into the clone. The clone becomes the current snapshot,
        // so it records no sequence: one left behind once a later append replaces
        // it would name a snapshot that is gone.
        let overlay = !self.is_position_based()
            && (may_have_on_conflict_deletions || self.has_pending_deletions());
        if !overlay
            && let Err(error) = self
                .clone_snapshot_files(&current_snapshot_id, &target_snapshot_id)
                .await
        {
            self.clear_staging_snapshot_dir(&staging_snapshot_id)
                .await?;
            return Err(error);
        }
        let post_validation = prepared_insert.post_validation();
        let staged = match &resolution {
            None => {
                self.write_stream_to_staging_snapshot(
                    prepared_insert.stream,
                    &staging_snapshot_id,
                    target_partitions,
                )
                .await
            }
            Some(resolution) => {
                self.stage_resolving_repeats(
                    prepared_insert.stream,
                    resolution,
                    &staging_snapshot_id,
                    target_partitions,
                )
                .await
            }
        };
        let (row_count, statistics) = match staged {
            Ok(staged) => staged,
            Err(error) => {
                self.clear_staging_snapshot_dir(&staging_snapshot_id)
                    .await?;
                self.clear_snapshot_dir(&target_snapshot_id).await?;
                return Err(error);
            }
        };
        drop(resolution);
        let PostValidationState {
            on_conflict_deletions,
            validated_keys,
        } = post_validation.lock().take().unwrap_or_default();
        let prepared_on_conflict = if overlay {
            match self
                .prepare_on_conflict_deletions_for_staged_snapshot(
                    on_conflict_deletions,
                    target_snapshot_id.clone(),
                    true,
                )
                .await
            {
                Ok(mut prepared) => {
                    // Deferring the catalog commit also suppresses the in-memory
                    // protected-snapshot promotion, which an overlay needs.
                    prepared.publish_as_protected_snapshot = true;
                    Some(prepared)
                }
                Err(error) => {
                    let _ = self.clear_staging_snapshot_dir(&staging_snapshot_id).await;
                    let _ = self.clear_snapshot_dir(&target_snapshot_id).await;
                    return Err(error.into());
                }
            }
        } else {
            None
        };
        let append_sequence = if prepared_on_conflict.is_none() {
            Some(self.reserve_sequences_local(1).await?)
        } else {
            None
        };
        let staged = CayenneStagedAppend::from_staged_append_to_snapshot(
            self.clone_for_write_operations(),
            Some(write_guard),
            staging_snapshot_id,
            current_snapshot_id,
            target_snapshot_id,
            StagingWalTargetKind::ProtectedSnapshot,
            row_count,
        )
        .with_statistics(statistics)
        .holding_permit(permit);
        let mut prepared = staged.prepare().await?;
        if let Some(on_conflict) = prepared_on_conflict {
            prepared.set_prepared_on_conflict(on_conflict);
        }
        prepared.set_validated_file_keys(validated_keys);
        prepared.append_sequence = append_sequence;
        prepared.overlay = overlay;
        setup_cleanup.armed = false;
        Ok(prepared)
    }

    /// Write the staging WAL file that records the pending move operation.
    ///
    /// The WAL is written after all data files have been staged but before any
    /// files are moved to the snapshot directory. It records the list of staged
    /// files and the target snapshot so that an interrupted move can be detected
    /// on the next table open.
    ///
    /// # Layout
    ///
    /// The WAL file is placed at `{table_path}/{table_id}/_staging/<id>/_wal.json`
    /// (local FS) or at the corresponding S3 key.
    pub(crate) async fn write_staging_wal_for(&self, staging_snapshot_id: &str) -> Result<()> {
        let current_snapshot = self.get_current_snapshot_id();

        self.write_staging_wal_for_target(
            staging_snapshot_id,
            &current_snapshot,
            StagingWalTargetKind::CurrentSnapshot,
        )
        .await
    }

    pub(crate) async fn write_staging_wal_for_target(
        &self,
        staging_snapshot_id: &str,
        target_snapshot: &str,
        target_kind: StagingWalTargetKind,
    ) -> Result<()> {
        self.write_staging_wal_committing(
            staging_snapshot_id,
            target_snapshot,
            target_kind,
            StagingWalCommit::Move,
        )
        .await
    }

    /// Write the staging WAL of an append that commits by naming its files in
    /// the manifest of `target_snapshot`, the current snapshot
    /// ([`StagingWalCommit::Manifest`]).
    ///
    /// `encoded_files` are the data files the encode left in the staging
    /// directory: the WAL is refused unless it lists exactly those, so the
    /// commit never follows a file that went missing.
    pub(crate) async fn write_manifest_commit_staging_wal(
        &self,
        staging_snapshot_id: &str,
        target_snapshot: &str,
        replaces_inlined: &[String],
        encoded_files: &[String],
    ) -> Result<()> {
        let mut files = encoded_files.to_vec();
        files.sort_unstable();
        ensure!(
            !files.is_empty(),
            InternalSnafu {
                table: self.table_name().to_string(),
                message: "A write staged no data file for its rows, so it was not published"
                    .to_string(),
            }
        );
        self.write_staging_wal_committing(
            staging_snapshot_id,
            target_snapshot,
            StagingWalTargetKind::CurrentSnapshot,
            StagingWalCommit::Manifest {
                files: &files,
                replaces_inlined,
            },
        )
        .await
    }

    async fn write_staging_wal_committing(
        &self,
        staging_snapshot_id: &str,
        target_snapshot: &str,
        target_kind: StagingWalTargetKind,
        commit: StagingWalCommit<'_>,
    ) -> Result<()> {
        // An append at its final keys commits by naming its files in one
        // record, so there is no move for a staging WAL to make recoverable.
        if self.is_final_key_write(staging_snapshot_id) {
            return Ok(());
        }
        if self.data_in_store() {
            self.write_staging_wal_s3(staging_snapshot_id, target_snapshot, target_kind, commit)
                .await?;
        } else {
            self.write_staging_wal_local(staging_snapshot_id, target_snapshot, target_kind, commit)
                .await?;
        }
        self.staging_wal_present().store(true, Ordering::Release);
        Ok(())
    }

    /// Refuse a staging WAL whose staged data files are not exactly those the
    /// writer says its commit names.
    fn ensure_staged_files_are(
        &self,
        staging_snapshot_id: &str,
        staged_files: &[String],
        commit: StagingWalCommit<'_>,
    ) -> Result<()> {
        let StagingWalCommit::Manifest {
            files: expected, ..
        } = commit
        else {
            return Ok(());
        };
        let mut staged = staged_files.to_vec();
        staged.sort_unstable();
        ensure!(
            staged.as_slice() == expected,
            InternalSnafu {
                table: self.table_name().to_string(),
                message: format!(
                    "The staging directory '{staging_snapshot_id}' holds {} data file(s), not the {} its write staged, so the write was not published",
                    staged.len(),
                    expected.len()
                ),
            }
        );
        Ok(())
    }

    /// Write the staging WAL on local filesystem.
    async fn write_staging_wal_local(
        &self,
        staging_snapshot_id: &str,
        target_snapshot: &str,
        target_kind: StagingWalTargetKind,
        commit: StagingWalCommit<'_>,
    ) -> Result<()> {
        let staging_dir =
            Self::snapshot_dir_path(self.table_path(), self.table_id(), staging_snapshot_id);
        Self::ensure_snapshot_dir_exists(&staging_dir).await?;

        // Collect staged data file names (exclude WAL bookkeeping files).
        let mut staged_files = Vec::new();
        let mut entries = tokio::fs::read_dir(&staging_dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            if entry.file_type().await?.is_file() {
                let name = entry.file_name().to_string_lossy().to_string();
                if name != STAGING_WAL_FILENAME && name != STAGING_WAL_TMP_FILENAME {
                    staged_files.push(name);
                }
            }
        }

        self.ensure_staged_files_are(staging_snapshot_id, &staged_files, commit)?;
        let wal = StagingWal {
            table_name: self.table_name().to_string(),
            target_snapshot: target_snapshot.to_string(),
            target_kind,
            staged_files,
            created_at: chrono::Utc::now().to_rfc3339(),
            replaces_inlined: commit.replaces_inlined().to_vec(),
            commits_in_manifest: matches!(commit, StagingWalCommit::Manifest { .. }),
        };

        let wal_path = staging_dir.join(STAGING_WAL_FILENAME);
        let tmp_path = staging_dir.join(STAGING_WAL_TMP_FILENAME);
        // Compact serialization: this WAL is a machine-only marker written on
        // every staged append. Pretty-printing roughly doubles the byte size
        // and adds CPU time for whitespace formatting — both pure overhead on
        // the ingestion hot path. The JSON parser is whitespace-tolerant, so
        // legacy pretty-printed WALs from older builds still load correctly.
        let content = serde_json::to_string(&wal).map_err(|e| Error::Internal {
            table: self.table_name().to_string(),
            message: format!("Failed to serialize staging WAL: {e}"),
        })?;
        // With integrity checksums enabled, wrap the JSON payload in a checksum
        // envelope so a corrupt/torn record is detected on recovery instead of
        // parsed as garbage. Off → byte-identical legacy pure-JSON. The WAL of
        // an append that commits in the manifest is never framed: recovery
        // discards a framed record that fails its checksum, as an uncommitted
        // append, but such an append may have committed before its move.
        // Unframed, a corrupt record does not parse, and recovery refuses
        // instead.
        let record_bytes: Vec<u8> = if self.integrity_checksums() && !wal.commits_in_manifest {
            super::wal_checksum::frame(content.as_bytes())
        } else {
            content.into_bytes()
        };

        // Single open + write + fsync, keeping the fd through to the sync.
        // The previous revision called `tokio::fs::write` (which opens,
        // writes, drops the fd) and then re-opened the file to call
        // `sync_all` — paying an extra `open(2)` per WAL write on every
        // staged append. Replacing the two opens with one is a small but
        // real per-ingestion saving on the local-FS hot path.
        //
        // Ordering tier (`fsync_tier::ordering_sync_tokio_file`), not
        // `sync_all`: on macOS BOTH std `sync_all` and `sync_data` are
        // `fcntl(F_FULLFSYNC)` (~4-5 ms full drive-cache flush, measured),
        // while plain `fsync(2)` is ~66 µs — and plain fsync is the macOS
        // tier SQLite/DuckDB/Postgres default to. On Linux the helper is
        // `fdatasync`, which flushes the WAL bytes + the size metadata needed
        // to read them. Full-platter durability is not load-bearing here:
        // losing this WAL record in a power-loss window only orphans staging
        // files that recovery (`ensure_no_incomplete_write`) audits and
        // discards — and the metastore's own visibility commits are SQLite
        // `synchronous=NORMAL` (no fullfsync), so a stronger barrier on this
        // marker file could not raise end-to-end durability anyway. See
        // `provider/fsync_tier.rs` for the measurements and rationale.
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)
            .await?;
        file.write_all(&record_bytes).await?;
        super::fsync_tier::ordering_sync_tokio_file(&file).await?;
        drop(file);

        if let Err(e) = tokio::fs::rename(&tmp_path, &wal_path).await {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(Error::IoError { source: e });
        }

        // fsync the staging directory so that the directory entry for the newly
        // written WAL file (and any data files previously written to this staging
        // dir by `write_to_snapshot`) are durably persisted. This completes the
        // "prepare" phase durability: the staging WAL record that lists the files
        // to be moved is only considered durably written after its own directory
        // entry is safe. Because the final file is published by rename, the read
        // path never observes a half-written WAL from this writer.
        Self::sync_snapshot_dir(&staging_dir).await?;

        tracing::debug!(
            "Wrote staging WAL for table {} with {} file(s) targeting snapshot {target_snapshot}",
            self.table_name(),
            wal.staged_files.len(),
        );

        Ok(())
    }

    /// Write the staging WAL on S3.
    async fn write_staging_wal_s3(
        &self,
        staging_snapshot_id: &str,
        target_snapshot: &str,
        target_kind: StagingWalTargetKind,
        commit: StagingWalCommit<'_>,
    ) -> Result<()> {
        let config = self.require_object_store()?;

        let Some(staging_prefix) = self.snapshot_object_store_prefix(staging_snapshot_id)? else {
            return Ok(());
        };

        // The staged data files: the ones this write put there, for a table in
        // the object-native location, or a listing of the write's own staging
        // prefix (excluding WAL bookkeeping objects).
        let staged_files: Vec<String> = if self.data_in_object_native_location() {
            self.uncommitted_files()
                .files(staging_snapshot_id)
                .into_iter()
                .map(|(name, _)| name)
                .collect()
        } else {
            let objects: Vec<_> = config
                .store
                .list(Some(&staging_prefix))
                .try_collect()
                .await
                .map_err(|e| Error::ObjectStore {
                    operation: "list staging objects for WAL",
                    table: self.table_name().to_string(),
                    source: e,
                })?;
            objects
                .iter()
                .filter_map(|meta| {
                    let name = crate::object_relative(&staging_prefix, &meta.location)
                        .unwrap_or(meta.location.as_ref());
                    if name == STAGING_WAL_FILENAME || name == STAGING_WAL_TMP_FILENAME {
                        None
                    } else {
                        Some(name.to_string())
                    }
                })
                .collect()
        };

        self.ensure_staged_files_are(staging_snapshot_id, &staged_files, commit)?;
        let wal = StagingWal {
            table_name: self.table_name().to_string(),
            target_snapshot: target_snapshot.to_string(),
            target_kind,
            staged_files,
            created_at: chrono::Utc::now().to_rfc3339(),
            replaces_inlined: commit.replaces_inlined().to_vec(),
            commits_in_manifest: matches!(commit, StagingWalCommit::Manifest { .. }),
        };

        // Compact serialization: see `write_staging_wal_local` for the
        // rationale; the S3 case has the same trade-offs plus a smaller PUT
        // payload (fewer bytes billed) and faster network upload.
        let content = serde_json::to_string(&wal).map_err(|e| Error::Internal {
            table: self.table_name().to_string(),
            message: format!("Failed to serialize staging WAL: {e}"),
        })?;
        // See `write_staging_wal_local`: frame with a checksum envelope when
        // integrity checksums are enabled, else write byte-identical legacy JSON,
        // and never frame an inline flush's WAL.
        let record_bytes: Vec<u8> = if self.integrity_checksums() && !wal.commits_in_manifest {
            super::wal_checksum::frame(content.as_bytes())
        } else {
            content.into_bytes()
        };

        let wal_key = crate::object_child(&staging_prefix, STAGING_WAL_FILENAME);
        config
            .store
            .put(&wal_key, record_bytes.into())
            .await
            .map_err(|e| Error::ObjectStore {
                operation: "write staging WAL",
                table: self.table_name().to_string(),
                source: e,
            })?;

        tracing::debug!(
            "Wrote staging WAL (S3) for table {} with {} file(s) targeting snapshot {target_snapshot}",
            self.table_name(),
            wal.staged_files.len(),
        );

        Ok(())
    }

    /// Remove the staging WAL file after a successful move.
    ///
    /// This signals that all staged files have been moved successfully. If this
    /// removal fails, the commit is not reported as complete: callers must retain
    /// the recovery intent and surface the failure.
    pub(crate) async fn remove_staging_wal_for(&self, staging_snapshot_id: &str) -> Result<()> {
        // An append at its final keys wrote no staging WAL; this is where its
        // write ends.
        if self.is_final_key_write(staging_snapshot_id) {
            self.uncommitted_files()
                .end_final_key_write(staging_snapshot_id);
            return Ok(());
        }
        // Inside a same-record scope the write's changes are only buffered, so
        // the WAL that lets recovery finish it stays until they commit.
        if crate::catalog::deletes_wait_for_commit() {
            let table = self.clone_for_write();
            let id = staging_snapshot_id.to_string();
            let delete = Box::pin(async move {
                table
                    .remove_staging_wal_now(&id)
                    .await
                    .map_err(|error| error.to_string())
            });
            if let Some(delete) = self.delete_staging_after_commit(staging_snapshot_id, delete) {
                delete.await.map_err(|message| Error::Internal {
                    table: self.table_name().to_string(),
                    message,
                })?;
            }
            return Ok(());
        }
        self.remove_staging_wal_now(staging_snapshot_id).await
    }

    /// [`Self::remove_staging_wal_for`], sent now.
    async fn remove_staging_wal_now(&self, staging_snapshot_id: &str) -> Result<()> {
        if self.data_in_store() {
            let config = self.require_object_store()?;
            if let Some(staging_prefix) = self.snapshot_object_store_prefix(staging_snapshot_id)? {
                let wal_key = crate::object_child(&staging_prefix, STAGING_WAL_FILENAME);
                match config.store.delete(&wal_key).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                        if !self.has_inflight_staging_appends() {
                            self.staging_wal_present().store(false, Ordering::Release);
                            self.staging_may_have_files()
                                .store(false, Ordering::Release);
                        }
                    }
                    Err(e) => {
                        return Err(Error::ObjectStore {
                            operation: "remove staging WAL after commit",
                            table: self.table_name().to_string(),
                            source: e,
                        });
                    }
                }
            }
        } else {
            let staging_dir =
                Self::snapshot_dir_path(self.table_path(), self.table_id(), staging_snapshot_id);
            let wal_path = staging_dir.join(STAGING_WAL_FILENAME);
            let removed = match tokio::fs::remove_file(&wal_path).await {
                Ok(()) => true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
                Err(source) => return Err(Error::IoError { source }),
            };

            if removed {
                if !self.has_inflight_staging_appends() {
                    self.staging_wal_present().store(false, Ordering::Release);
                    self.staging_may_have_files()
                        .store(false, Ordering::Release);
                }
                // No staging-dir fsync after the WAL unlink. The data move's
                // target-snapshot dir fsync (`move_staging_files_local`) already
                // made this commit durable BEFORE this point, so persisting the
                // WAL *unlink* is a recovery-hygiene ordering hint, not a
                // durability barrier — and it bought nothing end-to-end (the
                // next line `remove_dir`s this same directory without a sync
                // anyway). A crash in this window self-heals: recovery's
                // `ensure_no_incomplete_write` audit finds every WAL-listed file
                // already in the target snapshot and re-drives the idempotent
                // (now no-op) move, then removes the stale WAL. Dropping this
                // barrier cuts one ordering-tier `fsync(2)` from EVERY staged
                // commit — a real saving on EBS / provisioned-IOPS, where each
                // barrier is a billed, capped operation. The durable commit
                // boundary (the target-dir fsync) and the recovery substrate
                // (the WAL-content fsync + the post-rename staging-dir fsync)
                // are untouched.
                match tokio::fs::remove_dir(&staging_dir).await {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => tracing::debug!(
                        "Failed to remove empty staging dir for table {}: {e}",
                        self.table_name(),
                    ),
                }
            }
        }
        Ok(())
    }

    /// Ensure no incomplete write is pending before starting a new write, and
    /// roll any recoverable one forward (or back) so the table is writable.
    ///
    /// Runs on the pre-write gate (under `write_lock`) and at provider open. For
    /// each leftover staging WAL it either self-heals — idempotently completing
    /// the staged file move (roll FORWARD) or discarding an uncommitted staged
    /// append (roll BACK) — or, for a genuinely ambiguous / torn write, refuses
    /// and returns [`Error::IncompleteWrite`] so an operator can intervene.
    ///
    /// ## Why this can never double-publish or roll back a *committed* append
    ///
    /// Finalize normally clears a committed append's WAL itself, so recovery
    /// fires only for interrupted writes (a crash between the durable move and
    /// the WAL removal), the cross-partition coordinator's brief post-commit
    /// window, or a failed best-effort WAL removal. Even when it rolls a
    /// *committed* `ProtectedSnapshot` append forward, a layered invariant keeps
    /// that safe:
    ///
    /// 1. **In-flight registration covers the entire live-finalize window.**
    ///    `CayenneStagedAppend::prepare` registers the append in-flight *before*
    ///    its WAL becomes discoverable, and only `finish()` (which runs *after*
    ///    `apply_*` has completed the move), `rollback()`, or `Drop`
    ///    (cancellation) clears it. The `staging_append_is_inflight` skip below
    ///    therefore excludes any append whose finalize is still live — recovery
    ///    only ever acts on an append whose finalize has already completed, been
    ///    rolled back, or been abandoned.
    /// 2. **`visibility_lock` serializes recovery's move against a concurrent
    ///    finalize's move**, so even at the instant of hand-off there is no torn
    ///    concurrent directory mutation (see the lock note below).
    /// 3. **Roll-forward vs roll-back is decided by the DURABLE snapshot sequence,
    ///    not the provider pointer.** A single-table CDC upsert that stages
    ///    commits its `snapshot_sequence` in Stage A
    ///    (`commit_on_conflict_deletions_with_tombstone`), which runs *before*
    ///    `finish()`; inside a same-record scope that commit is buffered, and the
    ///    WAL and staged files stay until the scope's record commits. Since
    ///    `not-in-flight ⟹ finish() ran (or the receipt was dropped)`, a
    ///    *committed* upsert always has a durable sequence when recovery sees its
    ///    WAL ⟹ it is always rolled FORWARD, never back. An append abandoned
    ///    *before* its sequence commit has no durable sequence and is correctly
    ///    rolled back (it published no rows). A table that writes at final keys
    ///    stages no upsert: it commits each in one record, and recovery has
    ///    nothing to finish.
    /// 4. **The roll-forward move is idempotent.**
    ///    `move_staged_files_to_snapshot` renames whatever is in the (uuid-named)
    ///    `_staging/<id>/` dir into the target; once finalize has moved the files
    ///    the staging dir is empty and recovery's move is a no-op — so re-running
    ///    recovery any number of times neither duplicates rows nor loses them.
    ///
    /// # Errors
    ///
    /// Returns [`Error::IncompleteWrite`] when a leftover WAL cannot be safely
    /// self-healed: its target current-snapshot has moved, WAL-listed files are
    /// missing from both staging and the target snapshot, or the WAL removal
    /// after a successful move fails.
    pub(crate) async fn ensure_no_incomplete_write(&self) -> Result<()> {
        self.ensure_publication_outcome_known()?;
        let local = !self.data_in_store();
        if !self.staging_wal_present().load(Ordering::Acquire)
            && !self.staging_may_have_files().load(Ordering::Acquire)
            && (!local || self.local_staging_entries().await?.is_empty())
        {
            return Ok(());
        }

        // Exclude the pipelined staged-commit finalize while recovering. The
        // Stage-B finalize (`apply_under_held_barrier`) moves staged files out
        // of `_staging/` under `visibility_lock` WITHOUT `write_lock`, while
        // this recovery runs under `write_lock` only — with no shared lock,
        // recovery can read a WAL written milliseconds ago by a still-running
        // finalize and "recover" (move + delete) the staging entries out from
        // under it (observed live: ENOENT mid-finalize → the changes stream
        // died permanently with "manual intervention required"). Taking the
        // visibility lock makes recovery and finalize mutually exclusive.
        // Lock order is safe: every caller of this function holds `write_lock`
        // (or runs single-threaded at provider open), matching the staged
        // publish order `write_lock → visibility_lock`; the finalize task
        // never takes `write_lock`, so no inversion exists.
        let _visibility = self.visibility_lock_arc().lock_owned().await;

        // A local table whose `_staging/` holds only the directories of live
        // writers in this process (a staged append, an inline flush, or a delete
        // left for its record's commit) has nothing to recover: the pass below
        // would skip each of those WALs and remove no entry. Its flags are then
        // corrected as the pass's tail corrects them, from one listing instead
        // of a read of every live writer's WAL and a second listing.
        if local {
            let entries = self.local_staging_entries().await?;
            if entries.iter().all(|entry| {
                entry.is_dir && self.staging_append_is_inflight(&entry.staging_snapshot_id)
            }) {
                if !self.has_inflight_staging_appends() {
                    self.staging_may_have_files()
                        .store(!entries.is_empty(), Ordering::Release);
                    self.staging_wal_present().store(false, Ordering::Release);
                }
                return Ok(());
            }
        }

        let mut located_wals = self.read_staging_wals().await?;
        // Sort by the staging snapshot id rather than `wal.created_at`. The
        // staging snapshot id is derived from `Uuid::now_v7()` (see
        // `CayenneTableProvider::new_staging_snapshot_id`), which is
        // monotonic in ms-precision creation time AND strictly unique even
        // when two partitions race within the same millisecond. Sorting by
        // the RFC3339 string in `created_at` is ms-precision (or coarser on
        // some platforms) and admits ties — under contention the first-
        // failure short-circuit at `:898` could otherwise abandon a later-
        // tied recovery candidate. UUID v7's encoded ordering also resists
        // small clock skew across partitions.
        located_wals
            .sort_by(|left, right| left.staging_snapshot_id.cmp(&right.staging_snapshot_id));

        let mut recovered_current_snapshot_any = false;
        let mut recovered_protected_snapshots = Vec::new();
        for located_wal in located_wals {
            if self.staging_append_is_inflight(&located_wal.staging_snapshot_id) {
                continue;
            }

            let staging_snapshot_id = located_wal.staging_snapshot_id;
            let wal_location = located_wal.location;
            let table_name = self.table_name().to_string();

            // A checksum-framed record that failed its integrity check is
            // *discarded* rather than parsed as garbage. It cannot be an
            // in-flight append this process staged (that WAL was just written
            // with a valid checksum and is excluded above), so a mismatch means
            // a prior process's torn write or on-disk bit-rot. The staged files
            // were never moved into a snapshot, so removing the staging dir
            // converges to the last committed snapshot. This keeps the table
            // usable (unlike the conservative "refuse all writes" path for
            // genuinely ambiguous cases below), which is only safe *because* the
            // checksum proves the record is untrustworthy.
            let wal = match located_wal.outcome {
                StagingWalOutcome::Parsed(wal) => wal,
                StagingWalOutcome::Corrupt(reason) => {
                    tracing::error!(
                        table = %table_name,
                        location = %wal_location,
                        staging_snapshot_id = %staging_snapshot_id,
                        "Discarding corrupt staging WAL detected by integrity checksum ({reason}); \
                         its staged files were never committed, converging to the last snapshot",
                    );
                    self.clear_staging_snapshot_dir(&staging_snapshot_id)
                        .await?;
                    continue;
                }
            };

            // If this per-partition incomplete write belongs to a cross-partition
            // commit, carry the commit id through every operator-facing recovery
            // error so related partition failures can be correlated.
            let mut extra = String::new();
            let partitioned_table_root =
                std::path::Path::new(self.table_path())
                    .ancestors()
                    .find(|path| {
                        path.join(super::partitioned_wal::PARTITIONED_WAL_DIR)
                            .exists()
                    });
            if let Some(partitioned_table_root) = partitioned_table_root
                && let Ok(all_wals) = PartitionedWal::read_all_in(partitioned_table_root).await
            {
                for (partitioned_wal, _) in all_wals {
                    if partitioned_wal
                        .partitions
                        .iter()
                        .any(|entry| entry.table_id == self.table_id())
                    {
                        extra = format!(
                            " (part of cross-partition commit {})",
                            partitioned_wal.commit_id
                        );
                        break;
                    }
                }
            }

            // The files of an inline flush or a transaction commit with the
            // metastore transaction that names them in the target's manifest, not
            // with their move. A file's name is unique to its write, so a manifest
            // that names every staged file is this write's own commit: its move is
            // finished. Otherwise the write never committed and its files are
            // discarded, even when the inline entries a flush replaces are gone,
            // since a later flush or a delete may have removed them.
            let recovering_inline_flush = !wal.replaces_inlined.is_empty();
            if wal.commits_in_manifest {
                let committed = self
                    .manifest_names_every_file(
                        &wal.target_snapshot,
                        wal.staged_files.iter().map(String::as_str),
                    )
                    .await
                    .map_err(|source| super::Error::Catalog { source })?;
                if !committed {
                    tracing::debug!(
                        table = table_name.as_str(),
                        staging_snapshot_id = staging_snapshot_id.as_str(),
                        "Discarding the staged files of a write that never committed"
                    );
                    self.clear_staging_snapshot_dir(&staging_snapshot_id)
                        .await?;
                    continue;
                }
            }

            // A table in the object-native location commits an append when its
            // moved files are recorded in the target's manifest, so recovery never
            // moves anything: a committed append only leaves its staging behind,
            // and one whose files are not all recorded never committed and was
            // never acknowledged, so recovery discards it rather than adopt it; this is
            // also what keeps a write fenced by another instance's takeover out
            // of the dataset. Copies it left in the target are orphans, which the
            // orphan sweep reclaims. A table that writes at final keys stages no
            // write at all, so a staging WAL it finds, whatever its target, was
            // left by an earlier build and is cleared the same way.
            if self.data_in_object_native_location()
                && (wal.target_kind == StagingWalTargetKind::CurrentSnapshot
                    || self.writes_at_final_keys())
            {
                let named: std::collections::HashSet<String> = self
                    .metadata_catalog()
                    .get_snapshot_files(self.table_id(), &wal.target_snapshot)
                    .await?
                    .into_iter()
                    .map(|file| file.file_path)
                    .collect();
                let committed = wal.staged_files.iter().all(|file| named.contains(file));
                tracing::debug!(
                    table = table_name.as_str(),
                    target_snapshot = wal.target_snapshot.as_str(),
                    staged_files = wal.staged_files.len(),
                    committed,
                    "Clearing a staged append: committed ones are already named, the others never committed"
                );
                self.clear_staging_snapshot_dir(&staging_snapshot_id)
                    .await?;
                continue;
            }

            // The provider-local pointer can be stale if cancellation happens
            // while the metastore COMMIT is in flight: SQLite may complete that
            // COMMIT after the coordinator future is dropped,
            // before its synchronous publication block runs. Classify protected
            // targets from the durable catalog pointer so recovery never deletes
            // a snapshot that the catalog has committed.
            let provider_snapshot = self.get_current_snapshot_id();
            let durable_snapshot = if wal.target_kind == StagingWalTargetKind::ProtectedSnapshot {
                self.metadata_catalog()
                    .get_table(self.table_name())
                    .await?
                    .current_snapshot_id
            } else {
                provider_snapshot.clone()
            };
            if wal.target_kind == StagingWalTargetKind::CurrentSnapshot
                && provider_snapshot != wal.target_snapshot
            {
                return Err(Error::IncompleteWrite {
                    table: table_name,
                    message: format!(
                        "A previous write was interrupted while moving {} file(s) to '{}' (started at {}), but the current snapshot is now '{}'. Automated recovery refused to avoid moving staged files into the wrong snapshot. Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                        wal.staged_files.len(),
                        wal.target_snapshot,
                        wal.created_at,
                        provider_snapshot,
                    ),
                });
            }
            if wal.target_kind == StagingWalTargetKind::ProtectedSnapshot
                && durable_snapshot != wal.target_snapshot
            {
                // The target is NOT the durable current-snapshot pointer. Whether
                // it is committed is decided by its durable snapshot sequence
                // (`cayenne_snapshot_sequence`), NOT the pointer, because the two
                // protected-snapshot producers commit differently:
                //
                //   * A single-table CDC upsert writes its protected target's
                //     sequence SYNCHRONOUSLY in Stage A — before `write_cdc_append_stream`
                //     returns and the CDC source offset advances — and its
                //     writer-free Stage-B publish (`CayenneCdcWrite::finish`) never
                //     moves the current pointer: the target is a merge-on-read
                //     OVERLAY layered on the unchanged current snapshot. Such an
                //     append is COMMITTED. It must be rolled FORWARD, both when a
                //     crash lands between Stage A and Stage B (recovered at reopen)
                //     and when the NEXT write's recovery pass finds a finalized
                //     batch's still-present WAL (Stage B does not remove a
                //     protected-snapshot WAL). Rolling it back deletes durably
                //     committed rows — including rows the upsert did NOT supersede.
                //   * A cross-partition deferred append DEFERS its sequence write
                //     into the coordinator transaction that commits every
                //     participating partition — flipping the pointer of a partition
                //     whose target replaces its current snapshot, and recording
                //     the sequence that publishes an overlay — so a crash before
                //     that COMMIT leaves no durable sequence and the pointer
                //     unmoved: genuinely uncommitted, and correctly rolled back. A
                //     committed overlay is rolled forward like the single-table
                //     upsert above, which it shares its layout with.
                //
                // Durable sequence present => roll FORWARD by falling through to the
                // move + WAL-removal below. The pointer is deliberately NOT advanced:
                // `recovered_protected_snapshots` (which drives
                // `publish_recovered_deferred_snapshot`, and with it `current = target`)
                // stays gated on `durable_snapshot == target`, reserved for the
                // pointer-committed cross-partition case. A CDC-upsert overlay's
                // in-memory visibility is (re)established by the owning `finish()` or,
                // after a crash, by table-open reloading `protected_snapshots` and
                // activating orphan inline tombstones — recovery here only makes the
                // staged files durable in the target dir and clears the WAL.
                let durably_committed = self
                    .metadata_catalog()
                    .get_snapshot_sequence(self.table_id(), &wal.target_snapshot)
                    .await?
                    .is_some();
                if !durably_committed {
                    tracing::warn!(
                        table = table_name.as_str(),
                        target_snapshot = wal.target_snapshot.as_str(),
                        current_snapshot = durable_snapshot.as_str(),
                        "Rolling back an uncommitted deferred snapshot append"
                    );
                    self.clear_staging_snapshot_dir(&staging_snapshot_id)
                        .await?;
                    self.clear_snapshot_dir(&wal.target_snapshot).await?;
                    continue;
                }
                tracing::debug!(
                    table = table_name.as_str(),
                    target_snapshot = wal.target_snapshot.as_str(),
                    current_snapshot = durable_snapshot.as_str(),
                    "Recovering a durably-committed protected-snapshot append forward (merge-on-read overlay; current pointer unchanged)"
                );
            }

            // Audit: every file the WAL claims must be reachable — either
            // present in `_staging/` (so we can move it) or already present
            // in the target snapshot directory (so the previous commit's
            // move loop got that far before the crash). If any WAL-listed
            // file is missing from BOTH locations, automated recovery would
            // silently lose data, so refuse and require manual operator
            // intervention.
            //
            // This separates the benign "crash between rename and WAL
            // removal" (every file already in target snapshot, staging is
            // empty, recovery is just a WAL unlink) from "filesystem-level
            // corruption that lost staged files" (file in neither location).
            // Only the former should self-heal.
            if !self.data_in_store() && !wal.staged_files.is_empty() {
                let staging_dir = Self::snapshot_dir_path(
                    self.table_path(),
                    self.table_id(),
                    &staging_snapshot_id,
                );
                let target_dir = Self::snapshot_dir_path(
                    self.table_path(),
                    self.table_id(),
                    &wal.target_snapshot,
                );

                let mut missing_files: Vec<String> = Vec::new();
                for staged_file in &wal.staged_files {
                    let in_staging = tokio::fs::metadata(staging_dir.join(staged_file))
                        .await
                        .is_ok();
                    let in_target = tokio::fs::metadata(target_dir.join(staged_file))
                        .await
                        .is_ok();
                    if !in_staging && !in_target {
                        missing_files.push(staged_file.clone());
                    }
                }

                if !missing_files.is_empty() {
                    tracing::error!(
                        table = table_name.as_str(),
                        wal_location = %wal_location,
                        missing_count = missing_files.len(),
                        total_files = wal.staged_files.len(),
                        "Incomplete staged append references files missing from both staging and target snapshot; refusing automated recovery"
                    );
                    let sample: Vec<&str> =
                        missing_files.iter().take(3).map(String::as_str).collect();
                    return Err(Error::IncompleteWrite {
                        table: table_name,
                        message: format!(
                            "A previous write was interrupted while moving {} file(s) to '{}' (started at {}). Automated recovery aborted because {} of those file(s) are missing from both '_staging/' and the target snapshot — e.g. {sample:?}. This indicates genuine data loss (filesystem corruption or external interference). Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                            wal.staged_files.len(),
                            wal.target_snapshot,
                            wal.created_at,
                            missing_files.len(),
                        ),
                    });
                }
            } else if self.data_in_store() && !wal.staged_files.is_empty() {
                // Pre-recovery audit (S3): symmetric to the local-FS audit.
                // List the staging prefix and the target snapshot prefix. Every
                // WAL-listed file must appear in at least one of those prefixes.
                let config = match self.require_object_store() {
                    Ok(config) => config,
                    Err(e) => return Err(e),
                };

                let Some(staging_prefix) = self
                    .snapshot_object_store_prefix(&staging_snapshot_id)
                    .ok()
                    .flatten()
                else {
                    return Err(Error::IncompleteWrite {
                        table: table_name.clone(),
                        message: format!(
                            "A previous write was interrupted while moving {} file(s) to '{}'. Could not determine S3 staging prefix for pre-recovery audit. Manual resolution required.{extra}",
                            wal.staged_files.len(),
                            wal.target_snapshot
                        ),
                    });
                };

                let Some(target_prefix) = self
                    .data_files_prefix(&wal.target_snapshot)
                    .map_err(|error| Error::IncompleteWrite {
                        table: table_name.clone(),
                        message: format!(
                            "A previous write was interrupted while moving {} file(s) to '{}'. Failed to determine the target S3 prefix for the pre-recovery audit ({error}); refusing automated recovery because file reachability is unknown. Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                            wal.staged_files.len(),
                            wal.target_snapshot
                        ),
                    })?
                else {
                    return Err(Error::IncompleteWrite {
                        table: table_name.clone(),
                        message: format!(
                            "A previous write was interrupted while moving {} file(s) to '{}'. Could not determine the target S3 prefix for the pre-recovery audit; refusing automated recovery because file reachability is unknown. Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                            wal.staged_files.len(),
                            wal.target_snapshot
                        ),
                    });
                };

                let mut reachable: std::collections::HashSet<String> =
                    std::collections::HashSet::new();
                let expected = wal
                    .staged_files
                    .iter()
                    .map(|f| f.trim_start_matches('/'))
                    .collect::<std::collections::HashSet<_>>();

                let mut staging_objects = config.store.list(Some(&staging_prefix));
                while let Some(meta) = staging_objects.next().await {
                    let meta = meta.map_err(|error| Error::IncompleteWrite {
                        table: table_name.clone(),
                        message: format!(
                            "A previous write was interrupted while moving {} file(s) to '{}'. Failed to list the S3 staging prefix during the pre-recovery audit ({error}); refusing automated recovery because file reachability is unknown. Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                            wal.staged_files.len(),
                            wal.target_snapshot
                        ),
                    })?;
                    if let Some(rel) = crate::object_relative(&staging_prefix, &meta.location)
                        && expected.contains(rel)
                    {
                        reachable.insert(rel.to_string());
                        if reachable.len() == expected.len() {
                            break;
                        }
                    }
                }

                // A table in the object-native location never lists where its
                // files live: each file still missing is looked up by name.
                if reachable.len() != expected.len() && self.data_in_object_native_location() {
                    let missing: Vec<String> = expected
                        .iter()
                        .filter(|name| !reachable.contains(**name))
                        .map(|name| (*name).to_string())
                        .collect();
                    let mut heads = futures::stream::iter(missing)
                        .map(|name| {
                            let target_prefix = &target_prefix;
                            async move {
                                let result = config
                                    .store
                                    .head(&crate::object_child(target_prefix, &name))
                                    .await;
                                (name, result)
                            }
                        })
                        .buffer_unordered(super::table::OBJECT_STORE_MOVE_CONCURRENCY);
                    while let Some((name, result)) = heads.next().await {
                        match result {
                            Ok(_) => {
                                reachable.insert(name);
                            }
                            Err(object_store::Error::NotFound { .. }) => {}
                            Err(error) => {
                                return Err(Error::IncompleteWrite {
                                    table: table_name.clone(),
                                    message: format!(
                                        "A previous write was interrupted while moving {} file(s) to '{}'. Failed to look up a moved file during the pre-recovery audit ({error}); refusing automated recovery because file reachability is unknown. Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                                        wal.staged_files.len(),
                                        wal.target_snapshot
                                    ),
                                });
                            }
                        }
                    }
                }
                // The lookups by name above answer for every file of such a
                // table, whose target is its whole flat directory.
                if reachable.len() != expected.len() && !self.data_in_object_native_location() {
                    let mut target_objects = config.store.list(Some(&target_prefix));
                    while let Some(meta) = target_objects.next().await {
                        let meta = meta.map_err(|error| Error::IncompleteWrite {
                            table: table_name.clone(),
                            message: format!(
                                "A previous write was interrupted while moving {} file(s) to '{}'. Failed to list the target S3 prefix during the pre-recovery audit ({error}); refusing automated recovery because file reachability is unknown. Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                                wal.staged_files.len(),
                                wal.target_snapshot
                            ),
                        })?;
                        if let Some(rel) = crate::object_relative(&target_prefix, &meta.location)
                            && expected.contains(rel)
                        {
                            reachable.insert(rel.to_string());
                            if reachable.len() == expected.len() {
                                break;
                            }
                        }
                    }
                }

                let mut missing_files: Vec<String> = Vec::new();
                for staged_file in &wal.staged_files {
                    if !reachable.contains(staged_file.trim_start_matches('/')) {
                        missing_files.push(staged_file.clone());
                    }
                }

                if !missing_files.is_empty() {
                    tracing::error!(
                        table = table_name.as_str(),
                        wal_location = %wal_location,
                        missing_count = missing_files.len(),
                        total_files = wal.staged_files.len(),
                        "Incomplete staged append (S3) references files missing from both staging and target snapshot; refusing automated recovery"
                    );
                    let sample: Vec<&str> =
                        missing_files.iter().take(3).map(String::as_str).collect();
                    return Err(Error::IncompleteWrite {
                        table: table_name,
                        message: format!(
                            "A previous write was interrupted while moving {} file(s) to '{}' (started at {}). Automated recovery aborted because {} of those file(s) are missing from both the staging prefix and the target snapshot on S3 — e.g. {sample:?}. This may indicate a partial multipart upload that was never completed or external interference. Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                            wal.staged_files.len(),
                            wal.target_snapshot,
                            wal.created_at,
                            missing_files.len(),
                        ),
                    });
                }
            }

            tracing::warn!(
                table = table_name.as_str(),
                wal_location = %wal_location,
                target_snapshot = %wal.target_snapshot,
                staged_files = wal.staged_files.len(),
                "Incomplete staged append detected — attempting automated recovery"
            );

            // A committed inline flush's rows are no longer inline, so its files
            // must become visible together with the inline view's rebuild: under
            // the listing fence, so no scan reads the rows twice or not at all.
            let inline_flush_fence = if recovering_inline_flush {
                Some(self.lock_listing_fence_write_owned().await)
            } else {
                None
            };
            match self
                .move_staged_files_to_snapshot(
                    &staging_snapshot_id,
                    &wal.target_snapshot,
                    wal.target_kind,
                    &[],
                )
                .await
            {
                Ok(()) => {
                    if inline_flush_fence.is_some() {
                        self.publish_recovered_inline_flush_under_held_fence()
                            .await?;
                    }
                    if let Err(e) = self.remove_staging_wal_for(&staging_snapshot_id).await {
                        tracing::error!(
                            table = table_name.as_str(),
                            error = %e,
                            "Automated recovery moved staged files but failed to remove the staging WAL"
                        );
                        return Err(Error::IncompleteWrite {
                            table: table_name,
                            message: format!(
                                "A previous write was interrupted while moving {} file(s) to '{}' (started at {}). Automated recovery moved the staged files, but failed to remove the WAL ({}). Refusing writes until the stale WAL is removed manually. The WAL file is located at '{wal_location}'.{extra}",
                                wal.staged_files.len(),
                                wal.target_snapshot,
                                wal.created_at,
                                e
                            ),
                        });
                    }
                    tracing::info!(
                        table = table_name.as_str(),
                        "Automated recovery from incomplete write succeeded; table is now writable"
                    );
                    // A protected-snapshot target is visible when the durable
                    // catalog pointer already equals it (the committed
                    // cross-partition append case). Refresh the provider's
                    // in-memory pointer/listing just as for a current-snapshot
                    // append; otherwise a long-lived provider would keep serving
                    // its pre-crash snapshot until reopened.
                    if durable_snapshot == wal.target_snapshot {
                        match wal.target_kind {
                            StagingWalTargetKind::CurrentSnapshot => {
                                recovered_current_snapshot_any = true;
                            }
                            StagingWalTargetKind::ProtectedSnapshot => {
                                recovered_protected_snapshots.push(wal.target_snapshot.clone());
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::error!(
                        table = table_name.as_str(),
                        error = %e,
                        "Automated recovery from incomplete write failed — manual intervention required"
                    );
                    return Err(Error::IncompleteWrite {
                        table: table_name,
                        message: format!(
                            "A previous write was interrupted while moving {} file(s) to '{}' (started at {}). Automated recovery was attempted but failed ({}). Manual resolution is required. The WAL file is located at '{wal_location}'.{extra}",
                            wal.staged_files.len(),
                            wal.target_snapshot,
                            wal.created_at,
                            e
                        ),
                    });
                }
            }
        }

        // A protected target became the durable current snapshot in the shared
        // cross-partition transaction. Rehydrate every catalog-backed
        // visibility input before publishing the pointer/listing under its
        // listing fence; a pointer-only refresh would leave stale deletions and
        // protected-snapshot thresholds after cancellation at COMMIT.
        for snapshot_id in recovered_protected_snapshots {
            self.publish_recovered_deferred_snapshot(&snapshot_id)
                .await?;
        }
        if recovered_current_snapshot_any {
            self.publish_current_snapshot_files_changed().await;
        }

        // WAL absent, or only process-local in-flight WALs remain. When no
        // in-flight append is known, clear any orphan pre-WAL staging files
        // and correct the flags so future writes take the fast path. Unparseable
        // committed WALs are errors above; only uncommitted tmp WALs are ignored.
        //
        // Cleanup is per-entry (`clear_orphan_staging_dirs`), never a whole-root
        // delete: an append registering concurrently with this pass must not
        // lose its staged files (the whole-root variant destroyed a pipelined
        // finalize's staging dir mid-move — observed live as a permanent
        // changes-stream failure).
        if !self.has_inflight_staging_appends() {
            self.clear_orphan_staging_dirs().await?;
            self.staging_wal_present().store(false, Ordering::Release);
        }
        Ok(())
    }

    /// Reconcile leftover staged appends after a cross-partition coordinator
    /// crash. The catalog pointer is the durable commit decision: protected
    /// targets equal to the pointer are completed; all others are rolled back.
    ///
    /// # Errors
    ///
    /// Returns an error if a WAL cannot be read, its durable outcome cannot be
    /// classified safely, or committed publication/rollback cannot complete.
    pub async fn recover_incomplete_writes(&self) -> Result<()> {
        let _write_guard = self.write_lock_arc().lock_owned().await;
        self.ensure_no_incomplete_write().await
    }

    /// The children of a local table's `_staging/` (none when it does not
    /// exist), listed in one blocking call: the pre-write gate lists it on
    /// every write, and each `tokio::fs` step is a trip of its own to the
    /// blocking pool. An entry whose type cannot be read is listed as a file,
    /// which sends recovery down its full pass.
    async fn local_staging_entries(&self) -> Result<Vec<LocalStagingEntry>> {
        let staging_root =
            Self::snapshot_dir_path(self.table_path(), self.table_id(), STAGING_DIR_NAME);
        tokio::task::spawn_blocking(move || {
            let entries = match std::fs::read_dir(&staging_root) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(e),
            };
            entries
                .map(|entry| {
                    let entry = entry?;
                    Ok(LocalStagingEntry {
                        staging_snapshot_id: format!(
                            "{STAGING_DIR_NAME}/{}",
                            entry.file_name().to_string_lossy()
                        ),
                        is_dir: entry.file_type().is_ok_and(|t| t.is_dir()),
                    })
                })
                .collect::<std::io::Result<Vec<_>>>()
        })
        .await
        .map_err(|join_error| Error::Internal {
            table: self.table_name().to_string(),
            message: format!("Failed to list the table's staging directory: {join_error}"),
        })?
        .map_err(|source| Error::IoError { source })
    }

    /// The files the staging WALs that target `snapshot_id` name: those a
    /// write has staged for the snapshot and may not have moved into it yet. A
    /// write's WAL names its files from before its commit until after its move.
    /// `None` when a WAL fails its checksum, so what it stages is not known.
    ///
    /// # Errors
    ///
    /// Returns an error when the staging WALs cannot be listed, read or parsed.
    pub(crate) async fn files_staged_for(
        &self,
        snapshot_id: &str,
    ) -> Result<Option<std::collections::HashSet<String>>> {
        let mut staged = std::collections::HashSet::new();
        for located in self.read_staging_wals().await? {
            match located.outcome {
                StagingWalOutcome::Parsed(wal) => {
                    if wal.target_snapshot == snapshot_id {
                        staged.extend(wal.staged_files);
                    }
                }
                StagingWalOutcome::Corrupt(_) => return Ok(None),
            }
        }
        Ok(Some(staged))
    }

    async fn read_staging_wals(&self) -> Result<Vec<LocatedStagingWal>> {
        if self.data_in_store() {
            self.read_staging_wals_s3().await
        } else {
            self.read_staging_wals_local().await
        }
    }

    async fn read_staging_wals_local(&self) -> Result<Vec<LocatedStagingWal>> {
        let mut wals = Vec::new();
        let staging_root =
            Self::snapshot_dir_path(self.table_path(), self.table_id(), STAGING_DIR_NAME);
        let top_level_wal = staging_root.join(STAGING_WAL_FILENAME);
        match tokio::fs::try_exists(&top_level_wal).await {
            Ok(true) => {
                let location = top_level_wal.to_string_lossy().to_string();
                return Err(Error::IncompleteWrite {
                    table: self.table_name().to_string(),
                    message: format!(
                        "Found unsupported top-level staging WAL at '{location}'. Cayenne staged appends now use isolated '_staging/<id>/' directories. Manual resolution is required."
                    ),
                });
            }
            Ok(false) => {}
            Err(e) => return Err(Error::IoError { source: e }),
        }

        let mut entries = match tokio::fs::read_dir(&staging_root).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(wals),
            Err(e) => return Err(Error::IoError { source: e }),
        };

        while let Some(entry) = entries.next_entry().await? {
            if !entry.file_type().await?.is_dir() {
                continue;
            }
            let child = entry.file_name().to_string_lossy().to_string();
            let staging_snapshot_id = format!("{STAGING_DIR_NAME}/{child}");
            if let Some(wal) = self.read_staging_wal_local_at(&staging_snapshot_id).await? {
                wals.push(wal);
            }
        }

        Ok(wals)
    }

    async fn read_staging_wal_local_at(
        &self,
        staging_snapshot_id: &str,
    ) -> Result<Option<LocatedStagingWal>> {
        let staging_dir =
            Self::snapshot_dir_path(self.table_path(), self.table_id(), staging_snapshot_id);
        let wal_path = staging_dir.join(STAGING_WAL_FILENAME);
        let location = wal_path.to_string_lossy().to_string();
        // Read raw bytes (not a String): a checksum-framed record is binary. The
        // envelope is auto-detected, so both framed and legacy pure-JSON records
        // are handled regardless of the current `integrity_checksums` setting.
        match tokio::fs::read(&wal_path).await {
            Ok(bytes) => match read_staging_wal(&bytes) {
                StagingWalRead::Parsed(wal) => Ok(Some(LocatedStagingWal {
                    staging_snapshot_id: staging_snapshot_id.to_string(),
                    outcome: StagingWalOutcome::Parsed(wal),
                    location,
                })),
                // The bytes are intact (checksum passed, or legacy
                // unchecksummed) but do not parse as a `StagingWal`. Keep the
                // conservative refuse-and-flag behavior: the record is not
                // corrupt, so we must not silently drop a possibly committed
                // append.
                StagingWalRead::Unreadable(e) => Err(Error::IncompleteWrite {
                    table: self.table_name().to_string(),
                    message: format!(
                        "Found unreadable staging WAL at '{location}': {e}. Refusing writes to avoid ignoring a possibly committed staged append. Manual resolution is required."
                    ),
                }),
                // The checksum envelope failed to verify → corrupt/torn record.
                // Signal it up so recovery discards the staging dir.
                StagingWalRead::Corrupt(reason) => Ok(Some(LocatedStagingWal {
                    staging_snapshot_id: staging_snapshot_id.to_string(),
                    outcome: StagingWalOutcome::Corrupt(reason),
                    location,
                })),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::IoError { source: e }),
        }
    }

    async fn read_staging_wals_s3(&self) -> Result<Vec<LocatedStagingWal>> {
        let config = self.require_object_store()?;
        let Some(staging_prefix) = self.snapshot_object_store_prefix(STAGING_DIR_NAME)? else {
            return Ok(Vec::new());
        };
        let objects: Vec<_> = config
            .store
            .list(Some(&staging_prefix))
            .try_collect()
            .await
            .map_err(|e| Error::ObjectStore {
                operation: "list staging WALs",
                table: self.table_name().to_string(),
                source: e,
            })?;

        let mut wals = Vec::new();
        for meta in objects {
            let Some(relative) = crate::object_relative(&staging_prefix, &meta.location) else {
                continue;
            };
            let staging_snapshot_id = if relative == STAGING_WAL_FILENAME {
                return Err(Error::IncompleteWrite {
                    table: self.table_name().to_string(),
                    message: format!(
                        "Found unsupported top-level staging WAL at '{}'. Cayenne staged appends now use isolated '_staging/<id>/' prefixes. Manual resolution is required.",
                        meta.location,
                    ),
                });
            } else if let Some(child) = relative.strip_suffix(&format!("/{STAGING_WAL_FILENAME}")) {
                format!("{STAGING_DIR_NAME}/{child}")
            } else {
                continue;
            };

            let location = meta.location.to_string();
            let result =
                config
                    .store
                    .get(&meta.location)
                    .await
                    .map_err(|e| Error::ObjectStore {
                        operation: "read staging WAL",
                        table: self.table_name().to_string(),
                        source: e,
                    })?;
            let bytes = result.bytes().await.map_err(|e| Error::ObjectStore {
                operation: "read staging WAL",
                table: self.table_name().to_string(),
                source: e,
            })?;
            // Auto-detect the checksum envelope (both framed and legacy
            // pure-JSON records are handled regardless of `integrity_checksums`).
            let outcome = match read_staging_wal(&bytes) {
                StagingWalRead::Parsed(wal) => StagingWalOutcome::Parsed(wal),
                StagingWalRead::Unreadable(e) => {
                    // Intact bytes that do not parse as a `StagingWal`:
                    // conservatively refuse (not corruption).
                    return Err(Error::IncompleteWrite {
                        table: self.table_name().to_string(),
                        message: format!(
                            "Found unreadable staging WAL at '{location}': {e}. Refusing writes to avoid ignoring a possibly committed staged append. Manual resolution is required."
                        ),
                    });
                }
                StagingWalRead::Corrupt(reason) => StagingWalOutcome::Corrupt(reason),
            };
            wals.push(LocatedStagingWal {
                staging_snapshot_id,
                outcome,
                location,
            });
        }

        Ok(wals)
    }
}

/// Record an append's data-file digests once its rows are visible. A failure
/// does not fail the append: post-write maintenance records the files,
/// hashing them then.
async fn record_staged_append_digests(
    table: &CayenneTableProvider,
    moved_into: &str,
    staged_digests: Vec<(String, u64, String)>,
) {
    if let Err(error) = table
        .record_staged_plain_append_digests(moved_into, staged_digests)
        .await
    {
        tracing::warn!(
            "Failed to record the digests of an append's data files for table {}; post-write maintenance records them: {error}",
            table.table_name(),
        );
    }
}

#[cfg(test)]
mod record_tests {
    use super::{StagingWal, StagingWalTargetKind};

    /// The staging WAL record of the builds before inline flushes staged their
    /// files: no `replaces_inlined`, and two target kinds.
    #[derive(Debug, serde::Deserialize)]
    #[expect(dead_code, reason = "only whether the record parses is asserted")]
    struct EarlierStagingWal {
        table_name: String,
        target_snapshot: String,
        #[serde(default)]
        target_kind: EarlierTargetKind,
        staged_files: Vec<String>,
        created_at: String,
    }

    #[derive(Debug, Default, serde::Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum EarlierTargetKind {
        #[default]
        CurrentSnapshot,
        ProtectedSnapshot,
    }

    fn wal(replaces_inlined: &[&str]) -> StagingWal {
        StagingWal {
            table_name: "logs".to_string(),
            target_snapshot: "s1".to_string(),
            target_kind: StagingWalTargetKind::CurrentSnapshot,
            staged_files: vec!["a.vortex".to_string()],
            created_at: "2026-12-10T00:00:00Z".to_string(),
            replaces_inlined: replaces_inlined.iter().map(ToString::to_string).collect(),
            commits_in_manifest: !replaces_inlined.is_empty(),
        }
    }

    /// An append's record is the record earlier builds wrote and read. An inline
    /// flush's and a transaction's each name a target kind they do not know, so
    /// they refuse it rather than finish it as an append; this build reads all
    /// three back as written.
    #[test]
    fn a_record_that_commits_in_the_manifest_is_one_earlier_builds_refuse() {
        let append = serde_json::to_string(&wal(&[])).expect("serialize an append's record");
        assert_eq!(
            append,
            r#"{"table_name":"logs","target_snapshot":"s1","target_kind":"current_snapshot","staged_files":["a.vortex"],"created_at":"2026-12-10T00:00:00Z"}"#
        );
        let flush = serde_json::to_string(&wal(&["e1", "e2"])).expect("serialize a flush's record");
        assert_eq!(
            flush,
            r#"{"table_name":"logs","target_snapshot":"s1","target_kind":"inline_flush","staged_files":["a.vortex"],"created_at":"2026-12-10T00:00:00Z","replaces_inlined":["e1","e2"]}"#
        );

        let transaction = serde_json::to_string(&StagingWal {
            commits_in_manifest: true,
            ..wal(&[])
        })
        .expect("serialize a transaction's record");
        assert_eq!(
            transaction,
            r#"{"table_name":"logs","target_snapshot":"s1","target_kind":"transaction","staged_files":["a.vortex"],"created_at":"2026-12-10T00:00:00Z"}"#
        );

        serde_json::from_str::<EarlierStagingWal>(&append)
            .expect("an earlier build reads an append's record");
        for (record, kind) in [(&flush, "inline_flush"), (&transaction, "transaction")] {
            let refused = serde_json::from_str::<EarlierStagingWal>(record)
                .expect_err("an earlier build must not read this record");
            assert!(
                refused
                    .to_string()
                    .contains(&format!("unknown variant `{kind}`")),
                "{refused}"
            );
        }

        for (record, replaced, commits_in_manifest) in [
            (&append, vec![], false),
            (&flush, vec!["e1", "e2"], true),
            (&transaction, vec![], true),
        ] {
            let read: StagingWal = serde_json::from_str(record).expect("read the record");
            assert_eq!(read.target_kind, StagingWalTargetKind::CurrentSnapshot);
            assert_eq!(read.replaces_inlined, replaced);
            assert_eq!(read.commits_in_manifest, commits_in_manifest, "{record}");
        }
    }

    /// A record whose kind and entries disagree is not one this build wrote, so
    /// it is not read as either kind.
    #[test]
    fn a_record_whose_kind_and_entries_disagree_is_refused() {
        for record in [
            r#"{"table_name":"logs","target_snapshot":"s1","target_kind":"inline_flush","staged_files":[],"created_at":"t"}"#,
            r#"{"table_name":"logs","target_snapshot":"s1","target_kind":"current_snapshot","staged_files":[],"created_at":"t","replaces_inlined":["e1"]}"#,
        ] {
            let refused = serde_json::from_str::<StagingWal>(record)
                .expect_err("a record whose kind and entries disagree");
            assert!(
                refused
                    .to_string()
                    .contains("names inline entries if and only if it is an inline flush's"),
                "{refused}"
            );
        }
    }

    #[test]
    fn a_record_that_commits_in_the_manifest_and_names_no_file_is_refused() {
        for record in [
            r#"{"table_name":"logs","target_snapshot":"s1","target_kind":"inline_flush","staged_files":[],"created_at":"t","replaces_inlined":["e1"]}"#,
            r#"{"table_name":"logs","target_snapshot":"s1","target_kind":"transaction","staged_files":[],"created_at":"t"}"#,
        ] {
            let refused = serde_json::from_str::<StagingWal>(record)
                .expect_err("a record that names no staged file");
            assert!(
                refused.to_string().contains(
                    "a staging WAL whose append commits in the manifest names no staged file"
                ),
                "{refused}"
            );
        }
    }
}
