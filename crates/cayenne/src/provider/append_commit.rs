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

//! Atomic publication of a fully validated append snapshot.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::OwnedMutexGuard;
use write_retry::{DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS, retry_backoff_delay};

use super::column_stats::ColumnStatsAccumulator;
use super::context::CayenneContext;
use super::first_load_pk::FirstLoadPkFilter;
use super::on_conflict::{OnConflictDeletions, PreparedOnConflictDeletionPublish};
use super::pk_index::PkDigestSet;
use super::table::{CayenneTableProvider, record_cayenne_write_phase};
use super::{Error, Result};
use crate::catalog::{CatalogResult, MetadataCatalog};
use crate::metastore::MetastoreTransaction;

/// Owns the write lock, and the mem-tier checkpoint lock a streaming write
/// validated under, until durable publication, visibility, and maintenance
/// bookkeeping are complete, including when the requesting task is cancelled.
pub(super) struct PreparedResolvedAppend {
    pub table: CayenneTableProvider,
    pub context: Arc<CayenneContext>,
    pub _write_guard: OwnedMutexGuard<()>,
    /// When autocommit `UPDATE` already held `write_lock`, `_write_guard` is a
    /// dummy (the mutex is not reentrant). This clone of the real owned hold
    /// keeps exclusive access until `commit`'s spawned task finishes, so
    /// cancelling the UPDATE stream cannot drop the lock mid-publish.
    /// Task-local [`super::write_lock_held`] does not propagate into
    /// `tokio::spawn`.
    pub _held_write_lock: Option<Arc<OwnedMutexGuard<()>>>,
    /// Holds the mem-tier checkpoint off until publication has acted on what
    /// validation decided about where each replaced row lives
    /// ([`CayenneTableProvider::lock_mem_tier_checkpoint_for_durable_write`]).
    /// `None` for a transaction's staged upsert, which does not take it.
    pub _checkpoint_guard: Option<OwnedMutexGuard<()>>,
    pub snapshot_id: String,
    pub rows: u64,
    pub stats: Arc<ColumnStatsAccumulator>,
    pub deletions: OnConflictDeletions,
    pub validated_keys: PkDigestSet,
    pub superseded: usize,
    pub into_empty_table: bool,
    pub first_load_pk_bloom: Option<FirstLoadPkFilter>,
    /// The write's admission (`super::hand_over`), held by `commit`'s task
    /// until the publication ends, so a provider opened over this one's pins
    /// waits for it even once the requesting task is cancelled.
    pub _permit: super::hand_over::WritePermit,
}

/// A failed publication, and whether its snapshot's files must be kept because
/// the catalog may reference them.
pub(super) struct Failure {
    pub(super) error: Error,
    pub(super) keep_files: bool,
}

impl Failure {
    fn discard(error: impl Into<Error>) -> Self {
        Self {
            error: error.into(),
            keep_files: false,
        }
    }
}

impl PreparedResolvedAppend {
    pub async fn commit(mut self) -> Result<u64> {
        let table_name = self.table.table_name().to_string();
        tokio::spawn(async move {
            #[cfg(test)]
            self.table.run_test_detached_publish_hook().await;
            match self.commit_inner().await {
                Ok(rows) => Ok(rows),
                Err(Failure { error, keep_files }) => {
                    self.table.clear_cached_pk_keyset();
                    if !keep_files {
                        super::staged_upsert::cleanup_orphan_snapshot_dir(
                            &self.table,
                            &self.snapshot_id,
                        )
                        .await;
                    }
                    Err(error)
                }
            }
        })
        .await
        .map_err(|source| Error::TaskPanicked {
            table: table_name,
            source,
        })?
    }

    async fn commit_inner(&mut self) -> std::result::Result<u64, Failure> {
        if self.rows == 0 {
            super::staged_upsert::cleanup_orphan_snapshot_dir(&self.table, &self.snapshot_id).await;
            return Ok(0);
        }
        let catalog = self.table.catalog().as_ref();
        self.table
            .sync_local_snapshot_dir(&self.snapshot_id)
            .await
            .map_err(Failure::discard)?;
        #[cfg(any(test, feature = "test-support"))]
        if let Some(pause) = commit_pause::take(self.table.table_id()) {
            pause().await;
        }
        // The commit names the new snapshot's files with their digests; hash
        // them now, before the locks scans also take.
        let _prehashed = self
            .table
            .prehash_new_snapshot_digests(&self.snapshot_id)
            .await;
        let lookup_runs = self
            .table
            .stage_lookup_runs(
                &self.snapshot_id,
                &self.table.uncommitted_files().files(&self.snapshot_id),
            )
            .await
            .map_err(Failure::discard)?;
        // Before the locks: the slow part of the index's commit must not hold
        // readers or this table's other writers back. Dropped, and so abandoned,
        // on every return below that does not publish the write.
        let publication = super::publication::prepare(self.table.publication_slot())
            .await
            .map_err(Failure::discard)?;
        let lock_start = Instant::now();
        let _visibility = self.table.visibility_lock_arc().lock_owned().await;
        let _fence = self.table.lock_listing_fence_write_owned().await;
        record_cayenne_write_phase(self.table.table_name(), "publish_lock_wait", lock_start);

        let publish_start = Instant::now();
        let mut prepared = self
            .table
            .prepare_on_conflict_deletions_for_staged_snapshot(
                std::mem::take(&mut self.deletions),
                self.snapshot_id.clone(),
                true,
            )
            .await
            .map_err(Failure::discard)?;
        prepared.publish_as_protected_snapshot = true;
        // The replacement snapshot and its inline tombstone become durable in
        // the same transaction. Restart must not depend on a later flag update.
        // The commit and the publish below run under the listing fence taken
        // above, so nothing is left to activate or flip at the publish.
        if let Some(payload) = prepared.durable_payload.as_mut()
            && let Some(tombstone) = payload.inline_tombstone.as_mut()
        {
            tombstone.published = true;
            prepared.tombstone_activation = super::on_conflict::TombstoneActivation::Committed;
        }
        let sequence = prepared.snapshot_sequence;
        // Named in the record that makes the snapshot live, so no crash leaves
        // its files named but never live.
        let manifest = self
            .table
            .new_protected_snapshot_manifest(&self.snapshot_id, sequence)
            .await
            .map_err(Failure::discard)?;
        let reserved_delta = self.table.reserve_live_rows_delta();
        let full_text_run = self
            .table
            .stage_full_text_run(
                &self.snapshot_id,
                &self.snapshot_id,
                &self.table.uncommitted_files().files(&self.snapshot_id),
            )
            .await
            .map_err(Failure::discard)?;
        // Held until the publish below, released if the commit did not happen,
        // and kept after an unknown outcome (see `hold_tombstone_until_publish`).
        let held_tombstone = (prepared.tombstone_activation
            == super::on_conflict::TombstoneActivation::Committed)
            .then(|| prepared.inlined_delete_id.clone())
            .flatten();
        if let Some(inlined_id) = held_tombstone.as_deref() {
            self.table.hold_tombstone_until_publish(inlined_id);
        }
        if let Err(failure) = commit_metadata(
            catalog,
            &mut prepared,
            &manifest,
            full_text_run.as_ref(),
            &lookup_runs,
        )
        .await
        {
            if !failure.keep_files
                && let Some(inlined_id) = held_tombstone.as_deref()
            {
                self.table.release_uncommitted_tombstone(inlined_id);
            }
            return Err(failure);
        }
        self.table.uncommitted_files().forget(&self.snapshot_id);

        let cas_start = Instant::now();
        self.table.publish_prepared_on_conflict_deletions(prepared);
        self.table.feed_staged_ivm_under_fence(None);
        // Still under the fence: no scan sees the new snapshot before the state
        // the write filled outside the table is published with it.
        super::publication::publish(self.table.table_name(), publication).await;
        let published_delta = reserved_delta.published(self.table.statistics_epoch());
        let retention = self.table.has_retention_delete_filters();
        let delta = i64::try_from(self.rows)
            .unwrap_or(i64::MAX)
            .saturating_sub(i64::try_from(self.superseded).unwrap_or(i64::MAX));
        self.table.schedule_post_write_maintenance(
            Some(Arc::clone(&self.stats)),
            true,
            retention,
            delta,
            published_delta,
        );
        if retention || self.into_empty_table {
            self.table.clear_cached_pk_keyset();
            if let Some(filter) = self.first_load_pk_bloom.take() {
                filter.install(&self.table);
            }
        } else {
            self.table
                .record_file_pk_keys(&self.validated_keys, sequence);
        }
        record_cayenne_write_phase(self.table.table_name(), "publish_cas", cas_start);
        record_cayenne_write_phase(self.table.table_name(), "publish", publish_start);
        self.context.record_publish_latency(publish_start.elapsed());
        Ok(self.rows)
    }
}

/// Commit the publications' tables at the append's acknowledgement point.
async fn commit_tables_at_acknowledgement(
    catalog: &dyn MetadataCatalog,
    publications: &[crate::catalog::CatalogPublication<'_>],
) -> crate::catalog::CatalogResult<()> {
    for publication in publications {
        crate::catalog::commit_at_acknowledgement_for(catalog, publication.table_id).await?;
    }
    Ok(())
}

async fn commit_metadata(
    catalog: &dyn MetadataCatalog,
    prepared: &mut PreparedOnConflictDeletionPublish,
    files: &[crate::metadata::SnapshotFile],
    full_text_run: Option<&crate::metadata::IndexRunRecord>,
    lookup_runs: &[crate::metadata::IndexRunRecord],
) -> std::result::Result<(), Failure> {
    for attempt in 1..=DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS {
        let publications: Vec<_> = prepared
            .catalog_publication()
            .into_iter()
            .map(|mut publication| {
                publication.files = files;
                publication.full_text_run = full_text_run;
                publication.lookup_runs = lookup_runs;
                publication
            })
            .collect();
        // The append is acknowledged when this returns, so its metastore change
        // commits now rather than waiting in a buffering catalog.
        let committed = match catalog.commit_publications(&publications).await {
            Ok(()) => commit_tables_at_acknowledgement(catalog, &publications).await,
            Err(error) => Err(error),
        };
        match committed {
            Ok(()) => {
                prepared.mark_catalog_committed();
                return Ok(());
            }
            Err(error)
                if attempt < DEFAULT_CONCURRENT_WRITE_MAX_ATTEMPTS
                    && crate::is_retryable_write_conflict(&error) =>
            {
                tokio::time::sleep(retry_backoff_delay(attempt)).await;
            }
            Err(error) => return resolve_failed_commit(catalog, prepared, error.into()).await,
        }
    }
    Err(Failure::discard(Error::WriteConflict {
        table: prepared.table.table_name().to_string(),
    }))
}

/// A COMMIT that reports a failure may still have committed. The snapshot's
/// sequence row commits with the rest of the publication, so it is read back
/// before anything is discarded: present, the publication stands; absent, it
/// never happened; unreadable, the files are kept and the table refuses writes
/// until it is reloaded.
pub(super) async fn resolve_failed_commit(
    catalog: &dyn MetadataCatalog,
    prepared: &mut PreparedOnConflictDeletionPublish,
    error: Error,
) -> std::result::Result<(), Failure> {
    let table = prepared.table.table_name().to_string();
    // A table in the object-native location reads its state back in the
    // background after a commit whose outcome is unknown, so its read-back
    // waits for that, rather than leaving the table unable to take writes until
    // a restart: the answer then says whether the publication stands.
    let read_back = if prepared.table.data_in_object_native_location() {
        snapshot_sequence_once_readable(
            catalog,
            prepared.table.table_id(),
            &prepared.target_snapshot_id,
        )
        .await
    } else {
        snapshot_sequence(
            catalog,
            prepared.table.table_id(),
            &prepared.target_snapshot_id,
        )
        .await
    };
    match read_back {
        Ok(Some(sequence)) if sequence == prepared.snapshot_sequence => {
            tracing::warn!(
                "Dataset '{table}': the metastore reported that a write failed to commit, but it did commit, so it is published. Cause: {error}"
            );
            prepared.mark_catalog_committed();
            Ok(())
        }
        Ok(_) => Err(Failure::discard(error)),
        Err(read_error) => {
            prepared.retain_files_for_wal_recovery();
            prepared.table.mark_publication_outcome_unknown();
            Err(Failure {
                error: super::table::unresolved_commit_error(
                    table,
                    "a write",
                    &error,
                    &read_error,
                    prepared.table.data_in_object_native_location(),
                ),
                keep_files: true,
            })
        }
    }
}

#[cfg(not(test))]
pub(crate) async fn commit_transaction(
    txn: Box<dyn MetastoreTransaction>,
    _table_id: &str,
) -> CatalogResult<()> {
    txn.commit().await
}

#[cfg(not(test))]
pub(super) async fn snapshot_sequence(
    catalog: &dyn MetadataCatalog,
    table_id: &str,
    snapshot_id: &str,
) -> CatalogResult<Option<i64>> {
    catalog.get_snapshot_sequence(table_id, snapshot_id).await
}

/// How long a write whose commit's outcome is unknown waits for its dataset to
/// read its state back before it gives up and reports the outcome as unknown.
const UNKNOWN_OUTCOME_READ_BACK_WAIT: std::time::Duration =
    crate::metastore::object_native::READ_BACK_WAIT;

/// [`snapshot_sequence`], retried while the dataset's state cannot be read (see
/// [`once_readable`]).
pub(super) async fn snapshot_sequence_once_readable(
    catalog: &dyn MetadataCatalog,
    table_id: &str,
    snapshot_id: &str,
) -> CatalogResult<Option<i64>> {
    once_readable(|| snapshot_sequence(catalog, table_id, snapshot_id)).await
}

/// `read`, retried with a doubling wait while the dataset's state cannot be
/// read (it is reading its state back after a commit whose outcome is unknown),
/// for up to [`UNKNOWN_OUTCOME_READ_BACK_WAIT`]. The deadline bounds each read
/// too, since a read can wait for the read-back itself.
pub(super) async fn once_readable<T, F, Fut>(mut read: F) -> CatalogResult<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = CatalogResult<T>>,
{
    let deadline = tokio::time::Instant::now() + UNKNOWN_OUTCOME_READ_BACK_WAIT;
    let mut wait = std::time::Duration::from_millis(20);
    loop {
        let error = match tokio::time::timeout_at(deadline, read()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) => error,
            Err(_) => {
                return Err(crate::catalog::CatalogError::InvalidOperationNoSource {
                    message: format!(
                        "the dataset did not finish reading its state back within {} s",
                        UNKNOWN_OUTCOME_READ_BACK_WAIT.as_secs()
                    ),
                });
            }
        };
        if tokio::time::Instant::now() + wait >= deadline {
            return Err(error);
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(std::time::Duration::from_secs(2));
    }
}

#[cfg(test)]
pub(crate) async fn commit_transaction(
    txn: Box<dyn MetastoreTransaction>,
    table_id: &str,
) -> CatalogResult<()> {
    use test_seams::CommitFault;
    let fault = test_seams::commit_fault(table_id);
    let committed = if fault == Some(CommitFault::RolledBack) {
        txn.rollback().await
    } else {
        txn.commit().await
    };
    match (committed, fault) {
        (Ok(()), Some(_)) => Err(crate::catalog::CatalogError::InvalidOperationNoSource {
            message: "injected commit failure".to_string(),
        }),
        (committed, _) => committed,
    }
}

#[cfg(test)]
pub(super) async fn snapshot_sequence(
    catalog: &dyn MetadataCatalog,
    table_id: &str,
    snapshot_id: &str,
) -> CatalogResult<Option<i64>> {
    if test_seams::read_back_fails(table_id) {
        return Err(crate::catalog::CatalogError::InvalidOperationNoSource {
            message: "injected read-back failure".to_string(),
        });
    }
    catalog.get_snapshot_sequence(table_id, snapshot_id).await
}

/// Faults and pauses a test sets on one table's next resolved-append commit.
#[cfg(test)]
pub(crate) mod test_seams {
    use std::collections::HashMap;
    use std::sync::LazyLock;

    use parking_lot::Mutex;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum CommitFault {
        /// The catalog transaction commits, then reports a failure.
        CommittedButReported,
        /// As [`Self::CommittedButReported`], and reading the outcome back fails.
        CommittedUnreadable,
        /// The catalog transaction rolls back, then reports a failure.
        RolledBack,
    }

    pub(crate) use super::commit_pause::{Pause, pause_before_commit};

    static FAULTS: LazyLock<Mutex<HashMap<String, CommitFault>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(crate) fn inject(table_id: &str, fault: CommitFault) {
        FAULTS.lock().insert(table_id.to_string(), fault);
    }

    pub(super) fn commit_fault(table_id: &str) -> Option<CommitFault> {
        FAULTS.lock().get(table_id).copied()
    }

    pub(super) fn read_back_fails(table_id: &str) -> bool {
        FAULTS.lock().remove(table_id) == Some(CommitFault::CommittedUnreadable)
    }
}

/// A pause in one table's next append publication, resolved or plain, after its
/// files are written and before it takes the locks that publish them. The tests
/// of the crates above Cayenne reach it through `cayenne::test_support`.
#[cfg(any(test, feature = "test-support"))]
pub mod commit_pause {
    use std::collections::HashMap;
    use std::sync::LazyLock;

    use parking_lot::Mutex;

    /// What a paused commit runs before it goes on.
    pub type Pause = Box<dyn FnOnce() -> futures::future::BoxFuture<'static, ()> + Send>;

    static PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    /// Run `pause` in the next append publication of the table `table_id`, before
    /// it takes the visibility locks.
    pub fn pause_before_commit(table_id: &str, pause: Pause) {
        PAUSES.lock().insert(table_id.to_string(), pause);
    }

    pub(crate) fn take(table_id: &str) -> Option<Pause> {
        PAUSES.lock().remove(table_id)
    }
}
