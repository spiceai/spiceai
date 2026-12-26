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

//! File-based deletion sink for time-based retention.
//!
//! Deletes entire Vortex files whose data is fully expired according to the
//! retention threshold. Files are eligible for deletion when their per-file
//! column statistics show `max(retention_col) < threshold` and no row with a
//! NULL in the retention column, which retention keeps.
//!
//! Only the scheduled time-retention pass deletes through this sink
//! (`util::session_state::TimeRetentionDelete`). An expired row in a file it
//! keeps stays stored, and every scan's retention filter hides it. A `DELETE`
//! or `UPDATE` statement has no such filter behind it, so it never comes here.
//!
//! Unlike [`CayenneDeletionSink`](super::CayenneDeletionSink), which marks
//! individual rows as deleted via deletion vectors, this sink physically
//! removes data files from the filesystem or object store.
//!
//! For PK-based tables with protected snapshots, the sink also scans protected
//! snapshot directories and removes eligible files from them. When a protected
//! snapshot directory is fully emptied, the sink performs additional cleanup:
//! it clears the snapshot sequence from the catalog, removes the entry
//! from the in-memory protected snapshots map, and deletes the empty snapshot
//! data directory from disk.

use crate::catalog::MetadataCatalog;
use crate::provider::Error;
use crate::provider::retention::extract_retention_column_and_threshold;
use crate::provider::table::CayenneTableProvider;
use arc_swap::ArcSwap;
use arrow::datatypes::Field;
use async_trait::async_trait;
use data_components::delete::DeletionSink;
use datafusion::datasource::listing::ListingTable;
use datafusion::execution::TaskContext;
use datafusion::execution::context::SessionContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion_catalog::TableProvider;
use datafusion_common::stats::Precision;
use datafusion_common::{ColumnStatistics, ScalarValue};
use datafusion_expr::Expr;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::Mutex as TokioMutex;
use vortex_datafusion::VortexFormat;

/// Result from file-based deletion, including metadata for post-delete cleanup.
#[derive(Debug)]
pub(crate) struct FileBasedDeletionResult {
    /// Total number of rows deleted across all files.
    pub total_deleted_rows: u64,
    /// IDs of protected snapshots that were fully emptied
    /// (all files expired and deleted).
    pub emptied_snapshot_ids: Vec<String>,
    /// Snapshot directory URLs where files were actually deleted.
    /// Used for targeted list-files cache invalidation.
    pub invalidated_snapshot_urls: Vec<String>,
}

/// Result of scanning a single listing table for retention-eligible files.
struct DeletionCheckScanResult {
    /// Files whose `max(retention_col) < threshold`.
    files: Vec<(ObjectMeta, Option<usize>)>,
    /// `true` when every file in the table matched — the table is fully expired.
    all_matched: bool,
}

/// What a file's listed statistics for the retention column say of whether
/// retention removes every row in the file.
///
/// Retention removes a row whose time is before the threshold and keeps a row
/// whose time is NULL (`col < threshold` is not true for it). `max` leaves NULLs
/// out, so the greatest time alone does not decide a file.
#[derive(Debug, PartialEq, Eq)]
enum WholeFileExpiry {
    /// The greatest time is before the threshold and no row has a NULL time.
    Expired,
    /// The greatest time is before the threshold, and the count of rows with a
    /// NULL time is an estimate of none. A listed count is an estimate once the
    /// file has deleted rows, and an estimate proves nothing. The file's own
    /// footer decides ([`footer_counts_no_null_time`]).
    ExpiredUnlessNullTime,
    /// Not proven: the file is kept, and reads hide its expired rows.
    Kept,
}

fn whole_file_expiry(
    col_stats: &ColumnStatistics,
    time_is_nullable: bool,
    retention_threshold: &ScalarValue,
) -> WholeFileExpiry {
    let every_time_is_expired = col_stats
        .max_value
        .get_value()
        .is_some_and(|max_val| max_val < retention_threshold);
    if !every_time_is_expired {
        return WholeFileExpiry::Kept;
    }
    if !time_is_nullable {
        return WholeFileExpiry::Expired;
    }
    match col_stats.null_count {
        Precision::Exact(0) => WholeFileExpiry::Expired,
        Precision::Inexact(0) => WholeFileExpiry::ExpiredUnlessNullTime,
        _ => WholeFileExpiry::Kept,
    }
}

/// Whether the footer of the data file `object` counts no row with a NULL in
/// the column `time`.
///
/// A footer describes the rows its file stores, whatever a delete has removed
/// since, and a delete only removes rows. So a footer count of none holds for
/// the rows left too, where the count a listing gives for a file with deleted
/// rows is an estimate.
///
/// The footer is the one the runtime's footer cache holds, where the listing
/// that named the file put it when it read the file's statistics. It is read
/// from the file only when the cache no longer holds it. `lookups` counts
/// which of the two this call was.
async fn footer_counts_no_null_time(
    listing_table: &ListingTable,
    runtime_env: &RuntimeEnv,
    store: &Arc<dyn ObjectStore>,
    object: &ObjectMeta,
    time: &Field,
    lookups: &mut FooterLookups,
) -> crate::provider::Result<bool> {
    let format: &dyn std::any::Any = listing_table.options().format.as_ref();
    let Some(format) = format.downcast_ref::<VortexFormat>() else {
        return Ok(false);
    };
    let in_cache = runtime_env
        .cache_manager
        .get_file_metadata_cache()
        .get(&object.location)
        .is_some_and(|entry| entry.is_valid_for(object));
    if in_cache {
        lookups.in_cache += 1;
    } else {
        lookups.read += 1;
    }
    let footer = format.file_footer(runtime_env, store, object).await?;
    let null_count = footer
        .statistics()
        .and_then(|statistics| vortex_datafusion::column_stats(statistics, time.name()))
        .map(|(stats, dtype)| {
            crate::stats::stats_set_to_column_stats(&stats, &dtype, Some(time.data_type()))
                .null_count
        });
    Ok(null_count == Some(Precision::Exact(0)))
}

/// The footers one retention pass over one listing asked
/// [`footer_counts_no_null_time`] for.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FooterLookups {
    /// Footers the runtime's footer cache held: no file was read for them.
    pub(crate) in_cache: u64,
    /// Footers the cache did not hold: each cost a read of its file.
    pub(crate) read: u64,
}

/// File-based deletion sink for time-based retention.
///
/// Discovers files eligible for deletion based on per-file column statistics
/// and deletes them from the filesystem. Used for tables with `retention_period`
/// configured, for both position-based and PK-based deletion strategies.
///
/// # Workflow
///
/// 1. Parse the filter expression to extract column name and threshold scalar.
/// 2. Call [`list_files_for_scan`] to enumerate files with per-file statistics
///    for the main listing table and all protected snapshot tables.
/// 3. For each file, check if `max(retention_col) < threshold` — if so, the
///    file is eligible for deletion (all rows are expired).
/// 4. Delete eligible files from the filesystem.
/// 5. Identify protected snapshots that are fully emptied.
/// 6. Return the total number of deleted rows and cleanup metadata.
pub struct FileBasedDeletionSink {
    /// Main listing table to enumerate files and collect per-file statistics.
    listing_table: Arc<ArcSwap<ListingTable>>,
    /// The retention filter expression (e.g., `event_time < literal`).
    filter: Expr,
    /// Table name for logging.
    table_name: String,
    /// Metadata catalog for clearing snapshot sequence records.
    catalog: Arc<dyn MetadataCatalog>,
    /// In-memory protected snapshots map (shared with `CayenneTableProvider`).
    protected_snapshots: Arc<ArcSwap<HashMap<String, i64>>>,
    /// Table ID for catalog operations.
    table_id: String,
    /// A write-clone of the owning provider (shares all of its `Arc`-backed
    /// state). Used during orphaned-DV cleanup to read the live current-snapshot
    /// ID (folded into the surviving-sequence floor) and to prune the in-memory
    /// PK deletion index of the tombstones whose delete files were removed, so
    /// the memory is reclaimed immediately rather than only on the next reload.
    provider: CayenneTableProvider,
    /// Table base path for constructing snapshot directory paths.
    table_path: String,
    /// Shared runtime environment for cache invalidation after file deletion.
    runtime_env: Arc<RuntimeEnv>,
    /// Shared write lock to prevent concurrent writes/refreshes from racing with deletions.
    write_lock: Arc<TokioMutex<()>>,
    /// Shared listing fence. Acquired in write mode during physical file
    /// deletion so concurrent scans cannot begin plan-build against a
    /// listing that includes a file we are about to unlink. Without this,
    /// a scan can capture file paths during plan-build, release its read
    /// fence, and then fail with `NotFound` when its plan executes against
    /// a file retention just removed.
    listing_fence: Arc<tokio::sync::RwLock<()>>,
}

impl FileBasedDeletionSink {
    /// Create a new file-based deletion sink.
    ///
    /// # Arguments
    ///
    /// * `listing_table` - Main listing table for the current snapshot.
    /// * `filter` - Retention filter expression.
    /// * `table_name` - Table name for logging.
    /// * `catalog` - Metadata catalog for clearing snapshot sequence records.
    /// * `protected_snapshots` - In-memory protected snapshots map.
    /// * `table_id` - Table ID for catalog operations.
    /// * `provider` - A write-clone of the owning provider (shared `Arc` state),
    ///   used for orphaned-DV cleanup (current-snapshot lookup + deletion-index prune).
    /// * `table_path` - Table base path for snapshot directory construction.
    /// * `runtime_env` - Shared runtime environment for cache invalidation.
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        listing_table: Arc<ArcSwap<ListingTable>>,
        filter: Expr,
        table_name: String,
        catalog: Arc<dyn MetadataCatalog>,
        protected_snapshots: Arc<ArcSwap<HashMap<String, i64>>>,
        table_id: String,
        provider: CayenneTableProvider,
        table_path: String,
        runtime_env: Arc<RuntimeEnv>,
        write_lock: Arc<TokioMutex<()>>,
        listing_fence: Arc<tokio::sync::RwLock<()>>,
    ) -> Self {
        Self {
            listing_table,
            filter,
            table_name,
            catalog,
            protected_snapshots,
            table_id,
            provider,
            table_path,
            runtime_env,
            write_lock,
            listing_fence,
        }
    }

    /// Discover files eligible for retention-based deletion.
    ///
    /// Lists all files via [`ListingTable::list_files_for_scan`] and checks
    /// per-file column statistics. A file is eligible when its
    /// `max(retention_col) < threshold` — meaning all rows in the file are
    /// older than the retention threshold.
    ///
    /// Returns a [`DeletionScanResult`] containing the eligible files and
    /// whether *all* files in the table matched (i.e. the table is fully
    /// expired and can be cleaned up).
    ///
    /// # Errors
    ///
    /// Returns an error if the listing table lock is poisoned, files cannot be
    /// listed, or the retention column is not found in the schema.
    async fn retention_eligible_files(
        &self,
        ctx: &SessionContext,
        listing_table: &ListingTable,
        object_store: &Arc<dyn ObjectStore>,
        retention_col: &str,
        retention_threshold: &ScalarValue,
    ) -> crate::provider::Result<DeletionCheckScanResult> {
        // Call list_files_for_scan — lists all files + collects per-file stats.
        // collect_stat is true by default via SessionConfig::default().
        let list_result = listing_table
            .list_files_for_scan(&ctx.state(), &[], None)
            .await?;
        let file_groups = list_result.file_groups;

        // Find the column index for the retention column
        let schema = listing_table.schema();
        let col_idx = schema.index_of(retention_col)?;
        let time = schema.field(col_idx);
        let time_is_nullable = time.is_nullable();

        // Filter: file is eligible when every row in it is past the threshold
        let mut total_files: usize = 0;
        let mut eligible = Vec::new();
        let mut footers = FooterLookups::default();
        for file_group in &file_groups {
            for file in file_group.iter() {
                total_files += 1;
                let stats = file.statistics.as_ref();

                // No stats → don't delete (safe default)
                let expiry = stats
                    .and_then(|s| s.column_statistics.get(col_idx))
                    .map_or(WholeFileExpiry::Kept, |col_stats| {
                        whole_file_expiry(col_stats, time_is_nullable, retention_threshold)
                    });
                let dominated = match expiry {
                    WholeFileExpiry::Expired => true,
                    WholeFileExpiry::ExpiredUnlessNullTime => {
                        footer_counts_no_null_time(
                            listing_table,
                            ctx.runtime_env().as_ref(),
                            object_store,
                            &file.object_meta,
                            time,
                            &mut footers,
                        )
                        .await?
                    }
                    WholeFileExpiry::Kept => false,
                };

                if dominated {
                    let num_rows = stats.and_then(|s| s.num_rows.get_value().copied());
                    eligible.push((file.object_meta.clone(), num_rows));
                }
            }
        }

        if footers != FooterLookups::default() {
            tracing::debug!(
                table = %self.table_name,
                footers_in_cache = footers.in_cache,
                footers_read = footers.read,
                "Retention pass asked data file footers whether a row has no time"
            );
        }
        #[cfg(test)]
        self.provider.tally_retention_footer_lookups(footers);

        Ok(DeletionCheckScanResult {
            all_matched: !eligible.is_empty() && eligible.len() == total_files,
            files: eligible,
        })
    }

    /// Delete eligible files from an object store.
    ///
    /// Returns the total number of deleted rows.
    async fn delete_eligible_files(
        &self,
        eligible_files: &[(ObjectMeta, Option<usize>)],
        object_store: &dyn ObjectStore,
        source: &str,
    ) -> crate::provider::Result<u64> {
        let mut total_rows: u64 = 0;
        let mut deleted_count: u64 = 0;
        let mut retired_cache_paths = HashSet::new();
        let mut delete_error = None;

        if !eligible_files.is_empty() {
            // The write lock and listing fence keep new captures out until the
            // deletion finishes. Reject cached views before unlinking any file.
            self.provider.invalidate_scan_views_before_file_removal();
        }

        for (meta, num_rows) in eligible_files {
            let row_count = num_rows.unwrap_or(0);
            let Ok(rows) = u64::try_from(row_count) else {
                delete_error = Some(Error::Internal {
                    table: self.table_name.clone(),
                    message: format!(
                        "Retention: invalid row count {row_count} for file {} (cannot convert to u64)",
                        meta.location
                    ),
                });
                break;
            };
            // Delete the file from the object store. This does not invalidate the listing table cache; cache invalidation is handled separately.
            match object_store.delete(&meta.location).await {
                Ok(()) => {
                    total_rows = total_rows.saturating_add(rows);
                    deleted_count += 1;
                    retired_cache_paths.insert(meta.location.clone());

                    tracing::debug!(
                        table = %self.table_name,
                        path = %meta.location,
                        size = meta.size,
                        num_rows = num_rows.unwrap_or(0),
                        "Retention: deleted expired file"
                    );
                }
                Err(object_store::Error::NotFound { .. }) => {
                    // File already deleted (race with another retention check) — safe to ignore
                    retired_cache_paths.insert(meta.location.clone());
                    tracing::debug!(
                        table = %self.table_name,
                        path = %meta.location,
                        "Retention: file already deleted (NotFound)"
                    );
                }
                Err(e) => {
                    tracing::error!(
                        table = %self.table_name,
                        path = %meta.location,
                        error = %e,
                        "Retention: failed to delete expired file"
                    );
                    delete_error = Some(Error::ObjectStore {
                        operation: "delete expired retention file",
                        table: self.table_name.clone(),
                        source: e,
                    });
                    break;
                }
            }
        }

        // Exact paths are invalidated only after DeleteObject confirms that the
        // object is absent. Do this even when a later delete failed so every
        // file already removed by this partial batch releases its cached
        // segments immediately and cannot disappear from a later directory
        // listing before ever being invalidated.
        let removed_files: Vec<_> = retired_cache_paths.iter().cloned().collect();
        self.provider
            .invalidate_retired_paths(retired_cache_paths)
            .await;
        self.remove_manifest_rows(&removed_files).await;
        self.provider
            .retire_position_deletes_of_removed_files(&removed_files)
            .await;
        if let Some(error) = delete_error {
            return Err(error);
        }

        tracing::debug!(
            table = %self.table_name,
            source,
            "Evicted {deleted_count} file(s), {total_rows} row(s)"
        );

        Ok(total_rows)
    }

    /// Drop the snapshot-manifest rows (`cayenne_snapshot_file`) of data files this
    /// sink removed, so the manifest goes on naming only files their snapshot still
    /// holds. Opening the table compares the manifest with the files on disk, and a
    /// row left for a file retention removed would read as a file lost outside Spice.
    ///
    /// Each path ends `<snapshot_id>/<file name>`, the manifest's key. Best-effort,
    /// like the rest of the post-delete cleanup: the files are already gone, and a
    /// row left behind is dropped the next time the manifest is rebuilt from the
    /// directory listing.
    async fn remove_manifest_rows(&self, removed_files: &[object_store::path::Path]) {
        let mut by_snapshot: HashMap<String, Vec<String>> = HashMap::new();
        for path in removed_files {
            let parts: Vec<_> = path.parts().collect();
            let [.., snapshot_id, file_name] = parts.as_slice() else {
                continue;
            };
            by_snapshot
                .entry(snapshot_id.as_ref().to_string())
                .or_default()
                .push(file_name.as_ref().to_string());
        }
        for (snapshot_id, file_names) in by_snapshot {
            if let Err(error) = self
                .catalog
                .remove_snapshot_files(&self.table_id, &snapshot_id, &file_names)
                .await
            {
                tracing::warn!(
                    table = %self.table_name,
                    snapshot_id,
                    %error,
                    "Retention: failed to drop the snapshot-manifest rows of deleted files"
                );
            }
        }
    }

    /// Internal implementation that returns structured deletion results
    /// including cleanup metadata for post-delete operations.
    pub(crate) async fn delete_from_internal(
        &self,
    ) -> crate::provider::Result<FileBasedDeletionResult> {
        // Parse the filter expression to extract column name and threshold
        let (col_name, _op, threshold) = extract_retention_column_and_threshold(&self.filter)
            .map_err(|e| Error::Internal {
                table: self.table_name.clone(),
                message: format!("Failed to extract retention column and threshold: {e}"),
            })?;

        tracing::debug!(
            table = %self.table_name,
            column = %col_name,
            threshold = %threshold,
            "File-based retention: discovering eligible files"
        );

        // Wait-free ArcSwap snapshot. Concurrent refreshes are serialized by
        // the table-level write lock, which is held for the duration of the
        // calling write operation.
        let listing_table = self.listing_table.load_full();

        // Use the shared RuntimeEnv which has S3 object stores pre-registered.
        // Vortex footer/segment caches live inside the VortexFormat embedded in the
        // shared ListingTable and are unaffected by this SessionContext.
        let ctx = SessionContext::new_with_config_rt(
            util::session_state::session_config(),
            Arc::clone(&self.runtime_env),
        );

        // Get the object store for file deletion
        let object_store_url = listing_table
            .table_paths()
            .first()
            .map(datafusion_datasource::ListingTableUrl::object_store)
            .ok_or_else(|| Error::Internal {
                table: self.table_name.clone(),
                message: "Table has no paths".to_string(),
            })?;

        let object_store: Arc<dyn ObjectStore> = ctx
            .runtime_env()
            .object_store_registry
            .get_store(object_store_url.as_ref())?;

        let mut total_deleted_rows: u64 = 0;
        let mut invalidated_snapshot_urls = Vec::new();

        // 1. Discover and delete eligible files from the main listing table
        let main_scan = self
            .retention_eligible_files(&ctx, &listing_table, &object_store, &col_name, &threshold)
            .await?;

        if !main_scan.files.is_empty() {
            let rows = self
                .delete_eligible_files(&main_scan.files, object_store.as_ref(), "main")
                .await?;
            total_deleted_rows = total_deleted_rows.saturating_add(rows);

            if let Some(url) = listing_table.table_paths().first() {
                invalidated_snapshot_urls.push(url.as_str().to_string());
            }
        }

        // 2. Discover and delete eligible files from protected snapshot tables.
        // Resolve listings here, inside `write_lock`, so a snapshot published
        // after plan build is not invisible to this delete (#14217).
        let mut emptied_snapshot_ids = Vec::new();
        let protected_snapshot_tables = if self.provider.is_position_based() {
            None
        } else {
            Some(
                self.provider
                    .build_protected_snapshot_listing_tables()?
                    .into_iter()
                    .map(|(snapshot_id, _, table)| (snapshot_id, table))
                    .collect::<Vec<_>>(),
            )
        };

        for (idx, (snapshot_id, snapshot_table)) in
            protected_snapshot_tables.iter().flatten().enumerate()
        {
            let scan_result = self
                .retention_eligible_files(
                    &ctx,
                    snapshot_table,
                    &object_store,
                    &col_name,
                    &threshold,
                )
                .await?;

            if scan_result.files.is_empty() {
                continue;
            }

            let source = format!("snapshot[{idx}]");
            let rows = self
                .delete_eligible_files(&scan_result.files, object_store.as_ref(), &source)
                .await?;
            total_deleted_rows = total_deleted_rows.saturating_add(rows);

            if let Some(url) = snapshot_table.table_paths().first() {
                invalidated_snapshot_urls.push(url.as_str().to_string());
            }

            if scan_result.all_matched {
                tracing::debug!(
                    table = %self.table_name,
                    snapshot_id,
                    "Protected snapshot fully emptied by file-based retention"
                );
                emptied_snapshot_ids.push(snapshot_id.clone());
            }
        }

        if total_deleted_rows == 0 {
            tracing::debug!(
                table = %self.table_name,
                "File-based retention: no eligible files found"
            );
        }

        Ok(FileBasedDeletionResult {
            total_deleted_rows,
            emptied_snapshot_ids,
            invalidated_snapshot_urls,
        })
    }
}

#[async_trait]
impl DeletionSink for FileBasedDeletionSink {
    async fn delete_from(
        &self,
        _context: Arc<TaskContext>,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        // Acquire write lock to prevent racing with concurrent inserts or catalog refreshes.
        let _write_guard = if crate::provider::write_lock_held::is_held() {
            None
        } else {
            Some(self.write_lock.lock().await)
        };
        self.provider.ensure_publication_outcome_known()?;
        // The delete runs until this drops (`crate::provider::hand_over`).
        let _permit = self.provider.admit_write()?;
        // Materialize pending inline rows in THIS hold so retention sees the
        // same files the later listing scan will delete (#14217).
        self.provider
            .checkpoint_inlined_data_if_present_for_delete()
            .await?;
        // Acquire the listing fence in write mode so new scan plan-builds
        // cannot resolve a file listing while we are physically unlinking
        // files. In-flight scans that already released their read fence
        // remain at small risk (their plan-execute may race), but Unix
        // unlink semantics keep already-opened handles valid; the residual
        // window is between plan-build return and file open.
        let _listing_guard = self.listing_fence.write().await;

        let unknown = self.provider.left_keys().note_unknown();
        let result = self.delete_from_internal().await?;
        if result.total_deleted_rows == 0 {
            self.provider.left_keys().take_back(unknown);
        }

        // Invalidate the list-files cache for snapshot directories where
        // files were deleted, so the next scan sees the updated listing.
        for url in &result.invalidated_snapshot_urls {
            CayenneTableProvider::invalidate_list_files_cache(&self.runtime_env, url);
        }

        // Clean up emptied protected snapshots: catalog, in-memory map, and directory.
        // Removing snapshots raises the surviving-sequence floor, which can orphan
        // key-based deletion vectors that only shadowed the now-deleted rows (issue
        // #9388). The actual orphaned-DV sweep runs OFF this critical section — it is
        // a lock-free, throttled background pass on the dedicated compaction runtime
        // (`schedule_orphan_dv_sweep`), so it never extends the `write_lock` /
        // `listing_fence` window that CDC ingest and scans contend on here. We only
        // signal it; the sweep is throttled and will only reclaim orphaned DVs once enough
        // orphans accumulate (see `ORPHANED_DV_CLEANUP_MIN_FILES`).
        if !result.emptied_snapshot_ids.is_empty() {
            self.cleanup_emptied_snapshots(&result.emptied_snapshot_ids)
                .await;
            self.provider.schedule_orphan_dv_sweep();
        }

        Ok(result.total_deleted_rows)
    }
}

impl FileBasedDeletionSink {
    /// Clean up protected snapshots that were fully emptied by file-based retention.
    ///
    /// For each emptied snapshot:
    /// 1. Remove the snapshot sequence (roster row) from the catalog.
    /// 2. Delete the snapshot's `cayenne_snapshot_file` manifest rows and its
    ///    `cayenne_snapshot_file_statistics` stats-cache rows from the catalog.
    ///    The append maintenance lane wrote these rows while the snapshot was
    ///    live and populated; nothing else reconciles them once retention has
    ///    physically removed the files, so skipping this leaks metastore rows.
    /// 3. Remove the entry from the in-memory `protected_snapshots` map.
    /// 4. Delete the now-empty snapshot directory from disk.
    ///
    /// Errors are logged as warnings but do not fail the overall delete operation
    /// — the data files are already removed, so cleanup is best-effort.
    async fn cleanup_emptied_snapshots(&self, emptied_ids: &[String]) {
        for snapshot_id in emptied_ids {
            // 1. Remove snapshot sequence from catalog
            if let Err(e) = self
                .catalog
                .clear_snapshot_sequence(&self.table_id, snapshot_id)
                .await
            {
                tracing::warn!(
                    "Failed to clear snapshot sequence for snapshot {snapshot_id} in table {}: {e}",
                    self.table_name
                );
                continue;
            }

            // 2. Delete the snapshot's manifest rows and stats-cache rows so
            //    they do not leak once retention has removed the physical files.
            //    Best-effort: on failure warn and continue, the roster row is
            //    already gone.
            if let Err(e) = self
                .catalog
                .clear_snapshot_cached_metadata(&self.table_id, snapshot_id)
                .await
            {
                tracing::warn!(
                    "Failed to clear cached metadata for snapshot {snapshot_id} in table {}: {e}",
                    self.table_name
                );
            }

            // 3. Remove from in-memory map (copy-on-write atomic publish)
            self.protected_snapshots.rcu(|current| {
                let mut new_map = (**current).clone();
                new_map.remove(snapshot_id);
                Arc::new(new_map)
            });

            // 4. Delete the empty snapshot directory. An object-store table has
            // no directories, and its files were removed above.
            let snapshot_dir = std::path::PathBuf::from(&self.table_path)
                .join(&self.table_id)
                .join(snapshot_id);
            let removed = if self.provider.data_in_store() {
                Ok(())
            } else {
                tokio::fs::remove_dir_all(&snapshot_dir).await
            };
            match removed {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    tracing::warn!(
                        "Failed to remove empty snapshot directory {}: {e}",
                        snapshot_dir.display()
                    );
                }
            }

            tracing::debug!(
                "Cleaned up emptied protected snapshot {snapshot_id} for table {}",
                self.table_name
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time_stats(max: Option<i64>, null_count: Precision<usize>) -> ColumnStatistics {
        let mut stats = ColumnStatistics::new_unknown();
        stats.max_value = max.map_or(Precision::Absent, |value| {
            Precision::Exact(ScalarValue::Int64(Some(value)))
        });
        stats.null_count = null_count;
        stats
    }

    #[test]
    fn a_file_that_may_hold_a_null_time_is_never_removed_whole() {
        let threshold = ScalarValue::Int64(Some(10));
        let expiry = |max: Option<i64>, null_count: Precision<usize>, nullable: bool| {
            whole_file_expiry(&time_stats(max, null_count), nullable, &threshold)
        };
        // Every time in the file is before the threshold, and no row lacks one.
        assert_eq!(
            expiry(Some(9), Precision::Exact(0), true),
            WholeFileExpiry::Expired
        );
        // One row has no time. Retention keeps it, so the file stays.
        assert_eq!(
            expiry(Some(9), Precision::Exact(1), true),
            WholeFileExpiry::Kept
        );
        // An unknown count proves nothing.
        assert_eq!(
            expiry(Some(9), Precision::Absent, true),
            WholeFileExpiry::Kept
        );
        // An estimate of none proves nothing either: the file's footer decides.
        assert_eq!(
            expiry(Some(9), Precision::Inexact(0), true),
            WholeFileExpiry::ExpiredUnlessNullTime
        );
        // A count above none that deletes lowered: a row may still lack a time.
        assert_eq!(
            expiry(Some(9), Precision::Inexact(1), true),
            WholeFileExpiry::Kept
        );
        // A column that cannot hold NULL needs no count.
        assert_eq!(
            expiry(Some(9), Precision::Absent, false),
            WholeFileExpiry::Expired
        );
        // A row at the threshold keeps the file, and so does a file with no
        // maximum, whatever its count of rows with no time.
        for null_count in [Precision::Exact(0), Precision::Inexact(0)] {
            assert_eq!(expiry(Some(10), null_count, true), WholeFileExpiry::Kept);
            assert_eq!(expiry(None, null_count, true), WholeFileExpiry::Kept);
        }
    }
}
