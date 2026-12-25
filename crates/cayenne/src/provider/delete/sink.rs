/*
Copyright 2025-2026 The Spice.ai OSS Authors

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

//! Deletion sink for Cayenne tables.
//!
//! This module provides `CayenneDeletionSink`, which handles the process of marking
//! rows as deleted by writing deletion vectors to storage.
//!
//! # Deletion Strategies
//!
//! The sink supports three deletion strategies based on table configuration:
//!
//! - **Position-based**: For tables WITHOUT a primary key.
//!   Scans the table to find matching rows and records their file-local positions.
//!   Creates per-file deletion vectors that map to `RoaringBitmap` for efficient
//!   exclusion during Vortex scans.
//!
//! - **Int64 PK-based**: For tables with a single-column Int64 primary key.
//!   Optimized path that extracts PK values directly without `RowConverter` overhead.
//!   The deleted PKs (at the write's `delete_sequence`) are folded into the published
//!   [`super::super::deletion_index::DeletionIndex`] via `extend_max_deletes`.
//!
//! - **Key-based**: For tables with composite or non-integer primary keys.
//!   Uses Arrow's `RowConverter` to create deterministic byte keys, which are folded
//!   into the published [`super::super::deletion_index::KeyDeletionIndex`] via
//!   `extend_max_deletes`.
//!
//! # Workflow
//!
//! 1. Receive deletion request with filter expressions
//! 2. Scan table (and protected snapshots) to find matching rows
//! 3. Extract identifiers (positions or keys) based on deletion strategy
//! 4. Write deletion vectors to storage via `DeletionVectorWriter`
//! 5. Register delete files in catalog
//! 6. Update in-memory caches for immediate query consistency

use super::super::Error;
use super::super::deletion_index::{DeletionIndex, KeyDeletionIndex};
use super::super::deletion_strategy::{
    Int64PkDeletionSnapshot, PkDeletionStrategyWithCache, PositionDeletionVector,
    RowConverterDeletionSnapshot,
};
use super::super::file_pruning::{FooterStatistics, UnmatchedFiles};
use super::super::memory_account::CayenneMemoryAccount;
use super::super::on_conflict::{PkDeletionSnapshot, pk_deletion_snapshot_for_strategy};
use super::super::pk_validation::null_primary_key_message;
use super::super::table::DeletionRequestSource;
use super::super::utils::{bytes_key, convert_to_u64_box, i64_key};
use super::filter_exec::{InsertRecordHandling, is_pk_visible_i64, is_pk_visible_row_key};
use super::vector_io::DeletionVectorWriteResult;
use super::vector_io::{
    DeletionIdentifier, DeletionVectorWriteSpec, DeletionVectorWriter,
    cleanup_uncommitted_delete_paths,
};
use crate::catalog::MetadataCatalog;
use crate::dataset_storage::DatasetStorage;
use crate::metadata::{DeleteFile, TableMetadata};
use arc_swap::ArcSwap;
use arrow::array::{Array, ArrayRef};
use arrow_schema::SchemaRef;
use std::collections::HashMap;

use crate::row_converter::RowConverter;
use async_trait::async_trait;
use data_components::delete::DeletionSink;
use datafusion::catalog::Session;
use datafusion::datasource::listing::{ListingTable, ListingTableUrl};
use datafusion::execution::TaskContext;
use datafusion::execution::context::SessionContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execute_stream;
use datafusion_catalog::TableProvider;
use datafusion_common::DFSchema;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::utils::project_schema;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{PartitionedFile, TableSchema};
use datafusion_expr::Expr;
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_physical_expr::{PhysicalExpr, create_physical_expr};
use futures::StreamExt;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::Mutex as TokioMutex;

// Position-based deletion methods implemented in sink/position_based.rs
mod position_based;

// File-based deletion for time-based retention (deletes entire expired files)
pub(crate) mod file_based;

mod pk_filter_extract;
use pk_filter_extract::ExtractedPkDeletes;

const PK_DELETE_FLUSH_BATCH_SIZE: usize = 50_000;

enum StagedPkDelete {
    Int64 {
        delete_files: Vec<DeleteFile>,
        /// This delete's primary keys, de-duplicated across chunks. Published by
        /// merging (compare-and-swap) onto the live snapshot at commit.
        new_pks: HashSet<i64>,
        /// The single delete sequence shared by every chunk of this delete.
        delete_sequence: Option<i64>,
        /// The table's storage, which uncommitted vector files are removed through.
        storage: Option<Arc<DatasetStorage>>,
    },
    RowKeys {
        delete_files: Vec<DeleteFile>,
        new_keys: HashSet<Box<[u8]>>,
        delete_sequence: Option<i64>,
        storage: Option<Arc<DatasetStorage>>,
    },
}

impl Drop for StagedPkDelete {
    fn drop(&mut self) {
        let (delete_files, storage) = match self {
            Self::Int64 {
                delete_files,
                storage,
                ..
            }
            | Self::RowKeys {
                delete_files,
                storage,
                ..
            } => (std::mem::take(delete_files), storage.take()),
        };
        if delete_files.is_empty() {
            return;
        }
        let paths = delete_files
            .into_iter()
            .map(|file| std::path::PathBuf::from(file.path))
            .collect::<Vec<_>>();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                cleanup_uncommitted_delete_paths(&paths, storage.as_deref()).await;
            });
        } else {
            cleanup_uncommitted_delete_paths_blocking(paths);
        }
    }
}

/// Bump `scan_input_version` so [`crate::ScanViewReuse::UntilInvalidated`] recaptures.
fn bump_scan_input_version(version: Option<&AtomicU64>) {
    if let Some(version) = version {
        version.fetch_add(1, Ordering::Release);
    }
}

/// The rows a delete removed.
///
/// A delete by key counts `removed` in keys and `shown` in rows. The two are
/// one count while a table holds one live row for a key. On a table that
/// holds two, `shown` can pass `removed`, so neither is taken from the other.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DeletedRows {
    /// Every stored row the delete removed.
    pub(crate) removed: u64,
    /// The rows of `removed` the delete's shown filter is TRUE for
    /// ([`CayenneDeletionSink::with_shown_filter`]); all of them when the
    /// delete has no such filter.
    pub(crate) shown: u64,
}

impl DeletedRows {
    /// The rows of both, or `None` when a count overflows.
    pub(crate) fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            removed: self.removed.checked_add(other.removed)?,
            shown: self.shown.checked_add(other.shown)?,
        })
    }
}

/// A delete's shown filter ([`CayenneDeletionSink::with_shown_filter`]),
/// planned to be asked of the rows a scan of the delete returns.
pub(super) struct ShownRows {
    filter: Arc<dyn PhysicalExpr>,
    /// How often this delete has asked the filter, and of how many rows.
    evaluations: AtomicU64,
    rows: AtomicU64,
}

/// How often one delete asked its shown filter, and of how many rows in all.
/// It asks the filter of the rows it matched, many at a time, and of no other.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ShownFilterAsks {
    pub(crate) evaluations: u64,
    pub(crate) rows: u64,
}

impl ShownRows {
    /// `filter`, already coerced to the table's types, planned against
    /// `schema`, the columns a scan returns; `None` for no filter.
    fn plan(filter: Option<&Expr>, schema: &SchemaRef) -> super::super::Result<Option<Self>> {
        let Some(filter) = filter else {
            return Ok(None);
        };
        let mut planned =
            CayenneDeletionSink::build_physical_filters(std::slice::from_ref(filter), schema)?;
        Ok(planned.pop().map(|filter| Self {
            filter,
            evaluations: AtomicU64::new(0),
            rows: AtomicU64::new(0),
        }))
    }

    /// How often the delete has asked the filter so far.
    fn asks(&self) -> ShownFilterAsks {
        ShownFilterAsks {
            evaluations: self.evaluations.load(Ordering::Relaxed),
            rows: self.rows.load(Ordering::Relaxed),
        }
    }

    /// For each row of `batch`, whether the filter is TRUE for it. A row the
    /// filter cannot judge (NULL) is not shown, as a scan's filter drops it.
    fn of(
        &self,
        batch: &arrow::record_batch::RecordBatch,
    ) -> super::super::Result<arrow::array::BooleanArray> {
        self.evaluations.fetch_add(1, Ordering::Relaxed);
        self.rows
            .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
        let value = self.filter.evaluate(batch)?.into_array(batch.num_rows())?;
        let shown = value
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(format!(
                    "The shown filter of a delete did not evaluate to BooleanArray, got {:?}",
                    value.data_type()
                ))
            })?;
        Ok(if shown.null_count() == 0 {
            shown.clone()
        } else {
            arrow::compute::prep_null_mask_filter(shown)
        })
    }
}

pub(crate) struct PreparedDeletionPublish {
    strategy: PkDeletionStrategyWithCache,
    table_memory: Arc<CayenneMemoryAccount>,
    delete_files: Vec<DeleteFile>,
    publish: PreparedDeletionCache,
    /// The data files the delete leaves no row in, which its commit takes out
    /// of the current snapshot instead of naming them in `delete_files`.
    removed_data_files: crate::catalog::RemovedDataFiles,
    deleted_count: u64,
    /// The rows of `deleted_count` the delete's shown filter is TRUE for
    /// ([`CayenneDeletionSink::with_shown_filter`]); `deleted_count` when the
    /// delete has no such filter.
    shown_count: u64,
    /// Whether this delete's key vectors name every key its filter names: the
    /// keys came from the filter itself (a `pk IN (...)` list), not from the rows
    /// a scan of the data files found. Such vectors hide the table's inline rows
    /// of those keys too, which a scan-built delete never sees.
    names_every_filter_key: bool,
    cleanup_armed: bool,
    /// Set once the catalog commit that names the files is asked for, until
    /// [`Self::mark_catalog_committed`]: dropped meanwhile, the publish cannot
    /// tell whether that commit lands, so it removes only files no commit can
    /// still name.
    commit_in_flight: Option<DeleteCommitInFlight>,
    scan_input_version: Option<Arc<AtomicU64>>,
    /// The table's storage, which uncommitted vector files are removed through.
    storage: Option<Arc<DatasetStorage>>,
}

/// A delete's catalog commit that was asked for and whose outcome its caller
/// has not seen. It can land after the caller stopped waiting: a `SQLite`
/// transaction whose `COMMIT` is already on the writer thread commits there, and
/// an object store may apply a conditional write its caller gave up on.
pub(crate) struct DeleteCommitInFlight {
    catalog: Arc<dyn MetadataCatalog>,
    table_id: String,
    /// The table's mark that the catalog may hold a change its memory does not
    /// ([`crate::CayenneTableProvider::mark_publication_outcome_unknown`]), set
    /// when the delete is dropped before its commit returned: a commit that
    /// lands then is in the catalog but was never published, and the table
    /// would go on serving and rewriting the rows it deleted. `None` once the
    /// commit returned an error, which its caller reports.
    outcome_unknown: Option<Arc<AtomicBool>>,
}

impl DeleteCommitInFlight {
    /// The files of `paths` no commit can still name, which are safe to remove.
    /// A local file is one the catalog does not name once every change it has
    /// begun has landed or been abandoned. An object-store file is left for the
    /// orphan sweep, which retires it only once no commit names it. When the
    /// catalog cannot tell, every file stays.
    async fn unnamed(&self, paths: Vec<std::path::PathBuf>) -> Vec<std::path::PathBuf> {
        let local: Vec<std::path::PathBuf> = paths
            .into_iter()
            .filter(|path| !crate::is_object_store_path(&path.to_string_lossy()))
            .collect();
        if local.is_empty() {
            return local;
        }
        if let Err(error) = self.catalog.settle_changes().await {
            tracing::debug!(
                %error,
                table_id = %self.table_id,
                "Kept the deletion vectors of a delete whose commit outcome is unknown"
            );
            return Vec::new();
        }
        match self.catalog.get_table_delete_files(&self.table_id).await {
            Ok(named) => {
                let named: HashSet<String> = named.into_iter().map(|file| file.path).collect();
                local
                    .into_iter()
                    .filter(|path| !named.contains(path.to_string_lossy().as_ref()))
                    .collect()
            }
            Err(error) => {
                tracing::debug!(
                    %error,
                    table_id = %self.table_id,
                    "Kept the deletion vectors of a delete whose commit outcome is unknown"
                );
                Vec::new()
            }
        }
    }
}

enum PreparedDeletionCache {
    Int64 {
        pks: HashSet<i64>,
        sequence: Option<i64>,
    },
    RowKeys {
        keys: HashSet<Box<[u8]>>,
        sequence: Option<i64>,
    },
    /// Each data file's complete deletion vector after this delete, keyed by the
    /// file's path: the positions it already held plus the ones this delete adds.
    /// `removed` are the paths of the files the delete took out of the snapshot,
    /// whose vectors go with them.
    Positions {
        vectors: HashMap<String, Arc<PositionDeletionVector>>,
        removed: Vec<String>,
    },
}

/// The keys a key-list delete removes from the inline rows, and the sequence
/// that hides them: an inline row with this key and a sequence at or below
/// `delete_sequence` is deleted.
#[derive(Debug)]
pub(crate) struct InlineRemoval {
    pub(crate) delete_sequence: i64,
    pub(crate) int64_pk: Vec<i64>,
    pub(crate) row_keys: Vec<Box<[u8]>>,
}

impl PreparedDeletionPublish {
    pub(crate) fn delete_files(&self) -> &[DeleteFile] {
        &self.delete_files
    }

    /// Whether this delete's files are position deletion vectors that each hold
    /// every position deleted from their data file, and so replace the earlier
    /// vectors for that file.
    pub(crate) fn replaces_earlier_deletion_vectors(&self) -> bool {
        // See `CayenneDeletionSink::position_deletion_vectors_replaced_by` for why a
        // primary-key table's vectors never replace each other.
        matches!(self.publish, PreparedDeletionCache::Positions { .. })
            && self.strategy.is_position_based()
    }

    pub(crate) fn deleted_count(&self) -> u64 {
        self.deleted_count
    }

    /// The rows this delete removes from the data files, with those of them
    /// its shown filter is TRUE for.
    pub(crate) fn deleted_rows(&self) -> DeletedRows {
        DeletedRows {
            removed: self.deleted_count,
            shown: self.shown_count,
        }
    }

    /// The data files the delete's commit takes out of the current snapshot.
    pub(crate) fn removed_data_files(&self) -> &crate::catalog::RemovedDataFiles {
        &self.removed_data_files
    }

    /// Whether the delete takes data files out of the current snapshot, which
    /// its publish must make every new scan of the table see.
    pub(crate) fn removes_data_files(&self) -> bool {
        !self.removed_data_files.is_empty()
    }

    /// The data files whose earlier vectors this delete replaces: the files it
    /// writes a vector for and the files it removes.
    fn data_files_with_replaced_vectors(&self) -> HashSet<&str> {
        let removed = match &self.publish {
            PreparedDeletionCache::Positions { removed, .. } => removed.as_slice(),
            _ => &[],
        };
        self.delete_files
            .iter()
            .filter_map(|file| file.source_data_file_path.as_deref())
            .chain(removed.iter().map(String::as_str))
            .collect()
    }

    /// The keys this delete tombstones; none for a position delete.
    pub(crate) fn tombstoned_keys(&self) -> crate::provider::table::UnpublishedKeyDeletes {
        match &self.publish {
            PreparedDeletionCache::Int64 { pks, sequence } => {
                crate::provider::table::UnpublishedKeyDeletes {
                    pk_i64: pks.clone(),
                    delete_sequence: *sequence,
                    ..Default::default()
                }
            }
            PreparedDeletionCache::RowKeys { keys, sequence } => {
                crate::provider::table::UnpublishedKeyDeletes {
                    row_keys: keys.clone(),
                    delete_sequence: *sequence,
                    ..Default::default()
                }
            }
            PreparedDeletionCache::Positions { .. } => {
                crate::provider::table::UnpublishedKeyDeletes::default()
            }
        }
    }

    /// Replace the computed count with the non-authoritative sentinel `0`. Used
    /// by the CDC `pk IN (...)` fast path: its extracted keys are an upper bound
    /// (not verified live rows), so returning a real count would require the
    /// table scan that path deliberately skips. The CDC caller discards the count.
    #[must_use]
    pub(crate) fn with_sentinel_count(mut self) -> Self {
        self.deleted_count = 0;
        self.shown_count = 0;
        self.names_every_filter_key = true;
        self
    }

    /// The removal this delete makes from the inline rows, when its key vectors
    /// name every key its filter names (see `names_every_filter_key`): the delete
    /// sequence, and the keys as Int64 primary keys or as row keys. `None` for a
    /// delete built from a scan of the data files, or a position delete.
    pub(crate) fn inline_removal(&self) -> Option<InlineRemoval> {
        if !self.names_every_filter_key {
            return None;
        }
        match &self.publish {
            PreparedDeletionCache::Int64 {
                pks,
                sequence: Some(sequence),
            } => Some(InlineRemoval {
                delete_sequence: *sequence,
                int64_pk: pks.iter().copied().collect(),
                row_keys: Vec::new(),
            }),
            PreparedDeletionCache::RowKeys {
                keys,
                sequence: Some(sequence),
            } => Some(InlineRemoval {
                delete_sequence: *sequence,
                int64_pk: Vec::new(),
                row_keys: keys.iter().cloned().collect(),
            }),
            _ => None,
        }
    }

    fn cleanup_paths(&self) -> Vec<std::path::PathBuf> {
        self.delete_files
            .iter()
            .map(|file| std::path::PathBuf::from(&file.path))
            .collect()
    }

    pub(crate) fn publish(mut self) -> super::super::Result<()> {
        let publish = std::mem::replace(
            &mut self.publish,
            PreparedDeletionCache::Int64 {
                pks: HashSet::new(),
                sequence: None,
            },
        );
        match publish {
            PreparedDeletionCache::Int64 { pks, sequence } => {
                let snapshot =
                    self.strategy
                        .int64_pk_snapshot()
                        .ok_or_else(|| Error::Internal {
                            table: "unknown".to_string(),
                            message: "Atomic Int64 deletion used with incompatible strategy"
                                .to_string(),
                        })?;
                if let Some(sequence) = sequence {
                    snapshot.rcu(|current| {
                        Arc::new(Int64PkDeletionSnapshot::from_index(
                            current
                                .tombstones
                                .extend_max_deletes(pks.iter().map(|&pk| (pk, sequence))),
                        ))
                    });
                }
            }
            PreparedDeletionCache::RowKeys { keys, sequence } => {
                let snapshot =
                    self.strategy
                        .row_keys_snapshot()
                        .ok_or_else(|| Error::Internal {
                            table: "unknown".to_string(),
                            message: "Atomic key deletion used with incompatible strategy"
                                .to_string(),
                        })?;
                if let Some(sequence) = sequence {
                    snapshot.rcu(|current| {
                        Arc::new(RowConverterDeletionSnapshot::from_index(
                            current
                                .tombstones
                                .extend_max_deletes(keys.iter().map(|key| (key, sequence))),
                        ))
                    });
                }
            }
            PreparedDeletionCache::Positions { vectors, removed } => {
                // Unchanged files keep sharing their vectors with the previous
                // snapshot through the inner `Arc`s; only the outer map is copied.
                self.strategy.position_cache().rcu(|current| {
                    let mut next = HashMap::clone(current);
                    next.extend(
                        vectors
                            .iter()
                            .map(|(path, vector)| (path.clone(), Arc::clone(vector))),
                    );
                    for path in &removed {
                        next.remove(path);
                    }
                    Arc::new(next)
                });
            }
        }
        self.table_memory
            .set_deletion_bytes(self.strategy.approx_resident_bytes());
        bump_scan_input_version(self.scan_input_version.as_deref());
        Ok(())
    }

    pub(crate) fn mark_catalog_committed(&mut self) {
        self.cleanup_armed = false;
        self.commit_in_flight = None;
    }

    /// Record that the catalog commit naming the files is about to be asked
    /// for on `catalog`: from here until [`Self::mark_catalog_committed`], a
    /// drop removes only the files that commit did not name, and a drop before
    /// the commit returned sets `outcome_unknown`, the table's mark that it must
    /// reload from its catalog before it works again.
    pub(crate) fn catalog_commit_started(
        &mut self,
        catalog: &Arc<dyn MetadataCatalog>,
        table_id: &str,
        outcome_unknown: Option<&Arc<AtomicBool>>,
    ) {
        self.commit_in_flight = Some(DeleteCommitInFlight {
            catalog: Arc::clone(catalog),
            table_id: table_id.to_string(),
            outcome_unknown: outcome_unknown.map(Arc::clone),
        });
    }

    /// Record that the catalog commit returned an error, which the caller
    /// reports: the table's mark is not set, and a drop still removes only the
    /// files the catalog does not name.
    pub(crate) fn catalog_commit_returned_error(&mut self) {
        if let Some(commit) = &mut self.commit_in_flight {
            commit.outcome_unknown = None;
        }
    }
}

impl Drop for PreparedDeletionPublish {
    fn drop(&mut self) {
        if let Some(commit) = &self.commit_in_flight
            && let Some(outcome_unknown) = &commit.outcome_unknown
        {
            tracing::debug!(
                table_id = %commit.table_id,
                "A delete was cancelled before its commit returned, so the table reloads from its catalog"
            );
            outcome_unknown.store(true, Ordering::Release);
        }
        if !self.cleanup_armed {
            return;
        }
        let paths = self.cleanup_paths();
        let storage = self.storage.take();
        let commit_in_flight = self.commit_in_flight.take();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let paths = match commit_in_flight {
                    Some(commit) => commit.unnamed(paths).await,
                    None => paths,
                };
                cleanup_uncommitted_delete_paths(&paths, storage.as_deref()).await;
            });
        } else if commit_in_flight.is_none() {
            cleanup_uncommitted_delete_paths_blocking(paths);
        }
    }
}

fn cleanup_uncommitted_delete_paths_blocking(paths: Vec<std::path::PathBuf>) {
    std::thread::spawn(move || {
        for path in paths {
            // Object-store files are removed through the store, never as a local
            // path; without a runtime they are left for the sweep.
            // An inline vector has no file.
            let name = path.to_string_lossy();
            if crate::is_object_store_path(&name)
                || super::vector_io::is_inline_deletion_path(&name)
            {
                continue;
            }
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => tracing::warn!(
                    %error,
                    "Failed to clean uncommitted deletion-vector file"
                ),
            }
        }
    });
}

/// One table a filtered delete scans, with the visibility rules its rows are read under.
///
/// Both are carried rather than derived from each other, because the three sources do
/// not line up two-by-two: the main listing applies re-inserts with no sequence cutoff
/// (`apply_deletion_filter_with_insert_records`), a protected snapshot ignores them and
/// has a cutoff (`apply_partial_deletion_filter`), and the COLD tier ignores them with
/// its files' sequence as the cutoff (`apply_cold_deletion_filter`). Deriving the mode
/// from "is there a cutoff" alone is not enough, and cold is the case where it costs a
/// row: its files hold superseded data, so treating a re-inserted key as live there
/// matches the stale value and tombstones the key — deleting the replacement that never
/// matched the predicate.
#[derive(Clone)]
pub(crate) struct DeleteScanSource {
    /// Only deletions NEWER than this apply to these rows. `None` — every deletion
    /// applies — for the main listing; a cold-tier source carries the sequence
    /// its files were written at.
    pub(crate) min_delete_seq: Option<i64>,
    /// Whether a key re-inserted after its delete reads as live again.
    pub(crate) insert_records: InsertRecordHandling,
    pub(crate) table: DeleteScanTable,
    /// The deletion index as it stood when `table` was captured, taken under the same
    /// `listing_fence` read. `None` for a source captured without one.
    ///
    /// A row's liveness is only meaningful against the index its source was captured
    /// with. A seq-prefix bake or a current-snapshot compaction folds the rows a
    /// tombstone hides out of the files and then prunes that tombstone, both under
    /// `listing_fence.write()`, so a source captured before that publish still holds the
    /// superseded version while the live index no longer says it is superseded. Judged
    /// by the live index alone, a predicate matching the retired value then tombstones
    /// the KEY and deletes the replacement that never matched (#13913). The live index
    /// is still consulted as well, because a tombstone added after the capture — an
    /// upsert that superseded the version in between — must hide it too.
    pub(crate) tombstones_at_capture: Option<PkDeletionSnapshot>,
}

/// The data files of one snapshot a delete reads.
///
/// A table whose committed state is the only record of its files (its data is in
/// the object-native location) reads the files that state names for the
/// snapshot, captured with the rest of the delete's view of the table. Its
/// snapshot directory can also hold files an append has uploaded and not
/// committed, and files no commit will ever name, so a listing of it would let
/// the delete act on rows that are not in the table: report them, write
/// deletion vectors for them, and hide them once the append commits. Scans of
/// such a table read the same committed files. Every other table lists the
/// snapshot directory, as its scans do.
#[derive(Clone)]
pub(crate) struct DeleteScanTable {
    listing: Arc<ListingTable>,
    /// The snapshot's committed files; `None` lists the directory.
    committed_files: Option<Arc<[PartitionedFile]>>,
    /// The snapshot the committed files are of, and each file's path in its
    /// manifest by the file's location; `None` lists the directory, or reads
    /// the committed files for a delete that takes none out.
    committed_manifest: Option<Arc<CommittedManifest>>,
    /// Whether the statistics the listing reads from a file's footer may tell
    /// a delete to skip the file. Never for a table whose committed state
    /// names its files: only the statistics recorded there with a file decide
    /// for it.
    skips_by_listed_statistics: bool,
}

/// The snapshot a [`DeleteScanTable`] reads the committed files of, with the
/// manifest path and physical row count of each file by its location.
pub(crate) struct CommittedManifest {
    pub(crate) snapshot_id: String,
    pub(crate) files: HashMap<String, (String, i64)>,
}

impl DeleteScanTable {
    /// Read `listing`'s snapshot directory by listing it.
    pub(crate) fn listed(listing: Arc<ListingTable>) -> Self {
        Self {
            listing,
            committed_files: None,
            committed_manifest: None,
            skips_by_listed_statistics: true,
        }
    }

    /// Read the files `catalog` names for `snapshot_id`, the snapshot of table
    /// `table_id` that `listing` reads, whose committed state is the only
    /// record of its files. A row's path is relative to `listing`'s directory:
    /// the table's own directory in a flat table, the snapshot's folder
    /// otherwise.
    ///
    /// Directory partitions keep their listing, and a delete then reads every
    /// file the listing finds: the footers a listing reads are not the
    /// committed state's record of a file. File tags follow the committed
    /// files in the manifest, together with their recorded footer statistics.
    ///
    /// `manifest_paths` keeps each file's manifest path for a delete that may
    /// take files out of the snapshot ([`Self::committed_manifest`]).
    pub(crate) async fn committed(
        listing: Arc<ListingTable>,
        snapshot_id: &str,
        catalog: &dyn MetadataCatalog,
        table_id: &str,
        manifest_paths: bool,
        check_file_etags: bool,
    ) -> datafusion_common::Result<Self> {
        if !listing.options().table_partition_cols.is_empty() {
            return Ok(Self {
                skips_by_listed_statistics: false,
                ..Self::listed(listing)
            });
        }
        let Some(url) = listing.table_paths().first() else {
            return Err(datafusion_common::DataFusionError::Internal(format!(
                "the snapshot of table {table_id} a delete reads has no path"
            )));
        };
        let prefix = url.prefix();
        if !prefix.parts().any(|part| part.as_ref() == table_id) {
            return Err(datafusion_common::DataFusionError::Internal(format!(
                "the directory '{prefix}' a delete of table {table_id} reads belongs to another table"
            )));
        }
        let manifest = catalog
            .get_snapshot_files(table_id, snapshot_id)
            .await
            .map_err(|error| datafusion_common::DataFusionError::External(Box::new(error)))?;
        let committed_manifest = manifest_paths.then(|| {
            Arc::new(CommittedManifest {
                snapshot_id: snapshot_id.to_string(),
                files: manifest
                    .iter()
                    .map(|file| {
                        (
                            super::super::table::CayenneTableProvider::manifest_file_location(
                                prefix,
                                &file.file_path,
                            )
                            .to_string(),
                            (file.file_path.clone(), file.row_count),
                        )
                    })
                    .collect(),
            })
        });
        let files = super::super::table::CayenneTableProvider::manifest_files_as_partitioned_files(
            prefix,
            manifest,
            check_file_etags,
        );
        Ok(Self {
            listing,
            committed_files: Some(files.into()),
            committed_manifest,
            skips_by_listed_statistics: false,
        })
    }

    /// The snapshot whose committed files this reads, with each file's manifest
    /// path; `None` when it lists a directory or reads them without the paths.
    pub(crate) fn committed_manifest(&self) -> Option<&Arc<CommittedManifest>> {
        self.committed_manifest.as_ref()
    }

    /// The snapshot directory, for logs.
    pub(crate) fn path(&self) -> &str {
        self.listing
            .table_paths()
            .first()
            .map_or("unknown", ListingTableUrl::as_str)
    }

    /// The store the snapshot's files are in.
    pub(crate) fn object_store_url(&self) -> Option<ObjectStoreUrl> {
        self.listing
            .table_paths()
            .first()
            .map(ListingTableUrl::object_store)
    }

    /// The snapshot's data files, for a delete to read.
    pub(crate) async fn files(
        &self,
        state: &dyn Session,
    ) -> datafusion_common::Result<Vec<PartitionedFile>> {
        let files = self.files_as_named(state).await?;
        Ok(self.without_listed_versions(files))
    }

    /// The snapshot's data files as its committed state or its directory
    /// listing names them. A listed file has the `ETag` its listing reported,
    /// which the footer cache holds the file's footer under.
    async fn files_as_named(
        &self,
        state: &dyn Session,
    ) -> datafusion_common::Result<Vec<PartitionedFile>> {
        if let Some(files) = &self.committed_files {
            return Ok(files.to_vec());
        }
        Ok(self
            .listing
            .list_files_for_scan(state, &[], None)
            .await?
            .file_groups
            .into_iter()
            .flat_map(FileGroup::into_inner)
            .collect())
    }

    /// `files` with no `ETag` on those a directory listing found: a listing
    /// reports a file's current `ETag`, which is no committed version for a
    /// read of the file to require.
    fn without_listed_versions(&self, mut files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        if self.committed_files.is_none() {
            for file in &mut files {
                file.object_meta.e_tag = None;
            }
        }
        files
    }

    /// The snapshot's data files that may hold a row `filters` match: all of
    /// them but the ones whose statistics prove the filters true for none of
    /// their rows ([`UnmatchedFiles`]).
    pub(crate) async fn files_matching(
        &self,
        state: &dyn Session,
        filters: &[Expr],
    ) -> datafusion_common::Result<MatchingFiles> {
        // A listed file's statistics are taken for its footer's only while the
        // footer cache holds that footer for the object the listing found, its
        // `ETag` included. So the files are decided on as the listing names
        // them, and the ones left to read lose the listing's `ETag` after.
        let files = self.files_as_named(state).await?;
        let mut matching = match self.unmatched_files(state, filters) {
            Some(unmatched) => MatchingFiles::of(&unmatched, files).await,
            None => MatchingFiles { files, skipped: 0 },
        };
        matching.files = self.without_listed_versions(matching.files);
        Ok(matching)
    }

    /// Decides the files a delete by `filters` need not read. The statistics of
    /// a snapshot's files are laid out as its listing's schema: the ones its
    /// listing read from each footer, or the ones its committed state recorded
    /// with each file it names. `None` reads every file.
    fn unmatched_files(&self, state: &dyn Session, filters: &[Expr]) -> Option<UnmatchedFiles> {
        if self.committed_files.is_none() && !self.skips_by_listed_statistics {
            return None;
        }
        let schema = self.listing.schema();
        let source = if self.committed_files.is_some() {
            FooterStatistics::Recorded
        } else {
            let format = Arc::clone(&self.listing.options().format);
            let runtime_env = Arc::clone(state.runtime_env());
            let schema = Arc::clone(&schema);
            FooterStatistics::Listed {
                stored_as_table: Arc::new(move |file, columns| {
                    let format: &dyn std::any::Any = format.as_ref();
                    format
                        .downcast_ref::<vortex_datafusion::VortexFormat>()
                        .and_then(|format| {
                            format.cached_footer_stores_columns_as(
                                &runtime_env,
                                &file.object_meta,
                                &schema,
                                columns,
                            )
                        })
                        == Some(true)
                }),
            }
        };
        UnmatchedFiles::new(&schema, filters, source)
    }

    /// A plan reading `projection` of every row of the snapshot's files that
    /// may hold a row `filters` match ([`Self::files_matching`]), with the
    /// position deletes its file format applies. The caller applies `filters`
    /// to the rows it reads.
    pub(crate) async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
    ) -> datafusion_common::Result<DeleteScan> {
        let Some(files) = &self.committed_files else {
            let plan = self.listing.scan(state, projection, filters, None).await?;
            return Ok(match self.unmatched_files(state, filters) {
                Some(unmatched) => DeleteScan::of_matching_files(&unmatched, plan).await,
                None => DeleteScan::of(plan),
            });
        };
        let MatchingFiles { files, skipped } = match self.unmatched_files(state, filters) {
            Some(unmatched) => MatchingFiles::of(&unmatched, files.to_vec()).await,
            None => MatchingFiles {
                files: files.to_vec(),
                skipped: 0,
            },
        };
        let schema = self.listing.schema();
        if files.is_empty() {
            return Ok(DeleteScan {
                plan: Arc::new(EmptyExec::new(project_schema(&schema, projection)?)),
                files_read: 0,
                files_skipped: skipped,
            });
        }
        let Some(object_store_url) = self.object_store_url() else {
            return Err(datafusion_common::DataFusionError::Internal(
                "a snapshot a delete reads has no path".to_string(),
            ));
        };
        let format = &self.listing.options().format;
        let file_source = format.file_source(TableSchema::builder(schema).build());
        let files_read = files.len();
        let file_groups = FileGroup::new(files).split_files(state.config().target_partitions());
        let config = FileScanConfigBuilder::new(object_store_url, file_source)
            .with_file_groups(file_groups)
            .with_projection_indices(projection.cloned())?
            .build();
        Ok(DeleteScan {
            plan: format.create_physical_plan(state, config).await?,
            files_read,
            files_skipped: skipped,
        })
    }
}

/// How many files one call decides on before it lets other tasks run.
const UNMATCHED_FILES_BATCH: usize = 1024;

/// The files of a snapshot a delete reads, and how many more it skips because
/// their statistics prove its filters true for none of their rows.
pub(crate) struct MatchingFiles {
    pub(crate) files: Vec<PartitionedFile>,
    pub(crate) skipped: usize,
}

impl MatchingFiles {
    async fn of(unmatched: &UnmatchedFiles, files: Vec<PartitionedFile>) -> Self {
        let mut skip = Vec::with_capacity(files.len());
        for (batch_index, batch) in files.chunks(UNMATCHED_FILES_BATCH).enumerate() {
            if batch_index > 0 {
                tokio::task::yield_now().await;
            }
            skip.extend(unmatched.among(batch));
        }
        let listed = files.len();
        let files: Vec<PartitionedFile> = files
            .into_iter()
            .zip(skip)
            .filter_map(|(file, skip)| (!skip).then_some(file))
            .collect();
        Self {
            skipped: listed - files.len(),
            files,
        }
    }
}

/// A plan reading the files of a snapshot a delete reads, with how many it
/// reads and how many it skips ([`MatchingFiles`]).
pub(crate) struct DeleteScan {
    pub(crate) plan: Arc<dyn ExecutionPlan>,
    pub(crate) files_read: usize,
    pub(crate) files_skipped: usize,
}

impl DeleteScan {
    /// `plan` as it is, reading every file it lists.
    fn of(plan: Arc<dyn ExecutionPlan>) -> Self {
        let files_read = plan
            .downcast_ref::<DataSourceExec>()
            .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
            .map_or(0, |config| {
                config.file_groups.iter().map(FileGroup::len).sum()
            });
        Self {
            plan,
            files_read,
            files_skipped: 0,
        }
    }

    /// `plan`, a scan of a snapshot's listed files, without the files
    /// `unmatched` lets a delete skip. A plan of another shape is read as it is.
    async fn of_matching_files(unmatched: &UnmatchedFiles, plan: Arc<dyn ExecutionPlan>) -> Self {
        let Some((scan, config)) = plan.downcast_ref::<DataSourceExec>().and_then(|scan| {
            let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
            Some((scan, config))
        }) else {
            return Self::of(plan);
        };
        let mut file_groups = Vec::with_capacity(config.file_groups.len());
        let (mut files_read, mut files_skipped) = (0, 0);
        for group in &config.file_groups {
            let MatchingFiles { files, skipped } =
                MatchingFiles::of(unmatched, group.files().to_vec()).await;
            files_read += files.len();
            files_skipped += skipped;
            if !files.is_empty() {
                file_groups.push(FileGroup::new(files));
            }
        }
        if files_skipped == 0 {
            return Self::of(plan);
        }
        let plan: Arc<dyn ExecutionPlan> = if file_groups.is_empty() {
            Arc::new(EmptyExec::new(plan.schema()))
        } else {
            let mut config = config.clone();
            config.file_groups = file_groups;
            Arc::new(scan.clone().with_data_source(Arc::new(config)))
        };
        Self {
            plan,
            files_read,
            files_skipped,
        }
    }
}

impl StagedPkDelete {
    fn new(
        strategy: &PkDeletionStrategyWithCache,
        table_name: &str,
        storage: Option<&Arc<DatasetStorage>>,
    ) -> super::super::Result<Self> {
        match strategy {
            PkDeletionStrategyWithCache::Int64Pk { .. } => Ok(Self::Int64 {
                delete_files: Vec::new(),
                new_pks: HashSet::new(),
                delete_sequence: None,
                storage: storage.map(Arc::clone),
            }),
            PkDeletionStrategyWithCache::RowConverterBased { .. } => Ok(Self::RowKeys {
                delete_files: Vec::new(),
                new_keys: HashSet::new(),
                delete_sequence: None,
                storage: storage.map(Arc::clone),
            }),
            PkDeletionStrategyWithCache::PositionBased { .. } => Err(Error::Internal {
                table: table_name.to_string(),
                message: "Primary-key delete staging used with position-based strategy".to_string(),
            }),
        }
    }

    fn absorb(
        &mut self,
        results: Vec<DeletionVectorWriteResult>,
        delete_sequence: i64,
        table_name: &str,
    ) -> super::super::Result<()> {
        match self {
            Self::Int64 {
                delete_files,
                new_pks,
                delete_sequence: staged_sequence,
                ..
            } => {
                // Every chunk shares the one reserved delete sequence.
                *staged_sequence = Some(delete_sequence);
                for result in results {
                    delete_files.push(result.delete_file);
                    match result.identifiers {
                        DeletionIdentifier::KeyBased(keys) => {
                            for key in keys {
                                let bytes: [u8; 8] =
                                    key.as_ref().try_into().map_err(|_| Error::Internal {
                                        table: table_name.to_string(),
                                        message:
                                            "Int64 deletion key did not contain exactly 8 bytes"
                                                .to_string(),
                                    })?;
                                new_pks.insert(i64::from_be_bytes(bytes));
                            }
                        }
                        DeletionIdentifier::PositionBased { .. } => {
                            return Err(Error::Internal {
                                table: table_name.to_string(),
                                message: "Unexpected position identifiers in atomic Int64 delete"
                                    .to_string(),
                            });
                        }
                    }
                }
            }
            Self::RowKeys {
                delete_files,
                new_keys,
                delete_sequence: staged_sequence,
                ..
            } => {
                *staged_sequence = Some(delete_sequence);
                for result in results {
                    delete_files.push(result.delete_file);
                    match result.identifiers {
                        DeletionIdentifier::KeyBased(result_keys) => new_keys.extend(result_keys),
                        DeletionIdentifier::PositionBased { .. } => {
                            return Err(Error::Internal {
                                table: table_name.to_string(),
                                message: "Unexpected position identifiers in atomic key delete"
                                    .to_string(),
                            });
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Number of rows this delete removes: one per key. Every key it holds is
    /// the key of a row its scan found live in the source it was read from,
    /// against that source's own cutoff (see
    /// [`CayenneDeletionSink::is_live_int64_pk`]), so a key written again after
    /// an earlier delete counts, and a key deleted before this delete began, or a
    /// superseded version, never reaches this set. Judging the keys again against
    /// the whole-table index cannot be right for every source: a datalake file's
    /// rows are live by its sequence cutoff, and a composite-key upsert's
    /// tombstone carries no re-insert record.
    fn new_count(&self) -> usize {
        match self {
            Self::Int64 { new_pks, .. } => new_pks.len(),
            Self::RowKeys { new_keys, .. } => new_keys.len(),
        }
    }
}

/// Deletion sink for Cayenne tables.
///
/// This sink handles the process of marking rows as deleted by writing
/// deletion vectors to storage. Supports three deletion strategies:
/// - Position-based deletion (for tables without primary key)
/// - Int64 PK deletion (for tables with single-column Int64 primary key)
/// - Key-based deletion (for tables with composite/non-integer primary key)
#[derive(Clone)]
pub struct CayenneDeletionSink {
    table_metadata: TableMetadata,
    catalog: Arc<dyn MetadataCatalog>,
    listing_table: Arc<ArcSwap<ListingTable>>,
    schema: SchemaRef,
    filters: Vec<Expr>,
    /// Deletion strategy for this table, with embedded caches.
    pk_deletion_strategy: PkDeletionStrategyWithCache,
    /// Shared table memory account updated when this sink publishes deletion cache snapshots.
    table_memory: Arc<CayenneMemoryAccount>,
    /// `RowConverter` for converting primary key columns to byte representation.
    /// Only set for tables with composite or non-integer primary keys.
    pk_row_converter: Option<Arc<RowConverter>>,
    /// Indices of primary key columns in the table schema.
    pk_column_indices: Vec<usize>,
    /// Extra listing tables to also scan for deletion keys, beyond the main listing
    /// table — the protected snapshots and (for cold-tier tables) the cold-tier files —
    /// each paired with the delete sequence its rows are visible above.
    ///
    /// A protected snapshot carries `max_delete_seq_at_creation`: only deletes NEWER than
    /// that apply to its rows, which is precisely what tells a superseded version from
    /// the row that replaced it. Without it, a key-based delete can match a version an
    /// upsert already retired and tombstone the KEY, taking the live row with it. A
    /// cold-tier source carries the sequence its files were written at, for the same
    /// reason. `None` is the base case — the current snapshot, where every delete
    /// applies.
    additional_scan_tables: Vec<DeleteScanSource>,
    /// How the main listing table treats an upsert's re-insert marker. Carried from the
    /// caller rather than fixed here, because it is conditional in exactly the way
    /// `scan` makes it conditional: with no protected snapshot, main holds the only copy
    /// of a key and a re-insert marker means the row is live (`Apply`); with a protected
    /// snapshot present, the replacement lives THERE and main holds only the superseded
    /// version, which the marker must not resurrect (`Ignore`). Assuming `Apply` lets a
    /// predicate matching only the retired value tombstone the KEY and take the
    /// replacement — which never matched the predicate — with it.
    main_insert_records: InsertRecordHandling,
    /// The table's live protected-snapshot map, re-read under the execution-time
    /// `write_lock` to catch the one transition `main_insert_records` cannot be captured
    /// across: the plan is built before that lock is taken, so an ordinary upsert can
    /// publish a protected snapshot in between and turn a captured `Apply` into the
    /// resurrection case. Only 0 -> non-empty is unsafe; a capture that already saw one
    /// is `Ignore` and stays correct however many more appear.
    protected_snapshots: Arc<ArcSwap<HashMap<String, i64>>>,
    /// Shared `RuntimeEnv` for S3 object store access.
    runtime_env: Arc<RuntimeEnv>,
    /// Shared write lock to prevent concurrent writes/refreshes from racing with deletions.
    /// `None` when the caller already holds the write lock (e.g. retention filters applied
    /// during `write_all_append`).
    write_lock: Option<Arc<TokioMutex<()>>>,
    /// Set once a write of the owning table could not learn whether its catalog
    /// commit happened; the sink then refuses to run.
    publication_outcome_unknown: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Shared in-memory sequence allocator (lever B2) of the owning
    /// `CayenneTableProvider`. The DML `DELETE` sink routes its sequence
    /// allocations through the SAME allocator as every other writer of this
    /// table, so memory and the DB `current_sequence_number` never diverge.
    seq_allocator: Arc<TokioMutex<super::super::table::SeqAllocator>>,
    /// The owning table's `scan_input_version`. Bumped when this sink publishes
    /// a deletion so [`crate::ScanViewReuse::UntilInvalidated`] recaptures
    /// rather than serving the pre-delete view. `None` on internal persist-only
    /// helpers that are not a user-visible delete.
    scan_input_version: Option<Arc<AtomicU64>>,
    /// SQL needs an exact count. Only CDC can skip counting deleted keys,
    /// and only a periodic time cutoff can leave a partial partition intact.
    source: DeletionRequestSource,
    /// The owning table's `listing_fence` and `scan_state_lock`, taken in that order —
    /// the pairing `scan` uses — to capture the main listing together with the deletion
    /// index it is judged by (see [`DeleteScanSource::tombstones_at_capture`]). `None` on
    /// internal persist-only helpers, which capture without them.
    capture_locks: Option<CaptureLocks>,
    /// The owning table, which reclaims the files of the position deletion
    /// vectors a delete supersedes. `None` leaves those files in place.
    owner: Option<Arc<super::super::CayenneTableProvider>>,
    /// The owning table's storage when its data path is an object-store URL;
    /// deletion vectors are written, read and removed through its store.
    dataset_storage: Option<Arc<DatasetStorage>>,
    /// Whether the main source reads the current snapshot's committed files
    /// instead of listing its directory (see [`DeleteScanTable`]).
    /// The owning table's current snapshot id, when the main source is read from
    /// its committed files; `None` lists the directory.
    committed_snapshot: Option<Arc<parking_lot::RwLock<String>>>,
    /// See [`Self::with_shown_filter`].
    shown: Option<Expr>,
}

/// The locks a coherent (listing, deletion index) capture holds, outer first.
#[derive(Clone)]
pub(crate) struct CaptureLocks {
    pub(crate) listing_fence: Arc<tokio::sync::RwLock<()>>,
    pub(crate) scan_state_lock: Arc<tokio::sync::RwLock<()>>,
}

impl CaptureLocks {
    /// Both read guards, taken in `scan`'s order: `listing_fence`, then
    /// `scan_state_lock`.
    pub(crate) async fn read(
        &self,
    ) -> (
        tokio::sync::RwLockReadGuard<'_, ()>,
        tokio::sync::RwLockReadGuard<'_, ()>,
    ) {
        let fence = self.listing_fence.read().await;
        let state = self.scan_state_lock.read().await;
        (fence, state)
    }
}

impl CayenneDeletionSink {
    /// Create a new deletion sink.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        table_metadata: TableMetadata,
        catalog: Arc<dyn MetadataCatalog>,
        listing_table: Arc<ArcSwap<ListingTable>>,
        schema: SchemaRef,
        filters: &[Expr],
        pk_deletion_strategy: PkDeletionStrategyWithCache,
        table_memory: Arc<CayenneMemoryAccount>,
        pk_row_converter: Option<Arc<RowConverter>>,
        pk_column_indices: Vec<usize>,
        additional_scan_tables: Vec<DeleteScanSource>,
        main_insert_records: InsertRecordHandling,
        protected_snapshots: Arc<ArcSwap<HashMap<String, i64>>>,
        runtime_env: Arc<RuntimeEnv>,
        write_lock: Option<Arc<TokioMutex<()>>>,
        seq_allocator: Arc<TokioMutex<super::super::table::SeqAllocator>>,
        dataset_storage: Option<Arc<DatasetStorage>>,
    ) -> Self {
        Self {
            table_metadata,
            catalog,
            listing_table,
            schema,
            filters: filters.to_vec(),
            pk_deletion_strategy,
            table_memory,
            pk_row_converter,
            pk_column_indices,
            additional_scan_tables,
            main_insert_records,
            protected_snapshots,
            runtime_env,
            write_lock,
            publication_outcome_unknown: None,
            seq_allocator,
            source: DeletionRequestSource::Cdc,
            scan_input_version: None,
            capture_locks: None,
            owner: None,
            dataset_storage,
            committed_snapshot: None,
            shown: None,
        }
    }

    /// Read the main source from the committed files of the current snapshot
    /// `current_snapshot` names, for a table whose committed state is the only
    /// record of its files; `None` lists the main directory.
    #[must_use]
    pub(crate) fn with_committed_files(
        mut self,
        current_snapshot: Option<Arc<parking_lot::RwLock<String>>>,
    ) -> Self {
        self.committed_snapshot = current_snapshot;
        self
    }

    /// Wire the owning table, so a position delete reclaims the deletion vectors
    /// it supersedes.
    #[must_use]
    pub(crate) fn with_owner(mut self, table: super::super::CayenneTableProvider) -> Self {
        self.owner = Some(Arc::new(table));
        self
    }

    /// The table's catalog rows for the position deletion vectors that
    /// `prepared` replaces: every earlier row naming a data file it writes a
    /// vector for or removes.
    ///
    /// Only for a table with no primary key. Each vector `prepared` writes holds
    /// every position deleted from its data file, because it was built from the
    /// position cache, which every committed vector of the table updates. The
    /// caller holds the table's write lock, which every writer of such a table's
    /// vectors holds, so no row can be added or removed between this read and the
    /// commit that removes these rows. A primary-key table on position deletes
    /// also publishes vectors from a staged upsert that holds only that upsert's
    /// positions and does not take the write lock, so its rows are never replaced.
    pub(crate) async fn position_deletion_vectors_replaced_by(
        &self,
        prepared: &PreparedDeletionPublish,
    ) -> super::super::Result<Vec<DeleteFile>> {
        let data_files = prepared.data_files_with_replaced_vectors();
        if data_files.is_empty() {
            return Ok(Vec::new());
        }
        let new_paths: HashSet<&str> = prepared
            .delete_files()
            .iter()
            .map(|file| file.path.as_str())
            .collect();
        Ok(self
            .catalog
            .get_table_delete_files(&self.table_metadata.table_id)
            .await?
            .into_iter()
            .filter(|row| {
                !new_paths.contains(row.path.as_str())
                    && row
                        .source_data_file_path
                        .as_deref()
                        .is_some_and(|data_file| data_files.contains(data_file))
            })
            .collect())
    }

    /// Reclaim the files of `replaced` vector rows once the commit that dropped
    /// them has succeeded. See
    /// [`super::super::CayenneTableProvider::remove_dropped_deletion_vector_files`].
    pub(crate) fn remove_replaced_deletion_vector_files(&self, replaced: Vec<DeleteFile>) {
        if let Some(table) = &self.owner {
            table.remove_dropped_deletion_vector_files(replaced);
        }
    }

    /// Refuse to run once `flag` is set: a write of the owning table could not
    /// learn whether its catalog commit happened.
    #[must_use]
    pub(crate) fn with_publication_outcome_fence(
        mut self,
        flag: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        self.publication_outcome_unknown = Some(flag);
        self
    }

    /// Wire the owning table's capture locks, so the main listing is captured with the
    /// deletion index it is judged by.
    #[must_use]
    pub(crate) fn with_capture_locks(mut self, capture_locks: CaptureLocks) -> Self {
        self.capture_locks = Some(capture_locks);
        self
    }

    /// The main listing as a scan source, captured together with the deletion index
    /// under the same read guards `scan` captures the same rows under. Its
    /// committed files, when it reads them, are read under the same guards.
    async fn capture_main_scan_source(&self) -> datafusion_common::Result<DeleteScanSource> {
        let _guards = match &self.capture_locks {
            Some(locks) => Some(locks.read().await),
            None => None,
        };
        let listing = self.listing_table.load_full();
        let tombstones_at_capture = pk_deletion_snapshot_for_strategy(&self.pk_deletion_strategy);
        let table = if let Some(current) = &self.committed_snapshot {
            // Read under the same guards as the listing, which the owning table
            // publishes together with the snapshot id.
            let snapshot_id = current.read().clone();
            DeleteScanTable::committed(
                listing,
                &snapshot_id,
                self.catalog.as_ref(),
                &self.table_metadata.table_id,
                self.pk_deletion_strategy.is_position_based()
                    && self.catalog.keeps_retirement_record(),
                self.owner
                    .as_ref()
                    .is_some_and(|table| table.check_file_etags),
            )
            .await?
        } else {
            DeleteScanTable::listed(listing)
        };
        Ok(DeleteScanSource {
            min_delete_seq: None,
            insert_records: self.live_main_insert_records(),
            table,
            tombstones_at_capture: Some(tombstones_at_capture),
        })
    }

    /// Wire the owning table's scan-input version so a published delete
    /// invalidates the demand scan-view cache.
    #[must_use]
    pub(crate) fn with_scan_input_version(mut self, version: Arc<AtomicU64>) -> Self {
        self.scan_input_version = Some(version);
        self
    }

    pub(crate) fn with_request_source(mut self, source: DeletionRequestSource) -> Self {
        self.source = source;
        self
    }

    /// Count, among the rows the delete removes, those `shown` is TRUE for
    /// ([`PreparedDeletionPublish::deleted_rows`]): the filter every scan of
    /// the table applies, so the rows a scan showed before the delete.
    ///
    /// The delete removes the same rows with or without it. Its scan returns
    /// the filter's columns beside what it already reads, and the filter is
    /// asked of the rows the delete's own filters matched. It selects no file
    /// and no row: the files read are those the delete's filters read.
    #[must_use]
    pub(crate) fn with_shown_filter(mut self, shown: Option<Expr>) -> Self {
        self.shown = shown;
        self
    }

    /// [`Self::with_shown_filter`]'s filter with the table's types.
    fn coerced_shown_filter(&self) -> super::super::Result<Option<Expr>> {
        let Some(shown) = &self.shown else {
            return Ok(None);
        };
        let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let mut rewriter = TypeCoercionRewriter::new(&df_schema);
        Ok(Some(shown.clone().rewrite(&mut rewriter)?.data))
    }

    fn assigned_delete_sequence(
        sequence: Option<i64>,
        table_name: &str,
    ) -> super::super::Result<i64> {
        sequence.ok_or_else(|| Error::Internal {
            table: table_name.to_string(),
            message: "Deletion-vector write completed without assigning a delete sequence"
                .to_string(),
        })
    }

    /// A `DELETE` without a filter of a table without a primary key, which
    /// deletes by position: not supported (retention always has a filter).
    fn delete_all_by_position_unsupported(&self) -> Error {
        Error::Internal {
            table: self.table_metadata.table_name.clone(),
            message: "Position-based deletion without primary key is not yet supported for delete-all operations".to_string(),
        }
    }

    // NOTE: delete_filtered_rows_streaming_position_based is implemented in sink/position_based.rs

    /// Extract Int64 primary key values from a batch whose key is at `pk_indices`.
    fn extract_int64_pk_values(
        &self,
        batch: &arrow::array::RecordBatch,
        pk_indices: &[usize],
    ) -> super::super::Result<Vec<i64>> {
        use arrow::array::Int64Array;

        let table_name = &self.table_metadata.table_name;

        // For Int64 PK strategy, we only have one PK column
        let pk_column_index = pk_indices.first().ok_or_else(|| Error::Internal {
            table: table_name.clone(),
            message: "Int64 PK strategy requires exactly one PK column index".to_string(),
        })?;

        let pk_column = batch.column(*pk_column_index);
        let pk_array = pk_column
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::Internal {
                table: table_name.clone(),
                message: format!(
                    "Expected Int64Array for PK column at index {pk_column_index}, got {:?}",
                    pk_column.data_type()
                ),
            })?;

        if pk_array.null_count() > 0 {
            return Err(Error::DataValidation {
                table: table_name.clone(),
                message: null_primary_key_message(batch, std::slice::from_ref(pk_column_index)),
            });
        }

        let pk_values: Vec<i64> = pk_array.values().iter().copied().collect();
        Ok(pk_values)
    }

    /// How the main listing table must treat an upsert's re-insert marker, re-checked
    /// against the live protected-snapshot map.
    ///
    /// `main_insert_records` is decided while the DELETE plan is built, which is before
    /// the execution-time `write_lock` is held, so an ordinary upsert can publish a
    /// protected snapshot in the gap. Scanning main with `Apply` once one exists is the
    /// resurrection case: main then holds only the superseded version, a predicate
    /// matching its retired value tombstones the KEY, and that tombstone hides the
    /// replacement that never matched.
    ///
    /// Downgrading to `Ignore` leaves a residual, and it is the safe direction to be
    /// wrong in. The snapshot published after the capture is not in
    /// `additional_scan_tables` either, so a key whose superseded version matched is
    /// left undeleted rather than destroyed. The resulting STATE is the one the serial
    /// order "this DELETE, then that upsert" produces — the key survives at the
    /// replacement value, which is where the upsert put it — so no row is lost or
    /// resurrected. What diverges is the `rows affected` handed back to the client: it
    /// under-reports those keys, and a user `DELETE` has no later pass to correct that
    /// (retention, which re-runs, does). The next `DELETE` captures the snapshot and
    /// sees them.
    ///
    /// Rebuilding the scan sources here against the live map would narrow that window
    /// but not close it: `write_lock` is not the boundary that orders protected-snapshot
    /// publication. A mem-tier checkpoint drops `write_lock` right after its capture and
    /// publishes under `listing_fence.write()` alone (see `RewriteScope`), so a snapshot
    /// can still appear while this DELETE holds `write_lock`, and mid-scan.
    fn live_main_insert_records(&self) -> InsertRecordHandling {
        if self.main_insert_records == InsertRecordHandling::Apply
            && !self.protected_snapshots.load().is_empty()
        {
            // Counted, because the trade is only sound while it stays rare: a rate that
            // climbs with ingest load means user DELETEs routinely under-report the rows
            // they affected, which is the point at which rebuilding the scan sources
            // against the live map — and paying a fence for the residual race above —
            // buys something. Without the counter that is unanswerable.
            telemetry::cayenne::track_delete_main_visibility_downgrade(&[
                telemetry::KeyValue::new("table", self.table_metadata.table_name.clone()),
            ]);
            return InsertRecordHandling::Ignore;
        }
        self.main_insert_records
    }

    /// Whether an Int64-keyed row from a snapshot whose deletions are visible above
    /// `min_delete_seq` is still live. `None` is the base case — the current snapshot,
    /// where every delete applies.
    ///
    /// Delegates to the read path's own predicate rather than probing the index directly:
    /// a bare `get_with_min_seq(..).is_none()` is only half the rule, and misses that a
    /// tombstoned key re-inserted after its delete is visible again.
    ///
    /// Live only if live under BOTH the index captured with the source and the current
    /// one — see [`DeleteScanSource::tombstones_at_capture`] for why neither alone is
    /// enough. The second probe is skipped while the two are the same index, which is
    /// every row unless a prune landed after the capture.
    fn is_live_int64_pk(&self, pk: i64, source: &DeleteScanSource) -> bool {
        let PkDeletionStrategyWithCache::Int64Pk {
            deletion_snapshot, ..
        } = &self.pk_deletion_strategy
        else {
            return true;
        };
        let visible = |tombstones: &DeletionIndex| {
            is_pk_visible_i64(pk, tombstones, source.insert_records, source.min_delete_seq)
        };
        let current = deletion_snapshot.load();
        visible(&current.tombstones)
            && match &source.tombstones_at_capture {
                Some(PkDeletionSnapshot::Int64Pk { tombstones })
                    if !Arc::ptr_eq(tombstones, &current.tombstones) =>
                {
                    visible(tombstones)
                }
                _ => true,
            }
    }

    /// [`Self::is_live_int64_pk`] for composite / non-integer primary keys.
    fn is_live_row_key(&self, key: &[u8], source: &DeleteScanSource) -> bool {
        let PkDeletionStrategyWithCache::RowConverterBased {
            deletion_snapshot, ..
        } = &self.pk_deletion_strategy
        else {
            return true;
        };
        let visible = |tombstones: &KeyDeletionIndex| {
            is_pk_visible_row_key(
                key,
                tombstones,
                source.insert_records,
                source.min_delete_seq,
            )
        };
        let current = deletion_snapshot.load();
        visible(&current.tombstones)
            && match &source.tombstones_at_capture {
                Some(PkDeletionSnapshot::RowConverterBased { tombstones })
                    if !Arc::ptr_eq(tombstones, &current.tombstones) =>
                {
                    visible(tombstones)
                }
                _ => true,
            }
    }

    /// Extract row keys from a batch whose key is at `pk_indices`, using the `RowConverter`.
    fn extract_row_keys(
        batch: &arrow::array::RecordBatch,
        pk_indices: &[usize],
        row_converter: &RowConverter,
    ) -> super::super::Result<Vec<Box<[u8]>>> {
        let pk_columns: Vec<ArrayRef> = pk_indices
            .iter()
            .map(|&idx| Arc::clone(batch.column(idx)))
            .collect();

        let rows = row_converter.convert_columns(&pk_columns)?;

        let row_keys: Vec<Box<[u8]>> = rows.iter().map(|row| bytes_key(row.as_ref())).collect();

        Ok(row_keys)
    }

    async fn prepare_delete_filtered_rows_from_tables(
        &self,
        ctx: &SessionContext,
        tables: &[DeleteScanSource],
    ) -> super::super::Result<Option<PreparedDeletionPublish>> {
        let table_name = &self.table_metadata.table_name;

        // For position-based deletion, use the streaming per-file approach directly.
        // This avoids loading all data into memory and provides correct file-local row IDs.
        if self.pk_deletion_strategy.is_position_based() {
            return Err(Error::Internal {
                table: table_name.clone(),
                message: "Staged key delete cannot use a position-based strategy".to_string(),
            });
        }

        let coerced_filters = self.coerce_filters_for_schema()?;

        // PK-IN-list fast path: when the filter encodes the PK deletion values
        // directly (`pk IN (...)`), extract them and write deletion vectors
        // WITHOUT a full table scan.
        //
        // This path cannot produce a verified count: the extracted key set is
        // the filter's UPPER BOUND on deletions (some keys may not exist), so a
        // meaningful "rows deleted" number would require the scan it is avoiding.
        // It therefore returns 0. CDC/internal callers don't surface the count
        // and take this fast path.
        //
        // A user-visible `DELETE` surfaces "rows affected" to the
        // client, so it must NOT take the fast path: it falls through to the
        // scan-based path below, which extracts PKs from the LIVE rows the scan
        // matched and thus counts only rows actually removed.
        if self.source == DeletionRequestSource::Cdc {
            match self.try_extract_pks_from_filters(&coerced_filters) {
                Some(ExtractedPkDeletes::Int64(pk_values)) => {
                    tracing::debug!(
                        table = %table_name,
                        count = pk_values.len(),
                        "Fast-path delete: extracted Int64 PK values directly from filters, skipping table scan"
                    );
                    if pk_values.is_empty() {
                        return Ok(None);
                    }
                    let mut delete_sequence = None;
                    let mut staged = StagedPkDelete::new(
                        &self.pk_deletion_strategy,
                        table_name,
                        self.dataset_storage.as_ref(),
                    )?;
                    let row_keys = pk_values.into_iter().map(i64_key).collect();
                    let results = self
                        .write_key_based_chunk_with_shared_sequence(row_keys, &mut delete_sequence)
                        .await?;
                    staged.absorb(
                        results,
                        Self::assigned_delete_sequence(delete_sequence, table_name)?,
                        table_name,
                    )?;
                    return self
                        .prepare_staged_pk_deletions(staged, None)
                        .map(|prepared| Some(prepared.with_sentinel_count()));
                }
                Some(ExtractedPkDeletes::RowKeys(row_keys)) => {
                    tracing::debug!(
                        table = %table_name,
                        count = row_keys.len(),
                        "Fast-path delete: extracted row keys directly from filters, skipping table scan"
                    );
                    if row_keys.is_empty() {
                        return Ok(None);
                    }
                    let mut delete_sequence = None;
                    let mut staged = StagedPkDelete::new(
                        &self.pk_deletion_strategy,
                        table_name,
                        self.dataset_storage.as_ref(),
                    )?;
                    let results = self
                        .write_key_based_chunk_with_shared_sequence(row_keys, &mut delete_sequence)
                        .await?;
                    staged.absorb(
                        results,
                        Self::assigned_delete_sequence(delete_sequence, table_name)?,
                        table_name,
                    )?;
                    return self
                        .prepare_staged_pk_deletions(staged, None)
                        .map(|prepared| Some(prepared.with_sentinel_count()));
                }
                None => {}
            }
        }

        // Read only the key and filter columns, and the shown filter's. Filters
        // are pushed to the scan for pruning only and are re-applied exactly
        // below; the shown filter is never pushed, so it selects no file.
        let shown_filter = self.coerced_shown_filter()?;
        let mut read_filters = coerced_filters.clone();
        read_filters.extend(shown_filter.clone());
        let (scan_projection, scan_schema) = self.filtered_delete_projection(&read_filters)?;
        let physical_filters = Self::build_physical_filters(&coerced_filters, &scan_schema)?;
        let shown_rows = ShownRows::plan(shown_filter.as_ref(), &scan_schema)?;
        // Key columns lead the projected batch.
        let projected_pk_indices: Vec<usize> = (0..self.pk_column_indices.len()).collect();

        match &self.pk_deletion_strategy {
            PkDeletionStrategyWithCache::Int64Pk { .. } => {
                let mut pending_pk_values: Vec<i64> =
                    Vec::with_capacity(PK_DELETE_FLUSH_BATCH_SIZE);
                // A key counts as shown when any live matched row of it passes the
                // shown filter. The liveness check below leaves a key one live row,
                // so the rows that pass are counted as they come. The delete holds
                // one set of the keys it removes; a set of the keys shown beside it
                // would double that.
                let mut shown_live_rows: usize = 0;
                let mut delete_sequence: Option<i64> = None;
                let mut staged = StagedPkDelete::new(
                    &self.pk_deletion_strategy,
                    table_name,
                    self.dataset_storage.as_ref(),
                )?;

                for source in tables {
                    let scan_plan = self
                        .scan_matching_files(ctx, source, &scan_projection, &coerced_filters)
                        .await?;
                    let mut stream = execute_stream(scan_plan, ctx.task_ctx())?;

                    while let Some(batch_result) = stream.next().await {
                        let batch =
                            self.apply_physical_filters_to_batch(batch_result?, &physical_filters)?;
                        if batch.num_rows() == 0 {
                            continue;
                        }

                        // Drop rows this snapshot's own visibility already retires. A
                        // tombstone newer than the snapshot's threshold means an upsert
                        // superseded this version; tombstoning its KEY would take the row
                        // that replaced it — which never matched the predicate — with it.
                        // One bloom-prefiltered probe per row: no second scan, and nothing
                        // held that the raw scan did not already hold.
                        let shown = shown_rows
                            .as_ref()
                            .map(|shown| shown.of(&batch))
                            .transpose()?;
                        for (row, pk) in self
                            .extract_int64_pk_values(&batch, &projected_pk_indices)?
                            .into_iter()
                            .enumerate()
                        {
                            if !self.is_live_int64_pk(pk, source) {
                                continue;
                            }
                            if shown.as_ref().is_some_and(|shown| shown.value(row)) {
                                shown_live_rows += 1;
                            }
                            pending_pk_values.push(pk);
                        }

                        if pending_pk_values.len() >= PK_DELETE_FLUSH_BATCH_SIZE {
                            let chunk_values = std::mem::take(&mut pending_pk_values);
                            let row_keys = chunk_values.into_iter().map(i64_key).collect();
                            let results = self
                                .write_key_based_chunk_with_shared_sequence(
                                    row_keys,
                                    &mut delete_sequence,
                                )
                                .await?;
                            staged.absorb(
                                results,
                                Self::assigned_delete_sequence(delete_sequence, table_name)?,
                                table_name,
                            )?;
                        }
                    }
                }

                if !pending_pk_values.is_empty() {
                    let chunk_values = std::mem::take(&mut pending_pk_values);
                    let row_keys = chunk_values.into_iter().map(i64_key).collect();
                    let results = self
                        .write_key_based_chunk_with_shared_sequence(row_keys, &mut delete_sequence)
                        .await?;
                    staged.absorb(
                        results,
                        Self::assigned_delete_sequence(delete_sequence, table_name)?,
                        table_name,
                    )?;
                }
                self.note_shown_filter_asks(shown_rows.as_ref());
                if delete_sequence.is_none() {
                    return Ok(None);
                }
                self.prepare_staged_pk_deletions(
                    staged,
                    shown_rows.is_some().then_some(shown_live_rows),
                )
                .map(Some)
            }
            PkDeletionStrategyWithCache::RowConverterBased { .. } => {
                let Some(row_converter) = self.pk_row_converter.as_ref() else {
                    return Err(Error::Internal {
                        table: table_name.clone(),
                        message: "RowConverter not available for RowConverterBased strategy"
                            .to_string(),
                    });
                };

                let mut pending_row_keys: Vec<Box<[u8]>> =
                    Vec::with_capacity(PK_DELETE_FLUSH_BATCH_SIZE);
                // See the Int64 branch: the live matched rows that pass the shown
                // filter, counted as they come.
                let mut shown_live_rows: usize = 0;
                let mut delete_sequence: Option<i64> = None;
                let mut staged = StagedPkDelete::new(
                    &self.pk_deletion_strategy,
                    table_name,
                    self.dataset_storage.as_ref(),
                )?;

                for source in tables {
                    let scan_plan = self
                        .scan_matching_files(ctx, source, &scan_projection, &coerced_filters)
                        .await?;
                    let mut stream = execute_stream(scan_plan, ctx.task_ctx())?;

                    while let Some(batch_result) = stream.next().await {
                        let batch =
                            self.apply_physical_filters_to_batch(batch_result?, &physical_filters)?;
                        if batch.num_rows() == 0 {
                            continue;
                        }

                        // See the Int64 branch: this snapshot's threshold is what tells
                        // a superseded version from the row that replaced it.
                        let shown = shown_rows
                            .as_ref()
                            .map(|shown| shown.of(&batch))
                            .transpose()?;
                        for (row, key) in
                            Self::extract_row_keys(&batch, &projected_pk_indices, row_converter)?
                                .into_iter()
                                .enumerate()
                        {
                            if !self.is_live_row_key(&key, source) {
                                continue;
                            }
                            if shown.as_ref().is_some_and(|shown| shown.value(row)) {
                                shown_live_rows += 1;
                            }
                            pending_row_keys.push(key);
                        }

                        if pending_row_keys.len() >= PK_DELETE_FLUSH_BATCH_SIZE {
                            let chunk_keys = std::mem::take(&mut pending_row_keys);
                            let results = self
                                .write_key_based_chunk_with_shared_sequence(
                                    chunk_keys,
                                    &mut delete_sequence,
                                )
                                .await?;
                            staged.absorb(
                                results,
                                Self::assigned_delete_sequence(delete_sequence, table_name)?,
                                table_name,
                            )?;
                        }
                    }
                }

                if !pending_row_keys.is_empty() {
                    let chunk_keys = std::mem::take(&mut pending_row_keys);
                    let results = self
                        .write_key_based_chunk_with_shared_sequence(
                            chunk_keys,
                            &mut delete_sequence,
                        )
                        .await?;
                    staged.absorb(
                        results,
                        Self::assigned_delete_sequence(delete_sequence, table_name)?,
                        table_name,
                    )?;
                }
                self.note_shown_filter_asks(shown_rows.as_ref());
                if delete_sequence.is_none() {
                    return Ok(None);
                }
                self.prepare_staged_pk_deletions(
                    staged,
                    shown_rows.is_some().then_some(shown_live_rows),
                )
                .map(Some)
            }
            PkDeletionStrategyWithCache::PositionBased { .. } => {
                unreachable!(
                    "PositionBased strategy should have returned early via delete_filtered_rows_position_based"
                )
            }
        }
    }

    pub(crate) async fn prepare_delete(
        &self,
    ) -> super::super::Result<Option<PreparedDeletionPublish>> {
        let ctx = SessionContext::new_with_config_rt(
            util::session_state::session_config(),
            Arc::clone(&self.runtime_env),
        );
        let mut all_tables = vec![self.capture_main_scan_source().await?];
        all_tables.extend(self.additional_scan_tables.iter().cloned());
        if self.filters.is_empty() && self.pk_deletion_strategy.is_position_based() {
            Err(self.delete_all_by_position_unsupported())
        } else if self.pk_deletion_strategy.is_position_based() {
            // As in `delete_from`: a position tombstone can only hide the version it
            // matched, so the per-snapshot visibility rules carry nothing for it.
            let position_tables: Vec<DeleteScanTable> = all_tables
                .iter()
                .map(|source| source.table.clone())
                .collect();
            self.prepare_delete_filtered_rows_position_based(&ctx, &position_tables)
                .await
        } else {
            self.prepare_delete_filtered_rows_from_tables(&ctx, &all_tables)
                .await
        }
    }

    /// Attempt to extract primary key values directly from the deletion filters,
    /// without scanning any data files.
    ///
    /// Expects a single filter expr and recognizes the following filter shapes:
    ///
    /// - **Single PK**: `pk_col IN (v1, v2, ...)` — a flat `Expr::InList`.
    /// - **Composite PK (OR-of-AND)**: A balanced OR tree of AND-equality
    ///   conjunctions, e.g. `(pk1 = a AND pk2 = b) OR (pk1 = c AND pk2 = d)`.
    /// - **Composite PK (tuple-IN)**: `(pk1, pk2, ...) IN ((a, b, ...), (c, d, ...))`.
    fn try_extract_pks_from_filters(&self, filters: &[Expr]) -> Option<ExtractedPkDeletes> {
        if filters.len() != 1 {
            return None;
        }
        let filter = &filters[0];
        let pk_columns = &self.table_metadata.primary_key;

        match &self.pk_deletion_strategy {
            PkDeletionStrategyWithCache::Int64Pk { .. } => {
                if pk_columns.len() != 1 {
                    return None;
                }
                pk_filter_extract::try_extract_int64_in_list(filter, &pk_columns[0])
                    .map(ExtractedPkDeletes::Int64)
            }
            PkDeletionStrategyWithCache::RowConverterBased { .. } => {
                let row_converter = self.pk_row_converter.as_ref()?;
                // Single non-Int64 PK - try InList first.
                if pk_columns.len() == 1 {
                    let pk_idx = *self.pk_column_indices.first()?;
                    let target_type = self.schema.field(pk_idx).data_type();
                    if let Some(keys) = pk_filter_extract::try_extract_in_list_row_keys(
                        filter,
                        &pk_columns[0],
                        target_type,
                        row_converter,
                    ) {
                        return Some(ExtractedPkDeletes::RowKeys(keys));
                    }
                }
                // Composite PK — balanced OR-of-AND equality tree or tuple-IN of struct literals.
                let pk_target_types: Vec<&arrow_schema::DataType> = self
                    .pk_column_indices
                    .iter()
                    .map(|&idx| self.schema.field(idx).data_type())
                    .collect();
                if let Some(keys) = pk_filter_extract::try_extract_tuple_in_pk_keys(
                    filter,
                    pk_columns,
                    &pk_target_types,
                    row_converter,
                ) {
                    return Some(ExtractedPkDeletes::RowKeys(keys));
                }
                pk_filter_extract::try_extract_or_of_and_pk_keys(
                    filter,
                    pk_columns,
                    &pk_target_types,
                    row_converter,
                )
                .map(ExtractedPkDeletes::RowKeys)
            }
            PkDeletionStrategyWithCache::PositionBased { .. } => None,
        }
    }

    fn coerce_filters_for_schema(&self) -> super::super::Result<Vec<Expr>> {
        let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let mut coerced_filters = Vec::with_capacity(self.filters.len());

        for filter in &self.filters {
            let mut rewriter = TypeCoercionRewriter::new(&df_schema);
            coerced_filters.push(filter.clone().rewrite(&mut rewriter)?.data);
        }

        Ok(coerced_filters)
    }

    /// A plan reading `projection` of the files of `source` that may hold a row
    /// `filters` match ([`DeleteScanTable::scan`]).
    async fn scan_matching_files(
        &self,
        ctx: &SessionContext,
        source: &DeleteScanSource,
        projection: &Vec<usize>,
        filters: &[Expr],
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let scan = source
            .table
            .scan(&ctx.state(), Some(projection), filters)
            .await?;
        tracing::debug!(
            table_path = %source.table.path(),
            files_read = scan.files_read,
            files_skipped = scan.files_skipped,
            "Key delete scan planned for table"
        );
        #[cfg(test)]
        self.tally_delete_scan_files(scan.files_read, scan.files_skipped);
        Ok(scan.plan)
    }

    /// Says how often a delete that has scanned its files asked its shown
    /// filter, and of how many rows.
    pub(super) fn note_shown_filter_asks(&self, shown: Option<&ShownRows>) {
        let Some(shown) = shown else {
            return;
        };
        let asks = shown.asks();
        tracing::debug!(
            table = %self.table_metadata.table_name,
            evaluations = asks.evaluations,
            rows = asks.rows,
            "Delete asked its shown filter of the rows it matched"
        );
        #[cfg(test)]
        if let Some(owner) = &self.owner {
            owner.tally_delete_shown_filter_asks(asks);
        }
    }

    /// Count the files a delete reads and skips, for tests of the table that
    /// owns this sink.
    #[cfg(test)]
    pub(super) fn tally_delete_scan_files(&self, read: usize, skipped: usize) {
        if let Some(owner) = &self.owner {
            owner.tally_delete_scan_files(read, skipped);
        }
    }

    /// Projection for a filtered delete scan: key columns first, then any other
    /// column the filters reference.
    fn filtered_delete_projection(
        &self,
        filters: &[Expr],
    ) -> super::super::Result<(Vec<usize>, SchemaRef)> {
        let mut projection = self.pk_column_indices.clone();
        for filter in filters {
            for column in filter.column_refs() {
                let index = self.schema.index_of(&column.name)?;
                if !projection.contains(&index) {
                    projection.push(index);
                }
            }
        }
        let schema = Arc::new(self.schema.project(&projection)?);
        Ok((projection, schema))
    }

    fn build_physical_filters(
        filters: &[Expr],
        schema: &SchemaRef,
    ) -> super::super::Result<Vec<Arc<dyn PhysicalExpr>>> {
        let df_schema = DFSchema::try_from(Arc::clone(schema))?;
        let execution_props = ExecutionProps::new();

        let physical_filters = filters
            .iter()
            .map(|filter| create_physical_expr(filter, &df_schema, &execution_props, &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default()))
            .collect::<datafusion_common::Result<Vec<_>>>()?;

        Ok(physical_filters)
    }

    fn apply_physical_filters_to_batch(
        &self,
        mut batch: arrow::record_batch::RecordBatch,
        physical_filters: &[Arc<dyn PhysicalExpr>],
    ) -> super::super::Result<arrow::record_batch::RecordBatch> {
        let table_name = &self.table_metadata.table_name;

        for filter in physical_filters {
            if batch.num_rows() == 0 {
                break;
            }

            let filter_value = filter.evaluate(&batch)?;
            let filter_array = filter_value.into_array(batch.num_rows())?;
            let filter_array = filter_array
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: format!(
                        "Filter expression did not evaluate to BooleanArray, got {:?}",
                        filter_array.data_type()
                    ),
                })?;

            batch = arrow::compute::filter_record_batch(&batch, filter_array)?;
        }

        Ok(batch)
    }

    async fn write_key_based_chunk_with_shared_sequence(
        &self,
        row_keys: Vec<Box<[u8]>>,
        delete_sequence: &mut Option<i64>,
    ) -> super::super::Result<Vec<DeletionVectorWriteResult>> {
        if row_keys.is_empty() {
            return Ok(Vec::new());
        }
        let sequence = if let Some(sequence) = delete_sequence {
            *sequence
        } else {
            let sequence = super::super::table::reserve_sequences_in(
                &self.seq_allocator,
                &self.catalog,
                &self.table_metadata.table_id,
                &self.table_metadata.table_name,
                1,
            )
            .await?;
            *delete_sequence = Some(sequence);
            sequence
        };
        let mut metadata = self.table_metadata.clone();
        metadata.current_sequence_number = sequence;
        DeletionVectorWriter::new(&metadata, self.dataset_storage.as_ref())
            .write(vec![DeletionVectorWriteSpec::new_key_based(row_keys)])
            .await
    }

    /// The publish of `staged`. `shown_live_rows` is how many live matched rows
    /// the delete's shown filter is TRUE for, which is what a scan showed of
    /// the keys; `None` for a delete with no such filter, every key of which
    /// counts.
    fn prepare_staged_pk_deletions(
        &self,
        mut staged: StagedPkDelete,
        shown_live_rows: Option<usize>,
    ) -> super::super::Result<PreparedDeletionPublish> {
        let count = |rows: usize, what: &str| {
            convert_to_u64_box(rows, what).map_err(|error| Error::Internal {
                table: self.table_metadata.table_name.clone(),
                message: error.to_string(),
            })
        };
        let deleted_count = count(staged.new_count(), "deleted row count")?;
        let shown_count = match shown_live_rows {
            Some(shown) => count(shown, "deleted shown row count")?,
            None => deleted_count,
        };
        let (delete_files, publish) = match &mut staged {
            StagedPkDelete::Int64 {
                new_pks,
                delete_sequence,
                delete_files,
                ..
            } => (
                std::mem::take(delete_files),
                PreparedDeletionCache::Int64 {
                    pks: std::mem::take(new_pks),
                    sequence: *delete_sequence,
                },
            ),
            StagedPkDelete::RowKeys {
                new_keys,
                delete_sequence,
                delete_files,
                ..
            } => (
                std::mem::take(delete_files),
                PreparedDeletionCache::RowKeys {
                    keys: std::mem::take(new_keys),
                    sequence: *delete_sequence,
                },
            ),
        };
        Ok(PreparedDeletionPublish {
            strategy: self.pk_deletion_strategy.clone(),
            table_memory: Arc::clone(&self.table_memory),
            delete_files,
            publish,
            removed_data_files: crate::catalog::RemovedDataFiles::default(),
            deleted_count,
            shown_count,
            names_every_filter_key: false,
            cleanup_armed: true,
            commit_in_flight: None,
            scan_input_version: self.scan_input_version.as_ref().map(Arc::clone),
            storage: self.dataset_storage.clone(),
        })
    }
}

#[async_trait]
impl DeletionSink for CayenneDeletionSink {
    async fn delete_from(
        &self,
        _context: Arc<TaskContext>,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        // Acquire write lock (if provided) to prevent racing with concurrent inserts or catalog refreshes.
        // When called from within write_all_append (e.g. retention filters), the caller already
        // holds the lock, so write_lock is None to avoid deadlocking the non-reentrant mutex.
        let _write_guard = match &self.write_lock {
            Some(lock) => Some(lock.lock().await),
            None => None,
        };
        if let Some(flag) = &self.publication_outcome_unknown {
            super::super::table::ensure_outcome_known(
                flag,
                &self.table_metadata.table_name,
                crate::metastore_layout::is_object_native_data_path(&self.table_metadata.path),
            )?;
        }

        let ctx = SessionContext::new_with_config_rt(
            util::session_state::session_config(),
            Arc::clone(&self.runtime_env),
        );

        // Collect all tables to scan: main listing table + the extra tables
        // (protected snapshots and, for cold-tier tables, the cold-tier files).
        let mut all_tables = vec![self.capture_main_scan_source().await?];
        all_tables.extend(self.additional_scan_tables.iter().cloned());

        if self.filters.is_empty() && self.pk_deletion_strategy.is_position_based() {
            return Err(Box::new(self.delete_all_by_position_unsupported()));
        }
        let prepared = if self.pk_deletion_strategy.is_position_based() {
            // A position tombstone names a file and row position, so it can only ever
            // hide the version it matched — the per-snapshot thresholds that keep a key
            // tombstone off a live row carry nothing for it.
            let position_tables: Vec<DeleteScanTable> = all_tables
                .iter()
                .map(|source| source.table.clone())
                .collect();
            return self
                .delete_filtered_rows_position_based(&ctx, &position_tables)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>);
        } else {
            self.prepare_delete_filtered_rows_from_tables(&ctx, &all_tables)
                .await
        }
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;

        let Some(mut prepared) = prepared else {
            return Ok(0);
        };
        prepared.catalog_commit_started(
            &self.catalog,
            &self.table_metadata.table_id,
            self.publication_outcome_unknown.as_ref(),
        );
        if let Err(error) = self
            .catalog
            .add_delete_files(prepared.delete_files().to_vec())
            .await
        {
            prepared.catalog_commit_returned_error();
            return Err(Box::new(error));
        }
        let deleted = prepared.deleted_count();
        prepared.mark_catalog_committed();
        prepared
            .publish()
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?;
        Ok(deleted)
    }
}
