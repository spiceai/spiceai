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

//! Position-based deletion methods for `CayenneDeletionSink`.
//!
//! This module implements deletion logic for tables WITHOUT a primary key.
//! It uses file-local row positions tracked via `RoaringBitmap` for efficient
//! row exclusion during Vortex scans.

use super::super::vector_io::{DeletionIdentifier, DeletionVectorWriteSpec, DeletionVectorWriter};
use super::{
    CayenneDeletionSink, CommittedManifest, DeleteScanTable, DeletionRequestSource, MatchingFiles,
    PreparedDeletionCache, PreparedDeletionPublish, ShownRows,
};
use crate::metadata::RecordedFileStatistics;
use crate::provider::Error;
use crate::provider::deletion_strategy::{PositionBitmap, PositionDeletionVector};
use crate::provider::file_pruning::{FooterStatistics, UnmatchedFiles};
use crate::provider::partition_key::{FilePartitionTags, RetentionPartition, RetentionPartitions};
use crate::provider::utils::convert_to_u64_box;
use crate::row_converter::{OwnedRow, RowConverter};
use arrow::array::{Array, RecordBatch, RecordBatchOptions, StructArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::context::SessionContext;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_datasource::PartitionedFile;
use datafusion_expr::ColumnarValue;
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::utils::split_conjunction_owned;
use datafusion_physical_expr::expressions as phys_expr;
use datafusion_physical_expr::{PhysicalExpr, create_physical_expr};
use futures::StreamExt;
use object_store::{ObjectMeta, ObjectStore};
use roaring::RoaringBitmap;
use std::collections::HashMap;

use std::sync::{Arc, LazyLock};
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::DType;
use vortex::layout::layouts::row_idx::row_idx;
use vortex_datafusion::DefaultExpressionConvertor;
use vortex_datafusion::ExpressionConvertor;
use vortex_session::VortexSession;

static MAX_CONCURRENT_FILE_SCANS: LazyLock<usize> =
    LazyLock::new(|| cpu_budget::cpu_budget().cayenne_max_concurrent_file_scans());

/// Export a chunk of a Vortex file read to Arrow.
fn chunk_to_arrow(
    vortex_session: &VortexSession,
    chunk: vortex::array::ArrayRef,
) -> vortex::error::VortexResult<arrow::array::ArrayRef> {
    vortex_session
        .arrow()
        .execute_arrow(chunk, None, &mut vortex_session.create_execution_ctx())
}

/// A strict time cutoff in the retention column's own type.
struct TimeRetention<'a> {
    schema: &'a Schema,
    identity: Option<u64>,
    column: usize,
    cutoff: ScalarValue,
    partitions: Option<RetentionPartitions>,
    defer_partial: bool,
    deleted: Arc<PositionBitmap>,
    /// For a delete with a shown filter, what a file's statistics say of it.
    shown: Option<ShownByStatistics>,
}

enum FileDecision {
    Expire,
    Keep,
}

/// What the statistics a file's writer recorded say of a delete's shown filter
/// ([`CayenneDeletionSink::with_shown_filter`]) for the rows of the file.
///
/// The statistics are read as delete file skipping reads them
/// ([`FooterStatistics::Recorded`]): the footer as the writer computed it,
/// with no deletion applied, laid out as the delete's schema. They describe
/// every row the file stores, so what they prove of every row holds for the
/// rows a delete has left.
struct ShownByStatistics {
    /// Proves the filter TRUE for no row of a file.
    none: Option<UnmatchedFiles>,
    /// Proves the filter TRUE for every row of a file: no row is one it is
    /// not TRUE for ([`not_true`](crate::provider::retention::not_true)).
    every: Option<UnmatchedFiles>,
}

/// The rows of a file a delete's shown filter is TRUE for.
enum ShownRowsOfFile {
    None,
    Every,
}

impl ShownByStatistics {
    fn new(schema: &SchemaRef, shown: &datafusion_expr::Expr) -> Self {
        let proves_unmatched = |filter: datafusion_expr::Expr| {
            UnmatchedFiles::new(schema, &[filter], FooterStatistics::Recorded)
        };
        Self {
            none: proves_unmatched(shown.clone()),
            every: proves_unmatched(crate::provider::retention::not_true(shown.clone())),
        }
    }

    /// `None` when the statistics of `file` do not decide the filter for
    /// every row: some rows may be shown and some not.
    fn of(&self, file: &PartitionedFile) -> Option<ShownRowsOfFile> {
        let proves = |unmatched: &Option<UnmatchedFiles>| {
            unmatched
                .as_ref()
                .is_some_and(|unmatched| unmatched.proves_unmatched(file))
        };
        if proves(&self.none) {
            Some(ShownRowsOfFile::None)
        } else if proves(&self.every) {
            Some(ShownRowsOfFile::Every)
        } else {
            None
        }
    }
}

/// The rows of one data file a delete matched, waiting to be asked its shown
/// filter, and the positions of those it has been TRUE for.
///
/// The filter is asked of many rows at a time. One whose evaluation has a
/// fixed cost, as the filter on an ISO 8601 text column has for the regular
/// expressions it compiles, then pays it once for the few rows each of many
/// chunks holds, and never for a chunk that holds none.
struct ShownPositions<'a> {
    shown: &'a ShownRows,
    /// The scanned columns, a row's file-local position last.
    schema: SchemaRef,
    waiting: Vec<RecordBatch>,
    waiting_rows: usize,
    positions: Vec<u64>,
}

impl<'a> ShownPositions<'a> {
    /// How many waiting rows the filter is asked of at once.
    const ROWS_ASKED_AT_ONCE: usize = 8192;

    fn new(shown: &'a ShownRows, schema: &SchemaRef) -> Self {
        Self {
            shown,
            schema: Arc::clone(schema),
            waiting: Vec::new(),
            waiting_rows: 0,
            positions: Vec::new(),
        }
    }

    fn push(&mut self, matched: RecordBatch, table: &str) -> crate::provider::Result<()> {
        if matched.num_rows() == 0 {
            return Ok(());
        }
        self.waiting_rows += matched.num_rows();
        self.waiting.push(matched);
        if self.waiting_rows >= Self::ROWS_ASKED_AT_ONCE {
            self.ask(table)?;
        }
        Ok(())
    }

    fn ask(&mut self, table: &str) -> crate::provider::Result<()> {
        if self.waiting.is_empty() {
            return Ok(());
        }
        let rows = arrow::compute::concat_batches(&self.schema, &self.waiting)?;
        self.waiting.clear();
        self.waiting_rows = 0;
        let shown = self.shown.of(&rows);
        let positions = rows
            .columns()
            .last()
            .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| Error::Internal {
                table: table.to_string(),
                message: "Filtered deletion batch lost its position column".to_string(),
            })?;
        self.positions.extend(
            positions
                .values()
                .iter()
                .zip(shown.values().iter())
                .filter_map(|(position, shown)| shown.then_some(*position)),
        );
        Ok(())
    }

    /// The positions of every row pushed that the filter is TRUE for.
    fn finish(mut self, table: &str) -> crate::provider::Result<Vec<u64>> {
        self.ask(table)?;
        Ok(self.positions)
    }
}

impl<'a> TimeRetention<'a> {
    fn for_sink(sink: &'a CayenneDeletionSink) -> Option<Self> {
        let table = sink.owner.as_ref()?;
        let storage = sink.dataset_storage.as_ref()?;
        if !storage.in_location() || storage.recorded_authority().starts_with("file:") {
            return None;
        }
        let (name, cutoff) = table.time_retention_cutoff(&sink.filters)?;
        let (column, field) = sink.schema.column_with_name(&name)?;
        if !matches!(field.data_type(), DataType::Timestamp(..))
            || cutoff.is_null()
            || &cutoff.data_type() != field.data_type()
        {
            return None;
        }
        Some(Self {
            schema: &sink.schema,
            identity: crate::stats::schema_identity(&sink.schema),
            deleted: sink.pk_deletion_strategy.position_cache().load_full(),
            defer_partial: sink.source == DeletionRequestSource::TimeRetention,
            column,
            partitions: table
                .partition_key()
                .and_then(|key| key.retention_partitions(&name, &cutoff)),
            cutoff,
            shown: sink
                .shown
                .as_ref()
                .map(|shown| ShownByStatistics::new(&sink.schema, shown.filter())),
        })
    }

    /// Only a complete time partition or exact bounds prove a whole-file decision.
    /// A null time does not match the delete, even when the maximum does.
    fn whole_file(&self, file: &PartitionedFile) -> Option<FileDecision> {
        if let Some(tags) = file.extensions.get::<FilePartitionTags>() {
            return match self.partitions.as_ref()?.classify(tags)? {
                RetentionPartition::Expired => Some(FileDecision::Expire),
                RetentionPartition::Live => Some(FileDecision::Keep),
                // Reads enforce the exact period even while the stored rows
                // wait for the next closed partition. SQL still deletes now.
                RetentionPartition::Straddling if self.defer_partial => Some(FileDecision::Keep),
                RetentionPartition::Straddling => None,
            };
        }
        self.whole_file_by_bounds(file)
    }

    /// [`Self::whole_file`] by the bounds the file's writer recorded alone:
    /// `Expire` when they prove the delete's comparison TRUE for every row of
    /// the file, its greatest time before the cutoff and no time NULL.
    fn whole_file_by_bounds(&self, file: &PartitionedFile) -> Option<FileDecision> {
        let recorded = file.extensions.get::<RecordedFileStatistics>()?;
        if recorded.schema != self.identity? || recorded.rows <= 0 {
            return None;
        }
        let statistics =
            crate::stats::deserialize_file_statistics(&recorded.blob, self.schema).ok()?;
        let field = self.schema.field(self.column);
        let (stats, dtype) = vortex_datafusion::column_stats(&statistics, field.name())?;
        let bounds =
            crate::stats::stats_set_to_column_stats(&stats, &dtype, Some(field.data_type()));
        if bounds.null_count != Precision::Exact(0) {
            return None;
        }
        let timestamp =
            |value: &ScalarValue| !value.is_null() && value.data_type() == self.cutoff.data_type();
        if let Precision::Exact(max) = &bounds.max_value
            && timestamp(max)
            && max < &self.cutoff
        {
            return Some(FileDecision::Expire);
        }
        if let Precision::Exact(min) = &bounds.min_value
            && timestamp(min)
            && min >= &self.cutoff
        {
            return Some(FileDecision::Keep);
        }
        None
    }
}

impl CayenneDeletionSink {
    /// Delete filtered rows using Vortex-native streaming scan with per-file deletion tracking.
    ///
    /// Uses Vortex's `row_idx()` expression to project **only row indices** (no data columns read),
    /// with filters pushed directly to the Vortex scan for chunk-level pruning via statistics.
    /// Deletion vectors are tracked per-file using file-local positions (stable across appends).
    ///
    /// # Key optimizations
    ///
    /// - **Zero data I/O**: Projects only `row_idx()`, skips all data columns
    /// - **Filter pushdown**: Leverages Vortex scan statistics for chunk pruning
    /// - **Per-file deletion vectors**: File-local row IDs remain valid regardless of scan order
    /// - **Streaming**: No global materialization
    ///
    /// # Returns
    ///
    /// The total number of **newly** deleted rows across all files.
    pub(super) async fn delete_filtered_rows_position_based(
        &self,
        ctx: &SessionContext,
        tables: &[DeleteScanTable],
    ) -> crate::provider::Result<u64> {
        let PositionMatches {
            row_ids, removable, ..
        } = self.scan_filtered_rows_position_based(ctx, tables).await?;
        self.persist_position_based_deletions_removing(row_ids, removable)
            .await
    }

    /// [`Self::delete_filtered_rows_position_based`] up to its catalog commit: the
    /// deletion vectors are written, and the caller commits them (alongside its
    /// inline-data rewrite) and then publishes them. `None` when no row matched.
    pub(super) async fn prepare_delete_filtered_rows_position_based(
        &self,
        ctx: &SessionContext,
        tables: &[DeleteScanTable],
    ) -> crate::provider::Result<Option<PreparedDeletionPublish>> {
        let PositionMatches {
            row_ids,
            shown,
            removable,
        } = self.scan_filtered_rows_position_based(ctx, tables).await?;
        self.prepare_position_based_deletions(row_ids, shown, removable)
            .await
    }

    /// The current snapshot's manifest when a delete of `main`, the table's main
    /// scan source, may take files out of it whole: the table has no primary key,
    /// its catalog keeps the record that holds a removed file until no reader can
    /// still use it, `main` reads the snapshot's committed files, the sink has
    /// the table, whose scans the removal is published to, and the delete
    /// commits its own change, so it can publish the removal under the fences it
    /// took before that commit.
    fn removable_manifest(&self, main: &DeleteScanTable) -> Option<Arc<CommittedManifest>> {
        (self.pk_deletion_strategy.is_position_based()
            && self.catalog.keeps_retirement_record()
            && self.owner.is_some()
            && !crate::catalog::commits_deferred())
        .then(|| main.committed_manifest().map(Arc::clone))
        .flatten()
    }

    /// The file-local positions of the rows the filter matches in `tables`, per
    /// data file, leaving out rows a deletion vector already hides, with the
    /// files of the current snapshot the delete may take out whole.
    async fn scan_filtered_rows_position_based(
        &self,
        ctx: &SessionContext,
        tables: &[DeleteScanTable],
    ) -> crate::provider::Result<PositionMatches> {
        let table_name = &self.table_metadata.table_name;

        if self.filters.is_empty() {
            return Err(Error::Internal {
                table: table_name.clone(),
                message: "Method requires a WHERE clause filter. No filter was specified."
                    .to_string(),
            });
        }

        let mut per_file_row_ids: HashMap<String, Vec<u64>> = HashMap::new();
        // Of those, the positions the delete's shown filter is TRUE for.
        let mut per_file_shown: Option<HashMap<String, Vec<u64>>> =
            self.shown.is_some().then(HashMap::new);
        // The main source comes first; only its snapshot is the current one.
        let mut removable = tables
            .first()
            .and_then(|main| self.removable_manifest(main))
            .map(|manifest| RemovableFiles {
                manifest,
                row_counts: HashMap::new(),
                expired: RemovedFiles::default(),
                expired_rows: 0,
                expired_shown_rows: 0,
            });
        let retention = removable
            .as_ref()
            .and_then(|_| TimeRetention::for_sink(self));

        // The session the first table's files are scanned with. The filter is
        // planned with it too: making a session registers every encoding, and
        // a delete makes none for the plan alone.
        let first_table_session = VortexSession::default();
        // Plan the filter once - all tables share the same schema.
        let position_filter = self.position_filter(&first_table_session)?;
        // Planned at the first data file whose scan is not asked the pushed
        // conjuncts.
        let every_conjunct = EveryConjunct::default();

        for (table_index, table) in tables.iter().enumerate() {
            let table_scan_start = std::time::Instant::now();

            let MatchingFiles {
                files,
                skipped: table_files_skipped,
            } = table.files_matching(&ctx.state(), &self.filters).await?;

            // Get the object store URL for this table
            let object_store_url = table.object_store_url().ok_or_else(|| Error::Internal {
                table: table_name.clone(),
                message: "Table has no paths".to_string(),
            })?;

            // Get the object store from the runtime env
            let object_store = ctx
                .runtime_env()
                .object_store_registry
                .get_store(object_store_url.as_ref())?;

            // Scan files in parallel with bounded concurrency using buffer_unordered
            let vortex_session = if table_index == 0 {
                first_table_session.clone()
            } else {
                VortexSession::default()
            };

            // Each future owns its file path, session, store and filter.
            let mut scan_futures = Vec::new();
            let mut table_rows_matched: usize = 0;
            for pf in &files {
                let file_path = pf.path().to_string();
                if table_index == 0
                    && let (Some(removable), Some(time)) = (&mut removable, &retention)
                    && let Some(count) = removable.apply_retention(time, pf, &file_path)
                {
                    table_rows_matched += count;
                    continue;
                }
                let vortex_session = vortex_session.clone();
                let object_store = Arc::clone(&object_store);
                let position_filter = &position_filter;
                let every_conjunct = &every_conjunct;
                scan_futures.push(async move {
                    let result = match position_filter {
                        PositionFilter::Vortex(pushed) => self
                            .scan_file_for_new_deletions(
                                &pf.object_meta,
                                &vortex_session,
                                &object_store,
                                pushed,
                                every_conjunct,
                            )
                            .await
                            .map(|(positions, rows)| FileMatches {
                                positions,
                                shown: None,
                                rows,
                            }),
                        PositionFilter::DataFusion(filter) => {
                            self.scan_file_for_filter_matches(
                                &pf.object_meta,
                                &vortex_session,
                                &object_store,
                                filter,
                                every_conjunct,
                            )
                            .await
                        }
                    };
                    (file_path, result)
                });
            }

            let mut stream =
                futures::stream::iter(scan_futures).buffer_unordered(*MAX_CONCURRENT_FILE_SCANS);

            let mut table_files_scanned: usize = 0;

            while let Some((file_path, result)) = stream.next().await {
                let FileMatches {
                    positions: row_ids,
                    shown,
                    rows: row_count,
                } = result?;

                table_files_scanned += 1;
                table_rows_matched += row_ids.len();

                if !row_ids.is_empty() {
                    tracing::trace!(
                        file_path = %file_path,
                        new_deletions = row_ids.len(),
                        "File has rows matching deletion filter"
                    );
                    if table_index == 0
                        && let Some(removable) = &mut removable
                    {
                        removable.row_counts.insert(file_path.clone(), row_count);
                    }
                    if let Some(per_file_shown) = &mut per_file_shown {
                        // A scan that matched rows and says nothing of which
                        // are shown has not counted them.
                        let shown = shown.ok_or_else(|| Error::Internal {
                            table: table_name.clone(),
                            message: format!(
                                "The delete scan of data file '{file_path}' did not say which rows it matched a scan shows"
                            ),
                        })?;
                        if !shown.is_empty() {
                            per_file_shown.insert(file_path.clone(), shown);
                        }
                    }
                    per_file_row_ids.insert(file_path, row_ids);
                }
            }

            #[cfg(test)]
            self.tally_delete_scan_files(table_files_scanned, table_files_skipped);
            tracing::debug!(
                table_path = %table.path(),
                files_scanned = table_files_scanned,
                files_skipped = table_files_skipped,
                rows_matched = table_rows_matched,
                elapsed = ?table_scan_start.elapsed(),
                "Retention scan completed for table"
            );
        }

        if let PositionFilter::DataFusion(filter) = &position_filter {
            self.note_shown_filter_asks(filter.shown.as_ref());
        }
        if let Some(every_conjunct) = every_conjunct.planned.get() {
            self.note_shown_filter_asks(every_conjunct.shown.as_ref());
        }
        let expired = removable.as_ref().map_or(0, |files| files.expired_rows);
        if per_file_row_ids.is_empty() && expired == 0 {
            tracing::debug!("No new deletions to persist");
            return Ok(PositionMatches {
                row_ids: per_file_row_ids,
                shown: per_file_shown,
                removable: None,
            });
        }

        let expired_files = removable
            .as_ref()
            .map_or(0, |files| files.expired.cache_keys.len());
        let total_new_deletions = expired
            + per_file_row_ids
                .values()
                .map(std::vec::Vec::len)
                .sum::<usize>();
        tracing::debug!(
            table = %table_name,
            total_new_deletions,
            files_with_deletions = per_file_row_ids.len() + expired_files,
            "Position-based delete: persisting deletions"
        );

        Ok(PositionMatches {
            row_ids: per_file_row_ids,
            shown: per_file_shown,
            removable,
        })
    }

    /// Delete rows by hash-probing key columns against a set of matched keys.
    ///
    /// This is the fast path for `MERGE INTO` on `PositionBased` tables. Instead of
    /// building an O(N) filter expression and pushing it into every file scan, this
    /// method scans each file once and performs an O(1) `HashSet` lookup per row.
    ///
    /// # Arguments
    ///
    /// * `ctx` - Session context for object store access
    /// * `tables` - Listing tables to scan (main + protected snapshots)
    /// * `matched_keys` - Key tuples from the MERGE join output
    /// * `key_columns` - Column names for the ON keys
    ///
    /// # Returns
    ///
    /// The total number of newly deleted rows.
    pub(crate) async fn delete_by_key_hash_probe(
        &self,
        ctx: &SessionContext,
        tables: &[DeleteScanTable],
        matched_keys: std::collections::HashSet<Vec<datafusion_common::ScalarValue>>,
        key_columns: &[String],
    ) -> crate::provider::Result<u64> {
        let table_name = &self.table_metadata.table_name;

        if matched_keys.is_empty() {
            return Ok(0);
        }

        let mut per_file_row_ids: HashMap<String, Vec<u64>> = HashMap::new();

        for table in tables {
            let table_scan_start = std::time::Instant::now();

            let files = table.files(&ctx.state()).await?;

            let object_store_url = table.object_store_url().ok_or_else(|| Error::Internal {
                table: table_name.clone(),
                message: "Table has no paths".to_string(),
            })?;

            let object_store = ctx
                .runtime_env()
                .object_store_registry
                .get_store(object_store_url.as_ref())?;

            let vortex_session = VortexSession::default();

            // Each future owns its file path, session and store.
            let mut scan_futures = Vec::new();
            for pf in &files {
                let file_path = pf.path().to_string();
                let vortex_session = vortex_session.clone();
                let object_store = Arc::clone(&object_store);
                let matched_keys = &matched_keys;
                scan_futures.push(async move {
                    let result = self
                        .scan_file_for_key_matches(
                            &pf.object_meta,
                            &vortex_session,
                            &object_store,
                            matched_keys,
                            key_columns,
                        )
                        .await;
                    (file_path, result)
                });
            }
            let mut stream =
                futures::stream::iter(scan_futures).buffer_unordered(*MAX_CONCURRENT_FILE_SCANS);

            let mut table_rows_matched: usize = 0;
            let mut table_files_scanned: usize = 0;

            while let Some((file_path, result)) = stream.next().await {
                let row_ids = result?;

                table_files_scanned += 1;
                table_rows_matched += row_ids.len();

                if !row_ids.is_empty() {
                    tracing::trace!(
                        file_path = %file_path,
                        new_deletions = row_ids.len(),
                        "File has rows matching key-probe deletion"
                    );
                    per_file_row_ids
                        .entry(file_path)
                        .or_default()
                        .extend(row_ids);
                }
            }

            tracing::debug!(
                table_path = %table.path(),
                files_scanned = table_files_scanned,
                rows_matched = table_rows_matched,
                elapsed = ?table_scan_start.elapsed(),
                "Key-probe deletion scan completed for table"
            );
        }

        if per_file_row_ids.is_empty() {
            tracing::debug!("No deletions found via key-probe scan");
            return Ok(0);
        }

        let total_new_deletions: usize = per_file_row_ids.values().map(std::vec::Vec::len).sum();
        tracing::debug!(
            table = %table_name,
            total_new_deletions,
            files_with_deletions = per_file_row_ids.len(),
            "Key-probe delete: persisting deletions"
        );

        self.persist_position_based_deletions(per_file_row_ids)
            .await
    }

    /// Scan a single Vortex file for rows matching the deletion filter.
    ///
    /// Uses Vortex's `row_idx()` expression to project **only row indices** (no data columns),
    /// with the filter pushed to the scan for chunk-level pruning. Already-deleted rows
    /// (from the cache) are excluded via a selection, so only NEW deletions are returned.
    ///
    /// A file whose scan is not asked the pushed conjuncts
    /// ([`PushedConjuncts::are_asked_of_the_rows_of`]) has nothing pushed into its
    /// scan: its rows are asked `every_conjunct`
    /// ([`Self::every_conjunct_asked_of_rows`]).
    ///
    /// # Returns
    ///
    /// Vector of file-local row indices that match the filter (new deletions only),
    /// and how many rows the file holds.
    async fn scan_file_for_new_deletions(
        &self,
        file: &ObjectMeta,
        vortex_session: &VortexSession,
        object_store: &Arc<dyn ObjectStore>,
        pushed: &PushedConjuncts,
        every_conjunct: &EveryConjunct,
    ) -> crate::provider::Result<(Vec<u64>, u64)> {
        let table_name = &self.table_metadata.table_name;

        // Get existing deletions for this file to exclude from scan
        let cached_deleted_row_ids = self
            .pk_deletion_strategy
            .position_based_cache()
            .ok_or_else(|| Error::Internal {
                table: table_name.clone(),
                message: "scan_file_for_deletions called with incompatible PkDeletionStrategy"
                    .to_string(),
            })?;
        // ArcSwap load is wait-free; the snapshot is immutable for the lifetime of `current`.
        let already_deleted = {
            let current = cached_deleted_row_ids.load();
            current
                .get(file.location.as_ref())
                .map(|deletion_vector| deletion_vector.access_plan())
        };

        // Open the Vortex file directly using the session
        let vxf = vortex_datafusion::open_object_meta(vortex_session, object_store, file)
            .await
            .map_err(|e| Error::Vortex {
                operation: "open vortex file for deletion scan",
                table: table_name.clone(),
                source: Box::new(e),
            })?;
        if pushed.are_asked_of_the_rows_of(vxf.dtype()) {
            let every_conjunct = every_conjunct.planned_for(self).await?;
            let matches = self
                .filter_matches_in_file(file, vortex_session, &vxf, every_conjunct)
                .await?;
            return Ok((matches.positions, matches.rows));
        }
        let row_count = vxf.row_count();

        // Build the scan with row_idx() projection only - no data columns read.
        let mut scan_builder = vxf
            .scan()
            .map_err(|e| Error::Vortex {
                operation: "build vortex scan for deletion",
                table: table_name.clone(),
                source: Box::new(e),
            })?
            .with_projection(row_idx().bind(vxf.dtype()).map_err(|e| Error::Vortex {
                operation: "bind vortex deletion scan projection",
                table: table_name.clone(),
                source: Box::new(e),
            })?);

        if let Some(access_plan) = already_deleted {
            scan_builder = access_plan.apply_to_builder(scan_builder);
        }

        // Apply filter if we have one
        if let Some(filter) = &pushed.expression {
            let filter = filter.bind(vxf.dtype()).map_err(|e| Error::Vortex {
                operation: "bind vortex deletion scan filter",
                table: table_name.clone(),
                source: Box::new(e),
            })?;
            scan_builder = scan_builder.with_filter(filter);
        }

        // Execute the scan and collect row indices
        // All returned rows are NEW deletions (already-deleted rows were excluded by selection)
        let mut stream = scan_builder.into_stream().map_err(|e| Error::Vortex {
            operation: "start vortex scan stream for deletion",
            table: table_name.clone(),
            source: Box::new(e),
        })?;
        let mut new_row_ids: Vec<u64> = Vec::new();

        while let Some(chunk_result) = stream.next().await {
            let chunk = chunk_result.map_err(|e| Error::Vortex {
                operation: "read vortex chunk for deletion",
                table: table_name.clone(),
                source: Box::new(e),
            })?;

            // The chunk contains row indices as U64 primitive array
            // Convert Vortex array directly to Arrow array (not RecordBatch)
            let arrow_array = chunk_to_arrow(vortex_session, chunk).map_err(|e| Error::Vortex {
                operation: "convert vortex chunk to arrow array",
                table: table_name.clone(),
                source: Box::new(e),
            })?;

            if arrow_array.is_empty() {
                continue;
            }

            // row_idx() returns u64 values
            let row_indices = arrow_array
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: "row_idx() did not return UInt64Array".to_string(),
                })?;

            new_row_ids.extend_from_slice(row_indices.values());
        }

        Ok((new_row_ids, row_count))
    }

    /// Splits the delete's filters on `AND` into the conjuncts each file's Vortex scan
    /// evaluates and the rest, which `DataFusion` evaluates over the rows the scan
    /// returns.
    ///
    /// A conjunct goes into the scan only when the read path's pushdown check accepts
    /// it and Vortex can express it: Vortex evaluates some predicates it can express
    /// differently from SQL, such as a comparison of two float columns, where it tells
    /// `-0.0` from `0.0`. A row is deleted only when every conjunct is TRUE, so
    /// filtering by the pushed conjuncts first selects the same rows, and lets the scan
    /// skip files and chunks by their statistics: a retention filter on an ISO 8601 text
    /// column pairs the instant comparison with a text bound Vortex can evaluate.
    ///
    /// `vortex_session` gives the Vortex type of each column the pushed conjuncts read.
    fn position_filter(
        &self,
        vortex_session: &VortexSession,
    ) -> crate::provider::Result<PositionFilter> {
        let table_name = &self.table_metadata.table_name;
        let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let convertor = DefaultExpressionConvertor::default();
        let execution_props = ExecutionProps::new();
        let mut pushed = PushedConjuncts::default();
        let mut rest = Vec::new();
        for conjunct in self.coerced_conjuncts(&df_schema)? {
            let physical = create_physical_expr(
                &conjunct,
                &df_schema,
                &execution_props,
                &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default(),
            )?;
            let expression = if convertor.can_be_pushed_down(&physical, self.schema.as_ref()) {
                build_vortex_filter(std::slice::from_ref(&conjunct), &df_schema)
                    .ok()
                    .flatten()
            } else {
                None
            };
            match expression {
                Some(expression) => {
                    pushed.push(&conjunct, expression, self.schema.as_ref(), vortex_session);
                }
                None => rest.push(conjunct),
            }
        }
        // The shown filter is asked of the rows the delete matched, and is no
        // part of what selects them: it goes into no scan.
        let shown = self.coerced_shown_filter()?;
        if rest.is_empty() && shown.is_none() {
            tracing::debug!(
                table = %table_name,
                vortex_filter = ?pushed.expression,
                "Position-based delete filter evaluated by Vortex"
            );
            return Ok(PositionFilter::Vortex(pushed));
        }
        tracing::debug!(
            table = %table_name,
            vortex_filter = ?pushed.expression,
            datafusion_conjuncts = rest.len(),
            counts_shown_rows = shown.is_some(),
            "Position-based delete filter evaluated by Vortex and DataFusion"
        );
        Ok(PositionFilter::DataFusion(self.asked_of_rows(
            pushed,
            &rest,
            shown.as_ref(),
        )?))
    }

    /// The conjuncts of the delete's filters, each with the table's types.
    fn coerced_conjuncts(
        &self,
        df_schema: &DFSchema,
    ) -> crate::provider::Result<Vec<datafusion_expr::Expr>> {
        self.filters
            .iter()
            .flat_map(|filter| split_conjunction_owned(filter.clone()))
            .map(|conjunct| {
                let mut rewriter = TypeCoercionRewriter::new(df_schema);
                Ok(conjunct.rewrite(&mut rewriter)?.data)
            })
            .collect()
    }

    /// `pushed` for a file's scan, with `rest` and the shown filter planned for the
    /// rows that scan returns.
    fn asked_of_rows(
        &self,
        pushed: PushedConjuncts,
        rest: &[datafusion_expr::Expr],
        shown: Option<&super::StatementShownFilter>,
    ) -> crate::provider::Result<DataFusionPositionFilter> {
        let mut read = rest.to_vec();
        read.extend(shown.map(|shown| shown.filter().clone()));
        let (_, schema) = self.filtered_delete_projection(&read)?;
        let filters = Self::build_physical_filters(rest, &schema)?;
        let shown = ShownRows::plan(shown, &schema)?;
        Ok(DataFusionPositionFilter {
            pushed,
            schema,
            filters,
            shown,
            every_conjunct: false,
        })
    }

    /// The delete's filters for a data file whose scan is not asked its pushed
    /// conjuncts: one written without a column they read, which the table gained
    /// afterwards, or one that stores a column they compare as another type, which
    /// was widened afterwards. Nothing goes into that file's scan, which cannot
    /// evaluate a conjunct on a column the file does not have, or compare a column
    /// of another type. `DataFusion` evaluates every conjunct over the file's rows,
    /// which read an added column as NULL and a widened one as the table's type, as
    /// a scan of the table does.
    ///
    /// Asking the rows only the conjuncts Vortex cannot express would match rows a
    /// pushed conjunct is not TRUE for.
    fn every_conjunct_asked_of_rows(&self) -> crate::provider::Result<DataFusionPositionFilter> {
        let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let conjuncts = self.coerced_conjuncts(&df_schema)?;
        Ok(DataFusionPositionFilter {
            every_conjunct: true,
            ..self.asked_of_rows(
                PushedConjuncts::default(),
                &conjuncts,
                self.coerced_shown_filter()?.as_ref(),
            )?
        })
    }

    /// The file-local positions of the rows of one data file that `filter` matches,
    /// leaving out rows a deletion vector already hides.
    ///
    /// The scan applies the pushed conjuncts and the existing deletion vector, and
    /// returns each remaining row's `row_idx()` beside the columns `DataFusion` needs.
    /// A row matches where every conjunct is TRUE, as with a Vortex filter: a conjunct
    /// that is NULL for a row deletes nothing.
    ///
    /// The delete's shown filter is asked of the matched rows, and only of
    /// them. A column of its that the file was written without is NULL in every
    /// row, as a scan of the table reads it.
    ///
    /// A file whose scan is not asked the pushed conjuncts
    /// ([`PushedConjuncts::are_asked_of_the_rows_of`]) is asked `every_conjunct` in
    /// place of `filter` ([`Self::every_conjunct_asked_of_rows`]).
    async fn scan_file_for_filter_matches(
        &self,
        file: &ObjectMeta,
        vortex_session: &VortexSession,
        object_store: &Arc<dyn ObjectStore>,
        filter: &DataFusionPositionFilter,
        every_conjunct: &EveryConjunct,
    ) -> crate::provider::Result<FileMatches> {
        let vxf = vortex_datafusion::open_object_meta(vortex_session, object_store, file)
            .await
            .map_err(|e| Error::Vortex {
                operation: "open vortex file for filtered deletion scan",
                table: self.table_metadata.table_name.clone(),
                source: Box::new(e),
            })?;
        let filter = if filter.pushed.are_asked_of_the_rows_of(vxf.dtype()) {
            every_conjunct.planned_for(self).await?
        } else {
            filter
        };
        self.filter_matches_in_file(file, vortex_session, &vxf, filter)
            .await
    }

    /// [`Self::scan_file_for_filter_matches`] for the open data file `vxf`, whose
    /// scan is asked the pushed conjuncts of `filter`.
    ///
    /// When `filter` is every conjunct of the delete, a column a conjunct reads is
    /// cast to the table's type as a scan casts it: a value that type cannot hold
    /// is an error, which refuses the delete before it removes a row. Read as NULL,
    /// such a value would decide which rows the delete removes.
    async fn filter_matches_in_file(
        &self,
        file: &ObjectMeta,
        vortex_session: &VortexSession,
        vxf: &vortex::file::VortexFile,
        filter: &DataFusionPositionFilter,
    ) -> crate::provider::Result<FileMatches> {
        use vortex::dtype::Nullability;
        use vortex::expr::{get_item, pack, root};

        let table_name = &self.table_metadata.table_name;

        let already_deleted = {
            let cache = self
                .pk_deletion_strategy
                .position_based_cache()
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message:
                        "scan_file_for_filter_matches called with incompatible PkDeletionStrategy"
                            .to_string(),
                })?;
            cache
                .load()
                .get(file.location.as_ref())
                .map(|deletion_vector| deletion_vector.access_plan())
        };

        let row_count = vxf.row_count();

        // The filter's columns, then each row's file-local position under a name no
        // column of the table has.
        let mut position_name = String::from("__position");
        while filter.schema.column_with_name(&position_name).is_some() {
            position_name.push('_');
        }
        // The columns the file was written without: a column added to the
        // table since. A scan of the table reads NULL for them.
        let not_in_file: Vec<&str> = filter
            .schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .filter(|name| {
                vxf.dtype().as_struct_fields_opt().is_some_and(|stored| {
                    !stored.names().iter().any(|stored| stored.as_ref() == *name)
                })
            })
            .collect();
        let projection = pack(
            filter
                .schema
                .fields()
                .iter()
                .filter(|field| !not_in_file.contains(&field.name().as_str()))
                .map(|field| {
                    (
                        field.name().clone(),
                        get_item(field.name().as_str(), root()),
                    )
                })
                .chain(std::iter::once((position_name.clone(), row_idx()))),
            Nullability::NonNullable,
        )
        .bind(vxf.dtype())
        .map_err(|e| Error::Vortex {
            operation: "bind vortex filtered deletion scan projection",
            table: table_name.clone(),
            source: Box::new(e),
        })?;
        let mut scan_builder = vxf
            .scan()
            .map_err(|e| Error::Vortex {
                operation: "build vortex scan for filtered deletion",
                table: table_name.clone(),
                source: Box::new(e),
            })?
            .with_projection(projection);
        if let Some(access_plan) = already_deleted {
            scan_builder = access_plan.apply_to_builder(scan_builder);
        }
        if let Some(pushed) = &filter.pushed.expression {
            let pushed = pushed.bind(vxf.dtype()).map_err(|e| Error::Vortex {
                operation: "bind vortex filtered deletion scan filter",
                table: table_name.clone(),
                source: Box::new(e),
            })?;
            scan_builder = scan_builder.with_filter(pushed);
        }

        let mut stream = scan_builder.into_stream().map_err(|e| Error::Vortex {
            operation: "start vortex scan stream for filtered deletion",
            table: table_name.clone(),
            source: Box::new(e),
        })?;

        // The filter's columns with their positions after them, so the rows the
        // filters keep say where they are.
        let mut fields = filter.schema.fields().to_vec();
        fields.push(Arc::new(Field::new(
            position_name.as_str(),
            DataType::UInt64,
            false,
        )));
        let batch_schema = Arc::new(Schema::new(fields));

        // The columns that decide which rows the delete removes, where every
        // conjunct is asked of the rows.
        let cast_as_a_scan_casts: std::collections::HashSet<usize> = if filter.every_conjunct {
            filter
                .filters
                .iter()
                .flat_map(datafusion_physical_expr::utils::collect_columns)
                .map(|column| column.index())
                .collect()
        } else {
            std::collections::HashSet::new()
        };

        let mut matching_positions: Vec<u64> = Vec::new();
        let mut shown_positions = filter
            .shown
            .as_ref()
            .map(|shown| ShownPositions::new(shown, &batch_schema));
        while let Some(chunk_result) = stream.next().await {
            let chunk = chunk_result.map_err(|e| Error::Vortex {
                operation: "read vortex chunk for filtered deletion",
                table: table_name.clone(),
                source: Box::new(e),
            })?;
            let arrow_array = chunk_to_arrow(vortex_session, chunk).map_err(|e| Error::Vortex {
                operation: "convert vortex chunk to arrow for filtered deletion",
                table: table_name.clone(),
                source: Box::new(e),
            })?;
            if arrow_array.is_empty() {
                continue;
            }
            let rows = arrow_array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: "Vortex filtered deletion scan did not return StructArray".to_string(),
                })?;

            let mut columns = Vec::with_capacity(batch_schema.fields().len());
            for (place, field) in batch_schema.fields().iter().enumerate() {
                if not_in_file.contains(&field.name().as_str()) {
                    columns.push(arrow::array::new_null_array(field.data_type(), rows.len()));
                    continue;
                }
                let column = rows
                    .column_by_name(field.name())
                    .ok_or_else(|| Error::Internal {
                        table: table_name.clone(),
                        message: format!(
                            "Column '{}' not found in the filtered deletion scan of Vortex file '{}'",
                            field.name(), file.location
                        ),
                    })?;
                // The file can hold a column in another Arrow type than the table's
                // (a string as `Utf8View`, say, or the narrow type of a column widened
                // since); the filters were planned for the table's.
                columns.push(if cast_as_a_scan_casts.contains(&place) {
                    ColumnarValue::Array(Arc::clone(column))
                        .cast_to(field.data_type(), None)?
                        .into_array(rows.len())?
                } else {
                    arrow::compute::cast(column, field.data_type())?
                });
            }
            let batch = RecordBatch::try_new_with_options(
                Arc::clone(&batch_schema),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(rows.len())),
            )?;

            let matched = self.apply_physical_filters_to_batch(batch, &filter.filters)?;
            let positions = matched
                .columns()
                .last()
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: "Filtered deletion batch lost its position column".to_string(),
                })?;
            matching_positions.extend_from_slice(positions.values());
            if let Some(shown_positions) = &mut shown_positions {
                shown_positions.push(matched, table_name)?;
            }
        }

        Ok(FileMatches {
            positions: matching_positions,
            shown: shown_positions
                .map(|shown| shown.finish(table_name))
                .transpose()?,
            rows: row_count,
        })
    }

    /// Scan a single Vortex file and find rows whose key columns match `matched_keys`.
    ///
    /// Unlike [`scan_file_for_new_deletions`] which pushes a Vortex filter expression,
    /// this method reads data and performs an O(1) `HashSet` probe per row. This is
    /// dramatically faster when the number of matched keys (N) is large, because the
    /// filter-based path evaluates O(N) comparisons per chunk.
    ///
    /// The scan projects *only* the key columns needed for the probe (using
    /// `vortex::expr::select`). File-local row positions are tracked with a manual
    /// row counter (`row_position`), and positions that are already deleted (from the
    /// position-based cache) are skipped so this method returns only candidates for
    /// NEW deletions.
    ///
    /// This projection is critical for wide tables — without it every MERGE key-probe
    /// would read every column of every file.
    ///
    /// # Returns
    ///
    /// Vector of file-local row indices whose key columns are in `matched_keys`.
    async fn scan_file_for_key_matches(
        &self,
        file: &ObjectMeta,
        vortex_session: &VortexSession,
        object_store: &Arc<dyn ObjectStore>,
        matched_keys: &std::collections::HashSet<Vec<datafusion_common::ScalarValue>>,
        key_columns: &[String],
    ) -> crate::provider::Result<Vec<u64>> {
        let table_name = &self.table_metadata.table_name;

        // Snapshot already-deleted positions for this file from the cache.
        let already_deleted: Option<Arc<PositionDeletionVector>> = {
            let cache = self
                .pk_deletion_strategy
                .position_based_cache()
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message:
                        "scan_file_for_key_matches called with incompatible PkDeletionStrategy"
                            .to_string(),
                })?;
            cache.load().get(file.location.as_ref()).cloned()
        };

        // Open the Vortex file directly.
        let vxf = vortex_datafusion::open_object_meta(vortex_session, object_store, file)
            .await
            .map_err(|e| Error::Vortex {
                operation: "open vortex file for key-match scan",
                table: table_name.clone(),
                source: Box::new(e),
            })?;

        // Project *only* the key columns required for the HashSet probe.
        // We maintain our own row_position counter, so we do not need the
        // Vortex row_idx column. This is the fix for the wide-table regression
        // (see bench `wide_table_key_probe_scan`).
        let mut scan_builder = vxf.scan().map_err(|e| Error::Vortex {
            operation: "build vortex scan for key-match",
            table: table_name.clone(),
            source: Box::new(e),
        })?;

        if !key_columns.is_empty() {
            use vortex::expr::{root, select};
            // `select` accepts Vec<&str> / Vec<Arc<str>>
            let cols: Vec<&str> = key_columns.iter().map(String::as_str).collect();
            let proj = select(cols, root())
                .bind(vxf.dtype())
                .map_err(|e| Error::Vortex {
                    operation: "bind vortex key-match scan projection",
                    table: table_name.clone(),
                    source: Box::new(e),
                })?;
            scan_builder = scan_builder.with_projection(proj);
        }

        let mut stream = scan_builder.into_stream().map_err(|e| Error::Vortex {
            operation: "start vortex scan stream for key-match",
            table: table_name.clone(),
            source: Box::new(e),
        })?;

        let mut matching_positions: Vec<u64> = Vec::new();
        let mut row_position: u64 = 0;
        // Resolved on the first chunk and reused across the stream — schema is
        // stable per file, so the per-chunk `index_of` lookups become wasted
        // work as files grow past one chunk.
        let mut key_indices: Option<Vec<usize>> = None;

        while let Some(chunk_result) = stream.next().await {
            let chunk = chunk_result.map_err(|e| Error::Vortex {
                operation: "read vortex chunk for key-match",
                table: table_name.clone(),
                source: Box::new(e),
            })?;

            let arrow_array = chunk_to_arrow(vortex_session, chunk).map_err(|e| Error::Vortex {
                operation: "convert vortex chunk to arrow for key-match",
                table: table_name.clone(),
                source: Box::new(e),
            })?;

            if arrow_array.is_empty() {
                continue;
            }

            // Without projection, Vortex returns a StructArray representing the full row.
            let struct_array = arrow_array
                .as_any()
                .downcast_ref::<arrow::array::StructArray>()
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: "Vortex scan without projection did not return StructArray"
                        .to_string(),
                })?;
            let batch = arrow::record_batch::RecordBatch::from(struct_array);

            let key_indices: &[usize] = if let Some(indices) = &key_indices {
                indices.as_slice()
            } else {
                let resolved: Vec<usize> = key_columns
                    .iter()
                    .map(|col_name| {
                        batch
                            .schema()
                            .index_of(col_name)
                            .map_err(|_| Error::Internal {
                                table: table_name.clone(),
                                message: format!(
                                    "Key column '{col_name}' not found in Vortex file schema"
                                ),
                            })
                    })
                    .collect::<crate::provider::Result<Vec<_>>>()?;
                key_indices = Some(resolved);
                // SAFETY: we just assigned `Some` above
                key_indices.as_deref().unwrap_or(&[])
            };

            for row_idx in 0..batch.num_rows() {
                let key: Vec<datafusion_common::ScalarValue> = key_indices
                    .iter()
                    .map(|&idx| {
                        datafusion_common::ScalarValue::try_from_array(batch.column(idx), row_idx)
                            .map_err(|e| Error::Internal {
                                table: table_name.clone(),
                                message: format!("Failed to extract key value: {e}"),
                            })
                    })
                    .collect::<crate::provider::Result<Vec<_>>>()?;

                let is_already_deleted = u32::try_from(row_position).is_ok_and(|pos| {
                    already_deleted
                        .as_ref()
                        .is_some_and(|deletion_vector| deletion_vector.contains(pos))
                });

                if matched_keys.contains(&key) && !is_already_deleted {
                    matching_positions.push(row_position);
                }
                row_position += 1;
            }
        }

        Ok(matching_positions)
    }

    /// Scan a single (freshly written) data file and return `(primary-key,
    /// file-local position)` for **every** row, in physical scan order.
    ///
    /// Used by the `deletion_mode: position` write-time read-back to upgrade
    /// keyset entries from `FileUnlocated` to `FilePositioned`, so a later upsert
    /// of one of these keys can tombstone the prior version by position (pushed
    /// into the Vortex scan) instead of by key (applied above the scan).
    ///
    /// The keys are `RowConverter`-encoded into the SAME `OwnedRow` form the PK
    /// keyset uses, so they collide with the existing keyset entries. The
    /// position is a manual physical-order counter — identical to the row index
    /// `Selection::ExcludeRoaring` consumes (see `scan_file_for_key_matches`),
    /// so captured positions line up with how deletes are applied.
    pub(crate) async fn scan_file_for_all_positions(
        &self,
        file: &ObjectMeta,
        object_store: &Arc<dyn ObjectStore>,
        pk_column_names: &[String],
        converter: &RowConverter,
    ) -> crate::provider::Result<Vec<(OwnedRow, u64)>> {
        debug_assert!(
            !pk_column_names.is_empty(),
            "scan_file_for_all_positions requires at least one primary-key column"
        );
        let table_name = &self.table_metadata.table_name;
        let vortex_session = VortexSession::default();

        let vxf = vortex_datafusion::open_object_meta(&vortex_session, object_store, file)
            .await
            .map_err(|e| Error::Vortex {
                operation: "open vortex file for position read-back",
                table: table_name.clone(),
                source: Box::new(e),
            })?;

        // Project ONLY the primary-key columns — no data columns, no row_idx
        // column (positions are tracked with the manual counter below).
        let mut scan_builder = vxf.scan().map_err(|e| Error::Vortex {
            operation: "build vortex scan for position read-back",
            table: table_name.clone(),
            source: Box::new(e),
        })?;
        {
            use vortex::expr::{root, select};
            let cols: Vec<&str> = pk_column_names.iter().map(String::as_str).collect();
            let proj = select(cols, root())
                .bind(vxf.dtype())
                .map_err(|e| Error::Vortex {
                    operation: "bind vortex position read-back projection",
                    table: table_name.clone(),
                    source: Box::new(e),
                })?;
            scan_builder = scan_builder.with_projection(proj);
        }

        let mut stream = scan_builder.into_stream().map_err(|e| Error::Vortex {
            operation: "start vortex scan stream for position read-back",
            table: table_name.clone(),
            source: Box::new(e),
        })?;

        let mut entries: Vec<(OwnedRow, u64)> = Vec::new();
        let mut row_position: u64 = 0;
        // PK column indices in the projected batch, in `converter` field order.
        // Resolved once on the first chunk (schema is stable per file).
        let mut pk_indices: Option<Vec<usize>> = None;

        while let Some(chunk_result) = stream.next().await {
            let chunk = chunk_result.map_err(|e| Error::Vortex {
                operation: "read vortex chunk for position read-back",
                table: table_name.clone(),
                source: Box::new(e),
            })?;
            let arrow_array =
                chunk_to_arrow(&vortex_session, chunk).map_err(|e| Error::Vortex {
                    operation: "convert vortex chunk to arrow for position read-back",
                    table: table_name.clone(),
                    source: Box::new(e),
                })?;
            if arrow_array.is_empty() {
                continue;
            }
            let struct_array = arrow_array
                .as_any()
                .downcast_ref::<arrow::array::StructArray>()
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: "Vortex position read-back scan did not return StructArray"
                        .to_string(),
                })?;
            let batch = arrow::record_batch::RecordBatch::from(struct_array);

            let indices: &[usize] = if let Some(indices) = &pk_indices {
                indices.as_slice()
            } else {
                let resolved: Vec<usize> = pk_column_names
                    .iter()
                    .map(|name| {
                        batch.schema().index_of(name).map_err(|_| Error::Internal {
                            table: table_name.clone(),
                            message: format!(
                                "Primary-key column '{name}' not found in Vortex file schema"
                            ),
                        })
                    })
                    .collect::<crate::provider::Result<Vec<_>>>()?;
                pk_indices = Some(resolved);
                pk_indices.as_deref().unwrap_or(&[])
            };

            let pk_columns: Vec<arrow::array::ArrayRef> = indices
                .iter()
                .map(|&i| Arc::clone(batch.column(i)))
                .collect();
            let rows = converter
                .convert_columns(&pk_columns)
                .map_err(Error::from)?;

            for row_index in 0..batch.num_rows() {
                entries.push((rows.row(row_index).owned(), row_position));
                row_position += 1;
            }
        }

        Ok(entries)
    }

    /// Persist per-file position-based deletions.
    ///
    /// Each entry in `row_ids` maps a source data file path to the
    /// file-local row positions to delete. This method:
    ///
    /// 1. Merges new positions with existing deletions from the cache
    /// 2. Writes a combined deletion vector per source file
    /// 3. Commits it to the catalog — on a table with no primary key, in place of
    ///    the file's earlier vectors, whose files it then removes
    /// 4. Updates the in-memory cache
    ///
    /// The deletion vector file contains ALL deleted positions (existing + new),
    /// enabling the scan to skip all deleted rows in a single lookup.
    ///
    /// # Arguments
    ///
    /// * `row_ids` - Map of source data file path to file-local row IDs
    ///
    /// # Returns
    ///
    /// The total number of **newly** deleted rows (not counting already-deleted).
    pub(crate) async fn persist_position_based_deletions(
        &self,
        row_ids: HashMap<String, Vec<u64>>,
    ) -> crate::provider::Result<u64> {
        self.persist_position_based_deletions_removing(row_ids, None)
            .await
    }

    /// [`Self::persist_position_based_deletions`], taking the files of
    /// `removable` the delete leaves no row in out of the current snapshot
    /// instead of writing their vectors.
    async fn persist_position_based_deletions_removing(
        &self,
        row_ids: HashMap<String, Vec<u64>>,
        removable: Option<RemovableFiles>,
    ) -> crate::provider::Result<u64> {
        let Some(mut prepared) = self
            .prepare_position_based_deletions(row_ids, None, removable)
            .await?
        else {
            return Ok(0);
        };
        let replaced = if prepared.replaces_earlier_deletion_vectors() {
            self.position_deletion_vectors_replaced_by(&prepared)
                .await?
        } else {
            Vec::new()
        };
        let delete_files = prepared.delete_files().to_vec();
        let removed_files = prepared.removed_data_files().clone();
        // Held from before the commit through the publish when the delete takes
        // data files out of the snapshot (see `lock_delete_publish`).
        let removal = match &self.owner {
            Some(table) if !removed_files.is_empty() => {
                Some((table, table.lock_delete_publish().await))
            }
            _ => None,
        };
        crate::provider::finish_when_dropped::commit_may_start();
        prepared.catalog_commit_started(
            &self.catalog,
            &self.table_metadata.table_id,
            self.publication_outcome_unknown.as_ref(),
        );
        let commit = async {
            if replaced.is_empty() && removed_files.is_empty() {
                self.catalog.add_delete_files(delete_files).await
            } else {
                self.catalog
                    .commit_delete_files_with_inlined_rewrite(
                        delete_files,
                        &self.table_metadata.table_id,
                        Vec::new(),
                        Vec::new(),
                        replaced
                            .iter()
                            .map(|row| row.delete_file_id.clone())
                            .collect(),
                        removed_files,
                    )
                    .await
            }
        };
        // Declared after the fences, so it drops before them.
        let committed = match &removal {
            Some((table, fences)) => table
                .commit_file_removing_delete(fences, commit)
                .await
                .map(Some),
            None => commit.await.map(|()| None).map_err(Into::into),
        };
        let outcome = match committed {
            Ok(outcome) => outcome,
            Err(error) => {
                prepared.catalog_commit_returned_error();
                return Err(error);
            }
        };
        prepared.mark_catalog_committed();
        #[cfg(test)]
        if let Some(table) = &self.owner {
            table.run_test_after_delete_commit_hook().await;
        }
        let deleted = prepared.deleted_count();
        match &removal {
            Some((table, fences)) => table.publish_delete_under_fences(
                fences,
                Some(prepared),
                &crate::provider::on_conflict::InlinedDataRewrite::default(),
                &crate::provider::table::HeldInlinedEntries::default(),
            ),
            None => prepared.publish()?,
        }
        if let Some(outcome) = outcome {
            outcome.disarm();
        }
        self.remove_replaced_deletion_vector_files(replaced);
        Ok(deleted)
    }

    /// Write one deletion vector per data file in `row_ids`, holding the
    /// positions the file already had deleted plus the new ones, and stage them
    /// for a catalog commit. `None` when `row_ids` adds no new deletion.
    ///
    /// The written files are removed if the returned publish is dropped before
    /// [`PreparedDeletionPublish::mark_catalog_committed`].
    ///
    /// A file of `removable` the delete leaves no row in gets no vector: the
    /// publish names it as removed from the current snapshot, and the caller's
    /// commit takes it out together with its earlier vectors.
    ///
    /// `shown` holds, per data file, the positions of `row_ids` the delete's
    /// shown filter is TRUE for; `None` for a delete with no such filter, every
    /// new position of which counts as shown.
    pub(super) async fn prepare_position_based_deletions(
        &self,
        row_ids: HashMap<String, Vec<u64>>,
        shown: Option<HashMap<String, Vec<u64>>>,
        mut removable: Option<RemovableFiles>,
    ) -> crate::provider::Result<Option<PreparedDeletionPublish>> {
        let table_name = &self.table_metadata.table_name;

        let mut new_deletion_count = removable.as_ref().map_or(0, |files| files.expired_rows);
        let mut new_shown_count = removable
            .as_ref()
            .map_or(0, |files| files.expired_shown_rows);
        if row_ids.is_empty() && new_deletion_count == 0 {
            return Ok(None);
        }

        // The per-file position-delete cache. For PK-less tables this is the
        // `PositionBased` cache; for PK tables under `deletion_mode: position`
        // it is the `position_deletions` cache that sits alongside the key
        // index (located rows are tombstoned by position, unlocated rows by key).
        let cached_deleted_row_ids = self.pk_deletion_strategy.position_cache();

        // Read existing deletions to merge with new ones (wait-free).
        // The cache value type is `Arc<PositionDeletionVector>` so a clone of the
        // outer map only clones small string keys + Arc pointers, not the
        // deleted-position bitmap/access-plan data itself.
        let existing_deletions = cached_deleted_row_ids.load_full();

        let writer = DeletionVectorWriter::new(&self.table_metadata, self.dataset_storage.as_ref());

        // Build write specs and precompute cache updates while counting TRUE new deletions
        // (set difference between incoming row_ids and existing cache per file).
        let mut specs: Vec<DeletionVectorWriteSpec> = Vec::new();
        let mut cache_updates: HashMap<String, Arc<PositionDeletionVector>> = HashMap::new();
        let mut removed = removable
            .as_mut()
            .map_or_else(RemovedFiles::default, |files| {
                std::mem::take(&mut files.expired)
            });

        for (file_path, incoming_row_ids) in row_ids.iter().filter(|(_, ids)| !ids.is_empty()) {
            // Take an immutable snapshot of the existing deletion vector so we
            // can read existing positions for the "is this new?" check and
            // combined-IDs build without cloning unchanged bitmap data.
            let existing_deletion = existing_deletions.get(file_path);

            // Deduplicate incoming row IDs first to avoid over-counting and redundant writes.
            let mut unique_new_row_ids: Vec<u32> = Vec::with_capacity(incoming_row_ids.len());
            for &id in incoming_row_ids {
                let id32 = u32::try_from(id).map_err(|_| Error::DataValidation {
                    table: table_name.clone(),
                    message: format!(
                        "Position deletion row ID {id} for data file '{file_path}' exceeds the supported maximum {}. Compact the table into files with at most {} rows before using position-based deletion.",
                        u32::MAX,
                        u32::MAX
                    ),
                })?;
                unique_new_row_ids.push(id32);
            }
            unique_new_row_ids.sort_unstable();
            unique_new_row_ids.dedup();

            if unique_new_row_ids.is_empty() {
                continue;
            }

            let newly_added_for_file = unique_new_row_ids
                .iter()
                .filter(|&&id| existing_deletion.is_none_or(|deletion| !deletion.contains(id)))
                .count();

            if newly_added_for_file == 0 {
                continue;
            }

            new_deletion_count = new_deletion_count
                .checked_add(newly_added_for_file)
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: "New position-deletion count overflowed usize".to_string(),
                })?;
            // The shown positions are counted as the new ones are: once each,
            // and only those no earlier delete holds.
            let newly_shown_for_file = match &shown {
                None => newly_added_for_file,
                Some(shown) => shown.get(file_path).map_or(0, |shown| {
                    let mut shown: Vec<u32> = shown
                        .iter()
                        .filter_map(|&id| u32::try_from(id).ok())
                        .collect();
                    shown.sort_unstable();
                    shown.dedup();
                    shown
                        .iter()
                        .filter(|&&id| {
                            existing_deletion.is_none_or(|deletion| !deletion.contains(id))
                        })
                        .count()
                }),
            };
            new_shown_count = new_shown_count
                .checked_add(newly_shown_for_file)
                .ok_or_else(|| Error::Internal {
                    table: table_name.clone(),
                    message: "New position-deletion count overflowed usize".to_string(),
                })?;

            // Union existing + new into one bitmap, then derive the writer-bound
            // `Vec<u64>` from its monotone iterator — saves a separate
            // `Vec<u64> + sort/dedup` pass. See `position_delete_redundant_walks`
            // bench. Only THIS file's bitmap is cloned; unchanged file bitmaps
            // stay shared through `Arc`s in the outer snapshot.
            let mut updated_bitmap = existing_deletion
                .map_or_else(RoaringBitmap::new, |deletion_vector| {
                    deletion_vector.to_bitmap()
                });
            updated_bitmap.extend(unique_new_row_ids.iter().copied());

            if let Some(removable) = &removable
                && let Some(manifest_path) = removable.emptied(file_path, updated_bitmap.len())
            {
                removed.add(&removable.manifest, file_path, manifest_path);
                continue;
            }

            // RoaringBitmap::iter yields strictly-increasing values, so the writer
            // can skip its sort/dedup pass — see `position_delete_redundant_walks` bench.
            let combined_ids: Vec<u64> = updated_bitmap.iter().map(u64::from).collect();
            specs.push(DeletionVectorWriteSpec::new_position_based_sorted(
                file_path.clone(),
                combined_ids,
            ));

            cache_updates.insert(
                file_path.clone(),
                Arc::new(PositionDeletionVector::new(updated_bitmap)),
            );
        }

        if specs.is_empty() && removed.is_empty() {
            return Ok(None);
        }

        let results = if specs.is_empty() {
            Vec::new()
        } else {
            writer.write(specs).await?
        };
        let delete_files = results
            .iter()
            .map(|result| result.delete_file.clone())
            .collect::<Vec<_>>();
        // Armed from here, so every exit below removes the files just written.
        let prepared =
            PreparedDeletionPublish {
                strategy: self.pk_deletion_strategy.clone(),
                table_memory: Arc::clone(&self.table_memory),
                delete_files,
                publish: PreparedDeletionCache::Positions {
                    vectors: cache_updates,
                    removed: removed.cache_keys,
                },
                removed_data_files: removed.manifest,
                deleted_count: convert_to_u64_box(new_deletion_count, "new deletion count")
                    .map_err(|e| Error::Internal {
                        table: table_name.clone(),
                        message: e.to_string(),
                    })?,
                shown_count: convert_to_u64_box(new_shown_count, "new shown deletion count")
                    .map_err(|e| Error::Internal {
                        table: table_name.clone(),
                        message: e.to_string(),
                    })?,
                names_every_filter_key: false,
                cleanup_armed: true,
                commit_in_flight: None,
                scan_input_version: self.scan_input_version.as_ref().map(Arc::clone),
                storage: self.dataset_storage.clone(),
            };
        if results
            .iter()
            .any(|result| matches!(&result.identifiers, DeletionIdentifier::KeyBased(_)))
        {
            return Err(Error::Internal {
                table: table_name.clone(),
                message: "Unexpected key-based deletion in position-based sink".to_string(),
            });
        }
        Ok(Some(prepared))
    }
}

/// The files of the table's current snapshot a position delete may take out of
/// it whole, instead of writing a vector that hides every row they hold.
pub(super) struct RemovableFiles {
    manifest: Arc<CommittedManifest>,
    /// How many rows each file the delete matched holds, by its location.
    row_counts: HashMap<String, u64>,
    expired: RemovedFiles,
    expired_rows: usize,
    /// The rows of `expired_rows` the delete's shown filter is TRUE for; all
    /// of them when the delete has no such filter.
    expired_shown_rows: usize,
}

impl RemovableFiles {
    /// Newly expired rows when the file needs no scan. Earlier deletes
    /// already hid their positions, so they do not count a second time.
    ///
    /// A delete with a shown filter counts, of the rows it removes, those the
    /// filter is TRUE for. It takes a file out unread only when the bounds
    /// its writer recorded settle both questions for every row of the file:
    /// the delete's comparison is TRUE for each (a partition's tag alone is
    /// not taken for that), and the shown filter is TRUE for each or for none.
    /// Any other file is scanned, which counts its rows one by one.
    fn apply_retention(
        &mut self,
        time: &TimeRetention<'_>,
        file: &PartitionedFile,
        location: &str,
    ) -> Option<usize> {
        let (path, rows) = self.manifest.files.get(location)?;
        if matches!(time.whole_file(file)?, FileDecision::Keep) {
            return Some(0);
        }
        let shown_rows = match &time.shown {
            None => ShownRowsOfFile::Every,
            Some(shown) => {
                if !matches!(time.whole_file_by_bounds(file)?, FileDecision::Expire) {
                    return None;
                }
                shown.of(file)?
            }
        };
        let rows = usize::try_from(*rows).ok()?;
        let hidden = time
            .deleted
            .get(location)
            .map_or(0, |vector| vector.count_before_row(rows));
        let matched = rows.checked_sub(hidden)?;
        if matched == 0 {
            return None;
        }
        let shown = match shown_rows {
            ShownRowsOfFile::Every => matched,
            ShownRowsOfFile::None => 0,
        };
        self.expired_shown_rows = self.expired_shown_rows.checked_add(shown)?;
        self.expired_rows = self.expired_rows.checked_add(matched)?;
        self.expired.add(&self.manifest, location, path);
        Some(matched)
    }

    /// The manifest path of the file at `location` when `deleted` positions,
    /// the ones a delete leaves deleted, are all the rows it holds.
    fn emptied(&self, location: &str, deleted: u64) -> Option<&str> {
        let rows = *self.row_counts.get(location)?;
        (rows > 0 && rows == deleted)
            .then(|| {
                self.manifest
                    .files
                    .get(location)
                    .map(|(path, _)| path.as_str())
            })
            .flatten()
    }
}

/// The files a position delete takes out of the current snapshot.
#[derive(Default)]
struct RemovedFiles {
    manifest: crate::catalog::RemovedDataFiles,
    /// The files' locations, the keys of the position cache.
    cache_keys: Vec<String>,
}

impl RemovedFiles {
    fn add(&mut self, manifest: &CommittedManifest, location: &str, manifest_path: &str) {
        if self.manifest.snapshot_id.is_empty() {
            self.manifest.snapshot_id.clone_from(&manifest.snapshot_id);
        }
        self.manifest.paths.push(manifest_path.to_string());
        self.cache_keys.push(location.to_string());
    }

    fn is_empty(&self) -> bool {
        self.cache_keys.is_empty()
    }
}

/// How a position-based delete finds the rows its filters match in one data file.
enum PositionFilter {
    /// Every conjunct is pushed into the file's Vortex scan, which then yields only
    /// the positions of the rows it matches. No conjunct matches every row.
    Vortex(PushedConjuncts),
    /// Some conjunct is not pushed (Vortex cannot express it, as a cast from a string
    /// column to a timestamp, or would evaluate it differently, as a comparison of two
    /// float columns): the pushed conjuncts go into the scan, and `DataFusion`
    /// evaluates the rest over the rows the scan returns.
    DataFusion(DataFusionPositionFilter),
}

/// The conjuncts of a delete that go into a file's Vortex scan.
#[derive(Default)]
struct PushedConjuncts {
    /// The conjuncts joined by `AND`; `None` when there are none.
    expression: Option<vortex::expr::Expression>,
    /// The columns the conjuncts read, each with the table's type for it:
    /// the type the conjuncts were built for. A column whose type Vortex has
    /// no type for has none.
    reads: Vec<(String, Option<DType>)>,
}

/// How a data file stores the columns the pushed conjuncts of a delete read.
#[derive(Debug, PartialEq)]
enum StoredColumns {
    /// Each as the table has it.
    AsTheTable,
    /// Each is there, and one at least as another type than the table's: a
    /// column widened since the file was written.
    AsAnotherType,
    /// One at least is not there: a column added since the file was written.
    Missing,
}

impl PushedConjuncts {
    /// Records `conjunct`, which goes into a file's scan as `expression`.
    fn push(
        &mut self,
        conjunct: &datafusion_expr::Expr,
        expression: vortex::expr::Expression,
        table: &Schema,
        vortex_session: &VortexSession,
    ) {
        for column in conjunct.column_refs() {
            if self.reads.iter().any(|(read, _)| read == &column.name) {
                continue;
            }
            let table_type = table
                .field_with_name(&column.name)
                .ok()
                .and_then(|field| vortex_session.arrow().from_arrow_field(field).ok());
            self.reads.push((column.name.clone(), table_type));
        }
        self.expression = Some(match self.expression.take() {
            Some(pushed) => vortex::expr::and(pushed, expression),
            None => expression,
        });
    }

    /// Whether the rows of a data file of the type `file` are asked every
    /// conjunct of the delete, in place of the file's scan being asked these.
    ///
    /// They are when the file was written without a column these read. They
    /// are also when the file stores one as another type than the table's and
    /// these do not bind to the file's types, as a comparison of a column
    /// widened since does not. Conjuncts that bind to such a file go into its
    /// scan whole: a test for NULL asks the same of either type.
    ///
    /// A file that stores every column these read as the table has it is not
    /// asked of its rows on these grounds: an error of its scan stays that
    /// error.
    fn are_asked_of_the_rows_of(&self, file: &DType) -> bool {
        let Some(stored) = file.as_struct_fields_opt() else {
            return false;
        };
        match stored_columns(&self.reads, |column| stored.field(column)) {
            StoredColumns::AsTheTable => false,
            StoredColumns::Missing => true,
            StoredColumns::AsAnotherType => self
                .expression
                .as_ref()
                .is_some_and(|pushed| pushed.bind(file).is_err()),
        }
    }
}

/// How a file stores the columns of `reads`, each named with the table's type
/// for it. `stored` gives the file's type for a column, or none. Whether a
/// type takes NULL makes no difference.
fn stored_columns(
    reads: &[(String, Option<DType>)],
    stored: impl Fn(&str) -> Option<DType>,
) -> StoredColumns {
    let mut how = StoredColumns::AsTheTable;
    for (column, table) in reads {
        match (stored(column), table) {
            (None, _) => return StoredColumns::Missing,
            (Some(stored), Some(table)) if stored.eq_ignore_nullability(table) => {}
            (Some(_), _) => how = StoredColumns::AsAnotherType,
        }
    }
    how
}

/// [`CayenneDeletionSink::every_conjunct_asked_of_rows`], planned once for a
/// delete: at the first data file that needs it.
#[derive(Default)]
struct EveryConjunct {
    planned: tokio::sync::OnceCell<DataFusionPositionFilter>,
}

impl EveryConjunct {
    async fn planned_for(
        &self,
        sink: &CayenneDeletionSink,
    ) -> crate::provider::Result<&DataFusionPositionFilter> {
        self.planned
            .get_or_try_init(|| async { sink.every_conjunct_asked_of_rows() })
            .await
    }
}

/// A delete's filters split for a file scan: the conjuncts Vortex can express go
/// into the scan, and `DataFusion` evaluates the rest over the rows it returns.
struct DataFusionPositionFilter {
    /// The conjuncts Vortex can express.
    pushed: PushedConjuncts,
    /// The columns the remaining conjuncts read, with the table's types.
    schema: SchemaRef,
    /// The remaining conjuncts, planned against `schema`.
    filters: Vec<Arc<dyn PhysicalExpr>>,
    /// The delete's shown filter, planned against `schema`.
    shown: Option<ShownRows>,
    /// Whether `filters` are every conjunct of the delete, for a file whose scan
    /// is not asked the pushed ones. The columns they read are then cast to the
    /// table's types as a scan casts them.
    every_conjunct: bool,
}

/// The rows of one data file a position delete matched.
struct FileMatches {
    /// Their file-local positions, leaving out rows a deletion vector already
    /// hides.
    positions: Vec<u64>,
    /// The positions of `positions` the delete's shown filter is TRUE for;
    /// `None` when the scan asked no such filter.
    shown: Option<Vec<u64>>,
    /// How many rows the file holds.
    rows: u64,
}

/// What a position delete's scan of its tables found.
struct PositionMatches {
    /// The positions of the matched rows, by data file.
    row_ids: HashMap<String, Vec<u64>>,
    /// Of `row_ids`, the positions the delete's shown filter is TRUE for;
    /// `None` for a delete with no such filter.
    shown: Option<HashMap<String, Vec<u64>>>,
    /// The files of the current snapshot the delete may take out whole.
    removable: Option<RemovableFiles>,
}

/// Build a combined Vortex filter expression from `DataFusion` logical filters.
///
/// Converts each filter through: Logical Expr → Physical Expr → Vortex Expression,
/// then combines them with AND.
fn build_vortex_filter(
    filters: &[datafusion_expr::Expr],
    df_schema: &DFSchema,
) -> Result<Option<vortex::expr::Expression>, Box<dyn std::error::Error + Send + Sync>> {
    use vortex::expr::and;

    if filters.is_empty() {
        return Ok(None);
    }

    let execution_props = ExecutionProps::new();
    let expr_convertor = DefaultExpressionConvertor::default();

    // Convert logical filters to physical expressions
    let physical_filters: Vec<Arc<dyn datafusion_physical_expr::PhysicalExpr>> = filters
        .iter()
        .map(|f| {
            // Type coercion is required because logical filter expressions may have
            // mismatched types (e.g., comparing Int32 column to Int64 literal).
            // The rewriter applies SQL type coercion rules to ensure operands have
            // compatible types before conversion to physical expressions.
            let mut rewriter = TypeCoercionRewriter::new(df_schema);
            let coerced_filter = f.clone().rewrite(&mut rewriter)?.data;
            create_physical_expr(&coerced_filter, df_schema, &execution_props, &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default())
        })
        .collect::<datafusion_common::Result<Vec<_>>>()?;

    // Convert to Vortex expressions and combine with AND. A DELETE removes the
    // rows its predicate is TRUE for, so each filter converts as a predicate.
    // When direct conversion fails (e.g., struct() IN-list from composite-key
    // deletes), try decomposing the expression into Vortex-compatible form.
    let mut combined: Option<vortex::expr::Expression> = None;
    for phys_filter in &physical_filters {
        let vortex_expr = match expr_convertor.convert_predicate(phys_filter.as_ref()) {
            Ok(expr) => expr,
            Err(_) => {
                match try_decompose_struct_in_list(phys_filter.as_ref(), &expr_convertor, df_schema)
                    .or_else(|| {
                        try_decompose_struct_eq(phys_filter.as_ref(), &expr_convertor, df_schema)
                    }) {
                    Some(decomposed) => decomposed,
                    None => {
                        return Err(format!(
                            "Failed to convert filter to Vortex expression. Filter: {phys_filter}"
                        )
                        .into());
                    }
                }
            }
        };
        combined = Some(match combined {
            Some(existing) => and(existing, vortex_expr),
            None => vortex_expr,
        });
    }

    Ok(combined)
}

/// Decompose `struct(col1, col2, ...) IN (struct_lit1, struct_lit2, ...)` into a
/// balanced OR-tree of AND-equalities that Vortex can evaluate.
///
/// `DataFusion` converts `(k1, k2) IN ((v1, w1), (v2, w2))` into
/// `struct(k1, k2) IN (SET)` which Vortex's expression convertor doesn't support.
/// This function decomposes it into:
///   `(k1 = v1 AND k2 = w1) OR (k1 = v2 AND k2 = w2)`
/// using a balanced binary tree to keep expression depth at O(log N).
fn try_decompose_struct_in_list(
    expr: &dyn datafusion_physical_expr::PhysicalExpr,
    convertor: &DefaultExpressionConvertor,
    df_schema: &DFSchema,
) -> Option<vortex::expr::Expression> {
    use datafusion_common::ScalarValue;

    let in_list = expr.downcast_ref::<phys_expr::InListExpr>()?;

    // Check that the value expression is struct(col1, col2, ...),
    // possibly wrapped in a CAST (DataFusion may insert type coercion).
    let value_expr: &dyn datafusion_physical_expr::PhysicalExpr = in_list.expr().as_ref();
    let struct_fn = if let Some(sf) =
        value_expr.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()
    {
        sf
    } else {
        let cast_expr = value_expr.downcast_ref::<phys_expr::CastExpr>()?;
        cast_expr
            .expr()
            .downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()?
    };
    if struct_fn.name() != "struct" {
        return None;
    }

    // Convert each column in struct() args to a Vortex expression.
    // Also record each column's native data type for literal casting.
    let mut vortex_columns: Vec<vortex::expr::Expression> =
        Vec::with_capacity(struct_fn.args().len());
    let mut col_types: Vec<arrow::datatypes::DataType> = Vec::with_capacity(struct_fn.args().len());
    let arrow_schema: arrow::datatypes::Schema = df_schema.as_arrow().as_ref().clone();
    for arg in struct_fn.args() {
        let vx = convertor.convert(arg.as_ref()).ok()?;
        let dt = arg.data_type(&arrow_schema).ok()?;
        vortex_columns.push(vx);
        col_types.push(dt);
    }

    if vortex_columns.is_empty() {
        return None;
    }

    // Build one AND-conjunction per list element: (col1 = v1 AND col2 = w1)
    let row_predicates: Vec<vortex::expr::Expression> = in_list
        .list()
        .iter()
        .filter_map(|elem| {
            let literal = elem.downcast_ref::<phys_expr::Literal>()?;
            let ScalarValue::Struct(struct_arr) = literal.value() else {
                return None;
            };

            // Build (col1 = v1 AND col2 = w1) for this struct literal.
            // Cast each field scalar to the column's native type to avoid
            // Vortex DType mismatches (e.g., i64 literal vs i32 column).
            let field_eqs: Vec<vortex::expr::Expression> = (0..vortex_columns.len())
                .map(|i| {
                    let field_scalar = ScalarValue::try_from_array(struct_arr.column(i), 0).ok()?;
                    let cast_scalar = field_scalar
                        .cast_to(&col_types[i])
                        .ok()
                        .unwrap_or(field_scalar);
                    let phys_lit = phys_expr::Literal::new(cast_scalar);
                    let vortex_lit = convertor.convert(&phys_lit).ok()?;
                    Some(vortex::expr::eq(vortex_columns[i].clone(), vortex_lit))
                })
                .collect::<Option<Vec<_>>>()?;

            let mut conj = field_eqs.into_iter();
            let first = conj.next()?;
            Some(conj.fold(first, vortex::expr::and))
        })
        .collect();

    if row_predicates.is_empty() {
        return None;
    }

    // Build a balanced binary OR-tree to keep depth at O(log N)
    let result = balanced_or(row_predicates);

    if in_list.negated() {
        Some(vortex::expr::not(result))
    } else {
        Some(result)
    }
}

/// Decompose `struct(col1, col2, ...) = struct_literal` into `col1 = v1 AND col2 = v2 AND ...`.
///
/// `DataFusion` optimizes single-element `IN` lists to equality: `(k1, k2) IN ((v1, v2))` becomes
/// `struct(k1, k2) = {c0:v1, c1:v2}`. Vortex doesn't support struct equality, so we decompose
/// it the same way `try_decompose_struct_in_list` handles the multi-element case.
fn try_decompose_struct_eq(
    expr: &dyn datafusion_physical_expr::PhysicalExpr,
    convertor: &DefaultExpressionConvertor,
    df_schema: &DFSchema,
) -> Option<vortex::expr::Expression> {
    use datafusion_common::ScalarValue;

    let bin_expr = expr.downcast_ref::<datafusion_physical_expr::expressions::BinaryExpr>()?;
    if *bin_expr.op() != datafusion_expr::Operator::Eq {
        return None;
    }

    // LHS must be struct(col1, col2, ...), possibly wrapped in CAST.
    let lhs: &dyn datafusion_physical_expr::PhysicalExpr = bin_expr.left().as_ref();
    let struct_fn =
        if let Some(sf) = lhs.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>() {
            sf
        } else {
            let cast_expr = lhs.downcast_ref::<phys_expr::CastExpr>()?;
            cast_expr
                .expr()
                .downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()?
        };
    if struct_fn.name() != "struct" {
        return None;
    }

    // RHS must be a struct literal.
    let rhs_literal = bin_expr.right().downcast_ref::<phys_expr::Literal>()?;
    let ScalarValue::Struct(struct_arr) = rhs_literal.value() else {
        return None;
    };

    // Convert each column arg to a Vortex expression and collect native types.
    let arrow_schema: arrow::datatypes::Schema = df_schema.as_arrow().as_ref().clone();
    let mut vortex_columns: Vec<vortex::expr::Expression> =
        Vec::with_capacity(struct_fn.args().len());
    let mut col_types: Vec<arrow::datatypes::DataType> = Vec::with_capacity(struct_fn.args().len());
    for arg in struct_fn.args() {
        let vx = convertor.convert(arg.as_ref()).ok()?;
        let dt = arg.data_type(&arrow_schema).ok()?;
        vortex_columns.push(vx);
        col_types.push(dt);
    }
    if vortex_columns.is_empty() {
        return None;
    }

    // Build col1 = v1 AND col2 = v2 AND ...
    let field_eqs: Vec<vortex::expr::Expression> = (0..vortex_columns.len())
        .map(|i| {
            let field_scalar = ScalarValue::try_from_array(struct_arr.column(i), 0).ok()?;
            let cast_scalar = field_scalar
                .cast_to(&col_types[i])
                .ok()
                .unwrap_or(field_scalar);
            let phys_lit = phys_expr::Literal::new(cast_scalar);
            let vortex_lit = convertor.convert(&phys_lit).ok()?;
            Some(vortex::expr::eq(vortex_columns[i].clone(), vortex_lit))
        })
        .collect::<Option<Vec<_>>>()?;

    let mut conj = field_eqs.into_iter();
    let first = conj.next()?;
    Some(conj.fold(first, vortex::expr::and))
}
/// Combine expressions with OR using a balanced binary tree.
/// Depth is O(log N) instead of O(N) from a linear fold, avoiding stack overflow.
fn balanced_or(mut exprs: Vec<vortex::expr::Expression>) -> vortex::expr::Expression {
    use vortex::expr::or;
    debug_assert_ne!(exprs, [] as [vortex::expr::Expression; 0]);
    while exprs.len() > 1 {
        let mut next = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut i = 0;
        while i + 1 < exprs.len() {
            // Take pairs — using swap_remove-style but preserving order
            let right = exprs[i + 1].clone();
            let left = exprs[i].clone();
            next.push(or(left, right));
            i += 2;
        }
        if i < exprs.len() {
            next.push(exprs[i].clone());
        }
        exprs = next;
    }
    match exprs.into_iter().next() {
        Some(expr) => expr,
        None => unreachable!("balanced_or called with empty exprs"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::DFSchema;
    use datafusion_common::ScalarValue;
    use datafusion_physical_expr::ScalarFunctionExpr;
    use datafusion_physical_expr::expressions::{BinaryExpr, Column, Literal};
    use std::sync::Arc;
    use vortex_datafusion::DefaultExpressionConvertor;

    /// Build a `struct(col1, col2, ...)` [`ScalarFunctionExpr`] over the given columns.
    fn make_struct_fn(
        col_names: &[&str],
        schema: &Schema,
    ) -> Arc<dyn datafusion_physical_expr::PhysicalExpr> {
        let args: Vec<Arc<dyn datafusion_physical_expr::PhysicalExpr>> = col_names
            .iter()
            .map(|name| {
                Arc::new(Column::new_with_schema(name, schema).expect("column exists in schema"))
                    as Arc<dyn datafusion_physical_expr::PhysicalExpr>
            })
            .collect();

        let struct_fields: Vec<Field> = col_names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                Field::new(
                    format!("c{i}"),
                    schema
                        .field_with_name(name)
                        .expect("field exists in schema")
                        .data_type()
                        .clone(),
                    true,
                )
            })
            .collect();
        let return_field = Arc::new(Field::new(
            "struct",
            DataType::Struct(struct_fields.into()),
            false,
        ));

        let struct_udf: Arc<datafusion_expr::ScalarUDF> =
            Arc::new(datafusion_functions::core::r#struct::StructFunc::new().into());
        Arc::new(ScalarFunctionExpr::new(
            "struct",
            struct_udf,
            args,
            return_field,
            Arc::default(),
        ))
    }

    /// Build a [`ScalarValue::Struct`] literal from a slice of scalar values.
    fn make_struct_literal(values: &[ScalarValue]) -> ScalarValue {
        let (fields, arrays): (Vec<_>, Vec<_>) = values
            .iter()
            .enumerate()
            .map(|(i, sv)| {
                let arr = sv.to_array().expect("scalar to array conversion");
                let field = Arc::new(Field::new(format!("c{i}"), arr.data_type().clone(), true));
                (field, arr)
            })
            .unzip();

        let struct_arr = arrow::array::StructArray::new(fields.into(), arrays, None);
        ScalarValue::Struct(Arc::new(struct_arr))
    }

    fn two_col_schema() -> (Schema, DFSchema) {
        let schema = Schema::new(vec![
            Field::new("k1", DataType::Int32, false),
            Field::new("k2", DataType::Utf8, false),
        ]);
        let df_schema = DFSchema::try_from(schema.clone()).expect("schema conversion");
        (schema, df_schema)
    }

    // ── try_decompose_struct_eq ──────────────────────────────────────────

    #[test]
    fn decompose_struct_eq_two_columns() {
        let (schema, df_schema) = two_col_schema();
        let convertor = DefaultExpressionConvertor::default();

        let expr = Arc::new(BinaryExpr::new(
            make_struct_fn(&["k1", "k2"], &schema),
            datafusion_expr::Operator::Eq,
            Arc::new(Literal::new(make_struct_literal(&[
                ScalarValue::Int32(Some(42)),
                ScalarValue::Utf8(Some("hello".into())),
            ]))),
        ));

        let result = try_decompose_struct_eq(expr.as_ref(), &convertor, &df_schema);
        let expected = vortex::expr::and(
            vortex::expr::eq(
                vortex::expr::col("k1"),
                vortex::expr::lit(vortex::scalar::Scalar::from(42_i32)),
            ),
            vortex::expr::eq(
                vortex::expr::col("k2"),
                vortex::expr::lit(vortex::scalar::Scalar::from("hello")),
            ),
        );
        assert_eq!(result, Some(expected));
    }

    #[test]
    fn decompose_struct_eq_single_column() {
        let schema = Schema::new(vec![Field::new("k1", DataType::Int64, false)]);
        let df_schema = DFSchema::try_from(schema.clone()).expect("schema conversion");
        let convertor = DefaultExpressionConvertor::default();

        let expr = Arc::new(BinaryExpr::new(
            make_struct_fn(&["k1"], &schema),
            datafusion_expr::Operator::Eq,
            Arc::new(Literal::new(make_struct_literal(&[ScalarValue::Int64(
                Some(99),
            )]))),
        ));

        let result = try_decompose_struct_eq(expr.as_ref(), &convertor, &df_schema);
        let expected = vortex::expr::eq(
            vortex::expr::col("k1"),
            vortex::expr::lit(vortex::scalar::Scalar::from(99_i64)),
        );
        assert_eq!(result, Some(expected));
    }

    #[test]
    fn decompose_struct_eq_three_columns() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int64, false),
            Field::new("c", DataType::Utf8, false),
        ]);
        let df_schema = DFSchema::try_from(schema.clone()).expect("schema conversion");
        let convertor = DefaultExpressionConvertor::default();

        let expr = Arc::new(BinaryExpr::new(
            make_struct_fn(&["a", "b", "c"], &schema),
            datafusion_expr::Operator::Eq,
            Arc::new(Literal::new(make_struct_literal(&[
                ScalarValue::Int32(Some(1)),
                ScalarValue::Int64(Some(2)),
                ScalarValue::Utf8(Some("three".into())),
            ]))),
        ));

        let result = try_decompose_struct_eq(expr.as_ref(), &convertor, &df_schema);
        // fold produces: and(and(a=1, b=2), c='three')
        let expected = vortex::expr::and(
            vortex::expr::and(
                vortex::expr::eq(
                    vortex::expr::col("a"),
                    vortex::expr::lit(vortex::scalar::Scalar::from(1_i32)),
                ),
                vortex::expr::eq(
                    vortex::expr::col("b"),
                    vortex::expr::lit(vortex::scalar::Scalar::from(2_i64)),
                ),
            ),
            vortex::expr::eq(
                vortex::expr::col("c"),
                vortex::expr::lit(vortex::scalar::Scalar::from("three")),
            ),
        );
        assert_eq!(result, Some(expected));
    }

    #[test]
    fn decompose_struct_eq_with_cast_wrapping() {
        let (schema, df_schema) = two_col_schema();
        let convertor = DefaultExpressionConvertor::default();

        // CAST(struct(k1, k2) AS Struct<c0:Int32, c1:Utf8>) = {c0:42, c1:"hello"}
        let cast_expr = Arc::new(phys_expr::CastExpr::new(
            make_struct_fn(&["k1", "k2"], &schema),
            DataType::Struct(
                vec![
                    Field::new("c0", DataType::Int32, true),
                    Field::new("c1", DataType::Utf8, true),
                ]
                .into(),
            ),
            None,
        ));
        let expr = Arc::new(BinaryExpr::new(
            cast_expr,
            datafusion_expr::Operator::Eq,
            Arc::new(Literal::new(make_struct_literal(&[
                ScalarValue::Int32(Some(42)),
                ScalarValue::Utf8(Some("hello".into())),
            ]))),
        ));

        let result = try_decompose_struct_eq(expr.as_ref(), &convertor, &df_schema);
        let expected = vortex::expr::and(
            vortex::expr::eq(
                vortex::expr::col("k1"),
                vortex::expr::lit(vortex::scalar::Scalar::from(42_i32)),
            ),
            vortex::expr::eq(
                vortex::expr::col("k2"),
                vortex::expr::lit(vortex::scalar::Scalar::from("hello")),
            ),
        );
        assert_eq!(result, Some(expected));
    }

    // ── Negative / rejection cases ──────────────────────────────────────

    #[test]
    fn decompose_struct_eq_rejects_not_eq_operator() {
        let (schema, df_schema) = two_col_schema();
        let convertor = DefaultExpressionConvertor::default();

        let expr = Arc::new(BinaryExpr::new(
            make_struct_fn(&["k1", "k2"], &schema),
            datafusion_expr::Operator::NotEq,
            Arc::new(Literal::new(make_struct_literal(&[
                ScalarValue::Int32(Some(1)),
                ScalarValue::Utf8(Some("x".into())),
            ]))),
        ));
        assert_eq!(
            try_decompose_struct_eq(expr.as_ref(), &convertor, &df_schema),
            None,
        );
    }

    #[test]
    fn decompose_struct_eq_rejects_non_struct_lhs() {
        let (_, df_schema) = two_col_schema();
        let convertor = DefaultExpressionConvertor::default();

        // k1 = 42  (plain column, not struct(...))
        let expr = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k1", 0)),
            datafusion_expr::Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
        ));
        assert_eq!(
            try_decompose_struct_eq(expr.as_ref(), &convertor, &df_schema),
            None,
        );
    }

    #[test]
    fn decompose_struct_eq_rejects_non_struct_rhs() {
        let (schema, df_schema) = two_col_schema();
        let convertor = DefaultExpressionConvertor::default();

        // struct(k1, k2) = 42  (RHS is scalar, not struct literal)
        let expr = Arc::new(BinaryExpr::new(
            make_struct_fn(&["k1", "k2"], &schema),
            datafusion_expr::Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
        ));
        assert_eq!(
            try_decompose_struct_eq(expr.as_ref(), &convertor, &df_schema),
            None,
        );
    }

    // ── build_vortex_filter integration ─────────────────────────────────

    /// How a data file that stores `id` as a 64-bit integer and `v` as a 32-bit
    /// one stores the columns the pushed conjuncts of a delete read.
    #[test]
    fn a_file_stores_the_columns_pushed_conjuncts_read_as_the_table_or_otherwise() {
        use vortex::dtype::{Nullability, PType};

        let int = |ptype, nullability| Some(DType::Primitive(ptype, nullability));
        let stored = |column: &str| match column {
            "id" => int(PType::I64, Nullability::Nullable),
            "v" => int(PType::I32, Nullability::Nullable),
            _ => None,
        };
        let reads = |columns: &[(&str, Option<DType>)]| -> Vec<(String, Option<DType>)> {
            columns
                .iter()
                .map(|(column, table)| ((*column).to_string(), table.clone()))
                .collect()
        };
        let id = ("id", int(PType::I64, Nullability::Nullable));
        let narrow_v = ("v", int(PType::I32, Nullability::Nullable));
        let wide_v = ("v", int(PType::I64, Nullability::Nullable));
        let w = ("w", int(PType::I64, Nullability::Nullable));
        for (pushed, how) in [
            (reads(&[]), StoredColumns::AsTheTable),
            (reads(std::slice::from_ref(&id)), StoredColumns::AsTheTable),
            (
                reads(&[id.clone(), narrow_v.clone()]),
                StoredColumns::AsTheTable,
            ),
            // Whether a type takes NULL is no part of the comparison.
            (
                reads(&[("id", int(PType::I64, Nullability::NonNullable))]),
                StoredColumns::AsTheTable,
            ),
            // A column the file was written without.
            (reads(std::slice::from_ref(&w)), StoredColumns::Missing),
            (reads(&[id.clone(), w.clone()]), StoredColumns::Missing),
            (reads(&[w.clone(), id.clone()]), StoredColumns::Missing),
            // A column's name is matched exactly, as the file's scan matches it.
            (
                reads(&[("ID", int(PType::I64, Nullability::Nullable))]),
                StoredColumns::Missing,
            ),
            // A column the table has as a wider type than the file stores.
            (
                reads(std::slice::from_ref(&wide_v)),
                StoredColumns::AsAnotherType,
            ),
            (
                reads(&[id.clone(), wide_v.clone()]),
                StoredColumns::AsAnotherType,
            ),
            (
                reads(&[wide_v.clone(), id.clone()]),
                StoredColumns::AsAnotherType,
            ),
            // A column whose type in the table Vortex has no type for.
            (reads(&[("id", None)]), StoredColumns::AsAnotherType),
            // A missing column decides, wherever it is named.
            (reads(&[wide_v.clone(), w.clone()]), StoredColumns::Missing),
            (reads(&[w, wide_v]), StoredColumns::Missing),
        ] {
            assert_eq!(
                stored_columns(&pushed, stored),
                how,
                "pushed conjuncts that read {pushed:?}"
            );
        }
    }

    /// The table has `id`, `v` and `w` as 64-bit integers. A data file stores
    /// `id` so and `v` as a 32-bit integer, and was written without `w`. Its rows
    /// are asked every conjunct of a delete when the pushed conjuncts read `w`,
    /// or compare `v`: a comparison does not bind to the narrower type. Pushed
    /// conjuncts that bind to the file go into its scan whole, a test of `v` for
    /// NULL among them, alone, negated or in an `OR`.
    #[test]
    fn the_rows_of_a_file_are_asked_when_its_scan_cannot_be_asked_the_pushed_conjuncts() {
        use datafusion_expr::{Expr, col, lit, not};
        use vortex::expr::{eq, get_item, root};

        let int64 = |name: &str| Field::new(name, DataType::Int64, true);
        let table = Schema::new(vec![int64("id"), int64("v"), int64("w")]);
        let file = Schema::new(vec![int64("id"), Field::new("v", DataType::Int32, true)]);
        let df_schema = DFSchema::try_from(table.clone()).expect("the table's schema");
        let vortex_session = VortexSession::default();
        let file_type = vortex_session
            .arrow()
            .from_arrow_schema(&file)
            .expect("the file's type");
        let pushed = |conjuncts: &[Expr]| {
            let mut pushed = PushedConjuncts::default();
            for conjunct in conjuncts {
                let expression = build_vortex_filter(std::slice::from_ref(conjunct), &df_schema)
                    .expect("a filter Vortex takes")
                    .expect("an expression");
                pushed.push(conjunct, expression, &table, &vortex_session);
            }
            pushed
        };
        let one = || lit(1_i64);
        let cases: [(Vec<Expr>, bool); 18] = [
            (vec![], false),
            // Columns the file stores as the table has them.
            (vec![col("id").eq(one())], false),
            (vec![col("id").is_null()], false),
            // A column the file was written without, whatever is asked of it.
            (vec![col("w").eq(one())], true),
            (vec![col("w").is_null()], true),
            (vec![col("id").eq(one()), col("w").is_not_null()], true),
            // A comparison of the column the file stores as a narrower type.
            (vec![col("v").eq(one())], true),
            (vec![col("id").eq(one()), col("v").gt(one())], true),
            (vec![col("v").lt(one()), col("id").eq(one())], true),
            (vec![col("v").lt(one()).or(col("id").eq(one()))], true),
            // A test of that column for NULL binds to the narrower type.
            (vec![col("v").is_null()], false),
            (vec![col("v").is_not_null()], false),
            (vec![not(col("v").is_null())], false),
            (vec![col("v").is_null().or(col("id").eq(one()))], false),
            (vec![col("id").eq(one()), col("v").is_null()], false),
            // Beside a comparison of the same column, it is asked of the rows.
            (vec![col("v").is_null(), col("v").lt(one())], true),
            (vec![col("v").lt(one()), col("v").is_not_null()], true),
            (vec![col("v").is_not_null().and(col("v").lt(one()))], true),
        ];
        for (conjuncts, asked_of_rows) in cases {
            assert_eq!(
                pushed(&conjuncts).are_asked_of_the_rows_of(&file_type),
                asked_of_rows,
                "pushed conjuncts {conjuncts:?}"
            );
        }

        // Conjuncts that do not bind to a file which stores every column they
        // read as the table has it stay in its scan: the scan's error is not
        // turned into a reading of the rows.
        let int32_one = vortex::expr::lit(1_i32);
        let unbindable = PushedConjuncts {
            expression: Some(eq(get_item("id", root()), int32_one)),
            reads: vec![(
                "id".to_string(),
                vortex_session.arrow().from_arrow_field(&int64("id")).ok(),
            )],
        };
        assert!(
            unbindable
                .expression
                .as_ref()
                .is_some_and(|pushed| pushed.bind(&file_type).is_err()),
            "a comparison of a 64-bit column with a 32-bit literal binds"
        );
        assert!(!unbindable.are_asked_of_the_rows_of(&file_type));
    }

    #[test]
    fn build_filter_empty_returns_none() {
        let schema = Schema::new(vec![Field::new("k1", DataType::Int32, false)]);
        let df_schema = DFSchema::try_from(schema).expect("schema conversion");
        assert_eq!(
            build_vortex_filter(&[], &df_schema).expect("build filter"),
            None
        );
    }

    #[test]
    fn build_filter_simple_eq() {
        let schema = Schema::new(vec![Field::new("k1", DataType::Int32, false)]);
        let df_schema = DFSchema::try_from(schema).expect("schema conversion");

        let filters =
            vec![datafusion_expr::col("k1").eq(datafusion_expr::lit(ScalarValue::Int32(Some(7))))];
        let result = build_vortex_filter(&filters, &df_schema).expect("build filter");
        assert!(result.is_some());
    }

    #[test]
    fn build_filter_multiple_filters_anded() {
        let schema = Schema::new(vec![
            Field::new("k1", DataType::Int32, false),
            Field::new("k2", DataType::Utf8, false),
        ]);
        let df_schema = DFSchema::try_from(schema).expect("schema conversion");

        let filters = vec![
            datafusion_expr::col("k1").eq(datafusion_expr::lit(ScalarValue::Int32(Some(1)))),
            datafusion_expr::col("k2")
                .eq(datafusion_expr::lit(ScalarValue::Utf8(Some("a".into())))),
        ];
        let result = build_vortex_filter(&filters, &df_schema).expect("build filter");
        let expected = vortex::expr::and(
            vortex::expr::eq(
                vortex::expr::col("k1"),
                vortex::expr::lit(vortex::scalar::Scalar::from(1_i32)),
            ),
            vortex::expr::eq(
                vortex::expr::col("k2"),
                vortex::expr::lit(vortex::scalar::Scalar::from("a")),
            ),
        );
        assert_eq!(result.expect("filter should be Some"), expected);
    }
}
