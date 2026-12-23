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

//! `text_search` and `text_match` over a Cayenne table's native full-text index runs,
//! reading the rows an ordinary scan of the table reads.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Float64Array, RecordBatch, RecordBatchOptions};
use arrow::datatypes::{DataType, Field, Fields, Int64Type, Schema, SchemaRef};
use async_trait::async_trait;
use cayenne_text_search::object_path;
use cayenne_text_search::query::{
    FileVisibility, RunHeaderCache, RunObject, SearchRequest, Snapshot, TextSearchConfig, matches,
    search,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Statistics;
use datafusion::datasource::TableType;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use roaring::RoaringBitmap;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::file::OpenOptionsSessionExt;

use super::CayenneTableProvider;
use crate::full_text_index::{NativeTextSearchConfig, SIMPLE_ANALYZER, demo_analyzer};
use crate::provider::delete::{InsertRecordHandling, is_pk_visible_i64, is_pk_visible_row_key};
use crate::provider::on_conflict::PkDeletionSnapshot;

#[derive(Debug)]
struct NativeTextQuery {
    table: Arc<CayenneTableProvider>,
    index_key: String,
    column: String,
    text: String,
    query: LocalTextQuery,
    schema: SchemaRef,
    config: NativeTextSearchConfig,
}

/// The rows a [`NativeTextQuery`] returns.
#[derive(Debug, Clone, Copy)]
enum LocalTextQuery {
    /// `text_search`: the best hits by BM25 score, up to `limit`. Regex clauses are read as
    /// words, as in Tantivy's query parser.
    Search {
        limit: Option<usize>,
        include_score: bool,
    },
    /// `text_match`: every matching row, unscored. Regex clauses are evaluated, as in the
    /// Tantivy-backed `text_match`.
    Match,
}

impl LocalTextQuery {
    fn include_score(self) -> bool {
        matches!(
            self,
            Self::Search {
                include_score: true,
                ..
            }
        )
    }

    fn request<'a>(self, text: &'a str, column: &'a str) -> SearchRequest<'a> {
        match self {
            Self::Search { limit, .. } => {
                SearchRequest::new(text, column, limit.unwrap_or(usize::MAX))
            }
            Self::Match => {
                let mut request = SearchRequest::new(text, column, usize::MAX);
                request.allow_regexes();
                request
            }
        }
    }
}

impl CayenneTableProvider {
    /// The column configured with the local native search analyzer.
    #[must_use]
    pub fn local_text_search_column(&self) -> Option<&str> {
        let config = self.full_text_write.as_ref()?.column();
        (config.analyzer == SIMPLE_ANALYZER).then_some(config.name)
    }

    /// Plan a search of the local demo index.
    ///
    /// # Errors
    /// Returns an error if the table lacks a local native text index.
    pub fn local_text_search(
        self: &Arc<Self>,
        text: &str,
        limit: Option<usize>,
        include_score: bool,
    ) -> Result<Arc<dyn TableProvider>> {
        self.local_text_query(
            text,
            LocalTextQuery::Search {
                limit,
                include_score,
            },
        )
    }

    /// Plan a `text_match` of the local demo index: every row that matches `text`, with the
    /// table's schema.
    ///
    /// # Errors
    /// Returns an error if the table lacks a local native text index.
    pub fn local_text_match(self: &Arc<Self>, text: &str) -> Result<Arc<dyn TableProvider>> {
        self.local_text_query(text, LocalTextQuery::Match)
    }

    fn local_text_query(
        self: &Arc<Self>,
        text: &str,
        query: LocalTextQuery,
    ) -> Result<Arc<dyn TableProvider>> {
        let index = self
            .full_text_write
            .as_ref()
            .filter(|index| index.column().analyzer == SIMPLE_ANALYZER)
            .ok_or_else(|| {
                DataFusionError::Plan("This table has no native text index".to_owned())
            })?;
        let column = index.column();
        let schema = self.table_schema();
        let schema = if query.include_score() {
            let mut fields = schema.fields().to_vec();
            fields.push(Arc::new(Field::new("_score", DataType::Float64, false)));
            Arc::new(Schema::new(fields))
        } else {
            schema
        };
        Ok(Arc::new(NativeTextQuery {
            table: Arc::clone(self),
            index_key: column.index_key(),
            column: column.name.to_owned(),
            text: text.to_owned(),
            query,
            schema,
            config: index.search_config(),
        }))
    }
}

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

fn invalid(message: &str) -> DataFusionError {
    DataFusionError::Execution(message.to_owned())
}

/// One data file of a scan view, as the native search reads it.
struct LiveFile {
    /// The file's object in the table's store, with the size the scan view recorded.
    object: ObjectMeta,
    /// Its physical row count, from the manifest.
    row_count: u64,
    /// Its deleted physical row numbers, ascending.
    deleted: Vec<u64>,
    /// Its column statistics before any delete, when they could be loaded.
    statistics: Option<Arc<Statistics>>,
}

impl NativeTextQuery {
    /// The files a scan of the table reads now, by the name the index runs and
    /// the manifest give them, with the rows of each that a scan hides.
    ///
    /// They come from the same scan view an ordinary scan plans from: the
    /// current snapshot and every protected snapshot, captured together with
    /// their position deletes and the key tombstones, and pinned by the view.
    /// Also returns the table's index runs, read with the manifests.
    async fn live_files(
        &self,
        state: &dyn Session,
        view: &super::ScanView,
        catalog: &crate::metastore::object_native::ObjectNativeCatalog,
        store: &Arc<dyn ObjectStore>,
    ) -> Result<(
        BTreeMap<String, LiveFile>,
        Vec<crate::metadata::IndexRunRecord>,
    )> {
        let table = &self.table;
        let raw = &view.raw;
        let root = table
            .data_files_prefix(&raw.current_snapshot_id)
            .map_err(external)?
            .ok_or_else(|| invalid("Native text search needs object-native file storage"))?;

        // A key tombstone hides a current-snapshot row unless the key was
        // inserted again after the delete; with protected snapshots any
        // tombstone hides it. A protected snapshot's rows are hidden only by
        // deletes after that snapshot. These are the rules the scan applies.
        let current_rule = if raw.protected_map.is_empty() {
            (InsertRecordHandling::Apply, None)
        } else {
            (InsertRecordHandling::Ignore, None)
        };
        let mut captured: Vec<(&super::CapturedSnapshotFiles, KeyRule, &str)> =
            Vec::with_capacity(raw.protected_map.len() + 1);
        captured.push((&raw.warm_files, current_rule, &raw.current_snapshot_id));
        for (snapshot_id, sequence) in raw.protected_map.iter() {
            let files = raw.protected_files.get(snapshot_id).ok_or_else(|| {
                invalid("Native text search found a protected snapshot without its files")
            })?;
            captured.push((
                files,
                (InsertRecordHandling::Ignore, Some(*sequence)),
                snapshot_id,
            ));
        }
        let statistics = self.file_statistics(state, store, &captured).await;

        let mut snapshot_ids = Vec::with_capacity(raw.protected_map.len() + 1);
        snapshot_ids.push(raw.current_snapshot_id.as_str());
        snapshot_ids.extend(raw.protected_map.keys().map(String::as_str));
        let manifest = catalog
            .local_text_snapshot(table.table_id(), &snapshot_ids)
            .await
            .map_err(external)?;
        let row_counts: HashMap<String, i64> = manifest
            .files
            .into_iter()
            .map(|file| (file.file_path, file.row_count))
            .collect();

        let mut live = BTreeMap::new();
        for (files, rule, _) in captured {
            for file in files.files.iter() {
                let location = file.object_meta.location.clone();
                let name = relative_name(&root, &location)?;
                let row_count = row_counts.get(&name).ok_or_else(|| {
                    invalid("Native text search found a data file its manifest does not name")
                })?;
                let row_count = u64::try_from(*row_count).map_err(external)?;
                let mut deleted: Vec<u64> = files
                    .positions
                    .get(&location.to_string())
                    .map_or_default(|vector| vector.to_bitmap().iter().map(u64::from).collect());
                deleted.extend(
                    key_deleted_rows(table, store, &location, &view.merged_deletions, rule).await?,
                );
                deleted.sort_unstable();
                deleted.dedup();
                let file_statistics = file
                    .statistics
                    .clone()
                    .or_else(|| statistics.get(&location).cloned());
                let file = LiveFile {
                    object: file.object_meta.clone(),
                    row_count,
                    deleted,
                    statistics: file_statistics,
                };
                if live.insert(name, file).is_some() {
                    return Err(invalid(
                        "Native text search found one data file in two snapshots of a scan",
                    ));
                }
            }
        }
        Ok((live, manifest.runs))
    }

    /// Column statistics for the captured files that carry none, as an ordinary scan gets
    /// them: from the table's cache, its persisted rows, or the file footers. Only for files
    /// captured with the table's current position deletes, the deletes the statistics are
    /// collected under. The statistics are from before any delete, so their bounds can only
    /// be wider than the live rows' and pruning stays safe. A file whose statistics fail to
    /// load is left out, which keeps it in every pruning check.
    async fn file_statistics(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        captured: &[(&super::CapturedSnapshotFiles, KeyRule, &str)],
    ) -> HashMap<Path, Arc<Statistics>> {
        let table = &self.table;
        let current = table.pk_deletion_strategy.position_cache().load_full();
        let schema = table.table_schema();
        let pending: Vec<(&str, &datafusion::datasource::listing::PartitionedFile)> = captured
            .iter()
            .filter(|(files, _, _)| Arc::ptr_eq(&files.positions, &current))
            .flat_map(|(files, _, snapshot_id)| {
                files
                    .files
                    .iter()
                    .filter(|file| file.statistics.is_none())
                    .map(move |file| (*snapshot_id, file))
            })
            .collect();
        // Futures boxed up front: a stream whose closure borrows `table` makes the scan's
        // future fail `Send` inside `async_trait`.
        let loads: Vec<futures::future::BoxFuture<'_, _>> = pending
            .into_iter()
            .map(|(snapshot_id, file)| {
                let schema = &schema;
                let current = &current;
                async move {
                    match table
                        .collect_scan_file_statistics(
                            state,
                            snapshot_id,
                            store,
                            file,
                            schema,
                            current,
                        )
                        .await
                    {
                        Ok(statistics) => Some((file.object_meta.location.clone(), statistics)),
                        Err(error) => {
                            tracing::debug!(
                                target: "cayenne::native_fts",
                                %error,
                                "No statistics for a native text search file"
                            );
                            None
                        }
                    }
                }
                .boxed()
            })
            .collect();
        futures::stream::iter(loads)
            .buffer_unordered(self.config.file_statistics_concurrency.get())
            .filter_map(std::future::ready)
            .collect()
            .await
    }

    /// `live` without the files whose statistics prove that no row passes `filters`. Such a
    /// file's rows cannot be in the result, since the filters also apply above this scan,
    /// so neither its postings nor its rows are read. Keeps files without statistics.
    fn prune_files(
        &self,
        state: &dyn Session,
        mut live: BTreeMap<String, LiveFile>,
        filters: &[Expr],
    ) -> BTreeMap<String, LiveFile> {
        let Some(predicate) = datafusion::logical_expr::utils::conjunction(
            datafusion::logical_expr::expr_rewriter::unnormalize_cols(filters.iter().cloned()),
        ) else {
            return live;
        };
        let schema = self.table.table_schema();
        let Ok(df_schema) = datafusion::common::DFSchema::try_from(schema.as_ref().clone()) else {
            return live;
        };
        let Ok(predicate) = state.create_physical_expr(predicate, &df_schema) else {
            return live;
        };
        let pruned = files_failing_statistics(&live, &schema, &predicate);
        tracing::debug!(
            target: "cayenne::native_fts",
            files = live.len(),
            with_statistics = live.values().filter(|file| file.statistics.is_some()).count(),
            pruned = pruned.len(),
            "Pruned native text search files by their statistics"
        );
        for name in pruned {
            live.remove(&name);
        }
        live
    }

    async fn batches(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Vec<RecordBatch>> {
        let table = &self.table;
        let catalog = table
            .catalog()
            .as_any()
            .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
            .ok_or_else(|| invalid("Native text search needs the object-native catalog"))?;
        let store_config = table.require_object_store().map_err(external)?;
        let store = &store_config.store;
        let data = DataFiles {
            table: Arc::clone(table),
            runtime_env: Arc::clone(state.runtime_env()),
            store: Arc::clone(store),
            url: ListingTableUrl::parse(store_config.url.as_str())?.object_store(),
        };
        // The view pins the files it captured until it is dropped, after the
        // hits are read back.
        let (reuse, confirm_head) = table.prepare_scan(state, &[]).await?;
        let view = table.scan_view_confirming_head(reuse, confirm_head).await?;
        let (live, runs) = self.live_files(state, &view, catalog, store).await?;
        let live = match self.query {
            LocalTextQuery::Match => self.prune_files(state, live, filters),
            // Every live file feeds the BM25 statistics.
            LocalTextQuery::Search { .. } => live,
        };
        let root = table
            .data_files_prefix(&view.raw.current_snapshot_id)
            .map_err(external)?
            .ok_or_else(|| invalid("Native text search needs object-native file storage"))?;

        let visibility = live
            .iter()
            .map(|(name, file)| {
                (
                    name.clone(),
                    FileVisibility {
                        row_count: file.row_count,
                        deleted_rows: &file.deleted,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let runs: Vec<_> = runs
            .into_iter()
            .filter(|run| run.index_key == self.index_key)
            .map(|run| RunObject {
                path: object_path(&root, &run.index_key, &run.run_name),
                size_bytes: run.size_bytes,
            })
            .collect();
        let run_headers = table.context.full_text_index().run_headers();
        let hits = match self.query {
            LocalTextQuery::Search { .. } => {
                let total_field_bytes = live_field_bytes(
                    store.as_ref(),
                    run_headers,
                    &runs,
                    &visibility,
                    &self.config.text_search,
                )
                .await?;
                let request = self.query.request(&self.text, &self.column);
                let found = search(
                    store.as_ref(),
                    run_headers,
                    &runs,
                    &Snapshot {
                        files: &visibility,
                        total_field_bytes,
                    },
                    &mut demo_analyzer(),
                    &request,
                    &self.config.text_search,
                )
                .await
                .map_err(external)?;
                Hits::scored(found.into_iter().map(|hit| (hit.file, hit.row, hit.score)))?
            }
            LocalTextQuery::Match => {
                // Matching needs no field lengths: they only feed BM25.
                let request = self.query.request(&self.text, &self.column);
                let matched = matches(
                    store.as_ref(),
                    run_headers,
                    &runs,
                    &Snapshot {
                        files: &visibility,
                        total_field_bytes: 0,
                    },
                    &mut demo_analyzer(),
                    &request,
                    &self.config.text_search,
                )
                .await
                .map_err(external)?;
                Hits::Matched(
                    matched
                        .into_iter()
                        .map(|file| FileHits {
                            file: file.file.into(),
                            rows: file.rows,
                        })
                        .collect(),
                )
            }
        };

        tracing::debug!(
            target: "cayenne::native_fts",
            dataset = table.table_name(),
            runs = runs.len(),
            hits = hits.len(),
            "Executed native Cayenne full-text search"
        );
        let hits = match hits {
            // Unordered and unscored: rows that fail a filter go before any other column is
            // read, and once `limit` rows pass, the rest are not read.
            Hits::Matched(files) => {
                let mut files = self
                    .filter_hits(state, &data, &live, files, filters, limit)
                    .await?;
                if let Some(limit) = limit {
                    truncate_file_hits(&mut files, limit);
                }
                Hits::Matched(files)
            }
            scored @ Hits::Scored { .. } => scored,
        };
        let batches = self.hydrate(&data, &live, &hits, projection).await?;
        drop(view);
        Ok(batches)
    }

    /// The hits whose rows pass `filters`, evaluated on only the columns the filters name,
    /// read for the hit rows. With a `limit`, stops reading files once at least `limit` hits
    /// pass. `filters` are the ones [`TableProvider::supports_filters_pushdown`] reported
    /// `Exact`, so a filter that cannot be evaluated here is an error.
    async fn filter_hits(
        &self,
        state: &dyn Session,
        data: &DataFiles,
        live: &BTreeMap<String, LiveFile>,
        hits: Vec<FileHits>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Vec<FileHits>> {
        let Some(predicate) = datafusion::logical_expr::utils::conjunction(
            datafusion::logical_expr::expr_rewriter::unnormalize_cols(filters.iter().cloned()),
        ) else {
            return Ok(hits);
        };
        if hits.is_empty() {
            return Ok(hits);
        }
        let table_schema = self.table.table_schema();
        let mut fields = Vec::new();
        for column in predicate.column_refs() {
            fields.push(Arc::new(
                table_schema.field_with_name(&column.name)?.clone(),
            ));
        }
        fields.sort_by(|a, b| a.name().cmp(b.name()));
        fields.dedup_by(|a, b| a.name() == b.name());
        let fields = Fields::from(fields);
        let filter_schema = Arc::new(Schema::new(fields.clone()));
        let df_schema = datafusion::common::DFSchema::try_from(filter_schema.as_ref().clone())?;
        let physical = state.create_physical_expr(predicate, &df_schema)?;

        // One read per file, of the filter columns only.
        let mut reads = Vec::with_capacity(hits.len());
        for file in hits {
            let object = live_object(live, &file.file)?;
            reads.push((file, object));
        }
        let mut files = futures::stream::iter(reads)
            .map(|(hits, object)| {
                let data = data.clone();
                let fields = fields.clone();
                let schema = Arc::clone(&filter_schema);
                let physical = Arc::clone(&physical);
                spawned(async move {
                    let batch = read_hit_rows(&data, &object, &fields, &schema, &hits.rows).await?;
                    let mask = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
                    let mask = mask
                        .as_boolean_opt()
                        .ok_or_else(|| invalid("Native text filter is not a boolean"))?;
                    let rows = hits
                        .rows
                        .iter()
                        .zip(mask.iter())
                        .filter(|(_, keep)| keep.unwrap_or(false))
                        .map(|(row, _)| row)
                        .collect::<RoaringBitmap>();
                    Ok::<_, DataFusionError>(FileHits {
                        file: hits.file,
                        rows,
                    })
                })
            })
            .buffered(self.config.hydrate_concurrency.get());
        let mut kept = Vec::new();
        let mut passed = 0_u64;
        while let Some(file) = files.try_next().await? {
            if file.rows.is_empty() {
                continue;
            }
            passed += file.rows.len();
            kept.push(file);
            if limit.is_some_and(|limit| passed >= limit as u64) {
                break;
            }
        }
        Ok(kept)
    }

    /// The output rows for `hits`, in output order, with `projection` of [`Self::schema`].
    /// Reads only the projected table columns, and only the hit rows, of each file with a
    /// hit; reads no data file when no table column is projected.
    async fn hydrate(
        &self,
        data: &DataFiles,
        live: &BTreeMap<String, LiveFile>,
        hits: &Hits,
        projection: Option<&Vec<usize>>,
    ) -> Result<Vec<RecordBatch>> {
        let table_fields = self.table.table_schema().fields().clone();
        let projection: Vec<usize> = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let output_schema = Arc::new(self.schema.project(&projection)?);
        let table_columns: Vec<usize> = projection
            .iter()
            .copied()
            .filter(|&index| index < table_fields.len())
            .collect();
        // Builds one output batch from hydrated table columns (in `table_columns` order) and
        // the scores of the output rows `range`.
        let assemble =
            |columns: Vec<ArrayRef>, range: std::ops::Range<usize>| -> Result<RecordBatch> {
                let mut columns = columns.into_iter();
                let mut out = Vec::with_capacity(projection.len());
                for &index in &projection {
                    if index < table_fields.len() {
                        out.push(
                            columns
                                .next()
                                .ok_or_else(|| invalid("Native text hydration lost a column"))?,
                        );
                    } else {
                        out.push(hits.scores(range.clone())?);
                    }
                }
                Ok(RecordBatch::try_new_with_options(
                    Arc::clone(&output_schema),
                    out,
                    &RecordBatchOptions::new().with_row_count(Some(range.len())),
                )?)
            };

        let output_batch_rows = self.config.output_batch_rows.get();
        if table_columns.is_empty() {
            // Only a row count (and scores): no data file is read.
            return row_ranges(hits.len(), output_batch_rows)
                .map(|range| assemble(Vec::new(), range))
                .collect();
        }

        let fields: Fields = table_columns
            .iter()
            .map(|&index| Arc::clone(&table_fields[index]))
            .collect();
        let schema = Arc::new(Schema::new(fields.clone()));
        // Owned inputs: a stream of futures that borrow trips the async_trait lifetimes.
        let files = hits.files();
        let mut reads = Vec::with_capacity(files.len());
        for (file, rows) in &files {
            reads.push((live_object(live, file)?, rows.clone()));
        }
        let sources: Vec<RecordBatch> = futures::stream::iter(reads)
            .map(|(object, rows)| {
                let data = data.clone();
                let fields = fields.clone();
                let schema = Arc::clone(&schema);
                spawned(async move { read_hit_rows(&data, &object, &fields, &schema, &rows).await })
            })
            .buffered(self.config.hydrate_concurrency.get())
            .try_collect()
            .await?;
        arrange(hits, &files, &sources, output_batch_rows)?
            .into_iter()
            .map(|(batch, range)| assemble(batch.columns().to_vec(), range))
            .collect()
    }
}

/// The rows a native text query returns, before they are read back.
enum Hits {
    /// `text_match`: unordered, so one row set per file.
    Matched(Vec<FileHits>),
    /// `text_search`: in score order across files.
    Scored {
        /// Each file with a hit, once.
        files: Vec<Arc<str>>,
        /// In score order.
        hits: Vec<ScoredHit>,
    },
}

/// The hit rows of one data file.
#[derive(Clone)]
struct FileHits {
    file: Arc<str>,
    rows: RoaringBitmap,
}

struct ScoredHit {
    /// Index into the `files` of [`Hits::Scored`].
    file: u32,
    row: u64,
    score: f32,
}

impl Hits {
    /// Hits from `(file, row, score)` in score order.
    fn scored(found: impl IntoIterator<Item = (String, u64, f32)>) -> Result<Self> {
        let mut files: Vec<Arc<str>> = Vec::new();
        let mut index: HashMap<String, u32> = HashMap::new();
        let mut hits = Vec::new();
        for (name, row, score) in found {
            let file = if let Some(&file) = index.get(&name) {
                file
            } else {
                let file = u32::try_from(files.len())
                    .map_err(|_| invalid("Native text search hit too many files"))?;
                files.push(name.as_str().into());
                index.insert(name, file);
                file
            };
            hits.push(ScoredHit { file, row, score });
        }
        Ok(Self::Scored { files, hits })
    }

    /// Output rows.
    fn len(&self) -> usize {
        match self {
            Self::Matched(files) => files
                .iter()
                .map(|file| usize::try_from(file.rows.len()).unwrap_or(usize::MAX))
                .fold(0, usize::saturating_add),
            Self::Scored { hits, .. } => hits.len(),
        }
    }

    /// Each file to read, with its hit rows. For `Scored`, in `files` order.
    fn files(&self) -> Vec<(Arc<str>, RoaringBitmap)> {
        match self {
            Self::Matched(files) => files
                .iter()
                .map(|file| (Arc::clone(&file.file), file.rows.clone()))
                .collect(),
            Self::Scored { files, hits } => {
                let mut rows = vec![RoaringBitmap::new(); files.len()];
                for hit in hits {
                    // The run format limits a file to `u32` row numbers.
                    if let (Some(rows), Ok(row)) = (
                        file_index(hit.file)
                            .ok()
                            .and_then(|file| rows.get_mut(file)),
                        u32::try_from(hit.row),
                    ) {
                        rows.insert(row);
                    }
                }
                files.iter().map(Arc::clone).zip(rows).collect()
            }
        }
    }

    /// The `_score` column of output rows `range`.
    fn scores(&self, range: std::ops::Range<usize>) -> Result<ArrayRef> {
        match self {
            Self::Scored { hits, .. } => Ok(Arc::new(
                hits[range]
                    .iter()
                    .map(|hit| f64::from(hit.score))
                    .collect::<Float64Array>(),
            )),
            Self::Matched(_) => Err(invalid("text_match has no score column")),
        }
    }
}

/// Keep the first `limit` rows of `files`, in file order and row order within a file.
fn truncate_file_hits(files: &mut Vec<FileHits>, limit: usize) {
    let mut remaining = u64::try_from(limit).unwrap_or(u64::MAX);
    files.retain_mut(|file| {
        if remaining == 0 {
            return false;
        }
        if file.rows.len() > remaining {
            // `select(n)` is the row of rank `n`: the first row past the limit.
            if let Some(first_cut) = u32::try_from(remaining)
                .ok()
                .and_then(|rank| file.rows.select(rank))
            {
                file.rows.remove_range(first_cut..);
            }
        }
        remaining -= file.rows.len();
        true
    });
}

/// `0..len` in ranges of at most `size` rows.
fn row_ranges(len: usize, size: usize) -> impl Iterator<Item = std::ops::Range<usize>> {
    (0..len)
        .step_by(size)
        .map(move |start| start..(start + size).min(len))
}

/// The table columns of the output rows, as batches with the output rows each covers.
/// `files` is [`Hits::files`], and `sources` holds the rows read for each of its entries.
fn arrange(
    hits: &Hits,
    files: &[(Arc<str>, RoaringBitmap)],
    sources: &[RecordBatch],
    output_batch_rows: usize,
) -> Result<Vec<(RecordBatch, std::ops::Range<usize>)>> {
    if files.len() != sources.len() {
        return Err(invalid("Native text hydration lost a file"));
    }
    match hits {
        // Each file's rows are already output rows, in the files' order.
        Hits::Matched(_) => {
            let mut start = 0;
            files
                .iter()
                .zip(sources)
                .map(|((_, rows), batch)| {
                    if batch.num_rows() as u64 != rows.len() {
                        return Err(invalid("Native text hydration lost a row"));
                    }
                    let range = start..start + batch.num_rows();
                    start = range.end;
                    Ok((batch.clone(), range))
                })
                .collect()
        }
        // Interleave the files' rows back into score order.
        Hits::Scored { hits: scored, .. } => {
            let sources_ref: Vec<&RecordBatch> = sources.iter().collect();
            let mut order = Vec::with_capacity(scored.len());
            for hit in scored {
                let file = file_index(hit.file)?;
                let row = u32::try_from(hit.row)
                    .map_err(|_| invalid("Native text hit row is out of range"))?;
                let (_, file_rows) = files
                    .get(file)
                    .ok_or_else(|| invalid("Native text hydration lost a file"))?;
                // A file's rows are read in row order, so a row's position is its rank - 1.
                let position = file_rows
                    .rank(row)
                    .checked_sub(1)
                    .filter(|_| file_rows.contains(row))
                    .and_then(|position| usize::try_from(position).ok())
                    .ok_or_else(|| invalid("Native text hydration lost a row"))?;
                order.push((file, position));
            }
            row_ranges(scored.len(), output_batch_rows)
                .map(|range| {
                    let batch = arrow::compute::interleave_record_batch(
                        &sources_ref,
                        &order[range.clone()],
                    )?;
                    Ok((batch, range))
                })
                .collect()
        }
    }
}

/// A [`ScoredHit::file`] as an index into the `files` of [`Hits::Scored`].
fn file_index(file: u32) -> Result<usize> {
    usize::try_from(file).map_err(|_| invalid("Native text hit file is out of range"))
}

/// Aborts a spawned task when dropped.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Run `task` on its own tokio task, so that the file reads of a window decode in parallel.
/// Dropping the returned future aborts the task: a scan that has its rows stops the rest.
async fn spawned<T: Send + 'static>(
    task: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let handle = tokio::spawn(task);
    let _abort = AbortOnDrop(handle.abort_handle());
    match handle.await {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(external(error)),
    }
}

/// The object of a file the scan reads.
fn live_object(live: &BTreeMap<String, LiveFile>, file: &str) -> Result<ObjectMeta> {
    Ok(live
        .get(file)
        .ok_or_else(|| invalid("Native text hit names a file the scan does not read"))?
        .object
        .clone())
}

/// How the native search opens the table's data files: as its scans do, at the recorded
/// size, through the same footer and segment caches.
#[derive(Clone)]
struct DataFiles {
    table: Arc<CayenneTableProvider>,
    runtime_env: Arc<RuntimeEnv>,
    store: Arc<dyn ObjectStore>,
    /// The URL the table's scans read `store` under; it keys the shared caches.
    url: ObjectStoreUrl,
}

/// The hit `rows` of `fields` of the Vortex file `object`, as one batch of `schema`.
async fn read_hit_rows(
    data: &DataFiles,
    object: &ObjectMeta,
    fields: &Fields,
    schema: &SchemaRef,
    rows: &RoaringBitmap,
) -> Result<RecordBatch> {
    let batches = read_file_rows(data, object, fields, rows).await?;
    let batch = arrow::compute::concat_batches(schema, &batches)?;
    if batch.num_rows() as u64 != rows.len() {
        return Err(invalid("Native text hit points outside its Vortex file"));
    }
    Ok(batch)
}

/// How key tombstones apply to one snapshot's rows: whether a later insert
/// of the key keeps the row, and the sequence a delete must be newer than.
type KeyRule = (InsertRecordHandling, Option<i64>);

/// The name of `location` under the table's data directory `root`: the name
/// the manifest and the index runs give the file.
fn relative_name(root: &Path, location: &Path) -> Result<String> {
    let parts = location
        .prefix_match(root)
        .ok_or_else(|| invalid("Native text search found a data file outside the table"))?;
    Ok(parts
        .map(|part| part.as_ref().to_owned())
        .collect::<Vec<_>>()
        .join("/"))
}

/// The physical rows of the file at `location` that the key tombstones in
/// `deletions` hide under `rule`. Reads only the key columns, and only when
/// the table has tombstones.
async fn key_deleted_rows(
    table: &CayenneTableProvider,
    store: &Arc<dyn ObjectStore>,
    location: &Path,
    deletions: &PkDeletionSnapshot,
    (handling, min_sequence): KeyRule,
) -> Result<Vec<u64>> {
    let has_tombstones = match deletions {
        PkDeletionSnapshot::PositionBased => false,
        PkDeletionSnapshot::Int64Pk { tombstones } => !tombstones.is_empty(),
        PkDeletionSnapshot::RowConverterBased { tombstones } => !tombstones.is_empty(),
    };
    if !has_tombstones {
        return Ok(Vec::new());
    }
    let schema = table.table_schema();
    let key_fields =
        table
            .pk_column_indices
            .iter()
            .map(|&index| {
                schema.fields().get(index).cloned().ok_or_else(|| {
                    invalid("Native text search found a key column outside the schema")
                })
            })
            .collect::<Result<Vec<_>>>()?;
    let batches = read_file(table, store, location, &Fields::from(key_fields)).await?;
    let mut deleted = Vec::new();
    let mut row = 0_u64;
    for batch in &batches {
        match deletions {
            PkDeletionSnapshot::PositionBased => {}
            PkDeletionSnapshot::Int64Pk { tombstones } => {
                let keys = batch
                    .column(0)
                    .as_primitive_opt::<Int64Type>()
                    .ok_or_else(|| invalid("Native text search expected an Int64 key column"))?;
                for key in keys {
                    if key.is_some_and(|key| {
                        !is_pk_visible_i64(key, tombstones, handling, min_sequence)
                    }) {
                        deleted.push(row);
                    }
                    row += 1;
                }
            }
            PkDeletionSnapshot::RowConverterBased { tombstones } => {
                let converter = match table.pk_row_converter.as_ref() {
                    Some(converter) => Arc::clone(converter),
                    None => Arc::new(
                        table
                            .build_pk_converter(&table.pk_column_indices)
                            .map_err(external)?,
                    ),
                };
                let keys = converter.convert_columns(batch.columns())?;
                for key in &keys {
                    if !is_pk_visible_row_key(key.as_ref(), tombstones, handling, min_sequence) {
                        deleted.push(row);
                    }
                    row += 1;
                }
            }
        }
    }
    Ok(deleted)
}

#[async_trait]
impl TableProvider for NativeTextQuery {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// `text_match` applies a filter exactly when it reads only table columns and can be
    /// evaluated row by row (no subquery, no volatile function): `filter_hits` evaluates it
    /// on the hit rows. With every filter exact, DataFusion pushes a `LIMIT` into the scan.
    /// `text_search` applies none: its hits are ranked first.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let schema = self.table.table_schema();
        Ok(filters
            .iter()
            .map(|filter| match self.query {
                LocalTextQuery::Match if row_filter(filter, &schema) => {
                    TableProviderFilterPushDown::Exact
                }
                _ => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let projected = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => self.schema(),
        };
        let batches = self.batches(state, projection, filters, limit).await?;
        Ok(MemorySourceConfig::try_new_exec(
            &partition(batches, self.query, state.config().target_partitions()),
            projected,
            None,
        )?)
    }
}

/// Whether `filter` reads only columns of `schema` and can be evaluated on each row alone.
fn row_filter(filter: &Expr, schema: &Schema) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    if filter.is_volatile() {
        return false;
    }
    let mut row_only = true;
    // The closure never fails.
    let _ = filter.apply(|expr| {
        row_only &= match expr {
            Expr::Column(column) => schema.field_with_name(&column.name).is_ok(),
            Expr::ScalarSubquery(_)
            | Expr::InSubquery(_)
            | Expr::Exists(_)
            | Expr::OuterReferenceColumn(..)
            | Expr::Placeholder(_)
            | Expr::AggregateFunction(_)
            | Expr::WindowFunction(_) => false,
            _ => true,
        };
        Ok(if row_only {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    row_only
}

/// The names of the files in `live` whose statistics prove that no row passes `predicate`.
/// A file without statistics can match.
fn files_failing_statistics(
    live: &BTreeMap<String, LiveFile>,
    schema: &SchemaRef,
    predicate: &Arc<dyn PhysicalExpr>,
) -> Vec<String> {
    let with_statistics: Vec<(&String, &Arc<Statistics>)> = live
        .iter()
        .filter_map(|(name, file)| file.statistics.as_ref().map(|stats| (name, stats)))
        .collect();
    let stats: Vec<&Arc<Statistics>> = with_statistics.iter().map(|(_, stats)| *stats).collect();
    let may_match = crate::provider::file_pruning::statistics_may_match(&stats, schema, predicate);
    with_statistics
        .into_iter()
        .zip(may_match)
        .filter(|(_, may_match)| !may_match)
        .map(|((name, _), _)| name.clone())
        .collect()
}

/// Split a query's output batches over partitions. `text_match` rows are unordered, so they
/// go round-robin over up to `target_partitions` partitions and the plan above the scan (for
/// example a GROUP BY) runs in parallel. `text_search` keeps its score order in one partition.
fn partition(
    batches: Vec<RecordBatch>,
    query: LocalTextQuery,
    target_partitions: usize,
) -> Vec<Vec<RecordBatch>> {
    let partitions = match query {
        LocalTextQuery::Match => target_partitions.clamp(1, batches.len().max(1)),
        LocalTextQuery::Search { .. } => 1,
    };
    let mut split = vec![Vec::new(); partitions];
    for (index, batch) in batches.into_iter().enumerate() {
        split[index % partitions].push(batch);
    }
    split
}

/// The UTF-8 bytes of the indexed column over the live rows of `files`, from
/// the row lengths the runs record. Fails when a live file has no run.
async fn live_field_bytes(
    store: &dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &[RunObject],
    files: &BTreeMap<String, FileVisibility<'_>>,
    config: &TextSearchConfig,
) -> Result<u64> {
    let mut counted = std::collections::HashSet::new();
    let mut sum = 0_u64;
    for run in runs {
        // Only the files section is needed: the read stops at the end of the dictionary index.
        let header = headers.read(store, run, config).await.map_err(external)?;
        for file in header.files() {
            let Some(live) = files.get(&*file.name) else {
                continue;
            };
            if !counted.insert(file.name.to_string()) {
                continue;
            }
            if file.row_count != live.row_count {
                return Err(invalid(
                    "Native text run row count disagrees with the manifest",
                ));
            }
            let lengths = store
                .get_range(&run.path, file.row_lengths_bytes.clone())
                .await
                .map_err(external)?;
            for (row, word) in (0_u64..).zip(lengths.as_chunks::<8>().0) {
                if live.deleted_rows.binary_search(&row).is_ok() {
                    continue;
                }
                sum = sum
                    .checked_add(u64::from_le_bytes(*word))
                    .ok_or_else(|| invalid("Native text length overflow"))?;
            }
        }
    }
    if counted.len() != files.len() {
        return Err(invalid(
            "Live Vortex files are missing native text coverage. Run a full refresh.",
        ));
    }
    Ok(sum)
}

/// The rows `rows` of `fields` of the Vortex file `object`, in row order. Vortex reads only
/// the segments that hold those rows.
async fn read_file_rows(
    data: &DataFiles,
    object: &ObjectMeta,
    fields: &Fields,
    rows: &RoaringBitmap,
) -> Result<Vec<RecordBatch>> {
    let format = data.table.context.file_format();
    let session = format.session().clone();
    let file = format
        .open_file(&data.runtime_env, &data.store, &data.url, object)
        .await?;
    let projection = vortex::expr::pack(
        fields.iter().map(|field| {
            (
                field.name().clone(),
                vortex::expr::get_item(field.name().as_str(), vortex::expr::root()),
            )
        }),
        vortex::dtype::Nullability::NonNullable,
    );
    let rows = vortex::scan::strict_sorted_buffer::StrictSortedBuffer::try_new(
        vortex::buffer::Buffer::from_iter(rows.iter().map(u64::from)),
    )
    .map_err(external)?;
    let stream = file
        .scan()
        .map_err(external)?
        .with_projection(projection.bind(file.dtype()).map_err(external)?)
        .with_row_indices(rows)
        .into_array_stream()
        .map_err(external)?;
    futures::pin_mut!(stream);
    let target = Field::new("", DataType::Struct(fields.clone()), false);
    let mut batches = Vec::new();
    while let Some(chunk) = stream.try_next().await.map_err(external)? {
        let mut execution = session.create_execution_ctx();
        let arrow_session = execution.session().clone();
        let array = arrow_session
            .arrow()
            .execute_arrow(chunk, Some(&target), &mut execution)
            .map_err(external)?;
        batches.push(RecordBatch::from(array.as_struct().clone()));
    }
    Ok(batches)
}

/// The `fields` (table columns, by name) of every row of the Vortex file at
/// `path`. Files may carry trailing columns the table schema does not name,
/// such as each row's arrival, which this does not read.
async fn read_file(
    table: &CayenneTableProvider,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    fields: &Fields,
) -> Result<Vec<RecordBatch>> {
    let session = table.context.file_format().session().clone();
    let file = session
        .open_options()
        .open_object_store(store, path.clone())
        .await
        .map_err(external)?;
    let projection = vortex::expr::pack(
        fields.iter().map(|field| {
            (
                field.name().clone(),
                vortex::expr::get_item(field.name().as_str(), vortex::expr::root()),
            )
        }),
        vortex::dtype::Nullability::NonNullable,
    );
    let stream = file
        .scan()
        .map_err(external)?
        .with_projection(projection.bind(file.dtype()).map_err(external)?)
        .into_array_stream()
        .map_err(external)?;
    futures::pin_mut!(stream);
    let target = Field::new("", DataType::Struct(fields.clone()), false);
    let mut batches = Vec::new();
    while let Some(chunk) = stream.try_next().await.map_err(external)? {
        let mut execution = session.create_execution_ctx();
        let arrow_session = execution.session().clone();
        let array = arrow_session
            .arrow()
            .execute_arrow(chunk, Some(&target), &mut execution)
            .map_err(external)?;
        batches.push(RecordBatch::from(array.as_struct().clone()));
    }
    Ok(batches)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, RecordBatch};

    use super::{LiveFile, LocalTextQuery, files_failing_statistics, partition};

    fn batches(count: i64) -> Vec<RecordBatch> {
        (0..count)
            .map(|value| {
                RecordBatch::try_from_iter([(
                    "a",
                    Arc::new(Int64Array::from(vec![value])) as ArrayRef,
                )])
                .expect("batch")
            })
            .collect()
    }

    fn sizes(split: &[Vec<RecordBatch>]) -> Vec<usize> {
        split.iter().map(Vec::len).collect()
    }

    #[test]
    fn text_match_output_spreads_over_partitions_and_text_search_keeps_one() {
        assert_eq!(
            sizes(&partition(batches(5), LocalTextQuery::Match, 2)),
            [3, 2]
        );
        // No more partitions than batches, and at least one.
        assert_eq!(
            sizes(&partition(batches(2), LocalTextQuery::Match, 8)),
            [1, 1]
        );
        assert_eq!(sizes(&partition(Vec::new(), LocalTextQuery::Match, 8)), [0]);
        let search = LocalTextQuery::Search {
            limit: None,
            include_score: false,
        };
        assert_eq!(sizes(&partition(batches(5), search, 8)), [5]);
    }

    #[test]
    fn statistics_skip_only_files_that_cannot_match() {
        use std::collections::BTreeMap;

        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::stats::Precision;
        use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
        use object_store::path::Path;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ids = |min: i64, max: i64| {
            let mut column = ColumnStatistics::new_unknown();
            column.min_value = Precision::Exact(ScalarValue::Int64(Some(min)));
            column.max_value = Precision::Exact(ScalarValue::Int64(Some(max)));
            Some(Arc::new(Statistics {
                num_rows: Precision::Exact(3),
                total_byte_size: Precision::Absent,
                column_statistics: vec![column],
            }))
        };
        let file = |statistics| LiveFile {
            object: ObjectMeta {
                location: Path::from("f"),
                last_modified: chrono::DateTime::<chrono::Utc>::MIN_UTC,
                size: 0,
                e_tag: None,
                version: None,
            },
            row_count: 3,
            deleted: Vec::new(),
            statistics,
        };
        let live = BTreeMap::from([
            ("excluded".to_owned(), file(ids(1, 3))),
            ("overlaps".to_owned(), file(ids(3, 6))),
            ("unknown".to_owned(), file(None)),
        ]);
        // id > 3
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int64(Some(3)))),
        ));
        assert_eq!(
            files_failing_statistics(&live, &schema, &predicate),
            ["excluded"]
        );
    }

    fn ids(values: &[i64]) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
        )])
        .expect("batch")
    }

    fn arranged(
        hits: &super::Hits,
        sources: &[RecordBatch],
        output_batch_rows: usize,
    ) -> Vec<(Vec<i64>, std::ops::Range<usize>)> {
        use arrow::array::AsArray;
        super::arrange(hits, &hits.files(), sources, output_batch_rows)
            .expect("arrange")
            .into_iter()
            .map(|(batch, range)| {
                (
                    batch
                        .column(0)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec(),
                    range,
                )
            })
            .collect()
    }

    #[test]
    fn text_match_hydration_follows_the_order_of_its_file_hits() {
        use super::{FileHits, Hits};
        // Files in reverse name order: the output follows the hits, not the names.
        let hits = Hits::Matched(vec![
            FileHits {
                file: "b".into(),
                rows: [1_u32, 4].into_iter().collect(),
            },
            FileHits {
                file: "a".into(),
                rows: [0_u32].into_iter().collect(),
            },
        ]);
        assert_eq!(hits.len(), 3);
        // The rows read from each file, in its row order: id = 10 * file + row.
        let sources = [ids(&[21, 24]), ids(&[10])];
        assert_eq!(
            arranged(&hits, &sources, 8192),
            [(vec![21, 24], 0..2), (vec![10], 2..3)]
        );
        // A file whose read lost a row is an error.
        assert!(super::arrange(&hits, &hits.files(), &[ids(&[21]), ids(&[10])], 8192).is_err());
    }

    #[test]
    fn text_search_hydration_keeps_score_order_across_files() {
        use super::Hits;
        let hits = Hits::scored([
            ("b".to_owned(), 5, 0.9),
            ("a".to_owned(), 2, 0.8),
            ("b".to_owned(), 1, 0.7),
            ("a".to_owned(), 7, 0.6),
        ])
        .expect("hits");
        // Files in first-hit order: b, then a; each read in row order.
        assert_eq!(
            hits.files()
                .iter()
                .map(|(file, rows)| (&**file, rows.iter().collect::<Vec<_>>()))
                .collect::<Vec<_>>(),
            [("b", vec![1, 5]), ("a", vec![2, 7])]
        );
        let sources = [ids(&[21, 25]), ids(&[12, 17])];
        assert_eq!(
            arranged(&hits, &sources, 3),
            [(vec![25, 12, 21], 0..3), (vec![17], 3..4)]
        );
        use arrow::array::Array as _;
        let scores = hits.scores(1..3).expect("scores");
        assert_eq!(
            scores
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .expect("f64")
                .values()
                .to_vec(),
            [f64::from(0.8_f32), f64::from(0.7_f32)]
        );
    }

    #[test]
    fn a_count_needs_only_the_number_of_hits() {
        use super::{FileHits, Hits, row_ranges, truncate_file_hits};
        let mut files = vec![
            FileHits {
                file: "b".into(),
                rows: (0_u32..10_000).collect(),
            },
            FileHits {
                file: "a".into(),
                rows: (0_u32..10_000).step_by(2).collect(),
            },
        ];
        assert_eq!(Hits::Matched(files.clone()).len(), 15_000);
        assert_eq!(
            row_ranges(15_000, 8192).collect::<Vec<_>>(),
            [0..8192, 8192..15_000]
        );
        // A LIMIT keeps the first rows in file order.
        truncate_file_hits(&mut files, 10_003);
        assert_eq!(
            files
                .iter()
                .map(|file| (&*file.file, file.rows.len(), file.rows.max()))
                .collect::<Vec<_>>(),
            [("b", 10_000, Some(9_999)), ("a", 3, Some(4))]
        );
        truncate_file_hits(&mut files, 5);
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].rows.len(), 5);
    }
}
