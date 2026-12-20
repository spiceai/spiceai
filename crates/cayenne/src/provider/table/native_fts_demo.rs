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
use cayenne_text_search::query::{
    FileMatches, FileVisibility, HeaderCache, RunObject, SearchRequest, Snapshot, matches, search,
};
use cayenne_text_search::{Header, RunHeader, object_path};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::file::OpenOptionsSessionExt;

use super::CayenneTableProvider;
use crate::full_text_index::{SIMPLE_ANALYZER, demo_analyzer};
use crate::provider::delete::{InsertRecordHandling, is_pk_visible_i64, is_pk_visible_row_key};
use crate::provider::on_conflict::PkDeletionSnapshot;

/// Bytes of full-text run headers kept in memory, for all tables.
const RUN_HEADER_CACHE_BYTES: u64 = 1 << 30;

/// Run headers of every table. Safe to share: a run's object name is the hash of its bytes,
/// under its table's storage root.
static RUN_HEADERS: std::sync::LazyLock<HeaderCache> =
    std::sync::LazyLock::new(|| HeaderCache::new(RUN_HEADER_CACHE_BYTES));

/// Data files read at the same time when matching rows are read back, each on its own task.
const HYDRATE_CONCURRENCY: usize = 16;
/// Rows per output batch when no data file is read.
const OUTPUT_BATCH_ROWS: usize = 8192;

#[derive(Debug)]
struct NativeTextQuery {
    table: Arc<CayenneTableProvider>,
    index_key: String,
    column: String,
    text: String,
    query: LocalTextQuery,
    schema: SchemaRef,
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
        let config = self
            .full_text_write
            .as_ref()
            .map(|config| config.column())
            .filter(|config| config.analyzer == SIMPLE_ANALYZER)
            .ok_or_else(|| {
                DataFusionError::Plan("This table has no native text index".to_owned())
            })?;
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
            index_key: config.index_key(),
            column: config.name.to_owned(),
            text: text.to_owned(),
            query,
            schema,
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
    /// The file's object in the table's store, with the size the manifest records.
    object: ObjectMeta,
    /// Its physical row count, from the manifest.
    row_count: u64,
    /// Its deleted physical row numbers, ascending.
    deleted: Vec<u64>,
    /// Its column statistics, when the scan view has them.
    statistics: Option<Arc<datafusion::common::Statistics>>,
}

/// How the native search opens the table's data files: as its scans do, by recorded size,
/// through the same footer and segment caches (see `VortexFormat::open_file`).
#[derive(Clone)]
struct DataFiles {
    table: Arc<CayenneTableProvider>,
    runtime_env: Arc<RuntimeEnv>,
    store: Arc<dyn ObjectStore>,
    /// The URL the table's scans read `store` under; it keys the shared caches.
    url: ObjectStoreUrl,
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
        let mut captured: Vec<(&super::CapturedSnapshotFiles, KeyRule)> =
            Vec::with_capacity(raw.protected_map.len() + 1);
        captured.push((&raw.warm_files, current_rule));
        for (snapshot_id, sequence) in raw.protected_map.iter() {
            let files = raw.protected_files.get(snapshot_id).ok_or_else(|| {
                invalid("Native text search found a protected snapshot without its files")
            })?;
            captured.push((files, (InsertRecordHandling::Ignore, Some(*sequence))));
        }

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
        for (files, rule) in captured {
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
                    .map(|vector| vector.to_bitmap().iter().map(u64::from).collect())
                    .unwrap_or_default();
                deleted.extend(
                    key_deleted_rows(table, store, &location, &view.merged_deletions, rule).await?,
                );
                deleted.sort_unstable();
                deleted.dedup();
                let file = LiveFile {
                    object: file.object_meta.clone(),
                    row_count,
                    deleted,
                    statistics: file.statistics.clone(),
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
        let config = table.require_object_store().map_err(external)?;
        let store = &config.store;
        let data = DataFiles {
            table: Arc::clone(table),
            runtime_env: Arc::clone(state.runtime_env()),
            store: Arc::clone(store),
            url: ObjectStoreUrl::parse(config.url.as_str())?,
        };
        // The view pins the files it captured until it is dropped, after the
        // hits are read back.
        let (reuse, confirm_head) = table.prepare_scan(state, &[]).await?;
        let view = table.scan_view_confirming_head(reuse, confirm_head).await?;
        let (live, runs) = self.live_files(&view, catalog, store).await?;
        let live = match self.query {
            LocalTextQuery::Match => self.prune_files(state, live, filters),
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
        let batches = match self.query {
            LocalTextQuery::Search { .. } => {
                let total_field_bytes = live_field_bytes(store.as_ref(), &runs, &visibility).await?;
                let mut request = self.query.request(&self.text, &self.column);
                request.with_header_cache(&RUN_HEADERS);
                // (file, physical row, score) per hit, in output order.
                let hits: Vec<Hit> = search(
                    store.as_ref(),
                    &runs,
                    &Snapshot {
                        files: &visibility,
                        total_field_bytes,
                    },
                    &mut demo_analyzer(),
                    &request,
                )
                .await
                .map_err(external)?
                .into_iter()
                .map(|hit| (Arc::from(hit.file), hit.row, Some(hit.score)))
                .collect();
                tracing::debug!(
                    target: "cayenne::native_fts",
                    dataset = table.table_name(),
                    runs = runs.len(),
                    hits = hits.len(),
                    "Executed native Cayenne full-text search"
                );
                self.hydrate(&data, &live, &hits, projection).await?
            }
            LocalTextQuery::Match => {
                // Matching needs no field lengths: they only feed BM25.
                let mut request = self.query.request(&self.text, &self.column);
                request.with_header_cache(&RUN_HEADERS);
                let files = matches(
                    store.as_ref(),
                    &runs,
                    &Snapshot {
                        files: &visibility,
                        total_field_bytes: 0,
                    },
                    &mut demo_analyzer(),
                    &request,
                )
                .await
                .map_err(external)?;
                tracing::debug!(
                    target: "cayenne::native_fts",
                    dataset = table.table_name(),
                    runs = runs.len(),
                    hits = files.iter().map(|file| file.rows.len()).sum::<usize>(),
                    "Executed native Cayenne full-text match"
                );
                // Unordered and unscored: rows that fail a filter can go before any other
                // column is read, and once `limit` rows pass, the rest need not be read. The
                // filters are applied again above this scan.
                let mut files = self
                    .filter_matches(state, &data, &live, files, filters, limit)
                    .await?;
                if let Some(limit) = limit {
                    truncate_matches(&mut files, limit);
                }
                self.hydrate_matches(&data, &live, files, projection).await?
            }
        };
        drop(view);
        Ok(batches)
    }

    /// `live` without the files whose statistics prove that no row passes `filters`. Such a
    /// file's rows cannot be in the result, since DataFusion applies the filters above this
    /// scan, so neither its postings nor its rows are read. Keeps files without statistics.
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
        let Ok(physical) = state.create_physical_expr(predicate, &df_schema) else {
            return live;
        };
        let with_statistics: Vec<(&String, &Arc<datafusion::common::Statistics>)> = live
            .iter()
            .filter_map(|(name, file)| file.statistics.as_ref().map(|stats| (name, stats)))
            .collect();
        let stats: Vec<&Arc<datafusion::common::Statistics>> =
            with_statistics.iter().map(|(_, stats)| *stats).collect();
        let may_match =
            crate::provider::file_pruning::statistics_may_match(&stats, &schema, &physical);
        let pruned: Vec<String> = with_statistics
            .iter()
            .zip(may_match)
            .filter(|(_, may_match)| !may_match)
            .map(|((name, _), _)| (*name).clone())
            .collect();
        tracing::debug!(
            target: "cayenne::native_fts",
            files = live.len(),
            with_statistics = stats.len(),
            pruned = pruned.len(),
            "Pruned native text search files by their statistics"
        );
        for name in pruned {
            live.remove(&name);
        }
        live
    }

    /// The matched rows that pass `filters`, evaluated on only the columns the filters name,
    /// read for the matched rows. With a `limit`, stops reading files once at least `limit`
    /// rows pass. `filters` are the ones [`Self::supports_filters_pushdown`] reported `Exact`,
    /// so a filter that cannot be evaluated here is an error.
    async fn filter_matches(
        &self,
        state: &dyn Session,
        data: &DataFiles,
        live: &BTreeMap<String, LiveFile>,
        files: Vec<FileMatches>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Vec<FileMatches>> {
        let Some(predicate) = datafusion::logical_expr::utils::conjunction(
            datafusion::logical_expr::expr_rewriter::unnormalize_cols(filters.iter().cloned()),
        ) else {
            return Ok(files);
        };
        if files.is_empty() {
            return Ok(files);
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

        // One read per file, of the filter columns only, each on its own task.
        let mut reads = Vec::with_capacity(files.len());
        for file in files {
            let object = live_object(live, &file.file)?;
            let data = data.clone();
            let fields = fields.clone();
            let schema = Arc::clone(&filter_schema);
            let physical = Arc::clone(&physical);
            // Lazy: the task is spawned when the stream below first polls it.
            reads.push(spawn_aborting(async move {
                let batches = read_file_rows(&data, &object, &fields, &file.rows).await?;
                let batch = arrow::compute::concat_batches(&schema, &batches)?;
                if batch.num_rows() != file.rows.len() {
                    return Err(invalid("Native text hit points outside its Vortex file"));
                }
                let mask = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
                let mask = mask
                    .as_boolean_opt()
                    .ok_or_else(|| invalid("Native text filter is not a boolean"))?;
                let rows = file
                    .rows
                    .iter()
                    .zip(mask.iter())
                    .filter(|(_, keep)| keep.unwrap_or(false))
                    .map(|(&row, _)| row)
                    .collect();
                Ok::<_, DataFusionError>(FileMatches {
                    file: file.file,
                    rows,
                })
            }));
        }
        let mut files = futures::stream::iter(reads).buffered(HYDRATE_CONCURRENCY);
        let mut kept = Vec::new();
        let mut total = 0_usize;
        while let Some(file) = files.try_next().await? {
            if file.rows.is_empty() {
                continue;
            }
            total += file.rows.len();
            kept.push(file);
            if limit.is_some_and(|limit| total >= limit) {
                break;
            }
        }
        Ok(kept)
    }

    /// The output rows for `files`, in file and row order, with `projection` of
    /// [`Self::schema`]. Reads only the projected columns, and only the matched rows, of each
    /// file; reads no data file when no column is projected.
    async fn hydrate_matches(
        &self,
        data: &DataFiles,
        live: &BTreeMap<String, LiveFile>,
        files: Vec<FileMatches>,
        projection: Option<&Vec<usize>>,
    ) -> Result<Vec<RecordBatch>> {
        let projection: Vec<usize> = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let output_schema = Arc::new(self.schema.project(&projection)?);
        if projection.is_empty() {
            // Only the row count is needed, as for `count(*)`.
            let total: usize = files.iter().map(|file| file.rows.len()).sum();
            return (0..total)
                .step_by(OUTPUT_BATCH_ROWS)
                .map(|start| {
                    Ok(RecordBatch::try_new_with_options(
                        Arc::clone(&output_schema),
                        Vec::new(),
                        &RecordBatchOptions::new()
                            .with_row_count(Some(OUTPUT_BATCH_ROWS.min(total - start))),
                    )?)
                })
                .collect();
        }
        // `text_match` has no score column: every projected column is a table column.
        let fields = output_schema.fields().clone();
        let mut reads = Vec::with_capacity(files.len());
        for file in files {
            let object = live_object(live, &file.file)?;
            let data = data.clone();
            let fields = fields.clone();
            let schema = Arc::clone(&output_schema);
            reads.push(spawn_aborting(async move {
                let batches = read_file_rows(&data, &object, &fields, &file.rows).await?;
                let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                if rows != file.rows.len() {
                    return Err(invalid("Native text hit points outside its Vortex file"));
                }
                batches
                    .into_iter()
                    .map(|batch| {
                        Ok(RecordBatch::try_new(
                            Arc::clone(&schema),
                            batch.columns().to_vec(),
                        )?)
                    })
                    .collect::<Result<Vec<_>>>()
            }));
        }
        let per_file: Vec<Vec<RecordBatch>> = futures::stream::iter(reads)
            .buffered(HYDRATE_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(per_file.into_iter().flatten().collect())
    }

    /// The output rows for `hits`, in `hits` order, with `projection` of [`Self::schema`].
    /// Reads only the projected table columns, and only the hit rows, of each file with a
    /// hit; reads no data file when no table column is projected.
    async fn hydrate(
        &self,
        data: &DataFiles,
        live: &BTreeMap<String, LiveFile>,
        hits: &[Hit],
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
        let scores = |range: std::ops::Range<usize>| -> ArrayRef {
            Arc::new(
                hits[range]
                    .iter()
                    .map(|(_, _, score)| score.map(f64::from))
                    .collect::<Float64Array>(),
            )
        };
        // Builds one output batch from hydrated table columns (in `table_columns` order) and
        // the score of `range`.
        let assemble =
            |columns: Vec<ArrayRef>, range: std::ops::Range<usize>| -> Result<RecordBatch> {
                let mut columns = columns.into_iter();
                let mut out = Vec::with_capacity(projection.len());
                let len = range.len();
                for &index in &projection {
                    if index < table_fields.len() {
                        out.push(
                            columns
                                .next()
                                .ok_or_else(|| invalid("Native text hydration lost a column"))?,
                        );
                    } else {
                        out.push(scores(range.clone()));
                    }
                }
                Ok(RecordBatch::try_new_with_options(
                    Arc::clone(&output_schema),
                    out,
                    &RecordBatchOptions::new().with_row_count(Some(len)),
                )?)
            };

        if table_columns.is_empty() {
            return (0..hits.len())
                .step_by(OUTPUT_BATCH_ROWS)
                .map(|start| {
                    assemble(
                        Vec::new(),
                        start..(start + OUTPUT_BATCH_ROWS).min(hits.len()),
                    )
                })
                .collect();
        }

        // Each file's hit rows, ascending and unique.
        let mut by_file: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
        for (file, row, _) in hits {
            by_file.entry(&**file).or_default().push(*row);
        }
        for rows in by_file.values_mut() {
            rows.sort_unstable();
            rows.dedup();
        }
        let fields: Fields = table_columns
            .iter()
            .map(|&index| Arc::clone(&table_fields[index]))
            .collect();
        // Owned inputs: a stream of futures that borrow trips the async_trait lifetimes.
        let mut reads = Vec::with_capacity(by_file.len());
        for (name, rows) in &by_file {
            let object = live
                .get(*name)
                .ok_or_else(|| invalid("Native text hit names a file the scan does not read"))?
                .object
                .clone();
            reads.push(((*name).to_owned(), object, rows.clone()));
        }
        let files: Vec<(String, RecordBatch)> = futures::stream::iter(reads)
            .map(|(name, object, rows)| {
                let data = data.clone();
                let fields = fields.clone();
                async move {
                    let batches = read_file_rows(&data, &object, &fields, &rows).await?;
                    let schema = Arc::new(Schema::new(fields));
                    let batch = arrow::compute::concat_batches(&schema, &batches)?;
                    if batch.num_rows() != rows.len() {
                        return Err(invalid("Native text hit points outside its Vortex file"));
                    }
                    Ok::<_, DataFusionError>((name, batch))
                }
            })
            .buffered(HYDRATE_CONCURRENCY)
            .try_collect()
            .await?;

        match self.query {
            LocalTextQuery::Match => Err(invalid(
                "Native text match rows are read by hydrate_matches",
            )),
            // Hits are in score order across files: interleave the files' rows.
            LocalTextQuery::Search { .. } => {
                let index_of: HashMap<&str, usize> = files
                    .iter()
                    .enumerate()
                    .map(|(i, (name, _))| (name.as_str(), i))
                    .collect();
                let sources: Vec<&RecordBatch> = files.iter().map(|(_, batch)| batch).collect();
                let mut order = Vec::with_capacity(hits.len());
                for (file, row, _) in hits {
                    let source = index_of[&**file];
                    let position = by_file[&**file]
                        .binary_search(row)
                        .map_err(|_| invalid("Native text hydration lost a row"))?;
                    order.push((source, position));
                }
                (0..hits.len())
                    .step_by(OUTPUT_BATCH_ROWS)
                    .map(|start| {
                        let range = start..(start + OUTPUT_BATCH_ROWS).min(hits.len());
                        let batch = arrow::compute::interleave_record_batch(
                            &sources,
                            &order[range.clone()],
                        )?;
                        assemble(batch.columns().to_vec(), range)
                    })
                    .collect()
            }
        }
    }
}

/// One hit: the table-relative data file (shared by the file's hits), the physical row, and the
/// BM25 score for `text_search`.
type Hit = (Arc<str>, u64, Option<f32>);

/// The object of the live file `name`.
fn live_object(live: &BTreeMap<String, LiveFile>, name: &str) -> Result<ObjectMeta> {
    Ok(live
        .get(name)
        .ok_or_else(|| invalid("Native text hit names a file the scan does not read"))?
        .object
        .clone())
}

/// Keep the first `limit` rows of `files`.
fn truncate_matches(files: &mut Vec<FileMatches>, limit: usize) {
    let mut room = limit;
    files.retain_mut(|file| {
        let keep = file.rows.len().min(room);
        file.rows.truncate(keep);
        room -= keep;
        keep > 0
    });
}

/// Run `task` on the runtime's worker threads, so files are read and decoded in parallel.
/// The task is aborted if its result is no longer wanted.
async fn spawn_aborting<T: Send + 'static>(
    task: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    /// Aborts the task when dropped, so a dropped query stops its reads.
    struct AbortOnDrop(tokio::task::AbortHandle);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let handle = tokio::spawn(task);
    let _abort = AbortOnDrop(handle.abort_handle());
    match handle.await {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(external(error)),
    }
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
    /// evaluated row by row (no subquery, no volatile function): [`Self::filter_hits`]
    /// evaluates it on the hit rows. `text_search` applies none: its hits are ranked first.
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
        // `text_match` rows are unordered: spread them over the session's partitions, so the
        // plan above the scan (for example a GROUP BY) runs in parallel. `text_search` keeps
        // its score order in one partition.
        let batches = self.batches(state, projection, filters, limit).await?;
        let partitions = match self.query {
            LocalTextQuery::Match => state
                .config()
                .target_partitions()
                .clamp(1, batches.len().max(1)),
            LocalTextQuery::Search { .. } => 1,
        };
        let mut split = vec![Vec::new(); partitions];
        for (index, batch) in batches.into_iter().enumerate() {
            split[index % partitions].push(batch);
        }
        Ok(MemorySourceConfig::try_new_exec(&split, projected, None)?)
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

/// The UTF-8 bytes of the indexed column over the live rows of `files`, from
/// the row lengths the runs record. Fails when a live file has no run.
async fn live_field_bytes(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    files: &BTreeMap<String, FileVisibility<'_>>,
) -> Result<u64> {
    let mut counted = std::collections::HashSet::new();
    let mut sum = 0_u64;
    for run in runs {
        // The files section is before the dictionary blocks: read up to the end of the
        // dictionary index, not the whole header.
        let mut bytes = store
            .get_range(&run.path, 0..run.size_bytes.min(1 << 20))
            .await
            .map_err(external)?;
        let end = match RunHeader::index_end(&bytes, run.size_bytes).map_err(external)? {
            Some(end) => end,
            None => Header::byte_len(&bytes, run.size_bytes).map_err(external)?,
        };
        if end > bytes.len() as u64 {
            let rest = store
                .get_range(&run.path, bytes.len() as u64..end)
                .await
                .map_err(external)?;
            bytes = [bytes, rest].concat().into();
        }
        let header = RunHeader::decode(&bytes, run.size_bytes).map_err(external)?;
        for file in header.files {
            let Some(live) = files.get(file.name) else {
                continue;
            };
            if !counted.insert(file.name.to_owned()) {
                continue;
            }
            if file.row_count != live.row_count {
                return Err(invalid(
                    "Native text run row count disagrees with the manifest",
                ));
            }
            let lengths = store
                .get_range(&run.path, file.row_lengths)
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

/// The rows `rows` (physical, ascending, unique) of `fields` of the Vortex file at `path`,
/// in row order. Vortex reads only the segments that hold those rows.
async fn read_file_rows(
    data: &DataFiles,
    object: &ObjectMeta,
    fields: &Fields,
    rows: &[u64],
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
        vortex::buffer::Buffer::from_iter(rows.iter().copied()),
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
