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
    FileMatches, FileVisibility, MatchPlan, RunHeaderCache, RunObject, SearchRequest, Snapshot,
    plan_matches, search,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::config::ConfigOptions;
use datafusion::datasource::TableType;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;

use super::CayenneTableProvider;
use crate::full_text_index::{NativeTextSearchConfig, SIMPLE_ANALYZER, demo_analyzer};
use crate::metadata::RecordedFileStatistics;
use crate::provider::delete::{InsertRecordHandling, is_pk_visible_i64, is_pk_visible_row_key};
use crate::provider::file_pruning::{build_listing_pruning_predicate, should_prune_statistics};
use crate::provider::on_conflict::PkDeletionSnapshot;

/// Files whose statistics [`NativeTextQuery::file_statistics`] loads at once.
const FILE_STATISTICS_CONCURRENCY: usize = 16;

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

/// What a native text query reads, from one scan view.
struct Prepared {
    data: DataFiles,
    live: BTreeMap<String, LiveFile>,
    runs: Vec<RunObject>,
    /// Pins the files of `live` until it is dropped.
    view: Arc<super::ScanView>,
}

impl NativeTextQuery {
    /// The files a scan of the table reads now, by the name the index runs and
    /// the manifest give them, with the rows of each that a scan hides. Leaves
    /// out a file whose every row is past the retention period.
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

        let expiry = RowExpiry::of(table)?;
        let mut live = BTreeMap::new();
        for (files, rule, _) in captured {
            for file in files.files.iter() {
                let location = &file.object_meta.location;
                let name = relative_name(&root, location)?;
                let row_count = row_counts.get(&name).ok_or_else(|| {
                    invalid("Native text search found a data file its manifest does not name")
                })?;
                let row_count = u64::try_from(*row_count).map_err(external)?;
                let expired = match &expiry {
                    Some(expiry) => expiry.expired_rows(table, store, file, row_count).await?,
                    None => ExpiredRows::Some(Vec::new()),
                };
                let expired = match expired {
                    ExpiredRows::All => continue,
                    ExpiredRows::Some(rows) => rows,
                };
                let mut deleted: Vec<u64> = files
                    .positions
                    .get(&location.to_string())
                    .map_or_default(|vector| vector.to_bitmap().iter().map(u64::from).collect());
                deleted.extend(
                    key_deleted_rows(
                        table,
                        store,
                        &file.object_meta,
                        &view.merged_deletions,
                        rule,
                    )
                    .await?,
                );
                deleted.extend(expired);
                deleted.sort_unstable();
                deleted.dedup();
                let file = LiveFile {
                    object: file.object_meta.clone(),
                    row_count,
                    deleted,
                    statistics: file
                        .statistics
                        .clone()
                        .or_else(|| statistics.get(location).cloned()),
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

    /// Column statistics for the captured files that carry none, as an ordinary scan with
    /// `collect_statistics` gets them: from the table's cache, its persisted rows, or the
    /// file footers. Only for files captured with the table's current position deletes,
    /// the deletes the statistics are collected under. The statistics are from before any
    /// delete, so their bounds can only be wider than the live rows' and pruning stays
    /// safe. A file whose statistics fail to load is left out, which keeps it in every
    /// pruning check.
    async fn file_statistics(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        captured: &[(&super::CapturedSnapshotFiles, KeyRule, &str)],
    ) -> HashMap<Path, Arc<datafusion::common::Statistics>> {
        let table = &self.table;
        let current = table.pk_deletion_strategy.position_cache().load();
        let schema = table.table_schema();
        let pending = captured
            .iter()
            .filter(|(files, _, _)| Arc::ptr_eq(&files.positions, &current))
            .flat_map(|(files, _, snapshot_id)| {
                files
                    .files
                    .iter()
                    .filter(|file| file.statistics.is_none())
                    .map(move |file| (*snapshot_id, file))
            });
        // Futures boxed up front: a stream whose closure borrows `table` makes the scan's
        // future fail `Send` inside `async_trait`.
        let loads: Vec<futures::future::BoxFuture<'_, _>> = pending
            .into_iter()
            .map(|(snapshot_id, file)| {
                let schema = &schema;
                let current = &current;
                async move {
                    let statistics = table
                        .collect_scan_file_statistics(
                            state,
                            snapshot_id,
                            store,
                            file,
                            schema,
                            current,
                        )
                        .await;
                    match statistics {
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
            .buffer_unordered(FILE_STATISTICS_CONCURRENCY)
            .filter_map(std::future::ready)
            .collect()
            .await
    }

    /// The table's live data files and this query's index runs, from a scan view that pins
    /// the files until it is dropped.
    async fn prepare(&self, state: &dyn Session) -> Result<Prepared> {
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
        let (reuse, confirm_head) = table.prepare_scan(state, &[]).await?;
        let view = table
            .scan_view_for_query(state, reuse, confirm_head)
            .await?;
        let (live, runs) = self.live_files(state, &view, catalog, store).await?;
        let root = table
            .data_files_prefix(&view.raw.current_snapshot_id)
            .map_err(external)?
            .ok_or_else(|| invalid("Native text search needs object-native file storage"))?;
        let runs = runs
            .into_iter()
            .filter(|run| run.index_key == self.index_key)
            .map(|run| RunObject {
                path: object_path(&root, &run.index_key, &run.run_name),
                size_bytes: run.size_bytes,
            })
            .collect();
        Ok(Prepared {
            data,
            live,
            runs,
            view,
        })
    }

    /// `text_search`: the best hits, read back, in score order.
    async fn search_batches(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
    ) -> Result<Vec<RecordBatch>> {
        let table = &self.table;
        let Prepared {
            data,
            live,
            runs,
            view,
        } = self.prepare(state).await?;
        let store = &data.store;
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
        let batches = match self.query {
            LocalTextQuery::Search { .. } => {
                let run_headers = table.context.full_text_index().run_headers();
                let total_field_bytes =
                    live_field_bytes(store.as_ref(), run_headers, &runs, &visibility).await?;
                let request = self.query.request(&self.text, &self.column);
                // (file, physical row, score) per hit, in output order.
                let hits: Vec<Hit> = search(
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
                return Err(invalid("Native text match runs as NativeMatchExec"));
            }
        };
        drop(view);
        Ok(batches)
    }

    /// `text_match` as a lazy plan over the files that `filters` do not rule out by their
    /// statistics.
    async fn match_exec(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Prepared {
            data,
            live,
            runs,
            view,
        } = self.prepare(state).await?;
        let live = self.prune_files(state, live, filters);
        let table_schema = self.table.table_schema();
        let predicate = match datafusion::logical_expr::utils::conjunction(
            datafusion::logical_expr::expr_rewriter::unnormalize_cols(filters.iter().cloned()),
        ) {
            Some(expr) => {
                let df_schema =
                    datafusion::common::DFSchema::try_from(table_schema.as_ref().clone())?;
                Some(state.create_physical_expr(expr, &df_schema)?)
            }
            None => None,
        };
        let schema = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => self.schema(),
        };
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
        let request = self.query.request(&self.text, &self.column);
        let plan = plan_matches(
            data.store.as_ref(),
            self.table.context.full_text_index().run_headers(),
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
        drop(visibility);
        let files: Arc<[String]> = plan.files().map(str::to_owned).collect();
        let partitions = state
            .config()
            .target_partitions()
            .clamp(1, files.len().max(1));
        let inputs = MatchInputs {
            text: self.text.clone(),
            plan,
            data,
            table_schema,
            live,
            runs,
            _view: view,
            predicate,
            partitions,
            limit,
            config: self.config,
        };
        Ok(Arc::new(NativeMatchExec::new(
            Arc::new(inputs),
            schema,
            files,
            Vec::new(),
        )))
    }

    /// `live` without the files whose statistics prove that no row passes `filters`. Such a
    /// file's rows cannot be in the result, since `DataFusion` applies the filters above this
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
        let file_stats: Vec<&Arc<datafusion::common::Statistics>> =
            with_statistics.iter().map(|(_, stats)| *stats).collect();
        let may_match =
            crate::provider::file_pruning::statistics_may_match(&file_stats, &schema, &physical);
        let pruned: Vec<String> = with_statistics
            .iter()
            .zip(may_match)
            .filter(|(_, may_match)| !may_match)
            .map(|((name, _), _)| (*name).clone())
            .collect();
        tracing::debug!(
            target: "cayenne::native_fts",
            files = live.len(),
            with_statistics = file_stats.len(),
            pruned = pruned.len(),
            "Pruned native text search files by their statistics"
        );
        for name in pruned {
            live.remove(&name);
        }
        live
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
                .step_by(self.config.output_batch_rows.get())
                .map(|start| {
                    assemble(
                        Vec::new(),
                        start..(start + self.config.output_batch_rows.get()).min(hits.len()),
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
            .buffered(self.config.hydrate_concurrency.get())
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
                    .step_by(self.config.output_batch_rows.get())
                    .map(|start| {
                        let range =
                            start..(start + self.config.output_batch_rows.get()).min(hits.len());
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

/// The rows of a data file past the table's retention period.
enum ExpiredRows {
    All,
    /// These physical rows, ascending; possibly none.
    Some(Vec<u64>),
}

/// Which rows a scan starting now hides as past the table's retention period, whether or not
/// retention has deleted them.
struct RowExpiry {
    table_schema: Arc<super::LiveSchema>,
    /// The time column's index in `table_schema`.
    column: usize,
    /// The time column alone: what `keep` and `expired` read.
    schema: SchemaRef,
    /// True for the rows a scan returns.
    keep: Arc<dyn PhysicalExpr>,
    /// The negation of `keep`, which a file with no expired row is proven never to match.
    expired: Arc<dyn PhysicalExpr>,
}

impl RowExpiry {
    /// `None` when the table has no retention period.
    fn of(table: &CayenneTableProvider) -> Result<Option<Self>> {
        let Some(builder) = &table.time_retention_filter_builder else {
            return Ok(None);
        };
        let table_schema = table.table_schema.load_full();
        let column = table_schema.schema.index_of(builder.column_name())?;
        let schema = Arc::new(table_schema.schema.project(&[column])?);
        let keep = builder.keep_filter();
        let physical = |filter: Expr| -> Result<Arc<dyn PhysicalExpr>> {
            let filter = util::expr::simplify_expr(filter, &schema)?;
            build_listing_pruning_predicate(&schema, &[filter])?
                .ok_or_else(|| invalid("Native text search lost the retention filter"))
        };
        Ok(Some(Self {
            table_schema,
            column,
            keep: physical(keep.clone())?,
            expired: physical(!keep)?,
            schema,
        }))
    }

    /// Reads the time column of `file` only when the statistics its writer recorded do not
    /// show that all or none of its rows have expired.
    async fn expired_rows(
        &self,
        table: &CayenneTableProvider,
        store: &Arc<dyn ObjectStore>,
        file: &PartitionedFile,
        row_count: u64,
    ) -> Result<ExpiredRows> {
        if let Some(statistics) = self.recorded_statistics(file) {
            if should_prune_statistics(&statistics, &self.schema, &self.keep) {
                return Ok(ExpiredRows::All);
            }
            if should_prune_statistics(&statistics, &self.schema, &self.expired) {
                return Ok(ExpiredRows::Some(Vec::new()));
            }
        }
        let batches = read_file(table, store, &file.object_meta, self.schema.fields()).await?;
        let mut expired = Vec::new();
        let mut row = 0_u64;
        for batch in &batches {
            let keep = self.keep.evaluate(batch)?.into_array(batch.num_rows())?;
            let keep = keep
                .as_boolean_opt()
                .ok_or_else(|| invalid("Native text retention filter is not a boolean"))?;
            for keep in keep {
                if keep != Some(true) {
                    expired.push(row);
                }
                row += 1;
            }
        }
        if row != row_count {
            return Err(invalid(
                "Native text search read a data file whose row count disagrees with the manifest",
            ));
        }
        Ok(ExpiredRows::Some(expired))
    }

    /// The time column's statistics as `file`'s writer recorded them, when it laid them out as
    /// `table_schema`.
    fn recorded_statistics(&self, file: &PartitionedFile) -> Option<Statistics> {
        let recorded = file.extensions.get::<RecordedFileStatistics>()?;
        if self.table_schema.identity != Some(recorded.schema) {
            return None;
        }
        let statistics = crate::stats::restore_persisted_statistics(
            &recorded.blob,
            &self.table_schema.schema,
            recorded.rows,
        )?
        .statistics;
        Some(Statistics {
            num_rows: statistics.num_rows,
            total_byte_size: Precision::Absent,
            column_statistics: vec![statistics.column_statistics.get(self.column)?.clone()],
        })
    }
}

/// The physical rows of the file that the key tombstones in
/// `deletions` hide under `rule`. Reads only the key columns, and only when
/// the table has tombstones.
async fn key_deleted_rows(
    table: &CayenneTableProvider,
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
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
    let batches = read_file(table, store, meta, &Fields::from(key_fields)).await?;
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
        // `text_match` rows are unordered: they stream from the session's partitions, so the
        // plan above the scan (for example a GROUP BY) runs in parallel. `text_search` keeps
        // its score order in one partition.
        if matches!(self.query, LocalTextQuery::Match) {
            return self.match_exec(state, projection, filters, limit).await;
        }
        let batches = self.search_batches(state, projection).await?;
        Ok(MemorySourceConfig::try_new_exec(
            &[batches],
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

/// The UTF-8 bytes of the indexed column over the live rows of `files`, from
/// the row lengths the runs record. Fails when a live file has no run.
async fn live_field_bytes(
    store: &dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &[RunObject],
    files: &BTreeMap<String, FileVisibility<'_>>,
) -> Result<u64> {
    let mut counted = std::collections::HashSet::new();
    let mut sum = 0_u64;
    for run in runs {
        let header = headers.read(store, run).await.map_err(external)?;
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
                .get_range(&run.path, file.row_lengths.clone())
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

/// The rows `rows` (physical, ascending, unique) of `fields` of the Vortex file,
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

/// The `fields` (table columns, by name) of every row of the Vortex file.
/// Files may carry trailing columns the table schema does not name,
/// such as each row's arrival, which this does not read.
async fn read_file(
    table: &CayenneTableProvider,
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
    fields: &Fields,
) -> Result<Vec<RecordBatch>> {
    let session = table.context.file_format().session().clone();
    let file = vortex_datafusion::open_object_meta(&session, store, meta)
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

/// What every partition of a [`NativeMatchExec`] reads: the table's data files and index
/// runs, pinned by the scan view until the plan is dropped.
struct MatchInputs {
    text: String,
    /// The posting reads of every live file, planned once for all partitions.
    plan: MatchPlan,
    data: DataFiles,
    table_schema: SchemaRef,
    live: BTreeMap<String, LiveFile>,
    runs: Vec<RunObject>,
    /// Pins the files of `live` until the plan is dropped.
    _view: Arc<super::ScanView>,
    /// The scan's filters, on `table_schema`.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Partitions of the plan: partition `p` reads files `p`, `p + partitions`, ... of the
    /// exec's file order.
    partitions: usize,
    /// Rows each partition returns at most.
    limit: Option<usize>,
    config: NativeTextSearchConfig,
}

/// `text_match` over a table's native index, run lazily: each partition matches, filters and
/// reads back the rows of its share of the files, one file at a time, when executed. So a
/// LIMIT above it stops it early, and a `TopK` above it (ORDER BY ... LIMIT) narrows the rows it
/// reads back through the dynamic filter pushed down to it.
#[derive(Debug)]
struct NativeMatchExec {
    inputs: Arc<MatchInputs>,
    schema: SchemaRef,
    /// The files to read, in the order they are read. A sort pushed down from above orders
    /// them by their statistics, so that a `TopK`'s dynamic filter is tight early.
    files: Arc<[String]>,
    /// Filters pushed down from the plan above, on `schema`. They are applied again above,
    /// so applying them here only skips rows and files early.
    pushed: Vec<Arc<dyn PhysicalExpr>>,
    cache: Arc<PlanProperties>,
}

impl std::fmt::Debug for MatchInputs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MatchInputs")
            .field("text", &self.text)
            .field("files", &self.live.len())
            .field("runs", &self.runs.len())
            .finish_non_exhaustive()
    }
}

impl NativeMatchExec {
    fn new(
        inputs: Arc<MatchInputs>,
        schema: SchemaRef,
        files: Arc<[String]>,
        pushed: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Self {
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(inputs.partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            inputs,
            schema,
            files,
            pushed,
            cache,
        }
    }

    /// The files in the order that best serves `order`: by the first sort column's maximum,
    /// descending, or minimum, ascending. Files without that bound come first, since they
    /// can hold any value. `None` when the first sort key is not a table column.
    fn files_for(&self, order: &[PhysicalSortExpr]) -> Option<Arc<[String]>> {
        let first = order.first()?;
        let column = first.expr.downcast_ref::<Column>()?;
        let name = self.schema.fields().get(column.index())?.name();
        let index = self.inputs.table_schema.index_of(name).ok()?;
        let descending = first.options.descending;
        let bound = |file: &String| -> Option<ScalarValue> {
            let stats = self.inputs.live.get(file)?.statistics.as_ref()?;
            let column = stats.column_statistics.get(index)?;
            let value = if descending {
                &column.max_value
            } else {
                &column.min_value
            };
            value.get_value().filter(|value| !value.is_null()).cloned()
        };
        let mut keyed: Vec<(Option<ScalarValue>, String)> = self
            .files
            .iter()
            .map(|file| (bound(file), file.clone()))
            .collect();
        keyed.sort_by(|(a, _), (b, _)| match (a, b) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(a), Some(b)) => {
                let ordering = a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal);
                if descending {
                    ordering.reverse()
                } else {
                    ordering
                }
            }
        });
        Some(keyed.into_iter().map(|(_, file)| file).collect())
    }

    /// Whether a file can hold rows that pass the pushed-down filters, by its statistics.
    /// Checked as each file's read is due, so a `TopK`'s dynamic filter, tightened by the
    /// files read before, rules out later files.
    fn keep_check(&self) -> Arc<dyn Fn(&str) -> bool + Send + Sync> {
        let table_schema = Arc::clone(&self.inputs.table_schema);
        let filters: Vec<Arc<dyn PhysicalExpr>> = self
            .pushed
            .iter()
            .filter_map(|expr| on_table(expr, &table_schema))
            .collect();
        if filters.is_empty() {
            return Arc::new(|_| true);
        }
        let inputs = Arc::clone(&self.inputs);
        Arc::new(move |name| {
            let Some(stats) = inputs
                .live
                .get(name)
                .and_then(|file| file.statistics.as_ref())
            else {
                return true;
            };
            filters.iter().all(|filter| {
                crate::provider::file_pruning::statistics_may_match(
                    &[stats],
                    &inputs.table_schema,
                    filter,
                )
                .first()
                .copied()
                .unwrap_or(true)
            })
        })
    }
}

/// `expr`, a filter on a plan's output columns, on the table's columns instead; `None` when it
/// names a column outside the table.
fn on_table(expr: &Arc<dyn PhysicalExpr>, table_schema: &Schema) -> Option<Arc<dyn PhysicalExpr>> {
    use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
    collect_columns(expr)
        .iter()
        .all(|column| table_schema.field_with_name(column.name()).is_ok())
        .then(|| reassign_expr_columns(Arc::clone(expr), table_schema).ok())
        .flatten()
}

impl DisplayAs for NativeMatchExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "NativeMatchExec: query={:?}, files={}, with_statistics={}, runs={}, limit={:?}, pushed={}",
            self.inputs.text,
            self.inputs.live.len(),
            self.inputs
                .live
                .values()
                .filter(|file| file.statistics.is_some())
                .count(),
            self.inputs.runs.len(),
            self.inputs.limit,
            self.pushed.len()
        )
    }
}

impl ExecutionPlan for NativeMatchExec {
    fn name(&self) -> &'static str {
        "NativeMatchExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(invalid("NativeMatchExec has no children"))
        }
    }

    /// Keeps the filters of the late (`Post`) pushdown phase, such as a `TopK`'s dynamic
    /// filter, and reports every filter as not pushed down, so the plan above still applies it.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let filters: Vec<Arc<dyn PhysicalExpr>> = child_pushdown_result
            .parent_filters
            .iter()
            .map(|result| Arc::clone(&result.filter))
            .collect();
        let propagation = FilterPushdownPropagation::all_unsupported(child_pushdown_result);
        if phase != FilterPushdownPhase::Post || filters.is_empty() {
            return Ok(propagation);
        }
        let mut pushed = self.pushed.clone();
        pushed.extend(filters);
        Ok(propagation.with_updated_node(Arc::new(Self::new(
            Arc::clone(&self.inputs),
            Arc::clone(&self.schema),
            Arc::clone(&self.files),
            pushed,
        ))))
    }

    /// Orders the files by their statistics for `order`; the rows stay unsorted.
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        Ok(match self.files_for(order) {
            Some(files) => SortOrderPushdownResult::Inexact {
                inner: Arc::new(Self::new(
                    Arc::clone(&self.inputs),
                    Arc::clone(&self.schema),
                    files,
                    self.pushed.clone(),
                )),
            },
            None => SortOrderPushdownResult::Unsupported,
        })
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let inputs = Arc::clone(&self.inputs);
        let schema = Arc::clone(&self.schema);
        let check = RowCheck::new(
            &inputs.table_schema,
            inputs.predicate.as_ref(),
            &self.pushed,
        )?;
        let files: Vec<String> = self
            .files
            .iter()
            .skip(partition)
            .step_by(inputs.partitions)
            .cloned()
            .collect();
        let keep = self.keep_check();
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&schema), 2);
        let tx = builder.tx();
        builder.spawn(async move { match_partition(inputs, files, keep, schema, check, tx).await });
        Ok(builder.build())
    }
}

/// A predicate evaluated on the matched rows of a file before any projected column is read:
/// the scan's filters and the pushed-down filters, on the columns they name.
#[derive(Clone)]
struct RowCheck {
    fields: Fields,
    schema: SchemaRef,
    predicate: Arc<dyn PhysicalExpr>,
}

impl RowCheck {
    fn new(
        table_schema: &Schema,
        predicate: Option<&Arc<dyn PhysicalExpr>>,
        pushed: &[Arc<dyn PhysicalExpr>],
    ) -> Result<Option<Self>> {
        use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
        // Pushed filters that name a column outside the table are left to the plan above.
        let exprs: Vec<&Arc<dyn PhysicalExpr>> = predicate
            .into_iter()
            .chain(pushed.iter().filter(|expr| {
                collect_columns(expr)
                    .iter()
                    .all(|column| table_schema.field_with_name(column.name()).is_ok())
            }))
            .collect();
        if exprs.is_empty() {
            return Ok(None);
        }
        let mut names: Vec<String> = exprs
            .iter()
            .flat_map(|expr| collect_columns(expr))
            .map(|column| column.name().to_owned())
            .collect();
        names.sort();
        names.dedup();
        let fields = names
            .iter()
            .map(|name| Ok(Arc::new(table_schema.field_with_name(name)?.clone())))
            .collect::<Result<Vec<_>>>()?;
        let fields = Fields::from(fields);
        let schema = Arc::new(Schema::new(fields.clone()));
        let mut combined: Option<Arc<dyn PhysicalExpr>> = None;
        for expr in exprs {
            let expr = reassign_expr_columns(Arc::clone(expr), &schema)?;
            combined = Some(match combined {
                None => expr,
                Some(left) => Arc::new(datafusion::physical_expr::expressions::BinaryExpr::new(
                    left,
                    datafusion::logical_expr::Operator::And,
                    expr,
                )),
            });
        }
        Ok(combined.map(|predicate| Self {
            fields,
            schema,
            predicate,
        }))
    }
}

/// Match, filter and read back the files of one partition, sending each file's rows as soon
/// as they are read. Stops at the limit, or when the receiver is dropped.
async fn match_partition(
    inputs: Arc<MatchInputs>,
    names: Vec<String>,
    keep: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    schema: SchemaRef,
    check: Option<RowCheck>,
    tx: tokio::sync::mpsc::Sender<Result<RecordBatch>>,
) -> Result<()> {
    // The read concurrency is shared by all partitions of the plan.
    let concurrency =
        (inputs.config.text_search.read_concurrency.get() / inputs.partitions.max(1)).max(2);
    let mut files = inputs.plan.stream(
        inputs.data.store.as_ref(),
        &inputs.runs,
        names,
        keep,
        concurrency,
    );
    let mut pending = futures::stream::FuturesOrdered::new();
    let mut exhausted = false;
    let mut sent = 0_usize;
    loop {
        while !exhausted && pending.len() < concurrency {
            match files.try_next().await.map_err(external)? {
                Some(file) => pending.push_back(spawn_aborting(read_matched(
                    Arc::clone(&inputs),
                    file,
                    check.clone(),
                    Arc::clone(&schema),
                ))),
                None => exhausted = true,
            }
        }
        let Some(batches) = pending.next().await else {
            return Ok(());
        };
        for batch in batches? {
            let batch = match inputs.limit {
                Some(limit) => batch.slice(0, batch.num_rows().min(limit - sent)),
                None => batch,
            };
            sent += batch.num_rows();
            if batch.num_rows() > 0 && tx.send(Ok(batch)).await.is_err() {
                return Ok(());
            }
            if inputs.limit.is_some_and(|limit| sent >= limit) {
                return Ok(());
            }
        }
    }
}

/// The output rows of one file's matches: the rows that pass `check`, with the columns of
/// `schema`. Reads the check's columns, then the projected columns of the rows that pass.
async fn read_matched(
    inputs: Arc<MatchInputs>,
    file: FileMatches,
    check: Option<RowCheck>,
    schema: SchemaRef,
) -> Result<Vec<RecordBatch>> {
    let object = live_object(&inputs.live, &file.file)?;
    let rows = match check {
        None => file.rows,
        Some(check) => {
            let batches = read_file_rows(&inputs.data, &object, &check.fields, &file.rows).await?;
            let batch = arrow::compute::concat_batches(&check.schema, &batches)?;
            if batch.num_rows() != file.rows.len() {
                return Err(invalid("Native text hit points outside its Vortex file"));
            }
            let mask = check
                .predicate
                .evaluate(&batch)?
                .into_array(batch.num_rows())?;
            let mask = mask
                .as_boolean_opt()
                .ok_or_else(|| invalid("Native text filter is not a boolean"))?;
            file.rows
                .iter()
                .zip(mask.iter())
                .filter(|(_, keep)| keep.unwrap_or(false))
                .map(|(&row, _)| row)
                .collect()
        }
    };
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    if schema.fields().is_empty() {
        // Only the row count is needed, as for `count(*)`.
        let output_batch_rows = inputs.config.output_batch_rows.get();
        return (0..rows.len())
            .step_by(output_batch_rows)
            .map(|start| {
                Ok(RecordBatch::try_new_with_options(
                    Arc::clone(&schema),
                    Vec::new(),
                    &RecordBatchOptions::new()
                        .with_row_count(Some(output_batch_rows.min(rows.len() - start))),
                )?)
            })
            .collect();
    }
    let batches = read_file_rows(&inputs.data, &object, schema.fields(), &rows).await?;
    if batches.iter().map(RecordBatch::num_rows).sum::<usize>() != rows.len() {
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
        .collect()
}
