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

mod top_k;

pub(crate) use top_k::match_top_k;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Float64Array, RecordBatch, RecordBatchOptions};
use arrow::datatypes::{DataType, Field, Fields, Int64Type, Schema, SchemaRef};
use async_trait::async_trait;
use cayenne_text_search::object_path;
use cayenne_text_search::query::{
    FileVisibility, MatchPlan, RunHeaderCache, RunObject, SearchRequest, Snapshot,
    TextSearchConfig, count_matches, plan_matches, search, use_posting_count,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::config::ConfigOptions;
use datafusion::datasource::TableType;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use roaring::{RoaringBitmap, RoaringTreemap};
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::file::VortexFile;
use vortex_datafusion::VortexFormat;
use vortex_scan::selection::Selection;

use super::CayenneTableProvider;
use crate::full_text_index::{NativeTextSearchConfig, SIMPLE_ANALYZER, demo_analyzer};
use crate::metadata::RecordedFileStatistics;
use crate::provider::delete::{InsertRecordHandling, is_pk_visible_i64, is_pk_visible_row_key};
use crate::provider::file_pruning::{build_listing_pruning_predicate, should_prune_statistics};
use crate::provider::on_conflict::PkDeletionSnapshot;

/// Where a test holds every native text query: after it captured its scan
/// view, before it reads the manifest rows and index runs for that view. See
/// [`CayenneTableProvider::hold_text_queries_after_view`].
#[derive(Debug)]
pub(crate) struct TextQueryGate {
    gate: Arc<tokio::sync::RwLock<()>>,
    /// How many text queries have reached the gate.
    entered: tokio::sync::watch::Sender<u64>,
}

impl Default for TextQueryGate {
    fn default() -> Self {
        Self {
            gate: Arc::new(tokio::sync::RwLock::new(())),
            entered: tokio::sync::watch::Sender::new(0),
        }
    }
}

impl TextQueryGate {
    /// Record that a text query reached the gate, then wait while a test
    /// holds it.
    async fn pass(&self) {
        self.entered.send_modify(|entered| *entered += 1);
        drop(self.gate.read().await);
    }

    pub(crate) async fn hold(&self) -> TextQueryHold {
        let mut entered = self.entered.subscribe();
        let start = *entered.borrow_and_update();
        TextQueryHold {
            _guard: Arc::clone(&self.gate).write_owned().await,
            entered,
            start,
        }
    }
}

/// Holds every native text query of a table after it captured its scan view,
/// until dropped.
pub struct TextQueryHold {
    _guard: tokio::sync::OwnedRwLockWriteGuard<()>,
    entered: tokio::sync::watch::Receiver<u64>,
    start: u64,
}

impl TextQueryHold {
    /// Wait until a text query has reached the gate since the hold was taken.
    ///
    /// # Errors
    ///
    /// Returns an error when the table was dropped first.
    pub async fn wait_until_reached(
        &mut self,
    ) -> std::result::Result<(), tokio::sync::watch::error::RecvError> {
        let start = self.start;
        self.entered.wait_for(|entered| *entered > start).await?;
        Ok(())
    }
}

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
    /// the manifest give them, with the rows of each that a scan hides. Leaves
    /// out a file whose every row is past the retention period.
    ///
    /// They come from the same scan view an ordinary scan plans from: the
    /// current snapshot and every protected snapshot, captured together with
    /// their position deletes and the key tombstones, and pinned by the view.
    /// Also returns the table's index runs, as the listings read them with
    /// these files' manifest rows (see [`super::ManifestCapture`]).
    async fn live_files(
        &self,
        state: &dyn Session,
        view: &super::ScanView,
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

        // Row counts and index runs come from what the listing read with each
        // file, never from a second read by snapshot id: a compaction committed
        // in place changes the files under the same id after this view.
        let mut runs: Vec<crate::metadata::IndexRunRecord> = Vec::new();
        let mut run_names: HashSet<(String, String)> = HashSet::new();
        let mut run_sets: Vec<&Arc<[crate::metadata::IndexRunRecord]>> = Vec::new();

        let expiry = RowExpiry::of(table)?;
        let mut live = BTreeMap::new();
        for (files, rule, _) in captured {
            for file in files.files.iter() {
                let location = &file.object_meta.location;
                let name = relative_name(&root, location)?;
                let capture = file
                    .extensions
                    .get::<super::ManifestCapture>()
                    .ok_or_else(|| {
                        invalid("Native text search found a data file its manifest does not name")
                    })?;
                let captured_runs = &capture.index_runs;
                if !run_sets.iter().any(|seen| Arc::ptr_eq(seen, captured_runs)) {
                    run_sets.push(captured_runs);
                    for run in captured_runs.iter() {
                        if run_names.insert((run.index_key.clone(), run.run_name.clone())) {
                            runs.push(run.clone());
                        }
                    }
                }
                let row_count = u64::try_from(capture.row_count).map_err(external)?;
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
                let file_statistics = file
                    .statistics
                    .clone()
                    .or_else(|| statistics.get(location).cloned());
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
        Ok((live, runs))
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

    /// The scan view and what a search reads under it: the live files and the index runs.
    async fn prepare(&self, state: &dyn Session) -> Result<Prepared> {
        let table = &self.table;
        if table
            .catalog()
            .as_any()
            .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
            .is_none()
        {
            return Err(invalid(
                "Native text search needs the object-native catalog",
            ));
        }
        let store_config = table.require_object_store().map_err(external)?;
        let store = &store_config.store;
        let data = DataFiles {
            format: Arc::clone(&table.snapshot_format),
            runtime_env: Arc::clone(state.runtime_env()),
            store: Arc::clone(store),
            url: ListingTableUrl::parse(store_config.url.as_str())?.object_store(),
        };
        // The view pins the files it captured until it is dropped, after the
        // hits are read back.
        let (reuse, confirm_head) = table.prepare_scan(state, &[]).await?;
        let view = table
            .scan_view_for_query(state, reuse, confirm_head)
            .await?;
        table.text_query_gate.pass().await;
        let (live, runs) = self.live_files(state, &view, store).await?;
        let root = table
            .data_files_prefix(&view.raw.current_snapshot_id)
            .map_err(external)?
            .ok_or_else(|| invalid("Native text search needs object-native file storage"))?;
        let runs: Vec<_> = runs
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

    /// `text_search`: the best hits by score, read back in score order.
    async fn search_batches(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
    ) -> Result<Vec<RecordBatch>> {
        let Prepared {
            data,
            live,
            runs,
            view,
        } = self.prepare(state).await?;
        let table = &self.table;
        let store = &data.store;
        // Every live file feeds the BM25 statistics.
        let visibility = visibility(&live);
        let run_headers = table.context.full_text_index().run_headers();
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
        let hits = ScoredHits::new(found.into_iter().map(|hit| (hit.file, hit.row, hit.score)))?;
        tracing::debug!(
            target: "cayenne::native_fts",
            dataset = table.table_name(),
            runs = runs.len(),
            hits = hits.len(),
            "Executed native Cayenne full-text search"
        );
        let batches = self.hydrate(&data, &live, &hits, projection).await?;
        drop(view);
        Ok(batches)
    }

    /// `text_match` as a lazy plan over the files that `filters` do not rule out by their
    /// statistics. The match is planned here once, for every partition.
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
        // `filters` are the ones reported `Exact`, so one that cannot be evaluated here is an
        // error.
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
        let request = self.query.request(&self.text, &self.column);
        let posting_count = if schema.fields().is_empty()
            && predicate.is_none()
            && limit.is_none()
            && use_posting_count(&mut demo_analyzer(), &request).map_err(external)?
        {
            Some(PostingCount {
                headers: self.table.context.full_text_index().run_headers().clone(),
                column: self.column.clone(),
                config: self.config.text_search,
            })
        } else {
            None
        };
        let plan = if posting_count.is_some() {
            None
        } else {
            let visibility = visibility(&live);
            plan_matches(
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
            .map_err(external)?
        };
        let files: Arc<[String]> = plan.as_ref().map_or_else(Arc::default, |plan| {
            plan.files().map(str::to_owned).collect()
        });
        // A count of one term with no filter comes from the dictionary's posting counts.
        let count = match &plan {
            Some(plan) if schema.fields().is_empty() && predicate.is_none() => plan
                .single_term_count(
                    data.store.as_ref(),
                    &runs,
                    self.config.text_search.read_concurrency.get(),
                )
                .await
                .map_err(external)?,
            _ => None,
        };
        let partitions = state
            .config()
            .target_partitions()
            .clamp(1, files.len().max(1));
        let inputs = MatchInputs {
            text: self.text.clone(),
            plan,
            posting_count,
            count,
            data,
            file_order: self.table.sorted_file_order(&table_schema),
            table_schema,
            live,
            runs,
            _view: view,
            predicate,
            partitions,
            limit,
            read_concurrency: self.config.text_search.read_concurrency.get(),
            hydrate_concurrency: self.config.hydrate_concurrency.get(),
            output_batch_rows: self.config.output_batch_rows.get(),
        };
        Ok(Arc::new(NativeMatchExec::new(
            Arc::new(inputs),
            schema,
            files,
            Vec::new(),
        )))
    }

    /// The output rows for `hits`, in score order, with `projection` of [`Self::schema`].
    /// Reads only the projected table columns, and only the hit rows, of each file with a
    /// hit; reads no data file when no table column is projected.
    async fn hydrate(
        &self,
        data: &DataFiles,
        live: &BTreeMap<String, LiveFile>,
        hits: &ScoredHits,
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
                        out.push(hits.scores(range.clone()));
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
        hits.read(
            data,
            live,
            schema,
            self.config.hydrate_concurrency.get(),
            output_batch_rows,
        )
        .await?
        .into_iter()
        .map(|(batch, range)| assemble(batch.columns().to_vec(), range))
        .collect()
    }
}

/// What a native text search reads, under a scan view that pins its files.
struct Prepared {
    data: DataFiles,
    live: BTreeMap<String, LiveFile>,
    runs: Vec<RunObject>,
    view: Arc<super::ScanView>,
}

/// Each live file's physical rows and deleted rows, as the search snapshot takes them.
fn visibility(live: &BTreeMap<String, LiveFile>) -> BTreeMap<String, FileVisibility<'_>> {
    live.iter()
        .map(|(name, file)| {
            (
                name.clone(),
                FileVisibility {
                    row_count: file.row_count,
                    deleted_rows: &file.deleted,
                },
            )
        })
        .collect()
}

type ScoredHits = OrderedHits<f32>;

/// Physical addresses in result order, with a score only for `text_search`.
struct OrderedHits<T> {
    /// Each file with a hit, once.
    files: Vec<Arc<str>>,
    hits: Vec<Hit<T>>,
}

struct Hit<T> {
    /// Index into [`ScoredHits::files`].
    file: u32,
    row: u64,
    score: T,
}

impl<T> OrderedHits<T> {
    fn new(found: impl IntoIterator<Item = (String, u64, T)>) -> Result<Self> {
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
            hits.push(Hit { file, row, score });
        }
        Ok(Self { files, hits })
    }

    fn len(&self) -> usize {
        self.hits.len()
    }

    async fn read(
        &self,
        data: &DataFiles,
        live: &BTreeMap<String, LiveFile>,
        schema: SchemaRef,
        concurrency: usize,
        output_batch_rows: usize,
    ) -> Result<Vec<(RecordBatch, std::ops::Range<usize>)>> {
        let fields = schema.fields();
        // Owned inputs: a stream of futures that borrow trips the async_trait lifetimes.
        let files = self.files();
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
            .buffered(concurrency)
            .try_collect()
            .await?;
        arrange(self, &files, &sources, output_batch_rows)
    }

    /// Each file to read, with its hit rows, in `files` order.
    fn files(&self) -> Vec<(Arc<str>, RoaringBitmap)> {
        let mut rows = vec![RoaringBitmap::new(); self.files.len()];
        for hit in &self.hits {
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
        self.files.iter().map(Arc::clone).zip(rows).collect()
    }
}

impl ScoredHits {
    /// The `_score` column of output rows `range`.
    fn scores(&self, range: std::ops::Range<usize>) -> ArrayRef {
        Arc::new(
            self.hits[range]
                .iter()
                .map(|hit| f64::from(hit.score))
                .collect::<Float64Array>(),
        )
    }
}

/// `0..len` in ranges of at most `size` rows.
fn row_ranges(len: usize, size: usize) -> impl Iterator<Item = std::ops::Range<usize>> {
    (0..len)
        .step_by(size)
        .map(move |start| start..(start + size).min(len))
}

/// The table columns of the output rows, interleaved back into score order, as batches with
/// the output rows each covers. `files` is [`ScoredHits::files`], and `sources` holds the
/// rows read for each of its entries, in row order.
fn arrange<T>(
    hits: &OrderedHits<T>,
    files: &[(Arc<str>, RoaringBitmap)],
    sources: &[RecordBatch],
    output_batch_rows: usize,
) -> Result<Vec<(RecordBatch, std::ops::Range<usize>)>> {
    if files.len() != sources.len() {
        return Err(invalid("Native text hydration lost a file"));
    }
    let sources_ref: Vec<&RecordBatch> = sources.iter().collect();
    let mut order = Vec::with_capacity(hits.hits.len());
    for hit in &hits.hits {
        let file = file_index(hit.file)?;
        let row =
            u32::try_from(hit.row).map_err(|_| invalid("Native text hit row is out of range"))?;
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
    row_ranges(hits.hits.len(), output_batch_rows)
        .map(|range| {
            let batch =
                arrow::compute::interleave_record_batch(&sources_ref, &order[range.clone()])?;
            Ok((batch, range))
        })
        .collect()
}

/// A [`Hit::file`] as an index into [`ScoredHits::files`].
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
    /// The format the table's scans read with, so reads check the same `ETag`s.
    format: Arc<VortexFormat>,
    runtime_env: Arc<RuntimeEnv>,
    store: Arc<dyn ObjectStore>,
    /// The URL the table's scans read `store` under; it keys the shared caches.
    url: ObjectStoreUrl,
}

impl DataFiles {
    async fn open(&self, object: &ObjectMeta) -> Result<VortexFile> {
        self.format
            .open_file(&self.runtime_env, &self.store, &self.url, object)
            .await
    }
}

/// The hit `rows` of `fields` of the Vortex file `object`, as one batch of `schema`.
async fn read_hit_rows(
    data: &DataFiles,
    object: &ObjectMeta,
    fields: &Fields,
    schema: &SchemaRef,
    rows: &RoaringBitmap,
) -> Result<RecordBatch> {
    let file = data.open(object).await?;
    let batches = read_file_rows(data, &file, fields, indexed_rows(rows)?)?
        .try_collect::<Vec<_>>()
        .await?;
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
    /// evaluated row by row (no subquery, no volatile function): `NativeMatchExec` evaluates it
    /// on the hit rows. With every filter exact, `DataFusion` pushes a `LIMIT` into the scan.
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
        // `text_match` rows are unordered: they stream from the partitions of a lazy plan, so
        // the plan above the scan (for example a GROUP BY) runs in parallel. `text_search`
        // keeps its score order in one partition.
        if matches!(self.query, LocalTextQuery::Match) {
            return self.match_exec(state, projection, filters, limit).await;
        }
        let projected = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => self.schema(),
        };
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

/// What every partition of a [`NativeMatchExec`] reads: the table's data files and index
/// runs, pinned by the scan view until the plan is dropped.
struct MatchInputs {
    posting_count: Option<PostingCount>,
    text: String,
    /// The posting reads of every live file, planned once for all partitions. `None` when
    /// the query matches nothing or the count reader plans its own work.
    plan: Option<MatchPlan>,
    /// The number of matching rows, when it is known without reading the matches. Used only
    /// when the scan returns no column and applies no filter.
    count: Option<u64>,
    data: DataFiles,
    table_schema: SchemaRef,
    /// A candidate order. Only an individual file’s footer proves it.
    file_order: Option<vortex_datafusion::SortedFileOrder>,
    live: BTreeMap<String, LiveFile>,
    runs: Vec<RunObject>,
    /// Pins the files of `live` until the plan is dropped.
    _view: Arc<super::ScanView>,
    /// The scan's `Exact` filters, on `table_schema`.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Partition `p` reads files `p`, `p + partitions`, ... of the exec's file order.
    partitions: usize,
    /// Rows each partition returns at most.
    limit: Option<usize>,
    /// Files whose postings are read and decoded ahead, over all partitions.
    read_concurrency: usize,
    /// Files whose rows are filtered and read back at once, over all partitions.
    hydrate_concurrency: usize,
    output_batch_rows: usize,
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

/// `text_match` over a table's native index, run lazily: each partition matches, filters and
/// reads back the rows of its share of the files, one file at a time, when executed. So a
/// LIMIT above it stops it early, and a `TopK` above it (ORDER BY ... LIMIT) narrows the rows it
/// reads back through the dynamic filter pushed down to it.
#[derive(Debug)]
struct NativeMatchExec {
    inputs: Arc<MatchInputs>,
    schema: SchemaRef,
    /// The files to read, in the order they are read.
    files: Arc<[String]>,
    /// Filters pushed down from the plan above, on `schema`. The plan above applies them
    /// again, so applying them here only skips rows early.
    pushed: Vec<Arc<dyn PhysicalExpr>>,
    top_k: Option<Arc<top_k::MatchTopK>>,
    cache: Arc<PlanProperties>,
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
            top_k: None,
            cache,
        }
    }

    fn with_files_and_pushed(
        &self,
        files: Arc<[String]>,
        pushed: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Self {
        Self::new(
            Arc::clone(&self.inputs),
            Arc::clone(&self.schema),
            files,
            pushed,
        )
    }

    /// The files in the order that best serves `order`: by the first sort column's maximum,
    /// descending, or minimum, ascending. Files without that bound come first, since they
    /// can hold any value. `None` when the first sort key is not a table column.
    fn files_for(&self, order: &[PhysicalSortExpr]) -> Option<Arc<[String]>> {
        let first = order.first()?;
        let column = first.expr.downcast_ref::<Column>()?;
        let name = self.schema.fields().get(column.index())?.name();
        let index = self.inputs.table_schema.index_of(name).ok()?;
        let bounds = self
            .files
            .iter()
            .map(|file| {
                let bound = self
                    .inputs
                    .live
                    .get(file)
                    .and_then(|live| live.statistics.as_ref())
                    .and_then(|stats| stats.column_statistics.get(index))
                    .and_then(|column| {
                        if first.options.descending {
                            column.max_value.get_value()
                        } else {
                            column.min_value.get_value()
                        }
                    })
                    .filter(|value| !value.is_null())
                    .cloned();
                (bound, file.clone())
            })
            .collect();
        Some(sort_files(bounds, first.options.descending))
    }

    /// Whether a file can hold rows that pass the pushed-down filters, by its statistics.
    /// Asked as each file's read is due, so a `TopK`'s dynamic filter, tightened by the files
    /// read before, rules out later files.
    fn keep_check(
        &self,
        pushed: &[Arc<dyn PhysicalExpr>],
    ) -> Arc<dyn Fn(&str) -> bool + Send + Sync> {
        let table_schema = Arc::clone(&self.inputs.table_schema);
        let filters: Vec<Arc<dyn PhysicalExpr>> = pushed
            .iter()
            .filter_map(|expr| on_table(expr, &table_schema))
            .collect();
        if filters.is_empty() {
            return Arc::new(|_: &str| true);
        }
        let inputs = Arc::clone(&self.inputs);
        Arc::new(move |name: &str| {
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

/// Files ordered by a sort key bound: descending or ascending, with files that have no bound
/// first, since they can hold any value.
fn sort_files(mut bounds: Vec<(Option<ScalarValue>, String)>, descending: bool) -> Arc<[String]> {
    bounds.sort_by(|(a, _), (b, _)| match (a, b) {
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
    bounds.into_iter().map(|(_, file)| file).collect()
}

/// `expr`, a filter on a plan's output columns, on the table's columns instead; `None` when
/// it names a column outside the table.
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
            "NativeMatchExec: query={:?}, files={}, with_statistics={}, runs={}, limit={:?}, pushed={}, count={:?}",
            self.inputs.text,
            if self.inputs.posting_count.is_some() {
                self.inputs.live.len()
            } else {
                self.files.len()
            },
            self.inputs
                .live
                .values()
                .filter(|file| file.statistics.is_some())
                .count(),
            self.inputs.runs.len(),
            self.inputs.limit,
            self.pushed.len(),
            self.inputs.count
        )?;
        if self.inputs.posting_count.is_some() {
            write!(f, ", count_matches")?;
        } else if self.schema.fields().is_empty() && self.inputs.count.is_none() {
            write!(f, ", partitioned_matches")?;
        }
        if let Some(top_k) = &self.top_k {
            write!(f, ", {top_k}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for NativeMatchExec {
    fn name(&self) -> &'static str {
        "NativeMatchExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        self.top_k.as_ref().map(|top_k| top_k.metrics.clone_inner())
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(top_k) = &self.top_k else {
            return Ok(self);
        };
        Ok(Arc::new(Self {
            inputs: Arc::clone(&self.inputs),
            schema: Arc::clone(&self.schema),
            files: Arc::clone(&self.files),
            pushed: self.pushed.clone(),
            top_k: Some(Arc::new(top_k.with_fresh_metrics())),
            cache: Arc::clone(&self.cache),
        }))
    }

    fn fetch(&self) -> Option<usize> {
        self.top_k.as_ref().map(|top_k| top_k.fetch)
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
    /// filter, and reports every filter as not pushed down, so the plan above still applies
    /// it. This is safe: the scan only drops rows that such a filter rejects now, and the
    /// filter only tightens, so the plan above would drop those rows too.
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
        if self.inputs.posting_count.is_some()
            || self.top_k.is_some()
            || phase != FilterPushdownPhase::Post
            || filters.is_empty()
        {
            return Ok(propagation);
        }
        let mut pushed = self.pushed.clone();
        pushed.extend(filters);
        Ok(propagation.with_updated_node(Arc::new(
            self.with_files_and_pushed(Arc::clone(&self.files), pushed),
        )))
    }

    /// Orders the files by their statistics for `order`; the rows stay unsorted.
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        if self.top_k.is_some() {
            return Ok(SortOrderPushdownResult::Unsupported);
        }
        Ok(match self.files_for(order) {
            Some(files) => SortOrderPushdownResult::Inexact {
                inner: Arc::new(self.with_files_and_pushed(files, self.pushed.clone())),
            },
            None => SortOrderPushdownResult::Unsupported,
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if let Some(top_k) = &self.top_k {
            return top_k.execute(self, partition, context);
        }
        let inputs = Arc::clone(&self.inputs);
        let schema = Arc::clone(&self.schema);
        if inputs.posting_count.is_some() {
            if partition != 0
                || !self.pushed.is_empty()
                || !schema.fields().is_empty()
                || inputs.predicate.is_some()
                || inputs.limit.is_some()
            {
                return Err(invalid(
                    "Unexpected filter, limit, projection or partition on a native count",
                ));
            }
            let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&schema), 2);
            let tx = builder.tx();
            builder.spawn(async move { count_partition(&inputs, &schema, tx).await });
            return Ok(builder.build());
        }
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
        if let (Some(count), None, true) = (inputs.count, &check, schema.fields().is_empty()) {
            // The first partition returns every row, without columns.
            let rows = if partition == 0 {
                let count = usize::try_from(count).map_err(external)?;
                inputs.limit.map_or(count, |limit| limit.min(count))
            } else {
                0
            };
            let batches =
                count_batches(&schema, rows, inputs.output_batch_rows).collect::<Vec<_>>();
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter(batches),
            )));
        }
        let keep = self.keep_check(&self.pushed);
        // A regex can select a single term in some files and overlapping terms in
        // others. Only the latter and files with deletions need posting reads.
        let (count, files) = if schema.fields().is_empty()
            && check.is_none()
            && self.pushed.is_empty()
            && let Some(plan) = inputs.plan.as_ref()
        {
            plan.split_dictionary_count(files).map_err(external)?
        } else {
            (0, files)
        };
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&schema), 2);
        let tx = builder.tx();
        builder.spawn(async move {
            match_partition(inputs, files, count, keep, schema, check, tx).await
        });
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

/// Empty projections carry the matching row count in batches without columns.
fn count_batches(
    schema: &SchemaRef,
    rows: usize,
    batch_rows: usize,
) -> impl Iterator<Item = Result<RecordBatch>> {
    row_ranges(rows, batch_rows).map(move |range| {
        RecordBatch::try_new_with_options(
            Arc::clone(schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(range.len())),
        )
        .map_err(DataFusionError::from)
    })
}

/// Match, filter and read back the files of one partition, sending each file's rows as soon
/// as they are read. Stops at the limit, or when the receiver is dropped.
async fn match_partition(
    inputs: Arc<MatchInputs>,
    names: Vec<String>,
    count: u64,
    keep: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    schema: SchemaRef,
    check: Option<RowCheck>,
    tx: tokio::sync::mpsc::Sender<Result<RecordBatch>>,
) -> Result<()> {
    let Some(plan) = inputs.plan.as_ref() else {
        return Ok(());
    };
    let partitions = inputs.partitions.max(1);
    let reads = (inputs.read_concurrency / partitions).max(2);
    let hydrates = (inputs.hydrate_concurrency / partitions).max(2);
    let count = usize::try_from(count).map_err(external)?;
    let mut sent = count.min(inputs.limit.unwrap_or(usize::MAX));
    for batch in count_batches(&schema, sent, inputs.output_batch_rows) {
        if tx.send(Ok(batch?)).await.is_err() {
            return Ok(());
        }
    }
    if inputs.limit == Some(sent) || names.is_empty() {
        return Ok(());
    }
    // If the answer fits in one output batch, stop within a file as
    // soon as enough rows survive. For larger results keep the parallel
    // whole-file scans below so we do not replan a scan per phrase batch.
    if let Some(limit) = inputs
        .limit
        .filter(|limit| *limit <= inputs.output_batch_rows)
    {
        let data = &inputs.data;
        let runs = &inputs.runs;
        let mut files = futures::stream::iter(names)
            .filter(move |name| futures::future::ready(keep(name)))
            .map(|name| async move {
                let batches = plan
                    .unordered_batches(data.store.as_ref(), runs, &name)
                    .await
                    .map_err(external)?;
                Ok::<_, DataFusionError>((name, batches))
            })
            .buffered(reads);
        while let Some((name, mut batches)) = files.try_next().await? {
            let mut file = MatchedFile::new(&inputs, &name)?;
            while let Some(rows) = batches.try_next().await.map_err(external)? {
                for batch in file
                    .read(rows, check.as_ref(), &schema, Some(limit - sent))
                    .await?
                {
                    sent += batch.num_rows();
                    if tx.send(Ok(batch)).await.is_err() || sent == limit {
                        return Ok(());
                    }
                }
            }
        }
        return Ok(());
    }
    // Poll hydration alongside the next posting reads. Waiting for a full
    // window of matching files first stalls projections on sparse matches.
    let mut pending = plan
        .stream(inputs.data.store.as_ref(), &inputs.runs, names, keep, reads)
        .map_err(external)
        .map_ok(|file| {
            let inputs = Arc::clone(&inputs);
            let check = check.clone();
            let schema = Arc::clone(&schema);
            spawned(async move {
                MatchedFile::new(&inputs, &file.file)?
                    .read(file.rows, check.as_ref(), &schema, inputs.limit)
                    .await
            })
        })
        .try_buffered(hydrates);
    while let Some(batches) = pending.try_next().await? {
        for batch in batches {
            let batch = match inputs.limit {
                Some(limit) => batch.slice(0, batch.num_rows().min(limit - sent)),
                None => batch,
            };
            sent += batch.num_rows();
            if batch.num_rows() > 0 && tx.send(Ok(batch)).await.is_err() {
                return Ok(());
            }
            if inputs.limit == Some(sent) {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// One Vortex reader per file, shared by predicate and projection scans
/// across phrase batches. An index-only count never opens the data file.
struct MatchedFile<'a> {
    inputs: &'a MatchInputs,
    live: &'a LiveFile,
    opened: Option<VortexFile>,
}

impl<'a> MatchedFile<'a> {
    fn new(inputs: &'a MatchInputs, name: &str) -> Result<Self> {
        let live = inputs
            .live
            .get(name)
            .ok_or_else(|| invalid("Native text hit names a file the scan does not read"))?;
        Ok(Self {
            inputs,
            live,
            opened: None,
        })
    }

    /// The output rows of one file's matches. Apply row filters before trimming
    /// to the remaining limit, then read projected columns only for the survivors.
    async fn read(
        &mut self,
        mut rows: RoaringBitmap,
        check: Option<&RowCheck>,
        schema: &SchemaRef,
        remaining: Option<usize>,
    ) -> Result<Vec<RecordBatch>> {
        let inputs = self.inputs;
        if check.is_none() && schema.fields().is_empty() {
            let n = usize::try_from(rows.len()).map_err(external)?;
            return count_batches(
                schema,
                n.min(remaining.unwrap_or(usize::MAX)),
                inputs.output_batch_rows,
            )
            .collect();
        }
        let file = if let Some(file) = &self.opened {
            file
        } else {
            let file = inputs.data.open(&self.live.object).await?;
            // Check the whole file before a LIMIT can hide an invalid address.
            if file.row_count() != self.live.row_count {
                return Err(invalid(
                    "Native text Vortex row count disagrees with the manifest",
                ));
            }
            self.opened.insert(file)
        };
        if let Some(check) = check {
            rows = check.filter(&inputs.data, file, &rows, remaining).await?;
        } else if let Some(limit) = remaining {
            rows.remove_biggest(rows.len().saturating_sub(limit as u64));
        }
        let row_count = usize::try_from(rows.len()).map_err(external)?;
        if row_count == 0 {
            return Ok(Vec::new());
        }
        if schema.fields().is_empty() {
            return count_batches(schema, row_count, inputs.output_batch_rows).collect();
        }
        // A full projection (including GROUP BY keys) can pass the bitmap
        // directly to Vortex. For a limited scan retain the sparse index path.
        let selection = if remaining.is_some() {
            indexed_rows(&rows)?
        } else {
            Selection::IncludeRoaring(RoaringTreemap::from_bitmaps([(0, rows)]))
        };
        let mut batches = read_file_rows(&inputs.data, file, schema.fields(), selection)?;
        let mut output = Vec::new();
        let mut read = 0_usize;
        while let Some(batch) = batches.try_next().await? {
            read = read
                .checked_add(batch.num_rows())
                .ok_or_else(|| invalid("Native text row count overflow"))?;
            output.push(RecordBatch::try_new(
                Arc::clone(schema),
                batch.columns().to_vec(),
            )?);
        }
        if read != row_count {
            return Err(invalid("Native text hit points outside its Vortex file"));
        }
        Ok(output)
    }
}

impl RowCheck {
    /// The predicate sees only matched rows, in increasing physical order.
    /// Read its columns in Vortex batches until enough rows survive or the
    /// file is exhausted. NULL, like false, rejects a row.
    async fn filter(
        &self,
        data: &DataFiles,
        file: &VortexFile,
        rows: &RoaringBitmap,
        remaining: Option<usize>,
    ) -> Result<RoaringBitmap> {
        let selection =
            Selection::IncludeRoaring(RoaringTreemap::from_bitmaps([(0, rows.clone())]));
        let mut batches = read_file_rows(data, file, &self.fields, selection)?;
        let mut addresses = rows.iter();
        let mut selected = RoaringBitmap::new();
        let mut needed = remaining.unwrap_or(usize::MAX);
        let mut unread = usize::try_from(rows.len()).map_err(external)?;
        while let Some(batch) = batches.try_next().await? {
            let batch = RecordBatch::try_new_with_options(
                Arc::clone(&self.schema),
                batch.columns().to_vec(),
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )?;
            let mask = self
                .predicate
                .evaluate(&batch)?
                .into_array(batch.num_rows())?;
            let mask = mask
                .as_boolean_opt()
                .ok_or_else(|| invalid("Native text filter is not a boolean"))?;
            if mask.len() != batch.num_rows() {
                return Err(invalid("Native text filter row count mismatch"));
            }
            unread = unread
                .checked_sub(mask.len())
                .ok_or_else(|| invalid("Native text filter row count mismatch"))?;
            let survivors = addresses
                .by_ref()
                .take(mask.len())
                .zip(mask)
                .filter_map(|(row, keep)| (keep == Some(true)).then_some(row))
                .take(needed);
            let added = selected.append(survivors).map_err(external)?;
            needed -= usize::try_from(added).map_err(external)?;
            if needed == 0 {
                return Ok(selected);
            }
        }
        if unread != 0 {
            return Err(invalid("Native text hit points outside its Vortex file"));
        }
        Ok(selected)
    }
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
            let lengths = cayenne_text_search::decode_row_lengths(&lengths, file.row_count)
                .map_err(external)?;
            for (row, length) in (0_u64..).zip(lengths) {
                if live.deleted_rows.binary_search(&row).is_ok() {
                    continue;
                }
                sum = sum
                    .checked_add(length)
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

fn indexed_rows(rows: &RoaringBitmap) -> Result<Selection> {
    let indices = vortex::scan::strict_sorted_buffer::StrictSortedBuffer::try_new(
        vortex::buffer::Buffer::from_iter(rows.iter().map(u64::from)),
    )
    .map_err(external)?;
    Ok(Selection::IncludeByIndex(indices))
}

/// Read selected rows in physical order, touching only their Vortex segments.
fn read_file_rows(
    data: &DataFiles,
    file: &VortexFile,
    fields: &Fields,
    selection: Selection,
) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
    let session = data.format.session().clone();
    let projection = vortex::expr::pack(
        fields.iter().map(|field| {
            (
                field.name().clone(),
                vortex::expr::get_item(field.name().as_str(), vortex::expr::root()),
            )
        }),
        vortex::dtype::Nullability::NonNullable,
    );
    if selection.row_count_in_range(&(0..file.row_count())) != selection.row_count(file.row_count())
    {
        return Err(invalid("Native text hit points outside its Vortex file"));
    }
    let stream = file
        .scan()
        .map_err(external)?
        .with_projection(projection.bind(file.dtype()).map_err(external)?)
        .with_selection(selection)
        .into_array_stream()
        .map_err(external)?;
    let target = Field::new("", DataType::Struct(fields.clone()), false);
    Ok(stream
        .map(move |chunk| {
            let chunk = chunk.map_err(external)?;
            let mut execution = session.create_execution_ctx();
            let arrow_session = execution.session().clone();
            let array = arrow_session
                .arrow()
                .execute_arrow(chunk, Some(&target), &mut execution)
                .map_err(external)?;
            Ok(RecordBatch::from(array.as_struct().clone()))
        })
        .boxed())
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

struct PostingCount {
    headers: RunHeaderCache,
    column: String,
    config: TextSearchConfig,
}

async fn count_partition(
    inputs: &MatchInputs,
    schema: &SchemaRef,
    tx: tokio::sync::mpsc::Sender<Result<RecordBatch>>,
) -> Result<()> {
    let spec = inputs
        .posting_count
        .as_ref()
        .ok_or_else(|| invalid("Native text count requires a count plan"))?;
    let visible = visibility(&inputs.live);
    let rows = count_matches(
        inputs.data.store.as_ref(),
        &spec.headers,
        &inputs.runs,
        &Snapshot {
            files: &visible,
            total_field_bytes: 0,
        },
        &mut demo_analyzer(),
        &LocalTextQuery::Match.request(&inputs.text, &spec.column),
        &spec.config,
    )
    .await
    .map_err(external)?;
    for batch in count_batches(
        schema,
        usize::try_from(rows).map_err(external)?,
        inputs.output_batch_rows,
    ) {
        if tx.send(Ok(batch?)).await.is_err() {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array as _, ArrayRef, Int64Array, RecordBatch};

    use super::{LiveFile, ObjectMeta, files_failing_statistics};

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
        hits: &super::ScoredHits,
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
    fn text_search_hydration_keeps_score_order_across_files() {
        use super::ScoredHits;
        let hits = ScoredHits::new([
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
        let scores = hits.scores(1..3);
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
    fn output_rows_split_into_batches_of_at_most_the_batch_size() {
        assert_eq!(
            super::row_ranges(15_000, 8192).collect::<Vec<_>>(),
            [0..8192, 8192..15_000]
        );
        assert_eq!(super::row_ranges(0, 8192).count(), 0);
    }

    #[test]
    fn files_are_read_in_sort_key_order_with_unbounded_files_first() {
        use datafusion::common::ScalarValue;

        let bound = |value: i64| Some(ScalarValue::Int64(Some(value)));
        let files = || {
            vec![
                (bound(5), "b".to_owned()),
                (None, "x".to_owned()),
                (bound(9), "c".to_owned()),
                (bound(1), "a".to_owned()),
            ]
        };
        assert_eq!(&*super::sort_files(files(), true), ["x", "c", "b", "a"]);
        assert_eq!(&*super::sort_files(files(), false), ["x", "a", "b", "c"]);
    }
}
