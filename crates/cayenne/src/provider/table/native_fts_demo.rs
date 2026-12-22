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
    FileVisibility, RunHeaderCache, RunObject, SearchRequest, Snapshot, matches, search,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Statistics;
use datafusion::datasource::TableType;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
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
    /// The file's object path in the table's store.
    location: Path,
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
                    location,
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
        let store = &table.require_object_store().map_err(external)?.store;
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
        // (file, physical row, score) per hit, in output order.
        let hits: Vec<(String, u64, Option<f32>)> = match self.query {
            LocalTextQuery::Search { .. } => {
                let total_field_bytes =
                    live_field_bytes(store.as_ref(), run_headers, &runs, &visibility).await?;
                let request = self.query.request(&self.text, &self.column);
                search(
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
                .map(|hit| (hit.file, hit.row, Some(hit.score)))
                .collect()
            }
            LocalTextQuery::Match => {
                // Matching needs no field lengths: they only feed BM25.
                let request = self.query.request(&self.text, &self.column);
                matches(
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
                .map_err(external)?
                .into_iter()
                .map(|hit| (hit.file, hit.row, None))
                .collect()
            }
        };

        tracing::debug!(
            target: "cayenne::native_fts",
            dataset = table.table_name(),
            runs = runs.len(),
            hits = hits.len(),
            "Executed native Cayenne full-text search"
        );
        let hits = match self.query {
            // Unordered and unscored: rows that fail a filter go before any other column is
            // read, and once `limit` rows pass, the rest are not read.
            LocalTextQuery::Match => {
                let mut hits = self
                    .filter_hits(state, store, &live, hits, filters, limit)
                    .await?;
                if let Some(limit) = limit {
                    hits.truncate(limit);
                }
                hits
            }
            LocalTextQuery::Search { .. } => hits,
        };
        let batches = self.hydrate(store, &live, &hits, projection).await?;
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
        store: &Arc<dyn ObjectStore>,
        live: &BTreeMap<String, LiveFile>,
        hits: Vec<(String, u64, Option<f32>)>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Vec<(String, u64, Option<f32>)>> {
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

        // Hits are in file and row order: one read per file, of the filter columns only.
        let mut groups: Vec<(String, Vec<u64>)> = Vec::new();
        for (file, row, _) in &hits {
            match groups.last_mut() {
                Some((name, rows)) if name == file => rows.push(*row),
                _ => groups.push((file.clone(), vec![*row])),
            }
        }
        let mut reads = Vec::with_capacity(groups.len());
        for (name, rows) in groups {
            let location = live
                .get(&name)
                .ok_or_else(|| invalid("Native text hit names a file the scan does not read"))?
                .location
                .clone();
            reads.push((name, location, rows));
        }
        let mut files = futures::stream::iter(reads)
            .map(|(name, location, rows)| {
                let table = Arc::clone(&self.table);
                let store = Arc::clone(store);
                let fields = fields.clone();
                let schema = Arc::clone(&filter_schema);
                let physical = Arc::clone(&physical);
                async move {
                    let batches = read_file_rows(&table, &store, &location, &fields, &rows).await?;
                    let batch = arrow::compute::concat_batches(&schema, &batches)?;
                    if batch.num_rows() != rows.len() {
                        return Err(invalid("Native text hit points outside its Vortex file"));
                    }
                    let mask = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
                    let mask = mask
                        .as_boolean_opt()
                        .ok_or_else(|| invalid("Native text filter is not a boolean"))?;
                    Ok::<_, DataFusionError>(
                        rows.into_iter()
                            .zip(mask.iter())
                            .filter(|(_, keep)| keep.unwrap_or(false))
                            .map(|(row, _)| (name.clone(), row, None))
                            .collect(),
                    )
                }
            })
            .buffered(self.config.hydrate_concurrency.get());
        let mut kept = Vec::new();
        while let Some(file) = files.try_next().await? {
            kept.extend::<Vec<_>>(file);
            if limit.is_some_and(|limit| kept.len() >= limit) {
                break;
            }
        }
        Ok(kept)
    }

    /// The output rows for `hits`, in `hits` order, with `projection` of [`Self::schema`].
    /// Reads only the projected table columns, and only the hit rows, of each file with a
    /// hit; reads no data file when no table column is projected.
    async fn hydrate(
        &self,
        store: &Arc<dyn ObjectStore>,
        live: &BTreeMap<String, LiveFile>,
        hits: &[(String, u64, Option<f32>)],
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

        let output_batch_rows = self.config.output_batch_rows.get();
        if table_columns.is_empty() {
            return (0..hits.len())
                .step_by(output_batch_rows)
                .map(|start| {
                    assemble(
                        Vec::new(),
                        start..(start + output_batch_rows).min(hits.len()),
                    )
                })
                .collect();
        }

        // Each file's hit rows, ascending and unique.
        let mut by_file: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
        for (file, row, _) in hits {
            by_file.entry(file.as_str()).or_default().push(*row);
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
            let location = live
                .get(*name)
                .ok_or_else(|| invalid("Native text hit names a file the scan does not read"))?
                .location
                .clone();
            reads.push(((*name).to_owned(), location, rows.clone()));
        }
        let files: Vec<(String, RecordBatch)> = futures::stream::iter(reads)
            .map(|(name, location, rows)| {
                let table = Arc::clone(&self.table);
                let store = Arc::clone(store);
                let fields = fields.clone();
                async move {
                    let batches = read_file_rows(&table, &store, &location, &fields, &rows).await?;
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
            // Hits are in file and row order: each file's rows are already the output.
            LocalTextQuery::Match => {
                let mut start = 0;
                files
                    .into_iter()
                    .map(|(_, batch)| {
                        let range = start..start + batch.num_rows();
                        start = range.end;
                        assemble(batch.columns().to_vec(), range)
                    })
                    .collect()
            }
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
                    let source = index_of[file.as_str()];
                    let position = by_file[file.as_str()]
                        .binary_search(row)
                        .map_err(|_| invalid("Native text hydration lost a row"))?;
                    order.push((source, position));
                }
                (0..hits.len())
                    .step_by(output_batch_rows)
                    .map(|start| {
                        let range = start..(start + output_batch_rows).min(hits.len());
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

/// The rows `rows` (physical, ascending, unique) of `fields` of the Vortex file at `path`,
/// in row order. Vortex reads only the segments that hold those rows.
async fn read_file_rows(
    table: &CayenneTableProvider,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    fields: &Fields,
    rows: &[u64],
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
            location: Path::from("f"),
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
}
