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
use datafusion::common::stats::Precision;
use datafusion::datasource::TableType;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt};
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

/// One full-text run of a scan view's native index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CapturedRun {
    name: String,
    size_bytes: u64,
}

/// The runs of a [`CapturedTextIndex`], by name, compared by content.
pub(super) type TextRunsKey = Arc<[CapturedRun]>;

/// The native full-text runs and the manifest row counts of a scan view's
/// files, captured with those files under the same fence and from the same
/// catalog state. Only a scan view's capture makes one, so a search reads no
/// run or row count other than its view's.
pub(super) struct CapturedTextIndex {
    runs: TextRunsKey,
    /// Each file's physical row count, by the name its manifest row gives it.
    row_counts: HashMap<String, i64>,
}

impl CapturedTextIndex {
    pub(super) fn runs_key(&self) -> TextRunsKey {
        Arc::clone(&self.runs)
    }
}

impl CayenneTableProvider {
    /// The column configured with the local native search analyzer.
    #[must_use]
    pub fn local_text_search_column(&self) -> Option<&str> {
        Some(self.native_text_index()?.column().name)
    }

    fn native_text_index(&self) -> Option<&crate::full_text_index::FullTextWrite> {
        self.full_text_write
            .as_deref()
            .filter(|index| index.column().analyzer == SIMPLE_ANALYZER)
    }

    /// The native text index of the current snapshot `current_snapshot_id` and
    /// of the `protected` snapshots, for a scan view. The caller holds
    /// `listing_fence.read()` and, on a replica, reads in the scope of the
    /// catalog state it follows, as for the files of those snapshots.
    pub(super) async fn capture_text_index(
        &self,
        current_snapshot_id: &str,
        protected: &HashMap<String, i64>,
    ) -> Result<Option<Arc<CapturedTextIndex>>> {
        let Some(index) = self.native_text_index() else {
            return Ok(None);
        };
        let Some(catalog) = self
            .catalog()
            .as_any()
            .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
        else {
            return Ok(None);
        };
        let mut snapshot_ids = Vec::with_capacity(protected.len() + 1);
        snapshot_ids.push(current_snapshot_id);
        snapshot_ids.extend(protected.keys().map(String::as_str));
        let captured = catalog
            .local_text_snapshot(self.table_id(), &snapshot_ids, &index.column().index_key())
            .await
            .map_err(external)?;
        let mut runs: Vec<CapturedRun> = captured
            .runs
            .into_iter()
            .map(|run| CapturedRun {
                name: run.run_name,
                size_bytes: run.size_bytes,
            })
            .collect();
        runs.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(Some(Arc::new(CapturedTextIndex {
            runs: runs.into(),
            row_counts: captured.row_counts,
        })))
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
        let index = self.native_text_index().ok_or_else(|| {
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
    meta: ObjectMeta,
    /// Its physical row count, from the manifest.
    row_count: u64,
    /// Its deleted physical row numbers, ascending.
    deleted: Vec<u64>,
}

impl NativeTextQuery {
    /// The files of `view`, by the name the index runs and the manifest give
    /// them, with the rows of each that a scan hides. Leaves out a file whose
    /// every row is past the retention period.
    ///
    /// They are the files an ordinary scan of the view plans from: the
    /// current snapshot and every protected snapshot, captured together with
    /// their position deletes, the key tombstones and `text`, and pinned by
    /// the view.
    async fn live_files(
        &self,
        view: &super::ScanView,
        text: &CapturedTextIndex,
        store: &Arc<dyn ObjectStore>,
    ) -> Result<BTreeMap<String, LiveFile>> {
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
        let row_counts = &text.row_counts;

        let expiry = RowExpiry::of(table)?;
        let mut live = BTreeMap::new();
        for (files, rule) in captured {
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
                    meta: file.object_meta.clone(),
                    row_count,
                    deleted,
                };
                if live.insert(name, file).is_some() {
                    return Err(invalid(
                        "Native text search found one data file in two snapshots of a scan",
                    ));
                }
            }
        }
        Ok(live)
    }

    async fn batches(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
    ) -> Result<Vec<RecordBatch>> {
        let table = &self.table;
        let store = &table.require_object_store().map_err(external)?.store;
        // The view pins the files it captured until it is dropped, after the
        // hits are read back.
        let (reuse, confirm_head) = table.prepare_scan(state, &[]).await?;
        let view = table
            .scan_view_for_query(state, reuse, confirm_head)
            .await?;
        if table.data_in_object_native_location() {
            table.ensure_publication_outcome_known().map_err(external)?;
        }
        let read_deadline = table.query_read_deadline();
        #[cfg(test)]
        {
            let hook = table.test_post_scan_view_selection_hook.lock().take();
            if let Some(hook) = hook {
                hook().await;
            }
        }
        // Every object of the view is read through `store`, which starts no
        // read past the deadline; a read that fails past it reports the
        // deadline, as a scan does.
        let guard = &view.raw.scan_guard;
        let store = match &read_deadline {
            Some(deadline) if deadline.passed_for(guard) => return Err(deadline.error()),
            Some(deadline) => deadline.limit_store(Arc::clone(store), Arc::clone(guard)),
            None => Arc::clone(store),
        };
        match (
            self.read_view(state, projection, filters, &view, &store)
                .await,
            &read_deadline,
        ) {
            (Err(_), Some(deadline)) if deadline.passed_for(guard) => Err(deadline.error()),
            (batches, _) => batches,
        }
    }

    /// The output rows of this query over the files, runs and row counts
    /// `view` captured, every object read through `store`.
    async fn read_view(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        view: &super::ScanView,
        store: &Arc<dyn ObjectStore>,
    ) -> Result<Vec<RecordBatch>> {
        let table = &self.table;
        let text = view
            .raw
            .text_index
            .as_deref()
            .ok_or_else(|| invalid("Native text search needs the object-native catalog"))?;
        let live = self.live_files(view, text, store).await?;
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
        let runs: Vec<_> = text
            .runs
            .iter()
            .map(|run| RunObject {
                path: object_path(&root, &self.index_key, &run.name),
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
            // Unordered and unscored: rows that fail a filter can go before any other column is
            // read. DataFusion applies the filters again above this scan.
            LocalTextQuery::Match => self.filter_hits(state, store, &live, hits, filters).await?,
            LocalTextQuery::Search { .. } => hits,
        };
        self.hydrate(store, &live, &hits, projection).await
    }

    /// The hits whose rows pass `filters`, evaluated on only the columns the filters name,
    /// read for the hit rows. Keeps every hit when the filters cannot be evaluated here.
    async fn filter_hits(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        live: &BTreeMap<String, LiveFile>,
        hits: Vec<(String, u64, Option<f32>)>,
        filters: &[Expr],
    ) -> Result<Vec<(String, u64, Option<f32>)>> {
        let Some(predicate) = datafusion::logical_expr::utils::conjunction(filters.iter().cloned())
        else {
            return Ok(hits);
        };
        if hits.is_empty() {
            return Ok(hits);
        }
        let table_schema = self.table.table_schema();
        let mut fields = Vec::new();
        for column in predicate.column_refs() {
            match table_schema.field_with_name(&column.name) {
                Ok(field) => fields.push(Arc::new(field.clone())),
                Err(_) => return Ok(hits),
            }
        }
        fields.sort_by(|a, b| a.name().cmp(b.name()));
        fields.dedup_by(|a, b| a.name() == b.name());
        let fields = Fields::from(fields);
        let filter_schema = Arc::new(Schema::new(fields.clone()));
        let Ok(df_schema) = datafusion::common::DFSchema::try_from(filter_schema.as_ref().clone())
        else {
            return Ok(hits);
        };
        let Ok(physical) = state.create_physical_expr(predicate, &df_schema) else {
            return Ok(hits);
        };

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
            let meta = live
                .get(&name)
                .ok_or_else(|| invalid("Native text hit names a file the scan does not read"))?
                .meta
                .clone();
            reads.push((name, meta, rows));
        }
        let kept: Vec<Vec<(String, u64, Option<f32>)>> = futures::stream::iter(reads)
            .map(|(name, meta, rows)| {
                let table = Arc::clone(&self.table);
                let store = Arc::clone(store);
                let fields = fields.clone();
                let schema = Arc::clone(&filter_schema);
                let physical = Arc::clone(&physical);
                async move {
                    let batches = read_file_rows(&table, &store, &meta, &fields, &rows).await?;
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
            .buffered(self.config.hydrate_concurrency.get())
            .try_collect()
            .await?;
        Ok(kept.into_iter().flatten().collect())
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
            let meta = live
                .get(*name)
                .ok_or_else(|| invalid("Native text hit names a file the scan does not read"))?
                .meta
                .clone();
            reads.push(((*name).to_owned(), meta, rows.clone()));
        }
        let files: Vec<(String, RecordBatch)> = futures::stream::iter(reads)
            .map(|(name, meta, rows)| {
                let table = Arc::clone(&self.table);
                let store = Arc::clone(store);
                let fields = fields.clone();
                async move {
                    let batches = read_file_rows(&table, &store, &meta, &fields, &rows).await?;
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

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let projected = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => self.schema(),
        };
        Ok(MemorySourceConfig::try_new_exec(
            &[self.batches(state, projection, filters).await?],
            projected,
            None,
        )?)
    }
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
    table: &CayenneTableProvider,
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
    fields: &Fields,
    rows: &[u64],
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
