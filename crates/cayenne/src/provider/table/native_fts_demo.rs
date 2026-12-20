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

use arrow::array::{AsArray, Float64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Fields, Int64Type, Schema, SchemaRef};
use async_trait::async_trait;
use cayenne_text_search::query::{FileVisibility, RunObject, SearchRequest, Snapshot, search};
use cayenne_text_search::{Header, object_path};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::file::OpenOptionsSessionExt;

use super::CayenneTableProvider;
use crate::full_text_index::{SIMPLE_ANALYZER, demo_analyzer};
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
    /// The file's object path in the table's store.
    location: Path,
    /// Its physical row count, from the manifest.
    row_count: u64,
    /// Its deleted physical row numbers, ascending.
    deleted: Vec<u64>,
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
                    location,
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
        Ok((live, manifest.runs))
    }

    async fn batches(&self, state: &dyn Session) -> Result<Vec<RecordBatch>> {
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
        let (live, runs) = self.live_files(&view, catalog, store).await?;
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
        let total_field_bytes = live_field_bytes(store.as_ref(), &runs, &visibility).await?;
        let hits = search(
            store.as_ref(),
            &runs,
            &Snapshot {
                files: &visibility,
                total_field_bytes,
            },
            &mut demo_analyzer(),
            &self.query.request(&self.text, &self.column),
        )
        .await
        .map_err(external)?;

        tracing::debug!(
            target: "cayenne::native_fts",
            dataset = table.table_name(),
            runs = runs.len(),
            hits = hits.len(),
            "Executed native Cayenne full-text search"
        );
        let schema = table.table_schema();
        let mut loaded = HashMap::new();
        let mut batches = Vec::with_capacity(hits.len());
        for hit in hits {
            let file = match loaded.entry(hit.file) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let location = &live
                        .get(entry.key().as_str())
                        .ok_or_else(|| {
                            invalid("Native text hit names a file the scan does not read")
                        })?
                        .location;
                    let rows = read_file(table, store, location, schema.fields()).await?;
                    entry.insert(rows)
                }
            };
            let mut row = usize::try_from(hit.row).map_err(external)?;
            let batch = file
                .iter()
                .find(|batch| {
                    if row < batch.num_rows() {
                        true
                    } else {
                        row -= batch.num_rows();
                        false
                    }
                })
                .ok_or_else(|| invalid("Native text hit points outside its Vortex file"))?;
            let mut columns = batch.slice(row, 1).columns().to_vec();
            if self.query.include_score() {
                columns.push(Arc::new(Float64Array::from(vec![f64::from(hit.score)])));
            }
            batches.push(RecordBatch::try_new(Arc::clone(&self.schema), columns)?);
        }
        drop(view);
        Ok(batches)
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

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(MemorySourceConfig::try_new_exec(
            &[self.batches(state).await?],
            self.schema(),
            projection.cloned(),
        )?)
    }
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
        let prefix = store.get_range(&run.path, 0..16).await.map_err(external)?;
        let size = Header::byte_len(&prefix, run.size_bytes).map_err(external)?;
        let bytes = store
            .get_range(&run.path, 0..size)
            .await
            .map_err(external)?;
        let header = Header::decode(&bytes, run.size_bytes).map_err(external)?;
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
