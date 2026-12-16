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

//! Local single-snapshot native FTS adapter for the live runtime demo.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{AsArray, Float64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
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

use super::{CayenneTableProvider, SnapshotScanRef};
use crate::full_text_index::{SIMPLE_ANALYZER, demo_analyzer};

#[derive(Debug)]
struct NativeTextQuery {
    table: Arc<CayenneTableProvider>,
    index_key: String,
    column: String,
    text: String,
    limit: Option<usize>,
    include_score: bool,
    schema: SchemaRef,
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
        let config = self
            .full_text_write
            .as_ref()
            .map(|config| config.column())
            .filter(|config| config.analyzer == SIMPLE_ANALYZER)
            .ok_or_else(|| {
                DataFusionError::Plan("This table has no native text index".to_owned())
            })?;
        let schema = self.table_schema();
        let schema = if include_score {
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
            limit,
            include_score,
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

impl NativeTextQuery {
    async fn batches(&self) -> Result<Vec<RecordBatch>> {
        let table = &self.table;
        let table_id = table.table_id();
        let catalog = table
            .catalog()
            .as_any()
            .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
            .ok_or_else(|| invalid("Native text demo needs the object-native catalog"))?;
        let (root, files, runs, _pin) = {
            let _fence = table.listing_fence.read().await;
            let snapshot_id = table.get_current_snapshot_id();
            let snapshot = catalog
                .local_text_snapshot(table_id, &snapshot_id)
                .await
                .map_err(external)?;
            let root = table
                .data_files_prefix(&snapshot_id)
                .map_err(external)?
                .ok_or_else(|| invalid("Native text demo needs object-native file storage"))?;
            let pin =
                SnapshotScanRef::new(Arc::clone(&table.snapshot_scan_refs), vec![snapshot_id]);
            (root, snapshot.files, snapshot.runs, pin)
        };
        let store = &table.require_object_store().map_err(external)?.store;
        let visibility = files
            .into_iter()
            .map(|file| {
                let row_count = u64::try_from(file.row_count).map_err(external)?;
                Ok((
                    file.file_path,
                    FileVisibility {
                        row_count,
                        deleted_rows: &[],
                    },
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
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
            &SearchRequest::new(&self.text, &self.column, self.limit.unwrap_or(usize::MAX)),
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
        let mut loaded = HashMap::new();
        let mut batches = Vec::with_capacity(hits.len());
        for hit in hits {
            let file = match loaded.entry(hit.file) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let path = root.clone().join(entry.key().as_str());
                    let rows = read_file(table, store, &path).await?;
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
            if self.include_score {
                columns.push(Arc::new(Float64Array::from(vec![f64::from(hit.score)])));
            }
            batches.push(RecordBatch::try_new(Arc::clone(&self.schema), columns)?);
        }
        Ok(batches)
    }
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
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(MemorySourceConfig::try_new_exec(
            &[self.batches().await?],
            self.schema(),
            projection.cloned(),
        )?)
    }
}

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
            for word in lengths.as_chunks::<8>().0 {
                let length = u64::from_le_bytes(*word);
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

async fn read_file(
    table: &CayenneTableProvider,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
) -> Result<Vec<RecordBatch>> {
    let session = table.context.file_format().session().clone();
    let file = session
        .open_options()
        .open_object_store(store, path.clone())
        .await
        .map_err(external)?;
    // Read only the table's columns: a refresh's files also carry trailing
    // columns the table schema does not name, such as each row's arrival.
    let schema = table.table_schema();
    let projection = vortex::expr::pack(
        schema.fields().iter().map(|field| {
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
    let target = Field::new(
        "",
        DataType::Struct(table.table_schema().fields().clone()),
        false,
    );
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
