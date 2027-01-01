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

//! A query-local index over the acknowledged suffix. Rank it together with
//! the published files so BM25 weights, limits and phrase matches see one
//! corpus. A replica never writes files or waits for another instance to commit.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use async_trait::async_trait;
use cayenne_text_search::query::RunObject;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use futures::{StreamExt, stream::BoxStream};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};

use super::{CayenneTableProvider, LiveFile, RowExpiry, external, invalid};
use crate::provider::held_rows::HeldWrite;

#[derive(Debug)]
pub(super) struct HeldIndex {
    files: Arc<dyn ObjectStore>,
    run: InMemory,
    path: Path,
    pub(super) batches: BTreeMap<Path, RecordBatch>,
    // Keep the held batches and the encoded index charged until the scan drops.
    _writes: Vec<Arc<HeldWrite>>,
    _memory: MemoryReservation,
}

impl HeldIndex {
    pub(super) async fn prepare(
        table: &Arc<CayenneTableProvider>,
        writes: Vec<Arc<HeldWrite>>,
        files: Arc<dyn ObjectStore>,
        live: &mut BTreeMap<String, LiveFile>,
        runs: &mut Vec<RunObject>,
    ) -> Result<Option<Arc<Self>>> {
        if writes.is_empty() {
            return Ok(None);
        }
        let table = Arc::clone(table);
        let Some((batches, index, memory, writes)) = tokio::task::spawn_blocking(move || {
            let expiry = RowExpiry::of(&table)?;
            let mut batches = BTreeMap::new();
            for (position, write) in writes.iter().enumerate() {
                let adapted = table
                    .adapt_inlined_batches_to_live_schema(write.batches.clone())
                    .map_err(external)?;
                for (i, mut batch) in adapted.into_iter().enumerate() {
                    if let Some(expiry) = &expiry {
                        let times = batch.project(&[expiry.column])?;
                        let keep = expiry.keep.evaluate(&times)?.into_array(batch.num_rows())?;
                        let mask = keep.as_boolean_opt().ok_or_else(|| {
                            invalid("Native text retention filter is not a boolean")
                        })?;
                        batch = arrow::compute::filter_record_batch(&batch, mask)?;
                    }
                    if batch.num_rows() > 0 {
                        batches.insert(
                            Path::from(format!("ingest-wal/{position:020}/{i:020}")),
                            batch,
                        );
                    }
                }
            }
            if batches.is_empty() {
                return Ok::<_, DataFusionError>(None);
            }
            let config = table.full_text_write().ok_or_else(|| {
                invalid("Native text search requires the dataset's index configuration")
            })?;
            let (index, memory) = crate::full_text_index::encode_held(
                config,
                &batches,
                &table.context.runtime_env().memory_pool,
            )
            .map_err(crate::full_text_index::FullTextError::into_datafusion_error)?;
            Ok(Some((batches, index, memory, writes)))
        })
        .await
        .map_err(external)??
        else {
            return Ok(None);
        };
        for (location, batch) in &batches {
            let file = LiveFile {
                object: ObjectMeta {
                    location: location.clone(),
                    last_modified: chrono::DateTime::UNIX_EPOCH,
                    size: 0,
                    e_tag: None,
                    version: None,
                },
                row_count: batch.num_rows() as u64,
                deleted: Vec::new(),
                statistics: None,
            };
            if live.insert(location.to_string(), file).is_some() {
                return Err(invalid("Duplicate data file in native text search"));
            }
        }
        // Use a content-derived key since the header cache outlives a query.
        let path = Path::from(format!("ingest-wal/{}", index.run_name()));
        let run = InMemory::new();
        let size_bytes = index.bytes.len() as u64;
        run.put(&path, index.bytes.into()).await.map_err(external)?;
        runs.push(RunObject {
            path: path.clone(),
            size_bytes,
        });
        Ok(Some(Arc::new(Self {
            files,
            run,
            path,
            batches,
            _memory: memory,
            _writes: writes,
        })))
    }

    fn store(&self, location: &Path) -> &dyn ObjectStore {
        if location == &self.path {
            &self.run
        } else {
            self.files.as_ref()
        }
    }
}

impl std::fmt::Display for HeldIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Cayenne query index")
    }
}

fn unsupported() -> object_store::Error {
    object_store::Error::NotSupported {
        source: "A query index only supports reading named runs".into(),
    }
}

#[async_trait]
impl ObjectStore for HeldIndex {
    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.store(location).get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.store(location).get_ranges(location, ranges).await
    }

    async fn put_opts(
        &self,
        _: &Path,
        _: object_store::PutPayload,
        _: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        Err(unsupported())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        Err(unsupported())
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations.map(|_| Err(unsupported())).boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        futures::stream::once(async { Err(unsupported()) }).boxed()
    }

    async fn list_with_delimiter(
        &self,
        _: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        Err(unsupported())
    }

    async fn copy_opts(
        &self,
        _: &Path,
        _: &Path,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        Err(unsupported())
    }
}
