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

//! [`MemoryVectorIndex`] — an in-memory, external-store [`VectorIndex`].
//!
//! Follows the same storage model as [`crate::index::s3_vectors::S3Vector`]:
//! `write()` embeds the search column and stores primary keys, metadata, and
//! embedding vectors in the index's own store — here, RAM — while
//! [`VectorIndex::list_table_provider`] and
//! [`crate::index::SearchIndex::query_table_provider`] expose the store
//! contents as `LogicalPlan`s. Nearest-neighbor search is brute-force exact
//! k-NN over the SIMD distance kernels in `runtime-datafusion-udfs`.

use std::{
    any::Any,
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use arrow::array::{ArrayRef, BooleanArray, RecordBatch};
use arrow::compute::filter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::{
    datasource::{DefaultTableSource, TableProvider},
    error::DataFusionError,
    logical_expr::LogicalPlan,
};
use datafusion_expr::{LogicalPlanBuilder, ScalarUDF};
use futures::future::try_join_all;
use itertools::Itertools;
use llms::embeddings::Embed;
use parking_lot::RwLock;
use snafu::{ResultExt, Snafu, ensure};
use spice_table::{GroupPruning, Index, WriteWindow};

use crate::index::{
    SearchIndex, VectorIndex, embedding_col,
    memory::{
        provider::{MemoryVectorListTable, MemoryVectorQueryTable},
        store::MemoryVectorStore,
    },
    write_util,
};
use crate::metadata::{MetadataColumn, MetadataColumns};

mod provider;
mod store;

#[derive(Snafu, Debug)]
pub enum Error {
    #[snafu(transparent)]
    WriteUtil { source: write_util::Error },

    #[snafu(display(
        "Failed to create vector index '{index}' (memory): dimension must be positive, got {dimension}."
    ))]
    InvalidDimension { index: String, dimension: i32 },

    #[snafu(display(
        "Failed to create vector index '{index}' (memory): at least one primary key field is required."
    ))]
    NoPrimaryKeyField { index: String },

    #[snafu(display(
        "Cannot write to '{index}' index, as provided data has mismatch lengths. Embedding column '{column}' has {embedding_rows} rows, whilst the primary key has {primary_key_rows} rows."
    ))]
    LengthMismatch {
        index: String,
        column: String,
        embedding_rows: usize,
        primary_key_rows: usize,
    },

    #[snafu(display("Cannot write to '{index}' index, data does not have column '{column}'."))]
    ColumnNotFound { index: String, column: String },

    #[snafu(display(
        "Cannot write to '{index}' index, an issue processing arrow records: {source}."
    ))]
    IssueWithArrowProcessing {
        index: String,
        source: arrow::error::ArrowError,
    },
}

/// The distance metric used to score stored vectors against a query vector.
///
/// Score conventions match the other vector indexes (higher is better):
/// `Cosine` scores with cosine similarity, `L2` with negated Euclidean
/// distance, and `Dot` with the raw inner product.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MemoryDistanceMetric {
    #[default]
    Cosine,
    L2,
    Dot,
}

impl TryFrom<&str> for MemoryDistanceMetric {
    type Error = String;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value.trim().to_ascii_lowercase().as_str() {
            "cosine" => Ok(Self::Cosine),
            "l2" | "l2_norm" | "euclidean" | "l2sq" => Ok(Self::L2),
            "ip" | "inner_product" | "dot" | "dot_product" | "max_inner_product" => Ok(Self::Dot),
            other => Err(format!(
                "Invalid memory vector distance metric '{other}'. Expected one of: cosine | l2 | dot."
            )),
        }
    }
}

/// An in-memory, external-store [`VectorIndex`] with brute-force exact k-NN.
///
/// - `write()` embeds the search column via the held [`Embed`] model and
///   upserts rows (keyed by formatted primary key — a re-written key replaces
///   the stored row) into an Arrow-native in-RAM store.
/// - [`VectorIndex::list_table_provider`] enumerates the store; the plan reads
///   the store lazily at scan time, so rows written after plan construction
///   are visible.
/// - [`SearchIndex::query_table_provider`] embeds the query lazily at scan
///   time and scores every stored row with SIMD distance kernels, ordered by
///   descending [`SEARCH_SCORE_COLUMN_NAME`].
#[derive(Debug, Clone)]
pub struct MemoryVectorIndex {
    embedded_column: String,
    primary_key: Vec<Field>,
    metadata_columns: MetadataColumns,
    embedder: Arc<dyn Embed>,
    embed_udf: Arc<ScalarUDF>,
    model_name: String,
    dimension: i32,
    metric: MemoryDistanceMetric,
    store: Arc<RwLock<MemoryVectorStore>>,
    /// Set by [`Index::replica_has_no_stream`]: every write is a replay of the committed
    /// acceleration, so a vector the writer already saved in the row is reused rather than
    /// embedded again.
    replica: Arc<AtomicBool>,
}

impl MemoryVectorIndex {
    /// Create an empty index.
    ///
    /// `dimension` must match the vectors produced by `embedder`.
    /// `query_scoring` is used to build query-time scoring plans.
    /// Any metadata column named like the embedding column is ignored
    /// (the embedding column is always stored).
    pub fn try_new(
        embedded_column: String,
        primary_key: Vec<Field>,
        metadata_columns: MetadataColumns,
        embedder: Arc<dyn Embed>,
        embed_udf: Arc<ScalarUDF>,
        model_name: String,
        metric: MemoryDistanceMetric,
    ) -> Result<Self, Error> {
        let dimension = embedder.size();
        ensure!(
            dimension > 0,
            InvalidDimensionSnafu {
                index: INDEX_NAME.to_string(),
                dimension,
            }
        );
        ensure!(
            !primary_key.is_empty(),
            NoPrimaryKeyFieldSnafu {
                index: INDEX_NAME.to_string(),
            }
        );
        let stored_schema =
            stored_schema(&embedded_column, &primary_key, &metadata_columns, dimension);
        Ok(Self {
            embedded_column,
            primary_key,
            metadata_columns,
            embedder,
            embed_udf,
            model_name,
            dimension,
            metric,
            store: Arc::new(RwLock::new(MemoryVectorStore::new(stored_schema))),
            replica: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Project the write-output batch down to the stored schema, dropping
    /// rows that cannot be indexed (null primary key, or a null/invalid
    /// embedding). Returns the filtered batch, its formatted keys, and the keys
    /// whose row was dropped and so must not keep an earlier entry in the store
    /// (see [`write_util::keys_to_evict`]).
    fn batch_for_store(
        &self,
        output: &RecordBatch,
        primary_keys: &[Option<String>],
        embedding_vectors: &[Option<Vec<f32>>],
    ) -> Result<(RecordBatch, Vec<String>, Vec<String>), Error> {
        // Per row: the key this row would be stored under and what the write did with it,
        // or `None` for a row no write can address. In batch order, because the eviction
        // decision is which row *decides* a repeated key.
        let mut rows: Vec<Option<(&str, write_util::RowOutcome)>> =
            Vec::with_capacity(primary_keys.len());
        for (key, vector) in primary_keys.iter().zip(embedding_vectors.iter()) {
            rows.push(match (key, vector) {
                (Some(key), Some(vector)) => {
                    // A vector with no defined direction would corrupt similarity scores —
                    // skip it, and evict whatever the key already holds.
                    if let Some(rejection) = write_util::classify_vector(vector) {
                        let reason = rejection.reason();
                        tracing::warn!(
                            "Skipping record '{key}' for memory vector index '{INDEX_NAME}': {reason}. Any vector already stored for this record is removed, so it is not returned at its previous value"
                        );
                        Some((key.as_str(), write_util::RowOutcome::Rejected))
                    } else {
                        Some((key.as_str(), write_util::RowOutcome::Indexed))
                    }
                }
                (None, _) => {
                    // No key to address an earlier entry with, so there is
                    // nothing this write can evict.
                    tracing::warn!(
                        "Skipping a record for memory vector index '{INDEX_NAME}': the primary key is NULL"
                    );
                    None
                }
                // NULL/empty search text — nothing to index, and an entry
                // stored under this key from an earlier text must go with it.
                (Some(key), None) => Some((key.as_str(), write_util::RowOutcome::Rejected)),
            });
        }

        let evicted = write_util::keys_to_evict(rows.iter().flatten().copied());
        let evicted_keys: HashSet<&str> = evicted.iter().map(String::as_str).collect();
        let deciding_rows: HashMap<&str, usize> = rows
            .iter()
            .enumerate()
            .filter_map(|(position, row)| row.as_ref().map(|(key, _)| (*key, position)))
            .collect();

        // An indexable row is still dropped when a later row of the same batch decided its
        // key against it: `upsert` deletes `evicted` and then stores this batch, so keeping
        // the row here would write the stale entry straight back over its own eviction.
        // Only the key's deciding row is stored: `upsert` deletes a key's earlier entries
        // once and then appends every row it is given.
        let mut keys = Vec::with_capacity(rows.len());
        let mask: BooleanArray = rows
            .iter()
            .enumerate()
            .map(|(position, row)| {
                let Some((key, write_util::RowOutcome::Indexed)) = row else {
                    return Some(false);
                };
                if evicted_keys.contains(key) || deciding_rows.get(key) != Some(&position) {
                    return Some(false);
                }
                keys.push((*key).to_string());
                Some(true)
            })
            .collect();

        let output_schema = output.schema();
        let target_schema = Arc::clone(&self.store.read().stored_schema);
        let mut columns = Vec::with_capacity(target_schema.fields().len());
        for field in target_schema.fields() {
            let Some((idx, _)) = output_schema.column_with_name(field.name()) else {
                return ColumnNotFoundSnafu {
                    index: INDEX_NAME.to_string(),
                    column: field.name().clone(),
                }
                .fail();
            };
            let filtered: ArrayRef =
                filter(output.column(idx), &mask).context(IssueWithArrowProcessingSnafu {
                    index: INDEX_NAME.to_string(),
                })?;
            columns.push(filtered);
        }
        let batch = RecordBatch::try_new(target_schema, columns).context(
            IssueWithArrowProcessingSnafu {
                index: INDEX_NAME.to_string(),
            },
        )?;
        Ok((batch, keys, evicted))
    }
}

static INDEX_NAME: &str = "memory_vector_index";

/// Build the stored schema: primary-key fields + metadata fields + the
/// embedding column, alphabetically sorted by name (the order
/// `VectorScanTableProvider` and the index's `write()` output use).
fn stored_schema(
    embedded_column: &str,
    primary_key: &[Field],
    metadata_columns: &MetadataColumns,
    dimension: i32,
) -> SchemaRef {
    let embedding_column_name = embedding_col(embedded_column);
    let fields = primary_key
        .iter()
        .map(|f| Arc::new(f.clone()))
        .chain(
            metadata_columns
                .iter()
                .filter(|c| c.name() != embedding_column_name)
                .map(MetadataColumn::field),
        )
        .chain(std::iter::once(Arc::new(Field::new(
            &embedding_column_name,
            DataType::FixedSizeList(
                Arc::new(Field::new_list_field(DataType::Float32, false)),
                dimension,
            ),
            true,
        ))))
        .sorted_by(|a, b| a.name().cmp(b.name()))
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

#[async_trait]
impl Index for MemoryVectorIndex {
    // A replacing window still swaps its staged vectors in at `on_write_complete`, after
    // the table publishes; any other write lands in the rows readers already see.
    async fn prepare_publish(
        &self,
    ) -> datafusion::error::Result<Option<Box<dyn spice_table::PreparedPublication>>> {
        Ok(None)
    }

    fn publication(&self, window: spice_table::WriteWindow) -> spice_table::IndexPublication {
        // A replacing window is staged and swapped in at `on_write_complete`; any other
        // write lands in the rows readers already see.
        if window == WriteWindow::ReplaceAll {
            spice_table::IndexPublication::AfterInputEnds
        } else {
            spice_table::IndexPublication::AsItWrites
        }
    }
    fn name(&self) -> &'static str {
        INDEX_NAME
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn required_columns(&self) -> Vec<String> {
        let mut columns: Vec<_> = self
            .primary_key
            .iter()
            .map(arrow_schema::Field::name)
            .cloned()
            .collect();
        columns.push(self.embedded_column.clone());
        columns.extend(
            self.metadata_columns
                .iter()
                .filter(|c| c.name() != embedding_col(&self.embedded_column))
                .map(|c| c.name().to_string()),
        );
        columns
    }

    async fn compute_index(
        &self,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, DataFusionError> {
        let futs = batches
            .into_iter()
            .map(|rb| async { self.write(rb).await.map_err(DataFusionError::External) });
        try_join_all(futs).await
    }

    /// Empty the store on a CDC truncate. The default [`Index::truncate`] is a
    /// no-op (co-located indexes clear with the table); this index keeps its own
    /// store, so it must empty it. An empty replace window swaps the live contents
    /// for nothing, clearing the store in one visible step.
    async fn truncate(&self) -> Result<(), DataFusionError> {
        let mut store = self.store.write();
        store.begin_replace_window();
        store.commit_replace_window();
        Ok(())
    }

    async fn delete_by_keys(&self, keys: RecordBatch) -> Result<(), DataFusionError> {
        let key_strings =
            write_util::extract_and_format_primary_key(INDEX_NAME, &self.primary_key, &keys)
                .map_err(|e| DataFusionError::External(Box::new(*e)))?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>();

        self.store.write().delete_by_keys(&key_strings)
    }

    async fn delete_group_remainder(
        &self,
        group_columns: &[String],
        members: RecordBatch,
    ) -> Result<(), DataFusionError> {
        let member_keys =
            write_util::extract_and_format_primary_key(INDEX_NAME, &self.primary_key, &members)
                .map_err(|e| DataFusionError::External(Box::new(*e)))?;
        let member_keys: HashSet<&str> = member_keys.iter().flatten().map(String::as_str).collect();

        self.store
            .write()
            .delete_group_remainder(group_columns, &members, &member_keys)
    }

    fn group_pruning(&self) -> GroupPruning {
        GroupPruning::Complete
    }

    /// Entries live in this index's own store, not in the accelerated table row, so a
    /// replacing write has to clear them: it removes a row by not re-sending it, which
    /// neither [`Index::compute_index`] nor [`Index::delete_by_keys`] can observe.
    ///
    /// The clear is staged rather than applied. The store is process-local, so the whole
    /// window can be built alongside the current contents and swapped in at
    /// [`Index::on_write_complete`] — a query during the refresh reads the previous
    /// contents, never a half-rebuilt index, and a refresh that fails leaves them in place.
    async fn on_write_start(&self, window: WriteWindow) -> Result<(), DataFusionError> {
        let mut store = self.store.write();
        match window {
            WriteWindow::ReplaceAll => store.begin_replace_window(),
            // An append has to land in the rows readers already see. A replace window whose
            // terminators never ran leaves the store staging, so without this the append would
            // be staged too and the `on_write_complete` that follows it would publish that
            // staged set as the whole index — dropping every row the abandoned window had
            // not re-sent. Discarding is a no-op in the usual case of no window open.
            WriteWindow::Append | WriteWindow::Rebuild => store.abandon_replace_window(),
        }
        Ok(())
    }

    async fn on_write_complete(&self) -> Result<(), DataFusionError> {
        self.store.write().commit_replace_window();
        Ok(())
    }

    async fn on_write_failed(&self) -> Result<(), DataFusionError> {
        self.store.write().abandon_replace_window();
        Ok(())
    }

    // `write_start_failure_is_fatal` / `write_complete_failure_is_fatal` are deliberately left
    // at their `false` default even though the tantivy index overrides both for its own staged
    // window. All three callbacks above are infallible — the store is a lock away, with no I/O —
    // so there is no failure of this index's for either flag to classify. Returning `true`
    // anyway would not be inert: `CompoundVectorIndex` ORs the flags across its halves, so it
    // would promote the *other* half's best-effort failure (an Elasticsearch `refresh_interval`
    // override that could not be applied, a `_forcemerge` that failed) into one that fails the
    // whole write.

    fn follows_committed_accelerator(&self) -> bool {
        // Vectors live in this process's store, not in the acceleration the replica already
        // follows. A replica never runs refresh, so it has to replay the committed table into
        // this index and again when that table changes. Co-located embeddings (`NativeVectorIndex`)
        // stay at the default: they are columns of the table.
        true
    }

    fn replica_has_no_stream(&self) {
        self.replica.store(true, Ordering::Release);
    }
}

#[async_trait]
impl SearchIndex for MemoryVectorIndex {
    fn search_column(&self) -> String {
        self.embedded_column.clone()
    }

    fn primary_fields(&self) -> Vec<Field> {
        self.primary_key.clone()
    }

    async fn write(
        &self,
        record: RecordBatch,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        let Some((embedded_column_idx, _)) = record
            .schema()
            .column_with_name(self.embedded_column.as_str())
        else {
            tracing::warn!(
                "Cannot write to '{INDEX_NAME}' index, data does not have column '{}'.",
                self.embedded_column
            );
            return Ok(record);
        };

        // All awaits happen before the store lock is taken (the lock is
        // synchronous and must never be held across an await).
        let saved = if self.replica.load(Ordering::Acquire) {
            write_util::saved_embeddings(
                &record,
                embedded_column_idx,
                &self.embedded_column,
                self.dimension,
            )
        } else {
            None
        };
        let embedding_vectors = match saved {
            Some(vectors) => vectors,
            None => {
                write_util::embed_column(&record, embedded_column_idx, Arc::clone(&self.embedder))
                    .await
                    .map_err(Error::from)?
            }
        };
        let primary_keys =
            write_util::extract_and_format_primary_key(INDEX_NAME, &self.primary_key, &record)
                .map_err(|e| Error::from(*e))?;

        ensure!(
            primary_keys.len() == embedding_vectors.len(),
            LengthMismatchSnafu {
                index: INDEX_NAME.to_string(),
                column: self.embedded_column.clone(),
                embedding_rows: embedding_vectors.len(),
                primary_key_rows: primary_keys.len(),
            }
        );

        let updated = write_util::update_embedding_column_in_batch(
            &record,
            &self.embedded_column,
            &embedding_vectors,
            self.dimension,
        )
        .map_err(|e| Error::from(*e))?;

        // Because of limitations of `DFSchema::logically_equivalent_names_and_types` and its
        // use in `MemTable`, this must be in the same order as outputted by
        // `VectorScanTableProvider`.
        let output =
            write_util::sort_columns_alphabetically(updated).map_err(|e| Error::from(*e))?;

        let (store_batch, keys, evicted) =
            self.batch_for_store(&output, &primary_keys, &embedding_vectors)?;
        self.store.write().upsert(store_batch, keys, &evicted)?;

        Ok(output)
    }

    fn as_vector_index(self: Arc<Self>) -> Option<Arc<dyn VectorIndex>> {
        Some(self as Arc<dyn VectorIndex>)
    }

    fn query_table_provider(&self, query: &str) -> Result<Arc<LogicalPlan>, DataFusionError> {
        Ok(LogicalPlanBuilder::scan(
            "tbl",
            Arc::new(DefaultTableSource::new(
                Arc::new(MemoryVectorQueryTable::new(
                    INDEX_NAME.to_string(),
                    Arc::clone(&self.store),
                    Arc::clone(&self.embed_udf),
                    self.model_name.clone(),
                    query.to_string(),
                    self.metric,
                    embedding_col(&self.embedded_column),
                )) as Arc<dyn TableProvider>,
            )),
            None,
        )?
        .build()?
        .into())
    }
}

impl VectorIndex for MemoryVectorIndex {
    fn dimension(&self) -> i32 {
        self.dimension
    }

    fn list_table_provider(&self) -> Result<LogicalPlan, DataFusionError> {
        LogicalPlanBuilder::scan(
            "tbl",
            Arc::new(DefaultTableSource::new(
                Arc::new(MemoryVectorListTable::new(Arc::clone(&self.store)))
                    as Arc<dyn TableProvider>,
            )),
            None,
        )?
        .build()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::chunking::{CHUNKED_INDEX_CHUNK_KEY, ChunkedSearchIndex, DelimChunker};
    use arrow::array::{Int64Array, StringArray, UInt64Array};
    use datafusion_expr::{Volatility, create_udf};
    use llms::embeddings::EmbeddingInput;

    const DIM: i32 = 3;

    /// Deterministic, model-free embedder: maps a string to a vector derived from its bytes.
    #[derive(Debug)]
    struct ByteEmbed;

    fn byte_vector(text: &str) -> Vec<f32> {
        if let Some(shape) = unindexable_shape(text) {
            return shape;
        }
        let dim = usize::try_from(DIM).expect("DIM is positive");
        let mut vector = vec![0.0_f32; dim];
        for (i, b) in text.bytes().enumerate() {
            vector[i % dim] += f32::from(b) / 255.0;
        }
        vector
    }

    #[async_trait]
    impl Embed for ByteEmbed {
        async fn embed(
            &self,
            input: EmbeddingInput,
        ) -> llms::embeddings::Result<std::sync::Arc<Vec<Vec<f32>>>> {
            match input {
                EmbeddingInput::String(s) => Ok(std::sync::Arc::new(vec![byte_vector(&s)])),
                EmbeddingInput::StringArray(v) => Ok(std::sync::Arc::new(
                    v.iter().map(|s| byte_vector(s)).collect(),
                )),
                _ => Ok(std::sync::Arc::new(vec![])),
            }
        }

        fn size(&self) -> i32 {
            DIM
        }
    }

    /// These tests never execute a query plan, so the query-time `embed(text, model)` UDF is
    /// only needed to construct the index.
    fn embed_udf() -> Arc<ScalarUDF> {
        Arc::new(create_udf(
            "embed",
            vec![DataType::Utf8, DataType::Utf8],
            DataType::List(Arc::new(Field::new_list_field(DataType::Float32, true))),
            Volatility::Volatile,
            Arc::new(|_args| {
                Err(DataFusionError::Execution(
                    "the memory index tests do not execute query plans".to_string(),
                ))
            }),
        ))
    }

    /// Text that embeds to the `n`th shape of [`write_util::unindexable_shapes`], so a row
    /// can carry one through the real embed -> classify -> store path.
    fn unindexable_text(n: usize) -> String {
        format!("\u{1}shape:{n}")
    }

    /// Resolve [`unindexable_text`] back to its vector, so the fixture cannot cover a
    /// narrower set than the classifier's own test does.
    fn unindexable_shape(text: &str) -> Option<Vec<f32>> {
        let n: usize = text.strip_prefix("\u{1}shape:")?.parse().ok()?;
        let dim = usize::try_from(DIM).expect("DIM is positive");
        write_util::unindexable_shapes(dim)
            .into_iter()
            .nth(n)
            .map(|(_, vector, _)| vector)
    }

    fn memory_index() -> MemoryVectorIndex {
        MemoryVectorIndex::try_new(
            "content".to_string(),
            vec![Field::new("id", DataType::Int64, false)],
            MetadataColumns::none(),
            Arc::new(ByteEmbed),
            embed_udf(),
            "model_name".to_string(),
            MemoryDistanceMetric::Cosine,
        )
        .expect("valid memory index")
    }

    /// One row per id, with `content` derived from the id so each row embeds distinctly.
    fn batch(ids: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("content", DataType::Utf8, false),
        ]));
        let contents: Vec<String> = ids.iter().map(|id| format!("row {id}")).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(contents)),
            ],
        )
        .expect("valid test batch")
    }

    /// The ids a query would find in the index, in ascending order.
    fn indexed_ids(index: &MemoryVectorIndex) -> Vec<i64> {
        let mut ids: Vec<i64> = index
            .store
            .read()
            .batches()
            .iter()
            .flat_map(|b| {
                let (idx, _) = b
                    .schema()
                    .column_with_name("id")
                    .expect("the stored schema carries the primary key");
                b.column(idx)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64")
                    .values()
                    .to_vec()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    async fn write_window(index: &MemoryVectorIndex, window: WriteWindow, ids: &[i64]) {
        index
            .on_write_start(window)
            .await
            .expect("the write window opens");
        index
            .compute_index(vec![batch(ids)])
            .await
            .expect("the rows are indexed");
        index
            .on_write_complete()
            .await
            .expect("the write window closes");
    }

    /// A batch whose `content` is given per row, so a row can carry text that embeds to a
    /// vector the write rejects, or no text at all.
    fn batch_with_contents(ids: &[i64], contents: &[Option<&str>]) -> RecordBatch {
        assert_eq!(ids.len(), contents.len(), "one content per id");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("content", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(contents.to_vec())),
            ],
        )
        .expect("valid test batch")
    }

    async fn write_batch(index: &MemoryVectorIndex, record: RecordBatch) {
        index
            .compute_index(vec![record])
            .await
            .expect("the rows are indexed");
    }

    /// `\0` embeds to an all-zero vector under [`ByteEmbed`] (`0 / 255.0` per component),
    /// which is exactly what the write path rejects as having no defined direction.
    const REJECTED_TEXT: &str = "\0";

    #[tokio::test]
    async fn the_rejected_text_fixture_really_is_rejected() {
        assert!(
            byte_vector(REJECTED_TEXT)
                .iter()
                .all(|&v| v == 0.0 || v.is_nan()),
            "the rewrite tests below are vacuous unless this text embeds to a rejected vector"
        );
    }

    /// Regression test for #13504. A row rewritten from indexable text to text whose
    /// embedding the write rejects was dropped from the write but left in the store, so
    /// vector search kept returning it at the vector its *previous* text produced — while
    /// the write's own log line said the row was not indexed.
    #[tokio::test]
    async fn a_rewrite_to_a_rejected_embedding_removes_the_previous_vector() {
        let index = memory_index();
        write_batch(&index, batch(&[1, 2, 3])).await;
        assert_eq!(indexed_ids(&index), vec![1, 2, 3]);

        write_batch(&index, batch_with_contents(&[2], &[Some(REJECTED_TEXT)])).await;

        assert_eq!(
            indexed_ids(&index),
            vec![1, 3],
            "the write reported row 2 as not indexed, so no vector for it may remain searchable"
        );
    }

    /// The same mechanism reached through the other arm: a row whose search text becomes
    /// NULL produces no embedding at all, and the entry its previous text stored must go
    /// with it rather than stay searchable under the old value.
    #[tokio::test]
    async fn a_rewrite_to_null_text_removes_the_previous_vector() {
        let index = memory_index();
        write_batch(&index, batch(&[1, 2, 3])).await;

        write_batch(&index, batch_with_contents(&[2], &[None])).await;

        assert_eq!(indexed_ids(&index), vec![1, 3]);
    }

    /// The eviction must not reach beyond the rows the write rejected.
    #[tokio::test]
    async fn a_rejected_row_does_not_evict_the_rows_written_beside_it() {
        let index = memory_index();
        write_batch(&index, batch(&[1, 2, 3])).await;

        write_batch(
            &index,
            batch_with_contents(
                &[1, 2, 3],
                &[Some("one"), Some(REJECTED_TEXT), Some("three")],
            ),
        )
        .await;

        assert_eq!(
            indexed_ids(&index),
            vec![1, 3],
            "only the rejected row leaves the index; its neighbours are rewritten as usual"
        );
    }

    /// A first write for a key that is rejected has nothing to evict, and must not disturb
    /// the rest of the index.
    #[tokio::test]
    async fn a_first_write_that_is_rejected_leaves_the_index_untouched() {
        let index = memory_index();
        write_batch(&index, batch(&[1, 3])).await;

        write_batch(&index, batch_with_contents(&[2], &[Some(REJECTED_TEXT)])).await;

        assert_eq!(indexed_ids(&index), vec![1, 3]);
    }

    /// The regression test. A `refresh_mode: full` refresh removes a row by not re-sending
    /// it — it announces no deletion — so before this fix the index kept a vector for row 2
    /// and searches went on returning it after `SELECT` had stopped.
    #[tokio::test]
    async fn a_full_refresh_drops_entries_for_rows_it_did_not_resend() {
        let index = memory_index();
        write_window(&index, WriteWindow::Append, &[1, 2, 3]).await;
        assert_eq!(indexed_ids(&index), vec![1, 2, 3]);

        write_window(&index, WriteWindow::ReplaceAll, &[1, 3]).await;

        assert_eq!(
            indexed_ids(&index),
            vec![1, 3],
            "a replacing write reproduces the whole table, so a row it does not carry is a \
             row the source dropped"
        );
    }

    /// The clear is staged, not applied: the window is built alongside the current contents
    /// so a search during the refresh is served the previous rows rather than a partially
    /// rebuilt index.
    #[tokio::test]
    async fn rows_stay_readable_while_a_full_refresh_rebuilds_them() {
        let index = memory_index();
        write_window(&index, WriteWindow::Append, &[1, 2, 3]).await;

        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("the write window opens");
        index
            .compute_index(vec![batch(&[4])])
            .await
            .expect("the rows are indexed");

        assert_eq!(
            indexed_ids(&index),
            vec![1, 2, 3],
            "an uncommitted refresh must not be visible, in whole or in part"
        );

        index
            .on_write_complete()
            .await
            .expect("the write window closes");
        assert_eq!(indexed_ids(&index), vec![4]);
    }

    /// A refresh that fails partway leaves the index exactly as it was, rather than serving
    /// whatever fraction of the new contents had arrived.
    #[tokio::test]
    async fn a_failed_full_refresh_leaves_the_previous_rows_in_place() {
        let index = memory_index();
        write_window(&index, WriteWindow::Append, &[1, 2, 3]).await;

        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("the write window opens");
        index
            .compute_index(vec![batch(&[9])])
            .await
            .expect("the rows are indexed");
        index
            .on_write_failed()
            .await
            .expect("the write window is abandoned");

        assert_eq!(indexed_ids(&index), vec![1, 2, 3]);
    }

    /// An append adds to what the index holds. Clearing on this window would drop every row
    /// the append did not happen to carry — the failure the `WriteWindow` distinction exists
    /// to avoid, and the one a CDC change batch would hit.
    #[tokio::test]
    async fn an_append_keeps_the_rows_it_does_not_resend() {
        let index = memory_index();
        write_window(&index, WriteWindow::Append, &[1, 2]).await;

        write_window(&index, WriteWindow::Append, &[3]).await;

        assert_eq!(indexed_ids(&index), vec![1, 2, 3]);
    }

    /// A write that never opened a window at all — the CDC path, which the sink lifecycle
    /// does not wrap — keeps writing straight into the readable rows.
    #[tokio::test]
    async fn a_write_outside_any_window_lands_in_the_readable_rows() {
        let index = memory_index();
        index
            .compute_index(vec![batch(&[1, 2])])
            .await
            .expect("the rows are indexed");

        assert_eq!(indexed_ids(&index), vec![1, 2]);
    }

    /// A refresh abandoned without either terminator running — a cancelled refresh, a
    /// restart — must not have its rows swept into the next one's commit.
    #[tokio::test]
    async fn an_abandoned_window_does_not_leak_into_the_next_one() {
        let index = memory_index();
        write_window(&index, WriteWindow::Append, &[1]).await;

        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("the write window opens");
        index
            .compute_index(vec![batch(&[7])])
            .await
            .expect("the rows are indexed");

        // No `on_write_complete` / `on_write_failed`; the next refresh simply starts.
        write_window(&index, WriteWindow::ReplaceAll, &[2]).await;

        assert_eq!(
            indexed_ids(&index),
            vec![2],
            "row 7 belonged to a refresh that never completed"
        );
    }

    /// The same abandoned window, followed by an append rather than another refresh. The
    /// append has to land in the rows readers see: staged into the window the cancelled
    /// refresh left open, its `on_write_complete` would publish that staged set as the
    /// entire index and drop every row the abandoned refresh had not re-sent.
    #[tokio::test]
    async fn an_abandoned_window_does_not_capture_the_next_append() {
        let index = memory_index();
        write_window(&index, WriteWindow::Append, &[1, 2]).await;

        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("the write window opens");
        index
            .compute_index(vec![batch(&[7])])
            .await
            .expect("the rows are indexed");

        // No `on_write_complete` / `on_write_failed`; an append simply follows.
        write_window(&index, WriteWindow::Append, &[3]).await;

        assert_eq!(
            indexed_ids(&index),
            vec![1, 2, 3],
            "row 7 belonged to a refresh that never completed, and an append must not \
             replace the rows it did not carry"
        );
    }

    /// A delete arriving inside a replace window acts on the rows being staged, so the
    /// deleted row does not reappear when the window is published.
    #[tokio::test]
    async fn a_delete_inside_a_replace_window_applies_to_the_staged_rows() {
        let index = memory_index();
        write_window(&index, WriteWindow::Append, &[1, 2]).await;

        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("the write window opens");
        index
            .compute_index(vec![batch(&[1, 2, 3])])
            .await
            .expect("the rows are indexed");
        index
            .delete_by_keys(batch(&[2]))
            .await
            .expect("the delete applies");
        index
            .on_write_complete()
            .await
            .expect("the write window closes");

        assert_eq!(indexed_ids(&index), vec![1, 3]);
    }

    /// Regression test for #13848. One batch carries id=1 twice: an indexable row first,
    /// then the row that *decides* the key, whose text the write rejects. The table
    /// resolves a repeated key last-write-wins, so id=1's standing value is the rejected
    /// one; leaving the earlier row's vector searchable under that key would answer a
    /// search from text the same batch had already replaced.
    #[tokio::test]
    async fn a_repeated_key_whose_deciding_row_is_rejected_keeps_nothing_indexed() {
        let index = memory_index();
        write_batch(
            &index,
            batch_with_contents(
                &[1, 2, 1],
                &[Some("first"), Some("other"), Some(REJECTED_TEXT)],
            ),
        )
        .await;

        assert_eq!(
            indexed_ids(&index),
            vec![2],
            "id=1's deciding row was rejected, so no vector for it may remain searchable"
        );
        assert_eq!(
            stored_vector(&index, 1),
            None,
            "the vector of the text the same batch replaced is exactly what must not survive"
        );
    }

    /// Two indexable rows for one key in one batch (a source transaction that updates a row
    /// twice) leave one entry, the last row's, as the table keeps.
    #[tokio::test]
    async fn a_key_written_twice_in_one_batch_keeps_only_its_last_vector() {
        let index = memory_index();
        write_batch(
            &index,
            batch_with_contents(&[1, 2, 1], &[Some("first"), Some("other"), Some("last")]),
        )
        .await;

        assert_eq!(indexed_ids(&index), vec![1, 2]);
        assert_eq!(stored_vector(&index, 1), Some(byte_vector("last")));
    }

    /// The other direction: the key is rejected first and stored after, so the row that
    /// decides it is the one the write indexes and the key stays in the index.
    #[tokio::test]
    async fn a_repeated_key_stored_after_being_rejected_stays_indexed() {
        let index = memory_index();
        write_batch(
            &index,
            batch_with_contents(
                &[1, 2, 1],
                &[Some(REJECTED_TEXT), Some("other"), Some("last")],
            ),
        )
        .await;

        assert_eq!(indexed_ids(&index), vec![1, 2]);
        assert_eq!(
            stored_vector(&index, 1),
            Some(byte_vector("last")),
            "the deciding row is indexable, so the key keeps the vector that row produced"
        );
    }

    /// A key whose deciding row is rejected must not take an unrelated key's entry with it,
    /// including one written by an earlier batch.
    #[tokio::test]
    async fn evicting_a_superseded_key_leaves_its_neighbours_indexed() {
        let index = memory_index();
        write_batch(&index, batch(&[1, 2, 3])).await;

        write_batch(
            &index,
            batch_with_contents(&[2, 2], &[Some("rewritten"), Some(REJECTED_TEXT)]),
        )
        .await;

        assert_eq!(indexed_ids(&index), vec![1, 3]);
    }

    /// The vector the store currently holds for `id`, if any.
    fn stored_vector(index: &MemoryVectorIndex, id: i64) -> Option<Vec<f32>> {
        use arrow::array::{Array, FixedSizeListArray, Float32Array};
        let store = index.store.read();
        for b in store.batches() {
            let (id_idx, _) = b
                .schema()
                .column_with_name("id")
                .expect("the stored schema carries the primary key");
            let (vec_idx, _) = b
                .schema()
                .column_with_name("content_embedding")
                .expect("the stored schema carries the embedding column");
            let ids = b
                .column(id_idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id is Int64");
            let vectors = b
                .column(vec_idx)
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .expect("the embedding column is a FixedSizeList");
            for row in 0..b.num_rows() {
                if ids.value(row) == id && !vectors.is_null(row) {
                    let values = vectors.value(row);
                    return Some(
                        values
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .expect("embeddings are Float32")
                            .values()
                            .to_vec(),
                    );
                }
            }
        }
        None
    }

    /// A memory index shaped as the inner index of a [`ChunkedSearchIndex`]: keyed by the
    /// source row's `id` plus the chunk id, one stored row per chunk.
    fn chunked_memory_index() -> Arc<MemoryVectorIndex> {
        Arc::new(
            MemoryVectorIndex::try_new(
                "content".to_string(),
                ChunkedSearchIndex::augment_primary_key(vec![Field::new(
                    "id",
                    DataType::Int64,
                    false,
                )]),
                MetadataColumns::none(),
                Arc::new(ByteEmbed),
                embed_udf(),
                "model_name".to_string(),
                MemoryDistanceMetric::Cosine,
            )
            .expect("valid memory index"),
        )
    }

    /// The chunk ids the store holds for source row `id`, ascending.
    fn stored_chunk_ids(index: &MemoryVectorIndex, id: i64) -> Vec<u64> {
        let store = index.store.read();
        let mut chunk_ids = Vec::new();
        for b in store.batches() {
            let ids = b
                .column_by_name("id")
                .expect("the stored schema carries the base key")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id is Int64");
            let chunks = b
                .column_by_name(CHUNKED_INDEX_CHUNK_KEY)
                .expect("the stored schema carries the chunk id")
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("the chunk id is UInt64");
            for row in 0..b.num_rows() {
                if ids.value(row) == id {
                    chunk_ids.push(chunks.value(row));
                }
            }
        }
        chunk_ids.sort_unstable();
        chunk_ids
    }

    /// Source rows as the chunking layer receives them: the base key and the text to chunk.
    fn content_rows(rows: &[(i64, &str)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("content", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|(_, text)| *text).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("valid test batch")
    }

    /// A row rewritten to text that chunks into *fewer* pieces than before names only the chunk
    /// ids it still produces, so the upsert in the store overwrites those and leaves every
    /// higher chunk id from the superseded text in place — the row stays searchable by a word
    /// its current text does not contain.
    ///
    /// Regression test for #13717, over the real memory index rather than a test double: the
    /// chunking layer has to tell the store which chunks of the row survive, and the store has
    /// to drop the rest of that row's group.
    #[tokio::test]
    async fn a_chunked_index_drops_the_chunks_a_shorter_text_no_longer_produces() {
        let inner = chunked_memory_index();
        let idx = ChunkedSearchIndex::new(
            Arc::clone(&inner) as Arc<dyn SearchIndex>,
            Arc::new(DelimChunker { delim: ' ' }),
        );

        idx.write(content_rows(&[(1, "aaa bbb"), (2, "ddd eee")]))
            .await
            .expect("the first write lands");
        assert_eq!(stored_chunk_ids(&inner, 1), vec![0, 1]);
        assert_eq!(stored_chunk_ids(&inner, 2), vec![0, 1]);

        idx.write(content_rows(&[(1, "ccc")]))
            .await
            .expect("the rewrite lands");

        assert_eq!(
            stored_chunk_ids(&inner, 1),
            vec![0],
            "the chunk 'bbb' produced goes with the text that produced it"
        );
        assert_eq!(
            stored_chunk_ids(&inner, 2),
            vec![0, 1],
            "a row the write did not touch keeps every chunk"
        );
    }

    /// Regression test for #13872. One batch carries id=1 twice and the row that *decides*
    /// it embeds to a vector the index cannot use. Before the shared classifier, only the
    /// all-zero / all-NaN shapes were a rejection here, so a partially non-finite deciding
    /// row evicted nothing: search kept answering id=1 at the vector its previous text
    /// produced, and the unusable vector was stored beside it.
    #[tokio::test]
    async fn every_unindexable_shape_evicts_its_key_and_stores_nothing() {
        let dim = usize::try_from(DIM).expect("DIM is positive");
        for (n, (name, _, _)) in write_util::unindexable_shapes(dim).into_iter().enumerate() {
            let index = memory_index();
            let deciding = unindexable_text(n);
            write_batch(
                &index,
                batch_with_contents(
                    &[1, 2, 1],
                    &[Some("first"), Some("other"), Some(deciding.as_str())],
                ),
            )
            .await;

            assert_eq!(
                indexed_ids(&index),
                vec![2],
                "id=1's deciding row embeds to a {name} vector, so no vector for it may \
                 remain searchable"
            );
            assert_eq!(
                stored_vector(&index, 1),
                None,
                "the vector of the text the same batch replaced is exactly what must not \
                 survive"
            );
        }
    }

    /// The fixture is only meaningful if the sentinel texts really embed to the shapes the
    /// classifier rejects — otherwise the guard above passes for the wrong reason.
    #[test]
    fn the_unindexable_fixture_really_embeds_to_a_rejected_vector() {
        let dim = usize::try_from(DIM).expect("DIM is positive");
        for (n, (name, vector, expected)) in
            write_util::unindexable_shapes(dim).into_iter().enumerate()
        {
            let embedded = byte_vector(&unindexable_text(n));
            // `total_cmp` rather than `==`, so `NaN` compares equal to itself and the two
            // vectors are held to the bit patterns they actually carry. Lengths first,
            // because `zip` would otherwise pass a prefix off as the whole shape.
            assert_eq!(embedded.len(), vector.len());
            assert!(
                embedded
                    .iter()
                    .zip(vector.iter())
                    .all(|(a, b)| a.total_cmp(b) == std::cmp::Ordering::Equal),
                "the sentinel text for {name} must embed to that shape"
            );
            assert_eq!(write_util::classify_vector(&embedded), Some(expected));
        }
    }

    /// [`ByteEmbed`] that counts its calls, so a test can tell a reused vector from a new one.
    #[derive(Debug, Default)]
    struct CountingEmbed(std::sync::atomic::AtomicUsize);

    #[async_trait]
    impl Embed for CountingEmbed {
        async fn embed(
            &self,
            input: EmbeddingInput,
        ) -> llms::embeddings::Result<std::sync::Arc<Vec<Vec<f32>>>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            ByteEmbed.embed(input).await
        }

        fn size(&self) -> i32 {
            DIM
        }
    }

    fn counting_index(embedder: &Arc<CountingEmbed>) -> MemoryVectorIndex {
        MemoryVectorIndex::try_new(
            "content".to_string(),
            vec![Field::new("id", DataType::Int64, false)],
            MetadataColumns::none(),
            Arc::clone(embedder) as Arc<dyn Embed>,
            embed_udf(),
            "model_name".to_string(),
            MemoryDistanceMetric::Cosine,
        )
        .expect("valid memory index")
    }

    /// A replica replays committed rows that already carry the writer's `content_embedding`,
    /// so it stores those vectors without calling the model.
    #[tokio::test]
    async fn a_replica_reuses_saved_vectors_instead_of_embedding_again() {
        let committed = memory_index()
            .write(batch(&[1, 2, 3]))
            .await
            .expect("writer embeds");

        let embedder = Arc::new(CountingEmbed::default());
        let replica = counting_index(&embedder);
        replica.replica_has_no_stream();
        let replayed = replica
            .write(committed.clone())
            .await
            .expect("replica replays");

        assert_eq!(embedder.0.load(Ordering::SeqCst), 0, "no model call");
        assert_eq!(indexed_ids(&replica), vec![1, 2, 3]);
        assert_eq!(
            replayed
                .column_by_name("content_embedding")
                .map(|c| c.to_data()),
            committed
                .column_by_name("content_embedding")
                .map(|c| c.to_data()),
            "the replica stores exactly the writer's vectors"
        );
    }

    /// Without a saved vector for every row with text, the replica embeds as the writer does.
    #[tokio::test]
    async fn a_replica_embeds_rows_that_carry_no_saved_vector() {
        let embedder = Arc::new(CountingEmbed::default());
        let replica = counting_index(&embedder);
        replica.replica_has_no_stream();
        replica.write(batch(&[4, 5])).await.expect("replica embeds");
        assert_eq!(embedder.0.load(Ordering::SeqCst), 1);
        assert_eq!(indexed_ids(&replica), vec![4, 5]);
    }

    /// Off a replica a saved vector is not trusted: the writer embeds the text again.
    #[tokio::test]
    async fn a_writer_embeds_even_when_the_batch_carries_vectors() {
        let committed = memory_index()
            .write(batch(&[6]))
            .await
            .expect("writer embeds");
        let embedder = Arc::new(CountingEmbed::default());
        counting_index(&embedder)
            .write(committed)
            .await
            .expect("writer embeds");
        assert_eq!(embedder.0.load(Ordering::SeqCst), 1);
    }

    fn counting_chunked_memory_index(embedder: &Arc<CountingEmbed>) -> Arc<MemoryVectorIndex> {
        Arc::new(
            MemoryVectorIndex::try_new(
                "content".to_string(),
                ChunkedSearchIndex::augment_primary_key(vec![Field::new(
                    "id",
                    DataType::Int64,
                    false,
                )]),
                MetadataColumns::none(),
                Arc::clone(embedder) as Arc<dyn Embed>,
                embed_udf(),
                "model_name".to_string(),
                MemoryDistanceMetric::Cosine,
            )
            .expect("valid memory index"),
        )
    }

    /// A chunked replica passes each committed chunk vector through to the memory index, so a
    /// replay stores every chunk without calling the model.
    #[tokio::test]
    async fn a_chunked_replica_reuses_saved_chunk_vectors() {
        let writer = ChunkedSearchIndex::new(
            chunked_memory_index() as Arc<dyn SearchIndex>,
            Arc::new(DelimChunker { delim: ' ' }),
        );
        let committed = writer
            .write(content_rows(&[(1, "aaa bbb"), (2, "ddd eee fff")]))
            .await
            .expect("the writer embeds every chunk");
        assert!(committed.column_by_name("content_embedding").is_some());

        let embedder = Arc::new(CountingEmbed::default());
        let inner = counting_chunked_memory_index(&embedder);
        let replica = ChunkedSearchIndex::new(
            Arc::clone(&inner) as Arc<dyn SearchIndex>,
            Arc::new(DelimChunker { delim: ' ' }),
        );
        replica.replica_has_no_stream();
        replica.write(committed).await.expect("the replica replays");

        assert_eq!(embedder.0.load(Ordering::SeqCst), 0, "no model call");
        assert_eq!(stored_chunk_ids(&inner, 1), vec![0, 1]);
        assert_eq!(stored_chunk_ids(&inner, 2), vec![0, 1, 2]);
    }

    /// A chunked replica follows a writer refresh the way the replica follower drives it: each
    /// committed state is replayed in a `ReplaceAll` window through the `Index` lifecycle. The
    /// second replay drops the row the writer deleted, keeps only the chunks the rewritten row
    /// still has, adds the inserted row, and never calls the model.
    #[tokio::test]
    async fn a_chunked_replica_follows_a_writer_refresh_without_the_model() {
        let writer = ChunkedSearchIndex::new(
            chunked_memory_index() as Arc<dyn SearchIndex>,
            Arc::new(DelimChunker { delim: ' ' }),
        );
        let first = writer
            .write(content_rows(&[(1, "aaa bbb"), (2, "ddd eee fff")]))
            .await
            .expect("the writer embeds every chunk");
        let refreshed = writer
            .write(content_rows(&[(2, "ddd eee"), (3, "ggg")]))
            .await
            .expect("the writer embeds the refreshed rows");

        let embedder = Arc::new(CountingEmbed::default());
        let inner = counting_chunked_memory_index(&embedder);
        let replica = ChunkedSearchIndex::new(
            Arc::clone(&inner) as Arc<dyn SearchIndex>,
            Arc::new(DelimChunker { delim: ' ' }),
        );
        replica.replica_has_no_stream();

        for committed in [first, refreshed] {
            Index::on_write_start(&replica, WriteWindow::ReplaceAll)
                .await
                .expect("the replace window opens");
            Index::compute_index(&replica, vec![committed])
                .await
                .expect("the replica replays the committed rows");
            Index::on_write_complete(&replica)
                .await
                .expect("the replace window commits");
        }

        assert_eq!(embedder.0.load(Ordering::SeqCst), 0, "no model call");
        assert_eq!(stored_chunk_ids(&inner, 1), Vec::<u64>::new());
        assert_eq!(stored_chunk_ids(&inner, 2), vec![0, 1]);
        assert_eq!(stored_chunk_ids(&inner, 3), vec![0]);
    }

    /// Off a replica the chunked index drops incoming vectors and embeds every chunk.
    #[tokio::test]
    async fn a_chunked_writer_embeds_even_when_the_batch_carries_vectors() {
        let writer = ChunkedSearchIndex::new(
            chunked_memory_index() as Arc<dyn SearchIndex>,
            Arc::new(DelimChunker { delim: ' ' }),
        );
        let committed = writer
            .write(content_rows(&[(1, "aaa bbb")]))
            .await
            .expect("the writer embeds every chunk");

        let embedder = Arc::new(CountingEmbed::default());
        let inner = counting_chunked_memory_index(&embedder);
        let second = ChunkedSearchIndex::new(
            Arc::clone(&inner) as Arc<dyn SearchIndex>,
            Arc::new(DelimChunker { delim: ' ' }),
        );
        second.write(committed).await.expect("the write embeds");
        assert_eq!(embedder.0.load(Ordering::SeqCst), 1);
    }
}
