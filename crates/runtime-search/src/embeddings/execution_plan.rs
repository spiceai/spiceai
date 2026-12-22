/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

#![allow(clippy::missing_errors_doc)]

use arrow::array::{
    Array, ArrayRef, FixedSizeListArray, FixedSizeListBuilder, GenericListArray, LargeListArray,
    LargeStringArray, ListArray, OffsetSizeTrait, PrimitiveBuilder, RecordBatch, StringArray,
    StringViewArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Float32Type, Int32Type, SchemaRef};

use arrow::error::ArrowError;
use async_openai::types::embeddings::EmbeddingInput;
use async_stream::stream;
use chunking::Chunker;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    apply_expression_roots,
};
use futures::stream::{Stream, StreamExt};
use itertools::Itertools;
use llms::embeddings::Embed;
use rayon::prelude::*;
use snafu::ResultExt;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use super::{EmbeddingModelStore, VectorTarget};
use crate::udtf::{EmbeddingColumnConfig, EmbeddingInputMode};
use crate::{embedding_col, offset_col};

use rayon::ThreadPool;
use std::fmt;
use tokio::sync::RwLock;
use tokio::task;
use util::convert_string_arrow_to_iterator;

pub struct EmbeddingTableExec {
    projected_schema: SchemaRef,
    /// Rows `base_plan` returns that must not be embedded: those `predicate`
    /// rejects, and those beyond `limit` in each partition.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,

    base_plan: Arc<dyn ExecutionPlan>,

    embedded_columns: Arc<HashMap<String, EmbeddingColumnConfig>>,
    embedding_models: Arc<RwLock<EmbeddingModelStore>>,
}

impl std::fmt::Debug for EmbeddingTableExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "EmbeddingTable with columns {}, with inner={:#?}",
            self.embedded_columns.keys().join(", "),
            self.base_plan
        )
    }
}

impl DisplayAs for EmbeddingTableExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        write!(f, "EmbeddingTable: ")?;
        if let Some(predicate) = &self.predicate {
            write!(f, "predicate={predicate}, ")?;
        }
        if let Some(limit) = self.limit {
            write!(f, "limit={limit}, ")?;
        }
        write!(f, "inner={:?}", self.base_plan)
    }
}

impl ExecutionPlan for EmbeddingTableExec {
    fn name(&self) -> &'static str {
        "EmbeddingTableExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        self.base_plan
            .apply_expressions(f)?
            .visit_sibling(|| apply_expression_roots(&self.predicate, f))
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.base_plan.children()
    }

    /// `limit` bounds each partition, so under a limit every extra partition
    /// embeds up to `limit` rows the query discards, and a repartition beneath
    /// this plan would read the whole source before the limit stops it.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![self.limit.is_none(); self.children().len()]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            &Arc::clone(&self.projected_schema),
            self.predicate.clone(),
            self.limit,
            Arc::clone(&self.base_plan).replace_children(
                children,
                datafusion::physical_plan::ReplaceChildrenOptions::new(
                    datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
                ),
            )?,
            Arc::clone(&self.embedded_columns),
            Arc::clone(&self.embedding_models),
        )) as Arc<dyn ExecutionPlan>)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let s = self.base_plan.execute(partition, context)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            to_sendable_stream(
                s,
                self.predicate.clone(),
                self.limit,
                Arc::clone(&self.projected_schema),
                Arc::clone(&self.embedded_columns),
                Arc::clone(&self.embedding_models),
            ),
        )))
    }
}

/// All [`Self::embedded_columns`] must be in [`Self::projected_schema`].
impl EmbeddingTableExec {
    pub(crate) fn new(
        projected_schema: &SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
        base_plan: Arc<dyn ExecutionPlan>,
        embedded_columns: Arc<HashMap<String, EmbeddingColumnConfig>>,
        embedding_models: Arc<RwLock<EmbeddingModelStore>>,
    ) -> Self {
        Self {
            projected_schema: Arc::clone(projected_schema),
            predicate,
            limit,
            properties: Self::compute_properties(&base_plan, projected_schema),
            base_plan,
            embedded_columns,
            embedding_models,
        }
    }

    fn compute_properties(
        base_plan: &Arc<dyn ExecutionPlan>,
        projected_schema: &SchemaRef,
    ) -> Arc<PlanProperties> {
        let eq_properties = EquivalenceProperties::new(Arc::clone(projected_schema));
        let partitioning = base_plan.properties().partitioning.clone();
        let emission_type = base_plan.pipeline_behavior();
        let boundedness = base_plan.boundedness();
        Arc::new(PlanProperties::new(
            eq_properties,
            partitioning,
            emission_type,
            boundedness,
        ))
    }
}

fn to_sendable_stream(
    mut base_stream: SendableRecordBatchStream,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    projected_schema: SchemaRef,
    embedded_columns: Arc<HashMap<String, EmbeddingColumnConfig>>,
    embedding_models: Arc<RwLock<EmbeddingModelStore>>,
) -> impl Stream<Item = DataFusionResult<RecordBatch>> + 'static {
    stream! {
        let mut remaining = limit;
        while remaining != Some(0) {
            let Some(batch_result) = base_stream.next().await else {
                break;
            };
            let batch_result = batch_result.and_then(|batch| match &predicate {
                Some(predicate) => batch_filter(&batch, predicate),
                None => Ok(batch),
            });
            match batch_result {
                Ok(batch) => {
                    let batch = match remaining {
                        Some(rows) if batch.num_rows() > rows => batch.slice(0, rows),
                        _ => batch,
                    };
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    remaining = remaining.map(|rows| rows.saturating_sub(batch.num_rows()));
                    match compute_additional_embedding_columns(&batch, &embedded_columns, Arc::clone(&embedding_models)).await {
                        Ok(embeddings) => {

                            match construct_record_batch(
                                &batch,
                                &Arc::clone(&projected_schema),
                                &embeddings,
                            ) {
                                Ok(embedded_batch) => yield Ok(embedded_batch),
                                Err(e) => {
                                    tracing::debug!("Failed to construct record batch");
                                    yield Err(DataFusionError::ArrowError(Box::new(e), None))
                                },
                            }
                        }
                        Err(e) => {
                            tracing::debug!("Error when getting embedding columns: {:?}", e);
                            // The type is kept, so a refresh can tell an error that a
                            // retry cannot clear.
                            yield Err(DataFusionError::External(e));

                        },
                    }
                },
                Err(e) => {
                    tracing::debug!("Error in underlying base stream: {e:?}");
                    yield Err(e)
                },
            }
        }
    }
}

/// Construct a projected record batch by replacing base columns with generated
/// embedding columns when present.
///
/// # Errors
///
/// Returns an [`ArrowError`] if the projected schema and collected columns do
/// not form a valid [`RecordBatch`] (for example, when column lengths or types
/// are incompatible with the schema).
pub fn construct_record_batch<S: std::hash::BuildHasher>(
    batch: &RecordBatch,
    projected_schema: &SchemaRef,
    embedding_cols: &HashMap<String, ArrayRef, S>,
) -> Result<RecordBatch, ArrowError> {
    let cols: Vec<ArrayRef> = projected_schema
        .fields()
        .iter()
        .filter_map(|f| match embedding_cols.get(f.name()).cloned() {
            Some(embedded_col) => Some(embedded_col),
            None => batch.column_by_name(f.name()).cloned(),
        })
        .collect_vec();

    RecordBatch::try_new(Arc::clone(projected_schema), cols)
}

/// Get the additional, embedding, columns to add to the [`RecordBatch`]. The columns are
///     1. Embedding vectors for each column in `embedded_columns`.
///     2. If a [`Chunker`] is provided for a given column's [`EmbeddingColumnConfig`], an additional column of offsets. For
///         each string, these offsets map the substrings used for each embeddding vector.
///
/// For columns that are in the base table, no additional columns are calculated.
///
/// The additional columns returned here should match those specified in [`super::table::EmbeddingTable::embedding_fields`]
pub async fn compute_additional_embedding_columns<S: std::hash::BuildHasher>(
    rb: &RecordBatch,
    embedded_columns: &HashMap<String, EmbeddingColumnConfig, S>,
    embedding_models: Arc<RwLock<EmbeddingModelStore>>,
) -> Result<HashMap<String, ArrayRef>, Box<dyn std::error::Error + Send + Sync>> {
    let additional_embedding_columns: HashMap<_, _> = embedded_columns
        .iter()
        .filter(|(_, cfg)| !cfg.in_base_table)
        .collect();

    tracing::trace!(
        "Of embedding columns: {:?}, only need to create embeddings for columns: {:?}",
        embedded_columns.keys().collect::<Vec<_>>(),
        additional_embedding_columns.keys().collect::<Vec<_>>()
    );

    let mut embed_arrays: HashMap<String, ArrayRef> = HashMap::with_capacity(
        additional_embedding_columns.len()
            + additional_embedding_columns
                .values()
                .filter(|cfg| cfg.chunker.is_some())
                .count(),
    );

    for (col, cfg) in embedded_columns {
        let EmbeddingColumnConfig {
            model_name,
            chunker: chunker_opt,
            input_mode,
            ..
        } = cfg;
        tracing::trace!("Embedding column '{col}' with model {model_name}");
        // Clone the model handle (a cheap Arc refcount bump) and drop the store
        // read guard before embedding, so the potentially multi-second, network
        // bound embed call does not hold the lock and stall model reloads.
        let model = {
            let read_guard = embedding_models.read().await;
            if let Some(model) = read_guard.get(model_name) {
                Arc::clone(model)
            } else {
                tracing::debug!(
                    "When embedding col='{col}', model {model_name} expected, but not found"
                );
                continue;
            }
        };

        let Some(raw_data) = rb.column_by_name(col) else {
            tracing::debug!("When embedding col='{col}', column not found in record batch");
            continue;
        };

        let target = VectorTarget {
            model: model_name.clone(),
            column: col.clone(),
            dimensions: cfg.vector_size,
        };

        // Multi-vector path (list-of-strings source): decompose the
        // list column into per-row strings, embed each, and rebuild as
        // `List<FixedSizeList<F32, D>>`. No offsets column is emitted.
        if let EmbeddingInputMode::ListMulti {
            max_elements_per_row,
            ..
        } = *input_mode
        {
            let Some(rows) = decompose_list_of_strings(raw_data, max_elements_per_row) else {
                tracing::warn!(
                    "Expected a list-of-strings column for '{col}' in multi-vector mode, got {}",
                    raw_data.data_type()
                );
                continue;
            };

            let list_array = if model.supports_sync_embeddings() {
                let task_model = Arc::clone(&model);
                task::spawn_blocking(move || {
                    get_vectors_per_list_element_in_process(rows, &task_model, &target)
                })
                .await??
            } else {
                get_vectors_per_list_element(rows, &*model, &target).await?
            };

            tracing::trace!("Successfully embedded column '{col}' in multi-vector mode");
            embed_arrays.insert(embedding_col!(col), Arc::new(list_array) as ArrayRef);
            continue;
        }

        let Some(arr_iter) = convert_string_arrow_to_iterator!(raw_data) else {
            tracing::warn!(
                "Expected 'StringArray', 'StringViewArray' or 'LargeStringArray' for column '{}', but got {}",
                col,
                raw_data.data_type()
            );
            continue;
        };

        let list_array = if let Some(chunker) = chunker_opt {
            let (vectors, offsets) = get_vectors_with_chunker(
                arr_iter,
                Arc::clone(chunker),
                Arc::clone(&model),
                &target,
            )
            .await?;
            tracing::trace!("Successfully embedded column '{col}' with chunking");
            embed_arrays.insert(offset_col!(col), Arc::new(offsets) as ArrayRef);

            Arc::new(vectors) as ArrayRef
        } else {
            let fixed_size_array = if model.supports_sync_embeddings() {
                let task_model = Arc::clone(&model);
                let batch: Vec<_> = arr_iter.map(|o| o.map(str::to_string)).collect();

                task::spawn_blocking(move || get_vectors_in_process(batch, &task_model, &target))
                    .await??
            } else {
                get_vectors(arr_iter, &*model, &target).await?
            };

            tracing::trace!("Successfully embedded column '{col}'");
            Arc::new(fixed_size_array) as ArrayRef
        };
        embed_arrays.insert(embedding_col!(col), list_array);
    }
    Ok(embed_arrays)
}

/// Embed a [`StringArray`] using the provided [`Embed`] model. The output is a [`FixedSizeListArray`],
/// where each [`String`] gets embedded into a single [`f32`] vector.
///
/// ```text
///                +- Embedding Model -+
///                |                   v
/// +---------------------+      +-------------+
/// | "Hello, World!"     |      | [0.1, 1.2] |
/// | "How are you doing?"|      | [0.5, 0.6] |
/// | "I'm doing well."   |      | [1.1, 1.2] |
/// +---------------------+      +-------------+
///     [`StringArray`]        [`FixedSizeListArray`]
/// ```
///
/// Elements of `arr` that are `Some("")` or `None` should not be passed into
/// [`Embed`]. This means that `arr` must be partitioned, then reconstructed
/// after the non empty/null inputs are embedded.
///
/// ```text
///                                     +- Embedding Model -+
/// +---------------------+             |                   v
/// | "Hello"             |      +--------------+    +------------+
/// | None                | ---> | "Hello"      |    | [0.1, 1.2] |
/// | ""                  |      | "Valid text" |    | [0.8, 0.9] |
/// | "Valid text"        |      +--------------+    +------------+
/// +---------------------+                             |  |
///    [`StringArray`]                                  |  |
///                   +------------+                    |  |
///                   | [0.1, 0.2] | <------------------+  |
///                   | None       |                       |
///                   | None       |                       |
///                   | [0.8, 0.9] | <---------------------+
///                   +------------+
///
///                 [`FixedSizeListArray`]
/// ```
#[expect(clippy::cast_sign_loss)]
pub(super) async fn get_vectors(
    arr: impl Iterator<Item = Option<&str>>,
    model: &dyn Embed,
    target: &VectorTarget,
) -> Result<FixedSizeListArray, Box<dyn std::error::Error + Send + Sync>> {
    // Filter out nulls or empty strings before calling [`Embed::embed`].
    let (null_pairs, values): (Vec<_>, Vec<_>) = arr
        .enumerate()
        .partition(|(_, o)| o.is_none_or(str::is_empty));
    let nulls: Vec<usize> = null_pairs.into_iter().map(|(i, _)| i).collect();
    let column: Vec<String> = values
        .iter()
        .filter_map(|(_, s)| s.map(ToString::to_string))
        .collect();

    let texts = column.len();
    tracing::trace!("Sending request to upstream embedding model");
    let embedded_data =
        std::sync::Arc::unwrap_or_clone(model.embed(EmbeddingInput::StringArray(column)).await?);
    tracing::trace!("Received response from upstream embedding model");
    target.check(&embedded_data, texts)?;

    let vector_length = target.dimensions;
    let mut builder = FixedSizeListBuilder::with_capacity(
        PrimitiveBuilder::<Float32Type>::with_capacity(
            (embedded_data.len() + nulls.len()) * (vector_length as usize),
        ),
        vector_length,
        embedded_data.len() + nulls.len(),
    )
    .with_field(Arc::new(Field::new("item", DataType::Float32, true)));

    // Current index into offset of the outputted [`FixedSizeList`].
    let mut output_ptr: usize = 0;

    // Index into `nulls` array. Value at i'th position is index into output order that should be nulled.
    let mut null_ptr = 0;

    // Reconstruct correct output order by adding back nulls based on original indexes of nulls.
    for vector in embedded_data {
        // Keep inserting nulls until we reach the next non-null value.
        while nulls.get(null_ptr).is_some_and(|&idx| idx == output_ptr) {
            builder.values().append_nulls(vector_length as usize);
            null_ptr += 1;
            output_ptr += 1;
            builder.append(false);
        }

        builder.values().append_slice(&vector);
        output_ptr += 1;
        builder.append(true);
    }

    // Handle any trailing nulls/empty strings.
    while nulls.get(null_ptr).is_some_and(|&idx| idx == output_ptr) {
        builder.values().append_nulls(vector_length as usize);
        null_ptr += 1;
        output_ptr += 1;
        builder.append(false);
    }

    Ok(builder.finish())
}

/// Embed a [`StringArray`] using the provided [`Embed`] model with parallel processing.
/// Similar to [`get_vectors`] but runs synchronously and processes embeddings in parallel
/// across multiple threads using [`rayon::par_iter`]. The output is a [`FixedSizeListArray`],
/// where each [`String`] gets embedded into a single [`f32`] vector.
#[expect(clippy::cast_sign_loss)]
pub(super) fn get_vectors_in_process(
    arr: Vec<Option<String>>,
    model: &Arc<dyn Embed>,
    target: &VectorTarget,
) -> Result<FixedSizeListArray, Box<dyn std::error::Error + Send + Sync>> {
    let vector_length = target.dimensions;
    let mut builder = FixedSizeListBuilder::with_capacity(
        PrimitiveBuilder::<Float32Type>::with_capacity(arr.len() * (vector_length as usize)),
        vector_length,
        arr.len(),
    )
    .with_field(Arc::new(Field::new("item", DataType::Float32, true)));

    let pool = build_embedding_pool(model.parallelism())?;

    // Check for null rows: embed 'string-at-a-time' if there are any, otherwise
    // chunk embedding tasks into batches and use [`EmbeddingInput::StringArray`]
    if arr.iter().any(|o| !matches!(o, Some(s) if !s.is_empty())) {
        let embeds: Vec<_> = pool.install(|| {
            arr.into_par_iter()
                .map(|o| match o {
                    Some(input) if input.is_empty() => None,
                    Some(input) => model.embed_sync(EmbeddingInput::String(input)).ok(),
                    _ => None,
                })
                .collect()
        });

        for embed in embeds {
            if let Some(embedding) = embed {
                target.check(&embedding, 1)?;
                builder.values().append_slice(&embedding[0]);
                builder.append(true);
            } else {
                builder.values().append_nulls(vector_length as usize);
                builder.append(false);
            }
        }
    } else {
        let embeds: Vec<_> = pool.install(|| {
            arr.into_par_iter()
                .chunks(32)
                .map(|chunk| {
                    let texts = chunk.len();
                    let vectors = model.embed_sync(EmbeddingInput::StringArray(
                        chunk.into_iter().flatten().collect(),
                    ))?;
                    target.check(&vectors, texts)?;
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(vectors)
                })
                .collect::<Result<Vec<_>, _>>()
        })?;

        for batch in &embeds {
            for embed in batch.iter() {
                builder.values().append_slice(embed);
                builder.append(true);
            }
        }
    }

    Ok(builder.finish())
}

// ===== Multi-vector (list-of-strings) embedding path =====
//
// For list-typed source columns, each list element gets its own
// embedding. The output Arrow shape is `List<FixedSizeList<F32, D>>`:
// one outer list per row, inner element is one vector per source-list
// element. See `EmbeddingInputMode::ListMulti` in `table.rs` for the
// configuration contract, and `EmbeddingTable::embedding_fields` for
// the schema.
//
// The search path at query time (M3) unnests these into per-element
// rows and aggregates per-row scores via MaxSim / mean / sum.

/// Per-row decomposition of a list-of-strings column.
///  - Outer `None`: source row was null (produces an empty output list).
///  - Inner `None`: element was null or empty (produces a null vector).
///  - Inner `Some(s)`: element is a valid non-empty string to embed.
type DecomposedListOfStrings = Vec<Option<Vec<Option<String>>>>;

/// Decompose a list-of-strings Arrow column into owned per-row vecs,
/// applying `max_elements_per_row` truncation. Returns `None` for
/// unsupported input shapes (caller should emit a descriptive error).
fn decompose_list_of_strings(
    arr: &ArrayRef,
    max_elements_per_row: usize,
) -> Option<DecomposedListOfStrings> {
    if let Some(list) = arr.as_any().downcast_ref::<ListArray>() {
        return decompose_generic_list(list, max_elements_per_row);
    }
    if let Some(list) = arr.as_any().downcast_ref::<LargeListArray>() {
        return decompose_generic_list(list, max_elements_per_row);
    }
    None
}

fn decompose_generic_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    max_elements_per_row: usize,
) -> Option<DecomposedListOfStrings> {
    let values = list.values();
    let offsets = list.value_offsets();
    let values_any = values.as_any();

    if let Some(arr) = values_any.downcast_ref::<StringArray>() {
        Some(build_rows(list, offsets, max_elements_per_row, |j| {
            if arr.is_null(j) {
                None
            } else {
                let v = arr.value(j);
                if v.is_empty() {
                    None
                } else {
                    Some(v.to_string())
                }
            }
        }))
    } else if let Some(arr) = values_any.downcast_ref::<LargeStringArray>() {
        Some(build_rows(list, offsets, max_elements_per_row, |j| {
            if arr.is_null(j) {
                None
            } else {
                let v = arr.value(j);
                if v.is_empty() {
                    None
                } else {
                    Some(v.to_string())
                }
            }
        }))
    } else {
        values_any.downcast_ref::<StringViewArray>().map(|arr| {
            build_rows(list, offsets, max_elements_per_row, |j| {
                if arr.is_null(j) {
                    None
                } else {
                    let v = arr.value(j);
                    if v.is_empty() {
                        None
                    } else {
                        Some(v.to_string())
                    }
                }
            })
        })
    }
}

fn build_rows<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    offsets: &[O],
    max_elements_per_row: usize,
    get_str: impl Fn(usize) -> Option<String>,
) -> DecomposedListOfStrings {
    let mut rows = Vec::with_capacity(list.len());
    let mut any_truncated = false;

    for i in 0..list.len() {
        if list.is_null(i) {
            rows.push(None);
            continue;
        }
        let start = offsets[i].as_usize();
        let end = offsets[i + 1].as_usize();
        let raw_len = end.saturating_sub(start);
        let effective_end = if raw_len > max_elements_per_row {
            any_truncated = true;
            start + max_elements_per_row
        } else {
            end
        };
        let mut row = Vec::with_capacity(effective_end - start);
        for j in start..effective_end {
            row.push(get_str(j));
        }
        rows.push(Some(row));
    }

    if any_truncated {
        tracing::warn!(
            "Multi-vector column truncated to max_elements_per_row={max_elements_per_row}; excess elements dropped."
        );
    }
    rows
}

/// Flatten a decomposed row set into: the strings to send to the
/// embedding model, a per-row length (for outer list offsets), and a
/// per-position validity flag (`true` = an embedding slot, `false` = a
/// null-vector slot).
fn flatten_rows_for_embedding(
    rows: DecomposedListOfStrings,
) -> (Vec<String>, Vec<Vec<bool>>, Vec<usize>) {
    let mut flat: Vec<String> = Vec::new();
    let mut validity: Vec<Vec<bool>> = Vec::with_capacity(rows.len());
    let mut lengths: Vec<usize> = Vec::with_capacity(rows.len());

    for row_opt in rows {
        match row_opt {
            None => {
                lengths.push(0);
                validity.push(Vec::new());
            }
            Some(elements) => {
                let mut v = Vec::with_capacity(elements.len());
                for elem in elements {
                    match elem {
                        Some(s) => {
                            flat.push(s);
                            v.push(true);
                        }
                        None => v.push(false),
                    }
                }
                lengths.push(v.len());
                validity.push(v);
            }
        }
    }

    (flat, validity, lengths)
}

/// Build the final `List<FixedSizeList<F32, D>>` output array from the
/// flattened embeddings plus per-row length and per-position validity.
#[expect(clippy::cast_sign_loss)]
fn build_multi_vector_list_array(
    positions_validity: &[Vec<bool>],
    row_lengths: &[usize],
    embedded: &[Vec<f32>],
    target: &VectorTarget,
) -> Result<ListArray, Box<dyn std::error::Error + Send + Sync>> {
    let vector_length = target.dimensions;
    let total_elements: usize = row_lengths.iter().sum();

    let mut inner_builder = FixedSizeListBuilder::with_capacity(
        PrimitiveBuilder::<Float32Type>::with_capacity(total_elements * (vector_length as usize)),
        vector_length,
        total_elements,
    )
    .with_field(Arc::new(Field::new("item", DataType::Float32, false)));

    let expected_slots: usize = positions_validity
        .iter()
        .flat_map(|v| v.iter())
        .filter(|&&valid| valid)
        .count();
    target.check(embedded, expected_slots)?;

    let expected_dims = vector_length as usize;
    let mut embed_ptr: usize = 0;
    for validity in positions_validity {
        for &valid in validity {
            if valid {
                inner_builder.values().append_slice(&embedded[embed_ptr]);
                inner_builder.append(true);
                embed_ptr += 1;
            } else {
                // The inner Float32 field is declared non-nullable; the
                // outer FixedSizeList slot encodes nullness. Append
                // placeholder zeros and mark only the parent slot null.
                for _ in 0..expected_dims {
                    inner_builder.values().append_value(0.0);
                }
                inner_builder.append(false);
            }
        }
    }

    let inner_field = Arc::new(Field::new_fixed_size_list(
        "item",
        Field::new("item", DataType::Float32, false),
        vector_length,
        true,
    ));

    let offsets = OffsetBuffer::<i32>::from_lengths(row_lengths.iter().copied());

    Ok(ListArray::try_new(
        inner_field,
        offsets,
        Arc::new(inner_builder.finish()),
        None,
    )?)
}

/// Embed each element of a list-of-strings column via the async
/// [`Embed`] trait. Produces `List<FixedSizeList<F32, D>>`.
pub(super) async fn get_vectors_per_list_element(
    rows: DecomposedListOfStrings,
    model: &dyn Embed,
    target: &VectorTarget,
) -> Result<ListArray, Box<dyn std::error::Error + Send + Sync>> {
    let (flat, validity, lengths) = flatten_rows_for_embedding(rows);

    let embedded: Vec<Vec<f32>> = if flat.is_empty() {
        Vec::new()
    } else {
        std::sync::Arc::unwrap_or_clone(model.embed(EmbeddingInput::StringArray(flat)).await?)
    };

    build_multi_vector_list_array(&validity, &lengths, &embedded, target)
}

/// Sync counterpart to [`get_vectors_per_list_element`], using rayon
/// for in-process embedding models.
pub(super) fn get_vectors_per_list_element_in_process(
    rows: DecomposedListOfStrings,
    model: &Arc<dyn Embed>,
    target: &VectorTarget,
) -> Result<ListArray, Box<dyn std::error::Error + Send + Sync>> {
    let (flat, validity, lengths) = flatten_rows_for_embedding(rows);

    let embedded: Vec<Vec<f32>> = if flat.is_empty() {
        Vec::new()
    } else {
        let pool = build_embedding_pool(model.parallelism())?;
        let batches = pool.install(|| {
            flat.into_par_iter()
                .chunks(32)
                .map(|chunk| model.embed_sync(EmbeddingInput::StringArray(chunk)))
                .collect::<Result<Vec<_>, _>>()
        })?;
        batches
            .into_iter()
            .flat_map(std::sync::Arc::unwrap_or_clone)
            .collect()
    };

    build_multi_vector_list_array(&validity, &lengths, &embedded, target)
}

/// Embed a [`StringArray`] using the provided [`Embed`] model and [`Chunker`]. The output is a [`ListArray`],
/// where each input [`String`] gets chunked and embedded into a [`FixedSizeListArray`].
///
/// ```text
///                 +--- Chunker ---+               +--- Embedding Model ---+
///                 |               v               |                       v
/// +---------------------+  +-------------------------------+  +--------------------------------------+
/// | "Hello, World!"     |  | ["Hello, ", ", World!"]       |  | [[0.1, 1.2], [0.3, 0.4]]             |
/// | "How are you doing?"|  | ["How ", "are you ", "doing?"]|  | [[0.5, 0.6], [0.7, 0.8], [0.9, 1.0]] |
/// | ""                  |  | []                            |  | []                                   |
/// | "I'm doing well."   |  | ["I'm doing ", "doing well."] |  | [[1.1, 1.2], [1.3, 1.4]]             |
/// +---------------------+  +-------------------------------+  +--------------------------------------+
///     [`StringArray`]                     +                             [`ListArray`]
///                          +-------------------------------+
///                          | [[0, 7], [7, 15]              |
///                          | [[0, 4], [4, 12], [12, 18]]   |
///                          | []                            |
///                          | [[0, 10], [10, 21]]           |
///                          +-------------------------------+
/// ```
async fn get_vectors_with_chunker(
    arr: impl Iterator<Item = Option<&str>>,
    chunker: Arc<dyn Chunker>,
    model: Arc<dyn Embed>,
    target: &VectorTarget,
) -> Result<(ListArray, ListArray), Box<dyn std::error::Error + Send + Sync>> {
    // Iterate over (chunks per row, (starting_offset into row, chunk))
    let (chunks_per_row, chunks_in_row): (Vec<_>, Vec<_>) = arr
        // TODO: filter_map doesn't handle nulls
        .map(|s| match s {
            Some(s) if !s.is_empty() => {
                // Persist character offsets (start, end), not byte offsets: the
                // read path recovers the snippet with DataFusion `substring`,
                // which is 1-based and character-counted. See issue #11269.
                let chunks = chunker
                    .chunk_with_char_offsets(s)
                    .map(|(offsets, s)| (offsets, s.to_string()))
                    .collect_vec();
                (chunks.len(), chunks)
            }
            // None, or empty string.
            _ => (0, vec![]),
        })
        .unzip();

    let (chunk_offsets, chunks): (Vec<_>, Vec<_>) = chunks_in_row.into_iter().flatten().unzip();
    let texts = chunks.len();
    let embedded_data: Vec<Vec<f32>> = if model.supports_sync_embeddings() {
        let pool = build_embedding_pool(model.parallelism())?;
        let model = Arc::clone(&model);

        // Sync path must move `chunks` into spawn_blocking (no further use after this branch).
        let batches = task::spawn_blocking(move || {
            pool.install(|| {
                chunks
                    .into_par_iter()
                    .chunks(32)
                    .map(|chunk| model.embed_sync(EmbeddingInput::StringArray(chunk)))
                    .collect::<Result<Vec<_>, _>>()
            })
        })
        .await??;

        batches
            .into_iter()
            .flat_map(std::sync::Arc::unwrap_or_clone)
            .collect()
    } else {
        // Move chunks into embed; avoid cloning the full Vec<String>.
        std::sync::Arc::unwrap_or_clone(
            model
                .embed(EmbeddingInput::StringArray(chunks))
                .await
                .boxed()?,
        )
    };

    target.check(&embedded_data, texts)?;

    let vector_length = target.dimensions;
    let capacity = chunks_per_row.iter().sum();

    #[expect(clippy::cast_sign_loss)]
    let mut vectors_builder = FixedSizeListBuilder::with_capacity(
        PrimitiveBuilder::<Float32Type>::with_capacity(capacity * (vector_length as usize)),
        vector_length,
        capacity,
    )
    .with_field(Arc::new(Field::new("item", DataType::Float32, false)));

    let mut chunks_builder = FixedSizeListBuilder::with_capacity(
        PrimitiveBuilder::<Int32Type>::with_capacity(capacity),
        2,
        capacity,
    )
    .with_field(Arc::new(Field::new("item", DataType::Int32, false)));

    let mut lengths = Vec::with_capacity(chunks_per_row.len());
    let mut curr = 0;
    #[expect(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
    for chunkz_in_row in chunks_per_row {
        // Get the actual vectors
        for vector in &embedded_data[curr..curr + chunkz_in_row] {
            vectors_builder.values().append_slice(vector);
            vectors_builder.append(true);
        }

        // `chunk_with_char_offsets` already supplies the exact (start, end)
        // character span per chunk, including when chunks overlap.
        for i in 0..chunkz_in_row {
            let (start, end) = chunk_offsets[curr + i];
            chunks_builder.values().append_value(start as i32);
            chunks_builder.values().append_value(end as i32);
            chunks_builder.append(true);
        }
        curr += chunkz_in_row;
        lengths.push(chunkz_in_row);
    }

    // These are offsets for both the vectors and the content offsets.
    // They tell the [`ListArray`] how many vectors/offsets are in each row of the input/output table.
    let offsets = OffsetBuffer::<i32>::from_lengths(lengths);

    let vectors = ListArray::try_new(
        Arc::new(Field::new_fixed_size_list(
            "item",
            Arc::new(Field::new("item", DataType::Float32, false)),
            vector_length,
            false,
        )),
        offsets.clone(),
        Arc::new(vectors_builder.finish()),
        None,
    )
    .boxed()?;

    let content_offsets = ListArray::try_new(
        Arc::new(Field::new_fixed_size_list(
            "item",
            Arc::new(Field::new("item", DataType::Int32, false)),
            2,
            false,
        )),
        offsets,
        Arc::new(chunks_builder.finish()),
        None,
    )
    .boxed()?;

    Ok((vectors, content_offsets))
}

/// Rayon thread pools reused across embedding batches, keyed by thread count.
/// Building a pool spawns OS threads, so it must not happen once per record
/// batch per column on the in-process embedding path.
static EMBEDDING_POOLS: LazyLock<Mutex<HashMap<usize, Arc<ThreadPool>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn build_embedding_pool(
    model_parallelism: Option<usize>,
) -> Result<Arc<ThreadPool>, Box<dyn std::error::Error + Send + Sync>> {
    let parallelism =
        model_parallelism.unwrap_or_else(|| cpu_budget::cpu_budget().embedding_pool_threads());

    let mut pools = EMBEDDING_POOLS
        .lock()
        .unwrap_or_else(PoisonError::into_inner);

    if let Some(pool) = pools.get(&parallelism) {
        return Ok(Arc::clone(pool));
    }

    let pool = Arc::new(
        rayon::ThreadPoolBuilder::new()
            .thread_name(|_| "spice-embed".to_owned())
            .num_threads(parallelism)
            .build()?,
    );
    pools.insert(parallelism, Arc::clone(&pool));
    Ok(pool)
}

#[cfg(test)]
mod tests {
    use crate::embeddings::execution_plan::{
        get_vectors, get_vectors_in_process, get_vectors_per_list_element_in_process,
        get_vectors_with_chunker,
    };
    use crate::embeddings::{VectorTarget, is_wrong_dimensions};
    use arrow::{
        array::{Array, AsArray},
        datatypes::Float32Type,
    };
    use async_openai::types::embeddings::EmbeddingInput;
    use async_trait::async_trait;
    use chunking::ChunkingConfig;
    use llms::embeddings::{self, Embed};
    use std::collections::HashMap;
    use std::sync::Arc;

    #[derive(Default, Debug)]
    pub(crate) struct MockEmbedder {
        pub map: HashMap<String, Vec<f32>>,
    }

    impl MockEmbedder {
        pub fn with_pair(mut self, input: &'static str, output: Vec<f32>) -> Self {
            self.map.insert(input.to_string(), output);
            self
        }
    }

    #[async_trait]
    impl Embed for MockEmbedder {
        fn size(&self) -> i32 {
            -1
        }

        async fn embed(
            &self,
            input: EmbeddingInput,
        ) -> Result<std::sync::Arc<Vec<Vec<f32>>>, embeddings::Error> {
            self.embed_sync(input)
        }

        fn embed_sync(
            &self,
            input: EmbeddingInput,
        ) -> Result<std::sync::Arc<Vec<Vec<f32>>>, embeddings::Error> {
            match input {
                EmbeddingInput::String(s) => {
                    let v = self.map.get(&s).cloned().unwrap_or_default();
                    Ok(std::sync::Arc::new(vec![v]))
                }
                EmbeddingInput::StringArray(arr) => {
                    let v = arr
                        .iter()
                        .map(|s| self.map.get(s).cloned().unwrap_or_default())
                        .collect();
                    Ok(std::sync::Arc::new(v))
                }
                _ => Err(embeddings::Error::FailedToCreateEmbedding {
                    source: Box::<dyn std::error::Error + Send + Sync>::from(
                        "Unsupported input type",
                    ),
                }),
            }
        }
    }

    fn target(dimensions: i32) -> VectorTarget {
        VectorTarget {
            model: "emb".to_string(),
            column: "body".to_string(),
            dimensions,
        }
    }

    const WRONG_DIMENSIONS: &str = "Embedding model 'emb' returned vectors of 2 dimensions for column 'body', but 3 were expected. Set the `from` of embedding model 'emb' to the model its endpoint serves. For details, visit: https://spiceai.org/docs/components/embeddings";

    /// Regression test for #17741: every path that builds an embedding column refuses vectors
    /// of another size, on which the Arrow builders panic.
    #[tokio::test]
    async fn vectors_of_another_size_are_refused_on_every_path() {
        let model: Arc<dyn Embed> = Arc::new(
            MockEmbedder::default()
                .with_pair("a", vec![0.1, 0.2])
                .with_pair("b", vec![0.3, 0.4]),
        );
        let target = target(3);
        let texts = [Some("a"), Some("b")];
        let owned = || vec![Some("a".to_string()), Some("b".to_string())];
        let with_null = vec![Some("a".to_string()), None];
        let chunker = model
            .chunker(&ChunkingConfig {
                target_chunk_size: 16,
                overlap_size: 0,
                trim_whitespace: false,
                file_format: None,
            })
            .expect("a chunker");

        let errors = [
            (
                "remote",
                get_vectors(texts.into_iter(), &*model, &target).await.err(),
            ),
            (
                "in process",
                get_vectors_in_process(owned(), &model, &target).err(),
            ),
            (
                "in process with a null",
                get_vectors_in_process(with_null, &model, &target).err(),
            ),
            (
                "list elements",
                get_vectors_per_list_element(vec![Some(owned())], &*model, &target)
                    .await
                    .err(),
            ),
            (
                "list elements in process",
                get_vectors_per_list_element_in_process(vec![Some(owned())], &model, &target).err(),
            ),
            (
                "chunked",
                get_vectors_with_chunker(texts.into_iter(), chunker, Arc::clone(&model), &target)
                    .await
                    .err(),
            ),
        ];
        for (path, error) in errors {
            let error = error.unwrap_or_else(|| panic!("{path}: the vectors were accepted"));
            assert_eq!(error.to_string(), WRONG_DIMENSIONS, "{path}");
            assert!(is_wrong_dimensions(&*error), "{path}");
        }
    }

    /// A missing vector would put the ones after it on the wrong rows.
    #[test]
    fn a_missing_vector_is_refused_and_may_be_retried() {
        let error = target(2)
            .check(&[vec![0.1, 0.2]], 2)
            .expect_err("one vector for two texts");
        assert_eq!(
            error.to_string(),
            "Embedding model 'emb' returned 1 vectors for 2 texts of column 'body'. Verify that the model's endpoint returns one vector for each text. For details, visit: https://spiceai.org/docs/components/embeddings"
        );
        assert!(!is_wrong_dimensions(&error));
    }

    #[tokio::test]
    async fn test_get_vectors_basic() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let fixed_size_array = get_vectors(
            vec![Some("hello"), Some("world")].into_iter(),
            &MockEmbedder::default()
                .with_pair("hello", vec![0.1, 0.2])
                .with_pair("world", vec![0.3, 0.4]),
            &target(2),
        )
        .await?;

        let values = fixed_size_array.values().as_primitive::<Float32Type>();

        assert_eq!(fixed_size_array.len(), 2);
        assert_eq!(values.value(0), 0.1);
        assert_eq!(values.value(1), 0.2);
        assert_eq!(values.value(2), 0.3);
        assert_eq!(values.value(3), 0.4);

        Ok(())
    }

    #[tokio::test]
    async fn test_get_vectors_with_nulls_and_empty()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let result = get_vectors(
            vec![None, Some("world"), Some(""), Some("hello"), None].into_iter(),
            &MockEmbedder::default()
                .with_pair("hello", vec![0.1, 0.2])
                .with_pair("world", vec![0.3, 0.4]),
            &target(2),
        )
        .await?;

        assert_eq!(result.len(), 5);

        assert!(result.is_null(0));
        assert!(!result.is_null(1));
        assert!(result.is_null(2));
        assert!(!result.is_null(3));
        assert!(result.is_null(4));

        let values = result.values().as_primitive::<Float32Type>();
        assert_eq!(values.len(), 10);
        assert_eq!(values.value(2), 0.3);
        assert_eq!(values.value(3), 0.4);
        assert_eq!(values.value(6), 0.1);
        assert_eq!(values.value(7), 0.2);

        Ok(())
    }

    // ===== M2: multi-vector (per-list-element) embedding =====

    use crate::embeddings::execution_plan::{
        DecomposedListOfStrings, build_multi_vector_list_array, decompose_list_of_strings,
        flatten_rows_for_embedding, get_vectors_per_list_element,
    };
    use arrow::array::{
        ArrayRef, FixedSizeListArray, LargeListBuilder, ListBuilder, StringBuilder,
    };

    fn mk_list_array(rows: &[Option<Vec<Option<&str>>>]) -> ArrayRef {
        let mut builder = ListBuilder::new(StringBuilder::new());
        for row in rows {
            match row {
                None => builder.append(false),
                Some(elements) => {
                    for e in elements {
                        match e {
                            Some(s) => builder.values().append_value(s),
                            None => builder.values().append_null(),
                        }
                    }
                    builder.append(true);
                }
            }
        }
        Arc::new(builder.finish())
    }

    fn mk_large_list_array(rows: &[Option<Vec<Option<&str>>>]) -> ArrayRef {
        let mut builder = LargeListBuilder::new(StringBuilder::new());
        for row in rows {
            match row {
                None => builder.append(false),
                Some(elements) => {
                    for e in elements {
                        match e {
                            Some(s) => builder.values().append_value(s),
                            None => builder.values().append_null(),
                        }
                    }
                    builder.append(true);
                }
            }
        }
        Arc::new(builder.finish())
    }

    #[test]
    fn test_decompose_list_of_strings_basic() {
        let arr = mk_list_array(&[
            Some(vec![Some("red"), Some("round")]),
            Some(vec![Some("blue")]),
        ]);
        let rows = decompose_list_of_strings(&arr, 32).expect("list-of-strings supported");
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].as_ref().expect("row 0 should be Some"),
            &vec![Some("red".to_string()), Some("round".to_string())]
        );
        assert_eq!(
            rows[1].as_ref().expect("row 1 should be Some"),
            &vec![Some("blue".to_string())]
        );
    }

    #[test]
    fn test_decompose_list_of_strings_null_row() {
        let arr = mk_list_array(&[Some(vec![Some("a")]), None, Some(vec![Some("b")])]);
        let rows = decompose_list_of_strings(&arr, 32).expect("ok");
        assert!(rows[0].is_some());
        assert!(rows[1].is_none());
        assert!(rows[2].is_some());
    }

    #[test]
    fn test_decompose_list_of_strings_null_and_empty_element() {
        // Empty string and null element should both become None inside
        // the row so the embedder isn't asked to embed them.
        let arr = mk_list_array(&[Some(vec![Some("x"), Some(""), None, Some("y")])]);
        let rows = decompose_list_of_strings(&arr, 32).expect("ok");
        let row = rows[0].as_ref().expect("row 0 should be Some");
        assert_eq!(
            row,
            &vec![Some("x".to_string()), None, None, Some("y".to_string())]
        );
    }

    #[test]
    fn test_decompose_list_of_strings_truncates_to_cap() {
        let arr = mk_list_array(&[Some(vec![
            Some("a"),
            Some("b"),
            Some("c"),
            Some("d"),
            Some("e"),
        ])]);
        let rows = decompose_list_of_strings(&arr, 2).expect("ok");
        let row = rows[0].as_ref().expect("row 0 should be Some");
        assert_eq!(row.len(), 2);
        assert_eq!(row[0], Some("a".to_string()));
        assert_eq!(row[1], Some("b".to_string()));
    }

    #[test]
    fn test_decompose_large_list_of_strings() {
        // LargeList must also be supported.
        let arr = mk_large_list_array(&[Some(vec![Some("red"), Some("green")])]);
        let rows = decompose_list_of_strings(&arr, 32).expect("LargeList supported");
        assert_eq!(
            rows[0].as_ref().expect("row 0 should be Some"),
            &vec![Some("red".to_string()), Some("green".to_string())]
        );
    }

    #[test]
    fn test_decompose_unsupported_type() {
        let arr: ArrayRef = Arc::new(arrow::array::Int32Array::from(vec![1, 2, 3]));
        let res = decompose_list_of_strings(&arr, 32);
        assert!(res.is_none());
    }

    #[test]
    fn test_decompose_list_of_non_strings_rejected() {
        // A `List<Int32>` column must be rejected at the decomposition
        // boundary, not silently treated as an all-null multi-vector
        // column.
        use arrow::array::{Int32Array, ListArray};
        use arrow::buffer::OffsetBuffer;
        use arrow_schema::{DataType, Field};
        let values = Int32Array::from(vec![Some(1), Some(2), Some(3)]);
        let offsets = OffsetBuffer::<i32>::from_lengths([3usize]);
        let field = Arc::new(Field::new("item", DataType::Int32, true));
        let list: ArrayRef = Arc::new(ListArray::new(field, offsets, Arc::new(values), None));
        assert!(decompose_list_of_strings(&list, 32).is_none());
    }

    #[test]
    fn test_flatten_rows_for_embedding_preserves_validity() {
        let rows: DecomposedListOfStrings = vec![
            Some(vec![Some("a".to_string()), None]),
            None,
            Some(vec![Some("b".to_string())]),
        ];
        let (flat, validity, lengths) = flatten_rows_for_embedding(rows);

        assert_eq!(flat, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(validity, vec![vec![true, false], vec![], vec![true]]);
        assert_eq!(lengths, vec![2, 0, 1]);
    }

    #[test]
    fn test_build_multi_vector_list_array_shapes()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let validity = vec![vec![true, false], vec![], vec![true]];
        let lengths = vec![2, 0, 1];
        let embedded = vec![vec![0.1, 0.2], vec![0.9, 0.8]];
        let out = build_multi_vector_list_array(&validity, &lengths, &embedded, &target(2))?;

        assert_eq!(out.len(), 3);
        // Row 0: two elements, second is null
        let out_row0 = out.value(0);
        let fsl0 = out_row0
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("row 0 should be FixedSizeListArray");
        assert_eq!(fsl0.len(), 2);
        assert!(!fsl0.is_null(0));
        assert!(fsl0.is_null(1));

        // Row 1: empty list
        let out_row1 = out.value(1);
        assert_eq!(out_row1.len(), 0);

        // Row 2: single element
        let out_row2 = out.value(2);
        let fsl2 = out_row2
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("row 2 should be FixedSizeListArray");
        assert_eq!(fsl2.len(), 1);
        assert!(!fsl2.is_null(0));

        Ok(())
    }

    #[tokio::test]
    async fn test_get_vectors_per_list_element_basic()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let rows: DecomposedListOfStrings = vec![
            Some(vec![Some("red".to_string()), Some("round".to_string())]),
            Some(vec![Some("blue".to_string())]),
        ];
        let model = MockEmbedder::default()
            .with_pair("red", vec![0.1, 0.2])
            .with_pair("round", vec![0.3, 0.4])
            .with_pair("blue", vec![0.5, 0.6]);
        let out = get_vectors_per_list_element(rows, &model, &target(2)).await?;

        assert_eq!(out.len(), 2);
        let out_row0 = out.value(0);
        let fsl0 = out_row0
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("row 0 should be FixedSizeListArray");
        assert_eq!(fsl0.len(), 2);
        let v0 = fsl0.value(0);
        let p0 = v0.as_primitive::<Float32Type>();
        assert_eq!(p0.value(0), 0.1);
        assert_eq!(p0.value(1), 0.2);
        let v1 = fsl0.value(1);
        let p1 = v1.as_primitive::<Float32Type>();
        assert_eq!(p1.value(0), 0.3);
        assert_eq!(p1.value(1), 0.4);

        let out_row1 = out.value(1);
        let fsl1 = out_row1
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("row 1 should be FixedSizeListArray");
        assert_eq!(fsl1.len(), 1);
        let v2 = fsl1.value(0);
        let p2 = v2.as_primitive::<Float32Type>();
        assert_eq!(p2.value(0), 0.5);
        assert_eq!(p2.value(1), 0.6);

        Ok(())
    }

    #[tokio::test]
    async fn test_get_vectors_per_list_element_mixed_nulls()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Null source row → empty output list.
        // Null/empty string element → null vector in output.
        let rows: DecomposedListOfStrings = vec![
            None,
            Some(vec![
                Some("hello".to_string()),
                None,
                Some("world".to_string()),
            ]),
            Some(vec![]),
        ];
        let model = MockEmbedder::default()
            .with_pair("hello", vec![1.0, 2.0])
            .with_pair("world", vec![3.0, 4.0]);
        let out = get_vectors_per_list_element(rows, &model, &target(2)).await?;

        assert_eq!(out.len(), 3);
        // Row 0: null source → empty list
        assert_eq!(out.value(0).len(), 0);
        // Row 1: 3 elements, middle is null
        let out_row1 = out.value(1);
        let fsl1 = out_row1
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("row 1 should be FixedSizeListArray");
        assert_eq!(fsl1.len(), 3);
        assert!(!fsl1.is_null(0));
        assert!(fsl1.is_null(1));
        assert!(!fsl1.is_null(2));
        // Row 2: empty input list → empty output list
        assert_eq!(out.value(2).len(), 0);

        Ok(())
    }
}
