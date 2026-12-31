/*
Copyright 2026 The Spice.ai OSS Authors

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

//! [`TableProvider`] implementations for Elasticsearch kNN vector search
//! and full-text search, used by the search index layer.

use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::project_schema;
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion::prelude::Expr;
use elasticsearch::{BodyLimit, Elasticsearch, KnnQuery, SearchRequest};

use super::query_table::{hits_to_record_batch, search_error};

/// The column name for the search relevance score.
pub static ES_SCORE_COLUMN_NAME: &str = "_score";

/// The column name for the document `_id`.
pub static ES_ID_COLUMN_NAME: &str = "_id";

/// Elasticsearch's largest accepted kNN `num_candidates`.
const MAX_KNN_NUM_CANDIDATES: usize = 10_000;

/// `num_candidates` for a kNN query returning `k` hits: twice `k` for recall, capped at
/// Elasticsearch's maximum so a large `k` is not rejected, and never below `k`, which
/// Elasticsearch also rejects.
fn knn_num_candidates(k: usize) -> usize {
    k.saturating_mul(2).min(MAX_KNN_NUM_CANDIDATES).max(k)
}

/// Trait for lazily computing query embedding vectors.
///
/// This allows the kNN table provider to be constructed in a sync context
/// (e.g. `query_table_provider`) and defer the async embedding computation
/// to execution time.
#[async_trait]
pub trait QueryEmbedder: std::fmt::Debug + Send + Sync {
    async fn embed_query(&self, query: &str) -> Result<Vec<f32>, DataFusionError>;
}

// ── kNN Vector Search Table ────────────────────────────────────────────────

/// A [`TableProvider`] that executes an Elasticsearch kNN vector search.
///
/// Returns the primary key fields, embedding vector, and `_score` column.
///
/// Supports two modes:
/// - Pre-computed vector: supply `query_vector` directly
/// - Lazy embedding: supply `query_text` + `embedder` to compute at execution time
#[derive(Debug)]
pub struct ElasticsearchKnnTable {
    pub client: Arc<dyn Elasticsearch>,
    pub index: String,
    pub vector_field: String,
    pub query_vector: Vec<f32>,
    pub k: usize,
    /// Schema of the kNN result (primary keys + embedding + _score).
    pub schema: SchemaRef,
    /// Schema of the full source document (for extracting fields from _source).
    pub source_schema: SchemaRef,
    /// Query text for lazy embedding computation.
    pub query_text: Option<String>,
    /// Embedder for computing query vectors from text at execution time.
    pub embedder: Option<Arc<dyn QueryEmbedder>>,
}

#[async_trait]
impl TableProvider for ElasticsearchKnnTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let effective_k = limit.unwrap_or(self.k);
        if effective_k == 0 {
            let projected_schema = project_schema(&self.schema, projection)?;
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                projected_schema,
            )));
        }
        let projected_schema = project_schema(&self.schema, projection)?;
        Ok(Arc::new(ElasticsearchKnnExec {
            client: Arc::clone(&self.client),
            index: self.index.clone(),
            vector_field: self.vector_field.clone(),
            query_vector: self.query_vector.clone(),
            k: effective_k,
            schema: Arc::clone(&self.schema),
            source_schema: Arc::clone(&self.source_schema),
            projected_schema,
            projection: projection.map(<[usize]>::to_vec),
            query_text: self.query_text.clone(),
            embedder: self.embedder.clone(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(project_schema(&self.schema, projection)?),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        }))
    }
}

#[derive(Debug)]
struct ElasticsearchKnnExec {
    client: Arc<dyn Elasticsearch>,
    index: String,
    vector_field: String,
    query_vector: Vec<f32>,
    k: usize,
    schema: SchemaRef,
    source_schema: SchemaRef,
    projected_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    query_text: Option<String>,
    embedder: Option<Arc<dyn QueryEmbedder>>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for ElasticsearchKnnExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "ElasticsearchKnnExec: index={}, field={}, k={}",
            self.index, self.vector_field, self.k
        )
    }
}

impl ExecutionPlan for ElasticsearchKnnExec {
    fn name(&self) -> &'static str {
        "ElasticsearchKnnExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        let client = Arc::clone(&self.client);
        let index = self.index.clone();
        let reservation = MemoryConsumer::new(format!("ElasticsearchKnnExec[{index}]"))
            .register(context.memory_pool());
        let vector_field = self.vector_field.clone();
        let query_vector = self.query_vector.clone();
        let k = self.k;
        let schema = Arc::clone(&self.schema);
        let source_schema = Arc::clone(&self.source_schema);
        let projected_schema = Arc::clone(&self.projected_schema);
        let projection = self.projection.clone();
        let query_text = self.query_text.clone();
        let embedder = self.embedder.clone();

        // Build alias: find the embedding column in the output schema (FixedSizeList type)
        // and map it from the ES vector_field name.
        let alias_pair = schema
            .fields()
            .iter()
            .find(|f| matches!(f.data_type(), DataType::FixedSizeList(_, _)))
            .filter(|f| f.name() != &vector_field)
            .map(|f| (vector_field.clone(), f.name().clone()));
        let requested_fields = source_fields(
            &schema,
            &projected_schema,
            alias_pair.as_ref().map(|(a, b)| (a.as_str(), b.as_str())),
        );

        let stream = futures::stream::once(async move {
            // Compute the query vector: use embedder if available, otherwise use pre-set vector.
            let query_vector = if let (Some(embedder), Some(query_text)) = (&embedder, &query_text)
            {
                embedder.embed_query(query_text).await?
            } else {
                query_vector
            };

            if query_vector.is_empty() {
                return Err(DataFusionError::Execution(
                    "Elasticsearch kNN search requires a non-empty query vector".to_string(),
                ));
            }

            let req = SearchRequest {
                knn: Some(KnnQuery {
                    field: vector_field,
                    query_vector,
                    k,
                    num_candidates: knn_num_candidates(k),
                }),
                size: Some(k),
                source: Some(source_filter(&requested_fields)),
                ..Default::default()
            };

            // The response is charged to the query memory pool as it is read, and stays
            // charged until its hits are a batch: a response the pool cannot hold fails the
            // search instead of exhausting the process.
            let response = client
                .search(&index, &req, BodyLimit::Reserve(&reservation))
                .await
                .map_err(|e| search_error(&index, e))?;

            let batch = knn_hits_to_batch(
                &response.hits.hits,
                &schema,
                &source_schema,
                &requested_fields,
                alias_pair.as_ref().map(|(a, b)| (a.as_str(), b.as_str())),
            )?;
            drop(response);
            reservation.free();

            if let Some(proj) = &projection {
                Ok(batch.project(proj)?)
            } else {
                Ok(batch)
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            projected_schema,
            stream,
        )))
    }
}

/// The document fields a search whose result has the columns of `output_schema`, of which
/// `projected_schema` are returned, reads from `_source`.
///
/// Only the document fields a result column is read from are requested, so a search does
/// not transfer each hit's stored embedding, or any other document field, unless a returned
/// column holds it. A column that is not returned is still requested when it is not
/// nullable: [`knn_hits_to_batch`] builds every column of `output_schema` before projecting,
/// and a missing value in a non-nullable column would fail the search. `_score` and `_id`
/// are hit metadata, never part of `_source`. `vector_field_alias` maps the stored vector
/// field to the column it is returned as, as in [`knn_hits_to_batch`].
///
/// The same list is the `_source` filter sent ([`source_filter`]) and the set of document
/// fields [`knn_hits_to_batch`] decodes, so no field is decoded that the search left out.
fn source_fields(
    output_schema: &SchemaRef,
    projected_schema: &SchemaRef,
    vector_field_alias: Option<(&str, &str)>,
) -> Vec<String> {
    let mut fields: Vec<String> = Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        let name = field.name().as_str();
        if name == ES_SCORE_COLUMN_NAME || name == ES_ID_COLUMN_NAME {
            continue;
        }
        if field.is_nullable() && projected_schema.field_with_name(name).is_err() {
            continue;
        }
        fields.push(name.to_string());
        if let Some((es_field, output_name)) = vector_field_alias
            && name == output_name
        {
            fields.push(es_field.to_string());
        }
    }
    fields
}

/// The `_source` filter that asks for `fields` ([`source_fields`]) only. With no document
/// field to read, `_source` is turned off.
fn source_filter(fields: &[String]) -> serde_json::Value {
    if fields.is_empty() {
        serde_json::Value::Bool(false)
    } else {
        serde_json::json!({ "includes": fields })
    }
}

/// Convert kNN search hits to a [`RecordBatch`] with primary key fields and `_score`.
///
/// Only the `source_schema` fields named in `requested_fields` are decoded from `_source`:
/// they are the fields the search asked for ([`source_fields`]), and a field it left out is
/// absent from every hit, so decoding it would only build nulls, which a non-nullable field
/// refuses. A result column with no decoded field is filled with nulls; [`source_fields`]
/// keeps every non-nullable result column, so only nullable columns that are projected away
/// are filled.
///
/// `vector_field_alias` maps the ES `vector_field` name to the output schema's
/// embedding column name so extraction from `_source` succeeds even when names differ.
fn knn_hits_to_batch(
    hits: &[elasticsearch::Hit],
    output_schema: &SchemaRef,
    source_schema: &SchemaRef,
    requested_fields: &[String],
    vector_field_alias: Option<(&str, &str)>,
) -> Result<RecordBatch, DataFusionError> {
    let num_rows = hits.len();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(output_schema.fields().len());

    // Build the source batch once for all _source-derived fields the search asked for.
    let read_fields: Vec<usize> = source_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| requested_fields.iter().any(|name| name == field.name()))
        .map(|(index, _)| index)
        .collect();
    let source_batch = if read_fields.is_empty() {
        None
    } else {
        let read_schema = Arc::new(
            source_schema
                .project(&read_fields)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
        );
        Some(hits_to_record_batch(hits, &read_schema)?)
    };
    let source_column = |name: &str| {
        let batch = source_batch.as_ref()?;
        let index = batch.schema().index_of(name).ok()?;
        Some(Arc::clone(batch.column(index)))
    };

    for field in output_schema.fields() {
        if field.name() == ES_SCORE_COLUMN_NAME {
            let scores: Vec<Option<f64>> = hits.iter().map(|h| h.score).collect();
            columns.push(Arc::new(Float64Array::from(scores)) as ArrayRef);
        } else if field.name() == ES_ID_COLUMN_NAME {
            let ids: Vec<Option<&str>> = hits.iter().map(|h| Some(h.id.as_str())).collect();
            columns.push(Arc::new(StringArray::from(ids)) as ArrayRef);
        } else if let Some(column) = source_column(field.name().as_str()) {
            columns.push(column);
        } else if let Some((es_field, output_name)) = vector_field_alias {
            // When the output schema expects a derived name (e.g. "col_embedding")
            // but ES stores it under the configured vector_field, alias it.
            if field.name() == output_name {
                if let Some(column) = source_column(es_field) {
                    columns.push(column);
                } else {
                    columns.push(arrow::array::new_null_array(field.data_type(), num_rows));
                }
            } else {
                columns.push(arrow::array::new_null_array(field.data_type(), num_rows));
            }
        } else {
            // Field not in source; fill with nulls.
            columns.push(arrow::array::new_null_array(field.data_type(), num_rows));
        }
    }

    RecordBatch::try_new(Arc::clone(output_schema), columns)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

// ── Full-Text Search Table ─────────────────────────────────────────────────

/// A [`TableProvider`] that executes an Elasticsearch full-text search query.
///
/// Returns primary key fields and a `_score` column with BM25 relevance scores.
#[derive(Debug)]
pub struct ElasticsearchTextSearchTable {
    pub client: Arc<dyn Elasticsearch>,
    pub index: String,
    pub search_fields: Vec<String>,
    pub query_text: String,
    pub limit: usize,
    /// Schema of the result (primary keys + `_score`).
    pub schema: SchemaRef,
    /// Schema of the full source document.
    pub source_schema: SchemaRef,
}

#[async_trait]
impl TableProvider for ElasticsearchTextSearchTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let effective_limit = limit.unwrap_or(self.limit);
        if effective_limit == 0 {
            let projected_schema = project_schema(&self.schema, projection)?;
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                projected_schema,
            )));
        }
        let projected_schema = project_schema(&self.schema, projection)?;
        Ok(Arc::new(ElasticsearchTextSearchExec {
            client: Arc::clone(&self.client),
            index: self.index.clone(),
            search_fields: self.search_fields.clone(),
            query_text: self.query_text.clone(),
            limit: effective_limit,
            schema: Arc::clone(&self.schema),
            source_schema: Arc::clone(&self.source_schema),
            projected_schema,
            projection: projection.map(<[usize]>::to_vec),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(project_schema(&self.schema, projection)?),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        }))
    }
}

#[derive(Debug)]
struct ElasticsearchTextSearchExec {
    client: Arc<dyn Elasticsearch>,
    index: String,
    search_fields: Vec<String>,
    query_text: String,
    limit: usize,
    schema: SchemaRef,
    source_schema: SchemaRef,
    projected_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for ElasticsearchTextSearchExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "ElasticsearchTextSearchExec: index={}, fields={:?}, limit={}",
            self.index, self.search_fields, self.limit
        )
    }
}

impl ExecutionPlan for ElasticsearchTextSearchExec {
    fn name(&self) -> &'static str {
        "ElasticsearchTextSearchExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        let client = Arc::clone(&self.client);
        let index = self.index.clone();
        let reservation = MemoryConsumer::new(format!("ElasticsearchTextSearchExec[{index}]"))
            .register(context.memory_pool());
        let search_fields = self.search_fields.clone();
        let query_text = self.query_text.clone();
        let limit = self.limit;
        let schema = Arc::clone(&self.schema);
        let source_schema = Arc::clone(&self.source_schema);
        let projected_schema = Arc::clone(&self.projected_schema);
        let projection = self.projection.clone();
        let requested_fields = source_fields(&schema, &projected_schema, None);

        let stream = futures::stream::once(async move {
            let query = if search_fields.len() == 1 {
                elasticsearch::match_query(&search_fields[0], &query_text)
            } else {
                let fields: Vec<&str> = search_fields.iter().map(String::as_str).collect();
                elasticsearch::multi_match_query(&fields, &query_text)
            };

            let req = SearchRequest {
                query: Some(query),
                size: Some(limit),
                source: Some(source_filter(&requested_fields)),
                ..Default::default()
            };

            // Charged to the query memory pool as for a kNN search.
            let response = client
                .search(&index, &req, BodyLimit::Reserve(&reservation))
                .await
                .map_err(|e| search_error(&index, e))?;

            let batch = knn_hits_to_batch(
                &response.hits.hits,
                &schema,
                &source_schema,
                &requested_fields,
                None,
            )?;
            drop(response);
            reservation.free();

            if let Some(proj) = &projection {
                Ok(batch.project(proj)?)
            } else {
                Ok(batch)
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            projected_schema,
            stream,
        )))
    }
}

/// Build a search result schema from primary key fields plus a `_score` column.
#[must_use]
pub fn search_result_schema(primary_fields: &[Field], extra_fields: &[Field]) -> SchemaRef {
    let mut fields: Vec<Field> = primary_fields.to_vec();
    fields.extend_from_slice(extra_fields);
    fields.push(Field::new(ES_SCORE_COLUMN_NAME, DataType::Float64, true));
    Arc::new(Schema::new(fields))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn embedding_field(name: &str) -> Field {
        Field::new(
            name,
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 3),
            true,
        )
    }

    /// `id` is a non-nullable key, `title` a nullable column, `body_embedding` the returned
    /// name of the stored vector field `embedding`.
    fn knn_schema() -> SchemaRef {
        search_result_schema(
            &[Field::new("id", DataType::Int64, false)],
            &[
                Field::new("title", DataType::Utf8, true),
                embedding_field("body_embedding"),
            ],
        )
    }

    fn projected(schema: &SchemaRef, names: &[&str]) -> SchemaRef {
        let indices: Vec<usize> = names
            .iter()
            .map(|name| schema.index_of(name).expect("column is in the schema"))
            .collect();
        Arc::new(schema.project(&indices).expect("project the schema"))
    }

    const ALIAS: Option<(&str, &str)> = Some(("embedding", "body_embedding"));

    #[test]
    fn source_filter_leaves_out_the_stored_vector_when_it_is_not_returned() {
        let schema = knn_schema();
        let filter = source_filter(&source_fields(
            &schema,
            &projected(&schema, &["id", "_score"]),
            ALIAS,
        ));
        assert_eq!(filter, serde_json::json!({ "includes": ["id"] }));
    }

    #[test]
    fn source_filter_requests_the_stored_vector_when_its_column_is_returned() {
        let schema = knn_schema();
        let filter = source_filter(&source_fields(
            &schema,
            &projected(&schema, &["id", "title", "body_embedding", "_score"]),
            ALIAS,
        ));
        assert_eq!(
            filter,
            serde_json::json!({ "includes": ["id", "title", "body_embedding", "embedding"] })
        );
    }

    #[test]
    fn source_filter_keeps_a_non_nullable_column_that_is_not_returned() {
        // Every column is built before projecting, so the non-nullable key must still be
        // read, or the batch could not be built.
        let schema = knn_schema();
        let filter = source_filter(&source_fields(
            &schema,
            &projected(&schema, &["_score"]),
            ALIAS,
        ));
        assert_eq!(filter, serde_json::json!({ "includes": ["id"] }));
    }

    #[test]
    fn source_filter_turns_source_off_when_no_document_field_is_needed() {
        let schema = search_result_schema(&[Field::new("_id", DataType::Utf8, true)], &[]);
        let filter = source_filter(&source_fields(&schema, &schema, None));
        assert_eq!(filter, serde_json::Value::Bool(false));
    }

    /// A hit as Elasticsearch returns it for a search with `_source` filter `includes`.
    fn hit(id: i64, source: &serde_json::Value) -> elasticsearch::Hit {
        serde_json::from_value(serde_json::json!({
            "_id": id.to_string(),
            "_score": 1.0,
            "_source": source,
        }))
        .expect("a search hit")
    }

    #[test]
    fn knn_hits_to_batch_does_not_decode_a_non_nullable_field_the_search_left_out() {
        // `body` is a non-nullable document field that is no result column, so the search
        // leaves it out of `_source`; decoding it anyway would put nulls in a non-nullable
        // column and fail the search.
        let output = knn_schema();
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("title", DataType::Utf8, true),
            Field::new("body", DataType::Utf8, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), 3),
                true,
            ),
        ]));
        let fields = source_fields(
            &output,
            &projected(&output, &["id", "title", "_score"]),
            ALIAS,
        );
        assert_eq!(fields, ["id", "title"]);
        let hits = [
            hit(3, &serde_json::json!({ "id": 3, "title": "gamma" })),
            hit(2, &serde_json::json!({ "id": 2, "title": "beta" })),
        ];

        let batch = knn_hits_to_batch(&hits, &output, &source_schema, &fields, ALIAS)
            .expect("the hits convert to a batch");

        assert_eq!(batch.schema(), output);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("`id` is Int64");
        assert_eq!(ids.iter().collect::<Vec<_>>(), [Some(3), Some(2)]);
        let titles = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("`title` is Utf8");
        assert_eq!(
            titles.iter().collect::<Vec<_>>(),
            [Some("gamma"), Some("beta")]
        );
        // The embedding column is not returned, so it was not requested and is projected
        // away; until then it holds nulls.
        assert_eq!(batch.column(2).null_count(), 2);
        // `_score` is hit metadata, read whatever `_source` holds.
        assert_eq!(batch.column(3).null_count(), 0);
    }
}

#[cfg(test)]
mod knn_num_candidates_tests {
    use super::{MAX_KNN_NUM_CANDIDATES, knn_num_candidates};

    #[test]
    fn num_candidates_doubles_k_up_to_the_elasticsearch_maximum() {
        assert_eq!(knn_num_candidates(5), 10);
        assert_eq!(knn_num_candidates(1_251), 2_502);
        assert_eq!(knn_num_candidates(5_001), MAX_KNN_NUM_CANDIDATES);
        assert_eq!(knn_num_candidates(10_000), MAX_KNN_NUM_CANDIDATES);
    }
}
