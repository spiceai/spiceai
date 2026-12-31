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

//! Arrow [`TableProvider`] implementation for an Azure Cosmos DB `NoSQL`
//! container.
//!
//! The provider executes a single Cosmos SQL query (defaulting to
//! `SELECT * FROM c`) against the configured container, infers an Arrow
//! schema from a sample of documents on first access, and streams the full
//! result set into record batches via `arrow::json::ReaderBuilder`.
//!
//! This is an RC-quality implementation with the following current
//! limitations:
//! * Read-only (no INSERT / UPDATE / DELETE).
//! * Projection and filter push-down apply only to the default query; a custom
//!   `query` is run as written and filtered locally. Pushed filters are
//!   supersets that `DataFusion` filters again (see [`super::filter`]).
//! * Schema inferred from a sample; pin the schema via the dataset
//!   `columns:` spicepod property when stability is required.
//! * Cosmos DB Rust SDK 0.30 has limited cross-partition capabilities; see
//!   the module-level documentation.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::json::ReaderBuilder;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::{Result as DataFusionResult, project_schema};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    execution_plan::{Boundedness, EmissionType},
};
use datafusion::prelude::Expr;
use datafusion_table_providers::UnsupportedTypeAction;
use futures::StreamExt;
use serde_json::Value;
use snafu::ResultExt;

use azure_core::http::headers::{HeaderName, HeaderValue};
use azure_data_cosmos::clients::ContainerClient;
use azure_data_cosmos::{FeedPager, PartitionKey, Query, QueryOptions};
use data_connector_api::declared_types::with_declared_types;

use super::filter::{Parameters, Translator, property};
use super::resilience::{
    CosmosResilienceConfig, ResilienceError, retry_delay, run_with_resilience,
};
use super::schema::{infer_schema, strip_system_fields};
use super::{DEFAULT_SCHEMA_INFER_MAX_RECORDS, EmptyContainerSnafu, Error, JsonDecodeSnafu};

/// Number of documents emitted per `RecordBatch` when streaming results.
const STREAM_BATCH_SIZE: usize = 1024;

/// Header that carries the position a query's next page starts from.
const CONTINUATION_HEADER: HeaderName = HeaderName::from_static("x-ms-continuation");

/// Configuration for a single Cosmos DB dataset.
#[derive(Debug, Clone)]
pub struct CosmosDBTableProviderConfig {
    pub database: String,
    pub container: String,
    /// Cosmos SQL query to execute. Defaults to `SELECT * FROM c`.
    pub query: String,
    /// Number of documents sampled when inferring the schema.
    pub schema_infer_max_records: usize,
    /// How to handle columns whose type Cosmos DB cannot represent (e.g.
    /// all-null samples that Arrow's JSON inference returns as
    /// [`DataType::Null`]). Defaults to [`UnsupportedTypeAction::Warn`].
    pub unsupported_type_action: UnsupportedTypeAction,
    /// The types the dataset declares for its columns, applied to the inferred schema.
    pub declared_types: Option<SchemaRef>,
    pub resilience: CosmosResilienceConfig,
}

impl CosmosDBTableProviderConfig {
    #[must_use]
    pub fn new(
        database: impl Into<String>,
        container: impl Into<String>,
        query: impl Into<String>,
    ) -> Self {
        Self {
            database: database.into(),
            container: container.into(),
            query: query.into(),
            schema_infer_max_records: DEFAULT_SCHEMA_INFER_MAX_RECORDS,
            unsupported_type_action: UnsupportedTypeAction::Warn,
            declared_types: None,
            resilience: CosmosResilienceConfig::default(),
        }
    }

    #[must_use]
    pub fn with_schema_infer_max_records(mut self, n: usize) -> Self {
        self.schema_infer_max_records = n;
        self
    }

    #[must_use]
    pub fn with_resilience(mut self, resilience: CosmosResilienceConfig) -> Self {
        self.resilience = resilience;
        self
    }

    #[must_use]
    pub fn with_declared_types(mut self, declared_types: Option<SchemaRef>) -> Self {
        self.declared_types = declared_types;
        self
    }

    #[must_use]
    pub fn with_unsupported_type_action(mut self, action: UnsupportedTypeAction) -> Self {
        self.unsupported_type_action = action;
        self
    }
}

/// Arrow [`TableProvider`] backed by an Azure Cosmos DB container.
#[derive(Clone)]
pub struct CosmosDBTableProvider {
    container_client: ContainerClient,
    endpoint: Arc<str>,
    config: Arc<CosmosDBTableProviderConfig>,
    schema: SchemaRef,
}

impl std::fmt::Debug for CosmosDBTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CosmosDBTableProvider")
            .field("endpoint", &self.endpoint)
            .field("config", &self.config)
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl CosmosDBTableProvider {
    /// Build a new table provider, inferring the schema by sampling a batch
    /// of documents from the container.
    ///
    /// `container_client` is pre-built for the `(database, container)` pair
    /// carried on `config`; `endpoint` is the Cosmos account endpoint used for
    /// resilience keying and error messages.
    ///
    /// # Errors
    /// Returns an error if the sample query fails or the container is empty.
    pub async fn try_new(
        container_client: ContainerClient,
        endpoint: Arc<str>,
        config: CosmosDBTableProviderConfig,
    ) -> Result<Self, Error> {
        let samples = fetch_samples(
            &container_client,
            &endpoint,
            &config.database,
            &config.container,
            &config.query,
            config.schema_infer_max_records,
            &config.resilience,
        )
        .await?;

        if samples.is_empty() {
            return EmptyContainerSnafu {
                database: config.database.clone(),
                container: config.container.clone(),
            }
            .fail();
        }

        let inferred =
            with_declared_types(infer_schema(&samples)?, config.declared_types.as_deref());
        let schema = apply_unsupported_type_action(
            &inferred,
            config.unsupported_type_action,
            &config.database,
            &config.container,
        )?;

        Ok(Self {
            container_client,
            endpoint,
            config: Arc::new(config),
            schema,
        })
    }

    /// Whether scans may rewrite the query: only the default one, which a
    /// projection and conditions extend without changing what it means.
    fn pushes_down(&self) -> bool {
        self.config
            .query
            .trim()
            .eq_ignore_ascii_case(super::DEFAULT_QUERY)
    }

    #[must_use]
    pub fn schema_ref(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Apply the configured [`UnsupportedTypeAction`] to an inferred schema.
///
/// For Cosmos DB, the only type Arrow's JSON inference can produce that
/// downstream query engines may refuse is [`DataType::Null`] — it appears when
/// every sampled document has `null` for a field.
fn apply_unsupported_type_action(
    inferred: &SchemaRef,
    action: UnsupportedTypeAction,
    database: &str,
    container: &str,
) -> Result<SchemaRef, Error> {
    if !schema_has_unsupported_columns(inferred) {
        return Ok(Arc::clone(inferred));
    }

    let mut kept: Vec<Arc<Field>> = Vec::with_capacity(inferred.fields().len());
    for field in inferred.fields() {
        if is_unsupported_cosmos_field(field) {
            match action {
                UnsupportedTypeAction::Error => {
                    return Err(Error::UnsupportedColumn {
                        database: database.to_string(),
                        container: container.to_string(),
                        column: field.name().clone(),
                        data_type: format!("{:?}", field.data_type()),
                    });
                }
                UnsupportedTypeAction::Warn => {
                    tracing::warn!(
                        database = %database,
                        container = %container,
                        column = %field.name(),
                        data_type = %format!("{:?}", field.data_type()),
                        "Dropping column '{}' from Cosmos DB dataset {database}.{container}: Arrow inferred an unsupported data type ({:?}). All sampled documents were null for this field — populate the field or pin a schema via `columns:` to override.",
                        field.name(),
                        field.data_type()
                    );
                }
                UnsupportedTypeAction::Ignore => {
                    // Silently drop the column.
                }
                UnsupportedTypeAction::String => {
                    kept.push(Arc::new(Field::new(
                        field.name(),
                        DataType::Utf8,
                        field.is_nullable(),
                    )));
                }
            }
        } else {
            kept.push(Arc::<Field>::clone(field));
        }
    }

    Ok(Arc::new(Schema::new(kept)))
}

fn is_unsupported_cosmos_field(field: &Arc<Field>) -> bool {
    matches!(field.data_type(), DataType::Null)
}

fn schema_has_unsupported_columns(schema: &SchemaRef) -> bool {
    schema.fields().iter().any(is_unsupported_cosmos_field)
}

/// Sample up to `limit` documents from the container for schema inference.
///
/// Wrapped by [`run_with_resilience`] so the whole sampling operation is
/// retried (with fresh pager construction) on transient errors, bounded by
/// the configured retry budget.
async fn fetch_samples(
    container_client: &ContainerClient,
    endpoint: &str,
    database: &str,
    container: &str,
    query: &str,
    limit: usize,
    resilience: &CosmosResilienceConfig,
) -> Result<Vec<Value>, Error> {
    run_with_resilience(resilience, endpoint, || async {
        let mut pager = container_client.query_items::<Value>(query, (), None)?;
        let mut samples = Vec::with_capacity(limit.min(1024));
        while samples.len() < limit {
            match pager.next().await {
                Some(Ok(doc)) => samples.push(strip_system_fields(doc)),
                Some(Err(e)) => return Err(e),
                None => break,
            }
        }
        Ok(samples)
    })
    .await
    .map_err(|e| match e {
        ResilienceError::Disabled => Error::ConnectorDisabled {
            endpoint: endpoint.to_string(),
        },
        ResilienceError::Request(source) => Error::QueryFailed {
            database: database.to_string(),
            container: container.to_string(),
            source: Box::new(source),
        },
    })
}

#[async_trait]
impl TableProvider for CosmosDBTableProvider {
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
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let projected_schema = project_schema(&self.schema, projection)?;

        let (query, decode) = if self.pushes_down() {
            (
                self.pushed_down_query(&projected_schema, filters),
                Decode::Projected,
            )
        } else {
            (
                CosmosQuery {
                    text: self.config.query.clone(),
                    parameters: Vec::new(),
                },
                Decode::Full(projection.map(<[usize]>::to_vec)),
            )
        };

        Ok(Arc::new(CosmosDBExec::new(
            self.container_client.clone(),
            Arc::clone(&self.endpoint),
            Arc::clone(&self.config),
            Arc::clone(&self.schema),
            projected_schema,
            query,
            decode,
            limit,
        )))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        if !self.pushes_down() {
            return Ok(vec![
                TableProviderFilterPushDown::Unsupported;
                filters.len()
            ]);
        }
        let translator = Translator::new(&self.schema);
        Ok(filters.iter().map(|f| translator.classify(f)).collect())
    }
}

impl CosmosDBTableProvider {
    /// `SELECT` of the projected properties `WHERE` the filters' conditions,
    /// read across every logical partition. An equality on the partition key
    /// does not narrow it to one: the condition keeps a partition key of
    /// another JSON type, so that it fails decoding as it would unfiltered, and
    /// such a key lies in a logical partition of its own.
    fn pushed_down_query(&self, projected: &SchemaRef, filters: &[Expr]) -> CosmosQuery {
        let translator = Translator::new(&self.schema);
        let mut parameters = Parameters::default();
        // A document with none of the projected properties still counts as a
        // row; `id` is on every document, so an empty projection reads it.
        let columns: Vec<String> = if projected.fields().is_empty() {
            vec![property("id")]
        } else {
            projected
                .fields()
                .iter()
                .map(|f| property(f.name()))
                .collect()
        };
        let conditions: Vec<String> = filters
            .iter()
            .filter_map(|f| translator.condition(f, &mut parameters))
            .collect();
        let mut text = format!("SELECT {} FROM c", columns.join(", "));
        if !conditions.is_empty() {
            text.push_str(" WHERE ");
            text.push_str(&conditions.join(" AND "));
        }
        CosmosQuery {
            text,
            parameters: parameters.into_named(),
        }
    }
}

/// The query a scan runs.
#[derive(Debug, Clone)]
struct CosmosQuery {
    text: String,
    parameters: Vec<(String, Value)>,
}

/// How documents become rows.
#[derive(Debug, Clone)]
enum Decode {
    /// Documents hold the projected properties; decode them as they are.
    Projected,
    /// Documents are whole; decode the full schema, then take these columns.
    Full(Option<Vec<usize>>),
}

/// [`ExecutionPlan`] that streams documents from a Cosmos DB container and
/// converts them into Arrow record batches.
struct CosmosDBExec {
    container_client: ContainerClient,
    endpoint: Arc<str>,
    config: Arc<CosmosDBTableProviderConfig>,
    /// Full (un-projected) schema used when decoding JSON.
    full_schema: SchemaRef,
    /// Schema presented to `DataFusion` after projection.
    projected_schema: SchemaRef,
    query: CosmosQuery,
    decode: Decode,
    /// The most rows to read.
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl CosmosDBExec {
    #[expect(clippy::too_many_arguments)]
    fn new(
        container_client: ContainerClient,
        endpoint: Arc<str>,
        config: Arc<CosmosDBTableProviderConfig>,
        full_schema: SchemaRef,
        projected_schema: SchemaRef,
        query: CosmosQuery,
        decode: Decode,
        limit: Option<usize>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&projected_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            container_client,
            endpoint,
            config,
            full_schema,
            projected_schema,
            query,
            decode,
            limit,
            properties,
        }
    }
}

impl std::fmt::Debug for CosmosDBExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("CosmosDBExec")
            .field("database", &self.config.database)
            .field("container", &self.config.container)
            .field("query", &self.query.text)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for CosmosDBExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "CosmosDBExec: database={}, container={}, query={}",
            self.config.database, self.config.container, self.query.text
        )?;
        if !self.query.parameters.is_empty() {
            let parameters: Vec<String> = self
                .query
                .parameters
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect();
            write!(f, ", parameters=[{}]", parameters.join(", "))?;
        }
        if let Some(limit) = self.limit {
            write!(f, ", limit={limit}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for CosmosDBExec {
    fn name(&self) -> &'static str {
        "CosmosDBExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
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
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let mut builder = RecordBatchReceiverStream::builder(Arc::clone(&self.projected_schema), 2);
        let tx = builder.tx();

        let container_client = self.container_client.clone();
        let endpoint = Arc::clone(&self.endpoint);
        let config = Arc::clone(&self.config);
        let full_schema = Arc::clone(&self.full_schema);
        let projected_schema = Arc::clone(&self.projected_schema);
        let query = self.query.clone();
        let decode = self.decode.clone();
        let limit = self.limit;

        builder.spawn(async move {
            if config.resilience.disabled.load(Ordering::Acquire) {
                return Err(to_df_error(Error::ConnectorDisabled {
                    endpoint: endpoint.to_string(),
                }));
            }

            let query_failed = |err: azure_core::Error| -> DataFusionError {
                to_df_error(Error::QueryFailed {
                    database: config.database.clone(),
                    container: config.container.clone(),
                    source: Box::new(err),
                })
            };

            let mut request = Query::from(query.text.as_str());
            for (name, value) in &query.parameters {
                request = request
                    .with_parameter(name.clone(), value)
                    .map_err(query_failed)?;
            }
            // Where the next page starts; `None` is the first.
            let mut next_page: Option<String> = None;

            let to_batch = |docs: &[Value]| match &decode {
                Decode::Projected => decode_batch(docs, &projected_schema, None),
                Decode::Full(projection) => decode_batch(docs, &full_schema, projection.as_deref()),
            };
            let limit = limit.unwrap_or(usize::MAX);
            let batch_size = limit.clamp(1, STREAM_BATCH_SIZE);
            let mut buffer: Vec<Value> = Vec::with_capacity(batch_size);
            let mut read = 0_usize;

            while read < limit {
                let (docs, continuation) = fetch_page(
                    &container_client,
                    &request,
                    next_page.as_deref(),
                    &config.resilience,
                    &endpoint,
                )
                .await
                .map_err(|e| match e {
                    ResilienceError::Disabled => to_df_error(Error::ConnectorDisabled {
                        endpoint: endpoint.to_string(),
                    }),
                    ResilienceError::Request(err) => query_failed(err),
                })?;

                for doc in docs.into_iter().take(limit - read) {
                    buffer.push(strip_system_fields(doc));
                    read += 1;

                    if buffer.len() >= batch_size {
                        let batch = to_batch(&buffer).map_err(to_df_error)?;
                        buffer.clear();
                        if tx.send(Ok(batch)).await.is_err() {
                            // Receiver dropped; stop scanning.
                            return Ok(());
                        }
                    }
                }

                if continuation.is_none() {
                    break;
                }
                next_page = continuation;
            }

            if !buffer.is_empty() {
                let batch = to_batch(&buffer).map_err(to_df_error)?;
                let _ = tx.send(Ok(batch)).await;
            }

            Ok::<_, DataFusionError>(())
        });

        Ok(builder.build())
    }
}

/// The documents of one page of `query`, and where the next page starts.
///
/// The page has its own retries and its own slot among the account's concurrent
/// requests, given back before the caller hands the documents on. A page yields
/// its documents only once all of it has arrived, so a retry repeats no row.
async fn fetch_page(
    container_client: &ContainerClient,
    query: &Query,
    continuation: Option<&str>,
    resilience: &CosmosResilienceConfig,
    endpoint: &str,
) -> Result<(Vec<Value>, Option<String>), ResilienceError> {
    let _slot = resilience.request_slot().await?;
    let mut attempt = 0_u32;
    loop {
        let page = match query_from(container_client, query, continuation) {
            Ok(pager) => pager.into_pages().next().await,
            Err(err) => return Err(ResilienceError::Request(err)),
        };
        match page {
            Some(Ok(page)) => {
                let (docs, next_page, _headers) = page.deconstruct();
                return Ok((docs, next_page));
            }
            Some(Err(err)) => {
                let Some(delay) = retry_delay(resilience, endpoint, attempt, &err) else {
                    return Err(ResilienceError::Request(err));
                };
                tokio::time::sleep(delay).await;
                attempt += 1;
            }
            None => return Ok((Vec::new(), None)),
        }
    }
}

/// Pages of `query` across every logical partition, from the page that
/// `continuation` names, or from the first.
fn query_from(
    container_client: &ContainerClient,
    query: &Query,
    continuation: Option<&str>,
) -> azure_core::Result<FeedPager<Value>> {
    let mut options = QueryOptions::default();
    if let Some(continuation) = continuation {
        options.custom_headers.insert(
            CONTINUATION_HEADER,
            HeaderValue::from(continuation.to_string()),
        );
    }
    container_client.query_items::<Value>(query.clone(), PartitionKey::EMPTY, Some(options))
}

fn decode_batch(
    docs: &[Value],
    full_schema: &SchemaRef,
    projection: Option<&[usize]>,
) -> Result<RecordBatch, Error> {
    // With no column to decode, the documents are only counted.
    if full_schema.fields().is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(full_schema),
            vec![],
            &arrow::array::RecordBatchOptions::new().with_row_count(Some(docs.len())),
        )
        .context(JsonDecodeSnafu);
    }
    // Hand the Value slice directly to arrow-json's serde-aware decoder,
    // avoiding the NDJSON serialize -> parse round-trip.
    let mut decoder = ReaderBuilder::new(Arc::clone(full_schema))
        .build_decoder()
        .context(JsonDecodeSnafu)?;

    if !docs.is_empty() {
        decoder.serialize(docs).context(JsonDecodeSnafu)?;
    }

    let full_batch = decoder
        .flush()
        .context(JsonDecodeSnafu)?
        .unwrap_or_else(|| RecordBatch::new_empty(Arc::clone(full_schema)));

    if let Some(indices) = projection {
        full_batch.project(indices).context(JsonDecodeSnafu)
    } else {
        Ok(full_batch)
    }
}

fn to_df_error(e: Error) -> DataFusionError {
    DataFusionError::External(Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use serde_json::json;

    fn sample_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("count", DataType::Int64, true),
        ]))
    }

    #[test]
    fn decode_batch_decodes_multiple_documents() {
        let schema = sample_schema();
        let docs = vec![
            json!({"id": "a", "count": 1}),
            json!({"id": "b", "count": 2}),
            json!({"id": "c", "count": 3}),
        ];
        let batch = decode_batch(&docs, &schema, None).expect("decode_batch failed");
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 2);

        let id_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("column 0 should be StringArray");
        assert_eq!(id_col.value(0), "a");
        assert_eq!(id_col.value(2), "c");

        let count_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("column 1 should be Int64Array");
        assert_eq!(count_col.value(0), 1);
        assert_eq!(count_col.value(2), 3);
    }

    #[test]
    fn decode_batch_applies_projection() {
        let schema = sample_schema();
        let docs = vec![json!({"id": "a", "count": 1})];
        // Project only the second column (`count`).
        let batch =
            decode_batch(&docs, &schema, Some(&[1])).expect("decode_batch with projection failed");
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "count");
    }

    #[test]
    fn decode_batch_handles_empty_input() {
        let schema = sample_schema();
        let batch = decode_batch(&[], &schema, None).expect("decode_batch on empty input failed");
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 2);
    }

    #[test]
    fn decode_batch_fills_missing_fields_with_null() {
        // Cosmos documents are schemaless — some docs may omit fields the
        // inferred schema includes. Those cells must surface as nulls.
        let schema = sample_schema();
        let docs = vec![json!({"id": "a"}), json!({"id": "b", "count": 2})];
        let batch = decode_batch(&docs, &schema, None).expect("decode_batch failed");
        let count_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("column 1 should be Int64Array");
        assert!(count_col.is_null(0));
        assert_eq!(count_col.value(1), 2);
    }

    /// Beta criterion: the connector must handle datasets whose column count
    /// matches the source limit. Cosmos DB has no formal column cap, but
    /// production tenants routinely store 1024+ top-level fields. Build a
    /// synthetic schema + document of that size and verify end-to-end
    /// JSON-to-Arrow decoding does not OOM or regress.
    #[test]
    fn decode_batch_handles_wide_schema() {
        const COLS: usize = 1024;
        let fields: Vec<Field> = (0..COLS)
            .map(|i| Field::new(format!("col_{i}"), DataType::Int64, true))
            .collect();
        let schema = Arc::new(Schema::new(fields));

        let mut obj = serde_json::Map::with_capacity(COLS);
        for i in 0..COLS {
            obj.insert(format!("col_{i}"), json!(i64::try_from(i).unwrap_or(0)));
        }
        let docs = vec![Value::Object(obj)];

        let batch = decode_batch(&docs, &schema, None).expect("decode_batch on wide schema failed");
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), COLS);
        let mid = batch
            .column(COLS / 2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("middle column should be Int64Array");
        assert_eq!(mid.value(0), i64::try_from(COLS / 2).unwrap_or(0));
    }

    fn schema_with_null_column() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("always_null", DataType::Null, true),
        ]))
    }

    #[test]
    fn unsupported_type_action_warn_drops_null_columns() {
        let schema = schema_with_null_column();
        let projected =
            apply_unsupported_type_action(&schema, UnsupportedTypeAction::Warn, "db", "container")
                .expect("Warn action should succeed");
        assert_eq!(projected.fields().len(), 1);
        assert_eq!(projected.field(0).name(), "id");
    }

    #[test]
    fn unsupported_type_action_ignore_drops_silently() {
        let schema = schema_with_null_column();
        let projected = apply_unsupported_type_action(
            &schema,
            UnsupportedTypeAction::Ignore,
            "db",
            "container",
        )
        .expect("Ignore action should succeed");
        assert_eq!(projected.fields().len(), 1);
    }

    #[test]
    fn unsupported_type_action_string_coerces_to_utf8() {
        let schema = schema_with_null_column();
        let projected = apply_unsupported_type_action(
            &schema,
            UnsupportedTypeAction::String,
            "db",
            "container",
        )
        .expect("String action should succeed");
        assert_eq!(projected.fields().len(), 2);
        assert_eq!(projected.field(1).data_type(), &DataType::Utf8);
    }

    #[test]
    fn unsupported_type_action_error_surfaces_to_caller() {
        let schema = schema_with_null_column();
        let err =
            apply_unsupported_type_action(&schema, UnsupportedTypeAction::Error, "db", "container")
                .expect_err("Error action should fail on unsupported column");
        assert!(matches!(err, Error::UnsupportedColumn { .. }));
    }

    #[test]
    fn unsupported_type_action_is_noop_on_clean_schema() {
        let schema = sample_schema();
        let projected =
            apply_unsupported_type_action(&schema, UnsupportedTypeAction::Error, "db", "container")
                .expect("Error action on clean schema should succeed");
        assert!(Arc::ptr_eq(&schema, &projected));
    }

    /// More documents than a scan buffers for a consumer that is yet to read.
    const DOCUMENTS: usize = STREAM_BATCH_SIZE * 8;

    /// An account whose containers all hold `DOCUMENTS` documents, in pages of
    /// one batch.
    async fn account() -> wiremock::MockServer {
        let server = wiremock::MockServer::start().await;
        let location = json!([{"name": "local", "databaseAccountEndpoint": server.uri()}]);
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(json!({
                "_self": "", "id": "mock", "_rid": "mock", "media": "//media/",
                "addresses": "//addresses/", "_dbs": "//dbs/",
                "writableLocations": location, "readableLocations": location,
                "enableMultipleWriteLocations": false,
                "userConsistencyPolicy": {"defaultConsistencyLevel": "Session"},
            })))
            .mount(&server)
            .await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(|request: &wiremock::Request| {
                let start: usize = request
                    .headers
                    .get("x-ms-continuation")
                    .and_then(|token| token.to_str().ok()?.parse().ok())
                    .unwrap_or(0);
                let end = (start + STREAM_BATCH_SIZE).min(DOCUMENTS);
                let documents: Vec<Value> = (start..end)
                    .map(|i| json!({"id": i.to_string(), "count": i}))
                    .collect();
                let page = wiremock::ResponseTemplate::new(200)
                    .set_body_json(json!({"_rid": "r", "Documents": documents}));
                if end < DOCUMENTS {
                    page.insert_header("x-ms-continuation", end.to_string().as_str())
                } else {
                    page
                }
            })
            .mount(&server)
            .await;
        server
    }

    async fn scan(
        server: &wiremock::MockServer,
        container: &str,
        resilience: &CosmosResilienceConfig,
    ) -> SendableRecordBatchStream {
        let (client, endpoint) = crate::cosmosdb::build_container_client(
            crate::cosmosdb::CosmosDBCredential::Key {
                endpoint: server.uri(),
                key: "c3BpY2U=".to_string(),
            },
            "db",
            container,
        )
        .expect("the client should build");
        let config =
            CosmosDBTableProviderConfig::new("db", container, crate::cosmosdb::DEFAULT_QUERY)
                .with_resilience(resilience.clone());
        let provider = CosmosDBTableProvider::try_new(client, endpoint, config)
            .await
            .expect("the schema should be inferred");
        let session = datafusion::prelude::SessionContext::new();
        provider
            .scan(&session.state(), None, &[], None)
            .await
            .expect("the scan should plan")
            .execute(0, session.task_ctx())
            .expect("the scan should start")
    }

    /// The ids a scan returns, in order.
    async fn ids(mut stream: SendableRecordBatchStream) -> Vec<String> {
        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.expect("the scan should succeed");
            let column = batch
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .expect("id should be a string column");
            ids.extend(column.iter().flatten().map(str::to_string));
        }
        ids
    }

    /// A join reads one table to its end before the other. When the scan it
    /// reads second takes the account's only slot first, the first scan must
    /// still finish, and neither may miss or repeat a document.
    #[tokio::test]
    async fn an_unread_scan_does_not_block_another() {
        let server = account().await;
        let resilience = CosmosResilienceConfig {
            semaphore: Some(Arc::new(tokio::sync::Semaphore::new(1))),
            ..CosmosResilienceConfig::default()
        };
        let expected: Vec<String> = (0..DOCUMENTS).map(|i| i.to_string()).collect();

        let mut unread = scan(&server, "unread", &resilience).await;
        // Its first batch shows that it has run ahead of the second scan.
        let first = unread
            .next()
            .await
            .expect("the scan should return rows")
            .expect("the first batch should decode");
        assert_eq!(first.num_rows(), STREAM_BATCH_SIZE);

        let read = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            ids(scan(&server, "read", &resilience).await).await
        })
        .await
        .expect("a scan nobody reads should not hold the account's only slot");
        assert_eq!(read, expected);

        assert_eq!(ids(unread).await, expected[STREAM_BATCH_SIZE..]);
        assert_eq!(resilience.inflight.load(Ordering::Relaxed), 0);
    }
}
