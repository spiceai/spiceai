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

use arrow::{
    array::{Array, RecordBatch},
    datatypes::{Field, Schema, SchemaRef},
    ipc::reader::StreamReader,
};
use async_trait::async_trait;
use datafusion::{
    datasource::TableProvider,
    error::DataFusionError,
    execution::SendableRecordBatchStream,
    physical_plan::stream::RecordBatchStreamAdapter,
    sql::{TableReference, unparser::dialect},
};
use datafusion_table_providers::sql::{
    db_connection_pool::{
        DbConnectionPool, JoinPushDown,
        dbconnection::{self, AsyncDbConnection, DbConnection},
    },
    sql_provider_datafusion::SqlTable,
};
use futures::{Stream, StreamExt, TryStreamExt, stream};
use reqwest::{Client, ClientBuilder};
use serde_json::{Value, json};
use snafu::{Snafu, prelude::*};
use std::{
    fmt::{Display, Formatter},
    io::Cursor,
    pin::Pin,
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use token_provider::TokenProvider;
use util::fibonacci_backoff::{Backoff, FibonacciBackoffBuilder};

mod datatypes;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Not implemented"))]
    NotImplemented,

    #[snafu(display("HTTP client build failed: {source}"))]
    ClientBuildFailed { source: reqwest::Error },

    #[snafu(display("Databricks datatype {ty} not supported"))]
    UnsupportedType { ty: String },

    #[snafu(display("Unable to retrieve schema: {reason}"))]
    UnableToRetrieveSchema { reason: String },

    #[snafu(display(
        "Warehouse is not ready (state: '{state}'). Verify the warehouse state and try again later."
    ))]
    InvalidWarehouseState { state: String },

    #[snafu(display("Unexpected Statement execution state: '{state}'."))]
    UnexpectedStatementState { state: String },

    #[snafu(display("Query canceled or timed out (state: 'CANCELED')."))]
    QueryCanceled,

    #[snafu(display("Long-running operations are not supported (state: 'RUNNING')."))]
    QueryStillRunning,

    #[snafu(display("HTTP request failed: {source}"))]
    HttpRequestFailed { source: reqwest::Error },

    #[snafu(display("JSON parsing failed: {source}"))]
    JsonParsingFailed { source: reqwest::Error },

    #[snafu(display("Missing JSON field: {field}"))]
    MissingJsonField { field: String },

    #[snafu(display("Invalid JSON array: {field}"))]
    InvalidJsonArray { field: String },

    #[snafu(display(
        "Failed to deserialize external link: `{field}` is missing or is not {expected}"
    ))]
    DeserializeExternalLinkFailed {
        field: &'static str,
        expected: &'static str,
    },

    #[snafu(display("Failed to read Arrow stream: {source}"))]
    ArrowStreamReadFailed { source: arrow::error::ArrowError },

    #[snafu(display("Failed to create table provider: {source}"))]
    TableProviderCreationFailed { source: DataFusionError },

    #[snafu(display("Failed to initialize SQL table: {source}"))]
    SqlTableInitializationFailed {
        source: datafusion_table_providers::sql::sql_provider_datafusion::Error,
    },

    #[snafu(display("A fully-qualified path is required: {reason}"))]
    FullyQualifiedPath { reason: String },

    #[snafu(display("Failed to parse Databricks datatype: {reason}"))]
    ParseError { reason: String },

    #[snafu(display(
        "Failed to execute the query. {message} Verify the query is valid, or report a bug at: https://github.com/spiceai/spiceai/issues"
    ))]
    QueryFailure { message: String },
}

/// Main struct for interacting with Databricks SQL Warehouse
pub struct DatabricksSqlWarehouse {
    pool: Arc<dyn DbConnectionPool<Arc<SqlWarehouseApi>, &'static dyn Sync> + Send + Sync>,
}

impl DatabricksSqlWarehouse {
    /// Creates a new Databricks SQL Warehouse instance
    pub fn new(
        endpoint: &str,
        sql_warehouse_id: &str,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Result<Self, Error> {
        let api = Arc::new(SqlWarehouseApi::new(
            endpoint,
            sql_warehouse_id,
            token_provider,
        )?);
        let pool = Arc::new(SqlWarehouseConnectionPool { api });
        Ok(Self { pool })
    }
}

struct SqlWarehouseConnectionPool {
    api: Arc<SqlWarehouseApi>,
}

#[async_trait]
impl DbConnectionPool<Arc<SqlWarehouseApi>, &'static dyn Sync> for SqlWarehouseConnectionPool {
    async fn connect(
        &self,
    ) -> Result<
        Box<dyn DbConnection<Arc<SqlWarehouseApi>, &'static dyn Sync>>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        Ok(Box::new(SqlWarehouseConnection {
            api: Arc::clone(&self.api),
        }))
    }

    fn join_push_down(&self) -> JoinPushDown {
        JoinPushDown::AllowedFor(self.api.sql_warehouse_id.clone())
    }
}

// https://docs.databricks.com/api/workspace/statementexecution/executestatement#status-error
// states: Enum: PENDING | RUNNING | SUCCEEDED | FAILED | CANCELED | CLOSED
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum ResponseStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    Canceled,
    Closed,
}

impl Display for ResponseStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            ResponseStatus::Pending => write!(f, "PENDING"),
            ResponseStatus::Running => write!(f, "RUNNING"),
            ResponseStatus::Succeeded => write!(f, "SUCCEEDED"),
            ResponseStatus::Failed => write!(f, "FAILED"),
            ResponseStatus::Canceled => write!(f, "CANCELED"),
            ResponseStatus::Closed => write!(f, "CLOSED"),
        }
    }
}

impl FromStr for ResponseStatus {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "SUCCEEDED" => Ok(Self::Succeeded),
            "FAILED" => Ok(Self::Failed),
            // waiting for warehouse or async query
            "PENDING" => Ok(Self::Pending),
            "RUNNING" => Ok(Self::Running),
            "CANCELED" => Ok(Self::Canceled),
            "CLOSED" => Ok(Self::Closed),
            other => Err(Error::UnexpectedStatementState {
                state: other.to_string(),
            }),
        }
    }
}

/// A failed result chunk download. A chunk URL can carry a storage signature, which
/// `reqwest::Error`'s `Display` would otherwise include.
fn chunk_request_failed(source: reqwest::Error) -> Error {
    Error::HttpRequestFailed {
        source: source.without_url(),
    }
}

/// Removes the query string and fragment from the URL `error` carries, which its `Display`
/// prints. A presigned URL carries its credentials in the query string.
fn redact_error_url(mut error: reqwest::Error) -> reqwest::Error {
    if let Some(url) = error.url_mut() {
        url.set_query(None);
        url.set_fragment(None);
    }
    error
}

/// A failed request for the next result chunk's link, naming its URL without the query string
/// or fragment. The link comes from the warehouse's response, so a presigned URL can stand in
/// its place, and a request, status, or JSON decode error's `Display` prints the URL it carries.
fn next_chunk_link_failed(error: Error) -> Error {
    match error {
        Error::HttpRequestFailed { source } => Error::HttpRequestFailed {
            source: redact_error_url(source),
        },
        Error::JsonParsingFailed { source } => Error::JsonParsingFailed {
            source: redact_error_url(source),
        },
        error => error,
    }
}

/// A result chunk link without its query string or fragment, for a log line. The query string
/// of a presigned link carries its storage credentials.
fn url_without_query(url: &str) -> &str {
    url.find(['?', '#']).map_or(url, |end| &url[..end])
}

/// Traces a statement response by its ID and state. The response can hold presigned result
/// links, so it is not logged.
fn trace_statement_response(response: &Value) {
    tracing::trace!(
        statement_id = response
            .get("statement_id")
            .and_then(serde_json::Value::as_str),
        state = response
            .pointer("/status/state")
            .and_then(serde_json::Value::as_str),
        "Parsing Databricks JSON response"
    );
}

struct SqlWarehouseApi {
    client: Client,
    host: String,
    sql_warehouse_id: String,
    token_provider: Arc<dyn TokenProvider>,
}

impl SqlWarehouseApi {
    fn new(
        host: &str,
        sql_warehouse_id: &str,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Result<Self, Error> {
        let client = ClientBuilder::new()
            .user_agent(super::user_agent())
            .build()
            .context(ClientBuildFailedSnafu)?;

        Ok(Self {
            client,
            host: host.to_string(),
            sql_warehouse_id: sql_warehouse_id.to_string(),
            token_provider,
        })
    }

    async fn get_schema(&self, table: &TableReference) -> Result<SchemaRef, Error> {
        let token = self.token_provider.get_token();
        let payload = self.create_schema_payload(table)?;
        let response = self.execute_sql_statement(&token, &payload).await?;
        schema_from_json(&response)
    }

    fn create_schema_payload(&self, table: &TableReference) -> Result<Value, Error> {
        let table_schema = table.schema().ok_or_else(|| Error::FullyQualifiedPath {
            reason: "missing schema".into(),
        })?;
        let table_catalog = table.catalog().ok_or_else(|| Error::FullyQualifiedPath {
            reason: "missing catalog".into(),
        })?;
        // Escape single quotes by doubling them to prevent SQL injection
        let escaped_table = table.table().replace('\'', "''");
        let escaped_schema = table_schema.replace('\'', "''");
        let escaped_catalog = table_catalog.replace('\'', "''");
        let sql = format!(
            "SELECT column_name, full_data_type, is_nullable FROM information_schema.columns WHERE table_name = '{escaped_table}' AND table_schema = '{escaped_schema}' AND table_catalog = '{escaped_catalog}'"
        );
        Ok(json!({
            "warehouse_id": self.sql_warehouse_id,
            "catalog": table_catalog,
            "schema": table_schema,
            "statement": sql,
        }))
    }

    async fn execute_sql_statement(&self, token: &str, payload: &Value) -> Result<Value, Error> {
        let url = format!("https://{}/api/2.0/sql/statements/", self.host);
        self.client
            .post(&url)
            .bearer_auth(token)
            .json(payload)
            .send()
            .await
            .context(HttpRequestFailedSnafu)?
            .error_for_status()
            .context(HttpRequestFailedSnafu)?
            .json()
            .await
            .context(JsonParsingFailedSnafu)
    }

    async fn get_sql_statement_status(
        &self,
        token: &str,
        statement_id: &str,
    ) -> Result<Value, Error> {
        let url = format!(
            "https://{}/api/2.0/sql/statements/{statement_id}",
            self.host
        );
        self.client
            .get(&url)
            .bearer_auth(token)
            .send()
            .await
            .context(HttpRequestFailedSnafu)?
            .error_for_status()
            .context(HttpRequestFailedSnafu)?
            .json()
            .await
            .context(JsonParsingFailedSnafu)
    }

    // Fetch the arrow data at the external links, repeating for each chunk
    async fn fetch_external_links(
        self: Arc<Self>,
        result_object: Value,
    ) -> Result<SendableRecordBatchStream, Error> {
        let token = self.token_provider.get_token();
        let initial_external_link = Self::extract_external_links(result_object)?;

        // If no external link, return an empty stream
        if initial_external_link.is_none() {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::new(Schema::empty()),
                Box::pin(stream::empty()),
            )));
        }

        let token = token.clone();
        let stream = stream::unfold(initial_external_link, move |current_link| {
            let api = Arc::clone(&self);
            let token = token.clone();
            async move {
                let link = current_link?;

                tracing::trace!(
                    "Fetching chunk {} from {}",
                    link.chunk_index,
                    url_without_query(&link.external_link)
                );

                let bytes = match api.fetch_chunk_data(&link.external_link).await {
                    Ok(bytes) => bytes,
                    Err(e) => return Some((Err(e), None)),
                };

                let batches = match Self::read_arrow_batches(bytes) {
                    Ok(batches) => batches,
                    Err(e) => return Some((Err(e), None)),
                };

                let next_link = match link.next_chunk_internal_link {
                    Some(path) => {
                        let url = format!("https://{}{path}", api.host);
                        match api.fetch_next_chunk_link(&url, &token).await {
                            Ok(next) => next,
                            Err(e) => return Some((Err(e), None)),
                        }
                    }
                    None => None,
                };

                Some((Ok(batches), next_link))
            }
        });

        // Flatten the stream of Vec<RecordBatch> into individual RecordBatch items
        let batch_stream = stream.flat_map(|result| match result {
            Ok(batches) => Box::pin(futures::stream::iter(batches.into_iter().map(Ok)))
                as Pin<Box<dyn Stream<Item = Result<RecordBatch, Error>> + Send>>,
            Err(e) => Box::pin(futures::stream::iter(vec![Err(e)]))
                as Pin<Box<dyn Stream<Item = Result<RecordBatch, Error>> + Send>>,
        });

        // Handle the first batch to extract schema
        let mut batch_stream = batch_stream.boxed();
        let first_batch: RecordBatch = match batch_stream.next().await {
            Some(Ok(batch)) => batch,
            Some(Err(e)) => return Err(e),
            None => {
                return Ok(Box::pin(RecordBatchStreamAdapter::new(
                    Arc::new(Schema::empty()),
                    Box::pin(stream::empty()),
                )));
            }
        };

        let schema = first_batch.schema();
        let run_once = stream::once(async move { Ok(first_batch) });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            Box::pin(run_once.chain(batch_stream))
                .map_err(|e| DataFusionError::Execution(e.to_string())),
        )))
    }

    /// Deserializes the first [`ExternalLink`] in the `external_links` array, or None if missing or empty
    fn extract_external_links(mut response: Value) -> Result<Option<ExternalLink>, Error> {
        let Some(links) = response.get_mut("external_links").map(Value::take) else {
            return Ok(None);
        };

        let Value::Array(mut links) = links else {
            return Err(Error::InvalidJsonArray {
                field: "external_links".into(),
            });
        };

        // Return None if the array is empty
        let Some(link) = links.pop() else {
            return Ok(None);
        };

        ExternalLink::from_value(link).map(Some)
    }

    /// Requests the next result chunk's link from `url`.
    async fn fetch_next_chunk_link(
        &self,
        url: &str,
        token: &str,
    ) -> Result<Option<ExternalLink>, Error> {
        let response = self
            .client
            .get(url)
            .bearer_auth(token)
            .send()
            .await
            .context(HttpRequestFailedSnafu)
            .and_then(|resp| resp.error_for_status().context(HttpRequestFailedSnafu))
            .map_err(next_chunk_link_failed)?;
        let value = response
            .json()
            .await
            .context(JsonParsingFailedSnafu)
            .map_err(next_chunk_link_failed)?;
        Self::extract_external_links(value)
    }

    async fn fetch_chunk_data(&self, url: &str) -> Result<bytes::Bytes, Error> {
        self.client
            .get(url)
            .send()
            .await
            .map_err(chunk_request_failed)?
            .error_for_status()
            .map_err(chunk_request_failed)?
            .bytes()
            .await
            .map_err(chunk_request_failed)
    }

    fn read_arrow_batches(
        bytes: bytes::Bytes,
    ) -> Result<Vec<arrow::record_batch::RecordBatch>, Error> {
        let cursor = Cursor::new(bytes);
        let reader = StreamReader::try_new(cursor, None).context(ArrowStreamReadFailedSnafu)?;
        Ok(reader
            .collect::<Result<Vec<_>, _>>()
            .context(ArrowStreamReadFailedSnafu)?
            .into_iter()
            .filter(|batch| batch.num_rows() > 0)
            .collect())
    }

    fn extract_response_status(response: &Value) -> Result<ResponseStatus, Error> {
        let state = response
            .get("status")
            .and_then(|s| s.get("state"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| Error::MissingJsonField {
                field: "status.state".to_string(),
            })?;
        ResponseStatus::from_str(state)
    }

    fn extract_statement_id(response: &Value) -> Result<String, Error> {
        response
            .get("statement_id")
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
            .ok_or_else(|| Error::MissingJsonField {
                field: "statement_id".to_string(),
            })
    }

    /// This is an async query running on the Databricks SQL Warehouse
    fn is_async_query(state: ResponseStatus) -> bool {
        matches!(state, ResponseStatus::Pending | ResponseStatus::Running)
    }

    fn verify_response_status(response: &Value) -> Result<(), Error> {
        let state = Self::extract_response_status(response)?;

        match state {
            ResponseStatus::Succeeded => Ok(()),
            ResponseStatus::Failed => {
                let message = Self::extract_error_message(response)
                    .unwrap_or_else(|| "Unknown error".to_string());
                Err(Error::QueryFailure {
                    message: format!("Query failed with state FAILED: {message}"),
                })
            }
            // waiting for warehouse
            ResponseStatus::Pending => Err(Error::InvalidWarehouseState {
                state: state.to_string(),
            }),
            // long-running queries are not currently supported
            ResponseStatus::Running => Err(Error::QueryStillRunning),
            ResponseStatus::Canceled => Err(Error::QueryCanceled),
            ResponseStatus::Closed => Err(Error::QueryFailure {
                message: "Query failed with state CLOSED".to_string(),
            }),
        }
    }

    fn extract_error_message(response: &Value) -> Option<String> {
        response
            .get("status")
            .and_then(|s| s.get("error"))
            .and_then(|e| e.get("message"))
            .and_then(|m| m.as_str())
            .map(ToString::to_string)
    }
}

struct ExternalLink {
    chunk_index: u64,
    #[expect(clippy::struct_field_names)]
    external_link: String,
    next_chunk_internal_link: Option<String>,
}

impl ExternalLink {
    /// Reads a link from a statement result. An error names the field, never the value: a
    /// malformed link can carry a presigned URL wherever a value is expected.
    fn from_value(link: Value) -> Result<Self, Error> {
        let Value::Object(mut link) = link else {
            return DeserializeExternalLinkFailedSnafu {
                field: "external_links",
                expected: "an array of objects",
            }
            .fail();
        };
        let chunk_index = link.get("chunk_index").and_then(Value::as_u64).context(
            DeserializeExternalLinkFailedSnafu {
                field: "chunk_index",
                expected: "a non-negative integer",
            },
        )?;
        let Some(Value::String(external_link)) = link.get_mut("external_link").map(Value::take)
        else {
            return DeserializeExternalLinkFailedSnafu {
                field: "external_link",
                expected: "a string",
            }
            .fail();
        };
        let next_chunk_internal_link =
            match link.get_mut("next_chunk_internal_link").map(Value::take) {
                None | Some(Value::Null) => None,
                Some(Value::String(path)) => Some(path),
                Some(_) => {
                    return DeserializeExternalLinkFailedSnafu {
                        field: "next_chunk_internal_link",
                        expected: "a string or null",
                    }
                    .fail();
                }
            };
        Ok(Self {
            chunk_index,
            external_link,
            next_chunk_internal_link,
        })
    }
}

impl std::fmt::Debug for ExternalLink {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalLink")
            .field("chunk_index", &self.chunk_index)
            .field("external_link", &url_without_query(&self.external_link))
            .field(
                "next_chunk_internal_link",
                &self
                    .next_chunk_internal_link
                    .as_deref()
                    .map(url_without_query),
            )
            .finish()
    }
}

fn schema_from_json(json_value: &Value) -> Result<SchemaRef, Error> {
    tracing::trace!("Parsing schema definition from Databricks JSON response: {json_value}");

    SqlWarehouseApi::verify_response_status(json_value)?;

    let data_array = json_value
        .get("result")
        .and_then(|r| r.get("data_array"))
        .and_then(|d| d.as_array())
        .ok_or_else(|| Error::UnableToRetrieveSchema {
            reason: "result.data_array".to_string(),
        })?;

    let mut fields = Vec::new();

    for (i, row) in data_array.iter().enumerate() {
        let row_array = row
            .as_array()
            .ok_or_else(|| Error::UnableToRetrieveSchema {
                reason: format!("data_array[{i}] is not an array"),
            })?;

        if row_array.len() < 3 {
            return Err(Error::UnableToRetrieveSchema {
                reason: format!(
                    "data_array[{i}] lacks column_name or full_data_type or is_nullable"
                ),
            });
        }

        let col_name = row_array[0]
            .as_str()
            .ok_or_else(|| Error::UnableToRetrieveSchema {
                reason: format!("data_array[{i}][0] is not a string"),
            })?;

        // If we see #, DB is now providing the clustering metadata info and
        // we have all the columns we need
        if col_name.starts_with('#') {
            break;
        }

        let data_type_str = row_array[1]
            .as_str()
            .ok_or_else(|| Error::UnableToRetrieveSchema {
                reason: format!("data_array[{i}][1] is not a string"),
            })?;

        let data_type = datatypes::Parser::new(data_type_str)
            .parse()
            .map_err(|reason| Error::ParseError { reason })?;

        let nullable = row_array[2]
            .as_str()
            .map(|s| s.to_lowercase() == "yes")
            .ok_or_else(|| Error::UnableToRetrieveSchema {
                reason: format!("data_array[{i}][2] is not a boolean"),
            })?;

        let field: Field = Field::new(col_name, data_type, nullable);

        fields.push(field);
    }

    Ok(Arc::new(Schema::new(fields)))
}

struct SqlWarehouseConnection {
    api: Arc<SqlWarehouseApi>,
}

impl<'a> DbConnection<Arc<SqlWarehouseApi>, &'a dyn Sync> for SqlWarehouseConnection {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn as_async(&self) -> Option<&dyn AsyncDbConnection<Arc<SqlWarehouseApi>, &'a dyn Sync>> {
        Some(self)
    }
}

#[async_trait]
impl<'a> AsyncDbConnection<Arc<SqlWarehouseApi>, &'a dyn Sync> for SqlWarehouseConnection {
    fn new(api: Arc<SqlWarehouseApi>) -> Self {
        Self { api }
    }

    async fn tables(&self, _schema: &str) -> Result<Vec<String>, dbconnection::Error> {
        Err(dbconnection::Error::UnableToGetTables {
            source: "Databricks tables() not implemented".into(),
        })
    }

    async fn schemas(&self) -> Result<Vec<String>, dbconnection::Error> {
        let query = "SELECT schema_name FROM information_schema.schemata";

        let token = self.api.token_provider.get_token();
        let payload = json!({
            "warehouse_id": self.api.sql_warehouse_id,
            "format": "ARROW_STREAM",
            "disposition": "EXTERNAL_LINKS",
            "wait_timeout": "30s",
            "on_wait_timeout": "CONTINUE",
            "statement": query,
        });

        let response = self
            .api
            .execute_sql_statement(&token, &payload)
            .await
            .map_err(|e| dbconnection::Error::UnableToGetSchemas {
                source: Box::new(e),
            })?;

        SqlWarehouseApi::verify_response_status(&response).map_err(|e| {
            dbconnection::Error::UnableToGetSchemas {
                source: Box::new(e),
            }
        })?;

        let mut stream = Arc::clone(&self.api)
            .fetch_external_links(response)
            .await
            .map_err(|e| dbconnection::Error::UnableToGetSchemas {
                source: Box::new(e),
            })?;

        let mut schemas = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| dbconnection::Error::UnableToGetSchemas {
                source: Box::new(e),
            })?;

            if let Some(name_column) = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
            {
                for value in name_column.iter().flatten() {
                    schemas.push(value.to_string());
                }
            }
        }

        Ok(schemas)
    }

    async fn get_schema(
        &self,
        table_reference: &TableReference,
    ) -> Result<SchemaRef, dbconnection::Error> {
        self.api
            .get_schema(table_reference)
            .await
            .map_err(|source| dbconnection::Error::UnableToGetSchema {
                source: Box::new(source),
            })
    }

    async fn query_arrow(
        &self,
        sql: &str,
        _: &[&'a dyn Sync],
        _projected_schema: Option<SchemaRef>,
    ) -> Result<SendableRecordBatchStream, Box<dyn std::error::Error + Send + Sync>> {
        let token = self.api.token_provider.get_token();
        let payload = json!({
            "warehouse_id": self.api.sql_warehouse_id,
            "format": "ARROW_STREAM",
            "disposition": "EXTERNAL_LINKS",
            "wait_timeout": "30s",
            "on_wait_timeout": "CONTINUE",
            "statement": sql,
        });

        let mut response = self.api.execute_sql_statement(&token, &payload).await?;

        trace_statement_response(&response);

        let mut state = SqlWarehouseApi::extract_response_status(&response)?;
        let statement_id = SqlWarehouseApi::extract_statement_id(&response)?;

        let mut backoff = FibonacciBackoffBuilder::new()
            .max_duration(Some(Duration::from_secs(5)))
            .build();
        while SqlWarehouseApi::is_async_query(state) {
            tracing::trace!("Query is still running (state: '{state}')");
            let Some(backoff_duration) = backoff.next_backoff() else {
                break;
            };
            tokio::time::sleep(backoff_duration).await;
            response = self
                .api
                .get_sql_statement_status(&token, &statement_id)
                .await?;
            state = SqlWarehouseApi::extract_response_status(&response)?;
        }

        SqlWarehouseApi::verify_response_status(&response)?;

        let result_object = response.get_mut("result").map(Value::take).ok_or_else(|| {
            MissingJsonFieldSnafu {
                field: "result".to_string(),
            }
            .build()
        })?;

        Ok(SqlWarehouseApi::fetch_external_links(Arc::clone(&self.api), result_object).await?)
    }

    async fn execute(
        &self,
        _query: &str,
        _: &[&'a dyn Sync],
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        Ok(NotImplementedSnafu.fail()?)
    }
}

fn databricks_dialect() -> dialect::CustomDialect {
    dialect::CustomDialectBuilder::new()
        .with_identifier_quote_style('`')
        .with_interval_style(dialect::IntervalStyle::MySQL)
        .build()
}

#[async_trait]
impl crate::Read for DatabricksSqlWarehouse {
    async fn table_provider(
        &self,
        table_reference: TableReference,
    ) -> Result<Arc<dyn TableProvider>, Box<dyn std::error::Error + Send + Sync>> {
        let dialect = Arc::new(databricks_dialect());

        let table_provider = Arc::new(
            SqlTable::new("databricks", &self.pool, table_reference, None)
                .await
                .context(SqlTableInitializationFailedSnafu)?
                .with_dialect(dialect),
        );

        Ok(Arc::new(
            table_provider
                .create_federated_table_provider()
                .context(TableProviderCreationFailedSnafu)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::RefCell,
        io::{Read, Write},
        sync::{Mutex, Once, PoisonError, mpsc},
    };
    use token_provider::StaticTokenProvider;

    /// The path of the fake presigned result URL the tests request.
    const PRESIGNED_PATH: &str = "/redaction-probe/presigned-result-chunk-0.arrow";

    /// The query string of a fake presigned object storage URL. No value is a real credential.
    const PRESIGNED_QUERY: &str = "X-Amz-Algorithm=AWS4-HMAC-SHA256\
        &X-Amz-Credential=FAKEACCESSKEYID%2F20260101%2Fus-west-2%2Fs3%2Faws4_request\
        &X-Amz-Date=20260101T000000Z\
        &X-Amz-Expires=900\
        &X-Amz-Security-Token=FAKE-SECURITY-TOKEN-NOT-A-SECRET\
        &X-Amz-SignedHeaders=host\
        &X-Amz-Signature=0000fake0signature0000";

    /// Parts of [`PRESIGNED_QUERY`] that no log line or returned error may contain.
    const PRESIGNED_QUERY_PARTS: [&str; 7] = [
        "X-Amz-Security-Token",
        "Signature",
        "FAKE-SECURITY-TOKEN-NOT-A-SECRET",
        "0000fake0signature0000",
        "X-Amz-",
        "FAKEACCESSKEYID",
        "20260101T000000Z",
    ];

    fn presigned_link(origin: &str) -> String {
        format!("{origin}{PRESIGNED_PATH}?{PRESIGNED_QUERY}")
    }

    /// Asserts that the captured text names no part of [`PRESIGNED_QUERY`].
    fn assert_no_presigned_query(captured: &[String]) {
        assert!(!captured.is_empty(), "nothing was captured");
        let text = captured.join("\n");
        for part in PRESIGNED_QUERY_PARTS {
            assert!(
                PRESIGNED_QUERY.contains(part),
                "`{part}` is not in the requested URL, so its absence proves nothing"
            );
            assert!(
                !text.contains(part),
                "the captured text names `{part}` from the URL's query string:\n{text}"
            );
        }
        assert!(
            !text.contains(&format!("{PRESIGNED_PATH}?")),
            "the captured text names the URL's query string:\n{text}"
        );
    }

    #[derive(Clone, Default)]
    struct Sink(Arc<Mutex<Vec<u8>>>);

    thread_local! {
        /// The sink of the innermost [`capture_logs`] running on this thread.
        static CAPTURE_SINK: RefCell<Option<Sink>> = const { RefCell::new(None) };
    }

    /// Writes each event to the sink of the thread that emitted it, and discards it when that
    /// thread has none.
    struct ThreadSink;

    impl Write for ThreadSink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let _ = CAPTURE_SINK.try_with(|current| {
                if let Some(sink) = current.borrow().as_ref() {
                    sink.0
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .extend_from_slice(buf);
                }
            });
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Sets this thread's sink until dropped, including by a panic, then restores the sink it
    /// replaced, so a nested capture hands the thread back to the outer one.
    struct SinkGuard(Option<Sink>);

    impl SinkGuard {
        fn set(sink: Sink) -> Self {
            Self(CAPTURE_SINK.with(|current| current.replace(Some(sink))))
        }
    }

    impl Drop for SinkGuard {
        fn drop(&mut self) {
            let previous = self.0.take();
            let _ = CAPTURE_SINK.try_with(|current| current.replace(previous));
        }
    }

    /// Runs `future` with a subscriber that records this crate's events at every level, and
    /// returns its output with the recorded lines, which it also prints.
    ///
    /// The subscriber is installed globally, once per test binary, because `tracing` caches
    /// whether a callsite is enabled process-wide: a subscriber set only on this thread misses
    /// an event whose callsite a parallel test reached first without one. Each capture records
    /// only the events of its own thread, so the test must run on a current-thread runtime.
    async fn capture_logs<F: Future>(future: F) -> (F::Output, Vec<String>) {
        static SUBSCRIBER: Once = Once::new();
        SUBSCRIBER.call_once(|| {
            let subscriber = tracing_subscriber::fmt()
                .with_writer(|| ThreadSink)
                .with_env_filter(tracing_subscriber::EnvFilter::new("data_components=trace"))
                .with_ansi(false)
                .without_time()
                .finish();
            tracing::subscriber::set_global_default(subscriber)
                .expect("no other global subscriber should be set in this test binary");
        });
        let sink = Sink::default();
        let guard = SinkGuard::set(sink.clone());
        let output = future.await;
        drop(guard);

        let captured = sink
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let lines: Vec<String> = String::from_utf8_lossy(&captured)
            .lines()
            .map(str::to_owned)
            .collect();
        for line in &lines {
            println!("captured log: {line}");
        }
        (output, lines)
    }

    fn test_api() -> Arc<SqlWarehouseApi> {
        test_api_at("redaction-probe.invalid")
    }

    fn test_api_at(host: &str) -> Arc<SqlWarehouseApi> {
        Arc::new(SqlWarehouseApi {
            client: Client::builder()
                .no_proxy()
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(30))
                .build()
                .expect("client should build"),
            host: host.to_string(),
            sql_warehouse_id: "redaction-probe-warehouse".to_string(),
            token_provider: Arc::new(StaticTokenProvider::new("fake-token".into())),
        })
    }

    /// A statement result whose only chunk is at `link`.
    fn chunk_result(link: &str) -> Value {
        json!({
            "external_links": [{
                "chunk_index": 0,
                "external_link": link,
                "next_chunk_internal_link": null,
            }]
        })
    }

    /// Reads `result`, which must fail, and returns the error with the captured log lines
    /// followed by the `Display` and `Debug` output of the error and each of its sources.
    async fn read_failure(result: Value) -> (Error, Vec<String>) {
        read_failure_with(test_api(), result).await
    }

    /// [`read_failure`] with `api`.
    async fn read_failure_with(api: Arc<SqlWarehouseApi>, result: Value) -> (Error, Vec<String>) {
        let (result, mut captured) = capture_logs(api.fetch_external_links(result)).await;
        let Err(error) = result else {
            panic!("the statement result read should fail");
        };
        captured.extend(error_texts(&error));
        (error, captured)
    }

    /// The `Display` and `Debug` output of `error` and each of its sources, which it also
    /// prints.
    fn error_texts(error: &Error) -> Vec<String> {
        let texts: Vec<String> = std::iter::successors(
            Some(error as &(dyn std::error::Error + 'static)),
            |current| current.source(),
        )
        .flat_map(|current| [current.to_string(), format!("{current:?}")])
        .collect();
        for text in &texts {
            println!("error text: {text}");
        }
        texts
    }

    /// Asserts that the chunk download was traced once, by the link's path.
    fn assert_fetch_logged(captured: &[String]) {
        let fetches: Vec<&String> = captured
            .iter()
            .filter(|line| line.contains("Fetching chunk 0 from"))
            .collect();
        assert_eq!(fetches.len(), 1, "expected one `Fetching chunk` event");
        assert!(
            fetches[0].contains(PRESIGNED_PATH),
            "the event should name the link's path: {}",
            fetches[0]
        );
    }

    /// Answers one connection with `response`, written as is, then closes it. Returns the
    /// server's origin and a receiver for the request head it read.
    fn serve_once(response: impl Into<Vec<u8>>) -> (String, mpsc::Receiver<String>) {
        let response = response.into();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("should bind to a port");
        let origin = format!(
            "http://{}",
            listener.local_addr().expect("should have a local address")
        );
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut request: Vec<u8> = Vec::new();
            let mut buffer = [0; 1024];
            while !request.ends_with(b"\r\n\r\n") {
                match stream.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => request.extend_from_slice(&buffer[..read]),
                }
            }
            let _ = sender.send(String::from_utf8_lossy(&request).into_owned());
            let _ = stream.write_all(&response);
        });
        (origin, receiver)
    }

    /// A response carrying a result chunk that holds one batch of three rows.
    fn chunk_response() -> Vec<u8> {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "id",
                arrow::datatypes::DataType::Int64,
                false,
            )])),
            vec![Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3])) as arrow::array::ArrayRef],
        )
        .expect("batch");
        let mut chunk = Vec::new();
        {
            let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut chunk, &batch.schema())
                .expect("stream writer");
            writer.write(&batch).expect("write batch");
            writer.finish().expect("finish stream");
        }
        let mut response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apache.arrow.stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            chunk.len()
        )
        .into_bytes();
        response.extend_from_slice(&chunk);
        response
    }

    /// A loopback port held by a bound socket that never listens: a connection to it is
    /// refused, and no other socket can take the port while the socket lives.
    fn refusing_port() -> (tokio::net::TcpSocket, u16) {
        let socket = tokio::net::TcpSocket::new_v4().expect("should create a socket");
        socket
            .bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
            .expect("should bind to a port");
        let port = socket
            .local_addr()
            .expect("should have a local address")
            .port();
        (socket, port)
    }

    /// Asserts that the server was asked for the link's full path and query string.
    fn assert_full_link_requested(request: &mpsc::Receiver<String>) {
        let request = request
            .recv_timeout(Duration::from_secs(10))
            .expect("the server should receive the chunk request");
        assert!(
            request.starts_with(&format!(
                "GET {PRESIGNED_PATH}?{PRESIGNED_QUERY} HTTP/1.1\r\n"
            )),
            "the download should request the full link: {request}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn presigned_query_redaction_chunk_connect_error() {
        let (_socket, port) = refusing_port();
        let link = presigned_link(&format!("http://127.0.0.1:{port}"));

        let (error, captured) = read_failure(chunk_result(&link)).await;

        assert!(
            matches!(&error, Error::HttpRequestFailed { source } if source.is_connect()),
            "unexpected error: {error}"
        );
        assert_fetch_logged(&captured);
        assert_no_presigned_query(&captured);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn presigned_query_redaction_chunk_status_error() {
        let (origin, request) =
            serve_once("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");

        let (error, captured) = read_failure(chunk_result(&presigned_link(&origin))).await;

        assert!(
            matches!(
                &error,
                Error::HttpRequestFailed { source }
                    if source.status() == Some(reqwest::StatusCode::FORBIDDEN)
            ),
            "unexpected error: {error}"
        );
        assert_full_link_requested(&request);
        assert_fetch_logged(&captured);
        assert_no_presigned_query(&captured);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn presigned_query_redaction_chunk_body_error() {
        // The response declares more body than it sends.
        let (origin, request) = serve_once(
            "HTTP/1.1 200 OK\r\nContent-Length: 64\r\nConnection: close\r\n\r\npartial body",
        );

        let (error, captured) = read_failure(chunk_result(&presigned_link(&origin))).await;

        assert!(
            matches!(
                &error,
                Error::HttpRequestFailed { source } if source.is_body() || source.is_decode()
            ),
            "unexpected error: {error}"
        );
        assert_full_link_requested(&request);
        assert_fetch_logged(&captured);
        assert_no_presigned_query(&captured);
    }

    /// A malformed result chunk link fails the read with an error whose message, `Debug`
    /// output, and source chain all omit the presigned URL found in its place.
    #[tokio::test(flavor = "current_thread")]
    async fn presigned_query_redaction_malformed_link_errors() {
        let link = presigned_link("https://bucket.s3.us-west-2.amazonaws.com");

        for malformed in [
            json!(link),
            json!({"chunk_index": link, "external_link": link}),
            json!({"chunk_index": 0, "external_link": [link]}),
            json!({"chunk_index": 0, "external_link": link, "next_chunk_internal_link": [link]}),
        ] {
            let (error, captured) = read_failure(json!({ "external_links": [malformed] })).await;

            assert!(
                matches!(&error, Error::DeserializeExternalLinkFailed { .. }),
                "unexpected error: {error}"
            );
            assert_no_presigned_query(&captured);
        }
    }

    /// RFC 3986 section 3: the first `?` starts the query and the first `#` the fragment.
    #[test]
    fn presigned_query_redaction_url_without_query() {
        for (url, expected) in [
            (
                "https://bucket.s3.us-west-2.amazonaws.com/a/b.arrow?X-Amz-Signature=fake",
                "https://bucket.s3.us-west-2.amazonaws.com/a/b.arrow",
            ),
            ("https://host/a?x=1#y", "https://host/a"),
            ("https://host/a#y?x=1", "https://host/a"),
            ("https://host:8443/a/b", "https://host:8443/a/b"),
            ("https://host/?", "https://host/"),
            ("", ""),
        ] {
            assert_eq!(url_without_query(url), expected, "for {url}");
        }
    }

    /// The statement API is only reachable over HTTPS, so this checks the query path's trace of
    /// a statement response directly.
    #[tokio::test(flavor = "current_thread")]
    async fn presigned_query_redaction_statement_response_trace() {
        let response = json!({
            "statement_id": "redaction-probe-statement",
            "status": {"state": "SUCCEEDED"},
            "result": chunk_result(&presigned_link("https://bucket.s3.us-west-2.amazonaws.com")),
        });

        let ((), captured) = capture_logs(async {
            trace_statement_response(&response);
        })
        .await;

        let traces: Vec<&String> = captured
            .iter()
            .filter(|line| line.contains("Parsing Databricks JSON response"))
            .collect();
        assert_eq!(traces.len(), 1, "expected one statement response event");
        assert!(
            traces[0].contains("redaction-probe-statement") && traces[0].contains("SUCCEEDED"),
            "the event should name the statement and its state: {}",
            traces[0]
        );
        assert_no_presigned_query(&captured);
    }

    /// A result chunk link's `Debug` output omits the query string and fragment of both the
    /// link and the next chunk's link, either of which can carry storage credentials.
    #[test]
    fn presigned_query_redaction_external_link_debug() {
        let next_path = "/api/2.0/sql/statements/redaction-probe-statement/result/chunks/1";
        for (next_chunk_internal_link, expected_next) in [
            (None, "None".to_string()),
            (
                Some(format!("{next_path}?{PRESIGNED_QUERY}")),
                format!("Some({next_path:?})"),
            ),
            (
                Some(format!("{next_path}#{PRESIGNED_QUERY}")),
                format!("Some({next_path:?})"),
            ),
        ] {
            let link = ExternalLink {
                chunk_index: 0,
                external_link: presigned_link("https://bucket.s3.us-west-2.amazonaws.com"),
                next_chunk_internal_link,
            };

            let debug = format!("{link:?}");
            println!("debug output: {debug}");
            assert_eq!(
                debug,
                format!(
                    "ExternalLink {{ chunk_index: 0, external_link: \
                     \"https://bucket.s3.us-west-2.amazonaws.com{PRESIGNED_PATH}\", \
                     next_chunk_internal_link: {expected_next} }}"
                ),
            );
            assert_no_presigned_query(&[debug]);
        }
    }

    /// A statement result's link keeps its chunk index and both links exactly as the warehouse
    /// sent them, whether the next link is a string, null, or absent, and whatever other
    /// fields the link carries.
    #[test]
    fn presigned_query_redaction_external_link_parser() {
        let external_link = presigned_link("https://bucket.s3.us-west-2.amazonaws.com");
        let next_link =
            "/api/2.0/sql/statements/redaction-probe-statement/result/chunks/4?row_offset=400";

        for (case, value, expected_chunk_index, expected_next) in [
            (
                "string next link",
                json!({
                    "chunk_index": 1,
                    "external_link": external_link,
                    "next_chunk_internal_link": next_link,
                }),
                1,
                Some(next_link),
            ),
            (
                "omitted next link",
                json!({"chunk_index": 0, "external_link": external_link}),
                0,
                None,
            ),
            (
                "null next link",
                json!({
                    "chunk_index": 2,
                    "external_link": external_link,
                    "next_chunk_internal_link": null,
                }),
                2,
                None,
            ),
            (
                "extra response metadata",
                json!({
                    "chunk_index": 3,
                    "row_offset": 300,
                    "row_count": 100,
                    "byte_count": 4096,
                    "next_chunk_index": 4,
                    "expiration": "2026-01-01T00:15:00.000Z",
                    "http_headers": {"x-ms-blob-type": "BlockBlob"},
                    "external_link": external_link,
                    "next_chunk_internal_link": next_link,
                }),
                3,
                Some(next_link),
            ),
        ] {
            let link = ExternalLink::from_value(value)
                .unwrap_or_else(|error| panic!("{case}: the link should parse: {error}"));
            assert_eq!(link.chunk_index, expected_chunk_index, "{case}");
            assert_eq!(link.external_link, external_link, "{case}");
            assert_eq!(
                link.next_chunk_internal_link.as_deref(),
                expected_next,
                "{case}"
            );
        }
    }

    /// When the request for the next result chunk's link fails, the read fails with an error
    /// that names the link's URL without its query string or fragment. The statement API is
    /// only reachable over HTTPS, so the request goes to a refusing port.
    #[tokio::test(flavor = "current_thread")]
    async fn presigned_query_redaction_next_chunk_link_read_error() {
        let next_path = "/api/2.0/sql/statements/redaction-probe-statement/result/chunks/1";

        for separator in ['?', '#'] {
            let (chunk_origin, chunk_request) = serve_once(chunk_response());
            let (_socket, port) = refusing_port();
            let result = json!({
                "external_links": [{
                    "chunk_index": 0,
                    "external_link": presigned_link(&chunk_origin),
                    "next_chunk_internal_link": format!("{next_path}{separator}{PRESIGNED_QUERY}"),
                }]
            });

            let (error, captured) =
                read_failure_with(test_api_at(&format!("127.0.0.1:{port}")), result).await;

            assert_eq!(
                error.to_string(),
                format!(
                    "HTTP request failed: error sending request for url \
                     (https://127.0.0.1:{port}{next_path})"
                ),
                "next link with `{separator}`"
            );
            assert!(
                matches!(&error, Error::HttpRequestFailed { source } if source.is_connect()),
                "next link with `{separator}`: unexpected error: {error}"
            );
            assert_full_link_requested(&chunk_request);
            assert_fetch_logged(&captured);
            assert_no_presigned_query(&captured);
        }
    }

    /// A failed request for the next result chunk's link returns an error that names the
    /// link's URL without its query string or fragment, whether the connection is refused, the
    /// warehouse answers with an error status, or it answers with a body that is not JSON. The
    /// request still carries the full link.
    #[tokio::test(flavor = "current_thread")]
    async fn presigned_query_redaction_next_chunk_link_errors() {
        let next_path = "/api/2.0/sql/statements/redaction-probe-statement/result/chunks/1";
        let (_socket, refused) = refusing_port();

        for separator in ['?', '#'] {
            for (case, response, expected) in [
                (
                    "refused connection",
                    None,
                    "HTTP request failed: error sending request for url (<url>)",
                ),
                (
                    "error status",
                    Some(
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    ),
                    "HTTP request failed: HTTP status client error (404 Not Found) for url (<url>)",
                ),
                (
                    "non-JSON body",
                    Some(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 8\r\nConnection: close\r\n\r\nnot json",
                    ),
                    // reqwest 0.12 names no URL in a JSON decode error.
                    "JSON parsing failed: error decoding response body",
                ),
            ] {
                let case = format!("{case}, next link with `{separator}`");
                let (origin, request) = match response {
                    Some(response) => {
                        let (origin, request) = serve_once(response);
                        (origin, Some(request))
                    }
                    None => (format!("http://127.0.0.1:{refused}"), None),
                };
                let url = format!("{origin}{next_path}{separator}{PRESIGNED_QUERY}");

                let Err(error) = test_api().fetch_next_chunk_link(&url, "fake-token").await else {
                    panic!("{case}: the request must fail");
                };

                let expected = expected.replace("<url>", &format!("{origin}{next_path}"));
                assert_eq!(error.to_string(), expected, "{case}");
                if let Some(request) = request {
                    let request = request
                        .recv_timeout(Duration::from_secs(10))
                        .expect("the server should receive the request");
                    let target = if separator == '?' {
                        format!("{next_path}?{PRESIGNED_QUERY}")
                    } else {
                        next_path.to_string()
                    };
                    assert!(
                        request.starts_with(&format!("GET {target} HTTP/1.1\r\n")),
                        "{case}: the request should carry the full link: {request}"
                    );
                }
                assert_no_presigned_query(&error_texts(&error));
            }
        }
    }
}
