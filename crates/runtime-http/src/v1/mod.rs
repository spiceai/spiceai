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

pub mod catalogs;

/// The refusal of a request that sets `store: true` under `runtime.zero_data_retention: enabled`.
pub(crate) const ZERO_RETENTION_STORE_REFUSAL: &str = "The runtime refuses store: true, because runtime.zero_data_retention is enabled. Remove store, or set it to false.";

/// Whether a request that sets `store` to `store` is refused under `zero_data_retention`.
pub(crate) fn refuses_store(
    zero_data_retention: spicepod::component::runtime::ZeroDataRetention,
    store: Option<bool>,
) -> bool {
    zero_data_retention.is_enabled() && store == Some(true)
}

/// An error as the runtime log shows it: `[redacted]` under zero retention, where an error can
/// quote a prompt, a model answer or generated SQL. The client still gets the whole error.
pub(crate) fn loggable_error(
    zero_data_retention: spicepod::component::runtime::ZeroDataRetention,
    error: &impl std::fmt::Display,
) -> String {
    if zero_data_retention.is_enabled() {
        "[redacted]".to_string()
    } else {
        error.to_string()
    }
}

/// A model error as the runtime log shows it. Under zero retention the log keeps the kind of
/// error, and the provider's error type and code, but never a message: a provider can quote the
/// request in its message. The client still gets the whole error.
pub(crate) fn loggable_model_error(
    zero_data_retention: spicepod::component::runtime::ZeroDataRetention,
    error: &async_openai::error::OpenAIError,
) -> String {
    use async_openai::error::OpenAIError;
    if !zero_data_retention.is_enabled() {
        return error.to_string();
    }
    match error {
        OpenAIError::ApiError(api) => format!(
            "the provider returned an error (type: {}, code: {}); runtime.zero_data_retention is enabled, so the message is not logged",
            api.r#type.as_deref().unwrap_or("none"),
            api.code.as_deref().unwrap_or("none"),
        ),
        OpenAIError::Reqwest(e) => match e.status() {
            Some(status) => format!("the request to the provider failed with HTTP {status}"),
            None => "the request to the provider failed".to_string(),
        },
        OpenAIError::JSONDeserialize(..) => "the provider response did not parse".to_string(),
        OpenAIError::StreamError(_) => "the response stream failed".to_string(),
        _ => {
            "the model request failed; runtime.zero_data_retention is enabled, so the message is not logged"
                .to_string()
        }
    }
}
pub mod cdc;
pub mod chat;
pub mod datasets;
pub mod decisions;
pub mod embeddings;
pub mod functions;
pub mod gemini;
pub mod iceberg;
pub mod messages;
pub mod responses;

pub mod models;
pub mod nsql;
pub mod otlp;
pub mod packages;
pub mod queries;
pub mod query;
pub mod ready;
pub mod search;
pub mod spicepods;
pub mod status;
pub mod tools;
pub mod workers;

use std::{borrow::Borrow, sync::Arc};

pub(crate) use runtime::http_server::layer_error_text;

use runtime::{
    datafusion::{
        DataFusion,
        query::{
            Error as QueryError, QueryBuilder, TransactionError, error_code::ErrorCode,
            is_cancellation_error, is_timeout_error, json_array_writer, run_transaction,
            schema_has_union_columns, single_line, transaction_statements, write_to_json_string,
        },
    },
    egress::{CollectError, EgressAccount, collect_reserved},
};

use crate::server_timing::ServerTiming;
use arrow::{
    array::RecordBatch,
    datatypes::SchemaRef,
    error::ArrowError,
    util::{
        display::{ArrayFormatter, FormatOptions},
        pretty::pretty_format_batches,
    },
};
use arrow_json::writer::JsonArray;
use async_stream::try_stream;
use axum::{
    body::Body,
    http::{HeaderMap, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use axum_extra::TypedHeader;
use bytes::Bytes;
use cache::result::{
    CacheOutcome,
    query::{QueryResult, QueryResultSource, SendableCachedRawStream},
};
use csv::Writer;
use datafusion::common::ParamValues;
use datafusion::error::DataFusionError;
use datafusion::execution::{
    SendableRecordBatchStream,
    memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
};
use headers_accept::Accept;
use http::{HeaderValue, header::CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use serde_json::json;
use snafu::ResultExt;

use futures::{Stream, StreamExt};

use runtime_request_context::{AsyncMarker, CacheNamespace, RequestContext};

use runtime::datafusion::request_context_extension::attach_results_cache_headers;
use runtime_datafusion::error::{
    is_full_text_index_awaiting_source, is_ingest_log_unreadable, is_partitions_unavailable,
    is_schema_changed_during_planning,
};
#[cfg(feature = "openapi")]
use utoipa::{
    openapi::{
        Required,
        path::{Parameter, ParameterBuilder, ParameterIn},
    },
    schema,
};

#[derive(Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum Format {
    /// JSON format
    #[default]
    Json,

    /// CSV format
    Csv,
}

pub(crate) use runtime::auth::write_access::{
    current_principal_requires_read_only, write_access_refusal,
};

/// Route layer for routes that need a principal with write access.
///
/// It must sit inside the authentication layer, which sets the principal, and run as a
/// layer rather than inside the handler: a handler's body extractors reject a request
/// (415, 422) before the handler body runs, which would tell a read-only caller the
/// route's request schema instead of answering 403.
pub(crate) async fn require_write_access(req: Request<Body>, next: Next) -> Response {
    if let Some(refusal) = write_access_refusal().await {
        return (
            StatusCode::FORBIDDEN,
            axum::Json(json!({ "message": refusal })),
        )
            .into_response();
    }
    next.run(req).await
}

/// `403` for a query refused because its caller may only read: a read-only key, or a request
/// without credentials, whose every refusal (a write, a remote function) gives the reason
/// [`runtime_auth::anonymous::READ_ONLY_BECAUSE`]. `400` for any other error.
fn status_for_sql_error(message: &str) -> StatusCode {
    if message.contains("read-only SQL context")
        || message.contains(runtime_auth::anonymous::READ_ONLY_BECAUSE)
    {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::BAD_REQUEST
    }
}

#[cfg(feature = "openapi")]
impl utoipa::IntoParams for Format {
    fn into_params(parameter_in_provider: impl Fn() -> Option<ParameterIn>) -> Vec<Parameter> {
        vec![
            ParameterBuilder::new()
                .description(Some(""))
                .name("format")
                .required(Required::True)
                .parameter_in(parameter_in_provider().unwrap_or_default())
                .schema(Some(schema!(Format)))
                .build(),
        ]
    }
}

#[derive(Default, Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// The various formats that the Arrow data can be converted and returned from HTTP requests.
pub enum ResponseMimeType {
    #[default]
    Json,
    Csv,
    Plain,
    VndNsqlJsonV1,
    VndSqlJsonV1,
}

/// Represents additional metadata to produce a response, such as the SQL query used, etc.
#[derive(Debug)]
pub struct ResponseMetadata {
    pub sql: Option<String>,
}

impl ResponseMetadata {
    /// Creates an empty `ResponseMetadata`
    #[must_use]
    pub fn empty() -> Self {
        Self { sql: None }
    }

    #[must_use]
    pub fn with_sql(mut self, sql: impl Into<String>) -> Self {
        self.sql = Some(sql.into());
        self
    }
}

/// Gets all possible media types from a `Accept` header without allocating.
pub(crate) fn accept_header_types(accept: &TypedHeader<Accept>) -> impl Iterator<Item = &str> + '_ {
    accept.0.media_types().map(AsRef::<str>::as_ref)
}

impl ResponseMimeType {
    #[must_use]
    pub fn to_accept_header(self) -> Option<http::HeaderValue> {
        let media_type = match self {
            Self::Json => "application/json",
            Self::Csv => "text/csv",
            Self::Plain => "text/plain",
            Self::VndNsqlJsonV1 => "application/vnd.spiceai.nsql.v1+json",
            Self::VndSqlJsonV1 => "application/vnd.spiceai.sql.v1+json",
        };
        HeaderValue::from_str(media_type).ok()
    }

    #[must_use]
    pub fn from_accept_header(accept: Option<&TypedHeader<Accept>>) -> ResponseMimeType {
        accept.map_or(ResponseMimeType::default(), |header| {
            accept_header_types(header)
                .find_map(|h| match h {
                    "application/json" => Some(ResponseMimeType::Json),
                    "application/vnd.spiceai.nsql.v1+json" => Some(ResponseMimeType::VndNsqlJsonV1),
                    "application/vnd.spiceai.sql.v1+json" => Some(ResponseMimeType::VndSqlJsonV1),
                    "text/csv" => Some(ResponseMimeType::Csv),
                    "text/plain" => Some(ResponseMimeType::Plain),
                    _ => None,
                })
                .unwrap_or(ResponseMimeType::default())
        })
    }
}

fn convert_entry_to_csv<T: Serialize>(entries: &[T]) -> Result<String, Box<dyn std::error::Error>> {
    let mut w = Writer::from_writer(vec![]);
    for e in entries {
        w.serialize(e)?;
    }
    w.flush()?;
    Ok(String::from_utf8(w.into_inner()?)?)
}

pub(crate) use redact::{redact_message_credentials, redact_source_credentials};

// Runs a query and converts the results to an HTTP response.
//
// JSON, CSV and the vnd.* JSON envelopes stream batch-by-batch via a chunked
// body, so the full result set is never materialized in memory. `text/plain`
// and results containing union columns buffer via `to_http_response`, reserving
// the buffered bytes from the query memory pool.
pub async fn sql_to_http_response(
    df: Arc<DataFusion>,
    sql: Arc<str>,
    parameters: Option<ParamValues>,
    format: ResponseMimeType,
    read_only: bool,
) -> Response {
    // A `BEGIN … COMMIT` body is run by the shared transaction orchestrator
    // rather than the ordinary single-statement path.
    if let Some(statements) = transaction_statements(&sql) {
        return transaction_to_http_response(df, statements, parameters, read_only, format).await;
    }

    // Capture the query memory pool before `df` is moved into the builder, so a
    // streamed body can charge its egress buffers against the pool the query ran
    // under (see `EgressAccount`).
    let memory_pool = Arc::clone(&df.ctx.runtime_env().memory_pool);

    let query_res = match QueryBuilder::new_arc(sql, df)
        .parameters(parameters)
        .read_only(read_only)
        .build()
        .run()
        .await
    {
        Ok(res) => res,
        Err(e) => {
            let kind = SqlErrorKind::of_query_error(&e);
            return sql_error_response(e.to_string(), kind);
        }
    };

    query_result_to_http_response(query_res, format, memory_pool).await
}

async fn query_result_to_http_response(
    query_res: QueryResult,
    format: ResponseMimeType,
    memory_pool: Arc<dyn MemoryPool>,
) -> Response {
    let cache = query_res.cache_outcome();
    match query_res.into_source() {
        QueryResultSource::CachedRaw { data, schema, .. } => {
            query_raw_stream_to_http_response(data, schema, cache, format, memory_pool).await
        }
        QueryResultSource::Stream { data, .. } => {
            query_stream_to_http_response(data, cache, format, memory_pool).await
        }
    }
}

/// Converts a query stream to the requested HTTP response format.
///
/// JSON, CSV and vnd JSON responses stream batch-by-batch; see
/// [`streamed_encoder`] for the responses that buffer.
async fn query_stream_to_http_response(
    mut data_stream: SendableRecordBatchStream,
    cache: CacheOutcome,
    format: ResponseMimeType,
    memory_pool: Arc<dyn MemoryPool>,
) -> Response {
    // Streamability is a schema property, so decide it before pulling any batch.
    let Some(encoder) = streamed_encoder(format, &data_stream.schema()) else {
        return buffered_sql_response(data_stream, cache, format, &memory_pool).await;
    };

    // Pull the first batch eagerly so the common immediate-execution error still
    // yields a clean status code instead of a truncated 200 response.
    let first = match data_stream.next().await {
        Some(Ok(batch)) => Some(batch),
        Some(Err(e)) => {
            return sql_error_response(e.to_string(), SqlErrorKind::of_datafusion_error(&e));
        }
        None => None,
    };

    let headers = response_headers(format, cache).await;
    let account = EgressAccount::register(&memory_pool, "http_egress");
    let body = Body::from_stream(sql_body_from_batches(first, data_stream, encoder, account));
    streamed_response(headers, body)
}

/// Run a `BEGIN … COMMIT` body through the shared transaction orchestrator
/// and shape the outcome (or error) into an HTTP response.
async fn transaction_to_http_response(
    df: Arc<DataFusion>,
    statements: Vec<String>,
    parameters: Option<ParamValues>,
    read_only: bool,
    format: ResponseMimeType,
) -> Response {
    match run_transaction(&df, &statements, parameters, read_only, |data| {
        rendered_bytes(format, data)
    })
    .await
    {
        Ok(outcome) => match outcome.result {
            // Return the final statement's result (for the canonical gate+write
            // shape, the write's row-count summary).
            Some((batches, cache)) => {
                render_reserved(batches, outcome.reservation, cache, format).await
            }
            None => (StatusCode::OK, "COMMIT").into_response(),
        },
        Err(error) => transaction_error_to_response(error),
    }
}

/// Map a [`TransactionError`] to the HTTP response the `/v1/sql` path returns.
fn transaction_error_to_response(error: TransactionError) -> Response {
    match error {
        TransactionError::Rejected(message) => sql_error_response(message, SqlErrorKind::General),
        TransactionError::Plan(e) | TransactionError::Stream(e) => {
            sql_error_response(e.to_string(), SqlErrorKind::of_datafusion_error(&e))
        }
        TransactionError::ResultTooLarge(e) => too_large_to_buffer_response(&e),
        TransactionError::Query(e) => {
            sql_error_response(e.to_string(), SqlErrorKind::of_query_error(&e))
        }
        TransactionError::Conflict { table } => {
            // Optimistic-concurrency conflict: a participant was committed to
            // between this transaction's start and commit. Retryable — map to
            // 409 so the client can re-run at the newest committed state.
            (
                StatusCode::CONFLICT,
                format!(
                    "transaction write conflict on '{table}': a participant table changed since the transaction started; retry"
                ),
            )
                .into_response()
        }
        TransactionError::Publish(message) => sql_error_response(
            format!("transaction publish failed: {message}"),
            SqlErrorKind::General,
        ),
    }
}

/// Classifies a query error for HTTP status mapping: client-initiated
/// cancellation maps to 499 Client Closed Request, a `runtime.query.timeout`
/// expiry maps to 504 Gateway Timeout, a memory-pool refusal maps to 503
/// Service Unavailable, everything else falls through to
/// [`status_for_sql_error`].
#[derive(Clone, Copy)]
enum SqlErrorKind {
    General,
    Cancellation,
    Timeout,
    /// The query engine refused the query for want of memory. Carried
    /// separately so it can be logged as the operator-actionable condition it
    /// is and answered with a retriable status.
    ResourcesExhausted,
    /// A cluster scheduler cannot yet reach executors that hold the data the
    /// query reads, or a table the query reads changed its schema while the
    /// query was planned; a retry can succeed.
    Unavailable,
    /// The request set `Cache-Control: only-if-cached` and no cached result was
    /// servable, so the query was not run.
    NotCached,
    /// A connector refused data the query read as a compression bomb
    /// (`data_components::refusal`): the query is well formed, but the data it reads
    /// is what the runtime will not process.
    RefusedData,
    /// An HTTP dataset refused a query whose request filters combine into more
    /// requests than `max_request_partitions` allows: the query is the client's to
    /// change.
    RefusedRequests,
}

impl SqlErrorKind {
    fn of_query_error(e: &QueryError) -> Self {
        if data_components::refusal::is_compression_refusal(e) {
            return Self::RefusedData;
        }
        if data_components::refusal::is_request_bound_refusal(e) {
            return Self::RefusedRequests;
        }
        match e {
            QueryError::QueryCancelled { .. } => Self::Cancellation,
            QueryError::QueryTimedOut { .. } => Self::Timeout,
            QueryError::NotCached => Self::NotCached,
            QueryError::UnableToExecuteQuery { source }
            | QueryError::UnableToCreateMemoryStream { source }
            | QueryError::UnableToCollectResults { source }
                if is_partitions_unavailable(source)
                    || is_ingest_log_unreadable(source)
                    || is_schema_changed_during_planning(source)
                    || is_full_text_index_awaiting_source(source) =>
            {
                Self::Unavailable
            }
            _ => Self::General,
        }
    }

    fn of_datafusion_error(e: &datafusion::error::DataFusionError) -> Self {
        if data_components::refusal::is_compression_refusal(e) {
            Self::RefusedData
        } else if data_components::refusal::is_request_bound_refusal(e) {
            Self::RefusedRequests
        } else if is_cancellation_error(e) {
            Self::Cancellation
        } else if is_timeout_error(e) {
            Self::Timeout
        } else if ErrorCode::from(e) == ErrorCode::ResourcesExhausted {
            Self::ResourcesExhausted
        } else if is_partitions_unavailable(e)
            || is_ingest_log_unreadable(e)
            || is_schema_changed_during_planning(e)
            || is_full_text_index_awaiting_source(e)
        {
            Self::Unavailable
        } else {
            Self::General
        }
    }
}

/// Maps a query error message to an HTTP response, distinguishing cancellation
/// (499 Client Closed Request), query timeout (504 Gateway Timeout) and
/// resource exhaustion (503 Service Unavailable) from other errors.
///
/// Logged at `debug` — including a refusal for want of memory, which
/// `QueryTracker::finish` names at `warn` instead. It has to be named there:
/// this function runs after the query has returned and its trace span has
/// closed, so a record written here can carry no `trace_id` and names no
/// particular query. `finish` is also protocol-agnostic, so naming it there
/// covers Flight, which never reaches this function.
fn sql_error_response(message: String, kind: SqlErrorKind) -> Response {
    tracing::debug!(target: "runtime::http::v1", "Error executing query: {}", single_line(&message));
    let status = match kind {
        SqlErrorKind::Cancellation => StatusCode::from_u16(499).unwrap_or(StatusCode::BAD_REQUEST),
        SqlErrorKind::Timeout | SqlErrorKind::NotCached => StatusCode::GATEWAY_TIMEOUT,
        // A refusal for want of memory is the runtime's own capacity condition,
        // not a malformed request: 4xx tells intermediaries the client is at
        // fault and the request should not be retried, so a load balancer keeps
        // routing to a saturated pod and a client that retries on 5xx surfaces
        // a hard failure for a query that would likely succeed on another
        // replica. Flight already reports the same failure as the retriable
        // `RESOURCE_EXHAUSTED`.
        SqlErrorKind::ResourcesExhausted | SqlErrorKind::Unavailable => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        // Data the runtime will not process, answered as JSON a client reads to act on.
        SqlErrorKind::RefusedData => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                axum::Json(json!({ "error": message })),
            )
                .into_response();
        }
        // A request the runtime will not send, answered as JSON a client reads to act on.
        SqlErrorKind::RefusedRequests => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({ "error": message })),
            )
                .into_response();
        }
        SqlErrorKind::General => status_for_sql_error(&message),
    };
    (status, message).into_response()
}

/// Buffered (non-streaming) response path for formats that cannot stream.
///
/// The collected batches, and for `text/plain` the rendered table, are reserved
/// from the query memory pool until the body is built; a refused reservation
/// fails the query with 503.
async fn buffered_sql_response<S, B>(
    data_stream: S,
    cache: CacheOutcome,
    format: ResponseMimeType,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Response
where
    S: Stream<Item = Result<B, DataFusionError>> + Send,
    B: Borrow<RecordBatch> + Send,
{
    match collect_buffered(data_stream, format, memory_pool).await {
        Ok((data, reservation)) => render_reserved(data, reservation, cache, format).await,
        Err(CollectError::Refused(e)) => too_large_to_buffer_response(&e),
        Err(CollectError::Stream(e)) => {
            sql_error_response(e.to_string(), SqlErrorKind::of_datafusion_error(&e))
        }
    }
}

/// Collects a result that is sent only once complete. Its batches and, for
/// `text/plain`, the rendered table are reserved from `memory_pool`; hold the
/// returned reservation until the body is built. Fails with the pool's
/// resources-exhausted error when the pool refuses.
async fn collect_buffered<S, B>(
    data_stream: S,
    format: ResponseMimeType,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Result<(Vec<RecordBatch>, MemoryReservation), CollectError>
where
    S: Stream<Item = Result<B, DataFusionError>>,
    B: Borrow<RecordBatch>,
{
    let reservation = MemoryConsumer::new("http_buffered_response").register(memory_pool);
    let data = collect_reserved(data_stream, &reservation).await?;
    reservation
        .try_grow(rendered_bytes(format, &data))
        .map_err(CollectError::Refused)?;
    Ok((data, reservation))
}

/// The bytes rendering `data` as `format` adds beyond its batches: the padded
/// `text/plain` table. A table that cannot be measured reports 0, and rendering
/// it fails with the same error.
fn rendered_bytes(format: ResponseMimeType, data: &[RecordBatch]) -> usize {
    match format {
        ResponseMimeType::Plain => plain_text_size(data).unwrap_or(0),
        _ => 0,
    }
}

/// Renders a collected result while `reservation` holds its batches and
/// [`rendered_bytes`].
async fn render_reserved(
    data: Vec<RecordBatch>,
    reservation: MemoryReservation,
    cache: CacheOutcome,
    format: ResponseMimeType,
) -> Response {
    let response = to_http_response(data, cache, format, ResponseMetadata::empty())
        .await
        .into_response();
    drop(reservation);
    response
}

/// The response for a result the query memory pool refused to buffer.
fn too_large_to_buffer_response(e: &DataFusionError) -> Response {
    sql_error_response(
        too_large_to_buffer_message(e),
        SqlErrorKind::of_datafusion_error(e),
    )
}

/// The message for a result the query memory pool refused to buffer.
fn too_large_to_buffer_message(e: &DataFusionError) -> String {
    format!("The query result is too large to buffer in memory for this response. {e}")
}

/// The approximate size of the table [`arrow_to_plain`] renders: every line is
/// padded to the full table width, and a value with line breaks adds lines to
/// its row.
fn plain_text_size(data: &[RecordBatch]) -> Result<usize, ArrowError> {
    use std::fmt::Write as _;

    let Some(schema) = data.first().map(RecordBatch::schema) else {
        return Ok(0);
    };
    let options = FormatOptions::default().with_display_error(true);
    let mut widths: Vec<usize> = schema.fields().iter().map(|f| f.name().len()).collect();
    // The top, header-separator and bottom borders, and the header row.
    let mut lines: usize = 4;
    for batch in data {
        let formatters = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            let mut row_lines = 1;
            for (width, formatter) in widths.iter_mut().zip(&formatters) {
                let mut cell = CellExtent::default();
                write!(cell, "{}", formatter.value(row))
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                *width = (*width).max(cell.widest);
                row_lines = row_lines.max(cell.lines);
            }
            lines = lines.saturating_add(row_lines);
        }
    }
    // `| a | b |` plus the line break.
    let line_len = widths.iter().fold(2_usize, |len, width| {
        len.saturating_add(width.saturating_add(3))
    });
    Ok(lines.saturating_mul(line_len))
}

/// The line count and widest line of one formatted value, measured without
/// storing it.
struct CellExtent {
    lines: usize,
    line: usize,
    widest: usize,
}

impl Default for CellExtent {
    fn default() -> Self {
        Self {
            lines: 1,
            line: 0,
            widest: 0,
        }
    }
}

impl std::fmt::Write for CellExtent {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        for (i, part) in s.split('\n').enumerate() {
            if i > 0 {
                self.lines += 1;
                self.line = 0;
            }
            self.line += part.len();
            self.widest = self.widest.max(self.line);
        }
        Ok(())
    }
}

async fn query_raw_stream_to_http_response(
    mut data_stream: SendableCachedRawStream,
    schema: SchemaRef,
    cache: CacheOutcome,
    format: ResponseMimeType,
    memory_pool: Arc<dyn MemoryPool>,
) -> Response {
    let Some(encoder) = streamed_encoder(format, &schema) else {
        return buffered_sql_response(data_stream, cache, format, &memory_pool).await;
    };

    let first = match data_stream.next().await {
        Some(Ok(batch)) => Some(batch),
        Some(Err(e)) => {
            return sql_error_response(e.to_string(), SqlErrorKind::of_datafusion_error(&e));
        }
        None => None,
    };

    let headers = response_headers(format, cache).await;
    let account = EgressAccount::register(&memory_pool, "http_egress");
    let body = Body::from_stream(sql_body_from_batches(first, data_stream, encoder, account));
    streamed_response(headers, body)
}

/// A `200 OK` whose body streams, marked so its `Server-Timing` total is sent
/// as a trailer: the total is not known until the body ends.
fn streamed_response(headers: HeaderMap, body: Body) -> Response {
    let mut response = (StatusCode::OK, headers, body).into_response();
    response.extensions_mut().insert(ServerTiming::Trailer);
    response
}

trait SqlBodyBatch: Send + 'static {
    fn as_record_batch(&self) -> &RecordBatch;
}

impl SqlBodyBatch for RecordBatch {
    fn as_record_batch(&self) -> &RecordBatch {
        self
    }
}

impl SqlBodyBatch for Arc<RecordBatch> {
    fn as_record_batch(&self) -> &RecordBatch {
        self.as_ref()
    }
}

/// Encodes a `/v1/sql` body one record batch at a time. The concatenated
/// chunks are identical to the buffered `to_http_response` body.
enum BodyEncoder {
    /// One JSON-array writer drives the whole response: it emits the opening
    /// `[`, the inter-row/inter-batch commas, and the closing `]`.
    Json(arrow_json::Writer<Vec<u8>, JsonArray>),
    /// The `data` array of the vnd JSON envelope. The envelope head is written
    /// with the first batch, because its schema is that batch's schema.
    VndJson {
        rows: arrow_json::Writer<Vec<u8>, JsonArray>,
        row_count: usize,
        started: bool,
    },
    /// The header row is written with the first batch only.
    Csv { header: bool },
}

/// The encoder that streams `format` over `schema`, or `None` when the
/// response buffers: `text/plain` sizes its columns from the whole result, the
/// Arrow JSON and CSV writers cannot render union columns, and the CSV writer
/// rejects nested columns, an error that must reach the client as a status.
fn streamed_encoder(
    format: ResponseMimeType,
    schema: &arrow::datatypes::Schema,
) -> Option<BodyEncoder> {
    if schema_has_union_columns(schema) {
        return None;
    }
    match format {
        ResponseMimeType::Json => Some(BodyEncoder::Json(json_array_writer())),
        ResponseMimeType::VndSqlJsonV1 | ResponseMimeType::VndNsqlJsonV1 => {
            Some(BodyEncoder::VndJson {
                rows: json_array_writer(),
                row_count: 0,
                started: false,
            })
        }
        ResponseMimeType::Csv if schema.fields().iter().any(|f| f.data_type().is_nested()) => None,
        ResponseMimeType::Csv => Some(BodyEncoder::Csv { header: true }),
        ResponseMimeType::Plain => None,
    }
}

impl BodyEncoder {
    /// Encodes `batch`, returning the bytes it adds to the body.
    fn write(&mut self, batch: &RecordBatch) -> Result<Vec<u8>, BoxedError> {
        match self {
            Self::Json(writer) => {
                writer.write(batch)?;
                Ok(std::mem::take(writer.get_mut()))
            }
            Self::VndJson {
                rows,
                row_count,
                started,
            } => {
                if !*started {
                    write_vnd_json_head(rows.get_mut(), Some(&batch.schema()))?;
                    *started = true;
                }
                *row_count += batch.num_rows();
                rows.write(batch)?;
                Ok(std::mem::take(rows.get_mut()))
            }
            Self::Csv { header } => {
                let mut writer = arrow_csv::WriterBuilder::new()
                    .with_header(*header)
                    .build(Vec::new());
                writer.write(batch)?;
                *header = false;
                Ok(writer.into_inner())
            }
        }
    }

    /// Returns the bytes that end the body.
    fn finish(self) -> Result<Vec<u8>, BoxedError> {
        match self {
            Self::Json(mut writer) => {
                // Closes the array (`]`), or emits `[]` for an empty result.
                writer.finish()?;
                Ok(writer.into_inner())
            }
            Self::VndJson {
                mut rows,
                row_count,
                started,
            } => {
                if !started {
                    write_vnd_json_head(rows.get_mut(), None)?;
                }
                rows.finish()?;
                let mut tail = rows.into_inner();
                write_vnd_json_tail(&mut tail, row_count, None)?;
                Ok(tail)
            }
            Self::Csv { .. } => Ok(Vec::new()),
        }
    }
}

type BoxedError = Box<dyn std::error::Error + Send + Sync>;

/// Streams the query result one input batch at a time, charging each encoded
/// chunk against the query memory pool via `account`.
fn sql_body_from_batches<S, B>(
    first: Option<B>,
    rest: S,
    mut encoder: BodyEncoder,
    account: Arc<EgressAccount>,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> + Send
where
    S: Stream<Item = Result<B, datafusion::error::DataFusionError>> + Send + Unpin + 'static,
    B: SqlBodyBatch,
{
    let mut batches =
        futures::stream::iter(first.map(Ok::<_, datafusion::error::DataFusionError>)).chain(rest);
    try_stream! {
        while let Some(item) = batches.next().await {
            let batch = item.map_err(|e| std::io::Error::other(e.to_string()))?;
            let chunk = encoder
                .write(batch.as_record_batch())
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            if !chunk.is_empty() {
                let size = chunk.len();
                account.reserve(size).await;
                yield Bytes::from(chunk);
                account.release(size);
            }
        }
        let tail = encoder
            .finish()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        if !tail.is_empty() {
            let size = tail.len();
            account.reserve(size).await;
            yield Bytes::from(tail);
            account.release(size);
        }
    }
}

// Converts a buffered query result to an HTTP response.
pub async fn to_http_response(
    data: Vec<RecordBatch>,
    cache: CacheOutcome,
    format: ResponseMimeType,
    meta: ResponseMetadata,
) -> (StatusCode, HeaderMap, String) {
    let res = match format {
        ResponseMimeType::Json => arrow_to_json(&data),
        ResponseMimeType::Csv => arrow_to_csv(&data),
        ResponseMimeType::Plain => arrow_to_plain(&data),
        ResponseMimeType::VndSqlJsonV1 | ResponseMimeType::VndNsqlJsonV1 => {
            arrow_to_vnd_sql_json_v1(&data, &meta)
        }
    };

    let body = match res {
        Ok(body) => body,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                HeaderMap::new(),
                e.to_string(),
            );
        }
    };

    (StatusCode::OK, response_headers(format, cache).await, body)
}

/// Builds the content-type + cache-metadata headers for a query response. These
/// are computable before the body since the cache outcome is known once the query
/// starts producing rows, so they can precede a streamed body.
async fn response_headers(format: ResponseMimeType, cache: CacheOutcome) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let request_context = RequestContext::current(AsyncMarker::new().await);

    if let Some(header_value) = format.to_accept_header() {
        headers.insert(CONTENT_TYPE, header_value);
    }

    attach_cache_headers(
        &mut headers,
        cache,
        request_context.client_supplied_cache_key().is_some(),
        &request_context,
    );

    headers
}

fn attach_cache_headers(
    headers: &mut HeaderMap,
    cache: CacheOutcome,
    user_key_specified: bool,
    request_context: &RequestContext,
) {
    attach_results_cache_headers(headers, cache, request_context);

    // Surface the cache scope so callers can tell whether a MISS came
    // from per-user isolation (a coworker's cached entry is not visible)
    // versus a true cold cache.
    let cache_namespace = request_context.cache_namespace();
    headers.insert(
        "Results-Cache-Scope",
        HeaderValue::from_static(cache_namespace.as_header_value()),
    );

    // Tell CDN entry is unique per user cache key
    if user_key_specified {
        append_vary(headers, "Spice-Cache-Key");
    }

    // For per-user scope, additionally vary on every header that can
    // identify a principal so an HTTP cache between Spice and the client
    // never collapses entries belonging to different principals.
    // - `Authorization` covers Bearer / Basic / future U2M flows.
    // - `X-API-Key` is the header used by the API-key auth flow today;
    //   without it shared proxies/CDNs would happily reuse Alice's
    //   response for Bob.
    // - `Cookie` covers any future session-cookie based auth.
    if matches!(cache_namespace, CacheNamespace::Principal(_)) {
        append_vary(headers, "Authorization");
        append_vary(headers, "X-API-Key");
        append_vary(headers, "Cookie");
    }
}

/// Append `field` to the `Vary` response header, preserving any prior
/// value(s). RFC 7231 §7.1.4 allows comma-separated field lists.
pub(super) fn append_vary(headers: &mut HeaderMap, field: &'static str) {
    use http::header::VARY;
    if let Some(existing) = headers.get(VARY)
        && let Ok(existing_str) = existing.to_str()
    {
        // Skip if already present.
        if existing_str
            .split(',')
            .any(|f| f.trim().eq_ignore_ascii_case(field))
        {
            return;
        }
        let combined = format!("{existing_str}, {field}");
        if let Ok(v) = HeaderValue::from_str(&combined) {
            headers.insert(VARY, v);
        }
        return;
    }
    headers.insert(VARY, HeaderValue::from_static(field));
}

/// Converts a vector of `RecordBatch` to a JSON string.
fn arrow_to_json(data: &[RecordBatch]) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    write_to_json_string(data)
}

/// Converts a vector of `RecordBatch` to a CSV string.
fn arrow_to_csv(data: &[RecordBatch]) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let output = Vec::new();
    let mut writer = arrow_csv::Writer::new(output);

    for d in data {
        writer.write(d).boxed()?;
    }

    String::from_utf8(writer.into_inner()).boxed()
}

/// Converts a vector of `RecordBatch` to a pretty formatted string.
/// This is equivalent to [`datafusion::dataframe::DataFrame::show`].
fn arrow_to_plain(
    data: &[RecordBatch],
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    pretty_format_batches(data).map(|d| format!("{d}")).boxed()
}

/// Converts a vector of `RecordBatch` to an application/vnd.spiceai.sql.v1+json / application/vnd.spiceai.nsql.v1+json format
fn arrow_to_vnd_sql_json_v1(
    data: &[RecordBatch],
    meta: &ResponseMetadata,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let row_count = data.iter().map(RecordBatch::num_rows).sum::<usize>();

    let mut body = Vec::new();
    write_vnd_json_head(&mut body, data.first().map(RecordBatch::schema).as_ref())?;
    body.extend_from_slice(write_to_json_string(data)?.as_bytes());
    write_vnd_json_tail(&mut body, row_count, meta.sql.as_deref())?;

    String::from_utf8(body).boxed()
}

/// Writes the vnd JSON envelope up to its `data` array: `{"schema":…,"data":`.
/// The schema uses the Arrow JSON schema representation
/// (<https://github.com/apache/arrow/blob/main/docs/source/format/Integration.rst#json-test-data-format>);
/// an empty result has the schema `{}`.
fn write_vnd_json_head(out: &mut Vec<u8>, schema: Option<&SchemaRef>) -> Result<(), BoxedError> {
    out.extend_from_slice(br#"{"schema":"#);
    match schema {
        Some(schema) => serde_json::to_writer(&mut *out, schema.as_ref())?,
        None => out.extend_from_slice(b"{}"),
    }
    out.extend_from_slice(br#","data":"#);
    Ok(())
}

/// Writes the vnd JSON envelope after its `data` array. `row_count` follows
/// the rows so that the rows can stream before the count is known.
fn write_vnd_json_tail(
    out: &mut Vec<u8>,
    row_count: usize,
    sql: Option<&str>,
) -> Result<(), BoxedError> {
    out.extend_from_slice(br#","row_count":"#);
    out.extend_from_slice(row_count.to_string().as_bytes());
    if let Some(sql) = sql {
        out.extend_from_slice(br#","sql":"#);
        serde_json::to_writer(&mut *out, sql)?;
    }
    out.push(b'}');
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array, StringArray};

    #[test]
    fn zero_retention_logs_no_error_text() {
        use spicepod::component::runtime::ZeroDataRetention;
        let error = "query failed near 'secret-value'";
        assert_eq!(
            loggable_error(ZeroDataRetention::Enabled, &error),
            "[redacted]"
        );
        assert_eq!(loggable_error(ZeroDataRetention::Disabled, &error), error);
    }

    #[test]
    fn zero_retention_logs_no_provider_message() {
        use async_openai::error::{ApiError, OpenAIError, StreamError};
        use spicepod::component::runtime::ZeroDataRetention;

        let refusal = OpenAIError::ApiError(ApiError {
            message: "Content not allowed: secret-prompt".to_string(),
            r#type: Some("invalid_request_error".to_string()),
            param: Some("messages".to_string()),
            code: Some("content_filter".to_string()),
        });
        let zero = loggable_model_error(ZeroDataRetention::Enabled, &refusal);
        assert!(!zero.contains("secret-prompt"), "{zero}");
        assert!(zero.contains("invalid_request_error"), "{zero}");
        assert!(zero.contains("content_filter"), "{zero}");
        assert!(
            loggable_model_error(ZeroDataRetention::Disabled, &refusal).contains("secret-prompt"),
            "standard retention logs the whole error"
        );

        for error in [
            OpenAIError::InvalidArgument("secret-prompt".to_string()),
            OpenAIError::StreamError(Box::new(StreamError::EventStream(
                "secret-prompt".to_string(),
            ))),
            OpenAIError::JSONDeserialize(
                serde_json::from_str::<u8>("x").expect_err("not a number"),
                "secret-prompt".to_string(),
            ),
        ] {
            let logged = loggable_model_error(ZeroDataRetention::Enabled, &error);
            assert!(!logged.contains("secret-prompt"), "{logged}");
        }
    }
    use arrow::datatypes::{DataType, Field, Schema};
    use cache::result::CacheStatus;
    use datafusion::scalar::ScalarValue;
    use http::header::AGE;
    use std::sync::Arc;

    use data_accelerator_api::AcceleratorEngineRegistry;
    use runtime::{datafusion::builder::DataFusionBuilder, status::RuntimeStatus};

    /// A query refused because its caller may only read answers `403`, whichever check refused
    /// it; any other failed query answers `400`.
    #[test]
    fn read_only_refusals_answer_forbidden() {
        for message in [
            "Error during planning: Insert Into operations are not allowed in read-only SQL context.",
            "Error during planning: Insert Into operations are not allowed in read-only SQL context: the request uses a read-only API key. Retry with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`). See https://spiceai.org/docs/api/auth",
            "Error during planning: INSERT operations are not allowed for a request without credentials, which this runtime serves read-only because it reached Spice over the network or through a proxy and `runtime.auth` is not configured. Configure `runtime.auth` with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`) and send it with the request. See https://spiceai.org/docs/api/auth",
            "Execution error: remote function 'remote_rows' needs write access, and the request has no credentials, which this runtime serves read-only because it reached Spice over the network or through a proxy and `runtime.auth` is not configured. Configure `runtime.auth` with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`) and send it with the request. See https://spiceai.org/docs/api/auth",
        ] {
            assert_eq!(
                status_for_sql_error(message),
                StatusCode::FORBIDDEN,
                "{message}"
            );
        }
        assert_eq!(
            status_for_sql_error("Error during planning: table 'nope' not found"),
            StatusCode::BAD_REQUEST
        );
    }

    /// `/v1/sql` must let clients distinguish outcomes by status code: a
    /// `runtime.query.timeout` expiry maps to 504 Gateway Timeout, a
    /// client-initiated cancel to 499, and both classifications must hold for
    /// the pre-stream (`QueryError`) and mid-stream (`DataFusionError`) paths.
    #[test]
    fn sql_error_response_status_for_timeout_and_cancellation() {
        let timeout_err = QueryError::QueryTimedOut {
            query_id: "q1".to_string(),
            timeout: "30s".to_string(),
        };
        let response = sql_error_response(
            timeout_err.to_string(),
            SqlErrorKind::of_query_error(&timeout_err),
        );
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);

        let cancel_err = QueryError::QueryCancelled {
            query_id: "q1".to_string(),
        };
        let response = sql_error_response(
            cancel_err.to_string(),
            SqlErrorKind::of_query_error(&cancel_err),
        );
        assert_eq!(response.status().as_u16(), 499);

        // Mid-stream errors arrive as DataFusionError::External wrapping the
        // query error (produced by `attach_cancellation_to_stream`).
        let stream_timeout =
            datafusion::error::DataFusionError::External(Box::new(QueryError::QueryTimedOut {
                query_id: "q1".to_string(),
                timeout: "30s".to_string(),
            }));
        let response = sql_error_response(
            stream_timeout.to_string(),
            SqlErrorKind::of_datafusion_error(&stream_timeout),
        );
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);

        let stream_cancel =
            datafusion::error::DataFusionError::External(Box::new(QueryError::QueryCancelled {
                query_id: "q1".to_string(),
            }));
        let response = sql_error_response(
            stream_cancel.to_string(),
            SqlErrorKind::of_datafusion_error(&stream_cancel),
        );
        assert_eq!(response.status().as_u16(), 499);
    }

    /// A query a cluster scheduler cannot route yet is answered 503, which
    /// clients and load balancers retry: from the planning error the query
    /// API returns and from a streamed error alike.
    #[test]
    fn sql_error_response_classifies_unavailable_partitions() {
        let unavailable = || {
            datafusion::error::DataFusionError::Context(
                "partitioned_table_scan_rewrite".to_string(),
                Box::new(datafusion::error::DataFusionError::External(
                    runtime_datafusion::error::SpiceExternalError::partitions_unavailable(
                        "Cannot query t: no ready executor serves 1 of its 2 partitions; retry the query"
                            .to_string(),
                    ),
                )),
            )
        };
        let planning = QueryError::UnableToExecuteQuery {
            source: unavailable(),
        };
        let response = sql_error_response(
            planning.to_string(),
            SqlErrorKind::of_query_error(&planning),
        );
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        let streamed = unavailable();
        let response = sql_error_response(
            streamed.to_string(),
            SqlErrorKind::of_datafusion_error(&streamed),
        );
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    /// A table that changed schema while the query was planned is answered 503 with
    /// a hint to retry, not 400: the condition clears by itself (#17494).
    #[test]
    fn sql_error_response_answers_a_schema_change_during_planning_as_unavailable() {
        use datafusion::error::DataFusionError;
        let changed = || {
            DataFusionError::External(
                runtime_datafusion::error::SpiceExternalError::schema_changed_during_planning(
                    "t".to_string(),
                ),
            )
        };
        let planning = QueryError::UnableToExecuteQuery { source: changed() };
        let message = planning.to_string();
        assert_eq!(
            message,
            "Failed to execute query: External error: Table 't' changed schema while planning the query, so no result rows were returned. Retry the query to read the table with its new schema."
        );
        let response = sql_error_response(message, SqlErrorKind::of_query_error(&planning));
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        let scan = DataFusionError::Context(
            "scan".to_string(),
            Box::new(DataFusionError::External(Box::new(
                runtime_datafusion::error::ScanSchemaChanged {
                    table: "t".to_string(),
                    column: "v".to_string(),
                    old_type: arrow::datatypes::DataType::Int32,
                    new_type: arrow::datatypes::DataType::Int64,
                    old_nullable: true,
                    new_nullable: true,
                    planned: Arc::new(arrow::datatypes::Schema::empty()),
                    captured: Arc::new(arrow::datatypes::Schema::empty()),
                    origin: None,
                },
            ))),
        );
        for streamed in [changed(), scan] {
            let response = sql_error_response(
                streamed.to_string(),
                SqlErrorKind::of_datafusion_error(&streamed),
            );
            assert_eq!(
                response.status(),
                StatusCode::SERVICE_UNAVAILABLE,
                "{streamed}"
            );
        }

        // Another planning error stays a client error.
        let other = QueryError::UnableToExecuteQuery {
            source: DataFusionError::Plan("Table 't' not found".to_string()),
        };
        let response = sql_error_response(other.to_string(), SqlErrorKind::of_query_error(&other));
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    /// A compression bomb is data the runtime will not process (422), and a query over
    /// the request bound a request it will not send (400); both carry `{"error": …}`.
    /// The answer is chosen by the error's type, so a reworded message still maps, and a
    /// message that only mentions either refusal does not.
    #[tokio::test]
    async fn sql_error_response_answers_refusals_as_json() {
        async fn answer(error: datafusion::error::DataFusionError) -> (StatusCode, Vec<u8>) {
            let response =
                sql_error_response(error.to_string(), SqlErrorKind::of_datafusion_error(&error));
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .expect("the error body reads");
            (status, body.to_vec())
        }

        let refusal = http_body_limit::Error::CompressionRatio {
            codec: http_body_limit::Codec::Zstd,
            input: http_body_limit::Input::Response,
            decoded: 67_200_000,
            received: 33_600,
        };
        // Any wording, a context and a share wrapping it: the type decides.
        for message in [
            "Failed to read the response from http://127.0.0.1:1 for dataset 'api': refused",
            "a reworded refusal that names no codec, ratio or bomb",
        ] {
            let typed = http_body_limit::CompressionRefusal::new(message.to_string(), &refusal)
                .expect("a compression refusal");
            let bomb = datafusion::error::DataFusionError::Shared(std::sync::Arc::new(
                datafusion::error::DataFusionError::Context(
                    "scan".to_string(),
                    Box::new(datafusion::error::DataFusionError::External(Box::new(
                        typed,
                    ))),
                ),
            ));
            let bomb_text = bomb.to_string();
            let (status, body) = answer(bomb).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{message}");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).expect("a JSON body"),
                json!({ "error": bomb_text })
            );
        }

        // A query over the request bound is a 400 with a JSON body, by its type too.
        let bound = datafusion::error::DataFusionError::External(Box::new(
            data_components::http::provider::Error::TooManyRequests {
                message: "a reworded request-bound refusal".to_string(),
            },
        ));
        let bound_text = bound.to_string();
        let (status, body) = answer(bound).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).expect("a JSON body"),
            json!({ "error": bound_text })
        );

        // Text alone is not a refusal.
        let text_only = datafusion::error::DataFusionError::Plan(
            "the response was refused as a compression bomb; set `max_request_partitions`"
                .to_string(),
        );
        let text_only_message = text_only.to_string();
        let (status, body) = answer(text_only).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, text_only_message.into_bytes());

        let other = datafusion::error::DataFusionError::Plan("table 'x' not found".to_string());
        let other_text = other.to_string();
        let (status, body) = answer(other).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, other_text.into_bytes());
    }

    /// A memory-pool refusal has to be told apart from the cancellation and
    /// timeout kinds so it can be logged at `warn` and answered with a status
    /// that intermediaries read as retriable. A plain execution failure stays
    /// on 400: only the capacity condition moves.
    #[test]
    fn sql_error_response_classifies_resource_exhaustion() {
        let exhausted = datafusion::error::DataFusionError::ResourcesExhausted(
            "Additional allocation failed for HashJoinInput[135]".to_string(),
        );
        assert!(matches!(
            SqlErrorKind::of_datafusion_error(&exhausted),
            SqlErrorKind::ResourcesExhausted
        ));
        let response = sql_error_response(
            exhausted.to_string(),
            SqlErrorKind::of_datafusion_error(&exhausted),
        );
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        // Execution commonly wraps the pool error before it reaches the handler.
        let wrapped = datafusion::error::DataFusionError::Context(
            "Join Error".to_string(),
            Box::new(datafusion::error::DataFusionError::ResourcesExhausted(
                "out of memory".to_string(),
            )),
        );
        assert!(matches!(
            SqlErrorKind::of_datafusion_error(&wrapped),
            SqlErrorKind::ResourcesExhausted
        ));
        let wrapped_response = sql_error_response(
            wrapped.to_string(),
            SqlErrorKind::of_datafusion_error(&wrapped),
        );
        assert_eq!(
            wrapped_response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "a wrapped pool refusal must reach the same status as a bare one"
        );

        // A plain execution failure must stay on the quiet path, and on 400.
        let general = datafusion::error::DataFusionError::Execution("boom".to_string());
        assert!(matches!(
            SqlErrorKind::of_datafusion_error(&general),
            SqlErrorKind::General
        ));
        let general_response = sql_error_response(
            general.to_string(),
            SqlErrorKind::of_datafusion_error(&general),
        );
        assert_eq!(
            general_response.status(),
            StatusCode::BAD_REQUEST,
            "only the capacity condition moves off 400"
        );

        // A read-only rejection keeps its 403 rather than being swept into the
        // capacity status.
        let read_only = datafusion::error::DataFusionError::Execution(
            "Insert not allowed in a read-only SQL context".to_string(),
        );
        let read_only_response = sql_error_response(
            read_only.to_string(),
            SqlErrorKind::of_datafusion_error(&read_only),
        );
        assert_eq!(read_only_response.status(), StatusCode::FORBIDDEN);
    }

    /// A join wraps its build-side failure in `Shared`, which renders with no
    /// prefix, so the body reads like a bare refusal while the status stays on
    /// 400. The status has to be derived from the variant, not the text.
    #[test]
    fn a_shared_pool_refusal_reaches_the_same_status() {
        let shared = datafusion::error::DataFusionError::Shared(std::sync::Arc::new(
            datafusion::error::DataFusionError::ResourcesExhausted(
                "Additional allocation failed for HashJoinInput[135]".to_string(),
            ),
        ));
        assert!(
            shared.to_string().starts_with("Resources exhausted: "),
            "`Shared` must delegate its message, or this test is not covering the real shape"
        );
        assert!(matches!(
            SqlErrorKind::of_datafusion_error(&shared),
            SqlErrorKind::ResourcesExhausted
        ));
        let response = sql_error_response(
            shared.to_string(),
            SqlErrorKind::of_datafusion_error(&shared),
        );
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        // A shared failure that is not a refusal must not be swept up with it.
        let shared_other = datafusion::error::DataFusionError::Shared(std::sync::Arc::new(
            datafusion::error::DataFusionError::Execution("boom".to_string()),
        ));
        assert!(matches!(
            SqlErrorKind::of_datafusion_error(&shared_other),
            SqlErrorKind::General
        ));
    }

    /// `TrackConsumersPool` writes its breakdown as `"… (across reservations)
    /// as:\n{consumers}\nError: {msg}"`, so the message reaching
    /// `sql_error_response` is genuinely multi-line. The log record has to stay
    /// on one line for a collector to group it, while the response body keeps
    /// the breakdown the caller needs to act on.
    #[tokio::test]
    async fn resource_exhaustion_logs_on_one_line_but_responds_in_full() {
        let message = concat!(
            "Resources exhausted: Additional allocation failed for HashJoinInput[135] ",
            "with top memory consumers (across reservations) as:\n",
            "  HashJoinInput[135]#12(can spill: false) consumed 1.0 GB, peak 1.0 GB,\n",
            "  ExternalSorter[3]#9(can spill: true) consumed 512.0 MB, peak 600.0 MB.\n",
            "Error: Failed to allocate additional 256.0 MB for HashJoinInput[135]"
        );

        let logged = single_line(message);
        assert!(
            !logged.chars().any(char::is_control),
            "no control character may survive into the log line: {logged}"
        );
        assert!(
            logged.contains("consumed 1.0 GB, peak 1.0 GB,   ExternalSorter[3]"),
            "collapsing must keep the breakdown, only its line breaks: {logged}"
        );
        assert_eq!(
            logged.chars().count(),
            message.chars().count(),
            "each control character is replaced, never dropped, so offsets into \
             the log line still match the message"
        );

        // A message with nothing to collapse is borrowed, not rebuilt.
        let plain = "Resources exhausted: out of memory";
        assert!(matches!(
            single_line(plain),
            std::borrow::Cow::Borrowed(kept) if kept == plain
        ));

        // Collapsing is for the log only: the body the caller reads is the
        // engine's own message, newlines and all.
        let response = sql_error_response(message.to_string(), SqlErrorKind::ResourcesExhausted);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("the error response body must be readable");
        assert_eq!(
            std::str::from_utf8(&body).expect("the body must be utf8"),
            message,
            "the response body must stay verbatim"
        );
    }

    #[test]
    fn transaction_statements_requires_begin_and_commit() {
        assert_eq!(
            transaction_statements("BEGIN; SELECT 1; COMMIT"),
            Some(vec!["SELECT 1".to_string()])
        );
        assert!(transaction_statements("SELECT 1; SELECT 2").is_none());
        assert!(transaction_statements("BEGIN; COMMIT").is_none());
    }

    #[tokio::test]
    async fn transaction_executes_bound_parameters_and_returns_final_result() {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                tokio::runtime::Handle::current(),
            )
            .build(),
        );
        let parameters = ParamValues::from(vec![
            ScalarValue::Int64(Some(41)),
            ScalarValue::Int64(Some(42)),
        ]);

        let response = sql_to_http_response(
            df,
            Arc::from("BEGIN; SELECT $1 AS ignored; SELECT $2 AS value; COMMIT"),
            Some(parameters),
            ResponseMimeType::Json,
            false,
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("transaction response body should be readable");
        assert_eq!(body.as_ref(), br#"[{"value":42}]"#);
    }

    #[tokio::test]
    async fn sort_spill_limit_returns_503() {
        // A single sort must spill before the first response batch. Leave room for
        // the merge reservation, but less than the 24 MB of input values.
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                tokio::runtime::Handle::current(),
            )
            .target_partitions(Some(1))
            .memory_limit(Some(16 << 20))
            .build(),
        );
        df.ctx
            .runtime_env()
            .disk_manager
            .set_max_temp_directory_size(1)
            .expect("one-byte spill budget");
        let response = sql_to_http_response(
            df,
            Arc::from("SELECT SortKey FROM generate_series(1, 3000000) AS t(SortKey) ORDER BY SortKey DESC"),
            None,
            ResponseMimeType::Json,
            false,
        )
        .await;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 64 << 10)
            .await
            .expect("read SQL error");
        let body = String::from_utf8_lossy(&body);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(
            body,
            "Resources exhausted: The shared spill limit of 1.0 B was reached. \
             Process fewer rows per query or retry after other spills finish."
        );
    }

    /// A query that runs out of memory while it executes, before any result is
    /// buffered, reports its own error in every format, alone or in a
    /// transaction: the response buffer was not what the pool refused.
    #[tokio::test]
    async fn a_query_out_of_memory_is_not_reported_as_a_result_too_large_to_buffer() {
        let join = "SELECT count(*) AS n FROM generate_series(1, 200000) AS a(x) \
                    JOIN generate_series(1, 200000) AS b(y) ON a.x = b.y";
        for sql in [join.to_string(), format!("BEGIN; {join}; COMMIT")] {
            for format in [ResponseMimeType::Plain, ResponseMimeType::Json] {
                let df = Arc::new(
                    DataFusionBuilder::new(
                        RuntimeStatus::new(),
                        Arc::new(AcceleratorEngineRegistry::new()),
                        tokio::runtime::Handle::current(),
                    )
                    .memory_limit(Some(1 << 20))
                    .build(),
                );
                let response =
                    sql_to_http_response(df, Arc::from(sql.as_str()), None, format, false).await;
                let status = response.status();
                let body = axum::body::to_bytes(response.into_body(), 64 << 10)
                    .await
                    .expect("body");
                let body = String::from_utf8_lossy(&body);
                assert_eq!(
                    status,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{format:?} `{sql}`: {body}"
                );
                assert!(
                    body.contains("Resources exhausted") && body.contains("HashJoin"),
                    "{format:?} `{sql}`: the error names the operator: `{body}`"
                );
                assert!(
                    !body.contains("too large to buffer"),
                    "{format:?} `{sql}`: `{body}`"
                );
            }
        }
    }

    /// A transaction's final result is reserved from the query memory pool: a
    /// 600 KB value fits a 1 MiB pool as JSON, but not with its rendered
    /// `text/plain` table, and not as JSON in a 256 KiB pool.
    #[tokio::test]
    async fn transaction_result_is_reserved_from_the_query_memory_pool() {
        let value = "x".repeat(600 * 1024);
        let cases = [
            (1 << 20, ResponseMimeType::Json, StatusCode::OK),
            (
                1 << 20,
                ResponseMimeType::Plain,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                256 << 10,
                ResponseMimeType::Json,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (8 << 20, ResponseMimeType::Plain, StatusCode::OK),
        ];
        // The rendered bytes are refused inside the transaction, before commit.
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                tokio::runtime::Handle::current(),
            )
            .memory_limit(Some(1 << 20))
            .build(),
        );
        let refused = run_transaction(&df, &["SELECT 1 AS v".to_string()], None, false, |_| {
            2 << 20
        })
        .await;
        assert!(matches!(
            refused,
            Err(TransactionError::ResultTooLarge(
                DataFusionError::ResourcesExhausted(_)
            ))
        ));

        for (limit, format, expected) in cases {
            let df = Arc::new(
                DataFusionBuilder::new(
                    RuntimeStatus::new(),
                    Arc::new(AcceleratorEngineRegistry::new()),
                    tokio::runtime::Handle::current(),
                )
                .memory_limit(Some(limit))
                .build(),
            );
            let response = sql_to_http_response(
                df,
                Arc::from("BEGIN; SELECT $1 AS v; COMMIT"),
                Some(ParamValues::from(vec![ScalarValue::Utf8(Some(
                    value.clone(),
                ))])),
                format,
                false,
            )
            .await;

            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 16 << 20)
                .await
                .expect("body");
            let body = String::from_utf8_lossy(&body);
            assert_eq!(status, expected, "{format:?} in {limit} bytes");
            if expected == StatusCode::OK {
                // `text/plain` wraps a cell this wide over several lines.
                assert_eq!(
                    body.matches('x').count(),
                    value.len(),
                    "{format:?}: the value is returned"
                );
            } else {
                assert!(
                    body.contains("too large to buffer"),
                    "{format:?}: the error names the cause"
                );
            }
        }
    }

    #[test]
    fn test_arrow_to_vnd_json_v1() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("customer_id", DataType::Utf8, false),
            Field::new("total_sales", DataType::Int64, false),
        ]));

        let customer_ids = StringArray::from(vec!["12345", "67890"]);
        let total_sales = Int64Array::from(vec![150_000, 125_000]);

        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(customer_ids), Arc::new(total_sales)])
                .expect("to create batch");

        // Test conversion without SQL
        let result_without_sql =
            arrow_to_vnd_sql_json_v1(std::slice::from_ref(&batch), &ResponseMetadata::empty())
                .expect("to convert");
        insta::assert_json_snapshot!(
            "vnd_json_v1_without_sql",
            serde_json::from_str::<serde_json::Value>(&result_without_sql).expect("to parse")
        );

        // Test conversion with SQL
        let metadata = ResponseMetadata::empty()
            .with_sql("SELECT customer_id, total_sales FROM sales_summary LIMIT 2;");
        let result_with_sql = arrow_to_vnd_sql_json_v1(&[batch], &metadata).expect("to convert");
        insta::assert_json_snapshot!(
            "vnd_json_v1_with_sql",
            serde_json::from_str::<serde_json::Value>(&result_with_sql).expect("to parse")
        );
    }

    /// Encodes a whole result the way the buffered `to_http_response` does.
    type BufferedEncoding = fn(&[RecordBatch]) -> Result<String, BoxedError>;

    /// The formats `/v1/sql` streams, with the buffered encoding each streamed
    /// body must match byte for byte.
    fn streamed_formats() -> [(ResponseMimeType, BufferedEncoding); 3] {
        [
            (ResponseMimeType::Json, arrow_to_json),
            (ResponseMimeType::VndSqlJsonV1, |data| {
                arrow_to_vnd_sql_json_v1(data, &ResponseMetadata::empty())
            }),
            (ResponseMimeType::Csv, arrow_to_csv),
        ]
    }

    /// Each chunked `/v1/sql` body must be byte-identical to the buffered
    /// encoding of its format across multi-batch, empty, and NULL cases.
    #[tokio::test]
    async fn streamed_body_matches_buffered_output() {
        use arrow::array::ArrayRef;
        use datafusion::error::DataFusionError;
        use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use http_body::Body as _;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let make = |ids: Vec<Option<i64>>, names: Vec<Option<&str>>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                ],
            )
            .expect("record batch")
        };

        let cases: Vec<Vec<RecordBatch>> = vec![
            // Multiple batches, an empty batch mid-stream, and NULL values.
            vec![
                make(vec![Some(1), None], vec![Some("a"), Some("b")]),
                make(vec![], vec![]),
                make(vec![Some(3)], vec![None]),
            ],
            // Empty result.
            vec![],
            // Single empty batch.
            vec![make(vec![], vec![])],
        ];

        for (format, buffered) in streamed_formats() {
            for batches in &cases {
                let expected = buffered(batches).expect("buffered body");
                if matches!(format, ResponseMimeType::VndSqlJsonV1) && batches.is_empty() {
                    assert_eq!(expected, r#"{"schema":{},"data":[],"row_count":0}"#);
                }

                let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
                let account = EgressAccount::register(&pool, "test_egress");

                let mut batches = batches.clone().into_iter();
                let first = batches.next();
                let rest: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&schema),
                    futures::stream::iter(batches.map(Ok::<_, DataFusionError>)),
                ));
                let encoder = streamed_encoder(format, &schema).expect("a streamed format");

                let mut body = std::pin::pin!(sql_body_from_batches(first, rest, encoder, account));
                let mut streamed = Vec::new();
                while let Some(chunk) = body.next().await {
                    streamed.extend_from_slice(&chunk.expect("chunk"));
                }

                assert_eq!(
                    String::from_utf8(streamed).expect("utf8"),
                    expected,
                    "{format:?}: streamed body must match the buffered encoding"
                );
            }

            // A complete small result is still a chunked body. Sending it whole with
            // `Content-Length` is an HTTP framing change and needs an Enhancement.
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            let data: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter(std::iter::once(Ok::<_, DataFusionError>(make(
                    vec![Some(1)],
                    vec![Some("a")],
                )))),
            ));
            let response =
                query_stream_to_http_response(data, CacheStatus::CacheMiss.into(), format, pool)
                    .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert!(
                response.body().size_hint().exact().is_none(),
                "{format:?} responses must stream; an exact size hint is a Content-Length body"
            );
        }
    }

    /// DECIMAL values keep every digit in each `/v1/sql` format, streamed and
    /// buffered: a 38-digit value does not become a float.
    #[tokio::test]
    async fn decimal_values_keep_every_digit() {
        use arrow::array::{ArrayRef, Decimal128Array};
        use datafusion::error::DataFusionError;
        use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("d38", DataType::Decimal128(38, 0), false),
            Field::new("d19", DataType::Decimal128(19, 2), false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(
                    Decimal128Array::from(vec![
                        99_999_999_999_999_999_999_999_999_999_999_999_999_i128,
                    ])
                    .with_precision_and_scale(38, 0)
                    .expect("decimal(38, 0)"),
                ) as ArrayRef,
                Arc::new(
                    Decimal128Array::from(vec![1_234_567_890_123_456_789_i128])
                        .with_precision_and_scale(19, 2)
                        .expect("decimal(19, 2)"),
                ) as ArrayRef,
            ],
        )
        .expect("record batch");
        let row = r#"{"d38":99999999999999999999999999999999999999,"d19":12345678901234567.89}"#;

        for (format, buffered) in streamed_formats() {
            let buffered = buffered(std::slice::from_ref(&batch)).expect("buffered body");

            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            let data: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter(std::iter::once(Ok::<_, DataFusionError>(batch.clone()))),
            ));
            let response =
                query_stream_to_http_response(data, CacheStatus::CacheMiss.into(), format, pool)
                    .await;
            let streamed = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .expect("streamed body");
            let streamed = String::from_utf8(streamed.to_vec()).expect("utf8");

            for body in [&buffered, &streamed] {
                match format {
                    ResponseMimeType::Json => assert_eq!(*body, format!("[{row}]")),
                    ResponseMimeType::VndSqlJsonV1 => assert!(
                        body.ends_with(&format!(r#","data":[{row}],"row_count":1}}"#)),
                        "{format:?}: `{body}` must end with the exact rows and row count"
                    ),
                    ResponseMimeType::Csv => assert_eq!(
                        *body,
                        "d38,d19\n99999999999999999999999999999999999999,12345678901234567.89\n"
                    ),
                    other => panic!("{other:?} is not a streamed format"),
                }
            }
        }
    }

    /// CSV cannot encode a nested column, so the request fails with an error
    /// status rather than a `200` head over an empty body.
    #[tokio::test]
    async fn csv_with_a_nested_column_is_an_error_response() {
        use arrow::array::{Array, ArrayRef, ListArray};
        use arrow::datatypes::Int64Type;
        use datafusion::error::DataFusionError;
        use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1)])]);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "l",
            list.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(list) as ArrayRef])
            .expect("record batch");
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let data: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(std::iter::once(Ok::<_, DataFusionError>(batch))),
        ));

        let response = query_stream_to_http_response(
            data,
            CacheStatus::CacheMiss.into(),
            ResponseMimeType::Csv,
            pool,
        )
        .await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("error body");
        assert!(
            String::from_utf8_lossy(&body).contains("not supported in CSV"),
            "the error names the cause: `{}`",
            String::from_utf8_lossy(&body)
        );
    }

    /// HTTP JSON, vnd JSON and CSV from `QueryResult::from_cached_raw` must
    /// match the owned-stream path: same status, cache header, and body bytes.
    #[tokio::test]
    async fn cached_raw_http_response_matches_owned_stream() {
        use cache::result::query::wrap_raw_batches;
        use datafusion::error::DataFusionError;
        use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let make = |ids: Vec<Option<i64>>, names: Vec<Option<&str>>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                ],
            )
            .expect("record batch")
        };

        let cases: Vec<Vec<RecordBatch>> = vec![
            vec![
                make(vec![Some(1), None], vec![Some("a"), Some("b")]),
                make(vec![], vec![]),
                make(vec![Some(3)], vec![None]),
            ],
            vec![],
            vec![make(vec![], vec![])],
            vec![make(vec![Some(1)], vec![Some("a")])],
        ];

        for batches in cases {
            for format in [
                ResponseMimeType::Json,
                ResponseMimeType::VndSqlJsonV1,
                ResponseMimeType::Csv,
            ] {
                let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
                let owned = QueryResult::new(
                    Box::pin(RecordBatchStreamAdapter::new(
                        Arc::clone(&schema),
                        futures::stream::iter(
                            batches.clone().into_iter().map(Ok::<_, DataFusionError>),
                        ),
                    )),
                    CacheStatus::CacheHit,
                );
                let raw = QueryResult::from_cached_raw(
                    wrap_raw_batches(batches.clone()),
                    Arc::clone(&schema),
                    CacheStatus::CacheHit,
                );

                let owned_response =
                    query_result_to_http_response(owned, format, Arc::clone(&pool)).await;
                let raw_response = query_result_to_http_response(raw, format, pool).await;

                assert_eq!(
                    owned_response.status(),
                    raw_response.status(),
                    "{format:?}: status"
                );
                assert_eq!(
                    owned_response.headers().get("Results-Cache-Status"),
                    raw_response.headers().get("Results-Cache-Status"),
                    "{format:?}: Results-Cache-Status"
                );

                let owned_body = axum::body::to_bytes(owned_response.into_body(), 64 * 1024)
                    .await
                    .expect("owned body");
                let raw_body = axum::body::to_bytes(raw_response.into_body(), 64 * 1024)
                    .await
                    .expect("raw body");
                assert_eq!(
                    owned_body, raw_body,
                    "{format:?}: body bytes must match the owned-stream path"
                );
            }
        }
    }

    /// `plain_text_size` measures the padded table `arrow_to_plain` renders,
    /// including a value that spans lines, so its reservation covers the body.
    #[test]
    fn plain_text_size_matches_the_rendered_table() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = |ids: Vec<Option<i64>>, names: Vec<Option<&str>>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(names)) as ArrayRef,
                ],
            )
            .expect("record batch")
        };
        let data = vec![
            batch(vec![Some(1), None], vec![Some("a"), Some("two\nlines")]),
            batch(vec![Some(123_456)], vec![None]),
        ];

        let rendered = arrow_to_plain(&data).expect("plain body");
        // Every rendered line, plus the line break the last line lacks.
        assert_eq!(plain_text_size(&data).expect("size"), rendered.len() + 1);
        assert_eq!(plain_text_size(&[]).expect("size"), 0);
    }

    /// Formats that buffer the whole result reserve it from the query memory
    /// pool: a pool just large enough serves the usual response, one byte less
    /// fails with 503, and the reservation is released either way.
    #[tokio::test]
    async fn buffered_formats_reserve_from_the_query_memory_pool() {
        use arrow::array::{Array, Int32Array, ListArray, UnionArray};
        use arrow::datatypes::{Int64Type, UnionFields};
        use cache::result::query::wrap_raw_batches;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let single = |name: &str, array: ArrayRef| {
            let schema = Arc::new(Schema::new(vec![Field::new(
                name,
                array.data_type().clone(),
                true,
            )]));
            RecordBatch::try_new(schema, vec![array]).expect("record batch")
        };
        let union = UnionArray::try_new(
            UnionFields::try_new(vec![0], vec![Field::new("i", DataType::Int32, false)])
                .expect("union fields"),
            vec![0_i8, 0].into(),
            None,
            vec![Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef],
        )
        .expect("union array");
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1)])]);
        let cases = [
            (
                ResponseMimeType::Plain,
                vec![
                    single("n", Arc::new(Int64Array::from(vec![1, 2]))),
                    single("n", Arc::new(Int64Array::from(vec![3]))),
                ],
            ),
            (
                ResponseMimeType::Json,
                vec![single("u", Arc::new(union) as ArrayRef)],
            ),
            (
                ResponseMimeType::Csv,
                vec![single("l", Arc::new(list) as ArrayRef)],
            ),
        ];

        for (format, batches) in cases {
            let schema = batches[0].schema();
            let mut need: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
            if matches!(format, ResponseMimeType::Plain) {
                need += plain_text_size(&batches).expect("size");
            }
            let (expected_status, _, expected_body) = to_http_response(
                batches.clone(),
                CacheStatus::CacheHit.into(),
                format,
                ResponseMetadata::empty(),
            )
            .await;
            assert!(
                streamed_encoder(format, &schema).is_none(),
                "{format:?} over {schema:?} buffers"
            );

            for raw in [false, true] {
                for limit in [need, need - 1] {
                    let greedy = Arc::new(GreedyMemoryPool::new(limit));
                    let pool: Arc<dyn MemoryPool> = Arc::<GreedyMemoryPool>::clone(&greedy);
                    let result = if raw {
                        QueryResult::from_cached_raw(
                            wrap_raw_batches(batches.clone()),
                            Arc::clone(&schema),
                            CacheStatus::CacheHit,
                        )
                    } else {
                        QueryResult::new(
                            Box::pin(RecordBatchStreamAdapter::new(
                                Arc::clone(&schema),
                                futures::stream::iter(
                                    batches.clone().into_iter().map(Ok::<_, DataFusionError>),
                                ),
                            )),
                            CacheStatus::CacheHit,
                        )
                    };
                    let response = query_result_to_http_response(result, format, pool).await;
                    assert_eq!(greedy.reserved(), 0, "{format:?}: reservation released");

                    let status = response.status();
                    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                        .await
                        .expect("body");
                    let body = String::from_utf8_lossy(&body);
                    if limit == need {
                        assert_eq!(status, expected_status, "{format:?} raw={raw}: {body}");
                        assert_eq!(body, expected_body, "{format:?} raw={raw}");
                    } else {
                        assert_eq!(
                            status,
                            StatusCode::SERVICE_UNAVAILABLE,
                            "{format:?} raw={raw}"
                        );
                        assert!(
                            body.contains("too large to buffer"),
                            "{format:?} raw={raw}: the error names the cause: `{body}`"
                        );
                    }
                }
            }

            let unbounded: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            let reservation = MemoryConsumer::new("test").register(&unbounded);
            let data = collect_reserved(
                futures::stream::iter(batches.clone().into_iter().map(Ok::<_, DataFusionError>)),
                &reservation,
            )
            .await
            .expect("collected");
            assert_eq!(data, batches);
            assert_eq!(
                reservation.size(),
                batches
                    .iter()
                    .map(RecordBatch::get_array_memory_size)
                    .sum::<usize>()
            );
        }
    }

    /// A cached result served over HTTP keeps the streamed JSON framing, and says
    /// how old it is with `Age`. Sending a small complete hit as a
    /// `Content-Length` body is an HTTP contract change and needs an Enhancement.
    #[tokio::test]
    async fn a_served_hit_is_streamed_over_http() {
        use cache::{Caching, QueryResultsCacheProvider, SimpleCache};
        use http_body::Body as _;
        use http_body_util::BodyExt;
        use runtime_request_context::{CacheControl, CacheKeyType, Protocol};
        use spicepod::component::caching::SQLResultsCacheConfig;

        let results_cache_config = SQLResultsCacheConfig {
            item_ttl: Some("10m".to_string()),
            cache_key_type: spicepod::component::caching::CacheKeyType::Plan,
            ..Default::default()
        };
        let cache_provider =
            QueryResultsCacheProvider::try_new(&results_cache_config, Box::new([]))
                .expect("valid cache provider");
        let plans_cache = Arc::new(SimpleCache::new(
            512,
            std::time::Duration::from_hours(1),
            std::hash::BuildHasherDefault::<twox_hash::XxHash3_64>::default(),
        ));
        let rt = runtime::Runtime::builder().build().await;
        let df = Arc::new(
            DataFusion::builder(
                runtime::status::RuntimeStatus::new(),
                rt.accelerator_engine_registry(),
                tokio::runtime::Handle::current(),
            )
            .with_caching(Arc::new(
                Caching::new()
                    .with_results_cache(Arc::new(cache_provider))
                    .with_plans_cache(plans_cache),
            ))
            .build(),
        );

        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3]))],
        )
        .expect("valid record batch");
        let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]])
            .expect("valid mem table");
        df.ctx
            .register_table(
                datafusion::common::TableReference::bare("served_over_http"),
                Arc::new(table),
            )
            .expect("should register table");

        let request_context = Arc::new(
            RequestContext::builder(Protocol::Internal)
                .with_cache_control(CacheControl::Cache(CacheKeyType::Default))
                .build(),
        );
        let respond = || {
            Arc::clone(&request_context).scope(sql_to_http_response(
                Arc::clone(&df),
                Arc::from("SELECT id FROM served_over_http ORDER BY id"),
                None,
                ResponseMimeType::Json,
                false,
            ))
        };
        let cache_status = |response: &Response| {
            response
                .headers()
                .get("results-cache-status")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };

        let age = |response: &Response| {
            response
                .headers()
                .get(AGE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };

        let miss = respond().await;
        assert_eq!(cache_status(&miss).as_deref(), Some("MISS"));
        assert_eq!(age(&miss), None, "a miss was not served from the cache");
        miss.into_body()
            .collect()
            .await
            .expect("the miss to be read in full, which stores it");

        let hit = respond().await;
        assert_eq!(cache_status(&hit).as_deref(), Some("HIT"));
        // Served at once, well inside `item_ttl`: under a second old.
        assert_eq!(age(&hit).as_deref(), Some("0"));
        assert!(
            hit.body().size_hint().exact().is_none(),
            "a cache hit must keep the streamed JSON framing, not a Content-Length body"
        );
        let body = hit
            .into_body()
            .collect()
            .await
            .expect("the hit to be read in full")
            .to_bytes();
        assert_eq!(body.as_ref(), br#"[{"id":1},{"id":2},{"id":3}]"#);
    }
}
