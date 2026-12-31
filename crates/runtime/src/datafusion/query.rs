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

use std::{
    borrow::Cow,
    fmt::Display,
    fmt::Write as _,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use ::cache::{
    AsTableRefs, get_logical_plan_input_tables,
    key::CacheKey,
    result::{
        CacheStatus,
        query::{QueryResult, SendableCachedRawStream},
    },
};
use app::spicepod::component::runtime::FlightBatchSize;
use arrow::{
    array::{
        Array, FixedSizeListArray, LargeListArray, MapArray, RecordBatch, StructArray, UnionArray,
    },
    datatypes::Schema,
};
use arrow_json::writer::JsonArray;
use arrow_schema::{Field, SchemaBuilder};
use arrow_tools::schema::verify_schema;
use cache::{CacheProbe, PlanOrCached};
use datafusion::{
    common::ParamValues,
    common::TableReference,
    error::{DataFusionError, Result as DataFusionResult},
    execution::{SendableRecordBatchStream, TaskContext, memory_pool::MemoryLimit},
    logical_expr::{LogicalPlan, LogicalPlanBuilder},
    physical_plan::{
        ExecutionPlan, ExecutionPlanProperties, execute_stream, repartition::RepartitionExec,
        sorts::sort_preserving_merge::SortPreservingMergeExec, stream::RecordBatchStreamAdapter,
    },
    scalar::ScalarValue,
};
use datafusion_functions_json::{JsonUnionEncoder, JsonUnionValue};
use error_code::ErrorCode;
use serde_json::{Map, Number, Value};
use snafu::{ResultExt, Snafu};
use tokio::time::Instant;
use tracing::Span;
use tracing_futures::Instrument;
pub(crate) use tracker::QueryTracker;

pub mod builder;
pub use builder::QueryBuilder;
mod cache;
mod cache_warming;
mod distributed_cte;
mod search_dependencies;
mod warmup_plan;
pub(crate) use cache_warming::{
    ResultsCacheWarmer, build_results_cache_warmer, default_warmup_store_path,
};
pub mod transaction;
pub use transaction::{
    TransactionError, TransactionOutcome, run_transaction, schema_statement, transaction_statements,
};
pub mod error_code;
mod handle;
pub mod plan_capture;
pub mod registry;
pub mod stage_history;
mod tracker;

pub use handle::{DistributedJobStatus, QueryHandle, QueryHandleError};

use {
    ballista_core::extension::SessionConfigExt,
    ballista_scheduler::scheduler_server::SchedulerServer,
    datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode},
};

use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;

use async_stream::stream;
use futures::{Stream, StreamExt};

use super::{
    SPICE_RUNTIME_SCHEMA,
    app_context_extension::AppContextExtension,
    error::{find_datafusion_root, format_datafusion_error},
};

use super::managed_runtime;
use crate::catalogconnector::user_scoped::with_request_user_views;
use crate::datafusion::{
    DataFusion,
    query::cache::RequestCacheManager,
    sql_validator::{ReadOnlyCaller, validate_sql_query_operations, validate_sql_query_read_only},
};
use crate::task_history::correlation;
use managed_runtime::ManagedRuntimeError;
use opentelemetry::KeyValue;
use runtime_auth::AuthRequestContext;
use runtime_datafusion::config::request_context_config::SpiceRequestContextConfig;
use runtime_query_engine::allowlist::ResolvedTableAwareAllowlist;
use runtime_query_engine::query_engine::fetch_applies_to;
use runtime_request_context::{AsyncMarker, CacheControl, Protocol, RequestContext};
use tokio::runtime::Handle;
use util::session_state::builder_from_existing;

pub type Result<T, E = Error> = std::result::Result<T, E>;

const FLIGHT_ADAPTIVE_BATCH_SIZE_SMALL_ROWS: usize = 100_000;
const FLIGHT_ADAPTIVE_BATCH_SIZE_MEDIUM_ROWS: usize = 1_000_000;
const FLIGHT_ADAPTIVE_BATCH_SIZE_LARGE_ROWS: usize = 10_000_000;
const FLIGHT_ADAPTIVE_BATCH_SIZE_SMALL_BYTES: usize = 16 * 1024 * 1024;
const FLIGHT_ADAPTIVE_BATCH_SIZE_MEDIUM_BYTES: usize = 128 * 1024 * 1024;
const FLIGHT_ADAPTIVE_BATCH_SIZE_LARGE_BYTES: usize = 512 * 1024 * 1024;
const FLIGHT_ADAPTIVE_BATCH_SIZE_MEMORY_BUDGET_DENOMINATOR: usize = 8;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to execute query: {}", format_datafusion_error(source)))]
    UnableToExecuteQuery { source: DataFusionError },

    #[snafu(display("Failed to access query results cache: {source}"))]
    FailedToAccessCache { source: ::cache::Error },

    #[snafu(display(
        "No cached result for this query: the request set 'Cache-Control: only-if-cached', so the query was not run."
    ))]
    NotCached,

    #[snafu(display(
        "Unable to convert cached result to a record batch stream: {}",
        format_datafusion_error(source)
    ))]
    UnableToCreateMemoryStream { source: DataFusionError },

    #[snafu(display(
        "Unable to collect results after query execution: {}",
        format_datafusion_error(source)
    ))]
    UnableToCollectResults { source: DataFusionError },

    #[snafu(display("Schema mismatch: {source}"))]
    SchemaMismatch { source: arrow_tools::schema::Error },

    #[snafu(display(
        "Failed to set parameters in logical plan: {}",
        format_datafusion_error(source)
    ))]
    BindingParameters { source: DataFusionError },

    // Error message matches DataFusion's own error for table not found (not exposing existance of un-authorized table to unauthorized user).
    #[snafu(display("Failed to execute query: Error during planning: table {table} not found"))]
    TableAccessDisallowed { table: String },

    #[snafu(display(
        "Cache-Control header specifies 'stale-while-revalidate' which is only supported with cache_key_type: sql (raw). \
        The current configuration uses cache_key_type: {cache_key_type}. \
        Either remove 'stale-while-revalidate' from the Cache-Control header or change cache_key_type to 'sql'."
    ))]
    UnsupportedStaleWhileRevalidate { cache_key_type: String },

    #[snafu(display("Distributed query scheduler is not available"))]
    SchedulerUnavailable,

    #[snafu(display("Failed to create session for distributed query: {message}"))]
    SessionCreationFailed { message: String },

    #[snafu(display("Failed to submit job to distributed scheduler: {message}"))]
    JobSubmissionFailed { message: String },

    #[snafu(display(
        "Querying locally accelerated dataset '{table}' via async queries API is not currently supported. \
        Use the synchronous query API (/v1/sql or Flight SQL) instead."
    ))]
    AcceleratedTableNotSupportedInDistributedQuery { table: String },

    #[snafu(display(
        "Querying Cayenne catalog table '{table}' via async queries API is not currently supported. \
        Use the synchronous query API (/v1/sql or Flight SQL) instead."
    ))]
    CayenneCatalogTableNotSupportedInDistributedQuery { table: String },

    #[snafu(display(
        "Querying '{table}' via async queries API is not supported: task history is read only on \
        the scheduler. Use the synchronous query API (/v1/sql or Flight SQL) instead."
    ))]
    TaskHistoryNotSupportedInDistributedQuery { table: String },

    #[snafu(display(
        "Running `WITH {name} AS MATERIALIZED` via async queries API is not currently supported when \
        it calls a volatile function, such as `random()`, because its readers could get different rows. \
        Use the synchronous query API (/v1/sql or Flight SQL) instead."
    ))]
    VolatileCteNotSupportedInDistributedQuery { name: String },

    #[snafu(display("Query {query_id} was cancelled"))]
    QueryCancelled { query_id: String },

    #[snafu(display(
        "Query {query_id} exceeded the configured timeout of {timeout} and was cancelled. \
        Increase 'runtime.query.timeout' or optimize the query. \
        See: https://spiceai.org/docs/reference/spicepod"
    ))]
    QueryTimedOut { query_id: String, timeout: String },
}

impl Error {
    // Attempts to return the internal [`DataFusionError`] if present. On error, returns the original error.
    pub fn attempt_internal_datafusion_err(self) -> Result<DataFusionError, Self> {
        match self {
            Self::UnableToExecuteQuery { source }
            | Self::UnableToCreateMemoryStream { source }
            | Self::UnableToCollectResults { source }
            | Self::BindingParameters { source } => Ok(source),
            e => Err(e),
        }
    }
}

pub enum QueryMethod {
    /// A pre-parsed logical plan with no associated SQL. The cache key is
    /// derived from the plan hash. Used by [`Query::from_logical_plan`].
    Plan(Box<LogicalPlan>),
    Text {
        sql: Arc<str>,
        parameters: Option<ParamValues>,

        /// An optional allowlist of tables that can be accessed by this query. When [`Option::is_some`], no SQL results caching is performed. [`LogicalPlan`] caching can still occur (since allowlisting is done post-plan).
        table_allowlist: Option<ResolvedTableAwareAllowlist>,

        /// A pre-parsed logical plan to use instead of re-parsing `sql`.
        /// The SQL string is still used for results-cache key computation so
        /// cached entries are shared with equivalent plain `Text` executions.
        pre_parsed_plan: Option<Box<LogicalPlan>>,
    },
}

impl Display for QueryMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Text { sql, .. } => write!(f, "{sql}"),
            Self::Plan(plan) => write!(f, "{}", plan.display_indent()),
        }
    }
}

/// Controls how a query interacts with the SQL results cache.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ResultsCacheMode {
    /// Apply the request context's normal results-cache behavior.
    #[default]
    Default,
    /// Skip both results-cache lookup and storage.
    Bypass,
}

/// Which Tokio runtime a query executes on, and whether it takes a query
/// admission permit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum QueryRuntimeBinding {
    /// User queries: hop onto `cpu_runtime` when one is configured, and take
    /// an admission permit so they share the query budget.
    #[default]
    QueryRuntime,
    /// A read that serves a peer scheduler's query: hop onto `cpu_runtime`
    /// like a user query, but skip query admission. The peer's query holds a
    /// permit on its own scheduler while it waits for this read, so taking a
    /// permit here could leave two schedulers waiting on each other.
    QueryRuntimeUngated,
    /// Background cache warming: stay on the current runtime (the refresh
    /// runtime) and skip query admission so warming cannot stall user queries.
    CurrentRuntimeUngated,
}

pub struct Query {
    serialized_plan_cache_key: Option<Arc<str>>,
    /// The snapshot used to decode a sessionless wire plan, reused for execution.
    planning_session: Option<Box<SessionState>>,
    df: Arc<crate::datafusion::DataFusion>,
    sql: QueryMethod,
    tracker: Option<QueryTracker>,
    #[expect(
        clippy::struct_field_names,
        reason = "query_id matches the conventional naming for the query identifier"
    )]
    query_id: uuid::Uuid,
    /// Cancellation token for cooperative cancellation. If unset, query
    /// execution inherits the request-context cancellation token. Set this to
    /// override the request-context token for this query.
    cancellation_token: Option<tokio_util::sync::CancellationToken>,
    /// When true, the validator additionally rejects DDL, DML, COPY, or any
    /// `LogicalPlan::Statement` node (including PREPARE/EXECUTE/DEALLOCATE),
    /// regardless of per-catalog writability. Set via [`QueryBuilder::read_only`];
    /// used by `/v1/tools/sql` and `/v1/nsql` to contain LLM-generated SQL.
    read_only: bool,
    /// When true, the query is read-only whoever asks, so a refusal names no credentials
    /// that could write. Set via [`QueryBuilder::read_only_for_every_caller`].
    read_only_for_every_caller: bool,
    /// Controls results-cache lookup and storage. Set via
    /// [`QueryBuilder::results_cache_mode`].
    results_cache_mode: ResultsCacheMode,
    /// Where this query executes and whether it is gated by query admission.
    runtime_binding: QueryRuntimeBinding,
    /// The most rows the query returns, as a `LIMIT` on its plan. Set via [`QueryBuilder::fetch`].
    fetch: Option<usize>,
}

macro_rules! handle_error {
    ($self:expr, $request_context:expr, $error_code:expr, $error:expr, $target_error:ident) => {{
        let snafu_error = Error::$target_error { source: $error };
        $self.map(|t| t.finish_with_error($request_context, snafu_error.to_string(), $error_code));
        return Err(snafu_error);
    }};
}

/// How a distributed query is started: planned and submitted fresh, or recovered
/// and resumed from an existing job whose owning scheduler was lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DistributedSubmitMode {
    New,
    Resume,
}

/// Records whether the query's cancellation token was fired by the
/// `runtime.query.timeout` timer rather than an explicit cancel or client
/// disconnect, so every site that builds a cancellation error can report
/// [`Error::QueryTimedOut`] instead of [`Error::QueryCancelled`].
#[derive(Clone, Default)]
pub(crate) struct QueryTimeoutState {
    inner: Option<Arc<QueryTimeoutInner>>,
}

struct QueryTimeoutInner {
    fired: std::sync::atomic::AtomicBool,
    timeout: std::time::Duration,
    deadline: Option<std::time::Instant>,
}

impl QueryTimeoutState {
    fn armed(timeout: std::time::Duration, started_at: std::time::Instant) -> Self {
        Self {
            inner: Some(Arc::new(QueryTimeoutInner {
                fired: std::sync::atomic::AtomicBool::new(false),
                timeout,
                deadline: started_at.checked_add(timeout),
            })),
        }
    }

    fn deadline(&self) -> Option<std::time::Instant> {
        self.inner.as_ref().and_then(|inner| inner.deadline)
    }

    /// A transport deadline can wake a stream before the timer task is polled.
    /// Classify from the same absolute deadline while preserving a cancellation
    /// that was already observed before expiry.
    fn cancel_if_expired(&self, token: &tokio_util::sync::CancellationToken) {
        if self
            .deadline()
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
            && !token.is_cancelled()
        {
            self.mark_fired();
            token.cancel();
        }
    }

    fn has_fired(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.fired.load(std::sync::atomic::Ordering::SeqCst))
    }

    fn mark_fired(&self) {
        if let Some(inner) = &self.inner {
            inner.fired.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// The error to report for a fired cancellation token: `QueryTimedOut`
    /// when the timeout timer fired it, `QueryCancelled` otherwise.
    fn cancellation_error(&self, query_id: &str) -> Error {
        match &self.inner {
            Some(inner) if inner.fired.load(std::sync::atomic::Ordering::SeqCst) => {
                Error::QueryTimedOut {
                    query_id: query_id.to_string(),
                    timeout: format!("{:?}", inner.timeout),
                }
            }
            _ => Error::QueryCancelled {
                query_id: query_id.to_string(),
            },
        }
    }
}

/// Aborts the `runtime.query.timeout` timer task when dropped, so the timer
/// cannot fire after the query's result stream completes, errors, or is
/// dropped. Bundled into the guard attached to the result stream.
struct QueryTimeoutTimerGuard {
    handle: tokio::task::JoinHandle<()>,
}

/// Cancellation and `runtime.query.timeout` for one query, armed before the
/// results-cache probe so a stalled lookup is still under the documented
/// full-query deadline. The query is also in `QueryCancelRegistry` from this
/// point, so `/v1/sql/{id}/cancel` and `cancel_all` can stop the probe.
struct QueryLifetimeGuards {
    cancel_token: tokio_util::sync::CancellationToken,
    timeout_state: QueryTimeoutState,
    timeout_timer_guard: Option<QueryTimeoutTimerGuard>,
    active_query_guard: registry::ActiveQueryGuard,
    /// When the query began, before the results-cache probe. A result the
    /// query stores is checked against table changes from this instant (see
    /// `CachedQueryResult::read_started_at`), so a change that lands while the
    /// query waits for a query runtime worker still keeps that result from
    /// being served as fresh.
    started_at: std::time::Instant,
}

/// `runtime.task_history` / Zipkin span for one query. It opens where the query is
/// answered, once the results-cache probe has decided how: on the request's runtime
/// for a hit served there, and on the query runtime for a query that hops there, so
/// `execution_duration_ms` never includes a wait for a query runtime worker. That
/// wait is in `query_duration_ms`, whose timer starts in [`QueryBuilder::build`].
struct QuerySpans {
    span: Span,
    trace_span: Span,
}

impl Drop for QueryTimeoutTimerGuard {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl Query {
    /// Whom a refusal of a write in this read-only query is explained to: a read-only key is
    /// told to use one that may write only when its key is why the query is read-only.
    /// `for_every_caller` is the query's `read_only_for_every_caller`.
    fn read_only_caller(
        for_every_caller: bool,
        request_context: &runtime_request_context::RequestContext,
    ) -> ReadOnlyCaller {
        match ReadOnlyCaller::of(request_context) {
            ReadOnlyCaller::ReadOnlyKey if for_every_caller => ReadOnlyCaller::Principal,
            caller => caller,
        }
    }

    fn ensure_not_cancelled(
        token: &tokio_util::sync::CancellationToken,
        query_id: &str,
        timeout_state: &QueryTimeoutState,
    ) -> Result<()> {
        timeout_state.cancel_if_expired(token);
        if token.is_cancelled() {
            return Err(timeout_state.cancellation_error(query_id));
        }
        Ok(())
    }

    /// Arm `runtime.query.timeout` and resolve the query cancel token before
    /// the results-cache probe, so the documented full-query lifetime includes
    /// the lookup.
    ///
    /// An explicit token on the `Query` takes precedence; otherwise the query
    /// inherits the request-scoped token so cancelling the originating request
    /// cancels this query too. A child token is used so that cancelling the
    /// query (via admin cancel endpoint) does not propagate upwards to the
    /// request and abort other in-progress work.
    fn lifetime_guards(&self, request_context: &RequestContext) -> QueryLifetimeGuards {
        let started_at = std::time::Instant::now();
        let cancel_token = match &self.cancellation_token {
            Some(t) => t.clone(),
            None => request_context.child_cancellation_token(),
        };
        let (timeout_state, timeout_timer_guard) = match request_context.query_timeout() {
            Some(timeout) => {
                let state = QueryTimeoutState::armed(timeout, started_at);
                let timer_deadline = state.deadline();
                let timer_state = state.clone();
                let timer_token = cancel_token.clone();
                let handle = tokio::spawn(async move {
                    let deadline = async move {
                        match timer_deadline {
                            Some(deadline) => {
                                tokio::time::sleep_until(Instant::from_std(deadline)).await;
                            }
                            None => std::future::pending::<()>().await,
                        }
                    };
                    tokio::select! {
                        biased;
                        // The token fired first (explicit cancel, client
                        // disconnect): stand down so a cancellation observed
                        // lazily — after the timeout would have elapsed —
                        // keeps its `QueryCancelled` classification.
                        () = timer_token.cancelled() => {}
                        () = deadline => {
                            // Mark before cancelling so observers of the fired
                            // token always classify the cancellation as a
                            // timeout.
                            timer_state.mark_fired();
                            timer_token.cancel();
                        }
                    }
                });
                (state, Some(QueryTimeoutTimerGuard { handle }))
            }
            _ => (QueryTimeoutState::default(), None),
        };
        let sql_preview: Arc<str> = match &self.sql {
            QueryMethod::Text { sql, .. } => Arc::clone(sql),
            QueryMethod::Plan(_) => Arc::from("<logical plan>"),
        };
        let active_query_guard = self.df.query_cancel_registry().register(
            self.query_id,
            sql_preview.as_ref(),
            request_context.protocol(),
            Arc::from(request_context.caller_namespace().storage_id()),
            cancel_token.clone(),
        );
        QueryLifetimeGuards {
            cancel_token,
            timeout_state,
            timeout_timer_guard,
            active_query_guard,
            started_at,
        }
    }

    fn query_spans(&self, request_context: &RequestContext) -> QuerySpans {
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "sql_query", input = %self.sql, runtime_query = false);
        let trace_span = correlation::begin_task_trace(&span, request_context);
        QuerySpans { span, trace_span }
    }

    /// Record a timeout or cancellation that fired before planning moved the
    /// tracker, matching the tracked error path: the query span exists, the
    /// tracker is finished, and `runtime.task_history` gets the error. Used
    /// when the cancel fires during the results-cache probe, or while waiting
    /// to run on the query runtime after the probe.
    fn finish_probe_cancellation(
        self,
        request_context: &RequestContext,
        spans: QuerySpans,
        error: Error,
    ) -> Result<QueryResult> {
        let QuerySpans { span, trace_span } = spans;
        let _trace = trace_span.enter();
        let _task = span.enter();
        tracing::error!(target: "task_history", parent: &span, "{error}");
        self.finish_with_error(
            request_context,
            error.to_string(),
            ErrorCode::QueryExecutionError,
        );
        Err(error)
    }

    fn flight_batch_size_config(request_context: &RequestContext) -> FlightBatchSize {
        request_context
            .extension::<AppContextExtension>()
            .and_then(|app_ext| app_ext.app())
            .and_then(|app| app.runtime.flight.as_ref().map(|flight| flight.batch_size))
            .unwrap_or_default()
    }

    fn session_with_batch_size(session: &SessionState, batch_size: usize) -> SessionState {
        let config = session.config().clone().with_batch_size(batch_size);
        builder_from_existing(session).with_config(config).build()
    }

    fn adaptive_flight_batch_size_memory_limit(session: &SessionState) -> Option<usize> {
        match session.runtime_env().memory_pool.memory_limit() {
            MemoryLimit::Finite(limit) => Some(limit),
            MemoryLimit::Infinite | MemoryLimit::Unknown => None,
        }
    }

    fn estimated_flight_row_size_bytes(
        schema: &Schema,
        estimated_rows: Option<usize>,
        estimated_bytes: Option<usize>,
    ) -> Option<usize> {
        if let (Some(rows), Some(bytes)) = (estimated_rows, estimated_bytes)
            && rows > 0
        {
            return Some(bytes.div_ceil(rows).max(1));
        }

        schema.fields().iter().try_fold(0_usize, |size, field| {
            field
                .data_type()
                .primitive_width()
                .and_then(|width| size.checked_add(width))
        })
    }

    fn limit_adaptive_flight_batch_size_for_memory(
        session: &SessionState,
        current: usize,
        selected: usize,
        physical_plan: &Arc<dyn ExecutionPlan>,
        estimated_rows: Option<usize>,
        estimated_bytes: Option<usize>,
    ) -> Option<usize> {
        let Some(memory_limit) = Self::adaptive_flight_batch_size_memory_limit(session) else {
            return Some(selected);
        };
        let batch_memory_budget =
            memory_limit / FLIGHT_ADAPTIVE_BATCH_SIZE_MEMORY_BUDGET_DENOMINATOR;

        let Some(row_size) = Self::estimated_flight_row_size_bytes(
            physical_plan.schema().as_ref(),
            estimated_rows,
            estimated_bytes,
        ) else {
            tracing::debug!(
                memory_limit_bytes = memory_limit,
                batch_memory_budget_bytes = batch_memory_budget,
                estimated_rows,
                estimated_bytes,
                "Skipping adaptive Flight batch size because result row size is unknown under a finite query memory limit"
            );
            return None;
        };

        if row_size == 0 {
            return Some(selected);
        }

        let memory_limited_batch_size = batch_memory_budget / row_size;
        let selected = selected.min(memory_limited_batch_size);

        if selected <= current {
            tracing::debug!(
                current_batch_size = current,
                memory_limited_batch_size,
                row_size_bytes = row_size,
                memory_limit_bytes = memory_limit,
                batch_memory_budget_bytes = batch_memory_budget,
                "Skipping adaptive Flight batch size because query memory limit does not allow a larger result batch"
            );
            return None;
        }

        Some(selected)
    }

    fn adaptive_flight_batch_size(
        session: &SessionState,
        request_context: &RequestContext,
        physical_plan: &Arc<dyn ExecutionPlan>,
    ) -> Option<usize> {
        if !matches!(
            request_context.protocol(),
            Protocol::Flight | Protocol::FlightSQL
        ) {
            return None;
        }

        let FlightBatchSize::Adaptive { max } = Self::flight_batch_size_config(request_context)
        else {
            return None;
        };

        let current = session.config().batch_size();
        if max <= current {
            return None;
        }

        let statistics = match datafusion::physical_plan::StatisticsContext::new().compute(
            physical_plan.as_ref(),
            &datafusion::physical_plan::StatisticsArgs::new(),
        ) {
            Ok(statistics) => statistics,
            Err(error) => {
                tracing::debug!(%error, "Unable to estimate Flight result size for adaptive batch size");
                return None;
            }
        };

        let estimated_rows = statistics.num_rows.get_value().copied();
        let estimated_bytes = statistics.total_byte_size.get_value().copied();

        let selected = if estimated_rows
            .is_some_and(|rows| rows >= FLIGHT_ADAPTIVE_BATCH_SIZE_LARGE_ROWS)
            || estimated_bytes.is_some_and(|bytes| bytes >= FLIGHT_ADAPTIVE_BATCH_SIZE_LARGE_BYTES)
        {
            max
        } else if estimated_rows.is_some_and(|rows| rows >= FLIGHT_ADAPTIVE_BATCH_SIZE_MEDIUM_ROWS)
            || estimated_bytes.is_some_and(|bytes| bytes >= FLIGHT_ADAPTIVE_BATCH_SIZE_MEDIUM_BYTES)
        {
            current.saturating_mul(8).min(max)
        } else if estimated_rows.is_some_and(|rows| rows >= FLIGHT_ADAPTIVE_BATCH_SIZE_SMALL_ROWS)
            || estimated_bytes.is_some_and(|bytes| bytes >= FLIGHT_ADAPTIVE_BATCH_SIZE_SMALL_BYTES)
        {
            current.saturating_mul(4).min(max)
        } else {
            return None;
        };

        if selected <= current {
            return None;
        }

        let selected = Self::limit_adaptive_flight_batch_size_for_memory(
            session,
            current,
            selected,
            physical_plan,
            estimated_rows,
            estimated_bytes,
        )?;

        tracing::debug!(
            current_batch_size = current,
            adaptive_batch_size = selected,
            estimated_rows,
            estimated_bytes,
            "Using adaptive Flight batch size"
        );

        Some(selected)
    }

    /// Returns the session state for local query execution.
    ///
    /// For Flight SQL sessions, returns the session-specific context to preserve
    /// prepared statements. Otherwise, returns the default local context.
    ///
    /// Catalogs that list per user token are resolved to the views of the request's tokens.
    fn get_session_state(&self, request_context: &Arc<RequestContext>) -> SessionState {
        let state = if let Some(flight_session) = owned_flight_session(request_context) {
            flight_session.session_context().state()
        } else {
            // Always use local execution for synchronous APIs (/v1/sql, FlightSQL)
            self.df.ctx.state()
        };
        with_request_user_views(state, request_context)
    }

    /// Run a query and return the result.
    ///
    /// # Panics
    ///
    /// Panics when running under test if no cache key is computed for the query.
    pub async fn run(mut self) -> Result<QueryResult> {
        let request_context = RequestContext::current(AsyncMarker::new().await);
        if self.serialized_plan_cache_key.is_some()
            && request_context.cache_control().cache_key_type()
                != Some(runtime_request_context::CacheKeyType::Default)
        {
            // Serialized plans carry no SQL or client-supplied key. Preserve
            // no-cache and bypass incompatible cache modes rather than using
            // their synthetic task-history description as SQL text.
            self.results_cache_mode = ResultsCacheMode::Bypass;
        }
        let guards = self.lifetime_guards(&request_context);

        // Looked up on the runtime the request arrived on: a hit needs no
        // planning or execution, so one that is cheap to serve (see
        // `CacheProbe::is_servable_in_place`) is served from here rather than
        // paying for the hop onto the query runtime. The probe is still under
        // `runtime.query.timeout` and the request cancel token. The query's
        // spans are not open yet; they open where it is answered.
        let probe = tokio::select! {
            biased;
            () = guards.cancel_token.cancelled() => {
                Err(guards.timeout_state.cancellation_error(&self.query_id.to_string()))
            }
            probe = self.probe_results_cache(&request_context) => Ok(probe),
        };
        let probe = match probe {
            Ok(probe) => probe,
            Err(error) => {
                let spans = self.query_spans(&request_context);
                return self.finish_probe_cancellation(&request_context, spans, error);
            }
        };
        // An in-place hit that the serve-time TTL / table-clock checks will
        // reject is planning work. Reclassify it before the hop so a
        // known-ineligible entry does not attempt an in-place serve.
        let mut probe = probe.into_miss_if_in_place_ineligible(
            request_context.cache_control(),
            self.df.results_cache_provider().as_deref(),
        );
        // Serve the in-place hit before the hop decision. `into_miss`
        // and `serve_probed_hit` can disagree (TTL straddling two
        // `Instant::now`s, a table-clock mark between them, or a
        // decode failure). A reject here becomes a miss so planning
        // hops onto the query runtime instead of running on the
        // request I/O runtime after `is_servable_in_place` skipped it.
        if probe.is_servable_in_place()
            && let CacheProbe::Hit(hit) = probe
        {
            let raw_key = hit.raw_key();
            match self.serve_probed_hit(&request_context, *hit).await {
                Some((query_result, tracker)) => {
                    let spans = self.query_spans(&request_context);
                    return Ok(instrument_query_result(
                        assemble_cached_query_result(
                            query_result,
                            tracker,
                            Arc::clone(&request_context),
                            spans.span.clone(),
                            CachedHitCancel {
                                token: guards.cancel_token.clone(),
                                query_id: Arc::from(self.query_id.to_string()),
                                timeout_state: guards.timeout_state.clone(),
                                guard: (guards.active_query_guard, guards.timeout_timer_guard),
                            },
                        ),
                        spans.trace_span,
                    ));
                }
                None => {
                    probe = CacheProbe::Missed(raw_key);
                }
            }
        }
        if matches!(
            self.runtime_binding,
            QueryRuntimeBinding::QueryRuntime | QueryRuntimeBinding::QueryRuntimeUngated
        ) && let Some(cpu_runtime) = self.df.cpu_runtime().cloned()
            && !probe.is_servable_in_place()
        {
            // A lookup of a few rows by primary key runs apart from the analytical
            // queries the CPU runtime is shared by: behind hundreds of their tasks,
            // a lookup that takes milliseconds waits for seconds.
            let lookup_runtime = match self.df.interactive_runtime().cloned() {
                Some(interactive) => self
                    .reads_bounded_keys(&request_context, &interactive)
                    .await
                    .then_some(interactive),
                None => None,
            };
            let runtime_handle = lookup_runtime.unwrap_or(cpu_runtime);
            return self
                .run_with_managed_runtime(request_context, runtime_handle, probe, guards)
                .await;
        }

        let spans = self.query_spans(&request_context);
        self.run_internal(
            request_context,
            probe,
            guards,
            spans,
            std::time::Instant::now(),
        )
        .await
    }

    /// Submit a query for distributed execution via Ballista and return a handle.
    ///
    /// This method submits a job to the Ballista scheduler and returns a `QueryHandle`
    /// that can be used to poll for status and retrieve results.
    /// This method returns immediately after job submission without waiting for completion.
    ///
    /// The returned `QueryHandle` provides methods for:
    /// - Polling job status (`poll_status`)
    /// - Cancelling the job (`cancel`)
    /// - Waiting for completion and retrieving results (`into_stream`)
    ///
    /// Results are cached based on the input cache key when retrieved.
    ///
    /// # Arguments
    ///
    /// * `job_id` - A unique identifier for this job, used as the Ballista session/job ID.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The scheduler server is not available
    /// - Session creation fails
    /// - The query plan cannot be created
    /// - Job submission fails
    pub async fn submit_distributed(self, job_id: &str) -> Result<QueryHandle> {
        let request_context = RequestContext::current(AsyncMarker::new().await);

        // Create the `task_history` span here so it survives the early
        // error paths inside `submit_distributed_internal`. On success the
        // span moves into `QueryHandle` and closes when the job
        // terminates; on failure (planning, validation, submission) we
        // emit an error event on it here so the row's `error_message` is
        // populated. Mirrors the sync `run_internal` shape.
        let span = tracing::span!(
            target: "task_history",
            tracing::Level::INFO,
            "sql_query",
            input = %self.sql,
            runtime_query = false,
            distributed = true,
            job_id = %job_id,
            // Distributed-job summary labels. Ballista 53 no longer exposes the
            // scheduler execution graph needed to populate these fields.
            ballista_job_id = tracing::field::Empty,
            stage_count = tracing::field::Empty,
            executor_count = tracing::field::Empty,
            total_tasks = tracing::field::Empty,
            total_executor_ms = tracing::field::Empty,
        );

        let trace_span = correlation::begin_task_trace(&span, &request_context);

        let result = self
            .submit_distributed_internal(
                job_id,
                request_context,
                span.clone(),
                trace_span.clone(),
                DistributedSubmitMode::New,
            )
            .instrument(trace_span)
            .await;
        if let Err(e) = &result {
            tracing::error!(target: "task_history", parent: &span, "{e}");
        }
        result
    }

    /// Resumes a distributed query whose owning scheduler was lost, driving the
    /// recovered execution graph to completion on this scheduler and returning a
    /// handle to its results. `job_id` must match the original submission.
    pub async fn resume_distributed(self, job_id: &str) -> Result<QueryHandle> {
        let request_context = RequestContext::current(AsyncMarker::new().await);

        let span = tracing::span!(
            target: "task_history",
            tracing::Level::INFO,
            "sql_query",
            input = %self.sql,
            runtime_query = false,
            distributed = true,
            job_id = %job_id,
            ballista_job_id = tracing::field::Empty,
            stage_count = tracing::field::Empty,
            executor_count = tracing::field::Empty,
            total_tasks = tracing::field::Empty,
            total_executor_ms = tracing::field::Empty,
        );

        let trace_span = correlation::begin_task_trace(&span, &request_context);

        let result = self
            .submit_distributed_internal(
                job_id,
                request_context,
                span.clone(),
                trace_span.clone(),
                DistributedSubmitMode::Resume,
            )
            .instrument(trace_span)
            .await;
        if let Err(e) = &result {
            tracing::error!(target: "task_history", parent: &span, "{e}");
        }
        result
    }

    /// Internal implementation for submitting (or resuming) a distributed query.
    async fn submit_distributed_internal(
        self,
        job_id: &str,
        request_context: Arc<RequestContext>,
        span: Span,
        trace_span: Span,
        mode: DistributedSubmitMode,
    ) -> Result<QueryHandle> {
        // Get the scheduler server
        let scheduler = Self::get_scheduler_server(&self.df)?;
        let tracker = self.tracker;
        let results_cache_mode = self.results_cache_mode;
        let query_start = std::time::Instant::now();
        let sql_preview: Arc<str> = match &self.sql {
            QueryMethod::Text { sql, .. } => Arc::clone(sql),
            QueryMethod::Plan(_) => Arc::from("<logical plan>"),
        };

        // Create session for this job. The
        // `SpiceRequestContextConfig` extension propagates the originating
        // request's trace ids to executors through Ballista's
        // `TaskDefinition` props; the scheduler-side session builder reads
        // it back out and re-injects it on the built session config.
        let session_config = datafusion::prelude::SessionConfig::new_with_ballista()
            .with_option_extension(SpiceRequestContextConfig::from_request_context(
                &request_context,
            ));
        let session_ctx = scheduler
            .state
            .session_manager
            .create_or_update_session(job_id, &session_config)
            .await
            .map_err(|e| Error::SessionCreationFailed {
                message: e.to_string(),
            })?;

        // Get the session state for planning
        let session = session_ctx.state();

        // Get logical plan and cache key, reusing existing cache infrastructure.
        // Match by value so a pre-parsed plan / parameters can be moved rather
        // than deep-cloned on the distributed submit path.
        let (plan, mut tracker, cache_key) = match self.sql {
            QueryMethod::Text {
                sql,
                parameters,
                pre_parsed_plan,
                ..
            } => {
                if mode == DistributedSubmitMode::Resume {
                    // Recovery drives the already-persisted execution graph: it must
                    // never short-circuit on a cached result (that would skip
                    // recover_job and leave the running job orphaned) nor write a
                    // fresh cache entry. Plan without consulting the result cache.
                    let plan = if let Some(plan) = pre_parsed_plan {
                        *plan
                    } else {
                        let cached_plan_key =
                            Self::shared_plans_cache_key(&self.df, sql.as_ref(), &request_context);
                        Query::get_plan(
                            &self.df,
                            &session,
                            sql.as_ref(),
                            cached_plan_key.as_ref(),
                            parameters,
                        )
                        .await?
                    };
                    (limit_query_rows(plan, self.fetch)?, tracker, None)
                } else {
                    // Use the existing get_plan_or_cached which handles all cache
                    // control, stale-while-revalidate, and query tracking. The
                    // cache itself is namespaced per principal and refuses to
                    // store write-capable plans, so a read-only caller cannot
                    // observe a cached entry produced by a write-capable plan.
                    let plan_or_cached = match results_cache_mode {
                        ResultsCacheMode::Default => {
                            Query::get_plan_or_cached(
                                &self.df,
                                &session,
                                Arc::clone(&request_context),
                                sql.as_ref(),
                                parameters,
                                tracker,
                                pre_parsed_plan,
                                None,
                                self.serialized_plan_cache_key.as_deref(),
                                self.fetch,
                            )
                            .await?
                        }
                        ResultsCacheMode::Bypass => {
                            Query::get_plan_without_results_cache(
                                &self.df,
                                &session,
                                &request_context,
                                sql.as_ref(),
                                parameters,
                                tracker,
                                pre_parsed_plan,
                                self.fetch,
                            )
                            .await?
                        }
                    };
                    match plan_or_cached {
                        cache::PlanOrCached::Cached { result, tracker } => {
                            tracing::debug!(
                                job_id,
                                "Returning cached result for distributed query"
                            );
                            // Return a QueryHandle with cached results
                            let schema = result.cached_schema().unwrap_or_else(|| result.schema());
                            return Ok(QueryHandle::new_with_cached_result(
                                job_id.to_string(),
                                schema,
                                Arc::clone(&self.df),
                                None, // Cache key already used for lookup
                                attach_query_tracker_to_stream(
                                    trace_span.clone(),
                                    Arc::clone(&request_context),
                                    tracker,
                                    result.into_record_batch_stream(),
                                ),
                                Arc::clone(&request_context),
                                trace_span,
                                Arc::clone(&sql_preview),
                            ));
                        }
                        cache::PlanOrCached::Plan(plan, tracker, cache_manager) => {
                            // Plan needs execution - cache_manager contains the raw cache key for storing results
                            let cache_key = if cache_manager.should_cache_results() {
                                Some(cache_manager.raw_cache_key)
                            } else {
                                None
                            };
                            (*plan, tracker, cache_key)
                        }
                    }
                }
            }
            QueryMethod::Plan(logical_plan) => {
                // For direct plan submission, compute cache key and check cache.
                // Namespace the key per principal so a plan-submitted result is
                // never served across principals (mirrors the text-query path).
                let cache_namespace = request_context.cache_namespace();
                let (ns_tag, ns_id) = cache_namespace.hash_inputs();
                let plan_cache_key = CacheKey::LogicalPlan(&logical_plan).as_raw_key_in_namespace(
                    Self::plan_hasher(&self.df),
                    ns_tag,
                    ns_id,
                );

                // Check for cached results using the standard cache lookup.
                // Resume drives the persisted graph, so skip the short-circuit
                // entirely (returning a cached result would orphan the job).
                // Plans containing non-Immutable functions (e.g. `random()`,
                // `now()`, Stable remote UDFs) are never served from or stored
                // in the results cache, matching the text-query path.
                let plan_cacheable =
                    Query::should_cache_results(&self.df, &logical_plan, CacheStatus::CacheMiss)
                        == CacheStatus::CacheMiss;
                // `no-cache` (the client's, or the runtime's own) is never
                // answered from the cache.
                let serves_cached = !matches!(
                    request_context.cache_control(),
                    CacheControl::NoCache | CacheControl::Revalidate(_)
                );
                if plan_cacheable
                    && serves_cached
                    && mode != DistributedSubmitMode::Resume
                    && results_cache_mode == ResultsCacheMode::Default
                    && let Some(cache_provider) = self.df.results_cache_provider()
                    && let Ok(Some(cached_result)) =
                        cache_provider.get_raw_key(&plan_cache_key).await
                {
                    let ttl = cache_provider.ttl();
                    let now = std::time::Instant::now();
                    if !cached_result.is_stale(ttl, now) {
                        let records = if let Some(raw) = cached_result.raw_batches() {
                            Some(raw)
                        } else {
                            cache_provider
                                .records(&plan_cache_key, &cached_result)
                                .await
                                .ok()
                        };
                        if let Some(records) = records {
                            tracing::debug!(
                                job_id,
                                cache_key = plan_cache_key.as_u64(),
                                "Returning cached result for distributed query (plan)"
                            );
                            return Ok(QueryHandle::new_with_cached_result(
                                job_id.to_string(),
                                Arc::clone(logical_plan.schema().inner()),
                                Arc::clone(&self.df),
                                None,
                                QueryResult::from_cached_raw(
                                    records,
                                    cached_result.schema.arc(),
                                    CacheStatus::CacheHit,
                                )
                                .into_record_batch_stream(),
                                Arc::clone(&request_context),
                                trace_span,
                                Arc::clone(&sql_preview),
                            ));
                        }
                    }
                }

                // Don't cache results for a recovered job or a query that bypasses caching.
                let cache_key = (plan_cacheable
                    && mode != DistributedSubmitMode::Resume
                    && results_cache_mode == ResultsCacheMode::Default)
                    .then_some(plan_cache_key);
                (*logical_plan, tracker, cache_key)
            }
        };

        tracker = tracker.map(|t| t.writes(plan_runs_dml(&plan)));

        // Validate query operations
        if let Err(e) = validate_sql_query_operations(&plan, &self.df) {
            let e = find_datafusion_root(e);
            return Err(Error::UnableToExecuteQuery { source: e });
        }
        if self.read_only
            && let Err(e) = validate_sql_query_read_only(
                &plan,
                Self::read_only_caller(self.read_only_for_every_caller, &request_context),
            )
        {
            let e = find_datafusion_root(e);
            return Err(Error::UnableToExecuteQuery { source: e });
        }

        // Get the schema from the logical plan
        let schema = Arc::clone(plan.schema().inner());

        let input_tables = get_logical_plan_input_tables(&plan);
        if input_tables
            .iter()
            .any(|tr| matches!(tr.schema(), Some(SPICE_RUNTIME_SCHEMA)))
        {
            span.record("runtime_query", true);
        }

        // Distributed execution doesn't currently support querying accelerated datasets
        // or Cayenne catalog tables, and task history is read only on the scheduler.
        for tr in &input_tables {
            if tr.schema() == Some(SPICE_RUNTIME_SCHEMA)
                && matches!(
                    tr.table(),
                    crate::task_history::DEFAULT_TASK_HISTORY_TABLE
                        | crate::task_history::LOCAL_TASK_HISTORY_TABLE
                )
            {
                return Err(Error::TaskHistoryNotSupportedInDistributedQuery {
                    table: tr.to_string(),
                });
            }
            if self.df.is_accelerated(tr).await {
                return Err(Error::AcceleratedTableNotSupportedInDistributedQuery {
                    table: tr.to_string(),
                });
            }
            if self.df.is_cayenne_catalog(tr) {
                return Err(Error::CayenneCatalogTableNotSupportedInDistributedQuery {
                    table: tr.to_string(),
                });
            }
        }

        let plan = distributed_cte::inline_materialized_ctes(plan)?;

        // All tables verified non-accelerated above
        tracker = tracker.map(|mut t| {
            t.is_accelerated = Some(false);
            t
        });

        let datasets = Arc::new(input_tables);
        let tracker = tracker.map(|t| t.datasets(Arc::clone(&datasets)));

        // Start the timer for the query execution
        let tracker = tracker.map(|mut t| {
            t.query_execution_duration_timer = Instant::now();
            t
        });

        // Submit the job to the Ballista scheduler, or resume driving an
        // existing one whose owning scheduler was lost. The job id is used as
        // the Ballista job id so it can be addressed across schedulers.
        let ballista_job_id = if mode == DistributedSubmitMode::Resume {
            scheduler
                .recover_job(&ballista_core::JobId::from(job_id))
                .await
                .map_err(|e| Error::JobSubmissionFailed {
                    message: e.to_string(),
                })?;
            job_id.to_string()
        } else {
            scheduler
                .submit_job_with_id(job_id, job_id, session_ctx, &plan, None)
                .await
                .map_err(|e| Error::JobSubmissionFailed {
                    message: e.to_string(),
                })?
                .to_string()
        };

        tracing::debug!(
            job_id,
            ballista_job_id = %ballista_job_id,
            "Job submitted to Ballista scheduler"
        );

        Ok(QueryHandle::new(
            ballista_job_id,
            scheduler,
            schema,
            datasets,
            Arc::clone(&self.df),
            cache_key,
            tracker,
            request_context,
            span,
            trace_span,
            sql_preview,
            query_start,
            plan_capture::logical_plan_is_explain(&plan),
        ))
    }

    /// Returns the scheduler server if available.
    fn get_scheduler_server(
        df: &DataFusion,
    ) -> Result<Arc<SchedulerServer<LogicalPlanNode, PhysicalPlanNode>>> {
        df.scheduler_server
            .try_read()
            .ok()
            .and_then(|guard| guard.clone())
            .ok_or(Error::SchedulerUnavailable)
    }

    /// Whether this query reads a bounded set of rows by primary key
    /// ([`super::point_lookup::is_bounded_key_lookup`]), so that it runs on the
    /// interactive runtime instead of queueing behind analytical work on the CPU
    /// runtime. Plans the SQL on `interactive` to decide — through the plans cache
    /// the query's own planning reads — and answers `false` for anything it cannot
    /// plan, which then reports its error where it always has.
    async fn reads_bounded_keys(
        &self,
        request_context: &Arc<RequestContext>,
        interactive: &Handle,
    ) -> bool {
        let (sql, parameters) = match &self.sql {
            QueryMethod::Plan(plan)
            | QueryMethod::Text {
                pre_parsed_plan: Some(plan),
                ..
            } => return super::point_lookup::is_bounded_key_lookup(plan),
            QueryMethod::Text {
                sql, parameters, ..
            } => (Arc::clone(sql), parameters.clone()),
        };
        let df = Arc::clone(&self.df);
        let mut session = self.get_session_state(request_context);
        session
            .config_mut()
            .set_extension(Arc::clone(request_context));
        let plan_key = Query::shared_plans_cache_key(&df, &sql, request_context);
        let classify = Arc::clone(request_context).scope(async move {
            df.get_or_create_logical_plan(&session, plan_key.as_ref(), &sql, parameters.as_ref())
                .await
                .is_ok_and(|plan| super::point_lookup::is_bounded_key_lookup(&plan))
        });
        interactive.spawn(classify).await.unwrap_or(false)
    }

    async fn run_with_managed_runtime(
        self,
        request_context: Arc<RequestContext>,
        runtime_handle: Handle,
        probe: CacheProbe,
        guards: QueryLifetimeGuards,
    ) -> Result<QueryResult> {
        let runtime_request_context = Arc::clone(&request_context);
        let future_request_context = request_context;

        let managed_stream = managed_runtime::run_record_batch_stream_on_runtime(
            runtime_handle,
            runtime_request_context,
            Span::current(),
            managed_runtime::StreamStart::Immediately,
            async move {
                // Started once the driver is running on the query runtime, so
                // neither the query's spans nor its clock count a wait for one
                // of that runtime's workers.
                let query_start = std::time::Instant::now();
                let spans = self.query_spans(&future_request_context);
                self.run_internal(future_request_context, probe, guards, spans, query_start)
                    .await
                    .map(|query_result| {
                        // Hop the assembled serve stream onto this runtime.
                        // Cancellation and the tracker wrap that same stream.
                        let cache_outcome = query_result.cache_outcome();
                        let physical_plan = query_result.physical_plan();
                        (
                            (cache_outcome, physical_plan),
                            query_result.into_record_batch_stream(),
                        )
                    })
            },
        )
        .await
        .map_err(|err| match err {
            ManagedRuntimeError::Future(err) => err,
            ManagedRuntimeError::DriverTaskEnded => Error::UnableToExecuteQuery {
                source: DataFusionError::Execution(
                    "Query driver task ended unexpectedly".to_string(),
                ),
            },
        })?;

        let ((cache_outcome, physical_plan), stream) = managed_stream.into_parts();

        let query_result =
            QueryResult::new(stream, cache_outcome.status).with_cache_age(cache_outcome.age);
        Ok(match physical_plan {
            Some(physical_plan) => query_result.with_physical_plan(physical_plan),
            None => query_result,
        })
    }

    async fn run_internal(
        self,
        request_context: Arc<RequestContext>,
        probe: CacheProbe,
        guards: QueryLifetimeGuards,
        spans: QuerySpans,
        query_start: std::time::Instant,
    ) -> Result<QueryResult> {
        // Opened where the query is answered (see [`QuerySpans`]). A timeout
        // or cancel that fired during the lookup, or while the query waited
        // for a query runtime worker, still finishes the tracker below.
        let QuerySpans { span, trace_span } = spans;

        // Armed in `run` before the results-cache probe so the timer covers
        // the query's full lifetime — cache lookup, planning, admission wait,
        // execution, and result streaming — and is disarmed (via the guard
        // bundled into the result stream) when the stream completes, errors,
        // or is dropped. The timeout is a property of the request context
        // (resolved there from `runtime.query.timeout` or an explicit
        // per-request override); internal runtime queries (acceleration
        // refreshes, health checks, task history) carry no timeout unless
        // explicitly overridden.
        let QueryLifetimeGuards {
            cancel_token: query_cancel_token,
            timeout_state,
            timeout_timer_guard,
            active_query_guard,
            started_at,
        } = guards;

        // Registered in `run` before the results-cache probe. The SQL preview
        // is owned here before moving `self.sql` into the planning match.
        let sql_preview: Arc<str> = match &self.sql {
            QueryMethod::Text { sql, .. } => Arc::clone(sql),
            QueryMethod::Plan(_) => Arc::from("<logical plan>"),
        };
        let skip_query_admission = matches!(
            self.runtime_binding,
            QueryRuntimeBinding::CurrentRuntimeUngated | QueryRuntimeBinding::QueryRuntimeUngated
        );
        let query_id_str: Arc<str> = Arc::from(self.query_id.to_string());

        // Cancellation can fire after the probe, while this query is waiting
        // to run on the dedicated runtime. Check before moving `self` into the
        // planning block: `ensure_not_cancelled` after that move used to
        // return through the outer `Err` arm, which only logs and drops the
        // tracker without `query_count` / duration / task-history completion.
        if let Err(error) =
            Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)
        {
            return self.finish_probe_cancellation(
                &request_context,
                QuerySpans { span, trace_span },
                error,
            );
        }

        let inner_span = span.clone();
        // Finishes the query's record when cancellation drops the planning
        // future below, which owns the tracker.
        let tracker_on_cancel = self.tracker.clone();

        let query_result =
            async {
                // Hits too large to decode in place hop and are served here,
                // ahead of the session state every planned query clones. Hits
                // cheap to serve are served in `run` before the hop; a reject
                // there arrives as `Missed`. An entry that fails to decode
                // leaves the query to plan and run like a miss, without looking
                // its key up a second time.
                let mut ctx = self;
                let already_looked_up = match probe {
                    CacheProbe::Hit(hit) => {
                        let raw_key = hit.raw_key();
                        match ctx.serve_probed_hit(&request_context, *hit).await {
                            Some((query_result, tracker)) => {
                                // Do not `ensure_not_cancelled` here: that `?`
                                // would drop the served batches and the tracker.
                                // Cancellation is inside the tracker so a
                                // cancel is an error the tracker finishes.
                                return Ok(assemble_cached_query_result(
                                    query_result,
                                    tracker,
                                    Arc::clone(&request_context),
                                    inner_span.clone(),
                                    CachedHitCancel {
                                        token: query_cancel_token.clone(),
                                        query_id: Arc::clone(&query_id_str),
                                        timeout_state: timeout_state.clone(),
                                        guard: (active_query_guard, timeout_timer_guard),
                                    },
                                ));
                            }
                            None => Some(raw_key),
                        }
                    }
                    CacheProbe::Missed(raw_key) => Some(raw_key),
                    CacheProbe::Skipped => None,
                };

                let mut session = match ctx.planning_session.take() {
                    Some(session) => *session,
                    None => ctx.get_session_state(&request_context),
                };
                if let Some(deadline) = timeout_state.deadline() {
                    session.config_mut().set_extension(Arc::new(
                        runtime_request_context::QueryDeadline(deadline),
                    ));
                }

                let results_cache_mode = ctx.results_cache_mode;
                let tracker = ctx.tracker;

                // Sets the request context as an extension on DataFusion, to allow recovering it to track telemetry
                session
                    .config_mut()
                    .set_extension(Arc::clone(&request_context));

                // Get the `LogicalPlan` or cached results. Match by value so a
                // pre-parsed plan / parameters can be moved rather than deep-cloned.
                let replan_text = match &ctx.sql {
                    QueryMethod::Text { sql, parameters, table_allowlist, pre_parsed_plan: None }
                        if ctx.serialized_plan_cache_key.is_none()
                            && !matches!(request_context.protocol(), Protocol::Flight | Protocol::FlightSQL) =>
                    {
                        Some((Arc::clone(sql), parameters.clone(), table_allowlist.clone()))
                    }
                    _ => None,
                };
                let (mut plan, mut tracker, mut cache_manager) = match ctx.sql {
                    QueryMethod::Text {
                        sql,
                        parameters,
                        table_allowlist: Some(allowlist),
                        pre_parsed_plan,
                    } => {
                        let raw_cache_key = CacheKey::Query(sql.as_ref(), parameters.as_ref())
                            .as_raw_key(Query::plan_hasher(&ctx.df));
                        let cached_plan_key =
                            Query::shared_plans_cache_key(&ctx.df, sql.as_ref(), &request_context);
                        let plan = if let Some(plan) = pre_parsed_plan {
                            plan
                        } else {
                            Self::ensure_not_cancelled(
                                &query_cancel_token,
                                &query_id_str,
                                &timeout_state,
                            )?;
                            match Self::get_plan(
                                &ctx.df,
                                &session,
                                sql.as_ref(),
                                cached_plan_key.as_ref(),
                                parameters,
                            )
                            .await
                            {
                                Ok(plan) => Box::new(plan),
                                Err(e) => match e {
                                    Error::UnableToExecuteQuery { source } => {
                                        let code = ErrorCode::from(&source);
                                        let snafu_err = Error::UnableToExecuteQuery { source };
                                        if let Some(t) = tracker {
                                            t.finish_with_error(
                                                &request_context,
                                                snafu_err.to_string(),
                                                code,
                                            );
                                        }
                                        return Err(snafu_err);
                                    }
                                    _ => return Err(e),
                                },
                            }
                        };
                        Self::ensure_not_cancelled(
                            &query_cancel_token,
                            &query_id_str,
                            &timeout_state,
                        )?;
                        let plan = Box::new(limit_query_rows(*plan, ctx.fetch)?);
                        let tables_referenced = plan.as_table_refs();
                        if let Some(disallowed_table) = tables_referenced
                            .iter()
                            .find(|&t| !allowlist.table_is_allowed(t))
                        {
                            return Err(Error::TableAccessDisallowed {
                                table: disallowed_table.to_string(),
                            });
                        }

                        (
                            plan,
                            tracker,
                            RequestCacheManager::new(CacheStatus::CacheDisabled, raw_cache_key),
                        )
                    }
                    QueryMethod::Text {
                        sql,
                        parameters,
                        table_allowlist: None,
                        pre_parsed_plan,
                    } => {
                        let plan_or_cached = match results_cache_mode {
                            ResultsCacheMode::Default => {
                                Self::get_plan_or_cached(
                                    &ctx.df,
                                    &session,
                                    Arc::clone(&request_context),
                                    sql.as_ref(),
                                    parameters,
                                    tracker,
                                    pre_parsed_plan,
                                    already_looked_up,
                                    ctx.serialized_plan_cache_key.as_deref(),
                                    ctx.fetch,
                                )
                                .await?
                            }
                            ResultsCacheMode::Bypass => {
                                Self::get_plan_without_results_cache(
                                    &ctx.df,
                                    &session,
                                    &request_context,
                                    sql.as_ref(),
                                    parameters,
                                    tracker,
                                    pre_parsed_plan,
                                    ctx.fetch,
                                )
                                .await?
                            }
                        };
                        match plan_or_cached {
                            PlanOrCached::Plan(plan, tracker, cache_manager) => {
                                Self::ensure_not_cancelled(
                                    &query_cancel_token,
                                    &query_id_str,
                                    &timeout_state,
                                )?;
                                (plan, tracker, cache_manager)
                            }
                            PlanOrCached::Cached { result, tracker } => {
                                return Ok(assemble_cached_query_result(
                                    result,
                                    tracker,
                                    Arc::clone(&request_context),
                                    inner_span.clone(),
                                    CachedHitCancel {
                                        token: query_cancel_token.clone(),
                                        query_id: Arc::clone(&query_id_str),
                                        timeout_state: timeout_state.clone(),
                                        guard: (active_query_guard, timeout_timer_guard),
                                    },
                                ));
                            }
                        }
                    }
                    QueryMethod::Plan(logical_plan) => {
                        // Namespace the results-cache key per principal so a
                        // plan-submitted result is never reused across principals.
                        let cache_namespace = request_context.cache_namespace();
                        let (ns_tag, ns_id) = cache_namespace.hash_inputs();
                        let cache_status = match results_cache_mode {
                            ResultsCacheMode::Default => Query::should_cache_results(
                                &ctx.df,
                                &logical_plan,
                                CacheStatus::CacheMiss,
                            ),
                            ResultsCacheMode::Bypass => CacheStatus::CacheDisabled,
                        };
                        let cache_manager = RequestCacheManager::new(
                            cache_status,
                            CacheKey::LogicalPlan(&logical_plan).as_raw_key_in_namespace(
                                Query::plan_hasher(&ctx.df),
                                ns_tag,
                                ns_id,
                            ),
                        );
                        (logical_plan, None, cache_manager)
                    }
                };

                Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;

                tracker = tracker.map(|t| t.writes(plan_runs_dml(&plan)));

                if let Err(e) = validate_sql_query_operations(&plan, &ctx.df) {
                    let e = find_datafusion_root(e);
                    handle_error!(
                        tracker,
                        &request_context,
                        ErrorCode::QueryPlanningError,
                        e,
                        UnableToExecuteQuery
                    )
                }

                if ctx.read_only
                    && let Err(e) = validate_sql_query_read_only(&plan, Self::read_only_caller(ctx.read_only_for_every_caller, &request_context))
                {
                    let e = find_datafusion_root(e);
                    handle_error!(
                        tracker,
                        &request_context,
                        ErrorCode::QueryPlanningError,
                        e,
                        UnableToExecuteQuery
                    )
                }

                // Proactively invalidate cached query state for tables affected by
                // DML mutations (INSERT, DELETE, UPDATE).
                // - results cache must be cleared so repeated SQL does not replay
                //   pre-mutation answers
                // - plans cache must be cleared so future queries re-resolve table
                //   providers with up-to-date in-memory state.
                if let Some(dml_table) = written_table(&plan)
                    && let Err(e) = ctx
                        .df
                        .caching()
                        .invalidate_for_table(dml_table.clone())
                        .await
                {
                    tracing::warn!(
                        "Failed to invalidate caches for table {dml_table} before DML: {e}",
                    );
                }

                let mut datasets;
                (datasets, tracker) = query_datasets(&ctx.df, &plan, tracker, &inner_span).await;

                // Start the timer for the query execution
                tracker = tracker.map(|mut t| {
                    t.query_execution_duration_timer = Instant::now();
                    t
                });

                // Statement plans (PREPARE, EXECUTE, DEALLOCATE, SET) need special handling
                // They modify session state rather than producing query results, so must be
                // executed through SessionContext::execute_logical_plan() instead of create_physical_plan()
                // [query admission] Bound the number of concurrently-executing
                // query plans — ordinary queries plus DDL/DML and EXECUTE
                // (`runtime.query.max_concurrent_queries`) — so an OLAP burst
                // can't oversubscribe the shared query runtime + memory pool and
                // starve them (the idle-cores-under-load symptom).
                // Acquired AFTER the results-cache check above (a cache hit
                // returned early is never gated) and held — via the cancellation
                // guard attached to the result stream below — until the stream is
                // fully drained or the query is cancelled, so the permit spans the
                // real execution lifetime (the lazy Flight drain and the
                // managed-runtime driver included).
                // No-op when `query_admission_semaphore` is unset (unbounded).
                //
                // Only plans that actually EXECUTE a (potentially heavy) query are
                // gated: ordinary query plans, and `EXECUTE <prepared>` (which runs
                // the prepared query). The other Statement plans — PREPARE,
                // DEALLOCATE, SET — only mutate session state, so they must NOT
                // consume a query permit or block behind the pool under load.
                let plan_executes_query = match &*plan {
                    LogicalPlan::Statement(stmt) => {
                        matches!(stmt, datafusion::logical_expr::Statement::Execute(_))
                    }
                    _ => true,
                };
                let admission_permit: Option<tokio::sync::OwnedSemaphorePermit> =
                    match ctx.df.query_admission_semaphore() {
                        Some(semaphore) if plan_executes_query && !skip_query_admission => {
                            Self::ensure_not_cancelled(
                                &query_cancel_token,
                                &query_id_str,
                                &timeout_state,
                            )?;
                            // Race permit acquisition against cancellation so a query
                            // cancelled WHILE QUEUED for a permit (client disconnect or
                            // `/cancel` under load) aborts promptly instead of blocking
                            // until a permit frees and then still executing. `biased`
                            // polls cancellation first. A closed semaphore (shutdown
                            // only) proceeds ungated rather than failing the query.
                            tokio::select! {
                                biased;
                                () = query_cancel_token.cancelled() => {
                                    return Err(timeout_state.cancellation_error(&query_id_str));
                                }
                                permit = semaphore.acquire_owned() => permit.ok(),
                            }
                        }
                        _ => None,
                    };

                let (res_stream, physical_plan): (
                    SendableRecordBatchStream,
                    Arc<dyn ExecutionPlan>,
                ) = if matches!(&*plan, LogicalPlan::Statement(_)) {
                    // For Statement plans, use SessionContext::execute_logical_plan()
                    // which handles PREPARE/EXECUTE/DEALLOCATE by modifying session state.
                    // Use the session-specific context if available to ensure prepared statements
                    // are scoped to individual sessions.
                    let session_ctx = if let Some(flight_session) =
                        owned_flight_session(&request_context)
                    {
                        tracing::debug!("Statement plan using the request's Flight session");
                        Arc::clone(flight_session.session_context())
                    } else {
                        tracing::debug!(
                            "Statement plan using ad-hoc session (no Flight session, or the session is not owned by this principal)"
                        );
                        Arc::new(SessionContext::new_with_state(with_request_user_views(
                            ctx.df.ctx.state(),
                            &request_context,
                        )))
                    };

                    Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;
                    let dataframe = match session_ctx
                        .execute_logical_plan(plan.as_ref().clone())
                        .await
                    {
                        Ok(df) => df,
                        Err(e) => {
                            let e = find_datafusion_root(e);
                            let error_code = ErrorCode::from(&e);
                            handle_error!(
                                tracker,
                                &request_context,
                                error_code,
                                e,
                                UnableToExecuteQuery
                            )
                        }
                    };

                    let is_execute = matches!(
                        &*plan,
                        LogicalPlan::Statement(datafusion::logical_expr::Statement::Execute(_))
                    );

                    // `EXECUTE` runs the plan stored at `PREPARE`, which was
                    // checked against the catalog and dataset access in force
                    // then. The validators above saw only the `EXECUTE` node,
                    // so the stored plan is checked again here, as a new
                    // query's plan is: access withdrawn since `PREPARE` (a
                    // catalog or dataset reloaded as read-only) applies.
                    if is_execute
                        && let Err(e) = validate_sql_query_operations(
                            dataframe.logical_plan(),
                            &ctx.df,
                        )
                        .and_then(|()| {
                            if ctx.read_only {
                                validate_sql_query_read_only(
                                    dataframe.logical_plan(),
                                    Self::read_only_caller(
                                        ctx.read_only_for_every_caller,
                                        &request_context,
                                    ),
                                )
                            } else {
                                Ok(())
                            }
                        })
                    {
                        let e = find_datafusion_root(e);
                        handle_error!(
                            tracker,
                            &request_context,
                            ErrorCode::QueryPlanningError,
                            e,
                            UnableToExecuteQuery
                        )
                    }

                    Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;
                    if matches!(
                        &*plan,
                        LogicalPlan::Statement(datafusion::logical_expr::Statement::Execute(_))
                    ) {
                        let prepared = dataframe.logical_plan();
                        let writes = plan_runs_dml(prepared);
                        tracker = tracker.map(|t| t.writes(writes));
                        // What the prepared statement may do is decided when it runs:
                        // the access of its tables can have changed since PREPARE.
                        if let Err(e) = validate_sql_query_operations(prepared, &ctx.df) {
                            let e = find_datafusion_root(e);
                            handle_error!(
                                tracker,
                                &request_context,
                                ErrorCode::QueryPlanningError,
                                e,
                                UnableToExecuteQuery
                            )
                        }
                        if let Some(dml_table) = written_table(prepared)
                            && let Err(e) = ctx
                                .df
                                .caching()
                                .invalidate_for_table(dml_table.clone())
                                .await
                        {
                            tracing::warn!(
                                "Failed to invalidate caches for table {dml_table} before DML: {e}",
                            );
                        }
                    }
                    // An EXECUTEd write reads each table as it is now; the DataFrame owns a
                    // copy of the session state, so the session's own state stays unmarked.
                    let dataframe = if plan_writes(dataframe.logical_plan()) {
                        let (mut state, logical) = dataframe.into_parts();
                        state
                            .config_mut()
                            .set_extension(Arc::new(util::session_state::CurrentScanView));
                        datafusion::dataframe::DataFrame::new(state, logical)
                    } else {
                        dataframe
                    };
                    // Create a physical plan from the dataframe and execute it with our own TaskContext
                    // that includes the request context. This ensures BytesProcessedExec has access to it.
                    let df_plan = match dataframe.create_physical_plan().await {
                        Ok(p) => p,
                        Err(e) => {
                            let e = find_datafusion_root(e);
                            let error_code = ErrorCode::from(&e);
                            handle_error!(
                                tracker,
                                &request_context,
                                error_code,
                                e,
                                UnableToExecuteQuery
                            )
                        }
                    };

                    Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;
                    let task_ctx = Arc::new(TaskContext::from(&session));
                    let stream = match execute_stream_preserving_output_order(
                        Arc::clone(&df_plan),
                        task_ctx,
                    ) {
                        Ok(stream) => stream,
                        Err(e) => {
                            let e = find_datafusion_root(e);
                            let error_code = ErrorCode::from(&e);
                            handle_error!(
                                tracker,
                                &request_context,
                                error_code,
                                e,
                                UnableToExecuteQuery
                            )
                        }
                    };
                    (stream, df_plan)
                } else {
                    // For regular plans, use the standard physical plan execution
                    Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;
                    // A write statement reads each table as it is now, so it never
                    // writes from a view older than a commit acknowledged before it.
                    if plan_writes(&plan) {
                        session
                            .config_mut()
                            .set_extension(Arc::new(util::session_state::CurrentScanView));
                    }
                    let engine = ctx.df.accelerator_engine.as_deref();
                    let mut template_attempted = false;
                    let template = ctx.df.federated_template_plan(&session, &request_context, &plan, &mut template_attempted).await;
                    let mut point_lookup = super::point_lookup::is_point_lookup(&plan);
                    let planned = match template {
                        Some(physical_plan) => super::check_scanned_schemas(&plan, engine)
                            .map(|()| physical_plan)
                            .map_err(|source| super::point_lookup::PlanningError::Physical { source }),
                        None => super::point_lookup::create_physical_plan_by_phase(&mut session, &plan, point_lookup, engine).await,
                    };
                    let planned = match planned {
                        Err(error)
                            if !template_attempted
                                && let Some((sql, parameters, allowlist)) = replan_text
                                && match &error {
                                    super::point_lookup::PlanningError::Logical { .. } => !super::plan_matches_current_scans(&plan, engine),
                                    super::point_lookup::PlanningError::NativeScan { .. } => true,
                                    super::point_lookup::PlanningError::Physical { .. } => false,
                                }
                                && safe_to_reoptimize(&plan)
                                && simple_read_sql(&session, &sql) =>
                        {
                            Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;
                            let origin = if let super::point_lookup::PlanningError::NativeScan { origin, .. } = &error {
                                Some(Arc::clone(origin))
                            } else {
                                None
                            };
                            let original = error.into_inner();
                            let fresh = match Self::get_plan(&ctx.df, &session, &sql, None, parameters)
                                .await
                                .and_then(|fresh| limit_query_rows(fresh, ctx.fetch))
                            {
                                Ok(fresh) => fresh,
                                Err(error) => {
                                    let code = match &error {
                                        Error::UnableToExecuteQuery { source } | Error::BindingParameters { source } => ErrorCode::from(source),
                                        _ => ErrorCode::QueryPlanningError,
                                    };
                                    if let Some(t) = tracker {
                                        t.finish_with_error(&request_context, error.to_string(), code);
                                    }
                                    return Err(error);
                                }
                            };
                            if safe_to_reoptimize(&fresh) && super::plan_matches_current_scans(&fresh, engine)
                                && origin.as_ref().is_none_or(|provider| fresh_scan_matches(&fresh, provider, scan_schema_change(&original)))
                            {
                                if let Some(allowlist) = allowlist
                                    && let Some(table) = fresh.as_table_refs().iter().find(|t| !allowlist.table_is_allowed(t))
                                {
                                    let error = Error::TableAccessDisallowed { table: table.to_string() };
                                    if let Some(t) = tracker {
                                        t.finish_with_error(&request_context, error.to_string(), ErrorCode::QueryPlanningError);
                                    }
                                    return Err(error);
                                }
                                if let Err(error) = validate_sql_query_operations(&fresh, &ctx.df)
                                    .and_then(|()| validate_sql_query_read_only(&fresh, Self::read_only_caller(ctx.read_only_for_every_caller, &request_context)))
                                {
                                    handle_error!(tracker, &request_context, ErrorCode::QueryPlanningError, error, UnableToExecuteQuery)
                                }
                                *plan = fresh;
                                (datasets, tracker) = query_datasets(&ctx.df, &plan, tracker, &inner_span).await;
                                // The original lookup and key describe the old schema.
                                cache_manager.cache_status = CacheStatus::CacheDisabled;
                                point_lookup = super::point_lookup::is_point_lookup(&plan);
                                Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;
                                super::point_lookup::create_physical_plan(&mut session, &plan, point_lookup, engine).await
                            } else {
                                Err(original)
                            }
                        }
                        result => result.map_err(super::point_lookup::PlanningError::into_inner),
                    };
                    let mut physical_plan = match planned {
                        Ok(stream) => stream,
                        Err(e) => {
                            let e = find_datafusion_root(e);
                            let error_code = ErrorCode::from(&e);
                            handle_error!(
                                tracker,
                                &request_context,
                                error_code,
                                e,
                                UnableToExecuteQuery
                            )
                        }
                    };

                    // Only clone SessionState when adaptive Flight batch sizing
                    // rebuilds the physical plan; otherwise TaskContext can borrow
                    // the existing session.
                    let task_ctx = if let Some(batch_size) =
                        Self::adaptive_flight_batch_size(&session, &request_context, &physical_plan)
                    {
                        Self::ensure_not_cancelled(
                            &query_cancel_token,
                            &query_id_str,
                            &timeout_state,
                        )?;
                        let mut adaptive_session =
                            Self::session_with_batch_size(&session, batch_size);
                        physical_plan = match super::point_lookup::create_physical_plan(
                            &mut adaptive_session,
                            &plan,
                            point_lookup,
                            engine,
                        )
                        .await
                        {
                            Ok(stream) => stream,
                            Err(e) => {
                                let e = find_datafusion_root(e);
                                let error_code = ErrorCode::from(&e);
                                handle_error!(
                                    tracker,
                                    &request_context,
                                    error_code,
                                    e,
                                    UnableToExecuteQuery
                                )
                            }
                        };
                        Arc::new(TaskContext::from(&adaptive_session))
                    } else {
                        Arc::new(TaskContext::from(&session))
                    };

                    Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;

                    let stream = match execute_stream_preserving_output_order(
                        Arc::clone(&physical_plan),
                        task_ctx,
                    ) {
                        Ok(stream) => stream,
                        Err(e) => {
                            let e = find_datafusion_root(e);
                            let error_code = ErrorCode::from(&e);
                            handle_error!(
                                tracker,
                                &request_context,
                                error_code,
                                e,
                                UnableToExecuteQuery
                            )
                        }
                    };
                    Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;
                    (stream, physical_plan)
                };

                Self::ensure_not_cancelled(&query_cancel_token, &query_id_str, &timeout_state)?;

                // Skip schema verification for Statement plans (PREPARE/EXECUTE/DEALLOCATE),
                // DDL plans (CREATE TABLE/DROP TABLE), DML Delete/Update plans, and Spice
                // DML extension nodes, as their logical plan schema may differ from the
                // actual execution result (DDL/DML plans may be rewritten by analyzer rules
                // into extension nodes with different output schemas).
                let res_stream =
                    if !matches!(&*plan, LogicalPlan::Statement(_) | LogicalPlan::Ddl(_))
                        && !matches!(
                            &*plan,
                            LogicalPlan::Dml(dml)
                                if matches!(
                                    &dml.op,
                                    datafusion::logical_expr::WriteOp::Delete
                                        | datafusion::logical_expr::WriteOp::Update
                                )
                        )
                        && !is_dml_extension(&plan)
                    {
                        let plan_schema = Arc::clone(plan.schema().inner());
                        let res_schema = res_stream.schema();

                        if let Err(e) = verify_schema(plan_schema.fields(), res_schema.fields()) {
                            handle_error!(
                                tracker,
                                &request_context,
                                ErrorCode::InternalError,
                                e,
                                SchemaMismatch
                            )
                        }
                        // The AggregateStatistics physical optimizer may replace an
                        // AggregateExec with a ProjectionExec containing a literal
                        // value, which changes the output nullability (literals report
                        // nullable = value.is_null()).  Reconcile the execution result
                        // schema with the logical plan schema so downstream consumers
                        // (e.g. FlightSQL GetFlightInfo vs DoGet) see consistent
                        // nullability.
                        reconcile_stream_nullability(res_stream, &plan_schema)
                    } else {
                        res_stream
                    };

                let final_stream = if cache_manager.should_cache_results() {
                    if ctx.runtime_binding == QueryRuntimeBinding::QueryRuntime {
                        ctx.df.observe_results_cache_warmup_plan(
                            &plan,
                            &request_context.cache_namespace(),
                        );
                    }
                    Self::wrap_stream_with_cache(
                        &ctx.df,
                        res_stream,
                        cache_manager.raw_cache_key,
                        datasets,
                        started_at,
                        Arc::clone(&physical_plan),
                    )
                } else {
                    res_stream
                };

                let physical_plan_for_result = Arc::clone(&physical_plan);
                let final_stream = attach_physical_plan_metrics_to_stream(
                    final_stream,
                    physical_plan,
                    Arc::clone(&request_context),
                    inner_span.clone(),
                    plan_capture_context(
                        &ctx.df,
                        Arc::clone(&sql_preview),
                        query_start,
                        plan.as_ref(),
                    ),
                );

                let final_stream = attach_query_active_guard_to_stream(
                    final_stream,
                    &request_context,
                    inner_span.clone(),
                );

                // Wrap with cancellation observation so that cancelling the
                // query (via HTTP `/v1/sql/{id}/cancel`, the custom Flight
                // `CancelQuery` action, or client disconnect) terminates the
                // stream with a clear error. The active-query registry guard is held by the
                // wrapped stream so deregistration occurs on drop.
                let final_stream = attach_cancellation_to_stream(
                    final_stream,
                    query_cancel_token.clone(),
                    Arc::clone(&query_id_str),
                    timeout_state.clone(),
                    // Bundle the admission permit and the timeout-timer guard
                    // with the active-query guard so ALL release exactly when
                    // the result stream is fully drained (completion, error, or
                    // cancellation) — the permit thus spans the query's true
                    // lifetime, not merely until `run` returns (Flight drains
                    // the stream lazily; the managed runtime drives it on a
                    // separate task), and the timeout timer is disarmed at the
                    // same moment. A cancelled query releases them at once, also
                    // while nothing polls its stream.
                    (active_query_guard, admission_permit, timeout_timer_guard),
                );

                Ok(QueryResult::new(
                    attach_query_tracker_to_stream(
                        inner_span,
                        Arc::clone(&request_context),
                        tracker,
                        final_stream,
                    ),
                    cache_manager.cache_status,
                )
                .with_physical_plan(physical_plan_for_result))
            }
            .instrument(span.clone())
            .instrument(trace_span.clone());

        // Keep this large async block out of callers' state machines. This
        // preserves the concrete future type, avoiding dynamic dispatch while
        // still moving the state machine itself to the heap.
        //
        // Planning can wait on a remote source (catalog lookups, file listings,
        // table metadata), so race it against cancellation: a stalled source
        // fails the query at `runtime.query.timeout` or on `/cancel`. A plan
        // that is ready wins, and its stream observes cancellation itself.
        let query_result = tokio::select! {
            biased;
            result = Box::pin(query_result) => result,
            () = query_cancel_token.cancelled() => {
                let error = timeout_state.cancellation_error(&query_id_str);
                if let Some(tracker) = tracker_on_cancel {
                    let _trace = trace_span.enter();
                    let _task = span.enter();
                    tracker.finish_with_error(
                        &request_context,
                        error.to_string(),
                        ErrorCode::QueryExecutionError,
                    );
                }
                Err(error)
            }
        };

        match query_result {
            Ok(result) => {
                // The result stream outlives this call — Flight drains it
                // lazily, the managed runtime drives it on another task — and a
                // query fails mid-stream as readily as during planning, so the
                // trace id has to travel with the stream, not just the future
                // that produced it.
                Ok(instrument_query_result(result, trace_span))
            }
            Err(e) => {
                // A source may finish planning with a transport error as its
                // deadline expires, before the timer task gets a turn.
                timeout_state.cancel_if_expired(&query_cancel_token);
                let error = if timeout_state.has_fired() {
                    timeout_state.cancellation_error(&query_id_str)
                } else {
                    e
                };
                tracing::error!(target: "task_history", parent: &span, "{error}");
                Err(error)
            }
        }
    }

    pub fn from_logical_plan(df: &Arc<DataFusion>, plan: LogicalPlan) -> Self {
        Self {
            serialized_plan_cache_key: None,
            planning_session: None,
            df: Arc::clone(df),
            sql: QueryMethod::Plan(Box::new(plan)),
            tracker: None,
            query_id: builder::new_query_id(),
            cancellation_token: None,
            read_only: false,
            read_only_for_every_caller: false,
            results_cache_mode: ResultsCacheMode::default(),
            runtime_binding: QueryRuntimeBinding::QueryRuntime,
            fetch: None,
        }
    }

    #[must_use]
    pub fn display_sql(&self) -> String {
        format!("{}", self.sql)
    }

    pub fn finish_with_error(
        self,
        request_context: &RequestContext,
        error_message: String,
        error_code: ErrorCode,
    ) {
        if let Some(t) = self.tracker {
            t.finish_with_error(request_context, error_message, error_code);
        }
    }

    /// Return the schema for the data and (possibly) the parameters of a [`Query`].
    pub async fn get_schema(self) -> Result<(Schema, Option<Schema>), DataFusionError> {
        let request_context = RequestContext::current(AsyncMarker::new().await);

        // Same ownership check as `get_session_state`: a leaked
        // `x-session-id` must not resolve EXECUTE against another
        // principal's prepared statements.
        let session_ctx = match owned_flight_session(&request_context) {
            Some(flight_session) => Arc::clone(flight_session.session_context()),
            None => Arc::clone(&self.df.ctx),
        };

        let plan = match self.sql {
            QueryMethod::Plan(ref plan)
            | QueryMethod::Text {
                pre_parsed_plan: Some(ref plan),
                ..
            } => plan.clone(),
            QueryMethod::Text {
                ref sql,
                ref parameters,
                ..
            } => {
                // Looked up under the key `get_plan_or_cached` plans under, so a
                // statement whose schema is advertised here is not planned again
                // when it runs, and one that has already run is not planned again
                // to advertise it. The session state is only copied to plan.
                // A Flight session's plans stay off this shared cache: they
                // depend on that session's prepared statements and catalog
                // snapshot, and caching them under the principal namespace
                // would let `GetFlightInfo` advertise another session's schema.
                let cached_plan_key = Self::shared_plans_cache_key(&self.df, sql, &request_context);
                let cached_plan = match cached_plan_key.as_ref() {
                    Some(key) => match self.df.plans_cache_provider() {
                        Some(plans) => {
                            plans
                                .get_raw_key_validated(
                                    &key.as_u64(),
                                    &crate::datafusion::plan_matches_scanned_tables,
                                )
                                .await
                        }
                        None => None,
                    },
                    None => None,
                };
                let planned = match cached_plan {
                    Some(plan) => Ok(std::sync::Arc::unwrap_or_clone(plan)),
                    None => {
                        self.df
                            .get_or_create_logical_plan(
                                &session_ctx.state(),
                                cached_plan_key.as_ref(),
                                sql,
                                parameters.as_ref(),
                            )
                            .await
                    }
                };
                match planned {
                    Ok(plan) => Box::new(plan),
                    Err(e) => {
                        let e = find_datafusion_root(e);
                        self.handle_schema_error(&request_context, &e);
                        return Err(e);
                    }
                }
            }
        };

        // Bind any supplied parameter values the same way execution does, so the
        // advertised schema matches the streamed one: a bound `$1` becomes a
        // typed, non-null literal (e.g. `SELECT $1` is `Int64 NOT NULL`, not a
        // nullable `Null`).
        let plan = match &self.sql {
            QueryMethod::Text {
                parameters: Some(parameters),
                ..
            } => match plan.with_param_values(parameters.clone()) {
                Ok(bound) => Box::new(bound),
                Err(e) => {
                    let e = find_datafusion_root(e);
                    self.handle_schema_error(&request_context, &e);
                    return Err(e);
                }
            },
            _ => plan,
        };

        // Verify the plan against the restricted options
        if let Err(e) = validate_sql_query_operations(&plan, &self.df) {
            let e = find_datafusion_root(e);
            self.handle_schema_error(&request_context, &e);
            return Err(e);
        }
        if self.read_only
            && let Err(e) = validate_sql_query_read_only(
                &plan,
                Self::read_only_caller(self.read_only_for_every_caller, &request_context),
            )
        {
            let e = find_datafusion_root(e);
            self.handle_schema_error(&request_context, &e);
            return Err(e);
        }

        // Advertise the schema after the analyzer has applied type coercion,
        // but before logical optimizer rules run. Execution also analyzes the
        // plan before planning, so using the raw logical schema here can make
        // FlightSQL GetFlightInfo disagree with DoGet for expressions such as
        // `CASE WHEN ... THEN decimal_col ELSE 0 END`.
        //
        // Analyzed against the session's state in place: the analyzer reads only
        // its configuration, and copying the state copies every registered
        // function. Nothing is awaited while the state is read.
        let analyzed_plan = {
            let state = session_ctx.state_ref();
            let state = state.read();
            state
                .analyzer()
                .execute_and_check(*plan, state.config_options(), |_, _| {})
        };
        let analyzed_plan = match analyzed_plan {
            Ok(plan) => plan,
            Err(e) => {
                let e = find_datafusion_root(e);
                self.handle_schema_error(&request_context, &e);
                return Err(e);
            }
        };

        let dataset_schema = analyzed_plan.schema().as_arrow().clone();
        let parameter_schema = parameter_schema_for_plan(&analyzed_plan)?;

        Ok((dataset_schema, parameter_schema))
    }

    fn handle_schema_error(self, request_context: &RequestContext, e: &DataFusionError) {
        // If there is an error getting the schema, we still want to track it in task history
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "sql_query", input = %self.sql, runtime_query = false);
        let trace_span = correlation::begin_task_trace(&span, request_context);
        let error_code = ErrorCode::from(e);
        let _trace = trace_span.enter();
        let _task = span.enter();
        self.finish_with_error(request_context, e.to_string(), error_code);
    }
}

fn parameter_schema_for_plan(plan: &LogicalPlan) -> Result<Option<Schema>, DataFusionError> {
    let mut parameters: Vec<(String, arrow_schema::DataType)> = plan
        .get_parameter_types()?
        .into_iter()
        .map(|(name, dt)| {
            // If cannot determine datatype, we are assuming UInt64.
            // This occurs for LIMIT/OFFSET parameters such as for:
            // ```sql
            // SELECT * FROM table LIMIT $1
            // ```
            // The plan types such an operand as Int64, but type coercion has already
            // cast it to Int64 by the time this runs, and the cast is what is left
            // here in place of the placeholder itself. Other cases are not known.
            (name, dt.unwrap_or(arrow_schema::DataType::UInt64))
        })
        .collect();

    // Sort parameters by their numeric value to ensure correct ordering
    // For example, $1, $2, ..., $9, $10, $11 instead of $1, $10, $11, $2, ...
    parameters.sort_by(|a, b| {
        let parse_param_num =
            |param_name: &str| -> Option<u32> { param_name.strip_prefix('$')?.parse().ok() };

        let a_num = parse_param_num(&a.0);
        let b_num = parse_param_num(&b.0);

        match (a_num, b_num) {
            (Some(a), Some(b)) => a.cmp(&b),
            (Some(_), None) => std::cmp::Ordering::Less, // numeric params come before non-numeric
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => a.0.cmp(&b.0), // fallback to lexicographic for non-numeric params
        }
    });

    let maybe_schema = if parameters.is_empty() {
        None
    } else {
        let mut builder = SchemaBuilder::new();
        for (name, typ) in parameters {
            builder.push(Field::new(name, typ, false));
        }
        Some(builder.finish())
    };

    Ok(maybe_schema)
}

/// Collapses the control characters in a query error message so it logs as a
/// single record.
///
/// A memory-pool refusal spreads its top-consumer breakdown over several lines,
/// and a record that breaks mid-message is one a log collector cannot group or
/// alert on. Every control character is replaced rather than dropped, so
/// offsets into the logged line still match the message the response carries.
/// Only the logged copy is collapsed — the body keeps what the engine wrote —
/// and a message with nothing to collapse is borrowed, so the common path does
/// not allocate.
pub fn single_line(message: &str) -> Cow<'_, str> {
    if message.contains(char::is_control) {
        Cow::Owned(
            message
                .chars()
                .map(|c| if c.is_control() { ' ' } else { c })
                .collect(),
        )
    } else {
        Cow::Borrowed(message)
    }
}

// DataFusion's spill writer currently reports its own budget refusal as an
// untyped I/O error. Match only that diagnostic, never a filesystem failure.
const SPILL_LIMIT: &str = "The shared spill limit of ";
const DATAFUSION_SPILL_LIMIT: &str =
    "The used disk space during the spilling process has exceeded the allowable limit of ";

fn stream_error(error: DataFusionError) -> DataFusionError {
    let error = find_datafusion_root(error);
    let io = match error.find_root() {
        DataFusionError::ArrowError(source, _) => match source.as_ref() {
            arrow_schema::ArrowError::IoError(_, io) => io,
            _ => return error,
        },
        DataFusionError::IoError(io) => io,
        _ => return error,
    };
    if let Some((limit, _)) = io
        .to_string()
        .strip_prefix(DATAFUSION_SPILL_LIMIT)
        .and_then(|message| message.split_once(". Please try increasing the config"))
    {
        return DataFusionError::ResourcesExhausted(format!(
            "{SPILL_LIMIT}{limit} was reached. Process fewer rows per query or retry after other spills finish."
        ));
    }
    error
}

/// The `err_code` a failure raised while batches are being polled is recorded
/// under.
///
/// A memory-pool refusal is characteristically mid-stream — an operator grows
/// its reservation as batches arrive — so this site has to name it, or capacity
/// never appears in a `query_failures{err_code}` breakdown. Everything else
/// stays `QueryExecutionError`: the stream is executing, and `ErrorCode::from`
/// would put Arrow, IO and Parquet failures under `InternalError`, which reads
/// as a runtime bug rather than a data-plane one.
fn stream_error_code(error: &DataFusionError) -> ErrorCode {
    match ErrorCode::from(error) {
        ErrorCode::ResourcesExhausted => ErrorCode::ResourcesExhausted,
        _ => ErrorCode::QueryExecutionError,
    }
}

#[must_use]
/// Attaches a query tracker to a stream of record batches.
///
/// Processes a stream of record batches, updating the query tracker
/// with the number of records/bytes returned and saving query details at the end.
///
/// Note: If an error occurs during stream processing, the query tracker
/// is finalized with error details, and further streaming is terminated.
fn attach_query_tracker_to_stream(
    span: Span,
    request_context: Arc<RequestContext>,
    tracker: Option<QueryTracker>,
    stream: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    let Some(tracker) = tracker else {
        return stream;
    };

    let schema = stream.schema();
    let updated_stream = query_tracker_stream(
        span.clone(),
        request_context,
        tracker,
        stream,
        Arc::clone(&schema),
    );
    // `QueryTrackerStream` is `Unpin`, so `RecordBatchStreamAdapter` can
    // pin-project it directly — no inner `Box::pin`.
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        updated_stream.instrument(span),
    ))
}

/// Batch view used by [`QueryTrackerStream`] for owned and Arc-shared items.
trait QueryTrackerBatch {
    fn as_record_batch(&self) -> &RecordBatch;
}

impl QueryTrackerBatch for RecordBatch {
    fn as_record_batch(&self) -> &RecordBatch {
        self
    }
}

impl QueryTrackerBatch for Arc<RecordBatch> {
    fn as_record_batch(&self) -> &RecordBatch {
        self.as_ref()
    }
}

/// Manual tracker wrapper so owned and cached-raw hits share one poll loop.
/// Avoids `stream!` on the cached-raw path (rust-analyzer / debug cost).
struct QueryTrackerStream<S> {
    stream: S,
    tracker: Option<QueryTracker>,
    request_context: Arc<RequestContext>,
    schema: arrow::datatypes::SchemaRef,
    inner_span: Span,
    num_records: u64,
    num_output_bytes: u64,
    capture_task_history: bool,
    captured_output: Cow<'static, str>,
    finished: bool,
}

fn query_tracker_stream<S, I>(
    span: Span,
    request_context: Arc<RequestContext>,
    tracker: QueryTracker,
    stream: S,
    schema: arrow::datatypes::SchemaRef,
) -> QueryTrackerStream<S>
where
    S: Stream<Item = Result<I, DataFusionError>> + Unpin,
    I: QueryTrackerBatch,
{
    let capture_task_history = tracker.task_history_enabled && tracker.captured_output_enabled;
    QueryTrackerStream {
        stream,
        tracker: Some(tracker),
        request_context,
        schema,
        inner_span: span,
        num_records: 0,
        num_output_bytes: 0,
        capture_task_history,
        captured_output: Cow::Borrowed("[]"),
        finished: false,
    }
}

impl<S, I> Stream for QueryTrackerStream<S>
where
    S: Stream<Item = Result<I, DataFusionError>> + Unpin,
    I: QueryTrackerBatch,
{
    type Item = Result<I, DataFusionError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }
        match Pin::new(&mut this.stream).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.finished = true;
                if let Some(tracker) = this.tracker.take() {
                    finish_returned_output(
                        &this.request_context,
                        tracker,
                        Arc::clone(&this.schema),
                        this.num_records,
                        this.num_output_bytes,
                        &this.captured_output,
                    );
                }
                Poll::Ready(None)
            }
            Poll::Ready(Some(item)) => {
                let item = item.map_err(stream_error);
                match &item {
                    Ok(batch) => {
                        let record_batch = batch.as_record_batch();
                        if this.capture_task_history && this.num_records == 0 {
                            this.captured_output = output_preview(record_batch);
                        }
                        this.num_output_bytes += record_batch.get_array_memory_size() as u64;
                        this.num_records += record_batch.num_rows() as u64;
                        Poll::Ready(Some(item))
                    }
                    Err(e) => {
                        this.finished = true;
                        if let Some(tracker) = this.tracker.take() {
                            tracker
                                .schema(Arc::clone(&this.schema))
                                .rows_produced(this.num_records)
                                .finish_with_error(
                                    &this.request_context,
                                    e.to_string(),
                                    stream_error_code(e),
                                );
                        }
                        if this.capture_task_history {
                            tracing::error!(target: "task_history", parent: &this.inner_span, "{e}");
                        }
                        Poll::Ready(Some(item))
                    }
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.finished {
            (0, Some(0))
        } else {
            self.stream.size_hint()
        }
    }
}

/// A result stream dropped before its end, such as by a client that disconnects,
/// is a cancelled query: record it as one rather than letting its task-history
/// span close as a success.
impl<S> Drop for QueryTrackerStream<S> {
    fn drop(&mut self) {
        let Some(tracker) = self.tracker.take() else {
            return;
        };
        // The query's task-history row collects only events inside its span,
        // and a stream can be dropped outside it.
        let _span = self.inner_span.enter();
        tracker
            .schema(Arc::clone(&self.schema))
            .rows_produced(self.num_records)
            .finish_with_error(
                &self.request_context,
                "Query was cancelled before its results were fully read".to_string(),
                ErrorCode::QueryExecutionError,
            );
    }
}

/// The task-history preview of a result batch: its first rows, as JSON.
fn output_preview(batch: &RecordBatch) -> Cow<'static, str> {
    Cow::Owned(write_to_json_string(&[batch.slice(0, batch.num_rows().min(3))]).unwrap_or_default())
}

/// Records the rows and bytes a query returned and finishes its tracker after
/// the result stream has been consumed.
fn finish_returned_output(
    request_context: &RequestContext,
    tracker: QueryTracker,
    schema: arrow::datatypes::SchemaRef,
    num_records: u64,
    num_output_bytes: u64,
    captured_output: &str,
) {
    let dims = request_context.to_dimensions();
    runtime_metrics::telemetry::track_bytes_returned(num_output_bytes, &dims);
    runtime_metrics::telemetry::track_rows_returned(num_records, &dims);

    tracker
        .schema(schema)
        .rows_produced(num_records)
        .finish_with_dimensions(request_context, captured_output, dims);
}

/// This guard guarantees:
///  * If we incremented nested query count, we will decrement. And vice versa.
///  * A request that goes from idle to busy increments the active query count
///    exactly once, and decrements it exactly once when it goes back to idle.
///  * Active query count decrement will be called with the same dimensions as increment.
///
/// The increment and the decrement are taken from the two *edges* of the
/// request's query count — idle to busy, and busy back to idle — rather than
/// from a flag remembered on the guard that saw the first edge. Independent
/// queries can share one request context and overlap (a search fans out one
/// query per table and per embedding column; NSQL samples datasets with
/// `buffer_unordered`, which yields in completion order), so the guard that
/// opened the request is not guaranteed to be the one that closes it. Anchoring
/// the release on that guard instead of on the edge fails whichever way it is
/// written: releasing only when it is *also* the last one out strands the
/// decrement every time it is not, and releasing unconditionally fires it while
/// siblings are still running.
///
/// Each guard keeps the dimensions it was built with, which pins the pair for
/// a request that runs one query at a time. Across overlapping queries the two
/// edges can land on different guards, and those agree because
/// `to_protocol_dimensions` interns one `'static` slice per `Protocol` and the
/// only writer of a context's protocol is `set_flightsql_protocol`, which every
/// `FlightSQL` handler calls before it runs a query.
pub struct QueryActiveGuard {
    request_context: Arc<RequestContext>,
    dimensions: &'static [KeyValue],
}

impl QueryActiveGuard {
    pub fn new(request_context: Arc<RequestContext>) -> Self {
        let dimensions = request_context.to_protocol_dimensions();

        if request_context.entered_top_level_query() {
            runtime_metrics::telemetry::inc_query_active_count(dimensions);
        }

        Self {
            request_context,
            dimensions,
        }
    }
}

impl Drop for QueryActiveGuard {
    fn drop(&mut self) {
        if self.request_context.exited_top_level_query() {
            runtime_metrics::telemetry::dec_query_active_count(self.dimensions);
        }
    }
}

fn attach_query_active_guard_to_stream(
    stream: SendableRecordBatchStream,
    request_context: &Arc<RequestContext>,
    span: Span,
) -> SendableRecordBatchStream {
    let schema = stream.schema();

    let guard = QueryActiveGuard::new(Arc::clone(request_context));

    let updated_stream =
        futures::stream::unfold((stream, guard), |(mut stream, guard)| async move {
            stream
                .next()
                .await
                .map(|batch_result| (batch_result, (stream, guard)))
        });

    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        Box::pin(updated_stream.instrument(span)),
    ))
}

/// Enters `span` for every poll of a result stream, so records emitted while
/// batches are produced are attributed to the query that asked for them.
pub(crate) fn instrument_record_batch_stream(
    stream: SendableRecordBatchStream,
    span: Span,
) -> SendableRecordBatchStream {
    // `RecordBatchStreamAdapter` pin-projects its stream, so no inner `Box::pin`
    // is needed — one fewer allocation and one fewer virtual call per poll.
    let schema = stream.schema();
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        stream.instrument(span),
    ))
}

/// [`instrument_record_batch_stream`] applied to a whole [`QueryResult`].
fn instrument_query_result(query_result: QueryResult, span: Span) -> QueryResult {
    query_result
        .map_cached_raw(|stream| Box::pin(stream.instrument(span.clone())))
        .map_data(|data| instrument_record_batch_stream(data, span))
}

fn attach_cancellation_to_query_result<G>(
    query_result: QueryResult,
    cancellation_token: tokio_util::sync::CancellationToken,
    query_id: Arc<str>,
    timeout_state: QueryTimeoutState,
    guard: G,
) -> QueryResult
where
    G: Send + 'static,
{
    if query_result.has_cached_raw() {
        query_result.map_cached_raw(|stream| {
            attach_cancellation_to_item_stream(
                stream,
                cancellation_token,
                query_id,
                timeout_state,
                guard,
            )
        })
    } else {
        query_result.map_data(|data| {
            attach_cancellation_to_stream(data, cancellation_token, query_id, timeout_state, guard)
        })
    }
}

/// Cancellation attachment for a served cache hit. Kept together so
/// `assemble_cached_query_result` stays under the argument limit while
/// still wrapping source → cancellation → tracker in one place.
struct CachedHitCancel<G> {
    token: tokio_util::sync::CancellationToken,
    query_id: Arc<str>,
    timeout_state: QueryTimeoutState,
    guard: G,
}

/// A served cache hit: source → cancellation → tracker, matching the
/// planned path. A cancel after the batches are ready is then an error
/// the tracker finishes, instead of dropping an unpolled tracked stream.
fn assemble_cached_query_result<G>(
    query_result: QueryResult,
    tracker: Option<QueryTracker>,
    request_context: Arc<RequestContext>,
    span: Span,
    cancel: CachedHitCancel<G>,
) -> QueryResult
where
    G: Send + 'static,
{
    let schema = query_result.cached_schema();
    let query_result = attach_cancellation_to_query_result(
        query_result,
        cancel.token,
        cancel.query_id,
        cancel.timeout_state,
        cancel.guard,
    );
    if let Some(schema) = schema {
        query_result.map_cached_raw(|stream| {
            attach_query_tracker_to_cached_raw(span, request_context, tracker, stream, &schema)
        })
    } else {
        query_result
            .map_data(|data| attach_query_tracker_to_stream(span, request_context, tracker, data))
    }
}

/// Wraps a record batch stream so that cancellation via the supplied
/// [`CancellationToken`] yields a single [`DataFusionError::External`] wrapping
/// [`Error::QueryCancelled`] — or [`Error::QueryTimedOut`] when the
/// `runtime.query.timeout` timer fired the token — and terminates the stream.
///
/// Using these dedicated variants lets downstream callers (HTTP status
/// mapping, Flight status mapping, metrics) distinguish cancellation and
/// timeout from other query failures via [`is_cancellation_error`] /
/// [`is_timeout_error`] or an [`std::error::Error::downcast_ref`] on the
/// external error source.
///
/// The wrapper also keeps ownership of any `guard` (typically an
/// [`ActiveQueryGuard`]) so that the query's registry entry is removed when the
/// stream is dropped, whether it completes, errors, or is cancelled.
fn attach_cancellation_to_stream<G>(
    stream: SendableRecordBatchStream,
    cancellation_token: tokio_util::sync::CancellationToken,
    query_id: Arc<str>,
    timeout_state: QueryTimeoutState,
    guard: G,
) -> SendableRecordBatchStream
where
    G: Send + 'static,
{
    let schema = stream.schema();
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        attach_cancellation_to_item_stream(
            stream,
            cancellation_token,
            query_id,
            timeout_state,
            guard,
        ),
    ))
}

fn attach_cancellation_to_item_stream<S, I, G>(
    stream: S,
    cancellation_token: tokio_util::sync::CancellationToken,
    query_id: Arc<str>,
    timeout_state: QueryTimeoutState,
    guard: G,
) -> Pin<Box<dyn Stream<Item = Result<I, DataFusionError>> + Send>>
where
    S: Stream<Item = Result<I, DataFusionError>> + Send + Unpin + 'static,
    I: Send + 'static,
    G: Send + 'static,
{
    /// The query's stream and guard. The stream is polled in place, and a
    /// watcher task empties the slot as soon as the query is cancelled (it waits
    /// for a poll in progress without holding a thread), so a
    /// cancelled query stops and releases its plan, the memory the plan holds,
    /// its admission permit and its registry entry also while nothing polls this
    /// stream: a consumer that stops reading, such as a client that keeps its
    /// connection open or a driver task blocked on a full channel, does not keep
    /// them. Output this stream already returned stays with the consumer until
    /// it is read or dropped.
    type Slot<S, G> = Arc<tokio::sync::Mutex<Option<(S, G)>>>;

    struct Cancellable<S, G> {
        slot: Slot<S, G>,
        token: tokio_util::sync::CancellationToken,
        /// Wakes a consumer that waits on the stream when the query is cancelled.
        on_cancel: Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>,
        query_id: Arc<str>,
        timeout: QueryTimeoutState,
        ended: bool,
        /// Dropped when the stream ends, which ends the watcher.
        watching: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl<S, G> Cancellable<S, G> {
        /// Ends the stream and releases the query's resources. A locked slot
        /// means the watcher is releasing them.
        fn end(&mut self) {
            self.ended = true;
            self.watching = None;
            let query = self.slot.try_lock().ok().and_then(|mut slot| slot.take());
            drop(query);
        }

        /// Ends the stream with its cancellation error.
        fn cancelled<I>(&mut self) -> Poll<Option<Result<I, DataFusionError>>> {
            self.end();
            Poll::Ready(Some(Err(DataFusionError::External(Box::new(
                self.timeout.cancellation_error(&self.query_id),
            )))))
        }
    }

    impl<S, I, G> Stream for Cancellable<S, G>
    where
        S: Stream<Item = Result<I, DataFusionError>> + Unpin,
    {
        type Item = Result<I, DataFusionError>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.get_mut();
            if this.ended {
                return Poll::Ready(None);
            }
            this.timeout.cancel_if_expired(&this.token);
            if this.token.is_cancelled() {
                return this.cancelled();
            }
            // Only the watcher locks the slot from outside, after the query is
            // cancelled: a locked slot means it is releasing the query, an empty
            // slot that it has released it.
            let next = this.slot.try_lock().ok().and_then(|mut slot| {
                slot.as_mut()
                    .map(|(stream, _guard)| stream.poll_next_unpin(cx))
            });
            let Some(next) = next else {
                return this.cancelled();
            };
            match next {
                Poll::Pending => {
                    if this.on_cancel.as_mut().poll(cx).is_ready() {
                        return this.cancelled();
                    }
                    Poll::Pending
                }
                Poll::Ready(item) => {
                    this.timeout.cancel_if_expired(&this.token);
                    if this.token.is_cancelled() {
                        return this.cancelled();
                    }
                    if item.is_none() {
                        this.end();
                    }
                    Poll::Ready(item)
                }
            }
        }
    }

    let slot: Slot<S, G> = Arc::new(tokio::sync::Mutex::new(Some((stream, guard))));
    let (watching, unwatched) = tokio::sync::oneshot::channel::<()>();
    let watched = Arc::downgrade(&slot);
    let watch_token = cancellation_token.clone();
    tokio::spawn(async move {
        tokio::select! {
            () = watch_token.cancelled() => {
                if let Some(slot) = watched.upgrade() {
                    let query = slot.lock().await.take();
                    drop(query);
                }
            }
            _ = unwatched => {}
        }
    });

    Box::pin(Cancellable {
        slot,
        on_cancel: Box::pin(cancellation_token.clone().cancelled_owned()),
        token: cancellation_token,
        query_id,
        timeout: timeout_state,
        ended: false,
        watching: Some(watching),
    })
}

fn attach_query_tracker_to_cached_raw(
    span: Span,
    request_context: Arc<RequestContext>,
    tracker: Option<QueryTracker>,
    stream: SendableCachedRawStream,
    schema: &arrow::datatypes::SchemaRef,
) -> SendableCachedRawStream {
    let Some(tracker) = tracker else {
        return stream;
    };

    let updated_stream = query_tracker_stream(
        span.clone(),
        request_context,
        tracker,
        stream,
        Arc::clone(schema),
    );
    Box::pin(updated_stream.instrument(span))
}

/// Returns true if `err` represents a query cancellation produced by
/// [`attach_cancellation_to_stream`].
#[must_use]
pub fn is_cancellation_error(err: &DataFusionError) -> bool {
    let DataFusionError::External(source) = err else {
        return false;
    };
    source
        .downcast_ref::<Error>()
        .is_some_and(|e| matches!(e, Error::QueryCancelled { .. }))
}

/// Returns true if `err` represents a query cancelled by the
/// `runtime.query.timeout` timer, produced by [`attach_cancellation_to_stream`].
#[must_use]
pub fn is_timeout_error(err: &DataFusionError) -> bool {
    let DataFusionError::External(source) = err else {
        return false;
    };
    source
        .downcast_ref::<Error>()
        .is_some_and(|e| matches!(e, Error::QueryTimedOut { .. }))
}

#[must_use]
/// Attaches logic to a stream which emits metrics from a physical plan.
fn attach_physical_plan_metrics_to_stream(
    mut stream: SendableRecordBatchStream,
    physical_plan: Arc<dyn ExecutionPlan>,
    request_context: Arc<RequestContext>,
    span: Span,
    plan_capture: Option<PlanCaptureStreamContext>,
) -> SendableRecordBatchStream {
    let schema = stream.schema();

    let updated_stream = stream! {
        while let Some(batch_result) = stream.next().await {
            yield batch_result;
        }

        let mut totals = PhysicalPlanMetricsTotals::default();
        collect_physical_plan_metrics(physical_plan.as_ref(), &mut totals);

        let dims = request_context.to_dimensions();
        runtime_metrics::telemetry::track_produced_spills(totals.produced_spills, &dims);
        runtime_metrics::telemetry::track_spilled_bytes(totals.spilled_bytes, &dims);
        runtime_metrics::telemetry::track_spilled_rows(totals.spilled_rows, &dims);

        if let Some(ctx) = plan_capture.as_ref() {
            let elapsed_ms = ctx.query_start.elapsed().as_secs_f64() * 1000.0;
            if plan_capture::plan_capture_eligible(elapsed_ms, &ctx.config) {
                let output =
                    plan_capture::render_local_plan_with_metrics(physical_plan.as_ref());
                plan_capture::emit_plan_span(ctx.sql.as_ref(), &output);
            }
        }
    };

    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        Box::pin(updated_stream.instrument(span)),
    ))
}

/// Context for emitting a `plan` child row at local stream completion.
struct PlanCaptureStreamContext {
    sql: Arc<str>,
    query_start: std::time::Instant,
    config: plan_capture::PlanCaptureConfig,
}

fn plan_capture_context(
    df: &crate::datafusion::DataFusion,
    sql: Arc<str>,
    query_start: std::time::Instant,
    plan: &LogicalPlan,
) -> Option<PlanCaptureStreamContext> {
    let config = df.plan_capture_config()?;
    if !config.analyze_enabled() || plan_capture::logical_plan_is_explain(plan) {
        return None;
    }
    Some(PlanCaptureStreamContext {
        sql,
        query_start,
        config: config.clone(),
    })
}

#[derive(Default, Debug)]
/// Used to collect aggregated metrics from a physical plan.
struct PhysicalPlanMetricsTotals {
    pub produced_spills: u64,
    pub spilled_bytes: u64,
    pub spilled_rows: u64,
}

fn collect_physical_plan_metrics(plan: &dyn ExecutionPlan, totals: &mut PhysicalPlanMetricsTotals) {
    if let Some(metrics) = plan.metrics() {
        totals.produced_spills += metrics.spill_count().unwrap_or_default() as u64;
        totals.spilled_bytes += metrics.spilled_bytes().unwrap_or_default() as u64;
        totals.spilled_rows += metrics.spilled_rows().unwrap_or_default() as u64;
    }

    for child in plan.children() {
        collect_physical_plan_metrics(child.as_ref(), totals);
    }
}

async fn query_datasets(
    df: &DataFusion,
    plan: &LogicalPlan,
    tracker: Option<QueryTracker>,
    span: &Span,
) -> (
    Arc<std::collections::HashSet<TableReference>>,
    Option<QueryTracker>,
) {
    let input_tables = Arc::new(get_logical_plan_input_tables(plan));
    span.record(
        "runtime_query",
        input_tables
            .iter()
            .any(|t| matches!(t.schema(), Some(SPICE_RUNTIME_SCHEMA))),
    );
    let mut accelerated = false;
    for table in input_tables.iter() {
        if df.is_accelerated(table).await {
            accelerated = true;
            break;
        }
    }
    // The tables a search table function reads are recorded for the results
    // cache (see `search_dependencies`), and reported as datasets.
    let datasets = search_dependencies::with_searched_tables(plan, &input_tables);
    let tracker = tracker.map(|mut t| {
        t.is_accelerated = accelerated.then_some(true);
        t.datasets(search_dependencies::without_search_function_dependencies(
            Arc::clone(&datasets),
        ))
    });
    (datasets, tracker)
}

pub(super) fn scan_schema_change(
    error: &DataFusionError,
) -> Option<&runtime_datafusion::error::ScanSchemaChanged> {
    let DataFusionError::External(inner) = error.find_root() else {
        return None;
    };
    inner.downcast_ref()
}

/// Only a single direct scan can vouch for everything that physical preparation
/// has done. A read-discovery walk can pass through routers and effectful layers.
fn single_scan(plan: &LogicalPlan) -> Option<&datafusion::logical_expr::logical_plan::TableScan> {
    // These unary read nodes are the only accepted paths. Walking a join or a
    // subquery to pick the first matching table would ignore other scans.
    let mut current = plan;
    loop {
        if let LogicalPlan::TableScan(scan) = current {
            return Some(scan);
        }
        let inputs = current.inputs();
        let [input] = inputs.as_slice() else {
            return None;
        };
        current = input;
    }
}

pub(super) fn repeatable_scan_origin(
    plan: &LogicalPlan,
    optimized: &LogicalPlan,
    engine: &dyn data_accelerator_api::DataAccelerator,
) -> Option<Arc<dyn datafusion::catalog::TableProvider>> {
    if !safe_to_reoptimize(plan) || !safe_to_reoptimize(optimized) {
        return None;
    }
    let scan = single_scan(plan)?;
    if !Arc::ptr_eq(&scan.source, &single_scan(optimized)?.source) {
        return None;
    }
    let provider = datafusion::datasource::source_as_provider(&scan.source).ok()?;
    let raw = direct_scan_origin(&provider)?;
    engine
        .supports_scan_replanning(raw.as_ref())
        .then(|| Arc::clone(raw))
}

fn fresh_scan_matches(
    plan: &LogicalPlan,
    origin: &Arc<dyn datafusion::catalog::TableProvider>,
    change: Option<&runtime_datafusion::error::ScanSchemaChanged>,
) -> bool {
    let Some(scan) = single_scan(plan) else {
        return false;
    };
    let Ok(provider) = datafusion::datasource::source_as_provider(&scan.source) else {
        return false;
    };
    let matches = |left: &arrow_schema::Field, right: &arrow_schema::Field| {
        left.name() == right.name()
            && left.data_type() == right.data_type()
            && left.is_nullable() == right.is_nullable()
    };
    let native_schema = origin.schema();
    direct_scan_origin(&provider).is_some_and(|raw| Arc::ptr_eq(raw, origin))
        && scan.projected_schema.fields().iter().all(|bound| {
            native_schema
                .field_with_name(bound.name())
                .is_ok_and(|live| matches(bound, live))
        })
        && change.is_none_or(|changed| {
            changed.captured.fields().iter().all(|expected| {
                scan.projected_schema
                    .fields()
                    .iter()
                    .any(|bound| matches(bound, expected))
            })
        })
}

pub(super) fn direct_scan_origin(
    mut provider: &Arc<dyn datafusion::catalog::TableProvider>,
) -> Option<&Arc<dyn datafusion::catalog::TableProvider>> {
    loop {
        if let Some(adaptor) =
            provider.downcast_ref::<datafusion_federation::FederatedTableProviderAdaptor>()
        {
            provider = adaptor.table_provider.as_ref()?;
        } else if let Some(layer) = provider.downcast_ref::<spice_table::SpiceTable>() {
            if let Some(accelerated) = layer.layer_as::<crate::accelerated::AcceleratedTable>() {
                provider = accelerated.direct_scan_provider()?;
            } else if let Some(poly) = layer.layer_as::<data_components::poly::PolyTableProvider>()
            {
                // Cayenne attaches accelerator metadata with a read/write split
                // whose two routes point to the very same storage provider.
                let below = layer.below();
                if !poly.routes_only_to(below) {
                    return None;
                }
                provider = below;
            } else {
                layer.layer_as::<data_components::MetadataEnrichedTableProvider>()?;
                provider = layer.below();
            }
        } else {
            return Some(provider);
        }
    }
}

/// A table function can be lowered to a normal table scan, losing its origin.
fn simple_read_sql(session: &SessionState, sql: &str) -> bool {
    use datafusion::sql::{
        parser::Statement,
        sqlparser::ast::{self, Visit, Visitor},
    };
    use std::ops::ControlFlow;
    struct BaseTables;
    impl Visitor for BaseTables {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
            if let ast::Expr::Function(call) = expr
                && !matches!(
                    call.name.to_string().to_ascii_lowercase().as_str(),
                    "arrow_typeof" | "count" | "max" | "coalesce" | "concat" | "replace"
                )
            {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, factor: &ast::TableFactor) -> ControlFlow<()> {
            if matches!(
                factor,
                ast::TableFactor::Table { args: None, .. }
                    | ast::TableFactor::Derived { .. }
                    | ast::TableFactor::NestedJoin { .. }
            ) {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
    }
    matches!(super::planner::parse_sql_statement(sql, session), Ok(Statement::Statement(s))
        if matches!(s.as_ref(), ast::Statement::Query(_)) && s.visit(&mut BaseTables).is_continue())
}

/// Only expressions whose optimization cannot invoke a user function may be repeated.
/// Check the implementation of `arrow_typeof`: a session can shadow its name.
pub(super) fn safe_to_reoptimize(plan: &LogicalPlan) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::Expr;
    let mut safe = true;
    let walk = plan.apply_with_subqueries(|node| {
        safe &= match node {
            LogicalPlan::Aggregate(_)
            | LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::SubqueryAlias(_) => true,
            LogicalPlan::TableScan(scan) => {
                scan.source.table_type() == datafusion::datasource::TableType::Base
                    && scan.source.get_logical_plan().is_none()
            }
            _ => false,
        };
        if safe {
            node.apply_expressions(|e| {
                e.apply(|expr| {
                    safe &= match expr {
                        Expr::Case(_)
                        | Expr::Alias(_)
                        | Expr::Column(_)
                        | Expr::Literal(_, _)
                        | Expr::BinaryExpr(_)
                        | Expr::Cast(_)
                        | Expr::TryCast(_)
                        | Expr::IsNull(_)
                        | Expr::IsNotNull(_)
                        // Built-in operators: the walk checks their operands.
                        | Expr::Between(_)
                        | Expr::InList(_)
                        | Expr::Like(_)
                        | Expr::SimilarTo(_)
                        | Expr::Not(_)
                        | Expr::Negative(_)
                        | Expr::IsTrue(_)
                        | Expr::IsFalse(_)
                        | Expr::IsUnknown(_)
                        | Expr::IsNotTrue(_)
                        | Expr::IsNotFalse(_)
                        | Expr::IsNotUnknown(_) => true,
                        Expr::ScalarFunction(f) => {
                            let implementation = f.func.inner();
                            implementation
                                .is::<datafusion::functions::core::arrowtypeof::ArrowTypeOfFunc>()
                                || implementation
                                    .is::<datafusion::functions::core::coalesce::CoalesceFunc>()
                                || implementation
                                    .is::<datafusion::functions::string::concat::ConcatFunc>()
                                || implementation
                                    .is::<datafusion_spark::function::string::concat::SparkConcat>()
                                || implementation
                                    .is::<datafusion::functions::string::replace::ReplaceFunc>()
                                || super::output_reservation::is_reserved_replace(
                                    implementation.as_ref(),
                                )
                                || runtime_datafusion::checked_arithmetic::is_checked_integer_op(
                                    implementation.as_ref(),
                                )
                        }
                        Expr::AggregateFunction(f) => {
                            f.func
                                .inner()
                                .is::<datafusion::functions_aggregate::count::Count>()
                                || f.func
                                    .inner()
                                    .is::<datafusion::functions_aggregate::min_max::Max>()
                        }
                        _ => false,
                    };
                    Ok(if safe {
                        TreeNodeRecursion::Continue
                    } else {
                        TreeNodeRecursion::Stop
                    })
                })
            })?;
        }
        Ok(if safe {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    walk.is_ok() && safe
}

fn execute_stream_preserving_output_order(
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
) -> DataFusionResult<SendableRecordBatchStream> {
    let plan = prepare_physical_plan_for_sync_results(plan)?;
    execute_stream(plan, context)
}

fn prepare_physical_plan_for_sync_results(
    plan: Arc<dyn ExecutionPlan>,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let plan = strip_root_order_preserving_repartition(plan)?;

    if plan.output_partitioning().partition_count() > 1
        && let Some(ordering) = plan.output_ordering().cloned()
    {
        // `execute_stream()` coalesces multi-partition output with
        // `CoalescePartitionsExec`, which does not preserve global ordering.
        // For synchronous APIs (/v1/sql, FlightSQL), preserve SQL ORDER BY
        // semantics by collapsing ordered multi-partition output with an
        // explicit sort-preserving merge first.
        return Ok(Arc::new(
            SortPreservingMergeExec::new(ordering, plan).with_round_robin_repartition(false),
        ));
    }

    Ok(plan)
}

fn strip_root_order_preserving_repartition(
    plan: Arc<dyn ExecutionPlan>,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    if children.len() != 1 {
        return Ok(plan);
    }

    let child = Arc::clone(children[0]);
    let rewritten_child = strip_root_order_preserving_repartition(child)?;
    let plan = if Arc::ptr_eq(children[0], &rewritten_child) {
        plan
    } else {
        plan.replace_children(
            vec![rewritten_child],
            datafusion::physical_plan::ReplaceChildrenOptions::new(
                datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
            ),
        )?
    };

    if let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>() {
        return Ok(Arc::new(
            SortPreservingMergeExec::new(spm.expr().clone(), Arc::clone(spm.input()))
                .with_fetch(spm.fetch())
                .with_round_robin_repartition(false),
        ));
    }

    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>()
        && repartition.input().output_partitioning().partition_count() == 1
        && repartition.input().output_ordering().is_some()
        && repartition.partitioning().partition_count() > 1
    {
        // The synchronous query APIs consume a single stream. Repartitioning a
        // single already-sorted stream back out to multiple output partitions at
        // the root only makes `execute_stream()` coalesce it again later,
        // destroying row order for ORDER BY queries.
        return Ok(Arc::clone(repartition.input()));
    }

    Ok(plan)
}

pub fn write_to_json_string(
    data: &[RecordBatch],
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    if data.iter().any(record_batch_has_union_columns) {
        serde_json::to_string(&write_union_batches_to_json_value(data)?).boxed()
    } else {
        String::from_utf8(write_to_json_bytes_with_arrow(data)?).boxed()
    }
}

pub fn write_to_json_value(
    data: &[RecordBatch],
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    if data.iter().any(record_batch_has_union_columns) {
        write_union_batches_to_json_value(data)
    } else {
        write_to_json_value_with_arrow(data)
    }
}

fn write_union_batches_to_json_value(
    data: &[RecordBatch],
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    let rows = data
        .iter()
        .map(record_batch_to_json_rows)
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .map(Value::Object)
        .collect();
    Ok(Value::Array(rows))
}

fn write_to_json_value_with_arrow(
    data: &[RecordBatch],
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    serde_json::from_slice(write_to_json_bytes_with_arrow(data)?.as_slice()).boxed()
}

fn write_to_json_bytes_with_arrow(
    data: &[RecordBatch],
) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
    let mut writer = json_array_writer();
    writer.write_batches(data.iter().collect::<Vec<&RecordBatch>>().as_slice())?;
    writer.finish()?;

    Ok(writer.into_inner())
}

/// Creates a JSON-array writer over an owned buffer, using the same encoding as
/// buffered responses. The buffer can be drained incrementally via
/// `writer.get_mut()` to stream the array batch-by-batch (see the HTTP `/v1/sql`
/// streaming path).
#[must_use]
pub fn json_array_writer() -> arrow_json::Writer<Vec<u8>, JsonArray> {
    arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<Vec<u8>, JsonArray>(Vec::new())
}

fn record_batch_has_union_columns(batch: &RecordBatch) -> bool {
    schema_has_union_columns(&batch.schema())
}

/// Returns `true` when any (possibly nested) field in `schema` is a union type.
/// Union columns aren't rendered by the arrow-json array writer, so responses
/// containing them fall back to the buffered JSON path.
#[must_use]
pub fn schema_has_union_columns(schema: &arrow::datatypes::Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| data_type_contains_union(field.data_type()))
}

fn data_type_contains_union(data_type: &arrow::datatypes::DataType) -> bool {
    match data_type {
        arrow::datatypes::DataType::Union(_, _) => true,
        arrow::datatypes::DataType::List(field)
        | arrow::datatypes::DataType::LargeList(field)
        | arrow::datatypes::DataType::FixedSizeList(field, _)
        | arrow::datatypes::DataType::ListView(field)
        | arrow::datatypes::DataType::LargeListView(field)
        | arrow::datatypes::DataType::Map(field, _) => data_type_contains_union(field.data_type()),
        arrow::datatypes::DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_contains_union(field.data_type())),
        arrow::datatypes::DataType::Dictionary(_, value_type) => {
            data_type_contains_union(value_type)
        }
        arrow::datatypes::DataType::RunEndEncoded(_, value_field) => {
            data_type_contains_union(value_field.data_type())
        }
        _ => false,
    }
}

fn record_batch_to_json_rows(
    batch: &RecordBatch,
) -> Result<Vec<Map<String, Value>>, Box<dyn std::error::Error + Send + Sync>> {
    let custom_indices: Vec<usize> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(index, field)| data_type_contains_union(field.data_type()).then_some(index))
        .collect();

    if custom_indices.is_empty() {
        return json_value_to_rows(write_to_json_value_with_arrow(std::slice::from_ref(batch))?);
    }

    let mut is_custom_index = vec![false; batch.num_columns()];
    for &custom_index in &custom_indices {
        is_custom_index[custom_index] = true;
    }

    let non_union_indices: Vec<usize> = (0..batch.num_columns())
        .filter(|index| !is_custom_index[*index])
        .collect();

    let mut rows = if non_union_indices.is_empty() {
        vec![Map::new(); batch.num_rows()]
    } else {
        let projected_batch = batch.project(&non_union_indices)?;
        json_value_to_rows(write_to_json_value_with_arrow(std::slice::from_ref(
            &projected_batch,
        ))?)?
    };

    for custom_index in custom_indices {
        let column_values = column_to_json_values(batch.column(custom_index).as_ref())?;
        let field_name = batch.schema().field(custom_index).name().clone();

        for (row, value) in rows.iter_mut().zip(column_values) {
            row.insert(field_name.clone(), value);
        }
    }

    Ok(rows)
}

fn column_to_json_values(
    array: &dyn Array,
) -> Result<Vec<Value>, Box<dyn std::error::Error + Send + Sync>> {
    if matches!(array.data_type(), arrow::datatypes::DataType::Union(_, _)) {
        return union_array_to_json_values(array);
    }

    (0..array.len())
        .map(|index| array_value_to_json(array, index))
        .collect()
}

fn json_value_to_rows(
    value: Value,
) -> Result<Vec<Map<String, Value>>, Box<dyn std::error::Error + Send + Sync>> {
    let Value::Array(rows) = value else {
        return Err("Expected JSON array of rows".into());
    };

    rows.into_iter()
        .map(|row| match row {
            Value::Object(map) => Ok(map),
            _ => Err("Expected each JSON row to be an object".into()),
        })
        .collect()
}

fn union_array_to_json_values(
    array: &dyn Array,
) -> Result<Vec<Value>, Box<dyn std::error::Error + Send + Sync>> {
    let union_array = array
        .as_any()
        .downcast_ref::<UnionArray>()
        .ok_or_else(|| "Expected UnionArray for Union-typed column".to_string())?;

    if let Some(encoder) = JsonUnionEncoder::from_union(union_array.clone()) {
        return (0..encoder.len())
            .map(|index| {
                let value = encoder.get_value(index);
                json_union_value_to_json(&value)
            })
            .collect();
    }

    (0..union_array.len())
        .map(|index| scalar_to_json_value(&ScalarValue::try_from_array(union_array, index)?))
        .collect()
}

fn json_union_value_to_json(
    value: &JsonUnionValue<'_>,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    match value {
        JsonUnionValue::JsonNull => Ok(Value::Null),
        JsonUnionValue::Bool(value) => Ok(Value::Bool(*value)),
        JsonUnionValue::Int(value) => Ok(Value::Number(Number::from(*value))),
        JsonUnionValue::Float(value) => number_to_json(*value),
        JsonUnionValue::Str(value) => Ok(Value::String((*value).to_owned())),
        JsonUnionValue::Array(value) | JsonUnionValue::Object(value) => {
            serde_json::from_str(value).boxed()
        }
    }
}

fn array_value_to_json(
    array: &dyn Array,
    index: usize,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    if let Some(union_array) = array.as_any().downcast_ref::<UnionArray>()
        && let Some(encoder) = JsonUnionEncoder::from_union(union_array.clone())
    {
        let value = encoder.get_value(index);
        return json_union_value_to_json(&value);
    }

    scalar_to_json_value(&ScalarValue::try_from_array(array, index)?)
}

fn scalar_to_json_value(
    value: &ScalarValue,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    match value {
        ScalarValue::Boolean(value) => Ok(value.map_or(Value::Null, Value::Bool)),
        ScalarValue::Float16(Some(value)) => number_to_json(f64::from(f32::from(*value))),
        ScalarValue::Float32(Some(value)) => number_to_json(f64::from(*value)),
        ScalarValue::Float64(Some(value)) => number_to_json(*value),
        ScalarValue::Int8(Some(value)) => Ok(Value::Number(Number::from(*value))),
        ScalarValue::Int16(Some(value)) => Ok(Value::Number(Number::from(*value))),
        ScalarValue::Int32(Some(value)) => Ok(Value::Number(Number::from(*value))),
        ScalarValue::Int64(Some(value)) => Ok(Value::Number(Number::from(*value))),
        ScalarValue::UInt8(Some(value)) => Ok(Value::Number(Number::from(*value))),
        ScalarValue::UInt16(Some(value)) => Ok(Value::Number(Number::from(*value))),
        ScalarValue::UInt32(Some(value)) => Ok(Value::Number(Number::from(*value))),
        ScalarValue::UInt64(Some(value)) => Ok(Value::Number(Number::from(*value))),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::Utf8View(Some(value))
        | ScalarValue::LargeUtf8(Some(value)) => Ok(Value::String(value.clone())),
        ScalarValue::Binary(Some(value))
        | ScalarValue::BinaryView(Some(value))
        | ScalarValue::LargeBinary(Some(value))
        | ScalarValue::FixedSizeBinary(_, Some(value)) => {
            Ok(Value::String(bytes_to_hex(value.as_slice())))
        }
        ScalarValue::FixedSizeList(array) => single_row_fixed_size_list_to_json(array),
        ScalarValue::List(array) => single_row_list_to_json(array),
        ScalarValue::LargeList(array) => single_row_large_list_to_json(array),
        ScalarValue::ListView(array) => single_row_nested_array_to_json(array.as_ref(), 0),
        ScalarValue::LargeListView(array) => single_row_nested_array_to_json(array.as_ref(), 0),
        ScalarValue::Struct(array) => single_row_struct_to_json(array),
        ScalarValue::Map(array) => single_row_map_to_json(array),
        ScalarValue::Union(Some((_, value)), _, _)
        | ScalarValue::Dictionary(_, value)
        | ScalarValue::RunEndEncoded(_, _, value) => scalar_to_json_value(value),
        ScalarValue::Null
        | ScalarValue::Float16(None)
        | ScalarValue::Float32(None)
        | ScalarValue::Float64(None)
        | ScalarValue::Int8(None)
        | ScalarValue::Int16(None)
        | ScalarValue::Int32(None)
        | ScalarValue::Int64(None)
        | ScalarValue::UInt8(None)
        | ScalarValue::UInt16(None)
        | ScalarValue::UInt32(None)
        | ScalarValue::UInt64(None)
        | ScalarValue::Utf8(None)
        | ScalarValue::Utf8View(None)
        | ScalarValue::LargeUtf8(None)
        | ScalarValue::Binary(None)
        | ScalarValue::BinaryView(None)
        | ScalarValue::LargeBinary(None)
        | ScalarValue::FixedSizeBinary(_, None)
        | ScalarValue::Union(None, _, _) => Ok(Value::Null),
        ScalarValue::Decimal32(..)
        | ScalarValue::Decimal64(..)
        | ScalarValue::Decimal128(..)
        | ScalarValue::Decimal256(..)
        | ScalarValue::Date32(..)
        | ScalarValue::Date64(..)
        | ScalarValue::Time32Second(..)
        | ScalarValue::Time32Millisecond(..)
        | ScalarValue::Time64Microsecond(..)
        | ScalarValue::Time64Nanosecond(..)
        | ScalarValue::TimestampSecond(..)
        | ScalarValue::TimestampMillisecond(..)
        | ScalarValue::TimestampMicrosecond(..)
        | ScalarValue::TimestampNanosecond(..)
        | ScalarValue::IntervalYearMonth(..)
        | ScalarValue::IntervalDayTime(..)
        | ScalarValue::IntervalMonthDayNano(..)
        | ScalarValue::DurationSecond(..)
        | ScalarValue::DurationMillisecond(..)
        | ScalarValue::DurationMicrosecond(..)
        | ScalarValue::DurationNanosecond(..) => Ok(Value::String(value.to_string())),
    }
}

fn single_row_list_to_json(
    array: &arrow::array::ListArray,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    single_row_nested_array_to_json(array, 0)
}

fn single_row_large_list_to_json(
    array: &LargeListArray,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    single_row_nested_array_to_json(array, 0)
}

fn single_row_fixed_size_list_to_json(
    array: &FixedSizeListArray,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    single_row_nested_array_to_json(array, 0)
}

fn single_row_nested_array_to_json(
    array: &dyn Array,
    index: usize,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    if !array.is_valid(index) {
        return Ok(Value::Null);
    }

    let values = if let Some(list_array) = array.as_any().downcast_ref::<arrow::array::ListArray>()
    {
        list_array.value(index)
    } else if let Some(list_array) = array.as_any().downcast_ref::<LargeListArray>() {
        list_array.value(index)
    } else if let Some(list_array) = array.as_any().downcast_ref::<FixedSizeListArray>() {
        list_array.value(index)
    } else if let Some(list_array) = array.as_any().downcast_ref::<arrow::array::ListViewArray>() {
        list_array.value(index)
    } else if let Some(list_array) = array
        .as_any()
        .downcast_ref::<arrow::array::LargeListViewArray>()
    {
        list_array.value(index)
    } else {
        return Err("Expected a list-like Arrow array".into());
    };

    let items = (0..values.len())
        .map(|value_index| array_value_to_json(values.as_ref(), value_index))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Value::Array(items))
}

fn single_row_struct_to_json(
    array: &StructArray,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    if !array.is_valid(0) {
        return Ok(Value::Null);
    }

    let mut object = Map::with_capacity(array.num_columns());
    for (field, column) in array.fields().iter().zip(array.columns()) {
        object.insert(
            field.name().clone(),
            array_value_to_json(column.as_ref(), 0)?,
        );
    }

    Ok(Value::Object(object))
}

fn single_row_map_to_json(
    array: &MapArray,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    if !array.is_valid(0) {
        return Ok(Value::Null);
    }

    let entries = array.value(0);
    let keys = entries.column(0);
    let values = entries.column(1);

    let mut object = Map::with_capacity(entries.len());
    for index in 0..entries.len() {
        let key = scalar_to_json_key(&ScalarValue::try_from_array(keys.as_ref(), index)?)?;
        object.insert(key, array_value_to_json(values.as_ref(), index)?);
    }

    Ok(Value::Object(object))
}

fn scalar_to_json_key(
    value: &ScalarValue,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    match scalar_to_json_value(value)? {
        Value::String(value) => Ok(value),
        Value::Null => Ok("null".to_string()),
        Value::Bool(value) => Ok(value.to_string()),
        Value::Number(value) => Ok(value.to_string()),
        other => Ok(other.to_string()),
    }
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn number_to_json(value: f64) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    Number::from_f64(value)
        .map(Value::Number)
        .ok_or_else(|| format!("Unable to represent floating point value {value} as JSON").into())
}

/// Reconciles the nullability of a result stream with the logical plan schema.
///
/// Physical optimizer rules (e.g. `AggregateStatistics`) may replace aggregate
/// execution plans with literal projections whose nullability differs from the
/// logical plan.  For example, `MAX(int64)` is logically nullable (empty input
/// → NULL) but the optimized literal `ScalarValue::Int64(Some(v))` is
/// non-nullable.
///
/// This function widens non-nullable fields to nullable when the logical plan
/// schema says they should be nullable, and wraps the stream so every batch
/// conforms.  This uses the same `try_cast_to` mechanism as `SchemaCastScanExec`.
fn reconcile_stream_nullability(
    stream: SendableRecordBatchStream,
    plan_schema: &Arc<Schema>,
) -> SendableRecordBatchStream {
    let exec_schema = stream.schema();

    if exec_schema.fields().len() != plan_schema.fields().len() {
        tracing::warn!(
            "Schema field count mismatch during nullability reconciliation: \
             execution schema has {} fields, logical plan has {}",
            exec_schema.fields().len(),
            plan_schema.fields().len(),
        );
        return stream;
    }

    let mut needs_reconciliation = false;
    for (exec_field, plan_field) in exec_schema.fields().iter().zip(plan_schema.fields()) {
        if plan_field.is_nullable() && !exec_field.is_nullable() {
            needs_reconciliation = true;
            break;
        }
    }

    if !needs_reconciliation {
        return stream;
    }

    // Build a reconciled schema: widen to nullable where the logical plan says
    // so, but keep data types and metadata from the execution schema.
    let reconciled_fields: Vec<Field> = exec_schema
        .fields()
        .iter()
        .zip(plan_schema.fields())
        .map(|(exec_field, plan_field)| {
            if plan_field.is_nullable() && !exec_field.is_nullable() {
                exec_field.as_ref().clone().with_nullable(true)
            } else {
                exec_field.as_ref().clone()
            }
        })
        .collect();

    let reconciled =
        Arc::new(Schema::new(reconciled_fields).with_metadata(exec_schema.metadata().clone()));
    let target = Arc::clone(&reconciled);

    Box::pin(RecordBatchStreamAdapter::new(
        reconciled,
        stream.map(move |batch| {
            batch.and_then(|b| {
                arrow_tools::record_batch::try_cast_to(b, Arc::clone(&target)).map_err(Into::into)
            })
        }),
    ))
}

/// Extract the target table reference from a DML logical plan.
///
/// Handles both standard `DataFusion` `LogicalPlan::Dml` nodes and generic
/// `datafusion_dml::DmlExtensionNode` values.
fn extract_dml_target_table(plan: &LogicalPlan) -> Option<TableReference> {
    match plan {
        LogicalPlan::Dml(dml) => Some(dml.table_name.clone()),
        LogicalPlan::Extension(ext) => {
            let dml = ext
                .node
                .as_any()
                .downcast_ref::<datafusion_dml::DmlExtensionNode>()?;

            Some(match &dml.op {
                datafusion_dml::DmlNodeOp::Delete(params) => params.table_name.clone(),
                datafusion_dml::DmlNodeOp::Update(params) => params.table_name.clone(),
                datafusion_dml::DmlNodeOp::Insert(params) => params.table_name.clone(),
                datafusion_dml::DmlNodeOp::Merge(params) => params.target_table.clone(),
            })
        }
        _ => None,
    }
}

/// The table that running `plan` writes with an `INSERT`, `UPDATE`, `DELETE`,
/// `MERGE` or `TRUNCATE`, wherever that sits in the plan: `EXPLAIN ANALYZE`
/// runs the statement it wraps. `EXPLAIN` plans one and `PREPARE` stores one
/// without running it. An `EXECUTE` is asked through the plan it resolves to.
fn written_table(plan: &LogicalPlan) -> Option<TableReference> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::Statement;
    if matches!(
        plan,
        LogicalPlan::Explain(_) | LogicalPlan::Statement(Statement::Prepare(_))
    ) {
        return None;
    }
    let mut table = None;
    let _ = plan.apply(|node| {
        table = extract_dml_target_table(node);
        Ok(if table.is_some() {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    table
}

/// Whether running `plan` writes a table. See [`written_table`].
fn plan_runs_dml(plan: &LogicalPlan) -> bool {
    written_table(plan).is_some()
}

/// [`plan_runs_dml`] from the text of a statement that has no plan to ask,
/// because it failed before it was planned or while it was. SQL that does not
/// parse is not counted as a write.
fn sql_runs_dml(sql: &str) -> bool {
    use datafusion::sql::parser::DFParser;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    crate::datafusion::sql_depth_guard::ensure_data_types_within_depth_limit(
        sql,
        &PostgreSqlDialect {},
    )
    .and_then(|()| DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {}))
    .is_ok_and(|statements| statements.iter().any(statement_runs_dml))
}

fn statement_runs_dml(statement: &datafusion::sql::parser::Statement) -> bool {
    use datafusion::sql::parser::Statement;
    use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
    match statement {
        Statement::Statement(sql) => matches!(
            **sql,
            SqlStatement::Insert { .. }
                | SqlStatement::Update { .. }
                | SqlStatement::Delete { .. }
                | SqlStatement::Merge { .. }
                | SqlStatement::Truncate { .. }
        ),
        Statement::Explain(explain) => {
            explain.options.analyze && statement_runs_dml(&explain.statement)
        }
        _ => false,
    }
}

/// Whether any node of `plan` writes: DML, a CTAS, or a DDL/DML extension node.
fn plan_writes(plan: &LogicalPlan) -> bool {
    use datafusion::common::tree_node::TreeNode;
    use datafusion::logical_expr::DdlStatement;
    plan.exists(|node| {
        Ok(match node {
            LogicalPlan::Dml(_) | LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(_)) => true,
            LogicalPlan::Extension(ext) => {
                ::cache::WRITE_CAPABLE_EXTENSION_NAMES.contains(&ext.node.name())
            }
            _ => false,
        })
    })
    // A plan that cannot be walked is treated as a write: a strict read is never wrong.
    .unwrap_or(true)
}

/// `plan` cut to its first `fetch` rows when it is a query, or `plan` itself when `fetch` is
/// `None` or the plan is a statement (see [`fetch_applies_to`]) or one of the extension nodes
/// that carry DDL and DML.
fn limit_query_rows(plan: LogicalPlan, fetch: Option<usize>) -> Result<LogicalPlan> {
    let Some(fetch) = fetch else {
        return Ok(plan);
    };
    let writes = matches!(&plan, LogicalPlan::Extension(extension)
        if ::cache::WRITE_CAPABLE_EXTENSION_NAMES.contains(&extension.node.name()));
    if writes || !fetch_applies_to(&plan) {
        return Ok(plan);
    }
    LogicalPlanBuilder::from(plan)
        .limit(0, Some(fetch))
        .and_then(LogicalPlanBuilder::build)
        .map_err(|source| Error::UnableToExecuteQuery { source })
}

/// Returns `true` if the plan is a DML extension node.
///
/// Used to skip schema verification for DML extension nodes, whose output
/// schema may differ from the logical plan's schema.
fn is_dml_extension(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Extension(ext)
            if ext
                .node
                .as_any()
                .downcast_ref::<datafusion_dml::DmlExtensionNode>()
                .is_some()
    )
}

/// The session state for a read a request makes outside [`Query`], such as a
/// Flight `DoExchange` snapshot.
///
/// The request context is attached as a `SessionConfig` extension because
/// `DataFusion` does not carry Tokio task-locals into `TableProvider::scan`:
/// a scan that finds no request context there reads as internal traffic, and
/// a caching acceleration then serves the system cache namespace, which user
/// requests must never see.
pub(crate) fn request_session_state(
    df: &DataFusion,
    request_context: &Arc<RequestContext>,
) -> SessionState {
    let mut session = match owned_flight_session(request_context) {
        Some(flight_session) => flight_session.session_context().state(),
        None => df.ctx.state(),
    };
    session
        .config_mut()
        .set_extension(Arc::clone(request_context));
    session
}

/// The Flight SQL session on this request, when the current principal
/// may use it. The session is selected from a client-controlled
/// `x-session-id` header before authentication runs; binding it to the
/// authenticated principal here prevents one principal from planning or
/// executing against another's session if a session id is leaked.
pub(super) fn owned_flight_session(
    request_context: &RequestContext,
) -> Option<super::flight_session_extension::FlightSessionExtension> {
    let flight_session =
        request_context.extension::<super::flight_session_extension::FlightSessionExtension>()?;
    let current = request_context.auth_principal().and_then(|p| p.stable_id());
    principal_owns_session(flight_session.owner_stable_id(), current.as_deref())
        .then_some(flight_session)
}

/// Returns whether a Flight SQL session may be used by the current principal.
///
/// An unowned session (`owner` is `None`) is always permitted, preserving
/// behavior for unauthenticated setups. An owned session is permitted only when
/// the current principal's stable id matches the owner's — this is the check
/// that stops a leaked session id from being usable by a different principal.
fn principal_owns_session(owner: Option<&str>, current_principal: Option<&str>) -> bool {
    match owner {
        None => true,
        Some(owner) => current_principal == Some(owner),
    }
}

#[cfg(test)]
mod session_ownership_tests {
    use super::principal_owns_session;

    #[test]
    fn unowned_session_is_always_allowed() {
        assert!(principal_owns_session(None, None));
        assert!(principal_owns_session(None, Some("apikey:abc")));
    }

    #[test]
    fn owned_session_requires_matching_principal() {
        // Same principal: allowed.
        assert!(principal_owns_session(
            Some("apikey:abc"),
            Some("apikey:abc")
        ));
        // Different principal: rejected (cross-principal session access).
        assert!(!principal_owns_session(
            Some("apikey:abc"),
            Some("apikey:xyz")
        ));
        // Unauthenticated caller cannot use an owned session.
        assert!(!principal_owns_session(Some("apikey:abc"), None));
    }

    #[test]
    fn owned_flight_session_is_none_without_an_extension() {
        let ctx = runtime_request_context::RequestContextBuilder::new(
            runtime_request_context::Protocol::Internal,
        )
        .build();
        assert!(super::owned_flight_session(&ctx).is_none());
    }

    #[test]
    fn owned_flight_session_allows_an_unowned_session() {
        let ext = crate::datafusion::flight_session_extension::FlightSessionExtension::new(
            std::sync::Arc::new(datafusion::prelude::SessionContext::new()),
            None,
        );
        let ctx = runtime_request_context::RequestContextBuilder::new(
            runtime_request_context::Protocol::Internal,
        )
        .with_extension(ext)
        .build();
        assert!(super::owned_flight_session(&ctx).is_some());
    }

    #[test]
    fn owned_flight_session_rejects_an_owned_session_without_a_matching_principal() {
        let ext = crate::datafusion::flight_session_extension::FlightSessionExtension::new(
            std::sync::Arc::new(datafusion::prelude::SessionContext::new()),
            Some("apikey:abc".to_string()),
        );
        let ctx = runtime_request_context::RequestContextBuilder::new(
            runtime_request_context::Protocol::Internal,
        )
        .with_extension(ext)
        .build();
        assert!(
            super::owned_flight_session(&ctx).is_none(),
            "an owned session must not be used by an unauthenticated caller"
        );
    }
}

#[cfg(test)]
mod tests {
    use ::cache::{Caching, QueryResultsCacheProvider, result::CacheStatus};
    use arrow::{
        array::{
            ArrayRef, BooleanArray, Int64Array, NullArray, RecordBatch, StringArray, StructArray,
            UnionArray,
        },
        buffer::Buffer,
        datatypes::{DataType, Field, Schema, UnionMode},
    };
    use datafusion::common::{Statistics, stats::Precision};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::logical_expr::Extension;
    use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_functions_json::JSON_UNION_DATA_TYPE;
    use runtime_request_context::{Protocol, RequestContext, RequestContextBuilder};
    use serde_json::json;
    use spicepod::component::caching::SQLResultsCacheConfig;
    use spicepod::component::runtime::{Flight, FlightBatchSize};
    use std::collections::HashSet;
    use std::fmt::{Debug, Formatter};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio_util::sync::CancellationToken;

    use crate::{
        dataaccelerator::AcceleratorEngineRegistry,
        datafusion::{
            app_context_extension::AppContextExtension, builder::DataFusionBuilder,
            param_utils::convert_json_to_param_values,
        },
        status::RuntimeStatus,
    };

    use super::*;

    #[test]
    fn stream_error_preserves_other_io_errors() {
        let io = std::io::Error::other("write failed");
        let error = stream_error(arrow_schema::ArrowError::from(io).into());
        assert!(matches!(error, DataFusionError::ArrowError(..)));
    }

    /// A pool refusal is the one condition this site names, in every wrapper
    /// the join and execution paths produce.
    #[test]
    fn stream_error_code_names_a_pool_refusal() {
        assert_eq!(
            stream_error_code(&DataFusionError::ResourcesExhausted("oom".to_string())),
            ErrorCode::ResourcesExhausted
        );
        assert_eq!(
            stream_error_code(&DataFusionError::Shared(Arc::new(
                DataFusionError::ResourcesExhausted("oom".to_string())
            ))),
            ErrorCode::ResourcesExhausted
        );
        assert_eq!(
            stream_error_code(&DataFusionError::Context(
                "Join Error".to_string(),
                Box::new(DataFusionError::ResourcesExhausted("oom".to_string()))
            )),
            ErrorCode::ResourcesExhausted
        );
    }

    /// Everything else keeps the code it had before capacity was split out —
    /// including the variants `ErrorCode::from` would otherwise move to
    /// `InternalError`.
    #[test]
    fn stream_error_code_leaves_every_other_failure_alone() {
        for error in [
            DataFusionError::Execution("boom".to_string()),
            DataFusionError::External("connector failed".into()),
            DataFusionError::ArrowError(
                Box::new(arrow::error::ArrowError::ComputeError("cast".to_string())),
                None,
            ),
            DataFusionError::IoError(std::io::Error::other("disk")),
            DataFusionError::Internal("bug".to_string()),
            DataFusionError::Plan("bad plan".to_string()),
        ] {
            assert_eq!(
                stream_error_code(&error),
                ErrorCode::QueryExecutionError,
                "{error} must stay on the execution code"
            );
        }
    }

    #[derive(Debug)]
    struct NoopDmlHandler;

    #[async_trait::async_trait]
    impl datafusion_dml::CatalogDmlHandler for NoopDmlHandler {
        fn name(&self) -> &'static str {
            "test"
        }
    }

    #[test]
    fn test_extract_dml_target_table_from_generic_delete_extension() {
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(datafusion_dml::DmlExtensionNode::new_with_count_output(
                datafusion_dml::DmlNodeOp::Delete(datafusion_dml::DeleteParams {
                    table_name: TableReference::parse_str("catalog.schema.target"),
                    filters: vec![],
                }),
                Arc::new(NoopDmlHandler),
                vec![],
            )),
        });

        let target = extract_dml_target_table(&plan).expect("should find DML target");
        assert_eq!(target.to_string(), "catalog.schema.target");
        assert!(is_dml_extension(&plan));
    }

    #[test]
    fn test_extract_dml_target_table_from_generic_merge_extension() {
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(datafusion_dml::DmlExtensionNode::new_with_count_output(
                datafusion_dml::DmlNodeOp::Merge(Box::new(datafusion_dml::MergeParams {
                    target_table: TableReference::parse_str("catalog.schema.target"),
                    source_table: TableReference::parse_str("catalog.schema.source"),
                    target_qualifier: "t".to_string(),
                    source_qualifier: "s".to_string(),
                    on_keys: vec![("id".to_string(), "id".to_string())],
                    assignments: vec![],
                    original_sql: None,
                })),
                Arc::new(NoopDmlHandler),
                vec![],
            )),
        });

        let target = extract_dml_target_table(&plan).expect("should find MERGE target");
        assert_eq!(target.to_string(), "catalog.schema.target");
        assert!(is_dml_extension(&plan));
    }

    /// A schema publisher flips between SQL binding and logical optimization. Only the
    /// publication is scripted: both optimizer passes, parameter binding, physical
    /// planning and execution are the runtime's, and both generations have real rows.
    #[tokio::test]
    async fn read_rebinds_widened_column_before_physical_planning() {
        use arrow::array::{Float64Array, Int32Array};
        use datafusion::catalog::{Session, TableProvider};
        use datafusion::common::config::ConfigOptions;
        use datafusion::datasource::{MemTable, TableType};
        use datafusion::optimizer::AnalyzerRule;
        use futures::TryStreamExt;

        #[derive(Debug)]
        struct Published {
            current: parking_lot::RwLock<Arc<MemTable>>,
            widened: Arc<MemTable>,
        }
        #[async_trait::async_trait]
        impl TableProvider for Published {
            fn schema(&self) -> arrow::datatypes::SchemaRef {
                self.current.read().schema()
            }
            fn table_type(&self) -> TableType {
                TableType::Base
            }
            async fn scan(
                &self,
                state: &dyn Session,
                projection: Option<&[usize]>,
                filters: &[datafusion::logical_expr::Expr],
                limit: Option<usize>,
            ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
                let current = Arc::clone(&self.current.read());
                current.scan(state, projection, filters, limit).await
            }
        }
        impl AnalyzerRule for Published {
            fn name(&self) -> &'static str {
                "publish_widened_schema"
            }
            fn analyze(
                &self,
                plan: LogicalPlan,
                _: &ConfigOptions,
            ) -> DataFusionResult<LogicalPlan> {
                *self.current.write() = Arc::clone(&self.widened);
                Ok(plan)
            }
        }
        fn table(values: ArrayRef) -> Arc<MemTable> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("k", values.data_type().clone(), true),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![1, 2])), values],
            )
            .expect("seed rows");
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("seed table"))
        }
        fn assert_schema_compatibility_error(error: Error) {
            let source = error
                .attempt_internal_datafusion_err()
                .expect("query execution error");
            let DataFusionError::Internal(message) = find_datafusion_root(source) else {
                panic!("expected an internal schema compatibility error");
            };
            assert!(message.starts_with(
                "Assertion failed: compatible: Failed due to a difference in schemas:"
            ));
            assert!(message.contains("data_type: Int32"));
            assert!(message.contains("data_type: Float64"));
        }

        let narrow = table(Arc::new(Int32Array::from(vec![Some(1), None])));
        let published = Arc::new(Published {
            current: parking_lot::RwLock::new(Arc::clone(&narrow)),
            widened: table(Arc::new(Float64Array::from(vec![Some(1.5), None]))),
        });
        let cache = Arc::new(
            QueryResultsCacheProvider::try_new(&SQLResultsCacheConfig::default(), Box::new([]))
                .expect("results cache"),
        );
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .with_caching(Arc::new(
                Caching::new().with_results_cache(Arc::clone(&cache)),
            ))
            .with_analyzer_rules(vec![Arc::<Published>::clone(&published)])
            .build(),
        );
        df.ctx
            .register_table("w", Arc::<Published>::clone(&published))
            .expect("register changing table");
        let sql = "SELECT id, k, arrow_typeof(k) AS t FROM w ORDER BY id";
        // An already published result schema is part of the request contract.
        for protocol in [Protocol::Flight, Protocol::FlightSQL] {
            let request = Arc::new(RequestContext::builder(protocol).build());
            let err = request
                .scope(QueryBuilder::new(sql, Arc::clone(&df)).build().run())
                .await
                .expect_err("retain the advertised narrow schema");
            assert_schema_compatibility_error(err);
            *published.current.write() = Arc::clone(&narrow);
        }
        let fixed = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("bind narrow schema");
        let err = Query::from_logical_plan(&df, fixed)
            .run()
            .await
            .expect_err("a fixed plan cannot be rebound");
        assert_schema_compatibility_error(err);
        *published.current.write() = Arc::clone(&narrow);

        let query = QueryBuilder::new(sql, Arc::clone(&df))
            .build()
            .run()
            .await
            .expect("query across widening");
        assert_eq!(query.cache_status, CacheStatus::CacheDisabled);
        assert_eq!(query.data.schema().field(1).data_type(), &DataType::Float64);
        let schema = query.data.schema();
        let batches: Vec<RecordBatch> = query.data.try_collect().await.expect("read widened rows");
        cache.run_pending_tasks().await;
        assert_eq!(
            cache.item_count().await,
            0,
            "do not store a repaired result under the initial key"
        );
        let batch = arrow::compute::concat_batches(&schema, &batches).expect("combine rows");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids")
                .iter()
                .collect::<Vec<_>>(),
            [Some(1), Some(2)]
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("k")
                .iter()
                .collect::<Vec<_>>(),
            [Some(1.5), None]
        );
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("type names")
                .iter()
                .collect::<Vec<_>>(),
            [Some("Float64"), Some("Float64")]
        );

        // The same publication must retain bound values, row limits and table
        // authorization when the fresh logical plan is constructed.
        // The output type of this aggregate is fixed. Even if optimization
        // succeeds, binding its input against the old type must not truncate 1.5.
        *published.current.write() = Arc::clone(&narrow);
        let invariant = QueryBuilder::new(
            "SELECT count(*) FILTER (WHERE id = 1 AND CAST(k AS DOUBLE) IS DISTINCT FROM 1.5) AS bad FROM w",
            Arc::clone(&df),
        ).build().run().await.expect("fresh binding for fixed output");
        let result_schema = invariant.data.schema();
        let batches: Vec<RecordBatch> = invariant
            .data
            .try_collect()
            .await
            .expect("aggregate answer");
        let row =
            arrow::compute::concat_batches(&result_schema, &batches).expect("single aggregate");
        assert_eq!(row.num_rows(), 1);
        assert_eq!(
            row.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("bad row count")
                .iter()
                .collect::<Vec<_>>(),
            [Some(0)]
        );

        // `BETWEEN` is planned again like the `>=`/`<=` form it is rewritten to
        // (regression test for #17494).
        *published.current.write() = Arc::clone(&narrow);
        let between = QueryBuilder::new(
            "SELECT count(*) FILTER (WHERE id BETWEEN 1 AND 2 AND CAST(k AS DOUBLE) = 1.5) AS n FROM w",
            Arc::clone(&df),
        )
        .build()
        .run()
        .await
        .expect("plan BETWEEN again across widening");
        let result_schema = between.data.schema();
        let batches: Vec<RecordBatch> = between.data.try_collect().await.expect("BETWEEN answer");
        let row = arrow::compute::concat_batches(&result_schema, &batches).expect("one row");
        assert_eq!(
            row.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("matching rows")
                .iter()
                .collect::<Vec<_>>(),
            [Some(1)]
        );

        // A query that cannot be planned again fails with the retryable error.
        *published.current.write() = Arc::clone(&narrow);
        let err = QueryBuilder::new(
            "SELECT count(*) FILTER (WHERE abs(k) > 0) AS n FROM w",
            Arc::clone(&df),
        )
        .build()
        .run()
        .await
        .expect_err("a function outside the replanning list is not planned again");
        let Error::UnableToExecuteQuery { source } = &err else {
            panic!("expected a query execution error, got {err:?}");
        };
        assert!(
            crate::datafusion::error::is_schema_changed_during_planning(source),
            "{source:?}"
        );
        assert_eq!(
            err.to_string(),
            "Failed to execute query: External error: Table 'w' changed schema while planning the query, so no result rows were returned. Retry the query to read the table with its new schema."
        );

        *published.current.write() = narrow;
        let allowlist = ResolvedTableAwareAllowlist::with_defaults(
            crate::datafusion::SPICE_DEFAULT_CATALOG,
            crate::datafusion::SPICE_DEFAULT_SCHEMA,
        )
        .with_table_patterns(vec!["w".to_string()])
        .expect("allow the source table");
        let parameters = convert_json_to_param_values(json!([40])).expect("bound offset");
        let result = QueryBuilder::new(
            "SELECT id + CAST($1 AS BIGINT) AS shifted, k, arrow_typeof(k) AS t FROM w ORDER BY id",
            df,
        )
        .parameters(Some(parameters))
        .fetch(1)
        .allow_tables(allowlist)
        .build()
        .run()
        .await
        .expect("rebind with parameters, row limit and authorization");
        let schema = result.data.schema();
        let batches: Vec<RecordBatch> = result.data.try_collect().await.expect("read limited rows");
        let batch =
            arrow::compute::concat_batches(&schema, &batches).expect("combine limited rows");
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("shifted id")
                .iter()
                .collect::<Vec<_>>(),
            [Some(41)]
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("wide value")
                .iter()
                .collect::<Vec<_>>(),
            [Some(1.5)]
        );
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("wide type")
                .iter()
                .collect::<Vec<_>>(),
            [Some("Float64")]
        );
    }

    #[tokio::test]
    async fn production_replanning_recognizes_live_schema_diagnostic_reads() {
        let df = DataFusionBuilder::new(
            RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::new()),
            Handle::current(),
        )
        .accelerator_engine(Some(Arc::new(
            accelerator_cayenne::CayenneAccelerator::default(),
        )))
        .build();
        df.ctx
            .register_batch(
                "w",
                RecordBatch::try_from_iter([
                    ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
                    (
                        "k",
                        Arc::new(arrow::array::Int32Array::from(vec![
                            Some(10),
                            Some(20),
                            Some(30),
                        ])) as ArrayRef,
                    ),
                ])
                .expect("pre-widening rows"),
            )
            .expect("table");
        let state = df.ctx.state();
        let (one_column, _) = df
            .create_logical_plan(&state, "SELECT k FROM w", None)
            .await
            .expect("control query");
        assert!(safe_to_reoptimize(&one_column));
        for (name, sql) in [
            ("observed", "SELECT 100 * count(*) FILTER (WHERE id = 4 AND arrow_typeof(k) IS DISTINCT FROM 'Float64')
               + count(*) FILTER (WHERE id = 4 AND CAST(k AS DOUBLE) IS DISTINCT FROM 1.5) AS bad
          FROM w"),
            ("raw_row", "SELECT replace(COALESCE(max(CASE WHEN id = 4 THEN
                concat(arrow_typeof(k), '|', CAST(CAST(k AS DOUBLE) AS VARCHAR))
              END), 'Float64|1.5'), 'Float64|1.5', 'ok') AS observed
            FROM w"),
        ] {
            assert!(simple_read_sql(&state, sql), "SQL syntax: {name}");
            let (bound, _) = df
                .create_logical_plan(&state, sql, None)
                .await
                .expect("bind read");
            let optimized = state.optimize(&bound).expect("optimize read");
            for (phase, plan) in [("bound", &bound), ("optimized", &optimized)] {
                assert!(
                    safe_to_reoptimize(plan),
                    "{name}/{phase}: {}",
                    plan.display_indent_schema(),
                );
            }
        }
    }

    /// Built-in operators whose operands are all on the replanning list can be
    /// planned again; a function outside the list in an operand still cannot.
    #[tokio::test]
    async fn builtin_operators_can_be_planned_again() {
        let ctx = SessionContext::new();
        ctx.register_batch(
            "w",
            RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
                ("s", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef),
            ])
            .expect("rows"),
        )
        .expect("table");
        let state = ctx.state();
        for (sql, safe) in [
            (
                "SELECT count(DISTINCT id) FILTER (WHERE id BETWEEN 1 AND 200) = 200 AS all_rows, count(*) = count(DISTINCT id) AS unique_ids FROM w",
                true,
            ),
            ("SELECT id FROM w WHERE id NOT BETWEEN 1 AND 2", true),
            (
                "SELECT id FROM w WHERE id IN (1, 2) AND id NOT IN (3)",
                true,
            ),
            (
                "SELECT id FROM w WHERE s LIKE 'a%' OR s NOT ILIKE 'B%' OR s SIMILAR TO 'c'",
                true,
            ),
            ("SELECT -id FROM w WHERE NOT (id = 1)", true),
            (
                "SELECT id FROM w WHERE (id = 1) IS TRUE OR (id = 2) IS NOT FALSE OR (id = 3) IS UNKNOWN",
                true,
            ),
            ("SELECT id FROM w WHERE abs(id) BETWEEN 1 AND 2", false),
            ("SELECT id FROM w WHERE id IN (abs(-1))", false),
        ] {
            let plan = state.create_logical_plan(sql).await.expect("logical plan");
            assert_eq!(safe_to_reoptimize(&plan), safe, "{sql}");
        }
    }

    /// Native-provider identity, a plan bound through a metadata layer before a
    /// widening, and an opaque intervening layer decide whether a completed scan can
    /// be planned again.
    #[tokio::test]
    async fn native_replanning_requires_one_exact_provider_and_current_bound_fields() {
        use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};
        use cayenne::{
            CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog,
            metadata::CreateTableOptions,
        };
        use data_accelerator_api::DataAccelerator;
        use datafusion::catalog::TableProvider;

        let ctx = SessionContext::new();
        let tmp = tempfile::tempdir().expect("local catalog");
        let catalog = Arc::new(
            CayenneCatalog::new(format!("sqlite://{}/cayenne.db", tmp.path().display()))
                .expect("catalog"),
        );
        catalog.init().await.expect("initialize catalog");
        let narrow = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let wide = Arc::new(Schema::new(vec![Field::new("k", DataType::Float64, true)]));
        let provider = Arc::new(
            CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
                .create(CreateTableOptions {
                    table_name: "w".to_string(),
                    schema: Arc::clone(&narrow),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: tmp.path().join("data").to_string_lossy().into_owned(),
                    partition_column: None,
                    vortex_config: cayenne::metadata::VortexConfig::default(),
                })
                .await
                .expect("native storage"),
        );
        provider.init_scan_view_cache();
        let raw: Arc<dyn TableProvider> = Arc::<cayenne::CayenneTableProvider>::clone(&provider);
        let other: Arc<dyn TableProvider> = Arc::new(
            datafusion::datasource::MemTable::try_new(Arc::clone(&narrow), vec![vec![]])
                .expect("same schema, different provider"),
        );
        let poly = Arc::new(
            data_components::poly::PolyTableProvider::new_with_schema_metadata(
                Arc::clone(&raw),
                Arc::clone(&raw),
                std::collections::HashMap::from([(
                    "spice.accelerator".to_owned(),
                    "cayenne".to_owned(),
                )]),
            ),
        );
        let same_routes = Arc::clone(&poly).into_table();
        let wrong_below = spice_table::SpiceTable::over(poly, Arc::clone(&other));
        let split_routes = Arc::new(data_components::poly::PolyTableProvider::new(
            Arc::clone(&raw),
            other,
        ))
        .into_table();
        for (name, table) in [
            ("same_routes", same_routes),
            ("wrong_below", wrong_below),
            ("split_routes", split_routes),
        ] {
            ctx.register_table(name, table).expect("poly table");
        }
        let wrapped = spice_table::SpiceTable::over(
            Arc::new(data_components::MetadataEnrichedTableProvider::new(
                &raw,
                std::collections::HashMap::from([(
                    "source_owner".to_string(),
                    "analytics".to_string(),
                )]),
            )),
            Arc::clone(&raw),
        );
        let opaque = spice_table::SpiceTable::over(
            Arc::new(spice_table::IndexLayer::new()),
            Arc::clone(&raw),
        );
        ctx.register_table("w", Arc::clone(&raw))
            .expect("native table");
        ctx.register_table("wrapped", wrapped)
            .expect("metadata layer");
        ctx.register_table("opaque", opaque)
            .expect("unknown routing");
        let state = ctx.state();
        let engine = accelerator_cayenne::CayenneAccelerator::default();
        for (sql, is_single) in [
            ("SELECT k FROM same_routes", true),
            ("SELECT k FROM wrong_below", false),
            ("SELECT k FROM split_routes", false),
        ] {
            let bound = state.create_logical_plan(sql).await.expect("poly binding");
            let optimized = state.optimize(&bound).expect("optimized poly scan");
            let origin = repeatable_scan_origin(&bound, &optimized, &engine);
            if is_single {
                assert!(Arc::ptr_eq(&origin.expect("single native route"), &raw));
            } else {
                assert!(origin.is_none(), "{sql} cannot certify a native scan");
            }
        }
        let masked = state
            .create_logical_plan("SELECT k FROM wrapped")
            .await
            .expect("narrow binding");
        let direct = state
            .create_logical_plan("SELECT k FROM w")
            .await
            .expect("direct binding");
        let unknown = state
            .create_logical_plan("SELECT k FROM opaque")
            .await
            .expect("unknown layer binding");
        let joined = state
            .create_logical_plan("SELECT l.k FROM w l JOIN w r ON l.k=r.k")
            .await
            .expect("self join");
        assert!(engine.supports_scan_replanning(raw.as_ref()));
        let same = repeatable_scan_origin(
            &direct,
            &state.optimize(&direct).expect("optimized scan"),
            &engine,
        )
        .expect("one native scan");
        assert!(Arc::ptr_eq(&same, &raw));
        assert!(
            repeatable_scan_origin(&direct, &masked, &engine).is_none(),
            "different outer table sources"
        );
        assert!(
            repeatable_scan_origin(&unknown, &unknown, &engine).is_none(),
            "unknown wrapper"
        );
        assert!(
            repeatable_scan_origin(&joined, &joined, &engine).is_none(),
            "two scans"
        );

        let SchemaEvolution::Widening(evolution) = classify(
            &narrow,
            &wide,
            &EvolutionContext {
                constraint_columns: &[],
            },
        ) else {
            panic!("legal widening")
        };
        provider
            .evolve_schema_live(&evolution)
            .await
            .expect("live widening");
        assert!(
            !crate::datafusion::plan_matches_scanned_tables(&masked),
            "the metadata layer advertises the widened schema of the table beneath it"
        );
        assert!(
            !crate::datafusion::plan_matches_current_scans(&masked, Some(&engine)),
            "native storage now binds Float64"
        );
        let fresh = state
            .create_logical_plan("SELECT k FROM w")
            .await
            .expect("fresh binding");
        let marker = runtime_datafusion::error::ScanSchemaChanged {
            table: "w".to_owned(),
            column: "k".to_owned(),
            old_type: DataType::Int32,
            new_type: DataType::Float64,
            old_nullable: true,
            new_nullable: true,
            planned: narrow,
            captured: wide,
            origin: Some(Arc::downgrade(&raw)),
        };
        assert!(fresh_scan_matches(&fresh, &raw, Some(&marker)));
        assert!(!fresh_scan_matches(&masked, &raw, Some(&marker)));
        let rebound = state
            .create_logical_plan("SELECT k FROM wrapped")
            .await
            .expect("binding through the metadata layer after the widening");
        assert!(
            crate::datafusion::plan_matches_current_scans(&rebound, Some(&engine)),
            "a query bound after the widening reads the widened type through the metadata layer"
        );
        assert!(fresh_scan_matches(&rebound, &raw, Some(&marker)));
        let foreign: Arc<dyn TableProvider> = Arc::new(
            datafusion::datasource::MemTable::try_new(raw.schema(), vec![vec![]])
                .expect("same schema, different provider"),
        );
        assert!(!fresh_scan_matches(&fresh, &foreign, Some(&marker)));
    }

    /// The table widens, and takes a row only the wider type can hold, after a query's
    /// scan captured its rows. The query answers with the rows and types it captured.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_column_widened_after_planning_does_not_fail_the_read() {
        use arrow::array::{Float64Array, Int32Array};
        use arrow_tools::schema_evolution::{
            EvolutionContext, SchemaEvolution, WideningPlan, classify,
        };
        use cayenne::{
            CayenneCatalog, CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog,
            metadata::CreateTableOptions,
        };
        use datafusion::catalog::{Session, TableProvider};
        use datafusion::datasource::TableType;
        use datafusion::logical_expr::dml::InsertOp;
        use futures::TryStreamExt;

        async fn insert(storage: &CayenneTableProvider, values: ArrayRef) {
            let ctx = SessionContext::new();
            let batch = RecordBatch::try_new(storage.schema(), vec![values]).expect("rows");
            let rows = ctx
                .read_batch(batch)
                .expect("read rows")
                .create_physical_plan()
                .await
                .expect("plan rows");
            let write = storage
                .insert_into(&ctx.state(), rows, InsertOp::Append)
                .await
                .expect("plan insert");
            datafusion::physical_plan::collect(write, ctx.task_ctx())
                .await
                .expect("insert rows");
        }

        async fn read(df: &Arc<DataFusion>) -> RecordBatch {
            let query = QueryBuilder::new("SELECT k FROM w ORDER BY k", Arc::clone(df))
                .build()
                .run()
                .await
                .expect("read across the widening");
            let schema = query.data.schema();
            let batches: Vec<RecordBatch> = query.data.try_collect().await.expect("rows");
            arrow::compute::concat_batches(&schema, &batches).expect("one batch")
        }

        /// Widens once, right after planning has compared the schema of the scan it
        /// built with the one the query was bound to.
        #[derive(Debug)]
        struct WidensOncePlanned {
            storage: Arc<CayenneTableProvider>,
            before_scan: parking_lot::Mutex<Option<WideningPlan>>,
            after_scan: parking_lot::Mutex<Option<WideningPlan>>,
        }
        #[async_trait::async_trait]
        impl TableProvider for WidensOncePlanned {
            fn schema(&self) -> arrow::datatypes::SchemaRef {
                let schema = self.storage.schema();
                let widening = self.after_scan.lock().take();
                if let Some(widening) = widening {
                    tokio::task::block_in_place(|| {
                        Handle::current().block_on(async {
                            self.storage
                                .evolve_schema_live(&widening)
                                .await
                                .expect("widen the column");
                            insert(
                                &self.storage,
                                Arc::new(Float64Array::from(vec![1.5])) as ArrayRef,
                            )
                            .await;
                        });
                    });
                }
                schema
            }
            fn table_type(&self) -> TableType {
                TableType::Base
            }
            async fn scan(
                &self,
                state: &dyn Session,
                projection: Option<&[usize]>,
                filters: &[datafusion::logical_expr::Expr],
                limit: Option<usize>,
            ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
                let plan = self.storage.scan(state, projection, filters, limit).await?;
                let widening = self.before_scan.lock().take();
                if widening.is_some() {
                    *self.after_scan.lock() = widening;
                }
                Ok(plan)
            }
        }

        let tmp = tempfile::tempdir().expect("local catalog");
        let catalog = Arc::new(
            CayenneCatalog::new(format!("sqlite://{}/cayenne.db", tmp.path().display()))
                .expect("catalog"),
        );
        catalog.init().await.expect("initialize catalog");
        let narrow = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let wide = Arc::new(Schema::new(vec![Field::new("k", DataType::Float64, true)]));
        let SchemaEvolution::Widening(widening) = classify(
            &narrow,
            &wide,
            &EvolutionContext {
                constraint_columns: &[],
            },
        ) else {
            panic!("legal widening")
        };
        let storage = Arc::new(
            CayenneTableProviderBuilder::new(catalog, SessionContext::new().runtime_env())
                .create(CreateTableOptions {
                    table_name: "w".to_string(),
                    schema: narrow,
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: tmp.path().join("data").to_string_lossy().into_owned(),
                    partition_column: None,
                    vortex_config: cayenne::metadata::VortexConfig::default(),
                })
                .await
                .expect("native storage"),
        );
        storage.init_scan_view_cache();
        insert(&storage, Arc::new(Int32Array::from(vec![10])) as ArrayRef).await;

        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .accelerator_engine(Some(Arc::new(
                accelerator_cayenne::CayenneAccelerator::default(),
            )))
            .build(),
        );
        df.ctx
            .register_table(
                "w",
                Arc::new(WidensOncePlanned {
                    storage,
                    before_scan: parking_lot::Mutex::new(Some(widening)),
                    after_scan: parking_lot::Mutex::new(None),
                }),
            )
            .expect("register table");

        let captured = read(&df).await;
        assert_eq!(
            captured.column(0).as_ref(),
            &Int32Array::from(vec![10]) as &dyn arrow::array::Array
        );
        let widened = read(&df).await;
        assert_eq!(
            widened.column(0).as_ref(),
            &Float64Array::from(vec![1.5, 10.0]) as &dyn arrow::array::Array
        );
    }

    #[tokio::test]
    async fn reoptimization_checks_function_identity_in_every_projection() {
        use datafusion::logical_expr::{Volatility, create_udf};
        let ctx = SessionContext::new();
        let rows =
            RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
                .expect("one row");
        ctx.register_batch("w", rows).expect("table");
        ctx.register_udf(create_udf(
            "arrow_typeof",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Immutable,
            Arc::new(|args| Ok(args[0].clone())),
        ));
        ctx.register_udf(create_udf(
            "concat",
            vec![DataType::Utf8, DataType::Utf8],
            DataType::Utf8,
            Volatility::Immutable,
            Arc::new(|args| Ok(args[0].clone())),
        ));
        ctx.register_udf(create_udf(
            "__spice_checked_add",
            vec![DataType::Int64, DataType::Int64],
            DataType::Int64,
            Volatility::Immutable,
            Arc::new(|args| Ok(args[0].clone())),
        ));
        let replace = create_udf(
            "replace",
            vec![DataType::Utf8, DataType::Utf8, DataType::Utf8],
            DataType::Utf8,
            Volatility::Immutable,
            Arc::new(|args| Ok(args[0].clone())),
        );
        ctx.register_udf(replace.clone());
        let mut state = ctx.state();
        let pool = Arc::clone(&ctx.runtime_env().memory_pool);
        super::super::output_reservation::reserve_argument_sized_outputs(&mut state, &pool);
        let wrapped = state
            .scalar_functions()
            .get("replace")
            .expect("reserved impostor");
        assert!(!Arc::ptr_eq(wrapped.inner(), replace.inner()));
        assert!(super::super::output_reservation::runs(wrapped, &replace));
        let ctx = SessionContext::new_with_state(state);
        for sql in [
            "SELECT k, arrow_typeof(k) FROM w",
            "SELECT arrow_typeof(k), k FROM w",
            "SELECT 1 + arrow_typeof(k) FROM w",
            "SELECT concat(CAST(k AS VARCHAR), 'suffix') FROM w",
            "SELECT __spice_checked_add(k, 1) FROM w",
            "SELECT replace(CAST(k AS VARCHAR), 'old', 'new') FROM w",
            "SELECT k FROM w WHERE k IN (SELECT arrow_typeof(k) FROM w)",
        ] {
            let plan = ctx
                .state()
                .create_logical_plan(sql)
                .await
                .expect("logical plan");
            assert!(!safe_to_reoptimize(&plan), "{sql}");
        }
    }

    /// The ids `sql` returns through the runtime query path (runtime planner,
    /// built analyzer rules, parameter binding) from a `Decimal128(38, 17)`
    /// column holding 4.07 (id 1) and 4.0700000000000003 (id 2), two decimals
    /// whose nearest `f64` is the same, and 173665.47 (id 3).
    async fn ids_matching_decimal_literal(sql: &str, parameters: Option<ParamValues>) -> Vec<i64> {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Decimal128(38, 17), false),
        ]));
        let amounts = arrow::array::Decimal128Array::from(vec![
            407_000_000_000_000_000_i128,
            407_000_000_000_000_030,
            17_366_547_000_000_000_000_000,
        ])
        .with_precision_and_scale(38, 17)
        .expect("valid decimal");
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3])), Arc::new(amounts)],
        )
        .expect("valid batch");
        df.ctx
            .register_batch("decimals", batch)
            .expect("register table");

        let mut query = QueryBuilder::new(sql, df)
            .parameters(parameters)
            .build()
            .run()
            .await
            .expect("Query::run");
        let mut ids = Vec::new();
        while let Some(batch) = query.data.next().await {
            let batch = batch.expect("batch");
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids");
            ids.extend(column.values().iter().copied());
        }
        ids
    }

    /// #14970 through the production path: the runtime planner must retain a
    /// lossy token's spelling and the built analyzer rules must cast from it,
    /// and a bound float parameter must cast through its decimal spelling.
    #[tokio::test]
    async fn runtime_query_casts_float_literals_to_the_decimal_they_spell() {
        assert_eq!(
            ids_matching_decimal_literal(
                "SELECT id FROM decimals WHERE amount = 4.07 ORDER BY id",
                None
            )
            .await,
            vec![1]
        );
        // The token's f64 is 4.07's, so only its retained spelling selects id 2.
        assert_eq!(
            ids_matching_decimal_literal(
                "SELECT id FROM decimals WHERE amount = 4.0700000000000003 ORDER BY id",
                None
            )
            .await,
            vec![2]
        );
        assert_eq!(
            ids_matching_decimal_literal(
                "SELECT id FROM decimals WHERE id IN \
                 (SELECT id FROM decimals WHERE amount = 4.0700000000000003) ORDER BY id",
                None
            )
            .await,
            vec![2]
        );
        // A bound float has no token, so it casts through its shortest
        // spelling; the binary cast of 173665.47 at scale 17 matches no row.
        let parameters =
            convert_json_to_param_values(json!([173_665.47])).expect("json to paramvalues");
        assert_eq!(
            ids_matching_decimal_literal(
                "SELECT id FROM decimals WHERE amount = $1 ORDER BY id",
                Some(parameters)
            )
            .await,
            vec![3]
        );
    }

    /// `VALUES (CAST(<lossy token> AS DECIMAL))` through `Query::run`. The
    /// `Values` plan names its output columns, but a cast inside a row is not
    /// one of those columns: its token spelling has to survive so the cast is
    /// `4.0700000000000003`, not the `f64` `4.07`.
    #[tokio::test]
    async fn runtime_query_casts_a_values_literal_to_the_decimal_it_spells() {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );
        let mut query =
            QueryBuilder::new("VALUES (CAST(4.0700000000000003 AS DECIMAL(38, 17)))", df)
                .build()
                .run()
                .await
                .expect("Query::run");
        let mut values = Vec::new();
        while let Some(batch) = query.data.next().await {
            let batch = batch.expect("batch");
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Decimal128Array>()
                .expect("decimal");
            values.extend(column.values().iter().copied());
        }
        assert_eq!(values, vec![407_000_000_000_000_030]);
    }

    #[tokio::test]
    async fn parameterized_query() {
        let parameters = convert_json_to_param_values(json!([41])).expect("json to paramvalues");
        let config = SQLResultsCacheConfig::default();
        let cache_provider = Arc::new(
            QueryResultsCacheProvider::try_new(&config, Box::new([])).expect("cache provider new"),
        );
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .with_caching(Arc::new(Caching::new().with_results_cache(cache_provider)))
            .build(),
        );

        let mut query = QueryBuilder::new("SELECT $1 + 1 AS the_answer", Arc::clone(&df))
            .parameters(Some(parameters.clone()))
            .build()
            .run()
            .await
            .expect("Query::run");

        // Need to consume the stream to cache the result
        while let Some(Ok(batch)) = query.data.next().await {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value");
            let id_value = column.value(0);
            assert_eq!(id_value, 42);
        }

        assert_eq!(query.cache_status, CacheStatus::CacheMiss);

        let mut query = QueryBuilder::new("SELECT $1 + 1 AS the_answer", Arc::clone(&df))
            .parameters(Some(parameters))
            .build()
            .run()
            .await
            .expect("Query::run");
        assert_eq!(query.cache_status, CacheStatus::CacheHit);

        // Need to consume the stream to cache the result
        while let Some(Ok(batch)) = query.data.next().await {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value");
            let id_value = column.value(0);
            assert_eq!(id_value, 42);
        }

        // New parameters should not be cached
        let parameters = convert_json_to_param_values(json!([1])).expect("json to paramvalues");
        let mut query = QueryBuilder::new("SELECT $1 + 1 AS the_answer", df)
            .parameters(Some(parameters))
            .build()
            .run()
            .await
            .expect("Query::run");

        // Need to consume the stream to cache the result
        while let Some(Ok(batch)) = query.data.next().await {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value");
            let id_value = column.value(0);
            assert_eq!(id_value, 2);
        }

        assert_eq!(query.cache_status, CacheStatus::CacheMiss);
    }

    /// `Query::run` on a submitted plan stores its result but never looks it
    /// up, so a second submission is a `CacheMiss` either way. What the plan
    /// path controls is whether it stores, so count the stored entries.
    #[tokio::test]
    async fn from_logical_plan_does_not_cache_volatile_plans() {
        async fn run_plan(df: &Arc<DataFusion>, sql: &str) -> CacheStatus {
            let plan = df
                .ctx
                .state()
                .create_logical_plan(sql)
                .await
                .expect("logical plan");
            let mut query = Query::from_logical_plan(df, plan)
                .run()
                .await
                .expect("Query::run");
            while let Some(Ok(_)) = query.data.next().await {}
            query.cache_status
        }

        let config = SQLResultsCacheConfig::default();
        let cache_provider = Arc::new(
            QueryResultsCacheProvider::try_new(&config, Box::new([])).expect("cache provider new"),
        );
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .with_caching(Arc::new(
                Caching::new().with_results_cache(Arc::clone(&cache_provider)),
            ))
            .build(),
        );

        let mut statuses = Vec::new();
        for _ in 0..2 {
            statuses.push(run_plan(&df, "SELECT random() AS r").await);
        }
        cache_provider.run_pending_tasks().await;
        assert_eq!(
            cache_provider.item_count().await,
            0,
            "a volatile plan's result must not be stored"
        );
        assert_eq!(
            statuses,
            [CacheStatus::CacheDisabled, CacheStatus::CacheDisabled]
        );

        // Immutable plans submitted directly are still cached.
        assert_eq!(
            run_plan(&df, "SELECT 1 + 1 AS two").await,
            CacheStatus::CacheMiss
        );
        cache_provider.run_pending_tasks().await;
        assert_eq!(
            cache_provider.item_count().await,
            1,
            "an immutable plan's result must be stored"
        );
    }

    #[tokio::test]
    async fn get_schema_preserves_parameter_schema_for_unbound_parameters() {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        let (schema, parameter_schema) = QueryBuilder::new("SELECT $1 + 1 AS x", df)
            .build()
            .get_schema()
            .await
            .expect("schema should be available");

        let output_type = schema.field_with_name("x").expect("x field").data_type();
        assert!(
            output_type == &DataType::Int64 || output_type == &DataType::UInt64,
            "expected Int64 or UInt64 output type, got {output_type:?}"
        );
        let parameter_schema = parameter_schema.expect("parameter schema");
        assert_eq!(parameter_schema.fields().len(), 1);
        assert_eq!(parameter_schema.field(0).name(), "$1");
    }

    #[tokio::test]
    async fn get_schema_uses_analyzed_plan_for_decimal_case_coercion() {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        // Mirrors the CH-benCH Q8 pattern: a decimal branch plus an untyped
        // integer literal branch. DataFusion's analyzer coerces Int64(0) to
        // Decimal128(20,0), making the CASE output Decimal128(22,2).
        let sql = "SELECT CASE WHEN TRUE THEN CAST(1.23 AS DECIMAL(6,2)) ELSE 0 END AS x";

        let (schema, parameter_schema) = QueryBuilder::new(sql, df)
            .build()
            .get_schema()
            .await
            .expect("schema should be available");

        assert!(parameter_schema.is_none());
        let field = schema.field_with_name("x").expect("x field");
        assert_eq!(field.data_type(), &DataType::Decimal128(22, 2));
    }

    #[tokio::test]
    async fn get_schema_matches_streamed_schema_for_decimal_round() {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        for sql in [
            "SELECT round(CAST(2.345 AS DECIMAL(10,3)), 2) AS x",
            "SELECT round(x, 2) AS x FROM (VALUES (CAST(1.255 AS DECIMAL(10,3)))) t(x)",
            "SELECT round(avg(x), 2) AS x FROM (VALUES (CAST(1.25 AS DECIMAL(10,2))), (2.50)) t(x)",
        ] {
            let (schema, _) = QueryBuilder::new(sql, Arc::clone(&df))
                .build()
                .get_schema()
                .await
                .expect("schema should be available");

            let mut query = QueryBuilder::new(sql, Arc::clone(&df))
                .build()
                .run()
                .await
                .expect("query should run");
            let mut batches = Vec::new();
            while let Some(batch) = query.data.next().await {
                batches.push(batch.expect("batch"));
            }

            let advertised = schema.field(0).data_type();
            assert_eq!(
                advertised,
                query.data.schema().field(0).data_type(),
                "{sql}"
            );
            for batch in &batches {
                assert_eq!(advertised, batch.schema().field(0).data_type(), "{sql}");
            }
        }
    }

    /// A leaked `x-session-id` must not let `GetFlightInfo` resolve
    /// against another principal's session (and then cache that plan
    /// under the caller's namespace).
    #[tokio::test]
    async fn get_schema_does_not_resolve_against_a_leaked_flight_session() {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        let session_ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .expect("batch");
        session_ctx
            .register_batch("victim", batch)
            .expect("register victim table on the leaked session only");

        let ext = crate::datafusion::flight_session_extension::FlightSessionExtension::new(
            Arc::new(session_ctx),
            Some("apikey:abc".to_string()),
        );
        let request = Arc::new(
            RequestContext::builder(Protocol::Flight)
                .with_extension(ext)
                .build(),
        );

        let err = request
            .scope(async move {
                QueryBuilder::new("SELECT n FROM victim", df)
                    .build()
                    .get_schema()
                    .await
            })
            .await
            .expect_err(
                "a leaked x-session-id must not advertise another principal's session schema",
            );
        let msg = err.to_string();
        assert!(
            msg.contains("victim") || msg.to_ascii_lowercase().contains("not found"),
            "expected a missing-table error, got: {msg}"
        );
    }

    #[tokio::test]
    async fn get_schema_uses_an_unowned_flight_session() {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        let session_ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .expect("batch");
        session_ctx
            .register_batch("session_only", batch)
            .expect("register table on the unowned session");

        let ext = crate::datafusion::flight_session_extension::FlightSessionExtension::new(
            Arc::new(session_ctx),
            None,
        );
        let request = Arc::new(
            RequestContext::builder(Protocol::Flight)
                .with_extension(ext)
                .build(),
        );

        let (schema, _) = request
            .scope(async move {
                QueryBuilder::new("SELECT n FROM session_only", df)
                    .build()
                    .get_schema()
                    .await
            })
            .await
            .expect("an unowned Flight session remains usable");
        assert_eq!(
            schema.field_with_name("n").expect("n field").data_type(),
            &DataType::Int64
        );
    }

    #[tokio::test]
    async fn cached_query_result_keeps_registry_entry_until_stream_drop_and_observes_cancel() {
        let config = SQLResultsCacheConfig::default();
        let cache_provider = Arc::new(
            QueryResultsCacheProvider::try_new(&config, Box::new([])).expect("cache provider new"),
        );
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .with_caching(Arc::new(Caching::new().with_results_cache(cache_provider)))
            .build(),
        );

        {
            let mut query = QueryBuilder::new("SELECT 42 AS value", Arc::clone(&df))
                .build()
                .run()
                .await
                .expect("initial query should run");
            assert_eq!(query.cache_status, CacheStatus::CacheMiss);
            while let Some(batch_result) = query.data.next().await {
                batch_result.expect("initial query stream should succeed");
            }
        }

        let query_id = uuid::Uuid::new_v4();
        let cancel_token = CancellationToken::new();
        let mut cached_query = QueryBuilder::new("SELECT 42 AS value", Arc::clone(&df))
            .query_id(query_id)
            .cancellation_token(cancel_token.clone())
            .build()
            .run()
            .await
            .expect("cached query should run");

        assert_eq!(cached_query.cache_status, CacheStatus::CacheHit);
        let registry = df.query_cancel_registry();
        assert!(
            registry
                .list_all()
                .iter()
                .any(|info| info.query_id == query_id),
            "cached query should remain registered while its stream is alive"
        );

        let owner = registry
            .list_all()
            .into_iter()
            .find(|info| info.query_id == query_id)
            .map(|info| info.owner)
            .expect("the registered query should expose its owning scope");
        assert!(registry.cancel_owned(query_id, &owner));
        assert!(cancel_token.is_cancelled());
        let cancellation = cached_query
            .data
            .next()
            .await
            .expect("cached stream should emit cancellation");
        assert_query_cancelled(
            cancellation.expect_err("cached stream item should be a cancellation error"),
            &query_id.to_string(),
        );
        assert!(cached_query.data.next().await.is_none());
        assert!(
            registry
                .list_all()
                .iter()
                .all(|info| info.query_id != query_id),
            "cached query should be deregistered after the stream terminates"
        );
    }

    /// [query admission] The three states of
    /// `runtime.query.max_concurrent_queries`: unset sizes the gate from the CPU
    /// budget, `0` opts out of admission control entirely, and any other value is
    /// that many permits. `0` is the only way to get the unbounded behavior, so a
    /// regression that reinstated "unset means unbounded" would show up here.
    #[tokio::test]
    async fn query_admission_permits_follow_the_configured_value() {
        let gate = |configured: Option<usize>| {
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .max_concurrent_queries(configured)
            .build()
            .query_admission_semaphore()
            .map(|s| s.available_permits())
        };

        assert_eq!(
            gate(None),
            Some(cpu_budget::cpu_budget().max_concurrent_queries()),
            "unset must be bounded by the CPU budget, not unbounded"
        );
        assert_eq!(gate(Some(0)), None, "0 opts out of admission control");
        assert_eq!(gate(Some(7)), Some(7));
    }

    /// [query admission] With `max_concurrent_queries = 1`, a second
    /// query-executing plan must block at permit acquisition while the first
    /// query's result stream is still alive (the permit rides that stream's
    /// guard), and must proceed once the first stream is dropped. Guards against
    /// losing the intended backpressure and against leaking / never releasing a
    /// permit (a deadlock). The block is real — A holds the only permit — not
    /// timing-dependent: B can finish early only if admission is broken.
    ///
    /// The clock is paused, so it advances only once every task on the runtime
    /// (B's query included, since the query runtime here is the test's own) is
    /// blocked: the observation window below cannot close before B has gone as
    /// far as it can, which with working admission is the permit wait.
    #[tokio::test(start_paused = true)]
    async fn query_admission_blocks_second_query_until_first_stream_drops() {
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .max_concurrent_queries(Some(1))
            .build(),
        );

        // Query A acquires the only permit at run() time; the permit rides the
        // result stream's guard and is held until that stream is dropped.
        let query_a = QueryBuilder::new("SELECT 42 AS value", Arc::clone(&df))
            .build()
            .run()
            .await
            .expect("query A should run");

        // B uses different query text (`SELECT 43`, a cache miss → it actually
        // reaches the admission gate, not an early cache-hit return) and is spawned
        // so the test task can observe whether run() blocks.
        let query_id = uuid::Uuid::new_v4();
        let df_b = Arc::clone(&df);
        let mut b_handle = tokio::spawn(async move {
            QueryBuilder::new("SELECT 43 AS value", df_b)
                .query_id(query_id)
                .build()
                .run()
                .await
                .map(|_q| ())
        });

        // Wait until B has entered `run`: it registers in the cancel registry
        // before the results-cache probe and the admission permit.
        let registry = df.query_cancel_registry();
        let mut registered = false;
        for _ in 0..500 {
            if registry
                .list_all()
                .iter()
                .any(|info| info.query_id == query_id)
            {
                registered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(registered, "query B never entered run()");

        // While A's stream lives, B's run() must NOT return. `biased` polls B's
        // completion before the timer, so a regression that lets B through is
        // caught immediately, and the paused clock only lets the timer fire once
        // B is parked.
        tokio::select! {
            biased;
            r = &mut b_handle => panic!(
                "query B should block on the admission permit while A holds it, but run() returned: {r:?}"
            ),
            () = tokio::time::sleep(Duration::from_millis(750)) => {}
        }
        assert!(
            !b_handle.is_finished(),
            "query B must still be waiting for the permit A holds"
        );

        // Releasing A's stream frees the permit; B can now finish run().
        drop(query_a);
        let b_outcome = tokio::time::timeout(Duration::from_secs(10), b_handle)
            .await
            .expect("query B should proceed once the permit is released")
            .expect("query B task should not panic");
        b_outcome.expect("query B should run successfully after the permit frees");
    }

    /// [query admission] A query cancelled WHILE QUEUED for an admission permit
    /// must return `QueryCancelled` promptly (via the `biased` cancel race),
    /// instead of blocking until the permit frees and then executing.
    #[tokio::test]
    async fn query_admission_cancellation_while_queued_returns_cancelled() {
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .max_concurrent_queries(Some(1))
            .build(),
        );

        // A holds the only permit (kept alive for the whole test).
        let _query_a = QueryBuilder::new("SELECT 42 AS value", Arc::clone(&df))
            .build()
            .run()
            .await
            .expect("query A should run");

        let query_id = uuid::Uuid::new_v4();
        let cancel_token = CancellationToken::new();
        let df_b = Arc::clone(&df);
        let token_b = cancel_token.clone();
        let b_handle = tokio::spawn(async move {
            QueryBuilder::new("SELECT 43 AS value", df_b)
                .query_id(query_id)
                .cancellation_token(token_b)
                .build()
                .run()
                .await
                .map(|_q| ())
        });

        // Wait until B is registered in the cancel registry, then cancel it.
        // `Query::run` registers a query before the results-cache probe and
        // before acquiring the admission permit, so B's presence here means it
        // has entered `run` — making the cancellation deterministic instead of
        // racing a fixed sleep (which is flaky under slow CI). Bounded fallback
        // (~5s).
        let registry = df.query_cancel_registry();
        for _ in 0..500 {
            if registry
                .list_all()
                .iter()
                .any(|info| info.query_id == query_id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel_token.cancel();

        let b_err = tokio::time::timeout(Duration::from_secs(5), b_handle)
            .await
            .expect("cancelled query B should return promptly, not block on the permit")
            .expect("query B task should not panic")
            .expect_err("query B should fail with cancellation");
        match b_err {
            Error::QueryCancelled {
                query_id: cancelled,
            } => assert_eq!(cancelled, query_id.to_string()),
            other => panic!("expected QueryCancelled, got: {other:?}"),
        }
    }

    /// A miss hops onto the query runtime after the probe. A cancel that fires
    /// while that hop is waiting must still return `QueryCancelled` and finish
    /// the tracker — `run_internal`'s first cancel check used to `?` before
    /// `self` moved, and the outer `Err` arm only logged.
    #[tokio::test]
    async fn a_cancel_while_waiting_on_the_query_runtime_returns_cancelled() {
        use std::sync::atomic::AtomicUsize;
        use std::time::Duration;

        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );
        let query_runtime =
            runtime_async::ManagedTokioRuntime::try_new().expect("the query runtime should start");
        let query_runtime_handle = query_runtime.handle().clone();
        df.set_cpu_runtime(query_runtime);

        let workers = query_runtime_handle.metrics().num_workers();
        let release = Arc::new(std::sync::Barrier::new(workers + 1));
        let held = Arc::new(AtomicUsize::new(0));
        for _ in 0..workers {
            let release = Arc::clone(&release);
            let held = Arc::clone(&held);
            query_runtime_handle.spawn(async move {
                held.fetch_add(1, Ordering::SeqCst);
                release.wait();
            });
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while held.load(Ordering::SeqCst) < workers {
            assert!(
                tokio::time::Instant::now() < deadline,
                "only {} of {workers} query runtime workers were held",
                held.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let query_id = uuid::Uuid::new_v4();
        let cancel_token = CancellationToken::new();
        let df_q = Arc::clone(&df);
        let token_q = cancel_token.clone();
        // `lifetime_guards` registers the query before the cache probe, so
        // waiting on the cancel registry can cancel during the probe and
        // never queue on this runtime. The hop is `spawn` of the driver
        // in `run_record_batch_stream_on_runtime`; wait for that task.
        let alive_before_query = query_runtime_handle.metrics().num_alive_tasks();
        let handle = tokio::spawn(async move {
            QueryBuilder::new("SELECT 43 AS value", df_q)
                .query_id(query_id)
                .cancellation_token(token_q)
                .build()
                .run()
                .await
                .map(|_q| ())
        });

        let hop_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while query_runtime_handle.metrics().num_alive_tasks() <= alive_before_query {
            assert!(
                tokio::time::Instant::now() < hop_deadline,
                "query driver was never queued on the blocked query runtime (alive={}, before={alive_before_query})",
                query_runtime_handle.metrics().num_alive_tasks()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel_token.cancel();
        release.wait();

        let err = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("cancelled query should return once the query runtime can run it")
            .expect("query task should not panic")
            .expect_err("query should fail with cancellation");
        match err {
            Error::QueryCancelled {
                query_id: cancelled,
            } => assert_eq!(cancelled, query_id.to_string()),
            other => panic!("expected QueryCancelled, got: {other:?}"),
        }
    }

    /// A lookup of a few rows by primary key runs on the interactive runtime, so it
    /// answers while every worker of the CPU runtime is busy with other work; a
    /// query that is not one still queues on the CPU runtime.
    /// Runtime workers a test holds until it opens.
    #[derive(Default)]
    struct WorkerGate {
        open: parking_lot::Mutex<bool>,
        opened: parking_lot::Condvar,
    }

    impl WorkerGate {
        fn wait(&self) {
            let mut open = self.open.lock();
            while !*open {
                self.opened.wait(&mut open);
            }
        }

        fn open(&self) {
            *self.open.lock() = true;
            self.opened.notify_all();
        }
    }

    /// Opens its gate when dropped, so a test that fails while it holds runtime
    /// workers unwinds instead of hanging at runtime teardown.
    struct OpenOnDrop(Arc<WorkerGate>);

    impl Drop for OpenOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_lookup_answers_while_the_cpu_runtime_is_busy() {
        use datafusion::common::{Constraint, Constraints};
        use datafusion::datasource::MemTable;
        use futures::TryStreamExt as _;
        use std::sync::atomic::AtomicUsize;
        use std::time::Duration;

        fn int64_values(batches: &[RecordBatch]) -> Vec<i64> {
            let mut values: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("an Int64 column")
                        .values()
                        .to_vec()
                })
                .collect();
            values.sort_unstable();
            values
        }

        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );
        let cpu_runtime =
            runtime_async::ManagedTokioRuntime::try_new().expect("the CPU runtime should start");
        let cpu_handle = cpu_runtime.handle().clone();
        df.set_cpu_runtime(cpu_runtime);
        df.set_interactive_runtime(
            runtime_async::ManagedTokioRuntime::builder()
                .with_thread_name("test-interactive")
                .with_worker_threads(2)
                .build()
                .expect("the interactive runtime should start"),
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..64)),
                Arc::new(Int64Array::from_iter_values((0..64).map(|id| id * 10))),
            ],
        )
        .expect("batch");
        let keyed = MemTable::try_new(schema, vec![vec![batch]])
            .expect("table")
            .with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                vec![0],
            )]));
        df.ctx
            .register_table("keyed", Arc::new(keyed))
            .expect("register the table");

        // Hold every worker of the CPU runtime until the gate opens. It also opens
        // when this test unwinds, so a failed assertion below fails the test
        // instead of leaving it hung on blocked workers at runtime teardown.
        let workers = cpu_handle.metrics().num_workers();
        let gate = Arc::new(WorkerGate::default());
        let _open_on_unwind = OpenOnDrop(Arc::clone(&gate));
        let held = Arc::new(AtomicUsize::new(0));
        for _ in 0..workers {
            let gate = Arc::clone(&gate);
            let held = Arc::clone(&held);
            cpu_handle.spawn(async move {
                held.fetch_add(1, Ordering::SeqCst);
                gate.wait();
            });
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while held.load(Ordering::SeqCst) < workers {
            assert!(
                tokio::time::Instant::now() < deadline,
                "only {} of {workers} CPU runtime workers were held",
                held.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let lookup = tokio::time::timeout(Duration::from_secs(10), async {
            let result = QueryBuilder::new(
                "SELECT value FROM keyed WHERE id = 7 OR id = 9",
                Arc::clone(&df),
            )
            .build()
            .run()
            .await
            .expect("the lookup runs");
            result
                .data
                .try_collect::<Vec<_>>()
                .await
                .expect("the lookup's rows")
        })
        .await;

        // A query that is not a key lookup queues on the held CPU runtime. Wait until
        // its driver is there, then check it has not run.
        let alive_before_scan = cpu_handle.metrics().num_alive_tasks();
        let df_scan = Arc::clone(&df);
        let scan = tokio::spawn(async move {
            let result = QueryBuilder::new("SELECT count(*) FROM keyed", df_scan)
                .build()
                .run()
                .await
                .expect("the scan runs");
            result
                .data
                .try_collect::<Vec<_>>()
                .await
                .expect("the scan's rows")
        });
        let hop_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while cpu_handle.metrics().num_alive_tasks() <= alive_before_scan {
            assert!(
                tokio::time::Instant::now() < hop_deadline,
                "the scan's driver never queued on the held CPU runtime (alive={}, before={alive_before_scan})",
                cpu_handle.metrics().num_alive_tasks()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let scan_finished_while_held = scan.is_finished();
        gate.open();

        let lookup = lookup.expect("a key lookup must answer while the CPU runtime is busy");
        assert_eq!(int64_values(&lookup), vec![70, 90], "the lookup's rows");
        assert!(
            !scan_finished_while_held,
            "a query that is not a key lookup must run on the CPU runtime"
        );
        let scan = tokio::time::timeout(Duration::from_secs(10), scan)
            .await
            .expect("the scan finishes once the CPU runtime is free")
            .expect("the scan task does not panic");
        assert_eq!(int64_values(&scan), vec![64], "the scan's row count");
    }

    /// A query fails mid-stream as readily as during planning, and the result
    /// stream is drained long after `run` returns — by Flight, or by the
    /// managed runtime on another task. So the trace span has to be entered on
    /// every poll of the stream, not merely while the query is being built.
    #[tokio::test]
    async fn instrumented_query_result_enters_the_trace_span_while_streaming() {
        use futures::StreamExt as _;

        // A registry is enough: the span only has to exist for `Span::current()`
        // to report it — nothing here formats or exports it. Installed before
        // the span is created, or the span would be a no-op.
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry());

        let schema = Arc::new(Schema::empty());
        let spans_seen = Arc::new(parking_lot::Mutex::new(Vec::new()));

        let recorder = Arc::clone(&spans_seen);
        let batches = futures::stream::iter(vec![
            Ok(RecordBatch::new_empty(Arc::clone(&schema))),
            Ok(RecordBatch::new_empty(Arc::clone(&schema))),
        ])
        .inspect(move |_| {
            recorder
                .lock()
                .push(Span::current().metadata().map(tracing::Metadata::name));
        });

        let result = QueryResult::new(
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), batches)),
            CacheStatus::CacheDisabled,
        );
        let request_context = RequestContext::builder(Protocol::Http)
            .with_client_trace_id(Some(Arc::from("4bf92f3577b34da6a3ce929d0e0e4736")))
            .build();
        let instrumented = instrument_query_result(
            result,
            correlation::begin_task_trace(&Span::none(), &request_context),
        );

        let batches: Vec<_> = instrumented.data.collect().await;
        assert_eq!(batches.len(), 2, "both batches must still reach the caller");

        assert_eq!(
            *spans_seen.lock(),
            vec![
                Some(correlation::TRACE_SPAN_NAME),
                Some(correlation::TRACE_SPAN_NAME)
            ],
            "every poll of the result stream must run inside the query's trace span"
        );
    }

    /// [query timeout] A query still QUEUED for an admission permit when the
    /// `runtime.query.timeout` timer elapses must return `QueryTimedOut` (not
    /// `QueryCancelled`, and not block until the permit frees). Deterministic:
    /// A holds the only permit for the whole test, so B can only exit via the
    /// timeout — the short timeout value is the subject under test, not a
    /// readiness wait.
    #[tokio::test]
    async fn query_timeout_while_queued_returns_timed_out() {
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .max_concurrent_queries(Some(1))
            .build(),
        );

        // A holds the only permit for the whole test: its unpolled stream owns
        // the permit until polled or dropped. A runs under the default
        // internal request context, which carries no timeout, so A can
        // neither time out during startup (releasing the permit early) nor
        // have its unpolled stream affected by a timer.
        let _query_a = QueryBuilder::new("SELECT 42 AS value", Arc::clone(&df))
            .build()
            .run()
            .await
            .expect("query A should run");

        let df_b = Arc::clone(&df);
        let b_err = tokio::time::timeout(
            Duration::from_secs(10),
            Arc::new(
                RequestContext::builder(Protocol::Http)
                    .with_query_timeout(Some(Duration::from_millis(500)))
                    .build(),
            )
            .scope(async move {
                QueryBuilder::new("SELECT 43 AS value", df_b)
                    .build()
                    .run()
                    .await
            }),
        )
        .await
        .expect("timed-out query B should return promptly, not block on the permit")
        .expect_err("query B should fail with a timeout");

        match b_err {
            Error::QueryTimedOut { timeout, .. } => assert_eq!(timeout, "500ms"),
            other => panic!("expected QueryTimedOut, got: {other:?}"),
        }
    }

    /// [query admission] A query whose result stream nobody reads (a client that
    /// stopped reading but keeps its connection open) is released when its
    /// `runtime.query.timeout` fires: it leaves the active-query registry and
    /// gives its admission permit back, so the next query is admitted although
    /// the timed-out stream is never polled or dropped.
    #[tokio::test(start_paused = true)]
    async fn an_unread_query_is_released_when_it_times_out() {
        use ::cache::result::query::QueryResultSource;
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .max_concurrent_queries(Some(1))
            .build(),
        );

        // A takes the only permit; its result stream is held and never polled.
        let query_a_id = uuid::Uuid::new_v4();
        let df_a = Arc::clone(&df);
        let query_a = Arc::new(
            RequestContext::builder(Protocol::Http)
                .with_query_timeout(Some(Duration::from_millis(500)))
                .build(),
        )
        .scope(async move {
            QueryBuilder::new("SELECT 42 AS value", df_a)
                .query_id(query_a_id)
                .build()
                .run()
                .await
        })
        .await
        .expect("query A should run");

        let df_b = Arc::clone(&df);
        tokio::time::timeout(Duration::from_secs(10), async move {
            QueryBuilder::new("SELECT 43 AS value", df_b)
                .build()
                .run()
                .await
                .map(|_query| ())
        })
        .await
        .expect("query B must be admitted once A times out, although A's stream is never read")
        .expect("query B should run");
        assert!(
            df.query_cancel_registry()
                .list_all()
                .iter()
                .all(|info| info.query_id != query_a_id),
            "the timed-out query A must leave the active-query registry"
        );

        // Read later, A's stream reports its timeout, then ends.
        let QueryResultSource::Stream {
            data: mut a_data, ..
        } = query_a.into_source()
        else {
            panic!("query A must not be a results-cache hit");
        };
        let error = a_data
            .next()
            .await
            .expect("the timed-out stream must report its timeout")
            .expect_err("the timed-out stream must not return rows");
        assert!(
            error
                .to_string()
                .contains("exceeded the configured timeout"),
            "expected the timeout error, got {error}"
        );
        assert!(a_data.next().await.is_none());
    }

    /// Registers `waiting`, a table whose scan returns at once but whose rows
    /// never arrive, like a source that stops answering after a query starts
    /// reading it.
    fn register_waiting_table(df: &crate::datafusion::DataFusion) {
        #[derive(Debug)]
        struct NoRows(arrow::datatypes::SchemaRef);

        impl datafusion::physical_plan::streaming::PartitionStream for NoRows {
            fn schema(&self) -> &arrow::datatypes::SchemaRef {
                &self.0
            }

            fn execute(
                &self,
                _ctx: Arc<datafusion::execution::TaskContext>,
            ) -> datafusion::execution::SendableRecordBatchStream {
                Box::pin(
                    datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                        Arc::clone(&self.0),
                        futures::stream::pending(),
                    ),
                )
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let table = datafusion::catalog::streaming::StreamingTable::try_new(
            Arc::clone(&schema),
            vec![Arc::new(NoRows(schema))],
        )
        .expect("build the table");
        df.ctx
            .register_table("waiting", Arc::new(table))
            .expect("register the table");
    }

    /// [query admission] A query whose last read found no row yet (its source
    /// has not answered) and that is then no longer read is released when its
    /// `runtime.query.timeout` fires, so the next query is admitted.
    #[tokio::test(start_paused = true)]
    async fn a_query_left_waiting_on_its_source_is_released_when_it_times_out() {
        use ::cache::result::query::QueryResultSource;
        use futures::FutureExt as _;
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .max_concurrent_queries(Some(1))
            .build(),
        );
        register_waiting_table(&df);

        let query_a_id = uuid::Uuid::new_v4();
        let df_a = Arc::clone(&df);
        let query_a = Arc::new(
            RequestContext::builder(Protocol::Http)
                .with_query_timeout(Some(Duration::from_millis(500)))
                .build(),
        )
        .scope(async move {
            QueryBuilder::new("SELECT id FROM waiting", df_a)
                .query_id(query_a_id)
                .build()
                .run()
                .await
        })
        .await
        .expect("query A should run");
        let QueryResultSource::Stream {
            data: mut a_data, ..
        } = query_a.into_source()
        else {
            panic!("query A must not be a results-cache hit");
        };
        // One read finds no row yet; after it, nothing reads A again.
        assert!(
            a_data.next().now_or_never().is_none(),
            "query A's source has no rows to return"
        );

        let df_b = Arc::clone(&df);
        tokio::time::timeout(Duration::from_secs(10), async move {
            QueryBuilder::new("SELECT 43 AS value", df_b)
                .build()
                .run()
                .await
                .map(|_query| ())
        })
        .await
        .expect("query B must be admitted once A times out, although A is no longer read")
        .expect("query B should run");
        assert!(
            df.query_cancel_registry()
                .list_all()
                .iter()
                .all(|info| info.query_id != query_a_id),
            "the timed-out query A must leave the active-query registry"
        );
    }

    /// A table whose `scan` never returns, like a source that stops answering
    /// while the query is planned.
    #[derive(Debug)]
    struct StalledScanTable {
        schema: arrow::datatypes::SchemaRef,
    }

    #[async_trait::async_trait]
    impl datafusion::catalog::TableProvider for StalledScanTable {
        fn schema(&self) -> arrow::datatypes::SchemaRef {
            Arc::clone(&self.schema)
        }

        fn table_type(&self) -> datafusion::datasource::TableType {
            datafusion::datasource::TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&[usize]>,
            _filters: &[datafusion::prelude::Expr],
            _limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            std::future::pending().await
        }
    }

    /// [query timeout] A query whose planning waits on a stalled source must
    /// return `QueryTimedOut` when `runtime.query.timeout` elapses.
    #[tokio::test]
    async fn query_timeout_while_planning_returns_timed_out() {
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );
        df.ctx
            .register_table(
                "stalled",
                Arc::new(StalledScanTable {
                    schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                }),
            )
            .expect("register the table");

        let err = tokio::time::timeout(
            Duration::from_secs(10),
            Arc::new(
                RequestContext::builder(Protocol::Http)
                    .with_query_timeout(Some(Duration::from_millis(500)))
                    .build(),
            )
            .scope(async move {
                QueryBuilder::new("SELECT id FROM stalled", df)
                    .build()
                    .run()
                    .await
            }),
        )
        .await
        .expect("the query should stop at its timeout, not wait for planning")
        .expect_err("the query should fail with a timeout");

        match err {
            Error::QueryTimedOut { timeout, .. } => assert_eq!(timeout, "500ms"),
            other => panic!("expected QueryTimedOut, got: {other:?}"),
        }
    }

    /// [query timeout] A timeout that elapses while the result stream is still
    /// being consumed must terminate the stream with a `QueryTimedOut` error
    /// recognized by `is_timeout_error` (the ADBC TIMEOUT-vs-CANCELLED
    /// distinction). The sleep is the subject under test (letting the armed
    /// timer elapse), not a readiness wait.
    #[tokio::test]
    async fn query_timeout_terminates_result_stream() {
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        // A 1s budget is generous enough that startup (planning/admission)
        // cannot plausibly consume it on a loaded CI host, so the query
        // reliably returns a stream before the timer fires.
        let df_q = Arc::clone(&df);
        let mut result = Arc::new(
            RequestContext::builder(Protocol::Http)
                .with_query_timeout(Some(Duration::from_secs(1)))
                .build(),
        )
        .scope(async move {
            QueryBuilder::new("SELECT 42 AS value", df_q)
                .build()
                .run()
                .await
        })
        .await
        .expect("query should start successfully");

        // Let the 1s timer fire before the stream is polled (generous margin
        // for slow CI).
        tokio::time::sleep(Duration::from_millis(2500)).await;

        let err = result
            .data
            .next()
            .await
            .expect("stream should yield the timeout error, not end")
            .expect_err("stream item should be the timeout error");
        assert!(
            is_timeout_error(&err),
            "expected a timeout error, got: {err}"
        );
        assert!(
            !is_cancellation_error(&err),
            "timeout must not be classified as a plain cancellation"
        );
    }

    /// [query timeout] A query cancelled BEFORE the timeout elapses must keep
    /// its `QueryCancelled` classification even when the cancellation is only
    /// observed after the timeout would have fired: the timer stands down when
    /// the token fires first. The sleep lets the (stood-down) timer window
    /// pass, so it is the subject under test, not a readiness wait.
    #[tokio::test]
    async fn query_cancelled_before_timeout_stays_cancelled() {
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        // A 1s budget is generous enough that startup (planning/admission)
        // cannot plausibly consume it on a loaded CI host, so the explicit
        // cancel below reliably lands before the timer fires.
        let cancel_token = CancellationToken::new();
        let df_q = Arc::clone(&df);
        let token_q = cancel_token.clone();
        let mut result = Arc::new(
            RequestContext::builder(Protocol::Http)
                .with_query_timeout(Some(Duration::from_secs(1)))
                .build(),
        )
        .scope(async move {
            QueryBuilder::new("SELECT 42 AS value", df_q)
                .cancellation_token(token_q)
                .build()
                .run()
                .await
        })
        .await
        .expect("query should start successfully");

        // Cancel first, then let the 1s timeout window pass before the
        // stream observes anything.
        cancel_token.cancel();
        tokio::time::sleep(Duration::from_millis(2500)).await;

        let err = result
            .data
            .next()
            .await
            .expect("stream should yield the cancellation error, not end")
            .expect_err("stream item should be the cancellation error");
        assert!(
            is_cancellation_error(&err),
            "expected a cancellation error, got: {err}"
        );
        assert!(
            !is_timeout_error(&err),
            "a pre-timeout cancel must not be reclassified as a timeout"
        );
    }

    /// [query timeout] Internal runtime queries (health checks, acceleration
    /// refreshes — anything under `Protocol::Internal`) are exempt from
    /// `runtime.query.timeout`: the request context skips the app-derived
    /// timeout for the internal protocol. With a 50ms timeout configured on
    /// the app and a 500ms pause before draining, the stream must still
    /// deliver results. The pause lets a wrongly-armed timer fire, so it is
    /// the subject under test, not a readiness wait.
    #[tokio::test]
    async fn query_timeout_exempts_internal_queries() {
        use std::time::Duration;
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .build(),
        );

        let mut app = app::AppBuilder::new("test").build();
        app.runtime.query = Some(spicepod::component::runtime::Query {
            timeout: Some("50ms".to_string()),
            ..Default::default()
        });

        // An internal-protocol context built with the app: the app-derived
        // timeout must not apply.
        let df_q = Arc::clone(&df);
        let mut result = Arc::new(
            RequestContext::builder(Protocol::Internal)
                .with_app_opt(Some(Arc::new(app)))
                .build(),
        )
        .scope(async move {
            QueryBuilder::new("SELECT 42 AS value", df_q)
                .build()
                .run()
                .await
        })
        .await
        .expect("internal query should start successfully");

        tokio::time::sleep(Duration::from_millis(500)).await;

        let batch = result
            .data
            .next()
            .await
            .expect("internal query should yield data despite the elapsed timeout")
            .expect("internal query batch should not be an error");
        assert_eq!(batch.num_rows(), 1);
    }

    #[tokio::test]
    async fn test_parameter_schema_ordering_basic() {
        use datafusion::execution::context::SessionContext;

        let ctx = SessionContext::new();

        // Test basic parameter ordering with small numbers
        let sql = "SELECT $1, $2, $3";
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("create plan");
        let schema = parameter_schema_for_plan(&plan).expect("parameter schema");

        let schema = schema.expect("should have parameters");
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        assert_eq!(field_names, vec!["$1", "$2", "$3"]);
    }

    #[tokio::test]
    async fn test_parameter_schema_ordering_with_double_digits() {
        use datafusion::execution::context::SessionContext;

        let ctx = SessionContext::new();

        // Test parameter ordering with more than 10 parameters
        let sql = "SELECT $1, $10, $11, $12, $2, $3, $4, $5, $6, $7, $8, $9";
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("create plan");
        let schema = parameter_schema_for_plan(&plan).expect("parameter schema");

        let schema = schema.expect("should have parameters");
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        // Should be sorted numerically, not lexicographically
        assert_eq!(
            field_names,
            vec![
                "$1", "$2", "$3", "$4", "$5", "$6", "$7", "$8", "$9", "$10", "$11", "$12"
            ]
        );
    }

    #[tokio::test]
    async fn test_parameter_schema_ordering_large_numbers() {
        use datafusion::execution::context::SessionContext;

        let ctx = SessionContext::new();

        // Test with larger parameter numbers to ensure numeric sorting works correctly
        let sql = "SELECT $1, $100, $11, $2, $20, $21, $3";
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("create plan");
        let schema = parameter_schema_for_plan(&plan).expect("parameter schema");

        let schema = schema.expect("should have parameters");
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        assert_eq!(
            field_names,
            vec!["$1", "$2", "$3", "$11", "$20", "$21", "$100"]
        );
    }

    #[tokio::test]
    async fn test_parameter_schema_ordering_mixed_types() {
        use datafusion::execution::context::SessionContext;

        let ctx = SessionContext::new();

        // Test with different parameter types in different positions
        let sql = "SELECT $1::text, $10::int, $2::float";
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("create plan");
        let schema = parameter_schema_for_plan(&plan).expect("parameter schema");

        let schema = schema.expect("should have parameters");
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        // Should still be ordered numerically regardless of types
        assert_eq!(field_names, vec!["$1", "$2", "$10"]);
    }

    #[tokio::test]
    async fn test_parameter_schema_empty() {
        use datafusion::execution::context::SessionContext;

        let ctx = SessionContext::new();

        // Test with no parameters
        let sql = "SELECT 1, 2, 3";
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("create plan");
        let schema = parameter_schema_for_plan(&plan).expect("parameter schema");

        assert!(schema.is_none(), "should have no parameter schema");
    }

    #[tokio::test]
    async fn test_parameter_schema_ordering_with_limit() {
        use datafusion::execution::context::SessionContext;

        let ctx = SessionContext::new();

        // Test parameter ordering when parameters are used in LIMIT clause
        let sql = "SELECT $1, $2 LIMIT $3";
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("create plan");
        let schema = parameter_schema_for_plan(&plan).expect("parameter schema");

        let schema = schema.expect("should have parameters");
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        assert_eq!(field_names, vec!["$1", "$2", "$3"]);

        // Check that $3 exists (the type may vary based on DataFusion's inference)
        let limit_field = schema.field_with_name("$3").expect("$3 field should exist");
        // The actual type may be Int64 or UInt64 depending on DataFusion's type inference
        assert!(
            limit_field.data_type() == &arrow_schema::DataType::UInt64
                || limit_field.data_type() == &arrow_schema::DataType::Int64,
            "Expected UInt64 or Int64, got {:?}",
            limit_field.data_type()
        );
    }

    #[tokio::test]
    async fn test_parameter_schema_ordering_non_standard_names() {
        use std::collections::HashMap;

        // Test edge case with non-standard parameter names

        let mut param_types = HashMap::new();
        param_types.insert("$1".to_string(), Some(arrow_schema::DataType::Int64));
        param_types.insert("$10".to_string(), Some(arrow_schema::DataType::Utf8));
        param_types.insert(
            "non_numeric_param".to_string(),
            Some(arrow_schema::DataType::Boolean),
        );
        param_types.insert("$2".to_string(), Some(arrow_schema::DataType::Float64));
        param_types.insert(
            "another_param".to_string(),
            Some(arrow_schema::DataType::Int32),
        );

        // Manually set parameter types for testing - we need to create a plan that would have these parameters
        // For testing purposes, we'll just test the sorting logic directly
        let mut parameters: Vec<(String, arrow_schema::DataType)> = param_types
            .into_iter()
            .map(|(name, dt)| (name, dt.unwrap_or(arrow_schema::DataType::UInt64)))
            .collect();

        // Apply the same sorting logic as in parameter_schema_for_plan
        parameters.sort_by(|a, b| {
            let parse_param_num =
                |param_name: &str| -> Option<u32> { param_name.strip_prefix('$')?.parse().ok() };

            let a_num = parse_param_num(&a.0);
            let b_num = parse_param_num(&b.0);

            match (a_num, b_num) {
                (Some(a), Some(b)) => a.cmp(&b),
                (Some(_), None) => std::cmp::Ordering::Less, // numeric params come before non-numeric
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => a.0.cmp(&b.0), // fallback to lexicographic for non-numeric params
            }
        });

        let param_names: Vec<&str> = parameters.iter().map(|(name, _)| name.as_str()).collect();

        // Numeric parameters should come first, sorted numerically
        // Then non-numeric parameters sorted lexicographically
        assert_eq!(
            param_names,
            vec!["$1", "$2", "$10", "another_param", "non_numeric_param"]
        );
    }

    #[test]
    fn test_write_to_json_value_keeps_null_fields() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("last_modified_by", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef,
                Arc::new(StringArray::from(vec![Option::<&str>::None])) as ArrayRef,
            ],
        )
        .expect("to create record batch");

        let value = write_to_json_value(&[batch]).expect("to serialize JSON");

        assert_eq!(
            value,
            json!([
                {
                    "id": 1,
                    "last_modified_by": null
                }
            ])
        );
    }

    #[test]
    fn test_write_to_json_value_handles_json_union_fields() {
        let DataType::Union(fields, UnionMode::Sparse) = &*JSON_UNION_DATA_TYPE else {
            panic!("JSON union data type should be a sparse union");
        };

        let union_array = UnionArray::try_new(
            fields.clone(),
            Buffer::from_vec(vec![6_i8, 4_i8, 0_i8]).into(),
            None,
            vec![
                Arc::new(NullArray::new(3)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![None, None, None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![None, None, None])) as ArrayRef,
                Arc::new(arrow::array::Float64Array::from(vec![None, None, None])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Option::<&str>::None,
                    Some("draft"),
                    Option::<&str>::None,
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Option::<&str>::None,
                    Option::<&str>::None,
                    Option::<&str>::None,
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some(r#"{"enabled":true}"#),
                    Option::<&str>::None,
                    Option::<&str>::None,
                ])) as ArrayRef,
            ],
        )
        .expect("to create JSON union array");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("sandbox", JSON_UNION_DATA_TYPE.clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2_i64, 3_i64])) as ArrayRef,
                Arc::new(union_array) as ArrayRef,
            ],
        )
        .expect("to create record batch");

        let value = write_to_json_value(&[batch]).expect("to serialize JSON");

        assert_eq!(
            value,
            json!([
                {
                    "id": 1,
                    "sandbox": {
                        "enabled": true
                    }
                },
                {
                    "id": 2,
                    "sandbox": "draft"
                },
                {
                    "id": 3,
                    "sandbox": null
                }
            ])
        );
    }

    #[test]
    fn test_write_to_json_value_handles_nested_json_union_fields() {
        let DataType::Union(fields, UnionMode::Sparse) = &*JSON_UNION_DATA_TYPE else {
            panic!("JSON union data type should be a sparse union");
        };

        let union_array = UnionArray::try_new(
            fields.clone(),
            Buffer::from_vec(vec![6_i8]).into(),
            None,
            vec![
                Arc::new(NullArray::new(1)) as ArrayRef,
                Arc::new(BooleanArray::from(vec![None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![None])) as ArrayRef,
                Arc::new(arrow::array::Float64Array::from(vec![None])) as ArrayRef,
                Arc::new(StringArray::from(vec![Option::<&str>::None])) as ArrayRef,
                Arc::new(StringArray::from(vec![Option::<&str>::None])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some(r#"{"enabled":true}"#)])) as ArrayRef,
            ],
        )
        .expect("to create JSON union array");

        let payload_fields = vec![Arc::new(Field::new(
            "sandbox",
            JSON_UNION_DATA_TYPE.clone(),
            true,
        ))];
        let payload_array = StructArray::new(
            payload_fields.clone().into(),
            vec![Arc::new(union_array) as ArrayRef],
            None,
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Struct(payload_fields.into()), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef,
                Arc::new(payload_array) as ArrayRef,
            ],
        )
        .expect("to create record batch");

        let value = write_to_json_value(&[batch]).expect("to serialize JSON");

        assert_eq!(
            value,
            json!([
                {
                    "id": 1,
                    "payload": {
                        "sandbox": {
                            "enabled": true
                        }
                    }
                }
            ])
        );
    }

    struct TestExecutionPlan {
        metrics: Option<MetricsSet>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        properties: Arc<PlanProperties>,
        statistics: Option<Statistics>,
    }

    impl TestExecutionPlan {
        fn new(metrics: Option<MetricsSet>, children: Vec<Arc<dyn ExecutionPlan>>) -> Self {
            Self::new_with_schema(metrics, children, Arc::new(Schema::empty()))
        }

        fn new_with_schema(
            metrics: Option<MetricsSet>,
            children: Vec<Arc<dyn ExecutionPlan>>,
            schema: Arc<Schema>,
        ) -> Self {
            Self {
                metrics,
                children,
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Final,
                    Boundedness::Bounded,
                )),
                statistics: None,
            }
        }

        fn with_statistics(statistics: Statistics) -> Self {
            Self {
                statistics: Some(statistics),
                ..Self::new(None, vec![])
            }
        }

        fn with_statistics_and_schema(statistics: Statistics, schema: Arc<Schema>) -> Self {
            Self {
                statistics: Some(statistics),
                ..Self::new_with_schema(None, vec![], schema)
            }
        }
    }

    impl Debug for TestExecutionPlan {
        fn fmt(&self, _f: &mut Formatter<'_>) -> std::fmt::Result {
            unimplemented!("Not used in tests")
        }
    }

    impl DisplayAs for TestExecutionPlan {
        fn fmt_as(&self, _t: DisplayFormatType, _f: &mut Formatter) -> std::fmt::Result {
            unimplemented!("Not used in tests")
        }
    }

    impl ExecutionPlan for TestExecutionPlan {
        fn name(&self) -> &'static str {
            "TestExecutionPlan"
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
            self.children.iter().collect()
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn metrics(&self) -> Option<MetricsSet> {
            self.metrics.clone()
        }

        fn partition_statistics(
            &self,
            _partition: Option<usize>,
        ) -> datafusion::common::Result<Arc<Statistics>> {
            Ok(Arc::new(self.statistics.clone().unwrap_or_else(|| {
                Statistics::new_unknown(self.schema().as_ref())
            })))
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> datafusion::common::Result<SendableRecordBatchStream> {
            unimplemented!("Not used in tests")
        }
    }

    fn request_context_with_flight_batch_size(
        protocol: Protocol,
        batch_size: FlightBatchSize,
    ) -> RequestContext {
        let mut app = app::App::default();
        app.runtime.flight = Some(Flight {
            batch_size,
            ..Flight::default()
        });

        RequestContext::builder(protocol)
            .with_extension(AppContextExtension::new(Some(Arc::new(app))))
            .build()
    }

    fn session_with_finite_memory_limit(batch_size: usize, memory_limit: usize) -> SessionState {
        let runtime_env = RuntimeEnvBuilder::default()
            .with_memory_limit(memory_limit, 1.0)
            .build_arc()
            .expect("runtime env should build");
        SessionContext::new_with_config_rt(
            SessionConfig::new().with_batch_size(batch_size),
            runtime_env,
        )
        .state()
    }

    #[test]
    fn adaptive_flight_batch_size_uses_max_for_large_estimates() {
        let session =
            SessionContext::new_with_config(SessionConfig::new().with_batch_size(8192)).state();
        let request_context = request_context_with_flight_batch_size(
            Protocol::FlightSQL,
            FlightBatchSize::Adaptive { max: 131_072 },
        );
        let statistics =
            Statistics::new_unknown(&Schema::empty()).with_num_rows(Precision::Exact(100_000_000));
        let plan =
            Arc::new(TestExecutionPlan::with_statistics(statistics)) as Arc<dyn ExecutionPlan>;

        assert_eq!(
            Query::adaptive_flight_batch_size(&session, &request_context, &plan),
            Some(131_072)
        );
    }

    #[test]
    fn adaptive_flight_batch_size_honors_query_memory_limit() {
        let session = session_with_finite_memory_limit(8192, 128 * 1024 * 1024);
        let request_context = request_context_with_flight_batch_size(
            Protocol::FlightSQL,
            FlightBatchSize::Adaptive { max: 131_072 },
        );
        let statistics = Statistics::new_unknown(&Schema::empty())
            .with_num_rows(Precision::Exact(100_000_000))
            .with_total_byte_size(Precision::Exact(100_000_000 * 1024));
        let plan =
            Arc::new(TestExecutionPlan::with_statistics(statistics)) as Arc<dyn ExecutionPlan>;

        assert_eq!(
            Query::adaptive_flight_batch_size(&session, &request_context, &plan),
            Some(16_384)
        );
    }

    #[test]
    fn adaptive_flight_batch_size_skips_unknown_row_size_with_finite_memory_limit() {
        let session = session_with_finite_memory_limit(8192, 128 * 1024 * 1024);
        let request_context = request_context_with_flight_batch_size(
            Protocol::FlightSQL,
            FlightBatchSize::Adaptive { max: 131_072 },
        );
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
        let statistics =
            Statistics::new_unknown(schema.as_ref()).with_num_rows(Precision::Exact(100_000_000));
        let plan = Arc::new(TestExecutionPlan::with_statistics_and_schema(
            statistics, schema,
        )) as Arc<dyn ExecutionPlan>;

        assert_eq!(
            Query::adaptive_flight_batch_size(&session, &request_context, &plan),
            None
        );
    }

    #[test]
    fn adaptive_flight_batch_size_skips_non_flight_protocols() {
        let session =
            SessionContext::new_with_config(SessionConfig::new().with_batch_size(8192)).state();
        let request_context = request_context_with_flight_batch_size(
            Protocol::Http,
            FlightBatchSize::Adaptive { max: 131_072 },
        );
        let statistics =
            Statistics::new_unknown(&Schema::empty()).with_num_rows(Precision::Exact(100_000_000));
        let plan =
            Arc::new(TestExecutionPlan::with_statistics(statistics)) as Arc<dyn ExecutionPlan>;

        assert_eq!(
            Query::adaptive_flight_batch_size(&session, &request_context, &plan),
            None
        );
    }

    #[tokio::test]
    async fn test_collect_physical_plan_metrics_no_children() {
        let metrics_set = ExecutionPlanMetricsSet::new();
        MetricBuilder::new(&metrics_set).spill_count(1).add(13);
        MetricBuilder::new(&metrics_set).spill_count(2).add(7);
        MetricBuilder::new(&metrics_set).spilled_rows(2).add(100);

        let plan = Arc::new(TestExecutionPlan::new(
            Some(metrics_set.clone_inner()),
            vec![],
        )) as Arc<dyn ExecutionPlan>;

        let mut totals = PhysicalPlanMetricsTotals::default();
        collect_physical_plan_metrics(plan.as_ref(), &mut totals);

        assert_eq!(totals.produced_spills, 20);
        assert_eq!(totals.spilled_bytes, 0);
        assert_eq!(totals.spilled_rows, 100);
    }

    #[tokio::test]
    async fn test_collect_physical_plan_metrics_with_children() {
        let metrics_set = ExecutionPlanMetricsSet::new();
        MetricBuilder::new(&metrics_set).spill_count(1).add(13);
        MetricBuilder::new(&metrics_set).spill_count(2).add(7);
        MetricBuilder::new(&metrics_set).spilled_rows(2).add(100);

        let child1 = Arc::new(TestExecutionPlan::new(
            Some(metrics_set.clone_inner()),
            vec![],
        )) as Arc<dyn ExecutionPlan>;

        let child2 = Arc::new(TestExecutionPlan::new(None, vec![])) as Arc<dyn ExecutionPlan>;

        let metrics_set = ExecutionPlanMetricsSet::new();
        MetricBuilder::new(&metrics_set).spill_count(1).add(13);
        MetricBuilder::new(&metrics_set).spill_count(2).add(7);
        MetricBuilder::new(&metrics_set).spilled_rows(2).add(100);

        let plan = Arc::new(TestExecutionPlan::new(
            Some(metrics_set.clone_inner()),
            vec![child1, child2],
        )) as Arc<dyn ExecutionPlan>;

        let mut totals = PhysicalPlanMetricsTotals::default();
        collect_physical_plan_metrics(plan.as_ref(), &mut totals);

        assert_eq!(totals.produced_spills, 40);
        assert_eq!(totals.spilled_bytes, 0);
        assert_eq!(totals.spilled_rows, 200);
    }

    /// Helper: build a `SendableRecordBatchStream` from a schema and batches.
    fn stream_from_batches(
        schema: &Arc<Schema>,
        batches: Vec<RecordBatch>,
    ) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(Arc::clone(schema), {
            futures::stream::iter(batches.into_iter().map(Ok))
        }))
    }

    fn pending_stream(schema: &Arc<Schema>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(schema),
            futures::stream::pending::<DataFusionResult<RecordBatch>>(),
        ))
    }

    struct DropFlag {
        dropped: Arc<AtomicBool>,
    }

    impl DropFlag {
        fn new(dropped: Arc<AtomicBool>) -> Self {
            Self { dropped }
        }
    }

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    fn assert_query_cancelled(error: DataFusionError, expected_query_id: &str) {
        assert!(is_cancellation_error(&error));
        let DataFusionError::External(source) = error else {
            panic!("expected external cancellation error");
        };
        let cancellation = source
            .downcast_ref::<Error>()
            .expect("external error should be query cancellation");
        let Error::QueryCancelled { query_id } = cancellation else {
            panic!("expected query cancellation error");
        };
        assert_eq!(query_id, expected_query_id);
    }

    #[tokio::test]
    async fn attach_cancellation_to_stream_emits_single_cancel_then_terminates() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42])) as ArrayRef],
        )
        .expect("batch");
        let cancel_token = CancellationToken::new();
        let guard_dropped = Arc::new(AtomicBool::new(false));
        let query_id = Arc::<str>::from(uuid::Uuid::new_v4().to_string());
        let mut stream = attach_cancellation_to_stream(
            stream_from_batches(&schema, vec![batch]),
            cancel_token.clone(),
            Arc::clone(&query_id),
            QueryTimeoutState::default(),
            DropFlag::new(Arc::clone(&guard_dropped)),
        );

        let first = stream
            .next()
            .await
            .expect("stream should emit the first batch")
            .expect("first batch should succeed");
        assert_eq!(first.num_rows(), 1);
        assert!(!guard_dropped.load(Ordering::SeqCst));

        cancel_token.cancel();
        let cancellation = stream
            .next()
            .await
            .expect("stream should emit one cancellation error");
        assert_query_cancelled(
            cancellation.expect_err("second item should be cancellation"),
            &query_id,
        );
        assert!(guard_dropped.load(Ordering::SeqCst));
        assert!(stream.next().await.is_none());
    }

    /// A read that waits on a stream that never wakes its reader ends with the
    /// cancellation error when the query is cancelled.
    #[tokio::test(start_paused = true)]
    async fn a_read_waiting_on_a_silent_stream_ends_when_the_query_is_cancelled() {
        let cancel_token = CancellationToken::new();
        let guard_dropped = Arc::new(AtomicBool::new(false));
        let query_id = Arc::<str>::from(uuid::Uuid::new_v4().to_string());
        let mut stream = attach_cancellation_to_item_stream(
            futures::stream::pending::<Result<RecordBatch, DataFusionError>>(),
            cancel_token.clone(),
            Arc::clone(&query_id),
            QueryTimeoutState::default(),
            DropFlag::new(Arc::clone(&guard_dropped)),
        );
        let read = tokio::spawn(async move { stream.next().await });
        // The read polls the stream and waits.
        tokio::task::yield_now().await;
        assert!(!read.is_finished());

        cancel_token.cancel();
        let item = tokio::time::timeout(std::time::Duration::from_secs(10), read)
            .await
            .expect("the waiting read must end when the query is cancelled")
            .expect("the read task should not panic")
            .expect("the read should return the cancellation error");
        assert_query_cancelled(
            item.expect_err("the read should return the cancellation error"),
            &query_id,
        );
        assert!(guard_dropped.load(Ordering::SeqCst));
    }

    /// A stream read to its end releases the query at once, also while the
    /// consumer still holds the stream (a cached raw result is served through
    /// the item wrapper with no adapter that drops it at its end).
    #[tokio::test]
    async fn a_stream_read_to_its_end_releases_the_query_while_it_is_held() {
        let guard_dropped = Arc::new(AtomicBool::new(false));
        let mut stream = attach_cancellation_to_item_stream(
            futures::stream::iter([Ok::<_, DataFusionError>(42)]),
            CancellationToken::new(),
            Arc::from(uuid::Uuid::new_v4().to_string()),
            QueryTimeoutState::default(),
            DropFlag::new(Arc::clone(&guard_dropped)),
        );
        assert_eq!(
            stream
                .next()
                .await
                .expect("the stream should return its item")
                .expect("the item should succeed"),
            42
        );
        assert!(!guard_dropped.load(Ordering::SeqCst));
        assert!(stream.next().await.is_none());
        assert!(
            guard_dropped.load(Ordering::SeqCst),
            "the query must be released when its stream ends"
        );
        drop(stream);
    }

    #[tokio::test]
    async fn a_cancelled_cache_hit_finishes_through_the_tracker() {
        // source → cancel → tracker: a token that is already cancelled is an
        // error the tracker sees, instead of dropping an unpolled tracked
        // stream (the race after `serve_probed_hit`).
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42])) as ArrayRef],
        )
        .expect("batch");
        let cancel_token = CancellationToken::new();
        cancel_token.cancel();
        let request_context = Arc::new(RequestContextBuilder::new(Protocol::Internal).build());
        let query_id = Arc::<str>::from(uuid::Uuid::new_v4().to_string());
        let tracker = QueryTracker {
            accelerator_engine: None,
            task_history_enabled: false,
            log_errors: spicepod::component::runtime::QueryErrorLogging::None,
            captured_output_enabled: false,
            schema: None,
            query_duration_secs: None,
            query_execution_duration_secs: None,
            rows_produced: 0,
            results_cache_hit: Some(true),
            writes: None,
            sql: None,
            is_accelerated: None,
            error_message: None,
            error_code: None,
            query_duration_timer: tokio::time::Instant::now(),
            query_execution_duration_timer: tokio::time::Instant::now(),
            datasets: Arc::new(HashSet::new()),
        };
        let mut result = assemble_cached_query_result(
            QueryResult::new(
                stream_from_batches(&schema, vec![batch]),
                CacheStatus::CacheHit,
            ),
            Some(tracker),
            request_context,
            tracing::Span::current(),
            CachedHitCancel {
                token: cancel_token,
                query_id: Arc::clone(&query_id),
                timeout_state: QueryTimeoutState::default(),
                guard: (),
            },
        );
        let cancellation = result
            .data
            .next()
            .await
            .expect("assembled hit should emit cancellation");
        assert_query_cancelled(
            cancellation.expect_err("first item should be cancellation"),
            &query_id,
        );
        assert!(result.data.next().await.is_none());
    }

    #[tokio::test]
    async fn a_cancelled_raw_cache_hit_finishes_through_the_tracker() {
        use ::cache::result::query::{QueryResultSource, wrap_raw_batches};

        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42])) as ArrayRef],
        )
        .expect("batch");
        let cancel_token = CancellationToken::new();
        cancel_token.cancel();
        let request_context = Arc::new(RequestContextBuilder::new(Protocol::Internal).build());
        let query_id = Arc::<str>::from(uuid::Uuid::new_v4().to_string());
        let tracker = QueryTracker {
            accelerator_engine: None,
            task_history_enabled: false,
            log_errors: spicepod::component::runtime::QueryErrorLogging::None,
            captured_output_enabled: false,
            schema: None,
            query_duration_secs: None,
            query_execution_duration_secs: None,
            rows_produced: 0,
            results_cache_hit: Some(true),
            writes: None,
            sql: None,
            is_accelerated: None,
            error_message: None,
            error_code: None,
            query_duration_timer: tokio::time::Instant::now(),
            query_execution_duration_timer: tokio::time::Instant::now(),
            datasets: Arc::new(HashSet::new()),
        };
        let result = assemble_cached_query_result(
            QueryResult::from_cached_raw(
                wrap_raw_batches(vec![batch]),
                Arc::clone(&schema),
                CacheStatus::CacheHit,
            ),
            Some(tracker),
            request_context,
            tracing::Span::current(),
            CachedHitCancel {
                token: cancel_token,
                query_id: Arc::clone(&query_id),
                timeout_state: QueryTimeoutState::default(),
                guard: (),
            },
        );
        match result.into_source() {
            QueryResultSource::CachedRaw { mut data, .. } => {
                let cancellation = data
                    .next()
                    .await
                    .expect("assembled raw hit should emit cancellation");
                assert_query_cancelled(
                    cancellation.expect_err("first item should be cancellation"),
                    &query_id,
                );
                assert!(data.next().await.is_none());
            }
            QueryResultSource::Stream { .. } => {
                panic!("from_cached_raw must assemble QueryResultSource::CachedRaw")
            }
        }
    }

    #[tokio::test]
    async fn a_cancelled_raw_cache_hit_is_observed_on_query_result_data() {
        use ::cache::result::query::wrap_raw_batches;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42])) as ArrayRef],
        )
        .expect("batch");
        let cancel_token = CancellationToken::new();
        cancel_token.cancel();
        let request_context = Arc::new(RequestContextBuilder::new(Protocol::Internal).build());
        let query_id = Arc::<str>::from(uuid::Uuid::new_v4().to_string());
        let tracker = QueryTracker {
            accelerator_engine: None,
            task_history_enabled: false,
            log_errors: spicepod::component::runtime::QueryErrorLogging::None,
            captured_output_enabled: false,
            schema: None,
            query_duration_secs: None,
            query_execution_duration_secs: None,
            rows_produced: 0,
            results_cache_hit: Some(true),
            writes: None,
            sql: None,
            is_accelerated: None,
            error_message: None,
            error_code: None,
            query_duration_timer: tokio::time::Instant::now(),
            query_execution_duration_timer: tokio::time::Instant::now(),
            datasets: Arc::new(HashSet::new()),
        };
        let mut result = assemble_cached_query_result(
            QueryResult::from_cached_raw(
                wrap_raw_batches(vec![batch]),
                Arc::clone(&schema),
                CacheStatus::CacheHit,
            ),
            Some(tracker),
            request_context,
            tracing::Span::current(),
            CachedHitCancel {
                token: cancel_token,
                query_id: Arc::clone(&query_id),
                timeout_state: QueryTimeoutState::default(),
                guard: (),
            },
        );
        let cancellation = result
            .data
            .next()
            .await
            .expect("assembled raw hit `.data` should emit cancellation");
        assert_query_cancelled(
            cancellation.expect_err("first `.data` item should be cancellation"),
            &query_id,
        );
        assert!(result.data.next().await.is_none());
    }

    #[tokio::test]
    async fn attach_cancellation_to_stream_wakes_pending_next_on_cancel() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let cancel_token = CancellationToken::new();
        let guard_dropped = Arc::new(AtomicBool::new(false));
        let query_id = Arc::<str>::from(uuid::Uuid::new_v4().to_string());
        let mut stream = attach_cancellation_to_stream(
            pending_stream(&schema),
            cancel_token.clone(),
            Arc::clone(&query_id),
            QueryTimeoutState::default(),
            DropFlag::new(Arc::clone(&guard_dropped)),
        );

        let pending_next = tokio::spawn(async move { stream.next().await });
        tokio::task::yield_now().await;
        cancel_token.cancel();

        let cancellation = pending_next
            .await
            .expect("pending stream task should complete")
            .expect("pending stream should emit cancellation");
        assert_query_cancelled(
            cancellation.expect_err("pending item should be cancellation"),
            &query_id,
        );
        assert!(guard_dropped.load(Ordering::SeqCst));
    }

    /// The task-history errors recorded while `consume` reads a tracked
    /// two-batch stream and then drops it, each as `<span>: <message>`.
    async fn task_history_errors_after<F, Fut>(consume: F) -> Vec<String>
    where
        F: FnOnce(SendableRecordBatchStream) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        use tracing_subscriber::layer::{Context, SubscriberExt};

        #[derive(Clone, Default)]
        struct TaskHistoryErrors(Arc<parking_lot::Mutex<Vec<String>>>);

        impl<S> tracing_subscriber::Layer<S> for TaskHistoryErrors
        where
            S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
        {
            fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
                struct Message<'a>(&'a mut String);
                impl tracing::field::Visit for Message<'_> {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        if field.name() == "message" {
                            *self.0 = format!("{value:?}");
                        }
                    }
                }
                let metadata = event.metadata();
                if metadata.target() == "task_history" && *metadata.level() == tracing::Level::ERROR
                {
                    let mut message = String::new();
                    event.record(&mut Message(&mut message));
                    let span = ctx.event_span(event).map_or("", |span| span.name());
                    self.0.lock().push(format!("{span}: {message}"));
                }
            }
        }

        let errors = TaskHistoryErrors::default();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(errors.clone()));

        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let batch = |value: i64| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![value])) as ArrayRef],
            )
            .expect("batch")
        };
        let tracker = QueryTracker {
            accelerator_engine: None,
            task_history_enabled: true,
            log_errors: spicepod::component::runtime::QueryErrorLogging::None,
            captured_output_enabled: true,
            schema: None,
            query_duration_secs: None,
            query_execution_duration_secs: None,
            rows_produced: 0,
            results_cache_hit: None,
            writes: None,
            sql: None,
            is_accelerated: None,
            error_message: None,
            error_code: None,
            query_duration_timer: tokio::time::Instant::now(),
            query_execution_duration_timer: tokio::time::Instant::now(),
            datasets: Arc::new(HashSet::new()),
        };
        let stream = attach_query_tracker_to_stream(
            tracing::info_span!("sql_query"),
            Arc::new(RequestContextBuilder::new(Protocol::Http).build()),
            Some(tracker),
            stream_from_batches(&schema, vec![batch(1), batch(2)]),
        );
        consume(stream).await;

        errors.0.lock().clone()
    }

    /// Regression test for #15741: a client that disconnects drops the result
    /// stream before its end, and the query's task-history row must record an
    /// error rather than a success.
    #[tokio::test]
    async fn a_result_stream_dropped_before_its_end_records_a_cancellation() {
        let errors = task_history_errors_after(|mut stream| async move {
            stream.next().await.expect("first batch").expect("ok");
            drop(stream);
        })
        .await;
        assert_eq!(
            errors,
            ["sql_query: Query was cancelled before its results were fully read"]
        );
    }

    /// A stream read to its end succeeded, and dropping it afterwards must not
    /// record an error.
    #[tokio::test]
    async fn a_result_stream_read_to_its_end_records_no_error() {
        let errors = task_history_errors_after(|mut stream| async move {
            while let Some(batch) = stream.next().await {
                batch.expect("ok");
            }
            drop(stream);
        })
        .await;
        assert!(errors.is_empty(), "{errors:?}");
    }

    /// Collect all batches from a `SendableRecordBatchStream`.
    async fn collect_stream(mut stream: SendableRecordBatchStream) -> Vec<RecordBatch> {
        let mut batches = Vec::new();
        while let Some(result) = stream.next().await {
            batches.push(result.expect("unexpected error in stream"));
        }
        batches
    }

    #[tokio::test]
    async fn test_reconcile_stream_nullability_widens_non_nullable() {
        // Simulates AggregateStatistics replacing MAX(id) with a literal:
        // execution schema has non-nullable field, plan schema has nullable.
        let exec_schema = Arc::new(Schema::new(vec![Field::new(
            "max(id)",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let plan_schema = Arc::new(Schema::new(vec![Field::new(
            "max(id)",
            arrow::datatypes::DataType::Int64,
            true,
        )]));

        let batch = RecordBatch::try_new(
            Arc::clone(&exec_schema),
            vec![Arc::new(Int64Array::from(vec![42]))],
        )
        .expect("batch");

        let stream = stream_from_batches(&exec_schema, vec![batch]);
        let reconciled = reconcile_stream_nullability(stream, &plan_schema);

        // Schema should now be nullable
        assert!(
            reconciled.schema().field(0).is_nullable(),
            "field should be nullable after reconciliation"
        );

        // Batch data should be preserved
        let batches = collect_stream(reconciled).await;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert!(
            batches[0].schema().field(0).is_nullable(),
            "batch schema should also be nullable"
        );
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 array");
        assert_eq!(col.value(0), 42);
    }

    #[tokio::test]
    async fn test_reconcile_stream_nullability_no_op_when_already_matching() {
        // Both schemas agree: nullable. No wrapping needed.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "max(id)",
            arrow::datatypes::DataType::Int64,
            true,
        )]));

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42]))],
        )
        .expect("batch");

        let stream = stream_from_batches(&schema, vec![batch]);
        let reconciled = reconcile_stream_nullability(stream, &schema);

        // Schema unchanged
        assert_eq!(reconciled.schema(), schema);

        let batches = collect_stream(reconciled).await;
        assert_eq!(batches.len(), 1);
    }

    #[tokio::test]
    async fn test_reconcile_stream_nullability_no_op_when_non_nullable_in_both() {
        // Both schemas agree: non-nullable. No wrapping needed.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            arrow::datatypes::DataType::Int64,
            false,
        )]));

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10]))],
        )
        .expect("batch");

        let stream = stream_from_batches(&schema, vec![batch]);
        let reconciled = reconcile_stream_nullability(stream, &schema);

        assert!(!reconciled.schema().field(0).is_nullable());

        let batches = collect_stream(reconciled).await;
        assert_eq!(batches.len(), 1);
    }

    #[tokio::test]
    async fn test_reconcile_stream_nullability_mixed_fields() {
        // Multiple fields: only some need reconciliation.
        let exec_schema = Arc::new(Schema::new(vec![
            Field::new("name", arrow::datatypes::DataType::Utf8, true), // already nullable
            Field::new("max(id)", arrow::datatypes::DataType::Int64, false), // needs widening
            Field::new("count", arrow::datatypes::DataType::Int64, false), // stays non-nullable
        ]));
        let plan_schema = Arc::new(Schema::new(vec![
            Field::new("name", arrow::datatypes::DataType::Utf8, true),
            Field::new("max(id)", arrow::datatypes::DataType::Int64, true), // nullable in plan
            Field::new("count", arrow::datatypes::DataType::Int64, false),  // non-nullable in plan
        ]));

        let batch = RecordBatch::try_new(
            Arc::clone(&exec_schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["a"])),
                Arc::new(Int64Array::from(vec![42])),
                Arc::new(Int64Array::from(vec![10])),
            ],
        )
        .expect("batch");

        let stream = stream_from_batches(&exec_schema, vec![batch]);
        let reconciled = reconcile_stream_nullability(stream, &plan_schema);

        let schema = reconciled.schema();
        assert!(schema.field(0).is_nullable(), "name stays nullable");
        assert!(schema.field(1).is_nullable(), "max(id) widened to nullable");
        assert!(!schema.field(2).is_nullable(), "count stays non-nullable");

        let batches = collect_stream(reconciled).await;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].schema(), schema);
    }

    #[tokio::test]
    async fn test_reconcile_stream_nullability_field_count_mismatch() {
        // Different field counts: return stream unchanged.
        let exec_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let plan_schema = Arc::new(Schema::new(vec![
            Field::new("a", arrow::datatypes::DataType::Int64, true),
            Field::new("b", arrow::datatypes::DataType::Int64, true),
        ]));

        let batch = RecordBatch::try_new(
            Arc::clone(&exec_schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .expect("batch");

        let stream = stream_from_batches(&exec_schema, vec![batch]);
        let reconciled = reconcile_stream_nullability(stream, &plan_schema);

        // Should be unchanged — no widening when field counts differ
        assert!(!reconciled.schema().field(0).is_nullable());
    }

    #[tokio::test]
    async fn test_reconcile_stream_nullability_empty_stream() {
        let exec_schema = Arc::new(Schema::new(vec![Field::new(
            "max(id)",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let plan_schema = Arc::new(Schema::new(vec![Field::new(
            "max(id)",
            arrow::datatypes::DataType::Int64,
            true,
        )]));

        let stream = stream_from_batches(&exec_schema, vec![]);
        let reconciled = reconcile_stream_nullability(stream, &plan_schema);

        assert!(reconciled.schema().field(0).is_nullable());

        let batches = collect_stream(reconciled).await;
        assert_eq!(batches, [] as [RecordBatch; 0]);
    }

    #[tokio::test]
    async fn test_prepare_physical_plan_for_sync_results_preserves_ordered_rows() {
        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::{
            datasource::MemTable, execution::context::SessionContext, prelude::SessionConfig,
        };

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from_iter_values(0..32))],
        )
        .expect("batch");
        let table = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]]).expect("table");
        ctx.register_table("t", Arc::new(table))
            .expect("register table");

        let dataframe = ctx
            .sql("SELECT id FROM t ORDER BY id DESC")
            .await
            .expect("sql");
        let plan = dataframe
            .create_physical_plan()
            .await
            .expect("physical plan");
        assert!(
            plan.output_ordering().is_some(),
            "expected ordered output plan"
        );

        let wrapped = Arc::new(
            RepartitionExec::try_new(plan, Partitioning::RoundRobinBatch(4)).expect("repartition"),
        ) as Arc<dyn ExecutionPlan>;
        assert!(
            wrapped.output_ordering().is_some(),
            "expected ordered output after repartition"
        );
        assert!(
            wrapped.output_partitioning().partition_count() > 1,
            "expected multi-partition output before sync rewrite"
        );

        let prepared = prepare_physical_plan_for_sync_results(wrapped).expect("prepare plan");
        assert_eq!(prepared.output_partitioning().partition_count(), 1);

        let batches = collect_stream(
            execute_stream(prepared, Arc::new(TaskContext::from(&ctx.state())))
                .expect("execute prepared plan"),
        )
        .await;

        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("int32 array")
                    .iter()
                    .map(|v| v.expect("non-null id"))
                    .collect::<Vec<_>>()
            })
            .collect();

        assert_eq!(ids, (0..32).rev().collect::<Vec<_>>());
    }
}

/// Guards the `spiceai/datafusion` fork's placeholder type-inference patches: fork
/// PRs #87 (`CASE`), #88 (infer from every operand of an expression) and #89 (stop
/// the inference failing outright), plus the two the branch carries for `LIMIT` /
/// `OFFSET` `Int64` operands and for keeping a source field's name and metadata.
///
/// Upstream's `Expr::infer_placeholder_types` types a placeholder from the other
/// operand of a binary expression, from a `BETWEEN`'s `expr`, from an `IN` list's
/// `expr` and from a `LIKE`'s `expr`, and from nothing else. The fork widens that to
/// every operand of those expressions and adds `CASE`, `IN (<subquery>)`, `CAST`,
/// `NOT` / `IS …` and unary minus; it stops the whole inference erroring when no
/// operand carries a type; and it types a placeholder used directly as `LIMIT` or
/// `OFFSET` as `Int64`.
///
/// The fork branch is re-cut per `DataFusion` major, and a patch not carried across is
/// lost silently — two of these needed re-porting by hand during the `DataFusion` 53
/// carry-forward, which is why the guard has to live here rather than in the fork.
/// What a client sees when one goes missing is either a parameterised query that
/// will not plan at all, or `$1` advertised as the `UInt64` fallback
/// [`parameter_schema_for_plan`] applies to a parameter it cannot type — so the value
/// the client binds is coerced to something other than the column it is compared
/// against.
#[cfg(test)]
mod placeholder_type_inference {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    use super::{DataFusionError, parameter_schema_for_plan};

    /// An extension type is the metadata a placeholder inferred from `tagged` has to
    /// keep: the storage type alone does not identify it.
    const EXTENSION_TYPE_NAME_KEY: &str = "ARROW:extension:name";
    const UUID_EXTENSION_TYPE: &str = "arrow.uuid";

    /// One table with a column of each type the shapes below infer from. `tagged`
    /// carries an extension type so the field-metadata carry is observable.
    fn session() -> SessionContext {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("tagged", DataType::Utf8, true).with_metadata(HashMap::from([(
                EXTENSION_TYPE_NAME_KEY.to_string(),
                UUID_EXTENSION_TYPE.to_string(),
            )])),
        ]));
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("empty mem table")),
        )
        .expect("register t");
        ctx
    }

    /// Plans `sql` the way `Query::get_schema` does — logical plan, then the
    /// analyzer — and returns the parameter schema the `FlightSQL` prepared-statement
    /// path advertises for it.
    async fn parameter_types(sql: &str) -> Result<Vec<(String, DataType)>, DataFusionError> {
        let ctx = session();
        let state = ctx.state();
        let plan = state.create_logical_plan(sql).await?;
        let analyzed =
            state
                .analyzer()
                .execute_and_check(plan, state.config_options(), |_, _| {})?;
        Ok(
            parameter_schema_for_plan(&analyzed)?.map_or_default(|schema| {
                schema
                    .fields()
                    .iter()
                    .map(|field| (field.name().clone(), field.data_type().clone()))
                    .collect()
            }),
        )
    }

    /// The parameter types of `sql` as planned, before the analyzer runs.
    ///
    /// `LIMIT` and `OFFSET` operands are typed here and only here: type coercion
    /// casts such an operand to `Int64`, and the cast is what
    /// [`parameter_schema_for_plan`] then sees instead of the placeholder itself.
    async fn planned_parameter_types(
        sql: &str,
    ) -> Result<Vec<(String, Option<DataType>)>, DataFusionError> {
        let ctx = session();
        let plan = ctx.state().create_logical_plan(sql).await?;
        let mut types: Vec<(String, Option<DataType>)> =
            plan.get_parameter_types()?.into_iter().collect();
        types.sort();
        Ok(types)
    }

    /// The shortest time a disjunction of `branches` composite-key equalities takes
    /// to plan, from SQL text to logical plan, over three tries.
    async fn disjunction_planning_time(branches: usize) -> std::time::Duration {
        let ctx = session();
        let state = ctx.state();
        let sql = format!(
            "SELECT id FROM t WHERE {}",
            (0..branches)
                .map(|i| format!("(id = {i} AND name = 'n{i}' AND tagged = 't{i}')"))
                .collect::<Vec<_>>()
                .join(" OR ")
        );
        let mut fastest = std::time::Duration::MAX;
        for _ in 0..3 {
            let started = std::time::Instant::now();
            state
                .create_logical_plan(&sql)
                .await
                .expect("plan the disjunction");
            fastest = fastest.min(started.elapsed());
        }
        fastest
    }

    /// Planning a wide disjunction that holds no placeholder grows linearly with
    /// its width. Placeholder inference runs on every planned expression, and the
    /// fork's version used to look up an operand's field at every node of the
    /// chain, rendering the operand's whole subtree each time: a lookup of 100
    /// composite keys spent ~150 ms in planning. Four times the branches must cost
    /// well under eight times the time; that walk costs sixteen times or more.
    #[tokio::test]
    async fn a_wide_disjunction_plans_in_time_linear_in_its_width() {
        let narrow = disjunction_planning_time(100).await;
        let wide = disjunction_planning_time(400).await;
        assert!(
            wide < narrow * 8,
            "planning 400 branches took {wide:?} against {narrow:?} for 100, more than \
             linear in the width"
        );
    }

    /// Every shape one of the fork patches added inference for. A missing patch
    /// leaves the placeholder untyped, which reaches the client as the `UInt64`
    /// fallback rather than the column's own type.
    #[tokio::test]
    async fn every_shape_the_fork_patches_cover_infers_its_parameter_type() {
        for (sql, expected) in [
            // A searched `CASE`'s WHEN operand is Boolean; its THEN and ELSE
            // operands take the type of the `CASE` (fork PR #87).
            (
                "SELECT CASE WHEN $1 THEN 1 ELSE 0 END FROM t",
                DataType::Boolean,
            ),
            (
                "SELECT CASE name WHEN $1 THEN 1 ELSE 0 END FROM t",
                DataType::Utf8,
            ),
            (
                "SELECT CASE WHEN id = 1 THEN name ELSE $1 END FROM t",
                DataType::Utf8,
            ),
            // The operand being bounded, and the operand being tested, are typed
            // from any sibling that has a type — not only from the one operand
            // upstream reads (fork PR #88).
            (
                "SELECT id FROM t WHERE $1 BETWEEN id AND 100",
                DataType::Int64,
            ),
            ("SELECT id FROM t WHERE $1 IN (name, 'x')", DataType::Utf8),
            ("SELECT id FROM t WHERE $1 LIKE name", DataType::Utf8),
            // An `IN (<subquery>)` types its probe from the subquery's single
            // output column.
            (
                "SELECT id FROM t WHERE $1 IN (SELECT id FROM t)",
                DataType::Int64,
            ),
            // A cast names the type outright; `NOT` and the `IS …` predicates
            // constrain their operand to Boolean; unary minus to `Int64`.
            ("SELECT CAST($1 AS BIGINT) FROM t", DataType::Int64),
            ("SELECT id FROM t WHERE NOT $1", DataType::Boolean),
            ("SELECT id FROM t WHERE ($1) IS TRUE", DataType::Boolean),
            ("SELECT -$1 FROM t", DataType::Int64),
        ] {
            let inferred = parameter_types(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql} must plan: {e}"));
            assert_eq!(
                inferred,
                vec![("$1".to_string(), expected.clone())],
                "{sql} must infer $1 as {expected}"
            );
        }
    }

    /// A `LIMIT` or `OFFSET` operand is always `Int64`, and carries no surrounding
    /// type context for the expression-level inference to work from, so the plan
    /// types it from the operand position itself.
    #[tokio::test]
    async fn a_limit_and_an_offset_placeholder_are_both_int64() {
        let inferred = planned_parameter_types("SELECT id FROM t LIMIT $1 OFFSET $2")
            .await
            .expect("limit and offset placeholders plan");
        assert_eq!(
            inferred,
            vec![
                ("$1".to_string(), Some(DataType::Int64)),
                ("$2".to_string(), Some(DataType::Int64)),
            ]
        );
    }

    /// Two placeholders compared against each other give the inference nothing to
    /// work from. That has to leave them untyped rather than fail the plan or
    /// resolve them to something: the all-operand inference of fork PR #88 returned
    /// the "no operand has a type" case as an error, which fork PR #89 turned back
    /// into leaving the placeholder alone. Upstream, which has neither patch, types
    /// both operands `Null` from each other.
    #[tokio::test]
    async fn a_comparison_of_two_placeholders_still_plans() {
        let inferred = parameter_types("SELECT id FROM t WHERE $1 = $2")
            .await
            .expect("a comparison of two untypeable placeholders must still plan");
        // Untyped parameters reach the client as the schema's `UInt64` fallback.
        assert_eq!(
            inferred,
            vec![
                ("$1".to_string(), DataType::UInt64),
                ("$2".to_string(), DataType::UInt64),
            ]
        );
    }

    /// A placeholder inferred from a column keeps that column's field, not just its
    /// storage type: an extension type lives in the field metadata, and dropping it
    /// makes an `arrow.uuid` parameter indistinguishable from a bare `Utf8` one —
    /// which is what `PREPARE` then rejects when the bound value carries the
    /// extension.
    ///
    /// This one guards against a fork-side regression rather than an upstream gap.
    /// Upstream carries the field through; the fork's own all-operand inference
    /// carried only the `DataType` for a while, and `fix: preserve field
    /// name/metadata in placeholder type inference` restored it.
    #[tokio::test]
    async fn a_placeholder_inferred_from_a_column_keeps_the_columns_metadata() {
        let ctx = session();
        let state = ctx.state();
        let plan = state
            .create_logical_plan("SELECT id FROM t WHERE tagged = $1")
            .await
            .expect("plan");
        let fields = plan.get_parameter_fields().expect("parameter fields");
        let field = fields
            .get("$1")
            .expect("$1 is a parameter of this plan")
            .as_ref()
            .expect("$1 is typed from the column it is compared against");

        assert_eq!(field.data_type(), &DataType::Utf8);
        assert_eq!(
            field
                .metadata()
                .get(EXTENSION_TYPE_NAME_KEY)
                .map(String::as_str),
            Some(UUID_EXTENSION_TYPE),
            "the extension type of `tagged` has to reach the parameter"
        );
        // A bound parameter may be NULL whatever the column says.
        assert!(field.is_nullable());
    }
}

#[cfg(test)]
mod runs_dml_tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    use super::{plan_runs_dml, sql_runs_dml, written_table};

    /// The answer from the plan and the answer from the text, which must agree.
    async fn runs_dml(sql: &str) -> bool {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ctx = SessionContext::new();
        for name in ["s", "t"] {
            let table = MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("memtable should build");
            ctx.register_table(name, Arc::new(table))
                .expect("table should register");
        }
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("statement should plan");
        let from_plan = plan_runs_dml(&plan);
        assert_eq!(from_plan, sql_runs_dml(sql), "{sql}");
        from_plan
    }

    #[tokio::test]
    async fn marks_only_statements_that_run_dml() {
        assert!(runs_dml("INSERT INTO t VALUES (1)").await);
        assert!(runs_dml("INSERT INTO t SELECT * FROM s").await);
        assert!(runs_dml("EXPLAIN ANALYZE INSERT INTO t VALUES (1)").await);
        assert!(runs_dml("DELETE FROM t WHERE id = 1").await);
        assert!(runs_dml("UPDATE t SET id = 2 WHERE id = 1").await);
        assert!(runs_dml("TRUNCATE TABLE t").await);
        assert!(!runs_dml("EXPLAIN INSERT INTO t VALUES (1)").await);
        assert!(!runs_dml("PREPARE p AS INSERT INTO t VALUES ($1)").await);
        assert!(!runs_dml("SELECT * FROM s").await);
        assert!(!runs_dml("EXPLAIN ANALYZE SELECT * FROM s").await);
        assert!(!runs_dml("CREATE TABLE u AS SELECT * FROM s").await);
    }

    #[tokio::test]
    async fn names_the_table_a_wrapped_write_targets() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ctx = SessionContext::new();
        let table =
            MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("memtable should build");
        ctx.register_table("t", Arc::new(table))
            .expect("table should register");
        for (sql, table) in [
            ("INSERT INTO t VALUES (1)", Some("t")),
            ("EXPLAIN ANALYZE INSERT INTO t VALUES (1)", Some("t")),
            ("EXPLAIN INSERT INTO t VALUES (1)", None),
            ("PREPARE p AS INSERT INTO t VALUES ($1)", None),
            ("SELECT * FROM t", None),
        ] {
            let plan = ctx
                .state()
                .create_logical_plan(sql)
                .await
                .expect("statement should plan");
            assert_eq!(
                written_table(&plan),
                table.map(datafusion::common::TableReference::bare),
                "{sql}"
            );
        }
    }

    #[test]
    fn classifies_statements_that_do_not_plan() {
        for write in [
            "INSERT INTO missing VALUES (1)",
            "UPDATE missing SET id = 2 WHERE id = 1",
            "DELETE FROM missing WHERE id = 1",
            "MERGE INTO missing USING s ON missing.id = s.id WHEN MATCHED THEN DELETE",
            "TRUNCATE TABLE missing",
            "EXPLAIN ANALYZE DELETE FROM missing WHERE id = 1",
        ] {
            assert!(sql_runs_dml(write), "{write}");
        }
        // A request of several statements is refused whole, wherever its write is.
        assert!(sql_runs_dml("SELECT 1; INSERT INTO missing VALUES (1)"));
        assert!(sql_runs_dml("INSERT INTO missing VALUES (1); SELECT 1"));
        for other in [
            "SELECT 1; SELECT 2",
            "EXPLAIN DELETE FROM missing WHERE id = 1",
            "SELECT * FROM missing",
            "EXECUTE p(1)",
            "CREATE TABLE missing (id INT)",
            "INSERT INTO",
            "",
        ] {
            assert!(!sql_runs_dml(other), "{other}");
        }
    }
}

#[cfg(test)]
mod plan_writes_tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    use super::plan_writes;

    async fn writes(sql: &str) -> bool {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ctx = SessionContext::new();
        for name in ["s", "t"] {
            let table = MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("memtable should build");
            ctx.register_table(name, Arc::new(table))
                .expect("table should register");
        }
        let plan = ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("statement should plan");
        plan_writes(&plan)
    }

    #[tokio::test]
    async fn marks_only_statements_that_write() {
        assert!(writes("INSERT INTO t SELECT * FROM s").await);
        assert!(writes("CREATE TABLE u AS SELECT * FROM s").await);
        assert!(!writes("SELECT * FROM s").await);
        assert!(!writes("EXPLAIN SELECT * FROM s").await);
    }
}
