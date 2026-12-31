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

use crate::function_support::FunctionSupport;
use crate::sql_expr::{to_spice_sql, to_sql_preserving_precedence};
use arrow::{
    array::{Array, RecordBatch, array},
    compute::cast,
    datatypes::Schema,
};
use arrow_tools::map_entries;
use async_stream::stream;
use async_trait::async_trait;
use flight_client::{
    MAX_DECODING_MESSAGE_SIZE, MAX_ENCODING_MESSAGE_SIZE,
    cookie::{CookieService, CookieStore},
    tls::{new_tls_flight_channel, new_tls_flight_channel_to_addresses, uses_tls},
    within_decompression_bound,
};
use futures::{Stream, StreamExt, TryStreamExt};
use http_egress::DestinationRefused;
use runtime_object_store::ssrf;
use snafu::prelude::*;
use std::net::{IpAddr, SocketAddr};
use std::{fmt, sync::Arc, vec};
use url::Url;

use arrow_flight::{
    FlightEndpoint, IpcMessage, Ticket,
    decode::FlightRecordBatchStream,
    error::FlightError,
    flight_service_client::FlightServiceClient,
    sql::{CommandGetTables, client::FlightSqlServiceClient},
};
use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::Session,
    common::Statistics,
    common::TableReference,
    common::utils::quote_identifier,
    datasource::TableProvider,
    error::{DataFusionError, Result as DataFusionResult},
    execution::TaskContext,
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
    physical_expr::{EquivalenceProperties, LexOrdering, PhysicalSortExpr, expressions::Column},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        SendableRecordBatchStream, SortOrderPushdownResult,
        execution_plan::{Boundedness, EmissionType},
        metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time},
        project_schema,
        stream::RecordBatchStreamAdapter,
    },
};
use runtime_request_context::{
    CLUSTER_CACHE_NAMESPACE_HEADER, CacheNamespace, resolve_request_context,
};
use tonic::codegen::Bytes;
use tonic::transport::{Channel, channel};

use crate::Read;

/// Build a W3C `traceparent` header value (`00-{trace_id}-{span_id}-{flags}`)
/// from the request context of the [`TaskContext`], if it has one. See
/// [`resolve_request_context`] for where the context comes from.
#[must_use]
pub fn trace_parent_from_task_context(context: &TaskContext) -> Option<String> {
    let request_context = resolve_request_context(context, false)?;
    Some(request_context.trace_parent().as_ref()?.to_string())
}

/// The cache namespace of the request a scan runs for, which a scan on a Spice executor
/// forwards in [`CLUSTER_CACHE_NAMESPACE_HEADER`]. A scan without a request context is
/// the runtime's own work, scoped to [`CacheNamespace::System`] as a local scan is.
fn forwarded_cache_namespace(context: &TaskContext) -> CacheNamespace {
    resolve_request_context(context, false).map_or(CacheNamespace::System, |request_context| {
        request_context.cache_namespace()
    })
}

/// The client one query runs on that a [`FlightSqlExec`] on `client`, or an operator
/// replacing it with SQL built from it, sends to the remote: `client` with the request
/// headers every such query carries. Each operator that runs a query for a
/// [`FlightSqlExec`] builds its client here, so none of them omits a header.
///
/// - `traceparent`: `trace_parent`, else the request's own, so remote spans chain back to
///   the originating request.
/// - [`CLUSTER_CACHE_NAMESPACE_HEADER`], for a Spice executor (`spice_sql`): the executor
///   runs the query without the caller's credentials, so it is told whose request the
///   query is for, and caching-mode acceleration there scopes its entries to that
///   namespace as it would locally. An executor refuses a caching-mode scan without it.
#[must_use]
pub fn client_for_query(
    client: &FlightSqlClient,
    trace_parent: Option<&str>,
    spice_sql: bool,
    context: &TaskContext,
) -> FlightSqlClient {
    let mut client = client.clone();
    let trace_parent = trace_parent
        .map(str::to_string)
        .or_else(|| trace_parent_from_task_context(context));
    if let Some(value) = trace_parent {
        client.set_header("traceparent", value);
    }
    if spice_sql {
        client.set_header(
            CLUSTER_CACHE_NAMESPACE_HEADER,
            forwarded_cache_namespace(context).to_forwarded_header_value(),
        );
    }
    client
}

pub mod auth;
pub mod federation;

use auth::{FlightSqlAuth, is_unauthenticated};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Failed to connect to the Flight server. {source} Verify configuration and try again. For details, visit https://spiceai.org/docs/components/data-connectors/flightsql#params"
    ))]
    UnableToConnectToServer { source: tonic::transport::Error },

    #[snafu(display(
        "Failed to create SQL query (flightsql). {source} An unexpected error occurred. Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    UnableToGenerateSQL { source: DataFusionError },

    #[snafu(display("Query execution failed (flightsql). {source}"))]
    UnableToQueryArrowFlight { source: FlightError },

    #[snafu(display(
        "Failed to retrieve table {table_name} schema (flightsql). {source} An internal error occurred. Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    UnableToRetrieveSchemaFromIpcMessage {
        source: arrow::error::ArrowError,
        table_name: String,
    },

    #[snafu(display(
        "Failed to detect table '{table_name}' schema (flightsql). {source} Verify the connection and try again. If the issue persists, report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    UnableToRetrieveSchemaArrow {
        source: arrow::error::ArrowError,
        table_name: String,
    },

    #[snafu(display(
        "Failed to detect table '{table_name}' schema (flightsql). {source} Verify the connection and try again. If the issue persists, report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    UnableToRetrieveSchemaFlight {
        source: FlightError,
        table_name: String,
    },

    #[snafu(display(
        "Failed to detect table '{table_name}' schema (flightsql). Ensure the table exists and try again."
    ))]
    UnableToRetrieveSchema { table_name: String },

    #[snafu(display("Invalid sort expression in sort pushdown: expected Column, got {expr}"))]
    InvalidSortExpression { expr: String },

    #[snafu(display(
        "Failed to read query results from the Flight SQL server for table {table_name} ({source}), so the query cannot return rows. \
        Cast the MAP column to a supported type in the query, or select it as a string with `to_json(<column>)`. \
        See: https://spiceai.org/docs/components/data-connectors/flightsql"
    ))]
    MapEntriesNotNormalizable {
        table_name: String,
        source: map_entries::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

pub type FlightSqlClient = FlightSqlServiceClient<CookieService<Channel>>;

#[derive(Clone)]
pub struct FlightSQLFactory {
    client: FlightSqlClient,
    endpoint: String,
    cookie_store: Arc<CookieStore>,
    function_support: Option<FunctionSupport>,
    auth: Arc<FlightSqlAuth>,
}

impl FlightSQLFactory {
    #[must_use]
    pub fn new(client: FlightSqlClient, endpoint: String, cookie_store: Arc<CookieStore>) -> Self {
        Self {
            client,
            endpoint,
            cookie_store,
            function_support: None,
            auth: Arc::new(FlightSqlAuth::none()),
        }
    }

    /// Install the federation function deny-list so Spice-only UDFs are evaluated
    /// locally instead of pushed into the Flight SQL server (#10703).
    #[must_use]
    pub fn with_function_support(mut self, function_support: FunctionSupport) -> Self {
        self.function_support = Some(function_support);
        self
    }

    /// Authenticate every call with `auth`, which logs in again when the server rejects
    /// its token.
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<FlightSqlAuth>) -> Self {
        self.auth = auth;
        self
    }
}

impl std::fmt::Debug for FlightSQLFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlightSQLFactory")
            .field("endpoint", &self.endpoint)
            .field("auth", &self.auth)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Read for FlightSQLFactory {
    async fn table_provider(
        &self,
        table_reference: TableReference,
    ) -> Result<Arc<dyn TableProvider + 'static>, Box<dyn std::error::Error + Send + Sync>> {
        let table = FlightSQLTable::create_with_auth(
            "flightsql",
            &self.endpoint,
            self.client.clone(),
            table_reference,
            Arc::clone(&self.cookie_store),
            Arc::clone(&self.auth),
        )
        .await?
        .with_function_support(self.function_support.clone());
        let table_provider = Arc::new(table);

        let table_provider = Arc::new(table_provider.create_federated_table_provider());

        Ok(table_provider)
    }
}

impl std::fmt::Debug for FlightSQLTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlightSQLTable")
            .field("name", &self.name)
            .field("table_reference", &self.table_reference)
            .field("auth", &self.auth)
            .finish_non_exhaustive()
    }
}

pub struct FlightSQLTable {
    name: &'static str,
    join_push_down_context: String,
    client: FlightSqlClient,
    table_reference: TableReference,
    schema: SchemaRef,
    cookie_store: Arc<CookieStore>,
    /// Optional statistics to attach to the scan this provider produces.
    statistics: Option<Statistics>,
    /// Federation function deny-list. Functions on the list (Spice-only UDFs such
    /// as `json_get_str`) are evaluated locally instead of pushed into the SQL
    /// sent to the Flight SQL server. See issue #10703.
    function_support: Option<FunctionSupport>,
    /// Credentials and current bearer token, shared by every scan of the table.
    auth: Arc<FlightSqlAuth>,
    spice_sql: bool,
    endpoint_locations: EndpointLocationGuard,
}

#[expect(clippy::needless_pass_by_value)]
impl FlightSQLTable {
    pub async fn create(
        name: &'static str,
        endpoint: &str,
        client: FlightSqlClient,
        table_reference: impl Into<TableReference>,
        cookie_store: Arc<CookieStore>,
    ) -> Result<Self> {
        Self::create_with_auth(
            name,
            endpoint,
            client,
            table_reference,
            cookie_store,
            Arc::new(FlightSqlAuth::none()),
        )
        .await
    }

    /// [`Self::create`], authenticating every call with `auth`.
    pub async fn create_with_auth(
        name: &'static str,
        endpoint: &str,
        client: FlightSqlClient,
        table_reference: impl Into<TableReference>,
        cookie_store: Arc<CookieStore>,
        auth: Arc<FlightSqlAuth>,
    ) -> Result<Self> {
        let table_reference: TableReference = table_reference.into();
        // The class of the endpoint's host is recorded as close as possible to the connection
        // the client made to it, before the server answers anything.
        let endpoint_locations = EndpointLocationGuard::for_endpoint(endpoint);
        endpoint_locations.pin_endpoint_host().await;
        let schema =
            Self::get_schema_with_auth(client.clone(), table_reference.clone(), &auth).await?;
        // A server is free to declare a MAP's `entries` field nullable, which the Arrow map
        // layout forbids. Correcting it here keeps the schema this table reports to the planner
        // in step with the batches `execute` hands back, which are normalized to the same shape.
        let schema = map_entries::conforming_schema(schema);
        Ok(Self {
            name,
            client,
            table_reference,
            schema,
            join_push_down_context: format!("endpoint={endpoint}"),
            cookie_store,
            statistics: None,
            function_support: None,
            auth,
            spice_sql: false,
            endpoint_locations,
        })
    }

    pub fn create_with_schema(
        name: &'static str,
        endpoint: &str,
        client: FlightSqlClient,
        table_reference: impl Into<TableReference>,
        schema: SchemaRef,
        cookie_store: Arc<CookieStore>,
    ) -> Self {
        let table_reference: TableReference = table_reference.into();
        let schema = map_entries::conforming_schema(schema);
        Self {
            name,
            client,
            table_reference,
            schema,
            join_push_down_context: format!("endpoint={endpoint}"),
            cookie_store,
            statistics: None,
            function_support: None,
            auth: Arc::new(FlightSqlAuth::none()),
            spice_sql: false,
            endpoint_locations: EndpointLocationGuard::for_endpoint(endpoint),
        }
    }

    /// Use Spice's exact Arrow numeric SQL encoding for a trusted executor.
    #[must_use]
    pub fn with_spice_sql(mut self, enabled: bool) -> Self {
        self.spice_sql = enabled;
        self
    }

    /// Attach statistics to be reported by the scans this provider creates.
    #[must_use]
    pub fn with_statistics(mut self, statistics: Option<Statistics>) -> Self {
        self.statistics = statistics;
        self
    }

    /// Install the federation function deny-list (see [`FunctionSupport`]).
    #[must_use]
    pub fn with_function_support(mut self, function_support: Option<FunctionSupport>) -> Self {
        self.function_support = function_support;
        self
    }

    /// Authenticate every call with `auth`, which logs in again when the server rejects
    /// its token.
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<FlightSqlAuth>) -> Self {
        self.auth = auth;
        self
    }

    pub async fn from_static(
        s: &'static str,
        table_reference: impl Into<TableReference>,
    ) -> Result<Self> {
        let cookie_store = Arc::new(CookieStore::new());
        let channel = channel::Endpoint::from_static(s)
            .connect()
            .await
            .context(UnableToConnectToServerSnafu)?;
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));

        let flight_client = FlightServiceClient::new(channel)
            .max_encoding_message_size(MAX_ENCODING_MESSAGE_SIZE)
            .max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE);

        Self::create(
            "flightsql",
            s,
            FlightSqlServiceClient::new_from_inner(flight_client),
            table_reference.into(),
            cookie_store,
        )
        .await
    }

    fn get_str_from_record_batch(b: &RecordBatch, row: usize, col_name: &str) -> Option<String> {
        if let Some(col_array) = b.column_by_name(col_name)
            && let Some(y) = col_array.as_any().downcast_ref::<array::StringArray>()
        {
            return Some(y.value(row).to_string());
        }
        None
    }

    #[must_use]
    pub fn get_table_schema_if_present(
        batches: Vec<RecordBatch>,
        table_reference: TableReference,
    ) -> Option<SchemaRef> {
        let mut possible_schema_bytz: Vec<Vec<u8>> = vec![];

        for b in batches {
            if let Some(table_schema) = b
                .column_by_name("table_schema")
                .and_then(|ts_array| ts_array.as_any().downcast_ref::<array::BinaryArray>())
                .or(None)
            {
                possible_schema_bytz.extend((0..b.num_rows()).filter_map(|i| {
                    let table_name =
                        Self::get_str_from_record_batch(&b, i, "table_name").unwrap_or_default();
                    let catalog_name =
                        Self::get_str_from_record_batch(&b, i, "catalog_name").unwrap_or_default();
                    let db_schema_name = Self::get_str_from_record_batch(&b, i, "db_schema_name")
                        .unwrap_or_default();

                    // Only check fields in `table_reference` matches.
                    if table_reference.resolved_eq(&TableReference::full(
                        catalog_name,
                        db_schema_name,
                        table_name,
                    )) {
                        Some(table_schema.value(i).to_vec())
                    } else {
                        None
                    }
                }));
            }
        }
        match possible_schema_bytz.len() {
            1 => {
                if let Some(bytz) = possible_schema_bytz.first() {
                    match Schema::try_from(IpcMessage(Bytes::copy_from_slice(bytz))).context(
                        UnableToRetrieveSchemaFromIpcMessageSnafu {
                            table_name: table_reference.to_string(),
                        },
                    ) {
                        Ok(schema) => Some(Arc::new(schema)),
                        Err(e) => {
                            tracing::error!(
                                "Error converting schema from 'table_schema' column: {e}"
                            );
                            None
                        }
                    }
                } else {
                    None
                } // Not possible due to match 1.
            }
            0 => None,
            _ => {
                tracing::error!("Multiple schemas found for table_reference: {table_reference}");
                None
            }
        }
    }

    /// [`Self::get_schema`] with the current token of `auth`, logging in again and retrying
    /// once when the server rejects the token.
    pub async fn get_schema_with_auth(
        mut client: FlightSqlClient,
        table_reference: TableReference,
        auth: &FlightSqlAuth,
    ) -> Result<SchemaRef> {
        let applied = auth.apply(&mut client);
        match Self::get_schema(client.clone(), table_reference.clone()).await {
            Err(Error::UnableToRetrieveSchemaFlight { source, .. })
                if is_unauthenticated(&source)
                    && auth.renew(&client, applied).await.context(
                        UnableToRetrieveSchemaFlightSnafu {
                            table_name: table_reference.to_string(),
                        },
                    )? =>
            {
                auth.apply(&mut client);
                Self::get_schema(client, table_reference).await
            }
            result => result,
        }
    }

    pub async fn get_schema(
        mut client: FlightSqlClient,
        table_reference: TableReference,
    ) -> Result<SchemaRef> {
        // Preferred path: the Flight SQL `GetTables` metadata RPC (best-effort).
        if let Ok(flight_info) = client
            .get_tables(CommandGetTables {
                catalog: table_reference.catalog().map(ToString::to_string),
                db_schema_filter_pattern: table_reference.schema().map(ToString::to_string),
                table_name_filter_pattern: Some(table_reference.table().to_string()),
                include_schema: true,
                table_types: [
                    "TABLE",
                    "BASE TABLE",
                    "VIEW",
                    "LOCAL TEMPORARY",
                    "SYSTEM TABLE",
                ]
                .iter()
                .map(|&s| s.into())
                .collect(),
            })
            .await
        {
            for tkt in flight_info
                .endpoint
                .iter()
                .filter_map(|ep| ep.ticket.as_ref())
            {
                // Schema: https://github.com/apache/arrow/blob/44edc27e549d82db930421b0d4c76098941afd71/format/FlightSql.proto#L1182-L1190
                if let Ok(stream) = guarded_do_get(&mut client, tkt.clone()).await
                    && let Ok(batch) = stream.try_collect::<Vec<_>>().await
                    && let Some(schema) =
                        Self::get_table_schema_if_present(batch, table_reference.clone())
                {
                    return Ok(schema);
                }
            }
        }

        // Fallback for Flight SQL servers that don't implement the `GetTables` metadata RPC
        // (e.g. StarRocks' experimental Flight SQL, which returns `Unimplemented`): infer the
        // schema from `SELECT * FROM <table> LIMIT 1`, served by the statement-execution path.
        let flight_info = client
            .execute(format!("SELECT * FROM {table_reference} LIMIT 1"), None)
            .await
            .context(UnableToRetrieveSchemaFlightSnafu {
                table_name: table_reference.to_string(),
            })?;
        for tkt in flight_info
            .endpoint
            .iter()
            .filter_map(|ep| ep.ticket.as_ref())
        {
            let stream = guarded_do_get(&mut client, tkt.clone()).await.context(
                UnableToRetrieveSchemaFlightSnafu {
                    table_name: table_reference.to_string(),
                },
            )?;
            let batches = stream.try_collect::<Vec<_>>().await.context(
                UnableToRetrieveSchemaFlightSnafu {
                    table_name: table_reference.to_string(),
                },
            )?;
            if let Some(batch) = batches.first() {
                return Ok(batch.schema());
            }
        }

        UnableToRetrieveSchemaSnafu {
            table_name: table_reference.to_string(),
        }
        .fail()
    }

    fn create_physical_plan(
        &self,
        projections: Option<&[usize]>,
        schema: &SchemaRef,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let exec = FlightSqlExec::new(
            projections,
            schema,
            &self.table_reference,
            self.client.clone(),
            filters,
            limit,
            Arc::clone(&self.cookie_store),
        )?;
        let exec = exec
            .with_auth(Arc::clone(&self.auth))
            .with_spice_sql(self.spice_sql)
            .with_endpoint_locations(self.endpoint_locations.clone());
        // Project the table-level statistics onto the scan's (projected) output
        // schema so the column-statistics list lines up with the output columns.
        //
        // The stamped statistics describe the *whole* slice the executor reported
        // (its row count and column bounds), so they only stay `Exact` for a scan
        // that returns that whole slice. Both a pushed-down filter and a
        // pushed-down limit narrow what the remote query returns:
        //
        // - Every pushdown-eligible filter is reported `Exact` (see
        //   `supports_filters_pushdown`), so DataFusion drops the coordinator-side
        //   `FilterExec`.
        // - `LIMIT` is emitted into the remote SQL (see `FlightSqlExec::sql`), and
        //   `supports_limit_pushdown` lets `LimitPushdown` drop the coordinator-side
        //   `GlobalLimitExec`.
        //
        // Either way, leaving `num_rows`/bounds `Exact` lets the
        // `aggregate_statistics` optimizer rule fold `COUNT(*)`/`MIN`/`MAX` to
        // values the scan cannot produce — silently ignoring the predicate (a
        // filtered `COUNT(*)` returning the full table count, issue #11599) or the
        // limit (issue #12292). Marking the statistics inexact disables that fold
        // while keeping the bounds usable for join sizing.
        let exec = match &self.statistics {
            Some(stats) => {
                let stats = stats.clone().project(projections.as_ref());
                let stats = if filters.is_empty() && limit.is_none() {
                    stats
                } else {
                    stats.to_inexact()
                };
                exec.with_statistics(stats)
            }
            None => exec,
        };
        Ok(Arc::new(exec))
    }
}

#[async_trait]
impl TableProvider for FlightSQLTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        let mut filter_push_down = vec![];
        for filter in filters {
            match if self.spice_sql {
                to_spice_sql(filter)
            } else {
                to_sql_preserving_precedence(filter)
            } {
                Ok(_) => {
                    filter_push_down.push(TableProviderFilterPushDown::Exact);
                }
                Err(_) => filter_push_down.push(TableProviderFilterPushDown::Unsupported),
            }
        }

        Ok(filter_push_down)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        return self.create_physical_plan(projection, &self.schema(), filters, limit);
    }
}

#[derive(Clone)]
pub struct FlightSqlExec {
    projected_schema: SchemaRef,
    table_reference: TableReference,
    client: FlightSqlClient,
    filters: Vec<Expr>,
    limit: Option<usize>,
    sort_exprs: Vec<PhysicalSortExpr>,
    properties: Arc<PlanProperties>,
    cookie_store: Arc<CookieStore>,
    metrics: ExecutionPlanMetricsSet,
    /// Optional W3C `traceparent` value (e.g. `00-{trace_id}-{span_id}-01`)
    /// to attach as a gRPC metadata header on outgoing `execute()` and
    /// `do_get()` calls. When `None`, `execute()` falls back to
    /// [`trace_parent_from_task_context`].
    trace_parent: Option<String>,
    /// Statistics for the rows this scan produces. Defaults to unknown; the
    /// planner that builds the scan can supply real statistics (e.g. row
    /// counts sourced from cluster partition metadata) via
    /// [`FlightSqlExec::with_statistics`] so downstream optimizer rules such as
    /// hash-join build-side selection can use them.
    statistics: Statistics,
    /// Credentials and current bearer token, shared with the table that built the scan.
    auth: Arc<FlightSqlAuth>,
    spice_sql: bool,
    endpoint_locations: EndpointLocationGuard,
}

impl FlightSqlExec {
    /// Whether this scan targets a trusted Spice executor.
    pub fn uses_spice_sql(&self) -> bool {
        self.spice_sql
    }

    /// Render a filter with the same numeric encoding used by this scan.
    pub fn filter_sql(&self, expr: &Expr) -> DataFusionResult<String> {
        if self.spice_sql {
            to_spice_sql(expr)
        } else {
            to_sql_preserving_precedence(expr)
        }
    }

    pub fn new(
        projections: Option<&[usize]>,
        schema: &SchemaRef,
        table_reference: &TableReference,
        client: FlightSqlClient,
        filters: &[Expr],
        limit: Option<usize>,
        cookie_store: Arc<CookieStore>,
    ) -> DataFusionResult<Self> {
        let projected_schema = project_schema(schema, projections)?;
        let statistics = Statistics::new_unknown(&projected_schema);
        Ok(Self {
            projected_schema: Arc::clone(&projected_schema),
            table_reference: table_reference.clone(),
            client,
            filters: filters.to_vec(),
            limit,
            sort_exprs: Vec::new(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            cookie_store,
            metrics: ExecutionPlanMetricsSet::new(),
            trace_parent: None,
            statistics,
            auth: Arc::new(FlightSqlAuth::none()),
            spice_sql: false,
            endpoint_locations: EndpointLocationGuard::default(),
        })
    }

    /// Use Spice's exact Arrow numeric SQL encoding for a trusted executor.
    #[must_use]
    pub fn with_spice_sql(mut self, enabled: bool) -> Self {
        self.spice_sql = enabled;
        self
    }

    /// Attach statistics describing the rows this scan produces. The schema of
    /// the statistics' column list is expected to match the (projected) output
    /// schema; callers that only know the row count can use
    /// `Statistics::new_unknown(schema).with_num_rows(...)`.
    #[must_use]
    pub fn with_statistics(mut self, statistics: Statistics) -> Self {
        self.statistics = statistics;
        self
    }

    /// Set an explicit W3C `traceparent` header value to forward on each
    /// outgoing `FlightSQL` call. Useful when the plan-creation path has
    /// access to an `Arc<RequestContext>` but the executor-side
    /// `TaskContext` will not (e.g. when this `ExecutionPlan` is shipped
    /// to a remote executor via Ballista codecs).
    #[must_use]
    pub fn with_trace_parent(mut self, trace_parent: Option<String>) -> Self {
        self.trace_parent = trace_parent;
        self
    }

    /// Authenticate the scan's calls with `auth`, which logs in again when the server
    /// rejects its token.
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<FlightSqlAuth>) -> Self {
        self.auth = auth;
        self
    }

    /// Returns the credentials and current bearer token the scan's calls use.
    #[must_use]
    pub fn auth(&self) -> &Arc<FlightSqlAuth> {
        &self.auth
    }

    /// Set which endpoint locations this scan's queries connect to.
    #[must_use]
    pub fn with_endpoint_locations(mut self, endpoint_locations: EndpointLocationGuard) -> Self {
        self.endpoint_locations = endpoint_locations;
        self
    }

    /// Returns which endpoint locations this scan's queries connect to.
    #[must_use]
    pub fn endpoint_locations(&self) -> &EndpointLocationGuard {
        &self.endpoint_locations
    }

    /// Returns the currently configured W3C `traceparent` value, if any.
    #[must_use]
    pub fn trace_parent(&self) -> Option<&str> {
        self.trace_parent.as_deref()
    }

    /// Returns a reference to the underlying `FlightSqlClient`.
    #[must_use]
    pub fn client(&self) -> &FlightSqlClient {
        &self.client
    }

    /// Returns a reference to the table reference.
    #[must_use]
    pub fn table_reference(&self) -> &TableReference {
        &self.table_reference
    }

    /// Returns a reference to the cookie store.
    #[must_use]
    pub fn cookie_store(&self) -> &Arc<CookieStore> {
        &self.cookie_store
    }

    /// Returns a reference to the projected schema.
    #[must_use]
    pub fn projected_schema(&self) -> &SchemaRef {
        &self.projected_schema
    }

    /// Returns the filter expressions.
    #[must_use]
    pub fn filters(&self) -> &[Expr] {
        &self.filters
    }

    /// Returns the limit.
    #[must_use]
    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Returns the SQL query that this exec will send to the `FlightSQL` endpoint.
    pub fn sql(&self) -> Result<String> {
        let columns = self
            .projected_schema
            .fields()
            .iter()
            .map(|f| quote_identifier(f.name()))
            .collect::<Vec<_>>()
            .join(", ");

        let limit_expr = match self.limit {
            Some(limit) => format!("LIMIT {limit}"),
            None => String::new(),
        };

        let where_expr = if self.filters.is_empty() {
            String::new()
        } else {
            let filter_expr = self
                .filters
                .iter()
                .map(|f| {
                    self.filter_sql(f).map(|sql| {
                        // Wrap each top-level filter in parentheses to preserve semantics when
                        // joining with AND, and recursively parenthesize nested binary
                        // expressions so mixed AND/OR trees inside a single filter keep the
                        // original DataFusion meaning.
                        format!("({sql})")
                    })
                })
                .collect::<DataFusionResult<Vec<_>>>()
                .context(UnableToGenerateSQLSnafu)?;
            format!("WHERE {}", filter_expr.join(" AND "))
        };
        let order_expr = if self.sort_exprs.is_empty() {
            String::new()
        } else {
            let sort_terms: Vec<String> =
                self.sort_exprs
                    .iter()
                    .map(|sort| {
                        let col = sort.expr.downcast_ref::<Column>().context(
                            InvalidSortExpressionSnafu {
                                expr: format!("{:?}", sort.expr),
                            },
                        )?;
                        let dir = if sort.options.descending {
                            "DESC"
                        } else {
                            "ASC"
                        };
                        let nulls = if sort.options.nulls_first {
                            "NULLS FIRST"
                        } else {
                            "NULLS LAST"
                        };
                        Ok(format!("{} {dir} {nulls}", quote_identifier(col.name())))
                    })
                    .collect::<Result<Vec<_>>>()?;
            format!("ORDER BY {}", sort_terms.join(", "))
        };

        let mut sql = format!(
            "SELECT {columns} FROM {table_reference}",
            table_reference = self.table_reference.to_quoted_string(),
        );
        if !where_expr.is_empty() {
            sql.push(' ');
            sql.push_str(&where_expr);
        }
        if !order_expr.is_empty() {
            sql.push(' ');
            sql.push_str(&order_expr);
        }
        if !limit_expr.is_empty() {
            sql.push(' ');
            sql.push_str(&limit_expr);
        }

        Ok(sql)
    }
}

impl std::fmt::Debug for FlightSqlExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "FlightSqlExec sql={sql}")
    }
}

impl DisplayAs for FlightSqlExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "FlightSqlExec sql={sql}")
    }
}

impl ExecutionPlan for FlightSqlExec {
    fn name(&self) -> &'static str {
        "FlightSqlExec"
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
        datafusion::physical_plan::apply_expression_roots(
            self.sort_exprs.iter().map(|sort_expr| &sort_expr.expr),
            f,
        )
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

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        for sort_expr in order {
            if sort_expr.expr.downcast_ref::<Column>().is_none() {
                return Ok(SortOrderPushdownResult::Unsupported);
            }
        }

        let sort_exprs = order.to_vec();
        let mut eq_properties = EquivalenceProperties::new(Arc::clone(&self.projected_schema));
        if let Some(ordering) = LexOrdering::new(sort_exprs.clone()) {
            eq_properties.add_orderings([ordering]);
        }

        let new_plan = FlightSqlExec {
            projected_schema: Arc::clone(&self.projected_schema),
            table_reference: self.table_reference.clone(),
            client: self.client.clone(),
            filters: self.filters.clone(),
            limit: self.limit,
            sort_exprs,
            properties: Arc::new(PlanProperties::new(
                eq_properties,
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            cookie_store: Arc::clone(&self.cookie_store),
            metrics: ExecutionPlanMetricsSet::new(),
            trace_parent: self.trace_parent.clone(),
            statistics: self.statistics.clone(),
            auth: Arc::clone(&self.auth),
            spice_sql: self.spice_sql,
            endpoint_locations: self.endpoint_locations.clone(),
        };

        Ok(SortOrderPushdownResult::Exact {
            inner: Arc::new(new_plan),
        })
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let sql = self.sql().map_err(to_execution_error)?;
        let target_schema = self.schema();

        let first_batch_time =
            MetricBuilder::new(&self.metrics).subset_time("first_batch_time", partition);
        let fetch_time = MetricBuilder::new(&self.metrics).subset_time("fetch_time", partition);

        let baseline = datafusion::common::instant::Instant::now();

        let client = client_for_query(
            &self.client,
            self.trace_parent.as_deref(),
            self.spice_sql,
            &context,
        );

        let inner = query_to_stream(
            client,
            sql,
            Arc::clone(&self.cookie_store),
            self.table_reference.to_quoted_string(),
            self.endpoint_locations.clone(),
            Arc::clone(&self.auth),
        )
        .map(move |result| result.and_then(|batch| coerce_batch_to_schema(&batch, &target_schema)));

        let timed_stream = stream! {
            futures::pin_mut!(inner);
            let mut stream_metrics = FlightSqlStreamMetrics::new(first_batch_time, fetch_time, baseline);

            while let Some(item) = inner.next().await {
                if item.is_ok() {
                    stream_metrics.record_first_batch();
                }
                yield item;
            }

            // For empty/error-only streams, record a fallback first-batch timing at completion.
            stream_metrics.record_first_batch_if_unset();
            stream_metrics.record_fetch();
        };

        let stream_adapter = RecordBatchStreamAdapter::new(self.schema(), timed_stream);

        Ok(Box::pin(stream_adapter))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn partition_statistics(&self, partition: Option<usize>) -> DataFusionResult<Arc<Statistics>> {
        // Single output partition (`UnknownPartitioning(1)`), so per-partition
        // statistics for partition 0 are the whole scan's statistics.
        match partition {
            None | Some(0) => Ok(Arc::new(self.statistics.clone())),
            Some(_) => Ok(Arc::new(Statistics::new_unknown(&self.projected_schema))),
        }
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let merged_limit = match (self.limit, limit) {
            (Some(existing), Some(new_limit)) => Some(existing.min(new_limit)),
            (Some(existing), None) => Some(existing),
            (None, Some(new_limit)) => Some(new_limit),
            (None, None) => None,
        };

        // `LimitPushdown` calls this to move a `GlobalLimitExec` into the scan and
        // then drops it, so the limited scan becomes the only thing describing the
        // row count. `self.statistics` describes the *unlimited* slice, so it can
        // only stay `Exact` while there is no limit — see `create_physical_plan` for
        // the same reasoning about pushed-down filters (issues #11599, #12292).
        let statistics = if merged_limit.is_some() {
            self.statistics.clone().to_inexact()
        } else {
            self.statistics.clone()
        };

        let new_plan = FlightSqlExec {
            projected_schema: Arc::clone(&self.projected_schema),
            table_reference: self.table_reference.clone(),
            client: self.client.clone(),
            filters: self.filters.clone(),
            limit: merged_limit,
            sort_exprs: self.sort_exprs.clone(),
            properties: Arc::clone(&self.properties),
            cookie_store: Arc::clone(&self.cookie_store),
            metrics: ExecutionPlanMetricsSet::new(),
            trace_parent: self.trace_parent.clone(),
            statistics,
            auth: Arc::clone(&self.auth),
            spice_sql: self.spice_sql,
            endpoint_locations: self.endpoint_locations.clone(),
        };

        Some(Arc::new(new_plan))
    }

    fn fetch(&self) -> Option<usize> {
        self.limit
    }
}

struct FlightSqlStreamMetrics {
    first_batch_time: Time,
    fetch_time: Time,
    baseline: datafusion::common::instant::Instant,
    first_batch_recorded: bool,
    fetch_recorded: bool,
}

impl FlightSqlStreamMetrics {
    fn new(
        first_batch_time: Time,
        fetch_time: Time,
        baseline: datafusion::common::instant::Instant,
    ) -> Self {
        Self {
            first_batch_time,
            fetch_time,
            baseline,
            first_batch_recorded: false,
            fetch_recorded: false,
        }
    }

    fn record_first_batch(&mut self) {
        if !self.first_batch_recorded {
            self.first_batch_time.add_elapsed(self.baseline);
            self.first_batch_recorded = true;
        }
    }

    fn record_first_batch_if_unset(&mut self) {
        if !self.first_batch_recorded {
            self.record_first_batch();
        }
    }

    fn record_fetch(&mut self) {
        if !self.fetch_recorded {
            self.fetch_time.add_elapsed(self.baseline);
            self.fetch_recorded = true;
        }
    }
}

impl Drop for FlightSqlStreamMetrics {
    fn drop(&mut self) {
        self.record_first_batch_if_unset();
        self.record_fetch();
    }
}

/// Coerce a [`RecordBatch`] to match a target schema by casting columns whose types
/// differ but are compatible (e.g. `Utf8` → `Utf8View`). This handles cases where
/// the Flight IPC layer returns data with slightly different types than the declared schema.
fn coerce_batch_to_schema(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
) -> DataFusionResult<RecordBatch> {
    if batch.num_columns() != target_schema.fields().len() {
        return Err(DataFusionError::Execution(format!(
            "FlightSQL batch column count mismatch: got {}, expected {}",
            batch.num_columns(),
            target_schema.fields().len()
        )));
    }

    // Fast path: schemas already match.
    if batch.schema().fields() == target_schema.fields() {
        return Ok(batch.clone());
    }

    let columns = batch
        .columns()
        .iter()
        .zip(target_schema.fields())
        .map(|(col, target_field)| {
            if col.data_type() == target_field.data_type() {
                Ok(Arc::clone(col))
            } else {
                cast(col, target_field.data_type())
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
            }
        })
        .collect::<DataFusionResult<Vec<_>>>()?;

    RecordBatch::try_new(Arc::clone(target_schema), columns)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// Runs `sql` and streams its results, sending the current token of `auth`.
///
/// When the server rejects the token as `Unauthenticated` before anything has been returned,
/// for example because the server restarted and lost its sessions, logs in again and runs
/// the query once more. A rejection after a batch or an error has been returned is an error,
/// since running the query again would return those rows twice.
pub fn query_to_stream(
    mut client: FlightSqlClient,
    sql: String,
    cookie_store: Arc<CookieStore>,
    table_name: String,
    endpoint_locations: EndpointLocationGuard,
    auth: Arc<FlightSqlAuth>,
) -> impl Stream<Item = DataFusionResult<RecordBatch>> {
    stream! {
        let mut renewed = false;
        'attempt: loop {
            // The token is set on `client` before each attempt, so every per-endpoint client
            // that `get_client_for_flight_endpoint` derives from it carries the current token.
            let applied = auth.apply(&mut client);
            let flight_info = match client.execute(sql.clone(), None).await {
                Ok(flight_info) => flight_info,
                Err(error) => {
                    if !renewed
                        && is_unauthenticated(&error)
                        && auth
                            .renew(&client, applied)
                            .await
                            .map_err(to_execution_error)?
                    {
                        renewed = true;
                        continue 'attempt;
                    }
                    yield Err(to_execution_error(error));
                    break 'attempt;
                }
            };

            // Whether this attempt has returned anything, a batch or an error. From then on a
            // rejection is returned rather than running the query again.
            let mut yielded = false;
            for ep in flight_info.endpoint {
                if let Some(tkt) = ep.clone().ticket {
                    // The raw stream rather than `do_get`, which decodes internally: arrow 59 refuses
                    // a schema message that declares a map's `entries` nullable (#13495), so the
                    // message is replaced with the form that decodes before the decoder sees it, and
                    // the batches are put back as the maps the server declared.
                    match get_client_for_flight_endpoint(
                        &client,
                        ep,
                        &cookie_store,
                        &endpoint_locations,
                        &table_name,
                    )
                    .await
                        .map_err(to_execution_error)?
                        .do_get_flight_data(tkt.clone()).await {
                            Ok(response) => {
                                let declared = DeclaredSchema::default();
                                let repair = declared.clone();
                                let (headers, flight_data, _) = response.into_parts();
                                let flight_data = flight_data
                                    .map_err(FlightError::from)
                                    .and_then(|message| std::future::ready(within_decompression_bound(message)))
                                    .map_ok(move |message| repair.repair(message));
                                let mut flight_stream =
                                    FlightRecordBatchStream::new_from_flight_data(flight_data)
                                        .with_headers(headers);
                                let mut normalizer: Option<(SchemaRef, map_entries::MapEntriesNormalizer)> = None;
                                while let Some(batch) = flight_stream.next().await {
                                    match batch {
                                        Ok(batch) => {
                                            let schema = declared.get(batch.schema());
                                            let resolved = match normalizer.take() {
                                                Some((seen, resolved)) if Arc::ptr_eq(&seen, &schema) => resolved,
                                                _ => map_entries::MapEntriesNormalizer::for_schema(&schema),
                                            };
                                            let outcome = resolved.normalize(batch).map_err(|source| {
                                                to_execution_error(Error::MapEntriesNotNormalizable {
                                                    table_name: table_name.clone(),
                                                    source,
                                                })
                                            });
                                            normalizer = Some((schema, resolved));
                                            yielded = true;
                                            yield outcome;
                                        }
                                        Err(error) => {
                                            // A server can also reject the token as the first
                                            // message of the data stream.
                                            if !renewed
                                                && !yielded
                                                && is_unauthenticated(&error)
                                                && auth
                                                    .renew(&client, applied)
                                                    .await
                                                    .map_err(to_execution_error)?
                                            {
                                                renewed = true;
                                                continue 'attempt;
                                            }
                                            yielded = true;
                                            yield Err(to_execution_error(Error::UnableToQueryArrowFlight { source: error }));
                                        }
                                    }
                                }
                            },
                            Err(error) => {
                                if !renewed
                                    && !yielded
                                    && is_unauthenticated(&error)
                                    && auth
                                        .renew(&client, applied)
                                        .await
                                        .map_err(to_execution_error)?
                                {
                                    renewed = true;
                                    continue 'attempt;
                                }
                                yielded = true;
                                yield Err(to_execution_error(Error::UnableToQueryArrowFlight { source: error } ))
                            }
                    }
                }
            };
            break 'attempt;
        }
    }
}

/// The schema a `DoGet` stream's server declared, recorded while its schema messages are
/// replaced with the form arrow can decode (see [`map_entries::decodable_schema_message`]).
///
/// The decoder only ever reports the substituted form, and that is not what a
/// [`map_entries::MapEntriesNormalizer`] must be built from to put the batches back as the maps
/// they describe.
#[derive(Clone, Default)]
struct DeclaredSchema(Arc<parking_lot::Mutex<Option<SchemaRef>>>);

impl DeclaredSchema {
    /// Returns `message` with its schema message, if it is one that needs it, replaced by the
    /// decodable form, recording what it declared. Any other message passes through untouched.
    fn repair(&self, mut message: arrow_flight::FlightData) -> arrow_flight::FlightData {
        if let Some((declared, header)) =
            map_entries::decodable_schema_message(&message.data_header)
        {
            *self.0.lock() = Some(declared);
            message.data_header = header.into();
        }
        message
    }

    /// What the server declared, or `decoded` when no schema message needed replacing.
    fn get(&self, decoded: SchemaRef) -> SchemaRef {
        self.0.lock().as_ref().map_or(decoded, Arc::clone)
    }
}

fn to_execution_error(e: impl Into<Box<dyn std::error::Error>>) -> DataFusionError {
    DataFusionError::Execution(format!("{}", e.into()))
}

/// `FlightSqlServiceClient::do_get`, with each message checked by
/// [`within_decompression_bound`] before it is decoded.
async fn guarded_do_get(
    client: &mut FlightSqlClient,
    ticket: Ticket,
) -> Result<FlightRecordBatchStream, FlightError> {
    let (headers, flight_data, _) = client.do_get_flight_data(ticket).await?.into_parts();
    Ok(FlightRecordBatchStream::new_from_flight_data(
        flight_data
            .map_err(FlightError::from)
            .and_then(|message| std::future::ready(within_decompression_bound(message))),
    )
    .with_headers(headers))
}

/// The location scheme that asks the client to fetch the data over the connection that served
/// the `FlightInfo`.
const REUSE_CONNECTION_SCHEME: &str = "arrow-flight-reuse-connection";

/// The location schemes a query connects to over TCP.
const TCP_LOCATION_SCHEMES: [&str; 5] = ["grpc", "grpc+tcp", "grpc+tls", "http", "https"];

/// The location schemes that connect with TLS, as [`Url`] lower-cases them.
const TLS_SCHEMES: [&str; 2] = ["grpc+tls", "https"];

/// Why the configured endpoint's host is refused at a location, when it first resolved to a
/// public address and now resolves to an internal one.
const ENDPOINT_HOST_REFUSED: &str = "the Flight SQL data connector does not follow an endpoint \
     location on the configured endpoint's host to a private, loopback, or link-local address \
     when that host first resolved to a public one";

/// Which `FlightEndpoint` locations a query connects to, carrying the connection's bearer token.
///
/// When the configured endpoint uses TLS, a location without TLS is not followed, so the token
/// never travels unencrypted. Unless [`ssrf::ALLOW_PRIVATE_HOSTS_ENV`] allows every location,
/// only a TCP location is followed, and only at addresses that were checked, so a second lookup
/// cannot move it to an internal address:
///
/// - One on the configured endpoint's host is pinned to the class of that host's first answer.
///   A host that first resolved only to internal addresses is one the operator chose, and stays
///   reachable; one that first resolved to a public address is reached only at public addresses
///   from then on, so the name cannot be rebound to an internal address.
/// - Any other is refused when its host is a private, loopback, or link-local address, a
///   well-known internal name, or a name that resolves to such an address.
#[derive(Clone, Debug, Default)]
pub struct EndpointLocationGuard {
    /// The configured endpoint's host, as [`host_key`] keys it.
    endpoint_host: Option<String>,
    /// Whether the configured endpoint connects with TLS.
    endpoint_tls: bool,
    /// What the configured endpoint's host resolved to first, shared by every clone of the guard.
    endpoint_egress: http_egress::Egress,
    allow_private_hosts: bool,
}

/// Where [`EndpointLocationGuard`] sends a query for one endpoint's data.
#[derive(Debug, PartialEq, Eq)]
enum LocationDestination {
    /// The connection that served the `FlightInfo`.
    OriginalConnection,
    /// The location, connected to as the server names it.
    AsNamed,
    /// The location, connected to only through these checked addresses.
    Checked(Vec<IpAddr>),
    /// The connection that served the `FlightInfo`, because the location's host is internal.
    Refused { host: String },
    /// The connection that served the `FlightInfo`, because the location does not use TLS and
    /// the configured endpoint does.
    Unencrypted { host: String, scheme: String },
}

impl EndpointLocationGuard {
    /// The guard for locations returned by the Flight SQL server at `endpoint`.
    #[must_use]
    pub fn for_endpoint(endpoint: &str) -> Self {
        let url = Url::parse(endpoint).ok();
        Self {
            endpoint_host: url
                .as_ref()
                .and_then(location_host)
                .map(|host| host_key(&host)),
            endpoint_tls: uses_tls(endpoint),
            endpoint_egress: http_egress::Egress::for_configured_endpoint(ENDPOINT_HOST_REFUSED),
            allow_private_hosts: ssrf::allow_private_hosts(),
        }
    }

    /// Records the class of the configured endpoint's host while the table connects to it, so
    /// a location on that host later is held to it. A lookup that fails records nothing; the
    /// first location on the host then records its class instead.
    pub async fn pin_endpoint_host(&self) {
        if self.allow_private_hosts {
            return;
        }
        if let Some(host) = self.endpoint_host.as_deref() {
            // Only the class this records matters here; a failed lookup is not an error.
            let _ = self.endpoint_egress.resolve(host).await;
        }
    }

    async fn destination(&self, location: &str) -> LocationDestination {
        let url = Url::parse(location).ok();
        if url
            .as_ref()
            .is_some_and(|url| url.scheme() == REUSE_CONNECTION_SCHEME)
        {
            return LocationDestination::OriginalConnection;
        }
        // The channel to a location connects with TLS exactly when `uses_tls` says so, so the
        // same check decides here; any location it would connect to without TLS is not followed.
        if self.endpoint_tls && !uses_tls(location) {
            return match url
                .as_ref()
                .filter(|url| TCP_LOCATION_SCHEMES.contains(&url.scheme()))
                .filter(|url| !TLS_SCHEMES.contains(&url.scheme()))
                .and_then(|url| location_host(url).map(|host| (host, url.scheme().to_string())))
            {
                Some((host, scheme)) => LocationDestination::Unencrypted { host, scheme },
                None => LocationDestination::OriginalConnection,
            };
        }
        if self.allow_private_hosts {
            return LocationDestination::AsNamed;
        }
        let Some(host) = url
            .as_ref()
            .filter(|url| TCP_LOCATION_SCHEMES.contains(&url.scheme()))
            .and_then(location_host)
        else {
            return LocationDestination::OriginalConnection;
        };
        let resolved = if self.endpoint_host.as_deref() == Some(host_key(&host).as_str()) {
            self.endpoint_egress.resolve(&host).await
        } else if ssrf::is_blocked_internal_hostname(&host) {
            return LocationDestination::Refused { host };
        } else {
            ssrf::connector_redirect_guard("Flight SQL")
                .resolve(&host)
                .await
        };
        match resolved {
            Ok(addresses) => {
                LocationDestination::Checked(addresses.iter().map(SocketAddr::ip).collect())
            }
            Err(error) if error.downcast_ref::<DestinationRefused>().is_some() => {
                LocationDestination::Refused { host }
            }
            Err(_) => LocationDestination::OriginalConnection,
        }
    }
}

/// `host` as [`EndpointLocationGuard`] compares it: `example.com.` and `example.com` name the same
/// host.
fn host_key(host: &str) -> String {
    host.trim_end_matches('.').to_ascii_lowercase()
}

/// The host a location names, without the brackets of an IPv6 literal.
fn location_host(url: &Url) -> Option<String> {
    match url.host()? {
        url::Host::Domain(domain) => (!domain.is_empty()).then(|| domain.to_string()),
        url::Host::Ipv4(ip) => Some(ip.to_string()),
        url::Host::Ipv6(ip) => Some(ip.to_string()),
    }
}

fn unencrypted_location_warning(table_name: &str, host: &str, scheme: &str) -> String {
    format!(
        "Flight SQL table {table_name} did not connect to '{host}', an endpoint location the server returned, so it requests that endpoint's data from the configured endpoint instead, and the query fails if that endpoint cannot serve it. \
        Cause: the location uses `{scheme}`, which does not encrypt the connection, while the configured endpoint uses TLS, and the connection's credentials are not sent unencrypted. \
        Configure the server to return `grpc+tls` endpoint locations. \
        See: https://spiceai.org/docs/components/data-connectors/flightsql"
    )
}

fn refused_location_warning(table_name: &str, host: &str) -> String {
    format!(
        "Flight SQL table {table_name} did not connect to '{host}', an endpoint location the server returned, so it requests that endpoint's data from the configured endpoint instead, and the query fails if that endpoint cannot serve it. \
        Cause: '{host}' is, or resolves to, a private, loopback, or link-local address. \
        If the server intentionally serves data from an internal address, set `{}=true`. \
        See: https://spiceai.org/docs/components/data-connectors/flightsql",
        ssrf::ALLOW_PRIVATE_HOSTS_ENV
    )
}

pub async fn get_client_for_flight_endpoint(
    client: &FlightSqlClient,
    ep: FlightEndpoint,
    cookie_store: &Arc<CookieStore>,
    locations: &EndpointLocationGuard,
    table_name: &str,
) -> Result<FlightSqlClient, Box<dyn std::error::Error>> {
    let Some(location) = ep.location.first() else {
        return Ok(client.clone());
    };
    // Some Flight SQL servers (e.g. StarRocks) advertise an internal/cluster-only address
    // in the endpoint location that's unreachable from external clients. Per the Flight SQL
    // spec, data served at the same address as the FlightInfo may carry an empty location;
    // StarRocks instead returns its internal FE address. If we can't reach the advertised
    // location, fall back to the original connection that served the FlightInfo.
    let channel = match locations.destination(&location.uri).await {
        LocationDestination::OriginalConnection => return Ok(client.clone()),
        LocationDestination::Refused { host } => {
            tracing::warn!("{}", refused_location_warning(table_name, &host));
            return Ok(client.clone());
        }
        LocationDestination::Unencrypted { host, scheme } => {
            tracing::warn!(
                "{}",
                unencrypted_location_warning(table_name, &host, &scheme)
            );
            return Ok(client.clone());
        }
        LocationDestination::AsNamed => new_tls_flight_channel(&location.uri, None).await,
        LocationDestination::Checked(addresses) => {
            new_tls_flight_channel_to_addresses(&location.uri, addresses).await
        }
    };
    let Ok(channel) = channel else {
        return Ok(client.clone());
    };
    let channel = CookieService::new(channel, Arc::clone(cookie_store));
    let mut new_client = FlightSqlServiceClient::new(channel);
    // Propagate auth token to avoid "invalid authentication credentials" on DoGet.
    // Per-endpoint clients don't inherit the handshake session of the original client.
    if let Some(t) = client.token().cloned() {
        new_client.set_token(t);
    }
    Ok(new_client)
}

#[cfg(test)]
mod tests {
    use super::{EndpointLocationGuard, FlightSqlClient, LocationDestination, query_to_stream};
    use crate::flightsql::FlightSqlExec;
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
    use arrow_flight::{
        Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint,
        FlightInfo, Location, PollInfo, PutResult, SchemaResult, Ticket,
    };
    use bytes::Bytes;
    use datafusion::{
        common::TableReference, execution::TaskContext, physical_expr::PhysicalSortExpr,
        physical_plan::ExecutionPlan,
    };
    use flight_client::cookie::{CookieService, CookieStore};
    use futures::{StreamExt, TryStreamExt};
    use std::net::SocketAddr;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;
    use tokio_stream::Empty as EmptyStream;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Channel;
    use tonic::{Request, Response, Status, async_trait};

    const COOKIE_VALUE: &str = "AWSALB=abc123";

    /// Builds a `MapArray` the way the Flight IPC reader does — straight from `ArrayData`, so
    /// neither of `MapArray::try_new`'s `entries` checks runs and a server's non-conforming
    /// declaration survives the decode.
    fn map_column(entries_nullable: bool) -> (DataType, arrow::array::ArrayRef) {
        use arrow::array::{Array, ArrayData, MapArray, StringArray, StructArray};
        use arrow::buffer::Buffer;

        let entry_fields: arrow::datatypes::Fields = vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ]
        .into();
        let data_type = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(entry_fields.clone()),
                entries_nullable,
            )),
            false,
        );

        let entries = StructArray::try_new(
            entry_fields,
            vec![
                Arc::new(StringArray::from(vec!["k0"])) as arrow::array::ArrayRef,
                Arc::new(StringArray::from(vec![Some("v0")])) as arrow::array::ArrayRef,
            ],
            None,
        )
        .expect("entries struct");

        let builder = ArrayData::builder(data_type.clone())
            .len(1)
            .add_buffer(Buffer::from_slice_ref([0_i32, 1]))
            .add_child_data(entries.to_data());
        // SAFETY: the offsets, buffers and child data are well formed. Only the
        // `entries` nullability declaration is what `ArrayData::validate` rejects,
        // and reproducing it is the point of the fixture — the IPC reader builds
        // such a map without either entries check.
        let data = unsafe { builder.build_unchecked() };

        (data_type, Arc::new(MapArray::from(data)))
    }

    fn map_batch(entries_nullable: bool) -> arrow::array::RecordBatch {
        let (data_type, column) = map_column(entries_nullable);
        arrow::array::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("m", data_type, true)])),
            vec![column],
        )
        .expect("map batch")
    }

    /// Regression test for #13495: a server declaring a `MAP`'s `entries` nullable hands us a
    /// column no kernel can rebuild. The table reports the corrected declaration, so the batch
    /// this connector coerces against it is passed straight through — the same arrays, not a
    /// per-batch cast of every column.
    #[test]
    fn a_normalized_map_batch_needs_no_coercion_against_the_conformed_table_schema() {
        let wire_batch = map_batch(true);
        let table_schema = arrow_tools::map_entries::conforming_schema(wire_batch.schema());

        let normalized = arrow_tools::map_entries::StreamNormalizer::new()
            .normalize(wire_batch)
            .expect("a nullable entries declaration is relabelled, not refused");

        let coerced = super::coerce_batch_to_schema(&normalized, &table_schema)
            .expect("the normalized batch already matches the conformed table schema");
        assert_eq!(coerced.schema(), table_schema);
        assert!(
            Arc::ptr_eq(coerced.column(0), normalized.column(0)),
            "a batch that already matches must be handed on as-is, not cast column by column"
        );
    }

    /// The declaration this table reports to the planner is the corrected one, so it describes
    /// the batches `execute` hands back rather than the shape the server named.
    #[tokio::test]
    async fn a_servers_nullable_map_entries_declaration_is_corrected_on_the_table_it_builds() {
        use arrow_flight::sql::client::FlightSqlServiceClient;
        use datafusion::catalog::TableProvider;

        let (declared_type, _) = map_column(true);
        let (conforming_type, _) = map_column(false);
        let declared: SchemaRef = Arc::new(Schema::new(vec![Field::new("m", declared_type, true)]));

        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_static("http://127.0.0.1:1").connect_lazy();
        let client =
            FlightSqlServiceClient::new(CookieService::new(channel, Arc::clone(&cookie_store)));

        let table = super::FlightSQLTable::create_with_schema(
            "flightsql",
            "http://127.0.0.1:1",
            client,
            TableReference::bare("t"),
            declared,
            cookie_store,
        );

        assert_eq!(
            TableProvider::schema(&table).field(0).data_type(),
            &conforming_type
        );
    }

    /// A Flight SQL server can be any engine, so only a Spice executor is sent `x = ANY (a)`.
    #[tokio::test]
    async fn array_comparison_is_sent_only_to_a_spice_executor() {
        use crate::sql_expr::test_plans;
        use datafusion::catalog::TableProvider;
        use datafusion::logical_expr::TableProviderFilterPushDown::{Exact, Unsupported};
        use datafusion_federation::sql::SQLExecutor;

        for (spice_sql, any) in [(false, Unsupported), (true, Exact)] {
            let table = super::FlightSQLTable::create_with_schema(
                "flightsql",
                "http://127.0.0.1:1",
                lazy_client(),
                TableReference::bare("t"),
                test_plans::schema(),
                Arc::new(CookieStore::new()),
            )
            .with_spice_sql(spice_sql);

            assert_eq!(
                table.can_execute_plan(&test_plans::filtered(test_plans::eq_any())),
                spice_sql
            );
            assert!(table.can_execute_plan(&test_plans::filtered(test_plans::plain())));
            assert_eq!(
                TableProvider::supports_filters_pushdown(
                    &table,
                    &[&test_plans::eq_any(), &test_plans::plain()]
                )
                .expect("asked"),
                [any, Exact]
            );
        }
    }

    #[derive(Clone, Copy)]
    enum DoGetMode {
        Empty,
        Error,
        /// Serves one batch holding a `MAP` column whose `entries` field the server declares
        /// nullable — the shape the Arrow map layout forbids and the IPC reader lets through.
        NullableMapEntries,
        /// Serves a `MAP` column declaring its `entries` nullable between two dictionary columns,
        /// with a dictionary nested in the map, numbered the way a server other than `arrow-rs`
        /// may number them (see [`crate::flight::dictionary_id_fixture`]).
        NullableMapEntriesWithReorderedDictionaryIds,
        /// Serves one batch holding a single `marker` value, so a test can tell which server
        /// answered.
        Marker(i64),
    }

    struct TestServer {
        addr: SocketAddr,
        shutdown: Option<oneshot::Sender<()>>,
        handle: JoinHandle<Result<(), tonic::transport::Error>>,
    }

    impl TestServer {
        async fn start(cookie_seen: Arc<AtomicBool>, do_get_mode: DoGetMode) -> Self {
            Self::start_with_location(
                |addr| format!("http://{addr}"),
                cookie_seen,
                do_get_mode,
                Arc::default(),
            )
            .await
        }

        /// A server whose endpoints carry `location(its address)`, or no location when that is
        /// empty, and which counts the connections it accepts in `connections`.
        async fn start_with_location(
            location: impl FnOnce(SocketAddr) -> String,
            cookie_seen: Arc<AtomicBool>,
            do_get_mode: DoGetMode,
            connections: Arc<AtomicUsize>,
        ) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("listener should bind");
            let addr = listener.local_addr().expect("listener should have addr");
            let service = CookieFlightSqlService::new(cookie_seen, location(addr), do_get_mode);
            let incoming = TcpListenerStream::new(listener).inspect(move |_| {
                connections.fetch_add(1, Ordering::SeqCst);
            });
            let (shutdown_tx, shutdown_rx) = oneshot::channel();
            let handle = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(FlightServiceServer::new(service))
                    .serve_with_incoming_shutdown(incoming, async move {
                        let _ = shutdown_rx.await;
                    })
                    .await
            });
            Self {
                addr,
                shutdown: Some(shutdown_tx),
                handle,
            }
        }

        async fn shutdown(mut self) {
            if let Some(shutdown) = self.shutdown.take() {
                let _ = shutdown.send(());
            }
            self.handle
                .await
                .expect("server task should finish")
                .expect("server should exit cleanly");
        }
    }

    #[derive(Clone)]
    struct CookieFlightSqlService {
        cookie_required: Arc<AtomicBool>,
        cookie_seen: Arc<AtomicBool>,
        location: String,
        do_get_mode: DoGetMode,
    }

    impl CookieFlightSqlService {
        fn new(cookie_seen: Arc<AtomicBool>, location: String, do_get_mode: DoGetMode) -> Self {
            Self {
                cookie_required: Arc::new(AtomicBool::new(false)),
                cookie_seen,
                location,
                do_get_mode,
            }
        }
    }

    type EmptyResponseStream<T> = EmptyStream<Result<T, Status>>;

    #[async_trait]
    impl FlightService for CookieFlightSqlService {
        type HandshakeStream = EmptyResponseStream<arrow_flight::HandshakeResponse>;
        type ListFlightsStream = EmptyResponseStream<FlightInfo>;
        type DoGetStream =
            std::pin::Pin<Box<dyn futures::Stream<Item = Result<FlightData, Status>> + Send>>;
        type DoPutStream = EmptyResponseStream<PutResult>;
        type DoExchangeStream = EmptyResponseStream<FlightData>;
        type DoActionStream = EmptyResponseStream<arrow_flight::Result>;
        type ListActionsStream = EmptyResponseStream<ActionType>;

        async fn handshake(
            &self,
            _request: Request<tonic::Streaming<arrow_flight::HandshakeRequest>>,
        ) -> Result<Response<Self::HandshakeStream>, Status> {
            Err(Status::unimplemented("handshake"))
        }

        async fn list_flights(
            &self,
            _request: Request<Criteria>,
        ) -> Result<Response<Self::ListFlightsStream>, Status> {
            Err(Status::unimplemented("list_flights"))
        }

        async fn get_flight_info(
            &self,
            _request: Request<FlightDescriptor>,
        ) -> Result<Response<FlightInfo>, Status> {
            self.cookie_required.store(true, Ordering::SeqCst);
            let endpoint = FlightEndpoint {
                ticket: Some(Ticket {
                    ticket: Bytes::from_static(b"ticket"),
                }),
                location: if self.location.is_empty() {
                    vec![]
                } else {
                    vec![Location {
                        uri: self.location.clone(),
                    }]
                },
                expiration_time: None,
                app_metadata: Bytes::new(),
            };

            let mut response = Response::new(FlightInfo {
                schema: Bytes::new(),
                flight_descriptor: None,
                endpoint: vec![endpoint],
                total_records: -1,
                total_bytes: -1,
                ordered: false,
                app_metadata: Bytes::new(),
            });
            response.metadata_mut().insert(
                "set-cookie",
                format!("{COOKIE_VALUE}; Path=/")
                    .parse()
                    .expect("cookie header should be valid"),
            );
            Ok(response)
        }

        async fn poll_flight_info(
            &self,
            _request: Request<FlightDescriptor>,
        ) -> Result<Response<PollInfo>, Status> {
            Err(Status::unimplemented("poll_flight_info"))
        }

        async fn get_schema(
            &self,
            _request: Request<FlightDescriptor>,
        ) -> Result<Response<SchemaResult>, Status> {
            Err(Status::unimplemented("get_schema"))
        }

        async fn do_get(
            &self,
            request: Request<Ticket>,
        ) -> Result<Response<Self::DoGetStream>, Status> {
            if self.cookie_required.load(Ordering::SeqCst) {
                let cookie_header = request
                    .metadata()
                    .get("cookie")
                    .and_then(|value| value.to_str().ok())
                    .ok_or_else(|| Status::unauthenticated("cookie missing"))?;
                if !cookie_header.contains(COOKIE_VALUE) {
                    return Err(Status::unauthenticated("cookie missing"));
                }
            }
            self.cookie_seen.store(true, Ordering::SeqCst);
            match self.do_get_mode {
                DoGetMode::Empty => Ok(Response::new(Box::pin(tokio_stream::empty()))),
                DoGetMode::Error => Err(Status::internal("do_get failed")),
                DoGetMode::NullableMapEntries => {
                    let batch = map_batch(true);
                    let data = arrow_flight::utils::batches_to_flight_data(
                        batch.schema().as_ref(),
                        [&batch],
                    )
                    .map_err(|e| Status::internal(format!("encoding the map batch: {e}")))?;
                    Ok(Response::new(Box::pin(futures::stream::iter(
                        data.into_iter().map(Ok),
                    ))))
                }
                DoGetMode::NullableMapEntriesWithReorderedDictionaryIds => {
                    let data = crate::flight::dictionary_id_fixture::reordered_ids_flight_data();
                    Ok(Response::new(Box::pin(futures::stream::iter(
                        data.into_iter().map(Ok),
                    ))))
                }
                DoGetMode::Marker(marker) => {
                    let batch = marker_batch(marker);
                    let data = arrow_flight::utils::batches_to_flight_data(
                        batch.schema().as_ref(),
                        [&batch],
                    )
                    .map_err(|e| Status::internal(format!("encoding the marker batch: {e}")))?;
                    Ok(Response::new(Box::pin(futures::stream::iter(
                        data.into_iter().map(Ok),
                    ))))
                }
            }
        }

        async fn do_put(
            &self,
            _request: Request<tonic::Streaming<FlightData>>,
        ) -> Result<Response<Self::DoPutStream>, Status> {
            Err(Status::unimplemented("do_put"))
        }

        async fn do_exchange(
            &self,
            _request: Request<tonic::Streaming<FlightData>>,
        ) -> Result<Response<Self::DoExchangeStream>, Status> {
            Err(Status::unimplemented("do_exchange"))
        }

        async fn do_action(
            &self,
            _request: Request<Action>,
        ) -> Result<Response<Self::DoActionStream>, Status> {
            Err(Status::unimplemented("do_action"))
        }

        async fn list_actions(
            &self,
            _request: Request<Empty>,
        ) -> Result<Response<Self::ListActionsStream>, Status> {
            Err(Status::unimplemented("list_actions"))
        }
    }

    #[tokio::test]
    async fn query_to_stream_sends_cookie_to_endpoint_client() {
        let cookie_seen = Arc::new(AtomicBool::new(false));
        let server = TestServer::start(Arc::clone(&cookie_seen), DoGetMode::Empty).await;
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{}", server.addr))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);

        let batches = query_to_stream(
            client,
            "SELECT 1".to_string(),
            Arc::clone(&cookie_store),
            "\"t\"".to_string(),
            EndpointLocationGuard::for_endpoint(&format!("http://{}", server.addr)),
            Arc::new(super::FlightSqlAuth::none()),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("query should succeed");
        assert_eq!(batches, [] as [arrow::array::RecordBatch; 0]);
        assert!(cookie_seen.load(Ordering::SeqCst));

        server.shutdown().await;
    }

    fn has_metric(metrics: &datafusion::physical_plan::metrics::MetricsSet, name: &str) -> bool {
        metrics.sum_by_name(name).is_some()
    }

    /// A `FlightSqlClient` connected lazily to a non-routable address: enough to
    /// build a `FlightSQLTable`/scan plan without ever attempting a connection.
    fn lazy_client() -> FlightSqlClient {
        use arrow_flight::flight_service_client::FlightServiceClient;
        use arrow_flight::sql::client::FlightSqlServiceClient;
        use tonic::transport::Endpoint;

        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let cookie_channel = CookieService::new(channel, Arc::new(CookieStore::new()));
        FlightSqlServiceClient::new_from_inner(FlightServiceClient::new(cookie_channel))
    }

    /// Regression test for #11599: a cluster leaf scan carries the executor's
    /// *unfiltered* row-count/bounds as stamped statistics. Because pushed-down
    /// filters are reported `Exact` (dropping the `FilterExec`), leaving those
    /// statistics `Exact` lets `aggregate_statistics` fold a filtered `COUNT(*)`
    /// to the unfiltered total. The scan must therefore mark its statistics
    /// inexact whenever a filter is pushed to it, while leaving them exact for an
    /// unfiltered scan.
    #[tokio::test]
    async fn scan_marks_stamped_statistics_inexact_when_filter_pushed() {
        use datafusion::catalog::TableProvider;
        use datafusion::common::stats::Precision;
        use datafusion::physical_plan::{StatisticsArgs, StatisticsContext};
        use datafusion::prelude::{SessionContext, col, lit};

        let table = stamped_table();
        let session = SessionContext::new().state();

        // No filter → stamped statistics stay exact (folding a bare COUNT(*) is correct).
        let plan = table
            .scan(&session, None, &[], None)
            .await
            .expect("unfiltered scan should build");
        let unfiltered = StatisticsContext::new()
            .compute(&*plan, &StatisticsArgs::new())
            .expect("statistics should be available");
        assert_eq!(
            unfiltered.num_rows,
            Precision::Exact(150_000),
            "unfiltered scan must keep exact num_rows"
        );

        // With a pushed-down filter → statistics must be inexact so the
        // aggregate-statistics rule cannot fold the (now filtered) COUNT(*).
        let filter = col("v").eq(lit(0_i64));
        let plan = table
            .scan(&session, None, std::slice::from_ref(&filter), None)
            .await
            .expect("filtered scan should build");
        let filtered = StatisticsContext::new()
            .compute(&*plan, &StatisticsArgs::new())
            .expect("statistics should be available");
        assert_eq!(
            filtered.num_rows,
            Precision::Inexact(150_000),
            "filtered scan must degrade num_rows to inexact (issue #11599)"
        );
        assert!(
            matches!(
                filtered.column_statistics[0].max_value,
                Precision::Inexact(_)
            ),
            "filtered scan must degrade column bounds to inexact so MIN/MAX are not folded"
        );
    }

    /// Regression test for #12292, the limit twin of #11599: `LIMIT` is emitted
    /// into the remote SQL, so a scan built with one cannot produce the stamped
    /// slice's row count or column bounds and must not report them `Exact`.
    #[tokio::test]
    async fn scan_marks_stamped_statistics_inexact_when_limit_pushed() {
        use datafusion::catalog::TableProvider;
        use datafusion::common::stats::Precision;
        use datafusion::physical_plan::{StatisticsArgs, StatisticsContext};
        use datafusion::prelude::SessionContext;

        let table = stamped_table();
        let session = SessionContext::new().state();

        let plan = table
            .scan(&session, None, &[], Some(10))
            .await
            .expect("limited scan should build");
        let limited = StatisticsContext::new()
            .compute(&*plan, &StatisticsArgs::new())
            .expect("statistics should be available");
        assert_eq!(
            limited.num_rows,
            Precision::Inexact(150_000),
            "a scan whose SQL carries LIMIT 10 must not claim an exact 150000-row count"
        );
        assert!(
            matches!(
                limited.column_statistics[0].max_value,
                Precision::Inexact(_)
            ),
            "the limited scan's rows are a subset, so its bounds must be inexact too"
        );
    }

    /// Regression test for #12292: `LimitPushdown` introduces the limit through
    /// `with_fetch` and then drops the `GlobalLimitExec`, so the statistics the
    /// new plan carries are the only ones left describing the row count.
    #[tokio::test]
    async fn with_fetch_marks_stamped_statistics_inexact() {
        use datafusion::common::stats::Precision;
        use datafusion::physical_plan::{StatisticsArgs, StatisticsContext};

        let exec = build_exec(lazy_client(), Arc::new(CookieStore::new()))
            .with_statistics(stamped_statistics());

        // No limit anywhere: the scan returns the whole stamped slice.
        assert_eq!(
            StatisticsContext::new()
                .compute(&exec, &StatisticsArgs::new())
                .expect("statistics should be available")
                .num_rows,
            Precision::Exact(150_000),
            "an unlimited scan must keep exact num_rows"
        );

        let limited = exec
            .with_fetch(Some(10))
            .expect("with_fetch should produce a plan");
        let stats = StatisticsContext::new()
            .compute(&*limited, &StatisticsArgs::new())
            .expect("statistics should be available");
        assert_eq!(
            stats.num_rows,
            Precision::Inexact(150_000),
            "a limit pushed in through with_fetch must degrade num_rows to inexact"
        );
        assert!(
            matches!(stats.column_statistics[0].max_value, Precision::Inexact(_)),
            "a limit pushed in through with_fetch must degrade column bounds too"
        );

        // `with_fetch(None)` on an unlimited scan leaves the limit unset, so the
        // statistics stay exact.
        let unchanged = exec
            .with_fetch(None)
            .expect("with_fetch should produce a plan");
        assert_eq!(
            StatisticsContext::new()
                .compute(&*unchanged, &StatisticsArgs::new())
                .expect("statistics should be available")
                .num_rows,
            Precision::Exact(150_000),
            "with_fetch(None) on an unlimited scan must not degrade statistics"
        );
    }

    /// Schema the stamped-statistics fixtures describe.
    fn stamped_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]))
    }

    /// A cluster leaf table carrying the statistics one executor reported for its
    /// whole slice — the shape `get_partitions_from_store` stamps onto each leaf.
    fn stamped_table() -> super::FlightSQLTable {
        super::FlightSQLTable::create_with_schema(
            "flightsql",
            "executor-1",
            lazy_client(),
            TableReference::bare("customer"),
            stamped_schema(),
            Arc::new(CookieStore::new()),
        )
        .with_statistics(Some(stamped_statistics()))
    }

    /// Statistics as an executor reports them for its whole table slice: an exact
    /// row count and exact column bounds over every row it holds.
    fn stamped_statistics() -> datafusion::common::Statistics {
        use datafusion::common::stats::Precision;
        use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};

        Statistics {
            num_rows: Precision::Exact(150_000),
            total_byte_size: Precision::Exact(1_200_000),
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Exact(ScalarValue::Int64(Some(149_999))),
                min_value: Precision::Exact(ScalarValue::Int64(Some(0))),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Exact(1_200_000),
            }],
        }
    }

    fn build_exec(client: FlightSqlClient, cookie_store: Arc<CookieStore>) -> FlightSqlExec {
        let schema = stamped_schema();
        FlightSqlExec::new(
            None,
            &schema,
            &TableReference::bare("metrics_table"),
            client,
            &[],
            None,
            cookie_store,
        )
        .expect("exec should build")
    }

    fn build_exec_multi_col(
        client: FlightSqlClient,
        cookie_store: Arc<CookieStore>,
    ) -> FlightSqlExec {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        FlightSqlExec::new(
            None,
            &schema,
            &TableReference::bare("test_table"),
            client,
            &[],
            None,
            cookie_store,
        )
        .expect("exec should build")
    }

    #[tokio::test]
    async fn flight_sql_exec_metrics_recorded_for_empty_stream() {
        let cookie_seen = Arc::new(AtomicBool::new(false));
        let server = TestServer::start(Arc::clone(&cookie_seen), DoGetMode::Empty).await;
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{}", server.addr))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);

        let exec = build_exec(client, Arc::clone(&cookie_store));
        let stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute should succeed");
        let output = stream
            .try_collect::<Vec<_>>()
            .await
            .expect("stream should succeed");
        assert_eq!(output, [] as [arrow::array::RecordBatch; 0]);

        let metrics = exec.metrics().expect("metrics should exist");
        assert!(has_metric(&metrics, "first_batch_time"));
        assert!(has_metric(&metrics, "fetch_time"));

        server.shutdown().await;
    }

    #[tokio::test]
    async fn flight_sql_exec_metrics_handle_error_item_and_early_drop() {
        let cookie_seen = Arc::new(AtomicBool::new(false));
        let server = TestServer::start(Arc::clone(&cookie_seen), DoGetMode::Error).await;
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{}", server.addr))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);

        let exec = build_exec(client, Arc::clone(&cookie_store));
        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute should succeed");

        let first = stream.next().await;
        assert!(first.is_some());
        first
            .expect("item should exist")
            .expect_err("item should be an error");

        drop(stream);

        let metrics = exec.metrics().expect("metrics should exist");
        assert!(has_metric(&metrics, "first_batch_time"));
        assert!(has_metric(&metrics, "fetch_time"));

        server.shutdown().await;
    }

    #[tokio::test]
    async fn try_pushdown_sort_returns_unsupported_for_non_column_expr() {
        use arrow::compute::SortOptions;
        use datafusion::common::ScalarValue;
        use datafusion::physical_expr::expressions::Literal;
        use datafusion::physical_plan::SortOrderPushdownResult;

        let cookie_seen = Arc::new(AtomicBool::new(false));
        let server = TestServer::start(Arc::clone(&cookie_seen), DoGetMode::Empty).await;
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{}", server.addr))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);

        let exec = build_exec(client, Arc::clone(&cookie_store));
        let sort_expr = PhysicalSortExpr {
            expr: Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
            options: SortOptions::default(),
        };
        let result = exec
            .try_pushdown_sort(&[sort_expr])
            .expect("try_pushdown_sort should not error");
        assert!(
            matches!(result, SortOrderPushdownResult::Unsupported),
            "expected Unsupported for non-column sort expression"
        );

        server.shutdown().await;
    }

    #[tokio::test]
    async fn try_pushdown_sort_returns_exact_for_column_expr() {
        use arrow::compute::SortOptions;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::SortOrderPushdownResult;

        let cookie_seen = Arc::new(AtomicBool::new(false));
        let server = TestServer::start(Arc::clone(&cookie_seen), DoGetMode::Empty).await;
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{}", server.addr))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);

        let exec = build_exec_multi_col(client, Arc::clone(&cookie_store));
        let sort_expr = PhysicalSortExpr {
            expr: Arc::new(Column::new("a", 0)),
            options: SortOptions::default(),
        };
        let result = exec
            .try_pushdown_sort(&[sort_expr])
            .expect("try_pushdown_sort should not error");
        assert!(
            matches!(result, SortOrderPushdownResult::Exact { .. }),
            "expected Exact for column sort expression"
        );

        server.shutdown().await;
    }

    #[tokio::test]
    async fn sql_includes_order_by_after_sort_pushdown() {
        use arrow::compute::SortOptions;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::SortOrderPushdownResult;

        let cookie_seen = Arc::new(AtomicBool::new(false));
        let server = TestServer::start(Arc::clone(&cookie_seen), DoGetMode::Empty).await;
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{}", server.addr))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);

        let exec = build_exec_multi_col(client, Arc::clone(&cookie_store));
        let sort_exprs = vec![
            PhysicalSortExpr {
                expr: Arc::new(Column::new("a", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            },
            PhysicalSortExpr {
                expr: Arc::new(Column::new("b", 1)),
                options: SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            },
        ];
        let result = exec
            .try_pushdown_sort(&sort_exprs)
            .expect("try_pushdown_sort should not error");
        let SortOrderPushdownResult::Exact { inner } = result else {
            panic!("expected Exact result from try_pushdown_sort");
        };
        let pushed_exec = inner
            .downcast_ref::<FlightSqlExec>()
            .expect("inner should be FlightSqlExec");
        let sql = pushed_exec.sql().expect("sql should succeed");
        assert!(
            sql.contains("ORDER BY a ASC NULLS FIRST, b DESC NULLS LAST"),
            "expected ORDER BY clause in SQL, got: {sql}"
        );

        server.shutdown().await;
    }

    /// Regression test for #13495 over the whole connector read path: a Flight SQL server that
    /// declares a `MAP`'s `entries` field nullable — which the Arrow map layout forbids — yields a
    /// column that no kernel can rebuild. `query_to_stream` corrects the declaration as each batch
    /// is decoded, so the column that reaches the plan is one a kernel can touch.
    ///
    /// It runs through `FlightSqlServiceClient::do_get_flight_data`, a method the
    /// `spiceai/arrow-rs` fork adds: the stock `do_get` decodes internally, leaving no place to
    /// replace the schema message before arrow refuses it.
    #[tokio::test]
    async fn query_to_stream_corrects_a_servers_nullable_map_entries_declaration() {
        use arrow::array::MapArray;

        let cookie_seen = Arc::new(AtomicBool::new(false));
        let server =
            TestServer::start(Arc::clone(&cookie_seen), DoGetMode::NullableMapEntries).await;
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{}", server.addr))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);

        let batches = query_to_stream(
            client,
            "SELECT m FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            EndpointLocationGuard::for_endpoint(&format!("http://{}", server.addr)),
            Arc::new(super::FlightSqlAuth::none()),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("a nullable entries declaration is relabelled, not refused");

        let [batch] = batches.as_slice() else {
            panic!("the server serves exactly one batch, got {}", batches.len());
        };
        match batch.schema().field(0).data_type() {
            DataType::Map(entries, _) => assert!(
                !entries.is_nullable(),
                "the decoded batch still carries the server's non-conforming declaration"
            ),
            other => panic!("expected a Map column, got {other:?}"),
        }

        // The property the declaration controls: every kernel that touches a map column rebuilds
        // it through this constructor, and a nullable `entries` field is refused there outright.
        let map = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("a Map column");
        let (field, offsets, entries, nulls, ordered) = map.clone().into_parts();
        MapArray::try_new(field, offsets, entries, nulls, ordered)
            .expect("the corrected column can be rebuilt by a kernel");

        server.shutdown().await;
    }

    /// Regression test: correcting the map declaration must keep the server's dictionary ids.
    /// The correction re-encoded the schema message, which numbered the dictionaries afresh, so a
    /// server numbering its dictionaries in another order had each dictionary column decoded
    /// against another column's dictionary — wrong values, and no error.
    #[tokio::test]
    async fn query_to_stream_keeps_the_servers_dictionary_ids_when_correcting_a_map() {
        use crate::flight::dictionary_id_fixture::{expected_values, values};

        let cookie_seen = Arc::new(AtomicBool::new(false));
        let server = TestServer::start(
            Arc::clone(&cookie_seen),
            DoGetMode::NullableMapEntriesWithReorderedDictionaryIds,
        )
        .await;
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{}", server.addr))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);

        let batches = query_to_stream(
            client,
            "SELECT a, m, c FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            EndpointLocationGuard::for_endpoint(&format!("http://{}", server.addr)),
            Arc::new(super::FlightSqlAuth::none()),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("a nullable entries declaration is relabelled, not refused");

        let [batch] = batches.as_slice() else {
            panic!("the server serves exactly one batch, got {}", batches.len());
        };
        assert_eq!(values(batch), expected_values());

        server.shutdown().await;
    }

    /// The marker the server a query is configured against serves.
    const ENDPOINT_MARKER: i64 = 1;
    /// The marker the server an endpoint location names serves.
    const LOCATION_MARKER: i64 = 2;

    fn marker_batch(marker: i64) -> arrow::array::RecordBatch {
        arrow::array::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "marker",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(arrow::array::Int64Array::from(vec![marker]))],
        )
        .expect("marker batch")
    }

    fn markers(batches: &[arrow::array::RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("an Int64 marker column")
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn location_guard(endpoint: &str, allow_private_hosts: bool) -> EndpointLocationGuard {
        EndpointLocationGuard {
            allow_private_hosts,
            ..EndpointLocationGuard::for_endpoint(endpoint)
        }
    }

    async fn query_markers(
        client: FlightSqlClient,
        cookie_store: Arc<CookieStore>,
        locations: EndpointLocationGuard,
    ) -> Vec<i64> {
        let batches = query_to_stream(
            client,
            "SELECT marker FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            locations,
            Arc::new(super::FlightSqlAuth::none()),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("query should succeed");
        markers(&batches)
    }

    /// Queries a server configured as `endpoint(its address)` that serves [`ENDPOINT_MARKER`]
    /// and returns `location(second)` as its endpoint location, where `second` is the address of
    /// a server that serves [`LOCATION_MARKER`]. Returns the markers the query read and the
    /// connections the second server accepted.
    async fn query_through_location(
        location: impl FnOnce(SocketAddr) -> String,
        endpoint: impl FnOnce(SocketAddr) -> String,
        allow_private_hosts: bool,
    ) -> (Vec<i64>, usize) {
        query_through_location_guarded_as(location, endpoint, None, allow_private_hosts).await
    }

    /// Like [`query_through_location`], but the guard judges the locations as if the configured
    /// endpoint were `guard_endpoint(its address)` when one is given, while the query still
    /// connects to `endpoint(its address)`.
    async fn query_through_location_guarded_as(
        location: impl FnOnce(SocketAddr) -> String,
        endpoint: impl FnOnce(SocketAddr) -> String,
        guard_endpoint: Option<fn(SocketAddr) -> String>,
        allow_private_hosts: bool,
    ) -> (Vec<i64>, usize) {
        let second_connections = Arc::new(AtomicUsize::new(0));
        let second = TestServer::start_with_location(
            |_| String::new(),
            Arc::default(),
            DoGetMode::Marker(LOCATION_MARKER),
            Arc::clone(&second_connections),
        )
        .await;
        let second_addr = second.addr;
        let first = TestServer::start_with_location(
            |_| location(second_addr),
            Arc::default(),
            DoGetMode::Marker(ENDPOINT_MARKER),
            Arc::default(),
        )
        .await;

        let guarded_endpoint = guard_endpoint.map(|guard_endpoint| guard_endpoint(first.addr));
        let endpoint = endpoint(first.addr);
        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(endpoint.clone())
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let client: FlightSqlClient = arrow_flight::sql::client::FlightSqlServiceClient::new(
            CookieService::new(channel, Arc::clone(&cookie_store)),
        );
        let markers = query_markers(
            client,
            cookie_store,
            location_guard(
                guarded_endpoint.as_deref().unwrap_or(&endpoint),
                allow_private_hosts,
            ),
        )
        .await;

        first.shutdown().await;
        second.shutdown().await;
        (markers, second_connections.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn an_endpoint_location_on_a_loopback_address_is_not_followed() {
        let (markers, location_connections) = query_through_location(
            |second| format!("grpc://127.0.0.1:{}", second.port()),
            |first| format!("http://localhost:{}", first.port()),
            false,
        )
        .await;
        assert_eq!(markers, [ENDPOINT_MARKER]);
        assert_eq!(location_connections, 0);
    }

    #[tokio::test]
    async fn an_endpoint_location_on_localhost_is_not_followed() {
        let (markers, location_connections) = query_through_location(
            |second| format!("grpc://localhost:{}", second.port()),
            |first| format!("http://127.0.0.1:{}", first.port()),
            false,
        )
        .await;
        assert_eq!(markers, [ENDPOINT_MARKER]);
        assert_eq!(location_connections, 0);
    }

    #[tokio::test]
    async fn an_internal_endpoint_location_is_followed_when_private_hosts_are_allowed() {
        let (markers, location_connections) = query_through_location(
            |second| format!("grpc://127.0.0.1:{}", second.port()),
            |first| format!("http://localhost:{}", first.port()),
            true,
        )
        .await;
        assert_eq!(markers, [LOCATION_MARKER]);
        assert_eq!(location_connections, 1);
    }

    #[tokio::test]
    async fn an_endpoint_location_on_the_configured_endpoints_host_is_followed() {
        let (markers, location_connections) = query_through_location(
            |second| format!("grpc://127.0.0.1:{}", second.port()),
            |first| format!("http://127.0.0.1:{}", first.port()),
            false,
        )
        .await;
        assert_eq!(markers, [LOCATION_MARKER]);
        assert_eq!(location_connections, 1);
    }

    #[tokio::test]
    async fn an_empty_or_reuse_connection_location_reads_from_the_configured_endpoint() {
        for location in ["", "arrow-flight-reuse-connection://?"] {
            let (markers, location_connections) = query_through_location(
                |_| location.to_string(),
                |first| format!("http://localhost:{}", first.port()),
                false,
            )
            .await;
            assert_eq!(markers, [ENDPOINT_MARKER], "location {location:?}");
            assert_eq!(location_connections, 0, "location {location:?}");
        }
    }

    /// `flight.invalid` never resolves (RFC 6761), so the rows can only come from the checked
    /// address the channel was given.
    #[tokio::test]
    async fn a_channel_to_checked_addresses_connects_only_to_them() {
        let server = TestServer::start_with_location(
            |_| String::new(),
            Arc::default(),
            DoGetMode::Marker(LOCATION_MARKER),
            Arc::default(),
        )
        .await;
        let channel = flight_client::tls::new_tls_flight_channel_to_addresses(
            &format!("grpc://flight.invalid:{}", server.addr.port()),
            vec![server.addr.ip()],
        )
        .await
        .expect("channel should connect to the checked address");
        let cookie_store = Arc::new(CookieStore::new());
        let client: FlightSqlClient = arrow_flight::sql::client::FlightSqlServiceClient::new(
            CookieService::new(channel, Arc::clone(&cookie_store)),
        );

        let markers = query_markers(client, cookie_store, EndpointLocationGuard::default()).await;
        assert_eq!(markers, [LOCATION_MARKER]);

        server.shutdown().await;
    }

    #[tokio::test]
    async fn endpoint_location_destinations() {
        let refused = |host: &str| LocationDestination::Refused {
            host: host.to_string(),
        };
        let guard = location_guard("grpc://flight.example.com:80", false);
        for (location, expected) in [
            ("grpc://127.0.0.1:1", refused("127.0.0.1")),
            ("grpc://[::1]:1", refused("::1")),
            ("grpc+tls://10.1.2.3:443", refused("10.1.2.3")),
            ("grpc://169.254.169.254:80", refused("169.254.169.254")),
            (
                "grpc://[::ffff:169.254.169.254]:80",
                refused("::ffff:169.254.169.254"),
            ),
            ("grpc://localhost:1", refused("localhost")),
            (
                "grpc://metadata.google.internal:80",
                refused("metadata.google.internal"),
            ),
            (
                "grpc+tls://8.8.8.8:443",
                LocationDestination::Checked(vec!["8.8.8.8".parse().expect("an IP address")]),
            ),
            (
                "arrow-flight-reuse-connection://?",
                LocationDestination::OriginalConnection,
            ),
            ("not a location", LocationDestination::OriginalConnection),
            // tonic connects to a Unix domain socket for a `unix:` URI.
            (
                "unix://flight.example.com/flight.sock",
                LocationDestination::OriginalConnection,
            ),
        ] {
            assert_eq!(guard.destination(location).await, expected, "{location}");
        }

        let allowed = location_guard("grpc://flight.example.com:80", true);
        assert_eq!(
            allowed.destination("grpc://127.0.0.1:1").await,
            LocationDestination::AsNamed
        );
        assert_eq!(
            allowed
                .destination("arrow-flight-reuse-connection://?")
                .await,
            LocationDestination::OriginalConnection
        );
    }

    /// A location on the configured endpoint's host is resolved and held to that host's first
    /// answer like any checked location, never connected to by name. `flight.invalid` never
    /// resolves (RFC 6761), so the location falls back to the configured endpoint.
    #[tokio::test]
    async fn a_location_on_the_configured_host_is_resolved_not_followed_by_name() {
        let guard = location_guard("grpc://flight.invalid:80", false);
        assert_eq!(
            guard.destination("grpc+tls://FLIGHT.invalid.:8443").await,
            LocationDestination::OriginalConnection
        );
    }

    #[tokio::test]
    async fn a_location_without_tls_is_not_followed_from_a_tls_endpoint() {
        let unencrypted = |host: &str, scheme: &str| LocationDestination::Unencrypted {
            host: host.to_string(),
            scheme: scheme.to_string(),
        };
        for allow_private_hosts in [false, true] {
            let guard = location_guard("grpc+tls://flight.example.com:443", allow_private_hosts);
            for (location, expected) in [
                (
                    "grpc://flight.example.com:8815",
                    unencrypted("flight.example.com", "grpc"),
                ),
                (
                    "grpc+tcp://flight.example.com:8815",
                    unencrypted("flight.example.com", "grpc+tcp"),
                ),
                ("http://8.8.8.8:80", unencrypted("8.8.8.8", "http")),
                ("GRPC://8.8.8.8:80", unencrypted("8.8.8.8", "grpc")),
                ("HTTP://8.8.8.8:80", unencrypted("8.8.8.8", "http")),
                (
                    "arrow-flight-reuse-connection://?",
                    LocationDestination::OriginalConnection,
                ),
                // Leading space: the URL parser ignores it, but the channel would not see a
                // TLS scheme, so the location is not followed.
                (
                    " grpc+tls://8.8.8.8:443",
                    LocationDestination::OriginalConnection,
                ),
                (
                    "unix://flight.example.com/flight.sock",
                    LocationDestination::OriginalConnection,
                ),
            ] {
                assert_eq!(
                    guard.destination(location).await,
                    expected,
                    "{location} (allow_private_hosts: {allow_private_hosts})"
                );
            }
        }
        let guard = location_guard("https://flight.example.com", false);
        assert_eq!(
            guard.destination("grpc+tls://127.0.0.1:1").await,
            LocationDestination::Refused {
                host: "127.0.0.1".to_string()
            }
        );
        // URI schemes are case-insensitive: an upper-case TLS location connects with TLS and is
        // checked like any other, and an upper-case TLS endpoint still refuses plaintext.
        for (endpoint, location, expected) in [
            (
                "grpc+tls://flight.example.com:443",
                "GRPC+TLS://8.8.8.8:443",
                LocationDestination::Checked(vec!["8.8.8.8".parse().expect("an IP address")]),
            ),
            (
                "grpc+tls://flight.example.com:443",
                "HTTPS://8.8.8.8:443",
                LocationDestination::Checked(vec!["8.8.8.8".parse().expect("an IP address")]),
            ),
            (
                "GRPC+TLS://flight.example.com:443",
                "grpc://8.8.8.8:80",
                unencrypted("8.8.8.8", "grpc"),
            ),
            (
                "HTTPS://flight.example.com",
                "http://8.8.8.8:80",
                unencrypted("8.8.8.8", "http"),
            ),
        ] {
            assert_eq!(
                location_guard(endpoint, false).destination(location).await,
                expected,
                "{endpoint} -> {location}"
            );
        }
    }

    /// A location with an upper-case TLS scheme behind a TLS endpoint is connected to with TLS,
    /// never in plaintext: the location's server here speaks only plaintext, so a TLS connection
    /// fails and the query reads from the configured endpoint, while a plaintext one would have
    /// read the location's marker with the connection's credentials.
    #[tokio::test]
    async fn an_upper_case_tls_location_is_never_connected_to_in_plaintext() {
        let guard_endpoint: fn(SocketAddr) -> String =
            |first| format!("grpc+tls://localhost:{}", first.port());
        for location in [
            (|second: SocketAddr| format!("GRPC+TLS://localhost:{}", second.port()))
                as fn(SocketAddr) -> String,
            |second: SocketAddr| format!("HTTPS://localhost:{}", second.port()),
        ] {
            for allow_private_hosts in [false, true] {
                let (markers, _) = query_through_location_guarded_as(
                    location,
                    |first| format!("http://localhost:{}", first.port()),
                    Some(guard_endpoint),
                    allow_private_hosts,
                )
                .await;
                assert_eq!(
                    markers,
                    [ENDPOINT_MARKER],
                    "allow_private_hosts: {allow_private_hosts}"
                );
            }
        }
    }

    #[tokio::test]
    async fn an_endpoint_location_on_a_configured_internal_name_is_followed() {
        let (markers, location_connections) = query_through_location(
            |second| format!("grpc://localhost:{}", second.port()),
            |first| format!("http://localhost:{}", first.port()),
            false,
        )
        .await;
        assert_eq!(markers, [LOCATION_MARKER]);
        assert_eq!(location_connections, 1);
    }

    #[test]
    fn unencrypted_location_warning_names_the_host_the_scheme_and_the_fix() {
        assert_eq!(
            super::unencrypted_location_warning(
                "\"sales\".\"orders\"",
                "flight.example.com",
                "grpc"
            ),
            "Flight SQL table \"sales\".\"orders\" did not connect to 'flight.example.com', an endpoint location the server returned, so it requests that endpoint's data from the configured endpoint instead, and the query fails if that endpoint cannot serve it. \
            Cause: the location uses `grpc`, which does not encrypt the connection, while the configured endpoint uses TLS, and the connection's credentials are not sent unencrypted. \
            Configure the server to return `grpc+tls` endpoint locations. \
            See: https://spiceai.org/docs/components/data-connectors/flightsql"
        );
    }

    #[test]
    fn refused_location_warning_names_the_host_its_impact_and_the_setting() {
        assert_eq!(
            super::refused_location_warning("\"sales\".\"orders\"", "10.0.0.5"),
            "Flight SQL table \"sales\".\"orders\" did not connect to '10.0.0.5', an endpoint location the server returned, so it requests that endpoint's data from the configured endpoint instead, and the query fails if that endpoint cannot serve it. \
            Cause: '10.0.0.5' is, or resolves to, a private, loopback, or link-local address. \
            If the server intentionally serves data from an internal address, set `SPICE_URL_TABLE_ALLOW_PRIVATE_HOSTS=true`. \
            See: https://spiceai.org/docs/components/data-connectors/flightsql"
        );
    }

    #[tokio::test]
    async fn query_to_stream_propagates_token_to_endpoint_client() {
        // Verify that a bearer token set on the main client is propagated to the
        // per-endpoint client created when following FlightEndpoint.location.
        // Servers like StarRocks enforce authentication on every connection.
        const TOKEN_VALUE: &str = "test-bearer-token";
        let cookie_seen = Arc::new(AtomicBool::new(false));
        let token_seen = Arc::new(AtomicBool::new(false));

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let addr = listener.local_addr().expect("listener should have addr");
        let location = format!("http://{addr}");
        let service = {
            let token_seen = Arc::clone(&token_seen);
            TokenFlightSqlService {
                cookie_seen: Arc::clone(&cookie_seen),
                token_seen,
                location: location.clone(),
                expected_token: TOKEN_VALUE.to_string(),
            }
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(FlightServiceServer::new(service))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        let cookie_store = Arc::new(CookieStore::new());
        let channel = Channel::from_shared(format!("http://{addr}"))
            .expect("channel should parse")
            .connect()
            .await
            .expect("channel should connect");
        let channel = CookieService::new(channel, Arc::clone(&cookie_store));
        let mut client: FlightSqlClient =
            arrow_flight::sql::client::FlightSqlServiceClient::new(channel);
        client.set_token(TOKEN_VALUE.to_string());

        let _batches = query_to_stream(
            client,
            "SELECT 1".to_string(),
            Arc::clone(&cookie_store),
            "\"t\"".to_string(),
            EndpointLocationGuard::for_endpoint(&location),
            Arc::new(super::FlightSqlAuth::none()),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("query should succeed");

        assert!(
            token_seen.load(Ordering::SeqCst),
            "bearer token should have been forwarded to the per-endpoint DoGet client"
        );

        let _ = shutdown_tx.send(());
        handle
            .await
            .expect("server should finish")
            .expect("server should exit cleanly");
    }

    // -----------------------------------------------------------------------
    // Test server that enforces bearer-token auth on DoGet.
    // Used by `query_to_stream_propagates_token_to_endpoint_client`.
    // -----------------------------------------------------------------------
    struct TokenFlightSqlService {
        cookie_seen: Arc<AtomicBool>,
        token_seen: Arc<AtomicBool>,
        location: String,
        expected_token: String,
    }
    #[async_trait]
    impl FlightService for TokenFlightSqlService {
        type HandshakeStream = EmptyResponseStream<arrow_flight::HandshakeResponse>;
        type ListFlightsStream = EmptyResponseStream<FlightInfo>;
        type DoGetStream = EmptyResponseStream<FlightData>;
        type DoPutStream = EmptyResponseStream<PutResult>;
        type DoExchangeStream = EmptyResponseStream<FlightData>;
        type DoActionStream = EmptyResponseStream<arrow_flight::Result>;
        type ListActionsStream = EmptyResponseStream<ActionType>;

        async fn handshake(
            &self,
            _request: Request<tonic::Streaming<arrow_flight::HandshakeRequest>>,
        ) -> Result<Response<Self::HandshakeStream>, Status> {
            Err(Status::unimplemented("handshake"))
        }

        async fn list_flights(
            &self,
            _request: Request<Criteria>,
        ) -> Result<Response<Self::ListFlightsStream>, Status> {
            Err(Status::unimplemented("list_flights"))
        }

        async fn get_flight_info(
            &self,
            _request: Request<FlightDescriptor>,
        ) -> Result<Response<FlightInfo>, Status> {
            // Return an endpoint pointing back at this server so the client
            // must create a per-endpoint FlightSqlServiceClient and call DoGet on it.
            let endpoint = FlightEndpoint {
                ticket: Some(Ticket {
                    ticket: Bytes::from_static(b"tok-ticket"),
                }),
                location: vec![Location {
                    uri: self.location.clone(),
                }],
                expiration_time: None,
                app_metadata: Bytes::new(),
            };
            Ok(Response::new(FlightInfo {
                schema: Bytes::new(),
                flight_descriptor: None,
                endpoint: vec![endpoint],
                total_records: -1,
                total_bytes: -1,
                ordered: false,
                app_metadata: Bytes::new(),
            }))
        }

        async fn poll_flight_info(
            &self,
            _request: Request<FlightDescriptor>,
        ) -> Result<Response<PollInfo>, Status> {
            Err(Status::unimplemented("poll_flight_info"))
        }

        async fn get_schema(
            &self,
            _request: Request<FlightDescriptor>,
        ) -> Result<Response<SchemaResult>, Status> {
            Err(Status::unimplemented("get_schema"))
        }

        async fn do_get(
            &self,
            request: Request<Ticket>,
        ) -> Result<Response<Self::DoGetStream>, Status> {
            // Enforce bearer-token auth: reject if the token is missing or wrong.
            let auth = request
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| Status::unauthenticated("missing authorization header"))?;
            if auth != format!("Bearer {}", self.expected_token) {
                return Err(Status::unauthenticated("invalid bearer token"));
            }
            self.cookie_seen.store(true, Ordering::SeqCst);
            self.token_seen.store(true, Ordering::SeqCst);
            Ok(Response::new(tokio_stream::empty()))
        }

        async fn do_put(
            &self,
            _request: Request<tonic::Streaming<FlightData>>,
        ) -> Result<Response<Self::DoPutStream>, Status> {
            Err(Status::unimplemented("do_put"))
        }

        async fn do_exchange(
            &self,
            _request: Request<tonic::Streaming<FlightData>>,
        ) -> Result<Response<Self::DoExchangeStream>, Status> {
            Err(Status::unimplemented("do_exchange"))
        }

        async fn do_action(
            &self,
            _request: Request<Action>,
        ) -> Result<Response<Self::DoActionStream>, Status> {
            Err(Status::unimplemented("do_action"))
        }

        async fn list_actions(
            &self,
            _request: Request<Empty>,
        ) -> Result<Response<Self::ListActionsStream>, Status> {
            Err(Status::unimplemented("list_actions"))
        }
    }

    // -----------------------------------------------------------------------
    // Test server that issues session tokens from `Handshake` and forgets them
    // on `restart`, the way a Spice server's in-memory session store does.
    // -----------------------------------------------------------------------
    const SESSION_USERNAME: &str = "spice";
    const SESSION_PASSWORD: &str = "secret";
    /// `Basic` credentials for `spice:secret`.
    const SESSION_BASIC: &str = "Basic c3BpY2U6c2VjcmV0";

    #[derive(Clone, Copy)]
    enum SessionMode {
        /// One endpoint serving `id_batch`.
        OneEndpoint,
        /// One endpoint whose location is the server's own address, so the data is read
        /// over a client built for that location.
        OneEndpointAtOwnLocation,
        /// Two endpoints; serving the first one forgets every session, so the second is
        /// rejected after rows have been returned.
        RestartAfterFirstEndpoint,
        /// One endpoint. Plans any query and checks the token only once the data stream has
        /// started, so the rejection is the stream's first message rather than the `DoGet`
        /// response.
        RejectInStream,
        /// One endpoint. Every login after the first issues its session as a cookie and no
        /// bearer token, and a bearer token, when one is sent, must name a live session.
        CookieSessionAfterFirstLogin,
        /// Two endpoints; serving the first one forgets every session and fails with
        /// `Unavailable`, so the second is rejected after an error has been returned.
        FailFirstEndpointThenRestart,
    }

    #[derive(Clone)]
    struct SessionFlightSqlService {
        sessions: Arc<parking_lot::Mutex<std::collections::HashSet<String>>>,
        handshakes: Arc<AtomicUsize>,
        connections: Arc<AtomicUsize>,
        location: Arc<parking_lot::Mutex<String>>,
        mode: SessionMode,
    }

    impl SessionFlightSqlService {
        fn new(mode: SessionMode) -> Self {
            Self {
                sessions: Arc::default(),
                handshakes: Arc::default(),
                connections: Arc::default(),
                location: Arc::default(),
                mode,
            }
        }

        fn restart(&self) {
            self.sessions.lock().clear();
        }

        fn handshakes(&self) -> usize {
            self.handshakes.load(Ordering::SeqCst)
        }

        fn connections(&self) -> usize {
            self.connections.load(Ordering::SeqCst)
        }

        fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
            let metadata = request.metadata();
            let bearer = metadata
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "));
            let cookie = metadata
                .get("cookie")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split("; ").find_map(|c| c.strip_prefix("sid=")));
            let token = bearer
                .or(cookie)
                .ok_or_else(|| Status::unauthenticated("Missing authorization header"))?;
            if self.sessions.lock().contains(token) {
                Ok(())
            } else {
                Err(Status::unauthenticated("Invalid credentials"))
            }
        }

        async fn start(&self) -> (TestServer, FlightSqlClient, Arc<CookieStore>) {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("listener should bind");
            let addr = listener.local_addr().expect("listener should have addr");
            *self.location.lock() = format!("http://{addr}");
            let service = self.clone();
            let connections = Arc::clone(&self.connections);
            let incoming = TcpListenerStream::new(listener).inspect(move |_| {
                connections.fetch_add(1, Ordering::SeqCst);
            });
            let (shutdown_tx, shutdown_rx) = oneshot::channel();
            let handle = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(FlightServiceServer::new(service))
                    .serve_with_incoming_shutdown(incoming, async move {
                        let _ = shutdown_rx.await;
                    })
                    .await
            });
            let cookie_store = Arc::new(CookieStore::new());
            let channel = Channel::from_shared(format!("http://{addr}"))
                .expect("channel should parse")
                .connect()
                .await
                .expect("channel should connect");
            let channel = CookieService::new(channel, Arc::clone(&cookie_store));
            let client = arrow_flight::sql::client::FlightSqlServiceClient::new(channel);
            let server = TestServer {
                addr,
                shutdown: Some(shutdown_tx),
                handle,
            };
            (server, client, cookie_store)
        }
    }

    fn id_batch() -> arrow::array::RecordBatch {
        arrow::array::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3]))],
        )
        .expect("batch should build")
    }

    fn ids(batches: &[arrow::array::RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("id column should be Int64")
                    .values()
                    .to_vec()
            })
            .collect()
    }

    type BoxedResponseStream<T> =
        std::pin::Pin<Box<dyn futures::Stream<Item = Result<T, Status>> + Send>>;

    #[async_trait]
    impl FlightService for SessionFlightSqlService {
        type HandshakeStream = EmptyResponseStream<arrow_flight::HandshakeResponse>;
        type ListFlightsStream = EmptyResponseStream<FlightInfo>;
        type DoGetStream = BoxedResponseStream<FlightData>;
        type DoPutStream = EmptyResponseStream<PutResult>;
        type DoExchangeStream = EmptyResponseStream<FlightData>;
        type DoActionStream = EmptyResponseStream<arrow_flight::Result>;
        type ListActionsStream = EmptyResponseStream<ActionType>;

        async fn handshake(
            &self,
            request: Request<tonic::Streaming<arrow_flight::HandshakeRequest>>,
        ) -> Result<Response<Self::HandshakeStream>, Status> {
            let basic = request
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok());
            if basic != Some(SESSION_BASIC) {
                return Err(Status::unauthenticated("Invalid credentials"));
            }
            let n = self.handshakes.fetch_add(1, Ordering::SeqCst) + 1;
            let token = format!("session-{n}");
            self.sessions.lock().insert(token.clone());
            let mut response = Response::new(tokio_stream::empty());
            let (key, value) =
                if n > 1 && matches!(self.mode, SessionMode::CookieSessionAfterFirstLogin) {
                    ("set-cookie", format!("sid={token}; Path=/"))
                } else {
                    ("authorization", format!("Bearer {token}"))
                };
            response
                .metadata_mut()
                .insert(key, value.parse().expect("header should parse"));
            Ok(response)
        }

        async fn list_flights(
            &self,
            _request: Request<Criteria>,
        ) -> Result<Response<Self::ListFlightsStream>, Status> {
            Err(Status::unimplemented("list_flights"))
        }

        async fn get_flight_info(
            &self,
            request: Request<FlightDescriptor>,
        ) -> Result<Response<FlightInfo>, Status> {
            if !matches!(self.mode, SessionMode::RejectInStream) {
                self.authorize(&request)?;
            }
            let endpoint = |ticket: &'static [u8], location: Vec<Location>| FlightEndpoint {
                ticket: Some(Ticket {
                    ticket: Bytes::from_static(ticket),
                }),
                location,
                expiration_time: None,
                app_metadata: Bytes::new(),
            };
            let endpoint = match self.mode {
                SessionMode::OneEndpoint
                | SessionMode::RejectInStream
                | SessionMode::CookieSessionAfterFirstLogin => vec![endpoint(b"first", vec![])],
                SessionMode::OneEndpointAtOwnLocation => vec![endpoint(
                    b"first",
                    vec![Location {
                        uri: self.location.lock().clone(),
                    }],
                )],
                SessionMode::RestartAfterFirstEndpoint
                | SessionMode::FailFirstEndpointThenRestart => {
                    vec![endpoint(b"first", vec![]), endpoint(b"second", vec![])]
                }
            };
            Ok(Response::new(FlightInfo {
                schema: Bytes::new(),
                flight_descriptor: None,
                endpoint,
                total_records: -1,
                total_bytes: -1,
                ordered: false,
                app_metadata: Bytes::new(),
            }))
        }

        async fn poll_flight_info(
            &self,
            _request: Request<FlightDescriptor>,
        ) -> Result<Response<PollInfo>, Status> {
            Err(Status::unimplemented("poll_flight_info"))
        }

        async fn get_schema(
            &self,
            _request: Request<FlightDescriptor>,
        ) -> Result<Response<SchemaResult>, Status> {
            Err(Status::unimplemented("get_schema"))
        }

        async fn do_get(
            &self,
            request: Request<Ticket>,
        ) -> Result<Response<Self::DoGetStream>, Status> {
            match (self.authorize(&request), self.mode) {
                (Ok(()), _) => {}
                (Err(status), SessionMode::RejectInStream) => {
                    return Ok(Response::new(Box::pin(futures::stream::once(async move {
                        Err(status)
                    }))));
                }
                (Err(status), _) => return Err(status),
            }
            if matches!(self.mode, SessionMode::FailFirstEndpointThenRestart)
                && request.get_ref().ticket.as_ref() == b"first"
            {
                self.restart();
                return Err(Status::unavailable("endpoint unavailable"));
            }
            if matches!(self.mode, SessionMode::RestartAfterFirstEndpoint) {
                self.restart();
            }
            let batch = id_batch();
            let data =
                arrow_flight::utils::batches_to_flight_data(batch.schema().as_ref(), [&batch])
                    .map_err(|e| Status::internal(format!("encoding the batch: {e}")))?;
            Ok(Response::new(Box::pin(futures::stream::iter(
                data.into_iter().map(Ok),
            ))))
        }

        async fn do_put(
            &self,
            _request: Request<tonic::Streaming<FlightData>>,
        ) -> Result<Response<Self::DoPutStream>, Status> {
            Err(Status::unimplemented("do_put"))
        }

        async fn do_exchange(
            &self,
            _request: Request<tonic::Streaming<FlightData>>,
        ) -> Result<Response<Self::DoExchangeStream>, Status> {
            Err(Status::unimplemented("do_exchange"))
        }

        async fn do_action(
            &self,
            _request: Request<Action>,
        ) -> Result<Response<Self::DoActionStream>, Status> {
            Err(Status::unimplemented("do_action"))
        }

        async fn list_actions(
            &self,
            _request: Request<Empty>,
        ) -> Result<Response<Self::ListActionsStream>, Status> {
            Err(Status::unimplemented("list_actions"))
        }
    }

    async fn login(client: &FlightSqlClient) -> Arc<super::FlightSqlAuth> {
        Arc::new(
            super::FlightSqlAuth::login(
                client,
                SESSION_USERNAME,
                secrecy::SecretString::from(SESSION_PASSWORD),
            )
            .await
            .expect("login should succeed"),
        )
    }

    async fn select_ids(ctx: &datafusion::prelude::SessionContext) -> Vec<i64> {
        let batches = ctx
            .sql("SELECT id FROM t")
            .await
            .expect("query should plan")
            .collect()
            .await
            .expect("query should succeed");
        ids(&batches)
    }

    /// A server that restarts forgets the session its token names. The table logs in again
    /// and answers instead of failing until it is recreated.
    #[tokio::test]
    async fn table_logs_in_again_after_the_server_forgets_its_session() {
        let service = SessionFlightSqlService::new(SessionMode::OneEndpoint);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;
        assert_eq!(service.handshakes(), 1);

        #[expect(
            clippy::disallowed_methods,
            reason = "the test server has no function deny-list to install"
        )]
        let factory = super::FlightSQLFactory::new(
            client.clone(),
            format!("http://{}", server.addr),
            cookie_store,
        )
        .with_auth(Arc::clone(&auth));
        let ctx = datafusion::prelude::SessionContext::new();
        let table = crate::Read::table_provider(&factory, TableReference::bare("t"))
            .await
            .expect("table should be created");
        ctx.register_table("t", table)
            .expect("table should register");
        assert_eq!(select_ids(&ctx).await, vec![1, 2, 3]);
        assert_eq!(
            service.handshakes(),
            1,
            "a valid token must not log in again"
        );

        service.restart();
        // The server rejects the token the table holds ...
        let mut stale = client.clone();
        auth.apply(&mut stale);
        let rejected = stale
            .execute("SELECT id FROM t".to_string(), None)
            .await
            .expect_err("the server should reject the forgotten session");
        assert!(super::is_unauthenticated(&rejected), "{rejected}");

        // ... and the table logs in again and answers with the same rows.
        assert_eq!(select_ids(&ctx).await, vec![1, 2, 3]);
        assert_eq!(service.handshakes(), 2);

        // A schema lookup on the same credentials logs in again too.
        service.restart();
        let schema =
            super::FlightSQLTable::get_schema_with_auth(client, TableReference::bare("t"), &auth)
                .await
                .expect("schema lookup should succeed");
        assert_eq!(schema, id_batch().schema());
        assert_eq!(service.handshakes(), 3);

        server.shutdown().await;
    }

    /// Queries rejected at the same time log in once between them.
    #[tokio::test]
    async fn concurrent_rejected_queries_log_in_once() {
        let service = SessionFlightSqlService::new(SessionMode::OneEndpoint);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;
        service.restart();

        let queries = (0..8).map(|_| {
            query_to_stream(
                client.clone(),
                "SELECT id FROM t".to_string(),
                Arc::clone(&cookie_store),
                "\"t\"".to_string(),
                EndpointLocationGuard::default(),
                Arc::clone(&auth),
            )
            .try_collect::<Vec<_>>()
        });
        for batches in futures::future::join_all(queries).await {
            assert_eq!(ids(&batches.expect("query should succeed")), vec![1, 2, 3]);
        }
        assert_eq!(service.handshakes(), 2);

        server.shutdown().await;
    }

    /// A query that reads an endpoint at the location the server names sends the token it
    /// logged in again for over the client built for that location.
    #[tokio::test]
    async fn an_endpoint_location_is_read_with_the_renewed_token() {
        let service = SessionFlightSqlService::new(SessionMode::OneEndpointAtOwnLocation);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;
        service.restart();
        let connections_before = service.connections();

        let batches = query_to_stream(
            client,
            "SELECT id FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            EndpointLocationGuard::for_endpoint(&format!("http://{}", server.addr)),
            auth,
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("query should succeed");
        assert_eq!(ids(&batches), vec![1, 2, 3]);
        assert_eq!(service.handshakes(), 2);
        assert!(
            service.connections() > connections_before,
            "the endpoint should be read over a new connection to its location"
        );

        server.shutdown().await;
    }

    /// Running the query again after rows were returned would return them twice, so a
    /// rejection at that point is an error.
    #[tokio::test]
    async fn rejection_after_rows_were_returned_is_an_error() {
        let service = SessionFlightSqlService::new(SessionMode::RestartAfterFirstEndpoint);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;

        let items: Vec<_> = query_to_stream(
            client,
            "SELECT id FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            EndpointLocationGuard::default(),
            auth,
        )
        .collect()
        .await;
        assert_eq!(items.len(), 2, "one batch, then the rejection");
        let batch = items[0].as_ref().expect("the first endpoint should answer");
        assert_eq!(ids(std::slice::from_ref(batch)), vec![1, 2, 3]);
        let error = items[1]
            .as_ref()
            .expect_err("the second endpoint should be rejected");
        assert!(error.to_string().contains("Invalid credentials"), "{error}");
        assert_eq!(service.handshakes(), 1);

        server.shutdown().await;
    }

    /// Without credentials there is nothing to log in with, so the rejection is returned.
    #[tokio::test]
    async fn rejection_without_credentials_is_an_error() {
        let service = SessionFlightSqlService::new(SessionMode::OneEndpoint);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;
        let mut client = client;
        auth.apply(&mut client);
        service.restart();

        let error = query_to_stream(
            client,
            "SELECT id FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            EndpointLocationGuard::default(),
            Arc::new(super::FlightSqlAuth::none()),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect_err("the forgotten session should be rejected");
        assert!(error.to_string().contains("Invalid credentials"), "{error}");
        assert_eq!(service.handshakes(), 1);

        server.shutdown().await;
    }

    /// A server can accept a `DoGet` and reject its token as the first message of the
    /// data stream. No row has been returned at that point, so the query logs in again.
    #[tokio::test]
    async fn a_rejection_at_the_start_of_the_data_stream_logs_in_again() {
        let service = SessionFlightSqlService::new(SessionMode::RejectInStream);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;
        service.restart();

        let batches = query_to_stream(
            client,
            "SELECT id FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            EndpointLocationGuard::default(),
            auth,
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("query should succeed");
        assert_eq!(ids(&batches), vec![1, 2, 3]);
        assert_eq!(service.handshakes(), 2);

        server.shutdown().await;
    }

    /// A login can issue the session as a cookie and no bearer token. The retry must not
    /// send the bearer token the server rejected, which would override the new session.
    #[tokio::test]
    async fn a_login_without_a_token_drops_the_rejected_token() {
        let service = SessionFlightSqlService::new(SessionMode::CookieSessionAfterFirstLogin);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;
        assert_eq!(auth.token().as_deref(), Some("session-1"));
        service.restart();

        let batches = query_to_stream(
            client,
            "SELECT id FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            EndpointLocationGuard::default(),
            Arc::clone(&auth),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("query should succeed");
        assert_eq!(ids(&batches), vec![1, 2, 3]);
        assert_eq!(service.handshakes(), 2);
        assert_eq!(auth.token(), None);

        server.shutdown().await;
    }

    /// `Debug` output names neither the username, the password, nor the token, since the
    /// connector declares the username and password secret.
    #[tokio::test]
    async fn debug_output_redacts_the_credentials_and_the_token() {
        let service = SessionFlightSqlService::new(SessionMode::OneEndpoint);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;
        assert_eq!(auth.token().as_deref(), Some("session-1"));

        #[expect(
            clippy::disallowed_methods,
            reason = "the test server has no function deny-list to install"
        )]
        let factory =
            super::FlightSQLFactory::new(client, format!("http://{}", server.addr), cookie_store)
                .with_auth(Arc::clone(&auth));
        for debug in [format!("{auth:?}"), format!("{factory:?}")] {
            for secret in [SESSION_USERNAME, SESSION_PASSWORD, "session-1"] {
                assert!(!debug.contains(secret), "{secret:?} in {debug}");
            }
            assert!(debug.contains("<redacted>"), "{debug}");
        }

        server.shutdown().await;
    }

    /// Once an endpoint's error has been returned, a later rejection is returned too rather
    /// than running the query again.
    #[tokio::test]
    async fn rejection_after_an_error_was_returned_is_an_error() {
        let service = SessionFlightSqlService::new(SessionMode::FailFirstEndpointThenRestart);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;

        let items: Vec<_> = query_to_stream(
            client,
            "SELECT id FROM t".to_string(),
            cookie_store,
            "\"t\"".to_string(),
            EndpointLocationGuard::default(),
            auth,
        )
        .collect()
        .await;
        let errors: Vec<String> = items
            .iter()
            .map(|item| {
                item.as_ref()
                    .expect_err("every endpoint should fail")
                    .to_string()
            })
            .collect();
        assert_eq!(errors.len(), 2, "{errors:?}");
        assert!(errors[0].contains("endpoint unavailable"), "{errors:?}");
        assert!(errors[1].contains("Invalid credentials"), "{errors:?}");
        assert_eq!(service.handshakes(), 1);

        server.shutdown().await;
    }

    /// Queries rejected at the same time log in once between them, also when the last login
    /// issued no token, so the rejected calls carried none.
    #[tokio::test]
    async fn concurrent_rejections_after_a_login_without_a_token_log_in_once() {
        let service = SessionFlightSqlService::new(SessionMode::CookieSessionAfterFirstLogin);
        let (server, client, cookie_store) = service.start().await;
        let auth = login(&client).await;
        let query = || {
            query_to_stream(
                client.clone(),
                "SELECT id FROM t".to_string(),
                Arc::clone(&cookie_store),
                "\"t\"".to_string(),
                EndpointLocationGuard::default(),
                Arc::clone(&auth),
            )
            .try_collect::<Vec<_>>()
        };

        service.restart();
        assert_eq!(
            ids(&query().await.expect("query should succeed")),
            vec![1, 2, 3]
        );
        assert_eq!(auth.token(), None);
        assert_eq!(service.handshakes(), 2);

        service.restart();
        for batches in futures::future::join_all((0..8).map(|_| query())).await {
            assert_eq!(ids(&batches.expect("query should succeed")), vec![1, 2, 3]);
        }
        assert_eq!(service.handshakes(), 3);

        server.shutdown().await;
    }
}
