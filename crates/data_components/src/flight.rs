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
use crate::{Read, ReadWrite, sql_expr::to_sql_preserving_precedence};
use arrow::{
    array::RecordBatch,
    datatypes::{Schema, SchemaRef},
};
use arrow_flight::{decode::FlightRecordBatchStream, error::FlightError};
use arrow_tools::map_entries::{self, StreamNormalizer};
use async_stream::stream;
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::{TableReference, project_schema, utils::quote_identifier},
    datasource::{TableProvider, TableType},
    error::{DataFusionError, Result as DataFusionResult},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableProviderFilterPushDown},
    optimizer::AnalyzerRule,
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
    sql::unparser::dialect::Dialect,
};
use datafusion_federation::sql::{MultiPartTableReference, RemoteTableRef};
use flight_client::{
    Error as FlightClientError, FlightClient, TonicStatusError, is_connection_reset_error,
};
use futures::{Stream, StreamExt};
use snafu::prelude::*;
use std::{fmt, sync::Arc};
use tonic::metadata::MetadataMap;

use self::write::FlightTableWriter;

mod delegated_search;
#[cfg(test)]
pub(crate) mod dictionary_id_fixture;
pub mod federation;
pub mod stream;
mod substrait;
pub mod substrait_parameters;

pub use substrait::{
    ParameterizedProbeIntervals, SpiceSubstraitRead, SubstraitTemplate,
    parameterized_plans_refused, probe_takes_parameterized_plans_for_tests,
    set_parameterized_probe_intervals_for_tests, spice_substrait_read,
};

pub use delegated_search::{
    SEARCH_CALL_TYPE_URL, SEARCH_SCORE_COLUMN, delegated_search, delegated_search_schema,
};
pub mod write;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Query execution failed. {source} Report a bug to request support: https://github.com/spiceai/spiceai/issues"
    ))]
    UnableToGenerateSQL { source: DataFusionError },

    #[snafu(display("Failed to query Arrow Flight. {source}"))]
    Flight { source: flight_client::Error },

    #[snafu(display("Failed to get schema from Arrow Flight for table {table}. {source}"))]
    UnableToGetSchema {
        source: flight_client::Error,
        table: String,
    },

    #[snafu(display("Query execution failed. {source} Verify the configuration and try again."))]
    ArrowFlight {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to read query results from Arrow Flight for table {table} ({source}), so the query cannot return rows. \
        Cast the MAP column to a supported type in the query, or select it as a string with `to_json(<column>)`. \
        See: https://spiceai.org/docs/components/data-connectors"
    ))]
    MapEntriesNotNormalizable {
        table: String,
        source: map_entries::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// The analyzer rules a sidecar runs on a plan it federates to another Spice
/// runtime as Substrait, before checking and encoding it: the rules that settle
/// the plan's types, which the runtime runs only after federation.
pub type SubstraitCoercion = Arc<[Arc<dyn AnalyzerRule + Send + Sync>]>;

#[derive(Clone)]
pub struct FlightFactory {
    name: &'static str,
    client: FlightClient,
    dialect: Arc<dyn Dialect>,
    extra_compute_context: Option<Arc<str>>,
    function_support: Option<FunctionSupport>,
    substrait: Option<SubstraitCoercion>,
}

impl std::fmt::Debug for FlightFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlightFactory")
            .field("name", &self.name)
            .field("client", &self.client)
            .field("extra_compute_context", &self.extra_compute_context)
            .finish_non_exhaustive()
    }
}

impl FlightFactory {
    #[must_use]
    pub fn new(name: &'static str, client: FlightClient, dialect: Arc<dyn Dialect>) -> Self {
        Self {
            name,
            client,
            dialect,
            extra_compute_context: None,
            function_support: None,
            substrait: None,
        }
    }

    #[must_use]
    pub fn client(&self) -> FlightClient {
        self.client.clone()
    }

    /// Use plan federation for reads from another Spice runtime, settling each
    /// federated plan's types with `coercion` before it is checked and encoded.
    #[must_use]
    pub fn with_substrait(mut self, coercion: SubstraitCoercion) -> Self {
        self.substrait = Some(coercion);
        self
    }

    /// Install the federation function deny-list so Spice-only UDFs are evaluated
    /// locally instead of pushed into the Flight server (#10703).
    #[must_use]
    pub fn with_function_support(mut self, function_support: FunctionSupport) -> Self {
        self.function_support = Some(function_support);
        self
    }

    #[must_use]
    pub fn with_metadata(mut self, metadata: MetadataMap) -> Self {
        self.client = self.client.with_metadata(metadata);
        self
    }

    #[must_use]
    pub fn with_extra_compute_context(mut self, compute_context: &str) -> Self {
        self.extra_compute_context = Some(Arc::from(compute_context));
        self
    }

    pub async fn table_provider(
        &self,
        table_reference: impl Into<RemoteTableRef>,
    ) -> Result<Arc<dyn TableProvider + 'static>, Box<dyn std::error::Error + Send + Sync>> {
        let table_provider = Arc::new(
            FlightTable::create(
                self.name,
                self.client.clone(),
                table_reference,
                Arc::clone(&self.dialect),
                self.extra_compute_context.as_ref().map(Arc::clone),
            )
            .await?
            .with_function_support(self.function_support.clone())
            .with_substrait(self.substrait.clone()),
        );

        let table_provider = if let Some(coercion) = self.substrait.clone() {
            Arc::new(substrait::federated_provider(table_provider, coercion))
        } else {
            Arc::new(table_provider.create_federated_table_provider())
        };

        Ok(table_provider)
    }
}

#[async_trait]
impl Read for FlightFactory {
    async fn table_provider(
        &self,
        table_reference: TableReference,
    ) -> Result<Arc<dyn TableProvider + 'static>, Box<dyn std::error::Error + Send + Sync>> {
        FlightFactory::table_provider(self, table_reference).await
    }
}

#[async_trait]
impl ReadWrite for FlightFactory {
    async fn table_provider(
        &self,
        table_reference: TableReference,
    ) -> Result<Arc<dyn TableProvider + 'static>, Box<dyn std::error::Error + Send + Sync>> {
        let read_provider = Read::table_provider(self, table_reference.clone()).await?;

        Ok(FlightTableWriter::create(
            read_provider,
            table_reference,
            self.client.clone(),
        ))
    }
}

pub struct FlightTable {
    name: &'static str,
    join_push_down_context: String,
    client: FlightClient,
    schema: SchemaRef,
    dialect: Arc<dyn Dialect>,
    table_reference: RemoteTableRef,
    /// Federation function deny-list. Functions on the list (Spice-only UDFs such
    /// as `json_get_str`) are evaluated locally instead of pushed into the SQL
    /// sent to the Flight server. See issue #10703.
    function_support: Option<FunctionSupport>,
    /// Set when reads go to another Spice runtime as Substrait plans.
    substrait: Option<SubstraitCoercion>,
}

impl std::fmt::Debug for FlightTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlightTable")
            .field("name", &self.name)
            .field("join_push_down_context", &self.join_push_down_context)
            .field("client", &self.client)
            .field("schema", &self.schema)
            .field("table_reference", &self.table_reference)
            .finish_non_exhaustive()
    }
}

impl FlightTable {
    pub async fn create(
        name: &'static str,
        client: FlightClient,
        table_reference: impl Into<RemoteTableRef>,
        dialect: Arc<dyn Dialect>,
        extra_compute_context: Option<Arc<str>>,
    ) -> Result<Self> {
        let table_reference = table_reference.into();
        let schema = Self::get_schema(client.clone(), table_reference.clone()).await?;
        // A server is free to declare a MAP's `entries` field nullable, which the Arrow map
        // layout forbids. Correcting it here keeps the schema this table reports to the planner
        // in step with the batches `execute` hands back, which are normalized to the same shape.
        let schema = map_entries::conforming_schema(schema);

        let base_context = Self::get_base_context(&client);
        let join_push_down_context =
            Self::get_extended_context(&base_context, extra_compute_context);

        Ok(Self {
            name,
            join_push_down_context,
            client: client.clone(),
            schema,
            dialect,
            table_reference,
            function_support: None,
            substrait: None,
        })
    }

    pub fn create_with_schema(
        name: &'static str,
        client: FlightClient,
        table_reference: impl Into<RemoteTableRef>,
        schema: SchemaRef,
        dialect: Arc<dyn Dialect>,
        extra_compute_context: Option<Arc<str>>,
    ) -> Self {
        let table_reference = table_reference.into();
        tracing::debug!("table_reference={:?}", table_reference);
        let schema = map_entries::conforming_schema(schema);

        let base_context = Self::get_base_context(&client);
        let join_push_down_context =
            Self::get_extended_context(&base_context, extra_compute_context);

        Self {
            name,
            join_push_down_context,
            client,
            schema,
            dialect,
            table_reference,
            function_support: None,
            substrait: None,
        }
    }

    /// Install the federation function deny-list (see [`FunctionSupport`]).
    #[must_use]
    pub fn with_function_support(mut self, function_support: Option<FunctionSupport>) -> Self {
        self.function_support = function_support;
        self
    }

    fn with_substrait(mut self, substrait: Option<SubstraitCoercion>) -> Self {
        self.substrait = substrait;
        self
    }

    async fn get_schema(
        client: FlightClient,
        table_reference: impl Into<RemoteTableRef>,
    ) -> Result<SchemaRef> {
        let table_reference = table_reference.into();
        let table_paths = match table_reference.table_ref() {
            MultiPartTableReference::TableReference(table_reference) => match table_reference {
                TableReference::Bare { table } => vec![table.to_string()],
                TableReference::Partial { schema, table } => {
                    vec![schema.to_string(), table.to_string()]
                }
                TableReference::Full {
                    catalog,
                    schema,
                    table,
                } => {
                    vec![catalog.to_string(), schema.to_string(), table.to_string()]
                }
            },
            MultiPartTableReference::Multi(parts) => {
                parts.iter().map(ToString::to_string).collect::<Vec<_>>()
            }
        };

        let schema = if let Ok(schema) = client.get_schema(table_paths).await {
            schema
        } else {
            tracing::debug!(
                "Failed to get schema from Arrow Flight for table {} via the native GetSchema call. Falling back to query schema.",
                table_reference.to_quoted_string()
            );
            Self::get_query_schema(
                client.clone(),
                &format!(
                    "SELECT * FROM {} LIMIT 0",
                    table_reference.to_quoted_string()
                ),
            )
            .await?
        };
        Ok(Arc::new(schema))
    }

    async fn get_query_schema(client: FlightClient, sql: &str) -> Result<Schema> {
        let schema = client
            .get_query_schema(sql.into())
            .await
            .context(FlightSnafu)?;

        Ok(schema)
    }

    fn create_physical_plan(
        &self,
        projections: Option<&[usize]>,
        schema: &SchemaRef,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(FlightExec::new(
            projections,
            schema,
            &self.table_reference,
            self.client.clone(),
            filters,
            limit,
        )?))
    }

    pub fn get_flight_client(&self) -> FlightClient {
        self.client.clone()
    }

    pub fn get_table_reference(&self) -> String {
        self.table_reference.to_quoted_string()
    }

    fn get_base_context(client: &FlightClient) -> String {
        format!(
            "url={},username={}",
            client.url(),
            client.username().unwrap_or_default()
        )
    }

    fn get_extended_context(base_context: &str, compute_context: Option<Arc<str>>) -> String {
        if let Some(compute_context) = compute_context {
            format!("{base_context},{compute_context}")
        } else {
            base_context.to_string()
        }
    }
}

#[async_trait]
impl TableProvider for FlightTable {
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
        if self.substrait.is_some() {
            // Unsupported expressions remain local. Federation handles supported
            // filters as part of a typed logical plan, including fallback scans.
            return Ok(vec![
                TableProviderFilterPushDown::Unsupported;
                filters.len()
            ]);
        }
        // A filter is written into the remote query only when the remote can
        // evaluate every function in it, as the federated plan check requires.
        // No scope is given: a check that needs an operand's type then refuses
        // the call, which keeps the filter local.
        let mut filter_push_down = vec![];
        for filter in filters {
            if let Some(function_support) = &self.function_support
                && !function_support.supports(filter, None)
            {
                filter_push_down.push(TableProviderFilterPushDown::Unsupported);
                continue;
            }
            match to_sql_preserving_precedence(filter) {
                Ok(_) => {
                    // Keep remote filtering for performance, but mark it inexact so
                    // DataFusion re-applies the predicate locally for correctness.
                    filter_push_down.push(TableProviderFilterPushDown::Inexact);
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
        if self.substrait.is_some() {
            return substrait::scan(self, projection, filters, limit);
        }
        return self.create_physical_plan(projection, &self.schema(), filters, limit);
    }
}

#[derive(Clone)]
struct FlightExec {
    projected_schema: SchemaRef,
    table_reference: RemoteTableRef,
    client: FlightClient,
    filters: Vec<Expr>,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl FlightExec {
    fn new(
        projections: Option<&[usize]>,
        schema: &SchemaRef,
        table_reference: &RemoteTableRef,
        client: FlightClient,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Self> {
        let projected_schema = project_schema(schema, projections)?;
        Ok(Self {
            projected_schema: Arc::clone(&projected_schema),
            table_reference: table_reference.clone(),
            client,
            filters: filters.to_vec(),
            limit,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }

    fn sql(&self) -> Result<String> {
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
                .map(|f| to_sql_preserving_precedence(f).map(|sql| format!("({sql})")))
                .collect::<DataFusionResult<Vec<_>>>()
                .context(UnableToGenerateSQLSnafu)?;
            format!("WHERE {}", filter_expr.join(" AND "))
        };

        Ok(format!(
            "SELECT {columns} FROM {table_reference} {where_expr} {limit_expr}",
            table_reference = self.table_reference.to_quoted_string(),
        ))
    }
}

impl std::fmt::Debug for FlightExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "FlightExec sql={sql}")
    }
}

impl DisplayAs for FlightExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "FlightExec sql={sql}")
    }
}

impl ExecutionPlan for FlightExec {
    fn name(&self) -> &'static str {
        "FlightExec"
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
        let sql = self.sql().map_err(to_execution_error)?;

        let stream_adapter = RecordBatchStreamAdapter::new(
            self.schema(),
            query_to_stream(
                self.client.clone(),
                sql,
                self.table_reference.to_quoted_string(),
            ),
        );

        Ok(Box::pin(stream_adapter))
    }
}

fn query_to_stream(
    client: FlightClient,
    sql: String,
    table: String,
) -> impl Stream<Item = DataFusionResult<RecordBatch>> {
    normalized_batches(
        async move {
            client
                .query(sql.as_str())
                .await
                .map_err(|source| to_execution_error(Error::Flight { source }))
        },
        table,
    )
}

/// The batches of the Flight stream that `query` opens, with their map entries normalized.
fn normalized_batches(
    query: impl Future<Output = DataFusionResult<FlightRecordBatchStream>> + Send,
    table: String,
) -> impl Stream<Item = DataFusionResult<RecordBatch>> {
    stream! {
        // The stream's schema is whatever its batches carry, so the normalizer is resolved from
        // the first one and reused for the rest.
        let mut normalizer = StreamNormalizer::new();
        match query.await {
            Ok(mut stream) => {
                while let Some(batch) = stream.next().await {
                    match batch {
                        Ok(batch) => yield normalizer
                            .normalize(batch)
                            .map_err(|source| to_execution_error(Error::MapEntriesNotNormalizable { table: table.clone(), source })),
                        Err(error) => {
                            yield Err(map_query_stream_error(error));
                        }
                    }
                }
            }
            Err(error) => yield Err(error),
        }
    }
}

fn to_execution_error(e: Error) -> DataFusionError {
    match e {
        Error::Flight { source } => match source {
            flight_client::Error::UnableToQuery { source } => {
                DataFusionError::Execution(format!("{source}"))
            }
            flight_client::Error::ConnectionReset { .. } => {
                DataFusionError::External(Box::new(source))
            }
            _ => DataFusionError::Execution(format!("{source}")),
        },
        _ => DataFusionError::Execution(format!("{e}")),
    }
}

fn map_query_stream_error(error: FlightError) -> DataFusionError {
    match error {
        FlightError::Tonic(ref source) => {
            let source_owned = *source.clone();
            if is_connection_reset_error(&source_owned) {
                return DataFusionError::External(Box::new(FlightClientError::ConnectionReset {
                    source: TonicStatusError::from(source_owned),
                }));
            }
            DataFusionError::Execution(
                Error::ArrowFlight {
                    source: Box::new(error),
                }
                .to_string(),
            )
        }
        _ => DataFusionError::Execution(
            Error::ArrowFlight {
                source: Box::new(error),
            }
            .to_string(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::FlightTable;
    use arrow::array::{
        Array, ArrayData, ArrayRef, Int64Array, MapArray, RecordBatch, StringArray, StructArray,
    };
    use arrow::buffer::Buffer;
    use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
    use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
    use arrow_flight::{
        Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint,
        FlightInfo, PollInfo, PutResult, SchemaAsIpc, SchemaResult, Ticket,
    };
    use bytes::Bytes;
    use datafusion::catalog::TableProvider;
    use datafusion::common::TableReference;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion::sql::unparser::dialect::DefaultDialect;
    use flight_client::{Credentials, FlightClient};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;
    use tokio_stream::Empty as EmptyStream;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status, async_trait};

    /// Builds a `MapArray` the way the Flight IPC reader does — straight from `ArrayData`, so
    /// neither of `MapArray::try_new`'s `entries` checks runs and a server's non-conforming
    /// declaration survives the decode.
    fn nullable_entries_map_batch() -> RecordBatch {
        let entry_fields: Fields = vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ]
        .into();
        let data_type = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(entry_fields.clone()),
                true,
            )),
            false,
        );

        let entries = StructArray::try_new(
            entry_fields,
            vec![
                Arc::new(StringArray::from(vec!["k0"])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("v0")])) as ArrayRef,
            ],
            None,
        )
        .expect("entries struct");

        let builder = ArrayData::builder(data_type.clone())
            .len(1)
            .add_buffer(Buffer::from_slice_ref([0_i32, 1]))
            .add_child_data(entries.to_data());
        // SAFETY: the offsets and child data are well formed. The `entries` nullability
        // declaration is the one thing `ArrayData::validate` rejects, and reproducing it
        // is the point of the fixture: it is what a non-conforming server sends.
        let data = unsafe { builder.build_unchecked() };

        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("m", data_type, true)])),
            vec![Arc::new(MapArray::from(data)) as ArrayRef],
        )
        .expect("map batch")
    }

    /// What a [`NullableMapEntriesService`] serves.
    #[derive(Clone, Copy)]
    pub(crate) enum Payload {
        /// One `MAP` column.
        Map,
        /// A `MAP` column between two dictionary columns, with a dictionary nested in the map,
        /// numbered the way a producer other than `arrow-rs` may number them (see
        /// [`crate::flight::dictionary_id_fixture`]).
        MapWithReorderedDictionaryIds,
        /// The orders of the customer a request names, out of order. A request that names none,
        /// such as one asking what the server supports, is refused.
        OrdersOfCustomer,
    }

    pub(crate) fn orders_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("customer", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, true),
        ]))
    }

    /// The orders of the customer whose name `request` holds. Protobuf carries a string as its
    /// own bytes, so the name is found without decoding the plan.
    fn orders_of_customer(request: &[u8]) -> Result<RecordBatch, Status> {
        let names = |customer: &str| {
            request
                .windows(customer.len())
                .any(|bytes| bytes == customer.as_bytes())
        };
        let (customer, amounts) = match (names("customer-high"), names("customer-low")) {
            (true, false) => ("customer-high", vec![70, 100, 80, 90]),
            (false, true) => ("customer-low", vec![3, 5, 1, 4]),
            _ => return Err(Status::invalid_argument("the request names no customer")),
        };
        RecordBatch::try_new(
            orders_schema(),
            vec![
                Arc::new(StringArray::from(vec![customer; amounts.len()])) as ArrayRef,
                Arc::new(Int64Array::from(amounts)) as ArrayRef,
            ],
        )
        .map_err(|e| Status::internal(format!("building the orders: {e}")))
    }

    impl Payload {
        fn schema(self) -> SchemaRef {
            match self {
                Payload::Map => nullable_entries_map_batch().schema(),
                Payload::MapWithReorderedDictionaryIds => {
                    crate::flight::dictionary_id_fixture::schema()
                }
                Payload::OrdersOfCustomer => orders_schema(),
            }
        }

        fn flight_data(self, request: &[u8]) -> Result<Vec<FlightData>, Status> {
            match self {
                Payload::Map => {
                    let batch = nullable_entries_map_batch();
                    arrow_flight::utils::batches_to_flight_data(batch.schema().as_ref(), [&batch])
                        .map_err(|e| Status::internal(format!("encoding the map batch: {e}")))
                }
                Payload::MapWithReorderedDictionaryIds => {
                    Ok(crate::flight::dictionary_id_fixture::reordered_ids_flight_data())
                }
                Payload::OrdersOfCustomer => {
                    let batch = orders_of_customer(request)?;
                    arrow_flight::utils::batches_to_flight_data(batch.schema().as_ref(), [&batch])
                        .map_err(|e| Status::internal(format!("encoding the orders: {e}")))
                }
            }
        }
    }

    /// A Flight server that declares — and serves — a `MAP` whose `entries` field is nullable.
    #[derive(Clone)]
    struct NullableMapEntriesService(Payload);

    type EmptyResponseStream<T> = EmptyStream<Result<T, Status>>;

    #[async_trait]
    impl FlightService for NullableMapEntriesService {
        type HandshakeStream = EmptyResponseStream<arrow_flight::HandshakeResponse>;
        type ListFlightsStream = EmptyResponseStream<FlightInfo>;
        type DoGetStream =
            std::pin::Pin<Box<dyn futures::Stream<Item = Result<FlightData, Status>> + Send>>;
        type DoPutStream = EmptyResponseStream<PutResult>;
        type DoExchangeStream =
            std::pin::Pin<Box<dyn futures::Stream<Item = Result<FlightData, Status>> + Send>>;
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
            Ok(Response::new(FlightInfo {
                schema: Bytes::new(),
                flight_descriptor: None,
                endpoint: vec![FlightEndpoint {
                    ticket: Some(Ticket {
                        ticket: Bytes::from_static(b"ticket"),
                    }),
                    location: vec![],
                    expiration_time: None,
                    app_metadata: Bytes::new(),
                }],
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
            let schema = self.0.schema();
            let options = arrow::ipc::writer::IpcWriteOptions::default();
            let result = SchemaResult::try_from(SchemaAsIpc::new(schema.as_ref(), &options))
                .map_err(|e| Status::internal(format!("encoding the schema: {e}")))?;
            Ok(Response::new(result))
        }

        async fn do_get(
            &self,
            request: Request<Ticket>,
        ) -> Result<Response<Self::DoGetStream>, Status> {
            let data = self.0.flight_data(&request.into_inner().ticket)?;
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
            let data = self.0.flight_data(&[])?;
            Ok(Response::new(Box::pin(futures::stream::iter(
                data.into_iter().map(Ok),
            ))))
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

    pub(crate) struct TestServer {
        pub(crate) addr: SocketAddr,
        shutdown: Option<oneshot::Sender<()>>,
        handle: JoinHandle<Result<(), tonic::transport::Error>>,
    }

    impl TestServer {
        pub(crate) async fn start() -> Self {
            Self::serving(Payload::Map).await
        }

        pub(crate) async fn serving(payload: Payload) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("listener should bind");
            let addr = listener.local_addr().expect("listener should have addr");
            let (shutdown_tx, shutdown_rx) = oneshot::channel();
            let handle = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(FlightServiceServer::new(NullableMapEntriesService(payload)))
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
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

        pub(crate) async fn shutdown(mut self) {
            if let Some(shutdown) = self.shutdown.take() {
                let _ = shutdown.send(());
            }
            self.handle
                .await
                .expect("server task should finish")
                .expect("server should exit cleanly");
        }
    }

    /// Regression test for #13495 over the whole connector read path: a Flight server declaring a
    /// `MAP`'s `entries` field nullable — which the Arrow map layout forbids and the IPC reader
    /// lets through — hands us a column no kernel can rebuild. Both halves are brought into line:
    /// the schema this table reports to the planner, and the batches its scan yields.
    #[tokio::test]
    async fn a_servers_nullable_map_entries_declaration_is_corrected_on_read() {
        let server = TestServer::start().await;
        let client = FlightClient::try_new(
            Arc::from(format!("http://{}", server.addr)),
            Credentials::anonymous(),
            None,
            None,
        )
        .await
        .expect("client should connect");

        let table = FlightTable::create(
            "flight",
            client,
            TableReference::bare("t"),
            Arc::new(DefaultDialect {}),
            None,
        )
        .await
        .expect("table should be created");

        let conforming = |schema: &SchemaRef| match schema.field(0).data_type() {
            DataType::Map(entries, _) => !entries.is_nullable(),
            other => panic!("expected a Map column, got {other:?}"),
        };
        assert!(
            conforming(&TableProvider::schema(&table)),
            "the schema reported to the planner still declares nullable entries"
        );

        let ctx = SessionContext::new();
        let plan = table
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan should plan");
        let batches = collect(plan, ctx.task_ctx())
            .await
            .expect("a nullable entries declaration is relabelled, not refused");

        let [batch] = batches.as_slice() else {
            panic!("the server serves exactly one batch, got {}", batches.len());
        };
        assert!(
            conforming(&batch.schema()),
            "the decoded batch still carries the server's non-conforming declaration"
        );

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

    /// Regression test: correcting the map declaration must keep the producer's dictionary ids.
    /// The correction re-encoded the schema message, which numbered the dictionaries afresh, so a
    /// server numbering its dictionaries in another order had each dictionary column decoded
    /// against another column's dictionary — wrong values, and no error.
    #[tokio::test]
    async fn correcting_the_map_declaration_keeps_the_servers_dictionary_ids_on_read() {
        use crate::flight::dictionary_id_fixture::{expected_values, values};

        let server = TestServer::serving(Payload::MapWithReorderedDictionaryIds).await;
        let client = FlightClient::try_new(
            Arc::from(format!("http://{}", server.addr)),
            Credentials::anonymous(),
            None,
            None,
        )
        .await
        .expect("client should connect");

        let table = FlightTable::create(
            "flight",
            client,
            TableReference::bare("t"),
            Arc::new(DefaultDialect {}),
            None,
        )
        .await
        .expect("table should be created");

        let ctx = SessionContext::new();
        let plan = table
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan should plan");
        let batches = collect(plan, ctx.task_ctx())
            .await
            .expect("a nullable entries declaration is relabelled, not refused");

        let [batch] = batches.as_slice() else {
            panic!("the server serves exactly one batch, got {}", batches.len());
        };
        assert_eq!(values(batch), expected_values());

        server.shutdown().await;
    }

    /// A Flight server that is not Spice need not have `x = ANY (a)`, so Spice evaluates it.
    #[tokio::test]
    async fn array_comparison_is_sent_only_to_datafusion() {
        use crate::sql_expr::test_plans;
        use datafusion::logical_expr::TableProviderFilterPushDown::{Inexact, Unsupported};
        use datafusion::sql::unparser::dialect::{CustomDialectBuilder, Dialect};
        use datafusion_federation::sql::SQLExecutor;

        let server = TestServer::start().await;
        let dialects: [(Arc<dyn Dialect>, bool); 2] = [
            (Arc::new(CustomDialectBuilder::new().build()), false),
            (Arc::new(DefaultDialect {}), true),
        ];
        for (dialect, is_datafusion) in dialects {
            let client = FlightClient::try_new(
                Arc::from(format!("http://{}", server.addr)),
                Credentials::anonymous(),
                None,
                None,
            )
            .await
            .expect("client should connect");
            let table = FlightTable::create_with_schema(
                "flight",
                client,
                TableReference::bare("t"),
                test_plans::schema(),
                dialect,
                None,
            );

            assert_eq!(
                table.can_execute_plan(&test_plans::filtered(test_plans::eq_any())),
                is_datafusion
            );
            assert!(table.can_execute_plan(&test_plans::filtered(test_plans::plain())));
            // A scan writes its filters for an unknown engine.
            assert_eq!(
                TableProvider::supports_filters_pushdown(
                    &table,
                    &[&test_plans::eq_any(), &test_plans::plain()]
                )
                .expect("asked"),
                [Unsupported, Inexact]
            );
        }
        server.shutdown().await;
    }
}
