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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock, RwLock, Weak};
use std::time::Duration;

use crate::accelerated::partition_scope::{PartitionScope, scope_changes};
use crate::accelerated::refresh::{self, RefreshOverrides};
use crate::accelerated::refresh_completion::{RefreshCompletionOutcome, RefreshCompletionWaiter};
use crate::accelerated::refresh_task::SourceSchemaEvolution;
use crate::accelerated::refresh_task::changes::{CdcSchemaEvolution, install_cdc_schema_evolution};
use crate::accelerated::refresh_task::probe_acceleration_contents;
use crate::accelerated::snapshots::{SnapshotRefreshState, reload_on_snapshot_notifications};
use crate::accelerated::write::dual_write::{
    cayenne_opened_before_takeover, quiesce_cayenne_maintenance,
};
use crate::accelerated::{
    self, AcceleratedTableBuilderError, SnapshotCreateTrigger, SnapshotCreationConfig,
};
use crate::accelerated::{
    AcceleratedTable, AppendGrouping, Builder as AcceleratedTableBuilder, Retention,
    SharedAcceleration,
    refresh::{Refresh, VersionsByTime},
};
use crate::catalogconnector::deferred::DeferredCatalogProvider;
use crate::component::dataset::acceleration::{
    Acceleration, Engine, Mode, RefreshMode, ZeroResultsAction,
};
use crate::component::dataset::{
    Dataset, DatasetSpec, OnSchemaChange, ReadyState, ResolvedTimeColumns,
};
use crate::component::view::View;
use crate::component::{AcceleratedComponent, access::AccessMode};
use crate::dataaccelerator::ReloadProviderFactory;
use crate::dataaccelerator::spice_sys::dataset_checkpointer;
use crate::dataaccelerator::{self, AccelerationSource, BootstrapStatus};
use crate::dataaccelerator::{AcceleratorEngineRegistry, get_acceleration_layout};
use crate::dataconnector::deferred::DeferredConnector;
use crate::dataconnector::localpod::LOCALPOD_DATACONNECTOR;
use crate::dataconnector::parameters::RuntimeConnectorContext;
use crate::dataconnector::refresh_source::ConnectorRefreshSource;
use crate::dataconnector::sink::SINK_DATACONNECTOR;
use crate::dataconnector::sink::SinkConnector;
use crate::dataconnector::{DataConnector, DataConnectorError};
use crate::datafusion::query::{Query, registry::QueryCancelRegistry};
use crate::dataupdate::{
    DataUpdate, DataUpdateBroadcaster, StreamingDataUpdate, StreamingDataUpdateExecutionPlan,
    UpdateType,
};
use crate::federated::FederatedTable;
use crate::schema_evolution::{
    SCHEMA_EVOLUTION_APPLIED, SCHEMA_EVOLUTION_DETECTED, SCHEMA_EVOLUTION_FAILED,
    dataset_constraint_columns, emit_schema_evolution_event, engine_supports_in_place_evolution,
    evolution_allowed, policy_recreates_on_incompatible, recreates_on_schema_mismatch,
    reorder_to_checkpoint_order, restrict_schema_to, schema_evolution_labels, widening_plan_kind,
};
use crate::secrets::Secrets;
use crate::tracing_util::view_registered_trace;
use crate::view::{ViewStart, prepare_view};
use crate::{status, view};
use data_accelerator_api::swappable::SwappableTableProvider;
use data_connector_api::accelerated::RegisteredAcceleratedTable;
use data_connector_api::federated::FederatedTableProvider;
use runtime_acceleration::acceleration::{
    DEFAULT_SNAPSHOT_REFRESH_CHECK_INTERVAL, SettingsRebuild,
};
use runtime_acceleration::acceleration_source::resolved_refresh_mode;
use runtime_acceleration::dataset_checkpoint::DatasetCheckpointer;
use runtime_acceleration::sidecar::OpenOption;
use runtime_acceleration::snapshot::SnapshotBehavior;
use runtime_acceleration::snapshot::notifications::{SnapshotNotifications, Subscription};
use runtime_search::udtf::TEXT_SEARCH_UDTF_NAME;

use snafu::ResultExt;
use {
    crate::cluster::{ExecutorControlStreamRegistry, ExecutorRegistry, ResolvedClusterConfig},
    ballista_executor::executor::Executor,
    ballista_scheduler::scheduler_server::SchedulerServer,
    datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode},
};

use crate::cluster::partition::service::PartitionService;
use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use arrow_tools::schema::verify_schema;
use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, WideningPlan};
use builder::DataFusionBuilder;
use cache::TabledCacheProvider;
use cache::result::embeddings::CachedEmbeddingResult;
use cache::result::search::CachedSearchResult;
use cache::{CacheProvider, Caching, QueryResultsCacheProvider, key::RawCacheKey};
use data_components::cdc::AccelerationContents;
use data_components::poly::PolyTableProvider;
use datafusion::catalog::CatalogProvider;
use datafusion::catalog::SchemaProvider;
use datafusion::common::{Constraint, Constraints, ParamValues, ToDFSchema};
use datafusion::common::{ResolvedTableReference, TableReference};
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::LogicalPlan;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::collect;
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion_expr::Expr;
use datafusion_federation::FederatedTableProviderAdaptor;
use error::{find_datafusion_root, format_datafusion_error};
use futures::{StreamExt, future::join_all};
use itertools::Itertools;
use parking_lot::Mutex as ParkingMutex;
use query::QueryBuilder;
use runtime_acceleration::snapshot::AccelerationEngine;
use runtime_acceleration::snapshot::AccelerationLayout;
use runtime_acceleration::snapshot::SnapshotManager;
use runtime_async::ManagedTokioRuntime;
use runtime_datafusion::schema_provider::{EnsureSchemaError, ensure_schema_exists};
use runtime_datafusion::table_function_params::{
    TableFunctionPlaceholders, bind_table_function_args,
};
use runtime_query_engine::query_engine::Error as QueryEngineError;
use runtime_table_partition::provider::PartitionTableProvider;
use snafu::prelude::*;
use spicepod::acceleration::SnapshotsTrigger;
use spicepod::component::runtime::QueryErrorLogging;
use spicepod::metric::Metrics;
use tokio::runtime::Handle;
use tokio::spawn;
use tokio::sync::Mutex;
use tokio::sync::{RwLock as TokioRwLock, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use util::fibonacci_backoff::FibonacciBackoffBuilder;
use util::{RetryError, retry};

pub mod query;

pub mod app_context_extension;
pub(crate) mod append_coalescer;
pub mod builder;
pub(crate) mod caching_retention;
mod change_generations;
pub mod federated_template;
use change_generations::{
    ChangeGenerations, GenerationOwner, GenerationPermit, PreparedGeneration,
};
pub mod cayenne_ddl;
pub(crate) mod output_reservation;
pub(crate) mod query_memory_pool;
pub use runtime_datafusion::composed_catalog;
// `error` and `refresh_sql` below are named throughout the runtime through these
// aliases, but they belong to `runtime-datafusion`. Crate-visible so a crate outside
// the runtime has to depend on `runtime-datafusion` directly rather than route
// through here.
pub(crate) use runtime_datafusion::error;
pub use runtime_table::filter_converter;
pub mod flight_session_extension;
pub mod iceberg_ddl;
pub mod job_executor_context_extension;
pub use runtime_datafusion::managed_runtime;
pub use runtime_datafusion::param_utils;
pub use runtime_datafusion::pg_catalog;
pub mod planner;
pub(crate) mod point_lookup;
pub(crate) use runtime_datafusion::refresh_sql;
pub mod request_context_extension;
pub use runtime_datafusion::retention_sql;
pub use runtime_table::table_provider_with_spicepod_metadata;
pub mod secrets_context_extension;
pub mod table;
pub use runtime_datafusion::sort_columns;
pub(crate) use runtime_query_engine::sql_depth_guard;
#[cfg(test)]
mod sql_depth_guard_tests;
pub(crate) mod sql_validator;
pub mod tool_udf;
pub mod udf;
pub mod udtf;
pub(crate) mod url_table_datasets;

pub(crate) use runtime_datafusion::resolve_table_reference;
pub use runtime_datafusion::{
    SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA, SPICE_EVAL_SCHEMA, SPICE_METADATA_SCHEMA,
    SPICE_RUNTIME_SCHEMA, SPICE_SCP_SCHEMA, is_spice_internal_dataset, is_spice_internal_schema,
};

const MAX_STREAMING_BROADCAST_BATCHES: usize = 128;
const MAX_STREAMING_BROADCAST_ROWS: usize = 1_000_000;
const MAX_STREAMING_BROADCAST_BYTES: usize = 128 * 1024 * 1024;

/// Entry count at which `schema_evolve_locks` drops the locks nobody is holding. Well above
/// the number of datasets a runtime serves, so real datasets keep their lock between writes
/// and only a flood of unknown table names triggers a cleanup.
const MAX_SCHEMA_EVOLVE_LOCKS: usize = 1024;

/// Entry count at which `append_queues` drops the queues nobody is using, as
/// `schema_evolve_locks` does at [`MAX_SCHEMA_EVOLVE_LOCKS`].
const MAX_APPEND_QUEUES: usize = 1024;

#[derive(Default)]
struct StreamingBroadcastBuffer {
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    limit_exceeded: bool,
}

impl StreamingBroadcastBuffer {
    fn push(&mut self, batch: &RecordBatch) -> bool {
        if self.limit_exceeded {
            return false;
        }

        let next_batches = self.batches.len().saturating_add(1);
        let next_rows = self.rows.saturating_add(batch.num_rows());
        let next_bytes = self.bytes.saturating_add(batch.get_array_memory_size());
        if next_batches > MAX_STREAMING_BROADCAST_BATCHES
            || next_rows > MAX_STREAMING_BROADCAST_ROWS
            || next_bytes > MAX_STREAMING_BROADCAST_BYTES
        {
            self.batches.clear();
            self.rows = 0;
            self.bytes = 0;
            self.limit_exceeded = true;
            return true;
        }

        self.rows = next_rows;
        self.bytes = next_bytes;
        self.batches.push(batch.clone());
        false
    }

    fn batches(&self) -> Option<Vec<RecordBatch>> {
        (!self.limit_exceeded).then(|| self.batches.clone())
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<EnsureSchemaError> for Error {
    fn from(value: EnsureSchemaError) -> Self {
        let EnsureSchemaError::CatalogMissing { catalog } = value;
        Error::CatalogMissing { catalog }
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Cannot initialize disk spill in '{}'. Check runtime.query.temp_directory and its permissions. Cause: {source}",
        path.display()
    ))]
    SpillDirectory {
        path: std::path::PathBuf,
        source: DataFusionError,
    },

    #[snafu(display("When processing the acceleration registration: {source}"))]
    AccelerationRegistration {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to read the state of {component} '{name}' from the shared state location. Check that `runtime.state.location` is reachable from this instance. Cause: {source}. See https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    SharedInitialLoadRecord {
        component: &'static str,
        name: TableReference,
        source: runtime_checkpoint_api::CheckpointError,
    },

    #[snafu(display("Table already exists"))]
    TableAlreadyExists {},

    #[snafu(display("Unable to create dataset acceleration: {source}"))]
    UnableToCreateDataAccelerator { source: dataaccelerator::Error },

    /// A rebuild for changed settings could not clear the dataset checkpoint, which it
    /// must do before dropping the acceleration: a checkpoint that outlived the dropped
    /// table would mark its empty replacement loaded. Nothing is dropped. Retriable.
    #[snafu(display(
        "Failed to rebuild the acceleration of dataset '{dataset_name}' for its changed settings, so the dataset does not load until a retry succeeds: its load checkpoint could not be cleared. Cause: {source}"
    ))]
    AccelerationRebuildCheckpoint {
        dataset_name: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Unable to create view: {reason}"))]
    UnableToCreateView { reason: String },

    #[snafu(display("Unable to delete table: {reason}"))]
    UnableToDeleteTable { reason: String },

    /// The engine's own validation or initialization failed, as distinct from the
    /// storage lifecycle around it. Callers name the engine.
    #[snafu(display("{source}"))]
    AcceleratorInitialization {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to drain changes for dataset '{dataset_name}', so its acceleration cannot be replaced: {source}"
    ))]
    UnableToDrainChanges {
        dataset_name: String,
        source: DataFusionError,
    },

    #[snafu(display("Dataset '{dataset_name}' was changed while it was being loaded"))]
    DatasetChanged { dataset_name: String },

    #[snafu(display("Unable to parse SQL: {}", format_datafusion_error(source)))]
    UnableToParseSql { source: DataFusionError },

    #[snafu(display("{source}"))]
    RefreshSql { source: refresh_sql::Error },

    #[snafu(display("{source}"))]
    RetentionSql { source: retention_sql::Error },

    #[snafu(display(
        "Failed to register dataset '{dataset_name}' ({connector}): `on_zero_results: use_source` cannot be combined with this retention configuration, so the dataset was not loaded. Cause: the fallback source scan cannot apply the inverse of the retention predicate ({source}) and would return rows retention already removed. Remove `on_zero_results: use_source`, or use a `retention_sql` / `retention_period` predicate that can be evaluated as a filter on the source columns. See: https://spiceai.org/docs/components/data-accelerators"
    ))]
    RetentionUseSourceUntranslatable {
        dataset_name: String,
        connector: String,
        source: crate::accelerated::FallbackRetentionKeepError,
    },

    #[snafu(display("Unable to get table: {}", format_datafusion_error(source)))]
    UnableToGetTable { source: DataFusionError },

    #[snafu(display("Unable to list tables: {}", format_datafusion_error(source)))]
    UnableToGetTables { source: DataFusionError },

    #[snafu(display("Unable to resolve table provider: {source}"))]
    UnableToResolveTableProvider { source: DataConnectorError },

    #[snafu(display("Unable to set up durable write-back delivery: {source}"))]
    UnableToGetWriteBackDeliverer { source: DataConnectorError },

    #[snafu(display(
        "Dataset '{table_name}' sets `access: read_write`, but its source connector only supports reads, so the dataset cannot load. Set `acceleration.write_mode: acceleration` to keep its writes in the acceleration, or set `access: read`. See: https://spiceai.org/docs/reference/spicepod/datasets#accelerationwrite_mode"
    ))]
    WriteProviderNotImplemented { table_name: String },

    #[snafu(display(
        "Table {table_name} is expected to provide metadata, but the underlying provider does not support this."
    ))]
    MetadataProviderNotImplemented { table_name: String },

    #[snafu(display(
        "Unable to register table in DataFusion: {}",
        format_datafusion_error(source)
    ))]
    UnableToRegisterTableToDataFusion { source: DataFusionError },

    #[snafu(display(
        "Unable to register {schema} table in DataFusion: {}",
        format_datafusion_error(source)
    ))]
    UnableToRegisterTableToDataFusionSchema {
        schema: String,
        source: DataFusionError,
    },

    #[snafu(display("Expected acceleration settings for {name}, found None"))]
    ExpectedAccelerationSettings { name: String },

    #[snafu(display("Unable to get object store configuration: {source}"))]
    InvalidObjectStore {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("The table {table_name} is not writable"))]
    TableNotWritable { table_name: String },

    /// The reason is complete, so it is shown as it is.
    #[snafu(display("{reason}"))]
    SchedulerWriteRefused { reason: String },

    #[snafu(display("{}", status::read_replica_write_message(dataset, recorded_address)))]
    WriteOnReadReplica {
        dataset: String,
        recorded_address: Arc<str>,
    },

    #[snafu(display("{}", status::read_replica_refresh_message(dataset, recorded_address)))]
    RefreshOnReadReplica {
        dataset: String,
        recorded_address: Arc<str>,
    },

    #[snafu(display("Failed to load dataset '{name}' (cayenne) from the copy: {source}"))]
    UnableToBuildReadReplica {
        name: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "The table {table_name} was replaced by one that does not take this write; retry the write"
    ))]
    TableReplaced { table_name: String },

    #[snafu(display(
        "Unable to plan the table insert for {table_name}: {}",
        format_datafusion_error(source)
    ))]
    UnableToPlanTableInsert {
        table_name: String,
        source: DataFusionError,
    },

    #[snafu(display(
        "Unable to execute the table insert for {table_name}: {}",
        format_datafusion_error(source)
    ))]
    UnableToExecuteTableInsert {
        table_name: String,
        source: DataFusionError,
    },

    #[snafu(display(
        "Failed to write to dataset {table_name}: the shared write holding these rows stopped before reporting its outcome, so they may or may not be stored. Check the dataset before retrying; a retry can store them twice if the dataset has no primary key."
    ))]
    AppendGroupOutcomeUnknown { table_name: String },

    #[snafu(display("No executors available to forward write for table {table_name}"))]
    NoExecutorsAvailable { table_name: String },

    #[snafu(display("Failed to refresh the dataset {dataset_name}. {source}"))]
    UnableToTriggerRefresh {
        dataset_name: String,
        source: crate::accelerated::Error,
    },

    #[snafu(display(
        "Changing the schema of an accelerated table via the Refresh SQL is not allowed. Retry the request, changing the SELECT statement from 'SELECT {selected_columns}' to 'SELECT {refresh_columns}'"
    ))]
    RefreshSqlSchemaChangeDisallowed {
        dataset_name: Arc<str>,
        selected_columns: Arc<str>,
        refresh_columns: Arc<str>,
    },

    #[snafu(display("Table {table_name} is not accelerated"))]
    NotAcceleratedTable { table_name: String },

    /// A deferred dataset that no query has initialized: none has referenced it yet, or its
    /// initialization failed, and a refresh has nothing to refresh before it initializes.
    /// The message names no cause and promises no retry, because it covers all of these.
    #[snafu(display(
        "Dataset {table_name} is not initialized yet: it is initialized by a query that references it, and no query has initialized it. Query the dataset to initialize it, or to see the error that prevents it, then refresh. See: https://spiceai.org/docs/components/data-accelerators/data-refresh#ready-state"
    ))]
    DatasetNotInitialized { table_name: String },

    #[snafu(display("Schema mismatch: {source}"))]
    SchemaMismatch { source: arrow_tools::schema::Error },

    #[snafu(display(
        "A schema change was detected for dataset {dataset_name} ({change}), and `on_schema_change: fail` is set. The existing acceleration data is preserved. Revert the source schema change to recover, or set `on_schema_change` to `append_new_columns` or `sync_all_columns` to evolve the schema."
    ))]
    SchemaChangeFailPolicy {
        dataset_name: String,
        change: String,
    },

    #[snafu(display(
        "{}",
        shared_schema_recreate_message(dataset_name, reason, *policy, *evolving_policy)
    ))]
    SharedSchemaRecreate {
        dataset_name: String,
        reason: String,
        policy: OnSchemaChange,
        evolving_policy: Option<OnSchemaChange>,
    },

    #[snafu(display("{}", shared_settings_recreate_message(dataset_name, reason)))]
    SharedSettingsRecreate {
        dataset_name: String,
        reason: String,
    },

    #[snafu(display("The catalog {catalog} is not registered."))]
    CatalogMissing { catalog: String },

    #[snafu(display("The schema {schema} is not registered."))]
    SchemaMissing { schema: String },

    #[snafu(display(
        "{}. Spice tries again on the next request that carries a token for it.",
        source.to_string().trim_end_matches('.')
    ))]
    UnableToLoadDeferredCatalog {
        source: Box<crate::catalogconnector::Error>,
    },

    #[snafu(display("{source}"))]
    InvalidDeferredCatalog {
        source: Box<crate::catalogconnector::Error>,
    },

    #[snafu(display("The catalog {catalog} does not support partition metadata lookups."))]
    CatalogNotPartitionAware { catalog: String },

    #[snafu(display(
        "Failed to read partition metadata for table {catalog}.{schema}.{table}: {source}"
    ))]
    UnableToReadPartitionMetadata {
        catalog: String,
        schema: String,
        table: String,
        source: Box<crate::catalogconnector::Error>,
    },

    #[snafu(display("Unable to get {schema} schema: {}", format_datafusion_error(source)))]
    UnableToGetSchema {
        schema: String,
        source: DataFusionError,
    },

    #[snafu(display("Table {schema}.{table} not registered"))]
    TableMissing { schema: String, table: String },

    #[snafu(display("Unable to get object store configuration: {source}"))]
    UnableToGetSchemaTable {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Unable to get the lock of data writers"))]
    UnableToLockDataWriters {},

    #[snafu(display("Unable to acquire lock for writable catalogs"))]
    UnableToLockWritableCatalogs {},

    #[snafu(display("Unable to acquire lock for DDL-enabled catalogs"))]
    UnableToLockDdlEnabledCatalogs {},

    #[snafu(display("Unable to acquire lock for cluster scheduler state"))]
    UnableToLockWritableSchedulerHandle {},

    #[snafu(display("Unable to acquire lock for cluster executor state"))]
    UnableToLockWritableExecutorHandle {},

    #[snafu(display("Unable to acquire lock for executor stream registry"))]
    UnableToLockWritableExecutorStreamRegistry {},

    #[snafu(display(
        "The schema returned by the data connector for 'refresh_mode: changes' does not contain a data field"
    ))]
    ChangeSchemaWithoutDataField { source: ArrowError },

    #[snafu(display(
        "Unable to create streaming data update: {}",
        format_datafusion_error(source)
    ))]
    UnableToCreateStreamingUpdate {
        source: datafusion::error::DataFusionError,
    },

    #[snafu(display("{source}"))]
    InvalidTimeColumnTimeFormat { source: refresh::Error },

    #[snafu(display(
        "Acceleration mode `append` requires `time_column` parameter for source {}. Configure `time_column` parameter and try again. For details, visit: https://spiceai.org/docs/reference/spicepod/datasets#time_column",
        redact::redact_source_credentials(from)
    ))]
    AppendRequiresTimeColumn { from: String },

    #[snafu(display(
        "Failed to create an accelerated table for dataset {dataset_name} ({connector}): `refresh_mode: caching` is only supported with the HTTP/HTTPS or localpod data connectors. See https://spiceai.org/docs/features/data-acceleration/refresh-modes/caching"
    ))]
    InvalidCachingRefreshMode {
        dataset_name: String,
        connector: String,
    },

    #[snafu(display(
        "Conflicting stale-while-revalidate settings for dataset {dataset_name}. When using `refresh_mode: caching`, set either acceleration `caching_stale_while_revalidate_ttl` or results cache `stale_while_revalidate_ttl`, but not both."
    ))]
    ConflictingStaleWhileRevalidateConfig { dataset_name: String },

    #[snafu(display("Unable to retrieve underlying table provider from federation"))]
    UnableToRetrieveTableFromFederation { table_name: String },

    #[snafu(display(
        "Failed to create an accelerated table for the dataset {dataset_name}. {source}"
    ))]
    UnableToBuildAcceleratedTable {
        dataset_name: String,
        source: AcceleratedTableBuilderError,
    },

    #[snafu(display(
        "Failed to create an accelerated table for {component_name}. Error setting the underlying table provider: {}",
        format_datafusion_error(source)
    ))]
    UnableToSetUnderlyingTableProvider {
        component_name: String,
        source: DataFusionError,
    },

    #[snafu(display("Failed register a '{index_type}' index for the table '{dataset_name}'"))]
    UnableToRegisterTableIndex {
        dataset_name: String,
        index_type: String,
    },

    #[snafu(display("Failed get the '{index_type}' index for the table '{dataset_name}'"))]
    UnableToGetTableIndex {
        dataset_name: String,
        index_type: String,
    },

    #[snafu(display("Invalid snapshots_trigger_threshold value: expected time interval"))]
    InvalidSnapshotCreationInterval { source: fundu::ParseError },

    #[snafu(display("Invalid snapshots_trigger_threshold value: expected integer"))]
    InvalidSnapshotCreationBatches { source: std::num::ParseIntError },

    #[snafu(display("snapshots_trigger_threshold value should be positive integer"))]
    SnapshotCreationBatchesShouldBePositive,

    #[snafu(display(
        "'stream_batches' is not supported for batch-backed datasets. Use 'refresh_complete' or 'time_interval' instead"
    ))]
    UnsupportedStreamBatchesForBatchRefresh,

    #[snafu(display(
        "'refresh_complete' is not supported for stream-backed datasets. Use 'time_interval' or 'stream_batches' instead"
    ))]
    UnsupportedRefreshCompleteForStream,

    #[snafu(display("Caching refresh mode only supports 'time_interval' for snapshots_trigger"))]
    UnsupportedSnapshotTriggerForCaching,

    #[snafu(display(
        "refresh_mode: snapshot requires snapshot bootstrap to be enabled \
         (set `acceleration.snapshots: enabled` or `bootstrap_only`); \
         `disabled` and `create_only` are not sufficient because the dataset \
         must be able to load from a snapshot."
    ))]
    SnapshotRefreshModeRequiresSnapshots,

    #[snafu(display(
        "refresh_mode: snapshot requires a snapshot-capable file-based engine \
         (Cayenne or SQLite); engine '{engine}' is not supported."
    ))]
    SnapshotRefreshModeUnsupportedEngine { engine: String },

    #[snafu(display(
        "refresh_mode: snapshot requires the accelerator to support snapshot reload, but \
         engine '{engine}' does not implement `reload_from_snapshot`."
    ))]
    SnapshotRefreshModeReloadUnsupported { engine: String },

    #[snafu(display("Failed to construct snapshot manager for refresh_mode: snapshot."))]
    SnapshotRefreshModeManagerUnavailable,

    #[snafu(display(
        "refresh_mode: snapshot could not resolve the accelerator file layout: {source}"
    ))]
    SnapshotRefreshModeLayoutUnavailable {
        source: crate::dataaccelerator::FilePathError,
    },

    #[snafu(display("Failed to register dataset {dataset_name}: {source}"))]
    SnapshotNotificationsConfig {
        dataset_name: String,
        source: runtime_acceleration::snapshot::notifications::Error,
    },

    #[snafu(display("Pre-refresh partition discovery failed for table '{table_name}': {source}"))]
    PreRefreshPartitionDiscoveryFailed {
        table_name: String,
        source: Box<crate::cluster::partition::service::Error>,
    },
}

impl Error {
    /// Returns `true` if this error is transient and the operation may succeed
    /// on retry. Errors that are a pure function of the Spicepod configuration
    /// (and the engine capabilities it selects) are permanent: they resolve
    /// only when an operator edits the configuration, so retrying them is
    /// wasted work. Mirrors [`DataConnectorError::is_retriable`], which
    /// classifies the same way for connector creation.
    ///
    /// Anything not listed stays retriable. A misclassified transient error
    /// would leave a recoverable dataset permanently unloaded, so the default
    /// is the conservative one.
    #[must_use]
    pub(crate) fn is_retriable(&self) -> bool {
        if let Self::UnableToCreateDataAccelerator { source } = self {
            return source.is_retriable();
        }
        !matches!(
            self,
            // Invalid `refresh_sql` / `retention_sql` in the Spicepod.
            Self::RefreshSql { .. }
                | Self::RetentionSql { .. }
                | Self::RetentionUseSourceUntranslatable { .. }
                // `time_column`/`time_format` disagree with the source schema.
                | Self::InvalidTimeColumnTimeFormat { .. }
                | Self::AppendRequiresTimeColumn { .. }
                // `access: read_write` over a source that cannot take writes.
                | Self::WriteProviderNotImplemented { .. }
                // Refresh-mode and snapshot settings the selected engine or
                // connector cannot serve.
                | Self::InvalidCachingRefreshMode { .. }
                | Self::ConflictingStaleWhileRevalidateConfig { .. }
                | Self::UnsupportedStreamBatchesForBatchRefresh
                | Self::UnsupportedRefreshCompleteForStream
                | Self::UnsupportedSnapshotTriggerForCaching
                | Self::SnapshotRefreshModeRequiresSnapshots
                | Self::SnapshotRefreshModeUnsupportedEngine { .. }
                | Self::SnapshotRefreshModeReloadUnsupported { .. }
                // An invalid snapshot `s3_queue_url`.
                | Self::SnapshotNotificationsConfig { .. }
                // Unparseable `snapshots_trigger_threshold` value.
                | Self::InvalidSnapshotCreationInterval { .. }
                | Self::InvalidSnapshotCreationBatches { .. }
                | Self::SnapshotCreationBatchesShouldBePositive
        )
    }
}

/// How long a dataset whose acceleration needs a rebuild waits for its source to answer a
/// read, reaching it first if it has not been reached yet, before keeping the settings its
/// acceleration was built with.
const REBUILD_SOURCE_WAIT: Duration = Duration::from_secs(30);

/// Whether a rebuilt acceleration could reload from `source_table_provider`: its source
/// answers the read the reload makes, on the schema the dataset registered with. A source
/// whose schema change `on_schema_change` holds back cannot. Any other source is read as a
/// refresh reads it ([`read_refresh_batch`]), after waiting for it to be reached if it has
/// not been yet, all within [`REBUILD_SOURCE_WAIT`].
///
/// A built table alone shows nothing about reads: a connector can build one without
/// reading its source (from a lazily connecting pool, say) while every read fails. Nor does
/// a read of the bare table show that the dataset's `refresh_sql` runs over what it reads.
/// Dropping the acceleration on less would leave the dataset with no rows until the reload
/// can run.
async fn source_readable_for_rebuild(
    dataset: &Dataset,
    acceleration_schema: &SchemaRef,
    disable_federation: bool,
    source_table_provider: &FederatedTable,
    io_runtime: Handle,
) -> bool {
    if source_table_provider.holds_schema_change() {
        return false;
    }
    let read = async {
        let Ok(table_provider) = source_table_provider.try_wait_table_provider().await else {
            return false;
        };
        match read_refresh_batch(
            dataset,
            acceleration_schema,
            disable_federation,
            table_provider,
            io_runtime,
        )
        .await
        {
            Ok(()) => true,
            Err(error) => {
                let error = error.to_string();
                let cause = util::single_line(&error);
                tracing::debug!(
                    "Dataset '{}' keeps its acceleration for now: reading its source before a rebuild failed: {cause}",
                    dataset.name
                );
                false
            }
        }
    };
    tokio::time::timeout(REBUILD_SOURCE_WAIT, read)
        .await
        .unwrap_or(false)
}

/// The table that stands in for an acceleration on an instance that holds none of
/// it (a cluster scheduler): no rows, the acceleration's schema, and the
/// constraints the engine would give it — the acceleration's `primary_key`, or
/// else the source's — so the accelerated table built on it plans as it does on
/// the executors.
fn scheduler_stand_in(
    schema: &SchemaRef,
    constraints: Option<&Constraints>,
    acceleration_settings: &Acceleration,
) -> std::result::Result<Arc<dyn TableProvider>, dataaccelerator::Error> {
    let constraints = match acceleration_settings.table_constraints(Arc::clone(schema)) {
        Ok(Some(configured)) if !configured.is_empty() => Some(configured),
        Ok(_) => constraints.cloned(),
        Err(error) => {
            return Err(dataaccelerator::Error::InvalidConfiguration {
                msg: error.to_string(),
            });
        }
    };
    let table = datafusion::datasource::MemTable::try_new(Arc::clone(schema), vec![vec![]])
        .map_err(
            |source| dataaccelerator::Error::AccelerationCreationFailed {
                source: Box::new(source),
            },
        )?;
    Ok(Arc::new(match constraints {
        Some(constraints) => table.with_constraints(constraints),
        None => table,
    }))
}

/// Reads the first batch `dataset`'s refresh reads from `table_provider`, planned as a
/// refresh plans it: through the dataset's `refresh_sql` when it has one, every column
/// otherwise. The acceleration is not open while this decides whether to drop it, so an
/// empty table of its schema stands in for it beside the source.
async fn read_refresh_batch(
    dataset: &Dataset,
    acceleration_schema: &SchemaRef,
    disable_federation: bool,
    table_provider: Arc<dyn TableProvider>,
    io_runtime: Handle,
) -> datafusion::error::Result<()> {
    let sql = dataset
        .refresh_sql()
        .map(|sql| {
            refresh_sql::parse_refresh_sql(dataset.name.clone(), &sql, table_provider.schema())
                .map(|(parsed, _schema)| parsed.to_sql())
                .map_err(|error| DataFusionError::Plan(error.to_string()))
        })
        .transpose()?;
    let acceleration_stand_in: Arc<dyn TableProvider> = Arc::new(
        datafusion::datasource::empty::EmptyTable::new(Arc::clone(acceleration_schema)),
    );
    runtime_table::accelerated::refresh_task::read_first_refresh_batch(
        table_provider,
        &dataset.name,
        &acceleration_stand_in,
        sql,
        disable_federation,
        io_runtime,
    )
    .await
}

/// The plan a rebuilt view acceleration reloads through.
#[derive(Clone, Copy)]
enum ViewPlan<'a> {
    /// Built before the acceleration was created.
    Built(&'a Arc<dyn TableProvider>),
    /// Built once the tables the view reads are ready, while the view is served from its
    /// existing acceleration.
    Deferred(&'a crate::view::ViewRefreshSource),
}

/// Whether a rebuilt view acceleration could reload: a row of the view's query can be read
/// through its plan within [`REBUILD_SOURCE_WAIT`], building the plan first if it is not
/// built yet. Planning the view reads none of the sources its query reads, so only a read
/// shows that they answer. A redefined view is not rebuilt here: it is registered again
/// from its definition.
async fn view_readable_for_rebuild(
    ctx: &SessionContext,
    view_name: &TableReference,
    view_plan: ViewPlan<'_>,
) -> bool {
    let read = async {
        let view_table = match view_plan {
            ViewPlan::Built(view_table) => Arc::clone(view_table),
            ViewPlan::Deferred(source) => match source.plan_on_served_schema().await? {
                Some(view_table) => view_table,
                None => return Ok(false),
            },
        };
        read_one_row(ctx, view_table).await.map(|()| true)
    };
    match tokio::time::timeout(REBUILD_SOURCE_WAIT, read).await {
        Ok(Ok(readable)) => readable,
        Ok(Err(error)) => {
            let error = error.to_string();
            let cause = util::single_line(&error);
            tracing::debug!(
                "View '{view_name}' keeps its acceleration for now: reading its query before a rebuild failed: {cause}"
            );
            false
        }
        Err(_) => false,
    }
}

/// Reads at most one row through `table_provider`, so an empty source answers too.
async fn read_one_row(
    ctx: &SessionContext,
    table_provider: Arc<dyn TableProvider>,
) -> datafusion::error::Result<()> {
    let mut rows = ctx
        .read_table(table_provider)?
        .limit(0, Some(1))?
        .execute_stream()
        .await?;
    while let Some(batch) = rows.next().await {
        batch?;
    }
    Ok(())
}

/// Whether every table `plan` scans still has the columns the plan was built
/// against: the same names, types and nullability, in the same positions. A
/// table's schema can change after a plan of it is cached, without the table
/// being registered again: a live schema evolution from a change stream, or a
/// replica taking up the schema its writer committed. A cached plan from before
/// would expand `SELECT *` to the old columns, read a widened column at its old
/// type, or let the optimizer fold `IS NULL` on a column that became nullable
/// to `false`. Every lookup in the plans cache checks a hit with this.
pub(crate) fn plan_matches_scanned_tables(plan: &LogicalPlan) -> bool {
    plan_matches_current_scans(plan, None)
}

pub(super) fn plan_matches_current_scans(
    plan: &LogicalPlan,
    engine: Option<&dyn data_accelerator_api::DataAccelerator>,
) -> bool {
    check_scanned_schemas(plan, engine).is_ok()
}

pub(super) fn check_scanned_schemas(
    plan: &LogicalPlan,
    engine: Option<&dyn data_accelerator_api::DataAccelerator>,
) -> datafusion::error::Result<()> {
    use datafusion::common::tree_node::TreeNodeRecursion;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            let mut matches = scan_matches_schema(scan, &scan.source.schema());
            if matches
                && let Some(engine) = engine
                && let Ok(provider) = datafusion::datasource::source_as_provider(&scan.source)
                && let Some(raw) = query::direct_scan_origin(&provider)
                && !Arc::ptr_eq(raw, &provider)
                && engine.supports_scan_replanning(raw.as_ref())
            {
                // An outer layer can advertise a schema that still matches after its storage widens.
                matches = scan_matches_schema(scan, &raw.schema());
            }
            if !matches {
                return Err(DataFusionError::External(
                    error::SpiceExternalError::schema_changed_during_planning(
                        scan.table_name.to_string(),
                    ),
                ));
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

fn scan_matches_schema(
    scan: &datafusion::logical_expr::logical_plan::TableScan,
    current: &arrow_schema::Schema,
) -> bool {
    let planned = scan.projected_schema.fields();
    let same = |a: &arrow_schema::FieldRef, b: &arrow_schema::FieldRef| {
        a.name() == b.name() && a.data_type() == b.data_type() && a.is_nullable() == b.is_nullable()
    };
    match &scan.projection {
        Some(indices) => {
            indices.len() == planned.len()
                && indices.iter().zip(planned.iter()).all(|(&i, field)| {
                    current
                        .fields()
                        .get(i)
                        .is_some_and(|live| same(live, field))
                })
        }
        None => {
            current.fields().len() == planned.len()
                && current
                    .fields()
                    .iter()
                    .zip(planned.iter())
                    .all(|(live, bound)| same(live, bound))
        }
    }
}

fn shared_settings_recreate_message(dataset: &str, reason: &str) -> String {
    let reason = util::single_line(reason);
    format!(
        "Failed to load dataset '{dataset}' (cayenne): rebuilding the acceleration ({reason}) would drop its copy in the state location, which other Spice instances may be serving. This instance does not load the dataset; the other instances keep serving its existing rows. Revert the settings change to load it again. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// The catalog, schema and table `name` reads as, with the defaults for the parts it leaves
/// out, as [`resolve_table_reference`] fills them in. Nothing is allocated, so a check made
/// for every export can compare each table that takes writes this way.
fn resolved_parts(name: &TableReference) -> (&str, &str, &str) {
    (
        name.catalog().unwrap_or(SPICE_DEFAULT_CATALOG),
        name.schema().unwrap_or(SPICE_DEFAULT_SCHEMA),
        name.table(),
    )
}

/// Ends the write access of the table `table` names, under every form of its name: `t`,
/// `public.t` and `spice.public.t` name one table.
fn withdraw_write_access(writers: &mut HashSet<TableReference>, table: &TableReference) {
    let resolved = resolve_table_reference(table.clone());
    writers.retain(|name| resolve_table_reference(name.clone()) != resolved);
}

/// The least `on_schema_change` policy that would apply the change from `current` to
/// `incoming` in place where `policy` does not, so the refusal to rebuild a shared copy can
/// name a recovery that keeps the copy. `None` when no policy evolves the change in place
/// (`in_place_supported` is false for an engine or refresh mode without in-place
/// evolution), or when `policy` already does.
fn policy_that_evolves_in_place(
    current: &Schema,
    incoming: &Schema,
    ctx: &EvolutionContext<'_>,
    policy: OnSchemaChange,
    in_place_supported: bool,
) -> Option<OnSchemaChange> {
    if !in_place_supported {
        return None;
    }
    let SchemaEvolution::Widening(plan) =
        arrow_tools::schema_evolution::classify(current, incoming, ctx)
    else {
        return None;
    };
    if evolution_allowed(policy, &plan) {
        return None;
    }
    [
        OnSchemaChange::AppendNewColumns,
        OnSchemaChange::SyncAllColumns,
    ]
    .into_iter()
    .find(|candidate| evolution_allowed(*candidate, &plan))
}

fn shared_schema_recreate_message(
    dataset: &str,
    reason: &str,
    policy: OnSchemaChange,
    evolving_policy: Option<OnSchemaChange>,
) -> String {
    let reason = util::single_line(reason);
    match evolving_policy {
        Some(evolving_policy) => format!(
            "Failed to load dataset '{dataset}' (cayenne): the source schema changed in a way `on_schema_change: {policy}` does not apply in place ({reason}), and rebuilding the acceleration would drop its copy in the state location, which other Spice instances may be serving. This instance does not load the dataset; the other instances keep serving its existing rows. Set `on_schema_change: {evolving_policy}` to apply the change in place, or revert the source schema change, to load it again. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        ),
        None => format!(
            "Failed to load dataset '{dataset}' (cayenne): the source schema changed in a way the acceleration cannot apply in place ({reason}), and rebuilding it would drop its copy in the state location, which other Spice instances may be serving. This instance does not load the dataset; the other instances keep serving its existing rows. Revert the source schema change to load it again. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        ),
    }
}

/// The line an operator reads when an acceleration is rebuilt: for changed settings its
/// stored table cannot adopt, or for stored data that no longer matches the engine's
/// metadata. `cause` is the engine's account of why, worded as a clause.
fn acceleration_rebuilt_message(cause: &str) -> String {
    let mut chars = cause.chars();
    let cause: String = chars
        .next()
        .map_or_default(|first| first.to_uppercase().chain(chars).collect());
    format!("{cause}, so it is dropped and reloaded from the source.")
}

/// Converts a runtime `Engine` to a snapshot `AccelerationEngine`.
pub(crate) fn engine_to_acceleration_engine(engine: Engine) -> AccelerationEngine {
    match engine {
        Engine::Cayenne => AccelerationEngine::Cayenne,
    }
}

/// The write destination selected for an accelerated, writable dataset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AcceleratedWriteMode {
    /// Writes go only to the local accelerator (source is read-only or discards writes).
    AcceleratorOnly,
    /// Writes commit to the accelerator first, then reconcile to the federated source.
    WriteBack,
    /// Writes go to the federated source; the accelerator catches up via refresh (default).
    WriteThrough,
}

/// Decide where an accelerated dataset's writes should go, given its source connector,
/// access mode, and configured write mode.
///
/// The `sink` and `otlp` connectors are special: they discard writes and disable refresh,
/// so their accelerator is never fed by a refresh cycle. Routing their writes through the
/// default `WriteThrough` path sends every row to the discarding sink and leaves the
/// accelerated table stuck "loading initial data" forever — so their accelerated datasets
/// must write directly to the accelerator instead.
pub(crate) fn select_accelerated_write_mode(
    source: &str,
    allows_write: bool,
    configured_write_mode: spicepod::acceleration::WriteMode,
) -> AcceleratedWriteMode {
    if !allows_write {
        return AcceleratedWriteMode::WriteThrough;
    }

    if runtime_acceleration::acceleration::is_sink_connector(source) {
        return AcceleratedWriteMode::AcceleratorOnly;
    }

    match configured_write_mode {
        spicepod::acceleration::WriteMode::WriteBack => AcceleratedWriteMode::WriteBack,
        spicepod::acceleration::WriteMode::WriteThrough => AcceleratedWriteMode::WriteThrough,
        spicepod::acceleration::WriteMode::Acceleration => AcceleratedWriteMode::AcceleratorOnly,
    }
}

/// Remap constraint column indices from the source schema to the refresh schema.
///
/// When `refresh_sql` selects a subset or reordered set of columns, the primary key
/// column indices in the source constraints no longer match the refresh schema.
/// This function maps column names from source indices to their positions in the
/// refresh schema. Returns `None` if any primary key column is missing from the
/// refresh schema.
fn remap_constraints_to_refresh_schema(
    source_constraints: &Constraints,
    source_schema: &SchemaRef,
    refresh_schema: &SchemaRef,
) -> Option<Constraints> {
    // Helper to remap column indices from source to refresh schema using bounds-checked lookups.
    let remap_indices = |indices: &[usize]| -> Option<Vec<usize>> {
        indices
            .iter()
            .map(|&idx| {
                let field = source_schema.fields().get(idx)?;
                refresh_schema
                    .fields()
                    .iter()
                    .position(|f| f.name() == field.name())
            })
            .collect()
    };

    // If any PrimaryKey constraint cannot be fully remapped, return None entirely
    // to avoid creating a table with Unique-only constraints that downstream code
    // might incorrectly treat as having upsert (on_conflict) capability.
    let has_unmappable_pk = source_constraints
        .iter()
        .any(|c| matches!(c, Constraint::PrimaryKey(indices) if remap_indices(indices).is_none()));
    if has_unmappable_pk {
        return None;
    }

    let remapped: Vec<Constraint> = source_constraints
        .iter()
        .filter_map(|constraint| match constraint {
            Constraint::PrimaryKey(indices) => remap_indices(indices).map(Constraint::PrimaryKey),
            Constraint::Unique(indices) => remap_indices(indices).map(Constraint::Unique),
        })
        .collect();

    if remapped.is_empty() {
        None
    } else {
        Some(Constraints::new_unverified(remapped))
    }
}

const DEFAULT_SNAPSHOT_CREATION_INTERVAL: Duration = Duration::from_mins(10);
const DEFAULT_SNAPSHOT_CREATION_BATCHES: i64 = 100;

/// An unpublished accelerated table whose lifecycle permit survives initial refresh.
/// Construction and installation are controlled by `DataFusion`.
pub struct PreparedAcceleratedTable {
    generation: PreparedGeneration<PreparedTable>,
    bootstrap: Option<Arc<BootstrapOwner>>,
    /// Tells the table's own tasks that it is installed.
    installed: Option<tokio::sync::watch::Sender<bool>>,
}

/// Bootstrap state and its exclusive storage-generation ownership.
/// Clones share one consumable lease; they never duplicate a generation permit.
#[derive(Clone)]
pub struct AcceleratorBootstrap {
    owner: Option<Arc<BootstrapOwner>>,
    unowned: BootstrapStatus,
}

#[derive(Default)]
struct BootstrapOwner {
    state: ParkingMutex<BootstrapOwnerState>,
    /// Made by [`DataFusion::claim_for_reload`].
    claim: bool,
}

#[derive(Default)]
struct BootstrapOwnerState {
    generation: Option<PreparedGeneration<BootstrapStatus>>,
    revoked: bool,
    /// The accelerator was initialized for this owner, whatever became of it since.
    initialized: bool,
}

impl BootstrapOwner {
    fn revoke(&self) {
        let mut state = self.state.lock();
        state.revoked = true;
        state.generation.take();
    }
}

impl From<BootstrapStatus> for AcceleratorBootstrap {
    fn from(status: BootstrapStatus) -> Self {
        Self {
            owner: None,
            unowned: status,
        }
    }
}

impl AcceleratorBootstrap {
    pub(crate) fn needs_reinitialization(&self) -> bool {
        self.owner.as_ref().is_some_and(|owner| {
            let state = owner.state.lock();
            !state.revoked && state.generation.is_none()
        })
    }

    pub(crate) fn is_consumed(&self) -> bool {
        self.owner.as_ref().is_some_and(|owner| {
            let state = owner.state.lock();
            state.revoked || state.generation.is_none()
        })
    }

    /// A later lifecycle change of the dataset took its storage over, so nothing
    /// can be registered with this bootstrap.
    pub(crate) fn is_revoked(&self) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|owner| owner.state.lock().revoked)
    }

    pub(crate) fn was_initialized(&self) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|owner| owner.state.lock().initialized)
    }

    /// [`Self::is_revoked`], for a claim of [`DataFusion::claim_for_reload`]: what
    /// revoked it reports the dataset's status and load errors.
    pub(crate) fn is_revoked_claim(&self) -> bool {
        self.is_revoked() && self.owner.as_ref().is_some_and(|owner| owner.claim)
    }

    pub(crate) fn is_bootstrapped(&self) -> bool {
        self.inspect(BootstrapStatus::is_bootstrapped)
            .unwrap_or(false)
    }

    /// A snapshot reader whose restore has not run yet.
    pub(crate) fn is_pending(&self) -> bool {
        self.inspect(|status| matches!(status, BootstrapStatus::Pending { .. }))
            .unwrap_or(false)
    }

    /// Neither restored from a snapshot nor waiting to be.
    pub(crate) fn is_none(&self) -> bool {
        self.inspect(|status| matches!(status, BootstrapStatus::None))
            .unwrap_or(true)
    }

    /// An unowned copy of a pending reader's status for the source fallback, which
    /// reads no acceleration storage and so must not reinitialize or consume the
    /// generation its restore writes under.
    pub(crate) fn source_fallback(&self) -> Self {
        self.inspect(BootstrapStatus::clone)
            .map_or_else(|| self.clone(), Self::from)
    }

    /// [`BootstrapStatus::complete`] under this bootstrap's storage generation.
    pub(crate) async fn complete(self) -> Self {
        self.restore_with(BootstrapStatus::complete).await
    }

    /// [`BootstrapStatus::restore_once`] under this bootstrap's storage generation.
    pub(crate) async fn restore_once(self) -> Self {
        self.restore_with(BootstrapStatus::restore_once).await
    }

    /// Leases the generation for the restore, so a lifecycle change revokes this
    /// bootstrap and waits for the restore to stop rather than replacing storage
    /// under it. A cancelled restore leaves the status pending.
    async fn restore_with<F>(self, restore: impl FnOnce(BootstrapStatus) -> F) -> Self
    where
        F: Future<Output = BootstrapStatus>,
    {
        let Some(owner) = &self.owner else {
            return Self::from(restore(self.unowned).await);
        };
        let lease = {
            let mut state = owner.state.lock();
            (!state.revoked).then(|| BootstrapLease {
                owner: Arc::clone(owner),
                generation: state.generation.take(),
            })
        };
        let Some(mut lease) = lease else {
            return self;
        };
        let Some(generation) = lease.generation.as_mut() else {
            return self;
        };
        if matches!(generation.value(), BootstrapStatus::Pending { .. }) {
            let restored = restore(generation.value().clone()).await;
            if let Some(generation) = lease.generation.as_mut() {
                *generation.value_mut() = restored;
            }
        }
        drop(lease);
        self
    }

    fn inspect<R>(&self, read: impl FnOnce(&BootstrapStatus) -> R) -> Option<R> {
        match &self.owner {
            None => Some(read(&self.unowned)),
            Some(owner) => owner
                .state
                .lock()
                .generation
                .as_ref()
                .map(|generation| read(generation.value())),
        }
    }

    fn borrow(&self, name: &TableReference) -> Result<Option<BootstrapLease>> {
        let Some(owner) = &self.owner else {
            return Ok(None);
        };
        let mut state = owner.state.lock();
        if state.revoked
            || state
                .generation
                .as_ref()
                .is_none_or(|generation| !generation.is_for(name))
        {
            return Err(Error::UnableToDrainChanges {
                dataset_name: name.to_string(),
                source: DataFusionError::Execution(
                    "Bootstrap generation was consumed or superseded; its status cannot be reused"
                        .into(),
                ),
            });
        }
        Ok(Some(BootstrapLease {
            owner: Arc::clone(owner),
            generation: state.generation.take(),
        }))
    }
}

struct BootstrapLease {
    owner: Arc<BootstrapOwner>,
    generation: Option<PreparedGeneration<BootstrapStatus>>,
}

impl BootstrapLease {
    fn into_parts(mut self) -> datafusion::error::Result<(BootstrapStatus, GenerationPermit)> {
        self.generation
            .take()
            .ok_or_else(|| {
                DataFusionError::Internal("Bootstrap lease has no retained generation".into())
            })?
            .continue_generation()
    }
}

impl Drop for BootstrapLease {
    fn drop(&mut self) {
        if let Some(generation) = self.generation.take() {
            let mut state = self.owner.state.lock();
            if !state.revoked {
                state.generation = Some(generation);
            }
        }
    }
}

struct PreparedTable {
    table: Arc<AcceleratedTable>,
    // The table needs no initial refresh. Publish readiness with the provider.
    ready_on_install: bool,
    // Write-time sink evolution excludes direct writes until catalog installation.
    _schema_guard: Option<tokio::sync::OwnedRwLockWriteGuard<()>>,
}

impl PreparedAcceleratedTable {
    pub(crate) fn table(&self) -> &Arc<AcceleratedTable> {
        &self.generation.value().table
    }
}

#[cfg(test)]
mod bootstrap_generation_tests {
    use super::*;
    use runtime_acceleration::change_sink::Publication;

    async fn bootstrap(registry: &ChangeGenerations) -> AcceleratorBootstrap {
        let generation = registry
            .acquire(&TableReference::bare("events"), Duration::from_secs(1))
            .await
            .expect("permit")
            .construct(&Handle::current(), async {
                Ok(GenerationOwner::new(BootstrapStatus::None, || {
                    Publication::Ready
                }))
            })
            .await
            .expect("bootstrap");
        AcceleratorBootstrap {
            owner: Some(Arc::new(BootstrapOwner {
                state: ParkingMutex::new(BootstrapOwnerState {
                    generation: Some(generation),
                    ..BootstrapOwnerState::default()
                }),
                claim: false,
            })),
            unowned: BootstrapStatus::None,
        }
    }

    #[tokio::test]
    async fn bootstrap_clones_keep_one_permit_and_discovery_returns_it() {
        let registry = ChangeGenerations::default();
        let bootstrap = bootstrap(&registry).await;
        let clone = bootstrap.clone();
        let name = TableReference::full("spice", "public", "events");
        let discovery = clone.borrow(&name).expect("same identity").expect("lease");
        assert!(bootstrap.borrow(&name).is_err());
        assert!(registry.acquire(&name, Duration::ZERO).await.is_err());
        drop(discovery);
        let lease = bootstrap
            .borrow(&name)
            .expect("returned after discovery")
            .expect("lease");
        let (_, permit) = lease.into_parts().expect("same permit");
        assert!(permit.is_for(&name));
        assert!(clone.borrow(&name).is_err());
        assert!(registry.acquire(&name, Duration::ZERO).await.is_err());
        drop(permit);
    }

    #[tokio::test]
    async fn revocation_cannot_release_an_active_bootstrap_borrow() {
        let registry = ChangeGenerations::default();
        let bootstrap = bootstrap(&registry).await;
        let name = TableReference::bare("events");
        let discovery = bootstrap.borrow(&name).expect("valid").expect("lease");
        bootstrap.owner.as_ref().expect("owner").revoke();
        assert!(registry.acquire(&name, Duration::ZERO).await.is_err());
        drop(discovery);
        assert!(bootstrap.borrow(&name).is_err());
        assert!(!bootstrap.needs_reinitialization());
        drop(
            registry
                .acquire(&name, Duration::from_secs(1))
                .await
                .expect("revoked owner drained"),
        );
    }
}

/// An engine's `init` failure carried through generation construction.
#[derive(Debug, Snafu)]
#[snafu(display("{source}"))]
struct EngineInitialization {
    source: Box<dyn std::error::Error + Send + Sync>,
}

/// Report an engine's own failure as such, and anything else as a lifecycle failure.
fn initialization_error(error: DataFusionError, dataset_name: String) -> Error {
    match error {
        DataFusionError::External(error) => match error.downcast::<EngineInitialization>() {
            Ok(error) => Error::AcceleratorInitialization {
                source: error.source,
            },
            Err(error) => Error::UnableToDrainChanges {
                dataset_name,
                source: DataFusionError::External(error),
            },
        },
        error => Error::UnableToDrainChanges {
            dataset_name,
            source: error,
        },
    }
}

/// Whether a full refresh of `dataset` takes a source schema change that its
/// `on_schema_change` policy evolves in place, as registration does, rather than only at
/// a restart. A full refresh re-reads every row, but only a Cayenne table in a file mode
/// widens in place while it serves. A dataset whose queries write to its source or read
/// it when the acceleration has no rows, or whose source carries search indexes or
/// embeddings, also reads its source outside refreshes, through the provider built at
/// registration, so it keeps that schema until a restart. So does a dataset in a cluster
/// (`in_cluster`): its executors refresh it, but its scheduler plans queries with the
/// schema it registered.
fn full_refresh_takes_source_schema_changes(
    dataset: &Dataset,
    acceleration: &Acceleration,
    refresh_mode: RefreshMode,
    in_cluster: bool,
) -> bool {
    refresh_mode == RefreshMode::Full
        && !in_cluster
        && matches!(
            dataset.on_schema_change,
            OnSchemaChange::AppendNewColumns
                | OnSchemaChange::SyncAllColumns
                | OnSchemaChange::DropAndRecreate
        )
        && engine_supports_in_place_evolution(acceleration.engine)
        && dataset.is_file_accelerated()
        && !dataset.access().allows_write()
        && !matches!(acceleration.on_zero_results, ZeroResultsAction::UseSource)
        && !dataset.has_embeddings()
        && !dataset.has_full_text_column()
        && dataset.fts_engine().is_none()
        && !dataset
            .vectors
            .as_ref()
            .is_some_and(|vectors| vectors.enabled)
}

/// A drain that never succeeds, for a failed build whose producers nothing stopped.
fn unproven_cleanup() -> runtime_acceleration::change_sink::Publication {
    let (_, receiver) =
        tokio::sync::watch::channel(Some(Err(Arc::new(DataFusionError::Execution(
            "the failed build may have started work that nothing stopped".into(),
        )))));
    runtime_acceleration::change_sink::Publication::Pending(receiver)
}

/// Report a table build's own failure as such, and anything else as a lifecycle failure.
fn construction_error(error: DataFusionError, dataset_name: String) -> Error {
    match error {
        DataFusionError::External(error) => match error.downcast::<Error>() {
            Ok(error) => *error,
            Err(error) => Error::UnableToDrainChanges {
                dataset_name,
                source: DataFusionError::External(error),
            },
        },
        error => Error::UnableToDrainChanges {
            dataset_name,
            source: error,
        },
    }
}

/// How a dataset registers over the acceleration it already has.
enum SchemaDecision {
    /// As it is: with this schema, or with the refresh schema when there is none.
    Register(Option<SchemaRef>),
    /// After its `on_schema_change` policy was applied to the difference.
    Change(Box<SchemaChange>),
}

struct SchemaChange {
    checkpoint: Arc<dyn DatasetCheckpointer>,
    existing_schema: SchemaRef,
    /// The part of `existing_schema` the refresh schema covers.
    comparison_schema: SchemaRef,
    /// The classified change; `None` under `on_schema_change: block`.
    evolution: Option<SchemaEvolution>,
    /// The difference that a recreate would resolve.
    difference: Option<String>,
    shared_copy: bool,
    allow_recreate: bool,
    is_file_update: bool,
}

struct AccelerationSetup {
    source_table_provider: Arc<FederatedTable>,
    source_schema: SchemaRef,
    acceleration_settings: Acceleration,
    parsed_refresh_sql: Option<refresh_sql::RefreshSQL>,
    refresh_schema: SchemaRef,
    refresh_mode: RefreshMode,
    constraint_columns: Vec<String>,
    resolved_time: ResolvedTimeColumns,
    /// The OpenTelemetry signal the table stores, recorded on it when it is built.
    stores: Option<crate::otlp_datasets::LoadedStore>,
}

fn refresh_with_resolved_time(mut refresh: Refresh, time: &ResolvedTimeColumns) -> Refresh {
    if let Some(format) = time.time_format {
        refresh = refresh.time_format(format);
    }
    if let Some(column) = &time.time_column {
        refresh = refresh.time_column(column.clone());
    }
    if let Some(column) = &time.time_partition_column {
        refresh = refresh.time_partition_column(column.clone());
    }
    if let Some(format) = time.time_partition_format {
        refresh = refresh.time_partition_format(format);
    }
    refresh
}

struct SchemaRebind {
    checkpoint: Arc<dyn DatasetCheckpointer>,
    plan: WideningPlan,
    guard: tokio::sync::OwnedRwLockWriteGuard<()>,
    /// What the table being replaced stores: the rebound table goes on storing it until a
    /// load of the dataset's definition replaces the table.
    stores: Option<crate::otlp_datasets::LoadedStore>,
}

pub enum Table {
    Accelerated {
        source: Arc<dyn DataConnector>,
        federated_read_table: FederatedTable,
        accelerated_table: Option<Box<PreparedAcceleratedTable>>,
        secrets: Arc<TokioRwLock<Secrets>>,
        bootstrap_status: AcceleratorBootstrap,
        /// Initial partition filter expressions to apply before the refresher starts.
        /// These are set on the `Refresh` during table registration to avoid a race
        /// where the first refresh runs before partition filters are applied.
        ///
        /// Uses the `RefreshSQL` three-state partition-filter semantics: `None`
        /// (not partition-scoped), `Some(filters)` (assigned partitions), or
        /// `Some(empty)` (executor owns no partition — load no rows).
        initial_partition_filters: Option<Vec<datafusion_expr::Expr>>,
    },
    Federated {
        data_connector: Arc<dyn DataConnector>,
        federated_read_table: FederatedTable,
        generation: FederatedGeneration,
    },
}

/// What a federated registration does with the dataset's storage generation.
pub enum FederatedGeneration {
    /// Drain any accelerated generation the federated table replaces.
    Drain,
    /// Serve the source while a pending snapshot reader's restore owns the
    /// generation. The federated table holds no storage, so it leaves it in place.
    SnapshotRestore,
}

struct PendingSinkRegistration {
    dataset: Arc<Dataset>,
    secrets: Arc<TokioRwLock<Secrets>>,
    /// The OpenTelemetry signal the parked connector stores, which the connector built at the
    /// first write must store too ([`SinkConnector::storing`]).
    stores: Option<crate::otlp_datasets::LoadedStore>,
}

/// Removes `key` only while it still holds `claimed`.
///
/// Reloading a dataset replaces its map entry with a new one. A caller that finished working
/// on the old entry must not delete the replacement, or the reloaded dataset loses whatever
/// the entry was tracking for it.
fn remove_if_same<V>(
    map: &mut HashMap<TableReference, Arc<V>>,
    key: &TableReference,
    claimed: &Arc<V>,
) {
    if map
        .get(key)
        .is_some_and(|current| Arc::ptr_eq(current, claimed))
    {
        map.remove(key);
    }
}

/// Whether a component that user tokens for `client_id` load is loaded by a request that
/// carries tokens for `client_ids`.
fn loads_with(client_id: Option<&str>, client_ids: &[String]) -> bool {
    client_id.is_some_and(|client_id| client_ids.iter().any(|id| id == client_id))
}

struct DeferredTableRegistration {
    dataset: Arc<Dataset>,
    connector: Arc<dyn DataConnector>,
}

/// Where a dataset's table provider is installed once the dataset lifecycle has
/// built it.
///
/// By default a dataset is registered into the default catalog, which is what
/// makes it queryable as `spice.data.<name>`. A component that synthesizes
/// datasets on a user's behalf — the `PostgreSQL` catalog connector, which
/// builds one per discovered table — installs them into its own schema provider
/// instead, so its internal registration names never occupy the user-facing
/// namespace. The dataset is otherwise completely ordinary: status, metrics,
/// health monitoring and the refresh loop are all keyed on the dataset name and
/// are unaffected by where the provider lands.
pub trait DatasetPlacement: std::fmt::Debug + Send + Sync {
    /// Install `provider` for the dataset registered as `name`. Called in place
    /// of registering it into the default catalog.
    fn install(&self, name: &TableReference, provider: Arc<dyn TableProvider>) -> Result<()>;
}

/// The specific table instance registered under a name at the moment it was
/// captured, for an action that is decided before an `.await` and applied after
/// it.
///
/// Acking a partition set as loaded, or creating a refresh schedule, is about
/// the table the action started for. A table removed — or removed and
/// re-registered, as a rebuild or a schema-change recreate does — resolves to a
/// different provider, and applying the action then reports a result for a table
/// that never produced it.
///
/// Captured either by [`DataFusion::table_instance_as_registered`], from the
/// provider a caller has just registered, or by
/// [`DataFusion::capture_table_instance`], by resolving a name. Prefer the first
/// where the registration is in reach: resolving by name can only see whatever
/// is registered by then, so a replacement landing in between is captured as the
/// thing the action was about. Either way
/// [`DataFusion::await_refresh_completion`] re-resolves it after the wait.
///
/// The verdict is point-in-time and does not survive into the side effect the
/// caller then commits; closing that remaining window needs the side effect
/// itself to carry a generation (#13746).
#[derive(Clone)]
pub struct TableInstance {
    table: TableReference,
    /// Held weakly on purpose. A `Weak` keeps the allocation open, so a dropped
    /// table's address cannot be reused by its replacement and read as the
    /// *same* instance — and it does that without keeping the table alive, which
    /// is what makes the identity safe to hold across the wait. An accelerated
    /// table owns the refresher that owns the recorder, and a waiter reports
    /// `Abandoned` only once every recorder has dropped; an instance holding the
    /// table strongly would hold open, for the length of the `.await`, the very
    /// signal that `.await` is waiting to see close.
    ///
    /// A captured provider that no longer upgrades is decisive on its own: the
    /// table the action was about is gone, whatever the name resolves to now.
    ///
    /// `None` when nothing resolved under the name at capture time, which leaves
    /// the instance with no identity to compare against.
    provider: Option<Weak<dyn TableProvider>>,
}

impl TableInstance {
    /// Whether a table was registered under the name when it was captured.
    pub(crate) fn was_registered(&self) -> bool {
        self.provider.is_some()
    }
}

/// The identity of a registered accelerated view and when it can run its cron.
pub(crate) struct ViewRegistration {
    pub(crate) instance: TableInstance,
    pub(crate) schedule: ViewRefreshSchedule,
}

pub(crate) enum ViewRefreshSchedule {
    None,
    Ready,
    AfterRefresh(RefreshCompletionWaiter),
}

/// A view reload belongs to the provider that requested it. Hold its identity
/// weakly so queued requests do not keep the replaced provider alive.
#[derive(Clone)]
pub(crate) enum WriterRoleChange {
    Dataset(TableReference),
    /// The source of a dataset registered without it can be read again
    /// ([`request_reload_on_recovery`]).
    SourceRecovered(TableReference, TableInstance),
    View(TableReference, Arc<OnceLock<TableInstance>>),
}

/// What a deferred action gated on a refresh completion should do once that
/// refresh has landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeferredRefreshOutcome {
    /// A refresh landed and the table is still the one the action was started
    /// for.
    Apply,
    /// Every recorder was dropped before a completion was recorded: no refresh
    /// ran, and none can.
    Abandoned,
    /// The refresh failed and will not be retried. The table may still be
    /// registered, but it did not load; do not broadcast readiness or create
    /// a follow-on schedule.
    Failed,
    /// A refresh landed, but the table has since been removed, or rebuilt as a
    /// new instance, so the action is no longer about the table registered under
    /// this name.
    TableChanged,
}

/// The plan-cache clear count when a session was copied from `DataFusion::ctx`.
#[derive(Debug)]
struct PlansGeneration(u64);

pub struct DataFusion {
    pub ctx: Arc<SessionContext>,
    /// Resolves `SELECT … FROM 's3://…'` and the other URL tables, when
    /// `runtime.params.url_tables` enables them.
    url_table_factory: Option<Arc<runtime_datafusion::url_table::SpiceUrlTableFactory>>,
    pub(crate) runtime_status: Arc<status::RuntimeStatus>,
    data_writers: RwLock<HashSet<TableReference>>,
    data_update_broadcaster: DataUpdateBroadcaster,
    writable_catalogs: RwLock<HashSet<String>>,
    /// Catalogs that allow DDL operations (CREATE TABLE, DROP TABLE, etc.)
    ddl_enabled_catalogs: Arc<RwLock<HashSet<String>>>,
    /// Shared store for DDL extensions from `CREATE TABLE` statements.
    ddl_extension_store: datafusion_ddl::SharedDdlExtensionStore,
    /// Shared weak self-reference, populated after `Arc::new(DataFusion)`.
    /// Used by the extension planner to pass `Weak<DataFusion>` to physical plans.
    datafusion_ref: iceberg_ddl::SharedDataFusionRef,
    /// The runtime's startup check of `runtime.state.location`; the same cell
    /// the runtime holds.
    pub(crate) state_location_check: crate::state_location::SharedCheck,
    accelerated_tables: TokioRwLock<HashSet<TableReference>>,
    /// The SQS consumers that reload `refresh_mode: snapshot` datasets when
    /// their snapshot location reports a new snapshot. Shared, so datasets on
    /// one queue use one consumer.
    snapshot_notifications: Arc<SnapshotNotifications>,
    /// Datasets whose table provider is installed somewhere other than the
    /// default catalog, keyed by dataset name (see [`DatasetPlacement`]).
    dataset_placements: dashmap::DashMap<String, Arc<dyn DatasetPlacement>>,
    caching: Arc<Caching>,
    /// Counts plan-cache clears; `ctx` carries the count as a [`PlansGeneration`]
    /// extension. A plan is cached only if its session was copied after the last clear,
    /// because a copied session keeps the functions it was copied with and a plan that
    /// resolved a definition the clear retired would outlive it. A write holds the read
    /// guard across its check and insert, so a clear cannot count in between.
    plans_generation: TokioRwLock<u64>,
    /// Physical plans of fully federated queries, one per query shape, bound to
    /// each request's literal values (see [`federated_template`]).
    federated_templates: federated_template::FederatedTemplates,
    /// First 10 distinct SQL results-cache plan shapes, replayed after the
    /// first full/append refresh until the cache is full. No-op unless
    /// `runtime.caching.sql_results.warmup` is `on_first_refresh`.
    pub(crate) results_cache_warmer: query::ResultsCacheWarmer,
    /// Per-dataset locks that keep writes from overlapping a schema evolution's provider
    /// swap. Writes take the lock shared, evolution takes it exclusively. Without this, a
    /// write can complete through the provider being replaced, and its rows are then
    /// invisible to the new one. Keyed by the bare table name so every way of naming a
    /// dataset shares one lock (see `schema_evolve_lock`); created on first use and dropped
    /// again once unused, so unknown table names cannot grow the map without bound.
    schema_evolve_locks: TokioRwLock<HashMap<TableReference, Arc<tokio::sync::RwLock<()>>>>,
    /// Per dataset whose appends may be written together, the appends waiting
    /// for its turn (see [`append_coalescer`]). Keyed by the table reference
    /// `get_table_provider` resolves (see `queue_key`), so every name for one
    /// dataset shares its queue and datasets of one name in different schemas do
    /// not; created on a dataset's first eligible append.
    append_queues: ParkingMutex<HashMap<TableReference, Arc<append_coalescer::AppendQueue>>>,
    change_generations: ChangeGenerations,
    bootstrap_owners: ParkingMutex<HashMap<ResolvedTableReference, Weak<BootstrapOwner>>>,
    /// Snapshot managers by dataset, so shutdown can resign their writer leases.
    snapshot_writers: ParkingMutex<
        HashMap<ResolvedTableReference, Weak<runtime_acceleration::snapshot::SnapshotManager>>,
    >,
    /// `sink` datasets waiting for their first write, which is when their schema becomes
    /// known and the dataset is registered. Keyed by dataset name, matched by `resolved_eq`
    /// so any way of naming the dataset finds it (see `ensure_sink_dataset`). One writer
    /// registers while the others wait on the mutex, so no writer looks the table up before
    /// it exists. The slot is emptied only once the provider is installed, so a registration
    /// that is cancelled part-way leaves the entry for the next writer to retry.
    pending_sink_tables:
        TokioRwLock<HashMap<TableReference, Arc<Mutex<Option<PendingSinkRegistration>>>>>,
    deferred_tables: TokioRwLock<HashMap<String, DeferredTableRegistration>>,
    deferred_catalogs: TokioRwLock<HashMap<String, Arc<DeferredCatalogProvider>>>,

    /// Registry of dataset placeholders awaiting first-reference
    /// initialization. Populated by `register_deferred_dataset` and
    /// drained by `resolve_pending_initializations`.
    pending_initializations: TokioRwLock<
        HashMap<
            TableReference,
            Arc<crate::datafusion::table::dataset_table_provider::DatasetTableProvider>,
        >,
    >,
    /// Mirrors `pending_initializations` size and is read on the
    /// steady-state hot path: when zero, queries pay only a single
    /// `Acquire`-ordered atomic load and skip the lookup entirely.
    pending_initializations_count: std::sync::atomic::AtomicUsize,
    query_cancel_registry: Arc<QueryCancelRegistry>,
    /// When set (from task-history tracing init), local/distributed query
    /// completion hooks emit `plan` child rows with metrics from the executed
    /// plan instead of re-running `EXPLAIN ANALYZE`. Default (unset) behaves
    /// as `TaskHistoryCapturedPlan::None`.
    plan_capture: OnceLock<query::plan_capture::PlanCaptureConfig>,
    /// Drasi forwarders for the runtime's own tables, from `runtime.drasi`.
    /// Installed before anything can write, ahead of the tables themselves —
    /// the forwarders resolve a table's key lazily from the constraints handed
    /// to them at write time, so the tables need not exist yet. Absent when
    /// unconfigured.
    pub(crate) drasi_forwarders: OnceLock<Arc<crate::drasi::internal::InternalForwarders>>,
    /// One permit per queued or running commit, shared by local and remote
    /// senders (see [`crate::staged_ingest`]).
    pub(crate) staged_commit_admission: Arc<tokio::sync::Semaphore>,

    /// Signalled after each completed streaming write; the cluster executor
    /// statistics reporter listens so scheduler-side stats (and the COUNT(*)
    /// folds derived from them) track publishes instead of a fixed interval.
    write_stats_notify: tokio::sync::Notify,

    pub(crate) accelerator_engine_registry: Arc<AcceleratorEngineRegistry>,
    pub(crate) accelerator_engine: Option<Arc<dyn data_accelerator_api::DataAccelerator>>,
    /// Requests to reopen a dataset or view when its writer changes.
    writer_role_changes: tokio::sync::mpsc::UnboundedSender<WriterRoleChange>,
    writer_role_changes_rx:
        parking_lot::Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<WriterRoleChange>>>,
    // Controls the parallelism of accelerated table refreshes
    acceleration_refresh_semaphore: Option<Arc<Semaphore>>,
    // Bounds concurrently-executing query plans — ordinary queries + DDL/DML +
    // EXECUTE (not lightweight PREPARE/DEALLOCATE/SET) — i.e. query admission
    // control; `None` = unbounded. Sized from `runtime.query.max_concurrent_queries`.
    query_admission_semaphore: Option<Arc<Semaphore>>,
    // Permits in `query_admission_semaphore`; `None` when admission is unbounded.
    query_admission_limit: Option<usize>,
    pub(crate) task_history_enabled: bool,
    /// Which failed queries are logged; `runtime.query.log_errors`.
    pub(crate) query_error_logging: QueryErrorLogging,
    /// Whether a query's output preview is recorded: task history is enabled and the
    /// `captured_output` column of `runtime.task_history` is not `none`. When nothing
    /// records it, queries do not build it.
    pub(crate) task_history_captured_output: bool,
    // Dedicated runtime for CPU-bound DataFusion queries
    cpu_runtime: OnceLock<ManagedTokioRuntime>,
    ingest_runtime: OnceLock<ManagedTokioRuntime>,
    // Dedicated runtime for queries that read a bounded set of rows by primary key
    // (`point_lookup::is_bounded_key_lookup`), so a lookup does not queue behind
    // analytical work on `cpu_runtime`.
    interactive_runtime: OnceLock<ManagedTokioRuntime>,
    // Dedicated runtime for CPU-bound DataFusion acceleration for dataset acceleration refresh tasks
    refresh_runtime: OnceLock<ManagedTokioRuntime>,
    // Dedicated, DEFAULT-priority (nice 0) runtime for the CDC changes-apply loop
    // (refresh_mode: changes). Split from `refresh_runtime` (low-priority, nice 10,
    // which also runs bulk full/append refresh reads) so the freshness-critical apply
    // isn't scheduler-deprioritized on an oversubscribed host.
    cdc_apply_runtime: OnceLock<ManagedTokioRuntime>,
    // Dedicated runtime for background Cayenne compaction (size-tiered protected-snapshot
    // merge + full snapshot rewrite). Isolated from the query and refresh runtimes so the
    // CPU-heavy rewrite can't steal worker threads from queries or CDC ingest.
    compaction_runtime: OnceLock<ManagedTokioRuntime>,
    // Dedicated DataFusion environment for compaction whose memory pool is a separate
    // budget carved from the query memory limit (sized in the builder). `Some` only when
    // Cayenne acceleration is configured and dedicated thread pools are enabled; compaction
    // executes against it so its memory is accounted separately and cannot starve queries.
    compaction_runtime_env: Option<Arc<RuntimeEnv>>,
    // The session context internal tables (`runtime.task_history`, `runtime.metrics`)
    // are created with, built on first use by `internal_table_context`.
    internal_table_ctx: OnceLock<Arc<SessionContext>>,
    // Size in bytes of the carved compaction memory pool, retained for the
    // startup confirmation log + the `cayenne_compaction_memory_pool_bytes` gauge.
    compaction_memory_bytes: Option<u64>,
    // Query memory pool size in bytes (the `GreedyMemoryPool` limit after the
    // compaction carve), retained so the off-pool Cayenne in-memory CDC tier
    // budget can be coordinated against it and so the dynamic re-partition sampler
    // knows the pool's ceiling.
    query_memory_pool_bytes: u64,
    // Coordinated aggregate byte budget for the off-pool Cayenne in-memory CDC
    // tier, sized in the builder so query_pool + compaction + tier + headroom ≤
    // host (the cross-subsystem coordination that prevents the SF1000 process
    // OOM). `Some` only when some configured table can actually reach that tier
    // (the small-write refresh profile); installed in
    // `install_cayenne_global_budgets`.
    mem_tier_budget_bytes: Option<u64>,
    // What the pod's Cayenne accelerations demand of the host, classified from the
    // Spicepod in the Runtime builder. Retained so `spiced` can decide which
    // dedicated thread pools are worth bringing up without re-reading the app.
    cayenne_workload: runtime_acceleration::CayenneWorkload,
    // Cgroup-aware total memory, captured once at build time. `get_total_memory`
    // rebuilds a sysinfo System on every call, so the budget installers read this
    // rather than re-probing.
    total_memory: u64,
    pub(crate) io_runtime: Handle,
    metrics: Option<Metrics>,
    resource_monitor: Option<crate::resource_monitor::ResourceMonitor>,

    pub temp_directory: Option<String>,
    pub cluster_config: Arc<ResolvedClusterConfig>,
    /// The `--role` this runtime started with.
    role: crate::config::Role,
    pub scheduler_server: RwLock<Option<Arc<SchedulerServer<LogicalPlanNode, PhysicalPlanNode>>>>,
    pub executor: RwLock<Option<Arc<Executor>>>,
    /// Registry of connected executor control streams for `PollNow` broadcasts.
    /// Only used in scheduler mode.
    pub executor_stream_registry: RwLock<Option<ExecutorControlStreamRegistry>>,
    /// Partition service for discovering/assigning partitions (scheduler mode only).
    pub(crate) partition_service: Option<Arc<PartitionService>>,
    /// Tracks executor `PartitionsLoaded` acks so dataset readiness on the
    /// scheduler reflects actual data availability on executors. Only set
    /// in scheduler mode.
    pub(crate) partition_load_tracker: Option<Arc<runtime_cluster::PartitionLoadTracker>>,
    pub(crate) cayenne_ddl_handler: Option<Arc<dyn datafusion_ddl::CatalogDdlHandler>>,
}

impl std::fmt::Debug for DataFusion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataFusion")
            .field("runtime_status", &self.runtime_status)
            .field("data_writers", &self.data_writers)
            .field("writable_catalogs", &self.writable_catalogs)
            .field("accelerated_tables", &self.accelerated_tables)
            .field("caching", &self.caching)
            .finish_non_exhaustive()
    }
}

impl DataFusion {
    /// Lets object-store URL tables borrow credentials from the datasets `datasets` lists.
    pub(crate) fn set_url_table_datasets(
        &self,
        datasets: Arc<dyn runtime_datafusion::url_table::UrlTableDatasets>,
    ) {
        if let Some(factory) = &self.url_table_factory {
            factory.with_datasets(datasets);
        }
    }

    #[must_use]
    pub fn builder(
        status: Arc<status::RuntimeStatus>,
        accelerator_engine_registry: Arc<AcceleratorEngineRegistry>,
        io_runtime: Handle,
    ) -> DataFusionBuilder {
        DataFusionBuilder::new(status, accelerator_engine_registry, io_runtime)
    }

    #[must_use]
    pub fn runtime_status(&self) -> Arc<status::RuntimeStatus> {
        Arc::clone(&self.runtime_status)
    }

    #[must_use]
    pub fn caching(&self) -> Arc<Caching> {
        Arc::clone(&self.caching)
    }

    pub(crate) async fn accelerated_table_names(&self) -> Vec<TableReference> {
        self.accelerated_tables
            .read()
            .await
            .iter()
            .cloned()
            .collect()
    }

    #[must_use]
    pub fn data_update_broadcaster(&self) -> DataUpdateBroadcaster {
        self.data_update_broadcaster.clone()
    }

    #[must_use]
    pub(crate) fn normalize_table_reference(
        &self,
        table_reference: TableReference,
    ) -> TableReference {
        // NOTE: this uses synchronous `table_exist` checks on schema providers. These
        // checks are expected to be in-memory lookups in current catalog implementations.
        match table_reference {
            TableReference::Full { .. } => table_reference,
            TableReference::Partial { schema, table } => {
                let matching_catalogs = self
                    .ctx
                    .catalog_names()
                    .into_iter()
                    .filter(|catalog_name| {
                        self.ctx
                            .catalog(catalog_name)
                            .and_then(|catalog| catalog.schema(schema.as_ref()))
                            .is_some_and(|schema_provider| {
                                schema_provider.table_exist(table.as_ref())
                                    || self.is_catalog_writable(catalog_name)
                            })
                    })
                    .collect::<Vec<_>>();

                if matching_catalogs.len() == 1 {
                    return TableReference::full(
                        matching_catalogs[0].clone(),
                        schema.to_string(),
                        table.to_string(),
                    );
                }

                TableReference::partial(schema, table)
            }
            TableReference::Bare { table } => {
                let table_name = table.to_string();
                let matching_tables =
                    self.ctx
                        .catalog_names()
                        .into_iter()
                        .flat_map(|catalog_name| {
                            let table_name_for_catalog = table_name.clone();
                            self.ctx
                                .catalog(&catalog_name)
                                .into_iter()
                                .flat_map(move |catalog| {
                                    let catalog_name = catalog_name.clone();
                                    let table_name = table_name_for_catalog.clone();
                                    catalog.schema_names().into_iter().filter_map(
                                        move |schema_name| {
                                            let table_name = table_name.clone();
                                            catalog
                                                .schema(&schema_name)
                                                .filter(|schema_provider| {
                                                    schema_provider.table_exist(table_name.as_str())
                                                })
                                                .map(|_| {
                                                    (catalog_name.clone(), schema_name, table_name)
                                                })
                                        },
                                    )
                                })
                        })
                        .collect::<Vec<_>>();

                if matching_tables.len() == 1 {
                    let (catalog, schema, table_name) = matching_tables[0].clone();
                    return TableReference::full(catalog, schema, table_name);
                }

                TableReference::bare(table_name)
            }
        }
    }

    #[must_use]
    fn schema(&self, schema_name: &str) -> Option<Arc<dyn SchemaProvider>> {
        if let Some(catalog) = self.ctx.catalog(SPICE_DEFAULT_CATALOG) {
            return catalog.schema(schema_name);
        }

        None
    }

    /// Taken once, by the runtime that handles writer-role changes.
    pub(crate) fn take_writer_role_changes(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<WriterRoleChange>> {
        self.writer_role_changes_rx.lock().take()
    }

    /// What the tables ask for their reload with.
    #[cfg(test)]
    pub(crate) fn writer_role_changes(
        &self,
    ) -> tokio::sync::mpsc::UnboundedSender<WriterRoleChange> {
        self.writer_role_changes.clone()
    }

    pub fn accelerator_engine_registry(&self) -> Arc<AcceleratorEngineRegistry> {
        Arc::clone(&self.accelerator_engine_registry)
    }

    /// Declare that `dataset_name`'s table provider belongs to `placement`
    /// rather than the default catalog (see [`DatasetPlacement`]).
    ///
    /// Must be called before the dataset is loaded. Registering the placement up
    /// front — rather than moving the provider afterwards — is what keeps the
    /// dataset from ever being briefly queryable as `spice.data.<name>`.
    pub fn set_dataset_placement(
        &self,
        dataset_name: &TableReference,
        placement: Arc<dyn DatasetPlacement>,
    ) {
        self.dataset_placements
            .insert(dataset_name.to_string(), placement);
    }

    /// Install a freshly built table provider wherever the dataset belongs: its
    /// declared [`DatasetPlacement`] if it has one, otherwise the default
    /// catalog.
    fn install_table_provider(
        &self,
        name: &TableReference,
        provider: Arc<dyn TableProvider>,
    ) -> Result<()> {
        if let Some(placement) = self.dataset_placements.get(&name.to_string()) {
            return placement.install(name, provider);
        }
        self.ctx
            .register_table(name.clone(), provider)
            .map_err(find_datafusion_root)
            .context(UnableToRegisterTableToDataFusionSnafu)?;
        Ok(())
    }

    /// The query-admission semaphore when `runtime.query.max_concurrent_queries`
    /// is set; `None` means unbounded (no admission gating). Mirrors
    /// `acceleration_refresh_semaphore` for the read/query side.
    pub(crate) fn query_admission_semaphore(&self) -> Option<Arc<Semaphore>> {
        self.query_admission_semaphore.clone()
    }

    /// The number of permits in the query-admission semaphore; `None` when
    /// admission is unbounded.
    pub(crate) fn query_admission_limit(&self) -> Option<usize> {
        self.query_admission_limit
    }

    #[must_use]
    pub fn query_cancel_registry(&self) -> Arc<QueryCancelRegistry> {
        Arc::clone(&self.query_cancel_registry)
    }

    /// Install plan-capture config used by local/distributed query completion
    /// hooks. Idempotent-tolerant: a second call is ignored with a warning.
    pub fn set_plan_capture_config(&self, cfg: query::plan_capture::PlanCaptureConfig) {
        if self.plan_capture.set(cfg).is_err() {
            tracing::warn!(
                "plan_capture config already set on DataFusion; ignoring duplicate set_plan_capture_config"
            );
        }
    }

    #[must_use]
    pub(crate) fn plan_capture_config(&self) -> Option<&query::plan_capture::PlanCaptureConfig> {
        self.plan_capture.get()
    }

    /// Install the Drasi forwarders for the runtime's own tables. Idempotent-
    /// tolerant: a second call is ignored with a warning.
    pub(crate) fn set_drasi_forwarders(
        &self,
        forwarders: Arc<crate::drasi::internal::InternalForwarders>,
    ) {
        if self.drasi_forwarders.set(forwarders).is_err() {
            tracing::warn!(
                "Drasi forwarders already set on DataFusion; ignoring duplicate set_drasi_forwarders"
            );
        }
    }

    pub async fn get_table(
        &self,
        table_reference: &TableReference,
    ) -> Option<Arc<dyn TableProvider>> {
        let catalog_provider = self.resolve_catalog_provider(table_reference)?;

        let schema_provider = Self::resolve_schema_provider(&catalog_provider, table_reference)?;

        schema_provider
            .table(table_reference.table())
            .await
            .ok()
            .flatten()
    }

    /// Returns the `TableProvider` for the given `TableReference` synchronously.
    ///
    /// This method may return `None` if the table is registered from a catalog provider that doesn't support synchronous table access.
    /// All tables registered in the default catalog (i.e. `spice`) are available synchronously.
    /// Catalog implementations that use `SpiceSchemaProvider` objects are also available synchronously.
    pub fn get_table_sync(
        &self,
        table_reference: &TableReference,
    ) -> Option<Arc<dyn TableProvider>> {
        let catalog_provider = self.resolve_catalog_provider(table_reference)?;

        let schema_provider = Self::resolve_schema_provider(&catalog_provider, table_reference)?;

        // Centralized synchronous resolution: handles every schema-provider type
        // that caches its tables (`SpiceSchemaProvider`, the Iceberg catalog's
        // `IcebergSchemaProvider`, …). See `sync_table` for how to extend it to
        // another catalog.
        runtime_execution_plans::sync_table::resolve_table_sync(
            schema_provider.as_ref(),
            table_reference.table(),
        )
    }

    /// Captures the identity of a provider at the moment it is registered.
    ///
    /// The guarantee is that this never consults the registry: it takes the very
    /// `Arc` handed to `register_table`, so whether another worker replaces that
    /// registration in the meantime does not change which table the identity is
    /// about. Re-resolving the name instead can only see whatever is registered
    /// by the time it looks, which is how a replacement gets captured as the
    /// thing the action was started for — and then compares equal to itself. A
    /// replacement is still reported, but by the comparison after the wait,
    /// which is where it belongs.
    #[must_use]
    pub fn table_instance_as_registered(
        table: TableReference,
        provider: &Arc<dyn TableProvider>,
    ) -> TableInstance {
        TableInstance {
            table,
            provider: Some(Arc::downgrade(provider)),
        }
    }

    /// Captures the table instance registered under `table_reference` right now,
    /// so an action decided before an `.await` can tell, once it resumes,
    /// whether it is still about the same table.
    ///
    /// Pair with [`DataFusion::await_refresh_completion`], which re-resolves it
    /// once the refresh the action waits on has landed.
    #[must_use]
    pub async fn capture_table_instance(&self, table_reference: &TableReference) -> TableInstance {
        TableInstance {
            table: table_reference.clone(),
            provider: self
                .get_table(table_reference)
                .await
                .as_ref()
                .map(Arc::downgrade),
        }
    }

    /// Waits for `waiter`, then reports whether the action it gates may still be
    /// applied to `instance`'s table.
    ///
    /// A deferred action has two questions to ask and this answers both, so a
    /// caller cannot answer the first and forget the second. `Abandoned` alone is
    /// not enough: it reports only a drop that happens *before* any completion
    /// was recorded, while a completion recorded and *then* invalidated by a
    /// removal or a rebuild still reads as answered. A terminal failure is
    /// reported as [`DeferredRefreshOutcome::Failed`] so a one-shot load error
    /// cannot be mistaken for a successful refresh.
    ///
    /// A `None` waiter is a caller with nothing to wait for; the table is still
    /// re-resolved, since it may have gone in the meantime.
    #[must_use]
    pub async fn await_refresh_completion(
        &self,
        instance: TableInstance,
        waiter: Option<RefreshCompletionWaiter>,
    ) -> DeferredRefreshOutcome {
        if let Some(waiter) = waiter {
            match waiter.wait().await {
                RefreshCompletionOutcome::Abandoned => {
                    return DeferredRefreshOutcome::Abandoned;
                }
                RefreshCompletionOutcome::TerminalFailure => {
                    return DeferredRefreshOutcome::Failed;
                }
                RefreshCompletionOutcome::Answered => {}
            }
        }

        if self.table_instance_is_current(&instance).await {
            DeferredRefreshOutcome::Apply
        } else {
            DeferredRefreshOutcome::TableChanged
        }
    }

    /// Whether `instance` still names the table registered under its name.
    ///
    /// `false` once that table has been removed, and equally once it has been
    /// removed and re-registered: a rebuild resolves to a new provider, so an
    /// action captured against the old one is about a table that is no longer
    /// there.
    #[must_use]
    pub(crate) async fn table_instance_is_current(&self, instance: &TableInstance) -> bool {
        let Some(captured) = instance.provider.as_ref() else {
            // Nothing resolved under the name when the instance was captured, so
            // there is no identity to compare against; the most the registry can
            // still answer is whether the name is registered at all.
            return self.table_exists(&instance.table);
        };

        let Some(captured) = captured.upgrade() else {
            // The captured table has been dropped outright, so nothing
            // registered under the name now can be it.
            return false;
        };

        self.get_table(&instance.table)
            .await
            .is_some_and(|current| Arc::ptr_eq(&captured, &current))
    }

    /// Register a table with its [`SchemaProvider`] if it exists and marks it as writable.
    ///
    /// This method is generally used for tables that are created by the Spice runtime.
    pub fn register_table_as_writable_and_with_schema(
        &self,
        table_name: TableReference,
        table: Arc<dyn datafusion::datasource::TableProvider>,
    ) -> Result<()> {
        if let Some(schema) = table_name.schema()
            && let Some(eval_schema) = self.schema(schema)
        {
            eval_schema
                .register_table(table_name.table().to_string(), table)
                .map_err(find_datafusion_root)
                .context(UnableToRegisterTableToDataFusionSchemaSnafu {
                    schema: SPICE_EVAL_SCHEMA,
                })?;
        }

        self.data_writers
            .write()
            .map_err(|_| Error::UnableToLockDataWriters {})?
            .insert(table_name);

        Ok(())
    }

    pub async fn register_catalog(
        &self,
        name: &str,
        access: &AccessMode,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Result<()> {
        if let Some(deferred_catalog) = catalog.downcast_ref::<DeferredCatalogProvider>() {
            // A deferred catalog gets its access when it loads.
            self.restrict_catalog_access(name, &AccessMode::Read)?;
            self.deferred_catalogs
                .write()
                .await
                .insert(name.to_string(), Arc::new(deferred_catalog.clone()));
        } else {
            let catalog_to_register = if name == SPICE_DEFAULT_CATALOG {
                // When overriding the default catalog, preserve internal schemas
                self.compose_with_internal_schemas(catalog)
            } else {
                catalog
            };

            self.remove_deferred_catalog(name).await;
            self.ctx.register_catalog(name, catalog_to_register);
            self.set_catalog_access(name, access)?;
        }

        Ok(())
    }

    /// When an external catalog replaces the default `spice` catalog, extract the
    /// internal schemas (`runtime`, `metadata`, `eval`, `scp`) from the current
    /// default catalog and wrap the external catalog in a [`ComposedCatalogProvider`]
    /// that preserves those internal schemas.
    fn compose_with_internal_schemas(
        &self,
        external: Arc<dyn CatalogProvider>,
    ) -> Arc<dyn CatalogProvider> {
        use composed_catalog::ComposedCatalogProvider;
        use std::collections::HashMap;

        let internal_schema_names = [
            SPICE_RUNTIME_SCHEMA,
            SPICE_METADATA_SCHEMA,
            SPICE_SCP_SCHEMA,
            #[cfg(feature = "models")]
            SPICE_EVAL_SCHEMA,
        ];

        let mut internal_schemas: HashMap<String, Arc<dyn datafusion::catalog::SchemaProvider>> =
            HashMap::new();

        if let Some(current_catalog) = self.ctx.catalog(SPICE_DEFAULT_CATALOG) {
            for schema_name in &internal_schema_names {
                if let Some(schema) = current_catalog.schema(schema_name) {
                    internal_schemas.insert((*schema_name).to_string(), schema);
                }
            }
        }

        Arc::new(ComposedCatalogProvider::new(external, internal_schemas))
    }

    /// Returns a waiter for the dataset's initial load when the table has one to
    /// report, so the caller can act on it however late it asks.
    pub async fn register_table(
        &self,
        dataset: Arc<Dataset>,
        table: Table,
    ) -> Result<Option<RefreshCompletionWaiter>> {
        ensure_schema_exists(&self.ctx, SPICE_DEFAULT_CATALOG, &dataset.name)?;

        let dataset_access_mode = dataset.access();
        let dataset_table_ref = dataset.name.clone();

        // An append refresh can finish as soon as the acceleration starts.
        // A file-backed OTLP dataset can still have acknowledged records in
        // its log at that point. Publish readiness only after replay.
        let recovery = (matches!(&table, Table::Accelerated { .. })
            && dataset.is_file_accelerated()
            && crate::dataconnector::sink::stores_of(&dataset)
                .is_some_and(|store| crate::otlp_staging::logged(store.signal)))
        .then(|| {
            self.runtime_status
                .begin_dataset_recovery(&dataset_table_ref)
        });

        if recovery.is_none() {
            self.runtime_status
                .clear_dataset_recovery(&dataset_table_ref);
        }

        let mut ready_after_replay = false;
        let is_ready = match table {
            Table::Accelerated {
                source,
                federated_read_table,
                accelerated_table,
                secrets,
                bootstrap_status,
                initial_partition_filters,
            } => {
                if let Some(accelerated_table) = accelerated_table {
                    tracing::debug!(
                        "Registering dataset {} with preloaded accelerated table",
                        dataset.name
                    );
                    let (notifier, _permit) = self
                        .install_prepared_acceleration(
                            &dataset,
                            Some(source),
                            *accelerated_table,
                            false,
                        )
                        .await?;
                    // A file acceleration is only swapped for a prepared table that reopens the
                    // same committed state, as after a change of writer.
                    if let Some(recovery) = &recovery {
                        ready_after_replay = self
                            .replay_ingest_log(&dataset_table_ref, recovery, true)
                            .await?;
                    }
                    notifier
                } else if let Some(sink) = source.as_any().downcast_ref::<SinkConnector>()
                    && !crate::dataconnector::sink::registers_from_acceleration(
                        dataset.acceleration.as_ref(),
                        sink,
                    )
                {
                    let stores = sink.stores();
                    let bootstrap_lease = bootstrap_status.borrow(&dataset_table_ref)?;
                    let _permit = if bootstrap_lease.is_none() {
                        Some(self.drained_generation(&dataset_table_ref).await?)
                    } else {
                        None
                    };
                    if dataset_access_mode.allows_write() {
                        self.mark_dataset_writable(&dataset_table_ref)?;
                    }
                    // Only park a sink that needs its first write to supply the schema.
                    // Known schemas register immediately, like other accelerations.
                    self.runtime_status
                        .update_dataset(&dataset_table_ref, status::ComponentStatus::Ready);
                    let slot = Arc::new(Mutex::new(Some(PendingSinkRegistration {
                        dataset: Arc::clone(&dataset),
                        secrets: Arc::clone(&secrets),
                        stores,
                    })));
                    self.pending_sink_tables
                        .write()
                        .await
                        .insert(dataset_table_ref.clone(), Arc::clone(&slot));
                    // An instance that serves an acceleration shared through a location
                    // another instance writes never writes it itself, so no write here
                    // ends the wait: the dataset is reloaded once the writer records it.
                    if matches!(
                        crate::dataaccelerator::spice_sys::shared_location_id(&dataset).await,
                        Ok(Some(_))
                    ) {
                        self.io_runtime.spawn(reload_when_shared_sink_is_recorded(
                            Arc::downgrade(&slot),
                            self.writer_role_changes.clone(),
                        ));
                    }
                    None
                } else {
                    // Hold the installed generation through ingest-log replay:
                    // the recovered position and its provider must have one owner.
                    let (notifier, _permit) = self
                        .register_accelerated_table_with_generation(
                            dataset,
                            source,
                            federated_read_table,
                            secrets,
                            bootstrap_status,
                            initial_partition_filters,
                            None,
                            None,
                        )
                        .await?;
                    if let Some(recovery) = &recovery {
                        ready_after_replay = self
                            .replay_ingest_log(&dataset_table_ref, recovery, false)
                            .await?;
                    }
                    notifier
                }
            }
            Table::Federated {
                data_connector,
                federated_read_table,
                generation,
            } => {
                let _permit = match generation {
                    FederatedGeneration::Drain => {
                        Some(self.drained_generation(&dataset_table_ref).await?)
                    }
                    FederatedGeneration::SnapshotRestore => None,
                };
                if let Some(deferred_connector) =
                    data_connector.as_any().downcast_ref::<DeferredConnector>()
                {
                    self.runtime_status
                        .update_dataset(&dataset_table_ref, status::ComponentStatus::Ready);

                    self.deferred_tables.write().await.insert(
                        dataset.name.to_string(),
                        DeferredTableRegistration {
                            dataset: Arc::clone(&dataset),
                            connector: deferred_connector.source(),
                        },
                    );
                } else {
                    self.register_federated_table(&dataset, data_connector, federated_read_table)
                        .await?;
                }

                if dataset_access_mode.allows_write() {
                    self.mark_dataset_writable(&dataset_table_ref)?;
                }
                None
            }
        };

        if let Some(recovery) = recovery {
            if ready_after_replay {
                recovery.finish_ready(error::unrecovered_ingest_log_message(
                    &dataset_table_ref.to_string(),
                ));
            } else {
                recovery.finish();
            }
        }

        // A dataset that stores profiles counts the samples written to it from here, at 0:
        // its table is registered and takes writes, and none is written yet. A dataset
        // that failed to load has no count. This is the lookup an export finds it by; what
        // the table stores is read first, so a dataset that stores no profiles is not
        // looked for among the tables that take writes.
        if self
            .get_table_sync(&dataset_table_ref)
            .and_then(|provider| crate::otlp_datasets::connector_store(&provider))
            .is_some_and(|store| store.signal == crate::otlp_datasets::OtlpSignal::Profiles)
            && self.is_writable(&dataset_table_ref)
        {
            crate::opentelemetry_profiles::publish_no_samples_written(&dataset_table_ref);
        }

        Ok(is_ready)
    }

    fn dataset_read_replica(&self, name: &TableReference) -> Option<Arc<str>> {
        if self.state_location_check.get().is_none_or(|check| {
            matches!(
                check.role(),
                Some(runtime_state_location::StateLocationRole::Writer)
            )
        }) {
            return None;
        }
        // A pending check can finish and publish a replica before this lookup.
        self.runtime_status.dataset_read_replica(name)
    }

    /// Check for a replicated acceleration before any write routing or buffering.
    pub(crate) fn refuse_read_replica_write(&self, name: &TableReference) -> Result<()> {
        if let Some(recorded_address) = self.dataset_read_replica(name) {
            return Err(Error::WriteOnReadReplica {
                dataset: name.to_string(),
                recorded_address,
            });
        }
        Ok(())
    }

    fn refuse_read_replica_refresh(&self, name: &TableReference) -> Result<()> {
        if let Some(recorded_address) = self.dataset_read_replica(name) {
            return Err(Error::RefreshOnReadReplica {
                dataset: name.to_string(),
                recorded_address,
            });
        }
        Ok(())
    }

    /// Whether the table `table_reference` names takes writes. Names are compared once each
    /// is resolved against the default catalog and schema, so `t`, `public.t` and
    /// `spice.public.t` name one table and `audit.t` names another: a table is never
    /// writable because one of the same name in another schema is.
    #[must_use]
    pub fn is_writable(&self, table_reference: &TableReference) -> bool {
        let asked = resolved_parts(table_reference);
        self.data_writers
            .read()
            .is_ok_and(|writers| writers.iter().any(|name| resolved_parts(name) == asked))
    }

    #[must_use]
    pub fn is_catalog_writable(&self, catalog_name: &str) -> bool {
        if let Ok(writable_catalogs) = self.writable_catalogs.read() {
            writable_catalogs.contains(catalog_name)
        } else {
            false
        }
    }

    /// Check if a table reference belongs to a writable catalog.
    /// Handles both explicit catalog names and bare names (defaults to `SPICE_DEFAULT_CATALOG`).
    #[must_use]
    pub fn is_path_catalog_writable(&self, table_reference: &TableReference) -> bool {
        let catalog = table_reference.catalog().unwrap_or(SPICE_DEFAULT_CATALOG);
        self.is_catalog_writable(catalog)
    }

    pub fn mark_catalog_writable(&self, catalog_name: &str) -> Result<()> {
        self.writable_catalogs
            .write()
            .map_err(|_| Error::UnableToLockWritableCatalogs {})?
            .insert(catalog_name.to_string());
        Ok(())
    }

    /// The `--role` this runtime started with.
    #[must_use]
    pub fn role(&self) -> crate::config::Role {
        self.role
    }

    /// Returns true if the catalog allows DDL operations (CREATE TABLE, DROP TABLE, etc.).
    #[must_use]
    pub fn is_catalog_ddl_enabled(&self, catalog_name: &str) -> bool {
        if let Ok(ddl_catalogs) = self.ddl_enabled_catalogs.read() {
            ddl_catalogs.contains(catalog_name)
        } else {
            false
        }
    }

    /// Marks a catalog as DDL-enabled, allowing CREATE TABLE, DROP TABLE, etc. operations.
    pub fn mark_catalog_ddl_enabled(&self, catalog_name: &str) -> Result<()> {
        tracing::warn!(
            "Access mode 'read_write_create' is enabled for catalog {catalog_name}. DDL operations are allowed. This feature is currently in preview."
        );
        self.ddl_enabled_catalogs
            .write()
            .map_err(|_| Error::UnableToLockDdlEnabledCatalogs {})?
            .insert(catalog_name.to_string());
        self.writable_catalogs
            .write()
            .map_err(|_| Error::UnableToLockWritableCatalogs {})?
            .insert(catalog_name.to_string());
        Ok(())
    }

    /// Makes a registered catalog writable, DDL-enabled or neither, as `access` allows,
    /// replacing the access an earlier registration under the same name allowed.
    pub fn set_catalog_access(&self, catalog_name: &str, access: &AccessMode) -> Result<()> {
        self.restrict_catalog_access(catalog_name, access)?;
        if access.allows_ddl() {
            self.mark_catalog_ddl_enabled(catalog_name)
        } else if access.allows_write() {
            self.mark_catalog_writable(catalog_name)
        } else {
            Ok(())
        }
    }

    /// Withdraws the write and DDL access that `access` does not allow from a catalog.
    pub fn restrict_catalog_access(&self, catalog_name: &str, access: &AccessMode) -> Result<()> {
        if !access.allows_ddl() {
            self.ddl_enabled_catalogs
                .write()
                .map_err(|_| Error::UnableToLockDdlEnabledCatalogs {})?
                .remove(catalog_name);
        }
        if !access.allows_write() {
            self.writable_catalogs
                .write()
                .map_err(|_| Error::UnableToLockWritableCatalogs {})?
                .remove(catalog_name);
        }
        Ok(())
    }

    /// Returns a reference to the shared DDL extension store.
    ///
    /// Used by the query execution path to insert extensions extracted from
    /// `CREATE TABLE` statements (e.g. `WITH (acceleration.*, dataset.*)` or
    /// `PARTITION BY`), which are then consumed by catalog-specific analyzer rules.
    #[must_use]
    pub fn ddl_extension_store(&self) -> &datafusion_ddl::SharedDdlExtensionStore {
        &self.ddl_extension_store
    }

    /// Returns the shared weak self-reference holder.
    ///
    /// The extension planner uses this to obtain a `Weak<DataFusion>` for physical plans.
    #[must_use]
    pub fn datafusion_ref(&self) -> &iceberg_ddl::SharedDataFusionRef {
        &self.datafusion_ref
    }

    /// Populate the shared weak self-reference. Must be called once after
    /// wrapping `DataFusion` in `Arc`.
    pub fn set_self_ref(self: &Arc<Self>) {
        let _ = self.datafusion_ref.set(Arc::downgrade(self));
    }

    /// Replays the ingest log of `table`, when it is an OTLP dataset that keeps one
    /// ([`crate::otlp_staging::replay_ingest_log`]).
    async fn replay_ingest_log(
        &self,
        table: &TableReference,
        recovery: &status::DatasetRecovery<'_>,
        writer_changed: bool,
    ) -> Result<bool> {
        // A planner may have copied the old provider before publication
        // and still be preparing its cache entry. Advance the generation
        // even when opening the new log fails.
        self.clear_cached_plans().await;
        // Registration retries transient failures. An unsuccessful attempt must
        // drop its readiness guard unfinished, even if the refresh is complete.
        let df = self
            .datafusion_ref
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| Error::UnableToRegisterTableToDataFusion {
                source: DataFusionError::Execution(format!(
                    "Cannot replay the ingest log of dataset '{table}' without its runtime"
                )),
            })?;
        let replay = crate::otlp_staging::replay_ingest_log(&df, table, writer_changed)
            .await
            .map_err(|cause| Error::UnableToRegisterTableToDataFusion {
                source: DataFusionError::Execution(cause),
            });
        if let Err(error) = &replay {
            recovery.record_failed_replay(&error.to_string());
        }
        replay
    }

    pub fn mark_dataset_writable(&self, dataset_name: &TableReference) -> Result<()> {
        self.data_writers
            .write()
            .map_err(|_| Error::UnableToLockDataWriters {})?
            .insert(dataset_name.clone());
        Ok(())
    }

    #[must_use]
    pub async fn is_accelerated(&self, table_reference: &TableReference) -> bool {
        self.accelerated_tables
            .read()
            .await
            .contains(table_reference)
    }

    /// Returns `true` if any DDL-enabled catalog is Cayenne-backed.
    fn has_cayenne_catalog(&self) -> bool {
        match self.ddl_enabled_catalogs.read() {
            Ok(cats) => cats.iter().any(|name| {
                self.ctx
                    .catalog(name)
                    .is_some_and(|c| cayenne_ddl::is_cayenne_catalog(c.as_ref()))
            }),
            Err(err) => {
                tracing::error!(
                    "Failed to acquire read lock for ddl_enabled_catalogs; \
                     assuming Cayenne-backed catalogs are present to avoid \
                     silently disabling distributed DELETE planning: {err}"
                );
                true
            }
        }
    }

    /// Returns `true` if the given table reference resolves to a Cayenne-backed catalog.
    #[must_use]
    pub fn is_cayenne_catalog(&self, table_reference: &TableReference) -> bool {
        let catalog_name = table_reference.catalog().unwrap_or(SPICE_DEFAULT_CATALOG);

        self.ctx
            .catalog(catalog_name)
            .is_some_and(|catalog| cayenne_ddl::is_cayenne_catalog(catalog.as_ref()))
    }

    /// Returns the partition expression string for a table by querying the catalog provider.
    ///
    /// Asks the accelerator engine for the partition expression its catalog recorded
    /// for the table in its persistent metadata store, and returns it as a SQL
    /// partition expression string.
    ///
    /// This function does not parse or validate the returned string into a `DataFusion`
    /// [`Expr`]; callers that require a parsed expression must perform that parsing
    /// themselves against the table's schema.
    ///
    /// When the catalog returns an auto-generated label like `"expr0"` (used for function
    /// partition expressions such as `bucket(3, c_nationkey)`), the original SQL expression
    /// string is resolved from [`TablePartitionMetadata`] stored in the partition manager.
    pub async fn get_table_partition_expr(
        &self,
        table_reference: &TableReference,
    ) -> Result<Option<String>, DataFusionError> {
        let catalog = self.resolve_catalog_provider(table_reference);
        resolve_table_partition_expr(
            self.accelerator_engine.as_deref(),
            catalog.as_deref(),
            self.executor_registry().map(Arc::as_ref),
            table_reference,
        )
        .await
    }

    /// Returns the partition expression string for a table using only a `SessionContext`
    /// and `ExecutorRegistry`, without requiring a full `DataFusion` reference.
    ///
    /// This is used by `DistributedCayenneInsertExec` which is constructed from the
    /// extension planner and only has access to the session context.
    pub async fn get_table_partition_expr_from_ctx(
        engine: Option<&dyn data_accelerator_api::DataAccelerator>,
        ctx: &datafusion::prelude::SessionContext,
        executor_registry: &ExecutorRegistry,
        table_reference: &TableReference,
    ) -> Result<Option<String>, DataFusionError> {
        let catalog_name = table_reference.catalog().unwrap_or(SPICE_DEFAULT_CATALOG);
        let catalog = ctx.catalog(catalog_name);
        let partition_expr = resolve_table_partition_expr(
            engine,
            catalog.as_deref(),
            Some(executor_registry),
            table_reference,
        )
        .await?
        .map(strip_outer_parens);

        Ok(partition_expr)
    }

    /// Parses a SQL expression string into a `DataFusion` `Expr`, using the schema of the given table reference for resolution.
    pub async fn sql_expr(
        &self,
        tbl: &TableReference,
        expr: &str,
    ) -> Result<Expr, DataFusionError> {
        let df_schema = self
            .get_table(tbl)
            .await
            .ok_or(DataFusionError::Plan(format!(
                "Table not found for SQL expression: {tbl}"
            )))?
            .schema()
            .try_into()?;

        self.ctx.parse_sql_expr(expr, &df_schema)
    }

    pub fn set_cpu_runtime(&self, handle: ManagedTokioRuntime) {
        if self.cpu_runtime.set(handle).is_err() {
            // Failure to set means this was already set - that shouldn't happen.
            tracing::error!(
                "Failed to set cpu tokio runtime on the Datafusion struct, this is an unexpected internal error"
            );
        }
    }

    #[must_use]
    pub fn cpu_runtime(&self) -> Option<&tokio::runtime::Handle> {
        self.cpu_runtime.get().map(ManagedTokioRuntime::handle)
    }

    /// Install the default-priority runtime for staged OTLP writes once at startup.
    pub fn set_ingest_runtime(&self, runtime: ManagedTokioRuntime) {
        let installed = self.ingest_runtime.set(runtime);
        debug_assert!(installed.is_ok(), "OTLP ingest runtime already set");
    }

    /// Staging and publishing share a pool. A pod without one uses the query
    /// pool, or the main runtime when dedicated pools are disabled.
    pub(crate) fn ingest_runtime(&self) -> &tokio::runtime::Handle {
        self.ingest_runtime
            .get()
            .map(ManagedTokioRuntime::handle)
            .or_else(|| self.cpu_runtime())
            .unwrap_or(&self.io_runtime)
    }

    /// Set the runtime that queries reading a bounded set of rows by primary key
    /// run on, apart from the analytical queries on [`Self::cpu_runtime`]. Used
    /// only while a CPU runtime is set too.
    pub fn set_interactive_runtime(&self, handle: ManagedTokioRuntime) {
        if self.interactive_runtime.set(handle).is_err() {
            // Failure to set means this was already set - that shouldn't happen.
            tracing::error!(
                "Failed to set interactive tokio runtime on the Datafusion struct, this is an unexpected internal error"
            );
        }
    }

    /// The runtime bounded key lookups run on; see [`Self::set_interactive_runtime`].
    #[must_use]
    pub fn interactive_runtime(&self) -> Option<&tokio::runtime::Handle> {
        self.interactive_runtime
            .get()
            .map(ManagedTokioRuntime::handle)
    }

    /// Set the dedicated refresh runtime for acceleration refresh workers.
    /// This runtime is isolated from the query runtime to prevent refresh workloads from impacting query latency.
    pub fn set_refresh_runtime(&self, handle: ManagedTokioRuntime) {
        if self.refresh_runtime.set(handle).is_err() {
            // Failure to set means this was already set - that shouldn't happen.
            tracing::error!(
                "Failed to set refresh tokio runtime on the Datafusion struct, this is an unexpected internal error"
            );
        }
    }

    /// Returns the dedicated refresh runtime for acceleration refresh workers.
    /// Falls back to `cpu_runtime()` if no dedicated refresh runtime is set.
    #[must_use]
    pub fn refresh_runtime(&self) -> Option<&tokio::runtime::Handle> {
        self.refresh_runtime
            .get()
            .map(ManagedTokioRuntime::handle)
            .or_else(|| self.cpu_runtime())
    }

    /// Set the dedicated, default-priority (nice 0) CDC changes-apply runtime.
    /// Isolated from the low-priority refresh runtime so the freshness-critical
    /// CDC apply loop is not scheduler-deprioritized under load.
    pub fn set_cdc_apply_runtime(&self, handle: ManagedTokioRuntime) {
        if self.cdc_apply_runtime.set(handle).is_err() {
            // Failure to set means this was already set - that shouldn't happen.
            tracing::error!(
                "Failed to set CDC-apply tokio runtime on the Datafusion struct, this is an unexpected internal error"
            );
        }
    }

    /// Returns the dedicated CDC changes-apply runtime. Falls back to the refresh
    /// runtime (which itself falls back to the cpu runtime) when unset.
    #[must_use]
    pub fn cdc_apply_runtime(&self) -> Option<&tokio::runtime::Handle> {
        self.cdc_apply_runtime
            .get()
            .map(ManagedTokioRuntime::handle)
            .or_else(|| self.refresh_runtime())
    }

    /// Install the process-global Cayenne budgets that are NOT tied to the
    /// compaction runtime, so they apply even to a pod that never brings one up
    /// (nothing it accelerates produces a file to compact).
    ///
    /// Kept separate from [`Self::set_compaction_runtime`] because these bound the
    /// WRITE path and the off-pool in-memory CDC tier, which a pod that never
    /// compacts exercises just as hard as a compacting one — folding them into the
    /// compaction setup would silently un-cap a fleet of simultaneously-refreshing
    /// tables, and leave a `mode: memory` pod's RAM tier unbounded.
    pub fn install_cayenne_global_budgets(&self) {
        let rt = self.ctx.runtime_env();
        if let Some(engine) = &self.accelerator_engine {
            engine.install_budgets(&data_accelerator_api::EngineBudgets {
                encode_budget: cpu_budget::cpu_budget().cayenne_encode_permits(),
                query_admission: self
                    .query_admission_semaphore
                    .as_ref()
                    .map(|semaphore| (Arc::clone(semaphore), semaphore.available_permits())),
                memory_budget: self.total_memory,
                pk_keyset_budget_bytes: self.total_memory / 16,
                mem_tier_budget_bytes: self.mem_tier_budget_bytes,
                query_memory_pool: Arc::clone(&rt.memory_pool),
                query_memory_pool_bytes: self.query_memory_pool_bytes,
                compaction_memory_bytes: self.compaction_memory_bytes,
                cayenne_configured: self.cayenne_workload.is_configured(),
            });
        }

        // The memory sampler runs for EVERY deployment, not just CDC ones. It owns
        // two jobs: publishing the pool/RSS gauges that explain an OOM (#12195), and
        // — only when an in-memory CDC tier budget exists — resizing that tier from
        // live pool usage. The gauges are the reason it is unconditional: they are
        // general memory observability, and a pod without a tier is no less likely
        // to OOM. `mem_tier_budget_bytes` is `None` for such a pod, which switches
        // off the resize half while leaving the gauges running.
        Self::spawn_mem_tier_repartition_sampler(
            &Handle::current(),
            Arc::downgrade(&rt.memory_pool),
            self.compaction_runtime_env
                .as_ref()
                .map(|env| Arc::downgrade(&env.memory_pool)),
            self.mem_tier_budget_bytes,
            self.total_memory,
            self.accelerator_engine.clone(),
        );
    }

    /// The session context internal tables (`runtime.task_history`, `runtime.metrics`)
    /// are created with: the query context's state over a runtime environment that
    /// shares its object stores, caches and disk manager but has a memory pool of its
    /// own. What an internal table holds resident, such as Cayenne's primary-key
    /// keyset, is charged there rather than to `runtime.query.memory_limit`, so the
    /// runtime's own bookkeeping never takes memory from user queries. Queries that
    /// read these tables still run under the query pool.
    pub fn internal_table_context(&self) -> Arc<SessionContext> {
        Arc::clone(self.internal_table_ctx.get_or_init(|| {
            let mut runtime_env = (*self.ctx.runtime_env()).clone();
            runtime_env.memory_pool =
                crate::internal_table::internal_table_memory_pool(self.total_memory);
            let state =
                datafusion::execution::session_state::SessionStateBuilder::new_from_existing(
                    self.ctx.state(),
                )
                .with_runtime_env(Arc::new(runtime_env))
                .build();
            Arc::new(SessionContext::new_with_state(state))
        }))
    }

    /// Set the dedicated compaction runtime for background Cayenne compaction
    /// (size-tiered protected-snapshot merge + full snapshot rewrite).
    ///
    /// Also injects the runtime's [`Handle`](tokio::runtime::Handle) into the
    /// Cayenne accelerator crate, so its background and post-write compaction
    /// tasks spawn here instead of on the ambient (refresh/query) runtime.
    /// Isolating compaction keeps the CPU-heavy snapshot rewrite off the
    /// latency-sensitive query and CDC paths while letting it use spare cores.
    pub fn set_compaction_runtime(&self, handle: ManagedTokioRuntime) {
        let tokio_handle = handle.handle().clone();
        if self.compaction_runtime.set(handle).is_err() {
            // Already set — e.g. a concurrent first-Cayenne-table registration
            // lost the race. Drop this redundant runtime WITHOUT injecting its
            // handle into Cayenne: Cayenne must reference the runtime we actually
            // retained, never one that is about to be dropped here.
            tracing::debug!("Dedicated compaction runtime already set; dropping the redundant one");
            return;
        }
        // Inject the dedicated runtime handle and the carved compaction memory
        // environment into the Cayenne accelerator crate, so background and
        // post-write compaction run isolated from queries and CDC on both CPU
        // (this runtime's threads) and memory (the carved pool).
        if let Some(engine) = &self.accelerator_engine {
            engine.set_compaction_runtime(tokio_handle, self.compaction_runtime_env.clone());
        }
        if let Some(bytes) = self.compaction_memory_bytes {
            // The compaction metrics (incl. the pool-size gauge) are registered by
            // the binary AFTER metrics init via
            // `telemetry::cayenne::register_compaction_metrics`. This runs before the
            // Prometheus meter exists, so emitting the gauge here would bind it to
            // the noop meter and it would never reach `/metrics`.
            tracing::info!(
                compaction_memory_bytes = bytes,
                "Dedicated Cayenne compaction runtime active (carved memory pool + low-priority worker threads)"
            );
        }
    }

    /// Periodically resize the global Cayenne in-memory CDC tier budget from live
    /// query + compaction memory-pool usage, so the off-pool tier and the query
    /// pool dynamically share host RAM within the coordinated envelope.
    ///
    /// The budget moves in `[floor, static_ceiling_bytes]` where `static_ceiling`
    /// is the Tier-1 coordinated cap (which already guarantees `query_pool +
    /// compaction + tier + headroom ≤ host`): as the query pool fills, the tier
    /// shrinks toward the floor (yielding RAM and, paired with the reactive spill,
    /// draining resident bytes); as the pool drains, the tier reclaims up to the
    /// ceiling. It NEVER exceeds the ceiling, so it cannot reintroduce the
    /// overcommit the static partition prevents. The task stops when the query pool
    /// is dropped (runtime teardown).
    fn spawn_mem_tier_repartition_sampler(
        handle: &tokio::runtime::Handle,
        query_pool: std::sync::Weak<dyn datafusion::execution::memory_pool::MemoryPool>,
        compaction_pool: Option<
            std::sync::Weak<dyn datafusion::execution::memory_pool::MemoryPool>,
        >,
        static_ceiling_bytes: Option<u64>,
        total_memory: u64,
        accelerator_engine: Option<Arc<dyn data_accelerator_api::DataAccelerator>>,
    ) {
        // Short enough to react to a query-pool spike ahead of the slower per-table
        // controller tick, long enough that the sampling overhead is negligible.
        const SAMPLE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);
        handle.spawn(async move {
            let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let Some(pool) = query_pool.upgrade() else {
                    break; // query ctx dropped (runtime teardown) — stop sampling
                };
                // Subtract the mem-tier pool mirror: that consumer is the tier
                // itself, already sized by the coordinated host envelope. Counting
                // it as "query usage" would double-penalize the tier on every tick.
                let pool_reserved = u64::try_from(pool.reserved()).unwrap_or(u64::MAX);
                let mem_tier_in_pool = u64::try_from(
                    accelerator_engine
                        .as_ref()
                        .and_then(|engine| engine.mem_tier_pool_account_bytes())
                        .unwrap_or(0),
                )
                .unwrap_or(0);
                let pool_used = pool_reserved.saturating_sub(mem_tier_in_pool);
                let compaction_used = compaction_pool
                    .as_ref()
                    .and_then(std::sync::Weak::upgrade)
                    .map_or(0, |p| u64::try_from(p.reserved()).unwrap_or(u64::MAX));
                // Same coordinated partition as the static install (one tested
                // definition of the no-overcommit invariant), but from LIVE pool
                // usage, and never above the static ceiling so it can't overcommit.
                // Only when a tier budget exists: a pod whose Cayenne tables are all
                // bulk-written has no tier to resize, but still needs the gauges
                // below — they are general memory observability, not CDC-specific.
                if let Some(ceiling) = static_ceiling_bytes {
                    let dynamic = builder::coordinated_mem_tier_budget(
                        total_memory,
                        pool_used,
                        compaction_used,
                    )
                    .min(ceiling);
                    if let Some(engine) = &accelerator_engine {
                        engine.update_mem_tier_total(dynamic);
                    }
                }
                // Publish what this loop already measures. These are the numbers
                // that reconcile budget against fact: pool gauges describe what
                // the accounting believes, the RSS gauge describes what the
                // kernel will OOM on, and the gap between them is the off-pool
                // memory that no budget covers - the quantity a recent OOM
                // investigation had to reconstruct from an external sampler.
                telemetry::cayenne::track_query_memory_pool_used_bytes(pool_used, &[]);
                telemetry::cayenne::track_compaction_memory_pool_used_bytes(compaction_used, &[]);
                // The RSS read touches the filesystem (procfs on Linux), so it
                // goes to the blocking pool rather than this worker thread. Once
                // per interval, off the critical path of every other task. The
                // anonymous/file split comes from the same read, so it costs only
                // the extra parse — and it is what makes the gap above readable:
                // the file-backed half is reclaimable page cache, not memory
                // anyone is accounting for wrongly.
                if let Ok(Some(resident)) =
                    tokio::task::spawn_blocking(crate::resource_monitor::process_resident_memory)
                        .await
                {
                    telemetry::track_process_resident_memory_bytes(resident.total, &[]);
                    // Only where the platform supplies it: a zeroed split would
                    // read as "this process holds no anonymous memory", which is
                    // the misattribution these two gauges exist to prevent.
                    if let Some(split) = resident.split {
                        telemetry::track_process_resident_split(split.anon, split.file, &[]);
                    }
                }
            }
        });
    }

    /// What the pod's Cayenne accelerations demand of the host (classified from the
    /// Spicepod at build time). `spiced` reads this to skip bringing up dedicated
    /// thread pools nothing in the pod can use.
    #[must_use]
    pub fn cayenne_workload(&self) -> runtime_acceleration::CayenneWorkload {
        self.cayenne_workload
    }

    /// Returns the dedicated compaction runtime, if one has been set.
    #[must_use]
    pub fn compaction_runtime(&self) -> Option<&tokio::runtime::Handle> {
        self.compaction_runtime
            .get()
            .map(ManagedTokioRuntime::handle)
    }

    /// Returns the dedicated compaction memory environment, if one was carved
    /// (Cayenne acceleration configured + dedicated thread pools enabled).
    #[must_use]
    pub fn compaction_runtime_env(&self) -> Option<&Arc<RuntimeEnv>> {
        self.compaction_runtime_env.as_ref()
    }

    /// Returns the size in bytes of the carved compaction memory pool, if one was
    /// carved. Used by the binary to register/publish the compaction pool-size
    /// metric after the Prometheus meter is installed.
    #[must_use]
    pub fn compaction_memory_pool_bytes(&self) -> Option<u64> {
        self.compaction_memory_bytes
    }

    async fn get_table_provider(
        &self,
        table_reference: &TableReference,
    ) -> Result<Arc<dyn TableProvider>> {
        let catalog_name = table_reference.catalog().unwrap_or(SPICE_DEFAULT_CATALOG);
        let table_name = table_reference.table();
        let schema_name = table_reference.schema().unwrap_or(SPICE_DEFAULT_SCHEMA);

        let catalog_provider =
            self.resolve_catalog_provider(table_reference)
                .context(CatalogMissingSnafu {
                    catalog: catalog_name.to_string(),
                })?;

        let schema_provider = Self::resolve_schema_provider(&catalog_provider, table_reference)
            .context(SchemaMissingSnafu {
                schema: schema_name.to_string(),
            })?;

        let table_provider = schema_provider
            .table(table_name)
            .await
            .map_err(find_datafusion_root)
            .context(UnableToGetTableSnafu)?
            .context(TableMissingSnafu {
                schema: schema_name.to_string(),
                table: table_name.to_string(),
            })?;

        Ok(table_provider)
    }

    /// Resolver hook used by `create_logical_plan` to ensure any
    /// `DatasetTableProvider` placeholders referenced by `statement`
    /// are initialized (and swapped to their real providers in the
    /// catalog) before logical planning runs federation analysis.
    ///
    /// Hot-path fast exit: a single `Acquire`-ordered atomic load on
    /// `pending_initializations_count` skips the
    /// `resolve_table_references` call when no datasets are pending.
    async fn resolve_pending_initializations_for_statement(
        &self,
        session: &SessionState,
        statement: &Statement,
    ) -> Result<(), DataFusionError> {
        if !self.has_pending_initializations() {
            return Ok(());
        }
        let table_refs = session.resolve_table_references(statement)?;
        self.resolve_pending_initializations(&table_refs).await
    }

    pub async fn load_deferred_dataset(&self, table_reference: TableReference) -> Result<()> {
        let mut permit = self.generation_lock(&table_reference).await?;
        let registration = self
            .deferred_tables
            .read()
            .await
            .get(&table_reference.to_string())
            .map(|registration| {
                (
                    Arc::clone(&registration.dataset),
                    Arc::clone(&registration.connector),
                )
            });
        if let Some((dataset, connector)) = registration {
            let context = RuntimeConnectorContext::for_dataset(&dataset);
            let read_provider = connector
                .read_provider(&context, &dataset)
                .await
                .context(UnableToResolveTableProviderSnafu)?;
            permit
                .drain_previous()
                .await
                .context(UnableToDrainChangesSnafu {
                    dataset_name: table_reference.to_string(),
                })?;
            self.register_federated_table(
                &dataset,
                connector,
                FederatedTable::new_unchecked(read_provider),
            )
            .await?;
            self.deferred_tables
                .write()
                .await
                .remove(&table_reference.to_string());
        }
        Ok(())
    }

    /// Register a deferred dataset.
    ///
    /// Inserts a `DatasetTableProvider` placeholder in the catalog with
    /// the supplied schema and tracks the dataset in the pending
    /// initialization registry. The lazy `DatasetInitialization` is
    /// consumed at most once on first reference via the resolver hook
    /// in `create_logical_plan`.
    pub async fn register_deferred_dataset(
        &self,
        dataset: Arc<Dataset>,
        init: crate::init::dataset_initialization::DatasetInitialization,
        schema: arrow_schema::SchemaRef,
    ) -> Result<()> {
        use crate::datafusion::table::dataset_table_provider::DatasetTableProvider;
        let bootstrap = init.bootstrap().clone();
        let bootstrap_lease = bootstrap.borrow(&dataset.name)?;
        let _permit = if bootstrap_lease.is_none() {
            Some(self.drained_generation(&dataset.name).await?)
        } else {
            None
        };
        ensure_schema_exists(&self.ctx, SPICE_DEFAULT_CATALOG, &dataset.name)?;

        let placeholder = Arc::new(DatasetTableProvider::new(
            dataset.name.clone(),
            schema,
            init,
        ));

        self.ctx
            .register_table(
                dataset.name.clone(),
                Arc::clone(&placeholder) as Arc<dyn TableProvider>,
            )
            .map_err(find_datafusion_root)
            .context(UnableToRegisterTableToDataFusionSnafu)?;

        self.pending_initializations
            .write()
            .await
            .insert(dataset.name.clone(), placeholder);
        self.pending_initializations_count
            .fetch_add(1, std::sync::atomic::Ordering::Release);

        self.runtime_status
            .update_dataset(&dataset.name, status::ComponentStatus::Ready);

        Ok(())
    }

    /// Whether `dataset_name` is a deferred dataset still waiting for the first query that
    /// references it to initialize it (including one whose attempts have failed).
    pub async fn awaits_initialization(&self, dataset_name: &TableReference) -> bool {
        self.has_pending_initializations()
            && self
                .pending_initializations
                .read()
                .await
                .contains_key(dataset_name)
    }

    /// Whether `dataset_name` is registered with its loaded provider: registered,
    /// and not a placeholder still awaiting its first-reference initialization
    /// (which stays registered when that initialization fails).
    pub async fn serves_loaded_dataset(&self, dataset_name: &TableReference) -> bool {
        self.table_exists(dataset_name)
            && (!self.has_pending_initializations()
                || !self
                    .pending_initializations
                    .read()
                    .await
                    .contains_key(dataset_name))
    }

    /// Steady-state hot-path probe: returns `true` iff at least one
    /// dataset placeholder is awaiting initialization.
    ///
    /// Single `Acquire`-ordered atomic load. Pods with no deferred
    /// datasets, and post-warm-up pods, pay nothing here.
    #[must_use]
    pub fn has_pending_initializations(&self) -> bool {
        self.pending_initializations_count
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
    }

    /// Resolve any pending placeholders that match `table_refs`.
    ///
    /// For each match, calls `ensure_ready` on the placeholder; on
    /// success, removes it from the pending registry and decrements
    /// the counter, then swaps the real provider into the catalog via
    /// `replace_table`.
    pub async fn resolve_pending_initializations(
        &self,
        table_refs: &[TableReference],
    ) -> std::result::Result<(), DataFusionError> {
        if !self.has_pending_initializations() {
            return Ok(());
        }

        // Snapshot just the matching placeholders under the read lock,
        // then run `ensure_ready` (which awaits source I/O) without
        // holding it.
        let to_resolve: Vec<_> = {
            let pending = self.pending_initializations.read().await;
            table_refs
                .iter()
                .filter_map(|r| pending.get(r).map(|p| (r.clone(), Arc::clone(p))))
                .collect()
        };

        for (table_ref, placeholder) in to_resolve {
            let ready = placeholder.ensure_ready().await.map_err(|e| {
                DataFusionError::External(Box::new(std::io::Error::other(e.to_string())))
            })?;

            let _permit = self.change_generations.lock(&table_ref).await?;
            // Atomically claim this placeholder before swapping: the resolver
            // that removes it from the pending registry owns the swap, and any
            // concurrent resolver that finds it already gone skips its own
            // swap. This is the global serialization point that stops two
            // callers from both swapping the same table — a redundant swap is
            // wasted work and, historically, reopened the deregister/register
            // window this fix closes. The lock is released before touching the
            // catalog, so we never hold `pending_initializations` across a
            // `ctx` table operation (avoiding any lock-order coupling with the
            // registration paths that take the catalog lock first).
            {
                let mut pending = self.pending_initializations.write().await;
                match pending.remove(&table_ref) {
                    // Our placeholder is still the pending one — claim it.
                    Some(current) if Arc::ptr_eq(&current, &placeholder) => {
                        self.pending_initializations_count
                            .fetch_sub(1, std::sync::atomic::Ordering::Release);
                    }
                    // A concurrent re-registration (e.g. a schema-change
                    // recreate) replaced the placeholder after we snapshotted it
                    // and ran `ensure_ready`. The entry we removed belongs to
                    // that newer registration and carries its own fresh pending
                    // initialization; put it back untouched and skip our
                    // now-stale swap so we don't drop it or register stale data.
                    Some(current) => {
                        pending.insert(table_ref.clone(), current);
                        continue;
                    }
                    // Already drained by a concurrent resolver.
                    None => continue,
                }
            }

            // Swap the placeholder out of the catalog with the real provider
            // so federation analysis on the eventual logical plan downcasts to
            // the underlying `FederatedTableProviderAdaptor`. `replace_table`
            // is an atomic overwrite (a single map insert), so even though the
            // pending lock is no longer held there is no window where the table
            // is absent from the catalog: the placeholder — itself a fully
            // functional provider — stays registered until the real provider
            // atomically replaces it.
            if let Some(real_provider) = ready.table_provider.clone()
                && let Err(e) = self.replace_table(&table_ref, real_provider)
            {
                // The swap failed after we claimed the placeholder. Restore
                // it so a later query retries the initialization instead of
                // leaving the table stuck as a placeholder that is no longer
                // tracked — but only if nothing has been registered under
                // this reference since we claimed it, so we can't clobber a
                // newer placeholder from a concurrent re-registration with
                // our stale one.
                let mut pending = self.pending_initializations.write().await;
                if !pending.contains_key(&table_ref) {
                    pending.insert(table_ref.clone(), placeholder);
                    self.pending_initializations_count
                        .fetch_add(1, std::sync::atomic::Ordering::Release);
                }
                return Err(DataFusionError::External(Box::new(std::io::Error::other(
                    e.to_string(),
                ))));
            }
        }

        Ok(())
    }

    /// Replace the table provider registered under `name` with
    /// `provider`. Used by the deferred dataset initialization swap.
    pub fn replace_table(
        &self,
        name: &TableReference,
        provider: Arc<dyn TableProvider>,
    ) -> Result<()> {
        // Register the real provider directly, without a preceding
        // `deregister_table`. The underlying schema provider registers via an
        // atomic map insert that overwrites (and returns) the previous
        // provider, so this replaces the placeholder in a single step with no
        // window where the table is absent from the catalog. The earlier
        // deregister-then-register opened exactly such a gap, which a
        // concurrent query planner could observe as "table not found".
        self.ctx
            .register_table(name.clone(), provider)
            .map_err(find_datafusion_root)
            .context(UnableToRegisterTableToDataFusionSnafu)?;
        Ok(())
    }

    /// Deregister a placeholder so the eager bring-up path
    /// can register the real (accelerated) table provider in its
    /// place. Removes the entry from the pending registry and
    /// decrements the counter so the resolver fast-path stops
    /// matching this dataset.
    pub async fn drop_pending_initialization(&self, name: &TableReference) -> Result<()> {
        let _ = self.ctx.deregister_table(name.clone());
        let mut pending = self.pending_initializations.write().await;
        if pending.remove(name).is_some() {
            self.pending_initializations_count
                .fetch_sub(1, std::sync::atomic::Ordering::Release);
        }
        Ok(())
    }

    /// Clear placeholder bookkeeping after a swap-in-place. Unlike
    /// `drop_pending_initialization`, this does **not** call
    /// `deregister_table`. The caller has already replaced the
    /// placeholder with a real provider (e.g. via `register_table`
    /// inside `register_loaded_dataset`), so deregistering would
    /// remove the freshly-registered real provider.
    pub async fn complete_pending_initialization(&self, name: &TableReference) {
        let mut pending = self.pending_initializations.write().await;
        if pending.remove(name).is_some() {
            self.pending_initializations_count
                .fetch_sub(1, std::sync::atomic::Ordering::Release);
        }
    }

    /// Loads a deferred catalog. It stays deferred until a load succeeds, so a later
    /// request loads a catalog whose load failed, for example on an expired token. A
    /// configuration error ends it instead. One load of a catalog runs at a time, and a
    /// load whose catalog a Spicepod reload replaced or removed registers nothing.
    pub async fn load_deferred_catalog(&self, name: &str) -> Result<()> {
        let Some(catalog) = self
            .deferred_catalogs
            .read()
            .await
            .get(name)
            .map(Arc::clone)
        else {
            return Ok(());
        };
        let ended_loads = catalog.ended_loads();
        let _loading = catalog.lock_load().await;
        let is_current = |deferred_catalogs: &HashMap<String, Arc<DeferredCatalogProvider>>| {
            deferred_catalogs
                .get(name)
                .is_some_and(|current| Arc::ptr_eq(current, &catalog))
        };
        // Another request's load ended while this one waited: it loaded the catalog, or it
        // failed and a later request tries again.
        if catalog.ended_loads() != ended_loads
            || !is_current(&*self.deferred_catalogs.read().await)
        {
            return Ok(());
        }

        let provider = match catalog.get_catalog_provider().await {
            Ok(provider) => provider,
            Err(source) if source.is_configuration_error() => {
                let err = Error::InvalidDeferredCatalog {
                    source: Box::new(source),
                };
                let mut deferred_catalogs = self.deferred_catalogs.write().await;
                if !is_current(&deferred_catalogs) {
                    return Ok(());
                }
                deferred_catalogs.remove(name);
                self.runtime_status.update_catalog(
                    name,
                    status::ComponentStatus::error_with_message(err.to_string()),
                );
                return Err(err);
            }
            Err(source) => {
                return Err(Error::UnableToLoadDeferredCatalog {
                    source: Box::new(source),
                });
            }
        };

        let mut deferred_catalogs = self.deferred_catalogs.write().await;
        if is_current(&deferred_catalogs) {
            self.ctx.register_catalog(name, provider);
            self.set_catalog_access(name, catalog.access())?;
            deferred_catalogs.remove(name);
        }
        Ok(())
    }

    /// The deferred catalogs that user tokens for one of `client_ids` load.
    pub async fn deferred_catalogs_for(&self, client_ids: &[String]) -> Vec<String> {
        self.deferred_catalogs
            .read()
            .await
            .iter()
            .filter(|(_, catalog)| loads_with(catalog.user_token_client_id(), client_ids))
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// The deferred datasets that user tokens for one of `client_ids` load.
    pub async fn deferred_datasets_for(&self, client_ids: &[String]) -> Vec<TableReference> {
        self.deferred_tables
            .read()
            .await
            .values()
            .filter(|registration| {
                loads_with(registration.connector.user_token_client_id(), client_ids)
            })
            .map(|registration| registration.dataset.name.clone())
            .collect()
    }

    /// Forgets a deferred catalog, so no later request loads it.
    pub async fn remove_deferred_catalog(&self, name: &str) {
        self.deferred_catalogs.write().await.remove(name);
    }

    #[cfg(test)]
    pub(crate) async fn is_deferred_catalog(&self, name: &str) -> bool {
        self.deferred_catalogs.read().await.contains_key(name)
    }

    /// Registers a parked `sink` dataset with `schema`, the schema of its first write. Does
    /// nothing for any other dataset, or for a sink that is already registered.
    pub(crate) async fn ensure_sink_dataset(
        &self,
        table_reference: TableReference,
        schema: SchemaRef,
    ) -> Result<()> {
        self.ensure_sink_dataset_storing(table_reference, schema, None)
            .await
    }

    /// [`Self::ensure_sink_dataset`] for a write of `signal`'s records: a parked sink that
    /// does not store `signal` is refused as [`Error::TableReplaced`] and stays parked, so
    /// the schema of a write it would refuse never becomes its own.
    pub(crate) async fn ensure_sink_dataset_storing(
        &self,
        table_reference: TableReference,
        schema: SchemaRef,
        signal: Option<crate::otlp_datasets::OtlpSignal>,
    ) -> Result<()> {
        let resolved = resolve_table_reference(table_reference.clone());
        if !self
            .pending_sink_tables
            .read()
            .await
            .keys()
            .any(|name| resolve_table_reference(name.clone()) == resolved)
        {
            return Ok(());
        }
        let permit = self.generation_lock(&table_reference).await?;
        let _permit = self
            .ensure_sink_dataset_with_generation(table_reference, schema, permit, signal)
            .await?;
        Ok(())
    }

    /// What the `sink` registration parked for `table` until its first write stores:
    /// `Some(store)` while one is parked, `None` once none is (never parked, or registered).
    pub(crate) async fn parked_sink_store(
        &self,
        table: &TableReference,
    ) -> Option<Option<crate::otlp_datasets::LoadedStore>> {
        let resolved = resolve_table_reference(table.clone());
        let entry = self
            .pending_sink_tables
            .read()
            .await
            .iter()
            .find(|(pending_name, _)| resolve_table_reference((*pending_name).clone()) == resolved)
            .map(|(_, entry)| Arc::clone(entry))?;
        // A first write holds the slot while it registers the table, and empties it once the
        // table is installed.
        let slot = entry.lock().await;
        slot.as_ref().map(|pending| pending.stores)
    }

    /// Whether `table` has loaded and is registered by its first write or query.
    pub(crate) async fn awaits_first_use(&self, table: &TableReference) -> bool {
        let resolved = resolve_table_reference(table.clone());
        self.pending_sink_tables
            .read()
            .await
            .keys()
            .any(|name| resolve_table_reference(name.clone()) == resolved)
            || self
                .deferred_tables
                .read()
                .await
                .values()
                .any(|deferred| resolve_table_reference(deferred.dataset.name.clone()) == resolved)
    }

    /// With `signal`, a parked sink that does not store it is refused before anything is
    /// registered ([`Self::ensure_sink_dataset_storing`]).
    async fn ensure_sink_dataset_with_generation(
        &self,
        table_reference: TableReference,
        schema: SchemaRef,
        permit: GenerationPermit,
        signal: Option<crate::otlp_datasets::OtlpSignal>,
    ) -> Result<GenerationPermit> {
        let resolved = resolve_table_reference(table_reference);
        // Generation ownership precedes entry ownership. Release both registry
        // guards before construction or an old-owner drain.
        let Some((pending_key, entry)) = self
            .pending_sink_tables
            .read()
            .await
            .iter()
            .find(|(pending_name, _)| resolve_table_reference((*pending_name).clone()) == resolved)
            .map(|(pending_name, entry)| (pending_name.clone(), Arc::clone(entry)))
        else {
            return Ok(permit);
        };
        let (dataset, secrets, stores) = {
            let slot = entry.lock().await;
            let Some(pending_registration) = slot.as_ref() else {
                return Ok(permit);
            };
            (
                Arc::clone(&pending_registration.dataset),
                Arc::clone(&pending_registration.secrets),
                pending_registration.stores,
            )
        };
        // Under the generation permit, so the registration read here is the one registered.
        if let Some(signal) = signal {
            ensure!(
                stores.is_some_and(|store| store.signal == signal),
                TableReplacedSnafu {
                    table_name: dataset.name.to_string(),
                }
            );
        }

        let sink_connector = Arc::new(SinkConnector::from_first_write(schema).storing(stores))
            as Arc<dyn DataConnector>;
        let context = RuntimeConnectorContext::for_dataset(&dataset);
        let read_provider = sink_connector
            .read_provider(&context, &dataset)
            .await
            .context(UnableToResolveTableProviderSnafu)?;

        tracing::info!("Dataset {} loading data...", dataset.name);
        // Returning early leaves the registration in the slot, so the next write retries it.
        let (_notifier, permit) = self
            .register_accelerated_table_with_generation(
                Arc::clone(&dataset),
                sink_connector,
                FederatedTable::new_unchecked(read_provider),
                secrets,
                BootstrapStatus::none().into(),
                None,
                Some(permit),
                None,
            )
            .await?;

        // The table exists now: empty the slot for the writers waiting on it, and drop the
        // entry so later writers skip this path.
        *entry.lock().await = None;
        remove_if_same(
            &mut *self.pending_sink_tables.write().await,
            &pending_key,
            &entry,
        );
        Ok(permit)
    }

    /// The lock that keeps this dataset's writes from overlapping a schema evolution's
    /// provider swap (see `schema_evolve_locks`), created on first use.
    ///
    /// Keyed by the bare table name, because one dataset is written under several names: the
    /// OpenTelemetry ingest and the evolution path use the bare name, a Flight `DoPut` the
    /// qualified one. Separate keys would give them separate locks and let a write overlap
    /// the swap. Two same-named datasets in different schemas share a lock, which costs
    /// parallelism; splitting them would risk the data loss the lock exists to prevent.
    async fn schema_evolve_lock(
        &self,
        table_reference: &TableReference,
    ) -> Arc<tokio::sync::RwLock<()>> {
        let key = TableReference::bare(table_reference.table().to_string());
        {
            let locks = self.schema_evolve_locks.read().await;
            if let Some(lock) = locks.get(&key) {
                return Arc::clone(lock);
            }
        }
        let mut locks = self.schema_evolve_locks.write().await;
        // A write is admitted for any name a writable catalog accepts, including one that
        // resolves to no table and fails right after this. Those names would otherwise stay
        // here forever, so once the map grows past its bound, drop the locks nobody holds.
        // A lock with one reference is held only by the map, so no write or evolution is
        // using it and re-creating it later is equivalent.
        if locks.len() >= MAX_SCHEMA_EVOLVE_LOCKS {
            locks.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        Arc::clone(
            locks
                .entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::RwLock::new(()))),
        )
    }

    pub async fn write_data(
        &self,
        table_reference: &TableReference,
        data_update: DataUpdate,
    ) -> Result<()> {
        self.write_data_checked(table_reference, data_update, None)
            .await
    }

    /// [`Self::write_data`] of `signal`'s records, refused as [`Error::TableReplaced`] unless
    /// the table the rows would go into stores `signal` ([`connector_store`]). A caller that
    /// chose the table because it stored the signal then never writes into a replacement that
    /// stores another signal, or none: the table is checked under the hold that keeps a schema
    /// evolution from swapping it, and a parked sink before it is registered.
    ///
    /// [`connector_store`]: crate::otlp_datasets::connector_store
    pub(crate) async fn write_data_storing(
        &self,
        table_reference: &TableReference,
        data_update: DataUpdate,
        signal: crate::otlp_datasets::OtlpSignal,
    ) -> Result<()> {
        self.write_data_checked(table_reference, data_update, Some(signal))
            .await
    }

    /// [`Self::write_data`], or with `signal` [`Self::write_data_storing`].
    pub(crate) async fn write_data_checked(
        &self,
        table_reference: &TableReference,
        data_update: DataUpdate,
        signal: Option<crate::otlp_datasets::OtlpSignal>,
    ) -> Result<()> {
        self.refuse_read_replica_write(table_reference)?;
        if !self.is_writable(table_reference) && !self.is_path_catalog_writable(table_reference) {
            TableNotWritableSnafu {
                table_name: table_reference.to_string(),
            }
            .fail()?;
        }

        self.ensure_sink_dataset_storing(
            table_reference.clone(),
            Arc::clone(&data_update.schema),
            signal,
        )
        .await?;

        // Hold the lock (shared) from the provider lookup until the insert finishes. A write
        // that completes through a provider being replaced by a schema evolution succeeds,
        // but its rows are invisible to the new provider.
        let rebind_lock = self.schema_evolve_lock(table_reference).await;
        let rebind_guard = rebind_lock.read_owned().await;

        let table_provider = self.get_table_provider(table_reference).await?;
        if let Some(signal) = signal {
            ensure!(
                crate::otlp_datasets::connector_store(&table_provider)
                    .is_some_and(|store| store.signal == signal),
                TableReplacedSnafu {
                    table_name: table_reference.to_string(),
                }
            );
        }

        // A scheduler holds no acceleration data, so a write that goes only to the
        // acceleration is refused here, as it is for SQL, and not lost.
        if let Some(reason) = spice_table::find_layer::<AcceleratedTable>(
            table_provider.as_ref(),
            spice_table::LayerWalk::Read,
        )
        .and_then(|accelerated| accelerated.scheduler_write_refusal("Write"))
        {
            return SchedulerWriteRefusedSnafu { reason }.fail();
        }

        let DataUpdate {
            schema: update_schema,
            data: update_data,
            update_type,
        } = data_update;

        verify_schema(table_provider.schema().fields(), update_schema.fields())
            .context(SchemaMismatchSnafu)?;
        for batch in &update_data {
            verify_schema(update_schema.fields(), batch.schema().fields())
                .context(SchemaMismatchSnafu)?;
        }

        let update_data: Arc<Vec<RecordBatch>> = Arc::new(update_data);

        let overwrite = match &update_type {
            UpdateType::Overwrite => InsertOp::Overwrite,
            UpdateType::Append => InsertOp::Append,
            UpdateType::Changes => InsertOp::Replace,
        };

        // Releases the hold on the provider once the rows are written, so evolution
        // is free to swap it.
        let written = self
            .insert_update(
                table_reference,
                &table_provider,
                &update_schema,
                &update_data,
                overwrite,
                rebind_guard,
            )
            .await?;
        if written == Written::Alone {
            self.after_write(
                table_reference,
                &table_provider,
                update_type,
                update_schema,
                update_data,
                true,
            )
            .await;
        }

        Ok(())
    }

    /// The work every committed `write_data` call is followed by: forwarding to
    /// Drasi, invalidating cached query state, marking the dataset ready, and
    /// broadcasting the rows to subscribers.
    ///
    /// `invalidate_cache` is false only for a member of a shared write whose
    /// dataset name an earlier member already invalidated after that write: the
    /// one invalidation follows every member's rows.
    async fn after_write(
        &self,
        table_reference: &TableReference,
        table_provider: &Arc<dyn TableProvider>,
        update_type: UpdateType,
        update_schema: SchemaRef,
        update_data: Arc<Vec<RecordBatch>>,
        invalidate_cache: bool,
    ) {
        // Queue the committed write for Drasi, when `runtime.drasi` names this
        // table. After the write, so Drasi only sees rows the runtime kept; and
        // a queue rather than an await, so a Drasi outage cannot stall the
        // writer or fail a write a caller would then retry and duplicate.
        if let Some(forwarders) = self.drasi_forwarders.get() {
            forwarders
                .forward(
                    table_reference,
                    &update_type,
                    table_provider.constraints(),
                    &update_schema,
                    &update_data,
                )
                .await;
        }

        // Invalidate cached query state for this table.
        // Both results and logical plans can become stale after a write:
        // - results cache may otherwise replay pre-write answers
        // - plans cache may hold stale `Arc<dyn TableProvider>` references
        //   whose in-memory state (e.g. Cayenne protected snapshots / deletion
        //   caches) no longer reflects the latest write.
        if invalidate_cache
            && let Err(e) = self
                .caching()
                .invalidate_for_table(table_reference.clone())
                .await
        {
            tracing::warn!(
                "Failed to invalidate caches for table {table_reference} after write: {e}"
            );
        }

        self.runtime_status
            .update_dataset(table_reference, status::ComponentStatus::Ready);

        let broadcast_table_reference = self.normalize_table_reference(table_reference.clone());
        if self
            .data_update_broadcaster
            .has_subscribers(&broadcast_table_reference)
            .await
        {
            let data = Arc::try_unwrap(update_data).unwrap_or_else(|data| data.as_ref().clone());
            self.data_update_broadcaster
                .publish(
                    &broadcast_table_reference,
                    DataUpdate {
                        schema: update_schema,
                        data,
                        update_type,
                    },
                )
                .await;
        }
    }

    /// Insert one `write_data` call's rows into `table_provider`, then release
    /// `rebind_guard`.
    ///
    /// An append to a dataset whose appends may be written together (see
    /// [`append_coalescer`]) that finds another append to it being written, or
    /// queued, queues behind them, to share one write with the appends queued
    /// beside it. It returns once that write has returned, with that write's
    /// outcome: never success before the accelerator has stored its rows. Every
    /// other insert, and an append that finds none being written or queued, runs
    /// at once on its own.
    async fn insert_update(
        &self,
        table_reference: &TableReference,
        table_provider: &Arc<dyn TableProvider>,
        schema: &SchemaRef,
        data: &Arc<Vec<RecordBatch>>,
        overwrite: InsertOp,
        rebind_guard: tokio::sync::OwnedRwLockReadGuard<()>,
    ) -> Result<Written> {
        let queue = if overwrite == InsertOp::Append {
            self.append_queue(table_reference, table_provider)
        } else {
            None
        };
        let Some((queue, grouping)) = queue else {
            let result = self
                .insert_alone(table_provider, schema, data, overwrite)
                .await;
            drop(rebind_guard);
            return result
                .map(|()| Written::Alone)
                .map_err(|failure| insert_error(table_reference, failure));
        };

        // The turn is taken at once only when it is free and no append is
        // queued; the append then writes alone.
        //
        // Any other append takes its place in the queue at once, as it found the
        // turn, and is measured there, off the async workers and holding no
        // turn: no group forms past an append still being measured, and a turn
        // that finds one at the head waits for it. So appends are written, and
        // their updates published, in the order they found the turn, however
        // long each takes to measure. An append too large to share a write, or
        // with rows the accelerator refuses, is written in a group of its own,
        // in its place.
        let turn = match queue.try_take_turn() {
            Some(append_coalescer::FreeTurn::Idle(turn)) => {
                let started = std::time::Instant::now();
                let result = self
                    .insert_alone(table_provider, schema, data, overwrite)
                    .await;
                // An append that queued behind this one is written with this
                // caller's next one, if it is back in time.
                if result.is_ok() {
                    queue.written(1, started.elapsed());
                } else {
                    queue.write_failed();
                }
                drop(turn);
                drop(rebind_guard);
                return result
                    .map(|()| Written::Alone)
                    .map_err(|failure| insert_error(table_reference, failure));
            }
            Some(append_coalescer::FreeTurn::Behind(turn)) => Some(turn),
            None => None,
        };
        let mut queued = queue.reserve(
            table_reference.clone(),
            Arc::clone(table_provider),
            Arc::clone(schema),
            Arc::clone(data),
            rebind_guard,
        );
        // The appends ahead are written while this one is measured.
        drop(turn);
        let measured = measure_append(grouping, write_schema_of(table_provider), data).await;
        queue.fill(&queued, measured);
        let outcome = queued
            .until_written(|group, turn| {
                self.spawn_group_insert(Arc::clone(&queue), group, turn);
            })
            .await;
        member_result(table_reference, outcome).map(|()| Written::InGroup)
    }

    /// Insert `data` on its own, as one statement.
    async fn insert_alone(
        &self,
        table_provider: &Arc<dyn TableProvider>,
        schema: &SchemaRef,
        data: &Arc<Vec<RecordBatch>>,
        overwrite: InsertOp,
    ) -> std::result::Result<(), append_coalescer::InsertFailure> {
        insert_batches(
            Arc::clone(table_provider),
            self.ctx.state(),
            Arc::clone(schema),
            data.as_ref().clone(),
            overwrite,
        )
        .await
    }

    /// Write `group` as one append, on a task of its own that owns `turn` until
    /// the write returns, then run each member's [`Self::after_write`] and tell
    /// each member the outcome.
    ///
    /// The task does not depend on the appends' callers. Once a group has
    /// claimed an append's rows they are written whether or not its caller still
    /// waits, so the work that follows a committed write runs here, for every
    /// member, rather than in the caller, which may be gone. It runs before any
    /// member is told the outcome, so a caller still sees it done when
    /// `write_data` returns, as for a write of its own.
    ///
    /// The task holds `queue` until it hands the turn on. Without that, a queue
    /// whose members have all gone could be dropped from `append_queues` while
    /// its group still writes, and a new queue for the dataset would find its
    /// turn free and write ahead of the group.
    fn spawn_group_insert(
        &self,
        queue: Arc<append_coalescer::AppendQueue>,
        group: append_coalescer::AppendGroup,
        turn: tokio::sync::OwnedMutexGuard<()>,
    ) {
        let state = self.ctx.state();
        let datafusion = self.datafusion_ref.get().cloned();
        let append_coalescer::AppendGroup {
            provider,
            schema,
            batches,
            rows,
            members,
            rebind_guards,
            completion,
        } = group;
        tokio::spawn(async move {
            let started = std::time::Instant::now();
            let result = insert_batches(
                Arc::clone(&provider),
                state,
                Arc::clone(&schema),
                batches,
                InsertOp::Append,
            )
            .await;
            // The rows are written, so evolution is free to swap the provider.
            drop(rebind_guards);
            let appends = members.len();
            if result.is_ok()
                && let Some(datafusion) = datafusion.as_ref().and_then(Weak::upgrade)
            {
                // One cache invalidation per name the members wrote to, after the
                // write that stored all their rows.
                let mut invalidated: Vec<TableReference> = Vec::with_capacity(1);
                for member in members {
                    let invalidate_cache = !invalidated.contains(&member.table_reference);
                    if invalidate_cache {
                        invalidated.push(member.table_reference.clone());
                    }
                    datafusion
                        .after_write(
                            &member.table_reference,
                            &provider,
                            UpdateType::Append,
                            Arc::clone(&schema),
                            member.data,
                            invalidate_cache,
                        )
                        .await;
                }
            }
            tracing::debug!(
                appends,
                rows,
                written = result.is_ok(),
                duration_ms = started.elapsed().as_millis(),
                "Wrote {appends} concurrent appends as one write"
            );
            // Before the members are told: their next appends find the wait.
            if result.is_ok() {
                queue.written(appends, started.elapsed());
            } else {
                queue.write_failed();
            }
            completion.complete(&result);
            drop(turn);
            drop(queue);
        });
    }

    /// The queue appends to `table_reference` wait in to be written together,
    /// with how they may be grouped, or `None` when its appends are each written
    /// alone (see `AcceleratedTable::append_grouping`).
    fn append_queue(
        &self,
        table_reference: &TableReference,
        table_provider: &Arc<dyn TableProvider>,
    ) -> Option<(Arc<append_coalescer::AppendQueue>, Arc<AppendGrouping>)> {
        // A group runs its members' `after_write` through this; without it,
        // appends are written alone.
        self.datafusion_ref.get()?;
        let grouping = append_grouping_of(table_provider)?;
        let mut queues = self.append_queues.lock();
        if queues.len() >= MAX_APPEND_QUEUES {
            queues.retain(|_, queue| Arc::strong_count(queue) > 1);
        }
        let queue = Arc::clone(queues.entry(queue_key(table_reference)).or_default());
        Some((queue, grouping))
    }

    /// Take `table_reference`'s turn to append, so the appends that arrive while
    /// the guard is held queue to be written together; `None` when its appends
    /// are each written alone. `#[doc(hidden)]` for integration tests; not a
    /// stable API.
    #[doc(hidden)]
    pub async fn hold_append_turn(
        &self,
        table_reference: &TableReference,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let table_provider = self.get_table_provider(table_reference).await.ok()?;
        let (queue, _) = self.append_queue(table_reference, &table_provider)?;
        Some(queue.take_turn().await)
    }

    /// Hold `table_reference`'s accelerator write lock, which every write to its
    /// acceleration holds for its whole length, until the guard is dropped;
    /// `None` when it is not an accelerated dataset. `#[doc(hidden)]` for
    /// integration tests; not a stable API.
    #[doc(hidden)]
    pub async fn hold_accelerator_write_lock(
        &self,
        table_reference: &TableReference,
    ) -> Option<tokio::sync::OwnedRwLockWriteGuard<()>> {
        let table_provider = self.get_table_provider(table_reference).await.ok()?;
        let lock = accelerated_table_of(&table_provider, AcceleratedTable::accelerator_write_lock)?;
        Some(lock.lock_owned().await)
    }

    /// How many appends to `table_reference` wait, measured, to be written
    /// together, and how many groups and appends have been written together so
    /// far.
    /// `#[doc(hidden)]` for integration tests; not a stable API.
    #[doc(hidden)]
    #[must_use]
    pub fn append_queue_counts(&self, table_reference: &TableReference) -> (usize, u64, u64) {
        let queue = self
            .append_queues
            .lock()
            .get(&queue_key(table_reference))
            .cloned();
        queue.map_or((0, 0, 0), |queue| {
            let (groups, members) = queue.claimed();
            (queue.queued(), groups, members)
        })
    }

    /// Resolves when a streaming write has completed since the previous call.
    pub async fn write_completed_notified(&self) {
        self.write_stats_notify.notified().await;
    }

    pub async fn write_streaming_data(
        &self,
        table_reference: &TableReference,
        streaming_update: StreamingDataUpdate,
    ) -> Result<()> {
        self.refuse_read_replica_write(table_reference)?;
        if !self.is_writable(table_reference) && !self.is_path_catalog_writable(table_reference) {
            TableNotWritableSnafu {
                table_name: table_reference.to_string(),
            }
            .fail()?;
        }

        let StreamingDataUpdate {
            data, update_type, ..
        } = streaming_update;
        let update_schema = data.schema();
        let broadcast_table_reference = self.normalize_table_reference(table_reference.clone());

        self.ensure_sink_dataset(table_reference.clone(), Arc::clone(&update_schema))
            .await?;

        // Same lock as `write_data`, for the same reason. Note a long-running stream holds
        // it until the stream ends, which delays schema evolution for this dataset.
        let rebind_lock = self.schema_evolve_lock(table_reference).await;
        let rebind_guard = rebind_lock.read().await;

        let table_provider = self.get_table_provider(table_reference).await?;

        verify_schema(table_provider.schema().fields(), update_schema.fields())
            .context(SchemaMismatchSnafu)?;

        let overwrite = match update_type {
            UpdateType::Overwrite => InsertOp::Overwrite,
            UpdateType::Append => InsertOp::Append,
            UpdateType::Changes => InsertOp::Replace,
        };

        let (broadcast_batches, data): (
            Option<Arc<ParkingMutex<StreamingBroadcastBuffer>>>,
            datafusion::execution::SendableRecordBatchStream,
        ) = if self
            .data_update_broadcaster
            .has_subscribers(&broadcast_table_reference)
            .await
        {
            let broadcast_batches =
                Arc::new(ParkingMutex::new(StreamingBroadcastBuffer::default()));
            let batches = Arc::clone(&broadcast_batches);
            let stream = data.map(move |batch_result| {
                if let Ok(batch) = &batch_result {
                    batches.lock().push(batch);
                }
                batch_result
            });
            let data: datafusion::execution::SendableRecordBatchStream = Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    Arc::clone(&update_schema),
                    Box::pin(stream),
                ),
            );
            (Some(broadcast_batches), data)
        } else {
            (None, data)
        };

        let insert_plan = table_provider
            .insert_into(
                &self.ctx.state(),
                Arc::new(StreamingDataUpdateExecutionPlan::new(data)),
                overwrite,
            )
            .await
            .map_err(find_datafusion_root)
            .context(UnableToPlanTableInsertSnafu {
                table_name: table_reference.to_string(),
            })?;

        let _ = collect(insert_plan, self.ctx.task_ctx())
            .await
            .map_err(find_datafusion_root)
            .context(UnableToExecuteTableInsertSnafu {
                table_name: table_reference.to_string(),
            })?;

        // The write is done, so evolution is free to swap the provider now.
        drop(rebind_guard);

        // Invalidate cached query state for this table.
        // Both results and logical plans can become stale after a write:
        // - results cache may otherwise replay pre-write answers
        // - plans cache may hold stale `Arc<dyn TableProvider>` references
        //   whose in-memory state (e.g. Cayenne protected snapshots / deletion
        //   caches) no longer reflects the latest write.
        if let Err(e) = self
            .caching()
            .invalidate_for_table(table_reference.clone())
            .await
        {
            tracing::warn!(
                "Failed to invalidate caches for table {table_reference} after streaming write: {e}"
            );
        }

        self.runtime_status
            .update_dataset(table_reference, status::ComponentStatus::Ready);

        self.write_stats_notify.notify_one();

        if let Some(broadcast_batches) = broadcast_batches
            && self
                .data_update_broadcaster
                .has_subscribers(&broadcast_table_reference)
                .await
        {
            let broadcast_data = broadcast_batches.lock().batches();
            if let Some(data) = broadcast_data {
                self.data_update_broadcaster
                    .publish(
                        &broadcast_table_reference,
                        DataUpdate {
                            schema: update_schema,
                            data,
                            update_type,
                        },
                    )
                    .await;
            } else {
                let subscribers_closed = self
                    .data_update_broadcaster
                    .close_subscribers(&broadcast_table_reference)
                    .await;
                tracing::warn!(
                    dataset = %broadcast_table_reference,
                    max_batches = MAX_STREAMING_BROADCAST_BATCHES,
                    max_rows = MAX_STREAMING_BROADCAST_ROWS,
                    max_bytes = MAX_STREAMING_BROADCAST_BYTES,
                    subscribers_closed,
                    "Closed DoExchange subscribers because the buffered streaming data update exceeded limits; subscribers must reconnect to receive a fresh snapshot"
                );
            }
        }

        Ok(())
    }

    pub async fn get_arrow_schema(&self, dataset: impl Into<TableReference>) -> Result<Schema> {
        let table_reference = dataset.into();
        let table_provider = self.get_table_provider(&table_reference).await?;
        Ok(table_provider.schema().as_ref().clone())
    }

    #[must_use]
    pub fn table_exists(&self, dataset_name: &TableReference) -> bool {
        let Some(catalog) = self.resolve_catalog_provider(dataset_name) else {
            return false;
        };
        let Some(s) = Self::resolve_schema_provider(&catalog, dataset_name) else {
            return false;
        };
        s.table_exist(dataset_name.table())
    }

    #[must_use]
    pub fn catalog_exists(&self, catalog: &str) -> bool {
        self.ctx.catalog(catalog).is_some()
    }

    pub async fn remove_view(&self, view_name: &TableReference) -> Result<()> {
        if !self.ctx.table_exist(view_name.clone()).unwrap_or(false) {
            return Ok(());
        }

        if let Err(e) = self.ctx.deregister_table(view_name.clone()) {
            return UnableToDeleteTableSnafu {
                reason: e.to_string(),
            }
            .fail();
        }

        if self.is_accelerated(view_name).await {
            self.accelerated_tables.write().await.remove(view_name);
        }

        Ok(())
    }

    pub async fn remove_table(&self, dataset_name: &TableReference) -> Result<()> {
        let _permit = self.drained_generation(dataset_name).await?;
        self.deregister_drained_table(dataset_name).await
    }

    pub(crate) async fn remove_table_with_bootstrap(
        &self,
        name: &TableReference,
        bootstrap: &AcceleratorBootstrap,
    ) -> Result<()> {
        let lease = bootstrap.borrow(name)?;
        if lease.is_some() {
            self.deregister_drained_table(name).await
        } else {
            self.remove_table(name).await
        }
    }

    async fn drained_generation(&self, name: &TableReference) -> Result<GenerationPermit> {
        let mut permit = self.generation_lock(name).await?;
        permit
            .drain_previous()
            .await
            .context(UnableToDrainChangesSnafu {
                dataset_name: name.to_string(),
            })?;
        Ok(permit)
    }

    async fn deregister_drained_table(&self, dataset_name: &TableReference) -> Result<()> {
        // The exports acknowledged at the dataset's ingest log commit to the table before it
        // goes. The log closes once the table is gone, so that no export opens it again.
        crate::otlp_staging::commit_ingest_log_before_removal(self, dataset_name).await;
        if self.ctx.table_exist(dataset_name.clone()).unwrap_or(false)
            && let Err(e) = self.ctx.deregister_table(dataset_name.clone())
        {
            return UnableToDeleteTableSnafu {
                reason: e.to_string(),
            }
            .fail();
        }
        crate::otlp_staging::close_ingest_log(self, dataset_name).await;
        self.fence_ingest_cache(dataset_name, false);

        let resolved = resolve_table_reference(dataset_name.clone());
        withdraw_write_access(
            &mut *self
                .data_writers
                .write()
                .map_err(|_| Error::UnableToLockDataWriters {})?,
            dataset_name,
        );
        self.accelerated_tables
            .write()
            .await
            .retain(|name| resolve_table_reference(name.clone()) != resolved);
        self.pending_sink_tables
            .write()
            .await
            .retain(|name, _| resolve_table_reference(name.clone()) != resolved);
        self.deferred_tables
            .write()
            .await
            .retain(|_, registration| {
                resolve_table_reference(registration.dataset.name.clone()) != resolved
            });
        let mut pending = self.pending_initializations.write().await;
        pending.retain(|name, _| resolve_table_reference(name.clone()) != resolved);
        self.pending_initializations_count
            .store(pending.len(), std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Engine initialization can replace persistent storage before a table exists.
    pub(crate) async fn initialize_accelerator(
        &self,
        dataset: Arc<Dataset>,
        accelerator: Arc<dyn dataaccelerator::DataAccelerator>,
    ) -> Result<AcceleratorBootstrap> {
        accelerator
            .validate_init(dataset.as_ref())
            .await
            .context(AcceleratorInitializationSnafu)?;
        let mut permit = self.generation_lock(&dataset.name).await?;
        permit
            .drain_previous()
            .await
            .context(UnableToDrainChangesSnafu {
                dataset_name: dataset.name.to_string(),
            })?;
        let owner = Arc::new(BootstrapOwner::default());
        self.bootstrap_owners.lock().insert(
            resolve_table_reference(dataset.name.clone()),
            Arc::downgrade(&owner),
        );
        self.initialize_accelerator_as(dataset, accelerator, permit, owner)
            .await
    }

    /// [`Self::initialize_accelerator`] under `claim` ([`Self::claim_for_reload`]).
    pub(crate) async fn initialize_claimed_accelerator(
        &self,
        dataset: Arc<Dataset>,
        accelerator: Arc<dyn dataaccelerator::DataAccelerator>,
        claim: &AcceleratorBootstrap,
    ) -> Result<AcceleratorBootstrap> {
        let (Some(owner), Some(lease)) = (claim.owner.clone(), claim.borrow(&dataset.name)?) else {
            return DatasetChangedSnafu {
                dataset_name: dataset.name.to_string(),
            }
            .fail();
        };
        let drained = UnableToDrainChangesSnafu {
            dataset_name: dataset.name.to_string(),
        };
        // Before the check: after a failure the claim must still need initializing.
        let (_, mut permit) = lease.into_parts().context(drained.clone())?;
        accelerator
            .validate_init(dataset.as_ref())
            .await
            .context(AcceleratorInitializationSnafu)?;
        permit.drain_previous().await.context(drained)?;
        self.initialize_accelerator_as(dataset, accelerator, permit, owner)
            .await
    }

    async fn initialize_accelerator_as(
        &self,
        dataset: Arc<Dataset>,
        accelerator: Arc<dyn dataaccelerator::DataAccelerator>,
        permit: GenerationPermit,
        owner: Arc<BootstrapOwner>,
    ) -> Result<AcceleratorBootstrap> {
        let name = dataset.name.to_string();
        let registry = self.accelerator_engine_registry();
        let holds_no_acceleration = self.holds_no_acceleration();
        let initialized = permit
            .construct(&self.io_runtime, async move {
                // A cluster scheduler opens no acceleration (see
                // `Self::holds_no_acceleration`), so the engine prepares no storage.
                if holds_no_acceleration {
                    return Ok(GenerationOwner::new(BootstrapStatus::None, || {
                        runtime_acceleration::change_sink::Publication::Ready
                    }));
                }
                let status = accelerator.init(dataset.as_ref()).await.map_err(|source| {
                    DataFusionError::External(Box::new(EngineInitialization { source }))
                })?;
                // `file_create` recreated the acceleration empty during init. The dataset
                // checkpoint, append cursor and source positions describe the table it
                // replaced: left in place, a full refresh finds the checkpoint and skips the
                // initial load, and a CDC source resumes past every row the table lost. A
                // snapshot it bootstrapped from carries its own state, so that is kept.
                // A recreate that waits until this instance writes the dataset kept
                // the table, and the state describing it is cleared when it drops.
                if dataset.acceleration.as_ref().is_some_and(|acceleration| {
                    acceleration.mode == crate::component::dataset::acceleration::Mode::FileCreate
                }) && matches!(status, BootstrapStatus::None)
                    && !accelerator.recreate_awaits_writer(dataset.as_ref())
                {
                    clear_recreated_acceleration_state(dataset.as_ref(), registry)
                        .await
                        .map_err(DataFusionError::External)?;
                }
                Ok(GenerationOwner::new(status, || {
                    runtime_acceleration::change_sink::Publication::Ready
                }))
            })
            .await
            .map_err(|error| initialization_error(error, name.clone()))?;
        initialized
            .ensure_open()
            .context(UnableToDrainChangesSnafu {
                dataset_name: name.clone(),
            })?;
        {
            let mut state = owner.state.lock();
            state.initialized = true;
            if state.revoked {
                return Err(Error::UnableToDrainChanges {
                    dataset_name: name,
                    source: DataFusionError::Execution(
                        "Bootstrap was superseded during initialization".into(),
                    ),
                });
            }
            state.generation = Some(initialized);
        }
        Ok(AcceleratorBootstrap {
            owner: Some(owner),
            unowned: BootstrapStatus::None,
        })
    }

    /// An owned bootstrap that still needs [`Self::initialize_accelerator`], for a retry
    /// whose replacement init revoked the previous owner and then failed.
    ///
    /// Unowned [`BootstrapStatus::None`] would also reinitialize, but
    /// [`Self::generation_lock`] treats an unowned bootstrap as license to revoke
    /// whoever currently holds the slot — including a newer dataset configuration
    /// that took ownership after this failure. Registering a dummy owner keeps the
    /// retry as the slot's occupant until then; if the slot already has a live
    /// owner, the dummy is revoked so [`AcceleratorBootstrap::borrow`] rejects the
    /// superseded retry.
    pub(crate) fn awaiting_accelerator_reinitialization(
        &self,
        name: &TableReference,
    ) -> AcceleratorBootstrap {
        let owner = Arc::new(BootstrapOwner::default());
        let mut owners = self.bootstrap_owners.lock();
        let resolved = resolve_table_reference(name.clone());
        let live = owners.get(&resolved).and_then(Weak::upgrade);
        if let Some(claim) = live.as_ref().filter(|live| live.claim) {
            // A Spicepod change takes the dataset from its full reload.
            claim.revoke();
        } else if live.is_some() {
            owner.revoke();
            return AcceleratorBootstrap {
                owner: Some(owner),
                unowned: BootstrapStatus::None,
            };
        }
        owners.insert(resolved, Arc::downgrade(&owner));
        AcceleratorBootstrap {
            owner: Some(owner),
            unowned: BootstrapStatus::None,
        }
    }

    pub(crate) fn revoke_accelerator_bootstrap(&self, name: &TableReference) {
        if let Some(owner) = self
            .bootstrap_owners
            .lock()
            .remove(&resolve_table_reference(name.clone()))
            .and_then(|owner| owner.upgrade())
        {
            owner.revoke();
        }
    }

    /// Ends a claim of [`Self::claim_for_reload`], if one is held.
    pub(crate) fn revoke_reload_claim(&self, name: &TableReference) {
        if let Some(claim) = self
            .bootstrap_owners
            .lock()
            .get(&resolve_table_reference(name.clone()))
            .and_then(Weak::upgrade)
            .filter(|owner| owner.claim)
        {
            claim.revoke();
        }
    }

    /// The permit to replace `table`, or `None` if it is no longer the one
    /// registered or something else holds the permit. Nothing else replaces or
    /// removes the table while the permit is held.
    ///
    /// Unlike [`Self::generation_lock`], this revokes no bootstrap: one that a
    /// Spicepod change is loading with is not this caller's to end, and none has
    /// begun a generation while the permit is free. A Spicepod change can hold the
    /// permit until it has applied to other datasets too, so the wait is short.
    pub(crate) async fn permit_to_replace(
        &self,
        name: &TableReference,
        table: &TableInstance,
    ) -> Result<Option<GenerationPermit>> {
        let locked = tokio::time::timeout(REPLACE_PERMIT_WAIT, self.change_generations.lock(name));
        let Ok(permit) = locked.await else {
            return Ok(None);
        };
        let permit = permit.context(UnableToDrainChangesSnafu {
            dataset_name: name.to_string(),
        })?;
        let current = self.table_instance_is_current(table).await;
        Ok(current.then_some(permit))
    }

    /// Claims `name` for a full reload and drains its table. Returns `None` if
    /// something else holds or claims the dataset, or `wanted` is false.
    ///
    /// A later lifecycle change of the dataset revokes the claim without waiting for
    /// the reload's source. A table built with a revoked claim is refused by the
    /// synchronous step that would publish it, so the claim is compared and the table
    /// registered as one.
    pub(crate) async fn claim_for_reload<Wanted>(
        &self,
        name: &TableReference,
        wanted: impl Fn() -> Wanted,
    ) -> Result<Option<AcceleratorBootstrap>>
    where
        Wanted: Future<Output = bool>,
    {
        let drained = UnableToDrainChangesSnafu {
            dataset_name: name.to_string(),
        };
        let locked = tokio::time::timeout(REPLACE_PERMIT_WAIT, self.change_generations.lock(name));
        let Ok(permit) = locked.await else {
            return Ok(None);
        };
        let mut permit = permit.context(drained.clone())?;
        // Its bootstrap was used, as the permit is free, unless a load is still to use it,
        // which is then not `wanted`.
        let resolved = resolve_table_reference(name.clone());
        let used = self.bootstrap_owners.lock().get(&resolved).cloned();
        if !wanted().await {
            return Ok(None);
        }
        let claim = Arc::new(BootstrapOwner {
            claim: true,
            ..BootstrapOwner::default()
        });
        {
            let mut owners = self.bootstrap_owners.lock();
            if let Some(owner) = owners.get(&resolved).and_then(Weak::upgrade) {
                if used.is_none_or(|used| !std::ptr::eq(used.as_ptr(), Arc::as_ptr(&owner))) {
                    return Ok(None);
                }
                owner.revoke();
            }
            owners.insert(resolved, Arc::downgrade(&claim));
        }
        let claim = AcceleratorBootstrap {
            owner: Some(claim),
            unowned: BootstrapStatus::None,
        };
        // Asked again: a change that began before the claim could be revoked is seen by
        // `wanted`, and one that begins after it revokes it.
        if !wanted().await || claim.is_revoked() {
            return Ok(None);
        }
        permit.drain_previous().await.context(drained.clone())?;
        let generation = permit
            .construct(&self.io_runtime, async {
                Ok(GenerationOwner::new(BootstrapStatus::None, || {
                    runtime_acceleration::change_sink::Publication::Ready
                }))
            })
            .await
            .context(drained)?;
        if let Some(owner) = &claim.owner {
            let mut state = owner.state.lock();
            if state.revoked {
                return Ok(None);
            }
            state.generation = Some(generation);
        }
        Ok(Some(claim))
    }

    async fn generation_lock(&self, name: &TableReference) -> Result<GenerationPermit> {
        self.revoke_accelerator_bootstrap(name);
        self.change_generations
            .lock(name)
            .await
            .context(UnableToDrainChangesSnafu {
                dataset_name: name.to_string(),
            })
    }

    /// Register directly from the schema and key written to a replicated table.
    pub(crate) async fn register_read_replica(
        &self,
        dataset: &Dataset,
        schema: SchemaRef,
        primary_key: Vec<String>,
        recorded_address: Arc<str>,
        secrets: Arc<TokioRwLock<Secrets>>,
    ) -> Result<()> {
        let name = &dataset.name;
        ensure_schema_exists(&self.ctx, SPICE_DEFAULT_CATALOG, name)?;
        let mut settings =
            dataset
                .acceleration
                .clone()
                .ok_or_else(|| Error::ExpectedAccelerationSettings {
                    name: name.to_string(),
                })?;
        // The stored key is authoritative, including inferred and quoted columns.
        // Feed its positions into the same engine creation path as source constraints.
        settings.primary_key = None;
        let indexes = primary_key
            .iter()
            .map(|key| schema.index_of(key))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|source| Error::UnableToBuildReadReplica {
                name: name.to_string(),
                source: Box::new(source),
            })?;
        let constraints = Constraints::new_unverified(
            (!indexes.is_empty())
                .then_some(Constraint::PrimaryKey(indexes))
                .into_iter()
                .collect(),
        );

        let mut permit = self.generation_lock(name).await?;
        permit
            .drain_previous()
            .await
            .context(UnableToDrainChangesSnafu {
                dataset_name: name.to_string(),
            })?;
        let df = self
            .datafusion_ref
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Error::UnableToBuildReadReplica {
                name: name.to_string(),
                source: "DataFusion self-reference is not initialized".into(),
            })?;
        let mut source = dataset.clone();
        source.acceleration = Some(settings.clone());
        let generation = permit
            .construct(&self.io_runtime, async move {
                let name = source.name.clone();
                let provider = df
                    .create_accelerator_table_for(
                        &source,
                        &schema,
                        Some(&constraints),
                        &settings,
                        &secrets,
                    )
                    .await
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                let federated = FederatedTable::read_replica(
                    schema,
                    constraints,
                    &name.to_string(),
                    &recorded_address,
                );
                let mut builder = AcceleratedTable::builder(
                    df.runtime_status(),
                    name,
                    Arc::new(federated),
                    source.source().to_string(),
                    provider,
                    Refresh::new(RefreshMode::Disabled),
                    df.io_runtime.clone(),
                );
                builder.shared(SharedAcceleration::ReadReplica { recorded_address });
                builder.initial_load_complete(true);
                builder.zero_results_action(settings.on_zero_results);
                builder.disable_federation();
                builder.caching(Some(Arc::clone(&df.caching)));
                let table = Arc::new(
                    builder
                        .build()
                        .await
                        .map_err(|error| DataFusionError::External(Box::new(error)))?,
                );
                let owner = Arc::clone(&table);
                Ok(GenerationOwner::new(
                    PreparedTable {
                        table,
                        ready_on_install: false,
                        _schema_guard: None,
                    },
                    move || owner.begin_changes_drain(),
                ))
            })
            .await
            .map_err(|source| Error::UnableToBuildReadReplica {
                name: name.to_string(),
                source: Box::new(source),
            })?;
        let (_notifier, _permit) = self
            .install_prepared_acceleration(
                dataset,
                None,
                PreparedAcceleratedTable {
                    generation,
                    bootstrap: None,
                    installed: None,
                },
                false,
            )
            .await?;
        self.runtime_status
            .update_dataset(name, status::ComponentStatus::Ready);
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn create_accelerated_table(
        &self,
        dataset: &Dataset,
        source: Arc<dyn DataConnector>,
        federated_read_table: FederatedTable,
        secrets: Arc<TokioRwLock<Secrets>>,
        bootstrap_status: AcceleratorBootstrap,
        initial_partition_filters: Option<Vec<datafusion_expr::Expr>>,
        replaces: Option<&TableInstance>,
    ) -> Result<PreparedAcceleratedTable> {
        self.prepare_accelerated_table(
            Arc::new(dataset.clone()),
            source,
            federated_read_table,
            secrets,
            bootstrap_status,
            initial_partition_filters,
            None,
            replaces,
            false,
            None,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    async fn prepare_accelerated_table(
        &self,
        dataset: Arc<Dataset>,
        source: Arc<dyn DataConnector>,
        federated_read_table: FederatedTable,
        secrets: Arc<TokioRwLock<Secrets>>,
        bootstrap: AcceleratorBootstrap,
        initial_partition_filters: Option<Vec<datafusion_expr::Expr>>,
        permit: Option<GenerationPermit>,
        replaces: Option<&TableInstance>,
        registration_hook: bool,
        rebind: Option<SchemaRebind>,
    ) -> Result<PreparedAcceleratedTable> {
        // Not leased meanwhile: the setup can wait for the source, and a lifecycle
        // change that revokes the bootstrap waits for its lease.
        drop(bootstrap.borrow(&dataset.name)?);
        let mut setup = self
            .acceleration_setup(&dataset, &source, federated_read_table)
            .await?;
        // A rebind continues the table it replaces, so the new table stores what that one
        // did, even when the Spicepod already holds an edit that is not loaded yet.
        if let Some(rebind) = &rebind {
            setup.stores = rebind.stores;
        }
        let bootstrap_lease = bootstrap.borrow(&dataset.name)?;
        let (bootstrap_status, mut permit) = if let Some(lease) = bootstrap_lease {
            if permit.is_some() {
                return Err(Error::UnableToDrainChanges {
                    dataset_name: dataset.name.to_string(),
                    source: DataFusionError::Internal(
                        "Two generation permits supplied for one construction".into(),
                    ),
                });
            }
            lease.into_parts().context(UnableToDrainChangesSnafu {
                dataset_name: dataset.name.to_string(),
            })?
        } else {
            (
                bootstrap.unowned,
                match permit {
                    Some(permit) => permit,
                    None => match replaces {
                        Some(table) => self
                            .permit_to_replace(&dataset.name, table)
                            .await?
                            .context(DatasetChangedSnafu {
                                dataset_name: dataset.name.to_string(),
                            })?,
                        None => self.generation_lock(&dataset.name).await?,
                    },
                },
            )
        };
        if !permit.is_for(&dataset.name) {
            return Err(Error::UnableToDrainChanges {
                dataset_name: dataset.name.to_string(),
                source: DataFusionError::Internal(
                    "Generation permit belongs to another dataset".into(),
                ),
            });
        }
        let df = self
            .datafusion_ref
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Error::UnableToDrainChanges {
                dataset_name: dataset.name.to_string(),
                source: DataFusionError::Internal(
                    "DataFusion self-reference is not initialized".into(),
                ),
            })?;
        if rebind.is_none() {
            permit
                .drain_previous()
                .await
                .context(UnableToDrainChangesSnafu {
                    dataset_name: dataset.name.to_string(),
                })?;
        }
        let name = dataset.name.to_string();
        let (installed, follow_installed) = tokio::sync::watch::channel(false);
        let generation = permit
            .construct(&self.io_runtime, async move {
                let schema_guard = if let Some(rebind) = rebind {
                    df.evolve_accelerated_table_schema(
                        &dataset,
                        &setup.acceleration_settings,
                        rebind.checkpoint.as_ref(),
                        &rebind.plan,
                    )
                    .await
                    .map_err(DataFusionError::External)?;
                    Some(rebind.guard)
                } else {
                    None
                };
                let (mut table, ready_on_install) = match df
                    .build_accelerated_table(
                        &dataset,
                        Arc::clone(&source),
                        setup,
                        secrets,
                        bootstrap_status,
                        initial_partition_filters,
                        follow_installed,
                    )
                    .await
                {
                    Ok(table) => table,
                    // The table that would drain what the builder started is gone.
                    Err(error)
                        if matches!(
                            &error,
                            Error::UnableToBuildAcceleratedTable { source, .. }
                                if source.may_have_started_ingestion()
                        ) =>
                    {
                        return Ok(GenerationOwner::new(Err(error), unproven_cleanup));
                    }
                    Err(error) => return Err(DataFusionError::External(Box::new(error))),
                };
                let hook_result = if registration_hook {
                    source
                        .on_accelerated_table_registration(&dataset, &mut table)
                        .await
                        .context(AccelerationRegistrationSnafu)
                } else {
                    Ok(())
                };
                let table = Arc::new(table);
                let owner = Arc::clone(&table);
                Ok(GenerationOwner::new(
                    hook_result.map(|()| PreparedTable {
                        table,
                        ready_on_install,
                        _schema_guard: schema_guard,
                    }),
                    move || owner.begin_changes_drain(),
                ))
            })
            .await
            .map_err(|error| construction_error(error, name))?;
        Ok(PreparedAcceleratedTable {
            generation: generation.try_map(|result| result)?,
            bootstrap: bootstrap.owner,
            installed: Some(installed),
        })
    }

    async fn acceleration_setup(
        &self,
        dataset: &Dataset,
        source: &Arc<dyn DataConnector>,
        federated_read_table: FederatedTable,
    ) -> Result<AccelerationSetup> {
        tracing::trace!("Creating accelerated table {}", dataset.name);

        // A writable dataset writes through its source (or, for write-back, back to
        // it), so the source must accept writes, unless its writes stay in the
        // acceleration.
        let needs_source_writes = dataset.access().allows_write()
            && dataset.acceleration.as_ref().is_none_or(|acc| {
                acc.write_mode != spicepod::acceleration::WriteMode::Acceleration
            });

        let source_table_provider = if needs_source_writes {
            let read_write_provider = source
                .read_write_provider(&RuntimeConnectorContext::for_dataset(dataset), dataset)
                .await
                .ok_or_else(|| {
                    WriteProviderNotImplementedSnafu {
                        table_name: dataset.name.to_string(),
                    }
                    .build()
                })?
                .context(UnableToResolveTableProviderSnafu)?;
            let read_write_provider = table_provider_with_spicepod_metadata(
                read_write_provider,
                &dataset.metadata,
                &dataset.columns,
            );
            Arc::new(FederatedTable::new_unchecked(read_write_provider))
        } else {
            Arc::new(federated_read_table)
        };

        let source_schema = source_table_provider.schema();

        let acceleration_settings =
            dataset
                .acceleration
                .clone()
                .ok_or_else(|| Error::ExpectedAccelerationSettings {
                    name: dataset.name.to_string(),
                })?;

        let refresh_sql_str = dataset.refresh_sql();
        let (parsed_refresh_sql, refresh_schema) = if let Some(sql_str) = &refresh_sql_str {
            let (parsed, schema) = refresh_sql::parse_refresh_sql(
                dataset.name.clone(),
                sql_str.as_str(),
                Arc::clone(&source_schema),
            )
            .context(RefreshSqlSnafu)?;
            (Some(parsed), schema)
        } else {
            (None, Arc::clone(&source_schema))
        };

        let refresh_mode = source.resolve_refresh_mode(acceleration_settings.refresh_mode);
        if refresh_mode == RefreshMode::Caching {
            let connector = dataset.source();
            let is_http_connector =
                connector.eq_ignore_ascii_case("http") || connector.eq_ignore_ascii_case("https");
            let is_localpod_connector = connector.eq_ignore_ascii_case(LOCALPOD_DATACONNECTOR);
            ensure!(
                is_http_connector || is_localpod_connector,
                InvalidCachingRefreshModeSnafu {
                    dataset_name: dataset.name.to_string(),
                    connector: connector.to_string(),
                }
            );
        }

        // Get source constraints (primary keys) for upsert behavior.
        //
        // For caching mode with DuckDB/Cayenne: constraints enable upsert behavior
        // For caching mode with Arrow: constraints are required for InsertOp::Replace to work correctly
        //
        // While the source is unreachable (a deferred provider), the primary key the
        // acceleration was built with stands in, so writes after the source returns
        // match the existing keyed table.
        let source_constraints = source_table_provider.constraints();

        // PK/unique/index column names feed the schema-evolution classifier's
        // constraint guard: constraint columns must never be widened in place.
        let constraint_columns =
            dataset_constraint_columns(dataset, source_constraints, &source_schema);

        if matches!(refresh_mode, RefreshMode::Caching) {
            crate::accelerated::caching::extend_schema_with_cache_namespace(
                &dataset.name.to_string(),
                &refresh_schema,
            )
            .and_then(|schema| {
                crate::accelerated::caching::extend_schema_with_cache_request(
                    &dataset.name.to_string(),
                    &schema,
                )
            })
            .map_err(|source| Error::UnableToCreateDataAccelerator {
                source: crate::dataaccelerator::Error::InvalidConfiguration {
                    msg: source.to_string(),
                },
            })?;
            if acceleration_settings
                .caching_stale_while_revalidate_ttl
                .is_some()
                && let Some(results_cache) = &self.caching.results
            {
                ensure!(
                    results_cache.stale_while_revalidate_ttl().is_none(),
                    ConflictingStaleWhileRevalidateConfigSnafu {
                        dataset_name: dataset.name.to_string()
                    }
                );
            }
        }
        if refresh_mode == RefreshMode::Append
            && dataset.time_column.is_none()
            && acceleration_settings.engine != Engine::Cayenne
            && !source.supports_append_stream()
        {
            return Err(Error::AppendRequiresTimeColumn {
                from: dataset.from.clone(),
            });
        }
        let resolved_time = dataset.resolve_time_columns(source_schema.as_ref());
        let validation_refresh =
            refresh_with_resolved_time(Refresh::new(refresh_mode), &resolved_time);
        validation_refresh
            .validate_time_format(&dataset.name.to_string(), &refresh_schema)
            .context(InvalidTimeColumnTimeFormatSnafu)?;
        if let Some(sql) = dataset.retention_sql() {
            retention_sql::parse_retention_sql(&dataset.name, &sql, source_table_provider.schema())
                .context(RetentionSqlSnafu)?;
        }
        Ok(AccelerationSetup {
            source_table_provider,
            source_schema,
            acceleration_settings,
            parsed_refresh_sql,
            refresh_schema,
            refresh_mode,
            constraint_columns,
            resolved_time,
            stores: crate::dataconnector::sink::stores_of(dataset),
        })
    }

    /// Whether `dataset` would register over its acceleration with nothing evolved,
    /// recreated or refused if `source` returned `federated`. Changes nothing.
    pub(crate) async fn registers_unchanged(
        &self,
        dataset: &Dataset,
        source: &Arc<dyn DataConnector>,
        federated: FederatedTable,
    ) -> Result<bool> {
        let setup = self.acceleration_setup(dataset, source, federated).await?;
        let decision = self
            .schema_decision(
                dataset,
                &setup.acceleration_settings,
                &setup.refresh_schema,
                setup.refresh_mode,
                &setup.constraint_columns,
            )
            .await?;
        Ok(matches!(decision, SchemaDecision::Register(_)))
    }

    #[expect(clippy::too_many_arguments)]
    async fn build_accelerated_table(
        &self,
        dataset: &Dataset,
        source: Arc<dyn DataConnector>,
        setup: AccelerationSetup,
        secrets: Arc<TokioRwLock<Secrets>>,
        mut bootstrap_status: BootstrapStatus,
        initial_partition_filters: Option<Vec<datafusion_expr::Expr>>,
        mut installed: tokio::sync::watch::Receiver<bool>,
    ) -> Result<(AcceleratedTable, bool)> {
        let AccelerationSetup {
            source_table_provider,
            source_schema,
            acceleration_settings,
            parsed_refresh_sql,
            refresh_schema,
            refresh_mode,
            constraint_columns,
            resolved_time,
            stores,
        } = setup;
        // Retention and later builders read `dataset.time_column`; keep them on the
        // resolved names so a legacy `last_modified` alias is visible everywhere.
        let mut resolved_dataset = dataset.clone();
        resolved_dataset
            .time_column
            .clone_from(&resolved_time.time_column);
        resolved_dataset.time_format = resolved_time.time_format;
        resolved_dataset
            .time_partition_column
            .clone_from(&resolved_time.time_partition_column);
        resolved_dataset.time_partition_format = resolved_time.time_partition_format;
        let dataset = &resolved_dataset;
        // A deferred provider reports the primary key the checkpoint recorded, so an
        // acceleration registered while its source is down keeps its existing key.
        let source_constraints = source_table_provider.constraints();
        let evolved_schema = self
            .handle_schema_difference(
                dataset,
                &acceleration_settings,
                &refresh_schema,
                refresh_mode,
                &constraint_columns,
            )
            .await?;

        // Rebind the registration schema to the canonical schema (evolved, or
        // reordered to checkpoint order) BEFORE constraints/storage_schema/Refresh
        // are computed, so the registered provider schema, the engine table, and
        // the positional constraint indices stay aligned. Source-order registration
        // against a canonical-order engine table transposes columns through
        // `verify_schema` and DuckDB's positional `INSERT … SELECT *`.
        let schema_rebound = evolved_schema.is_some();
        let refresh_schema = evolved_schema.unwrap_or(refresh_schema);

        // When refresh_sql is used — or the registration schema was rebound to the
        // canonical order — the accelerated table has a different schema/field order
        // than the source. Remap constraint column indices from the source schema to
        // the refresh schema so that upsert/on_conflict still works correctly.
        let constraints = if parsed_refresh_sql.is_some() || schema_rebound {
            source_constraints.and_then(|c| {
                remap_constraints_to_refresh_schema(c, &source_schema, &refresh_schema)
            })
        } else {
            source_constraints.cloned()
        };

        // For caching mode, the underlying accelerator storage is augmented
        // with a hidden `__spice_cache_namespace` column so cached rows can be
        // scoped per-principal. The user-facing schema (and therefore query
        // planning, projection indices, and federation) continues to see only
        // the original columns. This is a breaking change: existing caching
        // accelerator storage from earlier Spice versions does not have the
        // column and must be deleted (e.g. drop the SQLite/Postgres/Cayenne
        // backing table) before upgrading.
        //
        // A Cayenne caching table also stores a hidden `__spice_cache_request`
        // column naming the request each row was fetched for, so eviction and
        // refresh keep a paginated response whole. It is nullable and marked
        // optional: a table created before it opens without it, and the cache
        // then declines responses that followed pages, as it did before.
        // Downgrading is not safe the same way: an earlier release ignores the
        // column, evicts a cached paginated response page by page and can serve
        // the pages it keeps as the whole response, so the caching acceleration's
        // data must be deleted before downgrading, as for the namespace column.
        let storage_schema = if matches!(refresh_mode, RefreshMode::Caching) {
            let invalid = |source: DataFusionError| Error::UnableToCreateDataAccelerator {
                source: crate::dataaccelerator::Error::InvalidConfiguration {
                    msg: source.to_string(),
                },
            };
            let schema = crate::accelerated::caching::extend_schema_with_cache_namespace(
                &dataset.name.to_string(),
                &refresh_schema,
            )
            .map_err(invalid)?;
            let schema = if acceleration_settings.engine == Engine::Cayenne {
                crate::accelerated::caching::extend_schema_with_cache_request(
                    &dataset.name.to_string(),
                    &schema,
                )
                .map_err(invalid)?
            } else {
                schema
            };
            Arc::new(schema)
        } else {
            Arc::clone(&refresh_schema)
        };

        let accelerated_table_provider = self
            .create_dataset_accelerator_table(
                dataset,
                &source_table_provider,
                Arc::clone(&storage_schema),
                constraints.as_ref(),
                &acceleration_settings,
                Arc::clone(&secrets),
            )
            .await?;

        // For RefreshMode::Snapshot, wrap the accelerator in a SwappableTableProvider
        // so the underlying provider can be replaced atomically when a newer snapshot
        // is loaded. The snapshot refresh state captures everything `RefreshTask` needs
        // to query the snapshot store and rebuild the provider on reload.
        let (accelerated_table_provider, snapshot_refresh_state) =
            if matches!(refresh_mode, RefreshMode::Snapshot) {
                let snapshot_state = build_snapshot_refresh_state(
                    self,
                    dataset,
                    Arc::clone(&refresh_schema),
                    constraints.clone(),
                    &acceleration_settings,
                    Arc::clone(&secrets),
                    Arc::clone(&accelerated_table_provider),
                    bootstrap_status.loaded_snapshot_id(),
                )
                .await?;
                let swappable: Arc<dyn TableProvider> =
                    Arc::clone(&snapshot_state.swappable_provider) as Arc<dyn TableProvider>;
                (swappable, Some(snapshot_state))
            } else {
                (accelerated_table_provider, None)
            };

        // OTLP has a fixed schema even when search wraps its connector. A
        // generic sink may still be waiting for its first write to supply one.
        let sink_without_load = refresh_mode != RefreshMode::Snapshot
            && (source.as_any().is::<SinkConnector>()
                || (refresh_mode == RefreshMode::Disabled
                    && !source_table_provider.awaits_source()
                    && stores
                        .is_some_and(|store| store.kind == crate::otlp_datasets::StoreKind::Otlp)));

        // If the source is deferred (e.g. a Databricks U2M connector that hasn't been triggered
        // yet), the `FederatedTable` holds only a placeholder schema/provider — not a real
        // access-verified source. In that case, force `OnLoad` so the dataset isn't marked ready
        // with a fake schema. Once the deferred connector is triggered, the source will be
        // re-initialized with a real provider.
        let effective_ready_state = if refresh_mode == RefreshMode::Caching || sink_without_load {
            // Until installation or replica catch-up, a sink's empty source
            // cannot answer queries on behalf of its acceleration.
            ReadyState::OnLoad
        } else if source.as_any().is::<DeferredConnector>() {
            if dataset.ready_state != ReadyState::OnLoad {
                tracing::warn!(
                    "Dataset {dataset_name}: configured ready_state '{configured}' is overridden to '{forced}' because the source connector is deferred (e.g. awaiting interactive auth); the dataset will be marked ready only after the initial load completes.",
                    dataset_name = dataset.name,
                    configured = dataset.ready_state,
                    forced = ReadyState::OnLoad,
                );
            }
            ReadyState::OnLoad
        } else {
            dataset.ready_state
        };

        // Subscribed before the table is built, so a bad `s3_queue_url` fails the
        // dataset before its first refresh starts.
        let snapshot_subscription = match &snapshot_refresh_state {
            Some(state) => {
                let subscription = match bootstrap_status.take_snapshot_subscription() {
                    Some(subscription) => Some(subscription),
                    None => {
                        self.subscribe_to_snapshot_notifications(
                            dataset,
                            &acceleration_settings.snapshot_behavior,
                            state,
                        )
                        .await?
                    }
                };
                subscription.map(|subscription| (subscription, state.clone()))
            }
            None => None,
        };

        // Caches fetch on demand. Sinks are handled once the writer role is
        // known. Other tables can serve an existing checkpoint before refresh.
        let is_sink = runtime_acceleration::acceleration::is_sink_connector(dataset.source());
        let mut initial_load_complete = refresh_mode == RefreshMode::Caching;
        let mut initial_status = None;
        if !sink_without_load
            && !initial_load_complete
            && !self.holds_no_acceleration()
            && let Ok(checkpoint) = dataset_checkpointer(
                dataset,
                self.accelerator_engine_registry(),
                OpenOption::OpenExisting,
                acceleration_settings.snapshot_behavior.clone(),
            )
            .await
            && checkpoint.exists().await
        {
            // For CDC we let connector/stream to decide when dataset is ready.
            //
            // A dataset that reads snapshots (`file_format: snapshot`) is ready only once it
            // has restored a snapshot in this process: a copy left from an earlier run can be
            // arbitrarily old, or from a location the dataset no longer reads.
            let delay_initial_ready = matches!(refresh_mode, RefreshMode::Changes)
                || (dataset.is_snapshot_source()
                    && bootstrap_status.loaded_snapshot_id().is_none());

            if !delay_initial_ready {
                // The existing acceleration serves scans from here on. Readiness under
                // `ready_state: on_schema_resolved` also promises the source was reached,
                // so while the source has not been reached the accelerated table's builder
                // marks the dataset ready once it is. A source reached with a different
                // schema has been reached: that dataset is ready now, serving the
                // acceleration's schema.
                // Until then it reports `Initializing` rather than the `Refreshing` set
                // before registration: no refresh may be due, and one that is reports
                // `Refreshing` itself when it starts.
                let awaits_source = effective_ready_state == ReadyState::OnSchemaResolved
                    && source_table_provider.awaits_source();
                //
                // Reported when the refresher starts rather than here: the dataset's search
                // indexes are rebuilt from the acceleration first, and it is not registered
                // until they are, so reporting it ready now would let `/v1/ready` answer while
                // queries against it still fail.
                initial_status = Some(if awaits_source {
                    status::ComponentStatus::Initializing
                } else {
                    status::ComponentStatus::Ready
                });
                initial_load_complete = true;
            }
        }

        let mut refresh = refresh_with_resolved_time(
            Refresh::new(refresh_mode).with_retry(
                dataset.refresh_retry_enabled(),
                dataset.refresh_retry_max_attempts(),
            ),
            &resolved_time,
        );
        if let Some(sql) = parsed_refresh_sql {
            refresh = refresh.refresh_sql(sql);
        }
        if let Some(check_interval) = dataset.refresh_check_interval() {
            refresh = refresh.check_interval(check_interval);
        } else if matches!(refresh_mode, RefreshMode::Snapshot) {
            // Snapshot mode polls the snapshot store for newer snapshots; if the
            // user did not configure a polling interval, fall back to a sensible
            // default so the dataset stays current without requiring manual config.
            tracing::info!(
                dataset = %dataset.name,
                interval_secs = DEFAULT_SNAPSHOT_REFRESH_CHECK_INTERVAL.as_secs(),
                "refresh_mode: snapshot - using default refresh_check_interval"
            );
            refresh = refresh.check_interval(DEFAULT_SNAPSHOT_REFRESH_CHECK_INTERVAL);
        }
        if let Some(max_jitter) = dataset.refresh_max_jitter() {
            refresh = refresh.max_jitter(max_jitter);
        }
        if let Some(append_overlap) = acceleration_settings.refresh_append_overlap {
            refresh = refresh.append_overlap(append_overlap);
        }
        refresh = refresh.versions_by_time(
            acceleration_settings
                .orders_versions_by_time(resolved_time.time_column.as_deref(), refresh_mode)
                .then(|| VersionsByTime {
                    // An unpartitioned Cayenne table resolves a full refresh's repeated
                    // keys as it writes them, ordered by the row versions the refresh
                    // supplies: in file mode after writing, in memory mode over the
                    // buffered write. With `cayenne_pk_conflict_detection: none` it
                    // resolves no keys and keeps every row, which that setting reserves
                    // for a source whose keys are unique. The refresh asks the table itself
                    // whether it takes an append's versions.
                    versions_resolved_after_write: acceleration_settings.engine == Engine::Cayenne
                        && acceleration_settings.partition_by.is_empty(),
                }),
        );
        if let Some(caching_ttl) = acceleration_settings.caching_ttl {
            refresh = refresh.caching_ttl(caching_ttl);
        }

        // we must not fetch data older than the explicitly set refresh data window or retention period
        let explicit_refresh_data_window = dataset.refresh_data_window();
        let refresh_data_window = explicit_refresh_data_window.or(dataset.retention_period());

        if let Some(refresh_data_window) = refresh_data_window {
            refresh = refresh
                .period(refresh_data_window)
                .period_keeps_null_time(explicit_refresh_data_window.is_none());
        }
        refresh
            .validate_time_format(&dataset.name.to_string(), &refresh_schema)
            .context(InvalidTimeColumnTimeFormatSnafu)?;

        // A change stream applies whatever its source sends, so on a cluster
        // executor it is scoped to the partitions the executor serves, when its
        // connector supports that.
        let partition_scope = initial_partition_filters
            .as_ref()
            .filter(|_| {
                refresh_mode == RefreshMode::Changes && source.supports_partitioned_changes()
            })
            .map(|filters| PartitionScope::new(filters.clone()));

        // Apply initial partition filters before the refresher starts to avoid a race
        // where the first refresh runs without partition filters. `Some(empty)`
        // (executor owns no partition of this table) is preserved so the refresh
        // loads no rows rather than the entire source table.
        if let Some(filters) = initial_partition_filters {
            use crate::accelerated::refresh::{RefreshSQL, RefreshSQLColumns};
            if let Some(ref mut sql) = refresh.sql {
                sql.set_partition_filters(Some(filters));
            } else {
                let mut sql =
                    RefreshSQL::new(dataset.name.clone(), RefreshSQLColumns::All, vec![], None);
                sql.set_partition_filters(Some(filters));
                refresh = refresh.refresh_sql(sql);
            }
        }

        let retention_delete_expr = match dataset.retention_sql() {
            Some(retention_sql) => {
                let parsed = retention_sql::parse_retention_sql(
                    &dataset.name,
                    retention_sql.as_str(),
                    source_table_provider.schema(),
                )
                .context(RetentionSqlSnafu)?;

                Some(parsed.delete_expr)
            }
            None => None,
        };

        // Create the accelerator write mutex early so it can be shared between the DataConnector, Refresher and the AcceleratedTable.
        let accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock> =
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new());

        let mut accelerated_table_builder = AcceleratedTable::builder(
            Arc::clone(&self.runtime_status),
            dataset.name.clone(),
            Arc::clone(&source_table_provider),
            dataset.source().to_string(),
            Arc::clone(&accelerated_table_provider),
            refresh,
            self.io_runtime.clone(),
        );
        accelerated_table_builder.cpu_runtime(self.refresh_runtime().cloned());
        accelerated_table_builder.cdc_apply_runtime(self.cdc_apply_runtime().cloned());
        accelerated_table_builder.cluster_role(self.cluster_config.effective_role());
        accelerated_table_builder.accelerator_write_mutex(Arc::clone(&accelerator_write_mutex));
        if let Some(grouping) = append_grouping(
            &acceleration_settings,
            &source_table_provider,
            &accelerated_table_provider,
            &self.ctx,
        ) {
            accelerated_table_builder.groups_appends_by(grouping);
        }
        // A file-backed, unpartitioned Cayenne table orders concurrent writes
        // under its own write lock and commits them together.
        if acceleration_settings.engine == Engine::Cayenne
            && !matches!(acceleration_settings.mode, Mode::Memory)
            && acceleration_settings.partition_by.is_empty()
        {
            accelerated_table_builder.orders_concurrent_direct_writes();
        }
        // In a cluster whose executors share the acceleration through one
        // location, any executor serves any of its partitions.
        if self.cluster_config.effective_role().is_some()
            && let Some(accelerator) = self
                .accelerator_engine_registry
                .get_accelerator_engine(acceleration_settings.engine)
                .await
            && accelerator.executors_share(dataset)
        {
            accelerated_table_builder.executors_share();
        }
        accelerated_table_builder.data_update_publisher(Some(
            crate::dataupdate::DataUpdatePublisher::new(
                self.data_update_broadcaster.clone(),
                qualify_dataset_reference(dataset.name.clone()),
            ),
        ));
        accelerated_table_builder.cdc_param_overrides(
            crate::accelerated::refresh_task::changes::extract_cdc_param_overrides(
                &acceleration_settings.params,
            )
            .map(Arc::new),
        );
        if matches!(refresh_mode, RefreshMode::Caching) {
            // Hide the storage-only namespace column from query planning. Users
            // see the same columns they would have seen pre-isolation.
            accelerated_table_builder.user_facing_schema(Arc::clone(&refresh_schema));
        }
        if full_refresh_takes_source_schema_changes(
            dataset,
            &acceleration_settings,
            refresh_mode,
            self.cluster_config.effective_role().is_some(),
        ) {
            let dataset_arc = Arc::new(dataset.clone());
            accelerated_table_builder.source_schema_evolution(SourceSchemaEvolution::new(
                ConnectorRefreshSource::new_arc(Arc::clone(&source), Arc::clone(&dataset_arc)),
                Arc::new(dataset.spec.clone()),
                dataset_arc,
                constraint_columns.clone(),
            ));
        }

        let retention_builder = Retention::builder(dataset.name.to_string())
            .time_column(dataset.time_column.clone())
            .time_format(dataset.time_format)
            .time_partition_column(dataset.time_partition_column.clone())
            .time_partition_format(dataset.time_partition_format)
            .time_period(dataset.retention_period())
            .check_interval(dataset.retention_check_interval())
            .enabled(acceleration_settings.retention_check_enabled)
            .delete_expr(retention_delete_expr.clone());

        // Caching mode decides what bounds the accelerator in the block below, and
        // can install a policy derived from the caching parameters over this one — so
        // a refusal reported here would say nothing evicts while something does.
        // `caching_retention` reports that case instead, keyed on the
        // `declared_retention_runs` this produces.
        let retention = if matches!(refresh_mode, RefreshMode::Caching) {
            retention_builder.build_unreported()
        } else {
            retention_builder.build()
        };

        // Whether a retention task will actually run, which is not the same as
        // the dataset having configured one: the builder returns `None` for a
        // policy it cannot assemble — no `retention_check_interval`, no
        // `time_column`, no period or expression — and the caching branch below
        // has to tell "bounded" from "configured to be bounded".
        let declared_retention_runs = retention.is_some();

        if matches!(
            acceleration_settings.on_zero_results,
            ZeroResultsAction::UseSource
        ) && !matches!(refresh_mode, RefreshMode::Caching)
        {
            match crate::accelerated::FallbackRetentionKeep::from_configured(
                retention.as_ref(),
                retention_delete_expr.clone(),
            ) {
                Ok(keep) => {
                    // Cayenne hides expired `time_column` values at scan time
                    // whether or not the retention ticker runs. Other engines
                    // only need the extra cutoff when no scheduled worker
                    // inverts `retention_period`.
                    let apply_time_column_keep =
                        !declared_retention_runs || acceleration_settings.engine == Engine::Cayenne;
                    // Cayenne's scan-time builder keeps only whole seconds
                    // (`Duration::as_secs`). Using the full duration here would
                    // keep rows between `floor(period)` and `period` that
                    // Cayenne already hides.
                    let time_period = match (
                        acceleration_settings.engine == Engine::Cayenne,
                        dataset.retention_period(),
                    ) {
                        (true, Some(period)) => Some(Duration::from_secs(period.as_secs())),
                        (_, period) => period,
                    };
                    let keep = crate::accelerated::FallbackRetentionKeep::with_time_column_keep(
                        keep,
                        apply_time_column_keep,
                        time_period,
                        dataset.time_column.clone(),
                        dataset.time_format,
                    );
                    if let Some(keep) = keep {
                        keep.validate(&source_table_provider.schema()).context(
                            RetentionUseSourceUntranslatableSnafu {
                                dataset_name: dataset.name.to_string(),
                                connector: dataset.source().to_string(),
                            },
                        )?;
                        accelerated_table_builder.fallback_retention_keep(Some(keep));
                    }
                }
                Err(source) => {
                    return Err(Error::RetentionUseSourceUntranslatable {
                        dataset_name: dataset.name.to_string(),
                        connector: dataset.source().to_string(),
                        source,
                    });
                }
            }
        } else if let Some(delete_expr) = retention_delete_expr.as_ref()
            && let Err(err) = crate::accelerated::ensure_no_fallible_implicit_cast(
                delete_expr,
                &source_table_provider.schema(),
            )
        {
            // Without a source fallback nothing reads evicted rows back, so this
            // is not refused. The retention pass will still fail on every row
            // the cast cannot convert, so say so once here instead of leaving
            // only the per-pass retention errors.
            tracing::warn!(
                "Dataset {}: `retention_sql` will fail when retention runs on rows it cannot convert: {err}",
                dataset.name
            );
        }

        accelerated_table_builder.retention(retention);

        accelerated_table_builder
            .zero_results_action(acceleration_settings.on_zero_results.clone());

        accelerated_table_builder.refresh_on_startup(acceleration_settings.refresh_on_startup);

        accelerated_table_builder.caching(Some(Arc::clone(&self.caching)));

        // For caching mode, set the TTL (max_age) and stale_while_revalidate from params
        if refresh_mode == RefreshMode::Caching {
            // Check for conflicting stale_while_revalidate configuration
            if acceleration_settings
                .caching_stale_while_revalidate_ttl
                .is_some()
                && let Some(results_cache) = &self.caching.results
            {
                ensure!(
                    results_cache.stale_while_revalidate_ttl().is_none(),
                    ConflictingStaleWhileRevalidateConfigSnafu {
                        dataset_name: dataset.name.to_string(),
                    }
                );
            }

            // A caching accelerator's retention is enforced by
            // `accelerated::caching_eviction`, attached as a retention filter by
            // the accelerated-table builder. A `retention_period` or
            // `retention_sql` the user sets still applies, but is evaluated per
            // cache entry rather than per row: a cached response can span
            // several rows (a paginated one is fetched a page at a time), and a
            // row-level delete could take part of one and leave the rest to be
            // served as though it were the whole response.
            //
            // Nothing in the caching read path removes an entry, so the
            // accelerator is bounded by a retention policy, a cache budget, or
            // nothing at all.
            match caching_retention::caching_retention(
                acceleration_settings.caching_stale_if_error,
                acceleration_settings.caching_ttl,
                acceleration_settings.caching_stale_while_revalidate_ttl,
                declared_retention_runs,
                acceleration_settings.caching_max_size.is_some()
                    || acceleration_settings.caching_max_items.is_some(),
            ) {
                caching_retention::CachingRetention::Derive {
                    period,
                    check_interval,
                } => {
                    if dataset.retention_period().is_some() {
                        tracing::warn!(
                            dataset = %dataset.name,
                            "User-specified retention_period is overridden by automatic cache retention in caching mode",
                        );
                    }

                    let cache_retention = Retention::builder(dataset.name.to_string())
                        .time_column(Some(crate::accelerated::caching::CACHE_REFRESHED_AT_COLUMN))
                        .time_period(Some(period))
                        .check_interval(Some(check_interval))
                        .enabled(true)
                        .build();

                    accelerated_table_builder.retention(cache_retention);
                }
                // Nothing to install: the accelerator is already bounded, either
                // by the dataset's own policy built above this block — which can
                // bound a stale-on-error cache — or by a cache budget, whose
                // entry-aware eviction the accelerated-table builder installs
                // below.
                caching_retention::CachingRetention::LeaveDeclared
                | caching_retention::CachingRetention::BoundedByCacheLimit => {}
                caching_retention::CachingRetention::Unbounded => {
                    tracing::warn!(
                        "{}",
                        caching_retention::unbounded_caching_retention_warning(
                            &dataset.name.to_string()
                        )
                    );
                }
            }

            accelerated_table_builder.caching_ttl(acceleration_settings.caching_ttl);
            accelerated_table_builder.caching_stale_while_revalidate_ttl(
                acceleration_settings.caching_stale_while_revalidate_ttl,
            );
            accelerated_table_builder
                .caching_stale_if_error(acceleration_settings.caching_stale_if_error);
            accelerated_table_builder
                .caching_max_size_bytes(acceleration_settings.caching_max_size);
            accelerated_table_builder.caching_max_items(acceleration_settings.caching_max_items);
        }

        // Get the acceleration layout (used for snapshots and size metrics)
        let acceleration_layout =
            get_acceleration_layout(dataset, &self.accelerator_engine_registry)
                .await
                .ok();

        if acceleration_settings.snapshot_behavior.create_enabled() {
            if let Some(ref layout) = acceleration_layout {
                if layout.is_enabled() {
                    // Resolve any engine-specific snapshot engine override
                    // (e.g. CayenneSnapshotEngine) so the upload pipeline
                    // ships the engine's preferred archive format.
                    let snapshot_engine_override = match self
                        .accelerator_engine_registry
                        .get_accelerator_engine(acceleration_settings.engine)
                        .await
                    {
                        Some(accel) => accel.snapshot_engine_for_source(dataset).await,
                        None => None,
                    };
                    if let Some(snapshot_config) = build_snapshot_creation_config(
                        dataset,
                        &acceleration_settings,
                        refresh_mode,
                        layout.clone(),
                        snapshot_engine_override,
                    )
                    .await?
                    {
                        self.snapshot_writers.lock().insert(
                            resolve_table_reference(dataset.name.clone()),
                            Arc::downgrade(&snapshot_config.manager),
                        );
                        accelerated_table_builder.snapshot_creation_config(Some(snapshot_config));
                    }
                } else {
                    tracing::warn!(
                        "Dataset {} accelerator does not support snapshots.",
                        dataset.name
                    );
                }
            } else {
                tracing::warn!(
                    "Dataset {} is not file accelerated. Snapshot creation is not supported.",
                    dataset.name
                );
            }
        }

        accelerated_table_builder.snapshot_refresh_state(snapshot_refresh_state);

        // Pass the acceleration layout for size metrics
        if let Some(layout) = acceleration_layout {
            accelerated_table_builder.acceleration_layout(layout);
        }

        // An instance that holds no acceleration records no load of it.
        accelerated_table_builder.checkpointer_opt(if self.holds_no_acceleration() {
            None
        } else {
            dataset_checkpointer(
                dataset,
                self.accelerator_engine_registry(),
                OpenOption::CreateIfNotExists,
                acceleration_settings.snapshot_behavior.clone(),
            )
            .await
            .ok()
        });

        // An append refresh of a source that records its commits (Iceberg) follows
        // them from the snapshot it last loaded.
        if matches!(refresh_mode, RefreshMode::Append) && !self.holds_no_acceleration() {
            accelerated_table_builder.append_cursor_store(
                crate::dataaccelerator::spice_sys::append_cursor_store(dataset).await,
            );
        }

        if let Some(initial_status) = initial_status {
            accelerated_table_builder.initial_status(initial_status);
        }

        // Caching mode requires federation to be disabled so that queries go through
        // AcceleratedTable::scan to trigger the cache miss/hit logic
        if acceleration_settings.disable_federation || matches!(refresh_mode, RefreshMode::Caching)
        {
            accelerated_table_builder.disable_federation();
        }

        accelerated_table_builder.schema_from_write(
            source
                .as_any()
                .downcast_ref::<SinkConnector>()
                .is_some_and(SinkConnector::is_from_first_write),
        );

        if let Some(semaphore) = &self.acceleration_refresh_semaphore {
            accelerated_table_builder.refresh_semaphore(Arc::clone(semaphore));
        }

        if let Some(ref resource_monitor) = self.resource_monitor {
            accelerated_table_builder.with_resource_monitor(resource_monitor.clone());
        }

        accelerated_table_builder.with_query_runtime_env(self.ctx.runtime_env());

        if let Some(metrics) = &self.metrics {
            accelerated_table_builder.metrics(metrics.clone());
        }

        let federated = Arc::clone(&source_table_provider);
        let writer_change = WriterRoleChange::Dataset(dataset.name.clone());
        let (writer_role, replica) = self
            .configure_shared_acceleration(
                dataset,
                &accelerated_table_provider,
                &mut accelerated_table_builder,
                &writer_change,
                Some(installed.clone()),
            )
            .await?;
        // A sink has no source rows to fall back to. A replica must wait for
        // the writer and catch up any local indexes before serving scans.
        if is_sink && replica {
            accelerated_table_builder.ready_state(ReadyState::OnLoad);
        } else {
            accelerated_table_builder.ready_state(effective_ready_state);
        }
        // Replicas wait for the writer and index replay. The scheduler waits
        // for the executors that load the partitions.
        let local_sink =
            sink_without_load && !replica && !accelerated_table_builder.loaded_by_executors();
        let ready_on_install = refresh_mode == RefreshMode::Caching || local_sink;
        // A sink running an empty append refresh can serve its rows even
        // while a scheduled delay holds up the first refresh on hot reload.
        accelerated_table_builder.initial_load_complete(
            initial_load_complete || (local_sink && refresh_mode != RefreshMode::Disabled),
        );
        if replica {
            // Never polled: the refresh that would consume it does not start.
            match refresh_mode {
                RefreshMode::Changes => {
                    accelerated_table_builder.changes_stream(futures::stream::empty().boxed());
                }
                RefreshMode::Append if dataset.time_column.is_none() => {
                    accelerated_table_builder.append_stream(futures::stream::empty().boxed());
                }
                _ => {}
            }
        }

        if refresh_mode == RefreshMode::Changes && !replica {
            // Make the dataset's `on_schema_change` policy + constraint columns
            // available to the CDC apply loop before the changes stream starts.
            // Connectors (e.g. Debezium) may have pre-installed a default; this
            // registration-path install carries the richer constraint set and wins.
            install_cdc_schema_evolution(
                &dataset.name,
                CdcSchemaEvolution {
                    policy: dataset.on_schema_change,
                    constraint_columns: constraint_columns.clone(),
                },
            );

            // Observed before the stream exists, so the CDC writer — the only
            // writer on this path — cannot have touched the acceleration yet.
            // A source that cannot place an acceleration's contents has to
            // assume they may be hiding rows deleted at the source; this is how
            // it recognizes a load that starts from nothing instead. See
            // `AccelerationContents`.
            let mut acceleration =
                probe_acceleration_contents(&accelerated_table_provider, &dataset.name).await;
            // Kept rows of a scoped acceleration may belong to partitions this
            // executor no longer serves, so the source rebuilds it instead of
            // resuming on them.
            if partition_scope.is_some() && acceleration == AccelerationContents::NonEmpty {
                acceleration = AccelerationContents::Unknown;
            }

            let changes_stream = source
                .changes_stream(
                    &RuntimeConnectorContext::for_dataset(dataset),
                    Arc::clone(&source_table_provider) as Arc<dyn FederatedTableProvider>,
                    dataset,
                    acceleration,
                )
                .await;

            if let Some(changes_stream) = changes_stream {
                let changes_stream = match &partition_scope {
                    Some(scope) => {
                        accelerated_table_builder.partition_scope(Arc::clone(scope));
                        scope_changes(changes_stream, Arc::clone(scope))
                    }
                    None => changes_stream,
                };
                accelerated_table_builder.changes_stream(changes_stream);
            }
        }

        // For append mode without time_column, attach the source's append_stream
        // when available (e.g. Kafka). This enables streaming append into any
        // accelerator engine, including Cayenne. When the source does not
        // provide an append_stream, Cayenne falls back to its own validation
        // (supports primary_key); other engines require time_column.
        if refresh_mode == RefreshMode::Append && dataset.time_column.is_none() && !replica {
            if let Some(append_stream) = source.append_stream(source_table_provider) {
                accelerated_table_builder.append_stream(append_stream);
            } else if acceleration_settings.engine != Engine::Cayenne {
                return Err(Error::AppendRequiresTimeColumn {
                    from: dataset.from.clone(),
                });
            }
        }

        // If this is a localpod accelerated table, attempt to synchronize refreshes with the parent table
        if dataset.source() == LOCALPOD_DATACONNECTOR {
            self.attempt_to_synchronize_accelerated_table(&mut accelerated_table_builder, dataset)
                .await;
        }

        // Its rows arrive only by write, so a refresh must never replace them.
        if is_sink {
            accelerated_table_builder.source_reads_no_rows();
        }
        // Recorded on the table, so what it stores is known whatever state its federated
        // source is in, such as deferred on a schema change (`crate::otlp_datasets::connector_store`).
        if let Some(store) = stores {
            accelerated_table_builder.source_contract(Arc::new(store));
        }
        match select_accelerated_write_mode(
            dataset.source(),
            dataset.access().allows_write(),
            acceleration_settings.write_mode,
        ) {
            AcceleratedWriteMode::AcceleratorOnly => {
                accelerated_table_builder.write_to_accelerator_only();
            }
            AcceleratedWriteMode::WriteBack => {
                accelerated_table_builder.write_back();
                // Give the delivery worker a connector-owned deliverer when the
                // source provides one (Postgres owns each delivery transaction so
                // it can stamp its id for the CDC echo filter). `None` keeps the
                // worker's `TableProvider` delivery unchanged. A non-durable or
                // non-Postgres source returns `None` here without connecting.
                // `Some(Err(_))` means the dataset needs one but it could not be
                // set up — that fails dataset setup rather than silently falling
                // back to unsuppressed delivery.
                let write_back_deliverer = source
                    .write_back_deliverer(&RuntimeConnectorContext::for_dataset(dataset), dataset)
                    .await
                    .transpose()
                    .context(UnableToGetWriteBackDelivererSnafu)?;
                accelerated_table_builder.write_back_deliverer(write_back_deliverer);
            }
            AcceleratedWriteMode::WriteThrough => {
                // Source-sync write; the accelerator catches up through the refresh
                // mechanism (WAL replication for `refresh_mode: changes`, periodic
                // refresh otherwise). `WriteMode::WriteThrough` is the default builder
                // state, so no method call is required here.
                //
                // Note: this is intentionally *not* the dual atomic write path
                // (`builder.dual_write()`). That path is reserved for the Iceberg
                // federated catalog cache use case where no refresh stream propagates
                // writes to the accelerator. See spiceai/spiceai#10960.
            }
        }

        accelerated_table_builder.bootstrap_status(bootstrap_status);

        // Check if this is an S3 Express One Zone acceleration (Cayenne with S3 Express config)
        // This is used for better error messages when S3 Express upload fails
        let is_s3_express_acceleration = acceleration_settings.engine == Engine::Cayenne
            && (acceleration_settings
                .params
                .get("cayenne_file_path")
                .is_some_and(|path| runtime_object_store::is_s3_express_path(path))
                || acceleration_settings
                    .params
                    .contains_key("cayenne_s3_zone_ids"));
        accelerated_table_builder.s3_express_acceleration(is_s3_express_acceleration);

        // The engine rewrites some incoming types at table creation because its storage
        // format cannot hold them (DuckDB stores every TIMESTAMPTZ at microsecond
        // precision, Cayenne/Vortex has no half-precision float). The refresh sink
        // compares the incoming schema against the accelerated one, so without these
        // rules it reports the engine's own type as the acceleration lagging the source.
        let change_sink_engine = self
            .accelerator_engine_registry
            .get_accelerator_engine(acceleration_settings.engine)
            .await;
        let engine_type_rewrites = change_sink_engine
            .as_ref()
            .map_or::<arrow_tools::type_rewrite::TypeRewriteRules, _>(
            &[],
            |accel| accel.type_rewrite_rules(),
        );
        accelerated_table_builder.engine_type_rewrites(engine_type_rewrites);
        accelerated_table_builder.change_sink_engine(change_sink_engine);
        accelerated_table_builder.cache_memory_pool(Arc::clone(self.ctx.task_ctx().memory_pool()));

        accelerated_table_builder.replaces_served_table(self.table_exists(&dataset.name));
        let per_instance =
            has_per_instance_full_text(dataset, refresh_mode, dataset.runtime().cayenne_vnext());
        if per_instance {
            accelerated_table_builder.full_text_per_instance();
        }
        let awaits_source = per_instance
            && !replica
            && !accelerated_table_builder.loaded_by_executors()
            && matches!(&*federated, FederatedTable::Deferred(_));
        if awaits_source {
            accelerated_table_builder.full_text_awaits_source();
        }

        source
            .on_accelerator_setup(dataset, &mut accelerated_table_builder)
            .await
            .context(AccelerationRegistrationSnafu)?;

        let mut accelerated_table = accelerated_table_builder.build().await.context(
            UnableToBuildAcceleratedTableSnafu {
                dataset_name: dataset.name.to_string(),
            },
        )?;
        if awaits_source {
            accelerated_table.attach_task(self.io_runtime.spawn(request_reload_on_recovery(
                Arc::new(dataset.clone()),
                Arc::clone(&source),
                installed.clone(),
                self.writer_role_changes.clone(),
            )));
        }
        if let Some(role) = writer_role {
            let watch = watch_writer_role(
                role,
                !replica,
                writer_change,
                self.writer_role_changes.clone(),
            );
            accelerated_table.attach_task(self.io_runtime.spawn(async move {
                if installed.wait_for(|installed| *installed).await.is_ok() {
                    watch.await;
                }
            }));
        }

        if let Some((subscription, state)) = snapshot_subscription
            && let Some(requester) = accelerated_table.refresh_requester()
            && let Some(completion) = accelerated_table.refresher().refresh_completion()
        {
            accelerated_table.attach_task(self.io_runtime.spawn(reload_on_snapshot_notifications(
                subscription,
                move || state.current_loaded_id(),
                requester,
                completion,
            )));
        }

        Ok((accelerated_table, ready_on_install))
    }

    /// Subscribe a `refresh_mode: snapshot` dataset to its snapshot location's
    /// S3 event notifications, when the `s3_queue_url` in the dataset's snapshot
    /// params names the SQS queue that receives them. `None` when no queue is
    /// configured, and on a scheduler, which loads no accelerations itself.
    async fn subscribe_to_snapshot_notifications(
        &self,
        dataset: &Dataset,
        snapshot_behavior: &SnapshotBehavior,
        state: &SnapshotRefreshState,
    ) -> Result<Option<Subscription>> {
        let Some(notifications) = self.snapshot_notifications() else {
            return Ok(None);
        };
        notifications
            .subscribe_for_behavior(snapshot_behavior, &state.manager)
            .await
            .context(SnapshotNotificationsConfigSnafu {
                dataset_name: dataset.name.to_string(),
            })
    }

    /// Sets the `runtime.state.location` that snapshot queue subscriptions
    /// resolve against.
    pub(crate) fn set_runtime_state_location(&self, location: Option<String>) {
        self.snapshot_notifications
            .set_runtime_state_location(location);
    }

    /// Whether `acceleration` is one the cluster's executors serve whole, so this
    /// scheduler marks it ready once it is registered.
    ///
    /// An enabled acceleration without `partition_by` is not partition-sharded: each
    /// executor loads all of it and a query reads it from one executor. The scheduler
    /// loads none of it and no partition acks arrive for it (those come only for
    /// partitions), so without this it would stay `Refreshing` and `/v1/ready` would
    /// never answer ready.
    fn executors_serve_unpartitioned(&self, acceleration: Option<&Acceleration>) -> bool {
        matches!(
            self.cluster_config.effective_role(),
            Some(crate::config::ClusterRole::Scheduler)
        ) && acceleration.is_some_and(|acc| acc.enabled && acc.partition_by.is_empty())
    }

    /// The queue consumers shared by local snapshot bootstrap and refresh.
    pub(crate) fn snapshot_notifications(&self) -> Option<Arc<SnapshotNotifications>> {
        if matches!(
            self.cluster_config.effective_role(),
            Some(crate::config::ClusterRole::Scheduler)
        ) {
            return None;
        }
        Some(Arc::clone(&self.snapshot_notifications))
    }

    // Compare the checkpoint schema (from the previous run) against the source/refresh
    // schema and reconcile any difference per the dataset's `on_schema_change` policy:
    //
    // - `block` (default): today's behavior verbatim — only `file_update` mode acts,
    //   by snapshotting the current file and recreating the acceleration.
    // - Other policies: classify the change. A widening change inside the policy's
    //   evolution set is applied IN PLACE via `DataAccelerator::evolve_table_schema`
    //   (+ checkpoint update), returning the canonical evolved schema so the caller
    //   rebinds registration to it. Anything the policy did not evolve degrades
    //   loudly: `file_update` keeps its drop-recreate contract, `file` mode keeps the
    //   existing acceleration (block-equivalent), and `fail` returns an actionable
    //   error (the load retry loop self-heals if the source schema reverts).
    // - When the schemas match by name-set but the source field order drifted from
    //   the checkpoint, returns the refresh schema reordered to checkpoint order so
    //   registration is canonically ordered on every restart.
    //
    // We read the schema from the checkpoint rather than from accelerated_table_provider
    // because the provider reports the schema it was *created with* (refresh_schema),
    // not the actual schema stored in the acceleration file.
    //
    // Normalize Dictionary types in refresh_schema the same way create_accelerator_table
    // does, so that Dictionary→value type normalization doesn't trigger a false mismatch.
    //
    // Schema-evolution comparisons restrict the (canonical, possibly fuller) checkpoint
    // schema to the materialized refresh-schema columns via `restrict_schema_to` so that
    // non-materialized `refresh_sql` columns are not mis-classified as removed.
    async fn schema_decision(
        &self,
        dataset: &Dataset,
        acceleration_settings: &Acceleration,
        refresh_schema: &Arc<Schema>,
        refresh_mode: RefreshMode,
        constraint_columns: &[String],
    ) -> Result<SchemaDecision, Error> {
        // An instance that holds no acceleration has no stored schema to reconcile.
        if self.holds_no_acceleration() {
            return Ok(SchemaDecision::Register(None));
        }
        let policy = dataset.on_schema_change;
        let is_file_update =
            acceleration_settings.mode == Mode::FileUpdate && refresh_mode != RefreshMode::Disabled;

        // Whether a change the in-place policy can't evolve should drop + recreate the table
        // (`file_update` mode, or `on_schema_change: drop_and_recreate` under `refresh_mode:
        // full` on a recreate-capable engine; a full refresh re-fetches every row, so dropping
        // loses no un-recoverable data). This is the same helper the initial-load and reload
        // schema-mismatch gates consult, so "bypass the deferred-mismatch gate" and "recreate
        // here" cannot disagree.
        let allow_recreate =
            recreates_on_schema_mismatch(acceleration_settings, policy, refresh_mode);

        // `block` consults no classifier and reads the checkpoint only on the
        // file_update path — today's code paths verbatim.
        if policy == OnSchemaChange::Block && !is_file_update {
            return Ok(SchemaDecision::Register(None));
        }

        let Ok(cp) = dataset_checkpointer(
            dataset,
            self.accelerator_engine_registry(),
            OpenOption::OpenExisting,
            SnapshotBehavior::Disabled,
        )
        .await
        else {
            return Ok(SchemaDecision::Register(None));
        };
        // A schema recorded for an acceleration no refresh loaded (a `sink`) is not a load
        // to reconcile with: the source's schema is the one the refresh loads.
        if !cp.exists().await {
            return Ok(SchemaDecision::Register(None));
        }
        let Some(existing_schema) = cp.get_schema().await.ok().flatten() else {
            return Ok(SchemaDecision::Register(None));
        };

        // For `refresh_sql` datasets the canonical checkpoint schema carries
        // non-materialized source columns that are intentionally absent from the
        // projected refresh schema; compare only the materialized (refresh-schema)
        // columns so those columns are not mis-classified as removed (which would
        // make `on_schema_change != block` warn/fail on every restart, or
        // `file_update` recreate spuriously, even when the source is unchanged).
        //
        // Restrict ONLY for `refresh_sql` datasets. For a plain dataset the
        // checkpoint and refresh schemas have the same column set, so restricting
        // would be a no-op for an unchanged source — but it would also hide a
        // genuine column DROP (the dropped column is in the checkpoint, absent from
        // the refresh schema), defeating `file_update`'s drop-recreate. Compare the
        // full checkpoint there so real removals are still detected.
        let comparison_schema = if dataset.refresh_sql().is_some() {
            restrict_schema_to(&existing_schema, refresh_schema)
        } else {
            Arc::clone(&existing_schema)
        };

        // Check the stored placement before any recreate warning, snapshot or drop.
        // The source schema may still be evolved in place without removing the copy.
        let accelerator = self
            .accelerator_engine_registry
            .get_accelerator_engine(acceleration_settings.engine)
            .await
            .ok_or_else(|| Error::ExpectedAccelerationSettings {
                name: dataset.name.to_string(),
            })?;
        let shared_copy = accelerator
            .stored_data_is_shared(dataset)
            .await
            .map_err(|source| dataaccelerator::Error::AccelerationCreationFailed { source })
            .context(UnableToCreateDataAcceleratorSnafu)?;

        // A copy other instances share takes its schema from its writer, under the
        // writer's `on_schema_change`. An instance that does not write it registers
        // with the stored schema and evolves, recreates and reports nothing: it
        // takes up each widening its writer commits as it follows the copy, and
        // registers again, under its own policy, if it takes the writer lease over.
        if shared_copy
            && accelerator
                .writer_role(dataset)
                .await
                .is_some_and(|role| !*role.writes.borrow())
        {
            tracing::debug!(
                dataset = %dataset.name,
                "Registering with the schema the copy's writer stored; this instance does not write the copy",
            );
            return Ok(SchemaDecision::Register(Some(comparison_schema)));
        }

        let evolution = if policy == OnSchemaChange::Block {
            None
        } else {
            let ctx = EvolutionContext { constraint_columns };
            match arrow_tools::schema_evolution::classify(&comparison_schema, refresh_schema, &ctx)
            {
                SchemaEvolution::Identical => {
                    // Name-sets match: register with the checkpoint field order (not
                    // source order) so positional engine paths stay aligned with the
                    // stored table across restarts. Field definitions (including any
                    // dictionary types) are kept from the refresh schema.
                    return Ok(SchemaDecision::Register(reorder_to_checkpoint_order(
                        &existing_schema,
                        refresh_schema,
                    )));
                }
                evolution => Some(evolution),
            }
        };

        // A changed type parameter (a vector's length, a decimal's scale) counts only when a
        // full refresh reloads every row. The other modes can hold rows the source no longer
        // has, or resume a change stream from a saved position the drop does not clear, so a
        // rebuild would lose rows the table can still serve.
        let difference = if refresh_mode == RefreshMode::Full {
            arrow_tools::schema::stored_schema_difference(
                &comparison_schema,
                refresh_schema,
                accelerator.type_rewrite_rules(),
            )
        } else {
            arrow_tools::schema::schema_difference(&comparison_schema, refresh_schema)
        };
        if evolution.is_none() && !(allow_recreate && difference.is_some()) {
            return Ok(SchemaDecision::Register(None));
        }
        Ok(SchemaDecision::Change(Box::new(SchemaChange {
            checkpoint: cp,
            existing_schema,
            comparison_schema,
            evolution,
            difference,
            shared_copy,
            allow_recreate,
            is_file_update,
        })))
    }

    /// Carries out what [`Self::schema_decision`] decided, returning the schema to register
    /// with when it is not the refresh schema.
    async fn handle_schema_difference(
        &self,
        dataset: &Dataset,
        acceleration_settings: &Acceleration,
        refresh_schema: &Arc<Schema>,
        refresh_mode: RefreshMode,
        constraint_columns: &[String],
    ) -> Result<Option<SchemaRef>, Error> {
        let policy = dataset.on_schema_change;
        let SchemaChange {
            checkpoint: cp,
            existing_schema,
            comparison_schema,
            evolution,
            difference,
            shared_copy,
            allow_recreate,
            is_file_update,
        } = match self
            .schema_decision(
                dataset,
                acceleration_settings,
                refresh_schema,
                refresh_mode,
                constraint_columns,
            )
            .await?
        {
            SchemaDecision::Register(schema) => return Ok(schema),
            SchemaDecision::Change(change) => *change,
        };
        // Refuses only what would drop the copy: a recreate on a shared copy. When
        // another policy would evolve the change in place, the refusal names it.
        let in_place_supported = refresh_mode != RefreshMode::Caching
            && engine_supports_in_place_evolution(acceleration_settings.engine);
        let refuse_shared_recreate = |reason: &str| -> Result<()> {
            if allow_recreate && shared_copy {
                SharedSchemaRecreateSnafu {
                    dataset_name: dataset.name.to_string(),
                    reason: reason.to_string(),
                    policy,
                    evolving_policy: policy_that_evolves_in_place(
                        &comparison_schema,
                        refresh_schema,
                        &EvolutionContext { constraint_columns },
                        policy,
                        in_place_supported,
                    ),
                }
                .fail()
            } else {
                Ok(())
            }
        };

        if let Some(evolution) = evolution {
            let dataset_name = dataset.name.to_string();
            match evolution {
                SchemaEvolution::Identical => {}
                SchemaEvolution::Widening(plan) => {
                    let kind = widening_plan_kind(&plan);
                    let change = plan.describe();
                    SCHEMA_EVOLUTION_DETECTED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, kind, "registration"),
                    );
                    if policy == OnSchemaChange::Fail {
                        SCHEMA_EVOLUTION_FAILED.add(
                            1,
                            &schema_evolution_labels(&dataset_name, kind, "fail_policy"),
                        );
                        return SchemaChangeFailPolicySnafu {
                            dataset_name,
                            change,
                        }
                        .fail();
                    }
                    if !evolution_allowed(policy, &plan)
                        || refresh_mode == RefreshMode::Caching
                        || !engine_supports_in_place_evolution(acceleration_settings.engine)
                    {
                        refuse_shared_recreate(&change)?;
                    }
                    if !evolution_allowed(policy, &plan) {
                        SCHEMA_EVOLUTION_FAILED.add(
                            1,
                            &schema_evolution_labels(&dataset_name, kind, "blocked_by_policy"),
                        );
                        tracing::warn!(
                            dataset = %dataset.name,
                            "Schema change detected ({change}), but `on_schema_change: {policy}` only evolves added columns{fallback}. Set `on_schema_change: sync_all_columns` to evolve type/nullability changes",
                            fallback = if is_file_update {
                                "; the acceleration is recreated (file_update mode)"
                            } else {
                                "; the new schema is not applied"
                            },
                        );
                    } else if refresh_mode == RefreshMode::Caching {
                        SCHEMA_EVOLUTION_FAILED.add(
                            1,
                            &schema_evolution_labels(&dataset_name, kind, "caching_mode"),
                        );
                        tracing::warn!(
                            dataset = %dataset.name,
                            "Schema change detected ({change}), but `refresh_mode: caching` does not support in-place schema evolution{fallback}",
                            fallback = if is_file_update {
                                "; the acceleration is recreated (file_update mode)"
                            } else {
                                "; delete the acceleration data to adopt the new schema"
                            },
                        );
                    } else if !engine_supports_in_place_evolution(acceleration_settings.engine) {
                        SCHEMA_EVOLUTION_FAILED.add(
                            1,
                            &schema_evolution_labels(&dataset_name, kind, "engine_unsupported"),
                        );
                        tracing::warn!(
                            dataset = %dataset.name,
                            "Schema change detected ({change}), but the '{engine}' acceleration engine does not support in-place schema evolution{fallback}",
                            engine = acceleration_settings.engine,
                            fallback = if is_file_update {
                                "; the acceleration is recreated (file_update mode)"
                            } else {
                                "; the new schema is not applied"
                            },
                        );
                    } else {
                        match self
                            .evolve_accelerated_table_schema(
                                dataset,
                                acceleration_settings,
                                cp.as_ref(),
                                &plan,
                            )
                            .await
                        {
                            Ok(()) => {
                                SCHEMA_EVOLUTION_APPLIED.add(
                                    1,
                                    &schema_evolution_labels(&dataset_name, kind, "restart"),
                                );
                                tracing::info!(
                                    dataset = %dataset.name,
                                    "Applied widening schema evolution to the '{engine}' acceleration: {change}",
                                    engine = acceleration_settings.engine,
                                );
                                emit_schema_evolution_event(
                                    &dataset_name,
                                    "applied",
                                    &change,
                                    false,
                                );
                                // The table schema changed; cached plans are obsolete.
                                self.clear_cached_plans().await;
                                return Ok(Some(Arc::clone(&plan.evolved_schema)));
                            }
                            Err(e) => {
                                // On a shared copy a failed evolution keeps the copy
                                // rather than drop it: the fallback below drops nothing.
                                let recreates = allow_recreate && !shared_copy;
                                SCHEMA_EVOLUTION_FAILED.add(
                                    1,
                                    &schema_evolution_labels(&dataset_name, kind, "apply_error"),
                                );
                                tracing::warn!(
                                    dataset = %dataset.name,
                                    "Failed to apply widening schema evolution ({change}): {e}{fallback}",
                                    fallback = if recreates {
                                        ". The acceleration is dropped and recreated with the new schema"
                                    } else {
                                        ". The new schema is not applied; a restart retries the evolution"
                                    },
                                );
                                if !recreates {
                                    // Evolution failed and we will not drop-recreate: pin
                                    // back to the un-evolved engine-table schema so the
                                    // registered provider matches it. Use `comparison_schema`,
                                    // not `existing_schema`: for `refresh_sql` the canonical
                                    // checkpoint schema appends non-materialized source
                                    // columns the accelerator never wrote, so registering it
                                    // would over-declare columns the engine table lacks.
                                    // `comparison_schema` is restricted to the materialized
                                    // set (and equals `existing_schema` for non-`refresh_sql`).
                                    // Widened source data is cast down on write
                                    // (block-equivalent) and a restart retries the idempotent
                                    // evolve. file_update falls through to the drop-recreate
                                    // path below.
                                    return Ok(Some(Arc::clone(&comparison_schema)));
                                }
                            }
                        }
                    }
                }
                SchemaEvolution::Incompatible { reason } => {
                    SCHEMA_EVOLUTION_DETECTED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, "incompatible", "registration"),
                    );
                    if policy == OnSchemaChange::Fail {
                        SCHEMA_EVOLUTION_FAILED.add(
                            1,
                            &schema_evolution_labels(&dataset_name, "incompatible", "fail_policy"),
                        );
                        emit_schema_evolution_event(&dataset_name, "fail_policy", &reason, true);
                        return SchemaChangeFailPolicySnafu {
                            dataset_name,
                            change: reason,
                        }
                        .fail();
                    }
                    if allow_recreate {
                        refuse_shared_recreate(&reason)?;
                        // `drop_and_recreate` (full mode) or `file_update`: the change
                        // cannot be applied in place, so fall through to the snapshot +
                        // drop + recreate path below, which logs and emits the APPLIED
                        // (action=recreate) metric + event once the table is dropped.
                        tracing::warn!(
                            dataset = %dataset.name,
                            "Schema change detected that cannot be applied in place ({reason}); the acceleration is dropped and recreated with the new schema (on_schema_change: {policy})",
                        );
                    } else {
                        SCHEMA_EVOLUTION_FAILED.add(
                            1,
                            &schema_evolution_labels(&dataset_name, "incompatible", "incompatible"),
                        );
                        // `drop_and_recreate` reaching here means the recreate gate failed
                        // (not `refresh_mode: full`, or an engine without `drop_table`); point
                        // the user at the requirement rather than only "revert".
                        tracing::warn!(
                            dataset = %dataset.name,
                            "Schema change detected that cannot be evolved under `on_schema_change: {policy}`: {reason}.{fallback}",
                            fallback = if policy_recreates_on_incompatible(policy) {
                                " `drop_and_recreate` recreates the table only with `refresh_mode: full` on a supported engine (DuckDB, SQLite, Cayenne); the new schema is not applied. Use `refresh_mode: full`, or revert the source schema change, to recover"
                            } else {
                                " The new schema is not applied; revert the source schema change to recover"
                            },
                        );
                        emit_schema_evolution_event(&dataset_name, "incompatible", &reason, true);
                    }
                }
            }
        }

        // Recreate path: `file_update` mode, or `on_schema_change: drop_and_recreate`
        // under `refresh_mode: full` (`allow_recreate`). Anything the in-place policy did
        // not evolve falls back to snapshot + drop + recreate with the new schema (under
        // `block`, this is `file_update`'s today's-behavior-verbatim contract).
        if allow_recreate && let Some(diff) = difference {
            refuse_shared_recreate(&diff)?;
            let dataset_name = dataset.name.to_string();
            let trigger = if is_file_update {
                "file_update mode"
            } else {
                "on_schema_change: drop_and_recreate"
            };
            tracing::warn!(
                "Dataset {dataset_name} schema change detected ({trigger}). {diff}. The acceleration is dropped and recreated with the new schema.",
            );

            // Snapshot before recreating (best-effort)
            if let Ok(layout) =
                get_acceleration_layout(dataset, &self.accelerator_engine_registry).await
            {
                let accel_engine = engine_to_acceleration_engine(acceleration_settings.engine);
                // The same engine-specific override the normal creation path resolves,
                // so the archive is in the format that engine's bootstrap consumes —
                // a Cayenne snapshot without its per-dataset metastore slice becomes
                // the store's current snapshot and cannot be restored.
                let snapshot_engine_override = match self
                    .accelerator_engine_registry
                    .get_accelerator_engine(acceleration_settings.engine)
                    .await
                {
                    Some(accel) => accel.snapshot_engine_for_source(dataset).await,
                    None => None,
                };
                data_accelerator_api::snapshots::snapshot_before_recreate(
                    acceleration_settings,
                    &dataset_name,
                    layout,
                    accel_engine,
                    Arc::clone(&existing_schema),
                    snapshot_engine_override,
                    resolved_refresh_mode(dataset, acceleration_settings),
                )
                .await;
            }

            // Drop the existing table from the acceleration engine so it is recreated with
            // the updated schema; cached logical plans reference the old schema.
            self.drop_acceleration_for_recreate(dataset, acceleration_settings, Some(&cp))
                .await?;

            SCHEMA_EVOLUTION_APPLIED.add(
                1,
                &schema_evolution_labels(&dataset_name, "recreate", "recreate"),
            );
            // Use the same `recreate` action label as the SCHEMA_EVOLUTION_APPLIED metric
            // above so metrics and task_history rows correlate by action for this outcome.
            emit_schema_evolution_event(&dataset_name, "recreate", &diff, false);
        }

        Ok(None)
    }

    /// Creates `view`'s accelerator table, rebuilding the acceleration once when the
    /// engine reports that its stored table was built with settings it cannot adopt in
    /// place ([`dataaccelerator::Error::RebuildRequired`]).
    ///
    /// An engine reports that only for a view whose settings let it be rebuilt
    /// (`acceleration_source::rebuilds_on_settings_change`), so the rebuild loses no row a
    /// reload does not bring back. The reload runs the view's query, which reads sources
    /// that can fail, so the acceleration is dropped only once a row of the query can be
    /// read through `view_plan` ([`view_readable_for_rebuild`]). Until then, the engine
    /// keeps the settings the acceleration was built with
    /// ([`SettingsRebuild::HeldUntilSourceReadable`]) and the view keeps serving it.
    async fn create_view_accelerator_table(
        &self,
        view: &View,
        view_plan: ViewPlan<'_>,
        schema: SchemaRef,
        acceleration_settings: &Acceleration,
        secrets: Arc<TokioRwLock<Secrets>>,
    ) -> Result<Arc<dyn TableProvider>> {
        match self
            .create_accelerator_table_for(view, &schema, None, acceleration_settings, &secrets)
            .await
        {
            Err(dataaccelerator::Error::RebuildRequired { source: cause }) => {
                if view_readable_for_rebuild(&self.ctx, &view.name, view_plan).await {
                    self.rebuild_acceleration(view, acceleration_settings, &cause.to_string())
                        .await?;
                    return self
                        .create_accelerator_table_for(
                            view,
                            &schema,
                            None,
                            acceleration_settings,
                            &secrets,
                        )
                        .await
                        .context(UnableToCreateDataAcceleratorSnafu);
                }
                let mut held_view = view.clone();
                if let Some(acceleration) = held_view.spec.acceleration.as_mut() {
                    acceleration.settings_rebuild = SettingsRebuild::HeldUntilSourceReadable;
                }
                let mut held_settings = acceleration_settings.clone();
                held_settings.settings_rebuild = SettingsRebuild::HeldUntilSourceReadable;
                self.create_accelerator_table_for(
                    &held_view,
                    &schema,
                    None,
                    &held_settings,
                    &secrets,
                )
                .await
                .context(UnableToCreateDataAcceleratorSnafu)
            }
            result => result.context(UnableToCreateDataAcceleratorSnafu),
        }
    }

    /// [`Self::create_view_accelerator_table`] for a dataset, whose rebuilt
    /// acceleration reloads from its source: the acceleration is dropped only once the
    /// source answers a read on the schema the dataset registered with
    /// ([`source_readable_for_rebuild`]). While it does not — it is unreachable, a read of
    /// it fails, or `on_schema_change` holds back its schema change — a rebuilt table could
    /// not reload,
    /// so the engine keeps the settings the acceleration was built with
    /// ([`SettingsRebuild::HeldUntilSourceReadable`]) and the dataset keeps serving it.
    async fn create_dataset_accelerator_table(
        &self,
        dataset: &Dataset,
        source_table_provider: &FederatedTable,
        schema: SchemaRef,
        constraints: Option<&Constraints>,
        acceleration_settings: &Acceleration,
        secrets: Arc<TokioRwLock<Secrets>>,
    ) -> Result<Arc<dyn TableProvider>> {
        match self
            .create_accelerator_table_for(
                dataset,
                &schema,
                constraints,
                acceleration_settings,
                &secrets,
            )
            .await
        {
            Err(dataaccelerator::Error::RebuildRequired { source: cause }) => {
                if source_readable_for_rebuild(
                    dataset,
                    &schema,
                    acceleration_settings.disable_federation,
                    source_table_provider,
                    self.io_runtime.clone(),
                )
                .await
                {
                    self.rebuild_acceleration(dataset, acceleration_settings, &cause.to_string())
                        .await?;
                    return self
                        .create_accelerator_table_for(
                            dataset,
                            &schema,
                            constraints,
                            acceleration_settings,
                            &secrets,
                        )
                        .await
                        .context(UnableToCreateDataAcceleratorSnafu);
                }
                let mut held_dataset = dataset.clone();
                if let Some(acceleration) = held_dataset.acceleration.as_mut() {
                    acceleration.settings_rebuild = SettingsRebuild::HeldUntilSourceReadable;
                }
                let mut held_settings = acceleration_settings.clone();
                held_settings.settings_rebuild = SettingsRebuild::HeldUntilSourceReadable;
                self.create_accelerator_table_for(
                    &held_dataset,
                    &schema,
                    constraints,
                    &held_settings,
                    &secrets,
                )
                .await
                .context(UnableToCreateDataAcceleratorSnafu)
            }
            result => result.context(UnableToCreateDataAcceleratorSnafu),
        }
    }

    /// Whether this instance opens no acceleration of a dataset or view: a cluster
    /// scheduler, whose executors load, refresh and serve every acceleration. Its
    /// queries of an accelerated table run on the executors, it forwards writes and
    /// refreshes to them, and a scan that reaches it reads the source
    /// (`ScanReadiness::Scheduler`), so it keeps no copy, in its own directory or in
    /// the state location the executors may share.
    fn holds_no_acceleration(&self) -> bool {
        matches!(
            self.cluster_config.effective_role(),
            Some(crate::config::ClusterRole::Scheduler)
        )
    }

    /// Creates `source`'s accelerator table through the engine registry. On an
    /// instance that holds no acceleration ([`Self::holds_no_acceleration`]) an
    /// empty table of the acceleration's schema and constraints stands in for it
    /// ([`scheduler_stand_in`]), and the engine opens nothing.
    ///
    /// The engine takes no write from a table that opened before this instance
    /// last became the writer of a shared acceleration. When that happens while
    /// the table opens, the table is opened again.
    async fn create_accelerator_table_for(
        &self,
        source: &dyn AccelerationSource,
        schema: &SchemaRef,
        constraints: Option<&Constraints>,
        acceleration_settings: &Acceleration,
        secrets: &Arc<TokioRwLock<Secrets>>,
    ) -> std::result::Result<Arc<dyn TableProvider>, dataaccelerator::Error> {
        if self.holds_no_acceleration() {
            return scheduler_stand_in(schema, constraints, acceleration_settings);
        }
        loop {
            let table = self
                .accelerator_engine_registry
                .create_accelerator_table(
                    source.name().clone(),
                    Arc::clone(schema),
                    constraints,
                    acceleration_settings,
                    Arc::clone(secrets),
                    Some(source),
                    Arc::clone(&self.ctx),
                )
                .await?;
            if !cayenne_opened_before_takeover(&table).await {
                return Ok(table);
            }
            tracing::debug!(
                "Opening the acceleration of '{}' again: this instance took it over while it opened",
                source.name()
            );
            // Two tables' maintenance must not run on the same files at once.
            quiesce_cayenne_maintenance(&table).await;
        }
    }

    /// Rebuilds `source`'s acceleration for changed settings: clears the dataset
    /// checkpoint, drops the table, and logs why, so the next create builds the table
    /// again, empty, from the current settings, to be loaded as on a first start.
    ///
    /// The checkpoint goes before the table, and must go. One that outlived the table it
    /// describes would mark the recreated, empty table loaded, and with no refresh due it
    /// would serve no rows. Without it, a restart that finds the old table still in place
    /// detects the change again and rebuilds.
    async fn rebuild_acceleration(
        &self,
        source: &dyn AccelerationSource,
        acceleration_settings: &Acceleration,
        cause: &str,
    ) -> Result<()> {
        let dataset_name = source.name().to_string();
        let accelerator = self
            .accelerator_engine_registry
            .get_accelerator_engine(acceleration_settings.engine)
            .await
            .ok_or_else(|| Error::ExpectedAccelerationSettings {
                name: dataset_name.clone(),
            })?;
        if accelerator
            .stored_data_is_shared(source)
            .await
            .map_err(|source| dataaccelerator::Error::AccelerationCreationFailed { source })
            .context(UnableToCreateDataAcceleratorSnafu)?
        {
            return SharedSettingsRecreateSnafu {
                dataset_name,
                reason: cause.to_string(),
            }
            .fail();
        }
        let checkpoint = dataset_checkpointer(
            source,
            self.accelerator_engine_registry(),
            OpenOption::OpenExisting,
            SnapshotBehavior::Disabled,
        )
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })
        .context(AccelerationRebuildCheckpointSnafu {
            dataset_name: dataset_name.clone(),
        })?;
        checkpoint
            .delete()
            .await
            .context(AccelerationRebuildCheckpointSnafu { dataset_name })?;

        self.drop_acceleration_for_recreate(source, acceleration_settings, None)
            .await?;
        tracing::info!("{}", acceleration_rebuilt_message(cause));
        Ok(())
    }

    /// Drops `source`'s accelerated table so the next create builds it again, empty,
    /// from the current settings, then clears the cached plans that reference it.
    ///
    /// `checkpoint`, when given, is cleared after the drop, the order a schema-change
    /// recreate needs: its checkpoint records the old schema, which is how a restart
    /// after a failed drop detects the change again. A settings rebuild clears its
    /// checkpoint itself, before the drop (see [`Self::rebuild_acceleration`]).
    async fn drop_acceleration_for_recreate(
        &self,
        source: &dyn AccelerationSource,
        acceleration_settings: &Acceleration,
        checkpoint: Option<&Arc<dyn DatasetCheckpointer>>,
    ) -> Result<()> {
        let name = source.name().to_string();
        let accelerator = self
            .accelerator_engine_registry
            .get_accelerator_engine(acceleration_settings.engine)
            .await
            .ok_or_else(|| Error::ExpectedAccelerationSettings { name: name.clone() })?;
        accelerator
            .drop_table(&name, source)
            .await
            .map_err(|e| dataaccelerator::Error::AccelerationCreationFailed { source: e })
            .context(UnableToCreateDataAcceleratorSnafu)?;

        // Clear the checkpoint so the refresh treats this as a fresh table.
        if let Some(checkpoint) = checkpoint {
            let _ = checkpoint.delete().await;
        }
        // And the source commit an append refresh last loaded, for the same reason: the
        // recreated table holds none of it.
        let _ = crate::dataaccelerator::spice_sys::append_cursor_store_for(
            source,
            Arc::clone(&self.accelerator_engine_registry),
            OpenOption::OpenExisting,
        )
        .await
        .clear()
        .await;

        // Cached logical plans reference the dropped table.
        self.clear_cached_plans().await;
        Ok(())
    }

    /// Applies a widening plan to the dataset's acceleration engine table and persists
    /// the canonical evolved schema to the dataset checkpoint.
    ///
    /// Engine-first ordering: a crash between the engine DDL and the checkpoint update
    /// self-heals on restart because `evolve_table_schema` implementations are
    /// idempotent and the classifier re-derives the same plan.
    async fn evolve_accelerated_table_schema(
        &self,
        dataset: &Dataset,
        acceleration_settings: &Acceleration,
        checkpoint: &dyn DatasetCheckpointer,
        plan: &WideningPlan,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Some(accelerator) = self
            .accelerator_engine_registry
            .get_accelerator_engine(acceleration_settings.engine)
            .await
        else {
            return Err(format!(
                "the '{engine}' accelerator engine is not available",
                engine = acceleration_settings.engine
            )
            .into());
        };
        accelerator
            .evolve_table_schema(&dataset.name.to_string(), dataset, plan)
            .await?;

        // Engine DDL committed; persist the canonical schema (preserving the stored
        // refresh_sql) so restarts classify against the evolved schema. An acceleration
        // no refresh has loaded (a `sink`) records the schema alone, so the evolution
        // does not turn its record into a load.
        if checkpoint.exists().await {
            let refresh_sql = checkpoint.get_refresh_sql().await.ok().flatten();
            checkpoint
                .checkpoint(&plan.evolved_schema, refresh_sql.as_deref())
                .await?;
        } else {
            checkpoint.record_schema(&plan.evolved_schema).await?;
        }
        Ok(())
    }

    /// Write-time schema evolution for an accelerated dataset (the OpenTelemetry
    /// metric-dimension path). When an incoming write carries new columns beyond the
    /// stored accelerator schema, evolve the accelerator table in place per the dataset's
    /// `on_schema_change` policy — reusing the same classifier + `evolve_table_schema`
    /// engine as the registration/restart path — then rebind the registered provider to
    /// the evolved schema so the pending write (and future reads) see the new column.
    ///
    /// Returns `Ok(Some(schema))` when the caller must rebuild its batch against `schema`
    /// before writing, since [`verify_schema`] is exact-positional. That covers two cases:
    /// an evolution was just applied, or the change was `Identical` — the live schema is
    /// already a superset (e.g. a serialized concurrent export already evolved it, or the
    /// incoming columns added nothing new) and the batch must still match its canonical
    /// field order. `Some` therefore means "rebuild against this schema", not strictly
    /// "evolved now".
    ///
    /// Returns `Ok(None)` when nothing was evolved — no acceleration, a `block`/`fail`
    /// policy, a non-sink source (the rebind is sink-specific), an engine without in-place
    /// evolution, an `Incompatible` change, or a change the policy does not permit. In
    /// every `Ok(None)` case the caller's write proceeds unchanged and rejects the batch
    /// exactly as it does today.
    ///
    /// Serialized per dataset (see `schema_evolve_locks`): the live provider schema is
    /// re-read *after* acquiring the lock, so two concurrent exports adding different
    /// columns each observe the other's addition and evolve monotonically.
    pub(crate) async fn evolve_and_rebind_accelerated_schema(
        &self,
        dataset: &Arc<Dataset>,
        secrets: Arc<TokioRwLock<Secrets>>,
        target_schema: &SchemaRef,
    ) -> Result<Option<SchemaRef>> {
        self.refuse_read_replica_write(&dataset.name)?;
        let Some(acceleration) = dataset.acceleration.as_ref() else {
            return Ok(None);
        };
        let policy = dataset.on_schema_change;
        // `block` (default) and `fail` keep today's reject behavior: never evolve on write.
        if matches!(policy, OnSchemaChange::Block | OnSchemaChange::Fail) {
            return Ok(None);
        }

        // Write-time evolution rebinds the provider through `SinkConnector` (the
        // `from: sink:` OTLP metric-dimension path). For any other source that rebind
        // would swap the dataset's real connector for a no-op sink, silently disabling
        // refresh and source reads. Restrict this path to sink datasets; every other
        // source keeps today's reject behavior and evolves only via the registration/
        // restart path against its actual connector.
        if dataset.source() != SINK_DATACONNECTOR {
            return Ok(None);
        }

        let dataset_name = dataset.name.to_string();

        if !engine_supports_in_place_evolution(acceleration.engine) {
            SCHEMA_EVOLUTION_FAILED.add(
                1,
                &schema_evolution_labels(&dataset_name, "unknown", "engine_unsupported"),
            );
            tracing::warn!(
                dataset = %dataset.name,
                "New metric dimension(s) arrived, but the '{engine}' acceleration engine does not support in-place schema evolution; the new columns are not applied",
                engine = acceleration.engine,
            );
            return Ok(None);
        }

        // Lifecycle ownership precedes schema and pending-entry locks. Inspection
        // alone must not stop the current generation.
        let mut permit = self.generation_lock(&dataset.name).await?;

        // Read the schema under the lifecycle permit, so a second export sees
        // the first export's installed generation.
        //
        // After a restart a sink dataset has no provider until its first write. Register it
        // from the acceleration checkpoint first, or this lookup fails and an export that
        // carries a new column is rejected.
        let provider = match self.get_table_provider(&dataset.name).await {
            Ok(provider) => provider,
            Err(lookup_error) => {
                let Some(checkpoint_schema) =
                    crate::dataconnector::sink::accelerated_checkpoint_schema(dataset).await
                else {
                    return Err(lookup_error);
                };
                permit = self
                    .ensure_sink_dataset_with_generation(
                        dataset.name.clone(),
                        checkpoint_schema,
                        permit,
                        None,
                    )
                    .await?;
                self.get_table_provider(&dataset.name).await?
            }
        };
        let lock = self.schema_evolve_lock(&dataset.name).await;
        let guard = Arc::clone(&lock).write_owned().await;
        let current = provider.schema();
        let constraint_columns =
            dataset_constraint_columns(dataset, provider.constraints(), &current);
        let ctx = EvolutionContext {
            constraint_columns: &constraint_columns,
        };

        // Restore the columns this write never saw, so it is judged on what it adds rather
        // than on what it omits.
        let target_schema =
            arrow_tools::schema_evolution::retain_current_columns(&current, target_schema);

        match arrow_tools::schema_evolution::classify(&current, &target_schema, &ctx) {
            // Another export already evolved to a superset (or nothing changed): the
            // caller rebuilds against `current`, which is a no-op.
            SchemaEvolution::Identical => Ok(Some(current)),
            SchemaEvolution::Incompatible { reason } => {
                SCHEMA_EVOLUTION_FAILED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, "incompatible", "otel_write"),
                );
                tracing::warn!(
                    dataset = %dataset.name,
                    "Incoming metric schema change cannot be applied to the acceleration in place ({reason}); the new data is not applied",
                );
                Ok(None)
            }
            SchemaEvolution::Widening(plan) => {
                let kind = widening_plan_kind(&plan);
                let change = plan.describe();
                SCHEMA_EVOLUTION_DETECTED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, kind, "otel_write"),
                );

                if !evolution_allowed(policy, &plan) {
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, kind, "blocked_by_policy"),
                    );
                    tracing::warn!(
                        dataset = %dataset.name,
                        "Incoming metric schema change detected ({change}), but `on_schema_change: {policy}` does not permit it; the new data is not applied. Set `on_schema_change: sync_all_columns` to evolve type/nullability changes",
                    );
                    return Ok(None);
                }

                let Ok(cp) = dataset_checkpointer(
                    dataset.as_ref(),
                    self.accelerator_engine_registry(),
                    OpenOption::OpenExisting,
                    SnapshotBehavior::Disabled,
                )
                .await
                else {
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, kind, "apply_error"),
                    );
                    tracing::warn!(
                        dataset = %dataset.name,
                        "Failed to open the acceleration checkpoint for write-time schema evolution ({change}); the new data is not applied",
                    );
                    return Ok(None);
                };

                drop(guard);
                permit
                    .drain_previous()
                    .await
                    .context(UnableToDrainChangesSnafu {
                        dataset_name: dataset.name.to_string(),
                    })?;
                let guard = Arc::clone(&lock).write_owned().await;
                let provider = self.get_table_provider(&dataset.name).await?;
                if provider.schema() != current {
                    return Err(Error::UnableToDrainChanges {
                        dataset_name: dataset.name.to_string(),
                        source: DataFusionError::Execution(
                            "Schema changed while draining; retry the write-time rebind".into(),
                        ),
                    });
                }

                // Sink schema mutation and producer construction are owned together.
                // Retain direct-write exclusion through installation; sink callbacks
                // do not acquire the schema lock or another generation permit.
                // The rebound table stores the OpenTelemetry signal the one it replaces did.
                let stores = crate::otlp_datasets::connector_store(&provider);
                let sink_connector =
                    Arc::new(SinkConnector::new(Arc::clone(&plan.evolved_schema)).storing(stores))
                        as Arc<dyn DataConnector>;
                let read_provider = sink_connector
                    .read_provider(
                        &RuntimeConnectorContext::for_dataset(dataset),
                        dataset.as_ref(),
                    )
                    .await
                    .context(UnableToResolveTableProviderSnafu)?;
                let federated_table = FederatedTable::new_unchecked(read_provider);
                // Discard the readiness notifier: sink datasets never fire it, and the
                // provider is registered synchronously before this returns.
                let (_notifier, _permit) = self
                    .register_accelerated_table_with_generation(
                        Arc::clone(dataset),
                        sink_connector,
                        federated_table,
                        secrets,
                        BootstrapStatus::none().into(),
                        None,
                        Some(permit),
                        Some(SchemaRebind {
                            checkpoint: cp,
                            plan: plan.clone(),
                            guard,
                            stores,
                        }),
                    )
                    .await
                    .inspect_err(|_| {
                        SCHEMA_EVOLUTION_FAILED.add(
                            1,
                            &schema_evolution_labels(&dataset_name, kind, "apply_error"),
                        );
                        emit_schema_evolution_event(&dataset_name, "apply_error", &change, true);
                    })?;

                // The table schema changed; cached logical plans are obsolete.
                self.clear_cached_plans().await;

                SCHEMA_EVOLUTION_APPLIED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, kind, "otel_write"),
                );
                emit_schema_evolution_event(&dataset_name, "applied", &change, false);
                tracing::info!(
                    dataset = %dataset.name,
                    "Applied write-time schema evolution to the '{engine}' acceleration: {change}",
                    engine = acceleration.engine,
                );

                Ok(Some(Arc::clone(&plan.evolved_schema)))
            }
        }
    }

    /// Attempt to synchronize refreshes with the parent table for localpod accelerated tables.
    ///
    /// This will not work if:
    /// - The parent table is not an accelerated table.
    /// - The parent and child acceleration modes don't match (both must be Full or both must be Caching).
    ///
    /// It is safe to fallback to the existing acceleration behavior, but the refreshes won't be synchronized.
    pub async fn attempt_to_synchronize_accelerated_table(
        &self,
        accelerated_table_builder: &mut accelerated::Builder,
        dataset: &Dataset,
    ) {
        let parent_table_reference = TableReference::parse_str(dataset.path());
        let Ok(parent_table) = self.get_table_provider(&parent_table_reference).await else {
            tracing::debug!(
                "Could not synchronize refreshes with parent table {parent_table_reference}. Parent table not found."
            );
            return;
        };

        // The parent's registered provider takes one of two shapes depending on its
        // acceleration engine:
        // - Engines backed by a `PolyTableProvider` (duckdb/sqlite/postgres/cayenne) expose a
        //   federated source, so `AcceleratedTable::table_provider()` wraps the table in a
        //   `FederatedTableProviderAdaptor`.
        // - The in-memory Arrow accelerator has no federated source, and neither does any
        //   dataset that declines to federate (`on_zero_results: use_source`, or federation
        //   disabled), so `create_federated_table_source()` returns `None` and
        //   `table_provider()` hands back the bare `AcceleratedTable`.
        // Unwrap the adaptor when present so we can find the parent `AcceleratedTable` in either
        // case; otherwise a child of such a parent would never synchronize. The
        // downcast borrows `parent_table`, so clone out the inner provider first to release the
        // borrow before falling back to `parent_table` itself.
        let adaptor_inner = parent_table
            .downcast_ref::<FederatedTableProviderAdaptor>()
            .map(|adaptor| adaptor.table_provider.clone());
        let parent_table = match adaptor_inner {
            // FederatedTableProviderAdaptor wrapping an inner provider.
            Some(Some(inner)) => inner,
            // FederatedTableProviderAdaptor with no inner provider — nothing to synchronize with.
            Some(None) => {
                tracing::debug!(
                    "Could not synchronize refreshes with parent table {parent_table_reference}. Parent federated table doesn't contain a table provider."
                );
                return;
            }
            // Not a FederatedTableProviderAdaptor (e.g. a bare AcceleratedTable from the in-memory
            // Arrow accelerator).
            None => parent_table,
        };
        let Some(parent_table) = spice_table::find_layer::<AcceleratedTable>(
            parent_table.as_ref(),
            spice_table::LayerWalk::Read,
        ) else {
            tracing::debug!(
                "Could not synchronize refreshes with parent table {parent_table_reference}. Parent table is not an accelerated table."
            );
            return;
        };
        if let Err(e) = accelerated_table_builder
            .synchronize_with(parent_table)
            .await
        {
            tracing::debug!(
                "Could not synchronize refreshes with parent table {parent_table_reference}. Error: {e}"
            );
            return;
        }

        tracing::info!(
            "Localpod dataset {} synchronizing refreshes with parent table {parent_table_reference}",
            dataset.name
        );
    }

    /// Fence both hits and in-flight stores while the local table cannot
    /// account for every acknowledged write. A replica stays fenced until
    /// it becomes the writer and replays the log, or is deregistered.
    pub(crate) fn fence_ingest_cache(&self, table: &TableReference, fenced: bool) {
        if let Some(cache) = self.results_cache_provider() {
            cache.set_external_writer(table, fenced);
        }
        if let Some(cache) = self.plans_cache_provider() {
            cache.set_external_writer(table, fenced);
        }
        if let Some(cache) = self.search_cache_provider() {
            cache.set_external_writer(table, fenced);
        }
    }

    pub fn results_cache_provider(&self) -> Option<Arc<QueryResultsCacheProvider>> {
        self.caching.results.clone()
    }

    pub fn plans_cache_provider(
        &self,
    ) -> Option<Arc<dyn TabledCacheProvider<LogicalPlan> + Send + Sync>> {
        self.caching.plans.clone()
    }

    pub fn embeddings_cache_provider(
        &self,
    ) -> Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>> {
        self.caching.embeddings.clone()
    }

    pub fn search_cache_provider(
        &self,
    ) -> Option<Arc<dyn TabledCacheProvider<CachedSearchResult> + Send + Sync>> {
        self.caching.search.clone()
    }

    #[expect(clippy::too_many_arguments)]
    async fn register_accelerated_table_with_generation(
        &self,
        dataset: Arc<Dataset>,
        source: Arc<dyn DataConnector>,
        federated_read_table: FederatedTable,
        secrets: Arc<TokioRwLock<Secrets>>,
        bootstrap_status: AcceleratorBootstrap,
        initial_partition_filters: Option<Vec<datafusion_expr::Expr>>,
        permit: Option<GenerationPermit>,
        rebind: Option<SchemaRebind>,
    ) -> Result<(Option<RefreshCompletionWaiter>, GenerationPermit)> {
        let prepared = self
            .prepare_accelerated_table(
                Arc::clone(&dataset),
                Arc::clone(&source),
                federated_read_table,
                secrets,
                bootstrap_status,
                initial_partition_filters,
                permit,
                None,
                true,
                rebind,
            )
            .await?;
        self.install_prepared_acceleration(&dataset, Some(source), prepared, true)
            .await
    }

    async fn install_prepared_acceleration(
        &self,
        dataset: &Dataset,
        source: Option<Arc<dyn DataConnector>>,
        prepared: PreparedAcceleratedTable,
        register_metadata: bool,
    ) -> Result<(Option<RefreshCompletionWaiter>, GenerationPermit)> {
        if !prepared.generation.is_for(&dataset.name) {
            return Err(Error::UnableToDrainChanges {
                dataset_name: dataset.name.to_string(),
                source: DataFusionError::Internal(
                    "Prepared generation belongs to another dataset".into(),
                ),
            });
        }
        if prepared
            .bootstrap
            .as_ref()
            .is_some_and(|owner| owner.state.lock().revoked)
        {
            return Err(Error::UnableToDrainChanges {
                dataset_name: dataset.name.to_string(),
                source: DataFusionError::Execution(
                    "Bootstrap generation was superseded before installation".into(),
                ),
            });
        }
        prepared
            .generation
            .ensure_open()
            .context(UnableToDrainChangesSnafu {
                dataset_name: dataset.name.to_string(),
            })?;
        let notifier = prepared
            .table()
            .refresher()
            .refresh_completion()
            .map(|completion| completion.any());
        let table_provider = table_provider_with_spicepod_metadata(
            Arc::clone(prepared.table()).table_provider(),
            &dataset.metadata,
            &dataset.columns,
        );
        // A source that has not connected yet cannot answer for its metadata table
        // until it does, so the acceleration is published now and the metadata table
        // registers once the source connects.
        let defer_metadata = register_metadata
            && dataset.has_metadata_table
            && self
                .dataset_placements
                .get(&dataset.name.to_string())
                .is_none()
            && source.as_ref().is_some_and(|source| {
                source
                    .as_any()
                    .downcast_ref::<crate::dataconnector::reconnecting::ReconnectingConnector>()
                    .is_some_and(|connector| !connector.is_connected())
            });
        let installed_provider = defer_metadata.then(|| Arc::clone(&table_provider));
        let metadata_provider = if let Some(source) = source
            .as_ref()
            .filter(|_| register_metadata && !defer_metadata)
        {
            source
                .metadata_provider(dataset)
                .await
                .transpose()
                .context(UnableToResolveTableProviderSnafu)?
        } else {
            None
        };
        let mut accelerated_tables = self.accelerated_tables.write().await;
        let read_replica_of = prepared.table().read_replica_of().cloned();
        // The write access the installed definition gives is the table's write access:
        // a definition that takes no writes ends the access the one it replaces had.
        let takes_writes =
            read_replica_of.is_none() && source.is_some() && dataset.access().allows_write();
        let ends_writes = read_replica_of.is_some() || !dataset.access().allows_write();
        let mut writers = if takes_writes || ends_writes {
            Some(
                self.data_writers
                    .write()
                    .map_err(|_| Error::UnableToLockDataWriters {})?,
            )
        } else {
            None
        };
        let bootstrap_state = prepared.bootstrap.as_ref().map(|owner| owner.state.lock());
        if bootstrap_state.as_ref().is_some_and(|state| state.revoked) {
            return Err(Error::UnableToDrainChanges {
                dataset_name: dataset.name.to_string(),
                source: DataFusionError::Execution(
                    "Bootstrap generation was superseded during installation".into(),
                ),
            });
        }
        let (installed_table, permit) =
            prepared
                .generation
                .installed_with_permit()
                .context(UnableToDrainChangesSnafu {
                    dataset_name: dataset.name.to_string(),
                })?;
        // A cache hit bypasses the provider's read check. Close that path
        // before publishing the new table, under its generation permit.
        if self.runtime_status.dataset_recovery_pending(&dataset.name) {
            self.fence_ingest_cache(&dataset.name, true);
        }
        // No await or fallible bookkeeping may separate publication from ownership.
        if let Err(error) =
            self.install_acceleration_providers(&dataset.name, table_provider, metadata_provider)
        {
            permit.installation_failed();
            return Err(error);
        }
        if let Some(installed) = prepared.installed {
            installed.send_replace(true);
        }
        // A metadata table left by a previous generation must not answer for this one
        // until the source connects and registers its own.
        if (installed_provider.is_some() || read_replica_of.is_some())
            && let Err(error) = self.ctx.deregister_table(TableReference::partial(
                SPICE_METADATA_SCHEMA,
                dataset.name.to_string(),
            ))
        {
            tracing::warn!(
                "Failed to remove the previous metadata table for dataset {name}, so 'metadata.{name}' may answer from the previous load until its source connects. Cause: {error}",
                name = dataset.name,
            );
        }
        if let Some(writers) = &mut writers {
            if takes_writes {
                writers.insert(dataset.name.clone());
            } else {
                withdraw_write_access(writers, &dataset.name);
            }
        }
        if let Some(recorded_address) = read_replica_of {
            self.runtime_status
                .set_dataset_read_replica(&dataset.name, recorded_address, None);
        }
        accelerated_tables.insert(dataset.name.clone());
        // A sink may never receive a write. Only signal the initial load once
        // its provider and indexes are installed, since other instances can
        // use the writer's completion to start serving the dataset.
        if installed_table.ready_on_install {
            installed_table
                .table
                .refresher()
                .set_initial_load_completed(true);
        }
        if installed_table.ready_on_install
            || self.executors_serve_unpartitioned(dataset.acceleration.as_ref())
        {
            self.runtime_status
                .update_dataset(&dataset.name, status::ComponentStatus::Ready);
        }
        if let (Some(installed), Some(source)) = (installed_provider, source) {
            self.register_metadata_when_connected(dataset.clone(), source, installed);
        }
        Ok((notifier, permit))
    }

    /// Registers `dataset`'s metadata table once its source connects, retrying with
    /// backoff while the source is unreachable. Stops when `installed` is no longer
    /// the dataset's table, so a replacement keeps its own metadata table.
    fn register_metadata_when_connected(
        &self,
        dataset: Dataset,
        source: Arc<dyn DataConnector>,
        installed: Arc<dyn TableProvider>,
    ) {
        let Some(datafusion) = self.datafusion_ref.get().cloned() else {
            return;
        };
        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            loop {
                let Some(df) = datafusion.upgrade() else {
                    return;
                };
                if !df.is_installed_provider(&dataset.name, &installed).await {
                    return;
                }
                drop(df);
                match source.metadata_provider(&dataset).await {
                    None => return,
                    Some(Ok(metadata)) => {
                        let Some(df) = datafusion.upgrade() else {
                            return;
                        };
                        let Ok(_permit) = df.change_generations.lock(&dataset.name).await else {
                            return;
                        };
                        if !df.is_installed_provider(&dataset.name, &installed).await {
                            return;
                        }
                        if let Err(error) = df.ctx.register_table(
                            TableReference::partial(
                                SPICE_METADATA_SCHEMA,
                                dataset.name.to_string(),
                            ),
                            metadata,
                        ) {
                            tracing::warn!(
                                "Failed to register the metadata table for dataset {name} after its source connected, so queries against 'metadata.{name}' will not resolve. Cause: {error}",
                                name = dataset.name,
                            );
                        }
                        return;
                    }
                    Some(Err(error)) if !error.is_retriable() => {
                        tracing::warn!(
                            "Failed to register the metadata table for dataset {name}, so queries against 'metadata.{name}' will not resolve. Cause: {error}",
                            name = dataset.name,
                        );
                        return;
                    }
                    Some(Err(error)) => {
                        tracing::debug!(
                            dataset = %dataset.name,
                            "Metadata table waits for the source to connect: {error}"
                        );
                    }
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        });
    }

    /// Whether `provider` is the table currently registered for `name`.
    async fn is_installed_provider(
        &self,
        name: &TableReference,
        provider: &Arc<dyn TableProvider>,
    ) -> bool {
        self.ctx
            .table_provider(name.clone())
            .await
            .is_ok_and(|current| std::ptr::addr_eq(Arc::as_ptr(&current), Arc::as_ptr(provider)))
    }

    /// Publish without suspension and restore metadata if main installation fails.
    fn install_acceleration_providers(
        &self,
        name: &TableReference,
        provider: Arc<dyn TableProvider>,
        metadata: Option<Arc<dyn TableProvider>>,
    ) -> Result<()> {
        let Some(metadata) = metadata else {
            return self.install_table_provider(name, provider);
        };
        let metadata_name = TableReference::partial(SPICE_METADATA_SCHEMA, name.to_string());
        let previous_metadata = self
            .ctx
            .register_table(metadata_name.clone(), metadata)
            .map_err(find_datafusion_root)
            .context(UnableToRegisterTableToDataFusionSnafu)?;
        if let Err(error) = self.install_table_provider(name, provider) {
            let rollback = match previous_metadata {
                Some(previous) => self.ctx.register_table(metadata_name, previous),
                None => self.ctx.deregister_table(metadata_name),
            };
            if let Err(rollback_error) = rollback {
                return Err(Error::UnableToRegisterTableToDataFusion {
                    source: DataFusionError::Collection(vec![
                        DataFusionError::External(Box::new(error)),
                        rollback_error,
                    ]),
                });
            }
            return Err(error);
        }
        Ok(())
    }

    pub async fn refresh_table(
        self: &Arc<Self>,
        dataset_name: &TableReference,
        overrides: Option<RefreshOverrides>,
    ) -> Result<Option<RefreshCompletionWaiter>> {
        self.refuse_read_replica_refresh(dataset_name)?;
        // Overrides are checked before anything is queued or forwarded, so the caller
        // learns of a mode or `refresh_sql` that cannot run. A scheduler checks against
        // its own copy of the dataset when it has one, and always checks the mode.
        if let Some(overrides) = &overrides {
            overrides
                .validate_mode()
                .map_err(|source| Error::UnableToTriggerRefresh {
                    dataset_name: dataset_name.to_string(),
                    source: crate::accelerated::Error::InvalidRefreshOverrides { source },
                })?;
            if let Ok(table) = self
                .get_accelerated_table_provider(dataset_name.to_string().as_str())
                .await
                && let Some(accelerated_table) = spice_table::find_layer::<AcceleratedTable>(
                    table.as_ref(),
                    spice_table::LayerWalk::Read,
                )
            {
                accelerated_table
                    .validate_refresh_overrides(overrides)
                    .await
                    .context(UnableToTriggerRefreshSnafu {
                        dataset_name: dataset_name.to_string(),
                    })?;
            }
        }

        // If we're a scheduler with a partition service, forward refresh to executors
        // instead of trying to refresh locally (the scheduler doesn't run refresh workers).
        if matches!(
            self.cluster_config.effective_role(),
            Some(crate::config::ClusterRole::Scheduler)
        ) && let Some(partition_service) = &self.partition_service
        {
            return self
                .forward_refresh_to_executors(partition_service, dataset_name, overrides.as_ref())
                .await;
        }

        if self.awaits_initialization(dataset_name).await {
            return DatasetNotInitializedSnafu {
                table_name: dataset_name.to_string(),
            }
            .fail();
        }

        let table = self
            .get_accelerated_table_provider(dataset_name.to_string().as_str())
            .await?;
        if let Some(accelerated_table) = spice_table::find_layer::<AcceleratedTable>(
            table.as_ref(),
            spice_table::LayerWalk::Read,
        ) {
            if let Some(waiter) =
                accelerated_table
                    .trigger_reload()
                    .await
                    .context(UnableToTriggerRefreshSnafu {
                        dataset_name: dataset_name.to_string(),
                    })?
            {
                return Ok(Some(waiter));
            }
            // Taken before the trigger, for both halves of the correlation: the
            // refresh it starts cannot finish unobserved between here and the
            // caller's wait (#13086), and a refresh already running when the
            // caller changed the table cannot answer for it (#13544).
            let notifier = accelerated_table
                .refresher()
                .refresh_completion()
                .map(|completion| completion.next());
            accelerated_table.trigger_refresh(overrides).await.context(
                UnableToTriggerRefreshSnafu {
                    dataset_name: dataset_name.to_string(),
                },
            )?;

            return Ok(notifier);
        }
        NotAcceleratedTableSnafu {
            table_name: dataset_name.to_string(),
        }
        .fail()?
    }

    /// Forwards a dataset refresh command to all connected executors via the control stream.
    /// Returns `Ok(None)` because the scheduler does not have a local notifier for executor refreshes.
    ///
    /// Before forwarding the refresh, runs on-demand partition discovery to ensure new
    /// partitions are assigned to executors. This prevents data loss when `spice refresh`
    /// is triggered before the periodic partition management task discovers new partitions.
    async fn forward_refresh_to_executors(
        self: &Arc<Self>,
        partition_service: &PartitionService,
        dataset_name: &TableReference,
        overrides: Option<&RefreshOverrides>,
    ) -> Result<Option<RefreshCompletionWaiter>> {
        // Run on-demand partition discovery before forwarding the refresh command.
        // This ensures that any new partition values in the source data are discovered,
        // assigned to executors, and executors are notified -- before they receive the
        // refresh command. Without this, the periodic partition management task might
        // not have discovered new partitions yet, causing executors to ignore data from
        // unassigned partitions. (fixes #10075)
        partition_service
            .reconcile_table(dataset_name, self.as_ref())
            .await
            .map_err(|source| Error::PreRefreshPartitionDiscoveryFailed {
                table_name: dataset_name.to_string(),
                source: Box::new(source),
            })?;

        let executor_registry = &partition_service.executor_registry;

        let overrides_json = match overrides {
            Some(o) => {
                Some(
                    serde_json::to_string(o).map_err(|_| Error::UnableToTriggerRefresh {
                        dataset_name: dataset_name.to_string(),
                        source: crate::accelerated::Error::FailedToTriggerRefresh {
                            source: tokio::sync::mpsc::error::SendError(None),
                        },
                    })?,
                )
            }
            None => None,
        };

        let command = runtime_proto::SchedulerControlMessage {
            message: Some(
                runtime_proto::scheduler_control_message::Message::RefreshDataset(
                    runtime_proto::RefreshDatasetCommand {
                        dataset_name: dataset_name.to_string(),
                        overrides_json,
                    },
                ),
            ),
        };

        let executor_ids = executor_registry.connected_executors().await;
        if executor_ids.is_empty() {
            tracing::warn!(
                "No executors connected to forward refresh for dataset '{dataset_name}'"
            );
            return Ok(None);
        }

        let mut failures = Vec::new();
        for executor_id in &executor_ids {
            if let Err(e) = executor_registry
                .send_command(executor_id, command.clone())
                .await
            {
                tracing::warn!("Failed to send refresh command to executor {executor_id}: {e}");
                failures.push(executor_id.clone());
            }
        }

        if failures.is_empty() {
            tracing::info!(
                "Forwarded refresh for dataset '{dataset_name}' to {} executor(s)",
                executor_ids.len()
            );
        } else {
            tracing::warn!(
                "Refresh for '{dataset_name}' failed for {}/{} executor(s)",
                failures.len(),
                executor_ids.len()
            );
        }

        Ok(None)
    }

    pub async fn update_refresh_sql(
        &self,
        dataset_name: TableReference,
        refresh_sql: String,
    ) -> Result<()> {
        self.refuse_read_replica_refresh(&dataset_name)?;
        let table = self
            .get_accelerated_table_provider(&dataset_name.to_string())
            .await?;

        let refresh_schema = table.schema();

        let (parsed, selected_schema) = refresh_sql::parse_refresh_sql(
            dataset_name.clone(),
            &refresh_sql,
            Arc::clone(&refresh_schema),
        )
        .context(RefreshSqlSnafu)?;
        // Compare the columns only: the acceleration's schema metadata (such as the
        // accelerator name) is not something the refresh SQL selects.
        if selected_schema.fields() != refresh_schema.fields() {
            return RefreshSqlSchemaChangeDisallowedSnafu {
                dataset_name: Arc::from(dataset_name.to_string()),
                selected_columns: Arc::from(
                    selected_schema.fields().iter().map(|f| f.name()).join(", "),
                ),
                refresh_columns: Arc::from(
                    refresh_schema.fields().iter().map(|f| f.name()).join(", "),
                ),
            }
            .fail();
        }

        if let Some(accelerated_table) = spice_table::find_layer::<AcceleratedTable>(
            table.as_ref(),
            spice_table::LayerWalk::Read,
        ) {
            accelerated_table.update_refresh_sql(parsed).await.context(
                UnableToTriggerRefreshSnafu {
                    dataset_name: dataset_name.to_string(),
                },
            )?;
        }

        Ok(())
    }

    /// Update only the partition filters on an accelerated table's refresh.
    ///
    /// `filters` carries the `RefreshSQL` three-state partition-filter semantics:
    /// `None` (not partition-scoped), `Some(filters)` (assigned partitions), or
    /// `Some(empty)` (no partitions assigned — load no rows).
    pub async fn update_partition_filters(
        &self,
        dataset_name: TableReference,
        filters: Option<Vec<datafusion_expr::Expr>>,
    ) -> Result<()> {
        self.refuse_read_replica_refresh(&dataset_name)?;
        let table = self
            .get_accelerated_table_provider(&dataset_name.to_string())
            .await?;

        if let Some(accelerated_table) = spice_table::find_layer::<AcceleratedTable>(
            table.as_ref(),
            spice_table::LayerWalk::Read,
        ) {
            accelerated_table
                .update_partition_filters(filters)
                .await
                .context(UnableToTriggerRefreshSnafu {
                    dataset_name: dataset_name.to_string(),
                })?;
        }

        Ok(())
    }

    /// The name `table_name`'s dataset or view was declared with, when it is an
    /// acceleration a cluster's executors share through one location
    /// (`AcceleratedTable::executors_share`), with whether it is a view;
    /// `None` for any other table.
    pub async fn executors_shared_table(
        &self,
        table_name: &TableReference,
    ) -> Option<(TableReference, bool)> {
        let table = self.get_table(table_name).await?;
        let accelerated = spice_table::find_layer::<AcceleratedTable>(
            table.as_ref(),
            spice_table::LayerWalk::Read,
        )
        .filter(|accelerated| accelerated.executors_share())?;
        Some((
            accelerated.dataset_name().clone(),
            accelerated.serves_view(),
        ))
    }

    pub async fn get_accelerated_table_provider(
        &self,
        dataset_name: &str,
    ) -> Result<Arc<dyn TableProvider>> {
        self.get_accelerated_table_provider_of(&TableReference::from(dataset_name))
            .await
    }

    /// [`Self::get_accelerated_table_provider`] for a table a plan names, which
    /// keeps the catalog and schema the plan resolved it in.
    pub async fn get_accelerated_table_provider_of(
        &self,
        dataset_name: &TableReference,
    ) -> Result<Arc<dyn TableProvider>> {
        let mut table = self
            .ctx
            .table_provider(dataset_name.clone())
            .await
            .map_err(find_datafusion_root)
            .context(UnableToGetTableSnafu)?;
        // Peel what registration stacks between the catalog entry and the
        // accelerated table, so callers reach it. A `PolyTableProvider`-backed
        // accelerator sits inside a `FederatedTableProviderAdaptor`, and a
        // dataset declaring table- or column-level metadata gains a metadata
        // layer; the two nest in either order, so loop.
        //
        // Stops *at* the accelerated table rather than peeling to its
        // accelerator: that is the thing callers are looking for, and peeling
        // past it makes an accelerated dataset look unaccelerated (refresh then
        // reports "Table is not accelerated").
        loop {
            if let Some(adaptor) = table.downcast_ref::<FederatedTableProviderAdaptor>() {
                if let Some(nested_table) = adaptor.table_provider.clone() {
                    table = nested_table;
                    continue;
                }
                return UnableToRetrieveTableFromFederationSnafu {
                    table_name: dataset_name.to_string(),
                }
                .fail();
            }

            if let Some(layered) = table.downcast_ref::<spice_table::SpiceTable>() {
                if layered.layer_as::<AcceleratedTable>().is_some() {
                    break;
                }
                let inner = Arc::clone(layered.below());
                table = inner;
                continue;
            }

            break;
        }
        Ok(table)
    }

    /// Federated tables are attached directly as tables visible in the public `DataFusion` context.
    async fn register_federated_table(
        &self,
        dataset: &Dataset,
        source: Arc<dyn DataConnector>,
        federated_read_table: FederatedTable,
    ) -> Result<()> {
        tracing::debug!("Registering federated table {}", dataset.name);
        let table_exists = self.ctx.table_exist(dataset.name.clone()).unwrap_or(false);
        if table_exists {
            return TableAlreadyExistsSnafu.fail();
        }

        let read_provider = federated_read_table.table_provider().await;
        let source_table_provider =
            Self::federated_provider(dataset, &source, read_provider).await?;

        self.register_metadata_table(dataset, Arc::clone(&source))
            .await?;

        self.ctx
            .register_table(dataset.name.clone(), source_table_provider)
            .map_err(find_datafusion_root)
            .context(UnableToRegisterTableToDataFusionSnafu)?;

        Ok(())
    }

    /// Register `read_provider` for `dataset` in place of `instance`, so that no
    /// query finds the dataset missing. Returns `false`, and changes nothing, once
    /// `instance` is no longer the table registered for it.
    pub(crate) async fn replace_federated_table(
        &self,
        instance: &TableInstance,
        dataset: &Dataset,
        source: &Arc<dyn DataConnector>,
        read_provider: Arc<dyn TableProvider>,
    ) -> Result<bool> {
        let provider = Self::federated_provider(dataset, source, read_provider).await?;
        let _permit = self.change_generations.lock(&dataset.name).await.context(
            UnableToDrainChangesSnafu {
                dataset_name: dataset.name.to_string(),
            },
        )?;
        if !instance.was_registered() || !self.table_instance_is_current(instance).await {
            return Ok(false);
        }
        self.replace_table(&dataset.name, provider)?;
        Ok(true)
    }

    /// The table a dataset without an acceleration is served from.
    async fn federated_provider(
        dataset: &Dataset,
        source: &Arc<dyn DataConnector>,
        read_provider: Arc<dyn TableProvider>,
    ) -> Result<Arc<dyn TableProvider>> {
        let source_table_provider: Arc<dyn TableProvider> = match dataset.access() {
            AccessMode::Read => read_provider,
            AccessMode::ReadWrite | AccessMode::ReadWriteCreate => source
                .read_write_provider(&RuntimeConnectorContext::for_dataset(dataset), dataset)
                .await
                .ok_or_else(|| {
                    WriteProviderNotImplementedSnafu {
                        table_name: dataset.name.to_string(),
                    }
                    .build()
                })?
                .context(UnableToResolveTableProviderSnafu)?,
        };

        Ok(table_provider_with_spicepod_metadata(
            source_table_provider,
            &dataset.metadata,
            &dataset.columns,
        ))
    }

    /// Register a metadata table to the `DataFusion` context if supported by the underlying data connector.
    /// For a dataset `name`, the metadata table will be under `metadata.$name`
    async fn register_metadata_table(
        &self,
        dataset: &Dataset,
        source: Arc<dyn DataConnector>,
    ) -> Result<()> {
        if let Some(table) = source
            .metadata_provider(dataset)
            .await
            .transpose()
            .context(UnableToResolveTableProviderSnafu)?
        {
            self.ctx
                .register_table(
                    TableReference::partial(SPICE_METADATA_SCHEMA, dataset.name.to_string()),
                    table,
                )
                .map_err(find_datafusion_root)
                .context(UnableToRegisterTableToDataFusionSnafu)?;
        }
        Ok(())
    }

    pub(crate) fn register_view(
        self: &Arc<Self>,
        view: Arc<View>,
        secrets: Arc<TokioRwLock<Secrets>>,
        start: ViewStart,
    ) -> Result<JoinHandle<Option<ViewRegistration>>> {
        let writer_changed = start == ViewStart::WriterChanged;
        if !matches!(start, ViewStart::WriterChanged | ViewStart::WriterRecreate) {
            tracing::info!("Initializing view {}", &view.name);
        }
        if !writer_changed && self.ctx.table_exist(view.name.clone()).unwrap_or(false) {
            return TableAlreadyExistsSnafu.fail();
        }
        ensure_schema_exists(&self.ctx, SPICE_DEFAULT_CATALOG, &view.name)?;

        sql_depth_guard::ensure_data_types_within_depth_limit(&view.sql, &PostgreSqlDialect {})
            .map_err(|e| Error::UnableToCreateView {
                reason: format_datafusion_error(&e),
            })?;
        let statements = DFParser::parse_sql_with_dialect(&view.sql, &PostgreSqlDialect {})
            .context(UnableToParseSqlSnafu)?;
        if statements.len() != 1 {
            return UnableToCreateViewSnafu {
                reason: format!(
                    "Expected 1 statement to create view from, received {}",
                    statements.len()
                ),
            }
            .fail();
        }
        sql_depth_guard::ensure_statement_within_depth_limits(&statements[0]).map_err(|e| {
            Error::UnableToCreateView {
                reason: format_datafusion_error(&e),
            }
        })?;

        let ctx = Arc::clone(&self.ctx);
        let df_ref = Arc::clone(self);
        let status = self.runtime_status();
        let dependent_table_names = view::get_view_dependencies(&statements[0], &status);

        let table = view.name.clone();
        tracing::debug!("Creating view {table} with dependent tables {dependent_table_names:?}");

        let register_task: JoinHandle<Option<ViewRegistration>> = spawn(async move {
            let report_failure = |reason: String| {
                if writer_changed {
                    let message = view::view_reopen_warning(&table, reason);
                    tracing::warn!("{message}");
                    status
                        .update_view(&table, status::ComponentStatus::error_with_message(message));
                } else {
                    tracing::error!("Failed to create view '{table}': {reason}");
                    status.update_view(&table, status::ComponentStatus::error_with_message(reason));
                }
            };
            if start != ViewStart::Definition
                && let Some(checkpoint_schema) = view.existing_acceleration_schema().await
            {
                return match df_ref
                    .create_accelerated_view_from_existing(
                        &view,
                        statements[0].clone(),
                        dependent_table_names,
                        checkpoint_schema,
                        secrets,
                        start,
                    )
                    .await
                {
                    Ok(registration) => Some(registration),
                    Err(e) => {
                        report_failure(e.to_string());
                        None
                    }
                };
            }

            // Tables are currently lazily created (i.e. not created until first data is received) so that we know the table schema.
            // This means that we can't create a view on top of a table until the first data is received for all dependent tables and therefore
            // the tables are created. To handle this, wait until all tables are created,
            // including tables only a subquery reads: a Spicepod change that replaces a
            // dataset registers the views reading it again before the dataset is.
            // A table function and `information_schema` are not catalog tables, and never
            // exist.
            let tables_read = {
                let state = ctx.state();
                let mut tables_read = dependent_table_names.clone();
                for table in state
                    .resolve_table_references(&statements[0])
                    .unwrap_or_default()
                {
                    let is_table_function = table.schema().is_none()
                        && state.table_functions().contains_key(table.table());
                    let is_information_schema = table.schema() == Some("information_schema");
                    if !is_table_function && !is_information_schema && !tables_read.contains(&table)
                    {
                        tables_read.push(table);
                    }
                }
                tables_read
            };

            let deadline = Instant::now() + Duration::from_mins(1);
            let mut unresolved_dependent_table: Option<TableReference> = None;

            for dependent_table_name in &tables_read {
                let mut attempts = 0;
                if unresolved_dependent_table.is_some() {
                    break;
                }
                loop {
                    if !df_ref.table_exists(dependent_table_name) {
                        if Instant::now() >= deadline {
                            unresolved_dependent_table = Some(dependent_table_name.clone());
                            break;
                        }

                        if attempts % 10 == 0 {
                            tracing::warn!(
                                "Dependent table {dependent_table_name} for view {table} does not exist, retrying..."
                            );
                        }
                        attempts += 1;
                        sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                    break;
                }
                if attempts > 0 {
                    tracing::info!("Dependent table {dependent_table_name} for view {table} found");
                }
            }

            if let Some(missing_table) = unresolved_dependent_table {
                report_failure(format!("Dependent table {missing_table} does not exist"));
                return None;
            }

            // If view depends on other tables, wait until they are ready
            wait_until_dependent_tables_are_ready(&table, &dependent_table_names, &status).await;

            let shutdown = status.shutdown_token();
            let mut backoff = FibonacciBackoffBuilder::new()
                .max_retries(None)
                .max_duration(Some(Duration::from_mins(5)))
                .build();
            let tbl_provider = loop {
                let tbl_provider = match prepare_view(&ctx, &statements[0], &view).await {
                    Ok(tbl) => tbl,
                    Err(e) => {
                        report_failure(e.to_string());
                        if writer_changed || !crate::view::can_be_prepared_later(&e) {
                            return None;
                        }
                        let delay = backoff.next_duration()?;
                        tokio::select! {
                            () = sleep(delay) => continue,
                            () = shutdown.cancelled() => return None,
                        }
                    }
                };
                if view.acceleration.as_ref().is_none_or(|a| !a.enabled) {
                    break tbl_provider;
                }
                let provider = table_provider_with_spicepod_metadata(
                    tbl_provider,
                    &view.metadata,
                    &view.columns,
                );
                match df_ref
                    .register_accelerated_view(
                        &view,
                        FederatedTable::new_unchecked(Arc::clone(&provider)),
                        provider.schema(),
                        ViewPlan::Built(&provider),
                        Arc::clone(&secrets),
                        start,
                    )
                    .await
                {
                    Ok(registration) => return Some(registration),
                    Err(e) => {
                        report_failure(e.to_string());
                        // Registered again with a fresh index. The registered view of a
                        // changed writer keeps serving, and asks again itself.
                        let rebuild_failed = matches!(
                            &e,
                            Error::UnableToBuildAcceleratedTable { source, .. }
                                if source.is_index_rebuild_failure()
                        );
                        if writer_changed || !rebuild_failed {
                            return None;
                        }
                        let delay = backoff.next_duration()?;
                        tokio::select! {
                            () = sleep(delay) => {}
                            () = shutdown.cancelled() => return None,
                        }
                    }
                }
            };

            // non-accelerated view
            let tbl_provider =
                table_provider_with_spicepod_metadata(tbl_provider, &view.metadata, &view.columns);
            if let Err(e) = ctx.register_table(table.clone(), tbl_provider) {
                tracing::error!("Failed to create view {table}: {e}");
                status.update_view(
                    &table,
                    status::ComponentStatus::error_with_message(e.to_string()),
                );
                return None;
            }
            tracing::info!("{}", view_registered_trace(&table, None));
            status.update_view(&table, status::ComponentStatus::Ready);

            None
        });

        Ok(register_task)
    }

    /// Registers an accelerated view against its existing acceleration, checkpointed
    /// with `checkpoint_schema`, without waiting for the tables it reads (`reads`):
    /// queries are served from the acceleration, and the view's plan is built in the
    /// background once those tables are ready, when its refreshes resume. This is how
    /// an accelerated dataset is served before its source answers. Settings that need a
    /// rebuild wait for those tables within [`REBUILD_SOURCE_WAIT`], as a dataset waits for
    /// its source ([`view_readable_for_rebuild`]). A plan that no longer matches the
    /// acceleration registers the view again from its definition
    /// (see [`crate::view::ViewRefreshSource`]).
    async fn create_accelerated_view_from_existing(
        self: &Arc<Self>,
        view: &Arc<View>,
        statement: datafusion::sql::parser::Statement,
        reads: Vec<TableReference>,
        checkpoint_schema: SchemaRef,
        secrets: Arc<TokioRwLock<Secrets>>,
        start: ViewStart,
    ) -> Result<ViewRegistration> {
        let mut spec = DatasetSpec::new(String::new(), view.name.clone());
        spec.metadata.clone_from(&view.metadata);
        spec.columns.clone_from(&view.columns);
        let served_schema =
            runtime_table::accelerated::checkpoint_primary_key::without_acceleration_primary_key(
                Arc::clone(&checkpoint_schema),
            );
        let source = crate::view::ViewRefreshSource::new_arc(
            Arc::clone(&self.ctx),
            statement,
            Arc::clone(view),
            reads,
            self.runtime_status(),
            served_schema,
        );
        let federated = FederatedTable::new_deferred(
            Arc::new(spec),
            Arc::clone(&source) as Arc<dyn runtime_table::refresh_source::RefreshSource>,
            checkpoint_schema,
            self.runtime_status().shutdown_token(),
        );
        let schema = federated.schema();
        let registration = self
            .register_accelerated_view(
                view,
                federated,
                schema,
                ViewPlan::Deferred(&source),
                secrets,
                start,
            )
            .await?;
        source.mark_registered(registration.instance.clone());
        Ok(registration)
    }

    /// Select the same lease and initial-load behavior for datasets and views.
    /// A deferred `file_create` serves the committed state as a replica until
    /// its writer can reopen it through the recreate. So does a `table` that
    /// opened before this instance last became the writer, until
    /// [`watch_writer_role`] has it reopened.
    ///
    /// The table asks for no reload before it is `installed`: that would
    /// supersede the load that is about to install it. A view's request says
    /// itself whether its table is ([`WriterRoleChange::View`]).
    async fn configure_shared_acceleration(
        &self,
        source: &dyn AccelerationSource,
        table: &Arc<dyn TableProvider>,
        builder: &mut AcceleratedTableBuilder,
        change: &WriterRoleChange,
        installed: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<(Option<data_accelerator_api::WriterRole>, bool)> {
        let registry = self.accelerator_engine_registry();
        let engine = match source.acceleration() {
            Some(acceleration) => registry.get_accelerator_engine(acceleration.engine).await,
            None => None,
        };
        let role = match &engine {
            Some(engine) => engine.writer_role(source).await,
            None => None,
        };
        let Some(role) = role else {
            if matches!(change, WriterRoleChange::Dataset(_)) {
                builder.record_not_shared();
            }
            return Ok((None, false));
        };

        let component = match change {
            WriterRoleChange::Dataset(name) | WriterRoleChange::SourceRecovered(name, _) => {
                self.runtime_status()
                    .set_dataset_writer(name, role.writer.clone());
                AcceleratedComponent::Dataset
            }
            WriterRoleChange::View(..) => AcceleratedComponent::View,
        };
        // Asked once `role` is followed, so a takeover after it reaches the watch.
        let opened_before_takeover = cayenne_opened_before_takeover(table).await;
        let replica = !*role.writes.borrow()
            || opened_before_takeover
            || engine.is_some_and(|engine| engine.recreate_awaits_writer(source));
        let initial_load = shared_initial_load_record(source, registry, component).await?;
        builder.shared(if replica {
            SharedAcceleration::Replica {
                initial_load,
                writer: role.writer.clone(),
            }
        } else {
            let reloads = self.writer_role_changes.clone();
            let change = change.clone();
            SharedAcceleration::Writer {
                initial_load,
                writes: role.writes.clone(),
                reload: Arc::new(move || {
                    if installed
                        .as_ref()
                        .is_none_or(|installed| *installed.borrow())
                    {
                        let _ = reloads.send(change.clone());
                    }
                }),
            }
        });
        Ok((Some(role), replica))
    }

    /// Registers `view` accelerated, refreshed from `federated` and serving `schema`. A
    /// settings change that rebuilds the acceleration drops it only once `view_plan` can
    /// be read.
    async fn register_accelerated_view(
        self: &Arc<Self>,
        view: &View,
        federated: FederatedTable,
        schema: SchemaRef,
        view_plan: ViewPlan<'_>,
        secrets: Arc<TokioRwLock<Secrets>>,
        start: ViewStart,
    ) -> Result<ViewRegistration> {
        let table = &view.name;

        let acceleration =
            view.acceleration
                .as_ref()
                .ok_or_else(|| Error::ExpectedAccelerationSettings {
                    name: table.to_string(),
                })?;

        let previous = if start == ViewStart::WriterChanged {
            Some(self.get_accelerated_table_provider_of(table).await?)
        } else {
            None
        };
        let previous = previous.as_deref().and_then(|provider| {
            spice_table::find_layer::<AcceleratedTable>(provider, spice_table::LayerWalk::Read)
        });

        let accelerated_table_provider = self
            .create_view_accelerator_table(view, view_plan, schema, acceleration, secrets)
            .await
            .map_err(|e| Error::UnableToCreateView {
                reason: match e {
                    Error::UnableToCreateDataAccelerator { source } => {
                        format!("Failed to create view acceleration: {source}")
                    }
                    e => format!("Failed to create view acceleration: {e}"),
                },
            })?;

        // A writer-change reopen serves the same committed rows as its predecessor.
        let mut initial_load_complete =
            previous.is_some_and(|table| table.refresher().initial_load_completed());
        if !initial_load_complete
            && !self.holds_no_acceleration()
            && let Ok(checkpoint) = dataset_checkpointer(
                view,
                self.accelerator_engine_registry(),
                OpenOption::OpenExisting,
                SnapshotBehavior::Disabled,
            )
            .await
            && checkpoint.exists().await
        {
            initial_load_complete = true;
        }

        let mut refresh = Refresh::new(RefreshMode::Full).with_retry(
            view.refresh_retry_enabled(),
            view.refresh_retry_max_attempts(),
        );
        if let Some(refresh_check_interval) = acceleration.refresh_check_interval {
            refresh = refresh.check_interval(refresh_check_interval);
        }

        if let Some(max_jitter) = view.refresh_max_jitter() {
            refresh = refresh.max_jitter(max_jitter);
        }

        let mut builder = AcceleratedTable::builder(
            self.runtime_status(),
            table.clone(),
            Arc::new(federated),
            runtime_table::accelerated::VIEW_FEDERATED_SOURCE.to_string(),
            Arc::clone(&accelerated_table_provider),
            refresh,
            self.io_runtime.clone(),
        );
        builder.cpu_runtime(self.refresh_runtime().cloned());
        builder.cluster_role(self.cluster_config.effective_role());
        // As for a dataset: a cluster's executors may share the view's
        // acceleration through one location.
        if self.cluster_config.effective_role().is_some()
            && let Some(accelerator) = self
                .accelerator_engine_registry
                .get_accelerator_engine(acceleration.engine)
                .await
            && accelerator.executors_share(view)
        {
            builder.executors_share();
        }
        builder.initial_load_complete(initial_load_complete);
        builder.caching(Some(Arc::clone(&self.caching)));
        // An instance that holds no acceleration records no load of it.
        builder.checkpointer_opt(if self.holds_no_acceleration() {
            None
        } else {
            dataset_checkpointer(
                view,
                self.accelerator_engine_registry(),
                OpenOption::CreateIfNotExists,
                acceleration.snapshot_behavior.clone(),
            )
            .await
            .ok()
        });
        builder.refresh_on_startup(acceleration.refresh_on_startup);
        builder.ready_state(view.ready_state);
        if view.has_full_text_column()
            && view.is_file_accelerated()
            && view.runtime.cayenne_vnext()
            && !view.uses_native_full_text(true)
        {
            builder.full_text_per_instance();
        }
        builder.replaces_served_table(self.table_exists(table));
        builder.zero_results_action(acceleration.on_zero_results.clone());
        if acceleration.disable_federation {
            builder.disable_federation();
        }

        if let Some(semaphore) = &self.acceleration_refresh_semaphore {
            builder.refresh_semaphore(Arc::clone(semaphore));
        }

        let instance = Arc::new(OnceLock::new());
        let change = WriterRoleChange::View(table.clone(), Arc::clone(&instance));
        let (writer_role, replica) = self
            .configure_shared_acceleration(
                view,
                &accelerated_table_provider,
                &mut builder,
                &change,
                None,
            )
            .await?;
        let shared = writer_role.is_some();
        let mut accelerated_table =
            builder
                .build()
                .await
                .context(UnableToBuildAcceleratedTableSnafu {
                    dataset_name: table.to_string(),
                })?;

        if let Some(role) = writer_role {
            accelerated_table.attach_task(self.io_runtime.spawn(watch_writer_role(
                role,
                !replica,
                change,
                self.writer_role_changes.clone(),
            )));
        }
        let refresher = accelerated_table.refresher();
        let initial_load_complete = refresher.initial_load_completed();
        let schedule = if replica {
            ViewRefreshSchedule::None
        } else if shared && initial_load_complete {
            ViewRefreshSchedule::Ready
        } else {
            refresher
                .refresh_completion()
                .map_or(ViewRefreshSchedule::None, |completion| {
                    ViewRefreshSchedule::AfterRefresh(completion.any())
                })
        };

        let table_provider = table_provider_with_spicepod_metadata(
            Arc::new(accelerated_table).table_provider(),
            &view.metadata,
            &view.columns,
        );

        self.ctx
            .register_table(table.clone(), Arc::clone(&table_provider))
            .map_err(|e| Error::UnableToCreateView {
                reason: format!("Failed to register view: {e}"),
            })?;

        let registered = Self::table_instance_as_registered(table.clone(), &table_provider);
        let _ = instance.set(registered.clone());
        if let Some(previous) = previous {
            // A dependent plan can keep the old table alive after the swap.
            // Stop its refresh and lease watcher while its reads remain valid.
            let _ = previous.begin_changes_drain();
        }

        if start == ViewStart::WriterChanged {
            tracing::info!("Reopened accelerated view '{table}' after its writer changed.");
        } else {
            tracing::info!("{}", view_registered_trace(table, Some(acceleration)));
        }

        self.accelerated_tables
            .write()
            .await
            .insert(view.name.clone());

        // Ready if its initial load completed and its search index is filled; otherwise the
        // acceleration reports it ready.
        let ready = initial_load_complete && refresher.indexes_filled();
        if start == ViewStart::WriterChanged && initial_load_complete && !ready {
            self.runtime_status
                .update_view(&view.name, status::ComponentStatus::Refreshing);
        }
        // Read again: an index filled since then has reported the view ready already.
        if (initial_load_complete && refresher.indexes_filled())
            || matches!(
                view.ready_state,
                ReadyState::OnRegistration | ReadyState::OnSchemaResolved
            )
            || self.executors_serve_unpartitioned(Some(acceleration))
        {
            self.runtime_status
                .update_view(&view.name, status::ComponentStatus::Ready);
        }

        Ok(ViewRegistration {
            instance: registered,
            schedule,
        })
    }

    /// Returns all table names in user defined schemas (i.e. not system or runtime schemas).
    ///
    /// Specifically filters out:
    ///  - `spice.runtime`
    ///  - `spice.metadata`
    ///  - `spice.eval`
    pub fn get_user_table_names(&self) -> Vec<TableReference> {
        self.ctx
            .catalog_names()
            .iter()
            .flat_map(|ctlg| {
                let schemas = self.ctx.catalog(ctlg).map_or_default(|c| c.schema_names());

                self.ctx.catalog(ctlg).map_or_default(|c| {
                    schemas
                        .iter()
                        .filter(|schema| {
                            !(ctlg == SPICE_DEFAULT_CATALOG && *schema == SPICE_RUNTIME_SCHEMA
                                || *schema == SPICE_METADATA_SCHEMA
                                || *schema == SPICE_SCP_SCHEMA
                                || *schema == SPICE_EVAL_SCHEMA)
                        })
                        .flat_map(|schema| {
                            c.schema(schema)
                                .map_or_default(|s| s.table_names())
                                .iter()
                                .map(|t| {
                                    TableReference::full(
                                        Arc::from(ctlg.clone()),
                                        Arc::from(schema.clone()),
                                        Arc::from(t.clone()),
                                    )
                                })
                                .collect::<Vec<TableReference>>()
                        })
                        .collect::<Vec<TableReference>>()
                })
            })
            .collect_vec()
    }

    pub fn get_public_table_names(&self) -> Result<Vec<String>> {
        Ok(self
            .ctx
            .catalog(SPICE_DEFAULT_CATALOG)
            .context(CatalogMissingSnafu {
                catalog: SPICE_DEFAULT_CATALOG.to_string(),
            })?
            .schema(SPICE_DEFAULT_SCHEMA)
            .context(SchemaMissingSnafu {
                schema: SPICE_DEFAULT_SCHEMA.to_string(),
            })?
            .table_names())
    }

    pub fn query_builder(self: &Arc<Self>, sql: &str) -> QueryBuilder {
        QueryBuilder::new(sql, Arc::clone(self))
    }

    /// Resigns this runtime's snapshot writer leases, so another instance can
    /// take over without waiting for them to lapse.
    pub async fn resign_snapshot_writer_leases(&self) {
        let writers: Vec<_> = self
            .snapshot_writers
            .lock()
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        join_all(writers.iter().map(|writer| writer.resign_writer_lease())).await;
    }

    /// Performs `DataFusion` cleanup during shutdown.
    /// Currently cancels active queries and cleans up accelerated tables.
    pub async fn shutdown(&self) {
        // Don't block self.accelerated_tables as it needs to be modified during table removal
        // and will be cleaned up authomatically by removing accelerated tables.
        tracing::debug!("Datafusion shutdown started");

        let cancelled_queries = self.query_cancel_registry.cancel_all();
        if cancelled_queries > 0 {
            tracing::debug!(
                cancelled_queries,
                "Cancelled active queries during DataFusion shutdown"
            );
        }

        let drain = self.change_generations.begin_shutdown(&self.io_runtime);
        for owner in std::mem::take(&mut *self.bootstrap_owners.lock())
            .into_values()
            .filter_map(|owner| owner.upgrade())
        {
            owner.revoke();
        }
        match tokio::time::timeout(Duration::from_secs(30), drain.wait()).await {
            Ok(Ok(())) => {
                let accelerated_tables = self.accelerated_tables.read().await.clone();
                for table in &accelerated_tables {
                    if let Err(err) = self.deregister_drained_table(table).await {
                        tracing::error!("Failed to clean up '{table}' during shutdown: {err}");
                    }
                }
            }
            Ok(Err(error)) => tracing::error!(
                "Change generations remain fenced after shutdown drain failure: {error}"
            ),
            Err(_) => {
                tracing::error!("Change generations are still draining; shutdown wait timed out");
            }
        }

        self.ctx.deregister_udtf(TEXT_SEARCH_UDTF_NAME);
    }

    /// Create or get a logical plan from the query.
    ///
    /// Only table-function arguments receive `parameters` here; the caller binds
    /// the rest with [`LogicalPlan::with_param_values`]. Plans with substituted
    /// values are not cached, so a cache hit never needs `parameters`.
    pub(crate) async fn get_or_create_logical_plan(
        &self,
        session: &SessionState,
        cache_key_opt: Option<&RawCacheKey>,
        sql: &str,
        parameters: Option<&ParamValues>,
    ) -> Result<LogicalPlan, DataFusionError> {
        let plans_cache = if let Some(cache_key) = cache_key_opt {
            let plans_cache = self.plans_cache_provider();

            if let Some(cache) = plans_cache.as_ref()
                && let Some(plan) = cache
                    .get_raw_key_validated(&cache_key.as_u64(), &plan_matches_scanned_tables)
                    .await
            {
                tracing::trace!("using cached plan for {sql}");
                return Ok(std::sync::Arc::unwrap_or_clone(plan));
            }
            plans_cache
        } else {
            None
        };

        let (plan, placeholders) = self.create_logical_plan(session, sql, parameters).await?;

        // A plan is not cached when it holds substituted table-function parameters,
        // or when it is DDL: planning `CREATE TABLE` stores its `WITH` and
        // `PARTITION BY` options for the analyzer, which takes them when the plan is
        // analyzed, so a cached plan would run without them.
        if placeholders == TableFunctionPlaceholders::Absent
            && let Some(cache) = plans_cache
            && let Some(cache_key) = cache_key_opt
            && !matches!(plan, LogicalPlan::Ddl(_))
        {
            tracing::trace!("caching plan for {sql}");
            self.put_plan_planned_in(cache.as_ref(), session, cache_key, &plan)
                .await;
        }

        Ok(plan)
    }

    /// Stores `plan`, planned against `session`, in the plans cache under `key`,
    /// unless the cache has been cleared since `session` was copied: such a plan
    /// may hold a definition the clear retired (see `plans_generation`).
    pub(crate) async fn cache_plan_planned_in(
        &self,
        session: &SessionState,
        key: &RawCacheKey,
        plan: &LogicalPlan,
    ) {
        if let Some(cache) = self.plans_cache_provider() {
            self.put_plan_planned_in(cache.as_ref(), session, key, plan)
                .await;
        }
    }

    async fn put_plan_planned_in(
        &self,
        cache: &(dyn TabledCacheProvider<LogicalPlan> + Send + Sync),
        session: &SessionState,
        key: &RawCacheKey,
        plan: &LogicalPlan,
    ) {
        let generation = session
            .config()
            .get_extension::<PlansGeneration>()
            .map(|generation| generation.0);
        let current = self.plans_generation.read().await;
        if generation == Some(*current) {
            cache.put_raw_key(&key.as_u64(), plan.clone()).await;
        }
    }

    /// Route SQL through the planner, which intercepts DDL extensions and
    /// Cayenne DML at the statement level, or falls back to `DataFusion`'s
    /// standard planner.
    ///
    /// `parameters` are substituted into table-function arguments first; see
    /// [`runtime_datafusion::table_function_params`].
    pub(crate) async fn create_logical_plan(
        &self,
        session: &SessionState,
        sql: &str,
        parameters: Option<&ParamValues>,
    ) -> Result<(LogicalPlan, TableFunctionPlaceholders), DataFusionError> {
        let mut statement = planner::parse_sql_statement(sql, session)?;
        sql_depth_guard::ensure_statement_within_depth_limits(&statement)?;
        let placeholders = bind_table_function_args(&mut statement, parameters)?;
        self.resolve_pending_initializations_for_statement(session, &statement)
            .await?;

        let ctx = planner::PlannerContext {
            accelerator_engine: self.accelerator_engine.clone(),
            catalog_mode: if self.has_cayenne_catalog() {
                planner::CatalogMode::Cayenne
            } else {
                planner::CatalogMode::Standard
            },
            cluster_role: self.cluster_config.effective_role(),
            ddl_extension_store: Arc::clone(&self.ddl_extension_store),
            executor_registry: self.executor_registry().cloned(),
            ddl_handler: self.cayenne_ddl_handler.clone(),
            io_runtime: self.io_runtime.clone(),
        };

        let plan =
            planner::create_logical_plan_from_statement(sql, statement, session, &ctx).await?;
        Ok((plan, placeholders))
    }

    /// Whether `sql` has a placeholder in a table-function argument, which
    /// means it cannot be planned until its parameters are known.
    ///
    /// Returns `false` if `sql` fails to parse; planning reports the error.
    pub(crate) fn has_table_function_placeholders(&self, sql: &str) -> bool {
        // Borrow the state; `ctx.state()` clones every registered function.
        let state = self.ctx.state_ref();
        let state = state.read();
        // The plain parser suffices: only `CREATE TABLE ... CLUSTER BY` needs
        // `planner::parse_sql_statement`, and it has no table functions.
        let dialect = state.config().options().sql_parser.dialect;
        sql_depth_guard::sql_to_statement(&state, sql, &dialect)
            .and_then(|mut statement| bind_table_function_args(&mut statement, None))
            .is_ok_and(|placeholders| placeholders == TableFunctionPlaceholders::Present)
    }

    pub(crate) async fn clear_cached_plans(&self) {
        tracing::trace!("clearing cached logical plans");
        {
            let mut generation = self.plans_generation.write().await;
            *generation += 1;
            self.ctx
                .state_ref()
                .write()
                .config_mut()
                .set_extension(Arc::new(PlansGeneration(*generation)));
        }
        self.federated_templates.clear();
        if let Some(cache_provider) = self.plans_cache_provider() {
            cache_provider.invalidate_all().await;
        }
    }

    /// Discards every cached plan and result, for a reload that replaces a definition a
    /// query reads through (a view, a catalog or a user function) rather than a table.
    pub(crate) async fn clear_cached_plans_and_results(&self) {
        self.clear_cached_plans().await;
        if let Some(results) = self.results_cache_provider() {
            results.invalidate_all().await;
        }
    }

    /// Plans `sql` and caches the result, so a test can then assert what invalidates the entry.
    ///
    /// Lives here rather than in the test module that uses it because the plan cache's own
    /// traits do, and reaching them from `init::catalog` would mean re-importing the lot.
    #[cfg(test)]
    pub(crate) async fn cache_one_plan(&self, sql: &str) -> Result<(), DataFusionError> {
        let key = cache::key::CacheKey::Query(sql, None)
            .as_raw_key(Box::new(std::hash::DefaultHasher::new()));
        let session = self.ctx.state();
        self.get_or_create_logical_plan(&session, Some(&key), sql, None)
            .await?;
        Ok(())
    }

    /// How many logical plans the cache is holding — the counterpart to
    /// [`Self::clear_cached_plans`]. `None` when no plans cache is installed, which a test
    /// asserting on the count wants to fail on rather than read as an empty cache.
    #[cfg(test)]
    pub(crate) async fn cached_plan_count(&self) -> Option<u64> {
        let provider = self.plans_cache_provider()?;
        provider.checkpoint().await;
        Some(provider.item_count().await)
    }

    fn resolve_catalog_provider(
        &self,
        table_reference: &TableReference,
    ) -> Option<Arc<dyn CatalogProvider>> {
        match table_reference {
            TableReference::Bare { .. } | TableReference::Partial { .. } => {
                self.ctx.catalog(SPICE_DEFAULT_CATALOG)
            }
            TableReference::Full { catalog, .. } => self.ctx.catalog(catalog),
        }
    }

    fn resolve_schema_provider(
        catalog_provider: &Arc<dyn CatalogProvider>,
        table_reference: &TableReference,
    ) -> Option<Arc<dyn SchemaProvider>> {
        match table_reference {
            TableReference::Bare { .. } => catalog_provider.schema(SPICE_DEFAULT_SCHEMA),
            TableReference::Partial { schema, .. } | TableReference::Full { schema, .. } => {
                catalog_provider.schema(schema)
            }
        }
    }

    pub fn bind_scheduler_server(
        &self,
        server: Arc<SchedulerServer<LogicalPlanNode, PhysicalPlanNode>>,
    ) -> Result<()> {
        let mut scheduler_server = self
            .scheduler_server
            .try_write()
            .map_err(|_| Error::UnableToLockWritableSchedulerHandle {})?;
        *scheduler_server = Some(server);
        Ok(())
    }

    pub fn bind_executor_stream_registry(
        &self,
        registry: ExecutorControlStreamRegistry,
    ) -> Result<()> {
        let mut executor_stream_registry = self
            .executor_stream_registry
            .try_write()
            .map_err(|_| Error::UnableToLockWritableExecutorStreamRegistry {})?;
        *executor_stream_registry = Some(registry);
        Ok(())
    }

    /// Returns the executor stream registry if one is bound.
    ///
    /// Returns `None` if no registry is bound or if the read lock cannot be acquired.
    #[must_use]
    pub fn executor_stream_registry(&self) -> Option<ExecutorControlStreamRegistry> {
        self.executor_stream_registry.read().ok()?.clone()
    }

    #[must_use]
    pub fn executor_registry(&self) -> Option<&Arc<ExecutorRegistry>> {
        self.partition_service
            .as_ref()
            .map(|ps| &ps.executor_registry)
    }

    pub fn bind_executor(&self, executor: Arc<Executor>) -> Result<()> {
        let mut executor_handle = self
            .executor
            .try_write()
            .map_err(|_| Error::UnableToLockWritableExecutorHandle {})?;
        *executor_handle = Some(executor);
        Ok(())
    }

    /// Parse a given [`Expr`] from a SQL string.
    ///
    /// The entire `expr` must only contain expressions from the provided [`TableReference`], which itself should be a registered table (i.e. [`DataFusion::register_table`]).
    pub async fn try_parse_expr(
        &self,
        tbl: &TableReference,
        expr: &str,
    ) -> Result<Expr, DataFusionError> {
        let Some(tbl_provider) = self.get_table(tbl).await else {
            return Err(DataFusionError::Plan(format!(
                "Table {tbl} not found when parsing expression"
            )));
        };
        self.ctx
            .parse_sql_expr(expr, &tbl_provider.schema().to_dfschema()?)
    }
}

#[async_trait::async_trait]
impl runtime_cluster::context::PartitionExprResolver for DataFusion {
    async fn try_parse_expr(
        &self,
        tbl: &TableReference,
        expr: &str,
    ) -> Result<Expr, DataFusionError> {
        DataFusion::try_parse_expr(self, tbl, expr).await
    }
}

#[async_trait::async_trait]
impl runtime_cluster::context::PartitionDiscoverer for DataFusion {
    async fn table_partition_values(
        &self,
        table: &TableReference,
        partition_by: &[spicepod::partitioning::PartitionedBy],
    ) -> Result<Vec<runtime_cluster::PartitionValue>, Box<dyn std::error::Error + Send + Sync>>
    {
        crate::cluster::partition::discovery::query_source_partitions(table, partition_by, self)
            .await
            .map_err(|e| match e {
                // Passed on as itself, so the scheduler can tell it apart.
                crate::cluster::partition::Error::DatasetNotLoaded { source } => {
                    Box::new(source) as Box<dyn std::error::Error + Send + Sync>
                }
                e => Box::new(e) as Box<dyn std::error::Error + Send + Sync>,
            })
    }
}

#[async_trait::async_trait]
impl runtime_query_engine::query_engine::QueryEngine for DataFusion {
    fn session_context(&self) -> &Arc<SessionContext> {
        &self.ctx
    }

    async fn get_table(&self, table_ref: &TableReference) -> Option<Arc<dyn TableProvider>> {
        DataFusion::get_table(self, table_ref).await
    }

    fn get_table_sync(&self, table_ref: &TableReference) -> Option<Arc<dyn TableProvider>> {
        DataFusion::get_table_sync(self, table_ref)
    }

    fn table_exists(&self, table_ref: &TableReference) -> bool {
        DataFusion::table_exists(self, table_ref)
    }

    async fn get_arrow_schema(
        &self,
        table_ref: TableReference,
    ) -> runtime_query_engine::query_engine::Result<Schema> {
        DataFusion::get_arrow_schema(self, table_ref.clone())
            .await
            .map_err(|e| QueryEngineError::GetSchema {
                table_ref: table_ref.to_string(),
                source: DataFusionError::External(Box::new(e)),
            })
    }

    fn get_user_table_names(&self) -> Vec<TableReference> {
        DataFusion::get_user_table_names(self)
    }

    fn get_public_table_names(&self) -> runtime_query_engine::query_engine::Result<Vec<String>> {
        DataFusion::get_public_table_names(self).map_err(|e| QueryEngineError::GetTableNames {
            source: DataFusionError::External(Box::new(e)),
        })
    }

    fn is_writable(&self, table_ref: &TableReference) -> bool {
        DataFusion::is_writable(self, table_ref)
    }

    fn is_path_catalog_writable(&self, table_ref: &TableReference) -> bool {
        DataFusion::is_path_catalog_writable(self, table_ref)
    }

    async fn execute_query(
        &self,
        request: runtime_query_engine::query_engine::QueryRequest,
    ) -> runtime_query_engine::query_engine::Result<SendableRecordBatchStream> {
        let arc_self = self
            .datafusion_ref
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| QueryEngineError::QueryExecution {
                source: DataFusionError::Internal(
                    "DataFusion self-reference not initialized (call set_self_ref first)"
                        .to_string(),
                ),
            })?;

        let mut qb = arc_self
            .query_builder(&request.sql)
            .read_only(request.read_only);
        if let Some(params) = request.parameters {
            qb = qb.parameters(Some(params));
        }
        if let Some(allowlist) = request.table_allowlist {
            qb = qb.allow_tables(allowlist);
        }
        if let Some(rows) = request.fetch {
            qb = qb.fetch(rows);
        }
        let query_result =
            qb.build()
                .run()
                .await
                .map_err(|e| QueryEngineError::QueryExecution {
                    source: DataFusionError::External(Box::new(e)),
                })?;
        Ok(query_result.into_record_batch_stream())
    }

    async fn execute_plan(
        &self,
        plan: LogicalPlan,
    ) -> runtime_query_engine::query_engine::Result<SendableRecordBatchStream> {
        let arc_self = self
            .datafusion_ref
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| QueryEngineError::QueryExecution {
                source: DataFusionError::Internal(
                    "DataFusion self-reference not initialized (call set_self_ref first)"
                        .to_string(),
                ),
            })?;
        let query_result = Query::from_logical_plan(&arc_self, plan)
            .run()
            .await
            .map_err(|e| QueryEngineError::QueryExecution {
                source: DataFusionError::External(Box::new(e)),
            })?;
        Ok(query_result.into_record_batch_stream())
    }

    async fn write_data(
        &self,
        table_ref: &TableReference,
        schema: Arc<Schema>,
        data: Vec<RecordBatch>,
        update_type: runtime_query_engine::query_engine::UpdateType,
    ) -> runtime_query_engine::query_engine::Result<()> {
        let update = DataUpdate {
            schema,
            data,
            update_type,
        };
        DataFusion::write_data(self, table_ref, update)
            .await
            .map_err(|e| QueryEngineError::WriteData {
                table_ref: table_ref.to_string(),
                source: DataFusionError::External(Box::new(e)),
            })
    }
}

/// Strips a single layer of outer parentheses from `s` if, and only if, it both starts
/// with `(` and ends with `)`.  For example `(bucket(10, foo))` → `bucket(10, foo)`.
///
/// Using [`str::trim_start_matches`] / [`str::trim_end_matches`] would greedily strip
/// *all* consecutive matching characters, corrupting expressions like `bucket(10, foo)`.
fn strip_outer_parens(s: String) -> String {
    if s.starts_with('(') && s.ends_with(')') {
        s[1..s.len() - 1].to_string()
    } else {
        s
    }
}

/// Resolves a table's partition expression for the engine's distributed DML,
/// the same way [`DataFusion::get_table_partition_expr`] does.
pub(crate) struct RuntimePartitionExprResolver {
    engine: Option<Arc<dyn data_accelerator_api::DataAccelerator>>,
}

impl std::fmt::Debug for RuntimePartitionExprResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimePartitionExprResolver")
            .field("engine", &self.engine.as_ref().map(|engine| engine.name()))
            .finish()
    }
}

impl RuntimePartitionExprResolver {
    pub(crate) fn new(engine: Option<Arc<dyn data_accelerator_api::DataAccelerator>>) -> Self {
        Self { engine }
    }
}

#[async_trait::async_trait]
impl data_accelerator_api::catalog::PartitionExprResolver for RuntimePartitionExprResolver {
    async fn resolve(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        registry: &ExecutorRegistry,
        table: &TableReference,
    ) -> Result<Option<String>, DataFusionError> {
        DataFusion::get_table_partition_expr_from_ctx(self.engine.as_deref(), ctx, registry, table)
            .await
    }
}

/// Shared implementation for resolving a table's partition expression from its catalog
/// provider and optional [`ExecutorRegistry`] metadata.
///
/// When the catalog returns an auto-generated label like `"expr0"` (used for function
/// partition expressions such as `bucket(3, c_nationkey)`), the original SQL expression
/// string is resolved from [`TablePartitionMetadata`] stored in the partition manager.
async fn resolve_table_partition_expr(
    engine: Option<&dyn data_accelerator_api::DataAccelerator>,
    catalog: Option<&dyn CatalogProvider>,
    executor_registry: Option<&ExecutorRegistry>,
    table_reference: &TableReference,
) -> Result<Option<String>, DataFusionError> {
    let schema_name = table_reference.schema().unwrap_or(SPICE_DEFAULT_SCHEMA);

    let expr_string = if let Some(catalog) = catalog
        && let Some(engine) = engine
        && let Some(recorded) = engine
            .table_partition_expr(catalog, schema_name, table_reference.table())
            .await
    {
        recorded.boxed().map_err(DataFusionError::External)?
    } else {
        None
    };

    let provider_expr_string = if let Some(catalog) = catalog
        && let Some(schema) = catalog.schema(schema_name)
    {
        match schema.table(table_reference.table()).await {
            Ok(Some(table_provider)) => partition_expr_from_table_provider(&table_provider),
            Ok(None) => None,
            Err(err) => {
                tracing::debug!(table = %table_reference, error = %err, "Failed to resolve table provider while reading partition expression");
                None
            }
        }
    } else {
        None
    };

    let Some(expr_string) = expr_string.or(provider_expr_string).or_else(|| {
        executor_registry.and_then(|registry| {
            registry
                .federated_partition_store()
                .get_cached_table_metadata(table_reference)
                .and_then(|metadata| metadata.partition_expressions.first().cloned())
        })
    }) else {
        return Ok(None);
    };

    // Resolve auto-generated labels (e.g. "expr0") from partition manager metadata.
    if let Some(Ok(idx)) = expr_string.strip_prefix("expr").map(str::parse::<usize>)
        && let Some(executor_registry) = executor_registry
        && let Some(metadata) = executor_registry
            .federated_partition_store()
            .get_table_metadata(table_reference)
            .await
            .boxed()
            .map_err(DataFusionError::External)?
        && let Some(original) = metadata.partition_expressions.get(idx)
    {
        return Ok(Some(original.clone()));
    }

    Ok(Some(expr_string))
}

fn partition_expr_from_table_provider(table_provider: &Arc<dyn TableProvider>) -> Option<String> {
    if let Some(partitioned) = table_provider.downcast_ref::<PartitionTableProvider>() {
        let partition_exprs = partitioned
            .partition_by()
            .iter()
            .map(|partition| partition.expression.to_string())
            .collect_vec();

        return match partition_exprs.as_slice() {
            [] => None,
            [single] => Some(single.clone()),
            _ => unreachable!(
                "Multi-expression partition expressions are not supported yet: https://github.com/spiceai/spiceai/issues/9937"
            ),
        };
    }

    if let Some(poly) = spice_table::find_layer::<PolyTableProvider>(
        table_provider.as_ref(),
        spice_table::LayerWalk::Write,
    ) {
        return partition_expr_from_table_provider(&poly.writer());
    }

    if let Some(accelerated) = spice_table::find_layer::<AcceleratedTable>(
        table_provider.as_ref(),
        spice_table::LayerWalk::Read,
    ) {
        return partition_expr_from_table_provider(&accelerated.get_accelerator());
    }

    if let Some(layered) = table_provider.downcast_ref::<spice_table::SpiceTable>() {
        return partition_expr_from_table_provider(layered.below());
    }

    if let Some(adaptor) = table_provider.downcast_ref::<FederatedTableProviderAdaptor>()
        && let Some(inner_provider) = adaptor.table_provider.as_ref()
    {
        return partition_expr_from_table_provider(inner_provider);
    }

    None
}

/// Insert `batches` into `provider` as one statement, and one write: the rows
/// are all in hand, and their callers are told one outcome for all of them, so
/// the table commits them whole or not at all ([`datafusion_dml::InsertAsOneWrite`]).
/// The insert states the size of those rows too
/// ([`datafusion_dml::InsertSizeBytes`]), for a table that writes them as data
/// files.
async fn insert_batches(
    provider: Arc<dyn TableProvider>,
    mut state: SessionState,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    overwrite: InsertOp,
) -> std::result::Result<(), append_coalescer::InsertFailure> {
    use append_coalescer::{InsertFailure, InsertStage};
    state
        .config_mut()
        .set_extension(Arc::new(datafusion_dml::InsertAsOneWrite));
    // The rows are all in hand, so their size is known before the table reads
    // the first of them.
    state
        .config_mut()
        .set_extension(Arc::new(datafusion_dml::InsertSizeBytes(
            arrow_tools::batch_bytes::RetainedBytes::of(&batches),
        )));
    let task_ctx = Arc::new(TaskContext::from(&state));
    let insert_stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches.into_iter().map(Ok::<_, DataFusionError>)),
        ),
    );
    let insert_plan = provider
        .insert_into(
            &state,
            Arc::new(StreamingDataUpdateExecutionPlan::new(insert_stream)),
            overwrite,
        )
        .await
        .map_err(|error| InsertFailure::new(InsertStage::Plan, find_datafusion_root(error)))?;
    collect(insert_plan, task_ctx)
        .await
        .map_err(|error| InsertFailure::new(InsertStage::Execute, find_datafusion_root(error)))?;
    Ok(())
}

/// The schema an append to `provider` is converted to when it is written: the
/// stored schema of the engine table beneath it, which the provider registered
/// for the dataset may advertise otherwise (with view types for strings, for
/// one), or the provider's own when there is no engine table. Read when the
/// append is measured, so an in-place schema change is seen.
fn write_schema_of(provider: &Arc<dyn TableProvider>) -> SchemaRef {
    accelerated_table_of(provider, |accelerated| {
        data_accelerator_api::hooks::find_engine_store(
            accelerated.get_accelerator_ref().as_ref(),
            spice_table::LayerWalk::Write,
        )
        .map(|store| store.table_schema())
    })
    .flatten()
    .unwrap_or_else(|| provider.schema())
}

/// The keys an append joins a group by and its size as written
/// ([`append_coalescer::measure_append`]), computed on the CPU pool: evaluating
/// a partition key such as `date_trunc` over an append's rows, converting its
/// columns, or counting the views it nests can hold a thread for milliseconds,
/// which would stall every task on an async worker. The job holds the rows only
/// weakly, so an append cancelled while its job waits for a thread keeps none
/// of them alive, and its job does no work. An append whose keys could not be
/// computed is written alone, with every check the write makes, and counted
/// larger than any group, which it never joins.
async fn measure_append(
    grouping: Arc<AppendGrouping>,
    table: SchemaRef,
    data: &Arc<Vec<RecordBatch>>,
) -> append_coalescer::MeasuredAppend {
    measure_append_with(grouping, table, data, rayon::spawn).await
}

/// [`measure_append`], running its job with `spawn`.
async fn measure_append_with(
    grouping: Arc<AppendGrouping>,
    table: SchemaRef,
    data: &Arc<Vec<RecordBatch>>,
    spawn: impl FnOnce(Box<dyn FnOnce() + Send>),
) -> append_coalescer::MeasuredAppend {
    let rows = Arc::downgrade(data);
    let (send, receive) = tokio::sync::oneshot::channel();
    spawn(Box::new(move || {
        if send.is_closed() {
            return;
        }
        let Some(data) = rows.upgrade() else {
            return;
        };
        let measured = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            append_coalescer::measure_append(&grouping, &table, &data)
        }));
        drop(data);
        // The receiver is gone only when the append was cancelled; nothing
        // waits for its keys.
        let _ = send.send(measured);
    }));
    match receive.await {
        Ok(Ok(measured)) => measured,
        Ok(Err(_)) | Err(_) => append_coalescer::MeasuredAppend {
            keys: append_coalescer::RowKeys::Alone,
            partition: None,
            bytes: usize::MAX,
        },
    }
}

/// The error `write_data` returns for an insert into `table_reference` that failed.
fn insert_error(
    table_reference: &TableReference,
    failure: append_coalescer::InsertFailure,
) -> Error {
    let table_name = table_reference.to_string();
    let stage = failure.stage;
    let source = failure.into_error();
    match stage {
        append_coalescer::InsertStage::Plan => {
            Error::UnableToPlanTableInsert { table_name, source }
        }
        append_coalescer::InsertStage::Execute => {
            Error::UnableToExecuteTableInsert { table_name, source }
        }
    }
}

/// The key of `table_reference`'s append queue: the catalog, schema and table
/// `DataFusion::get_table_provider` resolves it to, defaults filled in as there.
/// One dataset's appends must share a queue whatever name they use, or one
/// queue's append could be written ahead of an earlier append queued in another.
fn queue_key(table_reference: &TableReference) -> TableReference {
    TableReference::full(
        table_reference
            .catalog()
            .unwrap_or(SPICE_DEFAULT_CATALOG)
            .to_string(),
        table_reference
            .schema()
            .unwrap_or(SPICE_DEFAULT_SCHEMA)
            .to_string(),
        table_reference.table().to_string(),
    )
}

/// Who runs a `write_data` call's [`DataFusion::after_write`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Written {
    /// The call wrote its rows itself and follows the write up itself.
    Alone,
    /// A group wrote its rows and followed the write up before telling it.
    InGroup,
}

/// The result a queued append returns to its caller.
fn member_result(
    table_reference: &TableReference,
    outcome: std::result::Result<
        append_coalescer::MemberOutcome,
        tokio::sync::oneshot::error::RecvError,
    >,
) -> Result<()> {
    match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(failure)) => Err(insert_error(table_reference, failure)),
        Err(_) => AppendGroupOutcomeUnknownSnafu {
            table_name: table_reference.to_string(),
        }
        .fail(),
    }
}

/// How `provider`'s accelerated table groups concurrent appends, or `None` when
/// it writes each alone or is not an accelerated table.
fn append_grouping_of(provider: &Arc<dyn TableProvider>) -> Option<Arc<AppendGrouping>> {
    accelerated_table_of(provider, |accelerated| {
        accelerated.append_grouping().map(Arc::clone)
    })
    .flatten()
}

/// `read` of the accelerated table `provider` wraps, or `None` when it wraps none.
/// Unwraps what registration stacks around the accelerated table, as
/// `DataFusion::get_accelerated_table_provider` does.
pub(crate) fn accelerated_table_of<T>(
    provider: &Arc<dyn TableProvider>,
    read: impl FnOnce(&AcceleratedTable) -> T,
) -> Option<T> {
    let mut table = Arc::clone(provider);
    loop {
        if let Some(adaptor) = table.downcast_ref::<FederatedTableProviderAdaptor>() {
            let nested_table = adaptor.table_provider.clone()?;
            table = nested_table;
            continue;
        }
        if let Some(layered) = table.downcast_ref::<spice_table::SpiceTable>() {
            if let Some(accelerated) = layered.layer_as::<AcceleratedTable>() {
                return Some(read(accelerated));
            }
            let inner = Arc::clone(layered.below());
            table = inner;
            continue;
        }
        return None;
    }
}

/// How concurrent appends to a dataset may be written together, or `None` when
/// its appends must each be written alone (see [`append_coalescer`]).
///
/// Only a file-backed Cayenne acceleration that is one table: it keeps the last
/// arrival of a key within one append as across appends, and counts the copies an
/// append repeats itself as superseded, so a group whose members share no key
/// stores and counts what the members would one after another. A `partition_by`
/// dataset is one table when its files each hold one key and record it: a write
/// splits its rows by key into files it commits together, so a group is one
/// write like any other. Such a table is the engine table its write path
/// reaches through the layers registration wraps it in. A dataset whose keys
/// are child tables is not: an append is split by key into writes of separate
/// tables, so each append is written alone. A partitioned group computes its
/// partition key for every row of an append before the append joins, so the
/// key's expressions keep an append whose rows they fail on out of groups, as
/// `non_null` keeps out an append with a null the table refuses. Only a key
/// cheap and bounded to compute there is
/// ([`append_coalescer::partition_key_is_bounded`]); a dataset partitioned by
/// any other expression writes each append alone.
///
/// The key is the one the table resolves: the primary key the opened
/// acceleration reports, which is its stored one even when it kept that through a
/// settings change it cannot apply in place. Without one, it is the key Cayenne
/// creates a table with: the acceleration's `primary_key` when it names columns,
/// otherwise the source's. A key other than the one the table resolves would only
/// let a key two members share into the superseded count; the rows stored are the
/// same. A null, though, fails the whole write, so every column any of these keys
/// names keeps an append with a null in it out of groups.
///
/// The accelerator converts every batch it is given to its schema, so an append
/// is checked against that schema, read when the append is queued, before it
/// joins a group: one with a value the table refuses is written alone, and the
/// keys of the others are read from the rows they write.
fn append_grouping(
    acceleration: &Acceleration,
    source: &FederatedTable,
    accelerator: &Arc<dyn TableProvider>,
    ctx: &SessionContext,
) -> Option<AppendGrouping> {
    if acceleration.engine != Engine::Cayenne || matches!(acceleration.mode, Mode::Memory) {
        return None;
    }
    let partition_key: Vec<datafusion::logical_expr::Expr> = if acceleration.partition_by.is_empty()
    {
        Vec::new()
    } else {
        data_accelerator_api::hooks::find_engine_store(
            accelerator.as_ref(),
            spice_table::LayerWalk::Write,
        )?;
        let schema = datafusion::common::DFSchema::try_from(accelerator.schema()).ok()?;
        let partition_key: Vec<datafusion::logical_expr::Expr> =
            runtime_table_partition::expression::partition_by_expressions(
                &acceleration.partition_by,
                ctx,
                &schema,
            )
            .ok()?
            .into_iter()
            .map(|partition| partition.expression)
            .collect();
        if !partition_key
            .iter()
            .all(|expr| append_coalescer::partition_key_is_bounded(expr, &schema))
        {
            return None;
        }
        partition_key
    };
    let stored: Vec<String> = accelerator.constraints().map_or_default(|constraints| {
        data_accelerator_api::get_primary_keys_from_constraints(constraints, &accelerator.schema())
    });
    let requested: Vec<String> = acceleration
        .primary_key
        .as_ref()
        .map_or_default(|primary_key| primary_key.iter().map(str::to_string).collect());
    let from_source: Vec<String> = source.constraints().map_or_default(|constraints| {
        data_accelerator_api::get_primary_keys_from_constraints(constraints, &source.schema())
    });
    let key = if !stored.is_empty() {
        stored.clone()
    } else if !requested.is_empty() {
        requested.clone()
    } else {
        from_source.clone()
    };
    let mut non_null: Vec<String> = Vec::new();
    for column in stored.into_iter().chain(requested).chain(from_source) {
        if !non_null.contains(&column) {
            non_null.push(column);
        }
    }
    Some(AppendGrouping {
        key: key.into(),
        non_null: non_null.into(),
        partition_key: partition_key.into(),
    })
}

/// Whether a write failed the schema check the runtime runs before inserting anything.
///
/// No rows were written, so the caller can rebuild its batch against the new schema and retry
/// without duplicating rows. The wrapping this reads is applied by `write_data`'s
/// [`QueryEngine`] impl, so the two must change together.
#[must_use]
pub fn is_schema_mismatch(error: &runtime_query_engine::query_engine::Error) -> bool {
    let runtime_query_engine::query_engine::Error::WriteData { source, .. } = error else {
        return false;
    };
    let DataFusionError::External(inner) = source else {
        return false;
    };
    inner
        .downcast_ref::<Error>()
        .is_some_and(|e| matches!(e, Error::SchemaMismatch { .. }))
}

/// The reason a write was refused because the node is a cluster scheduler and the table's
/// writes go only to the acceleration, which the executors hold. Retrying cannot help.
///
/// Reads the wrapping `write_data`'s [`QueryEngine`] impl applies, like [`is_schema_mismatch`].
#[must_use]
pub fn scheduler_write_refusal(error: &runtime_query_engine::query_engine::Error) -> Option<&str> {
    let runtime_query_engine::query_engine::Error::WriteData { source, .. } = error else {
        return None;
    };
    let DataFusionError::External(inner) = source else {
        return None;
    };
    scheduler_refusal_reason(inner.downcast_ref::<Error>()?)
}

/// [`scheduler_write_refusal`] for an error of [`DataFusion::write_data`] or
/// [`DataFusion::write_data_storing`] itself, not wrapped by the [`QueryEngine`] impl.
#[must_use]
pub fn scheduler_refusal_reason(error: &Error) -> Option<&str> {
    match error {
        Error::SchedulerWriteRefused { reason } => Some(reason),
        _ => None,
    }
}

/// Where the writer records its completed initial load and replicas read it.
async fn shared_initial_load_record(
    source: &dyn AccelerationSource,
    registry: Arc<AcceleratorEngineRegistry>,
    component: AcceleratedComponent,
) -> Result<Arc<dyn runtime_checkpoint_api::BlobCheckpointStore>> {
    crate::dataaccelerator::spice_sys::sidecar_for(source, registry, OpenOption::CreateIfNotExists)
        .await
        .and_then(|sidecar| {
            sidecar.blob_checkpoint_store(runtime_checkpoint_api::INITIAL_LOAD_TABLE)
        })
        .with_context(|_| SharedInitialLoadRecordSnafu {
            component: component.noun(),
            name: source.name().clone(),
        })
}

/// How often a `sink` dataset waiting for its first write checks whether the
/// instance that writes its shared acceleration has recorded it.
const SHARED_SINK_RECORD_POLL: Duration = Duration::from_secs(5);

/// Ask for a `sink` dataset waiting for its first write to be reloaded once its
/// acceleration, shared through a location, records a schema: the instance that
/// writes the location wrote it, and the reload registers the stored rows here.
/// Ends when the wait does: a write here registered the dataset (emptying `slot`),
/// or a reload or removal dropped the registration. Holds `slot` weakly, so the
/// wait keeps neither the dataset nor the runtime alive.
async fn reload_when_shared_sink_is_recorded(
    slot: std::sync::Weak<Mutex<Option<PendingSinkRegistration>>>,
    reloads: tokio::sync::mpsc::UnboundedSender<WriterRoleChange>,
) {
    // Whether the previous poll found the schema recorded with this instance writing
    // the acceleration.
    let mut seen_writing = false;
    loop {
        tokio::time::sleep(SHARED_SINK_RECORD_POLL).await;
        let Some(slot) = slot.upgrade() else {
            return;
        };
        let Some(dataset) = slot
            .lock()
            .await
            .as_ref()
            .map(|pending| Arc::clone(&pending.dataset))
        else {
            return;
        };
        drop(slot);
        if crate::dataconnector::sink::accelerated_checkpoint_schema(&dataset)
            .await
            .is_some()
        {
            // A replica reloads at once. The instance that writes the acceleration
            // registers it with its own first write, which records the schema while
            // that registration runs, so it waits a poll for that write to empty the
            // slot. One still waiting then took the acceleration over without a write
            // of its own, and reloads like a replica. A role not known yet is asked
            // again on the next poll.
            match crate::dataaccelerator::spice_sys::writes_shared_acceleration(&dataset).await {
                Some(false) => {
                    let _ = reloads.send(WriterRoleChange::Dataset(dataset.name.clone()));
                    return;
                }
                Some(true) if seen_writing => {
                    let _ = reloads.send(WriterRoleChange::Dataset(dataset.name.clone()));
                    return;
                }
                Some(true) => seen_writing = true,
                None => seen_writing = false,
            }
        }
    }
}

/// How long a change of writer waits for the permit to replace a table.
const REPLACE_PERMIT_WAIT: Duration = Duration::from_secs(1);

/// How often a table that serves the wrong writer role asks again for its
/// dataset to be reloaded, after a reload that did not replace it.
pub(crate) const WRITER_ROLE_RELOAD_RETRY: Duration = Duration::from_secs(15);

/// Ask for `dataset` to be reloaded once this instance starts or stops
/// writing its acceleration, or the engine asks for it to be reopened: a
/// takeover reopens it from the committed state and starts its refresh, a
/// handover stops it, and a reopen replaces a table whose in-memory view may
/// differ from what committed with one built from it. `built_as_writer` is the
/// role the table was built for, and a reopen requested after the role was read
/// counts, so a change between reading the role and starting this watch reloads
/// it too. A table built for the writer is reloaded after any change of role,
/// also when this instance writes again by the time the change is seen: the
/// engine takes no write from a table opened for an earlier turn as the writer.
/// The task belongs to the table: while the table still serves the
/// wrong role or still needs reopening, because a reload failed (its source
/// could not be reached, say), it asks again, and a reload that replaces the
/// table ends it. A reload also ends it when it stops the table's tasks and then
/// cannot open the replacement; the handler of these requests then tries again
/// itself ([`crate::Runtime::reload_on_writer_changes`]).
async fn watch_writer_role<T: Clone>(
    mut role: data_accelerator_api::WriterRole,
    built_as_writer: bool,
    change: T,
    reloads: tokio::sync::mpsc::UnboundedSender<T>,
) {
    // Stays set once requested: only the reload that replaces this table ends
    // the need, and it ends this task with it.
    let mut reopen = false;
    loop {
        if role.reopens.has_changed().unwrap_or(false) {
            role.reopens.mark_unchanged();
            reopen = true;
        }
        let writes = {
            let writes = role.writes.borrow_and_update();
            reopen |= built_as_writer && writes.has_changed();
            *writes
        };
        if writes == built_as_writer && !reopen {
            tokio::select! {
                changed = role.writes.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    reopen |= built_as_writer;
                }
                changed = role.reopens.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    reopen = true;
                }
            }
            continue;
        }
        if reloads.send(change.clone()).is_err() {
            return;
        }
        tokio::select! {
            changed = role.writes.changed() => {
                if changed.is_err() {
                    tokio::time::sleep(WRITER_ROLE_RELOAD_RETRY).await;
                }
            }
            () = tokio::time::sleep(WRITER_ROLE_RELOAD_RETRY) => {}
        }
    }
}

/// Ask for `dataset`, registered without its source, to be reloaded once `source` can be
/// read and its schema is the acceleration's, so that registering with it changes nothing
/// stored. The reload checks both again. The task belongs to the table the reload
/// replaces, so it asks until one does.
async fn request_reload_on_recovery(
    dataset: Arc<Dataset>,
    source: Arc<dyn DataConnector>,
    mut installed: tokio::sync::watch::Receiver<bool>,
    reloads: tokio::sync::mpsc::UnboundedSender<WriterRoleChange>,
) {
    if installed.wait_for(|installed| *installed).await.is_err() {
        return;
    }
    // Its index would be built only to be dropped.
    let source = crate::search::full_text::without_full_text(&source);
    let runtime = dataset.runtime();
    let instance = runtime.df.capture_table_instance(&dataset.name).await;
    let shutdown = runtime.status().shutdown_token();
    loop {
        // Holds the runtime, so it must not outlive the runtime's shutdown.
        tokio::select! {
            () = tokio::time::sleep(WRITER_ROLE_RELOAD_RETRY) => {}
            () = shutdown.cancelled() => return,
        }
        if runtime
            .recovered_source(Arc::clone(&dataset), source)
            .await
            .is_some()
            && reloads
                .send(WriterRoleChange::SourceRecovered(
                    dataset.name.clone(),
                    instance.clone(),
                ))
                .is_err()
        {
            return;
        }
    }
}

/// Whether this instance keeps a full-text index of `dataset` of its own that starts empty
/// with each table: it is not the one Cayenne keeps beside the data, nor only
/// Elasticsearch's, whose warm local tier covers a single column. Every other engine name
/// selects the local index.
fn has_per_instance_full_text(
    dataset: &DatasetSpec,
    refresh_mode: RefreshMode,
    object_native: bool,
) -> bool {
    let columns = dataset
        .columns
        .iter()
        .filter(|c| c.full_text_search.as_ref().is_some_and(|fts| fts.enabled))
        .count();
    dataset.keeps_full_text_per_instance(refresh_mode, object_native)
        && !dataset.uses_native_full_text(object_native)
        && (columns == 1
            || (columns > 1
                && !(cfg!(feature = "elasticsearch")
                    && dataset.fts_engine() == Some("elasticsearch"))))
}

impl Drop for DataFusion {
    fn drop(&mut self) {
        tracing::debug!("DataFusion resources cleanup");
    }
}

#[cfg(test)]
mod writer_role_watch_tests {
    use super::{TableReference, watch_writer_role};
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    struct Watched {
        writes: watch::Sender<bool>,
        reopens: watch::Sender<u64>,
        reloads: mpsc::UnboundedReceiver<TableReference>,
        task: tokio::task::JoinHandle<()>,
    }

    /// A watch over a table built as the writer. `before_spawn` runs after the
    /// role was read and before the watch starts, as a request made while the
    /// table is being built would.
    fn watched(before_spawn: impl FnOnce(&watch::Sender<bool>, &watch::Sender<u64>)) -> Watched {
        let (writes, writes_rx) = watch::channel(true);
        let (reopens, reopens_rx) = watch::channel(0_u64);
        let role = data_accelerator_api::WriterRole {
            read_replica_of: None,
            writes: writes_rx,
            writer: watch::channel(None).1,
            reopens: reopens_rx,
        };
        before_spawn(&writes, &reopens);
        let (sender, reloads) = mpsc::unbounded_channel();
        let task = tokio::spawn(watch_writer_role(
            role,
            true,
            TableReference::bare("orders"),
            sender,
        ));
        Watched {
            writes,
            reopens,
            reloads,
            task,
        }
    }

    async fn next_reload(watched: &mut Watched) -> Option<TableReference> {
        tokio::time::timeout(Duration::from_millis(500), watched.reloads.recv())
            .await
            .ok()
            .flatten()
    }

    #[tokio::test]
    async fn a_reopen_reloads_the_dataset_once() {
        let mut watched = watched(|_, _| {});
        assert_eq!(next_reload(&mut watched).await, None, "nothing asked yet");
        watched.reopens.send_modify(|requests| *requests += 1);
        assert_eq!(
            next_reload(&mut watched).await,
            Some(TableReference::bare("orders")),
            "a reopen asks for a reload"
        );
        assert_eq!(
            next_reload(&mut watched).await,
            None,
            "one request asks once until the retry"
        );
        watched.task.abort();
    }

    #[tokio::test]
    async fn a_reopen_requested_while_the_table_was_built_reloads_it() {
        let mut watched = watched(|_, reopens| reopens.send_modify(|requests| *requests += 1));
        assert_eq!(
            next_reload(&mut watched).await,
            Some(TableReference::bare("orders")),
            "a reopen requested after the role was read still reloads"
        );
        watched.task.abort();
    }

    #[tokio::test]
    async fn a_change_of_writer_still_reloads() {
        let mut watched = watched(|_, _| {});
        watched.writes.send_replace(false);
        assert_eq!(
            next_reload(&mut watched).await,
            Some(TableReference::bare("orders")),
            "a handover asks for a reload"
        );
        watched.task.abort();
    }

    /// The watch sees only the last of two quick changes, and the table was
    /// opened before the first.
    #[tokio::test]
    async fn a_writer_that_writes_again_at_once_still_reloads() {
        let mut watched = watched(|_, _| {});
        assert_eq!(next_reload(&mut watched).await, None, "nothing asked yet");
        watched.writes.send_replace(false);
        watched.writes.send_replace(true);
        assert_eq!(
            next_reload(&mut watched).await,
            Some(TableReference::bare("orders")),
            "a table opened before the handover asks for a reload"
        );
        watched.task.abort();
    }

    #[tokio::test]
    async fn a_writer_that_wrote_again_while_the_table_was_built_reloads() {
        let mut watched = watched(|writes, _| {
            writes.send_replace(false);
            writes.send_replace(true);
        });
        assert_eq!(
            next_reload(&mut watched).await,
            Some(TableReference::bare("orders")),
            "a change after the role was read still reloads"
        );
        watched.task.abort();
    }
}

pub(crate) async fn wait_until_dependent_tables_are_ready(
    table: &TableReference,
    dependent_tables: &[TableReference],
    runtime_status: &Arc<status::RuntimeStatus>,
) {
    tracing::debug!(
        "Waiting for dependent tables {dependent_tables:?} to be ready for {table}",
        table = table
    );

    // Exponential retry with max duration of 10 seconds between retries
    let retry_strategy = FibonacciBackoffBuilder::new()
        .max_retries(None)
        .max_duration(Some(Duration::from_secs(10)))
        .build();
    let dependent_tables = dependent_tables
        .iter()
        .cloned()
        .map(resolve_table_reference)
        .collect::<Vec<_>>();

    let _ = retry(retry_strategy, || async {
        let mut table_statuses = runtime_status.get_dataset_statuses();
        table_statuses.extend(runtime_status.get_view_statuses());
        let statuses = table_statuses
            .into_iter()
            .map(|(key, value)| (resolve_table_reference(key), value))
            .collect::<std::collections::HashMap<_, _>>();
        let catalog_statuses = runtime_status.get_catalog_statuses();

        if let Some(not_ready_table) = dependent_tables.iter().find(|dependent_table| {
            if let Some(s) = statuses.get(dependent_table) {
                s != &status::ComponentStatus::Ready
            } else {
                // Table not tracked as a dataset or view (e.g. a catalog table).
                // Consider it ready if its catalog is registered and ready.
                let catalog = dependent_table.catalog.as_ref();
                catalog_statuses.get(catalog) != Some(&status::ComponentStatus::Ready)
            }
        }) {
            tracing::debug!(
                "Dependent table {not_ready_table} is not ready for {table}. Retrying..."
            );

            return Err(RetryError::transient(()));
        }
        Ok(())
    })
    .await;
}

async fn build_snapshot_creation_config(
    dataset: &Dataset,
    acceleration_settings: &Acceleration,
    refresh_mode: RefreshMode,
    acceleration_layout: AccelerationLayout,
    snapshot_engine_override: Option<
        Arc<dyn runtime_acceleration::snapshot::engine::SnapshotEngine>,
    >,
) -> Result<Option<SnapshotCreationConfig>> {
    // `refresh_mode: snapshot` is a read-only snapshot consumer. Even when the
    // dataset uses `acceleration.snapshots: enabled` (which normally enables
    // both bootstrap and creation), snapshot refresh mode must not publish new
    // snapshots or run the refresh-complete snapshot creation path.
    if matches!(refresh_mode, RefreshMode::Snapshot) {
        return Ok(None);
    }

    // The same rule `snapshot_before_recreate` applies, read from the one place
    // that states it — rationale on `archive_would_be_unrestorable`. A copy per
    // publish path is how the periodic path came to publish an archive the
    // pre-recreation path already refused.
    if data_accelerator_api::snapshots::archive_would_be_unrestorable(
        &engine_to_acceleration_engine(acceleration_settings.engine),
        snapshot_engine_override.as_ref(),
    ) {
        tracing::warn!(
            dataset = %dataset.name,
            "Dataset '{}' will not publish snapshots: its Cayenne metastore catalog is unavailable, so an archive of it would carry no metastore slice and could not be restored. Check that this dataset's `cayenne_metadata_dir` and data directory are readable.",
            dataset.name
        );
        return Ok(None);
    }

    // Same gate as `snapshot_before_recreate`.
    if acceleration_settings.uses_cayenne_datalake() {
        tracing::warn!(
            dataset = %dataset.name,
            "Snapshot creation is disabled for dataset '{}': {}",
            dataset.name,
            runtime_acceleration::acceleration::CAYENNE_DATALAKE_SNAPSHOT_REASON
        );
        return Ok(None);
    }

    let is_streaming_refresh = matches!(refresh_mode, RefreshMode::Changes)
        || (matches!(refresh_mode, RefreshMode::Append) && dataset.time_column.is_none());
    let snapshot_trigger = &acceleration_settings.snapshots_trigger;
    let snapshot_threshold: Option<String> =
        acceleration_settings.snapshots_trigger_threshold.clone();

    let parse_interval = |threshold: &Option<String>| -> Result<Duration> {
        match threshold {
            Some(s) => {
                // Check if string contains a valid time unit
                if !s.chars().any(char::is_alphabetic) {
                    return Err(Error::InvalidSnapshotCreationInterval {
                        source: fundu::ParseError::InvalidInput(
                            "duration must include a unit (e.g., ms, s, m, h)".into(),
                        ),
                    });
                }
                fundu::parse_duration(s).context(InvalidSnapshotCreationIntervalSnafu)
            }
            None => Ok(DEFAULT_SNAPSHOT_CREATION_INTERVAL),
        }
    };

    let parse_batches = |threshold: &Option<String>| -> Result<i64> {
        match threshold {
            Some(s) => {
                let batches = s
                    .parse::<i64>()
                    .context(InvalidSnapshotCreationBatchesSnafu)?;
                if batches <= 0 {
                    SnapshotCreationBatchesShouldBePositiveSnafu.fail()
                } else {
                    Ok(batches)
                }
            }
            None => Ok(DEFAULT_SNAPSHOT_CREATION_BATCHES),
        }
    };

    // Caching mode only supports time_interval - no "refresh complete" or "stream_batches" events.
    let is_caching = matches!(refresh_mode, RefreshMode::Caching);

    let snapshot_creation_trigger = if is_caching {
        match snapshot_trigger {
            None | Some(SnapshotsTrigger::TimeInterval) => {
                let interval = parse_interval(&snapshot_threshold)?;
                SnapshotCreateTrigger::Interval(interval)
            }
            Some(SnapshotsTrigger::RefreshComplete | SnapshotsTrigger::StreamBatches) => {
                return Err(Error::UnsupportedSnapshotTriggerForCaching);
            }
        }
    } else if is_streaming_refresh {
        match snapshot_trigger {
            None | Some(SnapshotsTrigger::TimeInterval) => {
                let interval = parse_interval(&snapshot_threshold)?;
                SnapshotCreateTrigger::Interval(interval)
            }
            Some(SnapshotsTrigger::RefreshComplete) => {
                return Err(Error::UnsupportedRefreshCompleteForStream);
            }
            Some(SnapshotsTrigger::StreamBatches) => {
                let batches = parse_batches(&snapshot_threshold)?;
                SnapshotCreateTrigger::Batches(batches)
            }
        }
    } else {
        match snapshot_trigger {
            None | Some(SnapshotsTrigger::RefreshComplete) => {
                SnapshotCreateTrigger::RefreshComplete
            }
            Some(SnapshotsTrigger::TimeInterval) => {
                let interval = parse_interval(&snapshot_threshold)?;
                SnapshotCreateTrigger::Interval(interval)
            }
            Some(SnapshotsTrigger::StreamBatches) => {
                return Err(Error::UnsupportedStreamBatchesForBatchRefresh);
            }
        }
    };

    let acceleration_engine = match acceleration_settings.engine {
        Engine::Cayenne => AccelerationEngine::Cayenne,
    };

    Ok(SnapshotManager::try_new(
        dataset.name.to_string(),
        acceleration_settings.snapshot_behavior.clone(),
        acceleration_layout,
        acceleration_engine,
    )
    .await
    .map(|sm| {
        let sm = sm.with_snapshots_creation_policy(acceleration_settings.snapshots_creation_policy);
        // How often the dataset creates snapshots decides how long its snapshot
        // writer lease lasts without renewal.
        let snapshot_interval = match &snapshot_creation_trigger {
            SnapshotCreateTrigger::Interval(interval) => Some(*interval),
            SnapshotCreateTrigger::RefreshComplete => dataset.refresh_check_interval(),
            SnapshotCreateTrigger::Batches(_) => None,
        };
        let sm = match snapshot_interval {
            Some(interval) => sm.with_snapshot_interval(interval),
            None => sm,
        };
        let sm = if let Some(engine) = snapshot_engine_override {
            sm.with_snapshot_engine(engine)
        } else {
            sm
        };
        SnapshotCreationConfig::new(Arc::new(sm), snapshot_creation_trigger)
    }))
}

/// Build the per-dataset state required to drive `RefreshMode::Snapshot`.
///
/// Validates that the configuration is sound (snapshots enabled, supported
/// engine, supported reload), constructs a [`SnapshotManager`] for the
/// dataset, wraps the freshly-created accelerator provider in a
/// [`SwappableTableProvider`], and captures a [`ReloadProviderFactory`] that
/// re-runs `create_accelerator_table` on each reload.
#[expect(clippy::too_many_arguments)]
async fn build_snapshot_refresh_state(
    df: &DataFusion,
    dataset: &Dataset,
    refresh_schema: SchemaRef,
    constraints: Option<datafusion::common::Constraints>,
    acceleration_settings: &Acceleration,
    secrets: Arc<TokioRwLock<Secrets>>,
    initial_provider: Arc<dyn TableProvider>,
    bootstrap_loaded_id: Option<u64>,
) -> Result<SnapshotRefreshState> {
    // 1. snapshots must be enabled.
    if !acceleration_settings.snapshot_behavior.bootstrap_enabled() {
        return SnapshotRefreshModeRequiresSnapshotsSnafu.fail();
    }

    // 2. engine must be snapshot-capable (file-based with a known layout).
    let acceleration_engine = engine_to_acceleration_engine(acceleration_settings.engine);

    // 3. accelerator must support reload_from_snapshot.
    let accelerator = df
        .accelerator_engine_registry
        .get_accelerator_engine(acceleration_settings.engine)
        .await
        .ok_or_else(|| Error::SnapshotRefreshModeUnsupportedEngine {
            engine: acceleration_settings.engine.to_string(),
        })?;
    if !accelerator.supports_snapshot_reload() {
        return SnapshotRefreshModeReloadUnsupportedSnafu {
            engine: acceleration_settings.engine.to_string(),
        }
        .fail();
    }

    // 4. obtain (or warn) a SnapshotManager for this dataset.
    let acceleration_layout = get_acceleration_layout(dataset, &df.accelerator_engine_registry)
        .await
        .context(SnapshotRefreshModeLayoutUnavailableSnafu)?;
    if !acceleration_layout.is_enabled() {
        return Err(Error::SnapshotRefreshModeManagerUnavailable);
    }

    let manager = SnapshotManager::try_new(
        dataset.name.to_string(),
        acceleration_settings.snapshot_behavior.clone(),
        acceleration_layout,
        acceleration_engine,
    )
    .await
    .ok_or(Error::SnapshotRefreshModeManagerUnavailable)?;
    // Apply any engine-specific snapshot-engine override (e.g. CayenneSnapshotEngine).
    let manager = match accelerator.snapshot_engine_for_source(dataset).await {
        Some(engine) => manager.with_snapshot_engine(engine),
        None => manager,
    };
    // Build a checkpointer factory mirroring the bootstrap path so the
    // refresh-time `download_latest_snapshot` call can succeed (it requires a
    // factory to materialize a checkpoint for restore).
    let source_for_checkpointer: Arc<dyn crate::dataaccelerator::AccelerationSource> =
        Arc::new(dataset.clone());
    let snapshot_behavior_for_checkpointer = acceleration_settings.snapshot_behavior.clone();
    let registry_for_checkpointer = Arc::clone(&df.accelerator_engine_registry);
    let checkpoint_factory =
        runtime_acceleration::dataset_checkpoint::make_checkpointer_factory(move || {
            let source = Arc::clone(&source_for_checkpointer);
            let snapshot_behavior = snapshot_behavior_for_checkpointer.clone();
            let registry = Arc::clone(&registry_for_checkpointer);
            async move {
                use runtime_acceleration::sidecar::OpenOption;
                use snafu::ResultExt;
                crate::dataaccelerator::spice_sys::dataset_checkpointer(
                    source.as_ref(),
                    registry,
                    OpenOption::OpenExisting,
                    snapshot_behavior,
                )
                .await
                .boxed()
            }
        });
    let manager = manager
        .with_snapshots_creation_policy(acceleration_settings.snapshots_creation_policy)
        .with_checkpointer_factory(checkpoint_factory);
    let manager = Arc::new(manager);

    // 5. clone everything the reload factory needs into 'static state.
    let registry = Arc::clone(&df.accelerator_engine_registry);
    let dataset_owned = Arc::new(dataset.clone());
    let acceleration_settings_owned = acceleration_settings.clone();
    let ctx_owned = Arc::clone(&df.ctx);
    let secrets_for_factory = Arc::clone(&secrets);
    let table_name = dataset.name.clone();
    let schema_for_factory = Arc::clone(&refresh_schema);
    let constraints_for_factory = constraints;

    let provider_factory: ReloadProviderFactory = Arc::new(move || {
        let registry = Arc::clone(&registry);
        let dataset_owned = Arc::clone(&dataset_owned);
        let acceleration_settings_owned = acceleration_settings_owned.clone();
        let ctx_owned = Arc::clone(&ctx_owned);
        let secrets_for_factory = Arc::clone(&secrets_for_factory);
        let table_name = table_name.clone();
        let schema_for_factory = Arc::clone(&schema_for_factory);
        let constraints_for_factory = constraints_for_factory.clone();
        Box::pin(async move {
            registry
                .create_accelerator_table(
                    table_name,
                    schema_for_factory,
                    constraints_for_factory.as_ref(),
                    &acceleration_settings_owned,
                    secrets_for_factory,
                    Some(dataset_owned.as_ref()),
                    ctx_owned,
                )
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })
        })
    });

    let swappable_provider = SwappableTableProvider::new(initial_provider);
    let current_snapshot_id = std::sync::Arc::new(std::sync::Mutex::new(bootstrap_loaded_id));
    let source: Arc<dyn crate::dataaccelerator::AccelerationSource> = Arc::new(dataset.clone());
    // The initial provider serves the local snapshot, which may be older than the
    // one the first refresh restores; the engine may reclaim what an earlier
    // process left that this snapshot no longer references.
    accelerator
        .maintain_after_snapshot_restore(source.as_ref(), &swappable_provider.current())
        .await;

    Ok(SnapshotRefreshState {
        manager,
        accelerator,
        source,
        swappable_provider,
        provider_factory,
        current_snapshot_id,
        metadata_e_tag: Arc::default(),
    })
}

#[cfg(test)]
mod installation_tests;
#[cfg(test)]
mod integer_overflow;

/// Clears `source`'s dataset checkpoint, append cursor and source positions after
/// its acceleration was recreated empty, so the refresh loads it as on a first start.
///
/// It must run before the data connector is built: a connector can read its positions
/// when it is built, and one built earlier would keep using the positions this removes.
async fn clear_recreated_acceleration_state(
    source: &dyn AccelerationSource,
    registry: Arc<AcceleratorEngineRegistry>,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // An engine with no sidecar keeps no checkpoint to clear.
    if let Ok(checkpoint) = dataset_checkpointer(
        source,
        Arc::clone(&registry),
        OpenOption::OpenExisting,
        SnapshotBehavior::Disabled,
    )
    .await
    {
        checkpoint.delete().await?;
    }
    crate::dataaccelerator::spice_sys::append_cursor_store_for(
        source,
        Arc::clone(&registry),
        OpenOption::OpenExisting,
    )
    .await
    .clear()
    .await?;
    crate::dataaccelerator::spice_sys::clear_source_positions(
        source,
        registry,
        OpenOption::OpenExisting,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod scheduler_write_refusal_tests {
    use super::*;

    fn write_error(source: Error) -> runtime_query_engine::query_engine::Error {
        runtime_query_engine::query_engine::Error::WriteData {
            table_ref: "t".to_string(),
            source: DataFusionError::External(Box::new(source)),
        }
    }

    #[test]
    fn reports_the_reason_of_a_scheduler_refusal_only() {
        let refused = write_error(Error::SchedulerWriteRefused {
            reason: "not on a scheduler".to_string(),
        });
        assert_eq!(
            scheduler_write_refusal(&refused),
            Some("not on a scheduler")
        );

        let other = write_error(Error::TableNotWritable {
            table_name: "t".to_string(),
        });
        assert_eq!(scheduler_write_refusal(&other), None);
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field};
    use cache::{SimpleCache, key::CacheKey};
    use datafusion::datasource::MemTable;
    use spicepod::semantic::Column;

    use crate::builder::RuntimeBuilder;

    use super::*;

    #[tokio::test]
    async fn read_replica_refusals_skip_lookup_on_writer_and_without_state_location() {
        use runtime_state_location::{StateLocationCheck, StateLocationRole};

        let mut df = DataFusion::builder(
            status::RuntimeStatus::new(),
            Arc::new(AcceleratorEngineRegistry::default()),
            Handle::current(),
        )
        .build();
        let dataset = TableReference::bare("Orders");
        let recorded_address = "s3://writer/state";
        // Seed an entry whose lookup would reject both operations.
        df.runtime_status
            .set_dataset_read_replica(&dataset, recorded_address.into(), None);
        let writer = StateLocationCheck::new(recorded_address);
        writer.pass(StateLocationRole::Writer);

        let outcomes = [None, Some(writer)].map(|check| {
            df.state_location_check = Arc::new(check.map_or_else(OnceLock::new, OnceLock::from));
            [
                df.refuse_read_replica_write(&dataset),
                df.refuse_read_replica_refresh(&dataset),
            ]
            .map(|result| result.map_err(|error| error.to_string()))
        });
        assert_eq!(outcomes, [[Ok(()), Ok(())], [Ok(()), Ok(())]]);

        df.state_location_check =
            Arc::new(OnceLock::from(StateLocationCheck::new("s3://copy/state")));
        assert!(matches!(
            df.refuse_read_replica_write(&dataset),
            Err(Error::WriteOnReadReplica { dataset, recorded_address })
                if dataset == "Orders" && recorded_address.as_ref() == "s3://writer/state"
        ));
        assert!(matches!(
            df.refuse_read_replica_refresh(&dataset),
            Err(Error::RefreshOnReadReplica { dataset, recorded_address })
                if dataset == "Orders" && recorded_address.as_ref() == "s3://writer/state"
        ));
    }

    /// An append cancelled while the job measuring it waits for a CPU thread
    /// keeps none of its rows alive: the job holds them only weakly, and does
    /// no work once it runs.
    #[test]
    fn a_cancelled_append_leaves_no_rows_with_its_waiting_job() {
        let jobs = parking_lot::Mutex::new(Vec::<Box<dyn FnOnce() + Send>>::new());
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let data = Arc::new(vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            )
            .expect("batch"),
        ]);
        let rows = Arc::downgrade(&data);
        let grouping = Arc::new(AppendGrouping {
            key: Arc::from([]),
            non_null: Arc::from([]),
            partition_key: Arc::from([]),
        });
        let mut measuring = Box::pin(measure_append_with(grouping, schema, &data, |job| {
            jobs.lock().push(job);
        }));
        assert!(
            futures::FutureExt::now_or_never(&mut measuring).is_none(),
            "premise: the append waits for its job"
        );
        drop(measuring);
        drop(data);
        assert!(
            rows.upgrade().is_none(),
            "the cancelled append's rows are freed while its job waits"
        );
        let jobs = jobs.into_inner();
        assert_eq!(jobs.len(), 1, "premise: the append queued one job");
        for job in jobs {
            job();
        }
    }

    /// The dataset's source is named without the credentials its URL carries.
    #[test]
    fn append_requires_time_column_message_leaves_out_url_credentials() {
        let error = Error::AppendRequiresTimeColumn {
            from: "https://alice:hunter2@api.example.com/rows.csv?api_key=abc123".to_string(),
        };
        assert_eq!(
            error.to_string(),
            "Acceleration mode `append` requires `time_column` parameter for source https://api.example.com/rows.csv?api_key=***. Configure `time_column` parameter and try again. For details, visit: https://spiceai.org/docs/reference/spicepod/datasets#time_column"
        );
    }

    /// `mode: file_create` recreates the table empty, so the positions its connector
    /// resumed from are gone before the connector is built.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_recreated_acceleration_keeps_no_source_positions() {
        use runtime_acceleration::{
            Engine,
            acceleration::{Acceleration, Mode},
            sidecar::OpenOption,
            testing::TestAccelerationSource,
        };
        use runtime_checkpoint_api::kafka::{KafkaCheckpoint, KafkaOffset};

        let root = tempfile::tempdir().expect("tempdir");
        let source = TestAccelerationSource::new("events").with_acceleration(Acceleration {
            enabled: true,
            engine: Engine::Cayenne,
            mode: Mode::FileCreate,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    root.path().join("data").to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    root.path().join("metadata").to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });
        let runtime = RuntimeBuilder::new().build().await;
        let registry = runtime.accelerator_engine_registry();
        let accelerator = registry
            .get_accelerator_engine(Engine::Cayenne)
            .await
            .expect("this build links the Cayenne engine");
        accelerator.init(&source).await.expect("init");
        // The offsets the connector of the dropped table recorded.
        let kafka = accelerator
            .sidecar(&source, OpenOption::CreateIfNotExists)
            .await
            .expect("sidecar")
            .kafka_checkpoint_store()
            .expect("kafka store");
        kafka
            .upsert(&KafkaCheckpoint {
                consumer_group_id: "group-1".to_string(),
                topic: "events".to_string(),
                schema_json: "{}".to_string(),
                offsets: vec![KafkaOffset {
                    topic: "events".to_string(),
                    partition: 0,
                    offset: 999,
                }],
            })
            .await
            .expect("kafka checkpoint");

        clear_recreated_acceleration_state(&source, registry)
            .await
            .expect("clear");

        assert!(
            kafka.get().await.expect("kafka get").is_none(),
            "the Kafka offsets of the dropped table must not reach the new connector"
        );
    }

    /// The Cayenne source of the recreate tests, with its data and metastore under `root`.
    fn file_create_source(
        root: &std::path::Path,
    ) -> runtime_acceleration::testing::TestAccelerationSource {
        use runtime_acceleration::{
            Engine,
            acceleration::{Acceleration, Mode},
            testing::TestAccelerationSource,
        };
        TestAccelerationSource::new("events").with_acceleration(Acceleration {
            enabled: true,
            engine: Engine::Cayenne,
            mode: Mode::FileCreate,
            params: [
                (
                    "cayenne_file_path".to_string(),
                    root.join("data").to_string_lossy().into_owned(),
                ),
                (
                    "cayenne_metadata_dir".to_string(),
                    root.join("metadata").to_string_lossy().into_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        })
    }

    /// A first start has no metastore, so no positions to clear.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_recreate_without_a_metastore_has_no_source_positions_to_clear() {
        let root = tempfile::tempdir().expect("tempdir");
        let source = file_create_source(root.path());
        let runtime = RuntimeBuilder::new().build().await;

        clear_recreated_acceleration_state(&source, runtime.accelerator_engine_registry())
            .await
            .expect("a missing metastore holds no positions");
    }

    /// A metastore that exists but does not open fails the recreate: the connector would
    /// otherwise resume from the positions of the table it dropped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_recreate_fails_when_the_metastore_does_not_open() {
        let root = tempfile::tempdir().expect("tempdir");
        let source = file_create_source(root.path());
        std::fs::create_dir_all(root.path().join("metadata")).expect("metadata dir");
        std::fs::write(
            root.path().join("metadata").join("cayenne.db"),
            b"not a SQLite database",
        )
        .expect("an unreadable metastore");
        let runtime = RuntimeBuilder::new().build().await;

        clear_recreated_acceleration_state(&source, runtime.accelerator_engine_registry())
            .await
            .expect_err("positions that cannot be cleared must not reach the new connector");
    }

    /// A metastore whose existence cannot be checked fails the recreate: it may hold the
    /// positions of the table that was dropped.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_recreate_fails_when_the_metastore_cannot_be_checked() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().expect("tempdir");
        let source = file_create_source(root.path());
        let metadata = root.path().join("metadata");
        std::fs::create_dir_all(&metadata).expect("metadata dir");
        std::fs::set_permissions(&metadata, std::fs::Permissions::from_mode(0o000))
            .expect("make the metadata dir unsearchable");
        if std::fs::read_dir(&metadata).is_ok() {
            // Running as root: permissions do not stop the check.
            std::fs::set_permissions(&metadata, std::fs::Permissions::from_mode(0o755))
                .expect("restore the metadata dir");
            return;
        }
        let runtime = RuntimeBuilder::new().build().await;

        let result =
            clear_recreated_acceleration_state(&source, runtime.accelerator_engine_registry())
                .await;
        std::fs::set_permissions(&metadata, std::fs::Permissions::from_mode(0o755))
            .expect("restore the metadata dir");

        result.expect_err("a metastore that cannot be checked is not a missing one");
    }

    #[test]
    fn settings_rebuild_messages_name_the_dataset_the_change_and_the_outcome() {
        let cause = "the existing acceleration of dataset 'trips' was built with settings it cannot adopt in place (`primary_key`: none -> ['id'])";
        assert_eq!(
            acceleration_rebuilt_message(cause),
            "The existing acceleration of dataset 'trips' was built with settings it cannot adopt in place (`primary_key`: none -> ['id']), so it is dropped and reloaded from the source."
        );
        let checkpoint = Error::AccelerationRebuildCheckpoint {
            dataset_name: "trips".to_string(),
            source: "database is locked".into(),
        };
        assert_eq!(
            checkpoint.to_string(),
            "Failed to rebuild the acceleration of dataset 'trips' for its changed settings, so the dataset does not load until a retry succeeds: its load checkpoint could not be cleared. Cause: database is locked"
        );
        assert!(checkpoint.is_retriable());
    }

    /// A table source whose schema a test changes after a plan of it is built.
    #[derive(Debug)]
    struct ChangingSource(parking_lot::Mutex<SchemaRef>);

    impl datafusion::logical_expr::TableSource for ChangingSource {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.0.lock())
        }
    }

    #[test]
    fn a_cached_plan_is_replanned_once_a_table_it_scans_changes_schema() {
        use arrow::datatypes::{DataType, Field};
        use datafusion::logical_expr::LogicalPlanBuilder;

        let narrow = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Int32, true),
        ]));
        let added = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Int32, true),
            Field::new("extra", DataType::Utf8, true),
        ]));
        let widened = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Int64, true),
        ]));
        let relaxed = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("v", DataType::Int32, true),
        ]));
        for projection in [None, Some(vec![0, 1])] {
            let source = Arc::new(ChangingSource(parking_lot::Mutex::new(Arc::clone(&narrow))));
            let plan = LogicalPlanBuilder::scan(
                "t",
                Arc::clone(&source) as Arc<dyn datafusion::logical_expr::TableSource>,
                projection.clone(),
            )
            .expect("scan")
            .build()
            .expect("plan");
            assert!(
                plan_matches_scanned_tables(&plan),
                "{projection:?}: unchanged"
            );

            *source.0.lock() = Arc::clone(&widened);
            assert!(
                !plan_matches_scanned_tables(&plan),
                "{projection:?}: widened"
            );

            // A column that became nullable: a cached `IS NULL` on it would be
            // optimized against the old schema and folded to `false`.
            *source.0.lock() = Arc::clone(&relaxed);
            assert!(
                !plan_matches_scanned_tables(&plan),
                "{projection:?}: relaxed nullability"
            );

            *source.0.lock() = Arc::clone(&added);
            // `SELECT *` expanded to the old columns must be replanned; a
            // projection of the columns that kept their positions still holds.
            assert_eq!(
                plan_matches_scanned_tables(&plan),
                projection.is_some(),
                "{projection:?}: added"
            );
        }
    }

    #[test]
    fn shared_settings_recreate_message_names_the_copy_and_recovery() {
        let expected = "Failed to load dataset 'orders' (cayenne): rebuilding the acceleration (on_conflict changed) would drop its copy in the state location, which other Spice instances may be serving. This instance does not load the dataset; the other instances keep serving its existing rows. Revert the settings change to load it again. See: https://spiceai.org/docs/components/data-accelerators/cayenne";
        assert_eq!(
            shared_settings_recreate_message("orders", "on_conflict changed"),
            expected
        );
        assert_eq!(
            Error::SharedSettingsRecreate {
                dataset_name: "orders".to_string(),
                reason: "on_conflict changed".to_string()
            }
            .to_string(),
            expected
        );
    }

    #[test]
    fn shared_schema_recreate_message_names_the_copy_and_recovery() {
        let expected = "Failed to load dataset 'orders' (cayenne): the source schema changed in a way the acceleration cannot apply in place (v changed from Int32 to Utf8), and rebuilding it would drop its copy in the state location, which other Spice instances may be serving. This instance does not load the dataset; the other instances keep serving its existing rows. Revert the source schema change to load it again. See: https://spiceai.org/docs/components/data-accelerators/cayenne";
        assert_eq!(
            shared_schema_recreate_message(
                "orders",
                "v changed from Int32 to Utf8",
                OnSchemaChange::Block,
                None
            ),
            expected
        );
        assert_eq!(
            Error::SharedSchemaRecreate {
                dataset_name: "orders".to_string(),
                reason: "v changed from Int32 to Utf8".to_string(),
                policy: OnSchemaChange::Block,
                evolving_policy: None,
            }
            .to_string(),
            expected
        );
    }

    #[test]
    fn shared_schema_recreate_message_names_the_policy_that_evolves_in_place() {
        let expected = "Failed to load dataset 'orders' (cayenne): the source schema changed in a way `on_schema_change: block` does not apply in place (1 added column (note)), and rebuilding the acceleration would drop its copy in the state location, which other Spice instances may be serving. This instance does not load the dataset; the other instances keep serving its existing rows. Set `on_schema_change: append_new_columns` to apply the change in place, or revert the source schema change, to load it again. See: https://spiceai.org/docs/components/data-accelerators/cayenne";
        assert_eq!(
            shared_schema_recreate_message(
                "orders",
                "1 added column (note)",
                OnSchemaChange::Block,
                Some(OnSchemaChange::AppendNewColumns)
            ),
            expected
        );
        assert_eq!(
            Error::SharedSchemaRecreate {
                dataset_name: "orders".to_string(),
                reason: "1 added column (note)".to_string(),
                policy: OnSchemaChange::Block,
                evolving_policy: Some(OnSchemaChange::AppendNewColumns),
            }
            .to_string(),
            expected
        );
    }

    fn decide_shared_recreate_recovery(
        current: Vec<(&str, DataType)>,
        incoming: Vec<(&str, DataType)>,
        policy: OnSchemaChange,
        in_place_supported: bool,
    ) -> Option<OnSchemaChange> {
        let schema = |fields: Vec<(&str, DataType)>| {
            Schema::new(
                fields
                    .into_iter()
                    .map(|(name, data_type)| Field::new(name, data_type, true))
                    .collect::<Vec<_>>(),
            )
        };
        policy_that_evolves_in_place(
            &schema(current),
            &schema(incoming),
            &EvolutionContext {
                constraint_columns: &[],
            },
            policy,
            in_place_supported,
        )
    }

    #[test]
    fn shared_schema_recreate_added_column_under_block_names_append_new_columns() {
        // The `file_update` fallback under the default `block` policy.
        assert_eq!(
            decide_shared_recreate_recovery(
                vec![("v", DataType::Int32)],
                vec![("v", DataType::Int32), ("note", DataType::Utf8)],
                OnSchemaChange::Block,
                true,
            ),
            Some(OnSchemaChange::AppendNewColumns)
        );
    }

    #[test]
    fn shared_schema_recreate_widening_under_append_new_columns_names_sync_all_columns() {
        assert_eq!(
            decide_shared_recreate_recovery(
                vec![("v", DataType::Int32)],
                vec![("v", DataType::Int64)],
                OnSchemaChange::AppendNewColumns,
                true,
            ),
            Some(OnSchemaChange::SyncAllColumns)
        );
    }

    #[test]
    fn shared_schema_recreate_widening_and_added_column_under_block_names_sync_all_columns() {
        // The least policy that covers the whole change.
        assert_eq!(
            decide_shared_recreate_recovery(
                vec![("v", DataType::Int32)],
                vec![("v", DataType::Int64), ("note", DataType::Utf8)],
                OnSchemaChange::Block,
                true,
            ),
            Some(OnSchemaChange::SyncAllColumns)
        );
    }

    #[test]
    fn shared_schema_recreate_change_no_policy_evolves_names_no_policy() {
        // A narrowing.
        for policy in [OnSchemaChange::Block, OnSchemaChange::AppendNewColumns] {
            assert_eq!(
                decide_shared_recreate_recovery(
                    vec![("v", DataType::Int64)],
                    vec![("v", DataType::Int32)],
                    policy,
                    true,
                ),
                None
            );
        }
        // A dropped column.
        assert_eq!(
            decide_shared_recreate_recovery(
                vec![("v", DataType::Int32), ("note", DataType::Utf8)],
                vec![("v", DataType::Int32)],
                OnSchemaChange::Block,
                true,
            ),
            None
        );
        // An engine or refresh mode without in-place evolution: no policy helps.
        assert_eq!(
            decide_shared_recreate_recovery(
                vec![("v", DataType::Int32)],
                vec![("v", DataType::Int32), ("note", DataType::Utf8)],
                OnSchemaChange::Block,
                false,
            ),
            None
        );
        // The policy already evolves the change, so naming one would not help.
        assert_eq!(
            decide_shared_recreate_recovery(
                vec![("v", DataType::Int32)],
                vec![("v", DataType::Int32), ("note", DataType::Utf8)],
                OnSchemaChange::AppendNewColumns,
                true,
            ),
            None
        );
    }

    #[test]
    fn retention_use_source_untranslatable_names_the_combination() {
        let err = Error::RetentionUseSourceUntranslatable {
            dataset_name: "events".to_string(),
            connector: "file".to_string(),
            source: crate::accelerated::FallbackRetentionKeepError::ComputedOnly,
        };
        let message = err.to_string();
        assert!(
            message.contains("`on_zero_results: use_source`")
                && message.contains("'events'")
                && message.contains("(file)")
                && message.contains("would return rows retention already removed")
                && message.contains("https://spiceai.org/docs/components/data-accelerators"),
            "the load refusal must name the dataset, the combination, the impact, and the docs: {message}"
        );
    }

    /// Every way of naming a dataset must give the same lock. The OpenTelemetry ingest uses
    /// the bare name and a Flight `DoPut` uses the fully-qualified one; separate locks would
    /// let one of those writes overlap a provider swap and lose its rows.
    #[tokio::test]
    async fn schema_evolve_lock_is_shared_across_table_reference_aliases() {
        let rt = RuntimeBuilder::new().build().await;
        let df = rt.datafusion();

        let bare = df.schema_evolve_lock(&TableReference::bare("metric")).await;
        let partial = df
            .schema_evolve_lock(&TableReference::partial(SPICE_DEFAULT_SCHEMA, "metric"))
            .await;
        let full = df
            .schema_evolve_lock(&TableReference::full(
                SPICE_DEFAULT_CATALOG,
                SPICE_DEFAULT_SCHEMA,
                "metric",
            ))
            .await;

        assert!(
            Arc::ptr_eq(&bare, &partial) && Arc::ptr_eq(&bare, &full),
            "every alias of a dataset must share one rebind lock"
        );

        let other = df.schema_evolve_lock(&TableReference::bare("other")).await;
        assert!(
            !Arc::ptr_eq(&bare, &other),
            "distinct datasets must keep independent locks"
        );
    }

    /// A write is admitted for any table name a writable catalog accepts, so writes to names
    /// that resolve to nothing must not grow the lock map for the life of the process.
    #[tokio::test]
    async fn schema_evolve_locks_drop_the_locks_nobody_holds() {
        let rt = RuntimeBuilder::new().build().await;
        let df = rt.datafusion();

        // Ask for far more locks than the bound, keeping none of them.
        for i in 0..MAX_SCHEMA_EVOLVE_LOCKS * 3 {
            let _ = df
                .schema_evolve_lock(&TableReference::bare(format!("unknown_{i}")))
                .await;
        }

        let held = df.schema_evolve_locks.read().await.len();
        assert!(
            held <= MAX_SCHEMA_EVOLVE_LOCKS,
            "the lock map must stay bounded, holds {held} entries"
        );
    }

    /// A lock in use must survive the cleanup, or two writers to the same dataset would take
    /// different locks and stop excluding each other.
    #[tokio::test]
    async fn schema_evolve_locks_keep_the_locks_still_in_use() {
        let rt = RuntimeBuilder::new().build().await;
        let df = rt.datafusion();

        let held_lock = df.schema_evolve_lock(&TableReference::bare("in_use")).await;

        // Fill the map past its bound so the next call cleans up.
        for i in 0..=MAX_SCHEMA_EVOLVE_LOCKS {
            let _ = df
                .schema_evolve_lock(&TableReference::bare(format!("unknown_{i}")))
                .await;
        }

        let same_lock = df.schema_evolve_lock(&TableReference::bare("in_use")).await;
        assert!(
            Arc::ptr_eq(&held_lock, &same_lock),
            "a lock someone still holds must not be replaced"
        );
    }

    /// Reloading a dataset replaces its pending-registration entry. A registration finishing
    /// against the old entry must leave the replacement alone, or the reloaded dataset can
    /// never register on its first write.
    #[test]
    fn remove_if_same_leaves_a_replacement_entry_in_place() {
        let key = TableReference::bare("metric");
        let mut map: HashMap<TableReference, Arc<u8>> = HashMap::new();

        // The entry a caller claimed, then replaced by a reload.
        let claimed = Arc::new(1_u8);
        let replacement = Arc::new(2_u8);
        map.insert(key.clone(), Arc::clone(&replacement));

        remove_if_same(&mut map, &key, &claimed);
        assert!(
            map.get(&key).is_some_and(|v| Arc::ptr_eq(v, &replacement)),
            "the replacement entry must survive"
        );

        // The unreplaced case still removes.
        map.insert(key.clone(), Arc::clone(&claimed));
        remove_if_same(&mut map, &key, &claimed);
        assert!(!map.contains_key(&key), "the claimed entry must be removed");
    }

    #[test]
    fn accelerated_sink_dataset_writes_to_accelerator_only() {
        // Regression: the `sink` connector discards writes and disables refresh, so an
        // accelerated `sink:` dataset must write directly to the accelerator — otherwise the
        // default WriteThrough path sends data to the discarding sink and the table never
        // completes its initial load (stuck "Acceleration not ready; loading initial data").
        for source in [SINK_DATACONNECTOR, "otlp"] {
            for configured in [
                spicepod::acceleration::WriteMode::WriteThrough,
                spicepod::acceleration::WriteMode::WriteBack,
            ] {
                assert_eq!(
                    select_accelerated_write_mode(source, true, configured),
                    AcceleratedWriteMode::AcceleratorOnly,
                    "accelerated {source} dataset (configured={configured:?}) must write accelerator-only"
                );
            }
        }
    }

    #[test]
    fn a_read_only_source_names_write_mode_acceleration() {
        assert_eq!(
            Error::WriteProviderNotImplemented {
                table_name: "orders".to_string(),
            }
            .to_string(),
            "Dataset 'orders' sets `access: read_write`, but its source connector only supports reads, so the dataset cannot load. Set `acceleration.write_mode: acceleration` to keep its writes in the acceleration, or set `access: read`. See: https://spiceai.org/docs/reference/spicepod/datasets#accelerationwrite_mode"
        );
        assert_eq!(
            crate::Error::AccelerationWriteModeWithChanges {
                dataset_name: "orders".to_string(),
            }
            .to_string(),
            "Dataset 'orders' sets `acceleration.write_mode: acceleration` and refreshes by `changes` (set by `refresh_mode` or by its connector's default), but the source's changes would overwrite writes kept only in the acceleration, so the dataset cannot load. Use `write_mode: write_through` or `write_back` with a change stream, or another `refresh_mode`. See: https://spiceai.org/docs/reference/spicepod/datasets#accelerationwrite_mode"
        );
    }

    #[test]
    fn non_sink_write_mode_selection_is_unchanged() {
        // A normal federated source keeps its configured write mode.
        assert_eq!(
            select_accelerated_write_mode(
                "postgres",
                true,
                spicepod::acceleration::WriteMode::WriteThrough,
            ),
            AcceleratedWriteMode::WriteThrough,
        );
        assert_eq!(
            select_accelerated_write_mode(
                "postgres",
                true,
                spicepod::acceleration::WriteMode::WriteBack,
            ),
            AcceleratedWriteMode::WriteBack,
        );

        // `write_mode: acceleration` keeps writes in the acceleration, whatever the source.
        assert_eq!(
            select_accelerated_write_mode(
                "file",
                true,
                spicepod::acceleration::WriteMode::Acceleration,
            ),
            AcceleratedWriteMode::AcceleratorOnly,
        );

        // A read-only dataset stays WriteThrough even for a sink source (no writes routed).
        assert_eq!(
            select_accelerated_write_mode(
                SINK_DATACONNECTOR,
                false,
                spicepod::acceleration::WriteMode::WriteThrough,
            ),
            AcceleratedWriteMode::WriteThrough,
        );
    }

    fn streaming_broadcast_test_batch(value: i32) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![value])) as arrow::array::ArrayRef],
        )
        .expect("test record batch should be valid")
    }

    async fn registered_schema_with_metadata(
        table_name: &str,
        table_metadata: &HashMap<String, String>,
        columns: &[Column],
    ) -> SchemaRef {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let table_provider =
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("mem table should be created"))
                as Arc<dyn TableProvider>;

        let ctx = SessionContext::new();
        ctx.register_table(
            TableReference::bare(table_name),
            table_provider_with_spicepod_metadata(table_provider, table_metadata, columns),
        )
        .expect("table should register");

        ctx.table_provider(table_name)
            .await
            .expect("registered table should resolve")
            .schema()
    }

    #[tokio::test]
    async fn dataset_spicepod_metadata_is_registered_on_schema_and_fields() {
        let mut dataset = spicepod::component::dataset::Dataset::new("test", "dataset_meta");
        dataset.description = Some("dataset description".to_string());
        dataset.metadata.insert(
            "source_owner".to_string(),
            serde_json::Value::String("analytics".to_string()),
        );

        let mut id_column = Column::new("id");
        id_column.description = Some("stable row id".to_string());
        dataset.columns.push(id_column);

        let metadata = dataset.metadata();
        let schema =
            registered_schema_with_metadata("dataset_meta", &metadata, &dataset.columns).await;

        assert_eq!(
            schema.metadata().get("description").map(String::as_str),
            Some("dataset description")
        );
        assert_eq!(
            schema.metadata().get("source_owner").map(String::as_str),
            Some("analytics")
        );
        let id_field = schema.field_with_name("id").expect("id field should exist");
        assert_eq!(
            id_field.metadata().get("description").map(String::as_str),
            Some("stable row id")
        );
    }

    #[tokio::test]
    async fn view_spicepod_metadata_is_registered_on_schema_and_fields() {
        let mut view = spicepod::component::view::View::new("view_meta".to_string());
        view.description = Some("view description".to_string());

        let mut name_column = Column::new("name");
        name_column.description = Some("display name".to_string());
        view.columns.push(name_column);

        let metadata = view.metadata();
        let schema = registered_schema_with_metadata("view_meta", &metadata, &view.columns).await;

        assert_eq!(
            schema.metadata().get("description").map(String::as_str),
            Some("view description")
        );
        let name_field = schema
            .field_with_name("name")
            .expect("name field should exist");
        assert_eq!(
            name_field.metadata().get("description").map(String::as_str),
            Some("display name")
        );
    }

    #[test]
    fn test_streaming_broadcast_buffer_records_within_limit() {
        let mut buffer = StreamingBroadcastBuffer::default();

        assert!(!buffer.push(&streaming_broadcast_test_batch(1)));

        let batches = buffer.batches().expect("buffer should be publishable");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(buffer.bytes, batches[0].get_array_memory_size());
    }

    #[test]
    fn test_streaming_broadcast_buffer_disables_when_batch_limit_exceeded() {
        let mut buffer = StreamingBroadcastBuffer::default();

        for value in 0..MAX_STREAMING_BROADCAST_BATCHES {
            assert!(!buffer.push(&streaming_broadcast_test_batch(
                i32::try_from(value).expect("test value fits in i32")
            )));
        }

        assert!(buffer.push(&streaming_broadcast_test_batch(999)));
        assert!(buffer.batches().is_none());
        assert!(!buffer.push(&streaming_broadcast_test_batch(1000)));
    }

    /// A table takes writes under its own name, however that name is written, and never
    /// because a table of the same name in another schema or catalog takes them.
    #[tokio::test]
    async fn a_table_is_writable_only_under_its_own_name() {
        let runtime = RuntimeBuilder::new().build().await;
        let df = DataFusion::builder(
            status::RuntimeStatus::new(),
            runtime.accelerator_engine_registry(),
            Handle::current(),
        )
        .build();
        df.mark_dataset_writable(&TableReference::bare("p"))
            .expect("table should be marked writable");
        df.mark_dataset_writable(&TableReference::partial("audit", "q"))
            .expect("table should be marked writable");
        let writable = |name: &str| df.is_writable(&TableReference::parse_str(name));
        // `p` is `spice.public.p`.
        assert_eq!(
            [
                "p",
                "public.p",
                "spice.public.p",
                "audit.p",
                "spice.audit.p",
                "other.public.p"
            ]
            .map(writable),
            [true, true, true, false, false, false]
        );
        // `audit.q` is `spice.audit.q`.
        assert_eq!(
            ["audit.q", "spice.audit.q", "q", "public.q", "other.audit.q"].map(writable),
            [true, true, false, false, false]
        );
    }

    /// Write access is withdrawn from the table named, under every form of its name, and
    /// from no table of the same name in another schema or catalog.
    #[test]
    fn write_access_is_withdrawn_from_the_table_named_and_no_other() {
        let all = || -> HashSet<TableReference> {
            [
                "p",
                "public.p",
                "spice.public.p",
                "audit.p",
                "other.public.p",
                "q",
            ]
            .into_iter()
            .map(TableReference::parse_str)
            .collect()
        };
        let left = |withdrawn: &str| {
            let mut writers = all();
            withdraw_write_access(&mut writers, &TableReference::parse_str(withdrawn));
            let mut left: Vec<String> = writers.iter().map(ToString::to_string).collect();
            left.sort();
            left
        };
        for name in ["p", "public.p", "spice.public.p"] {
            assert_eq!(left(name), ["audit.p", "other.public.p", "q"], "{name}");
        }
        assert_eq!(
            left("audit.p"),
            ["other.public.p", "p", "public.p", "q", "spice.public.p"]
        );
        assert_eq!(
            left("r"),
            [
                "audit.p",
                "other.public.p",
                "p",
                "public.p",
                "q",
                "spice.public.p"
            ]
        );
    }

    /// A write of one OpenTelemetry signal's records goes only into a table shown to store
    /// that signal: one that is not (a replacement storing another signal or none) is
    /// refused before any row is inserted, while a write that names no signal is not checked.
    #[tokio::test]
    async fn a_write_of_a_signal_into_a_table_that_does_not_store_it_inserts_no_row() {
        let runtime = RuntimeBuilder::new().build().await;
        let df = DataFusion::builder(
            status::RuntimeStatus::new(),
            runtime.accelerator_engine_registry(),
            Handle::current(),
        )
        .build();
        let table = TableReference::full(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA, "stored");
        let schema = streaming_broadcast_test_batch(1).schema();
        df.ctx
            .register_table(
                table.clone(),
                Arc::new(
                    MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                        .expect("mem table should be created"),
                ),
            )
            .expect("table should be registered");
        df.mark_dataset_writable(&table)
            .expect("table should be marked writable");
        let update = |value| DataUpdate {
            schema: Arc::clone(&schema),
            data: vec![streaming_broadcast_test_batch(value)],
            update_type: UpdateType::Append,
        };
        let count = || async {
            df.ctx
                .sql("SELECT count(*) FROM spice.public.stored")
                .await
                .expect("count should plan")
                .collect()
                .await
                .expect("count should run")[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("count is Int64")
                .value(0)
        };

        for signal in crate::otlp_datasets::OtlpSignal::ALL {
            let refused = df.write_data_storing(&table, update(1), signal).await;
            assert!(
                matches!(refused, Err(Error::TableReplaced { ref table_name }) if table_name == "spice.public.stored"),
                "a {signal:?} write into a table that stores no signal must be refused, got {refused:?}"
            );
        }
        assert_eq!(count().await, 0, "a refused write inserts no row");

        df.write_data(&table, update(2))
            .await
            .expect("a write that names no signal is not checked");
        assert_eq!(count().await, 1);
    }

    /// A parked `sink` takes the schema of its first write. A write of a signal it does not
    /// store is refused before it registers the sink, so the sink stays parked for the write
    /// it does take, instead of keeping the refused write's columns.
    #[tokio::test]
    async fn a_parked_sink_is_not_registered_by_a_write_of_a_signal_it_does_not_store() {
        let runtime = Arc::new(RuntimeBuilder::new().build().await);
        let df = DataFusion::builder(
            status::RuntimeStatus::new(),
            runtime.accelerator_engine_registry(),
            Handle::current(),
        )
        .build();
        let spec = spicepod::component::dataset::Dataset::new("sink", "parked");
        let app = app::AppBuilder::new("parked_sink")
            .with_dataset(spec.clone())
            .build();
        let dataset = crate::component::dataset::builder::DatasetBuilder::try_from(spec)
            .expect("valid dataset builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::clone(&runtime))
            .build()
            .expect("valid runtime dataset");
        let table = dataset.name.clone();
        df.pending_sink_tables.write().await.insert(
            table.clone(),
            Arc::new(Mutex::new(Some(PendingSinkRegistration {
                dataset: Arc::new(dataset),
                secrets: runtime.secrets(),
                stores: None,
            }))),
        );
        let schema = streaming_broadcast_test_batch(1).schema();

        for signal in crate::otlp_datasets::OtlpSignal::ALL {
            let refused = df
                .ensure_sink_dataset_storing(table.clone(), Arc::clone(&schema), Some(signal))
                .await;
            assert!(
                matches!(refused, Err(Error::TableReplaced { ref table_name }) if table_name == "parked"),
                "a {signal:?} write must not register a sink that stores no signal, got {refused:?}"
            );
            assert_eq!(
                df.parked_sink_store(&table).await,
                Some(None),
                "the sink stays parked after a refused {signal:?} write"
            );
        }
    }

    #[tokio::test]
    async fn test_normalize_table_reference_expands_unique_bare_reference() {
        let runtime = RuntimeBuilder::new().build().await;
        let df = DataFusion::builder(
            status::RuntimeStatus::new(),
            runtime.accelerator_engine_registry(),
            Handle::current(),
        )
        .build();
        let table_reference =
            TableReference::full(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA, "cdc_table");
        let table = Arc::new(
            MemTable::try_new(streaming_broadcast_test_batch(1).schema(), vec![vec![]])
                .expect("mem table should be created"),
        );

        df.ctx
            .register_table(table_reference.clone(), table)
            .expect("table should be registered");

        assert_eq!(
            df.normalize_table_reference(TableReference::bare("cdc_table")),
            table_reference
        );
    }

    #[tokio::test]
    async fn test_get_accelerated_table_provider_peels_metadata_wrapper() {
        // Regression test: when a dataset declares table- or column-level
        // metadata, `register_accelerated_table` registers the AcceleratedTable
        // behind a metadata-enrichment layer. `get_accelerated_table_provider`
        // must peel that layer so callers (e.g. the
        // `/v1/datasets/{name}/acceleration/refresh` handler) can downcast to the
        // inner provider; otherwise refresh wrongly reports "Table is not
        // accelerated". Here a MemTable stands in for the inner AcceleratedTable —
        // the fix is the wrapper peeling, which is independent of the inner type.
        let runtime = RuntimeBuilder::new().build().await;
        let df = DataFusion::builder(
            status::RuntimeStatus::new(),
            runtime.accelerator_engine_registry(),
            Handle::current(),
        )
        .build();

        let inner = Arc::new(
            MemTable::try_new(streaming_broadcast_test_batch(1).schema(), vec![vec![]])
                .expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;

        // Wrap exactly as register_accelerated_table does for a metadata-bearing
        // dataset: non-empty table metadata forces the MetadataEnrichedTableProvider.
        let mut table_metadata = HashMap::new();
        table_metadata.insert("source_owner".to_string(), "analytics".to_string());
        let wrapped =
            table_provider_with_spicepod_metadata(Arc::clone(&inner), &table_metadata, &[]);
        assert!(
            spice_table::find_layer::<data_components::MetadataEnrichedTableProvider>(
                wrapped.as_ref(),
                spice_table::LayerWalk::Read
            )
            .is_some(),
            "precondition: provider should carry a metadata-enrichment layer"
        );

        df.ctx
            .register_table(TableReference::bare("wrapped_accel"), wrapped)
            .expect("table should register");

        let resolved = df
            .get_accelerated_table_provider("wrapped_accel")
            .await
            .expect("should resolve the accelerated table provider");

        assert!(
            resolved.is::<MemTable>(),
            "get_accelerated_table_provider must peel the metadata layer to reach the inner provider"
        );
    }

    /// A Cayenne acceleration's schema carries `spice.accelerator` metadata, which a refresh
    /// SQL's column list does not. Selecting the acceleration's columns must still be
    /// accepted, and any other column list refused.
    #[tokio::test]
    async fn update_refresh_sql_compares_columns_not_schema_metadata() {
        let runtime = RuntimeBuilder::new().build().await;
        let df = DataFusion::builder(
            status::RuntimeStatus::new(),
            runtime.accelerator_engine_registry(),
            Handle::current(),
        )
        .build();
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int64, true),
                Field::new("kind", DataType::Utf8, true),
            ],
            HashMap::from([("spice.accelerator".to_string(), "cayenne".to_string())]),
        ));
        df.ctx
            .register_table(
                TableReference::bare("events"),
                Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("mem table")),
            )
            .expect("table should register");

        for sql in [
            "SELECT id, kind FROM events WHERE id > 1",
            "SELECT * FROM events",
        ] {
            df.update_refresh_sql(TableReference::bare("events"), sql.to_string())
                .await
                .unwrap_or_else(|e| panic!("{sql} selects the acceleration's columns: {e}"));
        }
        for sql in ["SELECT id FROM events", "SELECT kind, id FROM events"] {
            let result = df
                .update_refresh_sql(TableReference::bare("events"), sql.to_string())
                .await;
            assert!(
                matches!(result, Err(Error::RefreshSqlSchemaChangeDisallowed { .. })),
                "{sql} must be refused: {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_get_or_create_logical_plan() {
        static SQL: &str = "SELECT 1";
        let raw_cache_key =
            CacheKey::Query(SQL, None).as_raw_key(Box::new(std::hash::DefaultHasher::new()));

        let runtime = RuntimeBuilder::new().build().await;

        let plan_cache_provider = Arc::new(SimpleCache::new(
            512,
            Duration::from_hours(1),
            std::hash::BuildHasherDefault::<twox_hash::XxHash3_64>::default(),
        ));
        let df = Arc::new(
            DataFusion::builder(
                status::RuntimeStatus::new(),
                runtime.accelerator_engine_registry(),
                Handle::current(),
            )
            .with_caching(Arc::new(
                Caching::new().with_plans_cache(plan_cache_provider),
            ))
            .build(),
        );

        let session = df.ctx.state();

        df.get_or_create_logical_plan(&session, Some(&raw_cache_key), SQL, None)
            .await
            .expect("logical plan");

        let Some(cache_provider) = df.plans_cache_provider() else {
            unreachable!("Cache provider should be available");
        };

        cache_provider.checkpoint().await; // Ensure entry gets logged
        assert_eq!(cache_provider.item_count().await, 1);
        drop(cache_provider);

        // Reusing the same query should no longer at to the cache
        df.get_or_create_logical_plan(&session, Some(&raw_cache_key), SQL, None)
            .await
            .expect("logical plan");

        let Some(cache_provider) = df.plans_cache_provider() else {
            unreachable!("Cache provider should be available");
        };
        cache_provider.checkpoint().await; // Ensure entry gets logged
        assert_eq!(cache_provider.item_count().await, 1);
    }

    /// Returns its string argument as a single row. Like the search UDTFs, it
    /// rejects anything but a literal.
    #[derive(Debug)]
    struct EchoTableFunc;

    impl datafusion::catalog::TableFunctionImpl for EchoTableFunc {
        fn call(&self, args: &[Expr]) -> datafusion::error::Result<Arc<dyn TableProvider>> {
            let [Expr::Literal(datafusion::scalar::ScalarValue::Utf8(Some(value)), _)] = args
            else {
                return datafusion::common::plan_err!(
                    "echo takes one string literal, got {args:?}"
                );
            };
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Utf8,
                false,
            )]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(arrow::array::StringArray::from(vec![
                    value.clone(),
                ]))],
            )?;
            Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
        }
    }

    /// Placeholders in table-function arguments are substituted before
    /// planning, and the resulting plans are not cached.
    #[tokio::test]
    async fn table_function_args_accept_parameters() {
        use datafusion::scalar::ScalarValue;

        static SQL: &str = "SELECT value FROM echo($1) WHERE value <> $2";
        let raw_cache_key =
            CacheKey::Query(SQL, None).as_raw_key(Box::new(std::hash::DefaultHasher::new()));

        let runtime = RuntimeBuilder::new().build().await;
        let plan_cache_provider = Arc::new(SimpleCache::new(
            512,
            Duration::from_hours(1),
            std::hash::BuildHasherDefault::<twox_hash::XxHash3_64>::default(),
        ));
        let df = Arc::new(
            DataFusion::builder(
                status::RuntimeStatus::new(),
                runtime.accelerator_engine_registry(),
                Handle::current(),
            )
            .with_caching(Arc::new(
                Caching::new().with_plans_cache(plan_cache_provider),
            ))
            .build(),
        );
        df.ctx.register_udtf("echo", Arc::new(EchoTableFunc));
        let session = df.ctx.state();

        for value in ["fox", "dog"] {
            let params = ParamValues::from(vec![ScalarValue::from(value), ScalarValue::from("")]);
            let plan = df
                .get_or_create_logical_plan(&session, Some(&raw_cache_key), SQL, Some(&params))
                .await
                .expect("plan with parameters")
                .with_param_values(params)
                .expect("bind the remaining parameters");
            let batches = df
                .ctx
                .execute_logical_plan(plan)
                .await
                .expect("execute")
                .collect()
                .await
                .expect("collect");
            let column = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("string column");
            assert_eq!(column.value(0), value);
        }

        let Some(cache_provider) = df.plans_cache_provider() else {
            unreachable!("Cache provider should be available");
        };
        cache_provider.checkpoint().await;
        assert_eq!(
            cache_provider.item_count().await,
            0,
            "a plan that holds parameter values must not be cached"
        );

        assert!(df.has_table_function_placeholders(SQL));
        assert!(
            !df.has_table_function_placeholders("SELECT value FROM echo('fox') WHERE value <> $1")
        );
    }

    /// A session copied before a reload clears the plan cache keeps the functions the
    /// reload retired, so a plan built from it must not be cached.
    #[tokio::test]
    async fn a_plan_from_a_session_copied_before_a_plan_cache_clear_is_not_cached() {
        static SQL: &str = "SELECT value FROM echo('fox')";
        let raw_cache_key =
            CacheKey::Query(SQL, None).as_raw_key(Box::new(std::hash::DefaultHasher::new()));

        let runtime = RuntimeBuilder::new().build().await;
        let plan_cache_provider = Arc::new(SimpleCache::new(
            512,
            Duration::from_hours(1),
            std::hash::BuildHasherDefault::<twox_hash::XxHash3_64>::default(),
        ));
        let df = Arc::new(
            DataFusion::builder(
                status::RuntimeStatus::new(),
                runtime.accelerator_engine_registry(),
                Handle::current(),
            )
            .with_caching(Arc::new(
                Caching::new().with_plans_cache(plan_cache_provider),
            ))
            .build(),
        );
        df.ctx.register_udtf("echo", Arc::new(EchoTableFunc));

        let session = df.ctx.state();
        df.clear_cached_plans().await;
        df.get_or_create_logical_plan(&session, Some(&raw_cache_key), SQL, None)
            .await
            .expect("plan from the copied session");

        let Some(cache_provider) = df.plans_cache_provider() else {
            unreachable!("Cache provider should be available");
        };
        cache_provider.checkpoint().await;
        assert_eq!(
            cache_provider.item_count().await,
            0,
            "a plan from a session copied before a clear must not be cached"
        );

        let session = df.ctx.state();
        df.get_or_create_logical_plan(&session, Some(&raw_cache_key), SQL, None)
            .await
            .expect("plan from a session copied after the clear");
        cache_provider.checkpoint().await;
        assert_eq!(
            cache_provider.item_count().await,
            1,
            "a plan from a session copied after a clear is cached"
        );
    }

    /// Each plan of a `CREATE TABLE` stores its options for the analyzer, which takes
    /// them: a Flight SQL client plans the statement to advertise its schema, then
    /// again to run it.
    #[tokio::test]
    async fn each_plan_of_a_create_table_stores_its_options() {
        static SQL: &str = "CREATE TABLE t (id BIGINT, region VARCHAR) \
            WITH (\"acceleration.engine\" = 'cayenne') PARTITION BY region";
        let raw_cache_key =
            CacheKey::Query(SQL, None).as_raw_key(Box::new(std::hash::DefaultHasher::new()));

        let runtime = RuntimeBuilder::new().build().await;
        let plan_cache_provider = Arc::new(SimpleCache::new(
            512,
            Duration::from_hours(1),
            std::hash::BuildHasherDefault::<twox_hash::XxHash3_64>::default(),
        ));
        let df = Arc::new(
            DataFusion::builder(
                status::RuntimeStatus::new(),
                runtime.accelerator_engine_registry(),
                Handle::current(),
            )
            .with_caching(Arc::new(
                Caching::new().with_plans_cache(plan_cache_provider),
            ))
            .build(),
        );
        let session = df.ctx.state();

        for _ in 0..2 {
            df.get_or_create_logical_plan(&session, Some(&raw_cache_key), SQL, None)
                .await
                .expect("logical plan");
            let options = df
                .ddl_extension_store()
                .write()
                .expect("DDL extension store lock")
                .remove(&TableReference::parse_str("t"));
            assert!(options.is_some(), "the plan stored no options");
        }
    }

    #[cfg(feature = "snapshots")]
    mod build_snapshot_creation_config_tests {
        use super::*;
        use crate::component::dataset::Dataset;
        use crate::component::dataset::acceleration::{Acceleration, RefreshMode};
        use runtime_acceleration::snapshot::SnapshotBehavior;
        use spicepod::acceleration::{SnapshotsCompaction, SnapshotsTrigger};
        use spicepod::component::snapshot::Snapshots;
        use std::sync::Arc;
        use tempfile::TempDir;

        /// The Cayenne snapshot engine production passes as the override; without it a
        /// Cayenne archive would be unrestorable and no config is built at all (see
        /// `cayenne_does_not_publish_without_its_snapshot_engine`).
        fn test_snapshot_engine() -> Arc<dyn runtime_acceleration::snapshot::engine::SnapshotEngine>
        {
            Arc::new(runtime_acceleration::snapshot::engine::DefaultSnapshotEngine)
        }

        async fn create_test_dataset(time_column: Option<String>) -> Dataset {
            let runtime = crate::Runtime::builder().build().await;
            Dataset {
                spec: crate::component::dataset::DatasetSpec {
                    from: "test".to_string(),
                    name: TableReference::bare("test_dataset"),
                    access: AccessMode::Read,
                    params: HashMap::new(),
                    metadata: HashMap::new(),
                    columns: vec![],
                    schema: None,
                    has_metadata_table: false,
                    replication: None,
                    time_column,
                    time_format: None,
                    time_partition_column: None,
                    time_partition_format: None,
                    acceleration: None,
                    embeddings: vec![],
                    unsupported_type_action: None,
                    ready_state: ReadyState::OnRegistration,
                    metrics: Metrics::default(),
                    vectors: None,
                    full_text_search: None,
                    check_availability: crate::component::dataset::CheckAvailability::Disabled,
                    check_availability_interval: None,
                    on_schema_change: crate::component::dataset::OnSchemaChange::default(),
                    drasi: None,
                },
                app: Arc::new(app::App::default()),
                runtime: Arc::new(runtime),
            }
        }

        fn create_snapshots_behavior(
            location: Option<String>,
            secrets: &Arc<TokioRwLock<Secrets>>,
        ) -> SnapshotBehavior {
            SnapshotBehavior::enabled(
                Arc::new(Snapshots {
                    location,
                    enabled: true,
                    ..Snapshots::default()
                }),
                Arc::downgrade(secrets),
                Handle::current(),
                SnapshotsCompaction::Enabled,
            )
        }

        fn create_acceleration_with_trigger(
            snapshot_location: Option<String>,
            engine: Engine,
            trigger: Option<SnapshotsTrigger>,
            threshold: Option<String>,
            secrets: &Arc<TokioRwLock<Secrets>>,
        ) -> Acceleration {
            Acceleration {
                snapshot_behavior: create_snapshots_behavior(snapshot_location, secrets),
                engine,
                snapshots_trigger: trigger,
                snapshots_trigger_threshold: threshold,
                ..Default::default()
            }
        }

        #[tokio::test]
        async fn test_default() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                None,
                Engine::Cayenne,
                None,
                None,
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Full,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            assert!(result.expect("config should exist").is_none());
        }

        /// A Cayenne dataset must not publish a snapshot the default engine
        /// wrote: that archive carries the raw `cayenne.db` and no per-dataset
        /// metastore slice, and publishing it makes an unrestorable archive the
        /// store's `current-snapshot-id`. `snapshot_engine_for_source` returns
        /// `None` on a catalog or data-directory failure, so the absent
        /// override is the observable form of that failure here.
        ///
        /// Partitioned and unpartitioned alike: `snapshot_before_recreate`
        /// draws no such distinction, and the slice is what makes either one
        /// restorable.
        #[tokio::test]
        async fn cayenne_does_not_publish_without_its_snapshot_engine() {
            for partition_by in [
                vec![],
                vec![spicepod::partitioning::PartitionedBy {
                    name: "part_col".to_string(),
                    expression: "part_col".to_string(),
                }],
            ] {
                let dataset = create_test_dataset(None).await;
                let acceleration = Acceleration {
                    partition_by,
                    ..create_acceleration_with_trigger(
                        Some("file:///tmp".to_string()),
                        Engine::Cayenne,
                        Some(SnapshotsTrigger::RefreshComplete),
                        None,
                        &dataset.runtime().secrets(),
                    )
                };
                let temp_dir = TempDir::new().expect("Failed to create temp dir");

                let result = build_snapshot_creation_config(
                    &dataset,
                    &acceleration,
                    RefreshMode::Full,
                    AccelerationLayout::cayenne(
                        temp_dir.path().join("metadata"),
                        temp_dir.path().join("data"),
                    ),
                    None,
                )
                .await;

                assert!(
                    result
                        .expect("an absent snapshot engine is not an error")
                        .is_none(),
                    "Cayenne must not publish through the default engine (partition_by={:?})",
                    acceleration.partition_by
                );
            }
        }

        #[tokio::test]
        async fn test_snapshot_refresh_mode_is_reader_only() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                Some("file:///tmp".to_string()),
                Engine::Cayenne,
                Some(SnapshotsTrigger::RefreshComplete),
                None,
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Snapshot,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            assert!(
                result.expect("snapshot reader should not error").is_none(),
                "refresh_mode: snapshot must not create a snapshot creation config"
            );
        }

        #[tokio::test]
        async fn test_snapshot_refresh_mode_ignores_create_trigger_validation() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                Some("file:///tmp".to_string()),
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                Some("not-a-valid-batch-count".to_string()),
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Snapshot,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            assert!(
                result
                    .expect("snapshot reader should ignore creation trigger config")
                    .is_none(),
                "refresh_mode: snapshot should ignore snapshot creation trigger settings"
            );
        }

        #[tokio::test]
        async fn test_stream_batches_for_append_streaming_mode() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                Some("file:///tmp".to_string()),
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                Some("25".to_string()),
                &dataset.runtime().secrets(),
            );

            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");
            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Append,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            // StreamBatches should work for streaming mode
            assert!(
                result.is_ok(),
                "Expected Ok for streaming with StreamBatches, got: {result:?}",
            );
            let config = result
                .expect("config should exist")
                .expect("config should be Some");
            match config.create_trigger {
                SnapshotCreateTrigger::Batches(count) => {
                    assert_eq!(count, 25, "Expected 25 batches");
                }
                other => panic!("Expected Batches trigger, got: {other:?}"),
            }
        }

        #[tokio::test]
        async fn test_stream_batches_for_changes_streaming_mode() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                Some("file:///tmp".to_string()),
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                Some("25".to_string()),
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Changes,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            // StreamBatches should work for streaming mode
            assert!(
                result.is_ok(),
                "Expected Ok for streaming with StreamBatches, got: {result:?}",
            );
            let config = result
                .expect("config should exist")
                .expect("config should be Some");
            match config.create_trigger {
                SnapshotCreateTrigger::Batches(count) => {
                    assert_eq!(count, 25, "Expected 25 batches");
                }
                other => panic!("Expected Batches trigger, got: {other:?}"),
            }
        }

        #[tokio::test]
        async fn test_stream_batches_unsupported_for_full_refresh_mode() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                Some("file:///tmp".to_string()),
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                None,
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Full,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            // RefreshComplete should fail for streaming mode
            assert!(
                result.is_err(),
                "Expected error: Full + time_column should be streaming"
            );
            assert!(
                matches!(result, Err(Error::UnsupportedStreamBatchesForBatchRefresh)),
                "Expected UnsupportedRefreshCompleteForStream error, got: {result:?}",
            );
        }

        #[tokio::test]
        async fn test_stream_batches_unsupported_for_batch_append_refresh_mode() {
            let dataset = create_test_dataset(Some("created_at".to_string())).await;
            let acceleration = create_acceleration_with_trigger(
                Some("file:///tmp".to_string()),
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                None,
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Append,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            // RefreshComplete should fail for streaming mode
            assert!(
                result.is_err(),
                "Expected error: Full + time_column should be streaming"
            );
            assert!(
                matches!(result, Err(Error::UnsupportedStreamBatchesForBatchRefresh)),
                "Expected UnsupportedRefreshCompleteForStream error, got: {result:?}",
            );
        }

        #[tokio::test]
        async fn test_stream_batches_for_stream_append_refresh_mode() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                Some("file:///tmp".to_string()),
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                None,
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Append,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            let config = result
                .expect("config should exist")
                .expect("config should be Some");
            match config.create_trigger {
                SnapshotCreateTrigger::Batches(count) => {
                    assert_eq!(count, 100, "Expected 25 batches");
                }
                other => panic!("Expected Batches trigger, got: {other:?}"),
            }
        }

        #[tokio::test]
        async fn test_negative_batch_count() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                None,
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                Some("-10".to_string()),
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Append,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            assert!(result.is_err(), "Empty string should fail interval parsing");
            assert!(
                matches!(result, Err(Error::SnapshotCreationBatchesShouldBePositive)),
                "Expected SnapshotCreationBatchesShouldBePositive error, got: {result:?}"
            );
        }

        #[tokio::test]
        async fn test_zero_batch_count() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                None,
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                Some("0".to_string()),
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Append,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            assert!(result.is_err(), "Empty string should fail interval parsing");
            assert!(
                matches!(result, Err(Error::SnapshotCreationBatchesShouldBePositive)),
                "Expected SnapshotCreationBatchesShouldBePositive error, got: {result:?}",
            );
        }

        #[tokio::test]
        async fn test_empty_string_threshold_for_interval() {
            let dataset = create_test_dataset(Some("ts".to_string())).await;
            let acceleration = create_acceleration_with_trigger(
                None,
                Engine::Cayenne,
                Some(SnapshotsTrigger::TimeInterval),
                Some(String::new()),
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Full,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            assert!(result.is_err(), "Empty string should fail interval parsing");
            assert!(
                matches!(
                    result,
                    Err(Error::InvalidSnapshotCreationInterval { source: _ })
                ),
                "Expected InvalidSnapshotCreationInterval error, got: {result:?}",
            );
        }

        #[tokio::test]
        async fn test_empty_string_threshold_for_batches() {
            let dataset = create_test_dataset(None).await;
            let acceleration = create_acceleration_with_trigger(
                None,
                Engine::Cayenne,
                Some(SnapshotsTrigger::StreamBatches),
                Some(String::new()),
                &dataset.runtime().secrets(),
            );
            let temp_dir = TempDir::new().expect("Failed to create temp dir");
            let snapshot_path = temp_dir.path().join("snapshot.db");

            let result = build_snapshot_creation_config(
                &dataset,
                &acceleration,
                RefreshMode::Changes,
                AccelerationLayout::file(snapshot_path),
                Some(test_snapshot_engine()),
            )
            .await;

            assert!(result.is_err(), "Empty string should fail batch parsing");
            assert!(
                matches!(
                    result,
                    Err(Error::InvalidSnapshotCreationBatches { source: _ })
                ),
                "Expected InvalidSnapshotCreationBatches error, got: {result:?}",
            );
        }
    }

    mod remap_constraints_tests {
        use super::*;
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{Constraint, Constraints};

        fn schema(fields: &[&str]) -> SchemaRef {
            Arc::new(Schema::new(
                fields
                    .iter()
                    .map(|name| Field::new(*name, DataType::Utf8, true))
                    .collect::<Vec<_>>(),
            ))
        }

        #[test]
        fn remap_pk_with_reordered_columns() {
            // Source: id(0), created_at(1), email(2)
            // Refresh: email(0), id(1)
            // Source PK: [0] (id) → Refresh PK: [1] (id)
            let source = schema(&["id", "created_at", "email"]);
            let refresh = schema(&["email", "id"]);
            let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(
                result,
                Some(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                    vec![1]
                )]))
            );
        }

        #[test]
        fn remap_composite_pk() {
            // Source: id(0), org_id(1), name(2), email(3)
            // Refresh: name(0), id(1), org_id(2)
            // Source PK: [0, 1] (id, org_id) → Refresh PK: [1, 2]
            let source = schema(&["id", "org_id", "name", "email"]);
            let refresh = schema(&["name", "id", "org_id"]);
            let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0, 1])]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(
                result,
                Some(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                    vec![1, 2]
                )]))
            );
        }

        #[test]
        fn remap_pk_missing_column_returns_none() {
            // Source: id(0), name(1), email(2)
            // Refresh: name(0), email(1) — PK column "id" is missing
            let source = schema(&["id", "name", "email"]);
            let refresh = schema(&["name", "email"]);
            let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(result, None);
        }

        #[test]
        fn remap_same_schema_preserves_indices() {
            // Source and refresh have the same schema
            let source = schema(&["id", "email"]);
            let refresh = schema(&["id", "email"]);
            let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(
                result,
                Some(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                    vec![0]
                )]))
            );
        }

        #[test]
        fn remap_unique_constraint() {
            let source = schema(&["id", "email", "name"]);
            let refresh = schema(&["name", "email"]);
            let constraints = Constraints::new_unverified(vec![Constraint::Unique(vec![1])]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(
                result,
                Some(Constraints::new_unverified(vec![Constraint::Unique(vec![
                    1
                ])]))
            );
        }

        #[test]
        fn remap_no_constraints_returns_none() {
            let source = schema(&["id", "email"]);
            let refresh = schema(&["id", "email"]);
            let constraints = Constraints::new_unverified(vec![]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(result, None);
        }

        #[test]
        fn remap_debezium_refresh_sql_scenario() {
            // Simulates the exact scenario from issue #9035:
            // Debezium source: users table with all columns
            // refresh_sql: SELECT id, email FROM users
            let source = schema(&[
                "id",
                "created_at",
                "updated_at",
                "name",
                "email",
                "password_hash",
            ]);
            let refresh = schema(&["id", "email"]);
            // Debezium sets PK on "id" column, index 0 in source schema
            let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            // "id" is at index 0 in the refresh schema too
            assert_eq!(
                result,
                Some(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                    vec![0]
                )]))
            );
        }

        #[test]
        fn remap_mixed_pk_and_unique_with_missing_pk_returns_none() {
            // If PK can't be remapped, return None even if Unique can be remapped.
            // This prevents downstream code from seeing Unique-only constraints
            // and incorrectly deriving on_conflict upsert behavior.
            let source = schema(&["id", "email", "name"]);
            let refresh = schema(&["email", "name"]);
            let constraints = Constraints::new_unverified(vec![
                Constraint::PrimaryKey(vec![0]), // "id" - missing from refresh
                Constraint::Unique(vec![1]),     // "email" - present in refresh
            ]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(
                result, None,
                "Should return None when PK cannot be remapped"
            );
        }

        #[test]
        fn remap_out_of_bounds_index_returns_none() {
            // Constraint with out-of-bounds index should not panic
            let source = schema(&["id", "email"]);
            let refresh = schema(&["id", "email"]);
            let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![99])]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(
                result, None,
                "Out-of-bounds index should return None, not panic"
            );
        }

        #[test]
        fn remap_mixed_pk_and_unique_both_present() {
            // When both PK and Unique can be remapped, both should be preserved
            let source = schema(&["id", "email", "name"]);
            let refresh = schema(&["name", "id", "email"]);
            let constraints = Constraints::new_unverified(vec![
                Constraint::PrimaryKey(vec![0]), // "id" → index 1 in refresh
                Constraint::Unique(vec![1]),     // "email" → index 2 in refresh
            ]);

            let result = remap_constraints_to_refresh_schema(&constraints, &source, &refresh);
            assert_eq!(
                result,
                Some(Constraints::new_unverified(vec![
                    Constraint::PrimaryKey(vec![1]),
                    Constraint::Unique(vec![2]),
                ]))
            );
        }
    }

    mod strip_outer_parens_tests {
        use super::super::strip_outer_parens;

        #[test]
        fn strip_outer_parens_cases() {
            // Primary case: catalog stores "(bucket(10, foo))" and we want "bucket(10, foo)"
            assert_eq!(
                strip_outer_parens("(bucket(10, foo))".to_string()),
                "bucket(10, foo)"
            );

            // Expression that is already bare must not be corrupted
            assert_eq!(
                strip_outer_parens("bucket(10, foo)".to_string()),
                "bucket(10, foo)"
            );

            assert_eq!(strip_outer_parens("foo".to_string()), "foo");
            assert_eq!(strip_outer_parens("(foo".to_string()), "(foo");
            assert_eq!(strip_outer_parens("foo)".to_string()), "foo)");
        }
    }

    /// Revalidating a deferred action against the table it was started for.
    ///
    /// A refresh completion resolves `Answered` for a table that has since been
    /// removed or rebuilt — `Abandoned` reports only a drop that happens before
    /// any completion is recorded — so the callers that act on one re-resolve the
    /// table too. Regression tests for #13603.
    mod deferred_refresh {
        use super::*;
        use crate::accelerated::refresh_completion::RefreshCompletion;
        use crate::dataaccelerator::AcceleratorEngineRegistry;
        use crate::datafusion::builder::DataFusionBuilder;

        fn test_df() -> DataFusion {
            DataFusionBuilder::new(
                runtime_status::RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::default()),
                tokio::runtime::Handle::current(),
            )
            .build()
        }

        /// A distinct provider instance each call, so identity is the only thing
        /// telling two registrations of the same name apart.
        fn a_table() -> Arc<dyn TableProvider> {
            let schema = Arc::new(arrow::datatypes::Schema::new(vec![Field::new(
                "a",
                DataType::Int32,
                false,
            )]));
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("mem table"))
        }

        fn register(df: &DataFusion, name: &TableReference) {
            df.ctx
                .register_table(name.clone(), a_table())
                .expect("register");
        }

        #[tokio::test]
        async fn a_refresh_on_an_untouched_table_applies() {
            let df = test_df();
            let name = TableReference::bare("orders");
            register(&df, &name);

            let instance = df.capture_table_instance(&name).await;
            let completion = RefreshCompletion::new();
            let waiter = completion.next();
            completion.record(completion.issue());

            assert_eq!(
                df.await_refresh_completion(instance, Some(waiter)).await,
                DeferredRefreshOutcome::Apply,
                "an untouched table must still apply, or every deferred action is dropped"
            );
        }

        #[tokio::test]
        async fn a_terminal_failure_does_not_apply() {
            let df = test_df();
            let name = TableReference::bare("orders");
            register(&df, &name);

            let instance = df.capture_table_instance(&name).await;
            let completion = RefreshCompletion::new();
            let waiter = completion.next();
            completion.record_terminal_failure(completion.issue());

            assert_eq!(
                df.await_refresh_completion(instance, Some(waiter)).await,
                DeferredRefreshOutcome::Failed,
                "a failed one-shot refresh must not broadcast PartitionsLoaded"
            );
        }

        #[tokio::test]
        async fn a_refresh_no_recorder_ever_answered_is_abandoned() {
            let df = test_df();
            let name = TableReference::bare("orders");
            register(&df, &name);

            let instance = df.capture_table_instance(&name).await;
            let completion = RefreshCompletion::new();
            let waiter = completion.next();
            drop(completion);

            assert_eq!(
                df.await_refresh_completion(instance, Some(waiter)).await,
                DeferredRefreshOutcome::Abandoned,
            );
        }

        /// The reported bug: the completion *is* recorded, so the wait answers,
        /// and only then does the table go. `Abandoned` cannot see this.
        #[tokio::test]
        async fn a_table_removed_after_its_refresh_landed_does_not_apply() {
            let df = test_df();
            let name = TableReference::bare("orders");
            register(&df, &name);

            let instance = df.capture_table_instance(&name).await;
            let completion = RefreshCompletion::new();
            let waiter = completion.next();
            completion.record(completion.issue());

            df.ctx.deregister_table(name.clone()).expect("deregister");

            assert_eq!(
                df.await_refresh_completion(instance, Some(waiter)).await,
                DeferredRefreshOutcome::TableChanged,
                "a completion recorded before the table went still reads as answered, so the table itself has to be re-resolved"
            );
        }

        /// The case an existence check cannot see: the name is registered the
        /// whole time, but not to the table the action was started for. Applying
        /// here reports the old table's result against the new one.
        #[tokio::test]
        async fn a_table_rebuilt_after_its_refresh_landed_does_not_apply() {
            let df = test_df();
            let name = TableReference::bare("orders");
            register(&df, &name);

            let instance = df.capture_table_instance(&name).await;
            let completion = RefreshCompletion::new();
            let waiter = completion.next();
            completion.record(completion.issue());

            df.ctx.deregister_table(name.clone()).expect("deregister");
            register(&df, &name);

            assert!(
                df.table_exists(&name),
                "precondition: the rebuild leaves a table registered under the name, so existence alone cannot detect this"
            );
            assert_eq!(
                df.await_refresh_completion(instance, Some(waiter)).await,
                DeferredRefreshOutcome::TableChanged,
                "a rebuilt table is a different table: the action was captured against the instance the rebuild replaced"
            );
        }

        /// Abandonment is reported ahead of the table check, so a caller can tell
        /// "no refresh ran" from "it ran, for a table that is gone".
        #[tokio::test]
        async fn abandonment_is_reported_even_when_the_table_is_also_gone() {
            let df = test_df();
            let name = TableReference::bare("orders");
            register(&df, &name);

            let instance = df.capture_table_instance(&name).await;
            let completion = RefreshCompletion::new();
            let waiter = completion.next();
            drop(completion);
            df.ctx.deregister_table(name.clone()).expect("deregister");

            assert_eq!(
                df.await_refresh_completion(instance, Some(waiter)).await,
                DeferredRefreshOutcome::Abandoned,
            );
        }

        /// A caller with nothing to wait for still has a table that may have gone.
        #[tokio::test]
        async fn a_missing_waiter_still_re_resolves_the_table() {
            let df = test_df();
            let name = TableReference::bare("orders");
            register(&df, &name);

            let instance = df.capture_table_instance(&name).await;
            assert_eq!(
                df.await_refresh_completion(instance, None).await,
                DeferredRefreshOutcome::Apply,
            );

            let instance = df.capture_table_instance(&name).await;
            df.ctx.deregister_table(name.clone()).expect("deregister");
            assert_eq!(
                df.await_refresh_completion(instance, None).await,
                DeferredRefreshOutcome::TableChanged,
            );
        }

        /// Nothing resolved at capture time leaves no identity to compare, so the
        /// check falls back to existence. Refusing outright instead would strand
        /// a legitimately registered table's readiness ack for good.
        #[tokio::test]
        async fn an_instance_captured_over_no_table_falls_back_to_existence() {
            let df = test_df();
            let name = TableReference::bare("orders");

            let instance = df.capture_table_instance(&name).await;
            assert!(
                !df.table_instance_is_current(&instance).await,
                "no table captured and none registered: nothing for the action to be about"
            );

            let absent = TableReference::bare("absent");
            let instance = df.capture_table_instance(&absent).await;
            register(&df, &absent);
            assert!(
                df.table_instance_is_current(&instance).await,
                "with no captured identity the check can only ask whether the name is registered"
            );
        }

        /// A provider that owns its `RefreshCompletion`, the way a real
        /// `AcceleratedTable` owns the `Refresher` that holds one. The doubles
        /// above let the test drop the recorder by hand, which is the one thing
        /// production cannot do: there the recorder's lifetime *is* the
        /// provider's.
        #[derive(Debug)]
        struct ProviderOwningItsCompletion {
            inner: MemTable,
            _completion: RefreshCompletion,
        }

        impl ProviderOwningItsCompletion {
            fn new(completion: RefreshCompletion) -> Self {
                let schema = Arc::new(arrow::datatypes::Schema::new(vec![Field::new(
                    "a",
                    DataType::Int32,
                    false,
                )]));
                Self {
                    inner: MemTable::try_new(schema, vec![vec![]]).expect("mem table"),
                    _completion: completion,
                }
            }
        }

        #[async_trait::async_trait]
        impl TableProvider for ProviderOwningItsCompletion {
            fn schema(&self) -> arrow::datatypes::SchemaRef {
                self.inner.schema()
            }
            fn table_type(&self) -> datafusion::datasource::TableType {
                self.inner.table_type()
            }
            async fn scan(
                &self,
                state: &dyn datafusion::catalog::Session,
                projection: Option<&[usize]>,
                filters: &[Expr],
                limit: Option<usize>,
            ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>>
            {
                self.inner.scan(state, projection, filters, limit).await
            }
        }

        /// Removing a table has to let a waiter taken from *that table's own*
        /// recorder end. The recorder lives inside the provider, so an instance
        /// that pinned the provider across the wait pinned the recorder with it,
        /// and the signal the wait is watching could never close.
        #[tokio::test]
        async fn a_removed_table_does_not_pin_its_own_recorder_across_the_wait() {
            let df = test_df();
            let name = TableReference::bare("orders");

            let completion = RefreshCompletion::new();
            let waiter = completion.next();
            // Moved, not cloned: the provider now holds the only recorder, the
            // way an accelerated table holds the one inside its refresher.
            df.ctx
                .register_table(
                    name.clone(),
                    Arc::new(ProviderOwningItsCompletion::new(completion)),
                )
                .expect("register");

            let instance = df.capture_table_instance(&name).await;
            df.ctx.deregister_table(name.clone()).expect("deregister");

            let outcome = tokio::time::timeout(
                Duration::from_secs(10),
                df.await_refresh_completion(instance, Some(waiter)),
            )
            .await
            .expect(
                "the wait must end: dropping the table drops its recorder, which closes the signal",
            );

            assert_eq!(
                outcome,
                DeferredRefreshOutcome::Abandoned,
                "no refresh was ever recorded, and none can be now the table is gone"
            );
        }
    }
}

/// The fully qualified name a dataset registers under, which is the name its
/// `DoExchange` subscribers are keyed by. The name is qualified directly, not
/// resolved against the catalog: a dataset's accelerated table is built before
/// the dataset registers, so resolving a bare name then can leave it bare or
/// bind it to a same-named table in another schema. A bare or partial name
/// registers in the default catalog and schema, the same defaults
/// `get_table_provider` resolves with.
fn qualify_dataset_reference(table_reference: TableReference) -> TableReference {
    match table_reference {
        TableReference::Full { .. } => table_reference,
        TableReference::Partial { schema, table } => {
            TableReference::full(SPICE_DEFAULT_CATALOG, schema, table)
        }
        TableReference::Bare { table } => {
            TableReference::full(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA, table)
        }
    }
}

#[cfg(test)]
mod qualify_dataset_reference_tests {
    use super::*;

    #[test]
    fn a_dataset_publishes_under_the_name_it_registers_with() {
        assert_eq!(
            qualify_dataset_reference(TableReference::bare("events")),
            TableReference::full(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA, "events")
        );
        assert_eq!(
            qualify_dataset_reference(TableReference::partial("audit", "events")),
            TableReference::full(SPICE_DEFAULT_CATALOG, "audit", "events")
        );
        let placed = TableReference::full("pg", "public", "events");
        assert_eq!(qualify_dataset_reference(placed.clone()), placed);
    }
}
