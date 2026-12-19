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
#![recursion_limit = "256"]

// Windows users run `spiced` under WSL or in Docker, and the Windows `spice` CLI
// connects to it.
#[cfg(windows)]
compile_error!(
    "spiced does not build for native Windows. Run it under WSL or in Docker. See: https://spiceai.org/docs/installation"
);

use ::tools::SpiceModelTool;
use ::tools::naming::{decode_tool_name, encode_tool_name};
use ::tools::rename::with_name;
use async_stream::stream;
use datafusion_expr::Expr;
use datafusion_proto::bytes::Serializeable;
use init::scheduler::{DatasetScheduleWaiters, ScheduleRegistry};
use spicepod::component::runtime::TelemetryConfig;
use std::collections::HashSet;
use std::fmt::Debug;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use std::{collections::HashMap, sync::Arc};
use token_provider::registry::TokenProviderRegistry;
use tokio::runtime::Handle;
use tokio::{sync::Mutex, task::JoinHandle, time::Instant};
use tools::factory::{ToolFactory, default_catalog_names};
use util::force_shutdown_signal;
use worker::WorkerRegistry;

use crate::dataaccelerator::AcceleratorEngineRegistry;
use crate::datafusion::DataFusion;
use crate::datafusion::DeferredRefreshOutcome;
use crate::datafusion::error::format_datafusion_error;
use crate::datafusion::{SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA};
use crate::model::LLMMessagesModelStore;
use crate::model::LLMResponsesModelStore;
use crate::{auth::EndpointAuth, dataconnector::DataConnector};

use ::datafusion::error::DataFusionError;
use ::datafusion::{
    common::{ResolvedTableReference, TableReference},
    sql::sqlparser,
};
use app::App;

use {crate::Error::FailedToStartClusterExecutor, crate::config::ClusterRole};

use builder::RuntimeBuilder;
use config::Config;
use dataconnector::ConnectorComponent;
use datasets_health_monitor::DatasetsHealthMonitor;
use extension::ExtensionFactory;
use flight::RateLimits;
use futures::{
    Stream,
    future::{join_all, try_join_all},
};
use llms::rerank::RerankerModelStore;
use model::{EmbeddingModelStore, LLMChatCompletionsModelStore};

use crate::tools::{Tooling, factory::default_available_catalogs};
pub use notify::Error as NotifyError;
use runtime_status::ComponentStatus;
use runtime_tls::TlsConfig;
use snafu::prelude::*;

use tokio::sync::{RwLock, oneshot::error::RecvError};
use tokio_util::sync::CancellationToken;
pub use util::shutdown_signal;

use crate::cluster::{
    ClusterStateStore, DistributedNode, PartitionStore, SchedulerHeartbeatStore, SchedulerPeers,
};
use crate::extension::Extension;
use crate::udtfs::ListUDFTableFunc;
use runtime_async::cancellable_task::{CancellableTaskHandle, spawn_cancellable_task_on};
pub use runtime_table::accelerated;
pub mod auth;
pub mod builder;
pub mod catalogconnector;
mod changes;
pub mod component;
pub mod config;
pub mod dataaccelerator;
pub mod dataconnector;
pub mod datafusion;
pub mod dataset_info;
pub mod datasets_health_monitor;
pub(crate) mod drasi;
pub use runtime_acceleration::dataupdate;
pub mod egress;
pub mod embeddings;
pub mod executor_table;
pub mod extension;
pub use runtime_table::federated;
pub mod flight;
pub mod http_server;
pub mod otlp_receiver;

mod init;
#[doc(hidden)]
pub use init::snapshot_source::SnapshotRestoreHold;
pub mod internal_table;
pub mod jobs;
mod management;
mod metrics_server;
pub mod model;
pub mod opentelemetry;
pub mod opentelemetry_logs;
pub mod opentelemetry_store;
pub mod opentelemetry_traces;
pub mod otlp_datasets;
mod otlp_staging;
// Moved to `runtime-otel-push`; re-exported so `runtime::otel_push_exporter` still resolves.
pub use runtime_otel_push as otel_push_exporter;
// Host/container resource introspection lives in `runtime-resources`; it names
// nothing from the runtime. Re-exported so `crate::resource_monitor::…` resolves.
pub mod resource_monitor {
    pub use runtime_resources::*;
}

// Connector parameters live in `runtime-parameters`; the runtime names them
// through this alias. Crate-visible so that a crate outside the runtime has to
// depend on `runtime-parameters` directly rather than route through here — the
// layering guard cannot see a path that hides inside a legal crate-level edge.
pub(crate) use runtime_parameters as parameters;

pub use metrics_server::prometheus_reader;
pub mod request;
mod scheduling;
pub(crate) use runtime_component::schema_evolution;
pub mod search;
// Secrets live in `runtime-secrets`. Crate-visible for the same reason as
// `parameters` above: reach for `runtime-secrets` instead.
pub(crate) mod secrets {
    pub use runtime_secrets::*;
}
pub mod cluster;
pub mod server_timing;
pub mod spice_metrics;
#[doc(hidden)]
pub mod staged_ingest;
// The status tracker lives in `runtime-status`. Aliased so `runtime::status::…`
// (used by tests, `spiced` and grouped `crate::{status, …}` imports) still resolves.
pub use runtime_status as status;
mod state_location;
pub mod task_history;
pub mod token_providers;
pub mod tools;
mod tracing_util;
pub mod udtfs;
mod view;
pub mod worker;

pub type PartitionAssignments =
    HashMap<ResolvedTableReference, Vec<::datafusion::logical_expr::Expr>>;
pub type SharedPartitionAssignments = Arc<RwLock<PartitionAssignments>>;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to start HTTP server: {source}"))]
    UnableToStartHttpServer { source: http_server::Error },

    #[snafu(display(
        "Failed to start the HTTP server: no HTTP API was configured. Build the runtime with `RuntimeBuilder::with_http_api`. Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    HttpApiNotConfigured,

    #[snafu(display(
        "Task execution failed: {source} Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    FailedToExecuteTask { source: tokio::task::JoinError },

    #[snafu(display("Unable to start Prometheus metrics server: {source}"))]
    UnableToStartMetricsServer { source: metrics_server::Error },

    #[snafu(display("Unable to start Flight server: {source}"))]
    UnableToStartFlightServer { source: flight::Error },

    #[snafu(display("Unable to start internal cluster server: {source}"))]
    UnableToStartClusterServer { source: flight::Error },

    #[snafu(display(
        "Failed to start the internal publisher server, so other instances cannot send this instance staged batches: {source}"
    ))]
    UnableToStartPublisherServer { source: flight::Error },

    #[snafu(display("Failed to start cluster scheduler: executor registry missing"))]
    MissingSchedulerExecutorRegistry,

    #[snafu(display("Unknown data source: {data_source}"))]
    UnknownDataSource { data_source: String },

    #[snafu(display("Failed to initialize the query engine: {source}"))]
    UnableToCreateBackend {
        // `datafusion::Error` alone is over clippy's `result_large_err` limit.
        #[snafu(source(from(datafusion::Error, Box::new)))]
        source: Box<datafusion::Error>,
    },

    #[snafu(display("Failed to attach view: {source}"))]
    UnableToAttachView {
        #[snafu(source(from(datafusion::Error, Box::new)))]
        source: Box<datafusion::Error>,
    },

    #[snafu(display("Failed to attach dataset index: {source}"))]
    UnableToAttachIndex {
        #[snafu(source(from(datafusion::Error, Box::new)))]
        source: Box<datafusion::Error>,
    },

    #[snafu(display("Failed to start pods watcher: {source}"))]
    UnableToInitializePodsWatcher { source: NotifyError },

    #[snafu(display("Failed to initialize data connector: {source}"))]
    UnableToInitializeDataConnector {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Failed to initialize catalog connector: {source}"))]
    UnableToInitializeCatalogConnector {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Failed to initialize LLM model: {source}"))]
    UnableToInitializeLlm {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Failed to initialize embedding model: {source}"))]
    UnableToInitializeEmbeddingModel {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Failed to initialize LLM tool: {source}"))]
    UnableToInitializeLlmTool {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Unknown data connector '{data_connector}'.{}{} For details, visit: https://spiceai.org/docs/components/data-connectors",
        suggestion.as_ref().map(|s| format!(" Did you mean '{s}'?")).unwrap_or_default(),
        if available.is_empty() { String::new() } else { format!(" Available: {}.", available.join(", ")) },
    ))]
    UnknownDataConnector {
        data_connector: String,
        suggestion: Option<String>,
        available: Vec<String>,
    },

    #[snafu(display(
        "Unknown catalog connector '{catalog_connector}'.{}{} For details, visit: https://spiceai.org/docs/components/catalogs",
        suggestion.as_ref().map(|s| format!(" Did you mean '{s}'?")).unwrap_or_default(),
        if available.is_empty() { String::new() } else { format!(" Available: {}.", available.join(", ")) },
    ))]
    UnknownCatalogConnector {
        catalog_connector: String,
        suggestion: Option<String>,
        available: Vec<String>,
    },

    #[snafu(display(
        "The runtime is built without ODBC support. Build Spice.ai OSS with the `odbc` feature enabled or use the Docker image that includes ODBC support. For details, visit: https://spiceai.org/docs/components/data-connectors/odbc"
    ))]
    OdbcNotInstalled,

    #[snafu(display(
        "This build of Spice.ai does not include the {data_connector} data connector. Build Spice.ai OSS with the `{feature}` feature enabled, or use the Enterprise distribution of Spice.ai. Learn more at https://docs.spice.ai/docs/enterprise"
    ))]
    DataConnectorNotInBuild {
        data_connector: String,
        feature: String,
    },

    #[snafu(display("Unable to load secrets for data connector: {data_connector}"))]
    UnableToLoadDataConnectorSecrets { data_connector: String },

    #[snafu(display("Unable to update cluster partition filters for table {table}: {source}"))]
    UnableToUpdateClusterPartitionFilters {
        table: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Unable to deserialize partition expression for table {table}: {source}"))]
    UnableToDeserializeClusterPartitionExpression {
        table: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Unable to get secret for data connector {data_connector}: {source}"))]
    UnableToGetSecretForDataConnector {
        source: Box<dyn std::error::Error + Send + Sync>,
        data_connector: String,
    },

    #[snafu(display("Unable to get secret for LLM: {source}"))]
    UnableToGetSecretForLLM {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Failed to setup the {connector_component} ({data_connector}). {source}"))]
    UnableToAttachDataConnector {
        #[snafu(source(from(datafusion::Error, Box::new)))]
        source: Box<datafusion::Error>,
        connector_component: ConnectorComponent,
        data_connector: String,
    },

    #[snafu(display("Unable to load SQL file {file}: {source}"))]
    UnableToLoadSqlFile {
        file: String,
        source: std::io::Error,
    },

    #[snafu(display("Unable to parse SQL: {source}"))]
    UnableToParseSql {
        source: sqlparser::parser::ParserError,
    },

    #[snafu(display("Unable to create view: {reason}"))]
    UnableToCreateView { reason: String },

    /// A dataset selects the `duckdb` vector engine, removed in v2.5. Only that dataset
    /// fails to load.
    #[snafu(display(
        "Failed to load dataset '{}': {}",
        dataset.escape_debug(),
        runtime_component::vector_engine::removed_vector_engine_message()
    ))]
    DatasetVectorEngineRemoved { dataset: String },

    /// A view selects the `duckdb` vector engine, removed in v2.5. Only that view fails
    /// to load.
    #[snafu(display(
        "Failed to load view '{}': {}",
        view_name.escape_debug(),
        runtime_component::vector_engine::removed_vector_engine_message()
    ))]
    ViewVectorEngineRemoved { view_name: String },

    /// A dataset reads only acceleration snapshots (`refresh_mode: snapshot` or
    /// `file_format: snapshot`), which are disabled. Only that dataset fails to load.
    #[snafu(display(
        "Failed to load dataset '{}': {}",
        dataset.escape_debug(),
        runtime_acceleration::snapshot::disabled::snapshot_only_dataset_message(setting)
    ))]
    DatasetReadsOnlySnapshots {
        dataset: String,
        setting: &'static str,
    },

    /// A dataset's acceleration sets an engine removed in v2.5. Only that dataset fails to
    /// load: Spice never switches it to Cayenne on its own.
    #[snafu(display(
        "Failed to load dataset '{dataset}': {}",
        runtime_acceleration::removed_engine_message(engine)
    ))]
    AcceleratedDatasetEngineRemoved {
        dataset: String,
        engine: &'static str,
    },

    /// A view's acceleration sets an engine removed in v2.5.
    #[snafu(display(
        "Failed to load view '{view_name}': {}",
        runtime_acceleration::removed_engine_message(engine)
    ))]
    AcceleratedViewEngineRemoved {
        view_name: String,
        engine: &'static str,
    },

    #[snafu(display(
        "Specify the SQL string for view {name} using either `sql: SELECT * FROM...` inline or as a file reference with `sql_ref: my_view.sql`"
    ))]
    NeedToSpecifySQLView { name: String },

    #[snafu(display(
        "An accelerated table for {dataset_name} was configured with 'acceleration.write_mode: write_back' but 'replication.enabled' is not set. Write-back commits to the local accelerator and a delivery worker carries the write to the federated source afterwards, so the source lags the accelerator, and the source's own changes come back over the change stream. Set 'replication.enabled: true' to opt in, or use a different write_mode."
    ))]
    AcceleratedWriteBackWithoutReplication { dataset_name: String },

    #[snafu(display(
        "Dataset '{dataset_name}' sets `acceleration.write_mode: acceleration` and refreshes by `changes` (set by `refresh_mode` or by its connector's default), but the source's changes would overwrite writes kept only in the acceleration, so the dataset cannot load. Use `write_mode: write_through` or `write_back` with a change stream, or another `refresh_mode`. See: https://spiceai.org/docs/reference/spicepod/datasets#accelerationwrite_mode"
    ))]
    AccelerationWriteModeWithChanges { dataset_name: String },

    #[snafu(display(
        "An accelerated table for {dataset_name} was configured with 'refresh_mode = changes', but the data connector doesn't support a changes stream."
    ))]
    AcceleratedTableInvalidChanges { dataset_name: String },

    #[snafu(display(
        "Failed to register dataset {dataset_name} (drasi): Drasi forwarding publishes the dataset's change stream, but this dataset has no change stream to publish — it is {reason}. Set 'acceleration.refresh_mode: changes' on a source that supports change data capture, or remove the 'drasi' block. See: https://spiceai.org/docs/reference/spicepod/datasets#drasi"
    ))]
    DrasiWithoutChangeStream {
        dataset_name: String,
        reason: String,
    },

    #[snafu(display(
        "Failed to register dataset {dataset_name} ({connector}): durable write-back needs a source that can apply a delivered row in one atomic step, and the {connector} connector cannot yet. Delivering as a separate delete and insert lets the deleted state echo back over CDC, which can silently drop a committed write. Set 'acceleration.write_mode: write_through' to send writes to the source directly instead, and also set 'access: read' if the source does not accept writes. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    DurableWriteBackUnsupportedBySource {
        dataset_name: String,
        connector: String,
    },

    #[snafu(display(
        "Failed to register dataset {dataset_name} ({connector}): durable write-back delivers every committed row from the accelerator, so the accelerator has to keep each row until it reaches the source, but this dataset also sets '{retention_setting}' to prune rows from the accelerator. A prune can remove a row that has been acknowledged to the writer and not yet delivered, and nothing else holds that value, so the write would be lost. Remove the retention settings from this dataset, or use a different 'acceleration.write_mode'. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    DurableWriteBackWithRetention {
        dataset_name: String,
        connector: String,
        retention_setting: String,
    },

    #[snafu(display(
        "Failed to register dataset {dataset_name} ({connector}): '{param}: none' turns off the primary-key check Cayenne uses to replace a stored row, but {consequence}. {advice} See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    ))]
    PkConflictDetectionDisabled {
        dataset_name: String,
        connector: String,
        param: String,
        consequence: String,
        advice: String,
    },

    #[snafu(display(
        "Failed to register dataset {dataset_name} ({connector}): durable write-back delivers every committed row from the accelerator, so the accelerator has to keep each row until it reaches the source, but 'acceleration.mode: {mode}' does not keep the accelerator across a restart or a recreate. Recreating it discards both the rows that have not been delivered and the record of what still owes delivery, and nothing else holds those values, so an acknowledged write would be lost. Set 'acceleration.mode: file', or use a different 'acceleration.write_mode'. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    DurableWriteBackRecreatingMode {
        dataset_name: String,
        connector: String,
        mode: String,
    },

    #[snafu(display(
        "Failed to register dataset {dataset_name} ({connector}): 'acceleration.write_mode: write_back' delivers each committed write to the source from the markers its transactional commit records, which requires {missing}. Without that nothing records a write for delivery, so this dataset would load and then refuse every write it is given. Add the missing setting(s), or use a different 'acceleration.write_mode'. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    DurableWriteBackPrerequisitesUnmet {
        dataset_name: String,
        connector: String,
        missing: String,
    },

    #[snafu(display(
        "Failed to register dataset {dataset_name} ({connector}): durable write-back delivers each committed row to the source keyed on the primary key, but this dataset declares no 'acceleration.primary_key'. Without one the delivery worker has nothing to key a delivery on, so this dataset would accept writes, record them, and never deliver any of them. Declare a single-column 'acceleration.primary_key', or use a different 'acceleration.write_mode'. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    DurableWriteBackUndeclaredPrimaryKey {
        dataset_name: String,
        connector: String,
    },

    #[snafu(display(
        "Failed to register dataset {dataset_name} ({connector}): durable write-back delivers each committed row to the source keyed on the primary key, and only a single-column primary key is supported today, but this dataset declares a {pk_columns}-column key ({primary_key}). Declare a single-column 'acceleration.primary_key', or use a different 'acceleration.write_mode'. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    DurableWriteBackCompositePrimaryKey {
        dataset_name: String,
        connector: String,
        primary_key: String,
        pk_columns: usize,
    },

    #[snafu(display(
        "An accelerated table has invalid configuration: {source}. Update the configuration and retry. For details, visit: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    InvalidAccelerationConfiguration {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Expected acceleration settings for {name}, found None"))]
    ExpectedAccelerationSettings { name: String },

    // The list comes from the accelerator registration slice, so it names the engines
    // this build actually linked. A hand-written list is wrong for every build that
    // omits an engine, which is every build that omits an engine crate.
    #[snafu(display(
        "The accelerator engine '{name}' is not available in this build. Valid engines are {available}. \
        Set `acceleration.engine` to one of those, or install a build that includes '{name}'. \
        For details, visit: https://spiceai.org/docs/components/data-accelerators",
        available = data_accelerator_api::registered_engine_list()
    ))]
    AcceleratorEngineNotAvailable { name: String },

    #[snafu(display("The accelerator engine {name} failed to initialize: {source}"))]
    AcceleratorInitializationFailed {
        name: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Dataset names should not include a catalog. Unexpected '{}' in '{}'. Remove '{}' from the dataset name and try again.",
        catalog,
        name,
        catalog,
    ))]
    DatasetNameIncludesCatalog { catalog: Arc<str>, name: Arc<str> },

    #[snafu(display("Unable to load dataset connector: {dataset}"))]
    UnableToLoadDatasetConnector { dataset: TableReference },

    #[snafu(display("Unable to load dataset connector: {dataset}. {reason}"))]
    PermanentDatasetFailure {
        dataset: TableReference,
        reason: String,
    },

    #[snafu(display(
        "Failed to load catalog '{catalog}': {source}. It is retried automatically; if it persists, report this bug: https://github.com/spiceai/spiceai/issues"
    ))]
    UnableToLoadCatalogConnector {
        catalog: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Unable to load worker: {source}"))]
    UnableToLoadWorker {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("The data connector {dataconnector} doesn't support catalogs."))]
    DataConnectorDoesntSupportCatalogs { dataconnector: String },

    #[snafu(display("Unable to create accelerated table: {dataset}, {source}"))]
    UnableToCreateAcceleratedTable {
        dataset: TableReference,
        #[snafu(source(from(datafusion::Error, Box::new)))]
        source: Box<datafusion::Error>,
    },

    #[snafu(display("Unable to receive accelerated table status: {source}"))]
    UnableToReceiveAcceleratedTableStatus { source: RecvError },

    #[snafu(display(
        "Failed to reload dataset {dataset}: its acceleration did not complete a refresh within {timeout_secs}s of being recreated. \
        Reloading the dataset from scratch instead. \
        Check that the dataset's source is reachable, and for 'refresh_mode: changes' that its change stream is producing data. \
        See: https://spiceai.org/docs/components/data-accelerators"
    ))]
    HotReloadRefreshTimedOut {
        dataset: TableReference,
        timeout_secs: u64,
    },

    #[snafu(display(
        "Failed to reload dataset {dataset}: its acceleration's first refresh failed and will not be retried. \
        Reloading the dataset from scratch instead. \
        Check that the dataset's source is reachable and that the refresh configuration is valid. \
        See: https://spiceai.org/docs/components/data-accelerators"
    ))]
    HotReloadRefreshFailed { dataset: TableReference },

    #[snafu(display("Unable to start local metrics: {source}"))]
    UnableToStartLocalMetrics { source: spice_metrics::Error },

    #[snafu(display("Unable to track task history: {source}"))]
    UnableToTrackTaskHistory { source: task_history::Error },

    #[snafu(display("Unable to create metrics table: {}", format_datafusion_error(source)))]
    UnableToCreateMetricsTable { source: DataFusionError },

    #[snafu(display("Unable to register metrics table: {source}"))]
    UnableToRegisterMetricsTable {
        #[snafu(source(from(datafusion::Error, Box::new)))]
        source: Box<datafusion::Error>,
    },

    #[snafu(display("Invalid dataset defined in Spicepod: {source}"))]
    InvalidSpicepodDataset {
        source: crate::component::dataset::Error,
    },

    #[snafu(display("Invalid glob pattern {pattern}: {source}"))]
    InvalidGlobPattern {
        pattern: String,
        source: globset::Error,
    },

    #[snafu(display("Error converting GlobSet to Regex: {source}"))]
    ErrorConvertingGlobSetToRegex { source: globset::Error },

    #[snafu(display("Unable to create directory: {source}"))]
    UnableToCreateDirectory { source: std::io::Error },

    #[snafu(display("Unable to build dataset: {dataset}: {source}"))]
    UnableToBuildDataset {
        dataset: String,
        source: crate::component::dataset::Error,
    },

    #[snafu(display("Unable to build catalog: {catalog}: {source}"))]
    UnableToBuildCatalog {
        catalog: String,
        source: crate::component::catalog::Error,
    },

    #[snafu(display("{source}"))]
    ComponentError { source: component::Error },

    #[snafu(display("{source}"))]
    ComponentsInitializationFailed { source: tokio::task::JoinError },

    #[snafu(display("Initialization has been cancelled"))]
    ComponentsInitializationCancelled,

    #[snafu(display("Force shutdown requested"))]
    ForceTerminated,

    #[snafu(display(
        "Configuration of '{view_name}' view is invalid: {reason}. Update the configuration and retry. For details, visit: https://spiceai.org/docs/components/views"
    ))]
    AcceleratedViewInvalidConfiguration { view_name: String, reason: String },

    #[snafu(display(
        "Failed to start scheduler. {source} Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    FailedToStartScheduler { source: scheduler::Error },

    #[snafu(display(
        "Failed to build scheduler. {source} Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    FailedToBuildScheduler { source: scheduler::Error },

    #[snafu(display(
        "Failed to add schedule '{name}' to the '{scheduler}' scheduler. {source} Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    FailedToAddSchedule {
        source: scheduler::Error,
        scheduler: String,
        name: String,
    },

    #[snafu(display(
        "Failed to create a cron schedule from the provided expression: '{cron}' {source} Ensure the cron expression is valid and try again."
    ))]
    FailedToCreateCronChannel {
        cron: String,
        source: scheduler::Error,
    },

    #[snafu(display(
        "Failed to remove a schedule '{name}' from the '{scheduler}' scheduler. {source} Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    FailedToRemoveSchedule {
        source: scheduler::Error,
        scheduler: String,
        name: String,
    },

    #[snafu(display(
        "Failed to infer the worker type for the worker '{name}'. Ensure the worker has a valid configuration, and try again. For details, visit: https://spiceai.org/docs/components/workers"
    ))]
    FailedToInferWorkerType { name: String },

    #[snafu(display(
        "Dataset {dataset_name}: acceleration is required for full text search. Ensure the dataset has an acceleration configuration, and try again. For details, visit: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    FullTextSearchRequiresAcceleration { dataset_name: String },

    #[snafu(display(
        "Dataset '{dataset_name}' sets `{setting}`, which keeps its data on object storage, but a sidecar serves data only from memory and local disk; the cluster it reads from serves object-storage tiers. Remove `{setting}` from the sidecar's Spicepod, or start Spice without `--role sidecar`."
    ))]
    SidecarColdTier {
        dataset_name: String,
        setting: &'static str,
    },

    #[snafu(display("{reason}"))]
    StateLocationRefused { reason: String },

    #[snafu(display("Failed to start Ballista scheduler: {source}"))]
    FailedToStartClusterScheduler {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Failed to start or register Ballista executor: {source}"))]
    FailedToStartClusterExecutor {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Failed to register scheduler: {source}"))]
    FailedToRegisterScheduler {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to convert partition expression to SQL: {}",
        format_datafusion_error(source)
    ))]
    UnableToConvertPartitionExpr { source: DataFusionError },
}

const CLUSTER_EXECUTOR: &str = "cluster_executor";
const CLUSTER_INTERNAL_SERVER: &str = "cluster_internal_server";
const PUBLISHER_SERVER: &str = "publisher_server";
const CLUSTER_SCHEDULER_REGISTRY: &str = "cluster_scheduler_registry";
const CLUSTER_PARTITION_ASSIGNMENT_TASK: &str = "cluster_partition_assignment_task";
const HTTP_SERVER: &str = "http_server";
const METRICS_SERVER: &str = "metrics_server";
const FLIGHT_SERVER: &str = "flight_server";
const PODS_WATCHER: &str = "pods_watcher";
const COMPONENTS_INITIAL_LOAD: &str = "components_initial_load";
const CACHE_MAINTENANCE: &str = "cache_maintenance";

/// How often [`Runtime::run_cache_maintenance`] drives moka housekeeping.
const CACHE_MAINTENANCE_INTERVAL: std::time::Duration = std::time::Duration::from_mins(1);

// Allow 30 seconds for tasks for graceful shutdown
const RUNTIME_DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const CAYENNE_COMPACTION_SHUTDOWN_TIMEOUT: Duration = Duration::from_mins(2);

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Copy)]
pub struct LogErrors(pub bool);

/// State of the initial [`Runtime::load_components`] pass.
///
/// `in_flight` starts `true` — a load is pending from the moment the runtime
/// exists — and turns `false` once the load is over, however it ends. See
/// [`Runtime::initial_load_in_flight`].
struct InitialLoad {
    in_flight: AtomicBool,
}

impl Default for InitialLoad {
    fn default() -> Self {
        Self {
            in_flight: AtomicBool::new(true),
        }
    }
}

#[derive(Clone)]
#[expect(clippy::struct_field_names)]
pub struct Runtime {
    app: Arc<RwLock<Option<Arc<App>>>>,
    /// Serializes [`Runtime::apply_app`] so that concurrent callers cannot
    /// interleave their diff-and-swap. `apply_app` computes diffs under a read
    /// lock and only takes the app write lock for the final swap; that is sound
    /// when applies are serialized, but `apply_app` now has two independent
    /// callers — the on-disk pods watcher and Spice Cloud Connect's
    /// `apply_spicepod` — which can fire concurrently. Without this mutex two
    /// applies could diff against the same old app, interleave their
    /// catalog/dataset/view mutations, and last-writer-wins the swap. Holding
    /// this mutex (not the app write lock) for the whole apply avoids that while
    /// keeping the read-lock-for-diff / write-lock-for-swap discipline, so the
    /// diff phase can still read the app `RwLock` without deadlocking.
    apply_app_lock: Arc<tokio::sync::Mutex<()>>,
    /// State of the process's one-time initial component load. See
    /// [`Runtime::initial_load_in_flight`]. Shared, not copied, so every clone of
    /// the runtime reports the same load.
    initial_load: Arc<InitialLoad>,
    df: Arc<DataFusion>,
    llm_runtime_stores: Arc<model::LlmRuntimeStores>,
    http_rate_control_registry: Arc<dataconnector::http_rate_control::HttpRateControlRegistry>,
    embeds: Arc<RwLock<EmbeddingModelStore>>,
    /// Registered reranker models (native cross-encoders, reranker-API
    /// providers). Consumed by the `rerank()` UDTF; may be empty when only
    /// LLM-as-reranker usage is needed — chat models are resolved from
    /// `completion_llms`, then evaluation models from `evaluate_models`, as fallbacks.
    rerankers: Arc<RwLock<RerankerModelStore>>,
    workers: WorkerRegistry,
    tools: Arc<RwLock<HashMap<String, Tooling>>>,
    /// Sync MCP schemas + epoch. Streamable HTTP rebuilds when this bumps
    /// so rmcp cannot keep a cached `get_tool == None` after a tool appears.
    #[cfg(feature = "mcp")]
    mcp_schemas: Arc<runtime_tools::mcp::server::McpSchemaSnapshot>,
    tool_factories: Arc<Mutex<HashMap<String, ToolFactory>>>,
    pods_watcher: Arc<RwLock<Option<podswatcher::PodsWatcher>>>,
    secrets: Arc<RwLock<secrets::Secrets>>,
    datasets_health_monitor: Option<Arc<DatasetsHealthMonitor>>,
    metrics_endpoint: Option<SocketAddr>,
    prometheus_registry: Option<prometheus::Registry>,
    /// On-demand metrics reader for cluster observability.
    /// Used by `GetMetrics` RPC and executor control stream to collect local OTLP metrics.
    metrics_reader: Option<telemetry::metrics_reader::MetricsReader>,
    rate_limits: Arc<RateLimits>,
    io_runtime: Handle,

    autoload_extensions: Arc<HashMap<String, Box<dyn ExtensionFactory>>>,
    extensions: Arc<RwLock<HashMap<String, Arc<dyn Extension>>>>,
    spaced_tracer: Arc<util::tracers::SpacedTracer>,

    status: Arc<status::RuntimeStatus>,
    tasks: Arc<RwLock<HashMap<String, CancellableTaskHandle>>>,
    accelerator_engine_registry: Arc<AcceleratorEngineRegistry>,
    token_provider_registry: Arc<TokenProviderRegistry>,

    schedulers: Arc<ScheduleRegistry>,
    dataset_schedule_waiters: Arc<DatasetScheduleWaiters>,

    /// When the runtime is part of a distributed cluster, this holds the node-specific information. It is `None` for stand-alone runtimes.
    distributed: Option<DistributedNode>,
    resource_monitor: resource_monitor::ResourceMonitor,

    config: Arc<Config>,

    /// Shared semaphore that bounds concurrent dataset schema inference
    /// (`read_provider`) calls so that startup loads and on-demand loads both
    /// honor `runtime.dataset_load_parallelism`.
    dataset_load_semaphore: Arc<tokio::sync::Semaphore>,

    /// The dataset loads still retrying, so a Spicepod change can stop the load
    /// of a configuration it replaces or removes.
    dataset_loads: Arc<init::dataset_loads::DatasetLoads>,
    /// The datasets a catalog synthesized for its tables (catalog-level
    /// acceleration), by name. They are not in the Spicepod, so a reload that
    /// looks a dataset up by name (a change of writer) finds them here.
    synthesized_datasets:
        Arc<parking_lot::RwLock<HashMap<TableReference, Arc<crate::component::dataset::Dataset>>>>,
    /// The model loads in progress, so a Spicepod change can stop the load of a
    /// configuration it replaces or removes.
    model_loads: Arc<init::model::LoadTasks>,
    /// The Spicepod tool loads in progress, so a Spicepod change can stop the load of a
    /// configuration it replaces or removes.
    tool_loads: Arc<init::model::LoadTasks>,
    /// The embedding model loads in progress, kept apart from `model_loads` because a model and
    /// an embedding model can share a name.
    embedding_loads: Arc<init::model::LoadTasks>,
    /// The reranker loads in progress.
    reranker_loads: Arc<init::model::LoadTasks>,
    /// The catalog loads in progress, so a Spicepod change can stop the load of a
    /// configuration it replaces or removes.
    catalog_loads: Arc<init::model::LoadTasks>,
    /// Names of the SQL functions registered for `as_sql` tools.
    tool_udfs: Arc<parking_lot::Mutex<HashSet<String>>>,
    /// The installed app's `row_id` keys, read by `/v1/search` and `vector_search`.
    search_primary_keys: runtime_search::search_engine::ExplicitPrimaryKeys,
    /// Startup view registrations still waiting, cancelled when a Spicepod change replaces or removes the view.
    view_loads: Arc<init::view_loads::ViewLoads>,

    /// Handle for resolving the spicepod `TelemetryConfig` for anonymous
    /// telemetry. For executors this is set after the app definition is
    /// fetched from the scheduler; for all other modes it is set before
    /// the runtime starts.
    telemetry_config: Option<Arc<tokio::sync::SetOnce<TelemetryConfig>>>,

    /// The HTTP API [`Runtime::start_servers`] serves. See [`http_server::HttpApi`].
    http_api: Option<Arc<dyn http_server::HttpApi>>,

    /// Dedicated `Tokio` runtime handle for the HTTP server so `/health`, `/v1/ready`,
    /// and HTTP endpoints remain responsive even if startup component loading or
    /// background work saturates the primary runtime.
    ///
    /// Stored as a [`Handle`] rather than owning the [`runtime_async::ManagedTokioRuntime`]
    /// so dropping the last `Arc<Runtime>` from an HTTP worker thread during shutdown
    /// cannot deadlock on joining the runtime's management thread.
    http_runtime: Arc<std::sync::OnceLock<Handle>>,

    /// The engines found to have created the snapshots of datasets that read snapshots
    /// (`file_format: snapshot`), which building those datasets needs.
    snapshot_sources: Arc<component::dataset::snapshot_source::SnapshotSourceRegistry>,

    /// The startup check of `runtime.state.location`, when it is set.
    state_location_check: Option<Arc<runtime_state_location::StateLocationCheck>>,

    /// Whether `runtime.params.cayenne_vnext` is `enabled`: shared
    /// accelerations then keep their state in `runtime.state.location`, and
    /// an instance that does not write such a dataset stages its writes for
    /// the instance that does.
    cayenne_vnext: bool,
}

impl Debug for Runtime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Runtime {self:p}")
    }
}

impl Runtime {
    #[must_use]
    pub fn builder() -> RuntimeBuilder {
        RuntimeBuilder::new()
    }

    /// Returns a handle to the Tokio runtime that should be used to spawn IO tasks.
    #[must_use]
    pub fn tokio_io_runtime(&self) -> Handle {
        self.io_runtime.clone()
    }

    /// Sets the dedicated `Tokio` runtime handle that serves the HTTP listener (`/health`,
    /// `/v1/ready`, and HTTP API endpoints).
    pub fn set_http_runtime(&self, handle: Handle) {
        if self.http_runtime.set(handle).is_err() {
            tracing::error!(
                "Failed to set HTTP Tokio runtime on Runtime; it was already initialized"
            );
        }
    }

    /// Returns a handle to the dedicated HTTP `Tokio` runtime, when configured.
    #[must_use]
    pub fn http_runtime(&self) -> Option<&Handle> {
        self.http_runtime.get()
    }

    #[must_use]
    pub fn datafusion(&self) -> Arc<DataFusion> {
        Arc::clone(&self.df)
    }

    /// The `--role` this runtime started with. A Spicepod reload cannot change it.
    #[must_use]
    pub fn role(&self) -> config::Role {
        self.df.role()
    }

    #[must_use]
    pub fn config(&self) -> Arc<Config> {
        Arc::clone(&self.config)
    }

    #[must_use]
    pub fn flight_write_rate_limit_enabled(&self) -> bool {
        self.rate_limits.flight_write_enabled()
    }

    #[must_use]
    pub fn secrets(&self) -> Arc<RwLock<secrets::Secrets>> {
        Arc::clone(&self.secrets)
    }

    #[cfg(feature = "mcp")]
    pub(crate) fn refresh_mcp_tool_schemas(&self, tools: &HashMap<String, Tooling>) {
        self.mcp_schemas.replace_from_map(tools);
    }

    #[must_use]
    pub fn secrets_weak(&self) -> Weak<RwLock<secrets::Secrets>> {
        Arc::downgrade(&self.secrets)
    }

    #[must_use]
    pub fn status(&self) -> Arc<status::RuntimeStatus> {
        Arc::clone(&self.status)
    }

    #[must_use]
    pub fn embeds(&self) -> Arc<RwLock<EmbeddingModelStore>> {
        Arc::clone(&self.embeds)
    }

    #[must_use]
    pub fn workers(&self) -> WorkerRegistry {
        Arc::clone(&self.workers)
    }

    #[must_use]
    pub fn tools(&self) -> Arc<RwLock<HashMap<String, Tooling>>> {
        Arc::clone(&self.tools)
    }

    #[cfg(feature = "mcp")]
    #[must_use]
    pub fn mcp_schemas(&self) -> Arc<runtime_tools::mcp::server::McpSchemaSnapshot> {
        Arc::clone(&self.mcp_schemas)
    }

    /// The address the metrics endpoint listens on, when one is configured.
    #[must_use]
    pub fn metrics_endpoint(&self) -> Option<SocketAddr> {
        self.metrics_endpoint
    }

    #[must_use]
    pub fn search_primary_keys(&self) -> runtime_search::search_engine::ExplicitPrimaryKeys {
        self.search_primary_keys.clone()
    }

    #[must_use]
    pub fn completion_llms(&self) -> Arc<RwLock<LLMChatCompletionsModelStore>> {
        self.llm_runtime_stores.completion_llms()
    }

    #[must_use]
    pub fn evaluate_models(&self) -> Arc<RwLock<crate::model::EvaluateModelStore>> {
        self.llm_runtime_stores.evaluate_models()
    }

    #[must_use]
    pub fn rerankers(&self) -> Arc<RwLock<RerankerModelStore>> {
        Arc::clone(&self.rerankers)
    }

    /// What each loaded model can serve, by model name.
    #[must_use]
    pub fn model_capabilities(&self) -> Arc<RwLock<model_capabilities::CapabilityStore>> {
        self.llm_runtime_stores.capabilities()
    }

    /// What answers `/v1/responses` for model `name`: its own Responses API, or, for a chat
    /// model whose provider has none, its chat completions, by translation.
    ///
    /// # Errors
    ///
    /// Returns why `name` cannot answer when it serves neither.
    pub async fn responses_model(
        &self,
        name: &str,
    ) -> Result<Arc<dyn llms::responses::Responses>, model_capabilities::Refusal> {
        use model_capabilities::{Capability, Refusal, require};

        let capabilities = self.llm_runtime_stores.capabilities();
        let capabilities = capabilities.read().await;
        let responses = self.llm_runtime_stores.responses_llms();
        let own = require(
            &capabilities,
            &*responses.read().await,
            name,
            Capability::Responses,
        );
        let through_chat = match &own {
            Err(Refusal::Unsupported(found)) => found.has(Capability::Chat),
            // A worker router serves chat completions without a capability entry of its own.
            Err(Refusal::NotFound) => true,
            Ok(_) | Err(Refusal::Unavailable) => false,
        };
        if !through_chat {
            return own;
        }
        let chat = self.llm_runtime_stores.completion_llms();
        require(&capabilities, &*chat.read().await, name, Capability::Chat).map(|chat| {
            Arc::new(model::ResponsesViaChat::new(chat)) as Arc<dyn llms::responses::Responses>
        })
    }

    /// The models `/v1/responses` serves: those [`Self::responses_model`] answers for, of the
    /// models and the worker routers that serve chat completions.
    pub async fn responses_supported_model_names(&self) -> HashSet<String> {
        let names: HashSet<String> = {
            let capabilities = self.llm_runtime_stores.capabilities();
            let capabilities = capabilities.read().await;
            let chat = self.llm_runtime_stores.completion_llms();
            let chat = chat.read().await;
            capabilities.keys().chain(chat.keys()).cloned().collect()
        };
        let mut served = HashSet::with_capacity(names.len());
        for name in names {
            if self.responses_model(&name).await.is_ok() {
                served.insert(name);
            }
        }
        served
    }

    #[must_use]
    pub fn model_rate_controllers(
        &self,
    ) -> Arc<RwLock<HashMap<String, Arc<runtime_rate_control::RateController>>>> {
        self.llm_runtime_stores.rate_controllers()
    }

    /// This node's rank in each loaded model split across several nodes, by model name.
    #[must_use]
    pub fn model_node_ranks(&self) -> Arc<RwLock<HashMap<String, usize>>> {
        self.llm_runtime_stores.node_ranks()
    }

    #[must_use]
    pub fn responses_llms(&self) -> Arc<RwLock<LLMResponsesModelStore>> {
        self.llm_runtime_stores.responses_llms()
    }

    #[must_use]
    pub fn messages_llms(&self) -> Arc<RwLock<LLMMessagesModelStore>> {
        self.llm_runtime_stores.messages_llms()
    }

    #[must_use]
    pub fn http_rate_control_registry(
        &self,
    ) -> Arc<dataconnector::http_rate_control::HttpRateControlRegistry> {
        Arc::clone(&self.http_rate_control_registry)
    }

    #[must_use]
    pub fn app(&self) -> Arc<RwLock<Option<Arc<App>>>> {
        Arc::clone(&self.app)
    }

    pub async fn read_app(&self) -> Option<Arc<App>> {
        let guard = self.app.read().await;
        guard.clone()
    }

    #[must_use]
    pub fn tool_factories(&self) -> Arc<Mutex<HashMap<String, ToolFactory>>> {
        Arc::clone(&self.tool_factories)
    }

    #[must_use]
    pub fn accelerator_engine_registry(&self) -> Arc<AcceleratorEngineRegistry> {
        Arc::clone(&self.accelerator_engine_registry)
    }

    /// Whether this instance serves `PublisherService` on its internal port,
    /// so other instances can send it staged batches of the datasets it
    /// writes. Only with `runtime.params.cayenne_vnext: enabled`, then see
    /// [`staged_ingest::serves_publisher`]: only an instance that shares
    /// state through `runtime.state.location` is sent batches. Staging and
    /// committing its own batches does not depend on it.
    pub(crate) fn serves_publisher(&self) -> bool {
        self.cayenne_vnext
            && staged_ingest::serves_publisher(
                &self.df.cluster_config,
                self.state_location_check.is_some(),
            )
    }

    /// The internal address other instances send this one staged batches at,
    /// when it serves `PublisherService` ([`Self::serves_publisher`]).
    #[must_use]
    pub fn publisher_endpoint(&self) -> Option<String> {
        if !self.cayenne_vnext {
            return None;
        }
        staged_ingest::internal_endpoint(
            &self.df.cluster_config,
            self.state_location_check.is_some(),
        )
    }

    /// The startup check of `runtime.state.location`, when it is set.
    pub(crate) fn state_location_check(
        &self,
    ) -> Option<&Arc<runtime_state_location::StateLocationCheck>> {
        self.state_location_check.as_ref()
    }

    /// The engines of the snapshot sources this runtime has resolved.
    pub(crate) fn snapshot_sources(
        &self,
    ) -> &Arc<component::dataset::snapshot_source::SnapshotSourceRegistry> {
        &self.snapshot_sources
    }

    #[must_use]
    pub fn resource_monitor(&self) -> resource_monitor::ResourceMonitor {
        self.resource_monitor.clone()
    }

    #[must_use]
    pub fn token_provider_registry(&self) -> Arc<TokenProviderRegistry> {
        Arc::clone(&self.token_provider_registry)
    }

    #[must_use]
    pub fn schedulers(&self) -> Arc<ScheduleRegistry> {
        Arc::clone(&self.schedulers)
    }

    #[must_use]
    pub fn scheduler_peers(&self) -> Option<Arc<RwLock<SchedulerPeers>>> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler { peers, .. }) => Some(Arc::clone(peers)),
            _ => None,
        }
    }

    #[must_use]
    pub fn partition_assignments(&self) -> Option<Arc<RwLock<PartitionAssignments>>> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Executor {
                partition_assignments,
                ..
            }) => Some(Arc::clone(partition_assignments)),
            _ => None,
        }
    }

    /// Returns the executor outbound broadcaster used to send
    /// `PartitionsLoaded` and other unsolicited messages back to schedulers.
    /// Only available when this runtime is running as a cluster executor.
    #[must_use]
    pub fn executor_outbound_broadcaster(
        &self,
    ) -> Option<crate::cluster::ExecutorOutboundBroadcaster> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Executor {
                outbound_broadcaster,
                ..
            }) => Some(outbound_broadcaster.clone()),
            _ => None,
        }
    }

    /// Adds `assignments` to the partitions this executor holds and loads the
    /// tables whose partitions change. Partitions the scheduler pushed earlier
    /// are kept: the scheduler removes a partition by an explicit update.
    pub async fn set_partition_assignments(&self, assignments: PartitionAssignments) {
        if let Some(DistributedNode::Executor {
            partition_assignments,
            assignment_updates,
            ..
        }) = self.distributed.as_ref()
        {
            let _applying = assignment_updates.lock().await;
            let mut guard = partition_assignments.write().await;
            let mut changed = Vec::new();
            for (table, partitions) in assignments {
                let held = guard.entry(table.clone()).or_default();
                let before = held.len();
                for partition in partitions {
                    if !held.contains(&partition) {
                        held.push(partition);
                    }
                }
                if held.len() != before {
                    changed.push(table);
                }
            }
            let merged = guard.clone();
            drop(guard); // drop lock before updating tables

            self.record_executor_assigned_partitions(&merged);

            for table in changed {
                if let Err(e) = self
                    .update_partition_refresh_sql(table.clone(), &merged)
                    .await
                {
                    tracing::warn!("Failed to update partition refresh SQL for {table}: {e}");
                }
            }
        } else {
            tracing::warn!(
                "Attempted to set partition assignments on a non-executor node. Ignoring."
            );
        }
    }

    /// Emit `executor_assigned_partitions_count` for each assigned table.
    ///
    /// Uses `schema.table` for the `dataset` label so executor-side series
    /// line up with the scheduler-side partition metrics, which build their
    /// label from the user-declared dataset name (typically 2-part). The
    /// `node_id` label uses `metrics_node_id()` (host + bind port, scheme
    /// stripped) to match the executor identity registered with the scheduler.
    fn record_executor_assigned_partitions(&self, assignments: &PartitionAssignments) {
        let node_id = self.df.cluster_config.metrics_node_id();
        for (table, partitions) in assignments {
            let dataset = format!("{}.{}", table.schema, table.table);
            runtime_cluster::metrics::set_executor_assigned_partitions_count(
                &node_id,
                &dataset,
                partitions.len() as u64,
            );
        }
    }

    pub async fn update_partition_assignments(
        &self,
        new_partitions: HashMap<String, Vec<Vec<u8>>>,
        removed_partitions: HashMap<String, Vec<Vec<u8>>>,
    ) -> Result<()> {
        let Some(DistributedNode::Executor {
            partition_assignments,
            assignment_updates,
            ..
        }) = self.distributed.as_ref()
        else {
            tracing::warn!(
                "Attempted to update partition assignments on a non-executor node. Ignoring."
            );
            // Not an executor — there's nothing for us to apply. Report success
            // so the scheduler doesn't retry; the routing layer is what'd be
            // misconfigured here.
            return Ok(());
        };
        let _applying = assignment_updates.lock().await;

        // Compute the prospective post-update state from a snapshot of the
        // current map. We apply the DataFusion filter updates against this
        // *before* committing to shared state, so a per-table failure leaves
        // the routing map unchanged and the scheduler's retry sees a
        // consistent starting point on the next attempt.
        let mut prospective: PartitionAssignments = partition_assignments.read().await.clone();

        for (table_name, partitions) in &removed_partitions {
            let table_ref = TableReference::parse_str(table_name)
                .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA);
            if let Some(current_partitions) = prospective.get_mut(&table_ref) {
                for partition_bytes in partitions {
                    let partition_expr =
                        Expr::from_bytes_with_ctx(partition_bytes, &self.df.ctx.task_ctx())
                            .map_err(|source| {
                                Error::UnableToDeserializeClusterPartitionExpression {
                                    table: table_name.clone(),
                                    source: Box::new(source),
                                }
                            })?;
                    current_partitions.retain(|p| p != &partition_expr);
                }
            }
        }

        for (table_name, partitions) in &new_partitions {
            let table_ref = TableReference::parse_str(table_name)
                .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA);
            let current_partitions = prospective.entry(table_ref.clone()).or_default();
            for partition_bytes in partitions {
                let partition_expr = ::datafusion_expr::Expr::from_bytes_with_ctx(
                    partition_bytes,
                    &self.df.ctx.task_ctx(),
                )
                .map_err(|source| {
                    Error::UnableToDeserializeClusterPartitionExpression {
                        table: table_name.clone(),
                        source: Box::new(source),
                    }
                })?;
                if !current_partitions.contains(&partition_expr) {
                    current_partitions.push(partition_expr);
                }
            }
        }

        // Tables whose partitions this update changes load them. An update
        // that repeats what the executor already holds (the scheduler re-sends
        // partitions it has no load report for) repairs that report instead.
        let (affected_tables, repeated_tables): (
            HashSet<ResolvedTableReference>,
            HashSet<ResolvedTableReference>,
        ) = {
            let current = partition_assignments.read().await;
            new_partitions
                .keys()
                .chain(removed_partitions.keys())
                .map(|table_name| {
                    TableReference::parse_str(table_name)
                        .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                })
                .partition(|table| current.get(table) != prospective.get(table))
        };

        // Apply DataFusion filter updates against the prospective state. If any
        // fails, the shared partition_assignments map is not modified — the
        // scheduler retries the update and we'll re-attempt all tables.
        for resolved in affected_tables {
            self.update_partition_refresh_sql(resolved, &prospective)
                .await?;
        }

        self.record_executor_assigned_partitions(&prospective);

        // All filter updates succeeded — commit the new routing state. Last
        // step so the planner's view of executor partitions never gets ahead
        // of what the AcceleratedTables actually know about.
        *partition_assignments.write().await = prospective.clone();

        for resolved in repeated_tables {
            self.repair_partition_load(resolved, &prospective).await?;
        }
        Ok(())
    }

    /// Answers a scheduler that re-sent partitions of `table` this executor
    /// already holds because it has no report of them loaded: replays the
    /// report of the load of the current partitions, or loads them again when
    /// no load of them finished (it failed) and none is running. Does nothing
    /// before the table's initial load reports, which reports on its own.
    async fn repair_partition_load(
        &self,
        table: ResolvedTableReference,
        assignments: &PartitionAssignments,
    ) -> Result<()> {
        let Some(broadcaster) = self.executor_outbound_broadcaster() else {
            return Ok(());
        };
        let table_name = table.to_string();
        if broadcaster.is_loading(&table_name) {
            return Ok(());
        }
        let Some(loaded) = broadcaster.loaded_partitions(&table_name).await else {
            return Ok(());
        };
        let assigned: HashSet<Vec<u8>> = assignments
            .get(&table)
            .map(|exprs| runtime_cluster::encode_partition_exprs(exprs, &table_name))
            .unwrap_or_default()
            .into_iter()
            .collect();
        if loaded.into_iter().collect::<HashSet<_>>() == assigned {
            let sent = broadcaster.rebroadcast_partitions_loaded(&table_name).await;
            tracing::debug!("Re-sent PartitionsLoaded for {table_name} to {sent} scheduler(s)");
            return Ok(());
        }
        tracing::info!("Loading the assigned partitions of {table_name} again");
        self.update_partition_refresh_sql(table, assignments).await
    }

    /// Loads the partitions of `table` assigned while its initial load read
    /// `loaded`, the partitions that load filtered to.
    pub(crate) async fn load_partitions_assigned_during_initial_load(
        &self,
        table: ResolvedTableReference,
        loaded: &[Expr],
    ) -> Result<()> {
        let Some(DistributedNode::Executor {
            partition_assignments,
            assignment_updates,
            ..
        }) = self.distributed.as_ref()
        else {
            return Ok(());
        };
        let _applying = assignment_updates.lock().await;
        let current = partition_assignments.read().await.clone();
        let loaded: HashSet<&Expr> = loaded.iter().collect();
        let assigned: HashSet<&Expr> = current
            .get(&table)
            .map(|exprs| exprs.iter().collect())
            .unwrap_or_default();
        if loaded == assigned {
            return Ok(());
        }
        self.update_partition_refresh_sql(table, &current).await
    }

    pub(crate) async fn update_partition_refresh_sql(
        &self,
        table: ResolvedTableReference,
        assignments: &PartitionAssignments,
    ) -> Result<()> {
        let table_ref = TableReference::full(
            Arc::<str>::clone(&table.catalog),
            Arc::<str>::clone(&table.schema),
            Arc::<str>::clone(&table.table),
        );

        // During startup the scheduler can push an assignment before this
        // executor has registered the table — it's still blocked in
        // `allocate_initial_partitions` ahead of `executor_bind_app`/dataset
        // load. Skip cleanly rather than erroring (which NACKs the scheduler and
        // triggers retries): the table's initial snapshot reads its filters from
        // the assignments map (see `init::dataset`) once it loads, so the
        // partitions are applied without this path.
        if !self.datafusion().table_exists(&table_ref) {
            tracing::debug!(
                "Deferring partition filter update for {table}: table not yet registered"
            );
            return Ok(());
        }

        // This path runs only in executor partitioned mode, so the table is
        // always partition-scoped: wrap in `Some`. An empty result here means no
        // partition is assigned to this executor, which resolves to a `false`
        // predicate (load no rows) rather than an unfiltered full-table load.
        let partition_filters = Some(crate::cluster::partition::get_partition_filter_exprs(
            &table,
            assignments,
        ));

        // The ack below reports that *this* table instance loaded these
        // partitions, so the identity has to be the one the assignments are
        // about — captured ahead of the update that installs them, not after.
        // Capturing later would tie the ack to whatever the name resolves to by
        // then, which is a different table if a rebuild has landed in between.
        let instance = self.datafusion().capture_table_instance(&table_ref).await;
        let table_name = table.to_string();
        let broadcaster = self.executor_outbound_broadcaster();
        // Dropping the guard ends the load, including when this future is
        // cancelled before the completion task below takes it over.
        let load = broadcaster
            .as_ref()
            .map(|broadcaster| broadcaster.start_load(&table_name));

        // Propagate the filter-update error so the caller (and the executor's
        // ack to the scheduler) sees the failure rather than just logging it.
        // Trigger a refresh to load the data for the new partitions, capturing
        // the completion notifier so we can ack the scheduler with a
        // `PartitionsLoaded` once the accelerated table has actually finished
        // loading. A refresh that cannot start fails the update, so the
        // scheduler sends it again rather than count it delivered.
        let started = async {
            self.datafusion()
                .update_partition_filters(table_ref.clone(), partition_filters)
                .await
                .map_err(|source| Error::UnableToUpdateClusterPartitionFilters {
                    table: table_name.clone(),
                    source: Box::new(source),
                })?;
            tracing::info!("Updated partition assignments for {table}");
            self.datafusion()
                .refresh_table(&table_ref, None)
                .await
                .map_err(|source| Error::UnableToUpdateClusterPartitionFilters {
                    table: table_name.clone(),
                    source: Box::new(source),
                })
        }
        .await;
        let notifier = started?;

        // Snapshot the partition exprs assigned to us for this table, encoded
        // the same way the scheduler encodes them when sending UpdatePartitions
        // (`Expr::to_bytes()`). `partition_value_to_bytes` sorts entries by
        // key so the encoding is deterministic across re-serialization.
        let partition_expr_bytes: Vec<Vec<u8>> = assignments
            .get(&table)
            .map(|exprs| runtime_cluster::encode_partition_exprs(exprs, &table_name))
            .unwrap_or_default();

        if let (Some(broadcaster), Some(load)) = (broadcaster, load) {
            // Send the ack even when `partition_expr_bytes` is empty — a
            // legitimately empty assignment (e.g. zero-partition source, or
            // partitions that all failed to serialize) still needs to flip
            // the scheduler-side readiness gate via the
            // `is_table_loaded`/`updated_at` shortcut. Suppressing the empty
            // case here would leave the dataset stuck in `Refreshing`.
            let df = self.datafusion();
            tokio::spawn(async move {
                // Acking readiness for a table that did not load this partition
                // set tells the scheduler a lie it then caches, so wait for the
                // refresh *and* re-resolve the table before broadcasting.
                let loaded = match df.await_refresh_completion(instance, notifier).await {
                    DeferredRefreshOutcome::Apply => true,
                    DeferredRefreshOutcome::Abandoned => {
                        // The table was removed before the refresh we triggered
                        // landed, so the partition set was never loaded.
                        tracing::debug!(
                            "{table_name} was removed before its partition refresh completed; not broadcasting PartitionsLoaded."
                        );
                        false
                    }
                    DeferredRefreshOutcome::Failed => {
                        // A one-shot refresh failed. Advertising those
                        // partitions as queryable would tell the scheduler a
                        // lie it then caches.
                        tracing::warn!(
                            "{table_name} partition refresh failed terminally; not broadcasting PartitionsLoaded."
                        );
                        false
                    }
                    DeferredRefreshOutcome::TableChanged => {
                        // A refresh did land, but not on the table this ack is
                        // about — the name has since been removed or rebuilt,
                        // and a rebuild carries its own partition set.
                        tracing::debug!(
                            "{table_name} was removed or rebuilt after its partition refresh completed; not broadcasting PartitionsLoaded."
                        );
                        false
                    }
                };
                if loaded {
                    // Statistics flow via the periodic ExecutorStatistics
                    // reporter, not this readiness ack.
                    let sent = broadcaster
                        .broadcast_partitions_loaded(
                            table_name.clone(),
                            partition_expr_bytes,
                            load.load_sequence(),
                        )
                        .await;
                    tracing::debug!(
                        "Broadcast PartitionsLoaded for {table_name} to {sent} scheduler(s)"
                    );
                }
                drop(load);
            });
        }

        Ok(())
    }

    /// Periodically drives moka housekeeping so invalidation predicates and
    /// expired entries are reclaimed even on caches with no `get`/`insert`
    /// traffic. Returns immediately when no cache is configured; otherwise loops
    /// until the task is cancelled at shutdown.
    pub(crate) async fn run_cache_maintenance(self: Arc<Self>) -> Result<()> {
        let caching = self.datafusion().caching();
        if caching.results.is_none()
            && caching.plans.is_none()
            && caching.search.is_none()
            && caching.embeddings.is_none()
        {
            return Ok(());
        }

        let mut interval = tokio::time::interval(CACHE_MAINTENANCE_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;

            caching.run_pending_maintenance().await;
        }
    }

    /// Periodically recompute and rebroadcast this executor's per-table row-count
    /// statistics to all schedulers. `PartitionsLoaded` is otherwise only sent on
    /// initial load / assignment change, so during streaming ETL the coordinator's
    /// in-memory stats would reflect only the first snapshot (or nothing if the
    /// table had no data at initial-load time). A periodic rebroadcast keeps the
    /// coordinator's join-sizing statistics fresh as the executor's local data grows.
    pub(crate) async fn run_executor_statistics_reporter(self: Arc<Self>) {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(45));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // The statistics source (`local_executor_table_statistics`) reads the
        // Cayenne metastore aggregate, which is maintained incrementally on the
        // write path: always-fresh, O(1), and never degrades to a row-count-only
        // result mid-ingest. So there is no non-degrading cache here — each tick
        // simply broadcasts the current aggregate.
        loop {
            // Rebroadcast on write completion (debounced so a burst of segment
            // publishes coalesces into one pass) with the interval tick as the
            // idle heartbeat.
            let df_for_notify = self.datafusion();
            tokio::select! {
                _ = interval.tick() => {}
                () = df_for_notify.write_completed_notified() => {
                    // Debounce, then drain the (at most one) permit stored by
                    // writes that completed during the sleep so a burst yields
                    // a single rebroadcast; writes after this point store a
                    // fresh permit and trigger the next pass.
                    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
                    let _ = tokio::time::timeout(
                        std::time::Duration::ZERO,
                        df_for_notify.write_completed_notified(),
                    )
                    .await;
                    interval.reset();
                }
            }
            let Some(broadcaster) = self.executor_outbound_broadcaster() else {
                continue;
            };
            let df = self.datafusion();

            // Enumerate the tables this executor serves locally. The q18 tables
            // are cayenne *catalog* tables (not spice.public datasets), so the
            // dataset partition-assignment map doesn't cover them; enumerate the
            // cayenne catalog directly. Also include any dataset assignments.
            let mut tables: Vec<TableReference> =
                crate::cluster::discover_cayenne_tables(&df).await;
            if let Some(assignments_lock) = self.partition_assignments() {
                for resolved in assignments_lock.read().await.keys() {
                    tables.push(TableReference::full(
                        Arc::<str>::clone(&resolved.catalog),
                        Arc::<str>::clone(&resolved.schema),
                        Arc::<str>::clone(&resolved.table),
                    ));
                }
            }
            tables.sort_by_key(ToString::to_string);
            tables.dedup_by_key(|t| t.to_string());
            if tables.is_empty() {
                continue;
            }
            tracing::debug!(
                count = tables.len(),
                "Reporting per-executor table statistics to schedulers"
            );
            for table in tables {
                let table_key = table.to_string();
                if let Some((stats, column_names)) =
                    crate::cluster::partition::local_executor_table_statistics(&df, &table).await
                {
                    let encoded = runtime_cluster::encode_statistics(&stats);
                    broadcaster
                        .broadcast_executor_statistics(table_key, encoded, column_names)
                        .await;
                }
            }
        }
    }

    /// Returns the partition store for accelerated table partition metadata (scheduler only).
    #[must_use]
    pub fn partition_store(&self) -> Option<Arc<PartitionStore>> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler {
                accelerations_partitions_store,
                ..
            }) => Some(Arc::clone(accelerations_partitions_store)),
            _ => None,
        }
    }

    /// Returns the partition load tracker used to aggregate executor
    /// `PartitionsLoaded` acks (scheduler only).
    #[must_use]
    pub fn partition_load_tracker(&self) -> Option<Arc<runtime_cluster::PartitionLoadTracker>> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler {
                partition_load_tracker,
                ..
            }) => Some(Arc::clone(partition_load_tracker)),
            _ => None,
        }
    }

    /// Returns the cluster state store (scheduler only).
    #[must_use]
    pub fn cluster_state(&self) -> Option<Arc<ClusterStateStore>> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler { cluster_state, .. }) => {
                Some(Arc::clone(cluster_state))
            }
            _ => None,
        }
    }

    /// Returns the scheduler heartbeat store (scheduler only).
    #[must_use]
    pub fn scheduler_heartbeats(&self) -> Option<Arc<SchedulerHeartbeatStore>> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler { heartbeats, .. }) => Some(Arc::clone(heartbeats)),
            _ => None,
        }
    }

    /// Returns the metrics reader for on-demand OTLP metrics collection.
    ///
    /// This is used in cluster mode by:
    /// - `GetMetrics` RPC to return local metrics to peer schedulers
    /// - Executors responding to metrics requests from schedulers via control stream
    #[must_use]
    pub fn metrics_reader(&self) -> Option<&telemetry::metrics_reader::MetricsReader> {
        self.metrics_reader.as_ref()
    }

    /// Returns the job executor for async SQL queries if available (cluster mode only).
    ///
    /// This uses `try_read()` to avoid blocking the caller. If another thread holds
    /// a write lock (e.g., during initialization), this returns `None`. The caller
    /// should be aware that a `None` result could mean either:
    /// 1. Async jobs are not enabled (not in cluster mode), or
    /// 2. The executor is being initialized (rare, transient condition)
    #[must_use]
    pub fn job_executor(&self) -> Option<Arc<jobs::JobExecutor>> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler { job_executor, .. }) => {
                if let Ok(guard) = job_executor.try_read() {
                    guard.clone()
                } else {
                    tracing::debug!(
                        "Job executor is currently being initialized. Returning None. This is a transient condition during startup."
                    );
                    None
                }
            }
            None | Some(DistributedNode::Executor { .. }) => None,
        }
    }

    /// The shared slot [`Self::set_job_executor`] fills, for servers that start before the
    /// scheduler installs its executor and so must resolve it per request.
    ///
    /// `None` when this runtime is not a cluster scheduler.
    #[must_use]
    pub(crate) fn job_executor_handle(
        &self,
    ) -> Option<Arc<tokio::sync::RwLock<Option<Arc<jobs::JobExecutor>>>>> {
        match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler { job_executor, .. }) => Some(Arc::clone(job_executor)),
            None | Some(DistributedNode::Executor { .. }) => None,
        }
    }

    /// Sets the job executor for async SQL queries.
    pub async fn set_job_executor(&self, executor: Arc<jobs::JobExecutor>) {
        match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler { job_executor, .. }) => {
                let mut guard = job_executor.write().await;
                *guard = Some(executor);
            }
            Some(DistributedNode::Executor { .. }) => {
                tracing::warn!(
                    "Attempted to set job executor on an executor node. This should only be set on the scheduler. Ignoring."
                );
            }
            None => {
                tracing::warn!(
                    "Attempted to set job executor on a non-cluster runtime. This should only be set in cluster mode on the scheduler node. Ignoring."
                );
            }
        }
    }

    #[must_use]
    pub fn datasets_health_monitor(&self) -> Option<Arc<DatasetsHealthMonitor>> {
        self.datasets_health_monitor.clone()
    }

    /// Initialize cache metrics after OpenTelemetry meter provider is set up.
    /// Must be called after `init_metrics` in spiced to ensure metrics are registered.
    pub fn init_cache_metrics(&self) {
        use cache::metrics::CacheMetrics;
        use cache::result::{
            embeddings::CachedEmbeddingResult, query::CachedQueryResult, search::CachedSearchResult,
        };

        let caching = self.datafusion().caching();
        if caching.results.is_some() {
            CachedQueryResult::init();
        }
        if caching.search.is_some() {
            CachedSearchResult::init();
        }
        if caching.embeddings.is_some() {
            CachedEmbeddingResult::init();
        }

        // Every value these pools share is held by a cache entry, so a runtime
        // with no cache configured has nothing to report.
        if caching.results.is_some() || caching.search.is_some() {
            cache::metrics::init_interner_metrics();
        }
    }

    /// Publishes the component counters at zero. Must be called after
    /// `init_metrics` in spiced, for the same reason as
    /// [`Runtime::init_cache_metrics`].
    pub fn init_component_metrics(&self) {
        runtime_metrics::publish_component_counters_at_zero();
        runtime_state_location::metrics::init();
    }

    /// Requests a loaded extension, or will attempt to load it if part of the autoloaded extensions.
    pub async fn extension(self: Arc<Self>, name: &str) -> Option<Arc<dyn Extension>> {
        let extensions = self.extensions.read().await;

        if let Some(extension) = extensions.get(name) {
            return Some(Arc::clone(extension));
        }
        drop(extensions);

        if let Some(autoload_factory) = self.autoload_extensions.get(name) {
            let mut extensions = self.extensions.write().await;
            let mut extension = autoload_factory.create();
            let extension_name = extension.name().to_string();
            if let Err(err) = extension.initialize(self.as_ref()).await {
                tracing::error!("Unable to initialize extension {extension_name}: {err}");
                return None;
            }

            if let Err(err) = extension.on_start(Arc::clone(&self)).await {
                tracing::error!("Unable to start extension {extension_name}: {err}");
                return None;
            }

            extensions.insert(extension_name.clone(), extension.into());
            return extensions.get(&extension_name).cloned();
        }

        None
    }

    /// Starts the HTTP, Flight, OpenTelemetry and Metrics servers all listening on the ports specified in the given `Config`.
    ///
    /// The future returned by this function drives the individual server futures and will only return once the servers are shutdown.
    ///
    /// It is recommended to start the servers in parallel to loading the Runtime components to speed up startup.
    pub async fn start_servers(
        self: Arc<Self>,
        config: Config,
        tls_config: Option<Arc<TlsConfig>>,
        endpoint_auth: EndpointAuth,
    ) -> Result<()> {
        // Fail before any server starts when there is no HTTP API to serve. A cluster
        // executor serves only `/health`, which needs none.
        ensure!(
            self.http_api.is_some()
                || self.df.cluster_config.effective_role() == Some(ClusterRole::Executor),
            HttpApiNotConfiguredSnafu
        );

        // Executors: mark cluster status Initializing before any await so a
        // concurrent `load_components` cannot report ready from dataset-only
        // status while task slots are still closed (Fix B for #11758).
        if self.df.cluster_config.effective_role() == Some(ClusterRole::Executor) {
            self.status
                .update_cluster("executor", status::ComponentStatus::Initializing);
        }

        Arc::clone(&self)
            .register_metrics_table(self.prometheus_registry.is_some())
            .await?;

        // Shutdown signal
        let shutdown_signal_future = async {
            let graceful_shutdown = async {
                shutdown_signal().await;
                tracing::debug!("Shutdown signal received. Press Ctrl-C again to force exit.");
                self.shutdown().await;
                Ok(())
            };
            tokio::select! {
                result = graceful_shutdown => result,
                () = force_shutdown_signal() => {
                    tracing::info!("Force shutdown signal received. Terminating immediately.");
                    // return error to force stop waiting for other tasks and terminate immediately
                    Err(Error::ForceTerminated)
                }
            }
        };

        // - Scheduler: does some init, starts internal cluster gRPC server on separate port
        // - Executor: does some init, but has a polling loop to fetch work from scheduler
        #[expect(
            clippy::items_after_statements,
            reason = "type alias scoped to cluster setup"
        )]
        type BoxedClusterFuture = std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>;

        // For distributed cluster mode, start the appropriate additional cluster components.
        // For scheduler, this includes cluster-wide metrics collection.
        let (maybe_cluster_future, cluster_collector): (
            Option<BoxedClusterFuture>,
            Option<Arc<metrics_server::cluster::ClusterMetricsCollector>>,
        ) = match self.distributed.as_ref() {
            Some(DistributedNode::Scheduler {
                executor_registry,
                peers,
                ..
            }) => {
                let fut = cluster::initialize_cluster_scheduler_future(
                    &self,
                    Arc::clone(executor_registry),
                    Arc::clone(peers),
                )
                .await?;

                // Create local metrics collector closure that uses MetricsReader
                let metrics_reader_for_collector = self.metrics_reader.clone();
                let local_metrics_collector: Arc<dyn Fn() -> Vec<u8> + Send + Sync> =
                    Arc::new(move || {
                        metrics_reader_for_collector
                            .as_ref()
                            .map(telemetry::metrics_reader::MetricsReader::collect_otlp)
                            .unwrap_or_default()
                    });
                (
                    fut,
                    Some(Arc::new(
                        metrics_server::cluster::ClusterMetricsCollector::new(
                            Arc::clone(peers),
                            Arc::clone(executor_registry),
                            self.df.cluster_config.client_tls_config(),
                            self.df.cluster_config.node_id(),
                            local_metrics_collector,
                        ),
                    )),
                )
            }
            Some(DistributedNode::Executor { .. }) => {
                let executor_shutdown = CancellationToken::new();
                let executor_fut = cluster::initialize_cluster_executor(
                    Arc::clone(&self),
                    executor_shutdown.clone(),
                )
                .await?;
                let self_ref = Arc::clone(&self);
                (
                    Some(Box::pin(
                        self_ref
                            .start_runtime_task(
                                CLUSTER_EXECUTOR,
                                Some(executor_shutdown),
                                executor_fut,
                            )
                            .await,
                    )),
                    None,
                )
            }
            None => (None, None),
        };

        // Start Flight server
        // On executors, periodically rebroadcast per-table row-count statistics so
        // the coordinator's join-sizing stats stay fresh as streaming ETL grows
        // local data (PartitionsLoaded is otherwise sent only on initial load /
        // assignment change).
        if self.df.cluster_config.effective_role() == Some(ClusterRole::Executor) {
            let reporter_self = Arc::clone(&self);
            tokio::spawn(async move {
                reporter_self.run_executor_statistics_reporter().await;
            });
        }

        let flight_shutdown = CancellationToken::new();
        let self_ref = Arc::clone(&self);
        let cloned_tls_config = tls_config.clone();
        let executor_endpoint_auth = endpoint_auth.clone();
        let flight_future: std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send>> =
            if self.df.cluster_config.effective_role() == Some(ClusterRole::Executor) {
                Box::pin(
                    self.start_runtime_task(
                        FLIGHT_SERVER,
                        Some(flight_shutdown.clone()),
                        async move {
                            cluster::start_executor_flight_server(
                                config.flight_bind_address,
                                Arc::clone(&self_ref),
                                executor_endpoint_auth,
                                Some(flight_shutdown),
                            )
                            .await
                            .context(UnableToStartFlightServerSnafu)
                        },
                    )
                    .await,
                )
            } else {
                let cloned_endpoint_auth = endpoint_auth.clone();
                let cloned_app_ref = self.read_app().await;

                Box::pin(
                    self.start_runtime_task(
                        FLIGHT_SERVER,
                        Some(flight_shutdown.clone()),
                        async move {
                            flight::start(
                                config.flight_bind_address,
                                cloned_app_ref,
                                Arc::clone(&self_ref),
                                cloned_tls_config,
                                cloned_endpoint_auth,
                                Arc::clone(&self_ref.rate_limits),
                                Some(flight_shutdown),
                            )
                            .await
                            .context(UnableToStartFlightServerSnafu)
                        },
                    )
                    .await,
                )
            };

        // If this is an executor, we only need the shutdown signal, flight server, and health endpoint.
        // Early exit to avoid starting unneeded servers: http server, metrics server, pods watcher, etc.
        if matches!(
            self.df.cluster_config.effective_role(),
            Some(ClusterRole::Executor)
        ) {
            let Some(executor_future) = maybe_cluster_future else {
                return Err(FailedToStartClusterExecutor {
                    source: "Executor work loop not bound. Report this bug on GitHub: https://github.com/spiceai/spiceai/issues"
                        .to_string()
                        .into(),
                });
            };

            // Start health-only HTTP server for executor
            let http_shutdown = CancellationToken::new();
            let bind_address = config.http_bind_address;
            let health_http_future = self
                .start_runtime_task_on(
                    HTTP_SERVER,
                    self.http_runtime(),
                    Some(http_shutdown.clone()),
                    async move {
                        http_server::start_health_only(bind_address, Some(http_shutdown))
                            .await
                            .map_err(Error::from)
                    },
                )
                .await;

            return tokio::try_join!(
                shutdown_signal_future,
                executor_future,
                flight_future,
                health_http_future,
                self.state_location_refusal(),
            )
            .map(|_| ());
        }

        // Serve the staged batches other instances send the datasets this
        // instance publishes, on the internal port, when allowed.
        let publisher_future: std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send>> =
            if self.serves_publisher() {
                let publisher_shutdown = CancellationToken::new();
                let self_ref = Arc::clone(&self);
                Box::pin(
                    self.start_runtime_task(
                        PUBLISHER_SERVER,
                        Some(publisher_shutdown.clone()),
                        async move {
                            cluster::start_internal_publisher_server(self_ref, publisher_shutdown)
                                .await
                                .context(UnableToStartPublisherServerSnafu)
                        },
                    )
                    .await,
                )
            } else {
                Box::pin(std::future::ready(Ok(())))
            };

        // Start Http server
        let http_api = self.http_api.clone().context(HttpApiNotConfiguredSnafu)?;
        let http_shutdown = CancellationToken::new();
        let http_options = http_server::HttpServeOptions {
            bind_address: config.http_bind_address,
            config: Arc::new(config.clone()),
            tls_config: tls_config.clone(),
            auth_provider: endpoint_auth.http_auth.clone(),
            identity_source: endpoint_auth.identity_source,
            shutdown_signal: Some(http_shutdown.clone()),
        };
        let self_ref = Arc::clone(&self);

        let http_future = self
            .start_runtime_task_on(
                HTTP_SERVER,
                self.http_runtime(),
                Some(http_shutdown),
                async move {
                    http_api
                        .serve(self_ref, http_options)
                        .await
                        .map_err(Error::from)
                },
            )
            .await;

        // Start Metrics server
        let metrics_endpoint = self.metrics_endpoint;
        let prometheus_registry = self.prometheus_registry.clone();
        let cloned_tls_config = tls_config.clone();
        let metrics_rate_limiter =
            Arc::new(metrics_server::MetricsRateLimiter::new(&self.rate_limits));

        let metrics_future = self
            .start_runtime_task(METRICS_SERVER, None, async move {
                metrics_server::start(
                    metrics_endpoint,
                    prometheus_registry,
                    cloned_tls_config,
                    cluster_collector,
                    Some(metrics_rate_limiter),
                )
                .await
                .context(UnableToStartMetricsServerSnafu)
            })
            .await;

        if let Some(tls_config) = tls_config {
            match tls_config.subject_name() {
                Some(subject_name) => {
                    tracing::info!("Endpoints secured with TLS using certificate: {subject_name}");
                }
                None => {
                    tracing::info!("Endpoints secured with TLS");
                }
            }
        }

        // Start Spicepod watcher
        let self_ref = Arc::clone(&self);
        let pods_watcher_future = self
            .start_runtime_task(PODS_WATCHER, None, async move {
                self_ref
                    .start_pods_watcher()
                    .await
                    .context(UnableToInitializePodsWatcherSnafu)
            })
            .await;

        // `None` cancellation token: the loop is aborted at shutdown.
        let maintenance_self = Arc::clone(&self);
        let cache_maintenance_future = self
            .start_runtime_task(
                CACHE_MAINTENANCE,
                None,
                maintenance_self.run_cache_maintenance(),
            )
            .await;

        // wait for all servers to shut down or if any of the servers fail to start
        if let Some(cluster_future) = maybe_cluster_future {
            return match tokio::try_join!(
                http_future,
                flight_future,
                metrics_future,
                pods_watcher_future,
                cache_maintenance_future,
                cluster_future,
                publisher_future,
                shutdown_signal_future,
                self.state_location_refusal()
            ) {
                Err(err) => Err(err),
                _ => Ok(()),
            };
        }

        match tokio::try_join!(
            http_future,
            flight_future,
            metrics_future,
            pods_watcher_future,
            cache_maintenance_future,
            publisher_future,
            shutdown_signal_future,
            self.state_location_refusal()
        ) {
            Err(err) => Err(err),
            _ => Ok(()),
        }
    }

    /// Fails when the startup check refuses `runtime.state.location`, which
    /// stops startup. Otherwise resolves once the check passes, or at shutdown.
    async fn state_location_refusal(&self) -> Result<()> {
        let Some(check) = &self.state_location_check else {
            return Ok(());
        };
        let shutdown = self.status.shutdown_token();
        tokio::select! {
            refused = check.finished() => match refused {
                Some(reason) => StateLocationRefusedSnafu { reason: reason.to_string() }.fail(),
                None => Ok(()),
            },
            () = shutdown.cancelled() => Ok(()),
        }
    }

    /// Updates all of the component statuses to `Initializing`.
    pub async fn set_components_initializing(self: Arc<Self>) {
        let Some(app) = self.read_app().await else {
            return;
        };

        let valid_datasets = Arc::clone(&self).get_valid_datasets(&app, LogErrors(false));
        for ds in &valid_datasets {
            self.status
                .update_dataset(&ds.name, ComponentStatus::Initializing);
        }

        if cfg!(feature = "models") {
            for embedding in &app.embeddings {
                self.status
                    .update_embedding(&embedding.name, ComponentStatus::Initializing);
            }

            for reranker in &app.rerankers {
                self.status
                    .update_reranker(&reranker.name, ComponentStatus::Initializing);
            }

            for model in &app.models {
                self.status
                    .update_model(&model.name, ComponentStatus::Initializing);
            }

            for tool in &app.tools {
                self.status
                    .update_tool(&tool.name, ComponentStatus::Initializing);
            }

            for catalog_name in default_catalog_names() {
                self.status
                    .update_tool_catalog(catalog_name, ComponentStatus::Initializing);
            }

            for model in &app.models {
                self.status
                    .update_model(&model.name, ComponentStatus::Initializing);
            }
        }

        let valid_catalogs = Arc::clone(&self).get_valid_catalogs(&app, LogErrors(false));
        for catalog in valid_catalogs {
            self.status
                .update_catalog(&catalog.name, ComponentStatus::Initializing);
        }

        let valid_views = Arc::clone(&self).get_valid_views(&app, LogErrors(false));
        for validated_view in valid_views {
            self.status
                .update_view(&validated_view.view.name, ComponentStatus::Initializing);
        }
    }

    /// Installs the `runtime.drasi` forwarders for the runtime's own tables.
    ///
    /// A misconfiguration disables forwarding with a loud warning rather than
    /// failing startup. These tables carry telemetry, and refusing to start the
    /// runtime because a downstream reaction engine was misconfigured trades a
    /// much larger outage for a smaller one.
    async fn init_drasi_forwarders(self: &Arc<Self>) {
        let Some(app) = self.read_app().await else {
            return;
        };
        let Some(spec) = app.runtime.drasi.as_ref() else {
            return;
        };

        if spec.forwarding == spicepod::drasi::DrasiForwarding::Disabled {
            tracing::debug!("'runtime.drasi' is present but disabled; not forwarding.");
            return;
        }

        if spec.tables.is_empty() {
            tracing::warn!(
                "'runtime.drasi' is configured but names no tables, so nothing is forwarded to Drasi. Add entries under 'runtime.drasi.tables'."
            );
            return;
        }

        match crate::drasi::internal::InternalForwarders::try_new(spec).await {
            Ok(forwarders) => {
                tracing::warn!(
                    "Drasi change forwarding (Alpha) is in preview and should not be used in production."
                );
                tracing::info!(
                    "Forwarding {} runtime table(s) to the Drasi source {}",
                    spec.tables.len(),
                    spec.source_id
                );
                self.df.set_drasi_forwarders(Arc::new(forwarders));
            }
            Err(e) => {
                tracing::warn!("Not forwarding runtime tables to Drasi: {e}");
            }
        }
    }

    /// Whether the initial component load is still running.
    ///
    /// While it is, what is registered is not yet what the loaded app describes,
    /// so a caller that reconciles a new app against the loaded one — the diff
    /// [`Runtime::apply_app`] performs — would treat components the load has not
    /// reached yet as already registered.
    #[must_use]
    pub fn initial_load_in_flight(&self) -> bool {
        self.initial_load.in_flight.load(Ordering::SeqCst)
    }

    /// Reports every `${ store:key }` reference the app cannot resolve, as one
    /// consolidated block, before any component is loaded.
    ///
    /// Runs at the start of the load rather than when the runtime is built,
    /// because the two are not the same moment for the stores the runtime owns
    /// rather than the spicepod: Cloud Connect registers its delivered-secrets
    /// store on the built runtime and fills it from the local cache, and a
    /// preflight that ran before that reported every delivered secret as
    /// missing while the components that referenced them went on to load
    /// perfectly well.
    ///
    /// Diagnostics only: it never changes whether or how components load, and
    /// it never logs secret values.
    async fn secrets_preflight(&self) {
        // A cluster executor resolves every reference over the scheduler RPC
        // store, one round trip each, and the scheduler has already checked
        // them — so checking here re-reports the scheduler's own findings at
        // the cost of a round trip per reference.
        if matches!(self.distributed, Some(DistributedNode::Executor { .. })) {
            return;
        }

        let Some(app) = self.app.read().await.clone() else {
            return;
        };
        // A snapshot rather than the read guard: a lookup can be a network
        // round trip, and holding the guard across it stalls a writer (and
        // risks the write-preferring deadlock `Secrets::snapshot` documents).
        let secrets = secrets::Secrets::snapshot(&self.secrets).await;
        runtime_secrets::preflight::run(&app, &secrets).await;
    }

    /// Will load all of the components of the Runtime, including `secret_stores`, `catalogs`, `datasets`, `models`, and `embeddings`.
    ///
    /// The future returned by this function will not resolve until all components have been loaded and marked as ready.
    /// This includes waiting for the first refresh of any accelerated tables to complete.
    pub async fn load_components(self: Arc<Self>) {
        self.secrets_preflight().await;

        // Object-store URL tables borrow credentials only from the Spicepod's datasets.
        self.df.set_url_table_datasets(Arc::new(
            crate::datafusion::url_table_datasets::RuntimeUrlTableDatasets::new(Arc::downgrade(
                &self,
            )),
        ));

        if let Some(app) = self.read_app().await {
            log_refused_components(&app, None);
        }

        let hold_ready_for_warmup = self.df.results_cache_warmup_holds_ready();
        if hold_ready_for_warmup {
            tracing::info!(
                "SQL results cache warmup will run after the first full or append refresh, so datasets stay not ready until warmup completes"
            );
            self.status.hold_dataset_ready();
        }

        Arc::clone(&self).set_components_initializing().await;

        Arc::clone(&self).start_extensions().await;

        // Installed before anything can write: the forwarders resolve a table's
        // key lazily from the constraints handed to them at write time, so they
        // do not need the runtime tables to exist yet — and installing them here
        // rather than alongside `task_history` keeps `runtime.drasi` working
        // when task history itself is disabled.
        self.init_drasi_forwarders().await;

        // Spawned before `load_embeddings`/`load_rerankers` so the table is registered as early as
        // possible: it depends only on the app config, not on embeddings/rerankers being loaded, and
        // other startup paths (tracing, `datasets_health_monitor`) start querying it immediately.
        let task_history = tokio::spawn({
            let self_clone = Arc::clone(&self);
            async move {
                if let Err(err) = self_clone.init_task_history().await {
                    tracing::warn!("Creating internal task history table: {err}");
                }
            }
        });

        // Must be loaded before datasets
        self.load_embeddings().await;
        self.load_rerankers().await;

        // A dataset whose writer changes (another instance took its shared
        // acceleration over, or this one did) reloads.
        if let Some(changes) = self.df.take_writer_role_changes() {
            tokio::spawn(Self::reload_on_writer_changes(
                Arc::downgrade(&self),
                changes,
            ));
        }

        // Spawn each remaining component load in its own task to run in parallel
        let datasets = tokio::spawn({
            let self_clone = Arc::clone(&self);
            async move {
                self_clone.load_datasets().await;
            }
        });

        let catalogs = tokio::spawn({
            let self_clone = Arc::clone(&self);
            async move {
                self_clone.load_catalogs().await;
            }
        });

        let models = tokio::spawn({
            let self_clone = Arc::clone(&self);

            // This cannot be done earlier since we must have a `Arc<Runtime>` to provide to factories.
            tools::factory::register_all_factories(Arc::clone(&self_clone)).await;

            async move {
                Arc::clone(&self_clone).load_models().await;

                #[cfg(feature = "models")]
                {
                    Arc::clone(&self_clone).load_workers().await;
                }
            }
        });

        let management_cfg = self
            .app
            .read()
            .await
            .as_ref()
            .and_then(|app| app.management.clone());
        if let Some(cfg) = management_cfg
            && let Err(err) = management::init_management(Arc::clone(&self), &cfg).await
        {
            tracing::error!("Failed to initialize management of the Spice runtime: {err}");
        }

        let ctx = &self.datafusion().ctx;
        ctx.register_udtf(
            udtfs::LIST_UDFS_UDTF_NAME,
            Arc::new(ListUDFTableFunc::new(Arc::clone(ctx))),
        );

        let components = vec![task_history, datasets, catalogs, models];

        // Signal that the load must be canceled if the runtime is shut down before the components are loaded.
        let cancel_loading = CancellationToken::new();

        // Wait for all components to load returning the first error
        // or canceling spawned tokio tasks if the runtime is shutting down
        let load_result = self
            .start_runtime_task(
                COMPONENTS_INITIAL_LOAD,
                Some(cancel_loading.clone()),
                async move {
                    let abort_handlers = components
                        .iter()
                        .map(JoinHandle::abort_handle)
                        .collect::<Vec<_>>();

                    tokio::select! {
                        load_result = try_join_all(components) => {
                            load_result.map(|_| ()).context(ComponentsInitializationFailedSnafu)
                        }
                        () = cancel_loading.cancelled() => {
                            for handle in abort_handlers {
                                handle.abort();
                            }
                            ComponentsInitializationCancelledSnafu.fail()
                        }
                    }
                },
            )
            .await;

        let load_outcome = load_result.await;

        // The initial load is over — completed, failed, or cancelled.
        self.initial_load.in_flight.store(false, Ordering::SeqCst);

        if let Err(err) = load_outcome {
            if !matches!(err, Error::ComponentsInitializationCancelled) {
                tracing::error!("Could not start the Spice runtime: {err}");
            }
            self.status.release_dataset_ready();
        } else {
            let status = self.status();
            if hold_ready_for_warmup {
                let app = self.read_app().await;
                self.df.spawn_results_cache_warmup(Arc::clone(&status), app);
            }

            // Create a background task to report once all components are marked as `Ready`
            tokio::spawn({
                async move {
                    loop {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

                        if status.is_shutdown() {
                            break;
                        }
                        if status.is_ready() {
                            if let Some(app) = self.read_app().await {
                                let valid_datasets =
                                    Arc::clone(&self).get_valid_datasets(&app, LogErrors(false));
                                let valid_catalogs =
                                    Arc::clone(&self).get_valid_catalogs(&app, LogErrors(false));
                                if valid_datasets.is_empty() && valid_catalogs.is_empty() {
                                    tracing::info!(
                                        "No datasets or catalogs were configured. If this is unexpected, check the Spicepod configuration."
                                    );
                                }
                            }
                            tracing::info!("All components are loaded. Spice runtime is ready!");
                            break;
                        }
                    }
                }
            });
        }
    }

    // Closes and deallocates all resources, including this runtime's accelerator engines.
    pub async fn shutdown(&self) {
        if self.status.is_shutdown() {
            return;
        }

        self.status.mark_shutdown();
        // The catalogs' datasets hold the runtime; nothing reloads them now.
        self.synthesized_datasets.write().clear();

        let shutdown_timeout: Duration = self.read_app().await.and_then(|app| {
            app.runtime.shutdown_timeout().unwrap_or_else(|err| {
                tracing::warn!("Invalid shutdown timeout: {err}. Using default: {RUNTIME_DEFAULT_SHUTDOWN_TIMEOUT:?}");
                Some(RUNTIME_DEFAULT_SHUTDOWN_TIMEOUT)
            })
        }).unwrap_or(RUNTIME_DEFAULT_SHUTDOWN_TIMEOUT);

        // Tell CDC sources to release their upstream resources NOW, before
        // the connection-drain phase below: a Postgres replication connection
        // holds a single-consumer slot, and releasing it at shutdown start
        // (instead of at process exit) lets a replacement instance attach
        // during a rolling deploy instead of retrying against "slot is
        // active".
        data_components::cdc::begin_shutdown();
        tracing::info!(
            "Shutdown initiated; waiting up to {shutdown_timeout:?} for connections to drain"
        );

        // Stop new Cayenne compaction-runtime passes as soon as shutdown begins.
        // In-flight passes remain counted and are drained below before the
        // dedicated compaction runtime itself can be dropped.
        if let Some(engine) = &self.df.accelerator_engine {
            engine.begin_shutdown();
        }

        let start_time = Instant::now();

        // Shutdown running components in phases so request-serving tasks drain
        // before query execution resources are cleaned up.
        let mut runtime_tasks = self.tasks.write().await;

        // Query-serving tasks, including HTTP and Flight, must drain before
        // DataFusion cleanup so in-flight queries still have access to their
        // execution resources during graceful shutdown. Metrics can stay up
        // until the end for health and observability during shutdown.
        let mut first_shutdown_group = Vec::new();
        let mut last_shutdown_group = Vec::new();

        for (name, handle) in runtime_tasks.drain() {
            match name.as_str() {
                METRICS_SERVER => last_shutdown_group.push((name, handle)),
                _ => first_shutdown_group.push((name, handle)),
            }
        }

        let shutdown_futures: Vec<_> = first_shutdown_group
            .into_iter()
            .filter_map(|(name, handle)| {
                if handle.is_finished() {
                    None
                } else {
                    tracing::debug!("Shutting down {name}");
                    Some(handle.cancel(shutdown_timeout))
                }
            })
            .collect();

        // A change-data-capture source records how far its accelerations were
        // advanced on its way out (`data_components::cdc::ShutdownDrainGuard`),
        // and those writes go into the accelerations DataFusion cleanup closes
        // below — so they have to land first, and they need the process to still
        // be here, which signalling alone does not guarantee: a source notices the
        // signal on its next poll, and this function otherwise finishes in
        // milliseconds. Waited on alongside the connection drain, under the same
        // timeout: a source that cannot finish in it costs a rebuild on the next
        // start, never a hung shutdown.
        //
        // Snapshot writer leases are resigned alongside, so a replacement instance
        // need not wait for them to lapse.
        let (unfinished_sources, _, leases_released) = tokio::join!(
            data_components::cdc::drain_shutdown(shutdown_timeout),
            join_all(shutdown_futures),
            tokio::time::timeout(shutdown_timeout, self.df.resign_snapshot_writer_leases()),
        );
        if leases_released.is_err() {
            tracing::warn!(
                "Shutdown waited {shutdown_timeout:?} to release snapshot writer leases and gave up; another instance takes over those datasets' snapshots only after the leases lapse"
            );
        }
        if unfinished_sources > 0 {
            tracing::warn!(
                "Shutdown waited {shutdown_timeout:?} for {unfinished_sources} change-data-capture source(s) to record how far their accelerations were advanced, and gave up; each dataset on those sources will be rebuilt from its source on the next start rather than resumed"
            );
        }

        // Clean up DataFusion first as there could be datasets loading and accessing registries below.
        self.df.shutdown().await;

        if let Some(engine) = &self.df.accelerator_engine {
            let in_flight = engine.in_flight_tasks();
            if in_flight > 0 {
                let compaction_timeout = CAYENNE_COMPACTION_SHUTDOWN_TIMEOUT;
                tracing::debug!(
                    in_flight,
                    ?compaction_timeout,
                    "Waiting for in-flight Cayenne compaction passes before dropping compaction runtime"
                );
                let outcome = engine.drain(compaction_timeout).await;
                if !outcome.drained {
                    tracing::warn!(
                        remaining = outcome.remaining,
                        ?compaction_timeout,
                        "Timed out waiting for Cayenne compaction passes during shutdown"
                    );
                }
            }
        }

        // Every acceleration has closed and its pending work (a write's deferred
        // deletes, a compaction) has landed under this instance's writer
        // leases, so writing of shared accelerations is handed to the other
        // instances now, each at a commit boundary: they resume ingesting at
        // their next renewal instead of after a lease lapses. Handing over
        // earlier would leave that work refused by the write gate and lost
        // when the process exits.
        if let Some(allowed) = hand_over_within(
            start_time,
            shutdown_timeout,
            self.accelerator_engine_registry.release_writer_leases(),
        )
        .await
        {
            tracing::warn!(
                "Shutdown gave up handing writing of shared accelerations to other instances after {allowed:?}, what remained of its {shutdown_timeout:?} wait once its accelerations had closed; the other instances take those datasets over only once their writer leases lapse"
            );
        }

        // `dataconnector`, `catalogconnector`, and `document_parse` hold only
        // stateless factories (see the comments atop their `register_all()`)
        // — clearing them here would strip connectors/parsers out from
        // under every other `Runtime` in this process, so shutdown skips them.
        self.accelerator_engine_registry.unregister_all().await;
        tools::factory::unregister_all_factories(self).await;

        // Measure elapsed time since shutdown started and calculate remaining time within the configured timeout. Remaining shutdown
        // group includes only Metrics endpoints.
        let elapsed = start_time.elapsed();
        let remaining_timeout = shutdown_timeout.saturating_sub(elapsed);

        // Shutdown Metrics server last
        let shutdown_futures: Vec<_> = last_shutdown_group
            .into_iter()
            .map(|(name, handle)| {
                tracing::debug!("Shutting down {name}");
                handle.cancel(remaining_timeout)
            })
            .collect();

        join_all(shutdown_futures).await;

        tracing::debug!("Shutdown completed");
    }

    /// Spawns and registers a runtime task on the current `Tokio` runtime with optional
    /// cancellation support.
    pub(crate) async fn start_runtime_task<F>(
        self: &Arc<Self>,
        component_name: &str,
        cancellation_token: Option<CancellationToken>,
        task_fn: F,
    ) -> impl Future<Output = Result<(), Error>> + use<F>
    where
        F: Future<Output = Result<(), Error>> + Send + 'static,
    {
        self.start_runtime_task_on(component_name, None, cancellation_token, task_fn)
            .await
    }

    /// Spawns and registers a runtime task on `runtime` (or the current `Tokio` runtime
    /// when `None`) with optional cancellation support.
    pub(crate) async fn start_runtime_task_on<F>(
        self: &Arc<Self>,
        component_name: &str,
        runtime: Option<&Handle>,
        cancellation_token: Option<CancellationToken>,
        task_fn: F,
    ) -> impl Future<Output = Result<(), Error>> + use<F>
    where
        F: Future<Output = Result<(), Error>> + Send + 'static,
    {
        let current;
        let target = if let Some(handle) = runtime {
            handle
        } else {
            current = Handle::current();
            &current
        };
        let (future, handle) =
            spawn_cancellable_task_on(target, cancellation_token, task_fn, |err| {
                Error::FailedToExecuteTask { source: err }
            });

        self.tasks
            .write()
            .await
            .insert(component_name.to_string(), handle);

        future
    }

    /// List all tools available in the runtime, either within a catalog or standalone.
    ///
    /// Tools from default catalogs are also loaded individually, so the default catalogs must be ignored.
    ///
    /// For tools from catalog, the name is prefixed with the catalog name. e.g. `catalog_name/tool_name`.
    pub fn list_all_tools(self: &Arc<Self>) -> impl Stream<Item = Arc<dyn SpiceModelTool>> {
        let default_catalogs = default_available_catalogs(self);
        let stream_self = Arc::clone(self);
        stream! {
            let tool_lock = stream_self.tools.read().await;
            let default_catalog_names = default_catalogs
                .iter()
                .map(|c| c.name())
                .collect::<HashSet<_>>();
            for (name, tooling) in tool_lock.iter() {
                match tooling {
                    Tooling::Tool(tool) | Tooling::FunctionTool(tool) => {
                        yield Arc::clone(tool);
                    }
                    Tooling::Catalog { tools: catalog, .. } => {
                        // Do not list tools from default catalogs. They are already listed individually as tools.
                        if default_catalog_names.contains(&name.as_str()) {
                            continue;
                        }
                        let all = catalog.all().await;
                        for tool in all {
                            yield with_name(&tool, encode_tool_name(catalog.name(), &tool.name()).as_str());
                        }
                    }
                }
            }
        }
    }

    pub async fn get_tool(self: &Arc<Self>, tool_name: &str) -> Option<Arc<dyn SpiceModelTool>> {
        let tools = self.tools.read().await;
        if let Some((catalog_name, name)) = decode_tool_name(tool_name)
            && let Some(Tooling::Catalog { tools: catalog, .. }) = tools.get(&catalog_name)
            && let Some(tool) = catalog.get(&name).await
        {
            // Under the name it is listed as, as `list_all_tools` returns it, so the tool is
            // named the same in its errors and `task_history` whichever path called it.
            return Some(with_name(
                &tool,
                encode_tool_name(&catalog_name, &name).as_str(),
            ));
        }
        // Fall back to a direct (non-catalog) lookup — covers top-level tools
        // whose names legitimately contain the `__` catalog separator.
        let Some(Tooling::Tool(tool) | Tooling::FunctionTool(tool)) = tools.get(tool_name) else {
            return None;
        };
        Some(Arc::clone(tool))
    }
}

// The accelerator data directory is named by `data-accelerator-api`, so an engine
// below `runtime` can resolve it; re-exported here for path compatibility.
pub use data_accelerator_api::spice_data_base_path;

pub(crate) fn make_spice_data_sub_directory(directory: &[String]) -> Result<PathBuf> {
    let mut base_folder = PathBuf::from(spice_data_base_path());
    base_folder.extend(directory);
    std::fs::create_dir_all(base_folder.clone()).context(UnableToCreateDirectorySnafu)?;
    Ok(base_folder)
}

impl From<http_server::Error> for Error {
    fn from(err: http_server::Error) -> Self {
        Error::UnableToStartHttpServer { source: err }
    }
}

impl From<runtime_acceleration::AccelerationParseError> for Error {
    fn from(err: runtime_acceleration::AccelerationParseError) -> Self {
        Error::InvalidAccelerationConfiguration {
            source: Box::new(err),
        }
    }
}

/// Log each component a Spicepod dependency declared but may not load because
/// `spicepod.yaml` does not trust it to run programs on the host. Each is
/// logged once: `previous` is the app already loaded, whose refusals were
/// logged when it loaded.
pub(crate) fn log_refused_components(app: &App, previous: Option<&App>) {
    for refused in &app.refused_components {
        if previous.is_some_and(|previous| previous.refused_components.contains(refused)) {
            continue;
        }
        tracing::error!("{}", refused.message());
    }
}

/// Hands writing of shared accelerations to other instances (`hand_over`),
/// giving it only what remains of `shutdown_timeout` since `start`. Returns how
/// long the hand-over was allowed if it did not finish in it.
async fn hand_over_within(
    start: Instant,
    shutdown_timeout: Duration,
    hand_over: impl Future<Output = ()>,
) -> Option<Duration> {
    let allowed = shutdown_timeout.saturating_sub(start.elapsed());
    let gave_up = tokio::time::timeout(allowed, hand_over).await.is_err();
    gave_up.then_some(allowed)
}

#[cfg(test)]
mod shutdown_budget_tests {
    use super::hand_over_within;
    use std::time::Duration;
    use tokio::time::Instant;

    const TIMEOUT: Duration = Duration::from_secs(30);

    /// Spends `drain_for` on the rest of shutdown, then runs a hand-over that
    /// never finishes, and returns the hand-over's reported allowance and the
    /// shutdown's total time.
    async fn run(drain_for: Duration) -> (Option<Duration>, Duration) {
        let start = Instant::now();
        tokio::time::sleep(drain_for).await;
        let allowed = hand_over_within(start, TIMEOUT, std::future::pending()).await;
        (allowed, start.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn the_hand_over_gets_what_the_drain_left() {
        let (allowed, total) = run(Duration::from_secs(10)).await;
        assert_eq!(allowed, Some(Duration::from_secs(20)));
        assert_eq!(total, TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_drain_that_spends_the_budget_leaves_the_hand_over_none() {
        let (allowed, total) = run(TIMEOUT).await;
        assert_eq!(allowed, Some(Duration::ZERO));
        assert_eq!(total, TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_drain_over_budget_leaves_the_hand_over_none() {
        let (allowed, total) = run(TIMEOUT + Duration::from_secs(5)).await;
        assert_eq!(allowed, Some(Duration::ZERO));
        assert_eq!(total, TIMEOUT + Duration::from_secs(5));
    }

    /// A hand-over that finishes at once still runs when the drain spent the
    /// whole budget, and reports no give-up.
    #[tokio::test(start_paused = true)]
    async fn a_ready_hand_over_finishes_after_a_spent_budget() {
        let start = Instant::now();
        tokio::time::sleep(TIMEOUT).await;
        let allowed = hand_over_within(start, TIMEOUT, async {}).await;
        assert_eq!(allowed, None);
    }
}

#[cfg(test)]
mod http_runtime_tests {
    use super::*;
    use async_trait::async_trait;
    use axum::{Router, routing::get};
    use std::sync::{Condvar, Mutex as StdMutex};
    use tokio::sync::oneshot;

    struct HealthTestHttpApi {
        bound_tx: StdMutex<Option<oneshot::Sender<(SocketAddr, tokio::runtime::Id)>>>,
    }

    #[async_trait]
    impl http_server::HttpApi for HealthTestHttpApi {
        async fn serve(
            &self,
            _rt: Arc<Runtime>,
            options: http_server::HttpServeOptions,
        ) -> http_server::Result<()> {
            let listener = tokio::net::TcpListener::bind(options.bind_address)
                .await
                .map_err(|source| http_server::Error::UnableToBindServerToPort { source })?;
            let addr = listener
                .local_addr()
                .map_err(|source| http_server::Error::UnableToStartHttpServer { source })?;
            if let Some(tx) = self.bound_tx.lock().expect("lock bound_tx").take() {
                let _ = tx.send((addr, Handle::current().id()));
            }
            let shutdown = options.shutdown_signal.unwrap_or_default();
            let app = Router::new().route("/health", get(|| async { "ok\n" }));
            axum::serve(listener, app)
                .with_graceful_shutdown(async move { shutdown.cancelled().await })
                .await
                .map_err(|source| http_server::Error::UnableToStartHttpServer { source })
        }
    }

    struct StuckTestHttpApi {
        started_tx: StdMutex<Option<oneshot::Sender<tokio::runtime::Id>>>,
        dropped_tx: StdMutex<Option<oneshot::Sender<()>>>,
    }

    #[async_trait]
    impl http_server::HttpApi for StuckTestHttpApi {
        async fn serve(
            &self,
            _rt: Arc<Runtime>,
            _options: http_server::HttpServeOptions,
        ) -> http_server::Result<()> {
            struct DropSignal(Option<oneshot::Sender<()>>);
            impl Drop for DropSignal {
                fn drop(&mut self) {
                    if let Some(tx) = self.0.take() {
                        let _ = tx.send(());
                    }
                }
            }

            let dropped = self.dropped_tx.lock().expect("lock dropped_tx").take();
            let _guard = DropSignal(dropped);
            if let Some(tx) = self.started_tx.lock().expect("lock started_tx").take() {
                let _ = tx.send(Handle::current().id());
            }
            // Ignore graceful cancellation so forced shutdown must abort this task.
            std::future::pending::<()>().await;
            Ok(())
        }
    }

    /// Regression test exercising `Runtime::set_http_runtime` and `Runtime::start_servers`:
    /// `/health` must answer promptly even while every worker thread of the primary `Tokio`
    /// runtime is synchronously pinned until the probe completes.
    #[test]
    fn start_servers_keeps_health_responsive_when_primary_runtime_is_blocked() {
        let primary_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build primary runtime");
        let http_rt = runtime_async::ManagedTokioRuntime::builder()
            .with_thread_name("test-http-worker")
            .with_worker_threads(2)
            .build()
            .expect("build dedicated http runtime");
        let expected_http_rt_id = http_rt.handle().id();

        let (bound_tx, bound_rx) = oneshot::channel();
        let http_api = Arc::new(HealthTestHttpApi {
            bound_tx: StdMutex::new(Some(bound_tx)),
        });

        let rt = primary_rt.block_on(async {
            let rt = Arc::new(Runtime::builder().with_http_api(http_api).build().await);
            rt.set_http_runtime(http_rt.handle().clone());
            rt
        });

        let config = Config::new()
            .with_http_bind_address("127.0.0.1:0".parse().expect("valid addr"))
            .with_flight_bind_address("127.0.0.1:0".parse().expect("valid addr"));
        let servers_rt = Arc::clone(&rt);
        let servers_task = primary_rt.spawn(async move {
            let _ = servers_rt
                .start_servers(config, None, auth::EndpointAuth::no_auth())
                .await;
        });

        let (addr, observed_rt_id) = primary_rt
            .block_on(async { tokio::time::timeout(Duration::from_secs(5), bound_rx).await })
            .expect("HTTP server bound in time")
            .expect("HTTP server sent bound address");
        assert_eq!(
            observed_rt_id, expected_http_rt_id,
            "HTTP server must run on the dedicated http_runtime"
        );

        // Pin every worker thread of `primary_rt` until `release` is set (bounded by a
        // safety timeout so a regression never hangs the test runner).
        let entered = Arc::new((StdMutex::new(0usize), Condvar::new()));
        let release = Arc::new((StdMutex::new(false), Condvar::new()));
        let mut blockers = Vec::new();
        for _ in 0..2 {
            let entered_c = Arc::clone(&entered);
            let release_c = Arc::clone(&release);
            blockers.push(primary_rt.spawn(async move {
                {
                    let (lock, cvar) = &*entered_c;
                    let mut count = lock.lock().expect("lock entered");
                    *count += 1;
                    cvar.notify_all();
                }
                let (lock, cvar) = &*release_c;
                let guard = lock.lock().expect("lock release");
                let _ = cvar.wait_timeout_while(guard, Duration::from_secs(5), |done| !*done);
            }));
        }

        {
            let (lock, cvar) = &*entered;
            let guard = lock.lock().expect("lock entered wait");
            let (guard, timeout_res) = cvar
                .wait_timeout_while(guard, Duration::from_secs(5), |count| *count < 2)
                .expect("wait for primary workers to pin");
            assert!(
                !timeout_res.timed_out() && *guard == 2,
                "both primary workers must be pinned before probing"
            );
        }

        // Probe `/health` while every worker of `primary_rt` is synchronously pinned.
        let probe_start = std::time::Instant::now();
        let probe_result = (|| -> std::io::Result<String> {
            let mut stream =
                std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
            stream.set_read_timeout(Some(Duration::from_millis(500)))?;
            std::io::Write::write_all(
                &mut stream,
                b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
            )?;
            let mut resp = String::new();
            std::io::Read::read_to_string(&mut stream, &mut resp)?;
            Ok(resp)
        })();
        let elapsed = probe_start.elapsed();

        // Always release the pinned primary workers before asserting.
        {
            let (lock, cvar) = &*release;
            let mut done = lock.lock().expect("lock release");
            *done = true;
            cvar.notify_all();
        }
        for blocker in blockers {
            primary_rt
                .block_on(async { tokio::time::timeout(Duration::from_secs(5), blocker).await })
                .expect("blocker joined in time")
                .expect("blocker did not panic");
        }

        let resp = probe_result.expect("/health must answer while primary runtime is pinned");
        assert!(
            resp.starts_with("HTTP/1.1 200 OK") && resp.ends_with("ok\n"),
            "unexpected /health response: {resp:?}"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "/health stalled for {elapsed:?} while primary runtime was blocked"
        );

        primary_rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), rt.shutdown())
                .await
                .expect("runtime shut down in time");
        });
        servers_task.abort();
    }

    /// Regression test: forced shutdown after timeout must abort a stuck HTTP server task
    /// running on the dedicated `http_runtime` rather than detaching it.
    #[test]
    fn start_servers_forced_shutdown_aborts_stuck_http_task_on_dedicated_runtime() {
        let primary_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build primary runtime");
        let http_rt = runtime_async::ManagedTokioRuntime::builder()
            .with_thread_name("test-http-worker-abort")
            .with_worker_threads(1)
            .build()
            .expect("build dedicated http runtime");
        let expected_http_rt_id = http_rt.handle().id();

        let (started_tx, started_rx) = oneshot::channel();
        let (dropped_tx, dropped_rx) = oneshot::channel();
        let http_api = Arc::new(StuckTestHttpApi {
            started_tx: StdMutex::new(Some(started_tx)),
            dropped_tx: StdMutex::new(Some(dropped_tx)),
        });

        let rt = primary_rt.block_on(async {
            let rt = Arc::new(Runtime::builder().with_http_api(http_api).build().await);
            rt.set_http_runtime(http_rt.handle().clone());
            rt
        });

        let config = Config::new()
            .with_http_bind_address("127.0.0.1:0".parse().expect("valid addr"))
            .with_flight_bind_address("127.0.0.1:0".parse().expect("valid addr"));
        let servers_rt = Arc::clone(&rt);
        let servers_task = primary_rt.spawn(async move {
            let _ = servers_rt
                .start_servers(config, None, auth::EndpointAuth::no_auth())
                .await;
        });

        let observed_rt_id = primary_rt
            .block_on(async { tokio::time::timeout(Duration::from_secs(5), started_rx).await })
            .expect("stuck HTTP server started in time")
            .expect("started signal received");
        assert_eq!(observed_rt_id, expected_http_rt_id);

        // Cancel the registered HTTP_SERVER task with a short grace timeout and verify
        // the server future on `http_rt` is actually dropped rather than detached.
        // Wait for `start_runtime_task_on` to insert the handle into `rt.tasks`, because
        // `StuckTestHttpApi::serve` can run on `http_rt` before the primary runtime finishes
        // recording the handle.
        primary_rt.block_on(async {
            let http_task = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let Some(task) = rt.tasks.write().await.remove(HTTP_SERVER) {
                        return task;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("HTTP_SERVER task registered in time");
            http_task.cancel(Duration::from_millis(50)).await;

            tokio::time::timeout(Duration::from_secs(2), dropped_rx)
                .await
                .expect("forced shutdown aborted stuck HTTP task on dedicated runtime")
                .expect("drop signal received");

            tokio::time::timeout(Duration::from_secs(5), rt.shutdown())
                .await
                .expect("runtime shut down in time");
        });
        servers_task.abort();
    }
}
