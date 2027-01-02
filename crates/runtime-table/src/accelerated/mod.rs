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

use runtime_component::ClusterRole;
use spice_table::{LayerWalk, SpiceTable, TableLayer};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::federated::FederatedTable;
use ::cache::Caching;
use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use async_trait::async_trait;
use data_accelerator_api::{BootstrapStatus, get_primary_keys_from_constraints};
use data_components::cdc::ChangesStream;
use data_connector_api::accelerated::{
    AcceleratorSetup, RefreshRequestError, RefreshRequester, RegisteredAcceleratedTable,
    TableGoneSnafu,
};
use data_connector_api::write_back::WriteBackDeliverer;
use datafusion::catalog::Session;
use datafusion::common::TableReference;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::{datasource::TableProvider, logical_expr::Expr};
use opentelemetry::KeyValue;
use refresh::RefreshOverrides;
use runtime_acceleration::acceleration::StaleIfError;
use runtime_acceleration::dataset_checkpoint::DatasetCheckpointer;
use runtime_component::dataset::acceleration::{RefreshMode, RefreshOnStartup, ZeroResultsAction};
use runtime_component::dataset::{ReadyState, TimeFormat};
use runtime_datafusion::error::{SpiceExternalError, format_datafusion_error};
use runtime_datafusion::execution_plan::fallback_on_zero_results::{
    FallbackAsyncTableProvider, FallbackKeepFilters,
};
use runtime_datafusion::execution_plan::{
    TableScanParams, fallback_on_zero_results::FallbackOnZeroResultsScanExec,
    schema_cast::SchemaCastScanExec, wrap_with_filter,
};
use runtime_datafusion::is_spice_internal_dataset;
use runtime_status as status;
use runtime_udfs_api::deny_spice_specific_functions;

use datafusion::catalog::{ScanArgs, ScanResult};
use runtime_metrics::acceleration as metrics;
use snafu::prelude::*;
use spicepod::metric::Metrics;
use synchronized_table::SynchronizedTable;
use tokio::runtime::Handle;
use tokio::sync::{RwLock, Semaphore, mpsc};
use tokio::task::JoinHandle;
use util::tracers::SpacedTracer;
use util::warn_spaced;

pub mod caching;
pub mod caching_eviction;
#[cfg(test)]
mod caching_scan_tests;
pub mod checkpoint_primary_key;
pub mod fallback_retention;
pub use fallback_retention::{
    Error as FallbackRetentionKeepError, FallbackRetentionKeep, ensure_no_fallible_implicit_cast,
};
pub(crate) mod exact_string_time;
pub mod federation;
pub(crate) mod index_rebuild;
pub mod partition_scope;
pub mod refresh;
pub mod refresh_completion;
pub mod refresh_task;
pub mod refresh_task_runner;
pub mod retention;
pub(crate) mod sink;
pub mod snapshots;
pub(crate) mod source_stall;
pub(crate) mod superseded;
pub mod synchronized_table;
pub mod timestamp_metrics_utils;
pub mod write;
pub mod write_back_worker;

pub(crate) use write::WriteMode;

pub use partition_scope::PartitionScope;
pub use refresh_completion::{
    RefreshCompletion, RefreshCompletionOutcome, RefreshCompletionWaiter, RefreshRequestId,
};
pub use refresh_task_runner::RefreshTaskRunner;
pub use snapshots::SnapshotCreationConfig;

/// The `federated_source` of an accelerated view, whose status is reported as a
/// view's even before its plan is built.
pub const VIEW_FEDERATED_SOURCE: &str = "view";

/// The kind of component an acceleration serves, which decides where its status is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ComponentKind {
    Dataset,
    View,
}

impl ComponentKind {
    fn of_source(federated_source: &str) -> Self {
        if federated_source == VIEW_FEDERATED_SOURCE {
            Self::View
        } else {
            Self::Dataset
        }
    }

    fn update_status(
        self,
        runtime_status: &status::RuntimeStatus,
        name: &TableReference,
        component_status: status::ComponentStatus,
    ) {
        match self {
            Self::Dataset => runtime_status.update_dataset(name, component_status),
            Self::View => runtime_status.update_view(name, component_status),
        }
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Failed to fetch data from the data connector: {}. Ensure the dataset source path and connector configuration are valid, and try again.",
        format_datafusion_error(source)
    ))]
    UnableToGetDataFromConnector { source: DataFusionError },

    #[snafu(display(
        "Failed to refresh dataset from the data connector: {}. Verify the dataset configuration and data connector status, and try again.",
        format_datafusion_error(source)
    ))]
    FailedToRefreshDataset { source: DataFusionError },

    /// The parent committed, but an index or synchronized copy failed.
    #[snafu(display("{source}"))]
    RefreshFailedAfterCommit { source: Box<Error> },

    /// A refresh the dataset's own configuration refused to apply. The message is the
    /// complete cause, with its fix and docs link, so it is shown without the generic
    /// data-connector advice `FailedToRefreshDataset` adds.
    #[snafu(display("{message}"))]
    RefreshNotApplied { message: String },

    /// `refresh_mode: snapshot`: no snapshot of the dataset is published at the location.
    #[snafu(display(
        "No snapshot of the dataset is published at '{location}'. Ensure the location is correct and that a dataset with `acceleration.snapshots` enabled has published one. See: https://spiceai.org/docs/features/data-acceleration/snapshots"
    ))]
    SnapshotNotPublished { location: String },

    /// `refresh_mode: snapshot`: the published snapshot is older than the loaded one and
    /// is refused.
    #[snafu(display(
        "The snapshot published at '{location}' (id {published_id}) is older than the loaded snapshot (id {loaded_id}), so it was not loaded. Publish a newer snapshot. See: https://spiceai.org/docs/features/data-acceleration/snapshots"
    ))]
    SnapshotOlderThanLoaded {
        location: String,
        published_id: u64,
        loaded_id: u64,
    },

    /// `refresh_mode: snapshot`: a newer snapshot is published but could not be loaded.
    #[snafu(display(
        "The snapshot published at '{location}' (id {published_id}) could not be loaded, so it is tried again at the next poll. Cause: {cause}. See: https://spiceai.org/docs/features/data-acceleration/snapshots"
    ))]
    SnapshotDownloadFailed {
        location: String,
        published_id: u64,
        cause: String,
    },

    #[snafu(display(
        "Failed to scan the dataset from the data connector: {}. Ensure the dataset configuration is valid, and try again.",
        format_datafusion_error(source)
    ))]
    UnableToScanTableProvider { source: DataFusionError },

    #[snafu(display(
        "Failed to apply data update to the accelerated dataset: {}. Ensure the dataset schema is compatible, and try again.",
        format_datafusion_error(source)
    ))]
    UnableToCreateMemTableFromUpdate { source: DataFusionError },

    #[snafu(display(
        "Failed to refresh dataset {dataset_name}: refresh worker panicked. {message}"
    ))]
    RefreshWorkerPanicked {
        dataset_name: String,
        message: String,
    },

    #[snafu(display(
        "Failed to trigger dataset refresh: the refresh worker is no longer running. {source}"
    ))]
    FailedToTriggerRefresh {
        source: tokio::sync::mpsc::error::SendError<Option<RefreshOverrides>>,
    },

    #[snafu(display(
        "Manual refresh is not supported for `append` mode. Only `full` refresh mode supports manual refreshes."
    ))]
    ManualRefreshIsNotSupported {},

    #[snafu(display("{}", replica_refresh_message(writer.as_deref(), own_instance)))]
    RefreshOnReplica {
        writer: Option<Arc<str>>,
        own_instance: String,
    },

    #[snafu(display(
        "Failed to refresh dataset {dataset_name}: a refresh cannot run in refresh_mode '{mode}'. Valid modes are 'full' or 'append'."
    ))]
    RefreshModeCannotRun {
        dataset_name: String,
        mode: &'static str,
    },

    #[snafu(display("{source}"))]
    InvalidRefreshOverrides {
        source: refresh::InvalidRefreshOverrides,
    },

    #[snafu(display(
        "Failed to reload the partitions this executor serves: the dataset's change stream has stopped."
    ))]
    ReloadWorkerStopped {},

    #[snafu(display(
        "A refresh must be triggered on the dataset '{parent_dataset}', which will propagate to this table."
    ))]
    RefreshNotSupportedForChildTable { parent_dataset: TableReference },

    #[snafu(display(
        "Failed to find latest timestamp in accelerated table: {}. Is the 'time_column' parameter correct?",
        format_datafusion_error(source)
    ))]
    FailedToQueryLatestTimestamp { source: DataFusionError },

    #[snafu(display("{reason}"))]
    FailedToFindLatestTimestamp { reason: String },

    #[snafu(display("Failed to filter update data for the accelerated dataset: {source}"))]
    FailedToFilterUpdates { source: ArrowError },

    #[snafu(display(
        "Failed to write data into the accelerated dataset: {}",
        format_datafusion_error(source)
    ))]
    FailedToWriteData { source: DataFusionError },

    #[snafu(display("{}", status::read_replica_refresh_message(dataset, recorded_address)))]
    RefreshOnReadReplica {
        dataset: String,
        recorded_address: Arc<str>,
    },

    #[snafu(display(
        "The accelerated table does not support delete operations. Use a different acceleration engine which supports delete operations. For details, visit: https://spiceai.org/docs/components/data-accelerators"
    ))]
    AcceleratedTableDoesntSupportDelete {},

    #[snafu(display(
        "Expected the schema to have field '{field_name}', but it did not. Spice found the schema: {schema} Is the primary key configuration correct?"
    ))]
    PrimaryKeyExpectedSchemaToHaveField {
        field_name: String,
        schema: SchemaRef,
    },

    #[snafu(display(
        "Expected the field in schema '{field_name}' to have type '{expected_data_type}', but it did not. Spice found the schema: {schema} Is the primary key configuration correct?"
    ))]
    PrimaryKeyArrayDataTypeMismatch {
        field_name: String,
        expected_data_type: String,
        schema: SchemaRef,
    },

    #[snafu(display(
        "The type of the primary key '{data_type}' is not yet supported for change deletion. Use a different primary key or change the data type."
    ))]
    PrimaryKeyTypeNotYetSupported { data_type: String },

    #[snafu(display(
        "Primary key column '{field_name}' contains a NULL value in a CDC change record. NULL primary keys cannot be used for delete or upsert operations."
    ))]
    PrimaryKeyNullValue { field_name: String },

    #[snafu(display("Invalid time column format: {source}"))]
    InvalidTimeColumnTimeFormat { source: refresh::Error },

    #[snafu(display("Failed to start dataset refresh: the refresh task was already started."))]
    RefreshTaskAlreadyStarted {},

    #[snafu(display("Failed to construct data for the accelerated dataset: {source}"))]
    FailedToBuildRecordBatch { source: ArrowError },

    #[snafu(display("Failed to process upsert batch for dataset {dataset_name}: {reason}"))]
    InvalidUpsertPrimaryKeys {
        dataset_name: String,
        reason: String,
    },

    #[snafu(display("No primary keys defined for dataset {dataset_name}"))]
    NoPrimaryKeysDefined { dataset_name: String },

    #[snafu(display(
        "Failed to rebuild the search index of dataset '{dataset_name}' from its acceleration, so the dataset is not loaded rather than answering searches from an incomplete index. Retrying. For details, visit: https://spiceai.org/docs/features/search/full-text-search. Cause: {}",
        format_datafusion_error(source)
    ))]
    FailedToRebuildIndex {
        dataset_name: String,
        source: DataFusionError,
    },

    #[snafu(display(
        "Failed to rebuild the search index of dataset '{dataset_name}' from the committed acceleration, so `text_search` and `/v1/search` on this replica still miss rows the table holds. Retrying. For details, visit: https://spiceai.org/docs/features/search/full-text-search. Cause: {}",
        format_datafusion_error(source)
    ))]
    FailedToFollowReplicaIndex {
        dataset_name: String,
        source: DataFusionError,
    },

    #[snafu(transparent)]
    PkFilterExpr {
        source: data_components::pk_filter_expr::Error,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Snafu)]
pub enum AcceleratedTableBuilderError {
    #[snafu(display(
        "A changes stream is required when `refresh_mode` is set to `changes`. For details, visit: https://spiceai.org/docs/features/cdc"
    ))]
    ExpectedChangesStream,

    #[snafu(display(
        "An append stream is required when `refresh_mode` is set to `append` without a `time_column`. For details, visit: https://spiceai.org/docs/components/data-accelerators/data-refresh#append"
    ))]
    AppendStreamRequired,

    #[snafu(display(
        "Append mode requires either `time_column` or `primary_key` to be specified in the dataset configuration. For details, visit: https://spiceai.org/docs/components/data-accelerators/data-refresh#append"
    ))]
    NeitherTimeColumnNorPrimaryKey,

    #[snafu(display(
        "A synchronized accelerated table requires full or caching refresh mode. Set `refresh_mode` to 'full' or 'caching', and try again."
    ))]
    SynchronizedAcceleratedTableRequiresFullOrCachingRefresh,

    #[snafu(display(
        "Refresh mode must be set to `changes` to use a changes stream. For details, visit: https://spiceai.org/docs/features/cdc"
    ))]
    ExpectedChangesModeForChangesStream,

    #[snafu(display(
        "Refresh mode must be set to `append` to use an append stream. For details, visit: https://spiceai.org/docs/components/data-accelerators/data-refresh#append"
    ))]
    ExpectedAppendModeForAppendStream,

    #[snafu(transparent)]
    AcceleratedTableError { source: Error },

    /// Raised after the builder started producers or accepted writes.
    #[snafu(display("{source}"))]
    FailedAfterStart { source: Error },

    #[snafu(display(
        "Failed to accelerate dataset {dataset_name}: durable write-back delivers each committed row to the source keyed on the primary key, and only a single-column key can be delivered on, but this dataset's accelerator resolved a {pk_columns}-column key. Declare a single-column 'acceleration.primary_key', or use a different 'acceleration.write_mode'. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    DurableWriteBackUndeliverableKey {
        dataset_name: String,
        pk_columns: usize,
    },

    #[snafu(display(
        "Failed to accelerate dataset {dataset_name}: durable write-back marks and delivers each committed row keyed on '{resolved}', the primary key this dataset's accelerator resolved, but its source connector was configured to upsert on '{declared}'. Delivering on a different column would write a second row at the source instead of updating the one that was marked. Set 'acceleration.primary_key' to '{resolved}', or recreate the acceleration so it resolves the declared key. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
    ))]
    DurableWriteBackKeyMismatch {
        dataset_name: String,
        resolved: String,
        declared: String,
    },
}

pub type AcceleratedTableBuilderResult<T> = std::result::Result<T, AcceleratedTableBuilderError>;

impl AcceleratedTableBuilderError {
    /// Whether the search indexes could not be filled from the acceleration. Nothing was
    /// started, and another build fills fresh ones.
    #[must_use]
    pub fn is_index_rebuild_failure(&self) -> bool {
        matches!(
            self,
            Self::AcceleratedTableError {
                source: Error::FailedToRebuildIndex { .. }
            }
        )
    }

    /// Whether [`Builder::build`] may have started producers or accepted writes
    /// before failing. A rejected setting fails before anything starts.
    #[must_use]
    pub fn may_have_started_ingestion(&self) -> bool {
        matches!(self, Self::FailedAfterStart { .. })
    }
}

/// Whether the local full-text index of a table can answer searches once it is filled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum FullTextIndex {
    /// It can, or the table has none.
    #[default]
    Attached,
    /// See [`Builder::full_text_per_instance`].
    PerInstance,
    /// See [`Builder::full_text_awaits_source`].
    AwaitsSource,
}

/// Whether a table's source holds its rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum SourceRows {
    /// The source holds the table's rows, so a refresh may replace the table's with them.
    #[default]
    Held,
    /// The source reads no rows: every row arrives by a write (`sink`, `otlp`), so a refresh
    /// that replaces the table's rows with the source's would delete them all.
    None,
}

/// Which rows of a table each node of a cluster holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum ClusterRows {
    /// Each executor holds the partitions assigned to it.
    #[default]
    Assigned,
    /// Only this node's own data, such as its task history. See [`Builder::node_local`].
    NodeLocal,
    /// One copy every executor shares through one location. See
    /// [`Builder::executors_share`].
    Shared,
}

// An accelerated table consists of a federated table and a local accelerator.
//
// The accelerator must support inserts.
// AcceleratedTable::new returns an instance of the table and a oneshot receiver that will be triggered when the table is ready, right after the initial data refresh finishes.
pub struct AcceleratedTable {
    dataset_name: TableReference,
    accelerator: Arc<dyn TableProvider>,
    change_sink: Option<runtime_acceleration::change_sink::ChangeSink>,
    federated: Arc<FederatedTable>,
    refresh_trigger: Option<mpsc::Sender<Option<RefreshOverrides>>>,
    /// For a change-stream acceleration on a cluster executor: the partitions
    /// it serves, and the trigger that reloads them after they change.
    partition_scope: Option<Arc<PartitionScope>>,
    reload_trigger: Option<mpsc::Sender<RefreshRequestId>>,

    // Async background tasks relevant to the accelerated table (i.e should be stopped when the table is dropped).
    pub handlers: parking_lot::Mutex<Vec<JoinHandle<()>>>,
    /// For an acceleration shared through one location: `true` while this
    /// instance may write it, which a table built as a replica never may.
    shared_writes: Option<tokio::sync::watch::Receiver<bool>>,
    /// For a table built as a replica of a dataset its writer refreshes on
    /// request: the instance that writes the acceleration, by instance ID.
    replica_writer: Option<tokio::sync::watch::Receiver<Option<Arc<str>>>>,
    read_replica_of: Option<Arc<str>>,
    initial_snapshot: parking_lot::Mutex<Option<refresh::InitialSnapshot>>,
    initial_load_record: parking_lot::Mutex<Option<InitialLoadRecord>>,
    changes_drain: std::sync::OnceLock<runtime_acceleration::change_sink::Publication>,
    zero_results_action: ZeroResultsAction,
    ready_state: ReadyState,
    refresh_params: Arc<RwLock<refresh::Refresh>>,
    refresh_mode: RefreshMode,
    refresher: Arc<refresh::Refresher>,
    disable_federation: bool,
    /// Controls where writes (INSERT INTO) are directed.
    write_mode: WriteMode,
    /// Whether the source holds the table's rows.
    source_rows: SourceRows,
    synchronized_with: Option<SynchronizedTable>,
    /// Child accelerators that should receive cached data when this parent stores new cache entries (caching mode only)
    synchronized_children: caching::SynchronizedChildren,
    cache_children_closed: Arc<AtomicBool>,
    cache_ttl: Option<Duration>,
    cache_stale_while_revalidate_ttl: Option<Duration>,
    cache_stale_if_error: StaleIfError,
    io_runtime: Handle,
    /// Mutex to protect concurrent access to the accelerator during cache/snapshot operations
    accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    /// Set when post-write external index synchronization fails after a base
    /// table commit, forcing the next direct write to replay indexes from the
    /// committed accelerator state.
    needs_index_repair: Arc<AtomicBool>,
    /// Tracks in-flight revalidation requests to avoid duplicate upstream requests during SWR window
    in_flight_revalidations: caching::InFlightRevalidations,
    /// Timestamp (milliseconds since epoch) of the last `insert_into` operation.
    /// `None` if no insert has occurred yet (and no bootstrap timestamp was provided).
    /// Shared with `RefreshTask`
    last_updated_at: Arc<AtomicI64>,
    /// Sender for batched cache writes. Only used in caching refresh mode.
    batch_write_tx: Option<caching::CacheWriteSender>,
    /// What the connector this table was built from holds, as the runtime describes it
    /// ([`Builder::source_contract`]).
    source_contract: Option<Arc<dyn std::any::Any + Send + Sync>>,
    cluster_role: Option<ClusterRole>,
    /// Schema exposed to user-facing query planning when it differs from the
    /// underlying accelerator's storage schema. Currently set only in caching
    /// mode, where the storage schema is augmented with a hidden
    /// [`caching::CACHE_NAMESPACE_COLUMN`] for per-principal isolation.
    user_facing_schema: Option<SchemaRef>,
    /// Inverse of configured retention predicates, applied to
    /// `on_zero_results: use_source` fallback scans.
    fallback_retention_keep: Option<fallback_retention::FallbackRetentionKeep>,
    /// Which rows of the table each node of a cluster holds.
    cluster_rows: ClusterRows,
    /// Whether the table accelerates a dataset or a view.
    kind: ComponentKind,
    /// See [`Builder::full_text_awaits_source`].
    full_text: FullTextIndex,
    /// See [`Builder::groups_appends_by`].
    append_grouping: Option<Arc<AppendGrouping>>,
    /// See [`Builder::orders_concurrent_direct_writes`].
    concurrent_direct_writes: bool,
}

/// How concurrent appends to an accelerated table may be written together (see
/// [`Builder::groups_appends_by`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendGrouping {
    /// The columns the accelerator keeps one row per value of; empty when it
    /// keeps every row. No two appends written together share a value of them.
    pub key: Arc<[String]>,
    /// Every column the accelerator may refuse a null in although its schema
    /// allows one: the columns of `key`, and of the other keys it may resolve.
    /// An append with a null in one is written alone: in a group, the
    /// accelerator refusing it would fail every member.
    pub non_null: Arc<[String]>,
    /// The partition key the accelerator computes for every row it writes,
    /// one expression per `partition_by` entry; empty when it is not
    /// partitioned. An append whose rows one of them fails on, as a cast of a
    /// value that does not convert does, is written alone: in a group, the
    /// write failing on it would fail every member.
    pub partition_key: Arc<[datafusion::logical_expr::Expr]>,
}

impl std::fmt::Debug for AcceleratedTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcceleratedTable")
            .field("dataset_name", &self.dataset_name)
            .field("accelerator", &self.accelerator)
            .field("federated", &self.federated)
            .field("zero_results_action", &self.zero_results_action)
            .field("ready_state", &self.ready_state)
            .field("refresh_params", &self.refresh_params)
            .field("disable_federation", &self.disable_federation)
            .field("write_mode", &self.write_mode)
            .field("synchronized_with", &self.synchronized_with)
            .finish_non_exhaustive()
    }
}

fn validate_refresh_data_window(
    refresh: &refresh::Refresh,
    dataset: &TableReference,
    schema: &SchemaRef,
) {
    if refresh.period.is_some() {
        if let Some(time_column) = &refresh.time_column {
            if schema.column_with_name(time_column).is_none() {
                tracing::warn!(
                    "No matching column {time_column} found in the source table, refresh_data_window will be ignored for dataset {dataset}"
                );
            }
        } else {
            tracing::warn!(
                "No time_column was provided, refresh_data_window will be ignored for {dataset}"
            );
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SnapshotCreateTrigger {
    RefreshComplete,
    Interval(Duration),
    Batches(i64),
}

/// The decision behind [`AcceleratedTable::scan_readiness`], as a function of
/// only the state it depends on so it can be exercised exhaustively.
/// An acceleration shared with other instances through one location: which
/// role this instance has, and where the writer records its completed initial
/// load.
pub enum SharedAcceleration {
    /// This instance writes the acceleration and records its completed
    /// initial load in `initial_load` for the replicas.
    Writer {
        initial_load: Arc<dyn runtime_checkpoint_api::BlobCheckpointStore>,
        /// `true` while this instance may write the acceleration. The moment
        /// it turns `false` (another instance took writing over, or this one
        /// handed it over) the refresh stops, releasing its change stream for
        /// the new writer at once rather than when the dataset reloads.
        writes: tokio::sync::watch::Receiver<bool>,
        /// Asks for the dataset to be reloaded once its refresh is stopped, so
        /// a table whose refresh stopped is replaced even when writing comes
        /// back to this instance before the change of role is seen.
        reload: Arc<dyn Fn() + Send + Sync>,
    },
    /// Serve a replicated location without a source or writer on this location.
    ReadReplica { recorded_address: Arc<str> },
    /// Another instance writes it: this one serves what that instance
    /// committed, starts no refresh, and is ready once `initial_load` holds the
    /// writer's record.
    Replica {
        initial_load: Arc<dyn runtime_checkpoint_api::BlobCheckpointStore>,
        /// The instance that writes it, by instance ID; `None` while unknown.
        writer: tokio::sync::watch::Receiver<Option<Arc<str>>>,
    },
}

/// Why a refresh is refused on a dataset this instance serves as a replica.
/// `writer` is the instance that writes it and `own_instance` this one, by
/// instance ID; `writer` is `None` while no writer is known. The writer is this
/// instance's own ID while writing under that ID has not started here, for
/// example while a writer lease a previous run left has not lapsed.
fn replica_refresh_message(writer: Option<&str>, own_instance: &str) -> String {
    const DOCS: &str = "https://spiceai.org/docs/components/data-accelerators/cayenne";
    match writer {
        Some(writer) if writer == own_instance => format!(
            "This instance does not write the dataset yet under its instance ID '{own_instance}', for example while a writer lease a previous run left has not lapsed. Retry the refresh once this instance writes the dataset; it logs when it does. See: {DOCS}"
        ),
        Some(writer) => format!(
            "Instance '{writer}' writes the dataset, and this instance only serves what it commits. Refresh the dataset on instance '{writer}'. See: {DOCS}"
        ),
        None => format!(
            "This instance does not write the dataset; it only serves what the instance that writes it commits. Refresh the dataset on the instance that writes it. See: {DOCS}"
        ),
    }
}

/// Abort the refresh of a shared acceleration this instance writes as soon as
/// it may no longer write it, so its change stream (a `PostgreSQL` replication
/// slot, say) is released for the new writer at once. The dataset reloads as a
/// replica afterwards, and that reload would stop the refresh too, but only
/// once it reaches this dataset. Nothing the refresh had not committed was
/// acknowledged to its source, so the new writer resumes from the last commit.
async fn stop_refresh_when_writes_stop(
    mut writes: tokio::sync::watch::Receiver<bool>,
    refresh: tokio::task::AbortHandle,
    reload: Arc<dyn Fn() + Send + Sync>,
    dataset: TableReference,
) {
    if writes.wait_for(|writes| !*writes).await.is_ok() {
        tracing::debug!(
            "Dataset '{dataset}' is no longer written by this instance; stopping its refresh"
        );
        // The change stream stops on purpose, not because its consumer stalled.
        data_components::cdc::release_dataset(&dataset.to_string());
        refresh.abort();
        // This table no longer refreshes, whatever role the instance has
        // later: ask until a reload replaces it, which ends this task with the
        // table's other handlers.
        loop {
            reload();
            tokio::time::sleep(STOPPED_REFRESH_RELOAD_RETRY).await;
        }
    }
}

/// How often a table whose refresh was stopped asks again to be reloaded.
const STOPPED_REFRESH_RELOAD_RETRY: Duration = Duration::from_secs(5);

/// How often a replica checks whether the instance that writes its
/// acceleration has loaded it, and the writer retries recording that it has.
const SHARED_LOAD_POLL: Duration = Duration::from_secs(1);

/// How often a replica repeats the same warning about following its writer's
/// committed state, while the problem persists.
const REPLICA_FOLLOW_WARNING_INTERVAL: Duration = Duration::from_mins(1);

/// A replay that filled a replica's search indexes while its table was built.
struct FirstReplay {
    /// The revision confirmed before the replay, which reads at least that revision.
    revision: Option<u64>,
}

/// Fill a replica's search indexes before its table replaces one that is served, so that
/// searches do not stop meanwhile. `None` when that is not possible yet: the writer's
/// initial load is not recorded, or the replay failed. Searches are then refused until
/// [`wait_for_writer_load`] fills them.
async fn fill_replica_indexes(
    initial_load: &dyn runtime_checkpoint_api::BlobCheckpointStore,
    refresher: &refresh::Refresher,
    dataset_name: &TableReference,
) -> Option<FirstReplay> {
    if !matches!(initial_load.get().await, Ok(Some(_))) {
        return None;
    }
    refresher.prepare_replica_indexes();
    let revision = match refresher.follow_committed_revision().await {
        Ok(revision) => revision,
        Err(error) => {
            tracing::debug!(dataset = %dataset_name, %error, "Did not follow the committed state while building the replica; retrying in the background");
            return None;
        }
    };
    match refresher.replace_sidecar_indexes_from_accelerator().await {
        Ok(()) => Some(FirstReplay { revision }),
        Err(error) => {
            tracing::debug!(dataset = %dataset_name, %error, "Did not fill the search index while building the replica; retrying in the background");
            None
        }
    }
}

/// Mark a replica's dataset ready once the instance that writes its
/// acceleration has recorded its completed initial load in the shared
/// location, then keep sidecar search indexes in step with that committed
/// state. Until the writer load is recorded the replica's scans are refused
/// (`ready_state: on_load`) or served by the source, as during any initial
/// load, rather than answered from a partial acceleration. Ready waits for
/// the first successful index replay so `text_search` and `/v1/search` never
/// answer empty while `count(*)` is full.
async fn wait_for_writer_load(
    initial_load: Arc<dyn runtime_checkpoint_api::BlobCheckpointStore>,
    refresher: Arc<refresh::Refresher>,
    runtime_status: Arc<status::RuntimeStatus>,
    dataset_name: TableReference,
    kind: ComponentKind,
    first_replay: Option<FirstReplay>,
) {
    // A first replay has read the record already.
    while first_replay.is_none() && !matches!(initial_load.get().await, Ok(Some(_))) {
        tokio::time::sleep(SHARED_LOAD_POLL).await;
    }

    // One problem that persists (an unreachable location, a failing index) is
    // retried every poll; report it once per interval rather than per retry.
    let warnings = SpacedTracer::new(REPLICA_FOLLOW_WARNING_INTERVAL);

    // Read before the first look at the indexes: a deferred source (an embedding
    // connector's) that resolves after this read attaches indexes the first look
    // misses, so the loop below re-prepares and replays once it sees the source
    // resolved, even when that happens during the catch-up.
    let mut source_pending = refresher.source_pending();
    refresher.prepare_replica_indexes();
    // An index can have attached since the first replay, which did not fill it.
    let first_replay = first_replay.filter(|_| refresher.indexes_filled());
    let mark_ready = || {
        refresher.set_initial_load_completed(true);
        kind.update_status(
            &runtime_status,
            &dataset_name,
            status::ComponentStatus::Ready,
        );
    };
    let mut last_revision = if let Some(FirstReplay { revision }) = first_replay {
        mark_ready();
        revision
    } else if refresher.has_replica_following_indexes() {
        let revision = catch_up_replica_indexes(&refresher, &dataset_name, &warnings).await;
        refresher.await_index_replay(false);
        mark_ready();
        revision
    } else {
        // Nothing outside the acceleration to keep in step yet: Cayenne's own
        // replica view refresh follows the head, at its idle cadence when no
        // query runs. Readiness does not wait on the source.
        mark_ready();
        // Only indexes layered over a deferred source can attach later; follow
        // them once that source resolves to a real provider.
        if !source_pending || !refresher.resolve_deferred_source().await {
            refresher.await_index_replay(false);
            return;
        }
        source_pending = false;
        refresher.prepare_replica_indexes();
        if !refresher.has_replica_following_indexes() {
            refresher.await_index_replay(false);
            return;
        }
        let revision = catch_up_replica_indexes(&refresher, &dataset_name, &warnings).await;
        refresher.await_index_replay(false);
        // A reload that found the index attached and empty took the readiness back.
        mark_ready();
        revision
    };

    // Set when a source that was pending resolves, and kept until a replay
    // succeeds, so the indexes it attached are filled even if the follow or the
    // replay on that tick fails.
    let mut replay_due = false;
    loop {
        tokio::time::sleep(SHARED_LOAD_POLL).await;
        if source_pending && !refresher.source_pending() {
            source_pending = false;
            replay_due = true;
            refresher.prepare_replica_indexes();
        }
        match refresher.follow_committed_revision().await {
            Ok(next_revision) if next_revision == last_revision && !replay_due => {}
            Ok(next_revision) => match refresher.replace_sidecar_indexes_from_accelerator().await {
                Ok(()) => {
                    last_revision = next_revision;
                    replay_due = false;
                }
                Err(error) => warn_spaced!(warnings, key = "replay", "{error}"),
            },
            // The head is unreadable, so a replay would scan it and roll back. Keep
            // `last_revision` and `replay_due`: the next follow that succeeds replays.
            Err(error) => warn_spaced!(
                warnings,
                key = "follow",
                "Failed to follow the committed state of dataset '{dataset_name}', so this replica's search index may lag the table. Retrying. Cause: {error}"
            ),
        }
    }
}

/// Replay sidecar search indexes from the committed acceleration until one
/// replay succeeds, returning the revision confirmed before that replay.
///
/// The replay reads at least that revision, so a writer commit that lands
/// during or after it reads as a newer revision on the next follow and is
/// replayed then. Readiness never waits for the writer to stop committing.
async fn catch_up_replica_indexes(
    refresher: &refresh::Refresher,
    dataset_name: &TableReference,
    warnings: &SpacedTracer,
) -> Option<u64> {
    loop {
        let before = match refresher.follow_committed_revision().await {
            Ok(revision) => revision,
            Err(error) => {
                warn_spaced!(
                    warnings,
                    key = "follow",
                    "Failed to follow the committed state of dataset '{dataset_name}', so this replica's search index may lag the table. Retrying. Cause: {error}"
                );
                tokio::time::sleep(SHARED_LOAD_POLL).await;
                continue;
            }
        };
        match refresher.replace_sidecar_indexes_from_accelerator().await {
            Ok(()) => return before,
            Err(error) => warn_spaced!(warnings, key = "replay", "{error}"),
        }
        tokio::time::sleep(SHARED_LOAD_POLL).await;
    }
}

/// Record, once this instance has loaded an acceleration other instances
/// share, that its initial load completed, so they serve the dataset from it.
/// Records nothing once `writes` says another instance writes it.
async fn record_initial_load(
    initial_load: Arc<dyn runtime_checkpoint_api::BlobCheckpointStore>,
    writes: tokio::sync::watch::Receiver<bool>,
    refresher: Arc<refresh::Refresher>,
    dataset_name: TableReference,
) {
    refresher.wait_for_initial_load().await;
    while *writes.borrow() {
        let recorded = match initial_load.get().await {
            Ok(Some(_)) => return,
            Ok(None) => initial_load.upsert("loaded").await,
            Err(error) => Err(error),
        };
        match recorded {
            Ok(()) => return,
            Err(error) => {
                tracing::debug!(
                    dataset = %dataset_name,
                    %error,
                    "Did not record the completed initial load for the instances sharing the acceleration; retrying"
                );
                tokio::time::sleep(SHARED_LOAD_POLL).await;
            }
        }
    }
}

/// How long a closing table waits for its completed initial load to be recorded.
const INITIAL_LOAD_RECORD_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// The task running [`record_initial_load`]. Unlike the table's other tasks, it
/// may finish while the table closes: a read replica of a copy does not serve the
/// dataset until it finds the record, and only the writer can write it.
struct InitialLoadRecord {
    task: JoinHandle<()>,
    writes: tokio::sync::watch::Receiver<bool>,
    refresher: Arc<refresh::Refresher>,
}

impl InitialLoadRecord {
    /// Waits for the record of a completed initial load, and stops the task.
    /// Call it once the refresh has stopped, so no load completes afterwards.
    async fn finish(mut self) {
        let owed = self.refresher.loaded() && *self.writes.borrow();
        if owed
            && tokio::time::timeout(INITIAL_LOAD_RECORD_CLOSE_TIMEOUT, &mut self.task)
                .await
                .is_ok()
        {
            return;
        }
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

impl Drop for InitialLoadRecord {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn scan_readiness_for(
    cluster_role: Option<&ClusterRole>,
    initial_load_completed: bool,
    refresh_mode: RefreshMode,
    ready_state: ReadyState,
) -> ScanReadiness {
    if matches!(cluster_role, Some(ClusterRole::Scheduler)) {
        return ScanReadiness::Scheduler;
    }

    if initial_load_completed || refresh_mode == RefreshMode::Caching {
        return ScanReadiness::Accelerated;
    }

    match ready_state {
        ReadyState::OnLoad => ScanReadiness::NotReady,
        ReadyState::OnRegistration | ReadyState::OnSchemaResolved => {
            ScanReadiness::ReadyStateFallback
        }
    }
}

/// How a scan of an [`AcceleratedTable`] must be served. See
/// [`AcceleratedTable::scan_readiness`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanReadiness {
    /// The accelerator can serve the scan.
    Accelerated,
    /// Accelerated tables aren't accelerated on a scheduler; the federated
    /// source serves the scan regardless of load progress.
    Scheduler,
    /// The initial load has not completed and `ready_state: on_load` requires
    /// it to, so the scan cannot be served at all.
    NotReady,
    /// The initial load has not completed, but `ready_state` allows the
    /// federated source to serve the scan in the meantime.
    ReadyStateFallback,
}

#[expect(clippy::struct_excessive_bools)]
pub struct Builder {
    runtime_status: Arc<status::RuntimeStatus>,
    dataset_name: TableReference,
    federated: Arc<FederatedTable>,
    federated_source: String,
    accelerator: Arc<dyn TableProvider>,
    change_sink_engine: Option<Arc<dyn data_accelerator_api::DataAccelerator>>,
    cache_memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    refresh: refresh::Refresh,
    retention: Option<Retention>,
    zero_results_action: ZeroResultsAction,
    refresh_on_startup: RefreshOnStartup,
    ready_state: ReadyState,
    caching: Option<Arc<Caching>>,
    changes_stream: Option<ChangesStream>,
    partition_scope: Option<Arc<PartitionScope>>,
    append_stream: Option<ChangesStream>,
    disable_federation: bool,
    write_to_accelerator_only: bool,
    source_rows: SourceRows,
    dual_write: bool,
    write_back: bool,
    /// Connector-owned durable write-back delivery, when the source provides it.
    /// Threaded into the delivery worker; `None` keeps the worker's
    /// `TableProvider` delivery path.
    write_back_deliverer: Option<Arc<dyn WriteBackDeliverer>>,
    refresh_semaphore: Option<Arc<Semaphore>>,
    checkpointer: Option<Arc<dyn DatasetCheckpointer>>,
    synchronize_with: Option<SynchronizedTable>,
    initial_load_complete: bool,
    schema_from_write: bool,
    /// See [`Builder::initial_status`].
    initial_status: Option<status::ComponentStatus>,
    snapshot_creation_config: Option<SnapshotCreationConfig>,
    /// Per-dataset state for `RefreshMode::Snapshot`. Required when the
    /// refresh mode is Snapshot; ignored otherwise.
    snapshot_refresh_state: Option<snapshots::SnapshotRefreshState>,
    metrics: Option<Metrics>,
    cpu_runtime: Option<Handle>,
    cdc_apply_runtime: Option<Handle>,
    io_runtime: Handle,
    caching_ttl: Option<Duration>,
    caching_stale_while_revalidate_ttl: Option<Duration>,
    caching_stale_if_error: StaleIfError,
    caching_max_size_bytes: Option<u64>,
    caching_max_items: Option<u64>,
    resource_monitor: Option<runtime_resources::ResourceMonitor>,
    /// The runtime's query `RuntimeEnv`: its memory pool bounds what a refresh holds in
    /// memory, and its disk manager is where the refresh spills. `None` uses an unbounded
    /// default.
    query_runtime_env: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
    bootstrap_status: BootstrapStatus,
    /// Whether the acceleration uses S3 Express One Zone storage.
    is_s3_express_acceleration: bool,
    /// The acceleration engine's own type rewrites, forwarded to the refresh sink.
    engine_type_rewrites: arrow_tools::type_rewrite::TypeRewriteRules,
    /// Lets a full refresh take a source schema change the dataset's
    /// `on_schema_change` policy evolves.
    source_schema_evolution: Option<refresh_task::SourceSchemaEvolution>,
    acceleration_layout: Option<runtime_acceleration::snapshot::AccelerationLayout>,
    cluster_role: Option<ClusterRole>,
    /// The acceleration is shared with other instances through one location;
    /// see [`SharedAcceleration`].
    shared: Option<SharedAcceleration>,
    user_facing_schema: Option<SchemaRef>,
    accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    /// Per-dataset `cdc_*` overrides drawn from `dataset.acceleration.params`.
    /// Layered over the process-global CDC config.
    cdc_param_overrides: Option<Arc<HashMap<String, String>>>,
    fallback_retention_keep: Option<fallback_retention::FallbackRetentionKeep>,
    /// Where an append refresh keeps the source snapshot it last loaded.
    append_cursor_store: Option<refresh_task::append_cursor::AppendCursorStore>,
    cluster_rows: ClusterRows,
    /// See [`Builder::full_text_awaits_source`].
    replaces_served_table: bool,
    full_text: FullTextIndex,
    append_grouping: Option<Arc<AppendGrouping>>,
    concurrent_direct_writes: bool,
    source_contract: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// Forwards committed append refreshes to the dataset's `DoExchange`
    /// subscribers.
    data_update_publisher: Option<runtime_acceleration::dataupdate::DataUpdatePublisher>,
}

impl Builder {
    pub fn new(
        runtime_status: Arc<status::RuntimeStatus>,
        dataset_name: TableReference,
        federated: Arc<FederatedTable>,
        federated_source: String,
        accelerator: Arc<dyn TableProvider>,
        refresh: refresh::Refresh,
        io_runtime: Handle,
    ) -> Self {
        Self {
            runtime_status,
            dataset_name,
            federated,
            federated_source,
            accelerator,
            change_sink_engine: None,
            cache_memory_pool: None,
            refresh,
            retention: None,
            zero_results_action: ZeroResultsAction::default(),
            refresh_on_startup: RefreshOnStartup::default(),
            ready_state: ReadyState::default(),
            caching: None,
            changes_stream: None,
            partition_scope: None,
            append_stream: None,
            checkpointer: None,
            synchronize_with: None,
            disable_federation: false,
            write_to_accelerator_only: false,
            source_rows: SourceRows::default(),
            dual_write: false,
            write_back: false,
            write_back_deliverer: None,
            initial_load_complete: false,
            schema_from_write: false,
            initial_status: None,
            refresh_semaphore: None,
            snapshot_creation_config: None,
            snapshot_refresh_state: None,
            metrics: None,
            cpu_runtime: None,
            cdc_apply_runtime: None,
            io_runtime,
            caching_ttl: None,
            caching_stale_while_revalidate_ttl: None,
            caching_stale_if_error: StaleIfError::default(),
            caching_max_size_bytes: None,
            caching_max_items: None,
            resource_monitor: None,
            query_runtime_env: None,
            bootstrap_status: BootstrapStatus::none(),
            acceleration_layout: None,
            is_s3_express_acceleration: false,
            engine_type_rewrites: &[],
            source_schema_evolution: None,
            cluster_role: None,
            shared: None,
            accelerator_write_mutex: Arc::new(
                runtime_acceleration::write_lock::AcceleratorWriteLock::new(),
            ), // can be overridden
            user_facing_schema: None,
            cdc_param_overrides: None,
            data_update_publisher: None,
            fallback_retention_keep: None,
            append_cursor_store: None,
            cluster_rows: ClusterRows::Assigned,
            replaces_served_table: false,
            full_text: FullTextIndex::default(),
            append_grouping: None,
            concurrent_direct_writes: false,
            source_contract: None,
        }
    }

    /// Records what the connector the table is built from holds, in the runtime's own
    /// terms, for the runtime to read back from the table ([`AcceleratedTable::source_contract`]).
    /// It belongs to the table, so it holds whatever state the table's federated source is
    /// in, including one a schema change left unresolved.
    pub fn source_contract(&mut self, contract: Arc<dyn std::any::Any + Send + Sync>) -> &mut Self {
        self.source_contract = Some(contract);
        self
    }

    /// Override the schema reported by the resulting [`AcceleratedTable`] to
    /// query planners. Used by caching mode to hide the internal namespace
    /// storage column from users.
    pub fn user_facing_schema(&mut self, schema: SchemaRef) -> &mut Self {
        self.user_facing_schema = Some(schema);
        self
    }

    pub fn change_sink_engine(
        &mut self,
        engine: Option<Arc<dyn data_accelerator_api::DataAccelerator>>,
    ) -> &mut Self {
        self.change_sink_engine = engine;
        self
    }

    pub fn cache_memory_pool(
        &mut self,
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> &mut Self {
        self.cache_memory_pool = Some(pool);
        self
    }

    pub fn cluster_role(&mut self, role: Option<ClusterRole>) -> &mut Self {
        self.cluster_role = role;
        self
    }

    /// Whether the cluster's executors load and refresh this table rather than
    /// this instance: on a cluster scheduler, which starts no refresh for it.
    #[must_use]
    pub fn loaded_by_executors(&self) -> bool {
        matches!(self.cluster_role, Some(ClusterRole::Scheduler))
    }

    /// Record that this table's acceleration is not shared with other
    /// instances through one location, so this instance alone writes it.
    /// Records nothing when the executors load it ([`Self::loaded_by_executors`]):
    /// this instance then writes nothing, and its writer stays unknown.
    pub fn record_not_shared(&self) {
        if !self.loaded_by_executors() {
            self.runtime_status
                .set_dataset_not_shared(&self.dataset_name);
        }
    }

    /// The acceleration is shared with other instances through one location,
    /// and this instance is its writer or a replica (see
    /// `DataAccelerator::writer_role`).
    pub fn shared(&mut self, shared: SharedAcceleration) -> &mut Self {
        self.shared = Some(shared);
        self
    }

    fn is_replica(&self) -> bool {
        matches!(
            self.shared,
            Some(SharedAcceleration::Replica { .. } | SharedAcceleration::ReadReplica { .. })
        )
    }

    pub fn acceleration_layout(
        &mut self,
        layout: runtime_acceleration::snapshot::AccelerationLayout,
    ) -> &mut Self {
        self.acceleration_layout = Some(layout);
        self
    }

    pub fn retention(&mut self, retention: Option<Retention>) -> &mut Self {
        self.retention = retention;
        self
    }

    pub fn fallback_retention_keep(
        &mut self,
        keep: Option<fallback_retention::FallbackRetentionKeep>,
    ) -> &mut Self {
        self.fallback_retention_keep = keep;
        self
    }

    pub fn zero_results_action(&mut self, zero_results_action: ZeroResultsAction) -> &mut Self {
        self.zero_results_action = zero_results_action;
        self
    }

    pub fn refresh_on_startup(&mut self, refresh_on_startup: RefreshOnStartup) -> &mut Self {
        self.refresh_on_startup = refresh_on_startup;
        self
    }

    pub fn ready_state(&mut self, ready_state: ReadyState) -> &mut Self {
        self.ready_state = ready_state;
        self
    }

    pub fn caching(&mut self, caching: Option<Arc<Caching>>) -> &mut Self {
        self.caching = caching;
        self
    }

    pub fn disable_federation(&mut self) -> &mut Self {
        self.disable_federation = true;
        self
    }

    /// Returns a clone of the accelerator `Arc`.
    #[must_use]
    pub fn get_accelerator(&self) -> Arc<dyn TableProvider> {
        Arc::clone(&self.accelerator)
    }

    /// Replace the accelerator provider.
    ///
    /// This must be called **before** [`build`](Self::build) so that the
    /// refresher (created during build) receives the updated provider.
    pub fn set_accelerator(&mut self, accelerator: Arc<dyn TableProvider>) {
        self.accelerator = accelerator;
    }

    /// Set to only write to the accelerator (not replicate to federated source).
    /// This is used for a source that discards writes (`sink`).
    pub fn write_to_accelerator_only(&mut self) -> &mut Self {
        self.write_to_accelerator_only = true;
        self
    }

    /// Marks the source as reading no rows: every row of the table arrives by a write
    /// (`sink`, `otlp`). An on-demand refresh that would replace the table's rows with
    /// the source's is then refused ([`AcceleratedTable::validate_refresh_overrides`]).
    pub fn source_reads_no_rows(&mut self) -> &mut Self {
        self.source_rows = SourceRows::None;
        self
    }

    /// The table replaces a registered one, which answers queries until this one is built.
    pub fn replaces_served_table(&mut self, replaces: bool) -> &mut Self {
        self.replaces_served_table = replaces;
        self
    }

    /// Refuses full-text search until the initial load completes: the full-text index is
    /// this instance's own, so until then it can hold none of the table's rows even though
    /// everything the acceleration held was replayed into it.
    pub fn full_text_per_instance(&mut self) -> &mut Self {
        self.full_text = FullTextIndex::PerInstance;
        self
    }

    /// Refuses full-text search for as long as this table is served: its deferred source
    /// carries the local full-text index, which can attach only after the start-time rebuild
    /// and after write paths were bound, so it never holds all of the table's rows. A reload
    /// once the source can be read replaces the table.
    pub fn full_text_awaits_source(&mut self) -> &mut Self {
        self.full_text = FullTextIndex::AwaitsSource;
        self
    }

    /// Marks the table as holding only this node's own data, such as its task history.
    /// A cluster scheduler reads such a table itself; executors do not have its rows.
    pub fn node_local(&mut self) -> &mut Self {
        self.cluster_rows = ClusterRows::NodeLocal;
        self
    }

    /// Marks the acceleration as one a cluster's executors share through one
    /// location (`DataAccelerator::executors_share`): each executor serves any
    /// of its partitions from the shared copy, so a scheduler reads each
    /// partition with a filter for it, and an executor's assigned partitions
    /// only route reads to it rather than decide what it loads.
    pub fn executors_share(&mut self) -> &mut Self {
        self.cluster_rows = ClusterRows::Shared;
        self
    }

    /// Lets concurrent appends to this table be written together as one append,
    /// so long as no two of them share a value of `grouping.key`.
    ///
    /// Only for an accelerator whose append of several callers' rows, with no
    /// key shared between callers, stores exactly what the callers' appends
    /// would store one after another, and counts the same superseded rows.
    pub fn groups_appends_by(&mut self, grouping: AppendGrouping) -> &mut Self {
        self.append_grouping = Some(Arc::new(grouping));
        self
    }

    /// Let direct writes (`INSERT`, `UPDATE`, `DELETE`) run alongside each
    /// other, holding the accelerator write lock shared rather than one at a
    /// time; refresh, CDC, the cache writer and snapshots still exclude them.
    /// Only for an accelerator that orders concurrent writes to one table
    /// itself, as it would if they ran one after another.
    pub fn orders_concurrent_direct_writes(&mut self) -> &mut Self {
        self.concurrent_direct_writes = true;
        self
    }

    /// Enable dual-write mode: writes go simultaneously to both the federated source
    /// and the local Cayenne accelerator using staged append/commit/rollback semantics.
    /// Reserved for the Iceberg federated catalog cache path — not driven by the
    /// user-facing `write_mode: write_through` setting.
    pub fn dual_write(&mut self) -> &mut Self {
        self.dual_write = true;
        self
    }

    /// Enable write-back mode: writes commit to the local accelerator inside a
    /// transaction, and a delivery worker carries them to the federated source
    /// afterwards.
    pub fn write_back(&mut self) -> &mut Self {
        self.write_back = true;
        self
    }

    /// Provide a connector-owned durable write-back deliverer for the delivery
    /// worker. `None` (the default) keeps the worker's `TableProvider` delivery.
    pub fn write_back_deliverer(
        &mut self,
        deliverer: Option<Arc<dyn WriteBackDeliverer>>,
    ) -> &mut Self {
        self.write_back_deliverer = deliverer;
        self
    }

    pub fn refresh_semaphore(&mut self, refresh_semaphore: Arc<Semaphore>) -> &mut Self {
        self.refresh_semaphore = Some(refresh_semaphore);
        self
    }

    pub fn metrics(&mut self, metrics: Metrics) -> &mut Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn cpu_runtime(&mut self, runtime: Option<Handle>) -> &mut Self {
        self.cpu_runtime = runtime;
        self
    }

    pub fn cdc_apply_runtime(&mut self, runtime: Option<Handle>) -> &mut Self {
        self.cdc_apply_runtime = runtime;
        self
    }

    pub fn with_resource_monitor(
        &mut self,
        monitor: runtime_resources::ResourceMonitor,
    ) -> &mut Self {
        self.resource_monitor = Some(monitor);
        self
    }

    /// Bound what a refresh holds in memory by the runtime's query memory pool, and spill
    /// to its disk manager.
    pub fn with_query_runtime_env(
        &mut self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) -> &mut Self {
        self.query_runtime_env = Some(runtime_env);
        self
    }

    /// Set the changes stream for the accelerated table
    pub fn changes_stream(&mut self, changes_stream: ChangesStream) -> &mut Self {
        self.changes_stream = Some(changes_stream);
        self
    }

    /// Set the partitions a cluster executor serves for the changes stream's
    /// acceleration, which [`AcceleratedTable::trigger_reload`] then reloads after
    /// they change. The changes stream itself has to be scoped by the caller.
    pub fn partition_scope(&mut self, partition_scope: Arc<PartitionScope>) -> &mut Self {
        self.partition_scope = Some(partition_scope);
        self
    }

    /// Set the append stream for the accelerated table
    pub fn append_stream(&mut self, append_stream: ChangesStream) -> &mut Self {
        self.append_stream = Some(append_stream);
        self
    }

    /// Set the checkpointer for the accelerated table
    pub fn checkpointer(&mut self, checkpointer: Arc<dyn DatasetCheckpointer>) -> &mut Self {
        self.checkpointer = Some(checkpointer);
        self
    }

    /// Set the checkpointer for the accelerated table
    pub fn checkpointer_opt(
        &mut self,
        checkpointer: Option<Arc<dyn DatasetCheckpointer>>,
    ) -> &mut Self {
        self.checkpointer = checkpointer;
        self
    }

    /// Where an append refresh keeps the source snapshot it last loaded, so an Iceberg
    /// source's append refresh follows its snapshots. Unset, every source reads by time.
    pub fn append_cursor_store(
        &mut self,
        store: refresh_task::append_cursor::AppendCursorStore,
    ) -> &mut Self {
        self.append_cursor_store = Some(store);
        self
    }

    /// Set the existing accelerated table to synchronize with.
    ///
    /// For Full refresh mode: A full table scan of the existing accelerated table is required
    /// to initialize a synchronized accelerated table after the initial load completes.
    ///
    /// For Caching refresh mode: The child accelerator will receive data whenever the parent
    /// stores new cache entries. The parent must also be in caching mode.
    ///
    /// Handling append/changes mode should be possible, but requires more care to ensure
    /// that delta updates are applied correctly after the initial table scan.
    /// # Errors
    ///
    /// Returns an error if this table cannot attach to `existing_accelerated_table`
    /// — their schemas disagree, or the existing table's refresh machinery cannot
    /// accept another synchronized child.
    pub async fn synchronize_with(
        &mut self,
        existing_accelerated_table: &AcceleratedTable,
    ) -> AcceleratedTableBuilderResult<&mut Self> {
        let child_mode = self.refresh.mode;
        let parent_mode = existing_accelerated_table.refresh_params.read().await.mode;

        // Both parent and child must use the same refresh mode (Full or Caching)
        let is_valid_sync = matches!(
            (child_mode, parent_mode),
            (RefreshMode::Full, RefreshMode::Full) | (RefreshMode::Caching, RefreshMode::Caching)
        );
        ensure!(
            is_valid_sync,
            SynchronizedAcceleratedTableRequiresFullOrCachingRefreshSnafu
        );

        let synchronized_table = SynchronizedTable::from(
            existing_accelerated_table,
            Arc::clone(&self.accelerator),
            self.dataset_name.clone(),
        );
        self.synchronize_with = Some(synchronized_table);
        Ok(self)
    }

    /// Tell the accelerated table that an initial load has already been completed, via a previous dataset checkpoint.
    ///
    /// This will allow the table to be marked as ready immediately.
    pub fn initial_load_complete(&mut self, initial_load_complete: bool) -> &mut Self {
        self.initial_load_complete = initial_load_complete;
        self
    }

    /// Set for a `sink` that its first write registers: the schema is recorded before the first
    /// refresh, because the write is answered before a refresh checkpoints it.
    pub fn schema_from_write(&mut self, schema_from_write: bool) -> &mut Self {
        self.schema_from_write = schema_from_write;
        self
    }

    /// The status the dataset reports once its existing acceleration can serve it. It is
    /// applied when the refresher starts, after the dataset's search indexes are rebuilt from
    /// that acceleration, so the dataset is never reported ready while the rebuild runs.
    pub fn initial_status(&mut self, initial_status: status::ComponentStatus) -> &mut Self {
        self.initial_status = Some(initial_status);
        self
    }

    /// Configure whether snapshots are taken of the accelerated table after refreshes.
    pub fn snapshot_creation_config(
        &mut self,
        snapshot_config: Option<SnapshotCreationConfig>,
    ) -> &mut Self {
        self.snapshot_creation_config = snapshot_config;
        self
    }

    /// Configure per-dataset state for `RefreshMode::Snapshot`. Required when
    /// the refresh mode is Snapshot.
    pub fn snapshot_refresh_state(
        &mut self,
        state: Option<snapshots::SnapshotRefreshState>,
    ) -> &mut Self {
        self.snapshot_refresh_state = state;
        self
    }

    /// Set the TTL for cache mode
    pub fn caching_ttl(&mut self, ttl: Option<Duration>) -> &mut Self {
        self.caching_ttl = ttl;
        self
    }

    /// Set the stale-while-revalidate duration for cache mode
    pub fn caching_stale_while_revalidate_ttl(
        &mut self,
        stale_while_revalidate: Option<Duration>,
    ) -> &mut Self {
        self.caching_stale_while_revalidate_ttl = stale_while_revalidate;
        self
    }

    /// Set how expired data is served on upstream error in cache mode (never,
    /// always, or within a finite staleness window).
    pub fn caching_stale_if_error(&mut self, stale_if_error: StaleIfError) -> &mut Self {
        self.caching_stale_if_error = stale_if_error;
        self
    }

    /// Set the byte budget (`caching_max_size`) for cache mode
    pub fn caching_max_size_bytes(&mut self, max_size_bytes: Option<u64>) -> &mut Self {
        self.caching_max_size_bytes = max_size_bytes;
        self
    }

    /// Set the row budget (`caching_max_items`) for cache mode
    pub fn caching_max_items(&mut self, max_items: Option<u64>) -> &mut Self {
        self.caching_max_items = max_items;
        self
    }

    /// Set whether the dataset was bootstrapped from a snapshot.
    pub fn bootstrap_status(&mut self, bootstrap_status: BootstrapStatus) -> &mut Self {
        self.bootstrap_status = bootstrap_status;
        self
    }

    /// Set whether the acceleration uses S3 Express One Zone storage.
    pub fn s3_express_acceleration(&mut self, is_s3_express: bool) -> &mut Self {
        self.is_s3_express_acceleration = is_s3_express;
        self
    }

    /// Declare the acceleration engine's own type rewrites, so the refresh sink can
    /// tell an engine-imposed type from a stale acceleration schema.
    pub fn engine_type_rewrites(
        &mut self,
        rules: arrow_tools::type_rewrite::TypeRewriteRules,
    ) -> &mut Self {
        self.engine_type_rewrites = rules;
        self
    }

    /// Lets each full refresh read the source's schema again and take a change the
    /// dataset's `on_schema_change` policy evolves, as a restart would.
    pub fn source_schema_evolution(
        &mut self,
        evolution: refresh_task::SourceSchemaEvolution,
    ) -> &mut Self {
        self.source_schema_evolution = Some(evolution);
        self
    }

    /// Mutex to protect concurrent access to the accelerator during insert/update/delete/cache/snapshot operations
    /// Shared with `DataConnector`, `Refresher` and `CachingAccelerationScanExec`.
    pub fn accelerator_write_mutex(
        &mut self,
        accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    ) -> &mut Self {
        self.accelerator_write_mutex = accelerator_write_mutex;
        self
    }

    /// Forward each committed append refresh to the dataset's `DoExchange`
    /// subscribers, so an append stream from this dataset delivers the rows
    /// its refreshes append.
    pub fn data_update_publisher(
        &mut self,
        publisher: Option<runtime_acceleration::dataupdate::DataUpdatePublisher>,
    ) -> &mut Self {
        self.data_update_publisher = publisher;
        self
    }

    /// Provide per-dataset `cdc_*` parameter overrides drawn from
    /// `dataset.acceleration.params`. These layer on top of the runtime-global
    /// CDC config only for this dataset's changes stream;
    pub fn cdc_param_overrides(
        &mut self,
        overrides: Option<Arc<HashMap<String, String>>>,
    ) -> &mut Self {
        self.cdc_param_overrides = overrides;
        self
    }

    /// Build the accelerated table
    /// # Errors
    ///
    /// Returns an error if the builder's configuration is inconsistent — a changes
    /// stream supplied for a non-`changes` refresh mode, a retention policy without
    /// a time column, or a refresh SQL that does not plan against the schema.
    pub async fn build(self) -> AcceleratedTableBuilderResult<AcceleratedTable> {
        let replica = self.is_replica();
        let loaded_by_executors = self.loaded_by_executors();
        if self.refresh.mode != RefreshMode::Changes && self.changes_stream.is_some() {
            return ExpectedChangesModeForChangesStreamSnafu.fail();
        }

        if self.refresh.mode != RefreshMode::Append && self.append_stream.is_some() {
            return ExpectedAppendModeForAppendStreamSnafu.fail();
        }

        let refresh_completion = RefreshCompletion::new();

        let mut reload_trigger = None;
        let (acceleration_refresh_mode, refresh_trigger) = match self.refresh.mode {
            RefreshMode::Disabled => (refresh::AccelerationRefreshMode::Disabled, None),
            RefreshMode::Append => {
                enum AppendMode {
                    TimeColumnOrPrimaryKey,
                    ChangesStream,
                }
                impl AppendMode {
                    fn try_new(
                        has_time_column: bool,
                        has_primary_key: bool,
                        has_append_stream: bool,
                    ) -> AcceleratedTableBuilderResult<Self> {
                        if has_append_stream {
                            Ok(AppendMode::ChangesStream)
                        } else if has_time_column || has_primary_key {
                            Ok(AppendMode::TimeColumnOrPrimaryKey)
                        } else {
                            NeitherTimeColumnNorPrimaryKeySnafu.fail()
                        }
                    }
                }

                let schema = self.accelerator.schema();
                let primary_keys = self
                    .accelerator
                    .constraints()
                    .map_or_else(Vec::new, |constraints| {
                        get_primary_keys_from_constraints(constraints, &schema)
                    });
                let has_primary_key = !primary_keys.is_empty();
                let has_time_column = self.refresh.time_column.is_some();
                let has_append_stream = self.append_stream.is_some();

                let append_mode =
                    AppendMode::try_new(has_time_column, has_primary_key, has_append_stream)?;

                // Log append mode configuration for debugging
                match (has_primary_key, has_time_column, has_append_stream) {
                    (_, _, true) => {
                        tracing::debug!(
                            dataset = %self.dataset_name,
                            "Append mode: using changes stream"
                        );
                    }
                    (true, true, false) => {
                        tracing::debug!(
                            dataset = %self.dataset_name,
                            ?primary_keys,
                            "Append mode: using time_column for incremental queries and primary_key for deduplication"
                        );
                    }
                    (true, false, false) => {
                        tracing::debug!(
                            dataset = %self.dataset_name,
                            ?primary_keys,
                            "Append mode: using primary_key for deduplication (full fetch each refresh)"
                        );
                    }
                    (false, true, false) => {
                        tracing::debug!(
                            dataset = %self.dataset_name,
                            "Append mode: using time_column for incremental queries"
                        );
                    }
                    (false, false, false) => {
                        // This case is handled by AppendMode::try_new returning an error
                    }
                }

                match append_mode {
                    AppendMode::ChangesStream => {
                        let Some(append_stream) = self.append_stream else {
                            return AppendStreamRequiredSnafu.fail();
                        };
                        (
                            refresh::AccelerationRefreshMode::Changes(append_stream, None),
                            None,
                        )
                    }
                    AppendMode::TimeColumnOrPrimaryKey => {
                        let (start_refresh, on_start_refresh) =
                            mpsc::channel::<Option<RefreshOverrides>>(1);
                        (
                            refresh::AccelerationRefreshMode::Append(on_start_refresh),
                            Some(start_refresh),
                        )
                    }
                }
            }
            RefreshMode::Full => {
                let (start_refresh, on_start_refresh) =
                    mpsc::channel::<Option<RefreshOverrides>>(1);
                (
                    refresh::AccelerationRefreshMode::Full(on_start_refresh),
                    Some(start_refresh),
                )
            }
            RefreshMode::Changes => {
                let Some(changes_stream) = self.changes_stream else {
                    return ExpectedChangesStreamSnafu.fail();
                };
                let reload_requests = self.partition_scope.as_ref().map(|_| {
                    let (trigger, requests) = mpsc::channel::<RefreshRequestId>(8);
                    reload_trigger = Some(trigger);
                    requests
                });
                (
                    refresh::AccelerationRefreshMode::Changes(changes_stream, reload_requests),
                    None,
                )
            }
            RefreshMode::Caching => {
                // Cache mode supports manual refresh triggers to force refresh of stale data
                let (start_refresh, on_start_refresh) =
                    mpsc::channel::<Option<RefreshOverrides>>(1);
                (
                    refresh::AccelerationRefreshMode::Caching(on_start_refresh),
                    Some(start_refresh),
                )
            }
            RefreshMode::Snapshot => {
                // Snapshot mode is interval-driven and supports manual refresh triggers
                // to force a poll of the snapshot store outside the regular cadence.
                let (start_refresh, on_start_refresh) =
                    mpsc::channel::<Option<RefreshOverrides>>(1);
                (
                    refresh::AccelerationRefreshMode::Snapshot(on_start_refresh),
                    Some(start_refresh),
                )
            }
        };

        validate_refresh_data_window(&self.refresh, &self.dataset_name, &self.federated.schema());
        // Resolve fallible write bindings before registering a child or starting producers.
        let write_mode = if self.dual_write {
            WriteMode::resolve_dual_write(&self.accelerator, &self.federated)?
        } else if self.write_back {
            WriteMode::WriteBack
        } else if self.write_to_accelerator_only {
            WriteMode::AcceleratorOnly
        } else {
            WriteMode::WriteThrough
        };
        let refresh_mode = self.refresh.mode;
        let change_sink = if matches!(
            refresh_mode,
            RefreshMode::Changes | RefreshMode::Append | RefreshMode::Caching
        ) {
            use runtime_acceleration::change_sink::provider::ProviderChangeSinkBackend;
            use runtime_acceleration::change_sink::{ChangeSink, ChangeSinkContext};

            let mut context =
                ChangeSinkContext::new(self.dataset_name.clone(), Arc::clone(&self.accelerator));
            context.write_lock = Arc::clone(&self.accelerator_write_mutex);
            let runtime = self
                .cdc_apply_runtime
                .as_ref()
                .or(self.cpu_runtime.as_ref())
                .cloned()
                .unwrap_or_else(Handle::current);
            let capacity =
                refresh_task::changes::dataset_cdc_config(self.cdc_param_overrides.as_deref())
                    .prefetch_buffer;
            let native = if let Some(engine) = &self.change_sink_engine {
                engine
                    .change_sink(context.clone(), &runtime, capacity)
                    .await
                    .map_err(|source| Error::FailedToWriteData { source })?
            } else {
                None
            };
            native.or_else(|| {
                (refresh_mode != RefreshMode::Caching).then(|| {
                    ChangeSink::new(
                        Arc::new(ProviderChangeSinkBackend::new(context)),
                        util::session_state::session_context(),
                        &runtime,
                        capacity,
                    )
                })
            })
        } else {
            None
        };
        let refresh_params = Arc::new(RwLock::new(self.refresh));
        // Create the in-flight revalidations tracker to avoid duplicate upstream requests during SWR window.
        let in_flight_revalidations: caching::InFlightRevalidations =
            Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new()));
        // Create last_updated_at atomic to track insert_into timestamps, shared with Refresher for snapshots.
        // Initialize from bootstrap metadata if available.
        let last_updated_at = Arc::new(
            self.bootstrap_status
                .last_updated_at()
                .map_or(AtomicI64::new(0), AtomicI64::new),
        );
        let kind = ComponentKind::of_source(&self.federated_source);
        let mut refresher = refresh::Refresher::new(
            Arc::clone(&self.runtime_status),
            self.dataset_name.clone(),
            Arc::clone(&self.federated),
            Some(self.federated_source),
            Arc::clone(&refresh_params),
            Arc::clone(&self.accelerator),
            self.cpu_runtime.clone(),
            self.cdc_apply_runtime.clone(),
            self.io_runtime.clone(),
            Arc::clone(&self.accelerator_write_mutex),
        );
        refresher.with_change_sink(change_sink.clone());
        refresher.with_refresh_completion(refresh_completion.clone());
        refresher.with_last_updated_at(Arc::clone(&last_updated_at));
        refresher.caching(&self.caching);
        refresher.in_flight_revalidations(Arc::clone(&in_flight_revalidations));
        refresher.checkpointer(self.checkpointer);
        refresher.refresh_on_startup(self.refresh_on_startup);
        refresher.set_initial_load_completed(self.initial_load_complete);
        refresher.schema_from_write(self.schema_from_write);
        refresher.disable_federation(self.disable_federation);
        refresher.with_metrics(self.metrics);
        if let Some(synchronize_with) = &self.synchronize_with {
            refresher.synchronize_with(
                synchronize_with
                    .clone()
                    .with_child_refresh(Arc::clone(&refresh_params), self.io_runtime.clone())
                    .with_engine_type_rewrites(self.engine_type_rewrites),
            );
        }
        if let Some(semaphore) = self.refresh_semaphore {
            refresher.semaphore(semaphore);
        }

        refresher.with_snapshot_creation_config(self.snapshot_creation_config);
        refresher.with_snapshot_refresh_state(self.snapshot_refresh_state);
        refresher.with_append_cursor_store(self.append_cursor_store);
        refresher.set_bootstrap_status(self.bootstrap_status);
        refresher.set_initial_status(self.initial_status.clone());

        if let Some(ref resource_monitor) = self.resource_monitor {
            refresher.with_resource_monitor(resource_monitor.clone());
        }

        if let Some(ref runtime_env) = self.query_runtime_env {
            refresher.with_query_runtime_env(Arc::clone(runtime_env));
        }

        refresher.with_s3_express_acceleration(self.is_s3_express_acceleration);
        refresher.with_engine_type_rewrites(self.engine_type_rewrites);
        refresher.with_source_schema_evolution(self.source_schema_evolution);
        refresher.with_cdc_param_overrides(self.cdc_param_overrides);
        refresher.with_data_update_publisher(self.data_update_publisher);

        // Durable federated write-back (#11838): a WriteBack Cayenne table whose
        // commit path marks dirty keys gets a per-table delivery worker that
        // reconciles those keys to the federated source.
        //
        // Built before ANY background task starts, because building it can fail: a
        // key the worker could never deliver on refuses the table rather than
        // letting it accept writes it would never carry to the source. Every
        // `return` after this point abandons whatever tasks already exist, and
        // dropping a `JoinHandle` detaches its task rather than aborting it — only
        // `Drop for AcceleratedTable` aborts them, and that never runs for a table
        // that was never built. `refresher.start` below is the first such task, so
        // this has to come before it, not merely before `handlers`.
        //
        let write_back_worker = if self.write_back && !self.dual_write {
            match write::dual_write::extract_cayenne_write_target(&self.accelerator) {
                Some(write::CayenneWriteTarget::Staged(cayenne))
                    if cayenne.is_durable_write_back() =>
                {
                    Some(write_back_worker::WriteBackWorker::new(
                        cayenne,
                        Arc::clone(&self.federated),
                        self.dataset_name.to_string(),
                        self.write_back_deliverer.clone(),
                    )?)
                }
                _ => None,
            }
        } else {
            None
        };

        let (batch_write_tx, batch_write_rx) = if refresh_mode == RefreshMode::Caching {
            if let Some(sink) = &change_sink {
                let memory_pool =
                    self.cache_memory_pool
                        .as_ref()
                        .ok_or_else(|| Error::FailedToWriteData {
                            source: DataFusionError::Internal(
                                "Cache writes require the configured runtime memory pool".into(),
                            ),
                        })?;
                (
                    Some(caching::CacheWriteSender::from_sink(
                        sink.clone(),
                        self.accelerator.schema(),
                        self.dataset_name.clone(),
                        Arc::clone(&self.runtime_status),
                        Arc::clone(&last_updated_at),
                        Arc::clone(memory_pool),
                    )),
                    None,
                )
            } else {
                let (sender, receiver) = caching::create_cache_write_channel();
                (Some(sender), Some(receiver))
            }
        } else {
            (None, None)
        };
        refresher.with_cache_write_sender(batch_write_tx.clone());
        refresher.searched_by_executors(loaded_by_executors);

        // Before anything that writes to the acceleration starts, so that a failure leaves
        // nothing running and the dataset's load can be tried again.
        let mut first_replay = None;
        if let Some(SharedAcceleration::Replica { initial_load, .. }) = &self.shared {
            if self.replaces_served_table && !refresher.indexes_filled() {
                first_replay =
                    fill_replica_indexes(initial_load.as_ref(), &refresher, &self.dataset_name)
                        .await;
                if first_replay.is_some() {
                    refresher.set_initial_load_completed(true);
                }
            }
        } else if !replica && !loaded_by_executors {
            refresher.rebuild_indexes_from_accelerator().await?;
        }

        let prepared_child = if let (Some(synchronize_with), Some(writer)) =
            (&self.synchronize_with, &batch_write_tx)
        {
            let child = caching::SynchronizedCacheTarget {
                accelerator: Arc::clone(&self.accelerator),
                writer: writer.clone(),
                in_flight: Arc::clone(&in_flight_revalidations),
            };
            Some(
                synchronize_with
                    .prepare_cache_child(child)
                    .await
                    .map_err(|source| AcceleratedTableBuilderError::FailedAfterStart {
                        source: Error::FailedToWriteData { source },
                    })?,
            )
        } else {
            None
        };

        // Whether the writer of this dataset takes manual refreshes, which a
        // replica then refuses by naming that writer.
        let manually_refreshed = refresh_trigger.is_some();
        let (refresh_handle, refresh_trigger) = if replica || loaded_by_executors {
            // A replica starts no refresh: the instance that writes the
            // acceleration refreshes it, and the replica is ready once that
            // instance has loaded it (see `wait_for_writer_load`).
            //
            // Accelerated tables aren't loaded locally on the scheduler —
            // executors do. Don't start a refresh task, and leave the
            // dataset status as `Refreshing` (set by the caller before
            // this point). For a partitioned acceleration the scheduler
            // flips the dataset to `Ready` only after executors confirm via
            // `PartitionsLoaded` acks that every assigned partition is
            // loaded; see `runtime_cluster::PartitionLoadTracker` and the
            // `PartitionsLoaded` handler in `cluster::service`. An
            // unpartitioned acceleration gets no acks: each executor loads
            // all of it, and the scheduler marks it `Ready` on registration.
            // Previously this branch flipped the dataset to `Ready`
            // immediately, which made `/v1/ready` claim the cluster was
            // queryable before any data had been loaded on executors.
            //
            // `refresh_trigger` is None because the receiver will be
            // dropped (refresher.start() is not called).
            //
            // No refresh will ever be recorded for this table here, so
            // close the completion signal: the schedule-creation path and
            // every other caller resolves at once instead of waiting on a
            // refresh that cannot arrive. Dataset readiness is a separate
            // concern handled above.
            refresh_completion.close();
            (None, None)
        } else {
            (
                refresher
                    .start(acceleration_refresh_mode)
                    .await
                    .map_err(|source| AcceleratedTableBuilderError::FailedAfterStart { source })?,
                refresh_trigger,
            )
        };
        let mut handlers = refresher.take_background_tasks();
        let initial_snapshot = refresher.take_initial_snapshot();
        let refresher = Arc::new(refresher);
        if let Some(refresh_handle) = refresh_handle {
            if let Some(SharedAcceleration::Writer { writes, reload, .. }) = &self.shared {
                handlers.push(tokio::spawn(stop_refresh_when_writes_stop(
                    writes.clone(),
                    refresh_handle.abort_handle(),
                    Arc::clone(reload),
                    self.dataset_name.clone(),
                )));
            }
            handlers.push(refresh_handle);
        }
        let mut initial_load_record = None;
        match &self.shared {
            Some(SharedAcceleration::Replica { initial_load, .. }) => {
                refresher.await_index_replay(first_replay.is_none());
                handlers.push(tokio::spawn(wait_for_writer_load(
                    Arc::clone(initial_load),
                    Arc::clone(&refresher),
                    Arc::clone(&self.runtime_status),
                    self.dataset_name.clone(),
                    kind,
                    first_replay,
                )));
            }
            Some(SharedAcceleration::Writer {
                initial_load,
                writes,
                ..
            }) => {
                initial_load_record = Some(InitialLoadRecord {
                    task: tokio::spawn(record_initial_load(
                        Arc::clone(initial_load),
                        writes.clone(),
                        Arc::clone(&refresher),
                        self.dataset_name.clone(),
                    )),
                    writes: writes.clone(),
                    refresher: Arc::clone(&refresher),
                });
            }
            Some(SharedAcceleration::ReadReplica { .. }) | None => {}
        }

        // In caching mode, `on_zero_results` is effectively a no-op: the
        // caching scan already treats a zero-row accelerator result (whether
        // because the cache is empty or because the user's predicate
        // eliminated every cached row) as a cache miss and fetches the source.
        // Warn only when it is not `return_empty`: that is what an omitted
        // setting deserializes to, so warning on it fires for every caching
        // dataset and asks users to remove a setting they never wrote.
        if refresh_mode == RefreshMode::Caching
            && !matches!(self.zero_results_action, ZeroResultsAction::ReturnEmpty)
        {
            tracing::warn!(
                "Dataset {dataset}: `on_zero_results` is ignored when `refresh_mode: caching` is set. \
                 Caching mode always queries the source on a cache miss. \
                 Remove `on_zero_results` from the dataset configuration to silence this warning. \
                 For details, visit: https://spiceai.org/docs/components/data-accelerators/data-refresh#refresh-modes",
                dataset = self.dataset_name,
            );
        }

        if let Some(receiver) = batch_write_rx {
            handlers.push(caching::spawn_batched_cache_write_task(
                receiver,
                Arc::clone(&self.accelerator),
                self.dataset_name.clone(),
                Arc::clone(&self.accelerator_write_mutex),
                Arc::clone(&in_flight_revalidations),
                Arc::clone(&last_updated_at),
                Arc::clone(&self.runtime_status),
            ));
        }

        // A caching accelerator is bounded by `caching_eviction` as a computed
        // retention policy rather than by a loop of its own, so the cache is
        // swept by the same ticker, write lock and index-aware delete every
        // other dataset uses. Attached before the retention task is spawned
        // below.
        let fallback_retention_keep =
            if matches!(self.zero_results_action, ZeroResultsAction::UseSource)
                && refresh_mode != RefreshMode::Caching
            {
                match self.fallback_retention_keep.clone() {
                    Some(keep) => Some(keep),
                    None => fallback_retention::FallbackRetentionKeep::from_configured(
                        self.retention.as_ref(),
                        None,
                    )
                    .ok()
                    .flatten(),
                }
            } else {
                None
            };

        let retention = if refresh_mode == RefreshMode::Caching {
            Some(caching_eviction::retention(
                caching_eviction::CacheLimits {
                    max_size_bytes: self.caching_max_size_bytes,
                    max_items: self.caching_max_items,
                    ttl: self.caching_ttl,
                    stale_while_revalidate: self.caching_stale_while_revalidate_ttl,
                    stale_if_error: self.caching_stale_if_error,
                },
                self.retention,
                &self.accelerator,
                &self.dataset_name,
                &self.io_runtime,
            ))
        } else {
            self.retention
        };

        // Retention deletes rows: the instance that writes the acceleration
        // runs it, and a replica serves what that instance kept.
        if let Some(retention) = retention.filter(|_| !replica) {
            let retention_check_handle = tokio::spawn(AcceleratedTable::start_retention_check(
                self.dataset_name.clone(),
                Arc::clone(&self.accelerator),
                Arc::clone(&self.federated),
                retention,
                self.caching.clone(),
                self.io_runtime.clone(),
                Arc::clone(&self.accelerator_write_mutex),
            ));
            handlers.push(retention_check_handle);
        }

        // Spawn size metrics task for file-based accelerators
        if let Some(ref layout) = self.acceleration_layout
            && layout.is_enabled()
        {
            let size_metrics_handle = tokio::spawn(AcceleratedTable::start_size_metrics_task(
                self.dataset_name.clone(),
                layout.clone(),
            ));
            handlers.push(size_metrics_handle);
        }

        // If the table should be ready immediately, mark it as ready.
        // For `OnSchemaResolved`, the dataset is marked ready once the federated source's schema
        // has been resolved (its `TableProvider` has been successfully resolved, which also implies
        // access to the source has been verified). For an immediate federated table this has already
        // occurred synchronously before the builder ran, so we can mark it ready here. For a deferred
        // federated table we spawn a background task that waits for the deferred provider to resolve
        // before marking the dataset ready.
        match self.ready_state {
            ReadyState::OnRegistration => {
                self.runtime_status
                    .update_dataset(&self.dataset_name, status::ComponentStatus::Ready);
            }
            ReadyState::OnSchemaResolved => match &*self.federated {
                FederatedTable::Immediate(_) => {
                    self.runtime_status
                        .update_dataset(&self.dataset_name, status::ComponentStatus::Ready);
                }
                FederatedTable::Deferred(_) => {
                    let runtime_status = Arc::clone(&self.runtime_status);
                    let dataset_name = self.dataset_name.clone();
                    let federated = Arc::clone(&self.federated);
                    let wait_handle = tokio::spawn(async move {
                        // Wait for the source to be reached: the deferred provider's first
                        // successful read of it, even when the schema it reports differs
                        // from the acceleration's and the provider keeps retrying (the
                        // dataset serves the acceleration's schema meanwhile). If the task
                        // ends without reaching the source (e.g. shutdown), leave the status
                        // untouched instead of reporting a misleading `Ready`.
                        if !federated.wait_for_source_reached().await {
                            tracing::warn!(
                                "Deferred federated provider for dataset {dataset_name} did not reach its source; leaving dataset status unchanged"
                            );
                            return;
                        }
                        // If the refresh path has already marked the dataset as `Error`
                        // (e.g. the initial refresh failed quickly), don't overwrite it
                        // with `Ready` — schema-resolution readiness must not mask refresh
                        // failures that are surfaced via dataset status and metrics.
                        let current_status =
                            runtime_status.get_component_status(&format!("dataset:{dataset_name}"));
                        if matches!(current_status, Some(status::ComponentStatus::Error(_))) {
                            tracing::debug!(
                                "Deferred federated provider for dataset {dataset_name} reached its source, but dataset status is already Error; leaving dataset status unchanged"
                            );
                        } else {
                            runtime_status
                                .update_dataset(&dataset_name, status::ComponentStatus::Ready);
                        }
                    });
                    handlers.push(wait_handle);
                }
            },
            ReadyState::OnLoad => {}
        }

        // Started here rather than where it was built, so it is aborted on drop
        // with the other handlers.
        if let Some(worker) = write_back_worker {
            debug_assert!(
                matches!(write_mode, WriteMode::WriteBack),
                "a delivery worker was built for a table that did not resolve to write-back"
            );
            handlers.push(worker.start());
        }

        let table = AcceleratedTable {
            dataset_name: self.dataset_name,
            accelerator: self.accelerator,
            change_sink,
            federated: self.federated,
            refresh_trigger,
            partition_scope: self.partition_scope,
            reload_trigger,
            handlers: parking_lot::Mutex::new(handlers),
            shared_writes: match &self.shared {
                Some(SharedAcceleration::Writer { writes, .. }) => Some(writes.clone()),
                // A replica never writes the acceleration.
                Some(
                    SharedAcceleration::Replica { .. } | SharedAcceleration::ReadReplica { .. },
                ) => Some(tokio::sync::watch::channel(false).1),
                None => None,
            },
            replica_writer: match &self.shared {
                Some(SharedAcceleration::Replica { writer, .. }) if manually_refreshed => {
                    Some(writer.clone())
                }
                Some(
                    SharedAcceleration::Replica { .. }
                    | SharedAcceleration::Writer { .. }
                    | SharedAcceleration::ReadReplica { .. },
                )
                | None => None,
            },
            read_replica_of: match &self.shared {
                Some(SharedAcceleration::ReadReplica { recorded_address }) => {
                    Some(Arc::clone(recorded_address))
                }
                _ => None,
            },
            initial_snapshot: parking_lot::Mutex::new(initial_snapshot),
            initial_load_record: parking_lot::Mutex::new(initial_load_record),
            changes_drain: std::sync::OnceLock::new(),
            zero_results_action: self.zero_results_action,
            ready_state: self.ready_state,
            refresh_params,
            refresh_mode,
            refresher,
            disable_federation: self.disable_federation,
            write_mode,
            source_rows: self.source_rows,
            synchronized_with: self.synchronize_with,
            synchronized_children: Arc::new(RwLock::new(Vec::new())),
            cache_children_closed: Arc::new(AtomicBool::new(false)),
            cache_ttl: self.caching_ttl,
            cache_stale_while_revalidate_ttl: self.caching_stale_while_revalidate_ttl,
            cache_stale_if_error: self.caching_stale_if_error,
            io_runtime: self.io_runtime,
            accelerator_write_mutex: self.accelerator_write_mutex,
            needs_index_repair: Arc::new(AtomicBool::new(false)),
            in_flight_revalidations,
            last_updated_at,
            batch_write_tx,
            cluster_role: self.cluster_role,
            user_facing_schema: self.user_facing_schema,
            fallback_retention_keep,
            cluster_rows: self.cluster_rows,
            kind,
            full_text: self.full_text,
            append_grouping: self.append_grouping,
            concurrent_direct_writes: self.concurrent_direct_writes,
            source_contract: self.source_contract,
        };
        if let Some(prepared_child) = prepared_child {
            let rows = prepared_child.publish().map_err(|source| {
                AcceleratedTableBuilderError::FailedAfterStart {
                    source: Error::FailedToWriteData { source },
                }
            })?;
            if let Some(synchronize_with) = &table.synchronized_with {
                if rows > 0 {
                    tracing::info!(
                        "Initialized caching child {} with {} rows from parent {}",
                        table.dataset_name,
                        rows,
                        synchronize_with.parent_dataset_name()
                    );
                }
                tracing::info!(
                    "Registered caching child {} with parent {}",
                    table.dataset_name,
                    synchronize_with.parent_dataset_name()
                );
            }
        }
        Ok(table)
    }
}

/// Serializes background `dataset_acceleration_size_bytes` filesystem walks across all
/// accelerated tables so many datasets registering or ticking together never launch a
/// simultaneous disk IOPS stampede or consume the blocking thread pool.
static SIZE_METRICS_SEMAPHORE: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(1)));

struct CancelFlagGuard(Arc<AtomicBool>);

impl Drop for CancelFlagGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

async fn run_serialized_blocking<F, T>(
    semaphore: Arc<Semaphore>,
    f: F,
) -> Result<T, tokio::task::JoinError>
where
    F: FnOnce(&AtomicBool) -> T + Send + 'static,
    T: Send + 'static,
{
    let Ok(permit) = semaphore.acquire_owned().await else {
        return tokio::task::spawn_blocking(move || f(&AtomicBool::new(true))).await;
    };
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let _cancel_guard = CancelFlagGuard(Arc::clone(&cancel_flag));
    tokio::task::spawn_blocking(move || {
        // Keep the permit alive until the blocking closure finishes (or observes
        // `cancel_flag` and exits early if the awaiting future is dropped).
        let _permit = permit;
        f(&cancel_flag)
    })
    .await
}

async fn measure_layout_size_blocking(
    layout: runtime_acceleration::snapshot::AccelerationLayout,
) -> Result<Option<u64>, tokio::task::JoinError> {
    run_serialized_blocking(Arc::clone(&SIZE_METRICS_SEMAPHORE), move |cancelled| {
        layout.total_size_with_cancel(cancelled)
    })
    .await
}

impl AcceleratedTable {
    #[must_use]
    pub fn change_sink(&self) -> Option<&runtime_acceleration::change_sink::ChangeSink> {
        self.change_sink.as_ref()
    }

    /// Whether the table holds only this node's own data. See [`Builder::node_local`].
    #[must_use]
    pub fn is_node_local(&self) -> bool {
        self.cluster_rows == ClusterRows::NodeLocal
    }

    /// Whether a cluster's executors share this acceleration. See
    /// [`Builder::executors_share`].
    #[must_use]
    pub fn executors_share(&self) -> bool {
        self.cluster_rows == ClusterRows::Shared
    }

    /// Whether the table accelerates a view rather than a dataset, so its
    /// status is reported as the view's.
    #[must_use]
    pub fn serves_view(&self) -> bool {
        self.kind == ComponentKind::View
    }

    /// Fence new cache work, stop producers, and drain accepted work before
    /// closing storage. Repeated callers observe the same cancellation-independent result.
    #[must_use]
    pub fn begin_changes_drain(&self) -> runtime_acceleration::change_sink::Publication {
        self.changes_drain
            .get_or_init(|| {
                self.cache_children_closed.store(true, Ordering::Release);
                let children = Arc::clone(&self.synchronized_children);
                let cache_work = self
                    .batch_write_tx
                    .as_ref()
                    .and_then(caching::CacheWriteSender::begin_drain);
                let sink = self.change_sink.clone();
                // Accepted cache jobs can still be fetching or preparing input.
                // Their sink must remain open until they have published.
                let publication = if cache_work.is_none() {
                    sink.as_ref()
                        .map(runtime_acceleration::change_sink::ChangeSink::begin_close)
                } else {
                    None
                };
                let handlers = std::mem::take(&mut *self.handlers.lock());
                for handler in &handlers {
                    handler.abort();
                }
                let initial_snapshot = self.initial_snapshot.lock().take();
                let initial_load_record = self.initial_load_record.lock().take();
                let dataset = self.dataset_name.clone();
                let synchronized = (self.refresh_mode == RefreshMode::Caching)
                    .then(|| self.synchronized_with.clone())
                    .flatten();
                let claims = Arc::clone(&self.in_flight_revalidations);
                let shared_writes = self.shared_writes.clone();
                let accelerator = Arc::clone(&self.accelerator);
                let refresh_write = Arc::clone(&self.refresher.refresh_write);
                let runtime_status = Arc::clone(self.refresher.runtime_status());
                let (sender, receiver) = tokio::sync::watch::channel(None);
                self.io_runtime.spawn(async move {
                    let mut producer_failure = None;
                    for handler in handlers {
                        if let Err(error) = handler.await
                            && !error.is_cancelled()
                        {
                            producer_failure = Some(DataFusionError::Execution(format!(
                                "Failed to stop change ingestion for dataset '{dataset}': {error}"
                            )));
                        }
                    }
                    if let Some(record) = initial_load_record {
                        record.finish().await;
                    }
                    // A save can outlive its refresh runner. The replacement must
                    // see its commit before deciding which rows to append.
                    if !runtime_status.is_shutdown() {
                        drop(refresh_write.lock().await);
                    }
                    // A started initial-load snapshot reads this generation's
                    // storage, so it finishes before that storage closes.
                    if let Some(snapshot) = initial_snapshot
                        && let Err(error) = snapshot.finish().await
                        && !error.is_cancelled()
                    {
                        producer_failure = Some(DataFusionError::Execution(format!(
                            "The initial snapshot of dataset '{dataset}' failed: {error}"
                        )));
                    }
                    if let Some(cache_work) = cache_work {
                        cache_work.wait().await;
                    }
                    let publication = publication.or_else(|| {
                        sink.as_ref()
                            .map(runtime_acceleration::change_sink::ChangeSink::begin_close)
                    });
                    let storage_result = match publication {
                        Some(publication) => publication.wait().await,
                        None => Ok(()),
                    };
                    // Another instance writes the acceleration now: what this
                    // table accepted but did not commit was never acknowledged
                    // to its source, and the new writer resumes from the last
                    // commit, so a publication the storage refused is expected.
                    let storage_result = match (storage_result, &shared_writes) {
                        (Err(error), Some(writes)) if !*writes.borrow() => {
                            tracing::debug!(
                                "Dataset '{dataset}' is written by another instance, so the changes it had not saved are left to that instance: {error}"
                            );
                            Ok(())
                        }
                        (result, _) => result,
                    };
                    // A write's outcome could not be learned, so the table
                    // refuses every write and query until it is reloaded, and
                    // nothing it had not saved can be saved any more: its close
                    // fails, whatever the error. None of those changes was
                    // acknowledged to its source or its writer, and the table
                    // that replaces this one reads what its catalog committed,
                    // so the failure is expected, and failing the drain would
                    // keep the dataset fenced until a restart. A close that
                    // fails while every table still serves keeps the failure.
                    let storage_result = match storage_result {
                        Err(error)
                            if write::dual_write::cayenne_refuses_work_until_reload(
                                &accelerator,
                            )
                            .await =>
                        {
                            tracing::debug!(
                                "Dataset '{dataset}' is reopened from what its location committed, so the changes it had not saved are dropped: {error}"
                            );
                            Ok(())
                        }
                        result => result,
                    };
                    // A change this table could not store, while its lease
                    // could not be confirmed or after this instance took the
                    // dataset over again, failed its change stream: the
                    // close returns that failure without saving what the
                    // table buffered. In the object-native location those
                    // changes settle, committed or failed, and the
                    // location's state is read back, so none can land after
                    // the table that replaces this one opens, and that table
                    // holds every change that committed. Its source resumes
                    // from the position committed with them: nothing it had
                    // not saved was acknowledged. Elsewhere, for a failure
                    // while the lease stayed confirmed, or while the state
                    // stays unreadable, the failure keeps the dataset fenced.
                    // At shutdown nothing replaces it, so it does not wait.
                    let storage_result = match storage_result {
                        Err(error)
                            if !runtime_status.is_shutdown()
                                && write::dual_write::cayenne_settle_before_replacement(
                                &accelerator,
                            )
                            .await =>
                        {
                            tracing::debug!(
                                "Dataset '{dataset}' is replaced by a table that reads what its location committed, so the changes it could not save are dropped: {error}"
                            );
                            Ok(())
                        }
                        result => result,
                    };
                    // The accelerator's own background maintenance — compaction,
                    // sweeps, checkpoints — is not a change producer, so nothing
                    // above stops it, and the generation that replaces this one
                    // opens the same storage. Stop it once ingest has drained, so
                    // the two instances never maintain one table at once (#11581).
                    write::dual_write::quiesce_cayenne_maintenance(&accelerator).await;
                    // Initialization owns the registry write guard. The admission
                    // fence prevents a later initializer from attaching a child.
                    drop(children.write().await);
                    if let Some(synchronized) = synchronized {
                        synchronized.unregister_cache_child(&claims).await;
                    }
                    let failures: Vec<_> = [storage_result.err(), producer_failure]
                        .into_iter()
                        .flatten()
                        .collect();
                    let result = if failures.is_empty() {
                        Ok(())
                    } else {
                        Err(DataFusionError::Collection(failures))
                    };
                    sender.send_replace(Some(result.map_err(Arc::new)));
                });
                runtime_acceleration::change_sink::Publication::Pending(receiver)
            })
            .clone()
    }

    /// Stop producers and drain accepted changes before the storage target can
    /// be removed or rebound. Cancellation stops waiting, not the owned drain.
    ///
    /// # Errors
    ///
    /// Returns every producer and storage failure the drain observed.
    pub async fn drain_changes(&self) -> DataFusionResult<()> {
        self.begin_changes_drain().wait().await
    }

    /// `federated_source` names where the rows come from: the connector, or
    /// [`VIEW_FEDERATED_SOURCE`] for an accelerated view.
    pub fn builder(
        runtime_status: Arc<status::RuntimeStatus>,
        dataset_name: TableReference,
        federated: Arc<FederatedTable>,
        federated_source: String,
        accelerator: Arc<dyn TableProvider>,
        refresh: refresh::Refresh,
        io_runtime: Handle,
    ) -> Builder {
        Builder::new(
            runtime_status,
            dataset_name,
            federated,
            federated_source,
            accelerator,
            refresh,
            io_runtime,
        )
    }

    /// Periodically emits the `dataset_acceleration_size_bytes` metric for file-based accelerators.
    ///
    /// Directory walks run on the blocking thread pool and are serialized behind a single
    /// process-wide permit so many datasets starting up or ticking together neither block
    /// `Tokio` worker threads nor stampede disk IOPS.
    pub(crate) async fn start_size_metrics_task(
        dataset_name: TableReference,
        layout: runtime_acceleration::snapshot::AccelerationLayout,
    ) {
        let mut interval = tokio::time::interval(Duration::from_mins(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            interval.tick().await;

            match measure_layout_size_blocking(layout.clone()).await {
                Ok(Some(size)) => {
                    metrics::SIZE_BYTES
                        .record(size, &[KeyValue::new("dataset", dataset_name.to_string())]);
                }
                Ok(None) => break,
                Err(err) if err.is_cancelled() => break,
                Err(err) => {
                    tracing::warn!(
                        dataset = %dataset_name,
                        error = %err,
                        "Failed to measure accelerated dataset size"
                    );
                }
            }
        }
    }

    #[must_use]
    pub fn refresher(&self) -> Arc<refresh::Refresher> {
        Arc::clone(&self.refresher)
    }

    #[must_use]
    pub fn refresh_params(&self) -> Arc<RwLock<refresh::Refresh>> {
        Arc::clone(&self.refresh_params)
    }

    #[must_use]
    pub fn refresh_trigger(&self) -> Option<&mpsc::Sender<Option<RefreshOverrides>>> {
        match &self.synchronized_with {
            Some(_) => None,
            None => self.refresh_trigger.as_ref(),
        }
    }

    /// Checks one-off refresh overrides against this dataset: the mode must be one an
    /// on-demand refresh can run, and one that keeps the written rows of a table whose
    /// source reads none, and a `refresh_sql` must parse and select the dataset's
    /// `time_column`, as the spicepod's `refresh_sql` must at startup.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidRefreshOverrides`] describing the first problem found.
    pub async fn validate_refresh_overrides(&self, overrides: &RefreshOverrides) -> Result<()> {
        self.refuse_read_replica_refresh()?;
        let refresh = self.refresh_params.read().await.clone();
        if self.source_rows == SourceRows::None {
            overrides
                .validate_keeps_written_rows(&self.dataset_name, &refresh)
                .context(InvalidRefreshOverridesSnafu)?;
        }
        let has_primary_key = self.accelerator.constraints().is_some_and(|constraints| {
            !get_primary_keys_from_constraints(constraints, &self.accelerator.schema()).is_empty()
        });
        overrides
            .validate_append_keys(&refresh, has_primary_key)
            .context(InvalidRefreshOverridesSnafu)?;
        overrides
            .validate_for(&self.dataset_name, &refresh, self.federated.schema())
            .context(InvalidRefreshOverridesSnafu)
    }

    /// # Errors
    ///
    /// Returns an error if the table has no refresh trigger (it is not configured
    /// for refreshes) or the refresh task has already stopped.
    pub async fn trigger_refresh(&self, overrides: Option<RefreshOverrides>) -> Result<()> {
        self.refuse_read_replica_refresh()?;
        if let Some(refresh_trigger) = self.refresh_trigger() {
            // Rejected here, before anything is queued, so the caller learns of it: the
            // worker would otherwise fail the refresh after the request was accepted.
            if let Some(overrides) = &overrides {
                self.validate_refresh_overrides(overrides).await?;
            }
            refresh_trigger
                .send(overrides)
                .await
                .context(FailedToTriggerRefreshSnafu)?;
        } else {
            if let Some(synchronized_with) = &self.synchronized_with {
                RefreshNotSupportedForChildTableSnafu {
                    parent_dataset: synchronized_with.parent_dataset_name(),
                }
                .fail()?;
            }
            if let Some(writer) = &self.replica_writer {
                RefreshOnReplicaSnafu {
                    writer: writer.borrow().clone(),
                    own_instance: util::instance_id::instance_id(),
                }
                .fail()?;
            }
            ManualRefreshIsNotSupportedSnafu.fail()?;
        }

        Ok(())
    }

    /// Address of the original state location when this table serves a copy.
    #[must_use]
    pub fn read_replica_of(&self) -> Option<&Arc<str>> {
        self.read_replica_of.as_ref()
    }

    /// Whether this table takes this instance's writes to an acceleration shared through
    /// one location, which one built as a replica never does. `None` if it is not shared.
    #[must_use]
    pub fn takes_shared_writes(&self) -> Option<bool> {
        self.shared_writes.as_ref().map(|writes| *writes.borrow())
    }

    fn refuse_read_replica_refresh(&self) -> Result<()> {
        if let Some(recorded_address) = &self.read_replica_of {
            return Err(Error::RefreshOnReadReplica {
                dataset: self.dataset_name.to_string(),
                recorded_address: Arc::clone(recorded_address),
            });
        }
        Ok(())
    }

    fn refuse_read_replica_write(&self) -> DataFusionResult<()> {
        if let Some(recorded_address) = &self.read_replica_of {
            return Err(DataFusionError::Execution(
                status::read_replica_write_message(
                    &self.dataset_name.to_string(),
                    recorded_address,
                ),
            ));
        }
        Ok(())
    }

    /// Reloads the partitions a cluster executor serves for a change-stream
    /// acceleration after they changed. The waiter it returns is answered by that
    /// reload, not by changes the stream applies meanwhile.
    ///
    /// Returns `None` for an acceleration without a partition scope, which
    /// refreshes through [`Self::trigger_refresh`].
    ///
    /// # Errors
    ///
    /// Returns an error if the change stream has stopped.
    pub async fn trigger_reload(&self) -> Result<Option<RefreshCompletionWaiter>> {
        self.refuse_read_replica_refresh()?;
        let (Some(trigger), Some(completion)) =
            (&self.reload_trigger, self.refresher.refresh_completion())
        else {
            return Ok(None);
        };
        let id = completion.issue();
        let waiter = completion.waiter_for(id);
        if trigger.send(id).await.is_err() {
            completion.record_terminal_failure(id);
            return ReloadWorkerStoppedSnafu.fail();
        }
        Ok(Some(waiter))
    }

    #[must_use]
    pub fn get_federated_table(&self) -> Arc<FederatedTable> {
        Arc::clone(&self.federated)
    }

    #[must_use]
    pub fn get_federated_table_ref(&self) -> &Arc<FederatedTable> {
        &self.federated
    }

    /// The name of the dataset this table was built for, as the dataset loaded with it.
    #[must_use]
    pub fn dataset_name(&self) -> &TableReference {
        &self.dataset_name
    }

    /// What the connector this table was built from holds ([`Builder::source_contract`]), when
    /// the runtime recorded one of type `T`.
    #[must_use]
    pub fn source_contract<T: 'static>(&self) -> Option<&T> {
        self.source_contract.as_deref()?.downcast_ref()
    }

    /// How a scan of this table must be served, given how far the initial
    /// accelerated load has progressed.
    ///
    /// [`TableProvider::scan`] consults this, and so may callers that want to
    /// reject a request before doing expensive work (search embeds its query
    /// text while building the plan, so it would otherwise pay for an embedding
    /// round trip only to hit [`ScanReadiness::NotReady`] at physical planning).
    /// Keeping the decision here means the two can never disagree.
    #[must_use]
    pub fn scan_readiness(&self) -> ScanReadiness {
        scan_readiness_for(
            self.cluster_role.as_ref(),
            self.refresher().initial_load_completed(),
            self.refresh_mode,
            self.ready_state,
        )
    }

    /// Whether the table was built with [`Builder::full_text_awaits_source`].
    #[must_use]
    pub fn full_text_awaits_source(&self) -> bool {
        self.full_text == FullTextIndex::AwaitsSource
    }

    /// The error a scan would fail with while the initial load is still in
    /// flight, or `None` when a scan can be served.
    #[must_use]
    pub fn not_ready_error(&self) -> Option<DataFusionError> {
        match self.scan_readiness() {
            ScanReadiness::NotReady => Some(self.acceleration_not_ready_error()),
            ScanReadiness::Accelerated
            | ScanReadiness::Scheduler
            | ScanReadiness::ReadyStateFallback => None,
        }
    }

    /// The error a full-text search must fail with because this instance's index does not
    /// hold the table's rows, or `None` when it does or the table has no such index. A
    /// scheduler searches through its executors, whose indexes answer for themselves.
    #[must_use]
    pub fn full_text_unavailable_error(&self) -> Option<DataFusionError> {
        if self.scan_readiness() == ScanReadiness::Scheduler {
            return None;
        }
        // A replica's index attaches with its source too, and is filled then.
        if self.full_text == FullTextIndex::AwaitsSource
            || (self.full_text == FullTextIndex::PerInstance && self.refresher.source_pending())
        {
            return Some(DataFusionError::External(
                SpiceExternalError::full_text_index_awaits_source(
                    self.dataset_name.to_string(),
                    self.federated.deferral_cause(),
                ),
            ));
        }
        let loading = self.full_text == FullTextIndex::PerInstance
            && self.scan_readiness() != ScanReadiness::Accelerated;
        (loading || !self.refresher.indexes_filled()).then(|| self.acceleration_not_ready_error())
    }

    /// The error a search would fail with: that of a scan, or, on an instance that
    /// joined the writer, until its search indexes hold the rows a scan returns.
    #[must_use]
    pub fn search_not_ready_error(&self) -> Option<DataFusionError> {
        self.not_ready_error().or_else(|| {
            self.refresher()
                .search_indexes_behind()
                .then(|| self.acceleration_not_ready_error())
        })
    }

    fn acceleration_not_ready_error(&self) -> DataFusionError {
        DataFusionError::External(SpiceExternalError::acceleration_not_ready(
            self.dataset_name.to_string(),
        ))
    }

    #[must_use]
    pub fn is_dual_write(&self) -> bool {
        self.write_mode.is_dual_write()
    }

    /// Whether writes are directed to the local accelerator only (a source
    /// that discards writes, `sink`). Conditional-commit transactions
    /// require this: their staging + atomic publish live in the accelerator
    /// write path, which the write-through/write-back/dual-write modes bypass.
    #[must_use]
    pub fn is_accelerator_only(&self) -> bool {
        matches!(self.write_mode, WriteMode::AcceleratorOnly)
    }

    /// The lock every write to this table's accelerator holds for its whole
    /// length. `#[doc(hidden)]` for integration tests that hold a write back
    /// behind it; not a stable API.
    #[doc(hidden)]
    #[must_use]
    pub fn accelerator_write_lock(
        &self,
    ) -> Arc<runtime_acceleration::write_lock::AcceleratorWriteLock> {
        Arc::clone(&self.accelerator_write_mutex)
    }

    /// How concurrent appends to this table may be written together (see
    /// [`Builder::groups_appends_by`]), or `None` when they must each be written
    /// alone: the table was not built for it, or its writes do not go to the
    /// accelerator alone.
    #[must_use]
    pub fn append_grouping(&self) -> Option<&Arc<AppendGrouping>> {
        if !self.is_accelerator_only() || self.refresh_mode == RefreshMode::Snapshot {
            return None;
        }
        self.append_grouping.as_ref()
    }

    /// Whether writes go to the federated source, from which the refresh
    /// propagates them to the accelerator.
    #[must_use]
    pub fn is_write_through(&self) -> bool {
        matches!(self.write_mode, WriteMode::WriteThrough)
    }

    /// Why `operation` is refused on this node, if it is: on a scheduler, a table whose
    /// writes go only to the accelerator. Executors hold the acceleration and serve every
    /// read; the scheduler's own accelerator is never loaded or read, so the write would
    /// be lost.
    #[must_use]
    pub fn scheduler_write_refusal(&self, operation: &str) -> Option<String> {
        (self.is_accelerator_only()
            && !self.is_node_local()
            && matches!(self.cluster_role, Some(ClusterRole::Scheduler)))
        .then(|| {
            format!(
                "{operation} on {} is not supported on a cluster scheduler: its writes go only to the acceleration, which the executors hold",
                self.dataset_name
            )
        })
    }

    fn refuse_accelerator_only_write_on_scheduler(&self, operation: &str) -> DataFusionResult<()> {
        match self.scheduler_write_refusal(operation) {
            Some(refusal) => Err(datafusion::error::DataFusionError::Plan(refusal)),
            None => Ok(()),
        }
    }

    /// Durable federated write-back (#11838): `WriteMode::WriteBack` backed by a
    /// Cayenne Staged accelerator whose commit path marks dirty keys. Writes
    /// commit to the accelerator (staged/gated) and a per-table worker reconciles
    /// them to the source, so — like accelerator-only — a gated transaction may
    /// safely stage against it.
    #[must_use]
    pub fn is_durable_write_back(&self) -> bool {
        matches!(self.write_mode, WriteMode::WriteBack)
            && crate::accelerated::write::dual_write::extract_cayenne_write_target(
                &self.accelerator,
            )
            .is_some_and(|target| match target {
                crate::accelerated::write::CayenneWriteTarget::Staged(provider) => {
                    provider.is_durable_write_back()
                }
                crate::accelerated::write::CayenneWriteTarget::Partitioned(_) => false,
            })
    }

    #[must_use]
    pub fn get_accelerator(&self) -> Arc<dyn TableProvider> {
        Arc::clone(&self.accelerator)
    }

    /// The schema this table presents to query planning.
    ///
    /// In caching mode the storage schema carries a hidden namespace column, so
    /// what users see is not what the accelerator stores.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        if let Some(s) = self.user_facing_schema.as_ref() {
            return Arc::clone(s);
        }
        self.accelerator.schema()
    }

    /// Presents this accelerated table as a layered [`SpiceTable`].
    ///
    /// The table beneath is this table's own accelerator, so the layer and its
    /// `below` cannot disagree about which provider composition runs against.
    #[must_use]
    pub fn into_table(self: Arc<Self>) -> Arc<SpiceTable> {
        let accelerator = Arc::clone(&self.accelerator);
        SpiceTable::over(self, accelerator)
    }

    #[must_use]
    pub fn get_accelerator_ref(&self) -> &Arc<dyn TableProvider> {
        &self.accelerator
    }

    /// The storage provider when this scan can only be served directly from it.
    #[must_use]
    pub fn direct_scan_provider(&self) -> Option<&Arc<dyn TableProvider>> {
        (self.refresh_mode != RefreshMode::Caching
            && matches!(self.zero_results_action, ZeroResultsAction::ReturnEmpty)
            && self.scan_readiness() == ScanReadiness::Accelerated)
            .then_some(self.get_accelerator_ref())
    }

    /// Get the list of synchronized child accelerators for caching mode.
    #[must_use]
    pub fn synchronized_children(&self) -> caching::SynchronizedChildren {
        Arc::clone(&self.synchronized_children)
    }

    /// # Errors
    ///
    /// Returns an error if `refresh_sql` does not plan against the dataset's schema,
    /// or the refresh task cannot be notified of the change.
    pub async fn update_refresh_sql(&self, mut refresh_sql: refresh::RefreshSQL) -> Result<()> {
        self.refuse_read_replica_refresh()?;
        let dataset_name = &self.dataset_name;

        let mut refresh = self.refresh_params.write().await;
        // Preserve existing partition filters when updating user SQL, including
        // an empty ("no partitions assigned — load no rows") assignment.
        let existing_partition_filters = refresh
            .sql
            .as_ref()
            .and_then(|s| s.partition_filters().map(<[_]>::to_vec));

        if let Some(filters) = existing_partition_filters {
            refresh_sql.set_partition_filters(Some(filters));
        }
        if !is_spice_internal_dataset(&self.dataset_name) {
            tracing::info!(
                "[refresh] Updated refresh SQL for {dataset_name} to {}",
                refresh_sql.display_sql()
            );
        }
        refresh.sql = Some(refresh_sql);

        Ok(())
    }

    /// Update only the partition filters on the refresh SQL, preserving user SQL parts.
    ///
    /// `filters` uses the three-state `RefreshSQL` partition-filter semantics:
    /// `None` (not partition-scoped, retrieve everything), `Some(filters)` (the
    /// assigned partitions), or `Some(empty)` (no partitions assigned — load no
    /// rows). The full or append refreshes after it reload the acceleration until one succeeds
    /// (see `Refresh::owe_reload`).
    /// # Errors
    ///
    /// Returns an error if the refresh task cannot be notified of the new filters.
    pub async fn update_partition_filters(
        &self,
        filters: Option<Vec<datafusion_expr::Expr>>,
    ) -> Result<()> {
        self.refuse_read_replica_refresh()?;
        if let Some(scope) = &self.partition_scope {
            scope.set(
                filters
                    .clone()
                    .unwrap_or_else(|| vec![datafusion_expr::lit(true)]),
            );
        }
        let mut refresh = self.refresh_params.write().await;
        if let Some(ref mut sql) = refresh.sql {
            sql.set_partition_filters(filters);
        } else {
            // No user SQL, but we still need partition filters.
            // Create a minimal RefreshSQL with All columns and only partition filters.
            let mut sql = crate::accelerated::refresh::RefreshSQL::new(
                self.dataset_name.clone(),
                crate::accelerated::refresh::RefreshSQLColumns::All,
                vec![],
                None,
            );
            sql.set_partition_filters(filters);
            refresh.sql = Some(sql);
        }
        refresh.owe_reload();
        Ok(())
    }

    /// Returns the subset of filters that the accelerator does not fully support
    /// (i.e., `Inexact` or `Unsupported`) and need to be re-applied after scanning.
    fn get_filters_to_reapply(&self, filters: &[Expr]) -> DataFusionResult<Vec<Expr>> {
        if filters.is_empty() {
            return Ok(Vec::new());
        }

        let filter_refs: Vec<&Expr> = filters.iter().collect();
        let pushdown_support = self.accelerator.supports_filters_pushdown(&filter_refs)?;
        if pushdown_support.len() != filters.len() {
            return Err(DataFusionError::Internal(
                "Accelerator returned an incomplete filter-pushdown classification".into(),
            ));
        }

        let filters_to_reapply: Vec<Expr> = filters
            .iter()
            .zip(pushdown_support.iter())
            .filter_map(|(filter, support)| match support {
                TableProviderFilterPushDown::Exact => None,
                TableProviderFilterPushDown::Inexact | TableProviderFilterPushDown::Unsupported => {
                    Some(filter.clone())
                }
            })
            .collect();

        Ok(filters_to_reapply)
    }

    fn update_last_updated_at(&self) {
        Self::set_timestamp_to_now(&self.last_updated_at);
    }

    /// Sets an `AtomicI64` timestamp to the current time in milliseconds.
    /// Used by both `AcceleratedTable` instance methods and the caching background task.
    #[expect(clippy::cast_possible_truncation)]
    pub(crate) fn set_timestamp_to_now(last_updated_at: &AtomicI64) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        // Concurrent direct writes stamp it too, so it only moves forward.
        last_updated_at.fetch_max(now_ms, Ordering::AcqRel);
    }
}

impl Drop for AcceleratedTable {
    fn drop(&mut self) {
        let _ = self.begin_changes_drain();
    }
}

impl AcceleratorSetup for Builder {
    fn accelerator(&self) -> Arc<dyn TableProvider> {
        self.get_accelerator()
    }

    fn set_accelerator(&mut self, accelerator: Arc<dyn TableProvider>) {
        Builder::set_accelerator(self, accelerator);
    }
}

impl RegisteredAcceleratedTable for AcceleratedTable {
    fn refresh_requester(&self) -> Option<Arc<dyn RefreshRequester>> {
        self.refresh_trigger()
            .cloned()
            .map(|trigger| Arc::new(RefreshTrigger { trigger }) as Arc<dyn RefreshRequester>)
    }

    fn attach_task(&mut self, task: JoinHandle<()>) {
        self.handlers.get_mut().push(task);
    }
}

/// [`RefreshRequester`] over an accelerated table's refresh-trigger channel.
///
/// A request carries no overrides: the connector-side callers ask for the
/// dataset's configured refresh, not a modified one.
#[derive(Debug)]
struct RefreshTrigger {
    trigger: mpsc::Sender<Option<RefreshOverrides>>,
}

#[async_trait]
impl RefreshRequester for RefreshTrigger {
    async fn request_refresh(&self) -> Result<(), RefreshRequestError> {
        self.trigger.send(None).await.ok().context(TableGoneSnafu)
    }
}

impl AcceleratedTable {
    /// Builds the plan for a scan of this layer.
    ///
    /// Reached only through this type's `TableLayer::scan_with_args`, which is
    /// the single scan entry point a layer exposes.
    async fn scan_plan(
        &self,
        _below: &Arc<dyn TableProvider>,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let is_caching_mode = self.refresh_mode == RefreshMode::Caching;

        match self.scan_readiness() {
            ScanReadiness::Accelerated => {}
            ScanReadiness::Scheduler => {
                // Accelerated tables aren't accelerated on scheduler. Just scan the federated source.
                let federated_provider = self.federated.table_provider().await;
                return federated_provider
                    .scan(state, projection, filters, limit)
                    .await;
            }
            ScanReadiness::NotReady => return Err(self.acceleration_not_ready_error()),
            ScanReadiness::ReadyStateFallback => {
                // Before the initial accelerated load completes, these ready states fall back
                // to the federated source. Resolving the federated provider is still
                // asynchronous here and may await the deferred provider becoming available.
                let federated_provider = self.federated.table_provider().await;
                metrics::READY_STATE_FALLBACK.add(
                    1,
                    &[KeyValue::new("dataset_name", self.dataset_name.to_string())],
                );
                return federated_provider
                    .scan(state, projection, filters, limit)
                    .await;
            }
        }

        // An explicit-empty request body is a POST whose response the cache
        // stores exactly as it stores a GET's, so the cache cannot answer it
        // without risking the other method's response. Ask the source, as the
        // unaccelerated dataset does, and cache nothing.
        if is_caching_mode && caching::sends_explicit_empty_request_body(filters) {
            // Every source column, aligned by name: `projection` indexes this
            // layer's schema, which need not match the source's.
            let federated_provider = self.federated.table_provider().await;
            let plan = federated_provider.scan(state, None, filters, limit).await?;
            return Ok(Arc::new(SchemaCastScanExec::new(
                plan,
                self.scan_output_schema(projection),
            )));
        }

        // A GET lookup must not match the POST entries cached for the same
        // path. Without filters the scan lists the whole cache and makes no
        // request, so nothing is pinned.
        let identity_filters: Vec<Expr> = if is_caching_mode && !filters.is_empty() {
            caching::request_identity_filters(filters, &self.accelerator.schema())
        } else {
            Vec::new()
        };

        // For caching mode, scope the accelerator scan to the current
        // request's namespace by appending a `__spice_cache_namespace = $ns_id`
        // predicate. The federated source still receives only the user's
        // original filters via `CachingAccelerationScanExec`, since the
        // namespace column does not exist on the source side. Skipped when
        // the storage schema does not have the column (e.g. unit-test mocks).
        //
        // The originating request context is attached to the session as an
        // extension by `Query::run_internal`. We must read it from there
        // and NOT from `RequestContext::current()`, because DataFusion does
        // not propagate Tokio task-locals across the `TableProvider::scan`
        // await point. The task-local lookup would silently fall back to
        // the global `INTERNAL_REQUEST_CONTEXT` (Protocol::Internal, no
        // principal), collapsing every caller to `CacheNamespace::System`
        // and defeating isolation.
        let namespace_filter: Option<Expr> = if is_caching_mode
            && self
                .accelerator
                .schema()
                .column_with_name(caching::CACHE_NAMESPACE_COLUMN)
                .is_some()
        {
            let ns = state
                .config()
                .get_extension::<runtime_request_context::RequestContext>()
                .map_or(runtime_request_context::CacheNamespace::System, |ctx| {
                    ctx.cache_namespace()
                });
            Some(caching::namespace_filter_expr(ns.storage_id()))
        } else {
            None
        };
        let mut storage_filters = filters.to_vec();
        if let Some(nf) = namespace_filter {
            storage_filters.push(nf);
        }
        storage_filters.extend(identity_filters);
        let scan_filters: &[Expr] = if is_caching_mode {
            &storage_filters
        } else {
            filters
        };
        let filters_to_reapply = if is_caching_mode {
            self.get_filters_to_reapply(&storage_filters)?
        } else {
            Vec::new()
        };
        // Retain freshness, namespace and residual-filter columns through the
        // cache lookup. The output schema cast removes unrequested columns.
        let extended_projection = if is_caching_mode {
            projection.map(|projection| {
                let schema = self.accelerator.schema();
                let mut extended = extend_projection_for_caching(Some(projection), &schema)
                    .unwrap_or_else(|| projection.to_vec());
                let required: std::collections::HashSet<_> = filters_to_reapply
                    .iter()
                    .flat_map(Expr::column_refs)
                    .map(|column| column.name.clone())
                    .collect();
                for (index, field) in schema.fields().iter().enumerate() {
                    if required.contains(field.name()) && !extended.contains(&index) {
                        extended.push(index);
                    }
                }
                extended
            })
        } else {
            None
        };
        let scan_projection = extended_projection.as_deref().or(projection);
        let input = if matches!(
            (is_caching_mode, &self.zero_results_action),
            (false, ZeroResultsAction::ReturnEmpty)
        ) {
            Some(
                self.accelerator
                    .scan(state, scan_projection, scan_filters, limit)
                    .await?,
            )
        } else {
            None
        };
        let federated = Arc::clone(&self.federated);
        // Bounded while the source has not been reached, so a fallback fails with why
        // instead of waiting for the source to come back.
        let fallback_fn: FallbackAsyncTableProvider = Arc::new(move || {
            let federated = Arc::clone(&federated);
            Box::pin(async move { federated.fallback_table_provider().await })
        });

        let plan: Arc<dyn ExecutionPlan> = match (is_caching_mode, &self.zero_results_action) {
            (true, _) => {
                let mut batch_write_tx = self.batch_write_tx.clone().ok_or_else(|| {
                    DataFusionError::Internal("batch_write_tx missing in caching mode".to_string())
                })?;
                // Neither reads the accelerator before the origin answers, so the
                // scan is planned only if a failing fetch needs it.
                // Apply row limits above the entry restriction so unrelated
                // candidate entries cannot hide matching rows.
                let federated_provider = self.federated.table_provider().await;
                let restriction = Arc::new(caching::RequestEntryRestriction::for_lookup(
                    filters,
                    federated_provider.as_ref(),
                ));
                let mut cache_scan_filters = scan_filters.to_vec();
                if let Some(filter) = restriction.scan_filter(&self.accelerator.schema()) {
                    cache_scan_filters.push(filter);
                }
                let scan_filters = cache_scan_filters.as_slice();
                let cache_scan_limit = if restriction.is_active(&self.accelerator.schema()) {
                    None
                } else {
                    limit
                };
                let input = if caching::uses_source_first(
                    filters,
                    self.cache_ttl,
                    self.cache_stale_while_revalidate_ttl,
                    self.cache_stale_if_error,
                ) || caching::passes_through(
                    filters,
                    self.cache_ttl,
                    self.cache_stale_while_revalidate_ttl,
                    self.cache_stale_if_error,
                ) {
                    let schema = match scan_projection {
                        Some(projection) => {
                            Arc::new(self.accelerator.schema().project(projection)?)
                        }
                        None => self.accelerator.schema(),
                    };
                    caching::CachingScanInput::Deferred {
                        accelerator: Arc::clone(&self.accelerator),
                        scan_params: TableScanParams::new(
                            state,
                            scan_projection,
                            scan_filters,
                            cache_scan_limit,
                        ),
                        filters_to_reapply,
                        schema,
                    }
                } else {
                    // A scan can bind a storage snapshot during planning. Observe
                    // publication before that snapshot, not only at execution.
                    batch_write_tx = batch_write_tx.observe_cache_scan();
                    let input = self
                        .accelerator
                        .scan(state, scan_projection, scan_filters, cache_scan_limit)
                        .await?;
                    caching::CachingScanInput::Planned(wrap_with_filter(
                        input,
                        state,
                        &filters_to_reapply,
                    )?)
                };

                Arc::new(caching::CachingAccelerationScanExec::new(
                    input,
                    self.cache_ttl,
                    self.cache_stale_while_revalidate_ttl,
                    self.cache_stale_if_error,
                    federated_provider,
                    Arc::clone(&self.accelerator),
                    self.dataset_name.to_string(),
                    self.io_runtime.clone(),
                    restriction,
                    filters.to_vec(),
                    projection.map(<[usize]>::to_vec),
                    limit,
                    Arc::clone(&self.accelerator_write_mutex),
                    Arc::clone(&self.in_flight_revalidations),
                    Arc::clone(&self.synchronized_children),
                    batch_write_tx,
                ))
            }
            (false, ZeroResultsAction::ReturnEmpty) => input.ok_or_else(|| {
                DataFusionError::Internal(
                    "accelerator scan input missing in ReturnEmpty mode".to_string(),
                )
            })?,
            (false, ZeroResultsAction::UseSource) => {
                let filter_refs: Vec<&Expr> = filters.iter().collect();
                let pushdown_support = self.accelerator.supports_filters_pushdown(&filter_refs)?;
                let accelerator_filters = filters_for_accelerator_scan(filters, &pushdown_support)?;

                let accelerator_limit = if accelerator_filters.len() == filters.len() {
                    limit
                } else {
                    None
                };
                let input = self
                    .accelerator
                    .scan(
                        state,
                        scan_projection,
                        &accelerator_filters,
                        accelerator_limit,
                    )
                    .await?;
                // An executor loads only its assigned partitions, so its fallback reads
                // only those partitions' rows, as its refresh does. Unscoped, every
                // executor would return the same source rows.
                let mut partition_filters = Vec::new();
                if let Some(sql) = &self.refresh_params.read().await.sql {
                    sql.extend_effective_partition_filters(&mut partition_filters);
                }
                // Schema only, and only invoked if the accelerator stream is
                // empty. Planning here would coerce/simplify the keep predicate
                // on every scan, including hits. Awaiting `table_provider()`
                // would also block those hits on a deferred source.
                let federated_schema = self.federated.schema();
                let keep_spec = self.fallback_retention_keep.clone();
                let fallback_keep_filters: FallbackKeepFilters = Arc::new(move || {
                    let mut keep = match &keep_spec {
                        Some(keep) => keep
                            .keep_filters(&federated_schema)
                            .map_err(|e| DataFusionError::Plan(e.to_string()))?,
                        None => Vec::new(),
                    };
                    // A partition predicate compares the partition expression with the
                    // value as a string literal; the refresh's planning coerces it, a
                    // source scan does not.
                    keep.extend(util::expr::coerce_and_simplify_exprs(
                        partition_filters.iter().cloned(),
                        &federated_schema,
                    )?);
                    Ok(keep)
                });
                Arc::new(FallbackOnZeroResultsScanExec::new(
                    self.dataset_name.clone(),
                    input,
                    fallback_fn,
                    TableScanParams::new(state, projection, filters, limit),
                    fallback_keep_filters,
                ))
            }
        };

        Ok(Arc::new(SchemaCastScanExec::new(
            plan,
            self.scan_output_schema(projection),
        )))
    }

    /// The schema a scan of this layer returns for the user's original
    /// projection. `SchemaCastScanExec` aligns a plan to it, stripping extra
    /// columns (like `_fetched_at` added for caching) and casting types, so
    /// the output matches what the user requested.
    ///
    /// Drop the extended-inference hints (`spice.inferred_*`) from this physical
    /// scan-output schema. They stay on the logical `TableProvider::schema()`
    /// chain — so `MetadataEnrichedTableProvider` still surfaces the inferred
    /// row-count/byte-size as table statistics and an accelerator keeps its
    /// tuning warm-start — but their values vary per table, and `DataFusion`
    /// builds a join's output schema by merging its inputs' schema-level
    /// metadata in input order. Leaving them here lets `join_selection`'s
    /// build/probe swap flip the surviving values, so the rule's output schema
    /// no longer equals its input and the physical-optimizer schema invariant
    /// fails. See `data_components::inferred_schema`.
    fn scan_output_schema(&self, projection: Option<&[usize]>) -> SchemaRef {
        let full_schema = self.schema();
        let mut metadata = full_schema.metadata().clone();
        data_components::inferred_schema::strip_inferred_metadata(&mut metadata);
        match projection {
            Some(indices) => {
                let projected_fields: Vec<_> = indices
                    .iter()
                    .filter_map(|&i| full_schema.fields().get(i).cloned())
                    .collect();
                Arc::new(Schema::new_with_metadata(projected_fields, metadata))
            }
            None => Arc::new(Schema::new_with_metadata(
                full_schema.fields().clone(),
                metadata,
            )),
        }
    }
}

/// A scan of an accelerated table reads its acceleration in its place while the
/// acceleration has loaded, is not a cache, and answers an empty result itself;
/// while it reads the source (before the first load, on a scheduler) or may fall
/// back to it, it does not.
impl data_accelerator_api::AccelerationRead for AcceleratedTable {
    fn acceleration_read_in_place(&self) -> Option<&Arc<dyn TableProvider>> {
        if self.refresh_mode == RefreshMode::Caching
            || !matches!(self.zero_results_action, ZeroResultsAction::ReturnEmpty)
            || self.scan_readiness() != ScanReadiness::Accelerated
        {
            return None;
        }
        Some(&self.accelerator)
    }

    fn scan_output_schema(&self, projection: &[usize]) -> SchemaRef {
        AcceleratedTable::scan_output_schema(self, Some(projection))
    }
}

impl AcceleratedTable {
    /// Hold `accelerator_write_mutex` for the whole of a direct user write, so
    /// it serializes against acceleration snapshot creation the way refresh,
    /// CDC and the cache writer already do (#13548).
    ///
    /// Every write verb routes its finished plan through here, rather than each
    /// `write_mode` arm wrapping its own: which modes reach the accelerator is
    /// one decision, `WriteMode::reaches_accelerator`, and a mode added later
    /// is guarded by default instead of by whoever remembers.
    ///
    /// The wrapper also stamps `last_updated_at` when the write finishes —
    /// except for write-back, whose own sinks mark the table once the
    /// accelerator accepts the write, and which refuses a write outside a
    /// transaction at execute time. Stamping there too would move the marker
    /// for a write its own validation went on to refuse.
    ///
    /// `superseded` holds the rows the write does not keep, recorded with the
    /// timestamp.
    fn direct_write_indexes(&self) -> Vec<Arc<dyn spice_table::Index + Send + Sync>> {
        // WriteBack requires explicit transactions whose staging is published at
        // COMMIT; leave WriteBack on its existing transaction path.
        if !self.write_mode.reaches_accelerator() || matches!(self.write_mode, WriteMode::WriteBack)
        {
            return Vec::new();
        }
        refresh_task::collect_all_indexes(&self.accelerator, &self.federated)
            .into_iter()
            .filter(|idx| idx.requires_external_sync())
            .collect()
    }

    fn guard_accelerator_write(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        superseded: Option<Arc<util::session_state::SupersededRows>>,
    ) -> Arc<dyn ExecutionPlan> {
        if !self.write_mode.reaches_accelerator() {
            return plan;
        }

        let last_updated_at = match self.write_mode {
            WriteMode::WriteBack => None,
            _ => Some(Arc::clone(&self.last_updated_at)),
        };

        Arc::new(write::lock::AcceleratorWriteLockExec::new(
            plan,
            Arc::clone(&self.accelerator_write_mutex),
            self.concurrent_direct_writes,
            last_updated_at,
            superseded,
            self.dataset_name.clone(),
        ))
    }

    fn guard_indexed_accelerator_write(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        state: &dyn Session,
        indexes: Vec<Arc<dyn spice_table::Index + Send + Sync>>,
        op: write::index_sync::DirectWriteIndexOp,
        superseded: Option<Arc<util::session_state::SupersededRows>>,
    ) -> Arc<dyn ExecutionPlan> {
        if !self.write_mode.reaches_accelerator() || indexes.is_empty() {
            return self.guard_accelerator_write(plan, superseded);
        }

        let last_updated_at = match self.write_mode {
            WriteMode::WriteBack => None,
            _ => Some(Arc::clone(&self.last_updated_at)),
        };

        Arc::new(write::index_sync::DirectWriteIndexSyncExec::new(
            plan,
            Arc::clone(&self.accelerator),
            Arc::clone(&self.accelerator_write_mutex),
            last_updated_at,
            superseded,
            Arc::clone(&self.needs_index_repair),
            indexes,
            op,
            write::index_sync::capture_session_state(state),
            self.dataset_name.clone(),
        ))
    }

    /// Move the freshness marker for a write that never reaches the
    /// accelerator, which is the only kind still stamped where its plan is
    /// built. A guarded write is stamped by `guard_accelerator_write` once it
    /// finishes: stamping it here would hand the new timestamp to a snapshot
    /// running while the write is still waiting for the lock, which would then
    /// record a freshness it does not have.
    fn stamp_unguarded_write(&self) {
        if !self.write_mode.reaches_accelerator() {
            self.update_last_updated_at();
        }
    }
}

#[async_trait]
impl TableLayer for AcceleratedTable {
    /// A rebuild must not push a transform beneath this layer: it owns its
    /// children and routes writes to one of them, so a transform landing
    /// underneath would sit where a write walk stops — the CDC write path would
    /// no longer find the accelerator it targets. Keeping the fold above it also
    /// means `below` is never replaced, so the child held here and the table
    /// handed to this layer cannot diverge.
    fn rebuild_descends(&self) -> bool {
        false
    }

    /// An accelerated table owns two tables, and the walk says which one is
    /// meant: read-side questions are about where the data came from, write-side
    /// questions about where it is stored. Answering here is what keeps callers
    /// from having to name this type or know it has two sides.
    ///
    /// The federated side may not be resolved yet; `None` stops the walk here
    /// rather than letting it fall through to the accelerator and report the
    /// source as something it is not.
    fn route<'a>(
        &'a self,
        walk: LayerWalk,
        _below: &'a Arc<dyn TableProvider>,
    ) -> Option<&'a Arc<dyn TableProvider>> {
        // Exhaustive on purpose: a wildcard would answer a future walk kind
        // for this layer without anyone deciding what it should say.
        match walk {
            LayerWalk::Read | LayerWalk::Source | LayerWalk::CdcDetection => {
                self.federated.try_table_provider_sync_ref()
            }
            LayerWalk::Write | LayerWalk::RetentionDelete | LayerWalk::Index => {
                Some(&self.accelerator)
            }
            // Queries are answered from the acceleration, which can lag or
            // differ from the source, so neither side stands in for this table.
            LayerWalk::Passthrough => None,
        }
    }

    /// Index discovery is the one walk both sides can answer, so it gets both.
    ///
    /// An external vector or full-text index (S3 Vectors, Elasticsearch) attaches
    /// to the *source* side, because the embedding connector wraps the source
    /// connector; the `DuckDB` vector engine attaches to the *accelerator*. A walk
    /// that saw only the side `route` names would report "no index" for a dataset
    /// that has one. Every other walk means exactly one of the two tables, so it
    /// has no second side.
    fn route_secondary<'a>(
        &'a self,
        walk: LayerWalk,
        _below: &'a Arc<dyn TableProvider>,
    ) -> Option<&'a Arc<dyn TableProvider>> {
        // Exhaustive on purpose: see `route`.
        match walk {
            LayerWalk::Index => self.federated.try_table_provider_sync_ref(),
            LayerWalk::Read
            | LayerWalk::Source
            | LayerWalk::CdcDetection
            | LayerWalk::Write
            | LayerWalk::RetentionDelete
            | LayerWalk::Passthrough => None,
        }
    }

    fn schema(&self, _below: &Arc<dyn TableProvider>) -> SchemaRef {
        AcceleratedTable::schema(self)
    }

    /// The default an `INSERT` uses for a column it leaves out. In every write
    /// mode but `AcceleratorOnly` the source stores the row, so the source's
    /// answer comes first: it refuses a column whose default it applies itself.
    fn get_column_default<'a>(
        &'a self,
        below: &'a Arc<dyn TableProvider>,
        column: &str,
    ) -> Option<&'a Expr> {
        let source_default = match &self.write_mode {
            WriteMode::AcceleratorOnly => None,
            WriteMode::WriteThrough | WriteMode::WriteBack => self
                .federated
                .try_table_provider_sync_ref()
                .and_then(|source| source.get_column_default(column)),
            WriteMode::DualWrite {
                federated_provider, ..
            } => federated_provider.get_column_default(column),
        };
        source_default.or_else(|| below.get_column_default(column))
    }

    fn supports_filters_pushdown(
        &self,
        _below: &Arc<dyn TableProvider>,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        let mut results = if self.refresh_mode == RefreshMode::Caching {
            // In caching mode, we handle filters ourselves (not pushed to accelerator)
            // Return Inexact to indicate we'll use the filters but they shouldn't be optimized away
            vec![TableProviderFilterPushDown::Inexact; filters.len()]
        } else {
            match self.zero_results_action {
                ZeroResultsAction::ReturnEmpty => {
                    let mut results = self.accelerator.supports_filters_pushdown(filters)?;
                    let function_support = deny_spice_specific_functions();
                    for (i, filter) in filters.iter().enumerate() {
                        if !matches!(results[i], TableProviderFilterPushDown::Unsupported)
                            // No scope: this policy is name-based only
                            // (`deny_spice_specific_functions` installs no per-call
                            // check), so nothing here reads an operand's type.
                            && !function_support.supports(filter, None)
                        {
                            results[i] = TableProviderFilterPushDown::Unsupported;
                        }
                    }
                    results
                }
                // In UseSource mode, row filters must still flow into scan() so that
                // FallbackOnZeroResultsScanExec receives the full predicate set and can use
                // its internal filter_plan to evaluate those predicates before making a
                // correct fallback decision. Unsupported-function filters are therefore kept
                // out of accelerator SQL pushdown, but still participate in the fallback check.
                ZeroResultsAction::UseSource => {
                    vec![TableProviderFilterPushDown::Inexact; filters.len()]
                }
            }
        };

        // The federation analyzer runs its filter pushdown over the whole plan as
        // soon as *any* table in the statement is federated, which is before
        // decorrelation, so a subquery accepted here is written into this scan's
        // filters, where nothing can evaluate it. Declining it leaves it above the
        // scan, which is where decorrelation puts it anyway.
        // Consequence in UseSource mode: such a predicate is absent from the fallback
        // check, so the zero-results decision is made without it.
        // The filters of a caching scan also choose the request it answers for, and
        // without any it lists the cache: it keeps a predicate on a request column,
        // and declines none if that would leave it without a filter.
        let caching = self.refresh_mode == RefreshMode::Caching;
        let declined: Vec<bool> = filters
            .iter()
            .map(|filter| {
                util::expr::cannot_be_evaluated_at_scan(filter)
                    && !(caching && caching::names_request_column(filter))
            })
            .collect();
        if !caching || declined.contains(&false) {
            for (result, declined) in results.iter_mut().zip(declined) {
                if declined {
                    *result = TableProviderFilterPushDown::Unsupported;
                }
            }
        }
        Ok(results)
    }

    async fn insert_into(
        &self,
        _below: &Arc<dyn TableProvider>,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        overwrite: InsertOp,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.refuse_read_replica_write()?;
        // In `refresh_mode: snapshot`, the accelerator is a read-only mirror
        // of the snapshot store. Accepting writes here would either be
        // silently overwritten by the next snapshot reload (data loss) or
        // race with the file replacement performed during refresh. Reject
        // explicitly so callers fail loudly rather than observing surprising
        // behavior.
        if self.refresh_mode == RefreshMode::Snapshot {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "writes to accelerated table {} are not permitted when refresh_mode is 'snapshot'; the accelerator is driven exclusively from the snapshot store",
                self.dataset_name
            )));
        }
        self.refuse_accelerator_only_write_on_scheduler("INSERT")?;

        self.stamp_unguarded_write();

        let indexes = self.direct_write_indexes();
        let captured = if indexes.is_empty() {
            None
        } else {
            Some(Arc::new(write::index_sync::CapturedInsertBatches::new()))
        };
        let input: Arc<dyn ExecutionPlan> = match captured.as_ref() {
            Some(captured) => Arc::new(write::index_sync::CaptureInputBatchesExec::new(
                input,
                Arc::clone(captured),
                &indexes,
            )),
            None => input,
        };

        let mut superseded = None;
        let plan = match &self.write_mode {
            WriteMode::AcceleratorOnly => {
                // Planning an INSERT (including EXPLAIN) must leave readiness to the
                // initial refresh. Sources with no data to load start ready at registration.
                // Attaching a counter clones the session and its function registries.
                // A keyless append cannot supersede any rows.
                let counting = state
                    .as_any()
                    .downcast_ref::<datafusion::execution::SessionState>()
                    .filter(|_| {
                        overwrite != InsertOp::Append
                            || !data_accelerator_api::hooks::append_keeps_duplicates(
                                self.accelerator.as_ref(),
                            )
                    })
                    .map(|state| {
                        let rows = Arc::new(util::session_state::SupersededRows::default());
                        superseded = Some(Arc::clone(&rows));
                        util::session_state::with_superseded_rows(state, rows)
                    });
                let session: &dyn Session = match &counting {
                    Some(counting) => counting,
                    None => state,
                };
                self.accelerator
                    .insert_into(session, input, overwrite)
                    .await?
            }
            WriteMode::WriteThrough => {
                // Writes go to the federated source synchronously. The acceleration
                // refresh mechanism (CDC for refresh_mode: changes, otherwise the
                // periodic refresh cycle) propagates the change to the accelerator.
                let federated_table = self.federated.table_provider().await;
                federated_table.insert_into(state, input, overwrite).await?
            }
            WriteMode::WriteBack => {
                write::write_back::validate_insert_op(overwrite)?;
                write::write_back::insert_write_back(
                    state,
                    input,
                    overwrite,
                    Arc::clone(&self.accelerator),
                    Arc::clone(&self.refresher),
                    self.schema(),
                    &self.dataset_name.to_string(),
                )?
            }
            WriteMode::DualWrite {
                cayenne_target,
                federated_provider,
            } => write::dual_write::insert_dual_write(
                input,
                overwrite,
                cayenne_target.as_ref(),
                Arc::clone(federated_provider),
                &self.refresher,
                self.schema(),
            )?,
        };

        match captured {
            Some(captured) if !indexes.is_empty() => Ok(self.guard_indexed_accelerator_write(
                plan,
                state,
                indexes,
                write::index_sync::DirectWriteIndexOp::Insert {
                    op: overwrite,
                    captured,
                    superseded: superseded.as_ref().map(Arc::clone),
                },
                superseded,
            )),
            _ => Ok(self.guard_accelerator_write(plan, superseded)),
        }
    }

    async fn delete_from(
        &self,
        _below: &Arc<dyn TableProvider>,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.refuse_read_replica_write()?;
        if self.refresh_mode == RefreshMode::Snapshot {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "deletes on accelerated table {} are not permitted when refresh_mode is 'snapshot'; the accelerator is driven exclusively from the snapshot store",
                self.dataset_name
            )));
        }
        self.refuse_accelerator_only_write_on_scheduler("DELETE")?;

        // Refused before the timestamp moves: nothing about this table changes,
        // so nothing should claim it did.
        if matches!(self.write_mode, WriteMode::WriteBack) {
            return Err(write::write_back::delete_not_supported(
                &self.dataset_name.to_string(),
            ));
        }

        self.stamp_unguarded_write();

        let indexes = self.direct_write_indexes();
        let sync_filters = if indexes.is_empty() {
            Vec::new()
        } else {
            filters.clone()
        };

        let plan = match &self.write_mode {
            WriteMode::AcceleratorOnly => self.accelerator.delete_from(state, filters).await?,
            WriteMode::WriteThrough => {
                let federated_table = self.federated.table_provider().await;
                federated_table.delete_from(state, filters).await?
            }
            WriteMode::WriteBack => unreachable!("refused above, before the timestamp moves"),
            WriteMode::DualWrite {
                cayenne_target,
                federated_provider,
            } => {
                write::dual_write::delete_dual_write(
                    state,
                    filters,
                    cayenne_target.as_ref(),
                    Arc::clone(federated_provider),
                )
                .await?
            }
        };

        Ok(self.guard_indexed_accelerator_write(
            plan,
            state,
            indexes,
            write::index_sync::DirectWriteIndexOp::Delete {
                filters: sync_filters,
            },
            None,
        ))
    }

    async fn update(
        &self,
        _below: &Arc<dyn TableProvider>,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.refuse_read_replica_write()?;
        if self.refresh_mode == RefreshMode::Snapshot {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "updates on accelerated table {} are not permitted when refresh_mode is 'snapshot'; the accelerator is driven exclusively from the snapshot store",
                self.dataset_name
            )));
        }
        self.refuse_accelerator_only_write_on_scheduler("UPDATE")?;

        self.stamp_unguarded_write();

        let indexes = self.direct_write_indexes();
        let (sync_assignments, sync_filters) = if indexes.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            (assignments.clone(), filters.clone())
        };

        let plan = match &self.write_mode {
            WriteMode::AcceleratorOnly => {
                self.accelerator.update(state, assignments, filters).await?
            }
            WriteMode::WriteThrough => {
                let federated_table = self.federated.table_provider().await;
                federated_table.update(state, assignments, filters).await?
            }
            WriteMode::WriteBack => {
                write::write_back::update_write_back(
                    state,
                    assignments,
                    filters,
                    Arc::clone(&self.accelerator),
                    &self.dataset_name.to_string(),
                    Arc::clone(&self.last_updated_at),
                )
                .await?
            }
            WriteMode::DualWrite {
                cayenne_target,
                federated_provider,
            } => {
                write::dual_write::update_dual_write(
                    state,
                    assignments,
                    filters,
                    cayenne_target.as_ref(),
                    Arc::clone(federated_provider),
                )
                .await?
            }
        };

        Ok(self.guard_indexed_accelerator_write(
            plan,
            state,
            indexes,
            write::index_sync::DirectWriteIndexOp::Update {
                assignments: sync_assignments,
                filters: sync_filters,
            },
            None,
        ))
    }

    async fn truncate(
        &self,
        _below: &Arc<dyn TableProvider>,
        state: &dyn Session,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.refuse_read_replica_write()?;
        if self.refresh_mode == RefreshMode::Snapshot {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "truncate on accelerated table {} is not permitted when refresh_mode is 'snapshot'; the accelerator is driven exclusively from the snapshot store",
                self.dataset_name
            )));
        }
        self.refuse_accelerator_only_write_on_scheduler("TRUNCATE")?;

        // Refused before the timestamp moves: nothing about this table changes,
        // so nothing should claim it did.
        if matches!(
            self.write_mode,
            WriteMode::WriteBack | WriteMode::DualWrite { .. }
        ) {
            return Err(datafusion::error::DataFusionError::Plan(
                "TRUNCATE is not supported for write_back or dual_write accelerated tables"
                    .to_string(),
            ));
        }

        self.stamp_unguarded_write();

        let indexes = self.direct_write_indexes();
        let plan = match &self.write_mode {
            WriteMode::AcceleratorOnly => self.accelerator.truncate(state).await?,
            WriteMode::WriteThrough => {
                let federated_table = self.federated.table_provider().await;
                federated_table.truncate(state).await?
            }
            WriteMode::WriteBack | WriteMode::DualWrite { .. } => {
                unreachable!("refused above, before the timestamp moves")
            }
        };

        Ok(self.guard_indexed_accelerator_write(
            plan,
            state,
            indexes,
            write::index_sync::DirectWriteIndexOp::Truncate,
            None,
        ))
    }

    async fn scan_with_args<'a>(
        &self,
        below: &Arc<dyn TableProvider>,
        state: &dyn Session,
        args: ScanArgs<'a>,
    ) -> DataFusionResult<ScanResult> {
        let plan = self
            .scan_plan(
                below,
                state,
                args.projection(),
                args.filters().unwrap_or(&[]),
                args.limit(),
            )
            .await?;
        Ok(plan.into())
    }
}

/// Extends projection to include columns required by the caching pipeline
/// for accelerator scans: `_fetched_at` (freshness check) and
/// `__spice_cache_namespace` (per-principal isolation filter applied as a
/// hard `FilterExec` on top of the scan).
///
/// Returns `Some(extended_projection)` if any extension was needed, or
/// `None` if both columns are already present (or `projection` is `None`,
/// meaning the caller already wants the full schema).
fn extend_projection_for_caching(
    projection: Option<&[usize]>,
    schema: &SchemaRef,
) -> Option<Vec<usize>> {
    let proj = projection?;
    let mut extended: Option<Vec<usize>> = None;
    for col in [
        caching::CACHE_REFRESHED_AT_COLUMN,
        caching::CACHE_NAMESPACE_COLUMN,
        caching::CACHE_REQUEST_COLUMN,
    ] {
        let Ok(idx) = schema.index_of(col) else {
            continue;
        };
        if proj.contains(&idx) {
            continue;
        }
        let target = extended.get_or_insert_with(|| proj.to_vec());
        if !target.contains(&idx) {
            target.push(idx);
        }
    }
    extended
}

fn filters_for_accelerator_scan(
    filters: &[Expr],
    pushdown_support: &[TableProviderFilterPushDown],
) -> DataFusionResult<Vec<Expr>> {
    if filters.len() != pushdown_support.len() {
        return Err(DataFusionError::Internal(format!(
            "accelerator filter support length mismatch: expected {}, got {}",
            filters.len(),
            pushdown_support.len()
        )));
    }

    let function_support = deny_spice_specific_functions();
    let mut accelerator_filters = Vec::with_capacity(filters.len());

    for (filter, support) in filters.iter().zip(pushdown_support.iter()) {
        // No scope, for the reason given in `supports_filters_pushdown`: this
        // policy answers by name and never consults an operand's type.
        let function_supported = function_support.supports(filter, None);
        let can_run_in_accelerator =
            function_supported && !matches!(support, TableProviderFilterPushDown::Unsupported);
        if can_run_in_accelerator {
            accelerator_filters.push(filter.clone());
        }
    }

    Ok(accelerator_filters)
}

/// Resolves what a retention check should delete, computed fresh on every tick.
///
/// The two static filter kinds can only express a predicate fixed when the
/// dataset was configured. This one is asked each tick, so a policy that has to
/// *measure* the table before it can decide — a byte or row budget, which is
/// knowable only by aggregating what is stored — can be a retention filter
/// rather than a second eviction loop running beside this one.
///
/// It is given whatever the dataset's own retention filters resolved to and has
/// the last word on the result. An implementation may widen that predicate,
/// narrow it, or ignore it: a caching accelerator translates it from rows to
/// whole cache entries, because deleting part of a multi-row cached response
/// would leave the rest to be served as though it were complete.
#[async_trait::async_trait]
pub trait RetentionPredicate: Send + Sync + std::fmt::Debug {
    /// The rows to delete this tick, or `None` when there is nothing to remove.
    ///
    /// `configured` is what this dataset's static retention filters resolved
    /// to, or `None` when it has none. An implementation that ignores it drops
    /// a `retention_period` or `retention_sql` the user wrote, silently — so it
    /// must either fold `configured` into what it returns or be able to say why
    /// that rule cannot apply.
    ///
    /// # Errors
    ///
    /// Returns a `DataFusionError` if the accelerator cannot be queried for
    /// whatever the decision needs. The tick is skipped and retried on the next
    /// interval.
    async fn delete_expr(
        &self,
        accelerator: &Arc<dyn TableProvider>,
        configured: Option<Expr>,
    ) -> datafusion::error::Result<Option<Expr>>;
}

#[derive(Clone, Debug)]
pub enum DataRetentionFilter {
    Time {
        period: Duration,
        time_column: String,
        time_format: Option<TimeFormat>,
        time_partition_column: Option<String>,
        time_partition_format: Option<TimeFormat>,
    },
    Expression {
        delete_expr: Box<Expr>,
    },
}

pub struct RetentionBuilder {
    dataset_name: Arc<str>,
    time_column: Option<String>,
    time_format: Option<TimeFormat>,
    time_period: Option<Duration>,
    time_partition_column: Option<String>,
    time_partition_format: Option<TimeFormat>,
    delete_expr: Option<Expr>,
    check_interval: Option<Duration>,
    enabled: bool,
}

impl RetentionBuilder {
    #[must_use]
    pub fn new(dataset_name: impl Into<Arc<str>>) -> Self {
        Self {
            dataset_name: dataset_name.into(),
            time_column: None,
            time_format: None,
            time_partition_column: None,
            time_partition_format: None,
            delete_expr: None,
            time_period: None,
            check_interval: None,
            enabled: true,
        }
    }

    #[must_use]
    pub fn time_column<S: Into<String>>(mut self, time_column: Option<S>) -> Self {
        self.time_column = time_column.map(Into::into);
        self
    }

    #[must_use]
    pub fn time_format(mut self, time_format: Option<TimeFormat>) -> Self {
        self.time_format = time_format;
        self
    }

    #[must_use]
    pub fn time_partition_column<S: Into<String>>(
        mut self,
        time_partition_column: Option<S>,
    ) -> Self {
        self.time_partition_column = time_partition_column.map(Into::into);
        self
    }

    #[must_use]
    pub fn time_partition_format(mut self, time_partition_format: Option<TimeFormat>) -> Self {
        self.time_partition_format = time_partition_format;
        self
    }

    #[must_use]
    pub fn delete_expr(mut self, delete_expr: Option<Expr>) -> Self {
        self.delete_expr = delete_expr;
        self
    }

    #[must_use]
    pub fn time_period(mut self, time_period: Option<Duration>) -> Self {
        self.time_period = time_period;
        self
    }

    #[must_use]
    pub fn check_interval(mut self, check_interval: Option<Duration>) -> Self {
        self.check_interval = check_interval;
        self
    }

    #[must_use]
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Assemble the policy, reporting a refusal that leaves the dataset unbounded.
    #[must_use]
    pub fn build(self) -> Option<Retention> {
        let dataset_name = Arc::clone(&self.dataset_name);
        match self.declared_policy() {
            Ok(retention) => retention,
            Err(refusal) => {
                tracing::error!("{}", refusal.message(&dataset_name));
                None
            }
        }
    }

    /// [`Self::build`], but silent about a refusal because the caller decides what
    /// bounds the accelerator and reports that itself.
    ///
    /// Caching mode is the one such caller. When `caching_stale_if_error` is disabled
    /// the caching parameters derive a retention policy of their own and install it
    /// over whatever this builder produced, so a refusal reported here would say
    /// nothing evicts while a policy that does was about to replace it.
    /// `caching_retention` owns that decision, and its unbounded arm carries a warning
    /// that already explains a declared policy which started nothing.
    #[must_use]
    pub fn build_unreported(self) -> Option<Retention> {
        self.declared_policy().unwrap_or_default()
    }

    /// The policy this configuration declares — `None` for an operator who opted out —
    /// or why a configuration that asked for one describes none.
    ///
    /// `enabled: false` is the one absent policy that is not a refusal, and it lives
    /// here rather than in each `build` so the two cannot come to disagree about it.
    fn declared_policy(self) -> Result<Option<Retention>, RetentionRefusal> {
        if !self.enabled {
            return Ok(None);
        }

        self.assemble().map(Some)
    }

    /// The policy this configuration describes, or why it describes none.
    ///
    /// Split from [`Self::build`] so the refusal is a value a test can assert on
    /// rather than a log line, and so every refusal is reported by one call site.
    fn assemble(self) -> Result<Retention, RetentionRefusal> {
        let mut filters = Vec::new();

        // Add time-based filter if period and time_column are provided
        if let Some(period) = self.time_period {
            let Some(time_column) = self.time_column else {
                return Err(RetentionRefusal::TimeColumnUnset);
            };

            filters.push(DataRetentionFilter::Time {
                period,
                time_column,
                time_format: self.time_format,
                time_partition_column: self.time_partition_column.clone(),
                time_partition_format: self.time_partition_format,
            });
        }

        // Add expression-based filter
        if let Some(delete_expr) = self.delete_expr {
            filters.push(DataRetentionFilter::Expression {
                delete_expr: Box::new(delete_expr),
            });
        }

        if filters.is_empty() {
            return Err(RetentionRefusal::NothingToDelete);
        }

        // Checked after the filters so that a configuration missing both is still
        // reported by the filter arm, as it was before the interval had an arm at
        // all: `retention_check_interval` has no default, so this is the arm a
        // dataset reaches when it configures everything else a policy needs.
        let check_interval = self.check_interval.ok_or(RetentionRefusal::Unscheduled)?;

        Ok(Retention {
            filters,
            check_interval,
            // The builder configures a dataset's own retention rules; a
            // computed policy is attached by whatever owns it.
            computed: None,
        })
    }
}

/// The docs page every retention refusal points at.
const RETENTION_DOCS_URL: &str = "https://spiceai.org/docs/components/data-accelerators";

/// Why [`RetentionBuilder::assemble`] could not assemble a retention policy.
///
/// Every variant has the same user-visible outcome — no *scheduled* retention pass runs —
/// reached through a different missing setting, so [`Self::message`] states that impact
/// once and each variant supplies its own cause and fix.
///
/// The impact stops at "nothing deletes on a schedule" deliberately. Something else may
/// still evict: Cayenne applies `retention_sql` from its post-write maintenance, shortly
/// after each commit, so its
/// refreshes go on deleting matching rows while `Unscheduled` or `TimeColumnUnset` refuses;
/// and caching mode derives a policy after this builder (see
/// [`RetentionBuilder::build_unreported`]).
/// A claim about the table being unbounded is therefore not this builder's to make.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetentionRefusal {
    /// Neither `retention_period` nor `retention_sql` says what to delete.
    NothingToDelete,
    /// `retention_period` is set but `time_column` does not say what to compare.
    TimeColumnUnset,
    /// Nothing says how often to delete, and `retention_check_interval` has no default.
    Unscheduled,
}

impl RetentionRefusal {
    fn message(self, dataset_name: &str) -> String {
        // `escape_debug` rather than the raw name, matching
        // `unbounded_caching_retention_warning`: a Spicepod identifier may be quoted,
        // and a quoted one may legally contain a newline, so a validated name can
        // otherwise break this line in two and forge a second one.
        let dataset_name = dataset_name.escape_debug();
        let cause_and_fix = match self {
            Self::NothingToDelete => {
                "Cause: neither `retention_period` nor `retention_sql` is set to a valid value, so nothing says which rows to delete. Set one of them."
            }
            Self::TimeColumnUnset => {
                "Cause: time-based retention compares `time_column` against the cutoff, and it is not set. Set `time_column` on the dataset, or delete by expression with `retention_sql` instead."
            }
            Self::Unscheduled => {
                "Cause: `retention_check_interval` is missing or is not a valid duration, and it has no default. Set it, for example `retention_check_interval: 1h`."
            }
        };
        format!(
            "[retention] Retention is enabled for dataset '{dataset_name}' but no scheduled retention pass runs, so nothing deletes rows on a schedule. {cause_and_fix} See: {RETENTION_DOCS_URL}"
        )
    }
}

pub struct Retention {
    pub(crate) filters: Vec<DataRetentionFilter>,
    pub(crate) check_interval: Duration,
    /// A policy decided per tick rather than at configuration time, which has
    /// the last word on what `filters` resolved to: see [`RetentionPredicate`].
    ///
    /// A field rather than another `filters` variant, because it does not
    /// compose the way they do. Every variant in that list is OR'd together;
    /// this one is handed their combined result and may widen it, narrow it or
    /// replace it. Putting it in the list would make "at most one, applied
    /// last" a convention the loop has to enforce by hand, and a second one
    /// would silently disable the first.
    pub(crate) computed: Option<Arc<dyn RetentionPredicate>>,
}

impl Retention {
    #[must_use]
    pub fn builder(dataset_name: impl Into<Arc<str>>) -> RetentionBuilder {
        RetentionBuilder::new(dataset_name)
    }
}

#[cfg(test)]
mod construction_tests;
#[cfg(test)]
mod drain_tests;
#[cfg(test)]
mod replica_index_tests;

#[cfg(test)]
mod replica_refresh_message_tests {
    use super::replica_refresh_message;

    #[test]
    fn our_own_id_as_writer_names_the_wait_and_when_to_retry() {
        assert_eq!(
            replica_refresh_message(Some("spice-0"), "spice-0"),
            "This instance does not write the dataset yet under its instance ID 'spice-0', for example while a writer lease a previous run left has not lapsed. Retry the refresh once this instance writes the dataset; it logs when it does. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn another_writer_is_named_as_where_to_refresh() {
        assert_eq!(
            replica_refresh_message(Some("spice-1"), "spice-0"),
            "Instance 'spice-1' writes the dataset, and this instance only serves what it commits. Refresh the dataset on instance 'spice-1'. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn an_unknown_writer_is_not_named() {
        assert_eq!(
            replica_refresh_message(None, "spice-0"),
            "This instance does not write the dataset; it only serves what the instance that writes it commits. Refresh the dataset on the instance that writes it. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::datasource::ViewTable;
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::logical_expr::expr::ScalarFunction;
    use datafusion::prelude::{SessionContext, col, lit};
    use datafusion_functions_json::udfs::json_get_str_udf;

    /// Build an accelerated table over an empty in-memory source in the given
    /// cluster role, returning its refresh-completion signal.
    async fn built_table_completion(
        cluster_role: Option<ClusterRole>,
        refresh_mode: RefreshMode,
    ) -> RefreshCompletion {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let source = Arc::new(
            data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source table builds"),
        );
        let accelerator = Arc::new(
            data_components::arrow::write::MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator table builds"),
        ) as Arc<dyn TableProvider>;

        let mut builder = Builder::new(
            status::RuntimeStatus::new(),
            TableReference::bare("test"),
            Arc::new(FederatedTable::new_unchecked(source)),
            "mem_table".to_string(),
            accelerator,
            refresh::Refresh::new(refresh_mode),
            Handle::current(),
        );
        builder.cluster_role(cluster_role);

        let table = builder.build().await.expect("accelerated table builds");
        table
            .refresher()
            .refresh_completion()
            .expect("the table carries a refresh-completion signal")
    }

    /// The on-demand refresh endpoint, and the CLI's `--refresh-sql` and
    /// `--refresh-mode`, which post to it, queue a refresh through `trigger_refresh`.
    /// Overrides it cannot honor are refused there, so the caller gets an error
    /// instead of a refresh that panics, fails later, or writes rows without a time.
    #[tokio::test]
    async fn trigger_refresh_refuses_overrides_it_cannot_honor() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", DataType::Int64, true),
        ]));
        let source = Arc::new(
            data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source table builds"),
        );
        let accelerator = Arc::new(
            data_components::arrow::write::MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator table builds"),
        ) as Arc<dyn TableProvider>;
        let table = Builder::new(
            status::RuntimeStatus::new(),
            TableReference::bare("events"),
            Arc::new(FederatedTable::new_unchecked(source)),
            "mem_table".to_string(),
            accelerator,
            refresh::Refresh::new(RefreshMode::Append)
                .time_column("ts".to_string())
                .time_format(TimeFormat::UnixSeconds),
            Handle::current(),
        )
        .build()
        .await
        .expect("accelerated table builds");

        let refused = |overrides: RefreshOverrides| {
            let table = &table;
            async move {
                match table.trigger_refresh(Some(overrides)).await {
                    Err(Error::InvalidRefreshOverrides { source }) => source.to_string(),
                    other => panic!("expected the overrides to be refused, got {other:?}"),
                }
            }
        };
        for mode in [
            RefreshMode::Changes,
            RefreshMode::Disabled,
            RefreshMode::Caching,
            RefreshMode::Snapshot,
        ] {
            let message = refused(RefreshOverrides {
                sql: None,
                mode: Some(mode),
                max_jitter: None,
            })
            .await;
            assert!(
                message.contains("Valid modes are 'full' or 'append'"),
                "{message}"
            );
        }
        let message = refused(RefreshOverrides {
            sql: Some("SELECT id FROM events".to_string()),
            mode: None,
            max_jitter: None,
        })
        .await;
        assert!(
            message.contains("time_column 'ts' was not found"),
            "{message}"
        );
        let message = refused(RefreshOverrides {
            sql: Some("SELEC nonsense".to_string()),
            mode: None,
            max_jitter: None,
        })
        .await;
        assert!(message.starts_with("Invalid refresh_sql"), "{message}");

        table
            .trigger_refresh(Some(RefreshOverrides {
                sql: Some("SELECT id, ts FROM events".to_string()),
                mode: Some(RefreshMode::Append),
                max_jitter: None,
            }))
            .await
            .expect("overrides that select the time column queue a refresh");
    }

    /// Regression test for #13086. A cluster scheduler runs no refresh locally,
    /// so a caller waiting on one must be released rather than left holding a
    /// wait that nothing can ever satisfy.
    #[tokio::test]
    async fn test_a_scheduler_releases_refresh_completion_waiters() {
        let completion =
            built_table_completion(Some(ClusterRole::Scheduler), RefreshMode::Full).await;

        // Taken after the build, which is the only order a caller can manage:
        // the table has to exist before its refresher can be reached.
        let outcome = tokio::time::timeout(Duration::from_secs(5), completion.next().wait())
            .await
            .expect("a scheduler must release a waiter for a refresh it will never run");
        // Released by the scheduler's `close()` with no refresh recorded locally —
        // not by a terminal failure, and not by a local refresh, which warmup
        // would then mistake for distributed data being queryable.
        assert_eq!(outcome, RefreshCompletionOutcome::Answered);
        assert!(
            completion.closed_without_a_refresh(),
            "the scheduler closes the signal without recording a refresh"
        );
    }

    /// A cluster scheduler starts no refresh for an accelerated table, so it
    /// does not write it: an acceleration not shared through a location
    /// records no writer there, while off the scheduler this instance is the
    /// writer.
    #[test]
    fn a_scheduler_records_no_writer_for_an_unshared_acceleration() {
        let writer_on = |cluster_role: Option<ClusterRole>| {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let table = || {
                Arc::new(
                    data_components::arrow::write::MemTable::try_new(
                        Arc::clone(&schema),
                        vec![vec![]],
                    )
                    .expect("table builds"),
                )
            };
            let runtime_status = status::RuntimeStatus::new();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime builds");
            let mut builder = Builder::new(
                Arc::clone(&runtime_status),
                TableReference::bare("test"),
                Arc::new(FederatedTable::new_unchecked(table())),
                "mem_table".to_string(),
                table() as Arc<dyn TableProvider>,
                refresh::Refresh::new(RefreshMode::Full),
                runtime.handle().clone(),
            );
            builder.cluster_role(cluster_role);
            builder.record_not_shared();
            runtime_status.dataset_writer(&TableReference::bare("test"))
        };
        assert_eq!(
            writer_on(Some(ClusterRole::Scheduler)),
            status::WriterKnown::Unknown,
            "a scheduler, which starts no refresh, must not report itself as the writer"
        );
        assert_eq!(writer_on(None), status::WriterKnown::NotShared);
        assert_eq!(
            writer_on(Some(ClusterRole::Executor)),
            status::WriterKnown::NotShared
        );
    }

    /// The contrast that keeps the test above honest: off the scheduler path a
    /// table with no refresh scheduled leaves its waiters pending, so the
    /// release is the scheduler branch's doing and not the default.
    #[tokio::test]
    async fn test_a_table_with_no_refresh_scheduled_leaves_waiters_pending() {
        let completion = built_table_completion(None, RefreshMode::Disabled).await;

        tokio::time::timeout(Duration::from_millis(200), completion.next().wait())
            .await
            .expect_err("a table that is not a scheduler must not release the waiter itself");
    }

    fn schema_with_fetched_at() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("content", DataType::Utf8, true),
            Field::new(
                caching::CACHE_REFRESHED_AT_COLUMN,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
        ]))
    }

    fn expr_strings(filters: &[Expr]) -> Vec<String> {
        filters.iter().map(ToString::to_string).collect()
    }

    fn json_get_str_filter() -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            json_get_str_udf(),
            vec![col("content"), lit("key")],
        ))
        .eq(lit("needle"))
    }

    /// Every combination of the state `scan_readiness_for` depends on, against
    /// what `scan` did before the decision was extracted. `ready_state` only
    /// matters once the initial load is outstanding, and `Caching` is ready
    /// regardless of it — a scheduler ignores all of it.
    #[test]
    fn test_scan_readiness_covers_every_state_combination() {
        let ready_states = [
            ReadyState::OnLoad,
            ReadyState::OnRegistration,
            ReadyState::OnSchemaResolved,
        ];
        let refresh_modes = [
            RefreshMode::Disabled,
            RefreshMode::Full,
            RefreshMode::Append,
            RefreshMode::Changes,
            RefreshMode::Caching,
            RefreshMode::Snapshot,
        ];

        for ready_state in ready_states {
            for refresh_mode in refresh_modes {
                // A scheduler never accelerates, so nothing else is consulted.
                for initial_load_completed in [false, true] {
                    assert_eq!(
                        scan_readiness_for(
                            Some(&ClusterRole::Scheduler),
                            initial_load_completed,
                            refresh_mode,
                            ready_state
                        ),
                        ScanReadiness::Scheduler,
                        "scheduler must bypass acceleration ({ready_state:?}, {refresh_mode:?}, loaded={initial_load_completed})"
                    );
                }

                // An executor is accelerated like any other non-scheduler node.
                assert_eq!(
                    scan_readiness_for(
                        Some(&ClusterRole::Executor),
                        true,
                        refresh_mode,
                        ready_state
                    ),
                    ScanReadiness::Accelerated,
                    "an executor must accelerate ({ready_state:?}, {refresh_mode:?})"
                );

                // A completed initial load always serves from the accelerator.
                assert_eq!(
                    scan_readiness_for(None, true, refresh_mode, ready_state),
                    ScanReadiness::Accelerated,
                    "a completed load must serve from the accelerator ({ready_state:?}, {refresh_mode:?})"
                );

                let expected = match (refresh_mode, ready_state) {
                    (RefreshMode::Caching, _) => ScanReadiness::Accelerated,
                    (_, ReadyState::OnLoad) => ScanReadiness::NotReady,
                    (_, ReadyState::OnRegistration | ReadyState::OnSchemaResolved) => {
                        ScanReadiness::ReadyStateFallback
                    }
                };
                assert_eq!(
                    scan_readiness_for(None, false, refresh_mode, ready_state),
                    expected,
                    "outstanding load mishandled ({ready_state:?}, {refresh_mode:?})"
                );
            }
        }
    }

    /// Only `ready_state: on_load` with an outstanding load refuses a scan; a
    /// caller that pre-checks readiness must not reject anything else. See
    /// #10956 — search asks before embedding the query text.
    #[test]
    fn test_only_on_load_with_outstanding_load_refuses_a_scan() {
        assert_eq!(
            scan_readiness_for(None, false, RefreshMode::Full, ReadyState::OnLoad),
            ScanReadiness::NotReady
        );

        for readiness in [
            scan_readiness_for(None, true, RefreshMode::Full, ReadyState::OnLoad),
            scan_readiness_for(None, false, RefreshMode::Caching, ReadyState::OnLoad),
            scan_readiness_for(None, false, RefreshMode::Full, ReadyState::OnRegistration),
            scan_readiness_for(None, false, RefreshMode::Full, ReadyState::OnSchemaResolved),
            scan_readiness_for(
                Some(&ClusterRole::Scheduler),
                false,
                RefreshMode::Full,
                ReadyState::OnLoad,
            ),
        ] {
            assert_ne!(
                readiness,
                ScanReadiness::NotReady,
                "{readiness:?} must remain scannable"
            );
        }
    }

    #[test]
    fn test_extend_projection_none_returns_none() {
        let schema = schema_with_fetched_at();
        let result = extend_projection_for_caching(None, &schema);
        assert!(result.is_none(), "None projection should return None");
    }

    #[test]
    fn test_extend_projection_already_includes_fetched_at() {
        let schema = schema_with_fetched_at();
        // Projection includes fetched_at (index 3)
        let projection = vec![0, 1, 3];
        let result = extend_projection_for_caching(Some(&projection), &schema);
        assert!(
            result.is_none(),
            "Projection already including fetched_at should return None"
        );
    }

    #[test]
    fn test_extend_projection_adds_fetched_at() {
        let schema = schema_with_fetched_at();
        // Projection does NOT include fetched_at
        let projection = vec![0, 2]; // id, content
        let extended = extend_projection_for_caching(Some(&projection), &schema)
            .expect("Should extend projection");
        assert_eq!(
            extended,
            vec![0, 2, 3],
            "Should add _fetched_at index at end"
        );
    }

    #[test]
    fn test_extend_projection_single_column() {
        let schema = schema_with_fetched_at();
        let projection = vec![2]; // just content
        let extended = extend_projection_for_caching(Some(&projection), &schema)
            .expect("Should extend projection");
        assert_eq!(
            extended,
            vec![2, 3],
            "Should add _fetched_at to single column"
        );
    }

    #[test]
    fn test_filters_for_accelerator_scan_excludes_local_only_filters() {
        let exact_filter = col("id").eq(lit(42_i64));
        let inexact_filter = col("name").eq(lit("espresso"));
        let unsupported_filter = col("content").eq(lit("local only"));
        let denied_filter = json_get_str_filter();
        let filters = vec![
            exact_filter.clone(),
            inexact_filter.clone(),
            unsupported_filter,
            denied_filter,
        ];
        let pushdown_support = vec![
            TableProviderFilterPushDown::Exact,
            TableProviderFilterPushDown::Inexact,
            TableProviderFilterPushDown::Unsupported,
            TableProviderFilterPushDown::Exact,
        ];

        let accelerator_filters = filters_for_accelerator_scan(&filters, &pushdown_support)
            .expect("filter split should succeed");
        let expected_accelerator_filters = expr_strings(&[exact_filter, inexact_filter]);

        assert_eq!(
            expr_strings(&accelerator_filters),
            expected_accelerator_filters
        );
    }

    #[test]
    fn test_filters_for_accelerator_scan_validates_support_length() {
        let err = filters_for_accelerator_scan(&[col("id").eq(lit(42_i64))], &[])
            .expect_err("mismatched filter support should fail");

        assert!(
            matches!(err, DataFusionError::Internal(message) if message.contains("accelerator filter support length mismatch"))
        );
    }

    /// A retention policy an operator would reasonably think complete, minus the one
    /// setting that has no default.
    fn interval_less_builder() -> RetentionBuilder {
        Retention::builder("events")
            .time_column(Some("ts"))
            .time_period(Some(Duration::from_secs(30)))
            .enabled(true)
    }

    #[test]
    fn test_a_retention_policy_without_a_check_interval_is_refused_and_named() {
        assert_eq!(
            interval_less_builder().assemble().err(),
            Some(RetentionRefusal::Unscheduled),
            "a policy whose only missing setting is `retention_check_interval` must refuse with that reason, not silently"
        );
        assert!(
            interval_less_builder().build().is_none(),
            "an unassemblable policy still builds into no retention task"
        );
    }

    #[test]
    fn test_a_complete_retention_policy_builds() {
        let retention = interval_less_builder()
            .check_interval(Some(Duration::from_secs(1)))
            .build()
            .expect("a policy with a time column, a period and a check interval must build");
        assert_eq!(retention.check_interval, Duration::from_secs(1));
        assert_eq!(retention.filters.len(), 1);
    }

    #[test]
    fn test_retention_disabled_is_not_a_refusal() {
        assert!(
            Retention::builder("events")
                .enabled(false)
                .build()
                .is_none(),
            "`retention_check_enabled: false` is an operator opting out, so it must not report a refusal"
        );
    }

    #[test]
    fn test_a_period_without_a_time_column_is_refused() {
        assert_eq!(
            Retention::builder("events")
                .time_period(Some(Duration::from_secs(30)))
                .check_interval(Some(Duration::from_secs(1)))
                .enabled(true)
                .assemble()
                .err(),
            Some(RetentionRefusal::TimeColumnUnset)
        );
    }

    #[test]
    fn test_a_policy_with_nothing_to_delete_is_refused_on_the_filter() {
        // Precedence: a configuration missing both a filter and the interval keeps
        // reporting the filter, which is the message it reported before the interval
        // had an arm of its own.
        for check_interval in [None, Some(Duration::from_secs(1))] {
            assert_eq!(
                Retention::builder("events")
                    .check_interval(check_interval)
                    .enabled(true)
                    .assemble()
                    .err(),
                Some(RetentionRefusal::NothingToDelete),
                "check_interval={check_interval:?}"
            );
        }
    }

    #[test]
    fn test_every_retention_refusal_names_the_dataset_the_impact_and_the_fix() {
        for refusal in [
            RetentionRefusal::NothingToDelete,
            RetentionRefusal::TimeColumnUnset,
            RetentionRefusal::Unscheduled,
        ] {
            let message = refusal.message("events");
            assert!(
                message.contains("dataset 'events'"),
                "{refusal:?} must name the dataset: {message}"
            );
            assert!(
                message.contains("no scheduled retention pass runs"),
                "{refusal:?} must state what the operator will observe: {message}"
            );
            assert!(
                message.contains(RETENTION_DOCS_URL),
                "{refusal:?} must link the docs: {message}"
            );
            assert!(
                !message.contains('\n'),
                "{refusal:?} must stay on one line: {message}"
            );
        }
    }

    #[test]
    fn test_a_refusal_cannot_forge_a_second_log_line_through_the_dataset_name() {
        // A quoted Spicepod identifier may legally contain a newline.
        let message = RetentionRefusal::Unscheduled
            .message("events\n2026-01-01T00:00:00Z ERROR forged: line");
        assert!(
            !message.contains('\n'),
            "the dataset name must be escaped, not break the line: {message}"
        );
        assert!(
            message.contains(r"events\n"),
            "the newline must survive as an escape rather than vanish: {message}"
        );
    }

    #[test]
    fn test_build_unreported_refuses_the_same_policies_build_does() {
        // The caching call site swaps `build` for this, so the only difference must
        // be whether the refusal is logged.
        assert!(interval_less_builder().build_unreported().is_none());
        assert!(
            Retention::builder("events")
                .enabled(true)
                .build_unreported()
                .is_none(),
            "a policy with nothing to delete assembles into nothing either way"
        );
        assert!(
            interval_less_builder()
                .check_interval(Some(Duration::from_secs(1)))
                .build_unreported()
                .is_some(),
            "a complete policy must still build when the caller owns the reporting"
        );
    }

    #[test]
    fn test_no_refusal_claims_the_table_is_unbounded() {
        // `create_accelerated_table` installs `retention_sql` on the Arrow refresh write
        // path before building this, and caching mode derives a policy after it, so both
        // `Unscheduled` and `TimeColumnUnset` are reachable while something still evicts.
        // Measured on a running spiced: the refusal printed 64ms before
        // "[retention] Evicted 7 records for events". See #13804.
        for refusal in [
            RetentionRefusal::NothingToDelete,
            RetentionRefusal::TimeColumnUnset,
            RetentionRefusal::Unscheduled,
        ] {
            let message = refusal.message("events");
            for overclaim in [
                "no data is ever evicted",
                "grows without limit",
                "never deleted",
                "is unbounded",
            ] {
                assert!(
                    !message.contains(overclaim),
                    "{refusal:?} must not claim {overclaim:?} — the builder only knows that no scheduled pass runs: {message}"
                );
            }
        }
    }

    #[test]
    fn test_a_refusal_blames_the_value_not_the_key_where_a_bad_value_collapses_to_none() {
        // `Dataset::retention_period` warns on an unparseable value and returns `None`, so
        // this arm is reached with the key set. Saying it "is not set" told the operator to
        // set a key they had already set. Measured: `retention_period: 7dd` logs
        // "Unable to parse retention period" and then this refusal. See #13804.
        let message = RetentionRefusal::NothingToDelete.message("events");
        assert!(
            message.contains("is set to a valid value"),
            "the cause must fault the value, since an invalid one arrives here as absent: {message}"
        );
    }

    #[test]
    fn test_the_missing_check_interval_refusal_names_the_setting_that_has_no_default() {
        let message = RetentionRefusal::Unscheduled.message("events");
        assert!(
            message.contains("`retention_check_interval`") && message.contains("no default"),
            "the refusal must name the unset setting and say it has no default: {message}"
        );
    }
    // ── Direct writes serialize against acceleration snapshot creation (#13548) ──

    fn write_lock_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    /// Build a one-column accelerated table, handing back the accelerator and
    /// the write lock so a test can hold the lock the way
    /// `create_checkpoint_and_snapshot` does and watch what a direct write
    /// does beside it.
    async fn table_with_write_lock(
        write_mode: WriteMode,
    ) -> (
        AcceleratedTable,
        Arc<dyn TableProvider>,
        Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    ) {
        let schema = write_lock_test_schema();
        let source = Arc::new(
            data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source table builds"),
        );
        let accelerator = Arc::new(
            data_components::arrow::write::MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator table builds"),
        ) as Arc<dyn TableProvider>;

        let write_mutex = Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new());

        let mut builder = Builder::new(
            status::RuntimeStatus::new(),
            TableReference::bare("write_lock_test"),
            Arc::new(FederatedTable::new_unchecked(source)),
            "mem_table".to_string(),
            Arc::clone(&accelerator),
            refresh::Refresh::new(RefreshMode::Disabled),
            Handle::current(),
        );
        if matches!(write_mode, WriteMode::AcceleratorOnly) {
            builder.write_to_accelerator_only();
        }
        builder.accelerator_write_mutex(Arc::clone(&write_mutex));

        let table = builder.build().await.expect("accelerated table builds");
        (table, accelerator, write_mutex)
    }

    fn three_row_input() -> Arc<dyn ExecutionPlan> {
        use arrow::array::Int64Array;
        use arrow::record_batch::RecordBatch;
        use datafusion::datasource::memory::MemorySourceConfig;

        let schema = write_lock_test_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
        )
        .expect("batch builds");
        MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).expect("input plan builds")
    }

    /// The three-row append every test below drives, planned through the real
    /// `TableLayer::insert_into` rather than straight at the accelerator.
    async fn insert_plan(
        table: &AcceleratedTable,
        accelerator: &Arc<dyn TableProvider>,
        state: &dyn Session,
    ) -> Arc<dyn ExecutionPlan> {
        TableLayer::insert_into(
            table,
            accelerator,
            state,
            three_row_input(),
            InsertOp::Append,
        )
        .await
        .expect("the insert plan builds")
    }

    async fn accelerator_row_count(accelerator: &Arc<dyn TableProvider>) -> usize {
        SessionContext::new()
            .read_table(Arc::clone(accelerator))
            .expect("the accelerator reads back")
            .count()
            .await
            .expect("the accelerator counts its rows")
    }

    /// A one-column table whose writes go only to its accelerator.
    async fn accelerator_only_table(
        cluster_role: Option<ClusterRole>,
        node_local: bool,
    ) -> (AcceleratedTable, Arc<dyn TableProvider>) {
        let schema = write_lock_test_schema();
        let source = Arc::new(
            data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source table builds"),
        );
        let accelerator = Arc::new(
            data_components::arrow::write::MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator table builds"),
        ) as Arc<dyn TableProvider>;
        let mut builder = Builder::new(
            status::RuntimeStatus::new(),
            TableReference::bare("sink_test"),
            Arc::new(FederatedTable::new_unchecked(source)),
            "mem_table".to_string(),
            Arc::clone(&accelerator),
            refresh::Refresh::new(RefreshMode::Disabled),
            Handle::current(),
        );
        builder.write_to_accelerator_only();
        builder.cluster_role(cluster_role);
        if node_local {
            builder.node_local();
        }
        let table = builder.build().await.expect("accelerated table builds");
        (table, accelerator)
    }

    #[tokio::test]
    async fn a_scheduler_refuses_writes_that_go_only_to_the_acceleration() {
        let (table, accelerator) =
            accelerator_only_table(Some(ClusterRole::Scheduler), false).await;
        let ctx = SessionContext::new();
        let state = ctx.state();

        let refusals = [
            (
                "INSERT",
                TableLayer::insert_into(
                    &table,
                    &accelerator,
                    &state,
                    three_row_input(),
                    InsertOp::Append,
                )
                .await
                .err(),
            ),
            (
                "DELETE",
                TableLayer::delete_from(&table, &accelerator, &state, vec![])
                    .await
                    .err(),
            ),
            (
                "UPDATE",
                TableLayer::update(
                    &table,
                    &accelerator,
                    &state,
                    vec![("id".to_string(), lit(1_i64))],
                    vec![],
                )
                .await
                .err(),
            ),
            (
                "TRUNCATE",
                TableLayer::truncate(&table, &accelerator, &state)
                    .await
                    .err(),
            ),
        ];
        for (operation, refusal) in refusals {
            let message = refusal
                .unwrap_or_else(|| panic!("{operation} is refused"))
                .to_string();
            assert!(
                message.contains(&format!(
                    "{operation} on sink_test is not supported on a cluster scheduler"
                )),
                "{operation}: {message}"
            );
        }
    }

    #[tokio::test]
    async fn writes_that_go_only_to_the_acceleration_are_kept_where_it_is_read() {
        for (cluster_role, node_local) in [
            (None, false),
            (Some(ClusterRole::Executor), false),
            (Some(ClusterRole::Scheduler), true),
        ] {
            let case = format!("role {cluster_role:?}, node-local {node_local}");
            let (table, accelerator) = accelerator_only_table(cluster_role, node_local).await;
            let ctx = SessionContext::new();
            let plan = insert_plan(&table, &accelerator, &ctx.state()).await;
            datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("the insert runs");
            assert_eq!(accelerator_row_count(&accelerator).await, 3, "{case}");
        }
    }

    /// How a table answers for `filters` over an accelerator that accepts every
    /// filter, as a view does.
    async fn pushdown_of(
        refresh_mode: RefreshMode,
        zero_results_action: ZeroResultsAction,
        filters: &[&Expr],
    ) -> Vec<TableProviderFilterPushDown> {
        let source = Arc::new(
            data_components::arrow::write::MemTable::try_new(
                write_lock_test_schema(),
                vec![vec![]],
            )
            .expect("source table builds"),
        );
        let accelerator =
            Arc::new(ViewTable::new(ids_above_zero("accelerator"), None)) as Arc<dyn TableProvider>;
        let mut builder = Builder::new(
            status::RuntimeStatus::new(),
            TableReference::bare("pushdown_test"),
            Arc::new(FederatedTable::new_unchecked(source)),
            "view".to_string(),
            Arc::clone(&accelerator),
            refresh::Refresh::new(refresh_mode),
            Handle::current(),
        );
        builder.zero_results_action(zero_results_action);
        let table = builder.build().await.expect("accelerated table builds");
        TableLayer::supports_filters_pushdown(&table, &accelerator, filters)
            .expect("the filters are classified")
    }

    fn ids_above_zero(table: &str) -> LogicalPlan {
        datafusion::logical_expr::table_scan(Some(table), &write_lock_test_schema(), None)
            .and_then(|scan| scan.filter(col("id").gt(lit(0_i64))))
            .and_then(datafusion::logical_expr::LogicalPlanBuilder::build)
            .expect("the plan builds")
    }

    /// Of a comparison and five predicates over a subquery, only the comparison is
    /// accepted, as `comparison`.
    async fn assert_subqueries_stay_above_the_scan(
        refresh_mode: RefreshMode,
        zero_results_action: ZeroResultsAction,
        comparison: TableProviderFilterPushDown,
    ) {
        use datafusion::logical_expr::{exists, in_subquery, not_in_subquery, scalar_subquery};

        let subquery = || Arc::new(ids_above_zero("other"));
        let filters = [
            col("id").eq(lit(1_i64)),
            in_subquery(col("id"), subquery()),
            not_in_subquery(col("id"), subquery()),
            exists(subquery()),
            col("id").eq(scalar_subquery(subquery())),
            col("id")
                .eq(lit(1_i64))
                .or(in_subquery(col("id"), subquery())),
        ];
        let filters: Vec<&Expr> = filters.iter().collect();

        let mut expected = vec![TableProviderFilterPushDown::Unsupported; filters.len()];
        expected[0] = comparison;
        assert_eq!(
            pushdown_of(refresh_mode, zero_results_action, &filters).await,
            expected
        );
    }

    #[tokio::test]
    async fn subqueries_stay_above_the_scan_of_an_accelerated_table() {
        assert_subqueries_stay_above_the_scan(
            RefreshMode::Disabled,
            ZeroResultsAction::ReturnEmpty,
            TableProviderFilterPushDown::Exact,
        )
        .await;
    }

    #[tokio::test]
    async fn subqueries_stay_above_the_scan_with_a_source_fallback() {
        assert_subqueries_stay_above_the_scan(
            RefreshMode::Disabled,
            ZeroResultsAction::UseSource,
            TableProviderFilterPushDown::Inexact,
        )
        .await;
    }

    #[tokio::test]
    async fn subqueries_stay_above_the_scan_of_a_caching_table() {
        assert_subqueries_stay_above_the_scan(
            RefreshMode::Caching,
            ZeroResultsAction::ReturnEmpty,
            TableProviderFilterPushDown::Inexact,
        )
        .await;
    }

    /// The filters of a caching scan choose the request, and without any it makes none.
    #[tokio::test]
    async fn a_caching_scan_keeps_the_predicates_that_can_choose_the_request() {
        use datafusion::logical_expr::{exists, in_subquery, out_ref_col};

        let subquery = || Arc::new(ids_above_zero("other"));
        let correlated = |column: &str| {
            let plan = datafusion::logical_expr::LogicalPlanBuilder::from(ids_above_zero("other"))
                .filter(out_ref_col(DataType::Int64, column).eq(col("id")))
                .and_then(datafusion::logical_expr::LogicalPlanBuilder::build)
                .expect("the plan builds");
            exists(Arc::new(plan))
        };
        let answers = async |filters: &[Expr]| {
            pushdown_of(
                RefreshMode::Caching,
                ZeroResultsAction::ReturnEmpty,
                &filters.iter().collect::<Vec<_>>(),
            )
            .await
        };
        let kept = |n| vec![TableProviderFilterPushDown::Inexact; n];
        let declined = |n| vec![TableProviderFilterPushDown::Unsupported; n];

        let filters = [
            col("request_path").eq(lit("/items")),
            in_subquery(col("request_query"), subquery()),
            col("request_body").eq(lit("")).or(exists(subquery())),
            correlated("cached.request_headers"),
            correlated("cached.id"),
            in_subquery(col("id"), subquery()),
        ];
        assert_eq!(answers(&filters).await, [kept(4), declined(2)].concat());
        assert_eq!(answers(&filters[4..]).await, kept(2));
    }

    /// The ids an `on_zero_results: use_source` table returns for `id = wanted` when its
    /// accelerator is empty, over a source holding ids 1 to 6, scoped by `partition_filters`.
    async fn ids_from_the_source_fallback(
        partition_filters: Option<Vec<Expr>>,
        wanted: i64,
    ) -> Vec<i64> {
        use arrow::array::{Array, Int64Array};
        use arrow::record_batch::RecordBatch;

        let schema = write_lock_test_schema();
        let rows = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from((1..=6).collect::<Vec<i64>>()))],
        )
        .expect("batch builds");
        let source = Arc::new(
            data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![rows]])
                .expect("source table builds"),
        );
        let accelerator = Arc::new(
            data_components::arrow::write::MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator table builds"),
        ) as Arc<dyn TableProvider>;
        let mut builder = Builder::new(
            status::RuntimeStatus::new(),
            TableReference::bare("fallback_test"),
            Arc::new(FederatedTable::new_unchecked(source)),
            "mem_table".to_string(),
            Arc::clone(&accelerator),
            refresh::Refresh::new(RefreshMode::Disabled),
            Handle::current(),
        );
        builder.zero_results_action(ZeroResultsAction::UseSource);
        let table = builder.build().await.expect("accelerated table builds");
        table.refresher().set_initial_load_completed(true);
        table
            .update_partition_filters(partition_filters)
            .await
            .expect("partition filters are set");

        let ctx = SessionContext::new();
        let plan = table
            .scan_plan(
                &accelerator,
                &ctx.state(),
                None,
                &[col("id").eq(lit(wanted))],
                None,
            )
            .await
            .expect("the scan plans");
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("the scan runs");
        batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64");
                (0..ids.len()).map(|i| ids.value(i)).collect::<Vec<_>>()
            })
            .collect()
    }

    #[tokio::test]
    async fn the_source_fallback_reads_only_the_assigned_partitions() {
        // As the cluster stores a partition value: a string literal.
        let even_ids = || Some(vec![(col("id") % lit(2_i64)).eq(lit("0"))]);

        assert_eq!(
            ids_from_the_source_fallback(even_ids(), 5).await,
            Vec::<i64>::new(),
            "another executor's row"
        );
        assert_eq!(
            ids_from_the_source_fallback(even_ids(), 4).await,
            vec![4],
            "a row of an assigned partition"
        );
        assert_eq!(
            ids_from_the_source_fallback(Some(vec![]), 4).await,
            Vec::<i64>::new(),
            "no partition assigned"
        );
        assert_eq!(
            ids_from_the_source_fallback(None, 5).await,
            vec![5],
            "a table that is not partitioned"
        );
    }

    #[tokio::test]
    async fn new_partition_filters_owe_a_reload() {
        let (table, _accelerator) =
            accelerator_only_table(Some(ClusterRole::Executor), false).await;
        assert!(!table.refresh_params().read().await.reload);
        table
            .update_partition_filters(Some(vec![col("id").eq(lit("1"))]))
            .await
            .expect("partition filters are set");
        assert!(table.refresh_params().read().await.reload);
    }

    /// Regression test for #13548. Acceleration snapshot creation holds
    /// `accelerator_write_mutex` across its checkpoint and copy; before this
    /// fix a direct `INSERT INTO` committed straight through that, so a
    /// snapshot could capture rows no single point in time produced.
    ///
    /// Taking the lock where the plan is *built* would not have shown up here:
    /// the rows move when the plan executes, which is what this drives.
    ///
    /// Paused time: the 250 ms sleep below elapses only once every other task is
    /// idle, so the spawned write has either finished or parked on the lock by
    /// then — the check no longer depends on how fast the runner is.
    #[tokio::test(start_paused = true)]
    async fn test_a_direct_insert_waits_for_the_accelerator_write_lock() {
        let (table, accelerator, write_mutex) =
            table_with_write_lock(WriteMode::AcceleratorOnly).await;

        let guard = Arc::clone(&write_mutex).lock_owned().await;

        let ctx = SessionContext::new();
        let state = ctx.state();
        let plan = insert_plan(&table, &accelerator, &state).await;

        let write = tokio::spawn(datafusion::physical_plan::collect(plan, ctx.task_ctx()));

        // A write that does not wait runs to completion before the paused clock
        // can advance; one that waits is parked on the lock.
        tokio::time::sleep(Duration::from_millis(250)).await;

        assert!(
            !write.is_finished(),
            "a direct insert must not commit to the accelerator while snapshot creation holds the write lock"
        );
        assert_eq!(
            accelerator_row_count(&accelerator).await,
            0,
            "no row may reach the accelerator while the write lock is held"
        );

        drop(guard);

        let written = tokio::time::timeout(Duration::from_secs(10), write)
            .await
            .expect("the insert completes once the write lock is released")
            .expect("the write task does not panic")
            .expect("the insert succeeds");
        assert_eq!(written.len(), 1, "a write sink emits one row-count batch");
        assert_eq!(
            accelerator_row_count(&accelerator).await,
            3,
            "the rows land once the lock is released"
        );
    }

    /// A blocked write must not move the freshness marker before its rows
    /// land. `SnapshotsCreationPolicy::OnChange` skips a snapshot whose
    /// `last_updated_at` matches the previous snapshot's, so a write that
    /// stamped at plan time and then waited would hand its timestamp to the
    /// snapshot holding the lock ahead of it — and the next on-change snapshot
    /// would read an unchanged marker and skip, leaving the acknowledged write
    /// out of every snapshot until some later mutation moved it again.
    ///
    /// Paused time: the 250 ms sleep elapses only once the spawned write is idle
    /// — parked on the lock — so the marker is checked against a write that has
    /// provably reached it.
    #[tokio::test(start_paused = true)]
    async fn test_a_waiting_write_does_not_move_the_freshness_marker_early() {
        let (table, accelerator, write_mutex) =
            table_with_write_lock(WriteMode::AcceleratorOnly).await;

        let guard = Arc::clone(&write_mutex).lock_owned().await;
        let before = table.last_updated_at.load(Ordering::Acquire);

        let ctx = SessionContext::new();
        let state = ctx.state();
        let plan = insert_plan(&table, &accelerator, &state).await;
        let write = tokio::spawn(datafusion::physical_plan::collect(plan, ctx.task_ctx()));

        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(
            table.last_updated_at.load(Ordering::Acquire),
            before,
            "a write still waiting for the lock must not claim the table has changed"
        );

        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), write)
            .await
            .expect("the insert completes once the write lock is released")
            .expect("the write task does not panic")
            .expect("the insert succeeds");

        assert!(
            table.last_updated_at.load(Ordering::Acquire) > before,
            "the marker moves once the rows are written"
        );
    }

    /// The contrast that keeps the test above honest: `write_through` writes
    /// only to the federated source, and the accelerator learns of the change
    /// through refresh or CDC — both of which take this lock themselves. So it
    /// must *not* wait here, or the guard would be serializing writes that
    /// never touch the accelerator.
    #[tokio::test]
    async fn test_a_write_through_insert_does_not_take_the_accelerator_write_lock() {
        let (table, accelerator, write_mutex) =
            table_with_write_lock(WriteMode::WriteThrough).await;

        let guard = Arc::clone(&write_mutex).lock_owned().await;

        let ctx = SessionContext::new();
        let state = ctx.state();
        let plan = insert_plan(&table, &accelerator, &state).await;

        tokio::time::timeout(
            Duration::from_secs(10),
            datafusion::physical_plan::collect(plan, ctx.task_ctx()),
        )
        .await
        .expect("a write-through insert must not wait on the accelerator write lock")
        .expect("the insert succeeds");

        drop(guard);
    }

    /// The same gap, on the other two write verbs that reach the accelerator —
    /// a snapshot taken beside an unserialized `DELETE` or `UPDATE` captures a
    /// row set no point in time produced just as an `INSERT` does.
    ///
    /// Paused time, as above: the sleep elapses only once the delete has parked.
    #[tokio::test(start_paused = true)]
    async fn test_a_direct_delete_waits_for_the_accelerator_write_lock() {
        let (table, accelerator, write_mutex) =
            table_with_write_lock(WriteMode::AcceleratorOnly).await;

        // Seed three rows with the lock free, so the delete has something to do.
        let ctx = SessionContext::new();
        let state = ctx.state();
        let seed = insert_plan(&table, &accelerator, &state).await;
        datafusion::physical_plan::collect(seed, ctx.task_ctx())
            .await
            .expect("the seed insert succeeds");
        assert_eq!(accelerator_row_count(&accelerator).await, 3);

        let guard = Arc::clone(&write_mutex).lock_owned().await;

        // A predicate every seeded row satisfies. An empty filter list would
        // make the memory sink a no-op — it deletes what its filters match —
        // and a delete that removes nothing cannot show that it waited.
        let plan = TableLayer::delete_from(
            &table,
            &accelerator,
            &state,
            vec![col("id").lt(lit(1000_i64))],
        )
        .await
        .expect("the delete plan builds");
        let delete = tokio::spawn(datafusion::physical_plan::collect(plan, ctx.task_ctx()));

        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            !delete.is_finished(),
            "a direct delete must not reach the accelerator while snapshot creation holds the write lock"
        );
        assert_eq!(
            accelerator_row_count(&accelerator).await,
            3,
            "no row may be removed while the write lock is held"
        );

        drop(guard);

        tokio::time::timeout(Duration::from_secs(10), delete)
            .await
            .expect("the delete completes once the write lock is released")
            .expect("the delete task does not panic")
            .expect("the delete succeeds");
        assert_eq!(accelerator_row_count(&accelerator).await, 0);
    }

    #[tokio::test]
    async fn measure_layout_size_blocking_computes_directory_layout_size() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let meta = dir.path().join("metadata");
        let ds1 = dir.path().join("ds1");
        std::fs::create_dir_all(&meta).expect("create metadata dir");
        std::fs::create_dir_all(&ds1).expect("create ds1 dir");
        std::fs::write(meta.join("cayenne.db"), vec![1u8; 500]).expect("write catalog");
        std::fs::write(ds1.join("a.vortex"), vec![2u8; 200]).expect("write ds1 data");

        let layout = runtime_acceleration::snapshot::AccelerationLayout::cayenne(meta, ds1);

        let size = measure_layout_size_blocking(layout)
            .await
            .expect("blocking task succeeds")
            .expect("measurement completes");
        assert_eq!(size, 700);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn serialized_blocking_offloads_work_and_serializes_concurrent_calls() {
        use std::sync::atomic::AtomicUsize;

        let semaphore = Arc::new(Semaphore::new(1));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_concurrent = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let sem1 = Arc::clone(&semaphore);
        let in_flight1 = Arc::clone(&in_flight);
        let max_conc1 = Arc::clone(&max_concurrent);
        let first = tokio::spawn(async move {
            run_serialized_blocking(sem1, move |_| {
                let prev = in_flight1.fetch_add(1, Ordering::SeqCst);
                max_conc1.fetch_max(prev + 1, Ordering::SeqCst);
                entered_tx.send(()).expect("signal first walk entered");
                release_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("release first walk");
                in_flight1.fetch_sub(1, Ordering::SeqCst);
                1usize
            })
            .await
            .expect("first blocking task succeeds")
        });

        tokio::time::timeout(Duration::from_secs(2), entered_rx)
            .await
            .expect("first walk enters blocking pool")
            .expect("entered signal received");

        // While the blocking closure is parked, the single Tokio worker thread must
        // remain free to run ordinary async tasks immediately.
        let (ping_tx, ping_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = ping_tx.send(42u32);
        });
        let pong = tokio::time::timeout(Duration::from_millis(200), ping_rx)
            .await
            .expect("Tokio worker stayed responsive during blocking walk")
            .expect("ping delivered");
        assert_eq!(pong, 42);

        // Verify the first walk still owns the semaphore permit before launching the second.
        assert_eq!(semaphore.available_permits(), 0);
        semaphore
            .try_acquire()
            .expect_err("first walk must hold the semaphore permit");

        // Start a second measurement concurrently and verify it waits on the semaphore
        // instead of overlapping with the first.
        let (second_queued_tx, second_queued_rx) = tokio::sync::oneshot::channel();
        let (second_entered_tx, mut second_entered_rx) = tokio::sync::oneshot::channel();
        let sem2 = Arc::clone(&semaphore);
        let in_flight2 = Arc::clone(&in_flight);
        let max_conc2 = Arc::clone(&max_concurrent);
        let second = tokio::spawn(async move {
            let _ = second_queued_tx.send(());
            run_serialized_blocking(sem2, move |_| {
                let _ = second_entered_tx.send(());
                let prev = in_flight2.fetch_add(1, Ordering::SeqCst);
                max_conc2.fetch_max(prev + 1, Ordering::SeqCst);
                in_flight2.fetch_sub(1, Ordering::SeqCst);
                2usize
            })
            .await
            .expect("second blocking task succeeds")
        });

        tokio::time::timeout(Duration::from_secs(2), second_queued_rx)
            .await
            .expect("second task polled")
            .expect("queued signal received");
        tokio::task::yield_now().await;
        assert_eq!(semaphore.available_permits(), 0);
        second_entered_rx
            .try_recv()
            .expect_err("second walk must not enter while first walk holds the permit");
        assert_eq!(in_flight.load(Ordering::SeqCst), 1);
        assert_eq!(max_concurrent.load(Ordering::SeqCst), 1);

        release_tx.send(()).expect("release first walk");
        assert_eq!(first.await.expect("first join"), 1);
        assert_eq!(second.await.expect("second join"), 2);
        assert_eq!(
            max_concurrent.load(Ordering::SeqCst),
            1,
            "concurrent walks must be serialized behind the semaphore"
        );
    }

    #[tokio::test]
    async fn serialized_blocking_signals_cancellation_on_drop() {
        let semaphore = Arc::new(Semaphore::new(1));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (saw_cancel_tx, saw_cancel_rx) = tokio::sync::oneshot::channel();

        let task = tokio::spawn(async move {
            let _ = run_serialized_blocking(semaphore, move |cancelled| {
                started_tx.send(()).expect("signal start");
                let deadline = std::time::Instant::now() + Duration::from_secs(2);
                while !cancelled.load(Ordering::Relaxed) && std::time::Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(5));
                }
                let _ = saw_cancel_tx.send(cancelled.load(Ordering::Relaxed));
            })
            .await;
        });

        tokio::time::timeout(Duration::from_secs(2), started_rx)
            .await
            .expect("walk started")
            .expect("start signal");

        task.abort();

        let observed_cancel = tokio::time::timeout(Duration::from_secs(2), saw_cancel_rx)
            .await
            .expect("blocking walk exited promptly after cancellation")
            .expect("cancel signal delivered");
        assert!(
            observed_cancel,
            "dropping the measurement future must set the cooperative cancellation flag"
        );
    }
}
