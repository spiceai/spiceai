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

use self::append_cursor::AppendCursorStore;
use super::refresh::Refresh;
use super::refresh::get_timestamp;
use super::refresh_completion::RefreshRequestId;
use super::sink::AccelerationSink;
use super::synchronized_table::SynchronizedTable;
use crate::accelerated::caching::CacheRefreshHelper;
use crate::accelerated::timestamp_metrics_utils::with_find_max_timestamp_in_stream;
use crate::federated::FederatedTable;
use crate::filter_converter::TimestampFilterConvert;
use crate::filter_converter::create_timestamp_filter_convert;
use arrow::compute::filter_record_batch;
use arrow::{
    array::{Array, ArrayRef, AsArray, RecordBatch, TimestampNanosecondArray},
    datatypes::DataType,
    error::ArrowError,
    row::{RowConverter, Rows, SortField},
};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_tools::record_batch::{slice_memory_size, try_cast_to};
use arrow_tools::schema::schema_meta_get_computed_columns;
use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, WideningPlan, classify};
use arrow_tools::type_rewrite::rewrite_data_type;
use async_stream::stream;
use data_components::cdc::AccelerationContents;
use data_components::incremental_append::{
    AppendPlan, Fallback, IncrementalAppendSource, PinnedRead, RewrittenRows, SeedMark, TimeColumn,
    incremental_append_source,
};
use data_components::poly::PolyTableProvider;
use data_components::{FieldMetadata, metadata_enriched_table_provider};
use datafusion::catalog::MemoryCatalogProvider;
use datafusion::datasource::{DefaultTableSource, TableType};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::{SessionContext, SessionState};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_planner::ExtensionPlanner;
use datafusion::{
    common::{Column, DFSchema, ScalarValue, TableReference},
    dataframe::DataFrame,
    datasource::TableProvider,
    error::DataFusionError,
    logical_expr::{Expr, col},
    physical_plan::stream::RecordBatchStreamAdapter,
};
use datafusion_expr::{LogicalPlanBuilder, UNNAMED_TABLE, ident};
use datafusion_federation::{FederatedPlanner, FederatedTableProviderAdaptor};
use datafusion_optimizer_rules::physical_plan::HttpParamsPushdown;
use datafusion_table_providers::util::retriable_error::{
    check_and_mark_retriable_error, is_retriable_error,
};
use futures::{StreamExt, stream};
use opentelemetry::KeyValue;
use runtime_acceleration::dataupdate::{DataUpdatePublisher, StreamingDataUpdate, UpdateType};
use runtime_acceleration::{SnapshotPoll, SnapshotPollOutcome};
use runtime_component::dataset::TimeFormat;
use runtime_component::dataset::acceleration::RefreshMode;
use runtime_datafusion::analyzer_rule::AnalyzerRulesBuilder;
use runtime_datafusion::error::{
    SpiceExternalError, find_datafusion_root, format_datafusion_error, get_spice_df_error,
};
use runtime_datafusion::execution_plan::schema_cast::EnsureSchema;
use runtime_datafusion::extension::ExtensionPlanQueryPlanner;
use runtime_datafusion::extension::bytes_processed::BytesProcessedPhysicalOptimizer;
use runtime_datafusion::is_spice_internal_dataset;
use runtime_datafusion::managed_runtime::{self, ManagedRuntimeError};
use runtime_datafusion::optimizer_rule::avoid_vector_columns_on_index::AvoidDerivedVectorColumnOnIndexRule;
use runtime_datafusion::refresh_scan::get_data;
use runtime_datafusion::refresh_sql;
use runtime_datafusion::schema_provider::ensure_schema_exists;
use runtime_datafusion::session_config::get_df_default_config;
use runtime_datafusion_index::analyzer::{
    IndexTableScanExtensionPlanner, IndexTableScanOptimizerRule,
};
use runtime_metrics::acceleration as metrics;
use runtime_metrics::telemetry::track_bytes_processed;
use runtime_object_store::registry::default_runtime_env;
use runtime_request_context::{AsyncMarker, RequestContext};
use runtime_status as status;
use snafu::{OptionExt, ResultExt};
use spice_table::{LayerWalk, SpiceTable};
use spicepod::metric::Metrics;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, Ordering};
use std::time::{Duration, UNIX_EPOCH};
use std::{sync::Arc, time::SystemTime};
use telemetry::timing::MultiTimeMeasurement;
use tokio::{
    runtime::Handle,
    sync::{Mutex, RwLock, Semaphore, oneshot},
    time::Instant,
};
use tracing::{Instrument, Span};
use util::fibonacci_backoff::FibonacciBackoffBuilder;
use util::timestamp_filter::PartitionMark;
use util::timestamp_filter::data_type_to_timestamp_format;
use util::timestamp_filter::is_day_granular;
use util::{RetryError, retry};

pub mod append_cursor;
pub mod changes;
#[cfg(test)]
mod deletion;
mod latest_by_time;
mod published_append;
mod slow_refresh;
mod source_schema;

pub use source_schema::SourceSchemaEvolution;

/// The largest UTC offset a time may carry (+14:00), in nanoseconds.
const MAX_UTC_OFFSET_NANOS: i128 = 14 * 3_600 * 1_000_000_000;

// Reuse the single shared schema-evolution instrument rather than registering a
// same-named counter under a second meter.
use runtime_component::schema_evolution::SCHEMA_EVOLUTION_FAILED;

const NANOS_TO_MILLIS: i128 = 1_000_000;

// Callback which is called after each batch of streaming data is processed by the `RefreshTask`.
type StreamBatchProcessCallback =
    Arc<Mutex<Box<dyn FnMut() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>>>;

fn table_provider_with_existing_metadata(
    provider: Arc<dyn TableProvider>,
) -> Arc<dyn TableProvider> {
    let schema = provider.schema();
    let table_metadata = schema.metadata().clone();
    let field_metadata = schema
        .fields()
        .iter()
        .filter_map(|field| {
            let metadata = field.metadata().clone();
            (!metadata.is_empty()).then(|| (field.name().clone(), metadata))
        })
        .collect::<FieldMetadata>();

    if table_metadata.is_empty() && field_metadata.is_empty() {
        return provider;
    }

    metadata_enriched_table_provider_preserving_indexes(provider, &table_metadata, &field_metadata)
}

/// Pushes metadata enrichment to the base of the provider stack, keeping every
/// layer above it intact so indexes and federation stay discoverable.
fn metadata_enriched_table_provider_preserving_indexes(
    provider: Arc<dyn TableProvider>,
    table_metadata: &HashMap<String, String>,
    field_metadata: &FieldMetadata,
) -> Arc<dyn TableProvider> {
    if table_metadata.is_empty() && field_metadata.is_empty() {
        return provider;
    }

    let enrich = |base: Arc<dyn TableProvider>| {
        metadata_enriched_table_provider(base, table_metadata.clone(), field_metadata.clone())
    };

    spice_table::rebuild_base(&provider, &enrich)
}

#[derive(Debug, Clone, Default)]
struct RefreshStat {
    pub num_rows: usize,
    pub memory_size: usize,
}

/// Collects the indexes attached anywhere in a dataset's stack.
///
/// Kept as a plain fn (not async) so the identity set used for de-duplication
/// never appears inside an async fn and cannot make the enclosing future
/// non-`Send`.
pub(crate) fn collect_indexes_from_provider(
    root: &Arc<dyn datafusion::catalog::TableProvider>,
) -> Vec<Arc<dyn spice_table::Index + Send + Sync>> {
    let mut seen = std::collections::HashSet::new();
    spice_table::nodes(root.as_ref(), LayerWalk::Read)
        .flat_map(SpiceTable::indexes)
        .filter(|index| seen.insert(Arc::as_ptr(index).cast::<()>()))
        .map(Arc::clone)
        .collect()
}

/// Walks the federated provider chain and collects indexes from **every** [`IndexLayer`]
/// layer encountered, stepping through the read-transparent wrapper layers so that indexes nested
/// inside them are not silently missed. These indexes receive write lifecycle hooks alongside
/// accelerator refreshes.
///
/// Uses `try_table_provider_sync` to avoid blocking when the federated provider is deferred
/// (e.g. during schema evolution). If the provider is not yet available, returns an empty list.
pub(crate) fn indexes_from_federated(
    federated: &FederatedTable,
) -> Vec<Arc<dyn spice_table::Index + Send + Sync>> {
    let Some(root) = federated.try_table_provider_sync() else {
        return Vec::new();
    };
    collect_indexes_from_provider(&root)
}

/// Collects every index attached to this dataset, from both sides of the accelerated table.
///
/// An external-store vector/search index (e.g. S3 Vectors, Elasticsearch) is only ever attached
/// via `IndexLayer` on the *federated/read* side (`EmbeddingConnector::wrap_table` wraps
/// the source connector, not the accelerator) — `collect_indexes_from_provider(accelerator)` alone
/// finds nothing for these, while an index layered over the *accelerator* itself is found only
/// there. Both are checked here, deduplicating by pointer identity (mirroring
/// `collect_indexes_from_provider`'s own dedup) in case an index is ever reachable through both
/// paths.
pub(crate) fn collect_all_indexes(
    accelerator: &Arc<dyn datafusion::catalog::TableProvider>,
    federated: &FederatedTable,
) -> Vec<Arc<dyn spice_table::Index + Send + Sync>> {
    let mut seen = std::collections::HashSet::new();
    collect_indexes_from_provider(accelerator)
        .into_iter()
        .chain(indexes_from_federated(federated))
        .filter(|index| seen.insert(Arc::as_ptr(index).cast::<()>()))
        .collect()
}

/// Whether a successful refresh changed the accelerator's contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshOutcome {
    /// The refresh may have written to or reloaded the accelerator.
    Refreshed,
    /// The accelerator already matched the source, so nothing was written:
    /// the source reported unchanged data, or no newer snapshot was available.
    UpToDate,
}

pub struct RefreshTaskBuilder {
    runtime_status: Arc<status::RuntimeStatus>,
    dataset_name: TableReference,
    federated: Arc<FederatedTable>,
    federated_source: Option<String>,
    accelerator: Arc<dyn TableProvider>,
    change_sink: Option<runtime_acceleration::change_sink::ChangeSink>,
    cache_write_sender: Option<super::caching::CacheWriteSender>,
    disable_federation: bool,
    // Used to control how many parallel refreshes the runtime performs.
    semaphore: Option<Arc<Semaphore>>,
    metrics: Option<Metrics>,
    cpu_runtime: Option<Handle>,
    io_runtime: Handle,
    resource_monitor: Option<runtime_resources::ResourceMonitor>,
    /// The runtime's query `RuntimeEnv`: its memory pool bounds what a refresh holds in
    /// memory, and its disk manager is where the refresh spills. `None` uses an unbounded
    /// default.
    query_runtime_env: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
    /// Mutex to protect concurrent access to the accelerator during cache/snapshot operations.
    accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    on_stream_batch_process_callback: Option<StreamBatchProcessCallback>,
    last_updated_at: Arc<AtomicI64>,
    /// Shared flag that `AcceleratedTable::scan` checks to decide whether the
    /// initial data load has completed. Set to `true` just before the status
    /// transitions to `Ready` so there is no window where the runtime reports
    /// ready but scans still see `initial_load_completed == false`.
    initial_load_completed: Option<Arc<AtomicBool>>,
    /// Whether the acceleration uses S3 Express One Zone storage.
    is_s3_express_acceleration: bool,
    /// The acceleration engine's own type rewrites, forwarded to the sink so an
    /// engine-imposed type is not reported as a stale acceleration schema.
    engine_type_rewrites: arrow_tools::type_rewrite::TypeRewriteRules,
    /// State for `refresh_mode: snapshot`. Required when the refresh mode is
    /// [`RefreshMode::Snapshot`]; ignored otherwise.
    snapshot_refresh_state: Option<crate::accelerated::snapshots::SnapshotRefreshState>,
    /// Per-dataset `cdc_*` parameter overrides drawn from
    /// `dataset.acceleration.params`.
    cdc_param_overrides: Option<Arc<HashMap<String, String>>>,
    /// Requests to reload a change stream's served partitions.
    reload_requests: Option<tokio::sync::mpsc::Receiver<RefreshRequestId>>,
    /// The cache keys a write is pending for, shared with the caching scan and
    /// its batched writer. `RefreshMode::Caching`'s periodic stale-row refresh
    /// replaces the entries it refreshes, so it has to claim each key for the
    /// same reason every other writer does — see [`caching::CacheKeyClaim`].
    in_flight_revalidations: super::caching::InFlightRevalidations,
    /// Where an append refresh keeps the source snapshot it last loaded; `None` for a
    /// refresh that never follows snapshots.
    append_cursor_store: Option<AppendCursorStore>,
    /// Forwards committed append refreshes to the dataset's `DoExchange`
    /// subscribers.
    data_update_publisher: Option<DataUpdatePublisher>,
    /// Lets a full refresh take a source schema change the dataset's
    /// `on_schema_change` policy evolves; see [`SourceSchemaEvolution`].
    source_schema_evolution: Option<SourceSchemaEvolution>,
}

impl RefreshTaskBuilder {
    #[must_use]
    pub fn new(
        runtime_status: Arc<status::RuntimeStatus>,
        dataset_name: TableReference,
        federated: Arc<FederatedTable>,
        federated_source: Option<String>,
        accelerator: Arc<dyn TableProvider>,
        io_runtime: Handle,
        accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    ) -> Self {
        Self {
            runtime_status,
            dataset_name,
            federated,
            federated_source,
            accelerator,
            change_sink: None,
            cache_write_sender: None,
            disable_federation: false,
            semaphore: None,
            metrics: None,
            cpu_runtime: None,
            io_runtime,
            resource_monitor: None,
            query_runtime_env: None,
            accelerator_write_mutex,
            on_stream_batch_process_callback: None,
            last_updated_at: Arc::new(AtomicI64::new(0)),
            initial_load_completed: None,
            is_s3_express_acceleration: false,
            engine_type_rewrites: &[],
            snapshot_refresh_state: None,
            cdc_param_overrides: None,
            reload_requests: None,
            in_flight_revalidations: Arc::new(parking_lot::Mutex::new(
                std::collections::HashMap::new(),
            )),
            append_cursor_store: None,
            data_update_publisher: None,
            source_schema_evolution: None,
        }
    }

    /// Lets each full refresh read the source's schema again and take a change the
    /// dataset's `on_schema_change` policy evolves.
    #[must_use]
    pub fn with_source_schema_evolution(
        mut self,
        evolution: Option<SourceSchemaEvolution>,
    ) -> Self {
        self.source_schema_evolution = evolution;
        self
    }

    /// Forward each committed append refresh to the dataset's `DoExchange`
    /// subscribers, so an append stream sees refresh-driven appends.
    #[must_use]
    pub fn with_data_update_publisher(
        mut self,
        publisher: Option<DataUpdatePublisher>,
    ) -> RefreshTaskBuilder {
        self.data_update_publisher = publisher;
        self
    }

    #[must_use]
    pub fn with_change_sink(
        mut self,
        sink: Option<runtime_acceleration::change_sink::ChangeSink>,
    ) -> Self {
        self.change_sink = sink;
        self
    }

    #[must_use]
    pub fn with_cache_write_sender(
        mut self,
        sender: Option<super::caching::CacheWriteSender>,
    ) -> Self {
        self.cache_write_sender = sender;
        self
    }

    /// Sets the `disable_federation` flag
    #[must_use]
    pub fn with_disable_federation(mut self, disable: bool) -> RefreshTaskBuilder {
        self.disable_federation = disable;
        self
    }

    #[must_use]
    pub fn with_semaphore(mut self, semaphore: Arc<Semaphore>) -> RefreshTaskBuilder {
        self.semaphore = Some(semaphore);
        self
    }

    #[must_use]
    pub fn with_metrics(mut self, metrics: Option<Metrics>) -> RefreshTaskBuilder {
        self.metrics = metrics;
        self
    }

    #[must_use]
    pub fn with_cpu_runtime(mut self, runtime: Option<Handle>) -> RefreshTaskBuilder {
        self.cpu_runtime = runtime;
        self
    }

    #[must_use]
    pub fn with_resource_monitor(
        mut self,
        monitor: runtime_resources::ResourceMonitor,
    ) -> RefreshTaskBuilder {
        self.resource_monitor = Some(monitor);
        self
    }

    #[must_use]
    pub fn with_query_runtime_env(
        mut self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) -> RefreshTaskBuilder {
        self.query_runtime_env = Some(runtime_env);
        self
    }

    #[must_use]
    pub fn with_on_stream_batch_process_callback(
        mut self,
        callback: Option<StreamBatchProcessCallback>,
    ) -> RefreshTaskBuilder {
        self.on_stream_batch_process_callback = callback;
        self
    }

    #[must_use]
    pub fn with_last_updated_at(mut self, last_updated_at: Arc<AtomicI64>) -> RefreshTaskBuilder {
        self.last_updated_at = last_updated_at;
        self
    }

    #[must_use]
    pub fn with_initial_load_completed(
        mut self,
        initial_load_completed: Arc<AtomicBool>,
    ) -> RefreshTaskBuilder {
        self.initial_load_completed = Some(initial_load_completed);
        self
    }

    /// Set whether the acceleration uses S3 Express One Zone storage.
    #[must_use]
    pub fn with_s3_express_acceleration(mut self, is_s3_express: bool) -> RefreshTaskBuilder {
        self.is_s3_express_acceleration = is_s3_express;
        self
    }

    /// Declare the acceleration engine's own type rewrites.
    #[must_use]
    pub fn with_engine_type_rewrites(
        mut self,
        rules: arrow_tools::type_rewrite::TypeRewriteRules,
    ) -> RefreshTaskBuilder {
        self.engine_type_rewrites = rules;
        self
    }

    /// Provide the snapshot-refresh state required for `RefreshMode::Snapshot`.
    #[must_use]
    pub fn with_snapshot_refresh_state(
        mut self,
        state: Option<crate::accelerated::snapshots::SnapshotRefreshState>,
    ) -> RefreshTaskBuilder {
        self.snapshot_refresh_state = state;
        self
    }

    /// Share the caching accelerator's claim set, so the periodic stale-row
    /// refresh claims the keys it replaces.
    #[must_use]
    pub fn with_in_flight_revalidations(
        mut self,
        in_flight_revalidations: super::caching::InFlightRevalidations,
    ) -> RefreshTaskBuilder {
        self.in_flight_revalidations = in_flight_revalidations;
        self
    }

    /// Where an append refresh keeps the source snapshot it last loaded.
    #[must_use]
    pub fn with_append_cursor_store(
        mut self,
        store: Option<AppendCursorStore>,
    ) -> RefreshTaskBuilder {
        self.append_cursor_store = store;
        self
    }

    /// Provide per-dataset `cdc_*` parameter overrides. These layer on top of
    /// the process-global [`changes::CdcConfig`] only for this dataset's
    /// changes stream.
    #[must_use]
    pub fn with_cdc_param_overrides(
        mut self,
        overrides: Option<Arc<HashMap<String, String>>>,
    ) -> RefreshTaskBuilder {
        self.cdc_param_overrides = overrides;
        self
    }

    /// Provide the requests that reload a change stream's served partitions;
    /// see [`crate::accelerated::AcceleratedTable::trigger_reload`].
    #[must_use]
    pub fn with_reload_requests(
        mut self,
        reload_requests: Option<tokio::sync::mpsc::Receiver<RefreshRequestId>>,
    ) -> RefreshTaskBuilder {
        self.reload_requests = reload_requests;
        self
    }

    #[must_use]
    pub fn build(self) -> RefreshTask {
        self.build_with_refresh_write(Arc::default())
    }

    pub(super) fn build_with_refresh_write(self, refresh_write: Arc<Mutex<()>>) -> RefreshTask {
        let semaphore = self
            .semaphore
            .unwrap_or_else(|| Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)));

        // Create the acceleration sink at build time rather than storing it in the builder.
        //
        // Design rationale: While this creates the sink even if the RefreshTask is never used,
        // this approach is necessary because:
        // 1. The sink requires the accelerator Arc, which the builder owns
        // 2. Storing the sink in the builder would require the builder to be mutable or use
        //    interior mutability (e.g., `Option<Arc<RwLock<AccelerationSink>>>`)
        // 3. In practice, RefreshTask is always used immediately after building - it's not a
        //    speculative construction pattern
        // 4. The sink itself is lightweight (just wraps an Arc to the accelerator)
        //
        // Trade-off: This creates a small amount of overhead (one Arc + RwLock allocation) even
        // if the task is never executed, but simplifies the builder API and ownership model.
        // The alternative of lazy initialization would add complexity without meaningful benefit
        // given the typical usage pattern.
        // Extract indexes from the federated provider chain so they receive write
        // lifecycle hooks without needing to be manually plumbed through as sink_indexes.
        let federated_indexes = indexes_from_federated(&self.federated);
        let sink = Arc::new(RwLock::new(
            AccelerationSink::new(Arc::clone(&self.accelerator), self.dataset_name.to_string())
                .with_sink_indexes(federated_indexes)
                .with_engine_type_rewrites(self.engine_type_rewrites),
        ));

        let dataset_metric_labels = DatasetMetricLabels::new(&self.dataset_name);

        let session_state = Arc::clone(&crate::accelerated::caching::SHARED_SESSION_STATE);

        RefreshTask {
            runtime_status: self.runtime_status,
            dataset_name: self.dataset_name,
            dataset_metric_labels,
            refresh_durations: slow_refresh::RefreshDurations::default(),
            federated: self.federated,
            federated_source: self.federated_source,
            accelerator: self.accelerator,
            sink,
            disable_federation: self.disable_federation,
            semaphore,
            enabled_metrics: self
                .metrics
                .as_ref()
                .map(spicepod::metric::Metrics::enabled_metrics)
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .cloned()
                .collect(),
            cpu_runtime: self.cpu_runtime,
            io_runtime: self.io_runtime,
            resource_monitor: self.resource_monitor,
            query_runtime_env: self.query_runtime_env,
            accelerator_write_mutex: self.accelerator_write_mutex,
            on_stream_batch_process_callback: self.on_stream_batch_process_callback,
            last_updated_at: self.last_updated_at,
            initial_load_completed: self.initial_load_completed,
            is_s3_express_acceleration: self.is_s3_express_acceleration,
            engine_type_rewrites: self.engine_type_rewrites,
            snapshot_refresh_state: self.snapshot_refresh_state,
            change_sink: tokio::sync::OnceCell::new_with(self.change_sink),
            cache_write_sender: self.cache_write_sender,
            cdc_param_overrides: self.cdc_param_overrides,
            reload_requests: parking_lot::Mutex::new(self.reload_requests),
            in_flight_revalidations: self.in_flight_revalidations,
            append_cursor_store: self.append_cursor_store,
            data_update_publisher: self.data_update_publisher,
            source_schema_evolution: self.source_schema_evolution,
            last_append_fallback: parking_lot::Mutex::new(None),
            session_state,
            refresh_write,
        }
    }
}

/// Prebuilt metric labels for one dataset. The `dataset` label value is held as
/// an `Arc<str>` inside a `KeyValue`, so cloning it is a refcount bump rather
/// than a fresh `dataset_name.to_string()` heap copy. This lets the CDC apply
/// loop (and the refresh ingestion loop) record their per-event / per-batch
/// metrics without re-allocating the label on every call. Built once per
/// dataset task; the emitted metric output is byte-identical to constructing the
/// label inline.
#[derive(Debug, Clone)]
pub(crate) struct DatasetMetricLabels {
    /// A single-element array holding `KeyValue { "dataset": Arc<str> }` so
    /// dataset-only record sites can pass `&self.dataset_only` — no allocation,
    /// no clone.
    dataset_only: [KeyValue; 1],
}

impl DatasetMetricLabels {
    pub(crate) fn new(dataset_name: &TableReference) -> Self {
        Self::from_name(&dataset_name.to_string())
    }

    pub(crate) fn from_name(dataset_name: &str) -> Self {
        Self {
            dataset_only: [KeyValue::new("dataset", Arc::<str>::from(dataset_name))],
        }
    }

    /// The dataset-only label set — a zero-allocation slice reuse.
    pub(crate) fn dataset(&self) -> &[KeyValue] {
        &self.dataset_only
    }

    /// The dataset label plus one additional static-valued label. Cloning the
    /// cached dataset `KeyValue` is an `Arc` refcount bump and the static second
    /// label allocates nothing, so only the two-element stack array is produced —
    /// no string copy.
    pub(crate) fn tagged(&self, key: &'static str, value: &'static str) -> [KeyValue; 2] {
        [self.dataset_only[0].clone(), KeyValue::new(key, value)]
    }
}

pub struct RefreshTask {
    runtime_status: Arc<status::RuntimeStatus>,
    dataset_name: TableReference,
    /// Prebuilt per-dataset metric labels (see [`DatasetMetricLabels`]), reused
    /// by the hot metric-record sites instead of re-allocating the label.
    dataset_metric_labels: DatasetMetricLabels,
    /// How long recent successful refreshes took, which a running refresh is compared
    /// with to report one that is far slower.
    refresh_durations: slow_refresh::RefreshDurations,
    federated: Arc<FederatedTable>,
    federated_source: Option<String>,
    accelerator: Arc<dyn TableProvider>,
    sink: Arc<RwLock<AccelerationSink>>,
    disable_federation: bool,
    // Used to control how many parallel refreshes the runtime performs.
    semaphore: Arc<Semaphore>,
    enabled_metrics: HashSet<String>,
    cpu_runtime: Option<Handle>,
    io_runtime: Handle,
    resource_monitor: Option<runtime_resources::ResourceMonitor>,
    /// The runtime's query `RuntimeEnv`: its memory pool bounds what a refresh holds in
    /// memory, and its disk manager is where the refresh spills. `None` uses an unbounded
    /// default.
    query_runtime_env: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
    /// Mutex to protect concurrent access to the accelerator during cache/snapshot operations.
    accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    on_stream_batch_process_callback: Option<StreamBatchProcessCallback>,
    last_updated_at: Arc<AtomicI64>,
    /// Shared flag set to `true` just before status transitions to `Ready`.
    initial_load_completed: Option<Arc<AtomicBool>>,
    /// Whether the acceleration uses S3 Express One Zone storage.
    is_s3_express_acceleration: bool,
    /// The acceleration engine's own creation-time type rewrites. The CDC
    /// schema-evolution check normalizes the incoming schema with these so an
    /// engine-imposed type is not classified as drift.
    pub(crate) engine_type_rewrites:
        &'static [&'static dyn arrow_tools::type_rewrite::TypeRewriteRule],
    /// Per-dataset state required for `RefreshMode::Snapshot`. `None` for all
    /// other refresh modes.
    snapshot_refresh_state: Option<crate::accelerated::snapshots::SnapshotRefreshState>,
    change_sink: tokio::sync::OnceCell<runtime_acceleration::change_sink::ChangeSink>,
    cache_write_sender: Option<super::caching::CacheWriteSender>,
    /// Per-dataset `cdc_*` parameter overrides drawn from `dataset.acceleration.params`.
    pub(crate) cdc_param_overrides: Option<Arc<HashMap<String, String>>>,
    /// Requests to reload a change stream's served partitions, taken by the
    /// change stream when it starts.
    pub(crate) reload_requests:
        parking_lot::Mutex<Option<tokio::sync::mpsc::Receiver<RefreshRequestId>>>,
    in_flight_revalidations: super::caching::InFlightRevalidations,
    /// Where an append refresh keeps the source snapshot it last loaded.
    append_cursor_store: Option<AppendCursorStore>,
    /// Forwards committed append refreshes to the dataset's `DoExchange`
    /// subscribers.
    data_update_publisher: Option<DataUpdatePublisher>,
    /// Lets a full refresh take a source schema change the dataset's
    /// `on_schema_change` policy evolves; see [`SourceSchemaEvolution`].
    source_schema_evolution: Option<SourceSchemaEvolution>,
    /// The reason the last append refresh read by time instead of following its
    /// source's commits, so the warning repeats only when the reason changes.
    last_append_fallback: parking_lot::Mutex<Option<&'static str>>,
    /// Built once instead of a fresh `SessionContext` per stale entry.
    session_state: Arc<SessionState>,
    /// A replacement must see the previous save before choosing its append window.
    /// Lock order is subscriber fence, `refresh_write`, sink, accelerator write lock.
    refresh_write: Arc<Mutex<()>>,
}

impl std::fmt::Debug for RefreshTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshTask")
            .field("runtime_status", &self.runtime_status)
            .field("dataset_name", &self.dataset_name)
            .field("federated", &self.federated)
            .field("federated_source", &self.federated_source)
            .field("accelerator", &self.accelerator)
            .field("sink", &self.sink)
            .field("disable_federation", &self.disable_federation)
            .field("semaphore", &self.semaphore)
            .field("enabled_metrics", &self.enabled_metrics)
            .field("cpu_runtime", &self.cpu_runtime)
            .field("io_runtime", &self.io_runtime)
            .field("resource_monitor", &self.resource_monitor)
            .finish_non_exhaustive()
    }
}

/// Which stored rows an append's incoming rows are compared with, by the keep-newest
/// selection and the exact-row dedupe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoredRowsFrom {
    /// Nothing: a full load overwrites the stored rows, and an append into an empty
    /// acceleration has none.
    None,
    /// The stored rows from the high-water mark the source filter used, compared the
    /// way that filter compares the time column (`convert_high_water_mark`).
    AfterMark(i128),
    /// The stored rows at or after the lowest time the incoming rows can hold.
    AtOrAfter(i128),
    /// Every stored row, when no mark is safe.
    All,
}

impl StoredRowsFrom {
    /// The high-water mark an append read from the acceleration, when it has one.
    fn from_mark(mark: Option<i128>) -> Self {
        mark.map_or(Self::None, Self::AfterMark)
    }

    fn from_seed(seed: SeedMark) -> Self {
        match seed {
            // A lowest time past the signed range is the highest possible mark, which
            // compares no stored row.
            SeedMark::Lowest(nanos) => Self::AtOrAfter(i128::try_from(nanos).unwrap_or(i128::MAX)),
            SeedMark::AllStoredRows(_) => Self::All,
        }
    }

    /// The filter selecting the stored rows to compare, or `None` for all of them.
    ///
    /// The stored rows are selected by the time column alone. The source filter also
    /// bounds the partition column, which only narrows what it reads: every row it
    /// brings back passes the time comparison, so its stored copy is selected here.
    fn filter(self, converter: &TimestampFilterConvert) -> Option<Expr> {
        match self {
            Self::None | Self::All => None,
            Self::AfterMark(mark) => {
                Some(converter.convert_high_water_mark(mark, PartitionMark::Unbounded))
            }
            Self::AtOrAfter(mark) => Some(converter.convert_at_or_after_mark(mark)),
        }
    }
}

/// What one read of the stored rows says about where a time-filtered append
/// resumes ([`RefreshTask::newest_stored`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct NewestStored {
    /// `max(time_column) − refresh_append_overlap`, in nanoseconds since 1970.
    mark: i128,
    /// What the newest stored row says about `time_partition_column` at `mark`.
    /// `None` when that row does not answer: the read did not ask it, or the row
    /// is after the mark, and [`RefreshTask::partition_mark`] finds the row that
    /// is not.
    partition: Option<PartitionMark>,
}

/// Whether the read of the newest stored time also reads what that row says about
/// `time_partition_column`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionOfNewestRow {
    NotRead,
    Read,
}

/// Where a time-filtered append resumes reading its source.
#[derive(Debug, Clone, Copy)]
struct AppendMark {
    /// The high-water mark of the time column, in nanoseconds since 1970.
    time: i128,
    /// What the stored rows say about `time_partition_column` at that mark.
    partition: PartitionMark,
}

/// What an append refresh read.
enum AppendRead {
    /// The source holds nothing the acceleration lacks, decided from its metadata
    /// alone: no data was scanned.
    UpToDate,
    /// The rows to write, and the source snapshot to save as loaded once they are.
    Update {
        update: StreamingDataUpdate,
        cursor: Option<String>,
    },
}

impl AppendRead {
    fn without_cursor(update: StreamingDataUpdate) -> Self {
        Self::Update {
            update,
            cursor: None,
        }
    }
}

impl RefreshTask {
    async fn change_sink(&self) -> &runtime_acceleration::change_sink::ChangeSink {
        self.change_sink
            .get_or_init(|| async {
                use runtime_acceleration::change_sink::provider::ProviderChangeSinkBackend;
                use runtime_acceleration::change_sink::{ChangeSink, ChangeSinkContext};

                let mut context = ChangeSinkContext::new(
                    self.dataset_name.clone(),
                    Arc::clone(&self.accelerator),
                );
                context.write_lock = Arc::clone(&self.accelerator_write_mutex);
                ChangeSink::new(
                    Arc::new(ProviderChangeSinkBackend::new(context)),
                    util::session_state::session_context(),
                    &Handle::current(),
                    changes::dataset_cdc_config(self.cdc_param_overrides.as_deref())
                        .prefetch_buffer,
                )
            })
            .await
    }

    #[must_use]
    pub fn builder(
        runtime_status: Arc<status::RuntimeStatus>,
        dataset_name: TableReference,
        federated: Arc<FederatedTable>,
        federated_source: Option<String>,
        accelerator: Arc<dyn TableProvider>,
        io_runtime: Handle,
        accelerator_write_mutex: Arc<runtime_acceleration::write_lock::AcceleratorWriteLock>,
    ) -> RefreshTaskBuilder {
        RefreshTaskBuilder::new(
            runtime_status,
            dataset_name,
            federated,
            federated_source,
            accelerator,
            io_runtime,
            accelerator_write_mutex,
        )
    }

    /// Subscribes a new acceleration table provider to the existing `AccelerationSink` managed by this `RefreshTask`.
    pub async fn add_synchronized_table(&self, synchronized_table: SynchronizedTable) {
        self.sink
            .write()
            .await
            .add_synchronized_table(synchronized_table);
    }

    /// Runs one refresh to completion.
    ///
    /// Reports whether the refresh changed the accelerator, so callers can skip
    /// work (such as results-cache invalidation) after a refresh that found
    /// nothing new.
    ///
    /// # Errors
    ///
    /// Returns an error if the source cannot be queried, the refresh SQL fails to
    /// plan or execute, or the resulting data cannot be written to the accelerator.
    pub async fn run(&self, refresh: Refresh) -> super::Result<RefreshOutcome> {
        // Source-consuming refreshes wait before taking a refresh slot: an accelerated
        // view's source is the tables it reads, whose refreshes also need a slot.
        // Snapshot refreshes read their store independently of the federated source.
        if refresh.mode != RefreshMode::Snapshot {
            let _ = self.federated.try_wait_table_provider().await;
        }

        let max_retries = if refresh.retry_enabled {
            refresh.retry_max_attempts
        } else {
            Some(0)
        };

        let retry_strategy = FibonacciBackoffBuilder::new()
            .max_retries(max_retries)
            .build();

        let mut spans = vec![];
        let mut parent_span = Span::current();
        for dataset_name in self.get_dataset_names().await {
            let span = tracing::span!(target: "task_history", parent: &parent_span, tracing::Level::INFO, "acceleration_refresh", input = %dataset_name);
            spans.push(span.clone());
            parent_span = span;
        }
        let span = spans
            .iter()
            .last()
            .unwrap_or_else(|| unreachable!("There is always at least one span"));
        let result = retry(retry_strategy, || async {
            // Limit parallel refreshes via a semaphore. The permit covers one attempt, so a
            // refresh waiting out a retry backoff does not hold back other datasets.
            let _permit = self.semaphore.acquire().await;
            match self.run_once(&refresh).await {
                Ok(outcome) => Ok(outcome),
                Err(retry_err) => {
                    if !self.runtime_status.is_shutdown()
                        && let Some(error) = attempt_refresh_error(&retry_err)
                    {
                        self.record_refresh_error(error, &refresh.mode).await;
                    }
                    Err(retry_err)
                }
            }
        })
        .instrument(span.clone())
        .await;

        // Log any failure that ended the loop. Generation-change is counted
        // here so a recovered 412 is silent; other errors were counted above
        // on each attempt so unbounded retries stay visible.
        if let Some(e) = terminal_refresh_error(&result, self.runtime_status.is_shutdown()) {
            tracing::error!(
                "Failed to refresh {} {}: {e}",
                self.component_type(),
                include_source_to_table_name(&self.dataset_name, self.federated_source.as_deref())
            );
            for span in &spans {
                tracing::error!(target: "task_history", parent: span, "{e}");
            }
            if let Some(error) = terminal_generation_change_refresh_error(&result, false) {
                self.record_refresh_error(error, &refresh.mode).await;
            }
        }

        result
    }

    async fn run_once(
        &self,
        refresh: &Refresh,
    ) -> Result<RefreshOutcome, RetryError<super::Error>> {
        // `changes` streams are applied by their own worker and `disabled` never
        // refreshes. Overrides are checked before a refresh is queued, so reaching here
        // in either mode is a bug in a caller: fail the refresh, without retries, rather
        // than panic the worker.
        if matches!(refresh.mode, RefreshMode::Disabled | RefreshMode::Changes) {
            return Err(RetryError::permanent(super::Error::RefreshModeCannotRun {
                dataset_name: self.dataset_name.to_string(),
                mode: super::refresh::refresh_mode_name(refresh.mode),
            }));
        }

        // Snapshot polling owns its status and metrics and reads no source, including
        // the timestamp queries used to measure a source-consuming refresh's lag.
        if refresh.mode == RefreshMode::Snapshot {
            let labels = self.get_dataset_label_sets(&refresh.mode).await;
            let _timer = MultiTimeMeasurement::new(&metrics::REFRESH_DURATION_MS, &labels);
            return self.refresh_from_snapshot(refresh, &labels).await;
        }

        // A refresh whose source has not been reached yet waits for it before it runs,
        // and reports `Refreshing` only then: while the source cannot be reached, the
        // dataset is served from its acceleration and reports `Error` with the cause.
        // Immediate for a source already reached.
        let _ = self.federated.try_wait_table_provider().await;

        self.set_refresh_status(
            refresh.display_sql().as_deref(),
            status::ComponentStatus::Refreshing,
        )
        .await;

        let dataset_metrics_label_sets = self.get_dataset_label_sets(&refresh.mode).await;

        let started = Instant::now();
        let _slow_refresh_watch = self.watch_for_slow_refresh(refresh.mode);
        // Even the lag query must see the previous save. That save needs no refresh slot.
        if matches!(refresh.mode, RefreshMode::Full | RefreshMode::Append) {
            drop(self.refresh_write.lock().await);
        }

        // max_timestamp_before_refresh is needed if at least one of the following metrics is enabled:
        //  * METRIC_MAX_TIMESTAMP_BEFORE_REFRESH_MS
        //  * METRIC_REFRESH_LAG_MS
        // max_timestamp_after_refresh is needed if at least one of the following metrics is enabled:
        //  * METRIC_MAX_TIMESTAMP_AFTER_REFRESH_MS
        //  * METRIC_REFRESH_LAG_MS
        //  * METRIC_INGESTION_LAG_MS
        let (need_max_timestamp_before_refresh, need_max_timestamp_after_refresh) = (
            self.is_metric_enabled(metrics::METRIC_MAX_TIMESTAMP_BEFORE_REFRESH_MS)
                || self.is_metric_enabled(metrics::METRIC_REFRESH_LAG_MS),
            self.is_metric_enabled(metrics::METRIC_MAX_TIMESTAMP_AFTER_REFRESH_MS)
                || self.is_metric_enabled(metrics::METRIC_REFRESH_LAG_MS)
                || self.is_metric_enabled(metrics::METRIC_INGESTION_LAG_MS),
        );

        let max_timestamp_before_refresh_ms = if need_max_timestamp_before_refresh {
            self.get_max_timestamp_before_refresh(refresh).await
        } else {
            None
        };

        // For table providers with refresh skip support, check if the refresh can be skipped to
        // avoid unnecessary data fetching when the underlying data is unchanged.
        //
        // A one-off refresh override (a manual refresh carrying a different `refresh_sql`)
        // deliberately materializes a subset of the source, so the "source unchanged → skip"
        // optimization does not apply: skipping would silently drop the override and retain the
        // previously-materialized rows (issue #11353). When an override is present, bypass the
        // skip check and reset the provider's cached version so the *next* plain refresh
        // re-materializes the full source instead of skipping against the narrowed data. A reload
        // reads the source whether or not it changed, so it skips the check and resets the cached
        // version too: the rows it writes no longer match it.
        // The source whose skip check found it changed. The version it saw is recorded as
        // loaded only once this refresh writes its rows.
        let mut checked_source = None;
        if refresh.mode == RefreshMode::Full || refresh.mode == RefreshMode::Append {
            let table_provider = self.federated.table_provider().await;

            if refresh.override_sql_raw.is_some() || refresh.reload {
                data_components::refresh_skip::reset_refresh_skip_state_for_table_provider(
                    table_provider.as_ref(),
                )
                .await;
            } else if !refresh.reload {
                match data_components::refresh_skip::should_skip_refresh_for_table_provider(
                    table_provider.as_ref(),
                )
                .await
                {
                    Ok(Some(true)) => {
                        tracing::debug!(
                            "Skipping refresh for {} - data unchanged",
                            self.dataset_name
                        );
                        return Ok(self
                            .finish_up_to_date(refresh, &dataset_metrics_label_sets)
                            .await);
                    }
                    Ok(_) => {
                        // Data may have changed or provider does not support skipping; continue with refresh.
                    }
                    Err(e) => {
                        tracing::debug!(
                            "Failed to check if refresh should be skipped for {}, proceeding with refresh: {}",
                            self.dataset_name,
                            e
                        );
                    }
                }
                checked_source = Some(table_provider);
            }
        }

        // Start timing the actual refresh operation (after early return checks)
        let _timer = MultiTimeMeasurement::new(
            #[expect(clippy::match_same_arms)] // Caching will have different behavior in future
            match refresh.mode {
                RefreshMode::Disabled => {
                    unreachable!("run_once rejects disabled mode")
                }
                RefreshMode::Full | RefreshMode::Append => &metrics::REFRESH_DURATION_MS,
                RefreshMode::Changes => unreachable!("run_once rejects changes mode"),
                RefreshMode::Caching => &metrics::REFRESH_DURATION_MS,
                RefreshMode::Snapshot => &metrics::REFRESH_DURATION_MS,
            },
            &dataset_metrics_label_sets,
        );

        let start_time = SystemTime::now();

        // The source commit an append refresh loads, saved only once its rows are
        // written: a refresh that fails or is cancelled must be read again.
        let mut append_cursor_to_save: Option<String> = None;
        let get_data_update_result = match refresh.mode {
            RefreshMode::Disabled => {
                unreachable!("run_once rejects disabled mode")
            }
            // A full refresh of a dataset whose append refresh follows its source's
            // commits reads the source pinned to its current commit and saves it, so the
            // next append refresh reads only what lands after it. Before reading, a full
            // refresh takes a source schema change the dataset's `on_schema_change`
            // evolves, as a restart would.
            RefreshMode::Full => {
                self.take_source_schema_change_unless_overridden(refresh)
                    .await;
                match self.pin_full_refresh(refresh).await {
                    Ok(pinned) => {
                        let source = pinned.as_ref().map(|read| Arc::clone(&read.provider));
                        append_cursor_to_save = pinned.map(|read| read.cursor);
                        match self
                            .get_full_or_incremental_append_update_from(refresh, None, source)
                            .await
                        {
                            Ok(update) if refresh.versions_by_time.is_some() => {
                                self.select_latest_by_time(refresh, update, StoredRowsFrom::None)
                                    .await
                            }
                            other => other,
                        }
                    }
                    Err(e) => Err(e),
                }
            }
            RefreshMode::Append => match self.get_incremental_append_update(refresh).await {
                // The source holds nothing the acceleration lacks, decided from its
                // metadata alone: no data was scanned.
                Ok(AppendRead::UpToDate) => {
                    return Ok(self
                        .finish_up_to_date(refresh, &dataset_metrics_label_sets)
                        .await);
                }
                Ok(AppendRead::Update { update, cursor }) => {
                    append_cursor_to_save = cursor;
                    Ok(update)
                }
                Err(e) => Err(e),
            },
            RefreshMode::Changes => unreachable!("run_once rejects changes mode"),
            RefreshMode::Caching => {
                // For caching mode, identify and refresh stale rows based on _fetched_at and TTL
                return self
                    .refresh_stale_cached_rows(refresh)
                    .await
                    .map(|()| RefreshOutcome::Refreshed);
            }
            RefreshMode::Snapshot => {
                unreachable!("Snapshot refreshes return before reading the source")
            }
        };

        let streaming_data_update = match get_data_update_result {
            Ok(data_update) => data_update,
            Err(e) => {
                // During runtime shutdown, refresh tasks are canceled resulting in acceleration error.
                // This is expected and should not be logged as an error.
                // Report `Refreshed` so a canceled refresh never keeps cached results.
                if self.runtime_status.is_shutdown() {
                    return Ok(RefreshOutcome::Refreshed);
                }
                self.log_refresh_error(
                    inner_err_from_retry_ref(&e),
                    refresh.display_sql().as_deref(),
                )
                .await;
                return Err(e);
            }
        };

        let (streaming_data_update, max_timestamp_after_refresh_ms) =
            if need_max_timestamp_after_refresh {
                let source_name = format!(
                    "{} {}",
                    self.component_type(),
                    include_source_to_table_name(
                        &self.dataset_name,
                        self.federated_source.as_deref()
                    )
                );
                with_find_max_timestamp_in_stream(
                    streaming_data_update,
                    self.source_schema(),
                    refresh.time_column.clone(),
                    refresh.time_format,
                    source_name,
                )
                .await
            } else {
                (streaming_data_update, None)
            };

        if let Err(e) = self
            .write_streaming_data_update(
                Some(start_time),
                streaming_data_update,
                refresh.display_sql().as_deref(),
            )
            .await
        {
            // During runtime shutdown, refresh tasks are canceled resulting in acceleration error.
            // This is expected and should not be logged as an error.
            // Report `Refreshed` so a canceled refresh never keeps cached results.
            if self.runtime_status.is_shutdown() {
                return Ok(RefreshOutcome::Refreshed);
            }
            tracing::warn!(
                "Failed to load data for {} {}: {}",
                self.component_type(),
                include_source_to_table_name(&self.dataset_name, self.federated_source.as_deref()),
                inner_err_from_retry_ref(&e)
            );
            return Err(e);
        }

        self.refresh_durations
            .record(refresh.mode, started.elapsed());

        // Only record metrics if a refresh was successful
        self.handle_metrics(
            &dataset_metrics_label_sets,
            max_timestamp_before_refresh_ms,
            max_timestamp_after_refresh_ms,
        )
        .await;

        if let Some(cursor) = append_cursor_to_save {
            self.save_append_cursor(&cursor).await;
        }
        if let Some(source) = checked_source {
            data_components::refresh_skip::commit_refresh_skip_state_for_table_provider(
                source.as_ref(),
            )
            .await;
        }

        Ok(RefreshOutcome::Refreshed)
    }

    /// Starts the watch that reports this refresh if it runs far longer than the dataset's
    /// recent refreshes in `mode` did; `None` until there are enough of them.
    fn watch_for_slow_refresh(
        &self,
        mode: RefreshMode,
    ) -> Option<tokio_util::task::AbortOnDropHandle<()>> {
        if is_spice_internal_dataset(&self.dataset_name) {
            return None;
        }
        let slow = self.refresh_durations.slow_after(mode)?;
        Some(slow_refresh::watch(
            self.component_type(),
            self.dataset_name.clone(),
            mode,
            slow,
        ))
    }

    /// Ends a refresh that found nothing to fetch: the skip is counted, the dataset is
    /// `Ready`, and the outcome says the acceleration was already up to date.
    async fn finish_up_to_date(
        &self,
        refresh: &Refresh,
        dataset_metrics_label_sets: &[Vec<KeyValue>],
    ) -> RefreshOutcome {
        for label_set in dataset_metrics_label_sets {
            metrics::REFRESH_DATA_FETCHES_SKIPPED.add(1, label_set);
        }
        self.set_refresh_status(
            refresh.display_sql().as_deref(),
            status::ComponentStatus::Ready,
        )
        .await;
        RefreshOutcome::UpToDate
    }

    fn is_metric_enabled(&self, metric_name: &str) -> bool {
        self.enabled_metrics.contains(metric_name)
    }

    async fn get_max_timestamp_before_refresh(&self, refresh: &Refresh) -> Option<i64> {
        if refresh.time_column.is_some() {
            match self.timestamp_nanos_for_append_query(refresh).await {
                Ok(Some(time_nanos)) => i64::try_from(time_nanos.div_euclid(NANOS_TO_MILLIS)).ok(),
                Ok(None) => None,
                Err(e) => {
                    if !self.runtime_status.is_shutdown() {
                        tracing::warn!(
                            "Failed to fetch max_timestamp_before_refresh for {} {}: {}",
                            self.component_type(),
                            include_source_to_table_name(
                                &self.dataset_name,
                                self.federated_source.as_deref()
                            ),
                            e
                        );
                    }
                    None
                }
            }
        } else {
            None
        }
    }

    async fn handle_metrics(
        &self,
        dataset_metrics_label_sets: &[Vec<KeyValue>],
        max_timestamp_before_refresh_ms: Option<i64>,
        max_timestamp_after_refresh_ms: Option<Arc<Mutex<Option<i64>>>>,
    ) {
        let max_timestamp_after_refresh_ms_value = match &max_timestamp_after_refresh_ms {
            Some(arc_mutex) => {
                let guard = arc_mutex.lock().await;
                *guard
            }
            None => None,
        };

        #[expect(clippy::cast_possible_truncation)]
        let current_time_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        for label_set in dataset_metrics_label_sets {
            if self.is_metric_enabled(metrics::METRIC_MAX_TIMESTAMP_BEFORE_REFRESH_MS)
                && let Some(val) = max_timestamp_before_refresh_ms
            {
                metrics::MAX_TIMESTAMP_BEFORE_REFRESH_MS.record(val, label_set);
            }

            if self.is_metric_enabled(metrics::METRIC_MAX_TIMESTAMP_AFTER_REFRESH_MS)
                && let Some(val) = max_timestamp_after_refresh_ms_value
            {
                metrics::MAX_TIMESTAMP_AFTER_REFRESH_MS.record(val, label_set);
            }

            if self.is_metric_enabled(metrics::METRIC_REFRESH_LAG_MS)
                && let (Some(before), Some(after)) = (
                    max_timestamp_before_refresh_ms,
                    max_timestamp_after_refresh_ms_value,
                )
            {
                let refresh_lag_ms = after - before;
                metrics::REFRESH_LAG_MS.record(refresh_lag_ms, label_set);
            }

            if self.is_metric_enabled(metrics::METRIC_INGESTION_LAG_MS)
                && let Some(after) = max_timestamp_after_refresh_ms_value
            {
                let ingestion_lag_ms = current_time_ms - after;
                metrics::INGESTION_LAG_MS.record(ingestion_lag_ms, label_set);
            }
        }
    }

    async fn write_streaming_data_update(
        &self,
        start_time: Option<SystemTime>,
        data_update: StreamingDataUpdate,
        sql: Option<&str>,
    ) -> Result<(), RetryError<super::Error>> {
        let dataset_name = self.dataset_name.clone();

        let overwrite = if data_update.update_type == UpdateType::Overwrite {
            InsertOp::Overwrite
        } else {
            InsertOp::Append
        };

        let schema = Arc::clone(&data_update.data.schema());
        let row_versions = data_update.row_versions.clone();
        let counted_before_write = data_update.superseded.clone();

        let (notify_written_data_stat_available, mut on_written_data_stat_available) =
            oneshot::channel::<RefreshStat>();

        let resource_monitor = self.resource_monitor.clone();
        // A source that stops sending mid-stream fails the refresh instead of
        // holding it, and every refresh queued behind it, for ever.
        let source =
            super::source_stall::with_stall_timeout(data_update.data, dataset_name.to_string());
        // Fence the commit before deciding whether to keep its rows, so no
        // subscriber can arrive between that decision and the publish.
        let publisher = self
            .data_update_publisher
            .as_ref()
            .filter(|_| self.forwards_appends(&data_update.update_type));
        let (source, forward) = if let Some(publisher) = publisher {
            let guard = publisher.begin_commit().await;
            let kept = publisher
                .has_subscribers()
                .await
                .then(published_append::PublishedAppend::new);
            let source = match &kept {
                Some(rows) => rows.keep(source),
                None => source,
            };
            (source, Some((publisher.clone(), guard, kept)))
        } else {
            (source, None)
        };
        let state = Arc::new(AtomicU8::new(READING));
        // Only the state itself is shared. An abort cannot stop a poll already in progress.
        let on_end = Arc::clone(&state);
        let end = stream::once(async move {
            on_end
                .compare_exchange(READING, ENDING, Ordering::Relaxed, Ordering::Relaxed)
                .err()
                .map(|_| {
                    Err(DataFusionError::Execution(
                        "refresh cancelled before the end of its input".into(),
                    ))
                })
        });
        let observed_record_batch_stream = RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::unfold(
                (
                    source,
                    RefreshStat::default(),
                    dataset_name.to_string(),
                    self.dataset_metric_labels.clone(),
                    notify_written_data_stat_available,
                    DataLoadTracing::new(&self.dataset_name),
                    resource_monitor,
                ),
                move |(
                    mut stream,
                    mut stat,
                    ds_name,
                    metric_labels,
                    notify_refresh_stat_available,
                    mut tracing,
                    resource_monitor,
                )| async move {
                    if let Some(batch) = stream.next().await {
                        match batch {
                            Ok(batch) => {
                                tracing.on_new_batch_received(&batch);
                                // Size the batch by the rows it holds, not by the
                                // buffers it shares. A read path that slices one
                                // decoded chunk hands out batches that all point at
                                // the same buffers, so a whole-buffer measurement
                                // counts those buffers once per batch.
                                let batch_bytes = slice_memory_size(&batch);
                                stat.num_rows += batch.num_rows();
                                stat.memory_size += batch_bytes;

                                // Record incremental ingestion counters per batch.
                                // Reuse the prebuilt dataset label (no per-batch
                                // `dataset` string copy) — see `DatasetMetricLabels`.
                                let labels = metric_labels.dataset();
                                metrics::REFRESH_ROWS_WRITTEN.add(batch.num_rows() as u64, labels);
                                metrics::REFRESH_BYTES_WRITTEN.add(batch_bytes as u64, labels);

                                // Check memory usage after processing each batch
                                if let Some(ref monitor) = resource_monitor {
                                    monitor.check_memory_usage(&ds_name);
                                }

                                Some((
                                    Ok(batch),
                                    (
                                        stream,
                                        stat,
                                        ds_name,
                                        metric_labels,
                                        notify_refresh_stat_available,
                                        tracing,
                                        resource_monitor,
                                    ),
                                ))
                            }
                            Err(err) => Some((
                                Err(err),
                                (
                                    stream,
                                    stat,
                                    ds_name,
                                    metric_labels,
                                    notify_refresh_stat_available,
                                    tracing,
                                    resource_monitor,
                                ),
                            )),
                        }
                    } else {
                        // The save reads these stats after the insert succeeds.
                        if notify_refresh_stat_available.send(stat).is_err() {
                            tracing::debug!(
                                "Dataset {ds_name}: the refresh ended before it read the amount of data it wrote"
                            );
                        }
                        None
                    }
                },
            ).chain(end.filter_map(std::future::ready)),
        );
        let record_batch_stream = Box::pin(observed_record_batch_stream);
        // Take the lock before spawning so even a task waiting for its first poll is covered.
        let refresh_write = Arc::clone(&self.refresh_write).lock_owned().await;
        let sink_lock = Arc::clone(&self.sink).read_owned().await;
        let lock_guard = Arc::clone(&self.accelerator_write_mutex).lock_owned().await;
        // Ordering versions by time, the refresh may have counted the rows it did not
        // keep before the write; then the table counts none of its own.
        let (superseded, table_counts) = match counted_before_write {
            Some(rows) => (rows, false),
            None => (
                Arc::new(util::session_state::SupersededRows::default()),
                true,
            ),
        };
        let write = super::sink::RefreshWrite {
            superseded: table_counts.then(|| Arc::clone(&superseded)),
            row_versions,
            as_one_write: true,
        };
        let last_updated_at = Arc::clone(&self.last_updated_at);
        let append = data_update.update_type == UpdateType::Append;
        let insert = async move {
            let _refresh_write = refresh_write;
            let result = sink_lock
                .insert_into(record_batch_stream, overwrite, &write)
                .await;
            // The rows are stored even when a synchronized copy or an index then failed.
            let stored = match &result {
                Ok(()) => true,
                Err(error) => matches!(
                    inner_err_from_retry_ref(error),
                    super::Error::RefreshFailedAfterCommit { .. }
                ),
            };
            let refresh_stat = on_written_data_stat_available.try_recv().ok();
            let has_rows = refresh_stat.as_ref().is_some_and(|stat| stat.num_rows > 0);
            // A snapshot must see the change even if the refresh was dropped during commit.
            if stored && (!append || has_rows) {
                super::AcceleratedTable::set_timestamp_to_now(&last_updated_at);
            }
            // Keep the fence even without retained rows, until the write has finished.
            if stored && let Some((publisher, guard, Some(rows))) = forward {
                published_append::publish_committed_append(
                    &publisher,
                    guard,
                    publisher.table_reference(),
                    schema,
                    rows.take(),
                )
                .await;
            }
            (result, lock_guard, refresh_stat)
        };
        let runtime = self.cpu_runtime.clone().unwrap_or_else(Handle::current);
        let context = RequestContext::current(AsyncMarker::new().await);
        let mut save = RefreshSave {
            state,
            task: runtime.spawn(context.scope(insert).instrument(Span::current())),
        };
        let (result, _lock_guard, refresh_stat) = match (&mut save.task).await {
            Ok((result, guard, stat)) => (result, Some(guard), stat),
            Err(error) => (
                Err(RetryError::transient(super::Error::FailedToWriteData {
                    source: DataFusionError::External(Box::new(error)),
                })),
                None,
                None,
            ),
        };
        if let Err(e) = result {
            let error_message = format_datafusion_error(&e);
            self.set_refresh_status(
                sql,
                status::ComponentStatus::error_with_message(error_message),
            )
            .await;
            return Err(e);
        }

        // Count superseded rows only after the entire refresh succeeds, including its copies.
        super::superseded::record(&self.dataset_metric_labels, &superseded);

        if let (Some(start_time), Some(stat)) = (start_time, &refresh_stat) {
            self.trace_load_completed(start_time, stat.num_rows, stat.memory_size)
                .await;
        }

        if let Some(stat) = &refresh_stat {
            for dataset_name in self.get_dataset_names().await {
                let labels = [KeyValue::new("dataset", dataset_name.to_string())];
                metrics::REFRESH_PROCESSED_ROWS.add(stat.num_rows as u64, &labels);
                metrics::REFRESH_PROCESSED_BYTES.add(stat.memory_size as u64, &labels);
            }
        }

        if data_update.update_type == UpdateType::Overwrite {
            self.runtime_status
                .clear_changes_decode_degraded(&self.dataset_name);
        }

        self.set_refresh_status(sql, status::ComponentStatus::Ready)
            .await;

        Ok(())
    }

    /// Whether a write of `update_type` is forwarded to append-stream
    /// subscribers: an append to an acceleration without a primary key or
    /// unique constraint. With one, the accelerator's conflict handling can
    /// drop or replace input rows, so the rows the refresh read are not
    /// necessarily the rows it committed, and forwarding them could tell a
    /// subscriber about values the dataset never held.
    fn forwards_appends(&self, update_type: &UpdateType) -> bool {
        *update_type == UpdateType::Append
            && self
                .accelerator
                .constraints()
                .is_none_or(|constraints| constraints.is_empty())
    }

    /// Builds the data update for this refresh — a full snapshot, or the
    /// incremental append determined by the dataset's time column.
    ///
    /// # Errors
    ///
    /// Returns an error if the source scan cannot be planned or executed, or if
    /// the incremental window cannot be resolved against the dataset's schema.
    pub async fn get_full_or_incremental_append_update(
        &self,
        refresh: &Refresh,
        overwrite_timestamp_in_nano: Option<i128>,
    ) -> Result<StreamingDataUpdate, RetryError<super::Error>> {
        let mark = overwrite_timestamp_in_nano.map(|time| AppendMark {
            time,
            partition: PartitionMark::Unbounded,
        });
        self.get_full_or_incremental_append_update_from(refresh, mark, None)
            .await
    }

    /// [`Self::get_full_or_incremental_append_update`] reading from `source` instead of
    /// the dataset's own provider (a table pinned to one commit, say); `None` reads the
    /// dataset's own.
    async fn get_full_or_incremental_append_update_from(
        &self,
        refresh: &Refresh,
        mark: Option<AppendMark>,
        source: Option<Arc<dyn TableProvider>>,
    ) -> Result<StreamingDataUpdate, RetryError<super::Error>> {
        let dataset_name = self.dataset_name.clone();
        let filter_converter = self.get_filter_converter(refresh);

        if is_spice_internal_dataset(&dataset_name) {
            tracing::debug!("Loading data for {} {dataset_name}", self.component_type());
        } else {
            tracing::info!("Loading data for {} {dataset_name}", self.component_type());
        }

        self.set_refresh_status(
            refresh.display_sql().as_deref(),
            status::ComponentStatus::Refreshing,
        )
        .await;

        let refresh = refresh.clone();
        let mut filters = vec![];
        if let Some(converter) = filter_converter.as_ref() {
            if let Some(mark) = mark {
                // A high-water mark read back out of the accelerator: compare
                // inclusively on a day-granular time column, whose values all cast
                // to midnight, and let `except_existing_records_from` drop the
                // already-loaded rows it brings back (#12492). The partition column
                // is bounded by a stored row's partition value, never by the mark.
                filters.push(converter.convert_high_water_mark(mark.time, mark.partition));
            } else if let Some(period) = refresh.period {
                // The window's start says nothing about the partition its oldest
                // rows are in. A row already stored at or before the start does.
                let start = get_timestamp(SystemTime::now() - period);
                let partition = self.partition_mark_or_unbounded(&refresh, start).await;
                filters.push(window_filter(converter, start, partition, &refresh));
            }
        }

        let update_type = Self::update_type_for(refresh.mode);
        let source = match source {
            Some(source) => source,
            None => self.source_provider().await,
        };
        self.get_data_update(filters, &refresh, update_type, source)
            .await
    }

    async fn get_incremental_append_update(
        &self,
        refresh: &Refresh,
    ) -> Result<AppendRead, RetryError<super::Error>> {
        // If we've gotten to this point and we don't have a time column, skip trying to filter by timestamp.
        //
        // Normally we don't allow this configuration, but it's possible to get here with an accelerated dataset
        // configured with `refresh_mode: full` and the user calls the `POST /v1/datasets/{dataset}/acceleration/refresh` API
        // and overrides the `refresh_mode` to `append`.
        if refresh.time_column.is_none() {
            return self
                .get_full_or_incremental_append_update(refresh, None)
                .await
                .map(AppendRead::without_cursor);
        }

        // A source that records which rows each commit added has its append refresh
        // follow its commits instead of a time window.
        if let Some(store) = self.commit_cursor_store(refresh) {
            let federated_provider = self.source_provider().await;
            if let Some(source) = incremental_append_source(federated_provider.as_ref()) {
                if refresh.override_sql_raw.is_none() {
                    return self.incremental_append(refresh, source, store).await;
                }
                // A one-off override `refresh_sql` reads by time a part of what the
                // commits up to the current one added. Its write is marked as in flight
                // and never saved as loaded, so the next append refresh compares the rows
                // it reads again with the stored ones.
                let pinned = self.pin_in_flight(store, source).await?;
                return self
                    .time_filtered_append(refresh, pinned.map(|read| read.provider))
                    .await
                    .map(AppendRead::without_cursor);
            }
        }

        self.time_filtered_append(refresh, None)
            .await
            .map(AppendRead::without_cursor)
    }

    /// The append refresh of a source that records its commits: reads the rows the
    /// commits since the saved cursor added, whatever their time values, as the source
    /// decides. Which of those rows are kept is decided afterwards by the same
    /// keep-newest selection or exact-row dedupe every append runs, seeded from the
    /// lowest time the added rows can hold instead of the acceleration's high-water mark.
    async fn incremental_append(
        &self,
        refresh: &Refresh,
        source: &dyn IncrementalAppendSource,
        store: &AppendCursorStore,
    ) -> Result<AppendRead, RetryError<super::Error>> {
        let saved = store.load(&self.dataset_name).await;
        let time_column = refresh.time_column.as_ref().map(|name| TimeColumn {
            name: name.clone(),
            format: self.stored_time_format(name, refresh),
        });
        let rewritten_rows = if self.keeps_newest(refresh) {
            RewrittenRows::KeepNewest
        } else {
            RewrittenRows::ReadByTime
        };
        let plan = source
            .plan_append(
                &self.dataset_name.to_string(),
                saved.committed.as_deref(),
                time_column.as_ref(),
                rewritten_rows,
            )
            .await
            .map_err(|source| {
                RetryError::transient(super::Error::FailedToRefreshDataset { source })
            })?;

        match plan {
            AppendPlan::Unchanged => {
                *self.last_append_fallback.lock() = None;
                Ok(AppendRead::UpToDate)
            }
            AppendPlan::TimeFiltered { pinned, fallback } => {
                match &fallback {
                    Some(fallback) => self.report_append_fallback(fallback).await,
                    None => *self.last_append_fallback.lock() = None,
                }
                let (cursor, source) = match pinned {
                    Some(PinnedRead { cursor, provider }) => (Some(cursor), Some(provider)),
                    None => (None, None),
                };
                if let Some(cursor) = &cursor {
                    let _ = self.save_pending_cursor(store, cursor).await;
                }
                let update = self.time_filtered_append(refresh, source).await?;
                Ok(AppendRead::Update { update, cursor })
            }
            AppendPlan::AddedRows(read) => {
                *self.last_append_fallback.lock() = None;
                if read.is_empty {
                    // The commits added no row: nothing to read, and nothing a replay
                    // could lose, so the cursor moves now.
                    self.save_append_cursor(&read.cursor).await;
                    return Ok(AppendRead::UpToDate);
                }
                // A write that may have landed in part (a crash between the last write
                // and its save) is re-read, and the re-read rows must be compared with
                // the stored ones. So must they be when this write's marker cannot be
                // saved, since the next refresh could not tell a crash apart.
                let replaying = saved.write_may_have_landed()
                    || self.save_pending_cursor(store, &read.cursor).await.is_err();
                let update = self
                    .get_data_update(vec![], refresh, UpdateType::Append, read.provider)
                    .await?;
                let from = read
                    .seed
                    .map_or(StoredRowsFrom::All, StoredRowsFrom::from_seed);
                let update = if self.keeps_newest(refresh) {
                    // Keep-newest compares every incoming row with its key's stored
                    // version, which drops a replayed row or an overwrite's copy of a
                    // stored row as a re-read.
                    self.select_latest_by_time(refresh, update, from).await?
                } else if replaying {
                    self.except_existing_records_from(refresh, update, from)
                        .await?
                } else {
                    // The rows a commit added are new rows: nothing to compare, and a
                    // legitimate duplicate among them is kept.
                    update
                };
                Ok(AppendRead::Update {
                    update,
                    cursor: Some(read.cursor),
                })
            }
        }
    }

    /// How the acceleration stores `column`, as far as comparing a source's time bound
    /// with it goes; `None` for a type the refresh cannot compare, which reads every
    /// stored row, the safe side.
    fn stored_time_format(
        &self,
        column: &str,
        refresh: &Refresh,
    ) -> Option<util::timestamp_filter::TimestampFormat> {
        let schema = self.accelerator.schema();
        let (_, field) = schema.column_with_name(column)?;
        data_type_to_timestamp_format(
            field.data_type(),
            crate::filter_converter::time_format_to_unix_scale(refresh.time_format),
        )
    }

    /// Marks a write for `cursor` as in flight, so a crash before its save is known to
    /// the next refresh.
    async fn save_pending_cursor(
        &self,
        store: &AppendCursorStore,
        cursor: &str,
    ) -> Result<(), runtime_checkpoint_api::CheckpointError> {
        store.save_pending(cursor).await.inspect_err(|e| {
            tracing::debug!(
                "Dataset '{}' could not mark its append write as in flight ({e}); the rows it reads are compared with the stored ones instead",
                self.dataset_name
            );
        })
    }

    /// Whether the refresh keeps the newest version of each key, comparing every incoming
    /// row with its key's stored version.
    fn keeps_newest(&self, refresh: &Refresh) -> bool {
        refresh.versions_by_time.is_some() && self.version_ordering(refresh).is_some()
    }

    /// The append cursor store, when the refresh follows the source's commits. A keyed
    /// refresh that keeps the last arrival of a key reads by time instead: commits carry
    /// rows of any age, and a late older row would overwrite the newer stored one (#15273).
    fn commit_cursor_store(&self, refresh: &Refresh) -> Option<&AppendCursorStore> {
        // Same as `keeps_newest() || version_ordering().is_none()`, reading the key once.
        let follows_commits = refresh.time_column.is_some()
            && (refresh.versions_by_time.is_some() || self.version_ordering(refresh).is_none());
        self.append_cursor_store
            .as_ref()
            .filter(|_| follows_commits)
    }

    /// Warns that this append refresh reads by time instead of following the source's
    /// commits, once for each change of reason, and counts it under its reason.
    async fn report_append_fallback(&self, fallback: &Fallback) {
        let repeated =
            self.last_append_fallback.lock().replace(fallback.reason) == Some(fallback.reason);
        let message = format!(
            "Dataset '{}' reads new rows by time for this append refresh instead of following its source commits: {}. Rows that arrive late by more than refresh_append_overlap are not loaded by this refresh; run a full refresh to reload them.",
            self.dataset_name, fallback.detail
        );
        if repeated {
            tracing::debug!("{message}");
        } else {
            tracing::warn!("{message}");
        }
        for mut label_set in self.get_dataset_label_sets(&RefreshMode::Append).await {
            label_set.push(KeyValue::new("reason", fallback.reason));
            metrics::REFRESH_FALLBACKS.add(1, &label_set);
        }
    }

    /// The source a full refresh reads, pinned to its current commit, when the
    /// dataset's append refresh follows the source's commits; the commit is marked as
    /// in flight. `None` reads the dataset's own provider.
    ///
    /// A one-off override `refresh_sql` is pinned too: the acceleration then holds what
    /// that SQL read at the commit, and the next append refresh reads what lands after.
    async fn pin_full_refresh(
        &self,
        refresh: &Refresh,
    ) -> Result<Option<PinnedRead>, RetryError<super::Error>> {
        let Some(store) = self.commit_cursor_store(refresh) else {
            return Ok(None);
        };
        let federated_provider = self.source_provider().await;
        let Some(source) = incremental_append_source(federated_provider.as_ref()) else {
            return Ok(None);
        };
        let pinned = self.pin_in_flight(store, source).await?;
        if pinned.is_none() {
            // Nothing to pin: the next append refresh starts without a cursor.
            if let Err(e) = store.clear().await {
                tracing::debug!(
                    "Dataset '{}' could not clear its append cursor: {e}",
                    self.dataset_name
                );
            }
        }
        Ok(pinned)
    }

    /// `source` pinned to its current commit, which is marked as in flight; `None` when
    /// the source has no commit.
    async fn pin_in_flight(
        &self,
        store: &AppendCursorStore,
        source: &dyn IncrementalAppendSource,
    ) -> Result<Option<PinnedRead>, RetryError<super::Error>> {
        let pinned = source.pin_current().await.map_err(|source| {
            RetryError::transient(super::Error::FailedToRefreshDataset { source })
        })?;
        if let Some(read) = &pinned {
            let _ = self.save_pending_cursor(store, &read.cursor).await;
        }
        Ok(pinned)
    }

    /// Saves the commit an append refresh just loaded. A save that fails only costs
    /// the next refresh a re-read of the same commits, which it then compares with the
    /// stored rows.
    async fn save_append_cursor(&self, cursor: &str) {
        let Some(store) = &self.append_cursor_store else {
            return;
        };
        match store.save_committed(cursor).await {
            Ok(()) => tracing::debug!(
                "Dataset '{}' saved the source commit its append refresh last loaded: {cursor}",
                self.dataset_name
            ),
            Err(e) => tracing::warn!(
                "Dataset '{}' loaded its source up to commit {cursor} but could not save that, so the next append refresh reads the same commits again: {e}",
                self.dataset_name
            ),
        }
    }

    /// Today's append: the rows after `max(time_column) − refresh_append_overlap`, read
    /// from `source` or the dataset's own provider, then deduplicated against the
    /// stored rows from that same mark.
    async fn time_filtered_append(
        &self,
        refresh: &Refresh,
        source: Option<Arc<dyn TableProvider>>,
    ) -> Result<StreamingDataUpdate, RetryError<super::Error>> {
        match self
            .newest_stored(refresh, PartitionOfNewestRow::Read)
            .await
            .map_err(RetryError::permanent)
        {
            Ok(newest) => {
                let timestamp = newest.as_ref().map(|newest| newest.mark);
                tracing::debug!(
                    "Found max timestamp for {} {}: {:?}",
                    self.component_type(),
                    self.dataset_name,
                    timestamp
                );

                let mark = match newest {
                    Some(NewestStored { mark, partition }) => Some(AppendMark {
                        time: mark,
                        partition: match partition {
                            Some(partition) => partition,
                            None => self.partition_mark_or_unbounded(refresh, mark).await,
                        },
                    }),
                    None => None,
                };
                // Without a mark no stored row has a time: the acceleration is empty,
                // or every stored time is NULL. Those rows are compared in full, or
                // each refresh would append the source's rows again.
                let stored_from = match StoredRowsFrom::from_mark(timestamp) {
                    StoredRowsFrom::None
                        if self
                            .acceleration_has_rows()
                            .await
                            .map_err(RetryError::permanent)? =>
                    {
                        StoredRowsFrom::All
                    }
                    other => other,
                };

                match self
                    .get_full_or_incremental_append_update_from(refresh, mark, source)
                    .await
                {
                    // Ordering versions by time replaces the exact-row dedupe: it is
                    // seeded with the stored keys and times from the same window start.
                    // A refresh that keeps the last arrival still needs the dedupe, or
                    // every append re-adds its whole overlap window.
                    Ok(data)
                        if refresh.versions_by_time.is_some()
                            && self.version_ordering(refresh).is_some() =>
                    {
                        self.select_latest_by_time(refresh, data, stored_from).await
                    }
                    // Reuse `timestamp`: the dedupe must compare against the same mark the
                    // source filter just used, not a freshly read one (#12492).
                    Ok(data) => match self
                        .except_existing_records_from(refresh, data, stored_from)
                        .await
                    {
                        Ok(data) => Ok(data),
                        Err(e) => Err(e),
                    },
                    Err(e) => Err(e),
                }
            }
            Err(e) => {
                if !self.runtime_status.is_shutdown() {
                    tracing::error!("No latest timestamp is found: {e}");
                }
                Err(e)
            }
        }
    }

    /// The primary key and time column a refresh orders versions by, or `None` when it
    /// keeps the last arrival instead. Rows that lack the time column fail the refresh
    /// where the versions are read (`latest_by_time`), naming the column, rather than
    /// switching the dataset to the last arrival.
    fn version_ordering(&self, refresh: &Refresh) -> Option<(Vec<String>, String)> {
        let time_column = refresh.time_column.clone()?;
        let accelerator_schema = self.accelerator.schema();
        let key_columns = self
            .accelerator
            .constraints()
            .map_or_else(Vec::new, |constraints| {
                data_accelerator_api::get_primary_keys_from_constraints(
                    constraints,
                    &accelerator_schema,
                )
            });
        // A table without a primary key keeps every row, and one whose key holds the
        // time column gives every version a key of its own.
        if key_columns.is_empty() || key_columns.contains(&time_column) {
            return None;
        }
        Some((key_columns, time_column))
    }

    /// Keep the newest version of each key by `time_column`: pass on only rows newer
    /// than the version of their key already kept. When `window_start` is set (an
    /// append), the selector is
    /// first seeded with the keys and times the acceleration stores from that same window
    /// start the source fetch used: any stored row newer than an incoming row is at or after
    /// it, so nothing earlier needs reading.
    async fn select_latest_by_time(
        &self,
        refresh: &Refresh,
        update: StreamingDataUpdate,
        stored_from: StoredRowsFrom,
    ) -> Result<StreamingDataUpdate, RetryError<super::Error>> {
        let dataset = self.dataset_name.to_string();
        let not_applied = |error: &DataFusionError| {
            RetryError::permanent(super::Error::RefreshNotApplied {
                message: latest_by_time::not_applied_message(error)
                    .unwrap_or_else(|| error.to_string()),
            })
        };
        let Some((key_columns, time_column)) = self.version_ordering(refresh) else {
            return Ok(update);
        };
        let accelerator_schema = self.accelerator.schema();
        let dedup = refresh.versions_by_time.unwrap_or_default();
        // Synchronized copies read the rows the accelerator kept.
        // The accelerator orders a key's copies by version only against the copies one
        // write holds: a write that replaces the table, or an append it takes as a first
        // load into an empty table. Only the accelerator can say whether it would take
        // one, and it confirms that again as it writes, refusing the append otherwise.
        // An append with no high-water mark reads the whole source, so into an empty
        // acceleration it is such a load.
        if dedup.versions_resolved_after_write
            && stored_from == StoredRowsFrom::None
            && match update.update_type {
                UpdateType::Overwrite => true,
                UpdateType::Append => self.accelerator_takes_versioned_append().await,
                UpdateType::Changes => false,
            }
        {
            // The accelerator reads each row's version once as it writes it, fails
            // the write on an unreadable time, and keeps each key's greatest
            // version, so the rows go to it untouched.
            let row_versions = latest_by_time::row_versions(
                &dataset,
                &update.data.schema(),
                &key_columns,
                time_column,
                refresh.time_format,
            )
            .map_err(|e| not_applied(&e))?;
            tracing::debug!(
                "Refreshing {} {}: the accelerator keeps each key's newest version as it writes the rows",
                self.component_type(),
                self.dataset_name
            );
            return Ok(update.with_row_versions(Some(row_versions)));
        }
        let mut selector = latest_by_time::LatestByTime::try_new(
            &dataset,
            &update.data.schema(),
            key_columns.clone(),
            time_column.clone(),
            refresh.time_format,
        )
        .map_err(|e| not_applied(&e))?;
        if let Some(runtime_env) = &self.query_runtime_env {
            selector = selector.with_runtime_env(Arc::clone(runtime_env));
        }

        if stored_from != StoredRowsFrom::None
            && let Some(filter_converter) = self.get_accelerator_filter_converter(refresh)
        {
            let federated_provider = self.source_provider().await;
            let ctx = Self::create_refresh_df_context(
                federated_provider,
                &self.dataset_name,
                &self.accelerator,
                self.disable_federation,
                self.io_runtime.clone(),
            )
            .await;
            // Every incoming column: a stored row's content hash tells a re-read of
            // it from a correction with the same time.
            let incoming = update.data.schema();
            let columns: Vec<&str> = incoming
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            // A string time column is filtered by comparing strings, which misorders values
            // with different UTC offsets; starting the read 14 hours (the largest offset)
            // earlier can only add rows, which the selector then compares as instants. A
            // window within 14 hours of 1970 has no earlier start (`value` cannot go below
            // it), and a time such as `1969-12-31T23:30:00-01:00` sorts before any start
            // string while being later than it, so every stored row is read instead.
            let string_time = accelerator_schema
                .field_with_name(&time_column)
                .is_ok_and(|f| {
                    matches!(
                        f.data_type(),
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                    )
                });
            let start = match stored_from {
                StoredRowsFrom::AfterMark(value) if string_time => value
                    .checked_sub(MAX_UTC_OFFSET_NANOS)
                    .map_or(StoredRowsFrom::All, StoredRowsFrom::AfterMark),
                StoredRowsFrom::AtOrAfter(value) if string_time => value
                    .checked_sub(MAX_UTC_OFFSET_NANOS)
                    .map_or(StoredRowsFrom::All, StoredRowsFrom::AtOrAfter),
                other => other,
            };
            // Read when the write first pulls rows, which it does holding the
            // accelerator write lock, so no write lands between the read and the
            // write it decides.
            let stored = accelerator_df(&Arc::clone(&self.accelerator), &ctx)
                .and_then(|df| match start.filter(&filter_converter) {
                    Some(filter) => df.filter(filter),
                    None => Ok(df),
                })
                .and_then(|df| df.select_columns(&columns))
                .map_err(find_datafusion_root)
                .context(super::UnableToScanTableProviderSnafu)?;
            return Ok(latest_by_time::select_latest_after_seeding(
                selector, stored, update,
            ));
        }

        Ok(latest_by_time::select_latest(selector, update))
    }

    /// Whether the accelerator would take an append that carries row versions now,
    /// asked of the Cayenne table itself, whose write path is the only judge
    /// (`CayenneTableProvider::takes_versioned_append`). It reads emptiness from
    /// storage rather than a missing high-water mark, which rows with a NULL time
    /// would also give.
    async fn accelerator_takes_versioned_append(&self) -> bool {
        match super::write::dual_write::extract_cayenne_write_target(&self.accelerator) {
            Some(super::write::CayenneWriteTarget::Staged(cayenne)) => {
                cayenne.takes_versioned_append().await
            }
            Some(super::write::CayenneWriteTarget::Partitioned(_)) | None => false,
        }
    }

    async fn refresh_stale_cached_rows(
        &self,
        refresh: &Refresh,
    ) -> Result<(), RetryError<super::Error>> {
        // Get the caching TTL from refresh settings - default to 30 seconds if not specified
        let ttl = refresh.caching_ttl.unwrap_or(Duration::from_secs(30));

        tracing::info!(
            "Starting stale row refresh for dataset {} with TTL {ttl:?}",
            self.dataset_name,
        );

        // Use the CacheRefreshHelper to identify and refresh all stale rows
        let federated_provider = self.federated.table_provider().await;
        let cache_write_sender = self.cache_write_sender.clone().ok_or_else(|| {
            RetryError::permanent(super::Error::FailedToRefreshDataset {
                source: datafusion::error::DataFusionError::Internal(
                    "Caching refresh requires a bound table-generation writer".into(),
                ),
            })
        })?;
        let refreshed_count = CacheRefreshHelper::refresh_all_stale_rows(
            federated_provider,
            Arc::clone(&self.accelerator),
            Arc::clone(&self.session_state),
            self.dataset_name.to_string().as_str(),
            ttl,
            Arc::clone(&self.accelerator_write_mutex),
            Arc::clone(&self.in_flight_revalidations),
            cache_write_sender,
        )
        .await
        .map_err(|e| RetryError::permanent(super::Error::FailedToRefreshDataset { source: e }))?;

        tracing::info!(
            "Completed stale row refresh for dataset {} - refreshed {refreshed_count} rows",
            self.dataset_name,
        );

        Ok(())
    }

    /// Drives `RefreshMode::Snapshot`: poll the snapshot store for a snapshot
    /// strictly newer than what is currently loaded; if found, download it
    /// (which writes to the accelerator's primary path) and call into the
    /// accelerator's `reload_from_snapshot` to swap in a fresh `TableProvider`.
    ///
    /// The federated source is never queried by this code path. When no newer
    /// snapshot is available the call is a no-op (Ready, no swap).
    async fn refresh_from_snapshot(
        &self,
        refresh: &Refresh,
        dataset_metrics_label_sets: &[Vec<KeyValue>],
    ) -> Result<RefreshOutcome, RetryError<super::Error>> {
        let _ = refresh; // refresh sql / window are intentionally unused for snapshot mode

        let Some(state) = self.snapshot_refresh_state.clone() else {
            // This is a configuration bug: the refresh mode is Snapshot but no
            // SnapshotRefreshState was attached. Surface as a permanent error so
            // the dataset is marked unhealthy rather than retried indefinitely.
            tracing::error!(
                dataset = %self.dataset_name,
                "refresh_mode: snapshot is configured but no SnapshotRefreshState is available; \
                 this indicates a runtime configuration bug."
            );
            self.set_refresh_status(
                None,
                status::ComponentStatus::error_with_message("snapshot refresh failure".to_string()),
            )
            .await;
            return Err(RetryError::permanent(
                super::Error::FailedToRefreshDataset {
                    source: datafusion::error::DataFusionError::Internal(
                        "snapshot refresh state missing".to_string(),
                    ),
                },
            ));
        };

        self.set_refresh_status(None, status::ComponentStatus::Refreshing)
            .await;

        let start_time = SystemTime::now();
        let current_local_id = state.current_loaded_id();
        let known_metadata_e_tag = state.metadata_e_tag();

        // Take the accelerator write mutex up front so the entire refresh
        // (download + provider rebuild + swap) is serialized with other code
        // paths that take this mutex. `AcceleratedTable::insert_into` rejects
        // writes outright when `refresh_mode: snapshot` is enabled, so this
        // mutex's only remaining job here is to serialize concurrent snapshot
        // refreshes / cache writes against the swap. The atomic rename inside
        // `download_if_newer` independently protects against partial-file
        // reads from in-flight queries that hold their own connection refs to
        // the prior file inode.
        let _write_guard = Arc::clone(&self.accelerator_write_mutex).lock_owned().await;

        // Hand the snapshot manager a schema validator that runs against
        // the snapshot metadata's recorded schema **before** the file is
        // downloaded or renamed. This guarantees a schema-incompatible
        // snapshot can never overwrite the accelerator's primary file.
        // The gate stays strict even for widening-compatible snapshots: a
        // narrower (pre-evolution) provider swapped under the wider cached
        // schema would receive projection indices computed against the wider
        // schema. On rejection the mismatch is classified so the dataset
        // status names what changed and the remedy.
        let live_schema = state.swappable_provider.schema();
        let live_schema_for_validate = Arc::clone(&live_schema);
        let mismatch_detail: Arc<std::sync::Mutex<Option<(&'static str, String)>>> =
            Arc::new(std::sync::Mutex::new(None));
        let mismatch_detail_for_validate = Arc::clone(&mismatch_detail);
        let validator: Box<dyn Fn(&arrow_schema::SchemaRef) -> bool + Send + Sync> =
            Box::new(move |candidate: &arrow_schema::SchemaRef| {
                let compatible =
                    schemas_compatible(candidate.as_ref(), live_schema_for_validate.as_ref());
                if !compatible {
                    *mismatch_detail_for_validate
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some(snapshot_schema_mismatch_detail(
                            candidate.as_ref(),
                            live_schema_for_validate.as_ref(),
                        ));
                }
                compatible
            });
        let download_result = state
            .manager
            .download_if_newer(
                current_local_id,
                known_metadata_e_tag.as_deref(),
                Some(validator.as_ref()),
            )
            .await;

        let (info, metadata_e_tag) = match download_result {
            Ok(SnapshotPoll {
                outcome: SnapshotPollOutcome::Downloaded(info),
                metadata_e_tag,
            }) => (info, metadata_e_tag),
            Ok(SnapshotPoll {
                outcome: SnapshotPollOutcome::UpToDate,
                metadata_e_tag,
            }) => {
                state.record_metadata_e_tag(metadata_e_tag);
                tracing::debug!(
                    dataset = %self.dataset_name,
                    current_snapshot_id = ?current_local_id,
                    "refresh_mode: snapshot - no newer snapshot available; skipping reload"
                );
                return Ok(self
                    .finish_up_to_date(refresh, dataset_metrics_label_sets)
                    .await);
            }
            Ok(SnapshotPoll {
                outcome: SnapshotPollOutcome::NotPublished,
                ..
            }) => {
                let error = super::Error::SnapshotNotPublished {
                    location: state.manager.snapshot_location().to_string(),
                };
                let Some(loaded_id) = current_local_id else {
                    // Nothing is loaded yet: fail the refresh so the retry loop counts
                    // and retries it.
                    tracing::warn!(
                        "Dataset '{}' has no snapshot to load, so it cannot be queried until one is published. Cause: {error}",
                        self.dataset_name
                    );
                    self.set_refresh_status(
                        None,
                        status::ComponentStatus::error_with_message(
                            "no snapshot available".to_string(),
                        ),
                    )
                    .await;
                    return Err(RetryError::transient(error));
                };
                return Ok(self
                    .keep_serving_loaded_snapshot(&error, loaded_id, dataset_metrics_label_sets)
                    .await);
            }
            Ok(SnapshotPoll {
                outcome:
                    SnapshotPollOutcome::OlderThanLoaded {
                        published_id,
                        loaded_id,
                    },
                ..
            }) => {
                let error = super::Error::SnapshotOlderThanLoaded {
                    location: state.manager.snapshot_location().to_string(),
                    published_id,
                    loaded_id,
                };
                return Ok(self
                    .keep_serving_loaded_snapshot(&error, loaded_id, dataset_metrics_label_sets)
                    .await);
            }
            Ok(SnapshotPoll {
                outcome:
                    SnapshotPollOutcome::DownloadFailed {
                        published_id,
                        loaded_id,
                        cause,
                        ..
                    },
                ..
            }) => {
                let error = super::Error::SnapshotDownloadFailed {
                    location: state.manager.snapshot_location().to_string(),
                    published_id,
                    cause,
                };
                return Ok(self
                    .keep_serving_loaded_snapshot(&error, loaded_id, dataset_metrics_label_sets)
                    .await);
            }
            Err(e) => {
                let schema_mismatch = mismatch_detail
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some((kind, detail)) = schema_mismatch {
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &[
                            KeyValue::new("dataset", self.dataset_name.to_string()),
                            KeyValue::new("kind", kind),
                            KeyValue::new("action", "snapshot_refresh_rejected"),
                        ],
                    );
                    tracing::warn!(
                        dataset = %self.dataset_name,
                        error = %e,
                        "refresh_mode: snapshot - rejected snapshot before download: {detail}"
                    );
                    self.set_refresh_status(
                        None,
                        status::ComponentStatus::error_with_message(format!(
                            "snapshot schema mismatch: {detail}"
                        )),
                    )
                    .await;
                } else {
                    tracing::warn!(
                        dataset = %self.dataset_name,
                        error = %e,
                        "refresh_mode: snapshot - failed to check/download snapshot"
                    );
                    self.set_refresh_status(
                        None,
                        status::ComponentStatus::error_with_message(
                            "snapshot refresh failure".to_string(),
                        ),
                    )
                    .await;
                }
                return Err(RetryError::transient(
                    super::Error::FailedToRefreshDataset {
                        source: datafusion::error::DataFusionError::External(Box::new(e)),
                    },
                ));
            }
        };

        // The snapshot manager already rejected schema-incompatible
        // snapshots before download; this is a defense-in-depth check
        // against the (rare) case where the metadata's recorded schema
        // differed from the schema actually embedded in the downloaded
        // file. The downloaded file may have replaced the primary path
        // here, but `reload_from_snapshot` is gated below — and a
        // schema-mismatch returned here is treated as permanent.
        if !schemas_compatible(info.schema.as_ref(), live_schema.as_ref()) {
            let (kind, detail) =
                snapshot_schema_mismatch_detail(info.schema.as_ref(), live_schema.as_ref());
            SCHEMA_EVOLUTION_FAILED.add(
                1,
                &[
                    KeyValue::new("dataset", self.dataset_name.to_string()),
                    KeyValue::new("kind", kind),
                    KeyValue::new("action", "snapshot_refresh_rejected"),
                ],
            );
            tracing::error!(
                dataset = %self.dataset_name,
                snapshot_id = info.snapshot_id,
                "refresh_mode: snapshot - downloaded snapshot schema does not match \
                 accelerator schema; refusing to swap: {detail}"
            );
            self.set_refresh_status(
                None,
                status::ComponentStatus::error_with_message(format!(
                    "snapshot schema mismatch: {detail}"
                )),
            )
            .await;
            return Err(RetryError::permanent(
                super::Error::FailedToRefreshDataset {
                    source: datafusion::error::DataFusionError::Internal(
                        "snapshot schema mismatch".to_string(),
                    ),
                },
            ));
        }

        // The accelerator write mutex was taken above, before the download,
        // so the entire reload + swap remains serialized with concurrent
        // accelerator writes.
        let new_provider = match state
            .accelerator
            .reload_from_snapshot(
                state.source.as_ref(),
                state.swappable_provider.current(),
                Arc::clone(&state.provider_factory),
            )
            .await
        {
            Ok(p) => p,
            Err(e) => {
                // The provider of the loaded snapshot is still swapped in, so it keeps
                // serving, and the failure counts as a snapshot that could not be
                // loaded, as a failed download does.
                if let Some(loaded_id) = current_local_id {
                    let error = super::Error::SnapshotDownloadFailed {
                        location: state.manager.snapshot_location().to_string(),
                        published_id: info.snapshot_id,
                        cause: format!("the accelerator could not reload from it: {e}"),
                    };
                    return Ok(self
                        .keep_serving_loaded_snapshot(&error, loaded_id, dataset_metrics_label_sets)
                        .await);
                }
                tracing::error!(
                    dataset = %self.dataset_name,
                    snapshot_id = info.snapshot_id,
                    error = %e,
                    "refresh_mode: snapshot - accelerator failed to reload from snapshot"
                );
                self.set_refresh_status(
                    None,
                    status::ComponentStatus::error_with_message(
                        "snapshot refresh failure".to_string(),
                    ),
                )
                .await;
                return Err(RetryError::transient(
                    super::Error::FailedToRefreshDataset {
                        source: datafusion::error::DataFusionError::Internal(e.to_string()),
                    },
                ));
            }
        };

        if !schemas_compatible(new_provider.schema().as_ref(), live_schema.as_ref()) {
            let (kind, detail) = snapshot_schema_mismatch_detail(
                new_provider.schema().as_ref(),
                live_schema.as_ref(),
            );
            SCHEMA_EVOLUTION_FAILED.add(
                1,
                &[
                    KeyValue::new("dataset", self.dataset_name.to_string()),
                    KeyValue::new("kind", kind),
                    KeyValue::new("action", "snapshot_swap_rejected"),
                ],
            );
            tracing::error!(
                dataset = %self.dataset_name,
                snapshot_id = info.snapshot_id,
                "refresh_mode: snapshot - reloaded provider schema does not match accelerator \
                 schema; refusing to swap: {detail}"
            );
            self.set_refresh_status(
                None,
                status::ComponentStatus::error_with_message(format!(
                    "snapshot schema mismatch: {detail}"
                )),
            )
            .await;
            return Err(RetryError::permanent(
                super::Error::FailedToRefreshDataset {
                    source: datafusion::error::DataFusionError::Internal(
                        "reloaded snapshot provider schema mismatch".to_string(),
                    ),
                },
            ));
        }

        if let Err(swap_err) = state.swappable_provider.swap(new_provider) {
            tracing::error!(
                dataset = %self.dataset_name,
                snapshot_id = info.snapshot_id,
                error = %swap_err,
                "refresh_mode: snapshot - swap rejected by SwappableTableProvider"
            );
            self.set_refresh_status(
                None,
                status::ComponentStatus::error_with_message("snapshot refresh failure".to_string()),
            )
            .await;
            return Err(RetryError::permanent(
                super::Error::FailedToRefreshDataset {
                    source: datafusion::error::DataFusionError::Internal(format!(
                        "snapshot swap rejected: {swap_err}"
                    )),
                },
            ));
        }
        state.set_current_loaded_id(info.snapshot_id, metadata_e_tag);
        // Only now: the replaced provider is no longer served.
        state
            .accelerator
            .maintain_after_snapshot_restore(
                state.source.as_ref(),
                &state.swappable_provider.current(),
            )
            .await;
        if let Some(updated_at) = info.last_updated_at {
            self.last_updated_at
                .store(updated_at, std::sync::atomic::Ordering::Release);
        }

        if let Ok(elapsed) = util::humantime_elapsed(start_time) {
            tracing::info!(
                dataset = %self.dataset_name,
                snapshot_id = info.snapshot_id,
                bytes = info.bytes_downloaded,
                "Loaded snapshot in {elapsed}"
            );
        }

        self.runtime_status
            .clear_changes_decode_degraded(&self.dataset_name);
        self.set_refresh_status(None, status::ComponentStatus::Ready)
            .await;
        Ok(RefreshOutcome::Refreshed)
    }

    /// Counts and logs a poll that could not advance to the published snapshot. The
    /// dataset keeps serving snapshot `loaded_id`, so it stays `Ready` and the refresh
    /// reports it up to date.
    async fn keep_serving_loaded_snapshot(
        &self,
        error: &super::Error,
        loaded_id: u64,
        dataset_metrics_label_sets: &[Vec<KeyValue>],
    ) -> RefreshOutcome {
        emit_refresh_errors(
            dataset_metrics_label_sets.to_vec(),
            refresh_error_reason(error),
        );
        tracing::warn!(
            "Dataset '{}' cannot refresh from its snapshot location, so it keeps serving snapshot {loaded_id}. Cause: {error}",
            self.dataset_name
        );
        self.set_refresh_status(None, status::ComponentStatus::Ready)
            .await;
        RefreshOutcome::UpToDate
    }

    async fn trace_load_completed(
        &self,
        start_time: SystemTime,
        num_rows: usize,
        memory_size: usize,
    ) {
        if let Ok(elapsed) = util::humantime_elapsed(start_time) {
            let dataset_name = &self.dataset_name;
            let num_rows = util::pretty_print_number(num_rows);
            let memory_size = if memory_size > 0 {
                format!(" ({})", util::human_readable_bytes(memory_size))
            } else {
                String::new()
            };

            let component_type = self.component_type();

            if is_spice_internal_dataset(&self.dataset_name) {
                tracing::debug!(
                    "Loaded {num_rows} rows{memory_size} for {component_type} {dataset_name} in {elapsed}.",
                );
            } else {
                tracing::info!(
                    "Loaded {num_rows} rows{memory_size} for {component_type} {dataset_name} in {elapsed}."
                );
                for synchronized_table in self.sink.read().await.synchronized_tables() {
                    tracing::info!(
                        "Loaded {num_rows} rows{memory_size} for {component_type} {} in {elapsed}.",
                        synchronized_table.child_dataset_name()
                    );
                }
            }
        }
    }

    /// How the rows a refresh in `mode` reads are written.
    #[expect(clippy::match_same_arms)] // Caching will have different behavior in future
    fn update_type_for(mode: RefreshMode) -> UpdateType {
        match mode {
            RefreshMode::Disabled => {
                unreachable!("run_once rejects disabled mode")
            }
            RefreshMode::Full => UpdateType::Overwrite,
            RefreshMode::Append => UpdateType::Append,
            RefreshMode::Changes => unreachable!("run_once rejects changes mode"),
            RefreshMode::Caching => UpdateType::Overwrite,
            RefreshMode::Snapshot => {
                unreachable!("snapshot mode is handled by refresh_from_snapshot")
            }
        }
    }

    /// Reads the rows of one refresh from `federated_provider`, registered under the
    /// dataset's name so its `refresh_sql` resolves against it, written as `update_type`.
    async fn get_data_update(
        &self,
        mut filters: Vec<Expr>,
        refresh: &Refresh,
        update_type: UpdateType,
        federated_provider: Arc<dyn TableProvider>,
    ) -> Result<StreamingDataUpdate, RetryError<super::Error>> {
        let dataset_name = self.dataset_name.clone();

        // If a refresh SQL is explicitly provided for this `RefreshTask` (instead of provided at startup within the
        // spicepod), parse and use it. Transfer partition filters from the base refresh SQL.
        let effective_sql = match refresh.override_sql_raw.as_ref().map(|s| {
            refresh_sql::parse_refresh_sql(dataset_name.clone(), s, federated_provider.schema())
        }) {
            Some(Ok((mut parsed, schema))) => {
                // As at dataset setup: rows read without the time column would be
                // written with a NULL time, which an append reads again next time.
                if let Err(e) =
                    refresh.validate_time_format_inner(&dataset_name.to_string(), &schema, false)
                {
                    return Err(RetryError::permanent(
                        super::Error::FailedToRefreshDataset {
                            source: DataFusionError::Plan(format!(
                                "Invalid override refresh_sql: {e}"
                            )),
                        },
                    ));
                }
                if let Some(base) = &refresh.sql {
                    parsed.set_partition_filters(base.partition_filters().map(<[_]>::to_vec));
                }
                Some(parsed)
            }
            Some(Err(e)) => {
                tracing::error!("Failed to parse override refresh_sql for {dataset_name}: {e}");
                return Err(RetryError::permanent(
                    super::Error::FailedToRefreshDataset {
                        source: DataFusionError::Plan(format!("Invalid override refresh_sql: {e}")),
                    },
                ));
            }
            None => refresh.sql.clone(),
        };

        // Extract SQL string and partition filters from RefreshSQL
        let sql_string = effective_sql
            .as_ref()
            .map(super::refresh::RefreshSQL::to_sql);
        if let Some(ref s) = effective_sql {
            s.extend_effective_partition_filters(&mut filters);
        }

        if let Some(cpu_runtime_handle) = self.cpu_runtime.clone() {
            let dataset_name_for_runtime = dataset_name.clone();
            let filters_for_runtime = filters.clone();
            let update_type_for_runtime = update_type.clone();
            let provider_for_runtime = Arc::clone(&federated_provider);
            let sql_for_runtime = sql_string.clone();
            let request_context = RequestContext::current(AsyncMarker::new().await);
            let span = Span::current();

            // Capture necessary state to create ctx inside the closure
            let dataset_name_for_ctx = self.dataset_name.clone();
            let accelerator_for_ctx = Arc::clone(&self.accelerator);
            let disable_federation = self.disable_federation;
            let io_runtime = self.io_runtime.clone();

            let managed_stream: runtime_datafusion::managed_runtime::ManagedRecordBatchStream<
                UpdateType,
            > = managed_runtime::run_record_batch_stream_on_runtime(
                cpu_runtime_handle,
                request_context,
                span,
                // The scan computes the dataset's indexes as it reads, so it must not start
                // before the sink has opened their write window (#14619).
                managed_runtime::StreamStart::OnFirstPoll,
                async move {
                    // Create ctx inside the managed runtime to avoid creating it twice
                    let mut ctx = Self::create_refresh_df_context(
                        Arc::clone(&provider_for_runtime),
                        &dataset_name_for_ctx,
                        &accelerator_for_ctx,
                        disable_federation,
                        io_runtime,
                    )
                    .await;
                    mark_refresh_update_type(&ctx, &update_type_for_runtime);

                    let data = get_data(
                        &mut ctx,
                        dataset_name_for_runtime,
                        provider_for_runtime,
                        sql_for_runtime,
                        filters_for_runtime,
                    )
                    .await
                    .map_err(check_and_mark_retriable_error)?;
                    Ok((update_type_for_runtime, data))
                },
            )
            .await
            .map_err(|err| match err {
                ManagedRuntimeError::Future(df_err) => retry_from_df_error(df_err),
                ManagedRuntimeError::DriverTaskEnded => {
                    retry_from_df_error(DataFusionError::Execution(
                        "Refresh driver task ended unexpectedly".to_string(),
                    ))
                }
            })?;

            let (update_type, stream) = managed_stream.into_parts();
            return Ok(StreamingDataUpdate::new(stream, update_type));
        }

        // Create ctx only in the fallback path (no managed runtime)
        let mut ctx = Self::create_refresh_df_context(
            Arc::clone(&federated_provider),
            &self.dataset_name,
            &self.accelerator,
            self.disable_federation,
            self.io_runtime.clone(),
        )
        .await;
        mark_refresh_update_type(&ctx, &update_type);

        let get_data_result = get_data(
            &mut ctx,
            dataset_name,
            federated_provider,
            sql_string,
            filters,
        )
        .await
        .map_err(check_and_mark_retriable_error);

        match get_data_result {
            Ok(data) => Ok(StreamingDataUpdate::new(data, update_type)),
            Err(e) => Err(retry_from_df_error(e)),
        }
    }

    fn get_filter_converter(&self, refresh: &Refresh) -> Option<TimestampFilterConvert> {
        let schema = self.source_schema();
        self.build_high_water_converter(&schema, refresh)
    }

    fn get_accelerator_filter_converter(
        &self,
        refresh: &Refresh,
    ) -> Option<TimestampFilterConvert> {
        let schema = self.accelerator.schema();
        self.build_high_water_converter(&schema, refresh)
    }

    /// Build a converter for one side of the append high-water comparison.
    ///
    /// Both sides go through here so they cannot be given different day-granularity: the
    /// flags come from [`Self::day_granular_high_water_columns`], which reads both schemas.
    fn build_high_water_converter(
        &self,
        schema: &SchemaRef,
        refresh: &Refresh,
    ) -> Option<TimestampFilterConvert> {
        let (time, partition) = self.day_granular_high_water_columns(refresh);
        Self::build_filter_converter(schema, refresh)
            .map(|converter| converter.with_day_granular_columns(time, partition))
    }

    /// Whether the time column and the partition column must be treated as day-granular
    /// on the append high-water-mark path, as `(time_column, time_partition_column)`.
    ///
    /// Resolved across the federated *and* accelerator schemas together, and handed to
    /// both converters, so the source filter and the dedupe filter cannot disagree about
    /// the comparison. Deciding it from each converter's own schema is not safe: a
    /// `refresh_sql` that casts the time column — say a `Date32` source projected to
    /// `Timestamp` in the accelerator — would widen the source to `>=` while the dedupe
    /// stayed on `>`. The already-loaded rows would then sit outside the dedupe's
    /// comparison set and the re-fetched rows would be appended again on *every* refresh,
    /// turning the stall this fixes into unbounded duplication (#12492).
    ///
    /// Either side being day-granular is enough. Widening the dedupe side only ever adds
    /// rows to the comparison set, so it cannot cause duplication; leaving it narrow can.
    fn day_granular_high_water_columns(&self, refresh: &Refresh) -> (bool, bool) {
        let schemas = [self.source_schema(), self.accelerator.schema()];
        let any_day_granular = |column: Option<&str>| {
            let Some(column) = column else { return false };
            schemas.iter().any(|schema| {
                schema
                    .column_with_name(column)
                    .is_some_and(|(_, field)| is_day_granular(field.data_type()))
            })
        };

        (
            any_day_granular(refresh.time_column.as_deref()),
            any_day_granular(refresh.time_partition_column.as_deref()),
        )
    }

    fn build_filter_converter(
        schema: &SchemaRef,
        refresh: &Refresh,
    ) -> Option<TimestampFilterConvert> {
        let column = refresh.time_column.as_deref().unwrap_or_default();
        let field = schema.column_with_name(column).map(|(_, f)| f).cloned();
        let time_partition_column = refresh.time_partition_column.as_deref();
        let partition_field = schema
            .column_with_name(time_partition_column.unwrap_or_default())
            .map(|(_, f)| f)
            .cloned();

        create_timestamp_filter_convert(
            field,
            refresh.time_column.clone(),
            refresh.time_format,
            partition_field,
            refresh.time_partition_column.clone(),
            refresh.time_partition_format,
        )
    }

    /// Static helper method to create a `DataFusion` context for refresh operations.
    /// This is separated from `refresh_df_context` to allow it to be called from async closures
    /// without requiring `self`, avoiding the need to create the context twice.
    async fn create_refresh_df_context(
        federated_provider: Arc<dyn TableProvider>,
        dataset_name: &TableReference,
        accelerator: &Arc<dyn TableProvider>,
        disable_federation: bool,
        io_runtime: Handle,
    ) -> SessionContext {
        let state_builder = SessionStateBuilder::new()
            .with_config(get_df_default_config())
            .with_runtime_env(default_runtime_env(io_runtime))
            .with_default_features();

        let mut extension_planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>> =
            vec![Arc::new(IndexTableScanExtensionPlanner::new())];

        let mut analyzer_rules_builder = AnalyzerRulesBuilder::default();

        // If federation is disabled, disable the federation analyzer rule and don't include the federated planner.
        if disable_federation {
            analyzer_rules_builder = analyzer_rules_builder.include_federation(false);
        } else {
            analyzer_rules_builder = analyzer_rules_builder.include_federation(true);
            extension_planners.push(Arc::new(FederatedPlanner::new()));
        }

        let mut state = state_builder
            .with_query_planner(Arc::new(
                ExtensionPlanQueryPlanner::from_extension_planners(extension_planners),
            ))
            .with_optimizer_rule(Arc::new(IndexTableScanOptimizerRule::new()))
            .with_optimizer_rule(Arc::new(AvoidDerivedVectorColumnOnIndexRule {}))
            .with_physical_optimizer_rule(Arc::new(HttpParamsPushdown))
            .with_physical_optimizer_rule(Arc::new(BytesProcessedPhysicalOptimizer::new(Arc::new(
                Box::new(track_bytes_processed),
            ))))
            .with_analyzer_rules(analyzer_rules_builder.build())
            .build();

        state
            .config_mut()
            .set_extension(RequestContext::current(AsyncMarker::new().await));
        // A file dataset whose source files lost a registered column fails this scan
        // instead of loading NULLs over the accelerated data.
        data_components::file_schema_drift::mark_acceleration_refresh(state.config_mut());

        if let Err(e) = datafusion_functions_json::register_all(&mut state) {
            tracing::error!("Unable to register JSON functions: {e}");
        }

        let default_catalog = state.config_options().catalog.default_catalog.clone();
        let ctx = SessionContext::new_with_state(state);

        // Register core scalar UDFs (e.g. bucket())
        runtime_datafusion::udf::register_core_scalar_udfs(&ctx);

        match ensure_schema_exists(&ctx, &default_catalog, dataset_name) {
            Ok(()) => (),
            Err(_) => {
                unreachable!("The default catalog should always exist");
            }
        }

        if let Some(catalog_name) = dataset_name.catalog()
            && ctx.catalog(catalog_name).is_none()
        {
            ctx.register_catalog(catalog_name, Arc::new(MemoryCatalogProvider::new()));
        }

        let target_catalog = dataset_name.catalog().unwrap_or(&default_catalog);
        if let Err(e) = ensure_schema_exists(&ctx, target_catalog, dataset_name) {
            tracing::error!(
                "Unable to ensure schema exists for refresh context {}.{}: {e}",
                target_catalog,
                dataset_name.schema().unwrap_or_default()
            );
        }

        let federated_provider = table_provider_with_existing_metadata(federated_provider);
        if let Err(e) = ctx.register_table(dataset_name.clone(), federated_provider) {
            tracing::error!("Unable to register federated table: {e}");
        }

        let mut acc_dataset_name = String::with_capacity(
            dataset_name.table().len() + dataset_name.schema().map_or(0, str::len),
        );

        if let Some(schema) = dataset_name.schema() {
            acc_dataset_name.push_str(schema);
        }

        acc_dataset_name.push_str("accelerated_");
        acc_dataset_name.push_str(dataset_name.table());

        if let Err(e) = ctx.register_table(
            TableReference::parse_str(&acc_dataset_name),
            Arc::new(EnsureSchema::new(Arc::clone(accelerator))),
        ) {
            tracing::error!("Unable to register accelerator table: {e}");
        }
        ctx
    }

    /// Drops the incoming rows that match a stored row selected by `stored_from`.
    async fn except_existing_records_from(
        &self,
        refresh: &Refresh,
        mut update: StreamingDataUpdate,
        stored_from: StoredRowsFrom,
    ) -> Result<StreamingDataUpdate, RetryError<super::Error>> {
        // Nothing stored means nothing to drop.
        if stored_from == StoredRowsFrom::None {
            return Ok(update);
        }
        let Some(filter_converter) = self.get_accelerator_filter_converter(refresh) else {
            return Ok(update);
        };

        // Computed columns, such as embeddings, are not compared: a model can return
        // different vectors for the same text, so a re-read row would not match its stored copy.
        let computed_columns = computed_columns(&self.source_provider().await.schema());
        let mut existing_records = self
            .stored_rows_to_compare(refresh, &filter_converter, stored_from, &computed_columns)
            .await?;

        // Use the update stream's schema for dedup comparison, not the full federated
        // provider schema. When `refresh_sql` selects a column subset, the incoming
        // batches and accelerated table only contain those columns. Reconcile the stream with
        // the accelerator engine's stored representation where the engine applies type rewrites
        // (such as DuckDB's TIMESTAMPTZ -> Microsecond, Float16 -> Float32, or legacy Cayenne
        // tables created with microsecond timestamps), so comparing incoming rows with stored
        // rows does not reject a valid overlap as a schema change.
        //
        // This is deliberately limited to the engine's declared rewrites that match the stored
        // target fields. Any other difference between the normalized source schema and stored
        // rows remains an error in `dedup_predicates`, rather than silently treating an actual
        // source schema change as compatible.
        let output_schema = update.data.schema();
        let accelerator_schema = self.accelerator.schema();
        let filter_fields: Vec<std::sync::Arc<arrow::datatypes::Field>> = output_schema
            .fields()
            .iter()
            .filter(|field| !computed_columns.contains(field.name()))
            .map(|field| {
                if let Some((_, acc_field)) = accelerator_schema.fields().find(field.name()) {
                    if field.data_type() == acc_field.data_type() {
                        Arc::clone(field)
                    } else if !self.engine_type_rewrites.is_empty()
                        && rewrite_data_type(field.data_type(), self.engine_type_rewrites)
                            == *acc_field.data_type()
                    {
                        Arc::new(
                            field
                                .as_ref()
                                .clone()
                                .with_data_type(acc_field.data_type().clone()),
                        )
                    } else {
                        Arc::clone(field)
                    }
                } else {
                    Arc::clone(field)
                }
            })
            .collect();
        let filter_schema = Arc::new(arrow::datatypes::Schema::new_with_metadata(
            filter_fields,
            output_schema.metadata().clone(),
        ));
        let update_type = update.update_type.clone();

        // The dedup subtracts the accelerator's overlap window from the source's as a
        // multiset, and this stream is one window split into arbitrary batches, so the
        // record of which existing rows have already cancelled an incoming row has to span
        // the whole stream. Keeping it per batch would let the same two identical source
        // rows survive or not depending on where the batch boundary happened to fall.
        let mut used: Vec<Vec<bool>> = existing_records
            .iter()
            .map(|existing| vec![false; existing.num_rows()])
            .collect();

        // The sink must receive the source schema so it can report engine-imposed narrowing
        // and account for it. The normalized batches exist only for comparison: use their
        // de-duplication predicate to filter the original batch, then let the ordinary write
        // path perform its normal source-to-engine cast.
        //
        // The index is built with the first incoming batch, so an append that brings no
        // rows does not encode the stored ones, and a stored column of the wrong type
        // fails the refresh where the comparison would have. The stored batches are
        // released once encoded: only the index reads them after that.
        let mut index: Option<OverlapIndex> = None;
        let filtered_data = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&output_schema), {
            stream! {
                while let Some(batch) = update.data.next().await {
                    let source_batch = batch?;
                    let normalized_batch = try_cast_to(source_batch.clone(), Arc::clone(&filter_schema))
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let built = match index.take() {
                        Some(built) => built,
                        None => OverlapIndex::try_new(&std::mem::take(&mut existing_records), &filter_schema)
                            .map_err(|e| DataFusionError::External(Box::new(e)))?,
                    };
                    let predicates = index
                        .insert(built)
                        .predicates(&normalized_batch, &filter_schema, &mut used)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let batch = filter_record_batch(&source_batch, &predicates.into())
                        .context(super::FailedToFilterUpdatesSnafu)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    yield Ok(batch);
                }
            }
        }));

        Ok(StreamingDataUpdate::new(filtered_data, update_type))
    }

    /// The stored rows an append compares its incoming rows with: those `stored_from`
    /// selects, plus every stored row whose time column is NULL, without the `skipped` columns.
    async fn stored_rows_to_compare(
        &self,
        refresh: &Refresh,
        filter_converter: &TimestampFilterConvert,
        stored_from: StoredRowsFrom,
        skipped: &[String],
    ) -> Result<Vec<RecordBatch>, RetryError<super::Error>> {
        let federated_provider = self.source_provider().await;
        let skipped: Vec<Column> = skipped.iter().map(Column::new_unqualified).collect();

        // The high-water filter below must widen in step with the source-side filter in
        // `get_full_or_incremental_append_update`: on a day-granular time column, if the
        // re-fetched same-day rows are not in this comparison set they pass the dedupe and
        // get appended a second time, turning the skip into silent duplication (#12492).
        let mut existing_records = accelerator_df(
            &Arc::clone(&self.accelerator),
            &Self::create_refresh_df_context(
                Arc::clone(&federated_provider),
                &self.dataset_name,
                &self.accelerator,
                self.disable_federation,
                self.io_runtime.clone(),
            )
            .await,
        )
        .and_then(|df| df.drop_columns(&skipped))
        .map_err(find_datafusion_root)
        .context(super::UnableToScanTableProviderSnafu)?;
        if let Some(filter) = stored_from.filter(filter_converter) {
            existing_records = existing_records
                .filter(filter)
                .map_err(find_datafusion_root)
                .context(super::UnableToScanTableProviderSnafu)?;
        }
        let mut existing_records = existing_records
            .collect()
            .await
            .map_err(find_datafusion_root)
            .context(super::UnableToScanTableProviderSnafu)?;

        // ACID fix for append dedup with nullable time_column:
        // The > max_time query intentionally excludes older rows (including all
        // NULL-time rows, since NULL > X is never true). To prevent duplicate
        // appends of rows that have NULL in the time_column (a real consistency
        // bug on retry / repeated refresh / source re-emit), we additionally
        // collect *all* rows where the time column IS NULL. These "timeless"
        // rows are then available to the exact-row comparison in `OverlapIndex`,
        // whose row encoding treats two nulls in the same position as equal.
        // Exact duplicate NULL-time rows are now correctly filtered.
        //
        // Devil's advocate / remaining edge case (being really sure):
        // This loads the *entire historical set* of NULL-time rows on every
        // append refresh when the column is nullable. For datasets with a very
        // large number of distinct historical rows that happen to have NULL
        // time (rare but possible with dirty sources or optional event times),
        // this can consume significant memory during the dedup phase, potentially
        // causing OOM in the refresh task. In such cases the >max optimization
        // is defeated for the NULL subset.
        //
        // Mitigation in practice: most append workloads either have non-nullable
        // time columns, or the number of NULL-time rows is small/bounded. For
        // high-cardinality NULL time + append, users should prefer defining a
        // primary key + on_conflict upsert semantics on the accelerator (which
        // the engine will enforce at write time) or avoid append mode.
        // We explicitly document the limitation here as part of rigorous
        // correctness review for the recurring ACID task.
        //
        // This is the "comprehensive edge case" coverage for the recurring ACID
        // task. We only pay the (hopefully small) cost of loading the NULL-time
        // subset; the > max tail optimization is preserved for the non-null
        // recent data. If the time_column is non-nullable, we skip this path.
        // Every stored row is already in the set when no mark narrowed it.
        if stored_from != StoredRowsFrom::All
            && let Some(tc) = &refresh.time_column
            && self
                .accelerator
                .schema()
                .column_with_name(tc)
                .is_some_and(|(_, f)| f.is_nullable())
        {
            let null_time_rows = accelerator_df(
                &Arc::clone(&self.accelerator),
                &Self::create_refresh_df_context(
                    Arc::clone(&federated_provider),
                    &self.dataset_name,
                    &self.accelerator,
                    self.disable_federation,
                    self.io_runtime.clone(),
                )
                .await,
            )
            .and_then(|df| df.drop_columns(&skipped))
            .map_err(find_datafusion_root)
            .context(super::UnableToScanTableProviderSnafu)?
            .filter(ident(tc).is_null())
            .map_err(find_datafusion_root)
            .context(super::UnableToScanTableProviderSnafu)?
            .collect()
            .await
            .map_err(find_datafusion_root)
            .context(super::UnableToScanTableProviderSnafu)?;
            existing_records.extend(null_time_rows);
        }
        Ok(existing_records)
    }

    /// Whether the acceleration stores any row.
    async fn acceleration_has_rows(&self) -> super::Result<bool> {
        let ctx = Self::create_refresh_df_context(
            self.source_provider().await,
            &self.dataset_name,
            &self.accelerator,
            self.disable_federation,
            self.io_runtime.clone(),
        )
        .await;
        let first_row = accelerator_df(&Arc::clone(&self.accelerator), &ctx)
            .and_then(|df| df.limit(0, Some(1)))
            .map_err(find_datafusion_root)
            .context(super::UnableToScanTableProviderSnafu)?
            .collect()
            .await
            .map_err(find_datafusion_root)
            .context(super::UnableToScanTableProviderSnafu)?;
        Ok(first_row.iter().any(|batch| batch.num_rows() > 0))
    }

    /// [`Self::partition_mark`], or no bound when the stored rows cannot be read:
    /// one of them holds a time that cannot be compared with `mark`, for one.
    ///
    /// The load itself needs no stored row. Without a bound the time column alone
    /// bounds it, which reads more of the source and never fewer rows.
    async fn partition_mark_or_unbounded(&self, refresh: &Refresh, mark: i128) -> PartitionMark {
        self.partition_mark(refresh, mark)
            .await
            .unwrap_or_else(|e| self.partition_unbounded(&e))
    }

    /// No bound on the partition column, because the stored rows could not be read.
    fn partition_unbounded(&self, e: &super::Error) -> PartitionMark {
        tracing::debug!(
            "The refresh of {} {} reads its source without a bound on its partition column, because its stored rows could not be read: {e}",
            self.component_type(),
            self.dataset_name,
        );
        PartitionMark::Unbounded
    }

    /// What the stored rows say about `time_partition_column` at `mark`: the lowest
    /// partition value of the newest stored rows at or before it.
    ///
    /// A partition value never decreases as the time advances, so every row after the
    /// mark is in that partition or a later one. Anything short of such a value leaves
    /// the partition unbounded, which reads more of the source and never fewer rows:
    /// no partition column, no stored row at or before the mark, a NULL partition
    /// value, or one that is not a time Spice can compare.
    ///
    /// Lowest is by the instant a partition value names, among every row at the
    /// instant of the row the sorted read returns. Columns that are not text sort as
    /// the instants they name, so that row answers. Text does not
    /// ([`RowsAtInstant`]): the row is the last by text, at an instant no later than
    /// the newest, and the rows at its instant are read for the partition values
    /// they name. A row no later than the newest is in no later a partition, so its
    /// bound is as safe.
    async fn partition_mark(&self, refresh: &Refresh, mark: i128) -> super::Result<PartitionMark> {
        let Some((time_column, partition_column, converter)) = self.partition_mark_source(refresh)
        else {
            return Ok(PartitionMark::Unbounded);
        };

        let ctx = Self::create_refresh_df_context(
            self.source_provider().await,
            &self.dataset_name,
            &self.accelerator,
            self.disable_federation,
            self.io_runtime.clone(),
        )
        .await;
        // Sorted on the raw columns, as `max_timestamp_df` sorts its own. Among rows
        // at one time the lowest partition value is the safe bound.
        let time_is_text = self.stored_as_text(time_column);
        let rows = if time_is_text {
            1
        } else {
            self.rows_that_show_one_time(partition_column)
        };
        let newest = accelerator_df(&Arc::clone(&self.accelerator), &ctx)
            .and_then(|df| df.filter(converter.convert_at_or_before_mark(mark)))
            .and_then(|df| {
                df.select(vec![
                    ident(time_column).alias("t"),
                    ident(partition_column).alias("p"),
                ])
            })
            .and_then(|df| {
                df.sort(vec![
                    col("t").sort(false, false),
                    col("p").sort(true, false),
                ])
            })
            .and_then(|df| df.limit(0, Some(rows)))
            .map_err(find_datafusion_root)
            .context(super::UnableToScanTableProviderSnafu)?
            .collect()
            .await
            .map_err(find_datafusion_root)
            .context(super::FailedToQueryLatestTimestampSnafu)?;
        let Some(newest) = rows_read(&newest)
            .map_err(DataFusionError::from)
            .context(super::FailedToQueryLatestTimestampSnafu)?
        else {
            return Ok(PartitionMark::Unbounded);
        };

        if time_is_text {
            let Some(last_by_text) = self.stored_value_as_nanos(
                newest.column(0).as_ref(),
                time_column,
                refresh.time_format,
            )?
            else {
                return Ok(PartitionMark::Unbounded);
            };
            return self
                .partition_mark_at_instant(
                    &ctx,
                    refresh,
                    &converter,
                    (time_column, partition_column),
                    last_by_text,
                )
                .await;
        }

        Ok(self
            .partition_mark_at_time_of(&ctx, refresh, (time_column, partition_column), &newest)
            .await)
    }

    /// Whether the acceleration holds `column` as text: ISO 8601 spellings of times.
    fn stored_as_text(&self, column: &str) -> bool {
        self.accelerator
            .schema()
            .field_with_name(column)
            .is_ok_and(|field| is_text(field.data_type()))
    }

    /// How many of the newest rows a sorted read returns for a [`PartitionMark`].
    ///
    /// The first row holds the lowest partition value of its time, unless the column
    /// is text, whose order is not that of the instants it names. A second row then
    /// shows whether another row is at that time.
    fn rows_that_show_one_time(&self, partition_column: &str) -> usize {
        if self.stored_as_text(partition_column) {
            2
        } else {
            1
        }
    }

    /// What the stored rows at one time say about `partition_column`. `newest` holds
    /// the newest of them, the lowest partition value first by the column's own order:
    /// each row's time, then its partition value.
    ///
    /// The first row answers, unless the column is text and a second row is at its
    /// time: all the rows at that time are then read for the instants they name.
    async fn partition_mark_at_time_of(
        &self,
        ctx: &SessionContext,
        refresh: &Refresh,
        (time_column, partition_column): (&str, &str),
        newest: &RecordBatch,
    ) -> PartitionMark {
        if !self.stored_as_text(partition_column) || !first_two_rows_are_equal(newest.column(0)) {
            return self.partition_mark_of(newest.column(1).as_ref(), partition_column, refresh);
        }

        let rows = match ScalarValue::try_from_array(newest.column(0), 0) {
            Ok(time) => {
                self.rows_at_instant(
                    ctx,
                    ident(time_column).eq(Expr::Literal(time, None)),
                    None,
                    partition_column,
                )
                .await
            }
            Err(e) => Err(e).context(super::FailedToQueryLatestTimestampSnafu),
        };
        match rows {
            Ok(rows) => self.partition_mark_at(&rows, partition_column, refresh),
            Err(e) => {
                tracing::debug!(
                    "The refresh of {} {} reads its source without a bound on partition column '{partition_column}', because the stored rows at its newest time could not be read: {e}",
                    self.component_type(),
                    self.dataset_name,
                );
                PartitionMark::Unbounded
            }
        }
    }

    /// What the stored rows of a text time column at `instant` say about
    /// `partition_column`.
    ///
    /// The rows at one instant can spell it in several ways, so no filter on the text
    /// selects them alone. Each of them passes the text bound of
    /// [`TimestampFilterConvert::iso8601_text_at_or_after_mark`]: the rows that pass
    /// it are read once, and the ones at the instant counted.
    async fn partition_mark_at_instant(
        &self,
        ctx: &SessionContext,
        refresh: &Refresh,
        converter: &TimestampFilterConvert,
        (time_column, partition_column): (&str, &str),
        instant: i128,
    ) -> super::Result<PartitionMark> {
        let Some(candidates) = converter.iso8601_text_at_or_after_mark(instant) else {
            return Ok(PartitionMark::Unbounded);
        };
        let rows = self
            .rows_at_instant(
                ctx,
                candidates,
                Some((time_column, instant)),
                partition_column,
            )
            .await?;
        Ok(self.partition_mark_at(&rows, partition_column, refresh))
    }

    /// The stored rows `candidates` selects, read a batch at a time into
    /// [`RowsAtInstant`].
    ///
    /// With `time`, a text time column and an instant, the rows at that instant
    /// count. Without one the caller selected the rows of one time, and each counts.
    async fn rows_at_instant(
        &self,
        ctx: &SessionContext,
        candidates: Expr,
        time: Option<(&str, i128)>,
        partition_column: &str,
    ) -> super::Result<RowsAtInstant> {
        let columns = time
            .map(|(column, _)| ident(column).alias("t"))
            .into_iter()
            .chain(std::iter::once(ident(partition_column).alias("p")))
            .collect::<Vec<_>>();
        let mut stored = accelerator_df(&self.accelerator, ctx)
            .and_then(|df| df.filter(candidates))
            .and_then(|df| df.select(columns))
            .map_err(find_datafusion_root)
            .context(super::UnableToScanTableProviderSnafu)?
            .execute_stream()
            .await
            .map_err(find_datafusion_root)
            .context(super::FailedToQueryLatestTimestampSnafu)?;

        let mut rows = RowsAtInstant::default();
        while let Some(batch) = stored.next().await {
            let batch = batch
                .map_err(find_datafusion_root)
                .context(super::FailedToQueryLatestTimestampSnafu)?;
            match time {
                Some((_, instant)) => rows.read(instant, batch.column(0).as_ref(), batch.column(1)),
                None => rows.read_partitions(batch.column(0)),
            }
            .map_err(DataFusionError::from)
            .context(super::FailedToQueryLatestTimestampSnafu)?;
        }
        Ok(rows)
    }

    /// The [`PartitionMark`] the rows at one instant give.
    fn partition_mark_at(
        &self,
        rows: &RowsAtInstant,
        partition_column: &str,
        refresh: &Refresh,
    ) -> PartitionMark {
        match rows.partition() {
            PartitionAtInstant::Instant(instant) => PartitionMark::At(*instant),
            PartitionAtInstant::Lowest(value) => {
                self.partition_mark_of(value.as_ref(), partition_column, refresh)
            }
            PartitionAtInstant::NoValue => PartitionMark::Unbounded,
            PartitionAtInstant::NotATime => {
                tracing::debug!(
                    "The refresh of {} {} reads its source without a bound on partition column '{partition_column}', because a stored row near the newest one holds a value that is not a time.",
                    self.component_type(),
                    self.dataset_name,
                );
                PartitionMark::Unbounded
            }
        }
    }

    /// The time column and the partition column a [`PartitionMark`] is read from,
    /// and the converter that selects the stored rows at or before a mark. `None`
    /// when no stored row can give a bound: the refresh has no partition column,
    /// the acceleration does not hold it, or its time column cannot be compared.
    fn partition_mark_source<'a>(
        &self,
        refresh: &'a Refresh,
    ) -> Option<(&'a str, &'a str, TimestampFilterConvert)> {
        let time_column = refresh.time_column.as_deref()?;
        let partition_column = refresh.time_partition_column.as_deref()?;
        self.accelerator
            .schema()
            .column_with_name(partition_column)?;
        let converter = self.get_accelerator_filter_converter(refresh)?;
        Some((time_column, partition_column, converter))
    }

    /// What a stored row's value of `partition_column` says: the time it names, or
    /// no bound for a NULL value and for one that is not a time Spice can compare.
    fn partition_mark_of(
        &self,
        value: &dyn Array,
        partition_column: &str,
        refresh: &Refresh,
    ) -> PartitionMark {
        match self.stored_value_as_nanos(value, partition_column, refresh.time_partition_format) {
            Ok(Some(nanos)) => PartitionMark::At(nanos),
            Ok(None) => PartitionMark::Unbounded,
            Err(e) => {
                tracing::debug!(
                    "The refresh of {} {} reads its source without a bound on partition column '{partition_column}': {e}",
                    self.component_type(),
                    self.dataset_name,
                );
                PartitionMark::Unbounded
            }
        }
    }

    /// What the newest stored rows say about `partition_column` at the mark read
    /// from them. `newest` holds them as [`Self::partition_mark_at_time_of`] reads
    /// them.
    ///
    /// `None` when the newest row is after the mark, or cannot be compared with it:
    /// the row a [`PartitionMark`] is read from is then another one.
    async fn partition_mark_of_newest_row(
        &self,
        ctx: &SessionContext,
        refresh: &Refresh,
        at_or_before_mark: Expr,
        (time_column, partition_column): (&str, &str),
        newest: &RecordBatch,
    ) -> Option<PartitionMark> {
        let newest_time = newest.column(0).slice(0, 1);
        match stored_value_passes(ctx, at_or_before_mark, time_column, &newest_time) {
            Ok(true) => Some(
                self.partition_mark_at_time_of(
                    ctx,
                    refresh,
                    (time_column, partition_column),
                    newest,
                )
                .await,
            ),
            Ok(false) => None,
            Err(e) => {
                tracing::debug!(
                    "The refresh of {} {} looks for the stored row that bounds partition column '{partition_column}', because its newest stored row could not be compared with the mark read from it: {e}",
                    self.component_type(),
                    self.dataset_name,
                );
                None
            }
        }
    }

    async fn timestamp_nanos_for_append_query(
        &self,
        refresh: &Refresh,
    ) -> super::Result<Option<i128>> {
        Ok(self
            .newest_stored(refresh, PartitionOfNewestRow::NotRead)
            .await?
            .map(|newest| newest.mark))
    }

    /// The newest stored time less `refresh_append_overlap`, and with
    /// [`PartitionOfNewestRow::Read`] what the row it is read from says about
    /// `time_partition_column`.
    ///
    /// A [`PartitionMark`] is read from the newest stored row at or before the mark
    /// ([`Self::partition_mark`]). Without an overlap the mark is the newest stored
    /// time, so the row that gives the mark is that row and one read answers both:
    /// it returns the partition column beside the time, the lowest partition value
    /// first among rows at one time. That the row is at or before the mark is asked
    /// of the row, with the filter that selects such rows, and not assumed: a float
    /// unix time is after the whole unit its mark is rounded down to. A row after
    /// the mark and a refresh with an overlap leave the partition to
    /// [`Self::partition_mark`].
    ///
    /// A refresh without a partition column to read reads the time column alone.
    ///
    /// A text time column does not sort as the instants it names, so its last value
    /// by text names an instant no later than the newest one. That instant is the
    /// mark: a refresh loads the rows of its source after the mark and drops the ones
    /// it has stored, so a mark before the newest stored row reads more and loses
    /// none, and finding the newest instant would cost every refresh a read of the
    /// rows near it. The partition is read from the rows at the mark's instant
    /// ([`Self::partition_mark_at_instant`]), however they spell it.
    async fn newest_stored(
        &self,
        refresh: &Refresh,
        partition: PartitionOfNewestRow,
    ) -> super::Result<Option<NewestStored>> {
        let federated = self.source_provider().await;
        let ctx = Self::create_refresh_df_context(
            federated,
            &self.dataset_name,
            &self.accelerator,
            self.disable_federation,
            self.io_runtime.clone(),
        )
        .await;

        refresh
            .validate_time_format_inner(
                &self.dataset_name.to_string(),
                &self.accelerator.schema(),
                false,
            )
            .context(super::InvalidTimeColumnTimeFormatSnafu)?;

        let column = refresh
            .time_column
            .clone()
            .context(super::FailedToFindLatestTimestampSnafu {
            reason:
                "Failed to get the latest timestamp. The `time_column` parameter must be specified.",
        })?;

        // The overlap can move the mark before 1970, where it is negative.
        let overlap = refresh.append_overlap.map_or(0, |overlap| {
            i128::try_from(overlap.as_nanos()).unwrap_or(i128::MAX)
        });
        let partition_source = match partition {
            PartitionOfNewestRow::Read if overlap == 0 => self.partition_mark_source(refresh),
            PartitionOfNewestRow::Read | PartitionOfNewestRow::NotRead => None,
        };

        let time_is_text = self.stored_as_text(&column);
        let df = match &partition_source {
            Some((_, partition_column, _)) if !time_is_text => newest_row_df(
                &self.accelerator,
                &ctx,
                &column,
                partition_column,
                self.rows_that_show_one_time(partition_column),
            ),
            Some(_) | None => {
                max_timestamp_df(&Arc::clone(&self.accelerator), ctx.clone(), &column)
            }
        }
        .map_err(find_datafusion_root)
        .context(super::UnableToScanTableProviderSnafu)?;
        let result = &df
            .collect()
            .await
            .map_err(find_datafusion_root)
            .context(super::FailedToQueryLatestTimestampSnafu)?;

        let Some(result) = rows_read(result)
            .map_err(DataFusionError::from)
            .context(super::FailedToQueryLatestTimestampSnafu)?
        else {
            return Ok(None);
        };

        let Some(value) =
            self.stored_value_as_nanos(result.column(0).as_ref(), &column, refresh.time_format)?
        else {
            return Ok(None);
        };

        let mark = value.saturating_sub(overlap);
        let partition = match partition_source {
            Some((time_column, partition_column, converter)) if time_is_text => Some(
                self.partition_mark_at_instant(
                    &ctx,
                    refresh,
                    &converter,
                    (time_column, partition_column),
                    value,
                )
                .await
                .unwrap_or_else(|e| self.partition_unbounded(&e)),
            ),
            Some((time_column, partition_column, converter)) => {
                self.partition_mark_of_newest_row(
                    &ctx,
                    refresh,
                    converter.convert_at_or_before_mark(mark),
                    (time_column, partition_column),
                    &result,
                )
                .await
            }
            None => None,
        };
        Ok(Some(NewestStored { mark, partition }))
    }

    /// The first value of `col_array`, read from the stored column `column`, as
    /// nanoseconds since 1970: negative for a time before it, `None` for NULL.
    ///
    /// `time_format` gives the unit of a numeric column.
    fn stored_value_as_nanos(
        &self,
        col_array: &dyn Array,
        column: &str,
        time_format: Option<TimeFormat>,
    ) -> super::Result<Option<i128>> {
        let schema = &self.accelerator.schema();
        let Ok(accelerated_field) = schema.field_with_name(column) else {
            return Err(super::Error::FailedToFindLatestTimestamp {
                reason: "Failed to get the latest timestamp. The `time_column` parameter must be specified."
                    .to_string(),
            });
        };

        let is_unix_time_column = matches!(
            accelerated_field.data_type(),
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
        );

        // Extract the max timestamp value based on the column's data type.
        // - String columns (ISO8601): parse the ISO string back to nanos
        // - Integer and float columns (UnixSeconds/UnixMillis/UnixNanos): read the raw value
        // - Timestamp and date columns: normalized to nanoseconds in memory
        // Handle all string array types (Utf8, LargeUtf8, Utf8View) for ISO8601 columns.
        let iso_str_value = col_array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .and_then(|a| (!a.is_null(0)).then(|| a.value(0).to_string()))
            .or_else(|| {
                col_array
                    .as_any()
                    .downcast_ref::<arrow::array::LargeStringArray>()
                    .and_then(|a| (!a.is_null(0)).then(|| a.value(0).to_string()))
            })
            .or_else(|| {
                col_array
                    .as_any()
                    .downcast_ref::<arrow::array::StringViewArray>()
                    .and_then(|a| (!a.is_null(0)).then(|| a.value(0).to_string()))
            });

        let mut value: i128 = if let Some(iso_str) = iso_str_value {
            util::timestamp_filter::parse_iso8601_to_nanos(&iso_str).context(
                super::FailedToFindLatestTimestampSnafu {
                    reason: format!(
                        "Failed to parse ISO8601 timestamp '{iso_str}' from time column"
                    ),
                },
            )?
        } else if is_unix_time_column {
            // Unix time columns are returned as-is (not cast to Timestamp)
            // to avoid DuckDB cast errors. Extract the value directly.
            if col_array.is_empty() {
                return Ok(None);
            }
            match accelerated_field.data_type() {
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    let arr = arrow::compute::cast(col_array, &DataType::Int64).map_err(|e| {
                        super::Error::FailedToFindLatestTimestamp {
                            reason: format!("Failed to cast integer time column to Int64: {e}"),
                        }
                    })?;
                    let arr = arr
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()
                        .ok_or_else(|| super::Error::FailedToFindLatestTimestamp {
                            reason: "Failed to downcast integer time column to Int64Array."
                                .to_string(),
                        })?;
                    if arr.is_null(0) {
                        return Ok(None);
                    }
                    // A negative value is a time before 1970.
                    i128::from(arr.value(0))
                }
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                    let arr = arrow::compute::cast(col_array, &DataType::UInt64).map_err(|e| {
                        super::Error::FailedToFindLatestTimestamp {
                            reason: format!(
                                "Failed to cast unsigned integer time column to UInt64: {e}"
                            ),
                        }
                    })?;
                    let arr = arr
                        .as_any()
                        .downcast_ref::<arrow::array::UInt64Array>()
                        .ok_or_else(|| super::Error::FailedToFindLatestTimestamp {
                            reason:
                                "Failed to downcast unsigned integer time column to UInt64Array."
                                    .to_string(),
                        })?;
                    if arr.is_null(0) {
                        return Ok(None);
                    }
                    i128::from(arr.value(0))
                }
                DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                    let arr = arrow::compute::cast(col_array, &DataType::Float64).map_err(|e| {
                        super::Error::FailedToFindLatestTimestamp {
                            reason: format!("Failed to cast float time column to Float64: {e}"),
                        }
                    })?;
                    let arr = arr
                        .as_any()
                        .downcast_ref::<arrow::array::Float64Array>()
                        .ok_or_else(|| super::Error::FailedToFindLatestTimestamp {
                            reason: "Failed to downcast float time column to Float64Array."
                                .to_string(),
                        })?;
                    if arr.is_null(0) {
                        return Ok(None);
                    }
                    let float_val = arr.value(0);
                    whole_units_at_or_below(float_val).ok_or_else(|| {
                        super::Error::FailedToFindLatestTimestamp {
                            reason: format!(
                                "Float time column value {float_val} is not finite or is out of range and cannot be used as a timestamp."
                            ),
                        }
                    })?
                }
                other => {
                    return Err(super::Error::FailedToFindLatestTimestamp {
                        reason: format!("Unexpected data type {other} for unix time column."),
                    });
                }
            }
        } else {
            // The query returns the column in the acceleration's own type, so normalize
            // the unit here instead of asking the engine to CAST (see `max_timestamp_df`).
            let nanos = temporal_scalar_as_nanos(col_array).map_err(|e| {
                super::Error::FailedToFindLatestTimestamp {
                    reason: format!(
                        "Failed to read the latest value of time column '{column}' ({}) in dataset '{}', so the append refresh cannot resume: {e}",
                        accelerated_field.data_type(),
                        self.dataset_name
                    ),
                }
            })?;

            let Some(nanos) = nanos else {
                return Ok(None);
            };

            i128::from(nanos)
        };

        if is_unix_time_column {
            let scale = crate::filter_converter::time_format_to_unix_scale(time_format)
                .and_then(|scale| i128::try_from(scale).ok())
                .context(super::FailedToFindLatestTimestampSnafu {
                    reason: format!(
                        "Column '{column}' holds numbers, so its values are times only with a unix time format."
                    ),
                })?;
            value = value.saturating_mul(scale);
        }

        Ok(Some(value))
    }

    /// Returns this dataset's name plus the name of every synchronized
    /// (e.g. `localpod:`) child dataset currently attached to the sink.
    /// A refresh rewrites all of these tables, so anything derived from one of
    /// them (metrics labels, cached query results) must cover the whole set.
    pub(crate) async fn get_dataset_names(&self) -> Vec<TableReference> {
        let mut dataset_names = vec![self.dataset_name.clone()];
        for synchronized_table in self.sink.read().await.synchronized_tables() {
            dataset_names.push(synchronized_table.child_dataset_name());
        }
        dataset_names
    }

    async fn get_dataset_label_sets(&self, mode: &RefreshMode) -> Vec<Vec<KeyValue>> {
        let dataset_names = self.get_dataset_names().await;
        dataset_names
            .into_iter()
            .map(|name| {
                let mut label_set = vec![KeyValue::new("dataset", name.to_string())];
                match mode {
                    RefreshMode::Full => label_set.push(KeyValue::new("mode", "full".to_string())),
                    RefreshMode::Append => {
                        label_set.push(KeyValue::new("mode", "append".to_string()));
                    }
                    RefreshMode::Snapshot => {
                        label_set.push(KeyValue::new("mode", "snapshot".to_string()));
                    }
                    _ => (),
                }
                label_set
            })
            .collect()
    }

    async fn record_refresh_error(&self, error: &super::Error, mode: &RefreshMode) {
        emit_refresh_errors(
            self.get_dataset_label_sets(mode).await,
            refresh_error_reason(error),
        );
    }

    async fn set_refresh_status(&self, sql: Option<&str>, status: status::ComponentStatus) {
        let is_ready = status == status::ComponentStatus::Ready;

        // Mark initial load complete BEFORE updating the runtime status to Ready.
        // This closes the race window where `is_ready()` returns true but
        // `AcceleratedTable::scan` still sees `initial_load_completed == false`.
        if is_ready && let Some(flag) = &self.initial_load_completed {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }

        // runtime status update
        self.update_component_status(status).await;

        // telemetry update
        for dataset_name in self.get_dataset_names().await {
            if is_ready {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default();

                let mut labels = vec![KeyValue::new("dataset", dataset_name.to_string())];
                if let Some(sql) = sql {
                    labels.push(KeyValue::new("sql", sql.to_string()));
                }

                metrics::LAST_REFRESH_TIME_MS.record(now.as_secs_f64() * 1000.0, &labels);
            }
        }
    }

    fn component_type(&self) -> &'static str {
        if self.is_view_acceleration() {
            "view"
        } else {
            "dataset"
        }
    }

    async fn update_component_status(&self, status: status::ComponentStatus) {
        // main component status update
        if self.is_view_acceleration() {
            self.runtime_status
                .update_view(&self.dataset_name, status.clone());
        } else {
            self.runtime_status
                .update_dataset(&self.dataset_name, status.clone());
        }

        // synchronized tables can be datasets only
        for synchronized_table in self.sink.read().await.synchronized_tables() {
            self.runtime_status
                .update_dataset(&synchronized_table.child_dataset_name(), status.clone());
        }
    }

    fn is_view_acceleration(&self) -> bool {
        match &*self.federated {
            FederatedTable::Immediate(provider) => provider.table_type() == TableType::View,
            // A view served from its existing acceleration has no plan to ask yet.
            FederatedTable::Deferred(_) => {
                self.federated_source.as_deref() == Some(super::VIEW_FEDERATED_SOURCE)
            }
        }
    }

    async fn log_refresh_error(&self, error: &super::Error, refresh_sql: Option<&str>) {
        if let super::Error::UnableToGetDataFromConnector { source } = error
            && let Some(SpiceExternalError::AccelerationNotReady { dataset_name }) =
                get_spice_df_error(source)
        {
            tracing::warn!(
                "Dataset {} is waiting for {dataset_name} to finish loading initial acceleration.",
                self.dataset_name
            );
            self.set_refresh_status(refresh_sql, status::ComponentStatus::Initializing)
                .await;
            return;
        }

        // Check for S3 Express One Zone upload speed error and provide user-friendly message.
        // ClientUploadSpeedTooSlow is specific to S3 Express One Zone (directory buckets).
        if self.is_s3_express_acceleration && is_s3_express_upload_speed_error(&error.to_string()) {
            let error_message = format_datafusion_error(error);
            let table_name =
                include_source_to_table_name(&self.dataset_name, self.federated_source.as_deref());
            tracing::warn!(
                error = %error_message,
                "Failed to load data for {} {table_name}: S3 upload speed too slow. This typically occurs when uploading to S3 Express One Zone from outside AWS or over a slow network connection. Consider: (1) Running Spice closer to your S3 bucket (same region/AZ), (2) Reducing dataset size or using incremental refresh, (3) Increasing 'cayenne_target_file_size_mb' to reduce the number of files uploaded.",
                self.component_type(),
            );
            self.set_refresh_status(
                refresh_sql,
                status::ComponentStatus::error_with_message(error_message),
            )
            .await;
            return;
        }

        // For all errors that result from calling DataFusion, check if they are due to the task being cancelled and ignore them
        match error {
            super::Error::UnableToGetDataFromConnector { source }
            | super::Error::FailedToRefreshDataset { source }
            | super::Error::UnableToScanTableProvider { source }
            | super::Error::UnableToCreateMemTableFromUpdate { source }
            | super::Error::FailedToQueryLatestTimestamp { source }
            | super::Error::FailedToWriteData { source } => {
                // Match against an Internal error with the message "Non Panic Task error":
                // <https://github.com/apache/datafusion/blob/f6c92fecb23c927bdc6a9feb058f03a2fb61d63f/datafusion/physical-plan/src/stream.rs#L132>
                if let DataFusionError::Internal(msg) = &source
                    && msg.contains("Non Panic Task error")
                    && msg.contains("was cancelled")
                {
                    tracing::debug!("Ignoring DataFusion error due to task cancellation: {source}");
                    return;
                }
            }
            _ => (),
        }

        if let Some(message) = schema_evolution_mismatch_refresh_message(
            self.component_type(),
            &include_source_to_table_name(&self.dataset_name, self.federated_source.as_deref()),
            error,
        ) {
            SCHEMA_EVOLUTION_FAILED.add(
                1,
                &[
                    KeyValue::new("dataset", self.dataset_name.to_string()),
                    KeyValue::new("kind", "incompatible"),
                    KeyValue::new("action", "refresh_write_rejected"),
                ],
            );
            tracing::warn!("{message}");
            self.set_refresh_status(
                refresh_sql,
                status::ComponentStatus::error_with_message(message),
            )
            .await;
            return;
        }

        let error_message = format_datafusion_error(error);
        tracing::warn!(
            "Failed to load data for {} {}: {}",
            self.component_type(),
            include_source_to_table_name(&self.dataset_name, self.federated_source.as_deref()),
            error_message,
        );
        self.set_refresh_status(
            refresh_sql,
            status::ComponentStatus::error_with_message(error_message),
        )
        .await;
    }

    fn update_last_updated_at(&self) {
        super::AcceleratedTable::set_timestamp_to_now(&self.last_updated_at);
    }
}

/// Marks a refresh session whose scan results are appended, so a file source with no data
/// files yet is an empty append rather than an error. A full refresh keeps the default
/// marking, under which an empty listing fails the scan instead of replacing the
/// accelerated data with nothing.
fn mark_refresh_update_type(ctx: &SessionContext, update_type: &UpdateType) {
    if *update_type == UpdateType::Append {
        data_components::file_schema_drift::mark_appending_acceleration_refresh(
            ctx.state_ref().write().config_mut(),
        );
    }
}

/// Reads the first batch a full refresh of `dataset_name` reads, planned in the context a
/// refresh plans in: through `refresh_sql` when the dataset has one, every column of
/// `federated_provider` otherwise. `accelerator` is registered beside it, as the dataset's
/// acceleration is for a refresh.
///
/// A settings rebuild drops an acceleration only once this read succeeds, so its reload
/// is known to be able to read what a refresh reads.
///
/// # Errors
///
/// Returns the error that planning or executing the read fails with.
pub async fn read_first_refresh_batch(
    federated_provider: Arc<dyn TableProvider>,
    dataset_name: &TableReference,
    accelerator: &Arc<dyn TableProvider>,
    refresh_sql: Option<String>,
    disable_federation: bool,
    io_runtime: Handle,
) -> Result<(), DataFusionError> {
    let mut ctx = RefreshTask::create_refresh_df_context(
        Arc::clone(&federated_provider),
        dataset_name,
        accelerator,
        disable_federation,
        io_runtime,
    )
    .await;
    let mut data = get_data(
        &mut ctx,
        dataset_name.clone(),
        federated_provider,
        refresh_sql,
        Vec::new(),
    )
    .await?;
    if let Some(batch) = data.next().await {
        batch?;
    }
    Ok(())
}

/// The `refresh_data_window` load filter: rows newer than `start_in_nanos`.
///
/// The partition column is bounded by `partition`, a stored row's value, and not at
/// all without one (see [`TimestampFilterConvert::convert_window_start`]). When the
/// window stands in for `retention_period`, rows with a NULL `time_column` are kept
/// as well, matching retention, which never deletes them.
fn window_filter(
    converter: &TimestampFilterConvert,
    start_in_nanos: i128,
    partition: PartitionMark,
    refresh: &Refresh,
) -> Expr {
    let window = converter.convert_window_start(start_in_nanos, partition);
    match (&refresh.time_column, refresh.period_keeps_null_time) {
        (Some(time_column), true) => window.or(ident(time_column).is_null()),
        _ => window,
    }
}

#[cfg(test)]
mod window_filter_tests {
    use super::{Refresh, RefreshMode, window_filter};
    use util::timestamp_filter::{PartitionMark, TimestampFilterConvert, TimestampFormat};

    fn converter() -> TimestampFilterConvert {
        TimestampFilterConvert::new("ts".to_string(), TimestampFormat::Timestamp, None, None)
    }

    #[test]
    fn a_retention_driven_window_keeps_null_time_rows() {
        let refresh = Refresh::new(RefreshMode::Full)
            .time_column("ts".to_string())
            .period_keeps_null_time(true);
        assert_eq!(
            window_filter(
                &converter(),
                1_620_000_000_000_000_000,
                PartitionMark::Unbounded,
                &refresh
            )
            .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None) OR ts IS NULL",
        );
    }

    #[test]
    fn an_explicit_refresh_data_window_still_drops_null_time_rows() {
        let refresh = Refresh::new(RefreshMode::Full).time_column("ts".to_string());
        assert_eq!(
            window_filter(
                &converter(),
                1_620_000_000_000_000_000,
                PartitionMark::Unbounded,
                &refresh
            )
            .to_string(),
            "CAST(ts AS Timestamp(ns)) > TimestampNanosecond(1620000000000000000, None)",
        );
    }
}

/// Returns true when `candidate` is structurally compatible with `expected`
/// for swapping a `TableProvider` under a `SwappableTableProvider`. See
/// [`data_accelerator_api::swappable::schemas_compatible`] for the precise
/// rules; this is a thin re-export so callers in this module can keep using
/// the unqualified name.
fn schemas_compatible(candidate: &arrow_schema::Schema, expected: &arrow_schema::Schema) -> bool {
    data_accelerator_api::swappable::schemas_compatible(candidate, expected)
}

/// The metric `kind` label for a widening plan, per the
/// `schema_evolution_*{kind=...}` counter convention.
fn widening_plan_kind(plan: &WideningPlan) -> &'static str {
    if !plan.widened_columns.is_empty() {
        "widened_types"
    } else if !plan.relaxed_nullability.is_empty() {
        "nullability"
    } else {
        "added_columns"
    }
}

/// Classifies a rejected snapshot schema against the live accelerator schema and
/// returns a (`metric kind`, actionable message) pair naming what changed, in which
/// direction, and the remedy.
fn snapshot_schema_mismatch_detail(
    snapshot_schema: &arrow_schema::Schema,
    live_schema: &arrow_schema::Schema,
) -> (&'static str, String) {
    let ctx = EvolutionContext {
        constraint_columns: &[],
    };
    match classify(snapshot_schema, live_schema, &ctx) {
        SchemaEvolution::Identical => (
            "incompatible",
            "the snapshot schema differs from the running dataset schema in field order or \
             nullability only; recreate the snapshot from the current dataset"
                .to_string(),
        ),
        SchemaEvolution::Widening(plan) => (
            widening_plan_kind(&plan),
            format!(
                "the snapshot predates a widening schema change to this dataset ({}); \
                 refresh_mode: snapshot cannot load a pre-evolution snapshot into the evolved \
                 table - recreate the snapshot from the evolved dataset",
                plan.describe()
            ),
        ),
        SchemaEvolution::Incompatible { .. } => match classify(live_schema, snapshot_schema, &ctx) {
            SchemaEvolution::Widening(plan) => (
                widening_plan_kind(&plan),
                format!(
                    "the snapshot was created after a widening schema change ({}); delete the \
                     local acceleration data and restart Spice to re-bootstrap from this snapshot",
                    plan.describe()
                ),
            ),
            SchemaEvolution::Incompatible { reason } => (
                "incompatible",
                format!(
                    "the snapshot schema is incompatible with the running dataset schema: \
                     {reason}. Delete the existing snapshots and recreate them from the current \
                     dataset"
                ),
            ),
            SchemaEvolution::Identical => (
                "incompatible",
                "the snapshot schema differs from the running dataset schema in field order or \
                 nullability only; recreate the snapshot from the current dataset"
                    .to_string(),
            ),
        },
    }
}

const READING: u8 = 0;
const ENDING: u8 = 1;
const CANCELLED: u8 = 2;

/// Cancellation races the final poll. Once the sink sees EOF it may commit
/// independently, so the task must keep both write locks until it finishes.
struct RefreshSave<T> {
    state: Arc<AtomicU8>,
    task: tokio::task::JoinHandle<T>,
}

impl<T> Drop for RefreshSave<T> {
    fn drop(&mut self) {
        if self
            .state
            .compare_exchange(READING, CANCELLED, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            self.task.abort();
        }
    }
}

#[derive(Debug)]
/// Tracks and logs data load progress for a dataset, periodically reporting the number of records received
struct DataLoadTracing {
    dataset: TableReference,
    num_records_received: usize,
    bytes_received: usize,
    start_time: Instant,
    last_updated_time: Instant,
    log_interval: Duration,
}

impl DataLoadTracing {
    fn new(dataset: &TableReference) -> Self {
        let now = Instant::now();
        Self {
            dataset: dataset.clone(),
            num_records_received: 0,
            bytes_received: 0,
            start_time: now,
            last_updated_time: now,
            log_interval: Duration::from_secs(10),
        }
    }

    fn on_new_batch_received(&mut self, batch: &RecordBatch) {
        let num_rows = batch.num_rows();
        // See the note at the refresh accumulator: measure the rows this batch
        // holds, so a sequence of slices of one parent does not report the
        // parent's buffers once per slice.
        let batch_size = slice_memory_size(batch);

        tracing::trace!("Dataset {} received {num_rows} records", self.dataset,);
        self.num_records_received += num_rows;
        self.bytes_received += batch_size;

        // Log progress every 10 seconds showing cumulative stats
        if self.last_updated_time.elapsed() > self.log_interval {
            let pretty_records = util::pretty_print_number(self.num_records_received);
            let elapsed = self.start_time.elapsed();
            let elapsed_secs = elapsed.as_secs_f64();

            // Calculate throughput
            #[expect(clippy::cast_precision_loss)]
            #[expect(clippy::cast_possible_truncation)]
            #[expect(clippy::cast_sign_loss)]
            let throughput = if elapsed_secs > 0.0 {
                let bytes_per_sec = (self.bytes_received as f64 / elapsed_secs) as usize;
                format!("{}/s", util::human_readable_bytes(bytes_per_sec))
            } else {
                "calculating...".to_string()
            };

            let size = util::human_readable_bytes(self.bytes_received);
            let elapsed_str = format!("{}s", elapsed.as_secs());

            // Note: size and throughput are based on uncompressed in-memory Arrow data size,
            // not actual network transfer. Actual network bytes may be significantly smaller
            // due to compression.
            if is_spice_internal_dataset(&self.dataset) {
                tracing::debug!(
                    "Dataset {} received {pretty_records} records ({size} uncompressed) in {elapsed_str}, {throughput}",
                    self.dataset
                );
            } else {
                tracing::info!(
                    "Dataset {} received {pretty_records} records ({size} uncompressed) in {elapsed_str}, {throughput}",
                    self.dataset
                );
            }

            self.last_updated_time = Instant::now();
        }
    }
}

#[expect(clippy::needless_pass_by_value)]
/// # Errors
///
/// Returns a `DataFusionError` if the accelerator cannot be scanned, or `column`
/// is absent from its schema or is not a timestamp.
pub fn max_timestamp_df(
    accelerator: &Arc<dyn TableProvider>,
    ctx: SessionContext,
    column: &str,
) -> Result<DataFrame, DataFusionError> {
    // Sort on the raw column. A cast would land on the sort key, where `TopK` turns it
    // into a dynamic filter the scan has to evaluate against its own statistics — Vortex
    // has no kernel for a timestamp cast, so the refresh fails (#13468).
    // `timestamp_nanos_for_append_query` normalizes the one value it reads back instead.
    accelerator_df(accelerator, &ctx)?
        .select(vec![ident(column).alias("a")])?
        .sort(vec![col("a").sort(false, false)])?
        .limit(0, Some(1))
}

/// [`max_timestamp_df`] with the partition column beside the time: the newest stored
/// rows, `rows` of them, and among rows at one time the lowest partition value first,
/// which is the safe bound.
///
/// Sorted on the raw columns, as `max_timestamp_df` sorts its own. That is the order
/// of the instants the values name only for a column that is not text
/// ([`RowsAtInstant`]).
fn newest_row_df(
    accelerator: &Arc<dyn TableProvider>,
    ctx: &SessionContext,
    time_column: &str,
    partition_column: &str,
    rows: usize,
) -> Result<DataFrame, DataFusionError> {
    accelerator_df(accelerator, ctx)?
        .select(vec![
            ident(time_column).alias("a"),
            ident(partition_column).alias("p"),
        ])?
        .sort(vec![
            col("a").sort(false, false),
            col("p").sort(true, false),
        ])?
        .limit(0, Some(rows))
}

/// The rows a read returned, as one batch. `None` when it returned no row.
fn rows_read(batches: &[RecordBatch]) -> Result<Option<RecordBatch>, ArrowError> {
    let mut with_rows = batches.iter().filter(|batch| batch.num_rows() > 0);
    match (with_rows.next(), with_rows.next()) {
        (None, _) => Ok(None),
        (Some(only), None) => Ok(Some(only.clone())),
        (Some(first), Some(_)) => arrow::compute::concat_batches(
            &first.schema(),
            batches.iter().filter(|batch| batch.num_rows() > 0),
        )
        .map(Some),
    }
}

/// Whether `values` holds at least two rows and its first two are one value. Values
/// that cannot be compared count as one.
fn first_two_rows_are_equal(values: &ArrayRef) -> bool {
    values.len() > 1
        && match (
            ScalarValue::try_from_array(values, 0),
            ScalarValue::try_from_array(values, 1),
        ) {
            (Ok(first), Ok(second)) => first == second,
            _ => true,
        }
}

/// Whether a stored column of this type holds text: ISO 8601 spellings of its times.
fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// The values of one stored text column, in whichever string type it is held.
enum TextValues<'a> {
    Utf8(&'a arrow::array::StringArray),
    LargeUtf8(&'a arrow::array::LargeStringArray),
    Utf8View(&'a arrow::array::StringViewArray),
}

impl<'a> TextValues<'a> {
    /// `None` for a column that is not text.
    fn of(values: &'a dyn Array) -> Option<Self> {
        match values.data_type() {
            DataType::Utf8 => values.as_string_opt::<i32>().map(Self::Utf8),
            DataType::LargeUtf8 => values.as_string_opt::<i64>().map(Self::LargeUtf8),
            DataType::Utf8View => values.as_string_view_opt().map(Self::Utf8View),
            _ => None,
        }
    }

    /// The text of one row, `None` for NULL.
    fn value(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Utf8(values) => values.is_valid(row).then(|| values.value(row)),
            Self::LargeUtf8(values) => values.is_valid(row).then(|| values.value(row)),
            Self::Utf8View(values) => values.is_valid(row).then(|| values.value(row)),
        }
    }
}

/// The instant an ISO 8601 text names, as nanoseconds since 1970: `None` for text
/// that is not a time. It keeps the last text it read, because stored neighbours
/// often hold one text: the rows of a day hold one partition value.
#[derive(Debug, Default)]
struct TextInstants {
    last: Option<(String, Option<i128>)>,
}

impl TextInstants {
    fn of(&mut self, text: &str) -> Option<i128> {
        match &mut self.last {
            Some((last, instant)) if last.as_str() == text => *instant,
            Some((last, instant)) => {
                last.clear();
                last.push_str(text);
                *instant = util::timestamp_filter::parse_iso8601_to_nanos(text);
                *instant
            }
            None => {
                let instant = util::timestamp_filter::parse_iso8601_to_nanos(text);
                self.last = Some((text.to_string(), instant));
                instant
            }
        }
    }
}

/// What the stored rows at one instant say about the partition column.
#[derive(Debug, Clone, Default)]
enum PartitionAtInstant {
    /// None of those rows holds a partition value, or one of the rows at the
    /// instant of a text time column holds none.
    #[default]
    NoValue,
    /// The earliest instant their partition values name, for a text partition column.
    Instant(i128),
    /// Their lowest partition value, as one row of a partition column that is not
    /// text.
    Lowest(ArrayRef),
    /// One of the rows read holds a value that is not a time, so the rows cannot
    /// say which partition bounds the ones still to load.
    NotATime,
}

/// The stored rows at one instant, read for the lowest partition value among them.
///
/// ISO 8601 text does not sort as the instants it names, and it spells one instant
/// in many ways: `2031-05-01T12:00:00+00:00`, `2031-05-01t12:00:00z` and
/// `20310501T120000Z` are all `2031-05-01T12:00:00Z`, and of two partition values
/// `2031-05-02T00:00:00-02:00` sorts before `2031-05-02T01:00:00Z` and is later.
/// So the rows at an instant are not the rows that hold one text, and their lowest
/// partition value is not the first by text: each value is read as the instant it
/// names.
///
/// A row whose time is NULL is at no instant and is passed over. A time or a
/// partition value that is not a time leaves the partition without a bound: such a
/// row can be at the instant, or hold the lowest partition, and nothing read here
/// can say.
///
/// A row at the instant of a text time column that holds no partition value leaves
/// the partition without a bound too. The mark is the instant of the last text,
/// and a mark read from that row alone has no bound; which spelling is last by
/// text does not change what the rows at one instant say.
#[derive(Debug, Default)]
struct RowsAtInstant {
    partition: PartitionAtInstant,
    time_is_not_a_time: bool,
    /// A row at the instant of a text time column holds no partition value.
    a_partition_is_null: bool,
    times: TextInstants,
    partitions: TextInstants,
    /// The rows of the batch being read that are at the instant.
    at_instant: Vec<u32>,
}

impl RowsAtInstant {
    /// What the rows read say about the partition column.
    fn partition(&self) -> &PartitionAtInstant {
        if self.time_is_not_a_time {
            &PartitionAtInstant::NotATime
        } else if self.a_partition_is_null {
            &PartitionAtInstant::NoValue
        } else {
            &self.partition
        }
    }

    /// Reads one batch of a text time column and the partition values of its rows:
    /// the rows at `instant` count.
    fn read(
        &mut self,
        instant: i128,
        time: &dyn Array,
        partition: &ArrayRef,
    ) -> Result<(), ArrowError> {
        let Some(times) = TextValues::of(time) else {
            return Err(ArrowError::InvalidArgumentError(format!(
                "The stored times to read as instants are {}, not text",
                time.data_type()
            )));
        };
        self.at_instant.clear();
        for row in 0..time.len() {
            let Some(text) = times.value(row) else {
                continue;
            };
            match self.times.of(text) {
                None => self.time_is_not_a_time = true,
                Some(at) if at == instant => {
                    self.at_instant.push(u32::try_from(row).map_err(|_| {
                        ArrowError::InvalidArgumentError(format!(
                            "A batch of {} stored rows is too large to read",
                            time.len()
                        ))
                    })?);
                }
                Some(_) => {}
            }
        }
        if self.at_instant.is_empty() {
            return Ok(());
        }
        let at_instant = arrow::array::UInt32Array::from(std::mem::take(&mut self.at_instant));
        let at_instant = arrow::compute::take(partition.as_ref(), &at_instant, None)?;
        if at_instant.logical_null_count() > 0 {
            self.a_partition_is_null = true;
        }
        self.read_partitions(&at_instant)
    }

    /// Reads the partition values of rows that are all at the instant. A NULL among
    /// them is passed over, as the sorted read of a time column that is not text
    /// passes it over.
    fn read_partitions(&mut self, partition: &ArrayRef) -> Result<(), ArrowError> {
        if matches!(self.partition, PartitionAtInstant::NotATime) {
            return Ok(());
        }
        if let Some(texts) = TextValues::of(partition.as_ref()) {
            for row in 0..partition.len() {
                let Some(text) = texts.value(row) else {
                    continue;
                };
                let Some(instant) = self.partitions.of(text) else {
                    self.partition = PartitionAtInstant::NotATime;
                    return Ok(());
                };
                if !matches!(self.partition, PartitionAtInstant::Instant(lowest) if lowest <= instant)
                {
                    self.partition = PartitionAtInstant::Instant(instant);
                }
            }
            return Ok(());
        }

        let Some(lowest) = lowest_value(partition)? else {
            return Ok(());
        };
        let is_lower = match &self.partition {
            PartitionAtInstant::Lowest(current) => {
                let lower = arrow::compute::kernels::cmp::lt(&lowest, current)?;
                lower.len() == 1 && lower.is_valid(0) && lower.value(0)
            }
            PartitionAtInstant::NoValue
            | PartitionAtInstant::Instant(_)
            | PartitionAtInstant::NotATime => true,
        };
        if is_lower {
            self.partition = PartitionAtInstant::Lowest(lowest);
        }
        Ok(())
    }
}

/// The lowest value of `values` that is not NULL, as one row of it.
fn lowest_value(values: &ArrayRef) -> Result<Option<ArrayRef>, ArrowError> {
    let lowest_first = arrow::compute::SortOptions {
        descending: false,
        nulls_first: false,
    };
    let first = arrow::compute::sort_to_indices(values.as_ref(), Some(lowest_first), Some(1))?;
    let Some(row) = first
        .iter()
        .next()
        .flatten()
        .and_then(|row| usize::try_from(row).ok())
    else {
        return Ok(None);
    };
    Ok(values.is_valid(row).then(|| values.slice(row, 1)))
}

/// Whether `value`, one stored value of `column`, passes `filter`, which reads no
/// other column. A filter that is NULL for the value is not passed.
fn stored_value_passes(
    ctx: &SessionContext,
    filter: Expr,
    column: &str,
    value: &ArrayRef,
) -> Result<bool, DataFusionError> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        column,
        value.data_type().clone(),
        true,
    )]));
    let row = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(value)])?;
    let filter = ctx.create_physical_expr(filter, &DFSchema::try_from(schema)?)?;
    let passes = filter.evaluate(&row)?.into_array(row.num_rows())?;
    let passes = passes.as_boolean_opt().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "The filter on stored column '{column}' is not a boolean"
        ))
    })?;
    Ok(passes.len() == 1 && passes.is_valid(0) && passes.value(0))
}

/// The whole number of units at or below a float unix time, so a high-water mark read
/// from it never passes a stored row. It is negative for a time before 1970, and
/// rounds away from zero there: `-0.5` is in unit `-1`. `None` for a non-finite or
/// out-of-range value.
#[expect(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
fn whole_units_at_or_below(value: f64) -> Option<i128> {
    (value.is_finite() && (i64::MIN as f64..u64::MAX as f64).contains(&value))
        .then(|| value.floor() as i128)
}

/// Read the single temporal value `max_timestamp_df` returned as epoch nanoseconds,
/// whatever unit and timezone the acceleration stores it in.
///
/// `safe: false` reports an out-of-range value as an error rather than a NULL, which the
/// caller would read as "no watermark" and re-append history.
fn temporal_scalar_as_nanos(array: &dyn Array) -> Result<Option<i64>, ArrowError> {
    let nanos = arrow::compute::kernels::cast::cast_with_options(
        array,
        &DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
        &arrow::compute::CastOptions {
            safe: false,
            ..arrow::compute::CastOptions::default()
        },
    )?;

    let nanos = nanos
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or_else(|| {
            ArrowError::CastError(
                "cast to Timestamp(ns) did not yield a nanosecond timestamp".into(),
            )
        })?;

    if nanos.is_empty() || nanos.is_null(0) {
        return Ok(None);
    }

    Ok(Some(nanos.value(0)))
}

fn accelerator_df(
    accelerator: &Arc<dyn TableProvider>,
    ctx: &SessionContext,
) -> Result<DataFrame, DataFusionError> {
    // The purpose behind this logic is:
    // 1. If possible, extract FederatedTableProviderAdaptor from PolyTableProvider and make it the top-level table provider (needed by datafusion-federation)
    // 2. Make sure EnsureSchema is present (either on top-level or under FederatedTableProviderAdaptor)
    let accelerator: Arc<dyn TableProvider> = accelerator_table_provider(accelerator);

    let table_source = Arc::new(DefaultTableSource::new(Arc::clone(&accelerator)));

    // Get the columns so we can add projection to the plan. This
    // converts the plan to federated where the correct dialect is applied
    let schema = accelerator.schema();
    let columns: Vec<Expr> = schema.fields().iter().map(|f| ident(f.name())).collect();

    // Records in the accelerator table are already filtered so we don't need to apply refresh SQL
    let logical_plan = LogicalPlanBuilder::scan(UNNAMED_TABLE, table_source, None)
        .map_err(find_datafusion_root)?
        .project(columns)?
        .build()
        .map_err(find_datafusion_root)?;

    Ok(DataFrame::new(ctx.state(), logical_plan))
}

/// Observe whether the acceleration currently holds any rows.
///
/// A CDC source that cannot prove where an acceleration left off must rebuild it
/// from the source, because a row deleted while the acceleration was away
/// produces no change row and only a re-read removes it. An acceleration holding
/// no rows has nothing that could be stale, which makes emptiness the one thing
/// that settles the question by observation instead of inference — see
/// [`AccelerationContents`].
///
/// Never returns an error: a probe that cannot answer returns
/// [`AccelerationContents::Unknown`], which is never proof of anything. Failing
/// to read the acceleration is grounds for doing the safe, expensive thing, not
/// for skipping it — but which observed state that coincides with depends on the
/// direction the caller reads emptiness in, so callers match on the variant
/// rather than assuming it stands in for one. See [`AccelerationContents`].
///
/// Called once per dataset while the accelerated table is being registered,
/// before its changes stream starts, so the answer cannot be raced by the CDC
/// writer — which is the only writer on this path.
pub async fn probe_acceleration_contents(
    accelerator: &Arc<dyn TableProvider>,
    dataset_name: &TableReference,
) -> AccelerationContents {
    // A bare context is enough: the scan never leaves the accelerator, so none of
    // the source-federation wiring a refresh needs applies. `accelerator_df`
    // still normalizes the provider chain, and a `FederatedTableProviderAdaptor`
    // left un-federated scans its inner provider directly.
    let ctx = util::session_state::session_context();
    let batches = async {
        accelerator_df(accelerator, &ctx)
            .and_then(|df| df.limit(0, Some(1)))?
            .collect()
            .await
    }
    .await
    .map_err(find_datafusion_root);

    match batches {
        Ok(batches) => {
            if batches.iter().any(|batch| batch.num_rows() > 0) {
                AccelerationContents::NonEmpty
            } else {
                AccelerationContents::Empty
            }
        }
        Err(e) => {
            // Debug, not warn: the conservative fallback is the same work the
            // caller would have done anyway, so this costs time, not correctness.
            //
            // "Conservative" is direction-dependent, and `Unknown` answers toward
            // the rebuild in both: a caller reading emptiness as licence to skip
            // work treats this as populated, and one reading it as evidence of a
            // gap treats it as possibly empty. See `AccelerationContents`.
            // States the probe's own result, not an outcome: this is the generic
            // entry point for every CDC connector, several of which do not consult
            // the answer at all, and even PostgreSQL may load the dataset through
            // a snapshot instead — so what the unread result actually costs is the
            // connector's to decide and to report.
            tracing::debug!(
                "Dataset {dataset_name}: could not read the acceleration to check whether it holds any rows, so it is treated as unproven: {e}"
            );
            AccelerationContents::Unknown
        }
    }
}

pub fn accelerator_table_provider(accelerator: &Arc<dyn TableProvider>) -> Arc<dyn TableProvider> {
    match spice_table::find_layer::<PolyTableProvider>(
        accelerator.as_ref(),
        spice_table::LayerWalk::Write,
    ) {
        Some(poly) => match poly
            .get_federated_table_provider()
            .downcast_ref::<FederatedTableProviderAdaptor>()
        {
            Some(FederatedTableProviderAdaptor {
                source,
                table_provider: Some(table_provider),
            }) => Arc::new(FederatedTableProviderAdaptor::new_with_provider(
                Arc::clone(source),
                Arc::new(EnsureSchema::new(Arc::clone(table_provider))),
            )) as Arc<dyn TableProvider>,
            None
            | Some(FederatedTableProviderAdaptor {
                source: _,
                table_provider: None,
            }) => Arc::new(EnsureSchema::new(
                Arc::new(poly.clone()).into_table() as Arc<dyn TableProvider>
            )),
        },
        None => Arc::new(EnsureSchema::new(Arc::clone(accelerator))),
    }
}

fn include_source_to_table_name(name: &TableReference, source: Option<&str>) -> String {
    match source {
        Some(source) => format!("{name} ({source})"),
        None => name.to_string(),
    }
}

/// Encoding a column whose data type does not match the filter schema field panics
/// (e.g. a source type widening between the accelerated rows and the incoming update);
/// surface it as a proper refresh error instead.
fn ensure_dedup_column_type(
    name: &str,
    expected: &DataType,
    actual: &DataType,
) -> super::Result<()> {
    if expected == actual {
        return Ok(());
    }
    Err(ArrowError::SchemaError(format!(
        "column `{name}` type mismatch during append de-duplication: the update stream has \
         `{expected}` but the rows being compared hold `{actual}`; this typically follows a \
         source schema type change - restart Spice so the acceleration schema is re-evaluated \
         (see `on_schema_change`)"
    )))
    .context(super::FailedToFilterUpdatesSnafu)
}

/// Subtracts the rows already held by the accelerator from an incoming append batch.
///
/// The subtraction is a **multiset** (bag) subtraction, not a set subtraction: each existing
/// row cancels at most one incoming row. An append-mode table has bag semantics unless a key
/// says otherwise, so a source that legitimately grows to hold the same row twice while the
/// accelerator holds it once must keep the second copy. Testing membership without consuming
/// the match would instead impose cross-refresh `DISTINCT` and silently drop that copy.
///
/// `used` carries that consumption across calls - one flag per row of each batch in
/// `existing_records`, in the same order. The caller owns it because a single overlap window
/// arrives as many batches, and a window's existing row must not cancel one incoming row per
/// batch. Callers that subtract a single batch pass a freshly zeroed set.
///
/// Post-evolution duplicate window: after a widening schema evolution adds a column,
/// stored rows are NULL-backfilled while the source re-emits them with real values in
/// the new column - those rows compare unequal here and are appended once more for
/// the overlap window. This is a documented one-time effect, not a defect.
#[cfg(test)]
fn filter_records(
    update_data: &RecordBatch,
    existing_records: &[RecordBatch],
    filter_schema: &SchemaRef,
    used: &mut [Vec<bool>],
) -> super::Result<RecordBatch> {
    let predicates = OverlapIndex::try_new(existing_records, filter_schema)?.predicates(
        update_data,
        filter_schema,
        used,
    )?;

    filter_record_batch(update_data, &predicates.into()).context(super::FailedToFilterUpdatesSnafu)
}

/// The columns computed from another column of `schema`, such as its embeddings.
fn computed_columns(schema: &Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .filter_map(|field| schema_meta_get_computed_columns(schema, field.name()))
        .flatten()
        .map(|field| field.name().clone())
        .collect()
}

/// Produces the rows in `update_data` that are absent from `existing_records`, while consuming
/// each matching existing row at most once across the append overlap stream, by comparing
/// every incoming row with every existing row. [`OverlapIndex`] computes the same result;
/// this is the oracle its differential test compares it with.
#[cfg(test)]
fn dedup_predicates(
    update_data: &RecordBatch,
    existing_records: &[RecordBatch],
    filter_schema: &SchemaRef,
    used: &mut [Vec<bool>],
) -> super::Result<Vec<bool>> {
    use arrow::array::{StructArray, make_comparator};
    use std::cmp::Ordering;

    let mut predicates = vec![];
    let mut comparators = vec![];

    let update_struct_array = StructArray::from(
        filter_schema
            .fields()
            .iter()
            .map(|field| {
                let column_idx = update_data
                    .schema()
                    .index_of(field.name())
                    .context(super::FailedToFilterUpdatesSnafu)?;
                let column = update_data.column(column_idx);
                ensure_dedup_column_type(field.name(), field.data_type(), column.data_type())?;
                Ok((Arc::clone(field), Arc::clone(column)))
            })
            .collect::<Result<Vec<_>, super::Error>>()?,
    );

    for existing in existing_records {
        let existing_struct_array = StructArray::from(
            filter_schema
                .fields()
                .iter()
                .map(|field| {
                    let column_idx = existing
                        .schema()
                        .index_of(field.name())
                        .context(super::FailedToFilterUpdatesSnafu)?;
                    let column = existing.column(column_idx);
                    ensure_dedup_column_type(field.name(), field.data_type(), column.data_type())?;
                    Ok((Arc::clone(field), Arc::clone(column)))
                })
                .collect::<Result<Vec<_>, super::Error>>()?,
        );

        comparators.push((
            existing.num_rows(),
            make_comparator(
                &update_struct_array,
                &existing_struct_array,
                arrow::compute::SortOptions::default(),
            )
            .context(super::FailedToFilterUpdatesSnafu)?,
        ));
    }

    ensure_claim_flags(comparators.iter().map(|(rows, _)| *rows), used)?;

    for i in 0..update_data.num_rows() {
        let mut not_matched = true;
        // An existing row cancels at most one incoming row: the first still-unused match
        // claims it. Whole-row equality makes all matches interchangeable, so which one is
        // claimed cannot change how many rows survive.
        'existing: for ((_, compare), used_rows) in comparators.iter().zip(used.iter_mut()) {
            for (j, used_row) in used_rows.iter_mut().enumerate() {
                if !*used_row && compare(i, j) == Ordering::Equal {
                    *used_row = true;
                    not_matched = false;
                    break 'existing;
                }
            }
        }

        predicates.push(not_matched);
    }

    Ok(predicates)
}

/// The columns of `batch` that the de-duplication compares, in `filter_schema` order,
/// each checked to hold the type the update stream was normalized to.
fn dedup_columns(batch: &RecordBatch, filter_schema: &SchemaRef) -> super::Result<Vec<ArrayRef>> {
    filter_schema
        .fields()
        .iter()
        .map(|field| {
            let column_idx = batch
                .schema()
                .index_of(field.name())
                .context(super::FailedToFilterUpdatesSnafu)?;
            let column = batch.column(column_idx);
            ensure_dedup_column_type(field.name(), field.data_type(), column.data_type())?;
            Ok(Arc::clone(column))
        })
        .collect()
}

/// Checks that `used` holds one claim flag per stored row, batch by batch. The caller
/// builds it from the same batches, so a mismatch is a bug here rather than bad input -
/// but it must not be a silent one: too few sets would skip stored batches and
/// under-subtract, and a set longer than its batch would index a row it does not have.
fn ensure_claim_flags(
    stored_rows: impl Iterator<Item = usize> + Clone,
    used: &[Vec<bool>],
) -> super::Result<()> {
    if stored_rows.clone().count() == used.len()
        && stored_rows
            .clone()
            .zip(used)
            .all(|(rows, flags)| rows == flags.len())
    {
        return Ok(());
    }
    Err(ArrowError::ComputeError(format!(
        "append de-duplication state does not describe the rows being compared: \
         {} existing batches holding {} rows, against {} sets of {} claim flags",
        stored_rows.clone().count(),
        stored_rows.sum::<usize>(),
        used.len(),
        used.iter().map(Vec::len).sum::<usize>(),
    )))
    .context(super::FailedToFilterUpdatesSnafu)
}

/// The stored rows of an append's overlap window, indexed so that an incoming row is
/// compared only with the stored rows that encode the same, rather than with every one.
///
/// Each row is encoded with one [`RowConverter`]: two rows encode to equal bytes exactly
/// when they are equal as whole rows, with nulls equal to nulls and floats compared by
/// their total order. The stored rows are grouped by the hash of their encoding, which
/// turns the subtraction from one comparison per (incoming, stored) pair - it never
/// finished for a 600k-row load against 600k stored rows (#15329) - into one hash lookup
/// per incoming row.
///
/// The subtraction is a **multiset** (bag) subtraction: each stored row cancels at most
/// one incoming row, across every batch of the update stream, recorded in the caller's
/// `used` flags. Within a group the stored rows stay in stored order, and an incoming
/// row claims the first unclaimed one that encodes equal.
struct OverlapIndex {
    converter: RowConverter,
    hasher: RandomState,
    /// The encoded rows of each stored batch, in `existing_records` order.
    rows: Vec<Rows>,
    /// Every stored row as (batch, row), grouped by encoding hash, in stored order
    /// within each group.
    positions: Vec<(usize, usize)>,
    groups: HashMap<u64, OverlapGroup>,
}

/// One hash's run of `OverlapIndex::positions`.
struct OverlapGroup {
    /// Every position of the group before this one has been claimed, so a run of
    /// identical rows is not rescanned from the start for each incoming copy.
    first_unclaimed: usize,
    end: usize,
}

impl OverlapIndex {
    fn try_new(existing_records: &[RecordBatch], filter_schema: &SchemaRef) -> super::Result<Self> {
        let fields: Vec<SortField> = filter_schema
            .fields()
            .iter()
            .map(|field| SortField::new(field.data_type().clone()))
            .collect();
        let converter = RowConverter::new(fields).context(super::FailedToFilterUpdatesSnafu)?;
        let hasher = RandomState::new();
        let total_rows = existing_records.iter().map(RecordBatch::num_rows).sum();
        let mut rows = Vec::with_capacity(existing_records.len());
        let mut by_hash: Vec<(u64, usize, usize)> = Vec::with_capacity(total_rows);
        for (batch_idx, existing) in existing_records.iter().enumerate() {
            let encoded = converter
                .convert_columns(&dedup_columns(existing, filter_schema)?)
                .context(super::FailedToFilterUpdatesSnafu)?;
            by_hash.extend(
                (0..encoded.num_rows())
                    .map(|row_idx| (hasher.hash_one(encoded.row(row_idx)), batch_idx, row_idx)),
            );
            rows.push(encoded);
        }
        // A stable sort, so each group keeps its rows in stored order.
        by_hash.sort_by_key(|&(hash, _, _)| hash);

        let mut groups: HashMap<u64, OverlapGroup> = HashMap::new();
        for (idx, &(hash, _, _)) in by_hash.iter().enumerate() {
            groups
                .entry(hash)
                .and_modify(|group| group.end = idx + 1)
                .or_insert(OverlapGroup {
                    first_unclaimed: idx,
                    end: idx + 1,
                });
        }
        let positions = by_hash
            .into_iter()
            .map(|(_, batch_idx, row_idx)| (batch_idx, row_idx))
            .collect();
        Ok(Self {
            converter,
            hasher,
            rows,
            positions,
            groups,
        })
    }

    /// The incoming rows of `update_data` to keep: `false` for each one a still-unclaimed
    /// stored row cancels, which that row's flag in `used` then records as claimed.
    fn predicates(
        &mut self,
        update_data: &RecordBatch,
        filter_schema: &SchemaRef,
        used: &mut [Vec<bool>],
    ) -> super::Result<Vec<bool>> {
        ensure_claim_flags(self.rows.iter().map(Rows::num_rows), used)?;
        let incoming = self
            .converter
            .convert_columns(&dedup_columns(update_data, filter_schema)?)
            .context(super::FailedToFilterUpdatesSnafu)?;
        let mut predicates = Vec::with_capacity(incoming.num_rows());
        for row in &incoming {
            let claimed = self
                .groups
                .get_mut(&self.hasher.hash_one(row))
                .and_then(|group| {
                    while group.first_unclaimed < group.end {
                        let (batch_idx, row_idx) = self.positions[group.first_unclaimed];
                        if !used[batch_idx][row_idx] {
                            break;
                        }
                        group.first_unclaimed += 1;
                    }
                    self.positions[group.first_unclaimed..group.end]
                        .iter()
                        .copied()
                        .find(|&(batch_idx, row_idx)| {
                            !used[batch_idx][row_idx] && self.rows[batch_idx].row(row_idx) == row
                        })
                });
            if let Some((batch_idx, row_idx)) = claimed {
                used[batch_idx][row_idx] = true;
            }
            predicates.push(claimed.is_none());
        }
        Ok(predicates)
    }
}

pub(crate) fn retry_from_df_error(error: DataFusionError) -> RetryError<super::Error> {
    // A refresh the dataset's configuration refused (e.g. a `time_column` value that
    // cannot be read while ordering versions by time) carries its own complete cause.
    if let Some(message) = latest_by_time::not_applied_message(&error) {
        return RetryError::permanent(super::Error::RefreshNotApplied { message });
    }
    // Data a connector refused as a compression bomb would expand as far again, and a
    // query over the request bound would be refused again, so neither is asked for again,
    // however the scan marked the failure. Nor is an embedding model that returned
    // vectors of the wrong size, which it would return again.
    if data_components::refusal::is_compression_refusal(&error)
        || data_components::refusal::is_request_bound_refusal(&error)
        || runtime_search::embeddings::is_wrong_dimensions(&error)
    {
        return RetryError::permanent(super::Error::FailedToRefreshDataset {
            source: find_datafusion_root(error),
        });
    }
    if is_retriable_error(&error) || is_object_generation_changed_error(&error) {
        return RetryError::transient(super::Error::UnableToGetDataFromConnector {
            source: find_datafusion_root(error),
        });
    }
    RetryError::permanent(super::Error::FailedToRefreshDataset {
        source: find_datafusion_root(error),
    })
}

fn emit_refresh_errors(label_sets: Vec<Vec<KeyValue>>, reason: &'static str) {
    for mut label_set in label_sets {
        label_set.push(KeyValue::new(metrics::REFRESH_ERROR_REASON, reason));
        metrics::REFRESH_ERRORS.add(1, &label_set);
    }
}

/// One Prometheus registry + meter provider for this crate's tests.
///
/// Every `runtime_metrics` meter (`REFRESH_ERRORS`, `dataset_load_state`, …) is
/// a `LazyLock` over `global::meter`, which binds to whichever provider is
/// installed when it is first built and never rebinds. Under `cargo test` all
/// tests share one process, so a test that records a metric before any test
/// has installed this registry binds the instrument to the no-op default
/// provider, and every test that scrapes reads nothing. [`install_test_meter_provider`]
/// installs it before `main`, so no test can record first.
#[cfg(test)]
pub(crate) fn test_prometheus_registry() -> &'static prometheus::Registry {
    static REGISTRY: std::sync::OnceLock<prometheus::Registry> = std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| {
        let registry = prometheus::Registry::new();
        let prometheus_exporter = opentelemetry_prometheus::exporter()
            .with_registry(registry.clone())
            .without_scope_info()
            .without_units()
            .without_counter_suffixes()
            .without_target_info()
            .build()
            .expect("to build prometheus exporter");
        let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_resource(opentelemetry_sdk::Resource::builder().build())
            .with_reader(prometheus_exporter)
            .build();
        opentelemetry::global::set_meter_provider(provider);
        registry
    })
}

// SAFETY: runs before `main`. It only allocates, initializes the registry's
// `OnceLock`, and stores the provider in the `opentelemetry` global; it spawns
// no thread and depends on no other life-before-main initialization.
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn install_test_meter_provider() {
    test_prometheus_registry();
}

/// The error that ended a refresh retry loop, if the refresh itself failed.
///
/// A recovered retry (`Ok`) and a shutdown abort are not refresh failures.
/// Used for the user-facing error log. Metric increments use
/// [`attempt_refresh_error`] and [`terminal_generation_change_refresh_error`].
#[must_use]
fn terminal_refresh_error<T>(result: &super::Result<T>, shutdown: bool) -> Option<&super::Error> {
    if shutdown {
        return None;
    }
    result.as_ref().err()
}

/// Failed attempts that are not a generation-change increment immediately so a
/// persistent connector error stays visible while retries continue (`refresh_retry_max_attempts`
/// defaults to unlimited). Generation-change waits for the terminal outcome.
fn attempt_refresh_error(error: &RetryError<super::Error>) -> Option<&super::Error> {
    let inner = inner_err_from_retry_ref(error);
    if refresh_error_reason(inner) == metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED {
        None
    } else {
        Some(inner)
    }
}

/// An exhausted generation-change after the retry loop. A recovered 412 is
/// `Ok` and is not counted; a non-generation terminal was already counted
/// per attempt.
fn terminal_generation_change_refresh_error<T>(
    result: &super::Result<T>,
    shutdown: bool,
) -> Option<&super::Error> {
    let error = terminal_refresh_error(result, shutdown)?;
    if refresh_error_reason(error) == metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED {
        Some(error)
    } else {
        None
    }
}

/// `dataset_acceleration_refresh_errors{reason=...}` for the error that ended a refresh.
///
/// A snapshot poll's own errors name their reason. Otherwise generation-change is
/// checked first so a 412 wrapped in a Parquet fetch error is still filterable, not
/// classified as decoder corruption.
#[must_use]
pub fn refresh_error_reason(error: &super::Error) -> &'static str {
    match error {
        super::Error::SnapshotNotPublished { .. } => {
            metrics::REFRESH_ERROR_REASON_SNAPSHOT_NOT_FOUND
        }
        super::Error::SnapshotOlderThanLoaded { .. } => {
            metrics::REFRESH_ERROR_REASON_SNAPSHOT_OLDER_THAN_LOADED
        }
        super::Error::SnapshotDownloadFailed { .. } => {
            metrics::REFRESH_ERROR_REASON_SNAPSHOT_DOWNLOAD_FAILED
        }
        _ if error_chain_matches(error, looks_like_generation_change) => {
            metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED
        }
        _ if error_chain_matches(error, looks_like_parquet_decode) => {
            metrics::REFRESH_ERROR_REASON_PARQUET_DECODE
        }
        _ => metrics::REFRESH_ERROR_REASON_OTHER,
    }
}

/// Classify a refresh/scan error message the same way the metric does.
///
/// Used by the listing-table overwrite integration test to assert the
/// filterable label against the real error text.
#[must_use]
pub fn refresh_error_reason_from_message(message: &str) -> &'static str {
    if looks_like_generation_change(message) {
        metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED
    } else if looks_like_parquet_decode(message) {
        metrics::REFRESH_ERROR_REASON_PARQUET_DECODE
    } else {
        metrics::REFRESH_ERROR_REASON_OTHER
    }
}

/// A listed object was replaced while the scan still held the old generation.
///
/// Pinning turns that into a store precondition failure (`412` / `If-Match`)
/// rather than a decoder error. Relisting and re-planning is the recovery.
fn is_object_generation_changed_error(error: &DataFusionError) -> bool {
    error_chain_matches(error, looks_like_generation_change)
}

fn looks_like_generation_change(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    // object_store::Error::Precondition displays as "Request precondition
    // failure for path …". "412 Precondition Failed" also appears on unrelated
    // HTTP 412s, including GraphQL `HTTP 412 Precondition Failed: …` wrapped as
    // `DataFusionError::Execution`.
    lower.contains("request precondition failure")
}

fn looks_like_parquet_decode(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    // `snappy:` is the codec prefix on `snappy: corrupt input`. A bare
    // "snappy" also matches object keys like `snappy/archive/data.parquet`.
    // A bare "corrupt input" is any decompressor (CSV, gzip, …), so it is
    // not a Parquet label. Generic I/O (`unexpected eof`, `failed to fill
    // whole buffer`, `eof:`) also appears on connector disconnects, so
    // those need Parquet context.
    lower.contains("snappy:")
        || lower.contains("corrupt footer")
        || lower.contains("invalid page header")
        || lower.contains("parquet argument error")
        || lower.contains("range length must match")
        || lower.contains("does not match length")
        || (lower.contains("parquet")
            && (lower.contains("failed to fill whole buffer")
                || lower.contains("unexpected eof")
                || lower.contains("eof:")))
}

fn error_chain_matches(error: &dyn std::error::Error, predicate: fn(&str) -> bool) -> bool {
    let mut current: Option<&dyn std::error::Error> = Some(error);
    while let Some(err) = current {
        if predicate(&err.to_string()) {
            return true;
        }
        current = err.source();
    }
    false
}

pub(crate) fn inner_err_from_retry_ref(error: &RetryError<super::Error>) -> &super::Error {
    match error {
        RetryError::Permanent(inner_err) | RetryError::Transient { err: inner_err, .. } => {
            inner_err
        }
    }
}

/// Check if an error message indicates an S3 Express One Zone upload speed error.
///
/// S3 Express One Zone (directory buckets) returns `ClientUploadSpeedTooSlow` when
/// the client's upload speed is below the minimum threshold. This typically occurs
/// when uploading from outside AWS or over slow network connections.
///
/// This function is extracted to enable unit testing of the detection logic.
fn is_s3_express_upload_speed_error(error_message: &str) -> bool {
    error_message.contains("ClientUploadSpeedTooSlow")
}

fn is_insert_schema_mismatch_error(error_message: &str) -> bool {
    error_message.contains("Inserting query must have the same schema length as the table")
        || error_message.contains("Inserting query must have same schema length as the table")
}

fn schema_evolution_mismatch_refresh_message(
    component_type: &str,
    table_name: &str,
    error: &super::Error,
) -> Option<String> {
    let (super::Error::FailedToWriteData { source }
    | super::Error::FailedToRefreshDataset { source }) = error
    else {
        return None;
    };

    if !is_insert_schema_mismatch_error(&source.to_string()) {
        return None;
    }

    Some(format!(
        "Failed to load data for {component_type} {table_name}: schema mismatch between the existing accelerated table and current source schema ({source}). If this is a widening change (new nullable columns, lossless type widening, or relaxed nullability), set `on_schema_change: sync_all_columns` (or `append_new_columns` for additive-only changes) and restart Spice to evolve it. Otherwise, delete the existing acceleration data and restart Spice to rebuild it with the updated schema."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The stored rows an append refresh of `task` compares with: from the high-water
    /// mark it reads out of the acceleration, as the refresh derives it.
    async fn high_water_mark(task: &RefreshTask, refresh: &Refresh) -> StoredRowsFrom {
        StoredRowsFrom::from_mark(
            task.timestamp_nanos_for_append_query(refresh)
                .await
                .expect("the high-water mark is read"),
        )
    }
    use crate::federated::FederatedTable;
    use arrow::array::{
        ArrayRef, Date32Array, Date64Array, Float16Array, Float32Array, Float64Array, Int32Array,
        Int64Array, LargeStringArray, StringArray, StringViewArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt32Array,
        UInt64Array,
    };
    use arrow::datatypes::{ArrowPrimitiveType, TimeUnit};
    use arrow_schema::{DataType, Field, Schema};
    use data_components::MetadataEnrichedTableProvider;
    use data_components::arrow::write::MemTable;
    use datafusion::catalog::Session;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::SendableRecordBatchStream;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::memory::MemoryStream;
    use datafusion::prelude::SessionContext;
    use opentelemetry::KeyValue;
    use prometheus::proto::MetricType;
    use runtime_acceleration::dataupdate::{DataUpdatePublisher, StreamingDataUpdate, UpdateType};
    use runtime_metrics::acceleration as metrics;
    use spice_table::IndexLayer;
    use std::sync::Arc;
    use std::time::Duration;
    use util::fibonacci_backoff::FibonacciBackoffBuilder;
    use util::{RetryError, retry};

    #[derive(Debug)]
    struct TestRefreshIndex;

    #[async_trait::async_trait]
    impl spice_table::Index for TestRefreshIndex {
        fn name(&self) -> &'static str {
            "test_refresh_index"
        }

        fn required_columns(&self) -> Vec<String> {
            vec!["id".to_string()]
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    #[test]
    fn table_provider_with_existing_metadata_preserves_indexed_provider() {
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int64, false)
                    .with_metadata([("field_meta".to_string(), "field_value".to_string())].into()),
            ],
            [("table_meta".to_string(), "table_value".to_string())].into(),
        ));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64]))],
        )
        .expect("record batch should be created");
        let mem_table: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                .expect("mem table should be created"),
        );
        let index: Arc<dyn spice_table::Index + Send + Sync> = Arc::new(TestRefreshIndex);
        let indexed_provider: Arc<dyn TableProvider> = SpiceTable::over(
            Arc::new(IndexLayer::with_indexes(vec![Arc::clone(&index)])),
            mem_table,
        );

        let wrapped = table_provider_with_existing_metadata(indexed_provider);
        let index_node = spice_table::nodes(wrapped.as_ref(), LayerWalk::Index)
            .find(|node| node.layer_as::<IndexLayer>().is_some())
            .expect("the index layer should remain the outermost layer");
        assert_eq!(index_node.indexes().len(), 1);
        assert!(
            spice_table::find_layer::<MetadataEnrichedTableProvider>(
                index_node.below().as_ref(),
                LayerWalk::Read
            )
            .is_some(),
            "enrichment should sit below the index layer"
        );

        let wrapped_schema = wrapped.schema();
        assert_eq!(
            wrapped_schema
                .metadata()
                .get("table_meta")
                .map(String::as_str),
            Some("table_value")
        );
        let id_field = wrapped_schema
            .field_with_name("id")
            .expect("id field should exist");
        assert_eq!(
            id_field.metadata().get("field_meta").map(String::as_str),
            Some("field_value")
        );
    }

    fn indexed_mem_table() -> Arc<dyn TableProvider> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64]))],
        )
        .expect("record batch should be created");
        let mem_table: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        );
        SpiceTable::over(
            Arc::new(IndexLayer::with_indexes(vec![Arc::new(TestRefreshIndex)])),
            mem_table,
        )
    }

    /// An index nested under a metadata-enrichment layer must still receive
    /// write lifecycle hooks: a walk that stops at the enrichment layer
    /// silently drops the index writes for the whole refresh.
    #[test]
    fn collect_indexes_finds_indexes_under_metadata_enrichment() {
        let enriched: Arc<dyn TableProvider> = data_components::metadata_enriched_table_provider(
            indexed_mem_table(),
            std::collections::HashMap::from([("table_meta".to_string(), "value".to_string())]),
            data_components::FieldMetadata::new(),
        );

        assert_eq!(
            collect_indexes_from_provider(&enriched).len(),
            1,
            "an index below a metadata-enrichment layer must be collected"
        );
    }

    /// Same requirement for a vector-scan layer above the indexed provider.
    #[test]
    fn collect_indexes_finds_indexes_under_vector_scan() {
        let plan = datafusion::logical_expr::LogicalPlanBuilder::empty(false)
            .build()
            .expect("empty logical plan should build");
        let vector_scan: Arc<dyn TableProvider> =
            Arc::new(search::index::VectorScanTableProvider {
                table_provider: indexed_mem_table(),
                primary_key: vec![],
                index_list_plans: vec![Arc::new(plan)],
            })
            .into_table();

        assert_eq!(
            collect_indexes_from_provider(&vector_scan).len(),
            1,
            "an index below a VectorScanTableProvider layer must be collected"
        );
    }

    #[test]
    fn test_data_load_tracing_tracks_bytes_and_rows() {
        let dataset = TableReference::bare("test_dataset");
        let mut tracing = DataLoadTracing::new(&dataset);

        // Create a test batch
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));
        let array = Int32Array::from(vec![1, 2, 3, 4, 5]);
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(array)]).expect("Failed to create batch");

        let batch_size = slice_memory_size(&batch);
        let num_rows = batch.num_rows();

        // Process the batch
        tracing.on_new_batch_received(&batch);

        // Verify state
        assert_eq!(tracing.num_records_received, num_rows);
        assert_eq!(tracing.bytes_received, batch_size);
        assert!(tracing.bytes_received > 0);
    }

    /// Byte accounting must scale with the rows in each batch.
    ///
    /// Read paths that decode a large chunk and then emit zero-copy slices of
    /// it give the refresh a sequence of batches that all share one set of
    /// buffers. A whole-buffer measurement counts the parent buffers once per
    /// slice, so the reported bytes grow with the slice count while the rows
    /// stay correct.
    #[test]
    fn test_data_load_tracing_does_not_inflate_sliced_batches() {
        let rows = 4096;
        let slice_rows = 32;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "col1",
            DataType::Int32,
            false,
        )]));
        let array = Int32Array::from(
            (0..rows)
                .map(|i| i32::try_from(i).unwrap_or(i32::MAX))
                .collect::<Vec<_>>(),
        );
        let parent = RecordBatch::try_new(schema, vec![Arc::new(array)])
            .expect("Failed to create parent batch");
        let parent_bytes = slice_memory_size(&parent);

        let dataset = TableReference::bare("test_dataset");
        let mut tracing = DataLoadTracing::new(&dataset);
        for i in 0..rows / slice_rows {
            tracing.on_new_batch_received(&parent.slice(i * slice_rows, slice_rows));
        }

        assert_eq!(tracing.num_records_received, rows);
        assert!(
            tracing.bytes_received <= parent_bytes * 2,
            "reported {} bytes for the {parent_bytes} bytes the slices cover",
            tracing.bytes_received
        );
    }

    #[test]
    fn test_is_s3_express_upload_speed_error() {
        // Should detect ClientUploadSpeedTooSlow error
        assert!(is_s3_express_upload_speed_error(
            "Error: ClientUploadSpeedTooSlow: Upload speed is below minimum threshold"
        ));
        // Should detect when error is part of a larger message
        assert!(is_s3_express_upload_speed_error(
            "Failed to upload: S3 returned ClientUploadSpeedTooSlow for bucket mybucket--usw2-az1--x-s3"
        ));

        // Should not match unrelated errors
        assert!(!is_s3_express_upload_speed_error("Connection timeout"));
        assert!(!is_s3_express_upload_speed_error("Access denied"));
        assert!(!is_s3_express_upload_speed_error("NoSuchBucket"));

        // Should not match partial error names
        assert!(!is_s3_express_upload_speed_error("ClientUpload"));
        assert!(!is_s3_express_upload_speed_error("SpeedTooSlow"));
    }

    /// A refresh does not ask again for data a connector refused as a compression bomb,
    /// even when the scan marked the failure retriable.
    #[test]
    fn a_compression_refusal_is_a_permanent_refresh_error() {
        let refusal = http_body_limit::Error::CompressionRatio {
            codec: http_body_limit::Codec::Gzip,
            input: http_body_limit::Input::Response,
            decoded: 67_200_000,
            received: 33_600,
        };
        let typed = http_body_limit::CompressionRefusal::new("refused".to_string(), &refusal)
            .expect("a compression refusal");
        let marked =
            datafusion_table_providers::util::retriable_error::check_and_mark_retriable_error(
                DataFusionError::External(Box::new(typed)),
            );
        assert!(is_retriable_error(&marked), "the scan marks it retriable");
        assert!(
            matches!(retry_from_df_error(marked), RetryError::Permanent(_)),
            "a compression refusal is not asked for again"
        );

        let bound =
            datafusion_table_providers::util::retriable_error::check_and_mark_retriable_error(
                DataFusionError::External(Box::new(
                    data_components::http::provider::Error::TooManyRequests {
                        message: "too many requests".to_string(),
                    },
                )),
            );
        assert!(
            matches!(retry_from_df_error(bound), RetryError::Permanent(_)),
            "a query over the request bound is not asked for again"
        );
    }

    #[tokio::test]
    async fn changed_data_file_is_a_permanent_refresh_error() {
        use object_store::{GetOptions, ObjectStoreExt, memory::InMemory, path::Path};

        let store = Arc::new(InMemory::new());
        let file = Path::from("data/orders/a.vortex");
        let tag = store
            .put(&file, "old".into())
            .await
            .expect("write")
            .e_tag
            .expect("written ETag");
        store.put(&file, "new".into()).await.expect("replace");
        let storage = cayenne::dataset_storage::DatasetStorage::new(
            "orders",
            "s3://bucket/data/orders",
            "0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000",
            store,
            cayenne::catalog::DataWriteGate::closed(),
        )
        .expect("dataset storage");
        let error = storage
            .store()
            .get_opts(&file, GetOptions::new().with_if_match(Some(tag)))
            .await
            .expect_err("refuse changed file");
        assert!(
            error.to_string().contains("changed after Spice wrote it"),
            "{error}"
        );
        let classified = retry_from_df_error(DataFusionError::External(Box::new(error)));
        assert!(
            matches!(classified, RetryError::Permanent(_)),
            "{classified:?}"
        );
    }

    #[test]
    fn object_generation_change_is_a_transient_refresh_error() {
        let precondition = DataFusionError::External(Box::new(std::io::Error::other(
            "Request precondition failure for path listing/data.parquet: 412 Precondition Failed",
        )));
        assert!(is_object_generation_changed_error(&precondition));
        let classified = retry_from_df_error(precondition);
        assert!(
            matches!(&classified, RetryError::Transient { .. }),
            "a replaced object must re-list, not fail the refresh"
        );
        assert_eq!(
            refresh_error_reason(inner_err_from_retry_ref(&classified)),
            metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED
        );

        let path_digits = DataFusionError::External(Box::new(std::io::Error::other(
            "Object at path listing/archive/412/data.parquet: AccessDenied",
        )));
        assert!(
            !is_object_generation_changed_error(&path_digits),
            "a 412 in the object key is not a generation change"
        );
        let classified = retry_from_df_error(path_digits);
        assert!(
            matches!(&classified, RetryError::Permanent(_)),
            "AccessDenied must stay permanent even when the key contains 412"
        );

        let plan = DataFusionError::Plan("column not found".to_string());
        assert!(!is_object_generation_changed_error(&plan));
        let classified = retry_from_df_error(plan);
        assert!(
            matches!(&classified, RetryError::Permanent(_)),
            "a planning error stays permanent"
        );
        assert_eq!(
            refresh_error_reason(inner_err_from_retry_ref(&classified)),
            metrics::REFRESH_ERROR_REASON_OTHER
        );

        let connector_precondition = DataFusionError::Plan(
            "connector precondition is not satisfied: primary key is missing".to_string(),
        );
        assert!(
            !is_object_generation_changed_error(&connector_precondition),
            "a planner 'precondition' is not an object replacement"
        );
        let classified = retry_from_df_error(connector_precondition);
        assert!(
            matches!(&classified, RetryError::Permanent(_)),
            "a planner precondition must stay permanent"
        );

        let sql_precondition = DataFusionError::Execution(
            "SQL precondition failed before scanning any object".to_string(),
        );
        assert!(
            !is_object_generation_changed_error(&sql_precondition),
            "an execution 'precondition' is not an object replacement"
        );
        let classified = retry_from_df_error(sql_precondition);
        assert!(
            matches!(&classified, RetryError::Permanent(_)),
            "an execution precondition must stay permanent"
        );

        let if_match_path = DataFusionError::External(Box::new(std::io::Error::other(
            "Object at path listing/if-match/data.parquet: AccessDenied",
        )));
        assert!(
            !is_object_generation_changed_error(&if_match_path),
            "If-Match in the object key is not a generation change"
        );
        let classified = retry_from_df_error(if_match_path);
        assert!(
            matches!(&classified, RetryError::Permanent(_)),
            "AccessDenied must stay permanent even when the key contains if-match"
        );
        assert_eq!(
            refresh_error_reason(inner_err_from_retry_ref(&classified)),
            metrics::REFRESH_ERROR_REASON_OTHER
        );

        // GraphQL formats HTTP 412 as `HTTP {status}: {message}` and wraps it
        // as `DataFusionError::Execution`. That is not an object-store
        // generation pin (`Request precondition failure for path …`).
        let graphql_412 = DataFusionError::Execution(
            "HTTP 412 Precondition Failed: resource version conflict".to_string(),
        );
        assert!(
            !is_object_generation_changed_error(&graphql_412),
            "an unrelated HTTP 412 must not be a listing-table generation change"
        );
        let classified = retry_from_df_error(graphql_412);
        assert!(
            matches!(&classified, RetryError::Permanent(_)),
            "GraphQL HTTP 412 must not become a transient generation-change retry"
        );
        assert_eq!(
            refresh_error_reason(inner_err_from_retry_ref(&classified)),
            metrics::REFRESH_ERROR_REASON_OTHER
        );
        assert_eq!(
            refresh_error_reason_from_message(
                "HTTP 412 Precondition Failed: resource version conflict"
            ),
            metrics::REFRESH_ERROR_REASON_OTHER
        );
    }

    #[test]
    fn parquet_decode_is_not_a_generation_change() {
        let snappy = DataFusionError::External(Box::new(std::io::Error::other(
            "Parquet error: Arrow: Parquet argument error: External: snappy: corrupt input \
             (expected copy read of length 1; remaining src: 0)",
        )));
        assert!(!is_object_generation_changed_error(&snappy));
        let classified = retry_from_df_error(snappy);
        assert!(
            matches!(&classified, RetryError::Permanent(_)),
            "genuine Parquet corruption must not retry as a generation change"
        );
        assert_eq!(
            refresh_error_reason(inner_err_from_retry_ref(&classified)),
            metrics::REFRESH_ERROR_REASON_PARQUET_DECODE
        );

        let page_header = DataFusionError::External(Box::new(std::io::Error::other(
            "Parquet error: Arrow: Parquet argument error: EOF: Invalid page header",
        )));
        assert_eq!(
            refresh_error_reason_from_message(&page_header.to_string()),
            metrics::REFRESH_ERROR_REASON_PARQUET_DECODE
        );
        assert_ne!(
            refresh_error_reason_from_message(&page_header.to_string()),
            metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED
        );

        let footer = "Parquet error: Invalid Parquet file. Corrupt footer";
        assert_eq!(
            refresh_error_reason_from_message(footer),
            metrics::REFRESH_ERROR_REASON_PARQUET_DECODE
        );
        assert_ne!(
            refresh_error_reason_from_message(footer),
            metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED
        );

        let snappy_path = "Object at path snappy/archive/data.parquet: AccessDenied";
        assert_eq!(
            refresh_error_reason_from_message(snappy_path),
            metrics::REFRESH_ERROR_REASON_OTHER
        );
        let path_classified = retry_from_df_error(DataFusionError::External(Box::new(
            std::io::Error::other(snappy_path),
        )));
        assert!(
            matches!(&path_classified, RetryError::Permanent(_)),
            "AccessDenied on a snappy-named path must stay permanent"
        );
        assert_eq!(
            refresh_error_reason(inner_err_from_retry_ref(&path_classified)),
            metrics::REFRESH_ERROR_REASON_OTHER
        );
        assert_eq!(
            refresh_error_reason_from_message(
                "Parquet error: Arrow: Parquet argument error: External: snappy: corrupt input \
                 (expected copy read of length 1; remaining src: 0)"
            ),
            metrics::REFRESH_ERROR_REASON_PARQUET_DECODE
        );
        let mysql_eof = "MySQL connection closed: unexpected eof during binlog stream";
        assert_eq!(
            refresh_error_reason_from_message(mysql_eof),
            metrics::REFRESH_ERROR_REASON_OTHER
        );
        assert_eq!(
            refresh_error_reason_from_message("Parquet error: Arrow: failed to fill whole buffer"),
            metrics::REFRESH_ERROR_REASON_PARQUET_DECODE
        );
        let csv_corrupt = "CSV decompression failed: corrupt input";
        assert_eq!(
            refresh_error_reason_from_message(csv_corrupt),
            metrics::REFRESH_ERROR_REASON_OTHER
        );
        let csv_classified = retry_from_df_error(DataFusionError::External(Box::new(
            std::io::Error::other(csv_corrupt),
        )));
        assert!(
            matches!(&csv_classified, RetryError::Permanent(_)),
            "unrelated corrupt-input text must stay a permanent non-Parquet error"
        );
        assert_eq!(
            refresh_error_reason(inner_err_from_retry_ref(&csv_classified)),
            metrics::REFRESH_ERROR_REASON_OTHER
        );
    }

    #[tokio::test]
    async fn a_recovered_generation_change_does_not_record_a_refresh_error() {
        let attempts = std::sync::atomic::AtomicU32::new(0);
        let retry_strategy = FibonacciBackoffBuilder::new()
            .max_retries(Some(3))
            .max_duration(Some(Duration::from_millis(1)))
            .build();
        let result: super::super::Result<()> = retry(retry_strategy, || async {
            let n = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                return Err(retry_from_df_error(DataFusionError::External(Box::new(
                    std::io::Error::other(
                        "Request precondition failure for path listing/data.parquet: \
                         412 Precondition Failed",
                    ),
                ))));
            }
            Ok(())
        })
        .await;
        assert!(result.is_ok(), "a 412 must recover on retry: {result:?}");
        assert!(
            terminal_refresh_error(&result, false).is_none(),
            "a successful retry must not increment dataset_acceleration_refresh_errors"
        );
        assert_eq!(
            attempts.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the recovered path must have retried once"
        );
    }

    #[tokio::test]
    async fn an_exhausted_generation_change_records_one_reason_labeled_error() {
        let attempts = std::sync::atomic::AtomicU32::new(0);
        let retry_strategy = FibonacciBackoffBuilder::new()
            .max_retries(Some(0))
            .max_duration(Some(Duration::from_millis(1)))
            .build();
        let result: super::super::Result<()> = retry(retry_strategy, || async {
            attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(retry_from_df_error(DataFusionError::External(Box::new(
                std::io::Error::other(
                    "Request precondition failure for path listing/data.parquet: \
                     412 Precondition Failed",
                ),
            ))))
        })
        .await;
        let recorded = terminal_refresh_error(&result, false)
            .expect("an exhausted generation-change is a refresh error");
        assert_eq!(
            refresh_error_reason(recorded),
            metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED
        );
        assert!(
            terminal_refresh_error(&result, true).is_none(),
            "shutdown must not increment dataset_acceleration_refresh_errors"
        );
        assert_eq!(
            attempts.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "max_retries=0 must attempt once and then count exactly one terminal error"
        );
    }

    fn refresh_error_count(registry: &prometheus::Registry, dataset: &str, reason: &str) -> f64 {
        for family in registry.gather() {
            if family.name() != "dataset_acceleration_refresh_errors"
                || family.get_field_type() != MetricType::COUNTER
            {
                continue;
            }
            for series in family.get_metric() {
                let labels = series.get_label();
                let dataset_ok = labels
                    .iter()
                    .any(|label| label.name() == "dataset" && label.value() == dataset);
                let reason_ok = labels
                    .iter()
                    .any(|label| label.name() == "reason" && label.value() == reason);
                if dataset_ok
                    && reason_ok
                    && let Some(counter) = series.get_counter().as_ref()
                {
                    return counter.value();
                }
            }
        }
        0.0
    }

    fn generation_change_labels() -> Vec<Vec<KeyValue>> {
        vec![vec![
            KeyValue::new("dataset", "generation_change_metric_test"),
            KeyValue::new("mode", "full"),
        ]]
    }

    fn generation_change_df_error() -> DataFusionError {
        DataFusionError::External(Box::new(std::io::Error::other(
            "Request precondition failure for path listing/data.parquet: \
             412 Precondition Failed",
        )))
    }

    #[tokio::test]
    async fn generation_change_refresh_errors_are_scraped_once_from_the_terminal_outcome() {
        let registry = super::test_prometheus_registry().clone();
        let recovered_strategy = FibonacciBackoffBuilder::new()
            .max_retries(Some(3))
            .max_duration(Some(Duration::from_millis(1)))
            .build();
        let attempts = std::sync::atomic::AtomicU32::new(0);
        let recovered: super::super::Result<()> = retry(recovered_strategy, || async {
            let n = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                return Err(retry_from_df_error(generation_change_df_error()));
            }
            Ok(())
        })
        .await;
        assert!(
            recovered.is_ok(),
            "a 412 must recover on retry: {recovered:?}"
        );
        if let Some(error) = terminal_refresh_error(&recovered, false) {
            emit_refresh_errors(generation_change_labels(), refresh_error_reason(error));
        }
        let recovered_count = refresh_error_count(
            &registry,
            "generation_change_metric_test",
            metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED,
        );
        assert!(
            recovered_count.abs() < f64::EPSILON,
            "a recovered 412 must emit zero dataset_acceleration_refresh_errors points (got {recovered_count})"
        );

        let exhausted_strategy = FibonacciBackoffBuilder::new()
            .max_retries(Some(0))
            .max_duration(Some(Duration::from_millis(1)))
            .build();
        let exhausted: super::super::Result<()> = retry(exhausted_strategy, || async {
            Err(retry_from_df_error(generation_change_df_error()))
        })
        .await;
        let recorded = terminal_refresh_error(&exhausted, false)
            .expect("an exhausted generation-change is a refresh error");
        emit_refresh_errors(generation_change_labels(), refresh_error_reason(recorded));
        let exhausted_count = refresh_error_count(
            &registry,
            "generation_change_metric_test",
            metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED,
        );
        assert!(
            (exhausted_count - 1.0).abs() < f64::EPSILON,
            "an exhausted 412 must emit exactly one reason-labeled refresh error (got {exhausted_count})"
        );
    }

    /// `attempt_refresh_error` classifies non-generation failures for immediate
    /// per-attempt metric increments and suppresses generation-change so a
    /// recovered 412 is counted once at the terminal outcome only.
    #[test]
    fn attempt_refresh_error_suppresses_generation_change_and_counts_other() {
        // A generation-change transient must return None (counted at terminal).
        let gen_change =
            retry_from_df_error(DataFusionError::External(Box::new(std::io::Error::other(
                "Request precondition failure for path listing/data.parquet: \
                 412 Precondition Failed",
            ))));
        assert!(
            attempt_refresh_error(&gen_change).is_none(),
            "generation-change must be suppressed from per-attempt metric"
        );

        // A non-generation permanent failure must be returned immediately.
        let io_err = RetryError::permanent(super::super::Error::FailedToRefreshDataset {
            source: DataFusionError::External(Box::new(std::io::Error::other(
                "Execution error: connection reset by peer",
            ))),
        });
        assert!(
            attempt_refresh_error(&io_err).is_some(),
            "a non-generation failure must be returned for per-attempt increment"
        );
        assert_eq!(
            refresh_error_reason(attempt_refresh_error(&io_err).expect("just asserted some")),
            metrics::REFRESH_ERROR_REASON_OTHER,
        );
    }

    /// A persistent non-generation failure on the real `RefreshTask::run`
    /// retry path increments `dataset_acceleration_refresh_errors` on every
    /// attempt. Removing the per-attempt `record_refresh_error` call in `run`
    /// makes this fail (terminal generation-change counting does not apply).
    #[tokio::test]
    async fn non_generation_attempt_error_increments_on_each_retry() {
        let registry = super::test_prometheus_registry().clone();

        let dataset = "non_gen_run_retry_metric";
        let reason = metrics::REFRESH_ERROR_REASON_OTHER;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let attempts = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::new(AlwaysFailingScan {
            schema: Arc::clone(&schema),
            attempts: Arc::clone(&attempts),
        })));
        let accelerator = Arc::new(
            MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator mem table should be created"),
        ) as Arc<dyn TableProvider>;

        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare(dataset),
            federated,
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        let before = refresh_error_count(&registry, dataset, reason);
        let refresh = Refresh::new(RefreshMode::Full).with_retry(true, Some(2));
        let result = task.run(refresh).await;
        assert!(
            result.is_err(),
            "a persistent connector failure must exhaust retries: {result:?}"
        );

        let scans = attempts.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            scans, 3,
            "max_retries=2 must attempt once plus two retries (got {scans})"
        );

        let after = refresh_error_count(&registry, dataset, reason);
        assert!(
            (after - before - f64::from(scans)).abs() < f64::EPSILON,
            "each failed RefreshTask::run attempt must emit one refresh-error point (before={before} after={after} scans={scans})"
        );
        let generation_count = refresh_error_count(
            &registry,
            dataset,
            metrics::REFRESH_ERROR_REASON_OBJECT_GENERATION_CHANGED,
        );
        assert!(
            generation_count.abs() < f64::EPSILON,
            "a non-generation connector failure must not be labeled object_generation_changed (got {generation_count})"
        );
    }

    /// A snapshot poll that cannot advance names its reason on
    /// `dataset_acceleration_refresh_errors`.
    #[test]
    fn snapshot_refresh_errors_name_their_reason() {
        let not_published = super::super::Error::SnapshotNotPublished {
            location: "s3://bucket/snapshots/".to_string(),
        };
        assert_eq!(
            refresh_error_reason(&not_published),
            metrics::REFRESH_ERROR_REASON_SNAPSHOT_NOT_FOUND
        );
        assert_eq!(
            not_published.to_string(),
            "No snapshot of the dataset is published at 's3://bucket/snapshots/'. Ensure the location is correct and that a dataset with `acceleration.snapshots` enabled has published one. See: https://spiceai.org/docs/features/data-acceleration/snapshots"
        );

        let older = super::super::Error::SnapshotOlderThanLoaded {
            location: "s3://bucket/snapshots/".to_string(),
            published_id: 0,
            loaded_id: 3,
        };
        assert_eq!(
            refresh_error_reason(&older),
            metrics::REFRESH_ERROR_REASON_SNAPSHOT_OLDER_THAN_LOADED
        );
        assert_eq!(
            older.to_string(),
            "The snapshot published at 's3://bucket/snapshots/' (id 0) is older than the loaded snapshot (id 3), so it was not loaded. Publish a newer snapshot. See: https://spiceai.org/docs/features/data-acceleration/snapshots"
        );

        let download_failed = super::super::Error::SnapshotDownloadFailed {
            location: "s3://bucket/snapshots/".to_string(),
            published_id: 4,
            cause: "Snapshot s3://bucket/snapshots/a.db checksum mismatch. expected=00 actual=ff"
                .to_string(),
        };
        assert_eq!(
            refresh_error_reason(&download_failed),
            metrics::REFRESH_ERROR_REASON_SNAPSHOT_DOWNLOAD_FAILED
        );
        assert_eq!(
            download_failed.to_string(),
            "The snapshot published at 's3://bucket/snapshots/' (id 4) could not be loaded, so it is tried again at the next poll. Cause: Snapshot s3://bucket/snapshots/a.db checksum mismatch. expected=00 actual=ff. See: https://spiceai.org/docs/features/data-acceleration/snapshots"
        );
    }

    /// Snapshot refreshes carry `mode="snapshot"`, as source refreshes carry `mode="full"`.
    #[tokio::test]
    async fn snapshot_refresh_metrics_carry_the_snapshot_mode() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let source = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let accelerator = Arc::new(
            MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("snapshot_mode_labels"),
            Arc::new(FederatedTable::new_unchecked(source)),
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        assert_eq!(
            task.get_dataset_label_sets(&RefreshMode::Snapshot).await,
            vec![vec![
                KeyValue::new("dataset", "snapshot_mode_labels"),
                KeyValue::new("mode", "snapshot"),
            ]]
        );
        assert_eq!(
            task.get_dataset_label_sets(&RefreshMode::Full).await,
            vec![vec![
                KeyValue::new("dataset", "snapshot_mode_labels"),
                KeyValue::new("mode", "full"),
            ]]
        );
    }

    /// The periodic caching refresh fetches under the same process-wide `SessionState` as the
    /// query path; a copy built per task would rebuild the default registry for every dataset.
    #[tokio::test]
    async fn refresh_task_reuses_the_shared_session_state() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let source = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let accelerator = Arc::new(
            MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator mem table should be created"),
        ) as Arc<dyn TableProvider>;

        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("shared_session_state"),
            Arc::new(FederatedTable::new_unchecked(source)),
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        assert!(
            Arc::ptr_eq(
                &task.session_state,
                &crate::accelerated::caching::SHARED_SESSION_STATE
            ),
            "RefreshTaskBuilder::build must hand out the shared state, not build its own"
        );
    }

    #[tokio::test]
    async fn refresh_session_uses_cpu_budget_partitions() {
        let cpu_budget::testing::Isolation::Child { cores } = cpu_budget::testing::isolated_budget(
            "accelerated::refresh_task::tests::refresh_session_uses_cpu_budget_partitions",
        )
        .expect("isolated CPU budget run should pass") else {
            return;
        };

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let source = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let accelerator = Arc::new(
            MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let refresh = RefreshTask::create_refresh_df_context(
            source,
            &TableReference::bare("cpu_budget_refresh"),
            &accelerator,
            false,
            Handle::current(),
        )
        .await;
        assert_eq!(refresh.state().config().target_partitions(), cores);
    }

    /// File datasets fail a refresh scan, rather than loading NULLs, when their source
    /// files lost a registered column; they tell a refresh scan apart by this marker.
    #[tokio::test]
    async fn refresh_session_is_marked_as_acceleration_refresh() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let source = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("source mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let accelerator = Arc::new(
            MemTable::try_new(schema, vec![vec![]])
                .expect("accelerator mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let refresh = RefreshTask::create_refresh_df_context(
            source,
            &TableReference::bare("drift_marked_refresh"),
            &accelerator,
            false,
            Handle::current(),
        )
        .await;
        assert!(data_components::file_schema_drift::is_acceleration_refresh(
            &refresh.state()
        ));
        assert!(
            !data_components::file_schema_drift::is_acceleration_refresh(
                &SessionContext::new().state()
            ),
            "an ordinary query session must not be treated as a refresh"
        );
    }

    /// Only an append marks its session as appending: a file source with no data files is
    /// then an empty append, while a full refresh still fails rather than replacing the
    /// accelerated data with nothing.
    #[tokio::test]
    async fn only_an_append_refresh_session_is_marked_as_appending() {
        use data_components::file_schema_drift::{
            is_acceleration_refresh, is_appending_acceleration_refresh,
        };
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        for (update_type, appends) in [
            (UpdateType::Append, true),
            (UpdateType::Overwrite, false),
            (UpdateType::Changes, false),
        ] {
            let source = Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                    .expect("source mem table should be created"),
            ) as Arc<dyn TableProvider>;
            let accelerator = Arc::new(
                MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                    .expect("accelerator mem table should be created"),
            ) as Arc<dyn TableProvider>;
            let ctx = RefreshTask::create_refresh_df_context(
                source,
                &TableReference::bare("append_marked_refresh"),
                &accelerator,
                false,
                Handle::current(),
            )
            .await;
            mark_refresh_update_type(&ctx, &update_type);
            let state = ctx.state();
            assert!(is_acceleration_refresh(&state), "{update_type:?}");
            assert_eq!(
                is_appending_acceleration_refresh(&state),
                appends,
                "{update_type:?}"
            );
        }
    }

    /// The missing-column refresh error is permanent: retrying cannot bring the column back,
    /// and the refresh must not write NULLs over the loaded data.
    #[test]
    fn missing_column_refresh_error_is_permanent() {
        let err = retry_from_df_error(DataFusionError::Plan(
            "Dataset 'base': registered column 'amount_cents' missing from every source file scanned".to_string(),
        ));
        assert!(
            matches!(
                err,
                RetryError::Permanent(super::super::Error::FailedToRefreshDataset { .. })
            ),
            "{err:?}"
        );
    }

    #[derive(Debug)]
    struct AlwaysFailingScan {
        schema: SchemaRef,
        attempts: Arc<std::sync::atomic::AtomicU32>,
    }

    #[async_trait::async_trait]
    impl TableProvider for AlwaysFailingScan {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            self.attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(DataFusionError::Execution(
                "connection reset by peer".to_string(),
            ))
        }
    }

    /// `terminal_generation_change_refresh_error` is `None` for non-generation errors
    /// (they were already counted per-attempt) and `Some` for exhausted 412s.
    #[test]
    fn terminal_generation_change_refresh_error_selects_only_generation_errors() {
        let gen_result: super::super::Result<()> =
            Err(super::super::Error::FailedToRefreshDataset {
                source: DataFusionError::External(Box::new(std::io::Error::other(
                    "Request precondition failure for path listing/data.parquet: \
                     412 Precondition Failed",
                ))),
            });
        assert!(
            terminal_generation_change_refresh_error(&gen_result, false).is_some(),
            "exhausted generation-change must be returned for terminal metric"
        );
        assert!(
            terminal_generation_change_refresh_error(&gen_result, true).is_none(),
            "shutdown must suppress even a generation-change terminal error"
        );

        let other_result: super::super::Result<()> =
            Err(super::super::Error::FailedToRefreshDataset {
                source: DataFusionError::External(Box::new(std::io::Error::other(
                    "connection reset by peer",
                ))),
            });
        assert!(
            terminal_generation_change_refresh_error(&other_result, false).is_none(),
            "a non-generation terminal error must not be counted again at terminal"
        );
    }

    #[test]
    fn test_is_insert_schema_mismatch_error() {
        assert!(is_insert_schema_mismatch_error(
            "Error during planning: Inserting query must have the same schema length as the table. Expected table schema length: 4, got: 5"
        ));
        assert!(!is_insert_schema_mismatch_error(
            "Error during planning: failed to parse expression"
        ));
    }

    #[test]
    fn test_schema_evolution_mismatch_refresh_message_for_write_error() {
        let error = super::super::Error::FailedToWriteData {
            source: DataFusionError::Execution(
                "Inserting query must have the same schema length as the table. Expected table schema length: 4, got: 5".to_string(),
            ),
        };

        let message = schema_evolution_mismatch_refresh_message("dataset", "nation", &error)
            .expect("should detect schema mismatch");
        assert!(message.contains("schema mismatch"));
        // Names what changed (the underlying error) and the actionable remedies.
        assert!(
            message.contains("Expected table schema length: 4, got: 5"),
            "the message should name what changed: {message}"
        );
        assert!(message.contains("`on_schema_change: sync_all_columns`"));
        assert!(message.contains("append_new_columns"));
        assert!(message.contains("delete the existing acceleration data"));
    }

    #[test]
    fn test_schema_evolution_mismatch_refresh_message_non_schema_error() {
        let error = super::super::Error::FailedToRefreshDataset {
            source: DataFusionError::Execution("other failure".to_string()),
        };

        assert!(schema_evolution_mismatch_refresh_message("dataset", "nation", &error).is_none());
    }

    #[test]
    fn test_snapshot_schema_mismatch_detail_directions() {
        let narrow = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let wide = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
        ]);

        // Snapshot older/narrower than the live schema.
        let (kind, detail) = snapshot_schema_mismatch_detail(&narrow, &wide);
        assert_eq!(kind, "added_columns");
        assert!(
            detail.contains("predates a widening schema change"),
            "{detail}"
        );
        assert!(detail.contains('b'), "{detail}");

        // Snapshot newer/wider than the live schema.
        let (kind, detail) = snapshot_schema_mismatch_detail(&wide, &narrow);
        assert_eq!(kind, "added_columns");
        assert!(
            detail.contains("created after a widening schema change"),
            "{detail}"
        );

        // Unrelated schemas.
        let other = Schema::new(vec![Field::new("a", DataType::Utf8, false)]);
        let (kind, detail) = snapshot_schema_mismatch_detail(&other, &narrow);
        assert_eq!(kind, "incompatible");
        assert!(detail.contains("incompatible"), "{detail}");
    }

    #[test]
    fn test_filter_records_type_mismatch_is_error_not_panic() {
        let update_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let update_batch = RecordBatch::try_new(
            Arc::clone(&update_schema),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
        )
        .expect("update batch should be created");

        // Existing accelerated rows still hold the pre-widening Int32 type.
        let existing_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let existing_batch = RecordBatch::try_new(
            existing_schema,
            vec![Arc::new(Int32Array::from(vec![1_i32]))],
        )
        .expect("existing batch should be created");
        let existing_records = vec![existing_batch];
        let mut used = vec![vec![false; 1]];

        let err = filter_records(&update_batch, &existing_records, &update_schema, &mut used)
            .expect_err("dtype mismatch must be an error, not a panic");
        let message = err.to_string();
        assert!(message.contains("`id`"), "{message}");
        assert!(message.contains("type mismatch"), "{message}");
    }

    /// The probe answers about *contents*, not about whether a table exists or
    /// how it was configured. A CDC source relaxes an expensive rebuild on this
    /// answer, so a table holding rows must never read as empty.
    #[tokio::test]
    async fn probe_reports_acceleration_contents() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let dataset_name = TableReference::bare("probe");

        let empty = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("empty mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(
            probe_acceleration_contents(&empty, &dataset_name).await,
            AccelerationContents::Empty
        );

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(arrow::array::Int32Array::from(vec![1]))],
        )
        .expect("batch should be created");
        let populated = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
                .expect("populated mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(
            probe_acceleration_contents(&populated, &dataset_name).await,
            AccelerationContents::NonEmpty
        );

        // A partition holding an empty batch is still an empty acceleration: the
        // answer must come from the rows, not from the presence of a batch.
        let empty_batch = RecordBatch::new_empty(Arc::clone(&schema));
        let empty_batches = Arc::new(
            MemTable::try_new(schema, vec![vec![empty_batch]])
                .expect("mem table with an empty batch should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(
            probe_acceleration_contents(&empty_batches, &dataset_name).await,
            AccelerationContents::Empty
        );
    }

    /// A source that sends a batch and then goes silent, as a connection the network
    /// stopped carrying does, fails the refresh once the stall timeout passes: retried,
    /// and counted on the attempt. Without the timeout the write waits for ever and
    /// nothing is counted.
    #[tokio::test(start_paused = true)]
    async fn a_source_silent_mid_refresh_fails_retriably() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("accelerator mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("federated mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let federated = Arc::new(FederatedTable::new_unchecked(federated_table));
        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("source_stalled_refresh"),
            federated,
            None,
            Arc::clone(&accelerator),
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .expect("batch should be created");
        let sent = futures::stream::iter(vec![Ok(batch)]).chain(futures::stream::pending());
        let update_stream: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), sent));
        let update = StreamingDataUpdate::new(update_stream, UpdateType::Overwrite);

        let timeout = super::super::source_stall::SOURCE_STALL_TIMEOUT;
        let started = tokio::time::Instant::now();
        let Err(error) = tokio::time::timeout(
            timeout * 2,
            task.write_streaming_data_update(None, update, None),
        )
        .await
        .expect("a refresh whose source went silent must not wait for ever") else {
            panic!("a source silent mid-refresh must fail the refresh");
        };
        assert!(
            matches!(&error, RetryError::Transient { .. }),
            "a stalled source is retried on a new connection: {error:?}"
        );
        let counted = attempt_refresh_error(&error).expect("counted on the attempt");
        assert_eq!(
            refresh_error_reason(counted),
            metrics::REFRESH_ERROR_REASON_OTHER
        );
        assert!(
            counted
                .to_string()
                .contains("The source of dataset 'source_stalled_refresh' stopped sending data"),
            "{counted}"
        );
        assert_eq!(started.elapsed(), timeout, "fails at the stall timeout");
    }

    /// A task over an empty `MemTable` accelerator that forwards its appends to
    /// `broadcaster`'s subscribers of `table`.
    fn publishing_task(
        schema: &SchemaRef,
        table: &TableReference,
        broadcaster: &runtime_acceleration::dataupdate::DataUpdateBroadcaster,
    ) -> RefreshTask {
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(schema), vec![vec![]])
                .expect("accelerator mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(schema), vec![vec![]])
                .expect("federated mem table should be created"),
        ) as Arc<dyn TableProvider>;
        RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            table.clone(),
            Arc::new(FederatedTable::new_unchecked(federated_table)),
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .with_data_update_publisher(Some(DataUpdatePublisher::new(
            broadcaster.clone(),
            table.clone(),
        )))
        .build()
    }

    fn id_update(
        schema: &SchemaRef,
        ids: Vec<i32>,
        update_type: UpdateType,
    ) -> StreamingDataUpdate {
        let batch = RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(Int32Array::from(ids))])
            .expect("update batch should be created");
        let stream: SendableRecordBatchStream = Box::pin(
            MemoryStream::try_new(vec![batch], Arc::clone(schema), None)
                .expect("update stream should be created"),
        );
        StreamingDataUpdate::new(stream, update_type)
    }

    /// An append refresh forwards the rows it committed to the dataset's
    /// `DoExchange` subscribers. Without it an append stream from an
    /// accelerated `refresh_mode: append` dataset delivers its initial snapshot
    /// and then nothing.
    #[tokio::test]
    async fn an_append_refresh_reaches_append_stream_subscribers() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let table = TableReference::bare("events");
        let broadcaster = runtime_acceleration::dataupdate::DataUpdateBroadcaster::new();
        let mut subscriber = broadcaster.subscribe(&table).await;
        let task = publishing_task(&schema, &table, &broadcaster);

        task.write_streaming_data_update(
            None,
            id_update(&schema, vec![1001, 1002, 1003], UpdateType::Append),
            None,
        )
        .await
        .expect("append refresh should write");

        let update = tokio::time::timeout(Duration::from_secs(5), subscriber.recv())
            .await
            .expect("the subscriber should receive the append")
            .expect("an update");
        assert_eq!(update.update_type, UpdateType::Append);
        let ids: Vec<i32> = update
            .data
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("ids")
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, vec![1001, 1002, 1003]);
    }

    /// A subscriber that joins while an append refresh writes read its snapshot
    /// before the rows committed and was not there to have them kept, so it
    /// would miss them for good. Its subscription is ended instead, for it to
    /// resubscribe from a snapshot that has them.
    #[tokio::test]
    async fn a_subscriber_arriving_mid_commit_reads_the_rows_once() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let table = TableReference::bare("events");
        let broadcaster = runtime_acceleration::dataupdate::DataUpdateBroadcaster::new();
        let task = publishing_task(&schema, &table, &broadcaster);
        let accelerator = Arc::clone(&task.accelerator);
        // An earlier subscriber, so the refresh keeps and publishes its rows.
        let (mut earlier, _) = broadcaster.subscribe_at_snapshot(&table).await;

        let (send_later, take_later) = tokio::sync::oneshot::channel();
        let join_broadcaster = broadcaster.clone();
        let join_table = table.clone();
        let join_accelerator = Arc::clone(&accelerator);
        let batch_schema = Arc::clone(&schema);
        let source = futures::stream::once(async move {
            // A later subscriber arrives once the write has started reading
            // rows, and opens its snapshot as `DoExchange` does.
            tokio::spawn(async move {
                let (receiver, fence) = join_broadcaster.subscribe_at_snapshot(&join_table).await;
                let ctx = datafusion::prelude::SessionContext::new();
                let snapshot = ctx
                    .read_table(join_accelerator)
                    .expect("read the snapshot")
                    .collect()
                    .await
                    .expect("collect the snapshot");
                let rows: usize = snapshot.iter().map(RecordBatch::num_rows).sum();
                let sequence = fence.sequence;
                drop(fence);
                let _ = send_later.send((receiver, sequence, rows));
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            RecordBatch::try_new(batch_schema, vec![Arc::new(Int32Array::from(vec![5, 6]))])
                .map_err(DataFusionError::from)
        });
        let source: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), source));

        task.write_streaming_data_update(
            None,
            StreamingDataUpdate::new(source, UpdateType::Append),
            None,
        )
        .await
        .expect("append refresh should write");

        let published = tokio::time::timeout(Duration::from_secs(5), earlier.recv_sequenced())
            .await
            .expect("the earlier subscriber gets the append")
            .expect("an update");
        let (mut later, later_snapshot_sequence, later_snapshot_rows) =
            tokio::time::timeout(Duration::from_secs(5), take_later)
                .await
                .expect("the later subscriber subscribes once the commit is published")
                .expect("the later subscriber reports");
        assert_eq!(later_snapshot_rows, 2, "its snapshot holds the commit");
        assert_eq!(later_snapshot_sequence, published.sequence);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), later.recv())
                .await
                .is_err(),
            "the later subscriber is not sent the rows again"
        );
    }

    /// An acceleration with a primary key resolves conflicts as it writes, so
    /// the rows a refresh read may not be the rows it committed. They are not
    /// forwarded.
    #[tokio::test]
    async fn appends_to_a_keyed_acceleration_are_not_forwarded() {
        use datafusion::common::{Constraint, Constraints};

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let table = TableReference::bare("events");
        let broadcaster = runtime_acceleration::dataupdate::DataUpdateBroadcaster::new();
        let mut subscriber = broadcaster.subscribe(&table).await;
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("accelerator mem table should be created")
                .try_with_constraints(Constraints::new_unverified(vec![Constraint::PrimaryKey(
                    vec![0],
                )]))
                .await
                .expect("primary key should apply"),
        ) as Arc<dyn TableProvider>;
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("federated mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            table.clone(),
            Arc::new(FederatedTable::new_unchecked(federated_table)),
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .with_data_update_publisher(Some(DataUpdatePublisher::new(
            broadcaster.clone(),
            table.clone(),
        )))
        .build();

        task.write_streaming_data_update(
            None,
            id_update(&schema, vec![1, 2], UpdateType::Append),
            None,
        )
        .await
        .expect("append refresh should write");

        assert!(
            tokio::time::timeout(Duration::from_millis(200), subscriber.recv())
                .await
                .is_err(),
            "nothing was forwarded and the subscription stays open"
        );
    }

    /// A full refresh is not forwarded as an append, and a failed write
    /// forwards nothing.
    #[tokio::test]
    async fn only_committed_appends_reach_append_stream_subscribers() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let table = TableReference::bare("events");
        let broadcaster = runtime_acceleration::dataupdate::DataUpdateBroadcaster::new();
        let mut subscriber = broadcaster.subscribe(&table).await;
        let task = publishing_task(&schema, &table, &broadcaster);

        task.write_streaming_data_update(
            None,
            id_update(&schema, vec![1], UpdateType::Overwrite),
            None,
        )
        .await
        .expect("full refresh should write");

        let failing = futures::stream::iter(vec![Err(DataFusionError::Execution(
            "source failed".to_string(),
        ))]);
        let failing: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), failing));
        assert!(
            task.write_streaming_data_update(
                None,
                StreamingDataUpdate::new(failing, UpdateType::Append),
                None,
            )
            .await
            .is_err(),
            "a failing source fails the append"
        );

        assert!(
            tokio::time::timeout(Duration::from_millis(200), subscriber.recv())
                .await
                .is_err(),
            "nothing was forwarded"
        );
    }

    /// The ids an acceleration holds after `refresh`, when it held ids 7 to 12 (ts 107 to 112)
    /// and the source holds ids 1 to 12, the first six older (ts 1 to 6).
    async fn ids_after_refresh(refresh: Refresh) -> Vec<i64> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", DataType::Int64, false),
        ]));
        let rows = |ids: std::ops::RangeInclusive<i64>| {
            let ts = ids
                .clone()
                .map(|id| if id <= 6 { id } else { id + 100 })
                .collect::<Vec<_>>();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids.collect::<Vec<_>>())),
                    Arc::new(Int64Array::from(ts)),
                ],
            )
            .expect("batch builds")
        };
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![rows(7..=12)]])
                .expect("accelerator mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let source = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![rows(1..=12)]])
                .expect("federated mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("reload"),
            Arc::new(FederatedTable::new_unchecked(source)),
            None,
            Arc::clone(&accelerator),
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();
        task.run(refresh).await.expect("the refresh runs");

        let ctx = SessionContext::new();
        let plan = accelerator
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("accelerator scan should succeed");
        let mut ids: Vec<i64> = collect(plan, ctx.task_ctx())
            .await
            .expect("accelerator rows should be collected")
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64");
                (0..ids.len()).map(|i| ids.value(i)).collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    fn event_rows(ids: std::ops::RangeInclusive<i64>) -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "EventId",
                Arc::new(Int64Array::from_iter_values(ids.clone())) as ArrayRef,
            ),
            (
                "EventTime",
                Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef,
            ),
        ])
        .expect("source rows")
    }

    fn event_memory(batch: RecordBatch) -> Arc<dyn TableProvider> {
        Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("memory table"))
    }

    fn event_task(source: &Arc<dyn TableProvider>, stored: &Arc<dyn TableProvider>) -> RefreshTask {
        RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("events"),
            Arc::new(FederatedTable::new_unchecked(Arc::clone(source))),
            None,
            Arc::clone(stored),
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build()
    }

    fn event_append() -> Refresh {
        Refresh::new(RefreshMode::Append)
            .time_column("EventTime".to_string())
            .time_format(TimeFormat::UnixSeconds)
    }

    async fn event_values(table: &Arc<dyn TableProvider>) -> Vec<(i64, i64)> {
        let ctx = SessionContext::new();
        let plan = table
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan");
        let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
        let mut values = Vec::new();
        for batch in batches {
            let col = |i| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64")
            };
            values.extend(
                col(0)
                    .iter()
                    .zip(col(1).iter())
                    .map(|(id, ts)| (id.expect("id"), ts.expect("time"))),
            );
        }
        values.sort_unstable();
        values
    }

    async fn event_cayenne() -> (
        tempfile::TempDir,
        Arc<cayenne::CayenneCatalog>,
        Arc<cayenne::CayenneTableProvider>,
    ) {
        use cayenne::{
            CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog,
            metadata::CreateTableOptions,
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = Arc::new(
            CayenneCatalog::new(format!(
                "sqlite://{}",
                dir.path().join("catalog.db").display()
            ))
            .expect("catalog"),
        );
        catalog.init().await.expect("init");
        let table = Arc::new(
            CayenneTableProviderBuilder::new(
                Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                util::session_state::session_context().runtime_env(),
            )
            .create(CreateTableOptions {
                table_name: "events".into(),
                schema: event_rows(1..=1).schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: dir.path().join("events").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            })
            .await
            .expect("create"),
        );
        append_rows(
            &(Arc::clone(&table) as Arc<dyn TableProvider>),
            event_rows(1..=1),
        )
        .await;
        (dir, catalog, table)
    }

    enum PauseWrite {
        Reading(oneshot::Sender<SendableRecordBatchStream>),
        Committing(oneshot::Receiver<()>),
        ObserveEnd,
    }

    /// Intercepts one write. Later writes go straight to the accelerator.
    struct PausedWrite {
        table: Arc<dyn TableProvider>,
        pause: parking_lot::Mutex<Option<(PauseWrite, oneshot::Sender<()>)>>,
        next: tokio::sync::Notify,
        committed: Arc<tokio::sync::Notify>,
    }

    impl std::fmt::Debug for PausedWrite {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("PausedWrite")
                .field("table", &self.table)
                .finish_non_exhaustive()
        }
    }

    #[async_trait::async_trait]
    impl TableProvider for PausedWrite {
        fn schema(&self) -> SchemaRef {
            self.table.schema()
        }

        fn table_type(&self) -> datafusion::datasource::TableType {
            self.table.table_type()
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            self.table.scan(state, projection, filters, limit).await
        }

        async fn insert_into(
            &self,
            state: &dyn Session,
            input: Arc<dyn ExecutionPlan>,
            op: InsertOp,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            use runtime_acceleration::dataupdate::StreamingDataUpdateExecutionPlan;

            let pause = self.pause.lock().take();
            let Some((pause, reached)) = pause else {
                self.next.notify_one();
                return self.table.insert_into(state, input, op).await;
            };
            let mut data = input.execute(0, state.task_ctx())?;
            match pause {
                PauseWrite::Reading(send) => {
                    assert_eq!(data.next().await.expect("first batch")?, event_rows(2..=2));
                    assert!(send.send(data).is_ok());
                    reached.send(()).expect("waiting for first row");
                    std::future::pending().await
                }
                PauseWrite::Committing(gate) => {
                    let batch = data.next().await.expect("first batch")?;
                    assert!(data.next().await.is_none());
                    // Like a queued SQLite commit, this survives its caller.
                    let table = Arc::clone(&self.table);
                    let committed = Arc::clone(&self.committed);
                    let commit = tokio::spawn(async move {
                        gate.await.expect("release");
                        append_rows(&table, batch).await;
                        committed.notify_one();
                    });
                    reached.send(()).expect("waiting for commit");
                    commit.await.expect("commit");
                    Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                        input.schema(),
                    )))
                }
                PauseWrite::ObserveEnd => {
                    let mut reached = Some(reached);
                    let stream = stream::poll_fn(move |cx| {
                        let item = data.as_mut().poll_next(cx);
                        if matches!(item, std::task::Poll::Ready(None))
                            && let Some(tx) = reached.take()
                        {
                            let _ = tx.send(());
                        }
                        item
                    });
                    let plan = StreamingDataUpdateExecutionPlan::new(Box::pin(
                        RecordBatchStreamAdapter::new(input.schema(), stream),
                    ));
                    self.table.insert_into(state, Arc::new(plan), op).await
                }
            }
        }
    }

    async fn pause_writes(task: &RefreshTask) -> Arc<PausedWrite> {
        let sink = Arc::new(PausedWrite {
            table: Arc::clone(&task.accelerator),
            pause: parking_lot::Mutex::new(None),
            next: tokio::sync::Notify::new(),
            committed: Arc::default(),
        });
        *task.sink.write().await =
            AccelerationSink::new(Arc::clone(&sink) as Arc<dyn TableProvider>, "events".into());
        sink
    }

    async fn drop_refresh(
        task: &RefreshTask,
        sink: &PausedWrite,
        refresh: Refresh,
        pause: PauseWrite,
        yields: usize,
    ) -> bool {
        let (reached, waiting) = oneshot::channel();
        *sink.pause.lock() = Some((pause, reached));
        let mut run = Box::pin(task.run(refresh));
        tokio::select! {
            biased;
            result = waiting => result.expect("write reached the requested point"),
            result = &mut run => { result.expect("first refresh"); return false; },
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("write did not reach the requested point"),
        }
        for _ in 0..yields {
            tokio::select! {
                result = &mut run => { result.expect("first refresh"); return false; },
                () = tokio::task::yield_now() => {}
            }
        }
        true
    }

    async fn drop_while_reading(task: &RefreshTask) -> SendableRecordBatchStream {
        let sink = pause_writes(task).await;
        let (send, receive) = oneshot::channel();
        assert!(drop_refresh(task, &sink, event_append(), PauseWrite::Reading(send), 0).await);
        receive.await.expect("the sink has read one row")
    }

    #[tokio::test]
    async fn dropping_a_refresh_while_reading_aborts_the_write() {
        let source = event_memory(event_rows(1..=2));
        let stored = event_memory(event_rows(1..=1));
        let task = event_task(&source, &stored);
        let _unfinished = drop_while_reading(&task).await;
        assert_eq!(event_values(&stored).await, vec![(1, 1)]);
        tokio::time::timeout(Duration::from_secs(5), task.run(event_append()))
            .await
            .expect("stuck waiting on source")
            .expect("replacement");
        assert_eq!(event_values(&stored).await, event_values(&source).await);
    }

    #[tokio::test]
    async fn cancellation_before_the_last_poll_gives_the_sink_an_error() {
        let source = event_memory(event_rows(1..=2));
        let stored = event_memory(event_rows(1..=1));
        let task = event_task(&source, &stored);
        // A reader already polling when the abort was requested can still reach EOF.
        let mut input = drop_while_reading(&task).await;
        assert!(
            matches!(input.next().await, Some(Err(DataFusionError::Execution(message))) if message == "refresh cancelled before the end of its input")
        );
        assert_eq!(event_values(&stored).await, vec![(1, 1)]);
    }

    async fn replace_during_commit(
        task: &RefreshTask,
        sink: &PausedWrite,
        release: impl Future<Output = ()>,
    ) {
        let mut replacement = Box::pin(task.run(event_append()));
        // Give an unfenced append time to select its rows. A fenced one waits for release.
        let early = tokio::select! {
            () = sink.next.notified() => None,
            result = &mut replacement => Some(result),
            () = tokio::time::sleep(Duration::from_millis(250)) => None,
        };
        tokio::time::timeout(Duration::from_secs(5), release)
            .await
            .expect("first commit");
        match early {
            Some(result) => result,
            None => tokio::time::timeout(Duration::from_secs(5), replacement)
                .await
                .expect("stuck behind commit"),
        }
        .expect("replacement");
    }

    #[tokio::test]
    async fn a_dropped_append_marks_the_save_for_on_change_snapshots() {
        let (_dir, catalog, table) = event_cayenne().await;
        let stored = table as Arc<dyn TableProvider>;
        let source = event_memory(event_rows(1..=2));
        let task = event_task(&source, &stored);
        let sink = pause_writes(&task).await;
        let writer = catalog
            .begin_transaction()
            .await
            .expect("hold the SQLite writer");
        assert!(drop_refresh(&task, &sink, event_append(), PauseWrite::ObserveEnd, 0).await);
        assert_eq!(task.last_updated_at.load(Ordering::Acquire), 0);
        writer.rollback().await.expect("release writer");
        tokio::time::timeout(Duration::from_secs(5), async {
            drop(task.refresh_write.lock().await);
            let saved = task.last_updated_at.load(Ordering::Acquire);
            assert_eq!(event_values(&stored).await, event_values(&source).await);
            assert!(saved > 0, "committed append left the marker at {saved}");
            // A second stamp in the same millisecond would look unchanged.
            let saved_ms = u128::try_from(saved).expect("positive timestamp");
            while UNIX_EPOCH.elapsed().expect("clock").as_millis() <= saved_ms {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                task.run(event_append()).await.expect("empty append"),
                RefreshOutcome::Refreshed
            );
            assert_eq!(task.last_updated_at.load(Ordering::Acquire), saved);
            assert_eq!(event_values(&stored).await, event_values(&source).await);
        })
        .await
        .expect("save and empty append finish");
    }

    #[tokio::test]
    async fn an_append_waits_for_a_dropped_refresh_to_commit() {
        let source = event_memory(event_rows(1..=2));
        let stored = event_memory(event_rows(1..=1));
        let mut task = event_task(&source, &stored);
        task.semaphore = Arc::new(Semaphore::new(1));
        let sink = pause_writes(&task).await;
        let (release, gate) = oneshot::channel();
        assert!(
            drop_refresh(
                &task,
                &sink,
                event_append(),
                PauseWrite::Committing(gate),
                0
            )
            .await
        );
        replace_during_commit(&task, &sink, async {
            let slots = task.semaphore.available_permits();
            release.send(()).expect("release");
            sink.committed.notified().await;
            assert_eq!(slots, 0, "the waiting refresh holds the only slot");
        })
        .await;
        assert_eq!(event_values(&stored).await, event_values(&source).await);
    }

    #[tokio::test]
    async fn a_dropped_append_forwards_its_commit_once() {
        let source = event_memory(event_rows(1..=2));
        let stored = event_memory(event_rows(1..=1));
        let mut task = event_task(&source, &stored);
        let broadcaster = runtime_acceleration::dataupdate::DataUpdateBroadcaster::new();
        let table = task.dataset_name.clone();
        task.data_update_publisher =
            Some(DataUpdatePublisher::new(broadcaster.clone(), table.clone()));
        let mut subscriber = broadcaster.subscribe(&table).await;
        let sink = pause_writes(&task).await;
        let (release, gate) = oneshot::channel();
        assert!(
            drop_refresh(
                &task,
                &sink,
                event_append(),
                PauseWrite::Committing(gate),
                0
            )
            .await
        );
        let mut later = Box::pin(broadcaster.subscribe_at_snapshot(&table));
        let waiting = futures::poll!(&mut later).is_pending();
        release.send(()).expect("release");
        let update = tokio::time::timeout(Duration::from_secs(5), subscriber.recv_sequenced())
            .await
            .expect("the commit reaches the subscriber")
            .expect("append");
        assert!(waiting, "the commit excludes a new snapshot");
        let (_, fence) = tokio::time::timeout(Duration::from_secs(5), later)
            .await
            .expect("new snapshot");
        assert_eq!(fence.sequence, 1);
        assert_eq!(update.sequence, 1);
        assert_eq!(update.update.update_type, UpdateType::Append);
        assert_eq!(update.update.data, vec![event_rows(2..=2)]);
        assert!(futures::poll!(Box::pin(subscriber.recv())).is_pending());
        assert_eq!(event_values(&stored).await, event_values(&source).await);
    }

    #[tokio::test]
    async fn an_append_waits_for_a_dropped_full_refresh_to_commit() {
        let (_dir, catalog, table) = event_cayenne().await;
        let stored = table as Arc<dyn TableProvider>;
        let source = event_memory(event_rows(1..=2));
        let task = event_task(&source, &stored);
        let sink = pause_writes(&task).await;
        // Only the overwrite can remove this row.
        append_rows(&stored, event_rows(0..=0)).await;
        let full = event_append()
            .with_overrides(&super::super::refresh::RefreshOverrides {
                sql: None,
                mode: Some(RefreshMode::Full),
                max_jitter: None,
            })
            .for_run();
        let writer = catalog
            .begin_transaction()
            .await
            .expect("hold the SQLite writer");
        assert!(drop_refresh(&task, &sink, full, PauseWrite::ObserveEnd, 0).await);
        replace_during_commit(&task, &sink, async {
            writer.rollback().await.expect("release writer");
        })
        .await;
        assert_eq!(event_values(&stored).await, event_values(&source).await);
    }

    #[tokio::test]
    async fn repeatedly_replacing_inline_appends_preserves_live_and_reopened_rows() {
        use cayenne::{CayenneTableProviderBuilder, MetadataCatalog};
        let (_dir, catalog, table) = event_cayenne().await;
        let source = event_memory(event_rows(1..=1));
        let stored = Arc::clone(&table) as Arc<dyn TableProvider>;
        let task = event_task(&source, &stored);
        let probe = pause_writes(&task).await;
        let mut cancelled = 0;
        for id in 2..=33 {
            append_rows(&source, event_rows(id..=id)).await;
            let yields =
                [0, 1, 2, 4, 8, 16, 32, 64][usize::try_from((id - 2) % 8).expect("yield index")];
            cancelled += usize::from(
                drop_refresh(
                    &task,
                    &probe,
                    event_append(),
                    PauseWrite::ObserveEnd,
                    yields,
                )
                .await,
            );
            tokio::time::timeout(Duration::from_secs(5), task.run(event_append()))
                .await
                .expect("replacement did not finish")
                .expect("replacement");
        }
        let expected = event_values(&source).await;
        assert_eq!(expected.len(), 33);
        let live = event_values(&stored).await;
        let inline = catalog
            .get_inlined_data_count(table.table_id())
            .await
            .expect("inline rows");
        drop((probe, task, stored, table));
        let reopened: Arc<dyn TableProvider> = Arc::new(
            CayenneTableProviderBuilder::new(
                catalog,
                util::session_state::session_context().runtime_env(),
            )
            .open("events")
            .await
            .expect("reopen"),
        );
        let durable = event_values(&reopened).await;
        assert!(cancelled > 0);
        assert_eq!((&live, &durable), (&expected, &expected));
        assert_eq!(inline, 33);
    }

    async fn append_rows(table: &Arc<dyn TableProvider>, batch: RecordBatch) {
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::clone(table))
            .expect("the table registers");
        ctx.read_batch(batch)
            .expect("the batch reads")
            .write_table("t", datafusion::dataframe::DataFrameWriteOptions::new())
            .await
            .expect("the rows are appended");
    }

    #[tokio::test]
    async fn a_reload_of_an_append_dataset_loads_rows_older_than_its_acceleration() {
        let append = || {
            Refresh::new(RefreshMode::Append)
                .time_column("ts".to_string())
                .time_format(TimeFormat::UnixSeconds)
        };
        assert_eq!(
            ids_after_refresh(append().for_run()).await,
            (7..=12).collect::<Vec<_>>(),
            "an append reads only rows newer than the acceleration's"
        );
        let mut owing = append();
        owing.owe_reload();
        assert_eq!(
            ids_after_refresh(owing.for_run()).await,
            (1..=12).collect::<Vec<_>>()
        );
    }

    /// Tests that `max_timestamp_df` returns the maximum value for integer time columns
    /// (e.g. `unix_seconds` / `unix_millis` time formats) without casting to a Timestamp type.
    #[tokio::test]
    async fn test_max_timestamp_df_integer_time_column() {
        async fn run_test(data_type: DataType, array: Arc<dyn arrow::array::Array>) -> RecordBatch {
            let schema = Arc::new(Schema::new(vec![Field::new("ts", data_type, false)]));
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch created");
            let mem_table =
                Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("mem table created"))
                    as Arc<dyn TableProvider>;

            let ctx = SessionContext::new();
            let df = max_timestamp_df(&mem_table, ctx.clone(), "ts").expect("df created");
            let results = collect(
                df.create_physical_plan()
                    .await
                    .expect("physical plan created"),
                ctx.task_ctx(),
            )
            .await
            .expect("query succeeded");
            results.into_iter().next().expect("at least one batch")
        }

        // Signed Int64: column is returned as Int64.
        let signed_vals = Int64Array::from(vec![100_i64, 200, 50]);
        let batch = run_test(DataType::Int64, Arc::new(signed_vals)).await;
        let max_val = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array")
            .value(0);
        assert_eq!(max_val, 200, "Int64: expected max value 200");

        // Signed Int32: column is returned as Int32.
        let signed_vals = Int32Array::from(vec![10_i32, 30, 20]);
        let batch = run_test(DataType::Int32, Arc::new(signed_vals)).await;
        let max_val = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .expect("Int32Array")
            .value(0);
        assert_eq!(max_val, 30, "Int32: expected max value 30");

        // Unsigned UInt64: column is returned as UInt64.
        let unsigned_vals = UInt64Array::from(vec![1_000_u64, 5_000, 3_000]);
        let batch = run_test(DataType::UInt64, Arc::new(unsigned_vals)).await;
        let max_val = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("UInt64Array")
            .value(0);
        assert_eq!(max_val, 5_000, "UInt64: expected max value 5000");

        // Unsigned UInt32: column is returned as UInt32.
        let unsigned_vals = UInt32Array::from(vec![7_u32, 42, 3]);
        let batch = run_test(DataType::UInt32, Arc::new(unsigned_vals)).await;
        let max_val = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .expect("UInt32Array")
            .value(0);
        assert_eq!(max_val, 42, "UInt32: expected max value 42");
    }

    #[tokio::test]
    async fn test_max_timestamp_df_mixed_case_time_column() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "DateUpdated",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                1_000_000_000,
                3_000_000_000,
                2_000_000_000,
            ]))],
        )
        .expect("batch should be created");

        let mem_table = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
            .expect("mem table should be created");
        let accelerator: Arc<dyn TableProvider> = Arc::new(mem_table);

        let ctx = SessionContext::new();
        let df = max_timestamp_df(&accelerator, ctx.clone(), "DateUpdated")
            .expect("dataframe should be created");
        let results = collect(
            df.create_physical_plan()
                .await
                .expect("physical plan should be created"),
            ctx.task_ctx(),
        )
        .await
        .expect("query should succeed");

        let batch = results.into_iter().next().expect("at least one batch");
        let max_value = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("TimestampNanosecondArray")
            .value(0);
        assert_eq!(max_value, 3_000_000_000);
    }

    /// Verifies that `max_timestamp_df` uses sort+limit on raw string (no CAST)
    /// for utf8 columns, which avoids the Vortex/Cayenne cast kernel issue.
    #[tokio::test]
    async fn test_max_timestamp_df_utf8_no_cast() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "time_col",
            DataType::Utf8,
            false,
        )]));

        let mem_table = MemTable::try_new(Arc::clone(&schema), vec![vec![]])
            .expect("mem table should be created");
        let accelerator: Arc<dyn TableProvider> = Arc::new(mem_table);

        let ctx = SessionContext::new();
        let df = max_timestamp_df(&accelerator, ctx, "time_col").expect("should build df");

        // Verify the plan uses sort+limit on raw string, not Cast or MAX
        let plan_str = format!("{:?}", df.logical_plan());
        assert!(
            !plan_str.contains("Cast("),
            "utf8 column should NOT use Cast, got: {plan_str}"
        );
        assert!(
            plan_str.contains("Sort") && plan_str.contains("Limit"),
            "utf8 column should use Sort+Limit, got: {plan_str}"
        );
    }

    #[tokio::test]
    async fn test_max_timestamp_df_timestamp_sorts_without_cast() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "time_col",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                1_000_000_000,
                3_000_000_000,
                2_000_000_000,
            ]))],
        )
        .expect("batch");

        let mem_table = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])
            .expect("mem table should be created");
        let accelerator: Arc<dyn TableProvider> = Arc::new(mem_table);

        let ctx = SessionContext::new();
        let df = max_timestamp_df(&accelerator, ctx, "time_col").expect("should build df");

        // A cast here would land on the sort key, where `TopK` turns it into a dynamic
        // filter the scan cannot evaluate (#13468).
        let plan_str = format!("{:?}", df.logical_plan());
        assert!(
            !plan_str.contains("Cast("),
            "timestamp column should sort without a cast, got: {plan_str}"
        );
    }

    /// Read a one-column accelerator through `max_timestamp_df` and the same
    /// normalization `timestamp_nanos_for_append_query` applies to the value it returns.
    async fn max_as_nanos(column: ArrayRef) -> i64 {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "time_col",
            column.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column]).expect("batch");
        let mem_table =
            MemTable::try_new(Arc::clone(&schema), vec![vec![batch]]).expect("mem table");
        let accelerator: Arc<dyn TableProvider> = Arc::new(mem_table);

        let df = max_timestamp_df(&accelerator, SessionContext::new(), "time_col")
            .expect("should build df");
        let results = df.collect().await.expect("should collect");
        let result = results.first().expect("one batch");

        temporal_scalar_as_nanos(result.column(0))
            .expect("normalizes to nanoseconds")
            .expect("a non-null value")
    }

    /// 2023-11-14T22:13:20Z as nanoseconds.
    const FIXED_INSTANT_NANOS: i64 = 1_700_000_000_000_000_000;

    #[tokio::test]
    async fn test_max_timestamp_normalizes_every_unit_and_timezone() {
        // Every column holds the same instant in its own unit, so reading a microsecond
        // column as if it were nanoseconds would give a watermark 1000x too small.
        for tz in [None, Some("UTC"), Some("+05:30")] {
            let cases: [ArrayRef; 4] = [
                Arc::new(
                    TimestampSecondArray::from(vec![FIXED_INSTANT_NANOS / 1_000_000_000])
                        .with_timezone_opt(tz),
                ),
                Arc::new(
                    TimestampMillisecondArray::from(vec![FIXED_INSTANT_NANOS / 1_000_000])
                        .with_timezone_opt(tz),
                ),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![FIXED_INSTANT_NANOS / 1_000])
                        .with_timezone_opt(tz),
                ),
                Arc::new(
                    TimestampNanosecondArray::from(vec![FIXED_INSTANT_NANOS]).with_timezone_opt(tz),
                ),
            ];

            for array in cases {
                let data_type = array.data_type().clone();
                assert_eq!(
                    max_as_nanos(array).await,
                    FIXED_INSTANT_NANOS,
                    "{data_type} must normalize to the same instant"
                );
            }
        }
    }

    /// The append path reads `None` as "no watermark" and starts over from the beginning,
    /// so a value that cannot be scaled to nanoseconds has to be an error instead.
    #[test]
    fn test_temporal_scalar_as_nanos_rejects_an_out_of_range_value() {
        let array: ArrayRef = Arc::new(TimestampSecondArray::from(vec![i64::MAX]));
        let err = temporal_scalar_as_nanos(&array).expect_err(
            "a seconds value too large to hold in nanoseconds must not read as no watermark",
        );
        // The strict (`safe: false`) seconds-to-nanoseconds cast is what rejects it,
        // not some unrelated failure on the way.
        assert!(
            matches!(
                &err,
                ArrowError::ArithmeticOverflow(message)
                    if message == "Overflow happened on: 9223372036854775807 * 1000000000"
            ),
            "expected the nanosecond scaling to overflow, got: {err}"
        );
    }

    #[test]
    fn test_temporal_scalar_as_nanos_reads_null_and_empty_as_no_watermark() {
        let null: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>]));
        assert_eq!(
            temporal_scalar_as_nanos(&null).expect("a null value is not an error"),
            None
        );

        let empty: ArrayRef = Arc::new(TimestampMicrosecondArray::from(Vec::<i64>::new()));
        assert_eq!(
            temporal_scalar_as_nanos(&empty).expect("an empty array is not an error"),
            None
        );
    }

    #[tokio::test]
    async fn test_max_timestamp_normalizes_date_columns() {
        // Midnight on the day of `FIXED_INSTANT_NANOS`.
        const DAYS: i32 = 19_675;
        const MIDNIGHT_NANOS: i64 = DAYS as i64 * 86_400 * 1_000_000_000;

        assert_eq!(
            max_as_nanos(Arc::new(Date32Array::from(vec![DAYS]))).await,
            MIDNIGHT_NANOS,
            "Date32 must normalize to midnight of that day"
        );
        assert_eq!(
            max_as_nanos(Arc::new(Date64Array::from(vec![
                i64::from(DAYS) * 86_400_000
            ])))
            .await,
            MIDNIGHT_NANOS,
            "Date64 must normalize to midnight of that day"
        );
    }

    /// Helper: run `max_timestamp_df` on an accelerator and extract the ISO string
    /// from the result, using the same downcast chain as `timestamp_nanos_for_append_query`.
    async fn collect_iso_string_from_max_df(
        accelerator: &Arc<dyn TableProvider>,
        col: &str,
    ) -> Option<String> {
        let ctx = SessionContext::new();
        let df = max_timestamp_df(accelerator, ctx, col).expect("should build df");
        let results = df.collect().await.expect("should collect");
        let result = results.first()?;
        if result.num_rows() == 0 {
            return None;
        }
        let col_array = result.column(0);
        col_array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .and_then(|a| (!a.is_null(0)).then(|| a.value(0).to_string()))
            .or_else(|| {
                col_array
                    .as_any()
                    .downcast_ref::<arrow::array::LargeStringArray>()
                    .and_then(|a| (!a.is_null(0)).then(|| a.value(0).to_string()))
            })
            .or_else(|| {
                col_array
                    .as_any()
                    .downcast_ref::<arrow::array::StringViewArray>()
                    .and_then(|a| (!a.is_null(0)).then(|| a.value(0).to_string()))
            })
    }

    #[tokio::test]
    async fn test_max_timestamp_iso8601_utf8() {
        let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec![
                "2024-01-01T00:00:00",
                "2024-06-15T12:30:00",
                "2024-03-10T08:00:00",
            ]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let val = collect_iso_string_from_max_df(&mem, "t").await;
        assert_eq!(val.as_deref(), Some("2024-06-15T12:30:00"));
    }

    #[tokio::test]
    async fn test_max_timestamp_iso8601_large_utf8() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::LargeUtf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(LargeStringArray::from(vec![
                "2024-01-01T00:00:00",
                "2024-06-15T12:30:00",
                "2024-03-10T08:00:00",
            ]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let val = collect_iso_string_from_max_df(&mem, "t").await;
        assert_eq!(val.as_deref(), Some("2024-06-15T12:30:00"));
    }

    #[tokio::test]
    async fn test_max_timestamp_iso8601_utf8_view() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Utf8View,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringViewArray::from(vec![
                "2024-01-01T00:00:00",
                "2024-06-15T12:30:00",
                "2024-03-10T08:00:00",
            ]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        let val = collect_iso_string_from_max_df(&mem, "t").await;
        assert_eq!(val.as_deref(), Some("2024-06-15T12:30:00"));
    }

    /// Verifies that `max_timestamp_df` does NOT use CAST for integer columns (`UnixSeconds`).
    #[tokio::test]
    async fn test_max_timestamp_df_int64_no_cast() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "time_col",
            DataType::Int64,
            false,
        )]));

        let mem_table = MemTable::try_new(Arc::clone(&schema), vec![vec![]])
            .expect("mem table should be created");
        let accelerator: Arc<dyn TableProvider> = Arc::new(mem_table);

        let ctx = SessionContext::new();
        let df = max_timestamp_df(&accelerator, ctx, "time_col").expect("should build df");

        let plan_str = format!("{:?}", df.logical_plan());
        assert!(
            !plan_str.contains("Cast("),
            "integer column should NOT use Cast, got: {plan_str}"
        );
        assert!(
            plan_str.contains("Sort") && plan_str.contains("Limit"),
            "integer column should use Sort+Limit, got: {plan_str}"
        );
    }

    /// Helper: run `max_timestamp_df` on a numeric accelerator and extract the max
    /// value using the same `arrow::compute::cast` to `Int64` path as
    /// `timestamp_nanos_for_append_query`.
    async fn collect_numeric_from_max_df(
        accelerator: &Arc<dyn TableProvider>,
        col: &str,
    ) -> Option<i64> {
        let ctx = SessionContext::new();
        let df = max_timestamp_df(accelerator, ctx, col).expect("should build df");
        let results = df.collect().await.expect("should collect");
        let result = results.first()?;
        if result.num_rows() == 0 {
            return None;
        }
        let col_array = result.column(0);
        arrow::compute::cast(col_array.as_ref(), &DataType::Int64)
            .ok()
            .and_then(|arr| {
                let int_array = arr.as_any().downcast_ref::<arrow::array::Int64Array>()?;
                if int_array.is_null(0) {
                    return None;
                }
                Some(int_array.value(0))
            })
    }

    #[tokio::test]
    async fn test_max_timestamp_df_int64_extraction() {
        let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![100, 300, 200]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(collect_numeric_from_max_df(&mem, "t").await, Some(300));
    }

    #[tokio::test]
    async fn test_max_timestamp_df_uint64_extraction() {
        let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::UInt64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(UInt64Array::from(vec![100u64, 300, 200]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(collect_numeric_from_max_df(&mem, "t").await, Some(300));
    }

    #[tokio::test]
    async fn test_max_timestamp_df_int32_extraction() {
        let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![100, 300, 200]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(collect_numeric_from_max_df(&mem, "t").await, Some(300));
    }

    #[tokio::test]
    async fn test_max_timestamp_df_uint32_extraction() {
        let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::UInt32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(UInt32Array::from(vec![100u32, 300, 200]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(collect_numeric_from_max_df(&mem, "t").await, Some(300));
    }

    #[tokio::test]
    async fn test_max_timestamp_df_float64_extraction() {
        let schema = Arc::new(Schema::new(vec![Field::new("t", DataType::Float64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![100.0, 300.0, 200.0]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(collect_numeric_from_max_df(&mem, "t").await, Some(300));
    }

    #[tokio::test]
    async fn test_max_timestamp_df_timestamp_ns_extraction() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                1_000_000_000,
                3_000_000_000,
                2_000_000_000,
            ]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(
            collect_numeric_from_max_df(&mem, "t").await,
            Some(3_000_000_000)
        );
    }

    /// When `refresh_sql` selects a column subset, `filter_records` must use the
    /// update data's schema (not the full source schema) to compare incoming rows
    /// against existing rows.
    #[tokio::test]
    async fn test_except_existing_records_column_subset() {
        // Federated (source) schema is wider: ts + id + extra_col
        let federated_schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
            Field::new("id", DataType::Int32, false),
            Field::new("extra_col", DataType::Int32, false),
        ]));
        let federated_batch = RecordBatch::try_new(
            Arc::clone(&federated_schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_000, 2_000, 3_000])),
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![100, 200, 300])),
            ],
        )
        .expect("federated batch");
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&federated_schema), vec![vec![federated_batch]])
                .expect("federated MemTable"),
        ) as Arc<dyn TableProvider>;

        // Accelerator schema is the subset: ts + id (no extra_col)
        let accel_schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
            Field::new("id", DataType::Int32, false),
        ]));
        // Pre-populate the accelerator with one existing row (ts=1000, id=1)
        let existing_batch = RecordBatch::try_new(
            Arc::clone(&accel_schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_000])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .expect("existing batch");
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&accel_schema), vec![vec![existing_batch]])
                .expect("accelerator MemTable"),
        ) as Arc<dyn TableProvider>;

        // Build the RefreshTask with the wider federated schema
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::clone(&federated_table)));
        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("test_subset"),
            federated,
            None,
            Arc::clone(&accelerator),
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        // The refresh must have a time_column so the dedup path is entered.
        // append_overlap of 1s ensures the overlap window includes the existing
        // row at ts=1000ns (query becomes ts > max_ts - 1s = ts > 0).
        let refresh = Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .append_overlap(Duration::from_secs(1));

        // Build the update stream with the SUBSET schema (only ts + id, no extra_col)
        let update_batch = RecordBatch::try_new(
            Arc::clone(&accel_schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_000, 2_000])),
                Arc::new(Int32Array::from(vec![1, 4])),
            ],
        )
        .expect("update batch");
        let update_stream: SendableRecordBatchStream = Box::pin(
            MemoryStream::try_new(vec![update_batch], Arc::clone(&accel_schema), None)
                .expect("update stream"),
        );
        let update = StreamingDataUpdate::new(update_stream, UpdateType::Append);

        let result = task
            .except_existing_records_from(&refresh, update, high_water_mark(&task, &refresh).await)
            .await
            .expect("except_existing_records_from should succeed with column subset");

        let collected = result
            .collect_data()
            .await
            .expect("collecting filtered data should succeed");

        // Row (ts=1000, id=1) matches existing data and should be filtered out.
        // Only row (ts=2000, id=4) should remain.
        assert_eq!(collected.data.len(), 1, "should have one output batch");
        assert_eq!(
            collected.data[0].num_rows(),
            1,
            "should have one row after dedup"
        );
        let id_col = collected.data[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id column should be Int32");
        assert_eq!(id_col.value(0), 4, "remaining row should be id=4");
    }

    #[tokio::test]
    async fn test_max_timestamp_df_timestamp_ns_all_null_returns_none() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                None, None, None,
            ]))],
        )
        .expect("batch");
        let mem = Arc::new(
            MemTable::try_new(schema, vec![vec![batch]]).expect("mem table should be created"),
        ) as Arc<dyn TableProvider>;
        assert_eq!(collect_numeric_from_max_df(&mem, "t").await, None);
    }

    /// Regression test for append refresh dedup with nullable time columns.
    ///
    /// Mixed batches with both non-NULL and NULL timestamps must include existing
    /// NULL-time rows in the anti-join comparison, otherwise a duplicate NULL-time
    /// source row can be appended on repeated refresh or partial-failure recovery.
    #[tokio::test]
    async fn test_except_existing_records_from_nullable_time_column_with_nulls() {
        // Schema with nullable timestamp (the append time_column) + id
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true, // nullable
            ),
            Field::new("id", DataType::Int32, false),
        ]));

        // Accelerator "existing" data: one row with concrete time, one with NULL time
        let existing_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![
                    Some(1_000_000_000i64),
                    None,
                ])),
                Arc::new(Int32Array::from(vec![1, 99])),
            ],
        )
        .expect("existing batch");
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![existing_batch]])
                .expect("accelerator mem table"),
        ) as Arc<dyn TableProvider>;

        // Mirror the construction from the "column subset" test in this module for compatibility.
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("federated mem table"),
        ) as Arc<dyn TableProvider>;
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::clone(&federated_table)));

        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("test_null_time"),
            federated,
            None,
            Arc::clone(&accelerator),
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        // The refresh must have a time_column so the dedup path is entered.
        let refresh = Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .append_overlap(Duration::from_secs(1));

        // Incoming update: (ts=NULL, id=99) is exact duplicate of existing NULL-time row;
        // (ts=2s, id=2) is new.
        let update_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![
                    None,
                    Some(2_000_000_000i64),
                ])),
                Arc::new(Int32Array::from(vec![99, 2])),
            ],
        )
        .expect("update batch");
        let update_stream: SendableRecordBatchStream = Box::pin(
            MemoryStream::try_new(vec![update_batch], Arc::clone(&schema), None)
                .expect("update stream"),
        );
        let update = StreamingDataUpdate::new(update_stream, UpdateType::Append);

        let result = task
            .except_existing_records_from(&refresh, update, high_water_mark(&task, &refresh).await)
            .await
            .expect("except_existing_records_from should succeed with nullable time column");

        let collected = result
            .collect_data()
            .await
            .expect("collecting filtered data should succeed for NULL-time edge case test");

        // After the ACID fix (collecting time IS NULL rows into existing_records for the
        // exact-row comparison): the exact duplicate (ts=NULL, id=99) is now correctly
        // filtered out because the row encoding makes two nulls in the time position
        // equal and the ids match. Only the genuinely new higher-time row remains.
        // This is the comprehensive regression test for the nullable time_column edge
        // case in append refresh dedup. Devil's advocate: we also need to consider
        // whether large numbers of NULL-time rows could cause memory pressure — in
        // practice the "timeless" set is expected to be small relative to the recent tail;
        // if not, a follow-up can add a bounded collection or fall back to on-conflict upsert.
        assert_eq!(
            collected.data.len(),
            1,
            "one output batch after NULL-time dedup fix"
        );
        assert_eq!(
            collected.data[0].num_rows(),
            1,
            "fixed append dedup with nullable time: NULL-time duplicate (id=99) is filtered; \
             only the new higher-time row (id=2) remains. Comprehensive edge-case coverage for recurring ACID task."
        );
        let id_col = collected.data[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id column should be Int32 in NULL-time dedup test");
        assert_eq!(
            id_col.value(0),
            2,
            "remaining row after fix should be the new id=2 (NULL dup was filtered)"
        );
    }

    fn dedup_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("day", DataType::Int32, false),
            Field::new("id", DataType::Int32, false),
        ]))
    }

    fn dedup_batch(schema: &SchemaRef, rows: &[(i32, i32)]) -> RecordBatch {
        let days: Vec<i32> = rows.iter().map(|(day, _)| *day).collect();
        let ids: Vec<i32> = rows.iter().map(|(_, id)| *id).collect();
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from(days)),
                Arc::new(Int32Array::from(ids)),
            ],
        )
        .expect("dedup batch")
    }

    fn dedup_ids(batch: &RecordBatch) -> Vec<i32> {
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id column should be Int32")
            .values()
            .to_vec()
    }

    /// Subtracts one existing batch per element of `existing` from the `update` rows,
    /// returning the `id`s that survived. `update` arrives as a single batch, so this is the
    /// per-batch view of the subtraction; `dedup_surviving_ids_streamed` covers the rest.
    fn dedup_surviving_ids(update: &[(i32, i32)], existing: &[&[(i32, i32)]]) -> Vec<i32> {
        dedup_surviving_ids_streamed(&[update], existing)
    }

    /// Subtracts `existing` from a sequence of `update` batches sharing one `used` set, the
    /// way `except_existing_records_from` drives the whole overlap window.
    fn dedup_surviving_ids_streamed(
        updates: &[&[(i32, i32)]],
        existing: &[&[(i32, i32)]],
    ) -> Vec<i32> {
        let schema = dedup_schema();
        let mut existing_batches = vec![];
        let mut used = vec![];
        for rows in existing {
            let batch = dedup_batch(&schema, rows);
            used.push(vec![false; batch.num_rows()]);
            existing_batches.push(batch);
        }

        let mut surviving = vec![];
        for update in updates {
            let update_batch = dedup_batch(&schema, update);
            let filtered = filter_records(&update_batch, &existing_batches, &schema, &mut used)
                .expect("filter_records should succeed");
            surviving.extend(dedup_ids(&filtered));
        }
        surviving
    }

    /// Regression test for #12499: the dedup is a multiset subtraction, so a row the
    /// accelerator holds once cancels exactly one incoming copy. Set subtraction dropped
    /// every copy, silently losing the legitimately appended one.
    #[test]
    fn filter_records_keeps_the_second_copy_of_a_legitimately_duplicated_row() {
        assert_eq!(
            dedup_surviving_ids(&[(1, 1), (1, 1)], &[&[(1, 1)]]),
            vec![1],
            "the accelerator holds the row once, so only one incoming copy is already stored"
        );
    }

    #[test]
    fn filter_records_cancels_each_existing_row_at_most_once() {
        assert_eq!(
            dedup_surviving_ids(&[(1, 1), (1, 1), (1, 1)], &[&[(1, 1), (1, 1)]]),
            vec![1],
            "two stored copies cancel two of the three incoming copies"
        );
    }

    #[test]
    fn filter_records_consumes_matches_across_existing_batches() {
        assert_eq!(
            dedup_surviving_ids(&[(1, 1), (1, 1), (1, 1)], &[&[(1, 1)], &[(1, 1)]]),
            vec![1],
            "a copy stored in each of two batches cancels two incoming copies"
        );
    }

    #[test]
    fn filter_records_drops_every_incoming_row_the_accelerator_already_holds() {
        assert!(
            dedup_surviving_ids(&[(1, 1), (2, 2)], &[&[(1, 1), (2, 2)]]).is_empty(),
            "an unchanged overlap window must not re-append anything"
        );
    }

    #[test]
    fn filter_records_keeps_rows_the_accelerator_does_not_hold() {
        assert_eq!(
            dedup_surviving_ids(&[(1, 1), (2, 2)], &[&[(1, 1)]]),
            vec![2],
            "only the row already stored is subtracted"
        );
    }

    #[test]
    fn filter_records_keeps_everything_when_the_overlap_window_is_empty() {
        assert_eq!(
            dedup_surviving_ids(&[(1, 1), (1, 1)], &[]),
            vec![1, 1],
            "with nothing stored in the window there is nothing to subtract"
        );
    }

    /// One overlap window arrives as many batches, so a stored row must cancel one incoming
    /// row across the whole stream - not one per batch. Sharing `used` is what makes the
    /// result independent of where the batch boundaries fall.
    #[test]
    fn filter_records_cancels_once_across_the_whole_update_stream() {
        assert_eq!(
            dedup_surviving_ids_streamed(&[&[(1, 1)], &[(1, 1)]], &[&[(1, 1)]]),
            vec![1],
            "the single stored copy is cancelled by the first batch, not again by the second"
        );
    }

    /// A row matched in a later batch must not strand an unused match in an earlier one: the
    /// labelled break leaves the batch loop, and the next incoming row restarts at the first.
    #[test]
    fn filter_records_can_claim_an_earlier_batch_after_matching_a_later_one() {
        assert!(
            dedup_surviving_ids(&[(2, 2), (1, 1)], &[&[(1, 1)], &[(2, 2)]]).is_empty(),
            "both stored rows are claimed whatever order the incoming rows arrive in"
        );
    }

    /// The row encoding makes two NULLs in the same position equal, so a NULL-bearing
    /// row takes part in the subtraction like any other - cancelled once, not once per copy.
    #[test]
    fn filter_records_subtracts_a_null_bearing_row_once() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("day", DataType::Int32, true),
            Field::new("id", DataType::Int32, false),
        ]));
        let null_days = |rows: usize| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![None::<i32>; rows])),
                    Arc::new(Int32Array::from(vec![7; rows])),
                ],
            )
            .expect("null-bearing batch")
        };

        let existing = vec![null_days(1)];
        let mut used = vec![vec![false; 1]];
        let filtered = filter_records(&null_days(2), &existing, &schema, &mut used)
            .expect("filter_records should succeed");

        assert_eq!(
            dedup_ids(&filtered),
            vec![7],
            "the one stored NULL-day row cancels one of the two incoming copies"
        );
    }

    /// The same rows, batched two ways, must subtract to the same thing.
    #[test]
    fn filter_records_is_independent_of_the_update_batch_boundaries() {
        let existing: &[&[(i32, i32)]] = &[&[(1, 1), (1, 1)]];
        let one_batch = dedup_surviving_ids_streamed(&[&[(1, 1), (1, 1), (1, 1)]], existing);
        let split = dedup_surviving_ids_streamed(&[&[(1, 1)], &[(1, 1), (1, 1)]], existing);
        assert_eq!(one_batch, vec![1], "two stored copies cancel two of three");
        assert_eq!(split, one_batch, "batching must not change the result");
    }

    /// Differential test for #15329: the indexed subtraction keeps exactly the incoming
    /// rows the pairwise comparison keeps, and claims exactly the same stored rows, over
    /// seeded streams that repeat rows and mix nulls, `-0.0` and `0.0`, `NaN`, dictionary
    /// values whose keys differ from batch to batch, and empty, null and null-holding lists.
    #[test]
    fn overlap_index_matches_the_pairwise_comparison() {
        use arrow::array::{DictionaryArray, ListArray};
        use arrow::datatypes::Int32Type;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new(
                "tag",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new(
                "items",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
        ]));
        let names = [Some("a"), Some("b"), Some(""), None];
        let scores = [Some(0.0), Some(-0.0), Some(f64::NAN), Some(1.5), None];

        let (mut kept_total, mut cancelled_total) = (0_usize, 0_usize);
        for seed in 1..=200_u64 {
            let mut state = seed;
            let mut next = move |bound: usize| {
                // xorshift64
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                usize::try_from(state % u64::try_from(bound).expect("bound fits u64"))
                    .expect("the remainder fits usize")
            };
            let batch = |next: &mut dyn FnMut(usize) -> usize| {
                let rows = next(12);
                let ids: Vec<Option<i32>> = (0..rows)
                    .map(|_| match next(4) {
                        0 => None,
                        n => Some(i32::try_from(n).expect("small id")),
                    })
                    .collect();
                let row_names: Vec<Option<&str>> =
                    (0..rows).map(|_| names[next(names.len())]).collect();
                let row_scores: Vec<Option<f64>> =
                    (0..rows).map(|_| scores[next(scores.len())]).collect();
                // Each batch builds its own dictionary, so equal values carry different
                // keys in different batches.
                let tags: DictionaryArray<Int32Type> =
                    (0..rows).map(|_| names[next(names.len())]).collect();
                let items = ListArray::from_iter_primitive::<Int32Type, _, _>((0..rows).map(
                    |_| match next(4) {
                        0 => None,
                        1 => Some(vec![]),
                        2 => Some(vec![Some(1), None]),
                        _ => Some(vec![Some(1)]),
                    },
                ));
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int32Array::from(ids)),
                        Arc::new(StringArray::from(row_names)),
                        Arc::new(Float64Array::from(row_scores)),
                        Arc::new(tags),
                        Arc::new(items),
                    ],
                )
                .expect("batch")
            };
            let existing: Vec<RecordBatch> = (0..3).map(|_| batch(&mut next)).collect();
            let incoming: Vec<RecordBatch> = (0..4).map(|_| batch(&mut next)).collect();

            let fresh = || -> Vec<Vec<bool>> {
                existing.iter().map(|b| vec![false; b.num_rows()]).collect()
            };
            let (mut used_pairwise, mut used_indexed) = (fresh(), fresh());
            let mut index = OverlapIndex::try_new(&existing, &schema).expect("index builds");
            for update in &incoming {
                let pairwise = dedup_predicates(update, &existing, &schema, &mut used_pairwise)
                    .expect("pairwise");
                let indexed = index
                    .predicates(update, &schema, &mut used_indexed)
                    .expect("indexed");
                assert_eq!(indexed, pairwise, "kept rows differ for seed {seed}");
                kept_total += pairwise.iter().filter(|keep| **keep).count();
                cancelled_total += pairwise.iter().filter(|keep| !**keep).count();
            }
            assert_eq!(
                used_indexed, used_pairwise,
                "claimed stored rows differ for seed {seed}"
            );
        }
        assert!(
            kept_total > 0 && cancelled_total > 0,
            "the streams must both keep and cancel rows to compare anything: \
             kept {kept_total}, cancelled {cancelled_total}"
        );
    }

    /// End-to-end regression test for #12499 through the append dedup path: the accelerator
    /// holds one copy of a row inside the overlap window while the source now holds two, so
    /// exactly one copy must be appended.
    #[tokio::test]
    async fn test_except_existing_records_from_keeps_a_legitimate_duplicate_append() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
            Field::new("id", DataType::Int32, false),
        ]));

        let existing_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_000])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .expect("existing batch");
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![existing_batch]])
                .expect("accelerator mem table"),
        ) as Arc<dyn TableProvider>;

        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("federated mem table"),
        ) as Arc<dyn TableProvider>;
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::clone(&federated_table)));

        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("test_multiset_append"),
            federated,
            None,
            Arc::clone(&accelerator),
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        // append_overlap keeps the stored row at ts=1000 inside the comparison window.
        let refresh = Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .append_overlap(Duration::from_secs(1));

        // The source legitimately holds the row twice now; one copy is already stored. The
        // copies arrive in separate batches on purpose - that is where dedup state scoped to
        // a single batch would cancel the one stored row twice and drop both.
        let first = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_000])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .expect("first update batch");
        let second = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_000])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .expect("second update batch");
        let update_stream: SendableRecordBatchStream = Box::pin(
            MemoryStream::try_new(vec![first, second], Arc::clone(&schema), None)
                .expect("update stream"),
        );
        let update = StreamingDataUpdate::new(update_stream, UpdateType::Append);

        // The mark the refresh derives, as an append refresh without a day-granular time
        // column does.
        let result = task
            .except_existing_records_from(&refresh, update, high_water_mark(&task, &refresh).await)
            .await
            .expect("except_existing_records_from should succeed");

        let collected = result
            .collect_data()
            .await
            .expect("collecting filtered data should succeed");

        let total_rows: usize = collected.data.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            total_rows, 1,
            "one copy is already stored, so exactly one of the two must be appended"
        );
    }

    /// What a scan of a table asked for.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ScanAsked {
        columns: Vec<String>,
        filters: Vec<String>,
        limit: Option<usize>,
    }

    impl ScanAsked {
        fn of(columns: &[&str], filters: &[&str]) -> Self {
            Self {
                columns: columns.iter().map(ToString::to_string).collect(),
                filters: filters.iter().map(ToString::to_string).collect(),
                limit: None,
            }
        }
    }

    /// A table that keeps what each scan of it asked for.
    #[derive(Debug)]
    struct ScansKept {
        table: Arc<dyn TableProvider>,
        asked: parking_lot::Mutex<Vec<ScanAsked>>,
    }

    impl ScansKept {
        fn over(rows: RecordBatch) -> Arc<Self> {
            Arc::new(Self {
                table: event_memory(rows),
                asked: parking_lot::Mutex::new(Vec::new()),
            })
        }

        /// The scans asked since the last call.
        fn take(&self) -> Vec<ScanAsked> {
            std::mem::take(&mut self.asked.lock())
        }
    }

    #[async_trait::async_trait]
    impl TableProvider for ScansKept {
        fn schema(&self) -> SchemaRef {
            self.table.schema()
        }

        fn table_type(&self) -> TableType {
            self.table.table_type()
        }

        /// Each filter reaches `scan`, and the plan above it still applies it.
        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>>
        {
            Ok(vec![
                datafusion::logical_expr::TableProviderFilterPushDown::Inexact;
                filters.len()
            ])
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            let schema = self.table.schema();
            let columns = match projection {
                Some(projection) => projection
                    .iter()
                    .map(|column| schema.field(*column).name().clone())
                    .collect(),
                None => schema
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect(),
            };
            let mut filters: Vec<String> = filters.iter().map(ToString::to_string).collect();
            filters.sort();
            self.asked.lock().push(ScanAsked {
                columns,
                filters,
                limit,
            });
            self.table.scan(state, projection, &[], limit).await
        }

        async fn insert_into(
            &self,
            state: &dyn Session,
            input: Arc<dyn ExecutionPlan>,
            op: InsertOp,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            self.table.insert_into(state, input, op).await
        }
    }

    /// Rows of an id, a time `ts` and the partition value `part` of that time, or
    /// no partition value.
    fn partitioned_rows(ts: ArrayRef, part: ArrayRef, ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("ts", ts.data_type().clone(), false),
                Field::new("part", part.data_type().clone(), true),
            ])),
            vec![Arc::new(Int64Array::from(ids.to_vec())), ts, part],
        )
        .expect("rows")
    }

    /// Rows of an id, a unix time in seconds and a partition value in seconds.
    fn rows_in_seconds(rows: &[(i64, i64, Option<i64>)]) -> RecordBatch {
        partitioned_rows(
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.2))),
            &rows.iter().map(|row| row.0).collect::<Vec<_>>(),
        )
    }

    /// An append on `ts`, with `part` as its partition column, both in seconds.
    fn partitioned_append() -> Refresh {
        Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .time_format(TimeFormat::UnixSeconds)
            .time_partition_column("part".to_string())
            .time_partition_format(TimeFormat::UnixSeconds)
    }

    /// What one append refresh did.
    #[derive(Debug, PartialEq, Eq)]
    struct AppendSeen {
        /// The filters the source was read with.
        source_filters: Vec<String>,
        /// The ids stored after the refresh.
        stored_ids: Vec<i64>,
        /// The scans of the stored rows that read the time and partition columns
        /// alone: the scans a refresh finds its mark with. The plan applies a
        /// lookup's filter above its scan, so a lookup is a scan of both columns.
        mark_scans: Vec<ScanAsked>,
    }

    /// One append refresh of `stored` from `source`.
    async fn append_once(source: RecordBatch, stored: RecordBatch, refresh: Refresh) -> AppendSeen {
        let source = ScansKept::over(source);
        let stored = ScansKept::over(stored);
        let task = event_task(
            &(Arc::clone(&source) as Arc<dyn TableProvider>),
            &(Arc::clone(&stored) as Arc<dyn TableProvider>),
        );
        task.run(refresh).await.expect("the refresh");

        let mark_scans = stored
            .take()
            .into_iter()
            .filter(|scan| {
                !scan.columns.is_empty()
                    && scan
                        .columns
                        .iter()
                        .all(|column| column == "ts" || column == "part")
            })
            .collect();
        let source_scans = source.take();
        assert_eq!(
            source_scans.len(),
            1,
            "the source is read once: {source_scans:?}"
        );
        let ctx = SessionContext::new();
        let plan = stored
            .table
            .scan(&ctx.state(), Some(&vec![0]), &[], None)
            .await
            .expect("scan of the stored ids");
        let mut stored_ids: Vec<i64> = collect(plan, ctx.task_ctx())
            .await
            .expect("the stored ids")
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64")
                    .values()
                    .to_vec()
            })
            .collect();
        stored_ids.sort_unstable();
        AppendSeen {
            source_filters: source_scans[0].filters.clone(),
            stored_ids,
            mark_scans,
        }
    }

    /// An append with no `refresh_append_overlap` reads the partition bound from the
    /// row its mark comes from: one scan of the stored rows gives both.
    ///
    /// The newest stored row is id 2, at 7,500 s in partition 7,200 s.
    #[tokio::test]
    async fn an_append_reads_its_partition_bound_with_the_newest_stored_time() {
        let stored = [(1, 3_700, Some(3_600)), (2, 7_500, Some(7_200))];
        let mut source = stored.to_vec();
        source.extend([(3, 7_600, Some(7_200)), (4, 11_000, Some(10_800))]);

        let seen = append_once(
            rows_in_seconds(&source),
            rows_in_seconds(&stored),
            partitioned_append(),
        )
        .await;

        assert_eq!(
            seen.source_filters,
            ["part >= Int64(7200) OR part IS NULL", "ts > Int64(7500)"]
        );
        assert_eq!(seen.stored_ids, [1, 2, 3, 4]);
        assert_eq!(seen.mark_scans, [ScanAsked::of(&["ts", "part"], &[])]);
    }

    /// Among stored rows at the newest time, the lowest partition value bounds the
    /// append, whichever of them the table returns first. A row after the mark in
    /// that partition is loaded: id 3, in partition 3,600 s.
    #[tokio::test]
    async fn an_append_is_bounded_by_the_lowest_partition_at_the_newest_stored_time() {
        for stored in [
            [(1, 7_500, Some(7_200)), (2, 7_500, Some(3_600))],
            [(2, 7_500, Some(3_600)), (1, 7_500, Some(7_200))],
        ] {
            let mut source = stored.to_vec();
            source.extend([(3, 7_600, Some(3_600)), (4, 7_700, Some(7_200))]);

            let seen = append_once(
                rows_in_seconds(&source),
                rows_in_seconds(&stored),
                partitioned_append(),
            )
            .await;

            assert_eq!(
                seen.source_filters,
                ["part >= Int64(3600) OR part IS NULL", "ts > Int64(7500)"],
                "stored {stored:?}"
            );
            assert_eq!(seen.stored_ids, [1, 2, 3, 4], "stored {stored:?}");
            assert_eq!(
                seen.mark_scans,
                [ScanAsked::of(&["ts", "part"], &[])],
                "stored {stored:?}"
            );
        }
    }

    /// A newest stored row with no partition value gives no bound, and an older
    /// row's partition is not taken in its place: id 3, after the mark in a lower
    /// partition than id 1, is loaded. Beside a row at the same time that has a
    /// partition value, that value is the bound.
    #[tokio::test]
    async fn an_append_has_no_partition_bound_when_the_newest_stored_row_has_no_partition() {
        let stored = [(1, 7_400, Some(7_200)), (2, 7_500, None)];
        let mut source = stored.to_vec();
        source.push((3, 7_600, Some(3_600)));
        let seen = append_once(
            rows_in_seconds(&source),
            rows_in_seconds(&stored),
            partitioned_append(),
        )
        .await;
        assert_eq!(seen.source_filters, ["ts > Int64(7500)"]);
        assert_eq!(seen.stored_ids, [1, 2, 3]);
        assert_eq!(seen.mark_scans, [ScanAsked::of(&["ts", "part"], &[])]);

        for stored in [
            [(1, 7_500, None), (2, 7_500, Some(3_600))],
            [(2, 7_500, Some(3_600)), (1, 7_500, None)],
        ] {
            let mut source = stored.to_vec();
            source.push((3, 7_600, Some(3_600)));
            let seen = append_once(
                rows_in_seconds(&source),
                rows_in_seconds(&stored),
                partitioned_append(),
            )
            .await;
            assert_eq!(
                seen.source_filters,
                ["part >= Int64(3600) OR part IS NULL", "ts > Int64(7500)"],
                "stored {stored:?}"
            );
            assert_eq!(seen.stored_ids, [1, 2, 3], "stored {stored:?}");
            assert_eq!(
                seen.mark_scans,
                [ScanAsked::of(&["ts", "part"], &[])],
                "stored {stored:?}"
            );
        }
    }

    /// A newest stored row whose partition value is not a time gives no bound: id 3,
    /// after the mark in an earlier partition than id 1, is loaded.
    #[tokio::test]
    async fn an_append_has_no_partition_bound_when_the_newest_partition_value_is_not_a_time() {
        let rows = |rows: &[(i64, i64, &str)]| {
            partitioned_rows(
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
                &rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )
        };
        let stored = [(1, 7_400, "1970-01-01T02:00:00Z"), (2, 7_500, "not a time")];
        let mut source = stored.to_vec();
        source.push((3, 7_600, "1970-01-01T01:00:00Z"));

        let seen = append_once(
            rows(&source),
            rows(&stored),
            Refresh::new(RefreshMode::Append)
                .time_column("ts".to_string())
                .time_format(TimeFormat::UnixSeconds)
                .time_partition_column("part".to_string())
                .time_partition_format(TimeFormat::ISO8601),
        )
        .await;

        assert_eq!(seen.source_filters, ["ts > Int64(7500)"]);
        assert_eq!(seen.stored_ids, [1, 2, 3]);
        assert_eq!(seen.mark_scans, [ScanAsked::of(&["ts", "part"], &[])]);
    }

    /// A float unix time is after the whole second its mark is rounded down to, so
    /// the newest stored row does not bound the partition: the newest row at or
    /// before the mark does, and it is looked for. Id 3, after the mark in a
    /// partition between the two stored rows', is loaded.
    #[tokio::test]
    async fn an_append_looks_for_its_partition_bound_when_the_newest_row_is_after_the_mark() {
        let rows = |rows: &[(i64, f64, i64)]| {
            partitioned_rows(
                Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                &rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )
        };
        let stored = [(1, 99.0, 60), (2, 100.75, 90)];
        let mut source = stored.to_vec();
        source.push((3, 100.5, 75));

        let seen = append_once(rows(&source), rows(&stored), partitioned_append()).await;

        assert_eq!(
            seen.source_filters,
            ["part >= Int64(60) OR part IS NULL", "ts > Float64(100)"]
        );
        assert_eq!(seen.stored_ids, [1, 2, 3]);
        assert_eq!(
            seen.mark_scans,
            [
                ScanAsked::of(&["ts", "part"], &[]),
                ScanAsked::of(&["ts", "part"], &[]),
            ]
        );
    }

    /// With a `refresh_append_overlap` the mark is before the newest stored time,
    /// so the row that bounds the partition is looked for, and the newest time is
    /// read alone. The mark is 7,400 s; the newest row at or before it is id 1.
    #[tokio::test]
    async fn an_append_with_an_overlap_looks_for_its_partition_bound() {
        let stored = [(1, 3_700, Some(3_600)), (2, 7_500, Some(7_200))];
        let mut source = stored.to_vec();
        source.push((3, 7_450, Some(7_200)));

        let seen = append_once(
            rows_in_seconds(&source),
            rows_in_seconds(&stored),
            partitioned_append().append_overlap(Duration::from_secs(100)),
        )
        .await;

        assert_eq!(
            seen.source_filters,
            ["part >= Int64(3600) OR part IS NULL", "ts > Int64(7400)"]
        );
        assert_eq!(seen.stored_ids, [1, 2, 3]);
        assert_eq!(
            seen.mark_scans,
            [
                ScanAsked::of(&["ts"], &[]),
                ScanAsked::of(&["ts", "part"], &[]),
            ]
        );
    }

    /// An append with no partition column finds its mark as [`max_timestamp_df`]
    /// does: one scan of the stored rows, of the time column alone.
    #[tokio::test]
    async fn an_append_with_no_partition_column_reads_the_time_column_alone() {
        let stored = [(1, 3_700, Some(3_600)), (2, 7_500, Some(7_200))];
        let mut source = stored.to_vec();
        source.push((3, 7_600, Some(3_600)));

        let seen = append_once(
            rows_in_seconds(&source),
            rows_in_seconds(&stored),
            Refresh::new(RefreshMode::Append)
                .time_column("ts".to_string())
                .time_format(TimeFormat::UnixSeconds),
        )
        .await;

        let newest_time = ScansKept::over(rows_in_seconds(&stored));
        max_timestamp_df(
            &(Arc::clone(&newest_time) as Arc<dyn TableProvider>),
            SessionContext::new(),
            "ts",
        )
        .expect("the newest time query")
        .collect()
        .await
        .expect("the newest time");
        let newest_time = newest_time.take();

        assert_eq!(seen.source_filters, ["ts > Int64(7500)"]);
        assert_eq!(seen.stored_ids, [1, 2, 3]);
        assert_eq!(newest_time, [ScanAsked::of(&["ts"], &[])]);
        assert_eq!(seen.mark_scans, newest_time);
    }

    /// The partition bound read with the newest stored time is the one the lookup of
    /// the stored rows at or before the mark finds, and the one the rows give: the
    /// lowest partition value among the rows at the newest time, or none when they
    /// have no partition value.
    ///
    /// Each case stores 1 to 12 rows whose times are drawn from four values, so rows
    /// share a time, and one partition value in two is NULL.
    #[tokio::test]
    async fn the_partition_bound_read_with_the_newest_time_is_the_one_a_lookup_finds() {
        fn next(state: &mut u64) -> u64 {
            *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = *state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        let seed = 0x0001_7896_u64;
        eprintln!("seed {seed:#x}");
        let mut state = seed;
        let (mut bounded, mut unbounded) = (0, 0);
        for case in 0..200 {
            let count = 1 + next(&mut state) % 12;
            let rows: Vec<(i64, i64, Option<i64>)> = (0..count)
                .map(|id| {
                    let ts = 7_000 + 100 * i64::try_from(next(&mut state) % 4).expect("a time");
                    let part = next(&mut state)
                        .is_multiple_of(2)
                        .then(|| 600 * i64::try_from(next(&mut state) % 8).expect("a partition"));
                    (i64::try_from(id).expect("an id"), ts, part)
                })
                .collect();
            let newest_time = rows.iter().map(|row| row.1).max().expect("a row");
            let expected = rows
                .iter()
                .filter(|row| row.1 == newest_time)
                .filter_map(|row| row.2)
                .min()
                .map_or(PartitionMark::Unbounded, |part| {
                    PartitionMark::At(i128::from(part) * 1_000_000_000)
                });

            let stored = event_memory(rows_in_seconds(&rows));
            let task = event_task(&event_memory(rows_in_seconds(&[])), &stored);
            let refresh = partitioned_append();
            let newest = task
                .newest_stored(&refresh, PartitionOfNewestRow::Read)
                .await
                .expect("the stored rows are read")
                .expect("a stored time");

            assert_eq!(
                newest,
                NewestStored {
                    mark: i128::from(newest_time) * 1_000_000_000,
                    partition: Some(expected),
                },
                "case {case}: rows {rows:?}"
            );
            assert_eq!(
                task.partition_mark(&refresh, newest.mark)
                    .await
                    .expect("the lookup"),
                expected,
                "case {case}: the lookup, rows {rows:?}"
            );
            match expected {
                PartitionMark::At(_) => bounded += 1,
                PartitionMark::Unbounded => unbounded += 1,
            }
        }
        assert!(
            bounded >= 20 && unbounded >= 20,
            "{bounded} cases with a bound and {unbounded} without"
        );
    }

    /// Rows of an id, an ISO 8601 text time and an ISO 8601 text partition value.
    fn rows_in_text(rows: &[(i64, &str, Option<&str>)]) -> RecordBatch {
        partitioned_rows(
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter(rows.iter().map(|row| row.2))),
            &rows.iter().map(|row| row.0).collect::<Vec<_>>(),
        )
    }

    /// An append on `ts`, with `part` as its partition column, both ISO 8601 text.
    fn text_append() -> Refresh {
        Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .time_format(TimeFormat::ISO8601)
            .time_partition_column("part".to_string())
            .time_partition_format(TimeFormat::ISO8601)
    }

    /// The task of an acceleration that stores `stored`.
    fn task_storing(stored: RecordBatch) -> RefreshTask {
        let source = event_memory(stored.clone());
        event_task(&source, &event_memory(stored))
    }

    // Nanoseconds since 1970 of the instants the stored rows below name, counted
    // from the calendar and not read back from the parser under test.
    const SECOND: i128 = 1_000_000_000;
    /// 2031-04-30T00:00:00Z.
    const APR_30: i128 = 1_935_273_600 * SECOND;
    /// 2031-05-01T00:00:00Z.
    const MAY_1: i128 = 1_935_360_000 * SECOND;
    /// 2031-05-01T12:00:00Z.
    const MAY_1_NOON: i128 = 1_935_403_200 * SECOND;
    /// 2031-05-02T01:00:00Z.
    const MAY_2_0100: i128 = 1_935_450_000 * SECOND;
    /// 2031-05-02T06:00:00Z.
    const MAY_2_0600: i128 = 1_935_468_000 * SECOND;

    /// Stored rows whose order by text is not the order of the instants they name.
    struct TextCase {
        name: &'static str,
        stored: [(i64, &'static str, Option<&'static str>); 2],
        /// A row of the source after the mark, in the earliest partition a row after
        /// it can be in.
        later: (i64, &'static str, Option<&'static str>),
        /// The instant the last stored time by text names: the mark.
        mark: i128,
        /// The earliest partition among the stored rows at the mark.
        partition: i128,
    }

    fn text_cases() -> Vec<TextCase> {
        vec![
            TextCase {
                name: "two partitions one instant apart, spelled with two offsets",
                stored: [
                    (1, "2031-05-02T06:00:00Z", Some("2031-05-02T01:00:00Z")),
                    (2, "2031-05-02T06:00:00Z", Some("2031-05-02T00:00:00-02:00")),
                ],
                later: (3, "2031-05-02T07:00:00Z", Some("2031-05-02T01:30:00Z")),
                mark: MAY_2_0600,
                partition: MAY_2_0100,
            },
            TextCase {
                name: "one instant spelled with `+00:00` and with `Z`",
                stored: [
                    (1, "2031-05-01T12:00:00+00:00", Some("2031-04-30")),
                    (2, "2031-05-01T12:00:00Z", Some("2031-05-01")),
                ],
                later: (3, "2031-05-01T13:00:00Z", Some("2031-04-30")),
                mark: MAY_1_NOON,
                partition: APR_30,
            },
            TextCase {
                name: "lower-case `t` and `z`",
                stored: [
                    (1, "2031-05-01T12:00:00Z", Some("2031-04-30")),
                    (2, "2031-05-01t12:00:00z", Some("2031-05-01")),
                ],
                later: (3, "2031-05-01T13:00:00Z", Some("2031-04-30")),
                mark: MAY_1_NOON,
                partition: APR_30,
            },
            TextCase {
                name: "a space for the `T`",
                stored: [
                    (1, "2031-05-01 12:00:00Z", Some("2031-04-30")),
                    (2, "2031-05-01T12:00:00Z", Some("2031-05-01")),
                ],
                later: (3, "2031-05-01T13:00:00Z", Some("2031-04-30")),
                mark: MAY_1_NOON,
                partition: APR_30,
            },
            TextCase {
                name: "the compact spelling, which sorts after every other of its year",
                stored: [
                    (1, "2031-05-01T12:00:00Z", Some("2031-04-30")),
                    (2, "20310501T120000Z", Some("2031-05-01")),
                ],
                later: (3, "2031-05-01T13:00:00Z", Some("2031-04-30")),
                mark: MAY_1_NOON,
                partition: APR_30,
            },
            // The last text is not the newest instant in the two cases below: the mark
            // is behind the newest stored row, and the bound is of the rows at the mark.
            TextCase {
                name: "a fraction of a second, which sorts before the whole second",
                stored: [
                    (1, "2031-05-01T12:00:00Z", Some("2031-04-30")),
                    (2, "2031-05-01T12:00:00.5Z", Some("2031-05-01")),
                ],
                later: (3, "2031-05-01T13:00:00Z", Some("2031-05-01")),
                mark: MAY_1_NOON,
                partition: APR_30,
            },
            TextCase {
                name: "an offset that sorts its instant before an earlier one",
                stored: [
                    (1, "2031-05-01T23:00:00-05:00", Some("2031-05-02")),
                    (2, "2031-05-02T01:00:00Z", Some("2031-05-01")),
                ],
                // After the mark and before the newest stored instant, 04:00Z.
                later: (3, "2031-05-02T02:00:00Z", Some("2031-05-01")),
                mark: MAY_2_0100,
                partition: MAY_1,
            },
        ]
    }

    /// The mark of a text time column is the instant its last value by text names,
    /// read with a partition bound or alone. The bound is the earliest partition
    /// among the stored rows at that instant, whatever their texts sort as.
    #[tokio::test]
    async fn text_columns_are_bounded_by_the_earliest_partition_at_the_instant_of_the_last_text() {
        for case in text_cases() {
            let task = task_storing(rows_in_text(&case.stored));

            assert_eq!(
                task.newest_stored(&text_append(), PartitionOfNewestRow::Read)
                    .await
                    .expect("the newest stored row"),
                Some(NewestStored {
                    mark: case.mark,
                    partition: Some(PartitionMark::At(case.partition)),
                }),
                "{}",
                case.name
            );
            assert_eq!(
                task.timestamp_nanos_for_append_query(&text_append())
                    .await
                    .expect("the newest stored time"),
                Some(case.mark),
                "{}, the time alone",
                case.name
            );
        }
    }

    /// The partition bound at a mark is read from the rows at the instant of the last
    /// text at or before it: the mark is a second after each case's own, and a row a
    /// day later is after it.
    #[tokio::test]
    async fn the_partition_bound_at_a_mark_of_text_columns_is_read_at_the_instant_of_the_last_text()
    {
        for case in text_cases() {
            let mut stored = case.stored.to_vec();
            stored.push((9, "2031-05-04T00:00:00Z", Some("2031-05-04")));
            let task = task_storing(rows_in_text(&stored));

            assert_eq!(
                task.partition_mark(&text_append(), case.mark + SECOND)
                    .await
                    .expect("the partition bound"),
                PartitionMark::At(case.partition),
                "{}",
                case.name
            );
        }
    }

    /// An append loads a row after the mark in the earliest partition a row after it
    /// can be in: id 3 of each case.
    #[tokio::test]
    async fn an_append_on_text_columns_loads_a_later_row_of_the_earliest_partition() {
        for case in text_cases() {
            let mut source = case.stored.to_vec();
            source.push(case.later);

            let seen = append_once(
                rows_in_text(&source),
                rows_in_text(&case.stored),
                text_append(),
            )
            .await;

            assert_eq!(seen.stored_ids, [1, 2, 3], "{}", case.name);
        }
    }

    /// With a `refresh_append_overlap` the bound is looked up at the mark, ten
    /// seconds before the newest stored row (id 8). The last text at or before it is
    /// id 2's, ids 1 and 2 are at its instant, and id 3 is after the mark in the
    /// earlier of their partitions.
    #[tokio::test]
    async fn an_append_with_an_overlap_on_text_columns_loads_a_later_row_of_the_earliest_partition()
    {
        let stored = [
            (1, "2031-05-01T12:00:00+00:00", Some("2031-04-30")),
            (2, "2031-05-01T12:00:00Z", Some("2031-05-01")),
            (8, "2031-05-01T12:00:30Z", Some("2031-05-01")),
        ];
        let mut source = stored.to_vec();
        source.push((3, "2031-05-01T12:00:25Z", Some("2031-04-30")));

        let seen = append_once(
            rows_in_text(&source),
            rows_in_text(&stored),
            text_append().append_overlap(Duration::from_secs(10)),
        )
        .await;

        assert_eq!(seen.stored_ids, [1, 2, 3, 8]);
    }

    /// A text time column with no partition column is read once, for its last value
    /// by text.
    #[tokio::test]
    async fn an_append_on_a_text_time_column_alone_reads_the_stored_rows_once() {
        let stored = [
            (1, "2031-05-01T23:00:00-05:00", Some("2031-05-02")),
            (2, "2031-05-02T01:00:00Z", Some("2031-05-01")),
        ];
        let mut source = stored.to_vec();
        source.push((3, "2031-05-02T02:00:00Z", Some("2031-05-01")));

        let seen = append_once(
            rows_in_text(&source),
            rows_in_text(&stored),
            Refresh::new(RefreshMode::Append)
                .time_column("ts".to_string())
                .time_format(TimeFormat::ISO8601),
        )
        .await;

        assert_eq!(seen.stored_ids, [1, 2, 3]);
        assert_eq!(seen.mark_scans, [ScanAsked::of(&["ts"], &[])]);
    }

    /// A stored value that is not a time leaves the partition without a bound and
    /// the refresh running: the partition value of a row at the mark (id 2, the mark
    /// in another spelling), and a time among the rows read for it (id 2 again, on
    /// the mark's day).
    #[tokio::test]
    async fn a_stored_text_that_is_not_a_time_leaves_the_partition_unbounded() {
        for (case, unreadable) in [
            (
                "the partition value",
                (2, "2031-05-01T12:00:00+00:00", Some("not-a-date")),
            ),
            ("the time", (2, "2031-05-01T00:99:00Z", Some("2031-04-30"))),
        ] {
            let stored = [(1, "2031-05-01T12:00:00Z", Some("2031-05-01")), unreadable];

            assert_eq!(
                task_storing(rows_in_text(&stored))
                    .newest_stored(&text_append(), PartitionOfNewestRow::Read)
                    .await
                    .expect("the newest stored row"),
                Some(NewestStored {
                    mark: MAY_1_NOON,
                    partition: Some(PartitionMark::Unbounded),
                }),
                "{case}"
            );
        }
    }

    /// A stored row at the instant of the mark with no partition value leaves the
    /// partition without a bound, whichever spelling is the last by text: id 3,
    /// after the mark and in a partition before the one stored value, is loaded.
    #[tokio::test]
    async fn a_null_partition_at_the_instant_of_the_mark_leaves_the_partition_unbounded() {
        for (case, with_a_value, with_none) in [
            (
                "the last text holds no partition value",
                "2031-05-01T12:00:00+00:00",
                "2031-05-01T12:00:00Z",
            ),
            (
                "the last text holds the partition value",
                "2031-05-01T12:00:00Z",
                "2031-05-01T12:00:00+00:00",
            ),
            (
                "one spelling",
                "2031-05-01T12:00:00Z",
                "2031-05-01T12:00:00Z",
            ),
        ] {
            let stored = [(1, with_a_value, Some("2031-05-01")), (2, with_none, None)];

            assert_eq!(
                task_storing(rows_in_text(&stored))
                    .newest_stored(&text_append(), PartitionOfNewestRow::Read)
                    .await
                    .expect("the newest stored row"),
                Some(NewestStored {
                    mark: MAY_1_NOON,
                    partition: Some(PartitionMark::Unbounded),
                }),
                "{case}"
            );

            let mut source = stored.to_vec();
            source.push((3, "2031-05-01T13:00:00Z", Some("2031-04-30")));
            let seen =
                append_once(rows_in_text(&source), rows_in_text(&stored), text_append()).await;
            assert_eq!(seen.stored_ids, [1, 2, 3], "{case}");
        }
    }

    /// Rows of an id, a unix time in seconds and an ISO 8601 text partition value.
    fn rows_in_seconds_with_text_partition(rows: &[(i64, i128, Option<&str>)]) -> RecordBatch {
        partitioned_rows(
            Arc::new(Int64Array::from_iter_values(
                rows.iter()
                    .map(|row| i64::try_from(row.1 / SECOND).expect("seconds fit")),
            )),
            Arc::new(StringArray::from_iter(rows.iter().map(|row| row.2))),
            &rows.iter().map(|row| row.0).collect::<Vec<_>>(),
        )
    }

    /// An append on `ts` in seconds, with `part` as its ISO 8601 text partition column.
    fn seconds_append_with_text_partition() -> Refresh {
        Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .time_format(TimeFormat::UnixSeconds)
            .time_partition_column("part".to_string())
            .time_partition_format(TimeFormat::ISO8601)
    }

    /// A time column that is not text sorts as its instants, and a text partition
    /// column beside it does not: of two rows at the newest time, the one whose
    /// partition text sorts first (`00:00:00-02:00`, which is 02:00Z) is not in the
    /// earliest partition (01:00Z). The rows at that time are read for the instants
    /// they name, and id 3, after the mark in a partition between the two, is loaded.
    #[tokio::test]
    async fn a_text_partition_beside_a_numeric_time_is_bounded_by_its_earliest_instant() {
        let stored = [
            (1, MAY_2_0600, Some("2031-05-02T01:00:00Z")),
            (2, MAY_2_0600, Some("2031-05-02T00:00:00-02:00")),
        ];
        let mut source = stored.to_vec();
        source.push((3, MAY_2_0600 + 3_600 * SECOND, Some("2031-05-02T01:30:00Z")));

        assert_eq!(
            task_storing(rows_in_seconds_with_text_partition(&stored))
                .newest_stored(
                    &seconds_append_with_text_partition(),
                    PartitionOfNewestRow::Read
                )
                .await
                .expect("the newest stored row"),
            Some(NewestStored {
                mark: MAY_2_0600,
                partition: Some(PartitionMark::At(MAY_2_0100)),
            }),
        );
        assert_eq!(
            task_storing(rows_in_seconds_with_text_partition(&stored))
                .partition_mark(&seconds_append_with_text_partition(), MAY_2_0600 + SECOND)
                .await
                .expect("the partition bound"),
            PartitionMark::At(MAY_2_0100),
        );

        let seen = append_once(
            rows_in_seconds_with_text_partition(&source),
            rows_in_seconds_with_text_partition(&stored),
            seconds_append_with_text_partition(),
        )
        .await;
        assert_eq!(seen.stored_ids, [1, 2, 3]);
        assert_eq!(seen.mark_scans.len(), 2, "{:?}", seen.mark_scans);
    }

    /// One row at the newest time holds the lowest partition value of that time, so
    /// the read that finds it is the only one: no second row is at its time.
    #[tokio::test]
    async fn a_text_partition_of_the_only_row_at_the_newest_time_is_read_with_it() {
        let stored = [
            (1, MAY_2_0600 - SECOND, Some("2031-05-02T00:00:00-02:00")),
            (2, MAY_2_0600, Some("2031-05-02T01:00:00Z")),
        ];
        let mut source = stored.to_vec();
        source.push((3, MAY_2_0600 + 3_600 * SECOND, Some("2031-05-02T01:30:00Z")));

        let seen = append_once(
            rows_in_seconds_with_text_partition(&source),
            rows_in_seconds_with_text_partition(&stored),
            seconds_append_with_text_partition(),
        )
        .await;

        assert_eq!(seen.stored_ids, [1, 2, 3]);
        assert_eq!(seen.mark_scans, [ScanAsked::of(&["ts", "part"], &[])]);
    }

    /// What [`RowsAtInstant`] read, in words.
    fn partition_read(rows: &RowsAtInstant) -> String {
        match rows.partition() {
            PartitionAtInstant::NoValue => "no value".to_string(),
            PartitionAtInstant::Instant(instant) => format!("instant {instant}"),
            PartitionAtInstant::Lowest(value) => format!(
                "lowest {}",
                arrow::util::display::array_value_to_string(value, 0).expect("a value")
            ),
            PartitionAtInstant::NotATime => "not a time".to_string(),
        }
    }

    fn text(values: &[Option<&str>]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }

    /// The rows at an instant are found across batches, spellings and string types.
    /// Rows before and after it and NULL times are passed over, with the partition
    /// values they hold. A row at the instant with no partition value leaves no
    /// bound.
    #[test]
    fn the_rows_at_an_instant_are_read_across_batches() {
        let mut rows = RowsAtInstant::default();
        // A row before the instant in an earlier partition, one at it, a NULL time.
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec![
                Some("2031-05-01T11:00:00Z"),
                Some("2031-05-01T12:00:00Z"),
                None,
            ]),
            &text(&[Some("2031-04-29"), Some("2031-05-01"), Some("2031-04-28")]),
        )
        .expect("the first batch");
        assert_eq!(partition_read(&rows), format!("instant {MAY_1}"));

        // The instant in another spelling and string type, in an earlier partition,
        // beside a row after it in an earlier one still.
        rows.read(
            MAY_1_NOON,
            &LargeStringArray::from(vec!["2031-05-01T08:00:00-04:00", "2031-05-01T12:00:00.5Z"]),
            &(Arc::new(StringViewArray::from(vec![
                Some("2031-04-30"),
                Some("2031-04-29"),
            ])) as ArrayRef),
        )
        .expect("the second batch");
        assert_eq!(partition_read(&rows), format!("instant {APR_30}"));

        // A later partition is not lower, and a row before the instant with no
        // partition value is not at it.
        rows.read(
            MAY_1_NOON,
            &StringViewArray::from(vec!["20310501T120000Z", "2031-05-01t11:00:00z"]),
            &text(&[Some("2031-05-02"), None]),
        )
        .expect("the third batch");
        assert_eq!(partition_read(&rows), format!("instant {APR_30}"));

        // A row at the instant with no partition value leaves no bound, and no later
        // batch brings one back.
        rows.read(
            MAY_1_NOON,
            &StringViewArray::from(vec!["2031-05-01t12:00:00z"]),
            &text(&[None]),
        )
        .expect("the fourth batch");
        assert_eq!(partition_read(&rows), "no value");
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec!["2031-05-01T12:00:00Z"]),
            &text(&[Some("2031-04-29")]),
        )
        .expect("the fifth batch");
        assert_eq!(partition_read(&rows), "no value");

        let mut none_with_a_value = RowsAtInstant::default();
        none_with_a_value
            .read(
                MAY_1_NOON,
                &StringArray::from(vec!["2031-05-01T12:00:00.5Z", "2031-05-01T12:00:00Z"]),
                &text(&[Some("2031-04-30"), None]),
            )
            .expect("the batch");
        assert_eq!(partition_read(&none_with_a_value), "no value");
    }

    /// A partition value that is not a time counts only on a row at the instant, and
    /// from then on no later batch gives a bound. A time that is not a time leaves no
    /// bound either, whichever row holds it.
    #[test]
    fn a_value_that_is_not_a_time_gives_no_partition_bound() {
        let mut rows = RowsAtInstant::default();
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec!["2031-05-01T11:00:00Z", "2031-05-01T12:00:00Z"]),
            &text(&[Some("not-a-date"), Some("2031-05-01")]),
        )
        .expect("an older row with a partition value that is not a time");
        assert_eq!(partition_read(&rows), format!("instant {MAY_1}"));

        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec!["2031-05-01T12:00:00+00:00"]),
            &text(&[Some("2031-02-30")]),
        )
        .expect("a row at the instant with one");
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec!["2031-05-01T12:00:00Z"]),
            &text(&[Some("2031-04-30")]),
        )
        .expect("another row at the instant");
        assert_eq!(partition_read(&rows), "not a time");

        let mut rows = RowsAtInstant::default();
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec!["2031-05-01T12:00:00Z", "2031-05-01T25:00:00Z"]),
            &text(&[Some("2031-05-01"), Some("2031-05-01")]),
        )
        .expect("a time that is not a time");
        assert_eq!(partition_read(&rows), "not a time");
    }

    /// A partition column that is not text keeps its own order: the lowest value
    /// among the rows at the instant, across batches. A row at the instant of a text
    /// time column with no partition value leaves no bound; among rows the caller
    /// selected at one time, a NULL is passed over.
    #[test]
    fn the_lowest_partition_of_a_column_that_is_not_text_is_by_its_own_order() {
        let dates = |days: &[Option<i32>]| Arc::new(Date32Array::from(days.to_vec())) as ArrayRef;
        let mut rows = RowsAtInstant::default();
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec![
                "2031-05-01T12:00:00Z",
                "2031-05-01T12:00:00+00:00",
                "2031-05-01T13:00:00Z",
                "2031-05-01T11:00:00Z",
            ]),
            &dates(&[Some(22_401), Some(22_400), None, Some(22_000)]),
        )
        .expect("the first batch");
        assert_eq!(partition_read(&rows), "lowest 2031-05-01");

        // A lower value in a later batch replaces it, and a higher one does not.
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec!["2031-05-01T08:00:00-04:00"]),
            &dates(&[Some(22_399)]),
        )
        .expect("the second batch");
        assert_eq!(partition_read(&rows), "lowest 2031-04-30");
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec!["2031-05-01T12:00:00Z"]),
            &dates(&[Some(22_402)]),
        )
        .expect("the third batch");
        assert_eq!(partition_read(&rows), "lowest 2031-04-30");
        rows.read(
            MAY_1_NOON,
            &StringArray::from(vec!["2031-05-01T12:00:00.000Z"]),
            &dates(&[None]),
        )
        .expect("the fourth batch");
        assert_eq!(partition_read(&rows), "no value");

        // Rows the caller selected at one time are read for their partitions alone.
        let mut at_one_time = RowsAtInstant::default();
        at_one_time
            .read_partitions(&text(&[Some("2031-05-02T01:00:00Z"), None]))
            .expect("the first batch");
        at_one_time
            .read_partitions(&text(&[Some("2031-05-02T00:00:00-02:00")]))
            .expect("the second batch");
        assert_eq!(
            partition_read(&at_one_time),
            format!("instant {MAY_2_0100}")
        );
    }

    /// An acceleration holding two rows, at `ts = 1_000` and `ts = 2_000`.
    fn task_with_two_stored_rows() -> RefreshTask {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
            Field::new("id", DataType::Int32, false),
        ]));
        let stored = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_000, 2_000])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        )
        .expect("stored batch");
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![stored]])
                .expect("accelerator mem table"),
        ) as Arc<dyn TableProvider>;
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("federated mem table"),
        ) as Arc<dyn TableProvider>;
        RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("test_two_stored_rows"),
            Arc::new(FederatedTable::new_unchecked(federated_table)),
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build()
    }

    async fn compared_row_count(
        task: &RefreshTask,
        refresh: &Refresh,
        stored_from: StoredRowsFrom,
    ) -> usize {
        let converter = task
            .get_accelerator_filter_converter(refresh)
            .expect("the time column has a filter converter");
        task.stored_rows_to_compare(refresh, &converter, stored_from, &[])
            .await
            .expect("the comparison set is read")
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    /// Regression test for #15329: the source reads strictly after the high-water mark,
    /// so no stored row at the mark is compared.
    #[tokio::test]
    async fn append_compares_no_stored_row_at_the_high_water_mark() {
        let task = task_with_two_stored_rows();
        let refresh = Refresh::new(RefreshMode::Append).time_column("ts".to_string());
        let mark = high_water_mark(&task, &refresh).await;

        assert_eq!(compared_row_count(&task, &refresh, mark).await, 0);
    }

    #[tokio::test]
    async fn append_compares_the_stored_rows_inside_the_overlap_window() {
        let task = task_with_two_stored_rows();
        let refresh = Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .append_overlap(Duration::from_nanos(500));
        let mark = high_water_mark(&task, &refresh).await;

        assert_eq!(compared_row_count(&task, &refresh, mark).await, 1);
    }

    /// A float unix time column is read as unix time, not as nanoseconds since the epoch,
    /// so an append reads after the latest stored row instead of from about 1970.
    #[tokio::test]
    async fn append_on_a_float_unix_seconds_column_reads_after_the_latest_stored_row() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Float64,
            false,
        )]));
        let stored = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![
                1_700_000_000.25,
                1_700_000_100.75,
            ]))],
        )
        .expect("stored batch");
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![stored]])
                .expect("accelerator mem table"),
        ) as Arc<dyn TableProvider>;
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("federated mem table"),
        ) as Arc<dyn TableProvider>;
        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("test_float_unix_seconds"),
            Arc::new(FederatedTable::new_unchecked(federated_table)),
            None,
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();
        let refresh = Refresh::new(RefreshMode::Append)
            .time_column("ts".to_string())
            .time_format(TimeFormat::UnixSeconds);

        assert_eq!(
            task.timestamp_nanos_for_append_query(&refresh)
                .await
                .expect("the high-water mark is read"),
            Some(1_700_000_100_000_000_000)
        );
        let mark = high_water_mark(&task, &refresh).await;
        assert_eq!(compared_row_count(&task, &refresh, mark).await, 1);
    }

    #[test]
    fn a_float_time_rounds_down_to_its_whole_unit_on_both_sides_of_1970() {
        assert_eq!(whole_units_at_or_below(1.75), Some(1));
        assert_eq!(whole_units_at_or_below(0.0), Some(0));
        assert_eq!(whole_units_at_or_below(-0.5), Some(-1));
        assert_eq!(whole_units_at_or_below(-133_200.25), Some(-133_201));
        assert_eq!(whole_units_at_or_below(-2.0), Some(-2));
        assert_eq!(whole_units_at_or_below(f64::NAN), None);
        assert_eq!(whole_units_at_or_below(f64::NEG_INFINITY), None);
        assert_eq!(whole_units_at_or_below(1e30), None);
        assert_eq!(whole_units_at_or_below(-1e30), None);
    }

    /// Incoming rows can hold a commit's lowest time, so stored rows at it are compared.
    #[tokio::test]
    async fn append_from_a_commit_compares_the_stored_rows_at_its_lowest_time() {
        let task = task_with_two_stored_rows();
        let refresh = Refresh::new(RefreshMode::Append).time_column("ts".to_string());

        let seed = StoredRowsFrom::from_seed(SeedMark::Lowest(2_000));

        assert_eq!(compared_row_count(&task, &refresh, seed).await, 1);
    }

    /// Regression test for append refreshes from `PostgreSQL` into Cayenne.
    ///
    /// `PostgreSQL` `timestamptz` arrives as nanoseconds, while Cayenne stores every timestamp
    /// at microseconds. Cayenne also promotes Float16 to Float32. Both engine rewrites must
    /// happen before the overlap comparison so the already-stored row is removed rather than
    /// rejected as a schema mismatch.
    #[tokio::test]
    async fn test_except_existing_records_from_normalizes_cayenne_timestamp_before_dedup() {
        type F16 = <arrow::datatypes::Float16Type as ArrowPrimitiveType>::Native;

        let source_schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("score", DataType::Float16, false),
            Field::new("id", DataType::Int32, false),
        ]));
        let accelerator_schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("score", DataType::Float32, false),
            Field::new("id", DataType::Int32, false),
        ]));

        let existing_batch = RecordBatch::try_new(
            Arc::clone(&accelerator_schema),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![1_i64]).with_timezone("UTC")),
                Arc::new(Float32Array::from(vec![1.5_f32])),
                Arc::new(Int32Array::from(vec![1_i32])),
            ],
        )
        .expect("existing Cayenne batch");
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&accelerator_schema), vec![vec![existing_batch]])
                .expect("Cayenne-like accelerator table"),
        ) as Arc<dyn TableProvider>;
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&source_schema), vec![vec![]])
                .expect("PostgreSQL-like source table"),
        ) as Arc<dyn TableProvider>;

        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("events_partitioned"),
            Arc::new(FederatedTable::new_unchecked(federated_table)),
            Some("postgres".to_string()),
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .with_engine_type_rewrites(cayenne::CAYENNE_TYPE_REWRITE_RULES)
        .build();
        let refresh = Refresh::new(RefreshMode::Append).time_column("timestamp".to_string());

        let update_batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![
                // 1µs is already in the accelerator; 2µs is a new source row.
                Arc::new(
                    TimestampNanosecondArray::from(vec![1_000_i64, 2_000]).with_timezone("UTC"),
                ),
                Arc::new(Float16Array::from(vec![
                    F16::from_f32(1.5),
                    F16::from_f32(2.5),
                ])),
                Arc::new(Int32Array::from(vec![1_i32, 2])),
            ],
        )
        .expect("PostgreSQL update batch");
        let update_stream: SendableRecordBatchStream = Box::pin(
            MemoryStream::try_new(vec![update_batch], Arc::clone(&source_schema), None)
                .expect("PostgreSQL update stream"),
        );

        let result = task
            .except_existing_records_from(
                &refresh,
                StreamingDataUpdate::new(update_stream, UpdateType::Append),
                StoredRowsFrom::AfterMark(0),
            )
            .await
            .expect("Cayenne timestamp normalization should allow append de-duplication");
        let collected = result
            .collect_data()
            .await
            .expect("collect filtered append update");

        assert_eq!(collected.data.len(), 1, "one update batch should remain");
        assert_eq!(collected.data[0].num_rows(), 1, "the stored row is removed");
        assert_eq!(
            collected.data[0].schema(),
            source_schema,
            "the deduplicated stream retains the source schema for the sink diagnostic"
        );
        let ids = collected.data[0]
            .column_by_name("id")
            .expect("id column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32 id column");
        assert_eq!(ids.values(), &[2], "the new row survives de-duplication");
    }

    /// Regression test for current Cayenne tables: timestamps are stored at the source's
    /// nanosecond unit (not normalized to microseconds), while Float16 is rewritten to Float32.
    /// Deduplication must reconcile the engine's Float16 rewrite without falsely down-converting
    /// the nanosecond timestamp.
    #[tokio::test]
    async fn test_except_existing_records_from_preserves_nanosecond_cayenne_timestamp_before_dedup()
    {
        type F16 = <arrow::datatypes::Float16Type as ArrowPrimitiveType>::Native;

        let source_schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("score", DataType::Float16, false),
            Field::new("id", DataType::Int32, false),
        ]));
        let accelerator_schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("score", DataType::Float32, false),
            Field::new("id", DataType::Int32, false),
        ]));

        let existing_batch = RecordBatch::try_new(
            Arc::clone(&accelerator_schema),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_000_i64]).with_timezone("UTC")),
                Arc::new(Float32Array::from(vec![1.5_f32])),
                Arc::new(Int32Array::from(vec![1_i32])),
            ],
        )
        .expect("existing Cayenne batch");
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&accelerator_schema), vec![vec![existing_batch]])
                .expect("Cayenne-like accelerator table"),
        ) as Arc<dyn TableProvider>;
        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&source_schema), vec![vec![]])
                .expect("PostgreSQL-like source table"),
        ) as Arc<dyn TableProvider>;

        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("events_partitioned"),
            Arc::new(FederatedTable::new_unchecked(federated_table)),
            Some("postgres".to_string()),
            accelerator,
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .with_engine_type_rewrites(cayenne::CAYENNE_TYPE_REWRITE_RULES)
        .build();
        let refresh = Refresh::new(RefreshMode::Append).time_column("timestamp".to_string());

        let update_batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![
                Arc::new(
                    TimestampNanosecondArray::from(vec![1_000_i64, 2_000]).with_timezone("UTC"),
                ),
                Arc::new(Float16Array::from(vec![
                    F16::from_f32(1.5),
                    F16::from_f32(2.5),
                ])),
                Arc::new(Int32Array::from(vec![1_i32, 2])),
            ],
        )
        .expect("PostgreSQL update batch");
        let update_stream: SendableRecordBatchStream = Box::pin(
            MemoryStream::try_new(vec![update_batch], Arc::clone(&source_schema), None)
                .expect("PostgreSQL update stream"),
        );

        let result = task
            .except_existing_records_from(
                &refresh,
                StreamingDataUpdate::new(update_stream, UpdateType::Append),
                StoredRowsFrom::AfterMark(0),
            )
            .await
            .expect("Cayenne nanosecond deduplication should succeed");
        let collected = result
            .collect_data()
            .await
            .expect("collect filtered append update");

        assert_eq!(collected.data.len(), 1, "one update batch should remain");
        assert_eq!(collected.data[0].num_rows(), 1, "the stored row is removed");
        assert_eq!(
            collected.data[0].schema(),
            source_schema,
            "the deduplicated stream retains the source schema for the sink diagnostic"
        );
        let ids = collected.data[0]
            .column_by_name("id")
            .expect("id column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32 id column");
        assert_eq!(ids.values(), &[2], "the new row survives de-duplication");
    }

    /// Regression test for the schema-mismatch half of #12492.
    ///
    /// `refresh_sql` can project the time column to another type, so the federated and
    /// accelerator schemas disagree about day-granularity. Resolving the comparison from
    /// each schema separately would widen the source filter to `>=` while leaving the
    /// dedupe on `>`: the already-loaded rows would sit outside the dedupe's comparison
    /// set, and the re-fetched rows would be appended again on *every* refresh — the
    /// stall turned into unbounded duplication. Both sides must come out the same.
    #[tokio::test]
    async fn test_high_water_comparison_agrees_across_mismatched_schemas() {
        let src = Arc::new(Schema::new(vec![
            Field::new("day", DataType::Date32, false),
            Field::new("id", DataType::Int32, false),
        ]));

        // What `SELECT CAST(day AS TIMESTAMP) AS day, id FROM source` materialises.
        let ts_type = DataType::Timestamp(TimeUnit::Nanosecond, None);
        let acc = Arc::new(Schema::new(vec![
            Field::new("day", ts_type, false),
            Field::new("id", DataType::Int32, false),
        ]));

        let federated = MemTable::try_new(Arc::clone(&src), vec![vec![]]).expect("src table");
        let accelerator = MemTable::try_new(Arc::clone(&acc), vec![vec![]]).expect("acc table");

        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("test_mismatched_schemas"),
            Arc::new(FederatedTable::new_unchecked(Arc::new(federated))),
            None,
            Arc::new(accelerator),
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        let refresh = Refresh::new(RefreshMode::Append).time_column("day".to_string());

        assert_eq!(
            task.day_granular_high_water_columns(&refresh),
            (true, false),
            "a Date32 on either side must make both converters day-granular"
        );

        let source = task
            .get_filter_converter(&refresh)
            .expect("source converter")
            .convert_high_water_mark(1_620_000_000_000_000_000, PartitionMark::Unbounded)
            .to_string();
        let dedupe = task
            .get_accelerator_filter_converter(&refresh)
            .expect("accelerator converter")
            .convert_high_water_mark(1_620_000_000_000_000_000, PartitionMark::Unbounded)
            .to_string();

        assert_eq!(
            source, dedupe,
            "the source filter and the dedupe filter must compare identically"
        );
        assert!(
            source.contains(">="),
            "both sides should be inclusive, got: {source}"
        );
    }

    /// Regression test for #12492.
    ///
    /// With a `Date32` time column every value casts to midnight, so the append
    /// high-water mark for a partly-loaded day *D* is *D*-midnight and the source
    /// filter has to be inclusive to see the rest of that day. This dedupe has to
    /// widen in step: with a strict `>` the already-loaded rows it exists to remove
    /// are not in the comparison set at all, so the re-fetched rows pass through and
    /// are appended a second time.
    #[tokio::test]
    async fn test_except_existing_records_from_date32_time_column_dedupes_same_day() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("day", DataType::Date32, false),
            Field::new("id", DataType::Int32, false),
        ]));

        // Day 20_000 since the epoch. Both the loaded row and the incoming rows land on
        // it, so the accelerator's max(day) is exactly this day's midnight.
        let day: i32 = 20_000;

        let existing_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Date32Array::from(vec![day])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .expect("existing batch");
        let accelerator = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![existing_batch]])
                .expect("accelerator mem table"),
        ) as Arc<dyn TableProvider>;

        let federated_table = Arc::new(
            MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("federated mem table"),
        ) as Arc<dyn TableProvider>;
        let federated = Arc::new(FederatedTable::new_unchecked(Arc::clone(&federated_table)));

        let task = RefreshTaskBuilder::new(
            runtime_status::RuntimeStatus::new(),
            TableReference::bare("test_date32_append"),
            federated,
            None,
            Arc::clone(&accelerator),
            Handle::current(),
            Arc::new(runtime_acceleration::write_lock::AcceleratorWriteLock::new()),
        )
        .build();

        // No `append_overlap`: the overlap would push the high-water mark below midnight
        // and mask the defect this test covers. `TimeFormat::Date` is what the runtime
        // requires for a Date32 time column.
        let refresh = Refresh::new(RefreshMode::Append)
            .time_column("day".to_string())
            .time_format(TimeFormat::Date);

        // What the inclusive source filter returns for day D: the row already loaded
        // into the accelerator, plus a genuinely new row for the same day.
        let update_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Date32Array::from(vec![day, day])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        )
        .expect("update batch");
        let update_stream: SendableRecordBatchStream = Box::pin(
            MemoryStream::try_new(vec![update_batch], Arc::clone(&schema), None)
                .expect("update stream"),
        );
        let update = StreamingDataUpdate::new(update_stream, UpdateType::Append);

        let collected = task
            .except_existing_records_from(&refresh, update, high_water_mark(&task, &refresh).await)
            .await
            .expect("except_existing_records_from should succeed for a Date32 time column")
            .collect_data()
            .await
            .expect("collecting the deduped data should succeed");

        let total_rows: usize = collected.data.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            total_rows, 1,
            "the already-loaded same-day row must be deduped, not appended again; \
             a strict high-water comparison leaves the comparison set empty and lets both rows through"
        );

        let batch = collected
            .data
            .iter()
            .find(|batch| batch.num_rows() > 0)
            .expect("a non-empty batch should remain");
        let id_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id column should be Int32");
        assert_eq!(
            id_col.value(0),
            2,
            "the surviving row should be the new same-day row (id=2)"
        );
    }
}
