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

//! The datasets that store OpenTelemetry signals: `from: otlp:logs`, `from: otlp:metrics` and
//! `from: otlp:traces`.
//!
//! Each signal has one store: a fixed schema whose columns are the OTLP fields, with attributes
//! as JSON objects, so a new attribute key never changes it. Every dataset of a signal receives
//! every record of every export of that signal, over OTLP/gRPC on the Flight port and OTLP/HTTP
//! (`/v1/logs`, `/v1/metrics`, `/v1/traces`).
//!
//! A dataset's `columns:` keeps only the store columns it lists, in its order. The columns
//! that identify a record (its time, and for metrics its series) cannot be left out.
//!
//! `from: sink` with the released `params.otlp_metrics: all` still stores metrics, with a
//! deprecation warning; the unreleased `params.otlp_logs` fails the dataset's load.

use std::sync::{Arc, LazyLock, Weak};

use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use datafusion::common::TableReference;
use opentelemetry::KeyValue as MetricLabel;
use opentelemetry::metrics::Counter;
use runtime_acceleration::acceleration::RefreshMode;
use runtime_query_engine::query_engine::{QueryEngine, UpdateType};
use spicepod::component::dataset::Dataset as SpicepodDataset;
use tonic::Status;
use util::tracers::OnceTracer;
use util::warn_once;

use crate::Runtime;
use crate::opentelemetry_logs::{LOGS_STORE_SCHEMA, LOGS_TIME_COLUMN};
use crate::opentelemetry_store::{METRICS_STORE_SCHEMA, OTLP_METRICS_PARAM};
use crate::opentelemetry_traces::{TRACES_STORE_SCHEMA, TRACES_TIME_COLUMN};

/// The `otlp` connector's name, as in `from: otlp:<signal>`.
pub use runtime_acceleration::acceleration::OTLP_CONNECTOR;

/// The docs page of the `otlp` connector, linked from every message about its datasets.
pub const OTLP_DOCS: &str = "https://spiceai.org/docs/components/data-connectors/otlp";

/// The unreleased sink param that routed every log record to a dataset, replaced by
/// `from: otlp:logs`.
pub const RETIRED_LOGS_PARAM: &str = "otlp_logs";

/// An OpenTelemetry signal, as named in `from: otlp:<signal>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OtlpSignal {
    Logs,
    Metrics,
    Traces,
}

impl OtlpSignal {
    /// Every signal, in the order messages list them.
    pub const ALL: [Self; 3] = [Self::Logs, Self::Metrics, Self::Traces];

    /// The signal a `from: otlp:<path>` names; `None` for any other path.
    #[must_use]
    pub fn from_path(path: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|signal| signal.name() == path)
    }

    /// The signal's name in `from: otlp:<signal>` and in messages.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Metrics => "metrics",
            Self::Traces => "traces",
        }
    }

    /// The fixed schema of the signal's store.
    #[must_use]
    pub fn store_schema(self) -> SchemaRef {
        match self {
            Self::Logs => Arc::clone(&LOGS_STORE_SCHEMA),
            Self::Metrics => Arc::clone(&METRICS_STORE_SCHEMA),
            Self::Traces => Arc::clone(&TRACES_STORE_SCHEMA),
        }
    }

    /// The store columns every dataset of the signal keeps: the time of a record, and for
    /// metrics the series it belongs to, which together are the metrics store's key.
    #[must_use]
    pub const fn required_columns(self) -> &'static [&'static str] {
        match self {
            Self::Logs => &[LOGS_TIME_COLUMN],
            Self::Metrics => &["time_unix_nano", "series_hash"],
            Self::Traces => &[TRACES_TIME_COLUMN],
        }
    }
}

/// `from`'s OpenTelemetry signal when its connector is `otlp`: `Some(Ok)` for
/// `otlp:<signal>`, `Some(Err(()))` for an `otlp` path that names no signal, and `None` for
/// another connector.
#[must_use]
pub fn signal_of_from(from: &str) -> Option<Result<OtlpSignal, ()>> {
    let (pos, len) = runtime_component::find_first_delimiter(from)?;
    if &from[..pos] != OTLP_CONNECTOR {
        return None;
    }
    Some(OtlpSignal::from_path(&from[pos + len..]).ok_or(()))
}

/// Whether the spicepod dataset's params set `name` to `all` (case ignored), as the sink's
/// `otlp_metrics` param is checked.
fn param_is_all(dataset: &SpicepodDataset, name: &str) -> bool {
    dataset
        .params
        .as_ref()
        .and_then(|params| params.data.get(name))
        .is_some_and(|value| value.as_string().eq_ignore_ascii_case("all"))
}

/// The signal a spicepod dataset stores: `from: otlp:<signal>`, or `from: sink` with the
/// deprecated `otlp_metrics: all` param. A dataset whose `from` names no signal stores none.
#[must_use]
pub fn dataset_signal(dataset: &SpicepodDataset) -> Option<OtlpSignal> {
    match signal_of_from(&dataset.from) {
        Some(signal) => signal.ok(),
        None => (crate::builder::spicepod_dataset_source(&dataset.from)
            == runtime_acceleration::acceleration::SINK_CONNECTOR
            && param_is_all(dataset, OTLP_METRICS_PARAM))
        .then_some(OtlpSignal::Metrics),
    }
}

/// The store columns a dataset keeps, as indices into the signal's store schema in the order
/// `columns:` lists them, or `None` to keep every column when it lists none.
///
/// # Errors
///
/// The reason (E5), worded to follow "Failed to load dataset '…': ", when `columns:` names a
/// column the store does not have, or leaves out one of the signal's
/// [required columns](OtlpSignal::required_columns) or the dataset's `time_column`.
pub fn store_projection<'a>(
    signal: OtlpSignal,
    columns: impl IntoIterator<Item = &'a str>,
    time_column: Option<&str>,
) -> Result<Option<Vec<usize>>, String> {
    let schema = signal.store_schema();
    let mut projection: Vec<usize> = Vec::new();
    for name in columns {
        let Ok(index) = schema.index_of(name) else {
            return Err(unknown_column_message(&schema, name));
        };
        // A column listed twice is kept once, where it is first listed.
        if !projection.contains(&index) {
            projection.push(index);
        }
    }
    if projection.is_empty() {
        return Ok(None);
    }
    let kept = |name: &str| {
        schema
            .index_of(name)
            .is_ok_and(|index| projection.contains(&index))
    };
    for required in signal.required_columns() {
        if !kept(required) {
            return Err(missing_column_message(required));
        }
    }
    if let Some(time_column) = time_column {
        if schema.index_of(time_column).is_err() {
            return Err(unknown_column_message(&schema, time_column));
        }
        if !kept(time_column) {
            return Err(missing_column_message(time_column));
        }
    }
    Ok(Some(projection))
}

/// E5, for a listed column the store does not have.
fn unknown_column_message(schema: &Schema, column: &str) -> String {
    let columns = schema
        .fields()
        .iter()
        .map(|field| format!("'{}'", field.name()))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "`columns:` keeps only the columns it lists, so '{column}' must be one of {columns}. See: {OTLP_DOCS}"
    )
}

/// E5, for a required column `columns:` leaves out.
fn missing_column_message(column: &str) -> String {
    format!(
        "`columns:` keeps only the columns it lists, so it must include '{column}'. See: {OTLP_DOCS}"
    )
}

/// The sentence listing the accepted `from` values, ending E4.
const USE_A_SIGNAL: &str = "Use `from: otlp:logs`, `otlp:metrics` or `otlp:traces`.";

/// E4, for a dataset that sets the retired `params.otlp_logs`.
#[must_use]
pub fn retired_logs_param_message() -> String {
    format!("`params.otlp_logs` is now `from: otlp:logs`. {USE_A_SIGNAL} See: {OTLP_DOCS}")
}

/// E4, for `from: otlp:<path>` whose path names no signal.
#[must_use]
pub fn unknown_signal_message(from: &str) -> String {
    format!("`from: {from}` names no OpenTelemetry signal. {USE_A_SIGNAL} See: {OTLP_DOCS}")
}

/// E6, for a signal dataset that Cayenne does not accelerate.
#[must_use]
pub fn acceleration_required_message(signal: OtlpSignal) -> String {
    format!(
        "OpenTelemetry {} are stored by Cayenne. Set `acceleration.enabled: true` and `acceleration.engine: cayenne`. See: {OTLP_DOCS}",
        signal.name()
    )
}

/// The refresh modes a signal dataset can run with: none (unset or `disabled`), or `append`,
/// which reads the connector's empty source and so adds nothing. Any other mode replaces or
/// rewrites the acceleration from that empty source, deleting the stored records.
#[must_use]
pub fn keeps_stored_records(refresh_mode: Option<RefreshMode>) -> bool {
    matches!(
        refresh_mode,
        None | Some(RefreshMode::Disabled | RefreshMode::Append)
    )
}

/// The error for a signal dataset whose `refresh_mode` would delete what it stored.
#[must_use]
pub fn destructive_refresh_message(signal: OtlpSignal, refresh_mode: RefreshMode) -> String {
    let mode = match refresh_mode {
        RefreshMode::Disabled => "disabled",
        RefreshMode::Full => "full",
        RefreshMode::Append => "append",
        RefreshMode::Changes => "changes",
        RefreshMode::Caching => "caching",
        RefreshMode::Snapshot => "snapshot",
    };
    format!(
        "OpenTelemetry {name} arrive only by export, and `acceleration.refresh_mode: {mode}` would replace the stored {name} with none. Set `acceleration.refresh_mode: append`. See: {OTLP_DOCS}",
        name = signal.name()
    )
}

/// The error for a signal dataset with `acceleration.mode: file_update`, which recreates the
/// acceleration from its source when the dataset's columns change, and the connector's
/// source holds no records.
#[must_use]
pub fn rebuilding_mode_message(signal: OtlpSignal) -> String {
    format!(
        "OpenTelemetry {name} arrive only by export, and `acceleration.mode: file_update` would delete the stored {name} when the dataset's columns change. Set `acceleration.mode: file`. See: {OTLP_DOCS}",
        name = signal.name()
    )
}

/// W4, for a `sink` dataset that sets the deprecated `params.otlp_metrics: all`.
#[must_use]
pub fn deprecated_metrics_param_message(dataset: &str) -> String {
    format!(
        "Dataset '{dataset}' sets the deprecated `params.otlp_metrics: all`. Set `from: otlp:metrics` and remove the param; stored rows are kept. See: {OTLP_DOCS}"
    )
}

/// What an export is told when no dataset stores its signal. Exporters treat `UNIMPLEMENTED`
/// as permanent, so they drop the export instead of retrying it until the configuration
/// changes.
#[must_use]
pub fn no_store_message(signal: OtlpSignal) -> String {
    let name = signal.name();
    format!(
        "No dataset stores OpenTelemetry {name}, so this export was not stored. Add a dataset with `from: otlp:{name}`, `access: read_write` and Cayenne acceleration. See: {OTLP_DOCS}"
    )
}

/// The warning for a signal dataset that does not set `access: read_write`, so it stores
/// nothing.
#[must_use]
pub fn not_writable_message(signal: OtlpSignal, table: &TableReference) -> String {
    let name = signal.name();
    format!(
        "Dataset '{table}' has no write access, so it stores no OpenTelemetry {name}. Set `access: read_write` on it to store them. See: {OTLP_DOCS}"
    )
}

/// What an export is told while a signal dataset is configured but not loaded, as during
/// startup. `UNAVAILABLE` is retryable, so exporters send the export again once it is.
#[must_use]
pub fn not_ready_message(signal: OtlpSignal, table: &TableReference) -> String {
    format!(
        "The OpenTelemetry {} dataset '{table}' is not loaded yet, so this export was not stored; retry the export",
        signal.name()
    )
}

/// What an export is told when every dataset of its signal failed to load. `UNAVAILABLE`
/// is retryable, so exporters keep the export while the dataset is fixed.
#[must_use]
pub fn load_failed_message(signal: OtlpSignal, table: &TableReference) -> String {
    format!(
        "The OpenTelemetry {} dataset '{table}' failed to load, so this export was not stored. Fix the dataset, whose status names the cause, and retry the export. See: {OTLP_DOCS}",
        signal.name()
    )
}

/// The warning for a signal dataset that failed to load while others of the signal did.
#[must_use]
pub fn skipped_failed_message(signal: OtlpSignal, table: &TableReference) -> String {
    format!(
        "Dataset '{table}' failed to load, so OpenTelemetry {} exports are stored only in the signal's other datasets until it loads. Its status names the cause. See: {OTLP_DOCS}",
        signal.name()
    )
}

/// Whether a signal's store datasets can take an export now.
#[derive(Debug)]
pub(crate) enum Readiness {
    /// Every dataset that loaded, and those that failed to load, which miss the export.
    Ready {
        targets: Vec<StoreTarget>,
        failed: Vec<TableReference>,
    },
    /// This dataset is still loading, so the export waits for it: stored now, it would miss
    /// a dataset that will hold the signal's records once it has loaded.
    Loading(TableReference),
    /// Every dataset failed to load: `first`, then the `others`.
    Failed {
        first: TableReference,
        others: Vec<TableReference>,
    },
}

/// Sorts `targets` by whether each can store an export: writable once it has loaded, failed
/// when its load ended in an error, and otherwise still loading (at startup, during a
/// reload, or before a retried load).
///
/// A dataset that failed to load needs its configuration or source fixed, so the export
/// goes on without it rather than waiting with every other dataset of the signal.
pub(crate) fn readiness(
    targets: Vec<StoreTarget>,
    is_writable: impl Fn(&TableReference) -> bool,
    failed_to_load: impl Fn(&TableReference) -> bool,
) -> Readiness {
    let mut ready = Vec::with_capacity(targets.len());
    let mut failed = Vec::new();
    for target in targets {
        if is_writable(&target.table) {
            ready.push(target);
        } else if failed_to_load(&target.table) {
            failed.push(target.table);
        } else {
            return Readiness::Loading(target.table);
        }
    }
    if ready.is_empty() {
        let mut failed = failed.into_iter();
        if let Some(first) = failed.next() {
            return Readiness::Failed {
                first,
                others: failed.collect(),
            };
        }
        return Readiness::Ready {
            targets: ready,
            failed: Vec::new(),
        };
    }
    Readiness::Ready {
        targets: ready,
        failed,
    }
}

/// `targets`, each `from: otlp:<signal>` one with the columns its table holds now
/// ([`StoreTarget::with_columns_of`]). Its table is read once per export, which is a catalog
/// lookup.
///
/// # Errors
///
/// The message for an export that cannot be stored because a table's columns could not be
/// read, which is retryable.
pub(crate) async fn with_table_columns(
    engine: &dyn QueryEngine,
    signal: OtlpSignal,
    targets: Vec<StoreTarget>,
) -> Result<Vec<StoreTarget>, String> {
    let mut resolved = Vec::with_capacity(targets.len());
    for target in targets {
        if !target.otlp {
            resolved.push(target);
            continue;
        }
        let not_stored = |cause: &dyn std::fmt::Display| {
            format!(
                "Failed to read the columns of the OpenTelemetry {} dataset '{}', so this export was not stored; retry the export. Cause: {cause}",
                signal.name(),
                target.table
            )
        };
        let table_schema = engine
            .get_arrow_schema(target.table.clone())
            .await
            .map_err(|error| not_stored(&error))?;
        let same_columns = table_schema
            .fields()
            .iter()
            .map(|field| field.name())
            .eq(target.schema.fields().iter().map(|field| field.name()));
        if same_columns {
            resolved.push(target);
        } else {
            let kept = target
                .with_columns_of(signal, &table_schema)
                .map_err(|error| not_stored(&error))?;
            resolved.push(kept);
        }
    }
    Ok(resolved)
}

/// Whether the runtime reports that `table`'s load ended in an error.
pub(crate) fn load_failed(runtime: Option<&Weak<Runtime>>, table: &TableReference) -> bool {
    runtime.and_then(Weak::upgrade).is_some_and(|runtime| {
        matches!(
            runtime.status().get_dataset_status(table),
            Some(runtime_api_types::v1::status::ComponentStatus::Error(_))
        )
    })
}

/// A dataset that stores every record of a signal.
#[derive(Debug, Clone)]
pub(crate) struct StoreTarget {
    pub(crate) table: TableReference,
    /// The store columns the dataset keeps ([`store_projection`]); `None` keeps every column.
    projection: Option<Vec<usize>>,
    /// The schema of the batches the dataset takes.
    schema: SchemaRef,
    /// Whether the dataset is `from: otlp:<signal>`, whose table holds the columns it was
    /// created with until `on_schema_change` evolves them ([`Self::with_columns_of`]).
    otlp: bool,
}

impl StoreTarget {
    /// `table`, keeping the store columns of `projection` ([`store_projection`]).
    pub(crate) fn new(
        signal: OtlpSignal,
        table: TableReference,
        projection: Option<Vec<usize>>,
    ) -> Self {
        let store = signal.store_schema();
        let schema = match &projection {
            Some(indices) => store.project(indices).map(Arc::new).unwrap_or(store),
            None => store,
        };
        Self {
            table,
            projection,
            schema,
            otlp: false,
        }
    }

    /// A `from: otlp:<signal>` dataset ([`Self::otlp`]).
    fn from_otlp(mut self) -> Self {
        self.otlp = true;
        self
    }

    /// The target with the columns its table holds, `table_schema`, matched to the store's by
    /// name and in the table's order.
    ///
    /// A table is created with the columns its `columns:` lists, but when they change, the
    /// acceleration keeps those it was created with unless `on_schema_change` evolves them,
    /// and Cayenne warns that the change does not take effect. Exports are then stored in the
    /// columns the table holds, rather than refused until the configuration is reverted.
    ///
    /// # Errors
    ///
    /// When the table holds a column the signal's store does not have.
    pub(crate) fn with_columns_of(
        &self,
        signal: OtlpSignal,
        table_schema: &Schema,
    ) -> Result<Self, String> {
        let store = signal.store_schema();
        let indices = table_schema
            .fields()
            .iter()
            .map(|field| {
                store.index_of(field.name()).map_err(|_| {
                    format!(
                        "dataset '{}' holds column '{}', which OpenTelemetry {} do not have",
                        self.table,
                        field.name(),
                        signal.name()
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let projection =
            (indices != (0..store.fields().len()).collect::<Vec<_>>()).then_some(indices);
        Ok(Self::new(signal, self.table.clone(), projection).from_otlp())
    }

    /// A target that keeps every store column, for tests that drive an ingest service
    /// without a runtime.
    #[cfg(test)]
    pub(crate) fn all_columns(signal: OtlpSignal, table: TableReference) -> Self {
        Self::new(signal, table, None)
    }

    /// The schema of the batches the dataset takes.
    pub(crate) fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// `batches`, built in the full store schema, with only the columns the dataset keeps.
    /// The columns are shared with `batches`, not copied.
    ///
    /// # Errors
    ///
    /// When a batch does not have the store's columns.
    pub(crate) fn project(&self, batches: &[RecordBatch]) -> Result<Vec<RecordBatch>, ArrowError> {
        match &self.projection {
            None => Ok(batches.to_vec()),
            Some(indices) => batches.iter().map(|batch| batch.project(indices)).collect(),
        }
    }
}

/// Whether the `otlp` connector loads a spicepod dataset's acceleration: enabled, with an
/// engine that is Cayenne (E6), a `refresh_mode` that keeps the stored records
/// ([`keeps_stored_records`]), and a `mode` other than `file_update`. It refuses any other
/// dataset, which then never loads.
fn keeps_stored_records_spicepod(dataset: &SpicepodDataset) -> bool {
    dataset.acceleration.as_ref().is_some_and(|acceleration| {
        acceleration.enabled
            && acceleration.engine.as_deref().is_none_or(|engine| {
                matches!(
                    runtime_acceleration::Engine::try_from(engine),
                    Ok(runtime_acceleration::Engine::Cayenne)
                )
            })
            && keeps_stored_records(acceleration.refresh_mode.clone().map(RefreshMode::from))
            && acceleration.mode != spicepod::acceleration::Mode::FileUpdate
    })
}

/// The datasets of `runtime`'s app that store `signal` and set `access: read_write`. A
/// dataset that does not set it stores nothing, which is logged once per process through
/// `once_tracer`. A `from: otlp:<signal>` dataset the connector refuses, for its `columns:`
/// (E5) or its acceleration (E6), never loads until the spicepod changes, and its load error
/// explains why, so it is left out here rather than holding every export of its signal as
/// not ready.
pub(crate) async fn store_targets(
    runtime: Option<&Weak<Runtime>>,
    signal: OtlpSignal,
    once_tracer: &OnceTracer,
) -> Vec<StoreTarget> {
    let Some(runtime) = runtime.and_then(Weak::upgrade) else {
        return Vec::new();
    };
    let app = runtime.app();
    let app = app.read().await;
    let Some(app) = app.as_ref() else {
        return Vec::new();
    };
    let mut writable = Vec::new();
    for dataset in &app.datasets {
        if dataset_signal(dataset) != Some(signal) {
            continue;
        }
        let otlp = signal_of_from(&dataset.from).is_some();
        if otlp && !keeps_stored_records_spicepod(dataset) {
            continue;
        }
        let table = TableReference::from(dataset.name.as_str());
        if !runtime_component::access::AccessMode::from(dataset.access.clone()).allows_write() {
            warn_once!(once_tracer, "{}", not_writable_message(signal, &table));
            continue;
        }
        // Only `from: otlp:<signal>` keeps the columns `columns:` lists. A `sink` dataset with
        // the deprecated `otlp_metrics: all` takes every column, as it did before `columns:`
        // selected any: its `columns:` may only describe them, and its table already holds
        // them all.
        let projection = if otlp {
            let Ok(projection) = store_projection(
                signal,
                dataset.columns.iter().map(|column| column.name.as_str()),
                dataset.time_column.as_deref(),
            ) else {
                continue;
            };
            projection
        } else {
            None
        };
        let target = StoreTarget::new(signal, table, projection);
        writable.push(if otlp { target.from_otlp() } else { target });
    }
    writable
}

/// Where an ingest service of append-only records (logs, traces) stores its exports: every
/// writable dataset of its signal, each in one write that holds the whole export.
pub(crate) struct SignalStore {
    signal: OtlpSignal,
    datafusion: Arc<dyn QueryEngine>,
    /// Weak handle to the runtime, used to find the signal's datasets in its app.
    runtime: Option<Weak<Runtime>>,
    once_tracer: OnceTracer,
    /// Records committed to each dataset.
    written: &'static LazyLock<Counter<u64>>,
    /// Datasets to use instead of those of the runtime's app. Only tests set this, since they
    /// drive the service without a runtime.
    pub(crate) targets_override: Option<Vec<StoreTarget>>,
}

impl SignalStore {
    pub(crate) fn new(
        signal: OtlpSignal,
        datafusion: Arc<dyn QueryEngine>,
        runtime: Option<Weak<Runtime>>,
        written: &'static LazyLock<Counter<u64>>,
    ) -> Self {
        Self {
            signal,
            datafusion,
            runtime,
            once_tracer: OnceTracer::new(),
            written,
            targets_override: None,
        }
    }

    /// The datasets an export is stored in: every one that loaded, once none is still
    /// loading ([`readiness`]). One whose load failed is skipped, with a warning.
    ///
    /// # Errors
    ///
    /// `UNIMPLEMENTED` when no dataset stores the signal, which exporters do not retry, and
    /// `UNAVAILABLE`, which they do, while one of them is still loading or when every one
    /// failed to load.
    pub(crate) async fn ready_targets(&self) -> Result<Vec<StoreTarget>, Status> {
        let targets = match &self.targets_override {
            Some(targets) => targets.clone(),
            None => store_targets(self.runtime.as_ref(), self.signal, &self.once_tracer).await,
        };
        if targets.is_empty() {
            let message = no_store_message(self.signal);
            warn_once!(self.once_tracer, "{}", message);
            return Err(Status::unimplemented(message));
        }
        match readiness(
            targets,
            |table| self.datafusion.is_writable(table),
            |table| load_failed(self.runtime.as_ref(), table),
        ) {
            Readiness::Ready { targets, failed } => {
                for table in &failed {
                    warn_once!(
                        self.once_tracer,
                        "{}",
                        skipped_failed_message(self.signal, table)
                    );
                }
                with_table_columns(self.datafusion.as_ref(), self.signal, targets)
                    .await
                    .map_err(Status::unavailable)
            }
            Readiness::Loading(table) => {
                tracing::debug!(
                    "OpenTelemetry export refused: {} dataset '{table}' is not loaded yet",
                    self.signal.name()
                );
                Err(Status::unavailable(not_ready_message(self.signal, &table)))
            }
            Readiness::Failed { first, .. } => Err(Status::unavailable(load_failed_message(
                self.signal,
                &first,
            ))),
        }
    }

    /// Stores `batches`, one export's `records` in the full store schema, in every target.
    ///
    /// # Errors
    ///
    /// `UNAVAILABLE`, which exporters retry, when a dataset did not store the export.
    pub(crate) async fn store(
        &self,
        targets: &[StoreTarget],
        batches: &[RecordBatch],
        records: usize,
    ) -> Result<(), Status> {
        let name = self.signal.name();
        // Every export to a dataset whose acceleration commits staged batches goes
        // through them (see `otlp_staging`); any other is written directly.
        let df = self
            .runtime
            .as_ref()
            .and_then(Weak::upgrade)
            .map(|runtime| runtime.datafusion());
        let mut writes = Vec::with_capacity(targets.len());
        for target in targets {
            let projected = target.project(batches).map_err(|error| {
                Status::internal(format!(
                    "Failed to select the columns of the OpenTelemetry {name} dataset '{}': {error}",
                    target.table
                ))
            })?;
            let stages = match df.as_ref() {
                Some(df) => crate::otlp_staging::stages(df, &target.table).await,
                None => false,
            };
            writes.push((target, projected, stages));
        }
        // Starts the accelerator's work on each direct write while the writes queue for each
        // dataset's serialized write ([`data_accelerator_api::DataAccelerator::prepare_append`]):
        // for Cayenne, encoding and compressing them as an inline append, which the write then
        // takes instead of doing that work while every append queued behind it waits. Only a
        // direct write takes a prepared payload, matched by its batches' buffers, so each set
        // of columns is prepared once.
        if let Some(engine) = df.as_ref().and_then(|df| df.accelerator_engine.as_ref()) {
            let mut prepared: Vec<&Option<Vec<usize>>> = Vec::new();
            for (target, projected, stages) in &writes {
                if !stages && !prepared.contains(&&target.projection) {
                    engine.prepare_append(projected);
                    prepared.push(&target.projection);
                }
            }
        }
        for (target, projected, stages) in writes {
            let table = &target.table;
            if stages && let Some(df) = df.as_ref() {
                // Answered once the batch carrying the export is committed.
                if let Err(status) = crate::otlp_staging::store_export(
                    df,
                    table,
                    self.signal,
                    target.schema(),
                    projected,
                )
                .await
                {
                    tracing::warn!(
                        "Failed to store OpenTelemetry {name} in dataset '{table}' through a staged batch, so the export was refused and the exporter will retry it. Cause: {}",
                        status.message()
                    );
                    return Err(status);
                }
                self.written.add(
                    records as u64,
                    &[MetricLabel::new("dataset", table.to_string())],
                );
                continue;
            }
            // One write per dataset holds the whole export, so a failure stores none of it and
            // the retry the exporter is asked for writes each record once.
            if let Err(e) = self
                .datafusion
                .write_data(table, target.schema(), projected, UpdateType::Append)
                .await
            {
                tracing::warn!(
                    "Failed to write OpenTelemetry {name} to dataset '{table}', so the export was refused and the exporter will retry it. Cause: {e}"
                );
                return Err(Status::unavailable(format!(
                    "Failed to write to the OpenTelemetry {name} dataset '{table}'; retry the export"
                )));
            }
            self.written.add(
                records as u64,
                &[MetricLabel::new("dataset", table.to_string())],
            );
        }
        tracing::debug!(
            "OpenTelemetry export: wrote {records} {name} record(s) to {} dataset(s)",
            targets.len()
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::UInt64Type;
    use spicepod::param::Params;

    fn spicepod_dataset(from: &str, params: &[(&str, &str)]) -> SpicepodDataset {
        let mut dataset = SpicepodDataset::new(from, "d");
        if !params.is_empty() {
            dataset.params = Some(Params::from_string_map(
                params
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                    .collect(),
            ));
        }
        dataset
    }

    #[test]
    fn from_names_a_signal_only_through_the_otlp_connector() {
        assert_eq!(signal_of_from("otlp:logs"), Some(Ok(OtlpSignal::Logs)));
        assert_eq!(
            signal_of_from("otlp:metrics"),
            Some(Ok(OtlpSignal::Metrics))
        );
        assert_eq!(signal_of_from("otlp:traces"), Some(Ok(OtlpSignal::Traces)));
        // The connector and the signal split as every `from` does, at the first `://`, `:`
        // or `/`, as the dataset's source and path do.
        assert_eq!(signal_of_from("otlp/traces"), Some(Ok(OtlpSignal::Traces)));
        assert_eq!(signal_of_from("otlp://logs"), Some(Ok(OtlpSignal::Logs)));
        // A signal is named in lowercase, as in the OTLP paths, and in full.
        for path in [
            "otlp:Logs",
            "otlp:log",
            "otlp:spans",
            "otlp:",
            "otlp:logs/x",
        ] {
            assert_eq!(signal_of_from(path), Some(Err(())), "{path}");
        }
        for other in [
            "sink",
            "sink:otel_logs",
            "otlp",
            "otlp_logs:x",
            "s3://otlp/logs",
            "",
        ] {
            assert_eq!(signal_of_from(other), None, "{other}");
        }
    }

    /// A table keeps the columns it was created with when `columns:` changes and
    /// `on_schema_change` does not evolve it, so exports are stored in the table's columns,
    /// by name and in its order.
    #[test]
    fn a_target_takes_the_columns_its_table_holds() {
        let configured = StoreTarget::new(
            OtlpSignal::Traces,
            TableReference::bare("spans"),
            store_projection(
                OtlpSignal::Traces,
                ["timestamp", "span_name", "duration_ns", "span_kind"],
                Some("timestamp"),
            )
            .expect("valid columns"),
        )
        .from_otlp();
        let store = OtlpSignal::Traces.store_schema();
        let created_with = store
            .project(&[
                store.index_of("span_name").expect("span_name"),
                store.index_of("timestamp").expect("timestamp"),
                store.index_of("duration_ns").expect("duration_ns"),
            ])
            .expect("projects");

        let kept = configured
            .with_columns_of(OtlpSignal::Traces, &created_with)
            .expect("every column is a store column");
        assert_eq!(kept.table, TableReference::bare("spans"));
        assert_eq!(kept.schema().as_ref(), &created_with);
        let batch = RecordBatch::new_empty(Arc::clone(&store));
        let projected = kept.project(&[batch]).expect("projects");
        assert_eq!(projected[0].schema().as_ref(), &created_with);

        let every = configured
            .with_columns_of(OtlpSignal::Traces, &store)
            .expect("every store column");
        assert!(every.projection.is_none());
        assert!(every.otlp);

        let other = Schema::new(vec![arrow::datatypes::Field::new(
            "http_method",
            arrow::datatypes::DataType::Utf8,
            true,
        )]);
        assert_eq!(
            configured
                .with_columns_of(OtlpSignal::Traces, &other)
                .expect_err("not a store column"),
            "dataset 'spans' holds column 'http_method', which OpenTelemetry traces do not have"
        );
    }

    /// A dataset still loading holds every export of its signal back, since it will store
    /// them once loaded; one whose load failed does not, so the others keep storing, unless
    /// every one failed.
    #[test]
    fn an_export_waits_for_a_loading_dataset_but_not_a_failed_one() {
        let targets = |names: &[&str]| -> Vec<StoreTarget> {
            names
                .iter()
                .map(|name| {
                    StoreTarget::all_columns(OtlpSignal::Traces, TableReference::bare(*name))
                })
                .collect()
        };
        let in_list = |names: &'static [&'static str]| {
            move |table: &TableReference| names.contains(&table.table())
        };
        let tables = |targets: &[StoreTarget]| -> Vec<String> {
            targets
                .iter()
                .map(|target| target.table.to_string())
                .collect()
        };

        match readiness(targets(&["a", "b"]), in_list(&["a", "b"]), in_list(&[])) {
            Readiness::Ready { targets, failed } => {
                assert_eq!(tables(&targets), ["a", "b"]);
                assert!(failed.is_empty());
            }
            other => panic!("every dataset loaded: {other:?}"),
        }
        match readiness(targets(&["a", "b", "c"]), in_list(&["a"]), in_list(&["b"])) {
            Readiness::Loading(table) => assert_eq!(table.to_string(), "c"),
            other => panic!("'c' is still loading: {other:?}"),
        }
        match readiness(
            targets(&["a", "b", "c"]),
            in_list(&["a", "c"]),
            in_list(&["b"]),
        ) {
            Readiness::Ready { targets, failed } => {
                assert_eq!(tables(&targets), ["a", "c"]);
                assert_eq!(failed, [TableReference::bare("b")]);
            }
            other => panic!("'b' failed and the others loaded: {other:?}"),
        }
        match readiness(targets(&["a", "b"]), in_list(&[]), in_list(&["a", "b"])) {
            Readiness::Failed { first, others } => {
                assert_eq!(first.to_string(), "a");
                assert_eq!(others, [TableReference::bare("b")]);
            }
            other => panic!("every dataset failed: {other:?}"),
        }
        // A writable dataset stores the export whatever its status says, such as an error
        // from a refresh after it loaded.
        match readiness(targets(&["a"]), in_list(&["a"]), in_list(&["a"])) {
            Readiness::Ready { targets, failed } => {
                assert_eq!(tables(&targets), ["a"]);
                assert!(failed.is_empty());
            }
            other => panic!("'a' is writable: {other:?}"),
        }
    }

    /// A dataset the connector refuses for its acceleration (E6, or a refresh mode that would
    /// delete its records) never loads, so it must not count as a store; the rule matches the
    /// connector's, where an unset engine is Cayenne and a removed engine is refused.
    #[test]
    fn only_an_acceleration_the_connector_loads_holds_a_signal() {
        let with = |acceleration: Option<spicepod::acceleration::Acceleration>| {
            let mut dataset = spicepod_dataset("otlp:traces", &[]);
            dataset.acceleration = acceleration;
            keeps_stored_records_spicepod(&dataset)
        };
        let engine = |engine: Option<&str>, enabled: bool| {
            Some(spicepod::acceleration::Acceleration {
                enabled,
                engine: engine.map(str::to_string),
                ..spicepod::acceleration::Acceleration::default()
            })
        };
        assert!(with(engine(Some("cayenne"), true)));
        assert!(with(engine(Some("Cayenne"), true)));
        assert!(with(engine(None, true)), "an unset engine is Cayenne");
        assert!(!with(None), "no acceleration");
        assert!(!with(engine(Some("cayenne"), false)), "disabled");
        assert!(!with(engine(Some("duckdb"), true)), "a removed engine");
        assert!(!with(engine(Some("no_such_engine"), true)));
        let refresh = |mode: spicepod::acceleration::RefreshMode| {
            Some(spicepod::acceleration::Acceleration {
                refresh_mode: Some(mode),
                ..spicepod::acceleration::Acceleration::default()
            })
        };
        assert!(with(refresh(spicepod::acceleration::RefreshMode::Append)));
        assert!(!with(refresh(spicepod::acceleration::RefreshMode::Full)));
        assert!(!with(refresh(spicepod::acceleration::RefreshMode::Caching)));
        assert!(!with(Some(spicepod::acceleration::Acceleration {
            mode: spicepod::acceleration::Mode::FileUpdate,
            ..spicepod::acceleration::Acceleration::default()
        })));
        assert!(with(Some(spicepod::acceleration::Acceleration {
            mode: spicepod::acceleration::Mode::File,
            ..spicepod::acceleration::Acceleration::default()
        })));
    }

    #[test]
    fn a_dataset_stores_the_signal_its_from_names_or_metrics_by_the_deprecated_param() {
        assert_eq!(
            dataset_signal(&spicepod_dataset("otlp:traces", &[])),
            Some(OtlpSignal::Traces)
        );
        assert_eq!(
            dataset_signal(&spicepod_dataset("sink", &[("otlp_metrics", "ALL")])),
            Some(OtlpSignal::Metrics)
        );
        assert_eq!(
            dataset_signal(&spicepod_dataset("sink:m", &[("otlp_metrics", "all")])),
            Some(OtlpSignal::Metrics)
        );
        // The retired logs param fails the dataset's load, so it stores nothing.
        assert_eq!(
            dataset_signal(&spicepod_dataset("sink", &[("otlp_logs", "all")])),
            None
        );
        assert_eq!(dataset_signal(&spicepod_dataset("sink", &[])), None);
        assert_eq!(
            dataset_signal(&spicepod_dataset("postgres:t", &[("otlp_metrics", "all")])),
            None
        );
        assert_eq!(dataset_signal(&spicepod_dataset("otlp:spans", &[])), None);
    }

    #[test]
    fn no_columns_keep_every_store_column() {
        for signal in OtlpSignal::ALL {
            assert_eq!(
                store_projection(signal, [], None),
                Ok(None),
                "{}",
                signal.name()
            );
        }
    }

    #[test]
    fn columns_keep_the_listed_store_columns_in_their_order() {
        let projection = store_projection(
            OtlpSignal::Logs,
            ["body", "timestamp", "service_name", "body"],
            Some("timestamp"),
        )
        .expect("valid columns");
        let schema = LOGS_STORE_SCHEMA
            .project(&projection.expect("projected"))
            .expect("projected schema");
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["body", "timestamp", "service_name"]);
    }

    #[test]
    fn columns_must_keep_the_columns_that_identify_a_record() {
        // A `columns:` block that only describes one column drops every other one, including
        // the time column, so it fails rather than silently storing one column.
        assert_eq!(
            store_projection(OtlpSignal::Logs, ["body"], None),
            Err("`columns:` keeps only the columns it lists, so it must include 'timestamp'. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
        assert_eq!(
            store_projection(OtlpSignal::Metrics, ["time_unix_nano", "value_double"], None),
            Err("`columns:` keeps only the columns it lists, so it must include 'series_hash'. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
        assert_eq!(
            store_projection(OtlpSignal::Traces, ["timestamp", "span_name"], Some("end_timestamp")),
            Err("`columns:` keeps only the columns it lists, so it must include 'end_timestamp'. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
        assert!(
            store_projection(
                OtlpSignal::Metrics,
                ["series_hash", "time_unix_nano"],
                Some("time_unix_nano")
            )
            .is_ok_and(|projection| projection.is_some())
        );
    }

    #[test]
    fn columns_must_name_store_columns() {
        let error = store_projection(OtlpSignal::Logs, ["timestamp", "message"], None)
            .expect_err("not a logs store column");
        assert_eq!(
            error,
            "`columns:` keeps only the columns it lists, so 'message' must be one of 'timestamp', 'observed_timestamp', 'severity_number', 'severity_text', 'body', 'attributes', 'trace_id', 'span_id', 'flags', 'event_name', 'service_name', 'resource_attributes', 'resource_schema_url', 'scope_name', 'scope_version', 'scope_attributes', 'scope_schema_url'. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        // Column names are matched exactly, as the store's are lowercase.
        assert!(
            store_projection(OtlpSignal::Logs, ["Timestamp"], None)
                .is_err_and(|error| error.contains("so 'Timestamp' must be one of"))
        );
        assert!(
            store_projection(OtlpSignal::Logs, ["timestamp"], Some("ts"))
                .is_err_and(|error| error.contains("so 'ts' must be one of"))
        );
    }

    #[test]
    fn a_projected_target_shares_the_store_batch_columns() {
        let projection =
            store_projection(OtlpSignal::Metrics, ["series_hash", "time_unix_nano"], None)
                .expect("valid columns");
        let target = StoreTarget::new(OtlpSignal::Metrics, TableReference::bare("m"), projection);
        let full = RecordBatch::new_empty(Arc::clone(&METRICS_STORE_SCHEMA));
        let projected = target.project(&[full]).expect("projected");
        assert_eq!(projected[0].schema(), target.schema());
        assert_eq!(projected[0].num_columns(), 2);
        assert_eq!(
            projected[0]
                .column(0)
                .as_primitive_opt::<UInt64Type>()
                .map(Array::len),
            Some(0)
        );
    }

    #[test]
    fn messages_name_the_fix() {
        assert_eq!(
            retired_logs_param_message(),
            "`params.otlp_logs` is now `from: otlp:logs`. Use `from: otlp:logs`, `otlp:metrics` or `otlp:traces`. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            unknown_signal_message("otlp:spans"),
            "`from: otlp:spans` names no OpenTelemetry signal. Use `from: otlp:logs`, `otlp:metrics` or `otlp:traces`. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            acceleration_required_message(OtlpSignal::Traces),
            "OpenTelemetry traces are stored by Cayenne. Set `acceleration.enabled: true` and `acceleration.engine: cayenne`. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            deprecated_metrics_param_message("otel_metrics"),
            "Dataset 'otel_metrics' sets the deprecated `params.otlp_metrics: all`. Set `from: otlp:metrics` and remove the param; stored rows are kept. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            no_store_message(OtlpSignal::Logs),
            "No dataset stores OpenTelemetry logs, so this export was not stored. Add a dataset with `from: otlp:logs`, `access: read_write` and Cayenne acceleration. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        // The metrics wording is the released one.
        assert_eq!(
            not_writable_message(OtlpSignal::Metrics, &TableReference::bare("m")),
            "Dataset 'm' has no write access, so it stores no OpenTelemetry metrics. Set `access: read_write` on it to store them. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
    }
}
