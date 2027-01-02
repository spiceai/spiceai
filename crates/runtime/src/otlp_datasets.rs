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

//! The datasets that store OpenTelemetry signals: `from: otlp:logs`, `from: otlp:metrics`,
//! `from: otlp:traces` and `from: otlp:profiles`.
//!
//! Each signal has one store: a fixed schema whose columns are the OTLP fields, with attributes
//! as JSON objects, so a new attribute key never changes it. Every dataset of a signal receives
//! every record of every export of that signal, over OTLP/gRPC on the Flight port and OTLP/HTTP
//! (`/v1/logs`, `/v1/metrics`, `/v1/traces`, `/v1development/profiles`).
//!
//! A dataset's `columns:` keeps only the store columns it lists, in its order. The columns
//! that identify a record (its time, and for metrics its series) cannot be left out.
//!
//! `from: sink` with the released `params.otlp_metrics: all` still stores metrics, with a
//! deprecation warning; the unreleased `params.otlp_logs` fails the dataset's load.

use std::collections::HashSet;
use std::sync::{Arc, LazyLock, Weak};

use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use opentelemetry::KeyValue as MetricLabel;
use opentelemetry::metrics::Counter;
use runtime_acceleration::acceleration::RefreshMode;
use runtime_query_engine::query_engine::{QueryEngine, UpdateType};
use spicepod::component::dataset::Dataset as SpicepodDataset;
use spicepod::component::embeddings::ColumnEmbeddingConfig;
use spicepod::semantic::Column;
use tonic::Status;
use util::tracers::OnceTracer;
use util::warn_once;

use crate::Runtime;
use crate::component::dataset::acceleration::{Acceleration, Engine, Mode};
use crate::opentelemetry_logs::{LOGS_STORE_SCHEMA, LOGS_TIME_COLUMN};
use crate::opentelemetry_profiles::{PROFILES_STORE_SCHEMA, PROFILES_TIME_COLUMN};
use crate::opentelemetry_store::{METRICS_STORE_SCHEMA, OTLP_METRICS_PARAM};
use crate::opentelemetry_traces::{TRACES_STORE_SCHEMA, TRACES_TIME_COLUMN};
use crate::staged_ingest::AppendFailure;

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
    Profiles,
}

impl OtlpSignal {
    /// Every signal, in the order messages list them.
    pub const ALL: [Self; 4] = [Self::Logs, Self::Metrics, Self::Traces, Self::Profiles];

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
            Self::Profiles => "profiles",
        }
    }

    /// The fixed schema of the signal's store.
    #[must_use]
    pub fn store_schema(self) -> SchemaRef {
        match self {
            Self::Logs => Arc::clone(&LOGS_STORE_SCHEMA),
            Self::Metrics => Arc::clone(&METRICS_STORE_SCHEMA),
            Self::Traces => Arc::clone(&TRACES_STORE_SCHEMA),
            Self::Profiles => Arc::clone(&PROFILES_STORE_SCHEMA),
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
            Self::Profiles => &[PROFILES_TIME_COLUMN],
        }
    }

    /// The `time_column` and `time_format` the documented configuration of the signal sets.
    #[must_use]
    pub const fn time_column(self) -> (&'static str, &'static str) {
        match self {
            Self::Logs => (LOGS_TIME_COLUMN, "timestamptz"),
            Self::Metrics => ("time_unix_nano", "unix_nanos"),
            Self::Traces => (TRACES_TIME_COLUMN, "timestamptz"),
            Self::Profiles => (PROFILES_TIME_COLUMN, "timestamptz"),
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
/// Whether a spicepod dataset sets the param `name`, to any value.
fn param_is_set(dataset: &SpicepodDataset, name: &str) -> bool {
    dataset
        .params
        .as_ref()
        .is_some_and(|params| params.data.contains_key(name))
}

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
const USE_A_SIGNAL: &str =
    "Use `from: otlp:logs`, `otlp:metrics`, `otlp:traces` or `otlp:profiles`.";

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

/// E9, for an `append` refresh of a signal dataset with neither a time column nor a primary
/// key, which the acceleration cannot run.
#[must_use]
pub fn unordered_append_message(signal: OtlpSignal) -> String {
    let (column, format) = signal.time_column();
    format!(
        "`acceleration.refresh_mode: append` needs `time_column` or `acceleration.primary_key`. Set `time_column: {column}` and `time_format: {format}`, or leave `acceleration.refresh_mode` unset. See: {OTLP_DOCS}"
    )
}

/// E10, for a signal dataset that sets `acceleration.refresh_sql`, which reads the connector's
/// empty source, so it could only narrow the table's columns, as `columns:` does.
#[must_use]
pub fn refresh_sql_message(signal: OtlpSignal) -> String {
    format!(
        "OpenTelemetry {name} arrive only by export, so `acceleration.refresh_sql` selects none of them. Remove it, and list the columns to keep in `columns:`. See: {OTLP_DOCS}",
        name = signal.name()
    )
}

/// The first column a dataset computes an embedding of: one whose `columns:` entry sets
/// `embeddings`, or one the dataset's `embeddings:` names.
#[must_use]
pub fn embedded_column<'a>(
    columns: &'a [Column],
    embeddings: &'a [ColumnEmbeddingConfig],
) -> Option<&'a str> {
    columns
        .iter()
        .find(|column| !column.embeddings.is_empty())
        .map(|column| column.name.as_str())
        .or_else(|| {
            embeddings
                .first()
                .map(|embedding| embedding.column.as_str())
        })
}

/// E5, for a column the dataset computes an embedding of ([`embedded_column`]): a store writes
/// the records exported to it as they arrive, with no column computed from them, so its table
/// could take none.
#[must_use]
pub fn embeddings_message(signal: OtlpSignal, column: &str) -> String {
    format!(
        "OpenTelemetry {} datasets do not support `embeddings`, set on column '{column}'. Remove it. See: {OTLP_DOCS}",
        signal.name()
    )
}

/// The OpenTelemetry signal a dataset's connector stores, as the dataset loaded
/// ([`crate::dataconnector::sink::SinkConnector::storing`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadedStore {
    pub signal: OtlpSignal,
    pub kind: StoreKind,
}

/// The connector a signal's dataset is loaded with, which decides the columns it stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreKind {
    /// `from: otlp:<signal>`, which keeps the columns its table holds.
    Otlp,
    /// `from: sink` with the deprecated `otlp_metrics: all`, which takes every column.
    DeprecatedSink,
}

/// The acceleration settings that decide whether a dataset keeps the records exported to it.
/// They are read alike from a spicepod dataset, to find a signal's stores, and from the
/// dataset the connector loads, so the two cannot disagree.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StoreAcceleration {
    /// The engine; `None` for an engine the runtime does not have, such as a removed one.
    pub engine: Option<Engine>,
    pub refresh_mode: Option<RefreshMode>,
    /// `mode: file_update`.
    pub file_update: bool,
    /// Sets `refresh_sql`.
    pub refresh_sql: bool,
    /// The columns `primary_key` names; empty when it sets none.
    pub primary_key: Vec<String>,
    /// The columns the `indexes` name.
    pub indexed: Vec<String>,
}

impl StoreAcceleration {
    /// A loaded dataset's acceleration; `None` when it has none enabled.
    #[must_use]
    pub fn of_dataset(acceleration: Option<&Acceleration>) -> Option<Self> {
        acceleration
            .filter(|acceleration| acceleration.enabled)
            .map(|acceleration| Self {
                engine: Some(acceleration.engine),
                refresh_mode: acceleration.refresh_mode,
                file_update: acceleration.mode == Mode::FileUpdate,
                refresh_sql: acceleration.refresh_sql.is_some(),
                primary_key: acceleration
                    .primary_key
                    .iter()
                    .flat_map(|key| key.iter().map(str::to_string))
                    .collect(),
                indexed: acceleration
                    .indexes
                    .keys()
                    .flat_map(|key| key.iter().map(str::to_string))
                    .collect(),
            })
    }

    /// A spicepod dataset's acceleration, read as the runtime reads it: an unset engine is the
    /// default one, a removed one is none, and column references are parsed alike. `None`
    /// when it has none enabled.
    ///
    /// # Errors
    ///
    /// When a `primary_key` or index does not parse, which fails the dataset's load.
    fn of_spicepod(
        dataset: &SpicepodDataset,
    ) -> Result<Option<Self>, util::column_reference::Error> {
        let Some(acceleration) = dataset
            .acceleration
            .as_ref()
            .filter(|acceleration| acceleration.enabled)
        else {
            return Ok(None);
        };
        let primary_key = acceleration
            .primary_key
            .as_deref()
            .map(util::column_reference::parse)
            .transpose()?
            .unwrap_or_default();
        let mut indexed = Vec::new();
        for key in acceleration.indexes.keys() {
            indexed.extend(util::column_reference::parse(key)?);
        }
        Ok(Some(Self {
            engine: match acceleration.engine.as_deref() {
                None => Some(Engine::default()),
                Some(engine) => Engine::try_from(engine).ok(),
            },
            refresh_mode: acceleration.refresh_mode.clone().map(RefreshMode::from),
            file_update: acceleration.mode() == spicepod::acceleration::Mode::FileUpdate,
            refresh_sql: acceleration.refresh_sql.is_some(),
            primary_key,
            indexed,
        }))
    }
}

/// Why a dataset with `acceleration` would lose the `signal` records exported to it, or never
/// load to hold them: a refresh mode that replaces them (E7), a mode that recreates them (E8),
/// or an `append` refresh it cannot run (E9). `None` when it keeps them.
#[must_use]
pub fn keeps_exports_error(
    signal: OtlpSignal,
    acceleration: &StoreAcceleration,
    time_column: Option<&str>,
) -> Option<String> {
    if let Some(mode) = acceleration
        .refresh_mode
        .filter(|mode| !keeps_stored_records(Some(*mode)))
    {
        return Some(destructive_refresh_message(signal, mode));
    }
    if acceleration.file_update {
        return Some(rebuilding_mode_message(signal));
    }
    if acceleration.refresh_mode == Some(RefreshMode::Append)
        && time_column.is_none()
        && acceleration.primary_key.is_empty()
    {
        return Some(unordered_append_message(signal));
    }
    None
}

/// E5, for a `primary_key` or index column the dataset does not keep: one of the store columns
/// of `projection`, or of every store column when it is `None`. The acceleration refuses such a
/// key, and no restart changes that.
fn unkept_key_column(
    signal: OtlpSignal,
    acceleration: &StoreAcceleration,
    projection: Option<&[usize]>,
) -> Option<String> {
    let schema = signal.store_schema();
    let kept = |name: &str| {
        schema
            .index_of(name)
            .is_ok_and(|index| projection.is_none_or(|kept| kept.contains(&index)))
    };
    let (setting, column) = acceleration
        .primary_key
        .iter()
        .map(|column| ("acceleration.primary_key", column))
        .chain(
            acceleration
                .indexed
                .iter()
                .map(|column| ("acceleration.indexes", column)),
        )
        .find(|(_, column)| !kept(column))?;
    let columns = match projection {
        Some(kept) => kept
            .iter()
            .map(|index| format!("'{}'", schema.field(*index).name()))
            .collect::<Vec<_>>(),
        None => schema
            .fields()
            .iter()
            .map(|field| format!("'{}'", field.name()))
            .collect(),
    }
    .join(", ");
    Some(format!(
        "`{setting}` names '{column}', which must be one of the dataset's columns: {columns}. See: {OTLP_DOCS}"
    ))
}

/// The store columns a `from: otlp:<signal>` dataset keeps ([`store_projection`]), or why the
/// connector refuses it: E6 for an acceleration other than Cayenne's, then
/// [`keeps_exports_error`], E10 for `refresh_sql`, and E5 for its `columns:` (one that sets
/// `embeddings`, which a store does not compute) and for a key column it does not keep. A refused dataset never loads until its configuration changes, so
/// [`store_targets`] leaves it out.
///
/// # Errors
///
/// The message of the first rule the dataset breaks.
pub fn otlp_store_columns(
    signal: OtlpSignal,
    acceleration: Option<&StoreAcceleration>,
    columns: &[Column],
    embedded_column: Option<&str>,
    time_column: Option<&str>,
) -> Result<Option<Vec<usize>>, String> {
    let Some(acceleration) =
        acceleration.filter(|acceleration| acceleration.engine == Some(Engine::Cayenne))
    else {
        return Err(acceleration_required_message(signal));
    };
    if let Some(message) = keeps_exports_error(signal, acceleration, time_column) {
        return Err(message);
    }
    if acceleration.refresh_sql {
        return Err(refresh_sql_message(signal));
    }
    if let Some(column) = embedded_column {
        return Err(embeddings_message(signal, column));
    }
    let projection = store_projection(
        signal,
        columns.iter().map(|column| column.name.as_str()),
        time_column,
    )?;
    match unkept_key_column(signal, acceleration, projection.as_deref()) {
        Some(message) => Err(message),
        None => Ok(projection),
    }
}

/// Why the `sink` connector refuses a dataset that sets the deprecated `otlp_metrics: all`, so
/// that it stores no metrics: the retired `otlp_logs` (E4), an acceleration that would lose the
/// metrics or cannot run ([`keeps_exports_error`]), or a key column the metrics store does not
/// have (E5). `None` when it loads.
#[must_use]
pub fn legacy_metrics_store_error(
    sets_retired_logs_param: bool,
    acceleration: Option<&StoreAcceleration>,
    time_column: Option<&str>,
) -> Option<String> {
    if sets_retired_logs_param {
        return Some(retired_logs_param_message());
    }
    let acceleration = acceleration?;
    keeps_exports_error(OtlpSignal::Metrics, acceleration, time_column)
        .or_else(|| unkept_key_column(OtlpSignal::Metrics, acceleration, None))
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

/// What an export is told when a dataset of its signal is configured but none can store it,
/// and `dataset` does not set `access: read_write`. `UNIMPLEMENTED`, as in [`no_store_message`].
#[must_use]
pub fn read_only_store_message(signal: OtlpSignal, dataset: &str) -> String {
    format!(
        "The OpenTelemetry {} dataset '{dataset}' has no write access, so this export was not stored. Set `access: read_write` on it. See: {OTLP_DOCS}",
        signal.name()
    )
}

/// What an export is told when a dataset of its signal is configured but none can store it,
/// and `dataset` cannot load until its configuration changes. `UNIMPLEMENTED`, as in
/// [`no_store_message`].
///
/// It points to the error Spice logged for the dataset, which every refusal of a
/// configuration and every rejected definition is, and quotes none: that error can hold the
/// Spicepod's raw values, which an exporter does not need. Nor does it point to the dataset's
/// status, which a refused edit leaves as the table it replaced sets it.
#[must_use]
pub fn refused_store_message(signal: OtlpSignal, dataset: &str) -> String {
    format!(
        "The OpenTelemetry {} dataset '{dataset}' cannot load until its configuration changes, so this export was not stored. Fix the configuration error Spice logged for the dataset. See: {OTLP_DOCS}",
        signal.name()
    )
}

/// A dataset whose Spicepod names a signal but that stores none of its exports until the
/// Spicepod changes ([`store_targets`]).
///
/// Each names the dataset as the line Spice logged for it does: as SQL quotes it, as every
/// OpenTelemetry message does, or by its Spicepod spelling for a definition rejected before
/// it loads or a name no dataset can take, whose line names it so.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BlockedStore {
    /// The dataset, which does not set `access: read_write`.
    ReadOnly(String),
    /// The dataset, whose configuration cannot load.
    Configuration(String),
}

impl BlockedStore {
    /// What an export of `signal` is told when no dataset is left to store it.
    pub(crate) fn message(&self, signal: OtlpSignal) -> String {
        match self {
            Self::ReadOnly(dataset) => read_only_store_message(signal, dataset),
            Self::Configuration(dataset) => refused_store_message(signal, dataset),
        }
    }
}

/// The warning for a signal dataset that does not set `access: read_write`, so it stores
/// nothing.
#[must_use]
pub fn not_writable_message(signal: OtlpSignal, table: &TableReference) -> String {
    let name = signal.name();
    let table = table.to_quoted_string();
    format!(
        "Dataset '{table}' has no write access, so it stores no OpenTelemetry {name}. Set `access: read_write` on it to store them. See: {OTLP_DOCS}"
    )
}

/// What an export is told while a signal dataset is configured but not loaded, as during
/// startup. `UNAVAILABLE` is retryable, so exporters send the export again once it is.
#[must_use]
pub fn not_ready_message(signal: OtlpSignal, table: &TableReference) -> String {
    format!(
        "The OpenTelemetry {} dataset '{}' is not loaded yet, so this export was not stored; retry the export",
        signal.name(),
        table.to_quoted_string()
    )
}

/// What an export is told while a dataset of its signal has failed to load. `UNAVAILABLE` is
/// retryable, so exporters keep the export while the dataset is fixed.
#[must_use]
pub fn load_failed_message(signal: OtlpSignal, table: &TableReference) -> String {
    format!(
        "The OpenTelemetry {} dataset '{}' failed to load, so this export was not stored. Fix the dataset, whose status names the cause, and retry the export. See: {OTLP_DOCS}",
        signal.name(),
        table.to_quoted_string()
    )
}

/// Retryable refusal while a dataset still owes replay of acknowledged exports.
#[must_use]
pub(crate) fn recovery_pending_export_message(
    signal: OtlpSignal,
    table: &TableReference,
) -> String {
    format!(
        "The OpenTelemetry {} export was not stored in dataset '{}': its acknowledged ingest log has not been recovered. Retry after recovery; the dataset status names the cause. See: {OTLP_DOCS}",
        signal.name(),
        table.to_quoted_string()
    )
}

/// W5, for a signal dataset that failed to load, which holds its signal's exports back.
#[must_use]
pub fn refused_while_failed_message(signal: OtlpSignal, table: &TableReference) -> String {
    format!(
        "Dataset '{}' failed to load, so OpenTelemetry {} exports are refused until it loads, and none of the signal's datasets misses one. Its status names the cause. See: {OTLP_DOCS}",
        table.to_quoted_string(),
        signal.name()
    )
}

/// Whether a signal's store datasets can take an export now.
#[derive(Debug)]
pub(crate) enum Readiness {
    /// Every dataset loaded.
    Ready(Vec<StoreTarget>),
    /// `table` has not loaded, so the export waits for it: stored now, it would be missing
    /// from `table` once that loads. `failed` when its last load ended in an error.
    NotLoaded { table: TableReference, failed: bool },
}

/// Whether every one of `targets` can store an export now: writable once it has loaded, and
/// not one an export waits for ([`StoreTarget::waiting`]).
///
/// A dataset whose load failed holds the export back like one still loading. Its status does
/// not tell a failure the loader retries, or one a restart clears (such as a directory it
/// could not write), from one that lasts until its configuration changes, and storing the
/// export without it would leave the dataset without the export once it loads. The
/// configurations that cannot load are left out before this ([`store_targets`]).
pub(crate) fn readiness(
    targets: Vec<StoreTarget>,
    is_writable: impl Fn(&TableReference) -> bool,
    failed_to_load: impl Fn(&TableReference) -> bool,
) -> Readiness {
    if let Some(table) = targets
        .iter()
        .find(|target| target.waits || !is_writable(&target.table))
        .map(|target| &target.table)
    {
        return Readiness::NotLoaded {
            table: table.clone(),
            failed: failed_to_load(table),
        };
    }
    Readiness::Ready(targets)
}

/// The datasets an export of `signal` is stored in: `targets`, once every one has loaded
/// ([`readiness`]), each with the columns its table holds ([`with_table_columns`]).
///
/// # Errors
///
/// The message for an export that waits for a dataset, which is retryable.
pub(crate) async fn loaded_targets(
    engine: &dyn QueryEngine,
    runtime: Option<&Weak<Runtime>>,
    signal: OtlpSignal,
    targets: Vec<StoreTarget>,
    once_tracer: &OnceTracer,
) -> Result<Vec<StoreTarget>, String> {
    // Registration may temporarily remove a table after an ingest-log open
    // fails. Routing runs before `store_export`, but the recovery barrier
    // still holds until this table's acknowledged log has been replayed.
    let recovery_pending = |table: &TableReference| {
        runtime
            .and_then(Weak::upgrade)
            .is_some_and(|runtime| runtime.status().dataset_recovery_pending(table))
    };
    match readiness(
        targets,
        |table| engine.is_writable(table),
        |table| load_failed(runtime, table),
    ) {
        Readiness::Ready(targets) => with_table_columns(engine, signal, targets).await,
        Readiness::NotLoaded { table, .. } if recovery_pending(&table) => {
            Err(recovery_pending_export_message(signal, &table))
        }
        Readiness::NotLoaded {
            table,
            failed: false,
        } => {
            tracing::debug!(
                "OpenTelemetry export refused: {} dataset '{}' is not loaded yet",
                signal.name(),
                table.to_quoted_string()
            );
            Err(not_ready_message(signal, &table))
        }
        Readiness::NotLoaded {
            table,
            failed: true,
        } => {
            warn_once!(
                once_tracer,
                "{}",
                refused_while_failed_message(signal, &table)
            );
            Err(load_failed_message(signal, &table))
        }
    }
}

/// `targets`, each `from: otlp:<signal>` one with the columns its table holds now
/// ([`StoreTarget::with_columns_of`]). Its table is read once per export, which is a catalog
/// lookup.
///
/// # Errors
///
/// The message for an export that waits for a table to be registered, which is retryable, or
/// that a table's columns cannot hold.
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
        // Removed since it was found ready, as while its definition is replaced.
        let Some(table) = engine.get_table(&target.table).await else {
            return Err(not_ready_message(signal, &target.table));
        };
        let table_schema = table.schema();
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
                .map_err(|cause| {
                    format!(
                        "The OpenTelemetry {} dataset '{}' cannot store this export, so it was not stored: {cause}. See: {OTLP_DOCS}",
                        signal.name(),
                        target.table.to_quoted_string()
                    )
                })?;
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
    /// Whether an export waits for the dataset to load instead ([`readiness`]).
    waits: bool,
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
            waits: false,
        }
    }

    /// `table`, which an export waits for until it loads.
    pub(crate) fn waiting(signal: OtlpSignal, table: TableReference) -> Self {
        Self {
            waits: true,
            ..Self::new(signal, table, None)
        }
    }

    /// `table`, served by the table its dataset loaded as `store`, in the columns it holds.
    fn of_store(store: LoadedStore, table: TableReference) -> Self {
        let target = Self::new(store.signal, table, None);
        match store.kind {
            StoreKind::Otlp => target.into_otlp(),
            StoreKind::DeprecatedSink => target,
        }
    }

    /// A `from: otlp:<signal>` dataset ([`Self::otlp`]).
    fn into_otlp(mut self) -> Self {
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
    /// When the table holds a column the signal's store does not have, or lacks one every
    /// dataset of the signal keeps ([`OtlpSignal::required_columns`]).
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
                        "its table holds column '{}', which OpenTelemetry {} do not have",
                        field.name(),
                        signal.name()
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(missing) = signal
            .required_columns()
            .iter()
            .find(|column| table_schema.index_of(column).is_err())
        {
            return Err(format!(
                "its table has no column '{missing}', which every OpenTelemetry {} dataset keeps",
                signal.name()
            ));
        }
        let projection =
            (indices != (0..store.fields().len()).collect::<Vec<_>>()).then_some(indices);
        Ok(Self::new(signal, self.table.clone(), projection).into_otlp())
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

/// The datasets an export of `signal` is stored in, or waits for, in `runtime`'s app.
///
/// A dataset whose table serves the signal ([`live_store`]) stores it, whatever its spicepod
/// says now: an edit that was refused leaves that table serving, and storing in it is what
/// keeps the dataset from missing an export. Otherwise a dataset whose spicepod names the
/// signal and sets `access: read_write` is waited for, until a table that stores the signal
/// serves it. A dataset that does not set `access: read_write` stores nothing, which is logged
/// once per process through `once_tracer`.
///
/// A dataset whose configuration was refused, by its connector ([`otlp_store_columns`], and
/// [`legacy_metrics_store_error`] for the deprecated `sink` with `otlp_metrics: all`) or by
/// the runtime (rejected before any load, [`Runtime::rejects`], or refused by a load that is
/// no longer running, [`Runtime::load_refused`]), never loads until the spicepod changes, and
/// its error explains why, so it is not waited for: that would hold back every export of its
/// signal ([`readiness`]). The exception is a rejected definition whose predecessor's load
/// still runs and may register a table that stores the signal
/// ([`Runtime::may_register_store`]).
///
/// Whether each definition was rejected is read once, with the app: an edit applied while
/// the export is routed is seen by the exporter's next export, never by half of this one.
///
/// Spicepod names that resolve to one table are one target.
///
/// [`Routes::blocked`] is the first dataset, in the order they are checked, whose Spicepod
/// names the signal but that stores nothing until the Spicepod changes: without write access,
/// or with a configuration that cannot load. An export no target is left for names it.
pub(crate) async fn store_targets(
    runtime: Option<&Weak<Runtime>>,
    signal: OtlpSignal,
    once_tracer: &OnceTracer,
    engine: &dyn QueryEngine,
) -> Routes {
    let Some(runtime) = runtime.and_then(Weak::upgrade) else {
        return Routes::default();
    };
    // Released before the lookups below wait on a parked `sink`'s first write.
    let app = runtime.app().read().await.clone();
    let Some(app) = app else {
        return Routes::default();
    };
    let datafusion = runtime.datafusion();
    let mut targets = Vec::new();
    let mut blocked = None;
    // Two spicepod names can name one table (`events` and `spice.public.events`); it is a
    // target once, or each export would be stored in it twice.
    let mut tables = HashSet::new();
    // The definitions that load come first, so each claims its table under its own name before
    // a rejected one that names the same table. Each group keeps the spicepod's order.
    let mut datasets: Vec<_> = app
        .datasets
        .iter()
        .map(|dataset| (dataset, runtime.rejects(&dataset.name)))
        .collect();
    datasets.sort_by_key(|(_, rejected)| *rejected);
    for (dataset, rejected) in datasets {
        let names_signal = dataset_signal(dataset) == Some(signal);
        // A name no dataset can take never named a loaded table, whichever table it resolves to.
        let Ok(table) = crate::component::dataset::Dataset::parse_table_reference(&dataset.name)
        else {
            if names_signal {
                blocked.get_or_insert_with(|| BlockedStore::Configuration(dataset.name.clone()));
            }
            continue;
        };
        let refused = || BlockedStore::Configuration(table.to_quoted_string());
        let resolved = crate::datafusion::resolve_table_reference(table.clone());
        if tables.contains(&resolved) {
            continue;
        }
        // A rejected definition never loads, but a load of the definition it replaced may still
        // run and register a table that stores the signal. Read before the table is looked up:
        // a load registers its table before it ends, so one seen running here has registered
        // the table the lookup finds, or has not registered it yet.
        let predecessor_loads = rejected && runtime.may_register_store(&dataset.name, signal);
        if let Some(store) = live_store(engine, &datafusion, &table).await
            && store.signal == signal
        {
            tables.insert(resolved);
            targets.push(StoreTarget::of_store(store, table));
            continue;
        }
        // The export waits for that load, or the table it registers would miss an acknowledged
        // export.
        if rejected {
            if predecessor_loads {
                tables.insert(resolved);
                targets.push(StoreTarget::waiting(signal, table));
            } else if names_signal {
                blocked.get_or_insert_with(|| BlockedStore::Configuration(dataset.name.clone()));
            }
            continue;
        }
        if !names_signal {
            continue;
        }
        let otlp = signal_of_from(&dataset.from).is_some();
        let time_column = dataset.time_column.as_deref();
        // Only `from: otlp:<signal>` keeps the columns `columns:` lists. A `sink` dataset with
        // the deprecated `otlp_metrics: all` takes every column, as it did before `columns:`
        // selected any.
        let loads = match StoreAcceleration::of_spicepod(dataset) {
            Err(_) => false,
            Ok(acceleration) if otlp => otlp_store_columns(
                signal,
                acceleration.as_ref(),
                &dataset.columns,
                embedded_column(&dataset.columns, &dataset.embeddings),
                time_column,
            )
            .is_ok(),
            Ok(acceleration) => legacy_metrics_store_error(
                param_is_set(dataset, RETIRED_LOGS_PARAM),
                acceleration.as_ref(),
                time_column,
            )
            .is_none(),
        };
        if !loads {
            blocked.get_or_insert_with(refused);
            continue;
        }
        if !runtime_component::access::AccessMode::from(dataset.access.clone()).allows_write() {
            warn_once!(once_tracer, "{}", not_writable_message(signal, &table));
            blocked.get_or_insert_with(|| BlockedStore::ReadOnly(table.to_quoted_string()));
            continue;
        }
        if runtime.load_refused(&dataset.name) {
            blocked.get_or_insert_with(refused);
            continue;
        }
        // No table that stores the signal serves it yet: it is loading, or a table its
        // configuration replaces still serves another signal or none.
        tables.insert(resolved);
        targets.push(StoreTarget::waiting(signal, table));
    }
    Routes { targets, blocked }
}

/// What [`store_targets`] found for a signal.
#[derive(Debug, Default)]
pub(crate) struct Routes {
    /// The datasets an export is stored in, or waits for.
    pub(crate) targets: Vec<StoreTarget>,
    /// The first dataset that names the signal but stores none of its exports until the
    /// Spicepod changes.
    pub(crate) blocked: Option<BlockedStore>,
}

/// The signal the writable table registered for `table` stores, read from the connector it
/// was loaded with, or `None` while no table that takes writes stores one.
///
/// A `sink` waits for its first write to register its table ([`DataFusion::parked_sink_store`]),
/// so until then its parked registration says what it stores.
///
/// [`DataFusion::parked_sink_store`]: crate::datafusion::DataFusion::parked_sink_store
async fn live_store(
    engine: &dyn QueryEngine,
    datafusion: &crate::datafusion::DataFusion,
    table: &TableReference,
) -> Option<LoadedStore> {
    if !engine.is_writable(table) {
        return None;
    }
    if let Some(provider) = engine.get_table_sync(table) {
        return connector_store(&provider);
    }
    match datafusion.parked_sink_store(table).await {
        Some(store) => store,
        // A first write registered it since it was looked up.
        None => engine
            .get_table_sync(table)
            .and_then(|provider| connector_store(&provider)),
    }
}

/// The signal `provider` stores: what the connector of the definition its acceleration was
/// built for stores ([`crate::dataconnector::sink::stores_of`]), recorded on that acceleration
/// when it was built, under the layers its columns add (full-text search).
///
/// `None` for a table that is not accelerated, since every store is, and for one built for a
/// definition whose connector stores no signal: such a table is not shown to store the signal,
/// so no export is stored in it.
pub(crate) fn connector_store(provider: &Arc<dyn TableProvider>) -> Option<LoadedStore> {
    crate::datafusion::accelerated_table_of(provider, |accelerated| {
        accelerated.source_contract::<LoadedStore>().copied()
    })
    .flatten()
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

    /// The datasets an export is stored in, once every one has loaded ([`loaded_targets`]).
    ///
    /// # Errors
    ///
    /// `UNIMPLEMENTED` when no dataset stores the signal, which exporters do not retry, and
    /// `UNAVAILABLE`, which they do, while one of them has not loaded. When a dataset names the
    /// signal but cannot store it until the Spicepod changes, the `UNIMPLEMENTED` message names
    /// it and the fix ([`Routes::blocked`]).
    pub(crate) async fn ready_targets(&self) -> Result<Vec<StoreTarget>, Status> {
        let routes = match &self.targets_override {
            Some(targets) => Routes {
                targets: targets.clone(),
                blocked: None,
            },
            None => {
                store_targets(
                    self.runtime.as_ref(),
                    self.signal,
                    &self.once_tracer,
                    self.datafusion.as_ref(),
                )
                .await
            }
        };
        if routes.targets.is_empty() {
            let message = routes.blocked.map_or_else(
                || no_store_message(self.signal),
                |blocked| blocked.message(self.signal),
            );
            warn_once!(self.once_tracer, "{}", message);
            return Err(Status::unimplemented(message));
        }
        loaded_targets(
            self.datafusion.as_ref(),
            self.runtime.as_ref(),
            self.signal,
            routes.targets,
            &self.once_tracer,
        )
        .await
        .map_err(Status::unavailable)
    }

    /// Stores `batches`, one export's `records` in the full store schema, in every target.
    ///
    /// # Errors
    ///
    /// `UNAVAILABLE`, which exporters retry, when a dataset did not store the export, and
    /// `UNIMPLEMENTED`, which they do not, when this node cannot write a dataset at all (a
    /// cluster scheduler, which holds no acceleration data).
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
                    target.table.to_quoted_string()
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
        if let Some(df) = df.as_ref()
            && let Some(engine) = df.accelerator_engine.as_ref()
        {
            let mut prepared: Vec<&Option<Vec<usize>>> = Vec::new();
            for (target, projected, stages) in &writes {
                if !stages
                    && !prepared.contains(&&target.projection)
                    && crate::staged_ingest::writes_here(
                        df,
                        &crate::otlp_staging::staged_name(&target.table),
                    )
                {
                    engine.prepare_append(projected);
                    prepared.push(&target.projection);
                }
            }
        }
        let writer_deadline = tokio::time::Instant::now() + crate::staged_ingest::WRITER_WAIT;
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
                        "Failed to store OpenTelemetry {name} in dataset '{}' through a staged batch, so the exporter received an error and may retry it. Cause: {}",
                        table.to_quoted_string(),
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
            // the retry the exporter is asked for writes each record once. The table must
            // still store the signal when the rows are inserted: an edit that replaced it with
            // one that stores another since the export was routed refuses the write, and the
            // retry is routed by what the dataset stores now.
            let written = match df.as_ref() {
                Some(df) => {
                    crate::staged_ingest::append(
                        df,
                        table,
                        target.schema(),
                        projected,
                        self.signal,
                        writer_deadline,
                    )
                    .await
                }
                None => self
                    .datafusion
                    .write_data(table, target.schema(), projected, UpdateType::Append)
                    .await
                    .map_err(AppendFailure::from),
            };
            if let Err(failure) = written {
                let dataset = table.to_quoted_string();
                match failure {
                    // Exporters do not retry `UNIMPLEMENTED`, and a retry cannot succeed here.
                    AppendFailure::Unsupported(reason) => {
                        warn_once!(
                            self.once_tracer,
                            "{}",
                            format!(
                                "OpenTelemetry {name} dataset '{dataset}' cannot store exports: {reason}"
                            )
                        );
                        return Err(Status::unimplemented(format!(
                            "The OpenTelemetry {name} dataset '{dataset}' cannot store this export: {reason}"
                        )));
                    }
                    AppendFailure::Here(cause) => tracing::warn!(
                        "Failed to write OpenTelemetry {name} to dataset '{dataset}', so the export was refused and the exporter will retry it. Cause: {cause}"
                    ),
                    AppendFailure::Elsewhere(cause) => tracing::warn!(
                        "Failed to store OpenTelemetry {name} in dataset '{dataset}' through the instance that writes it, so the export was refused and the exporter will retry it. Cause: {cause}"
                    ),
                }
                return Err(Status::unavailable(format!(
                    "Failed to write to the OpenTelemetry {name} dataset '{dataset}'; retry the export"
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

    /// A dataset can be removed after an export found it ready, as while its definition is
    /// replaced.
    #[tokio::test]
    async fn an_export_whose_dataset_is_removed_before_its_columns_are_read_is_retried() {
        let engine = crate::opentelemetry_traces::tests::FakeQueryEngine::new(&["otel_logs"], &[]);
        let target = StoreTarget::new(OtlpSignal::Logs, TableReference::bare("otel_logs"), None);
        let refused = loaded_targets(
            engine.as_ref(),
            None,
            OtlpSignal::Logs,
            vec![target.into_otlp()],
            &OnceTracer::new(),
        )
        .await;
        assert_eq!(
            refused.err().as_deref(),
            Some(
                "The OpenTelemetry logs dataset 'otel_logs' is not loaded yet, so this export was not stored; retry the export"
            )
        );
    }

    #[test]
    fn a_signal_dataset_whose_acceleration_names_no_mode_is_built_in_file_mode() {
        use crate::component::dataset::builder::DatasetBuilder;
        use spicepod::acceleration::{Acceleration as Spec, Mode as SpecMode};

        // The mode of the dataset the runtime builds from a Spicepod dataset alone, with no
        // app in between.
        let built = |from: &str, mode: Option<SpecMode>| {
            let mut dataset = spicepod_dataset(from, &[]);
            dataset.acceleration = Some(Spec {
                engine: Some("cayenne".to_string()),
                mode,
                ..Spec::default()
            });
            DatasetBuilder::try_from(dataset)
                .expect("the dataset is built")
                .acceleration
                .expect("the dataset keeps its acceleration")
                .mode
        };
        for from in ["otlp:logs", "otlp:metrics", "otlp:traces", "otlp:profiles"] {
            assert_eq!(built(from, None), Mode::File, "from: {from}");
            assert_eq!(
                built(from, Some(SpecMode::Memory)),
                Mode::Memory,
                "from: {from}"
            );
        }
        assert_eq!(built("sink:t", None), Mode::Memory);
        assert_eq!(built("postgres:public.t", None), Mode::Memory);
    }

    #[test]
    fn from_names_a_signal_only_through_the_otlp_connector() {
        assert_eq!(signal_of_from("otlp:logs"), Some(Ok(OtlpSignal::Logs)));
        assert_eq!(
            signal_of_from("otlp:metrics"),
            Some(Ok(OtlpSignal::Metrics))
        );
        assert_eq!(signal_of_from("otlp:traces"), Some(Ok(OtlpSignal::Traces)));
        assert_eq!(
            signal_of_from("otlp:profiles"),
            Some(Ok(OtlpSignal::Profiles))
        );
        assert_eq!(signal_of_from("otlp:profile"), Some(Err(())));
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
        .into_otlp();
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
            "its table holds column 'http_method', which OpenTelemetry traces do not have"
        );
        // A table without the time column, such as one `refresh_sql` narrowed, stores nothing
        // rather than records without their time.
        let body_only = store
            .project(&[store.index_of("span_name").expect("span_name")])
            .expect("projects");
        assert_eq!(
            configured
                .with_columns_of(OtlpSignal::Traces, &body_only)
                .expect_err("no time column"),
            "its table has no column 'timestamp', which every OpenTelemetry traces dataset keeps"
        );
    }

    /// Every dataset of a signal that has not loaded holds its exports back, whether it is
    /// still loading or its load failed, since either may load and would then miss the
    /// export; the first in the spicepod's order names the cause.
    #[test]
    fn an_export_waits_for_every_store_dataset_to_load() {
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

        match readiness(targets(&["a", "b"]), in_list(&["a", "b"]), in_list(&[])) {
            Readiness::Ready(targets) => assert_eq!(
                targets
                    .iter()
                    .map(|target| target.table.to_string())
                    .collect::<Vec<_>>(),
                ["a", "b"]
            ),
            other @ Readiness::NotLoaded { .. } => panic!("every dataset loaded: {other:?}"),
        }
        match readiness(targets(&["a", "b", "c"]), in_list(&["a"]), in_list(&["c"])) {
            Readiness::NotLoaded { table, failed } => {
                assert_eq!(table, TableReference::bare("b"));
                assert!(!failed, "'b' is still loading");
            }
            other @ Readiness::Ready(_) => panic!("'b' is still loading: {other:?}"),
        }
        match readiness(
            targets(&["a", "b", "c"]),
            in_list(&["a", "c"]),
            in_list(&["b"]),
        ) {
            Readiness::NotLoaded { table, failed } => {
                assert_eq!(table, TableReference::bare("b"));
                assert!(failed, "'b' failed to load");
            }
            other @ Readiness::Ready(_) => panic!("'b' failed and the others loaded: {other:?}"),
        }
        // A table that serves another signal until the dataset's configuration replaces it
        // takes writes, but not this signal's.
        let mut replaced = targets(&["a"]);
        replaced.push(StoreTarget::waiting(
            OtlpSignal::Traces,
            TableReference::bare("b"),
        ));
        match readiness(replaced, in_list(&["a", "b"]), in_list(&[])) {
            Readiness::NotLoaded { table, failed } => {
                assert_eq!(table, TableReference::bare("b"));
                assert!(!failed, "'b' is being replaced");
            }
            other @ Readiness::Ready(_) => panic!("'b' is being replaced: {other:?}"),
        }
        // A writable dataset stores the export whatever its status says, such as an error
        // from a refresh after it loaded.
        match readiness(targets(&["a"]), in_list(&["a"]), in_list(&["a"])) {
            Readiness::Ready(targets) => assert_eq!(targets.len(), 1),
            other @ Readiness::NotLoaded { .. } => panic!("'a' is writable: {other:?}"),
        }
        match readiness(Vec::new(), in_list(&[]), in_list(&[])) {
            Readiness::Ready(targets) => assert!(targets.is_empty()),
            other @ Readiness::NotLoaded { .. } => panic!("no dataset: {other:?}"),
        }
    }

    /// A dataset the connector refuses never loads, so it must not count as a store, and the
    /// spicepod form of its acceleration is read as the connector reads the loaded form: an
    /// unset engine is Cayenne and a removed engine is refused.
    #[test]
    fn only_an_acceleration_the_connector_loads_holds_a_signal() {
        use spicepod::acceleration::{
            Acceleration as Spec, Mode as SpecMode, RefreshMode as SpecRefresh,
        };
        let check_columns =
            |acceleration: Option<Spec>, columns: &[&str], time_column: Option<&str>| {
                let mut dataset = spicepod_dataset("otlp:traces", &[]);
                dataset.acceleration = acceleration;
                otlp_store_columns(
                    OtlpSignal::Traces,
                    StoreAcceleration::of_spicepod(&dataset)
                        .expect("column references parse")
                        .as_ref(),
                    &columns
                        .iter()
                        .map(|column| Column::new(column))
                        .collect::<Vec<_>>(),
                    None,
                    time_column,
                )
            };
        let check = |acceleration: Option<Spec>, time_column: Option<&str>| {
            check_columns(acceleration, &[], time_column)
        };
        let loads = |acceleration: Option<Spec>| check(acceleration, None).is_ok();
        let engine = |engine: Option<&str>, enabled: bool| {
            Some(Spec {
                enabled,
                engine: engine.map(str::to_string),
                ..Spec::default()
            })
        };
        assert!(loads(engine(Some("cayenne"), true)));
        assert!(loads(engine(Some("Cayenne"), true)));
        assert!(loads(engine(None, true)), "an unset engine is Cayenne");
        assert!(!loads(None), "no acceleration");
        assert!(!loads(engine(Some("cayenne"), false)), "disabled");
        assert!(!loads(engine(Some("duckdb"), true)), "a removed engine");
        assert!(!loads(engine(Some("no_such_engine"), true)));
        let refresh = |mode: SpecRefresh, primary_key: Option<&str>| {
            Some(Spec {
                refresh_mode: Some(mode),
                primary_key: primary_key.map(str::to_string),
                ..Spec::default()
            })
        };
        assert!(!loads(refresh(SpecRefresh::Full, None)));
        assert!(!loads(refresh(SpecRefresh::Caching, None)));
        assert_eq!(
            check(refresh(SpecRefresh::Append, None), None),
            Err(unordered_append_message(OtlpSignal::Traces)),
            "an append refresh needs an order"
        );
        check(refresh(SpecRefresh::Append, None), Some("timestamp"))
            .expect("a time column orders an append refresh");
        assert!(loads(refresh(SpecRefresh::Append, Some("span_id"))));
        assert_eq!(
            check(
                Some(Spec {
                    mode: Some(SpecMode::FileUpdate),
                    ..Spec::default()
                }),
                None
            ),
            Err(rebuilding_mode_message(OtlpSignal::Traces))
        );
        assert!(loads(Some(Spec {
            mode: Some(SpecMode::File),
            ..Spec::default()
        })));
        assert_eq!(
            check(
                Some(Spec {
                    refresh_sql: Some("SELECT span_name FROM spans".to_string()),
                    ..Spec::default()
                }),
                None
            ),
            Err(refresh_sql_message(OtlpSignal::Traces))
        );

        // A key or index column must be one the dataset keeps, or the acceleration refuses it.
        let keyed = |primary_key: &str, index: Option<&str>| {
            let mut indexes = std::collections::HashMap::new();
            if let Some(index) = index {
                indexes.insert(
                    index.to_string(),
                    spicepod::acceleration::IndexType::Enabled,
                );
            }
            Some(Spec {
                primary_key: Some(primary_key.to_string()),
                indexes,
                ..Spec::default()
            })
        };
        check(keyed("(trace_id, span_id)", Some("span_name")), None).expect("store columns");
        assert_eq!(
            check(keyed("no_such_column", None), None),
            Err(format!(
                "`acceleration.primary_key` names 'no_such_column', which must be one of the dataset's columns: {}. See: https://spiceai.org/docs/components/data-connectors/otlp",
                OtlpSignal::Traces
                    .store_schema()
                    .fields()
                    .iter()
                    .map(|field| format!("'{}'", field.name()))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        );
        assert_eq!(
            check_columns(keyed("span_id", None), &["timestamp", "trace_id"], None),
            Err("`acceleration.primary_key` names 'span_id', which must be one of the dataset's columns: 'timestamp', 'trace_id'. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string()),
            "a column `columns:` leaves out"
        );
        assert_eq!(
            check_columns(
                keyed("trace_id", Some("Span_Name")),
                &["timestamp", "trace_id"],
                None
            ),
            Err("`acceleration.indexes` names 'Span_Name', which must be one of the dataset's columns: 'timestamp', 'trace_id'. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string()),
        );
        // A key that does not parse fails the dataset's load, as the runtime reads it.
        let mut dataset = spicepod_dataset("otlp:traces", &[]);
        dataset.acceleration = keyed("(trace_id", None);
        assert_eq!(
            StoreAcceleration::of_spicepod(&dataset)
                .expect_err("an unclosed parenthesis does not parse"),
            util::column_reference::Error::UnclosedParenthesis {
                column_ref: "(trace_id".to_string()
            }
        );
    }

    /// A deprecated `sink` metrics store keeps its acceleration's other settings, but one that
    /// would delete what it stored, or cannot load, is refused like `from: otlp:metrics`, and
    /// so is one that also sets the retired `otlp_logs`.
    #[test]
    fn a_deprecated_metrics_store_keeps_what_it_stores() {
        let keeps = |refresh_mode: Option<RefreshMode>, file_update: bool, primary_key: bool| {
            legacy_metrics_store_error(
                false,
                Some(&StoreAcceleration {
                    refresh_mode,
                    file_update,
                    primary_key: if primary_key {
                        vec!["time_unix_nano".to_string(), "series_hash".to_string()]
                    } else {
                        Vec::new()
                    },
                    ..StoreAcceleration::default()
                }),
                None,
            )
        };
        assert_eq!(legacy_metrics_store_error(false, None, None), None);
        assert_eq!(
            legacy_metrics_store_error(true, None, None),
            Some(retired_logs_param_message())
        );
        assert_eq!(
            legacy_metrics_store_error(
                false,
                Some(&StoreAcceleration {
                    primary_key: vec!["no_such_column".to_string()],
                    ..StoreAcceleration::default()
                }),
                None
            ),
            Some(format!(
                "`acceleration.primary_key` names 'no_such_column', which must be one of the dataset's columns: {}. See: https://spiceai.org/docs/components/data-connectors/otlp",
                OtlpSignal::Metrics
                    .store_schema()
                    .fields()
                    .iter()
                    .map(|field| format!("'{}'", field.name()))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        );
        assert_eq!(keeps(None, false, false), None);
        assert_eq!(keeps(Some(RefreshMode::Append), false, true), None);
        assert_eq!(
            keeps(Some(RefreshMode::Full), false, true),
            Some(destructive_refresh_message(
                OtlpSignal::Metrics,
                RefreshMode::Full
            ))
        );
        assert_eq!(
            keeps(None, true, true),
            Some(rebuilding_mode_message(OtlpSignal::Metrics))
        );
        assert_eq!(
            keeps(Some(RefreshMode::Append), false, false),
            Some(unordered_append_message(OtlpSignal::Metrics))
        );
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
            "`params.otlp_logs` is now `from: otlp:logs`. Use `from: otlp:logs`, `otlp:metrics`, `otlp:traces` or `otlp:profiles`. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            unknown_signal_message("otlp:spans"),
            "`from: otlp:spans` names no OpenTelemetry signal. Use `from: otlp:logs`, `otlp:metrics`, `otlp:traces` or `otlp:profiles`. See: https://spiceai.org/docs/components/data-connectors/otlp"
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
        assert_eq!(
            BlockedStore::ReadOnly("app_logs".to_string()).message(OtlpSignal::Logs),
            "The OpenTelemetry logs dataset 'app_logs' has no write access, so this export was not stored. Set `access: read_write` on it. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            BlockedStore::Configuration("spans".to_string()).message(OtlpSignal::Traces),
            "The OpenTelemetry traces dataset 'spans' cannot load until its configuration changes, so this export was not stored. Fix the configuration error Spice logged for the dataset. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        // The metrics wording is the released one.
        assert_eq!(
            not_writable_message(OtlpSignal::Metrics, &TableReference::bare("m")),
            "Dataset 'm' has no write access, so it stores no OpenTelemetry metrics. Set `access: read_write` on it to store them. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            unordered_append_message(OtlpSignal::Logs),
            "`acceleration.refresh_mode: append` needs `time_column` or `acceleration.primary_key`. Set `time_column: timestamp` and `time_format: timestamptz`, or leave `acceleration.refresh_mode` unset. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            unordered_append_message(OtlpSignal::Metrics),
            "`acceleration.refresh_mode: append` needs `time_column` or `acceleration.primary_key`. Set `time_column: time_unix_nano` and `time_format: unix_nanos`, or leave `acceleration.refresh_mode` unset. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            refresh_sql_message(OtlpSignal::Traces),
            "OpenTelemetry traces arrive only by export, so `acceleration.refresh_sql` selects none of them. Remove it, and list the columns to keep in `columns:`. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        let spans = TableReference::bare("spans");
        assert_eq!(
            refused_while_failed_message(OtlpSignal::Traces, &spans),
            "Dataset 'spans' failed to load, so OpenTelemetry traces exports are refused until it loads, and none of the signal's datasets misses one. Its status names the cause. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            load_failed_message(OtlpSignal::Traces, &spans),
            "The OpenTelemetry traces dataset 'spans' failed to load, so this export was not stored. Fix the dataset, whose status names the cause, and retry the export. See: https://spiceai.org/docs/components/data-connectors/otlp"
        );
        assert_eq!(
            not_ready_message(OtlpSignal::Traces, &spans),
            "The OpenTelemetry traces dataset 'spans' is not loaded yet, so this export was not stored; retry the export"
        );
    }
}
