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

use crate::dataconnector::ConnectorContext;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion_datasource::sink::{DataSink, DataSinkExec};

use std::{any::Any, fmt, pin::Pin, sync::Arc};

use crate::component::dataset::{
    Dataset, DatasetSpec,
    acceleration::{Acceleration, Engine, RefreshMode},
};
use crate::dataaccelerator::spice_sys::dataset_checkpointer;
use crate::dataaccelerator::{AccelerationSource, AcceleratorEngineRegistry};
use datafusion::{
    catalog::Session,
    common::{Constraint, Constraints, project_schema},
    datasource::{TableProvider, TableType},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, dml::InsertOp},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, empty::EmptyExec, metrics::MetricsSet,
    },
};
use futures::Future;
use runtime_acceleration::sidecar::OpenOption;
use runtime_acceleration::snapshot::SnapshotBehavior;

use super::{
    ConnectorComponent, ConnectorParams, DataConnector, DataConnectorError, DataConnectorFactory,
    ParameterSpec,
};
use crate::otlp_datasets::{
    LoadedStore, OtlpSignal, RETIRED_LOGS_PARAM, StoreAcceleration, StoreKind,
    deprecated_metrics_param_message, legacy_metrics_store_error, retired_logs_param_message,
};

/// The schema a `sink` source advertises when it has no acceleration to inherit from.
///
/// A `sink` produces no data of its own; the single `placeholder` column exists only to give
/// it a non-empty, well-formed schema.
fn placeholder_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "placeholder",
        DataType::Utf8,
        false,
    )]))
}

/// The schema an accelerated `sink` dataset should advertise as its (no-op) source.
///
/// A `sink` dataset stores everything in its acceleration, so on restart the acceleration
/// checkpoint — e.g. the schema grown by the OpenTelemetry metric-dimension ingest — is the
/// authoritative schema, not the bare `placeholder`. Advertising `placeholder` instead makes
/// the federated-table reconciliation report every accelerated column as missing (and
/// `placeholder` as unexpected), deferring the dataset with a schema-mismatch warning on
/// every restart even though no source schema actually changed.
///
/// Returns `None` when there is no existing checkpoint to inherit — a first run, or a
/// non-file accelerator — so the caller falls back to [`placeholder_schema`], preserving the
/// pre-acceleration behavior.
pub(crate) async fn accelerated_checkpoint_schema(dataset: &Dataset) -> Option<SchemaRef> {
    recorded_checkpoint_schema(dataset)
        .await
        .map(runtime_table::accelerated::checkpoint_primary_key::without_acceleration_primary_key)
}

/// The acceleration checkpoint's schema as stored, including the primary key it
/// records for registering without the source (see
/// `runtime_table::accelerated::checkpoint_primary_key`). Everything that registers
/// a table from the checkpoint schema uses [`accelerated_checkpoint_schema`], which
/// leaves that key out.
pub(crate) async fn recorded_checkpoint_schema(dataset: &Dataset) -> Option<SchemaRef> {
    recorded_acceleration_checkpoint_schema(dataset, dataset.runtime.accelerator_engine_registry())
        .await
}

/// [`recorded_checkpoint_schema`] for any accelerated component, a view included.
pub(crate) async fn recorded_acceleration_checkpoint_schema(
    source: &dyn AccelerationSource,
    registry: Arc<AcceleratorEngineRegistry>,
) -> Option<SchemaRef> {
    if !source.is_file_accelerated() {
        return None;
    }
    let checkpoint = dataset_checkpointer(
        source,
        registry,
        OpenOption::OpenExisting,
        SnapshotBehavior::Disabled,
    )
    .await
    .ok()?;
    checkpoint.get_schema().await.ok().flatten()
}

/// [`recorded_checkpoint_schema`] when a refresh has loaded `dataset`'s acceleration,
/// and `None` when no checkpoint exists or it holds only a schema that
/// `DatasetCheckpointer::record_schema` recorded for an acceleration no refresh loads.
pub(crate) async fn loaded_checkpoint_schema(dataset: &Dataset) -> Option<SchemaRef> {
    if !dataset.is_file_accelerated() {
        return None;
    }
    let checkpoint = dataset_checkpointer(
        dataset,
        dataset.runtime.accelerator_engine_registry(),
        OpenOption::OpenExisting,
        SnapshotBehavior::Disabled,
    )
    .await
    .ok()?;
    if !checkpoint.exists().await {
        return None;
    }
    checkpoint.get_schema().await.ok().flatten()
}

/// Whether an accelerated `sink` dataset can be registered when the runtime loads it, rather
/// than parked until its first write supplies a schema.
///
/// A `sink` produces no rows of its own, so there is normally nothing to build a table from
/// until a write arrives. An acceleration that already holds this dataset's data is the
/// exception: its schema checkpoint is what `source` advertises (see
/// [`accelerated_checkpoint_schema`]), so the stored rows can be served from startup instead
/// of only once the next write registers the dataset.
///
/// Scoped to Cayenne, the engine whose files and metastore *are* the dataset — every other
/// engine keeps the wait-for-first-write behavior.
pub(crate) fn registers_from_acceleration(
    acceleration: Option<&Acceleration>,
    source: &dyn DataConnector,
) -> bool {
    acceleration.is_some_and(|settings| settings.engine == Engine::Cayenne)
        && source
            .as_any()
            .downcast_ref::<SinkConnector>()
            .is_some_and(SinkConnector::has_known_schema)
}

/// What the connector a dataset of `spec` loads with stores ([`SinkConnector::stores`]): the
/// signal of `from: otlp:<signal>`, or metrics for a `sink` that sets the deprecated
/// `otlp_metrics: all`. A table is built only once its connector has loaded, and the connector
/// decides what it stores from these same settings, so this is what a table built for `spec`
/// stores.
pub(crate) fn stores_of(spec: &DatasetSpec) -> Option<LoadedStore> {
    match crate::otlp_datasets::signal_of_from(&spec.from) {
        Some(signal) => signal.ok().map(|signal| LoadedStore {
            signal,
            kind: StoreKind::Otlp,
        }),
        None => (spec.source() == SINK_DATACONNECTOR && sets_deprecated_metrics_param(spec))
            .then_some(LoadedStore {
                signal: OtlpSignal::Metrics,
                kind: StoreKind::DeprecatedSink,
            }),
    }
}

/// Whether a `sink` dataset sets the deprecated `otlp_metrics: all`, which `from: otlp:metrics`
/// replaces.
fn sets_deprecated_metrics_param(spec: &DatasetSpec) -> bool {
    spec.params
        .get(crate::opentelemetry_store::OTLP_METRICS_PARAM)
        .is_some_and(|value| crate::opentelemetry_store::is_otlp_metrics_store_param(value))
}

/// Connector name for the [`SinkConnector`], as it appears in a dataset's `from: sink:...`.
pub const SINK_DATACONNECTOR: &str = "sink";

/// A no-op connector that allows for Spice to act as a "sink" for data.
///
/// Configure an accelerator to store data - the sink connector itself does nothing.
#[derive(Debug, Clone)]
pub struct SinkConnector {
    schema: SchemaRef,
    table_constraints: Constraints,
    /// Whether [`Self::schema`] is known before the first write: the one the acceleration
    /// already stores for this dataset, or a fixed schema such as the OTLP logs store's, rather
    /// than the bare [`placeholder_schema`]. Read by [`registers_from_acceleration`].
    schema_known: bool,
    /// Whether the dataset's first write registers it through this connector.
    from_first_write: bool,
    /// The OpenTelemetry signal the dataset stores, as it loaded. Exports are routed by it
    /// to the table serving the dataset, even after an edit its connector refused.
    stores: Option<LoadedStore>,
}

impl SinkConnector {
    #[must_use]
    pub fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            table_constraints: Constraints::new_unverified(vec![]),
            schema_known: false,
            from_first_write: false,
            stores: None,
        }
    }

    /// The connector of a dataset that stores the exports of `store`'s signal.
    #[must_use]
    pub(crate) fn storing(mut self, store: impl Into<Option<LoadedStore>>) -> Self {
        self.stores = store.into();
        self
    }

    /// The connector through which the first write to a dataset registers it, with the schema
    /// of that write.
    #[must_use]
    pub(crate) fn from_first_write(schema: SchemaRef) -> Self {
        Self {
            from_first_write: true,
            ..Self::new(schema)
        }
    }

    /// Whether the dataset's first write registers it through this connector.
    #[must_use]
    pub(crate) fn is_from_first_write(&self) -> bool {
        self.from_first_write
    }

    /// The OpenTelemetry signal the dataset stores, as it loaded.
    #[must_use]
    pub(crate) fn stores(&self) -> Option<LoadedStore> {
        self.stores
    }

    /// A connector advertising a schema known before the first write: the one the dataset's
    /// acceleration has checkpointed, or a fixed schema such as an OpenTelemetry signal's
    /// store (the `otlp` connector), as opposed to one whose schema came from a write or from
    /// [`placeholder_schema`].
    #[must_use]
    pub(crate) fn with_known_schema(schema: SchemaRef) -> Self {
        Self {
            schema_known: true,
            ..Self::new(schema)
        }
    }

    /// Whether this connector's schema is known before the first write, which is what makes
    /// the dataset registrable before its first write.
    #[must_use]
    pub(crate) fn has_known_schema(&self) -> bool {
        self.schema_known
    }

    #[must_use]
    pub fn with_primary_key(mut self, primary_key: &[String]) -> Self {
        let primary_key_idxs = primary_key
            .iter()
            .filter_map(|p| self.schema.column_with_name(p.as_str()))
            .map(|(idx, _)| idx)
            .collect::<Vec<_>>();

        self.table_constraints =
            Constraints::new_unverified(vec![Constraint::PrimaryKey(primary_key_idxs)]);
        self
    }
}

#[derive(Default, Copy, Clone)]
pub struct SinkConnectorFactory {}

impl SinkConnectorFactory {
    #[must_use]
    pub fn new() -> Self {
        Self {}
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

impl DataConnectorFactory for SinkConnectorFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = super::NewDataConnectorResult> + Send + 'a>> {
        Box::pin(async move {
            // Inherit the acceleration checkpoint schema when the dataset is accelerated, so a
            // restart re-advertises the stored (e.g. OTLP-evolved) schema instead of the bare
            // `placeholder` and the federated-table reconciliation sees no spurious change.
            // Reading the checkpoint needs the accelerator engine registry and the secrets, so
            // the spec is rebound to the runtime handles from the connector context; without a
            // context (connector unit tests) there is no accelerator to inherit from.
            if let ConnectorComponent::Dataset(spec) = &params.component {
                let sets_retired_logs_param = spec.params.contains_key(RETIRED_LOGS_PARAM);
                let stores_metrics = sets_deprecated_metrics_param(spec);
                let refusal = if stores_metrics {
                    // The released `otlp_metrics: all` keeps storing metrics, with a warning,
                    // unless the dataset cannot keep them, as `from: otlp:metrics` could not.
                    if !sets_retired_logs_param {
                        tracing::warn!(
                            "{}",
                            deprecated_metrics_param_message(&spec.name.to_string())
                        );
                    }
                    legacy_metrics_store_error(
                        sets_retired_logs_param,
                        StoreAcceleration::of_dataset(spec.acceleration.as_ref()).as_ref(),
                        spec.time_column.as_deref(),
                    )
                } else {
                    // `from: otlp:logs` replaced the unreleased `otlp_logs` param before any
                    // release, so a dataset that still sets it fails rather than storing nothing.
                    sets_retired_logs_param.then(retired_logs_param_message)
                };
                if let Some(message) = refusal {
                    return Err(DataConnectorError::InvalidConfigurationNoSource {
                        dataconnector: SINK_DATACONNECTOR.to_string(),
                        connector_component: params.component.clone(),
                        message,
                    }
                    .into());
                }
            }

            let checkpoint_schema = match &params.component {
                ConnectorComponent::Dataset(spec) => {
                    context.accelerated_checkpoint_schema(spec).await
                }
                ConnectorComponent::Catalog(_) => None,
            };

            // The metrics store schema is fixed, so a deprecated `otlp_metrics: all` dataset
            // with no checkpoint yet is registered at load and answers queries before its
            // first export.
            let stores_metrics = matches!(
                &params.component,
                ConnectorComponent::Dataset(spec) if sets_deprecated_metrics_param(spec)
            );
            let mut connector = match checkpoint_schema {
                Some(schema) => SinkConnector::with_known_schema(schema),
                None if stores_metrics => SinkConnector::with_known_schema(Arc::clone(
                    &crate::opentelemetry_store::METRICS_STORE_SCHEMA,
                )),
                None => SinkConnector::new(placeholder_schema()),
            };
            if let ConnectorComponent::Dataset(spec) = &params.component {
                connector = connector.storing(stores_of(spec));
            }

            Ok(Arc::new(connector) as Arc<dyn DataConnector>)
        })
    }

    fn prefix(&self) -> &'static str {
        SINK_DATACONNECTOR
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        PARAMETERS
    }
}

const PARAMETERS: &[ParameterSpec] = &[
    // Read by the OTLP metrics service from the dataset's params. Listing it here keeps
    // parameter processing from warning that it is unsupported, and rejects any other value
    // when the dataset is built. Its deprecation warning (W4) names the dataset, so it is
    // logged by the factory rather than by parameter processing.
    ParameterSpec::runtime(crate::opentelemetry_store::OTLP_METRICS_PARAM)
        .one_of_ignore_ascii_case(&[crate::opentelemetry_store::OTLP_METRICS_PARAM_ALL])
        .description(
            "Deprecated: use `from: otlp:metrics`. Set to `all` to store every metric received on `/v1/metrics` in this dataset.",
        ),
    // Replaced by `from: otlp:logs` before any release. Retired, so parameter processing drops
    // it without its "not supported" warning, and the factory fails the load naming the fix.
    ParameterSpec::runtime(RETIRED_LOGS_PARAM).moved_to("from: otlp:logs"),
];

#[async_trait]
impl DataConnector for SinkConnector {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn resolve_refresh_mode(&self, refresh_mode: Option<RefreshMode>) -> RefreshMode {
        refresh_mode.unwrap_or(RefreshMode::Disabled)
    }

    async fn read_provider(
        &self,
        _context: &dyn ConnectorContext,
        _dataset: &DatasetSpec,
    ) -> super::DataConnectorResult<Arc<dyn TableProvider>> {
        Ok(Arc::new(self.clone()))
    }

    async fn read_write_provider(
        &self,
        _context: &dyn ConnectorContext,
        _dataset: &DatasetSpec,
    ) -> Option<super::DataConnectorResult<Arc<dyn TableProvider>>> {
        Some(Ok(Arc::new(self.clone())))
    }
}

#[async_trait]
impl TableProvider for SinkConnector {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn constraints(&self) -> Option<&Constraints> {
        Some(&self.table_constraints)
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(EmptyExec::new(project_schema(
            &self.schema,
            projection,
        )?)))
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        _overwrite: InsertOp,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(DataSinkExec::new(
            input,
            Arc::new(SinkDataSink::new(self.schema())),
            None,
        )) as _)
    }
}

#[derive(Clone)]
struct SinkDataSink {
    schema: SchemaRef,
}

#[async_trait]
impl DataSink for SinkDataSink {
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        mut data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> datafusion::common::Result<u64> {
        use futures::StreamExt as _;
        // Drain the stream to satisfy the streaming contract even though
        // the sink discards the data.
        let mut rows: u64 = 0;
        while let Some(batch) = data.next().await {
            rows += batch?.num_rows() as u64;
        }
        Ok(rows)
    }
}

impl SinkDataSink {
    #[must_use]
    pub fn new(schema: SchemaRef) -> Self {
        Self { schema }
    }
}

impl std::fmt::Debug for SinkDataSink {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "SinkDataSink")
    }
}

impl DisplayAs for SinkDataSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        write!(f, "SinkDataSink")
    }
}

data_connector_api::register_data_connector!("sink", SinkConnectorFactory);

#[cfg(test)]
mod tests {
    use super::*;

    fn acceleration(engine: Engine) -> Acceleration {
        Acceleration {
            engine,
            ..Acceleration::default()
        }
    }

    fn stored_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("time_unix_nano", DataType::UInt64, true),
            Field::new("value", DataType::Float64, true),
        ]))
    }

    /// A table records what it stores from its definition ([`stores_of`]), which must be what
    /// the connector loaded for that definition stores: the signal `from: otlp:<signal>` names,
    /// metrics for a `sink` with the deprecated `otlp_metrics: all`, and nothing otherwise.
    #[test]
    fn a_definition_stores_what_its_connector_stores() {
        let otlp = |signal: OtlpSignal| {
            let spec = DatasetSpec::new(
                format!("otlp:{}", signal.name()),
                datafusion::common::TableReference::bare("d"),
            );
            (
                spec,
                Some(LoadedStore {
                    signal,
                    kind: StoreKind::Otlp,
                }),
            )
        };
        let mut metrics_sink =
            DatasetSpec::new("sink", datafusion::common::TableReference::bare("d"));
        metrics_sink.params.insert(
            crate::opentelemetry_store::OTLP_METRICS_PARAM.to_string(),
            "all".to_string(),
        );
        let cases = [
            otlp(OtlpSignal::Logs),
            otlp(OtlpSignal::Metrics),
            otlp(OtlpSignal::Traces),
            otlp(OtlpSignal::Profiles),
            (
                metrics_sink,
                Some(LoadedStore {
                    signal: OtlpSignal::Metrics,
                    kind: StoreKind::DeprecatedSink,
                }),
            ),
            (
                DatasetSpec::new("sink", datafusion::common::TableReference::bare("d")),
                None,
            ),
            (
                DatasetSpec::new("otlp:spans", datafusion::common::TableReference::bare("d")),
                None,
            ),
            (
                DatasetSpec::new(
                    "file:otlp.parquet",
                    datafusion::common::TableReference::bare("d"),
                ),
                None,
            ),
        ];
        for (spec, expected) in cases {
            assert_eq!(stores_of(&spec), expected, "{}", spec.from);
        }
    }

    #[test]
    fn cayenne_sink_carrying_its_acceleration_schema_registers_immediately() {
        let source = SinkConnector::with_known_schema(stored_schema());

        assert!(registers_from_acceleration(
            Some(&acceleration(Engine::Cayenne)),
            &source
        ));
    }

    #[test]
    fn sink_without_a_stored_schema_waits_for_its_first_write() {
        let source = SinkConnector::new(placeholder_schema());

        assert!(
            !registers_from_acceleration(Some(&acceleration(Engine::Cayenne)), &source),
            "a sink with nothing but the placeholder schema has no table to register yet"
        );
    }

    #[test]
    fn an_unaccelerated_sink_has_no_acceleration_to_register_from() {
        let source = SinkConnector::with_known_schema(stored_schema());

        assert!(!registers_from_acceleration(None, &source));
    }

    #[test]
    fn a_sink_advertising_its_acceleration_schema_serves_that_schema() {
        let source = SinkConnector::with_known_schema(stored_schema());

        assert!(source.has_known_schema());
        assert_eq!(source.schema(), stored_schema());
        assert!(!SinkConnector::new(placeholder_schema()).has_known_schema());
    }
}
