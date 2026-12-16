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

//! The `otlp` connector: `from: otlp:logs`, `from: otlp:metrics` and `from: otlp:traces`.
//!
//! Like `sink`, it has no source: every row arrives by an OpenTelemetry export to Spice and is
//! stored by the dataset's Cayenne acceleration. A dataset advertises its signal's store schema
//! (or the columns its `columns:` keeps) from the moment it loads, so it is queryable before
//! its first export. The receivers that write to it are [`crate::opentelemetry`],
//! [`crate::opentelemetry_logs`] and [`crate::opentelemetry_traces`]; which datasets they
//! write to is [`crate::otlp_datasets`].
//!
//! It lives beside `sink`, whose [`SinkConnector`] it builds, rather than in a connector crate:
//! the store schemas and the receivers are the runtime's.

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use super::{
    ConnectorComponent, ConnectorContext, ConnectorParams, DataConnector, DataConnectorError,
    DataConnectorFactory, ParameterSpec, sink::SinkConnector,
};
use crate::component::dataset::{
    DatasetSpec,
    acceleration::{Engine, Mode},
};
use crate::otlp_datasets::{
    OTLP_CONNECTOR, acceleration_required_message, destructive_refresh_message,
    keeps_stored_records, rebuilding_mode_message, signal_of_from, store_projection,
    unknown_signal_message,
};

/// Connector name for `from: otlp:<signal>`.
pub const OTLP_DATACONNECTOR: &str = OTLP_CONNECTOR;

/// The `otlp` connector's factory.
#[derive(Default, Copy, Clone)]
pub struct OtlpConnectorFactory {}

impl OtlpConnectorFactory {
    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self {}) as Arc<dyn DataConnectorFactory>
    }
}

/// The connector a dataset of `spec` reads, or why it cannot load: E4 for a `from` that names
/// no signal, E6 for a dataset Cayenne does not accelerate, a `refresh_mode` that would replace
/// the stored records with the empty source or a `mode: file_update` that would recreate them
/// from it, and E5 for `columns:` that drop a required column or name one the store does not
/// have.
fn connector_for(spec: &DatasetSpec) -> Result<SinkConnector, String> {
    let Some(Ok(signal)) = signal_of_from(&spec.from) else {
        return Err(unknown_signal_message(&spec.from));
    };
    let Some(acceleration) = spec
        .acceleration
        .as_ref()
        .filter(|acceleration| acceleration.enabled && acceleration.engine == Engine::Cayenne)
    else {
        return Err(acceleration_required_message(signal));
    };
    if let Some(refresh_mode) = acceleration
        .refresh_mode
        .filter(|mode| !keeps_stored_records(Some(*mode)))
    {
        return Err(destructive_refresh_message(signal, refresh_mode));
    }
    if acceleration.mode == Mode::FileUpdate {
        return Err(rebuilding_mode_message(signal));
    }
    let schema = signal.store_schema();
    let schema = match store_projection(
        signal,
        spec.columns.iter().map(|column| column.name.as_str()),
        spec.time_column.as_deref(),
    )? {
        Some(projection) => Arc::new(
            schema
                .project(&projection)
                .map_err(|error| error.to_string())?,
        ),
        None => schema,
    };
    Ok(SinkConnector::with_known_schema(schema))
}

impl DataConnectorFactory for OtlpConnectorFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        _context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = super::NewDataConnectorResult> + Send + 'a>> {
        Box::pin(async move {
            let result = match &params.component {
                ConnectorComponent::Dataset(spec) => connector_for(spec),
                // Only datasets store a signal.
                ConnectorComponent::Catalog(catalog) => Err(unknown_signal_message(&catalog.from)),
            };
            match result {
                Ok(connector) => Ok(Arc::new(connector) as Arc<dyn DataConnector>),
                Err(message) => Err(DataConnectorError::InvalidConfigurationNoSource {
                    dataconnector: OTLP_DATACONNECTOR.to_string(),
                    connector_component: params.component.clone(),
                    message,
                }
                .into()),
            }
        })
    }

    fn prefix(&self) -> &'static str {
        OTLP_DATACONNECTOR
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        &[]
    }
}

data_connector_api::register_data_connector!("otlp", OtlpConnectorFactory);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::component::dataset::acceleration::Acceleration;
    use crate::otlp_datasets::OtlpSignal;
    use datafusion::common::TableReference;
    use datafusion::datasource::TableProvider;
    use spicepod::semantic::Column;

    fn spec(from: &str, acceleration: Option<Acceleration>, columns: &[&str]) -> DatasetSpec {
        let mut spec = DatasetSpec::new(from, TableReference::bare("d"));
        spec.acceleration = acceleration;
        spec.columns = columns.iter().map(|name| Column::new(name)).collect();
        spec
    }

    fn cayenne() -> Acceleration {
        Acceleration {
            engine: Engine::Cayenne,
            ..Acceleration::default()
        }
    }

    #[test]
    fn each_signal_advertises_its_store_schema_from_the_start() {
        for signal in OtlpSignal::ALL {
            let from = format!("otlp:{}", signal.name());
            let connector = connector_for(&spec(&from, Some(cayenne()), &[])).expect("loads");
            assert!(connector.has_known_schema(), "{from}");
            assert_eq!(connector.schema(), signal.store_schema(), "{from}");
        }
    }

    #[test]
    fn columns_select_the_advertised_columns() {
        let connector = connector_for(&spec(
            "otlp:traces",
            Some(cayenne()),
            &["timestamp", "trace_id", "span_name"],
        ))
        .expect("loads");
        let schema = connector.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["timestamp", "trace_id", "span_name"]);
    }

    #[test]
    fn a_from_that_names_no_signal_fails_naming_the_signals() {
        assert_eq!(
            connector_for(&spec("otlp:spans", Some(cayenne()), &[])).err(),
            Some("`from: otlp:spans` names no OpenTelemetry signal. Use `from: otlp:logs`, `otlp:metrics` or `otlp:traces`. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
    }

    #[test]
    fn only_cayenne_stores_a_signal() {
        let disabled = Some(Acceleration {
            engine: Engine::Cayenne,
            enabled: false,
            ..Acceleration::default()
        });
        for acceleration in [None, disabled] {
            assert_eq!(
                connector_for(&spec("otlp:metrics", acceleration, &[])).err(),
                Some("OpenTelemetry metrics are stored by Cayenne. Set `acceleration.enabled: true` and `acceleration.engine: cayenne`. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
            );
        }
    }

    /// A sink-kind dataset reads no rows from its source, so a refresh that replaces the
    /// acceleration with the source's rows would delete every stored record.
    #[test]
    fn only_refresh_modes_that_keep_stored_records_load() {
        use crate::component::dataset::acceleration::RefreshMode;
        for mode in [None, Some(RefreshMode::Append), Some(RefreshMode::Disabled)] {
            let acceleration = Some(Acceleration {
                refresh_mode: mode,
                ..cayenne()
            });
            assert!(
                connector_for(&spec("otlp:traces", acceleration, &[])).is_ok(),
                "{mode:?}"
            );
        }
        for (mode, name) in [
            (RefreshMode::Full, "full"),
            (RefreshMode::Changes, "changes"),
            (RefreshMode::Caching, "caching"),
            (RefreshMode::Snapshot, "snapshot"),
        ] {
            let acceleration = Some(Acceleration {
                refresh_mode: Some(mode),
                ..cayenne()
            });
            assert_eq!(
                connector_for(&spec("otlp:traces", acceleration, &[])).err(),
                Some(format!(
                    "OpenTelemetry traces arrive only by export, and `acceleration.refresh_mode: {name}` would replace the stored traces with none. Set `acceleration.refresh_mode: append`. See: https://spiceai.org/docs/components/data-connectors/otlp"
                ))
            );
        }
    }

    /// `file_update` recreates the acceleration from the source when the columns change,
    /// which for this connector deletes every stored record.
    #[test]
    fn file_update_mode_fails() {
        let acceleration = Some(Acceleration {
            mode: Mode::FileUpdate,
            ..cayenne()
        });
        assert_eq!(
            connector_for(&spec("otlp:logs", acceleration, &[])).err(),
            Some("OpenTelemetry logs arrive only by export, and `acceleration.mode: file_update` would delete the stored logs when the dataset's columns change. Set `acceleration.mode: file`. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
        for mode in [Mode::Memory, Mode::File, Mode::FileCreate] {
            let acceleration = Some(Acceleration { mode, ..cayenne() });
            assert!(
                connector_for(&spec("otlp:logs", acceleration, &[])).is_ok(),
                "{mode:?}"
            );
        }
    }

    #[test]
    fn columns_that_drop_the_time_column_fail() {
        assert_eq!(
            connector_for(&spec("otlp:logs", Some(cayenne()), &["body"])).err(),
            Some("`columns:` keeps only the columns it lists, so it must include 'timestamp'. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
    }
}
