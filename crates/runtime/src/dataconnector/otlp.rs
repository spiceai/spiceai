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

//! The `otlp` connector: `from: otlp:logs`, `from: otlp:metrics`, `from: otlp:traces` and
//! `from: otlp:profiles`.
//!
//! Like `sink`, it has no source: every row arrives by an OpenTelemetry export to Spice and is
//! stored by the dataset's Cayenne acceleration. A dataset advertises its signal's store schema
//! (or the columns its `columns:` keeps) from the moment it loads, so it is queryable before
//! its first export. The receivers that write to it are [`crate::opentelemetry`],
//! [`crate::opentelemetry_logs`], [`crate::opentelemetry_traces`] and
//! [`crate::opentelemetry_profiles`]; which datasets they write to is
//! [`crate::otlp_datasets`].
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
use crate::component::dataset::DatasetSpec;
use crate::otlp_datasets::{
    LoadedStore, OTLP_CONNECTOR, StoreAcceleration, StoreKind, embedded_column, otlp_store_columns,
    signal_of_from, unknown_signal_message,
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
/// no signal, then the rules of [`otlp_store_columns`], which also decide which datasets
/// store a signal, so a dataset this refuses is never one.
fn connector_for(spec: &DatasetSpec) -> Result<SinkConnector, String> {
    let Some(Ok(signal)) = signal_of_from(&spec.from) else {
        return Err(unknown_signal_message(&spec.from));
    };
    let projection = otlp_store_columns(
        signal,
        StoreAcceleration::of_dataset(spec.acceleration.as_ref()).as_ref(),
        &spec.columns,
        embedded_column(&spec.columns, &spec.embeddings),
        spec.time_column.as_deref(),
    )?;
    let schema = signal.store_schema();
    let schema = match projection {
        Some(projection) => Arc::new(
            schema
                .project(&projection)
                .map_err(|error| error.to_string())?,
        ),
        None => schema,
    };
    Ok(
        SinkConnector::with_known_schema(schema).storing(LoadedStore {
            signal,
            kind: StoreKind::Otlp,
        }),
    )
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
    use crate::component::dataset::acceleration::{Acceleration, Engine, Mode};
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
            assert_eq!(
                connector.stores(),
                Some(LoadedStore {
                    signal,
                    kind: StoreKind::Otlp
                }),
                "{from}"
            );
            assert_eq!(
                crate::dataconnector::sink::stores_of(&spec(&from, Some(cayenne()), &[])),
                connector.stores(),
                "a table built for {from} records what its connector stores"
            );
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
            Some("`from: otlp:spans` names no OpenTelemetry signal. Use `from: otlp:logs`, `otlp:metrics`, `otlp:traces` or `otlp:profiles`. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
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
            let mut spec = spec("otlp:traces", acceleration, &[]);
            spec.time_column = Some("timestamp".to_string());
            assert!(connector_for(&spec).is_ok(), "{mode:?}");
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

    /// An `append` refresh orders what it reads by the time column or the primary key, and
    /// the acceleration refuses one with neither; the connector refuses it first, naming the
    /// signal's time column.
    #[test]
    fn an_append_refresh_needs_a_time_column_or_a_primary_key() {
        use crate::component::dataset::acceleration::RefreshMode;
        use datafusion_table_providers::util::column_reference::ColumnReference;
        let append = Acceleration {
            refresh_mode: Some(RefreshMode::Append),
            ..cayenne()
        };
        assert_eq!(
            connector_for(&spec("otlp:metrics", Some(append.clone()), &[])).err(),
            Some("`acceleration.refresh_mode: append` needs `time_column` or `acceleration.primary_key`. Set `time_column: time_unix_nano` and `time_format: unix_nanos`, or leave `acceleration.refresh_mode` unset. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
        let mut timed = spec("otlp:metrics", Some(append.clone()), &[]);
        timed.time_column = Some("time_unix_nano".to_string());
        connector_for(&timed).expect("a time column orders an append refresh");
        let keyed = Acceleration {
            primary_key: Some(ColumnReference::new(vec![
                "time_unix_nano".to_string(),
                "series_hash".to_string(),
            ])),
            ..append
        };
        connector_for(&spec("otlp:metrics", Some(keyed), &[]))
            .expect("a primary key orders an append refresh");
    }

    /// `refresh_sql` reads the empty source, so it could only narrow the table's columns,
    /// past the columns every dataset keeps.
    #[test]
    fn refresh_sql_fails() {
        let acceleration = Some(Acceleration {
            refresh_sql: Some("SELECT body FROM d".to_string()),
            ..cayenne()
        });
        assert_eq!(
            connector_for(&spec("otlp:logs", acceleration, &[])).err(),
            Some("OpenTelemetry logs arrive only by export, so `acceleration.refresh_sql` selects none of them. Remove it, and list the columns to keep in `columns:`. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
    }

    /// A store writes the records exported to it as they arrive, so it computes no
    /// embedding column, and every export would be refused.
    #[test]
    fn embeddings_on_a_column_fail() {
        let mut on_column = spec("otlp:logs", Some(cayenne()), &["timestamp", "body"]);
        on_column.columns[1].embeddings = vec![
            serde_json::from_value(serde_json::json!({ "from": "potion" }))
                .expect("an embedding column config"),
        ];
        assert_eq!(
            connector_for(&on_column).err(),
            Some("OpenTelemetry logs datasets do not support `embeddings`, set on column 'body'. Remove it. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );

        // The dataset's own `embeddings:` list adds the same computed column.
        let mut on_dataset = spec("otlp:logs", Some(cayenne()), &[]);
        on_dataset.embeddings = vec![
            serde_json::from_value(serde_json::json!({ "column": "body", "use": "potion" }))
                .expect("a dataset embedding config"),
        ];
        assert_eq!(
            connector_for(&on_dataset).err(),
            Some("OpenTelemetry logs datasets do not support `embeddings`, set on column 'body'. Remove it. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
    }

    /// The acceleration refuses a key on a column the table does not have, and a restart does
    /// not change that, so the connector refuses it first.
    #[test]
    fn a_primary_key_must_name_a_kept_column() {
        use datafusion_table_providers::util::column_reference::ColumnReference;
        let acceleration = Some(Acceleration {
            primary_key: Some(ColumnReference::new(vec!["span_id".to_string()])),
            ..cayenne()
        });
        assert_eq!(
            connector_for(&spec(
                "otlp:traces",
                acceleration.clone(),
                &["timestamp", "trace_id"]
            ))
            .err(),
            Some("`acceleration.primary_key` names 'span_id', which must be one of the dataset's columns: 'timestamp', 'trace_id'. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
        connector_for(&spec(
            "otlp:traces",
            acceleration,
            &["timestamp", "trace_id", "span_id"],
        ))
        .expect("a kept column");
    }

    #[test]
    fn columns_that_drop_the_time_column_fail() {
        assert_eq!(
            connector_for(&spec("otlp:logs", Some(cayenne()), &["body"])).err(),
            Some("`columns:` keeps only the columns it lists, so it must include 'timestamp'. See: https://spiceai.org/docs/components/data-connectors/otlp".to_string())
        );
    }
}
