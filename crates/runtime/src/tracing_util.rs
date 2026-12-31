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

use datafusion::common::TableReference;

use crate::{
    component::dataset::{
        Dataset,
        acceleration::{self, Acceleration, Mode, RefreshMode, ZeroResultsAction},
    },
    dataconnector::DataConnector,
};

use std::fmt::Write;

// Format: Dataset taxi_trips registered (s3://spice-datasets-gjezag77s0hu/taxi_trips_2024_partitioned/), acceleration (duckdb), results cache enabled.
pub fn dataset_registered_trace(
    data_connector: &dyn DataConnector,
    ds: &Dataset,
    results_cache_enabled: bool,
) -> String {
    // The source is reported as `/v1/datasets` reports it: a key or password in its URL
    // would otherwise reach every log reader at the default level.
    let mut info = format!(
        "Dataset {} registered ({})",
        ds.name,
        redact::redact_source_credentials(&ds.from)
    );
    if let Some(acceleration) = &ds.acceleration
        && acceleration.enabled
    {
        let _ = write!(
            info,
            ", acceleration ({})",
            acceleration_info(Some(data_connector), acceleration)
        );
    }

    if results_cache_enabled {
        info.push_str(", results cache enabled");
    }

    info.push('.');
    info
}

// Format: View taxi_trips_vw registered, acceleration (duckdb)
pub fn view_registered_trace(
    table: &TableReference,
    acceleration: Option<&acceleration::Acceleration>,
) -> String {
    let mut info = format!("View {table} registered");
    if let Some(acceleration) = acceleration
        && acceleration.enabled
    {
        let _ = write!(
            info,
            ", acceleration ({})",
            acceleration_info(None, acceleration)
        );
    }

    info.push('.');
    info
}

// Format: sqlite:file, 30s refresh, 1hr retention, fallback on source on empty result
fn acceleration_info(
    data_connector: Option<&dyn DataConnector>,
    acceleration: &Acceleration,
) -> String {
    let mut info: String = acceleration.engine.to_string();

    if matches!(
        acceleration.mode,
        Mode::File | Mode::FileCreate | Mode::FileUpdate
    ) {
        info.push_str(":file");
    }

    let refresh_mode = if let Some(data_connector) = data_connector {
        data_connector.resolve_refresh_mode(acceleration.refresh_mode)
    } else {
        acceleration.refresh_mode.unwrap_or(RefreshMode::Disabled)
    };

    match refresh_mode {
        RefreshMode::Full | RefreshMode::Disabled => {}
        RefreshMode::Append => {
            info.push_str(", append");
        }
        RefreshMode::Changes => {
            info.push_str(", changes");
        }
        RefreshMode::Caching => {
            info.push_str(", caching");
        }
        RefreshMode::Snapshot => {
            info.push_str(", snapshot");
        }
    }

    if let Some(refresh_interval) = &acceleration.refresh_check_interval {
        let _ = write!(info, ", {refresh_interval:#?} refresh");
    }
    if let Some(retention_check_interval) = &acceleration.retention_check_interval
        && acceleration.retention_check_enabled
    {
        let _ = write!(info, ", {retention_check_interval} retention");
    }
    if acceleration.on_zero_results == ZeroResultsAction::UseSource {
        info.push_str(", fallback on source on empty result");
    }
    info
}

/// Every line `tracing` writes at `WARN` or above while `f` runs on this thread.
///
/// A thread-local subscriber: enough for synchronous code, and it keeps the capture from
/// seeing other tests' output. Returns the lines rather than a joined string so a caller can
/// *count* an emission — a duplicate-log regression is exactly what a presence check passes.
#[cfg(test)]
pub(crate) fn warn_lines_emitted_by(f: impl FnOnce()) -> Vec<String> {
    lines_emitted_by(tracing::Level::WARN, f)
}

/// [`warn_lines_emitted_by`], for lines at `level` or above.
#[cfg(test)]
pub(crate) fn lines_emitted_by(level: tracing::Level, f: impl FnOnce()) -> Vec<String> {
    use std::sync::Arc;

    #[derive(Clone, Default)]
    struct Capture(Arc<parking_lot::Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
        type Writer = Self;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    let sink = Capture::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(sink.clone())
        .with_ansi(false)
        .with_max_level(level)
        .finish();
    tracing::subscriber::with_default(subscriber, f);

    let captured = sink.0.lock();
    String::from_utf8_lossy(&captured)
        .lines()
        .map(str::to_owned)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::component::dataset::DatasetSpec;
    use crate::component::dataset::acceleration::Engine;
    use crate::component::dataset::builder::DatasetBuilder;
    use crate::dataconnector::DataConnectorResult;
    use async_trait::async_trait;
    use datafusion::datasource::TableProvider;
    use std::any::Any;
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(Debug)]
    struct TestDataConnector {}

    #[async_trait]
    impl DataConnector for TestDataConnector {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn read_provider(
            &self,
            _context: &dyn crate::dataconnector::ConnectorContext,
            _dataset: &DatasetSpec,
        ) -> DataConnectorResult<Arc<dyn TableProvider>> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn test_dataset_registered_trace_no_acceleration() {
        let app = app::AppBuilder::new("test").build();
        let rt = crate::Runtime::builder().build().await;
        let ds = DatasetBuilder::try_new("s3://taxi_trips/2024/".to_string(), "taxi_trips")
            .expect("Failed to create builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::new(rt))
            .build()
            .expect("Failed to build dataset");

        let test_data_connector: Arc<dyn DataConnector> = Arc::new(TestDataConnector {});
        let info = dataset_registered_trace(test_data_connector.as_ref(), &ds, false);
        assert_eq!(
            info,
            "Dataset taxi_trips registered (s3://taxi_trips/2024/)."
        );
    }

    /// The line is written at the default level, so a key or password in the source URL
    /// is left out, as `/v1/datasets` leaves it out.
    #[tokio::test]
    async fn test_dataset_registered_trace_redacts_source_credentials() {
        let app = app::AppBuilder::new("test").build();
        let rt = crate::Runtime::builder().build().await;
        let ds = DatasetBuilder::try_new(
            "https://alice:hunter2@api.example.com/v1/items?api_key=abc123&region=us".to_string(),
            "items",
        )
        .expect("Failed to create builder")
        .with_app(Arc::new(app))
        .with_runtime(Arc::new(rt))
        .build()
        .expect("Failed to build dataset");

        let test_data_connector: Arc<dyn DataConnector> = Arc::new(TestDataConnector {});
        let info = dataset_registered_trace(test_data_connector.as_ref(), &ds, false);
        assert_eq!(
            info,
            "Dataset items registered (https://api.example.com/v1/items?api_key=***&region=us)."
        );
    }

    #[tokio::test]
    async fn test_dataset_registered_trace_default_acceleration_cache() {
        let acceleration = Acceleration {
            enabled: true,
            ..Default::default()
        };

        let app = app::AppBuilder::new("test").build();
        let rt = crate::Runtime::builder().build().await;
        let mut ds = DatasetBuilder::try_new("s3://taxi_trips/2024/".to_string(), "taxi_trips")
            .expect("Failed to create builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::new(rt))
            .build()
            .expect("Failed to build dataset");
        ds.acceleration = Some(acceleration);

        let test_data_connector: Arc<dyn DataConnector> = Arc::new(TestDataConnector {});
        let info = dataset_registered_trace(test_data_connector.as_ref(), &ds, true);
        assert_eq!(
            info,
            "Dataset taxi_trips registered (s3://taxi_trips/2024/), acceleration (cayenne), results cache enabled."
        );
    }

    #[tokio::test]
    async fn test_dataset_registered_trace_with_acceleration_complex() {
        let acceleration = Acceleration {
            enabled: true,
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_mode: Some(RefreshMode::Append),
            refresh_check_interval: Some(Duration::from_secs(30)),
            retention_check_interval: Some("1hr".to_string()),
            retention_check_enabled: true,
            on_zero_results: ZeroResultsAction::UseSource,
            ..Default::default()
        };

        let app = app::AppBuilder::new("test").build();
        let rt = crate::Runtime::builder().build().await;

        let mut ds = DatasetBuilder::try_new("s3://taxi_trips/2024/".to_string(), "taxi_trips")
            .expect("Failed to create builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::new(rt))
            .build()
            .expect("Failed to build dataset");
        ds.acceleration = Some(acceleration);

        let test_data_connector: Arc<dyn DataConnector> = Arc::new(TestDataConnector {});
        let info = dataset_registered_trace(test_data_connector.as_ref(), &ds, false);
        assert_eq!(
            info,
            "Dataset taxi_trips registered (s3://taxi_trips/2024/), acceleration (cayenne:file, append, 30s refresh, 1hr retention, fallback on source on empty result)."
        );
    }

    #[test]
    fn test_view_registered_trace_no_acceleration() {
        let table_ref = TableReference::from("taxi_trips_vw");
        let info = view_registered_trace(&table_ref, None);
        assert_eq!(info, "View taxi_trips_vw registered.");
    }

    #[test]
    fn test_view_registered_trace_with_default_acceleration() {
        let table_ref = TableReference::from("taxi_trips_vw");
        let acceleration = Some(Acceleration {
            enabled: true,
            ..Default::default()
        });
        let info = view_registered_trace(&table_ref, acceleration.as_ref());
        assert_eq!(
            info,
            "View taxi_trips_vw registered, acceleration (cayenne)."
        );
    }

    #[test]
    fn test_view_registered_trace_with_complex_acceleration() {
        let table_ref = TableReference::from("taxi_trips_vw");
        let acceleration = Some(Acceleration {
            enabled: true,
            engine: Engine::Cayenne,
            mode: Mode::File,
            refresh_check_interval: Some(Duration::from_secs(30)),
            ..Default::default()
        });
        let info = view_registered_trace(&table_ref, acceleration.as_ref());
        assert_eq!(
            info,
            "View taxi_trips_vw registered, acceleration (cayenne:file, 30s refresh)."
        );
    }
}
