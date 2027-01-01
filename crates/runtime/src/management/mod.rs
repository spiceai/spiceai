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

const TASK_HISTORY_SINK_REMOTE_TABLE: &str = "runtime.task_history";
const TASK_HISTORY_SINK_TABLE: &str = "scp.task_history";
const DEFAULT_EXPORT_INTERVAL_SECS: u64 = 5;
/// How far back an export cycle reads task history.
const EXPORT_LOOKBACK: Duration = Duration::from_hours(72);
/// The most span ids one export query selects.
const MAX_EXPORT_SPANS_PER_QUERY: usize = 1024;
/// Rows are sent to the sink once this many bytes of them are buffered.
const MAX_EXPORT_BATCH_BYTES: usize = 8 * 1024 * 1024;

const SPAN_ID_COLUMN: &str = "span_id";
const TRACE_ID_COLUMN: &str = "trace_id";
const END_TIME_COLUMN: &str = "end_time";

use crate::dataconnector::parameters::RuntimeConnectorContext;
use std::{collections::HashMap, sync::Arc, time::Duration};

use arrow::{
    array::{Array, ArrayRef, AsArray, RecordBatch, StringArray},
    datatypes::{DataType, Int64Type},
    error::ArrowError,
};
use chrono::Utc;
use datafusion::{
    catalog::TableProvider,
    common::{ScalarValue, TableReference},
    datasource::DefaultTableSource,
    error::DataFusionError,
    execution::SessionStateBuilder,
    logical_expr::{LogicalPlanBuilder, ident},
    prelude::{DataFrame, SessionContext, lit},
};
use futures::StreamExt;
use runtime_secrets::{ParamStr, Secrets, get_params_with_secrets, iter_secret_references};
use secrecy::{ExposeSecret, SecretString};
use snafu::{ResultExt, Snafu, ensure};
use spice_cloud_client::endpoints::{
    DEFAULT_REGION as SPICE_CLOUD_DEFAULT_REGION, flight_endpoint as spice_cloud_flight_endpoint,
};
use spicepod::component::management::Management as SpicepodManagement;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use util::{
    RetryError,
    fibonacci_backoff::{FibonacciBackoff, FibonacciBackoffBuilder},
    retry,
};

use crate::{
    Runtime,
    component::access::AccessMode,
    component::dataset::builder::DatasetBuilder,
    dataconnector::{DataConnectorError, create_new_connector, parameters::ConnectorParamsBuilder},
    datafusion::{
        DataFusion, SPICE_RUNTIME_SCHEMA, builder::get_df_default_config, error::SpiceExternalError,
    },
    dataupdate::{DataUpdate, UpdateType},
    status::ComponentStatus,
    task_history::DEFAULT_TASK_HISTORY_TABLE,
};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Missing required secret: {name}. Specify a value."))]
    MissingRequiredSecret { name: String },

    #[snafu(display(
        "Dataset does not support read-write mode. Ensure the acceleration engine supports writes."
    ))]
    NoReadWriteProvider {},

    #[snafu(display(
        "Unable to create data connector: {source} Report a bug to request support: https://github.com/spiceai/spiceai/issues"
    ))]
    UnableToCreateDataConnector {
        source: Box<dyn std::error::Error + Sync + Send>,
    },

    #[snafu(display("Failed to create data connector for cloud management: {source}"))]
    UnableToCreateCloudTableProvider { source: DataConnectorError },

    #[snafu(display("Failed to export runtime task history records: {source}"))]
    UnableToExportTaskHistoryData {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

pub(crate) async fn init_management(
    runtime: Arc<Runtime>,
    config: &SpicepodManagement,
) -> Result<(), Error> {
    if !config.enabled {
        return Ok(());
    }

    let status = runtime.status();
    let endpoint_hint = management_endpoint_from_raw_params(&config.params);
    status.update_management(ComponentStatus::Initializing, endpoint_hint.clone());

    match Management::try_from(config, runtime).await {
        Ok(management) => {
            let endpoint = management.endpoint.clone();
            match management.start().await {
                Ok(()) => {
                    status.update_management(ComponentStatus::Ready, endpoint);
                    Ok(())
                }
                Err(err) => {
                    status.update_management(
                        ComponentStatus::error_with_message(err.to_string()),
                        endpoint,
                    );
                    Err(err)
                }
            }
        }
        Err(err) => {
            status.update_management(
                ComponentStatus::error_with_message(err.to_string()),
                endpoint_hint,
            );
            Err(err)
        }
    }
}

/// Spice Cloud Management
///
/// Implements runtime management and observability for Spice instances running
/// outside of the Spice Cloud Platform, enabling monitoring and troubleshooting capabilities
/// across on-premises and cluster environments.
pub(crate) struct Management {
    runtime: Arc<Runtime>,
    api_key: SecretString,
    params: HashMap<String, SecretString>,
    endpoint: String,
}

impl Management {
    pub async fn try_from(
        config: &SpicepodManagement,
        runtime: Arc<Runtime>,
    ) -> Result<Self, Error> {
        let secrets = runtime.secrets();

        // Validate `api_key` before region so a missing secret is not hidden
        // behind a dataset-key `spiceai_region` error from the spice.ai connector.
        let api_key = resolve_api_key(&secrets, &config.api_key).await?;
        let params = get_params_with_secrets(secrets, &config.params).await;
        let endpoint = management_endpoint(&params);

        Ok(Self {
            runtime,
            api_key,
            params,
            endpoint,
        })
    }

    pub async fn start(&self) -> Result<(), Error> {
        self.start_task_history_export().await?;
        tracing::info!("Connected to Spice Cloud for management and monitoring");
        Ok(())
    }

    async fn start_task_history_export(&self) -> Result<(), Error> {
        let app_ref = self.runtime.app();
        let app_lock = app_ref.read().await;
        if let Some(app) = app_lock.as_ref()
            && !app.runtime.task_history.enabled
        {
            tracing::debug!("Task history is disabled via configuration.");
            return Ok(());
        }
        drop(app_lock);

        self.init_task_history_sink_table().await?;

        let cancellation_token = CancellationToken::new();
        let df = self.runtime.datafusion();

        let _task = self
            .runtime
            .start_runtime_task(
                "task_history_export",
                Some(cancellation_token.clone()),
                async move {
                    let mut interval =
                        tokio::time::interval(Duration::from_secs(DEFAULT_EXPORT_INTERVAL_SECS));
                    let mut export_state = TaskHistoryExportState::default();

                    loop {
                        tokio::select! {
                            _ = interval.tick() => {
                            }
                            () = cancellation_token.cancelled() => {
                                // Runtime shutdown requested, write latest available data and stop exporting
                                let _ = Self::export_task_history_records(&df, &mut export_state).await;
                                tracing::debug!("Task history data export stopped");
                                break;
                            }
                        };

                        let _ = Self::export_task_history_records(&df, &mut export_state).await;
                    }

                    Ok(())
                },
            )
            .await;

        tracing::debug!("Enabled task history data export");

        Ok(())
    }

    async fn init_task_history_sink_table(&self) -> Result<(), Error> {
        let params = spiceai_sink_params(&self.api_key, &self.params);

        let sink = get_spiceai_table_provider(
            TASK_HISTORY_SINK_TABLE,
            TASK_HISTORY_SINK_REMOTE_TABLE,
            params,
            Arc::clone(&self.runtime),
        )
        .await?;

        self.runtime
            .datafusion()
            .register_table_as_writable_and_with_schema(TASK_HISTORY_SINK_TABLE.into(), sink)
            .boxed()
            .context(UnableToCreateDataConnectorSnafu)
    }

    /// Exports the task history rows Spice Cloud has not received yet, returning
    /// true if any were exported.
    ///
    /// Each cycle reads the keys of all rows still eligible for export, including
    /// late arrivals. It reads and sends full rows in bounded batches when their
    /// span and trace have not been sent successfully.
    async fn export_task_history_records(
        df: &Arc<DataFusion>,
        state: &mut TaskHistoryExportState,
    ) -> bool {
        let now_ns = unix_nanos_now();
        let floor = now_ns.saturating_sub(duration_nanos(EXPORT_LOOKBACK));
        state.forget_before(floor);
        let candidates = match read_task_history_span_keys(df, floor).await {
            Ok(candidates) => candidates,
            Err(e) => {
                if is_table_not_ready_error(&e) {
                    tracing::debug!("Task history table is not ready yet, retrying later");
                    return false;
                }

                tracing::warn!(
                    "{}. Retrying in {DEFAULT_EXPORT_INTERVAL_SECS} seconds",
                    Error::UnableToExportTaskHistoryData {
                        source: Box::new(e)
                    }
                );
                return false;
            }
        };

        let pending: Vec<Arc<str>> = state
            .unexported(&candidates)
            .map(|key| Arc::clone(&key.span_id))
            .collect();

        if pending.is_empty() {
            tracing::trace!("No task history records to export");
            return false;
        }

        let result = send_task_history_records(df, &pending, state).await;

        match result {
            Ok(sent) => sent > 0,
            Err(e) => {
                tracing::warn!("{e}. Retrying in {DEFAULT_EXPORT_INTERVAL_SECS} seconds");
                false
            }
        }
    }
}

/// The identity of one task history row, as far as the export needs it.
#[derive(Debug, Clone)]
struct SpanKey {
    span_id: Arc<str>,
    trace_id: Arc<str>,
    end_time_ns: i64,
}

/// Successful exports recorded while this task history exporter is running.
#[derive(Debug, Default)]
struct TaskHistoryExportState {
    /// Sent rows by span id, with the trace id and end time that were sent.
    exported: HashMap<Arc<str>, (Arc<str>, i64)>,
}

impl TaskHistoryExportState {
    /// The candidates not sent yet, or sent with a different trace id.
    fn unexported<'a>(&'a self, candidates: &'a [SpanKey]) -> impl Iterator<Item = &'a SpanKey> {
        candidates.iter().filter(|key| {
            self.exported
                .get(&key.span_id)
                .is_none_or(|(trace_id, _)| trace_id != &key.trace_id)
        })
    }

    fn mark_exported(&mut self, key: SpanKey) {
        self.exported
            .insert(key.span_id, (key.trace_id, key.end_time_ns));
    }

    /// Releases entries outside the same lookback used by the source query.
    fn forget_before(&mut self, floor: i64) {
        self.exported
            .retain(|_, (_, end_time_ns)| *end_time_ns >= floor);
    }
}

fn duration_nanos(duration: Duration) -> i64 {
    i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
}

fn unix_nanos_now() -> i64 {
    Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX)
}

async fn get_spiceai_table_provider(
    name: &str,
    cloud_dataset_path: &str,
    params: HashMap<String, String>,
    runtime: Arc<Runtime>,
) -> Result<Arc<dyn TableProvider>, Error> {
    let app_ref = runtime.app();
    let app_lock = app_ref.read().await;
    let Some(app) = app_lock.as_ref() else {
        return Err(Error::UnableToCreateDataConnector {
            source: "Missing App From Runtime".into(),
        });
    };

    let secrets = runtime.secrets();
    let tokio_io_runtime = runtime.tokio_io_runtime();

    let mut dataset = DatasetBuilder::try_new(format!("spice.ai/{cloud_dataset_path}"), name)
        .boxed()
        .context(UnableToCreateDataConnectorSnafu)?
        .with_app(Arc::clone(app))
        .with_runtime(runtime)
        .build()
        .boxed()
        .context(UnableToCreateDataConnectorSnafu)?
        .with_params(params);

    dataset.access = AccessMode::ReadWrite;

    let params = ConnectorParamsBuilder::for_dataset("spice.ai".into(), &dataset)
        .build(secrets, tokio_io_runtime)
        .await
        .context(UnableToCreateDataConnectorSnafu)?;

    let context = RuntimeConnectorContext::for_dataset(&dataset);
    let data_connector = create_new_connector("spice.ai", params, &context)
        .await
        .ok_or_else(|| NoReadWriteProviderSnafu {}.build())?
        .context(UnableToCreateDataConnectorSnafu)?;

    let source_table_provider = data_connector
        .read_write_provider(&context, &dataset)
        .await
        .ok_or_else(|| NoReadWriteProviderSnafu {}.build())?
        .context(UnableToCreateCloudTableProviderSnafu)?;

    Ok(source_table_provider)
}

async fn write_task_history_records_to_remote(
    df: &Arc<DataFusion>,
    data: Vec<RecordBatch>,
) -> Result<(), Error> {
    let Some(schema) = data.first().map(RecordBatch::schema) else {
        tracing::trace!("No records to export for task history");
        return Ok(());
    };

    let num_records: usize = data
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();

    let data_update = DataUpdate {
        schema,
        data,
        update_type: UpdateType::Append,
    };

    retry(retry_strategy(), || async {
        df.write_data(&TASK_HISTORY_SINK_TABLE.into(), data_update.clone())
            .await
            .map_err(RetryError::transient)
    })
    .await
    .boxed()
    .context(UnableToExportTaskHistoryDataSnafu)?;

    tracing::debug!("Exported {num_records} task history records");

    Ok(())
}

fn export_session() -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_config(get_df_default_config())
        .build();
    SessionContext::new_with_state(state)
}

/// A scan of the local task history table, or `None` while it is not registered.
async fn task_history_scan(
    df: &Arc<DataFusion>,
) -> Result<Option<LogicalPlanBuilder>, DataFusionError> {
    let Ok(table_provider) = df
        .get_accelerated_table_provider("runtime.task_history")
        .await
    else {
        // If the table provider is not available, it means task history is not registered or ready yet
        tracing::debug!("Task history table is not registered or ready yet.");
        return Ok(None);
    };

    let table_source = Arc::new(DefaultTableSource::new(Arc::clone(&table_provider)));

    LogicalPlanBuilder::scan(
        TableReference::partial(SPICE_RUNTIME_SCHEMA, DEFAULT_TASK_HISTORY_TABLE),
        table_source,
        None,
    )
    .map(Some)
}

/// The span id, trace id and end time of every task history row that ended at
/// or after `since_ns`.
async fn read_task_history_span_keys(
    df: &Arc<DataFusion>,
    since_ns: i64,
) -> Result<Vec<SpanKey>, DataFusionError> {
    let Some(scan) = task_history_scan(df).await? else {
        return Ok(vec![]);
    };

    let since = lit(ScalarValue::TimestampNanosecond(
        Some(since_ns),
        Some("UTC".into()),
    ));
    let logical_plan = scan
        .filter(ident(END_TIME_COLUMN).gt_eq(since))?
        .project(vec![
            ident(SPAN_ID_COLUMN),
            ident(TRACE_ID_COLUMN),
            ident(END_TIME_COLUMN),
        ])?
        .build()?;

    let mut stream = DataFrame::new(export_session().state(), logical_plan)
        .execute_stream()
        .await?;

    let mut keys = Vec::new();
    while let Some(batch) = stream.next().await {
        keys.extend(span_keys(&batch?)?);
    }
    Ok(keys)
}

/// Reads the full rows of `span_ids` and sends them to Spice Cloud in batches
/// of about [`MAX_EXPORT_BATCH_BYTES`], marking each batch exported once the
/// sink accepts it. Returns the number of rows sent.
async fn send_task_history_records(
    df: &Arc<DataFusion>,
    span_ids: &[Arc<str>],
    state: &mut TaskHistoryExportState,
) -> Result<usize, Error> {
    let mut sent = 0;

    for chunk in span_ids.chunks(MAX_EXPORT_SPANS_PER_QUERY) {
        let Some(scan) = task_history_scan(df)
            .await
            .boxed()
            .context(UnableToExportTaskHistoryDataSnafu)?
        else {
            return Ok(sent);
        };

        let ids = chunk.iter().map(|id| lit(id.as_ref())).collect();
        let logical_plan = scan
            .filter(ident(SPAN_ID_COLUMN).in_list(ids, false))
            .and_then(LogicalPlanBuilder::build)
            .boxed()
            .context(UnableToExportTaskHistoryDataSnafu)?;

        let mut stream = DataFrame::new(export_session().state(), logical_plan)
            .execute_stream()
            .await
            .boxed()
            .context(UnableToExportTaskHistoryDataSnafu)?;

        let mut buffered = Vec::new();
        let mut buffered_bytes = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.boxed().context(UnableToExportTaskHistoryDataSnafu)?;
            if batch.num_rows() == 0 {
                continue;
            }
            buffered_bytes += batch.get_array_memory_size();
            buffered.push(batch);
            if buffered_bytes >= MAX_EXPORT_BATCH_BYTES {
                sent += send_and_mark(df, std::mem::take(&mut buffered), state).await?;
                buffered_bytes = 0;
            }
        }
        sent += send_and_mark(df, buffered, state).await?;
    }

    Ok(sent)
}

async fn send_and_mark(
    df: &Arc<DataFusion>,
    batches: Vec<RecordBatch>,
    state: &mut TaskHistoryExportState,
) -> Result<usize, Error> {
    if batches.is_empty() {
        return Ok(0);
    }

    let mut keys = Vec::new();
    for batch in &batches {
        keys.extend(
            span_keys(batch)
                .boxed()
                .context(UnableToExportTaskHistoryDataSnafu)?,
        );
    }

    let rows = batches.iter().map(RecordBatch::num_rows).sum();
    write_task_history_records_to_remote(df, batches).await?;

    for key in keys {
        state.mark_exported(key);
    }
    Ok(rows)
}

fn span_keys(batch: &RecordBatch) -> Result<Vec<SpanKey>, ArrowError> {
    let span_ids = string_column(batch, SPAN_ID_COLUMN)?;
    let trace_ids = string_column(batch, TRACE_ID_COLUMN)?;
    let end_times = arrow::compute::cast(batch_column(batch, END_TIME_COLUMN)?, &DataType::Int64)?;
    let end_times = end_times.as_primitive::<Int64Type>();

    let mut keys = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        if span_ids.is_null(row) || trace_ids.is_null(row) || end_times.is_null(row) {
            continue;
        }
        keys.push(SpanKey {
            span_id: span_ids.value(row).into(),
            trace_id: trace_ids.value(row).into(),
            end_time_ns: end_times.value(row),
        });
    }
    Ok(keys)
}

fn batch_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef, ArrowError> {
    batch
        .column_by_name(name)
        .ok_or_else(|| ArrowError::SchemaError(format!("task history has no `{name}` column")))
}

fn string_column(batch: &RecordBatch, name: &str) -> Result<StringArray, ArrowError> {
    let array = arrow::compute::cast(batch_column(batch, name)?, &DataType::Utf8)?;
    Ok(array.as_string::<i32>().clone())
}

fn is_table_not_ready_error(e: &DataFusionError) -> bool {
    if let DataFusionError::External(e) = e
        && let Some(e) = e.downcast_ref::<SpiceExternalError>()
    {
        match e {
            SpiceExternalError::AccelerationNotReady { .. } => return true,
            SpiceExternalError::PartitionsUnavailable { .. }
            | SpiceExternalError::SchemaChangedDuringPlanning { .. }
            | SpiceExternalError::IngestLogUnreadable { .. } => {}
        }
    }
    false
}

/// Resolves `management.api_key` before any Cloud region is considered.
///
/// A `${ store:key }` reference that does not resolve — and an empty value —
/// become `Missing required secret: api_key`, matching the documented
/// troubleshooting table.
async fn resolve_api_key(
    secrets: &Arc<RwLock<Secrets>>,
    api_key: &str,
) -> Result<SecretString, Error> {
    ensure!(
        !api_key.trim().is_empty(),
        MissingRequiredSecretSnafu { name: "api_key" }
    );

    let secrets = Secrets::snapshot(secrets).await;

    if iter_secret_references(api_key).next().is_some() {
        let injected = secrets.inject_secrets("api_key", ParamStr(api_key)).await;
        ensure!(
            !injected.expose_secret().trim().is_empty(),
            MissingRequiredSecretSnafu { name: "api_key" }
        );
        return Ok(injected);
    }

    if let Ok(Some(secret)) = secrets.get_secret(api_key).await {
        return Ok(secret);
    }

    Ok(SecretString::new(api_key.to_string().into()))
}

fn optional_secret_param(params: &HashMap<String, SecretString>, key: &str) -> Option<String> {
    params
        .get(key)
        .map(|value| value.expose_secret().to_string())
        .filter(|value| !value.is_empty())
}

/// Connector params for the Cloud management sink.
///
/// When neither `region` nor `data_endpoint` is set, uses the documented Spice
/// Cloud default region so the `api_key`-only `management:` block works.
fn spiceai_sink_params(
    api_key: &SecretString,
    params: &HashMap<String, SecretString>,
) -> HashMap<String, String> {
    let mut sink = HashMap::new();
    sink.insert(
        "spiceai_api_key".to_string(),
        api_key.expose_secret().to_string(),
    );

    if let Some(endpoint) = optional_secret_param(params, "data_endpoint") {
        sink.insert("spiceai_endpoint".to_string(), endpoint);
    }

    if let Some(region) = optional_secret_param(params, "region") {
        sink.insert("spiceai_region".to_string(), region);
    } else if !sink.contains_key("spiceai_endpoint") {
        sink.insert(
            "spiceai_region".to_string(),
            SPICE_CLOUD_DEFAULT_REGION.to_string(),
        );
    }

    sink
}

fn resolve_management_endpoint(region: Option<&str>, data_endpoint: Option<&str>) -> String {
    if let Some(endpoint) = data_endpoint.filter(|value| !value.is_empty()) {
        return endpoint.to_string();
    }

    let region = region
        .filter(|value| !value.is_empty())
        .unwrap_or(SPICE_CLOUD_DEFAULT_REGION);
    spice_cloud_flight_endpoint(region)
}

fn management_endpoint(params: &HashMap<String, SecretString>) -> String {
    resolve_management_endpoint(
        optional_secret_param(params, "region").as_deref(),
        optional_secret_param(params, "data_endpoint").as_deref(),
    )
}

fn management_endpoint_from_raw_params(params: &HashMap<String, String>) -> String {
    resolve_management_endpoint(
        params.get("region").map(String::as_str),
        params.get("data_endpoint").map(String::as_str),
    )
}

fn retry_strategy() -> FibonacciBackoff {
    // Retry up to 10 times, with a maximum interval of 55 seconds between retries
    FibonacciBackoffBuilder::new().max_retries(Some(10)).build()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret_map(pairs: &[(&str, &str)]) -> HashMap<String, SecretString> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), SecretString::from(*value)))
            .collect()
    }

    #[test]
    fn minimal_block_defaults_spice_cloud_region() {
        let api_key = SecretString::from("000000|bogus");
        let params = spiceai_sink_params(&api_key, &HashMap::new());
        assert_eq!(
            params.get("spiceai_region").map(String::as_str),
            Some(SPICE_CLOUD_DEFAULT_REGION)
        );
        assert!(!params.contains_key("spiceai_endpoint"));
        assert_eq!(
            management_endpoint(&HashMap::new()),
            spice_cloud_flight_endpoint(SPICE_CLOUD_DEFAULT_REGION)
        );
        assert_eq!(
            management_endpoint_from_raw_params(&HashMap::new()),
            spice_cloud_flight_endpoint(SPICE_CLOUD_DEFAULT_REGION)
        );
    }

    #[test]
    fn explicit_region_is_preserved() {
        let api_key = SecretString::from("key");
        let params = spiceai_sink_params(&api_key, &secret_map(&[("region", "eu-central-1")]));
        assert_eq!(
            params.get("spiceai_region").map(String::as_str),
            Some("eu-central-1")
        );
    }

    #[test]
    fn data_endpoint_does_not_default_region() {
        let api_key = SecretString::from("key");
        let params = spiceai_sink_params(
            &api_key,
            &secret_map(&[("data_endpoint", "http://127.0.0.1:50051")]),
        );
        assert!(
            !params.contains_key("spiceai_region"),
            "a local data_endpoint must not invent a Cloud region: {params:?}"
        );
        assert_eq!(
            params.get("spiceai_endpoint").map(String::as_str),
            Some("http://127.0.0.1:50051")
        );
    }

    #[test]
    fn empty_region_is_treated_as_unset() {
        let api_key = SecretString::from("key");
        let params = spiceai_sink_params(&api_key, &secret_map(&[("region", "")]));
        assert_eq!(
            params.get("spiceai_region").map(String::as_str),
            Some(SPICE_CLOUD_DEFAULT_REGION)
        );
    }

    fn key(span_id: &str, trace_id: &str, end_time_ns: i64) -> SpanKey {
        SpanKey {
            span_id: span_id.into(),
            trace_id: trace_id.into(),
            end_time_ns,
        }
    }

    fn unexported_ids(state: &TaskHistoryExportState, candidates: &[SpanKey]) -> Vec<String> {
        state
            .unexported(candidates)
            .map(|key| key.span_id.to_string())
            .collect()
    }

    const NOW_NS: i64 = 1_000_000 * 1_000_000_000;

    #[test]
    fn export_selects_each_row_once_and_again_after_a_trace_id_change() {
        let mut state = TaskHistoryExportState::default();
        let first = vec![key("a", "t1", NOW_NS - 3), key("b", "t1", NOW_NS - 2)];
        assert_eq!(unexported_ids(&state, &first), ["a", "b"]);

        state.mark_exported(key("a", "t1", NOW_NS - 3));
        state.mark_exported(key("b", "t1", NOW_NS - 2));
        assert_eq!(unexported_ids(&state, &first), [] as [&str; 0]);

        // A trace id override rewrites the row: it is sent again.
        let second = vec![key("a", "t2", NOW_NS - 3), key("b", "t1", NOW_NS - 2)];
        assert_eq!(unexported_ids(&state, &second), ["a"]);
    }

    #[test]
    fn export_keeps_late_rows_eligible_and_forgets_rows_outside_the_lookback() {
        let mut state = TaskHistoryExportState::default();
        let floor = NOW_NS - duration_nanos(EXPORT_LOOKBACK);
        state.mark_exported(key("old", "t", floor - 1));
        state.mark_exported(key("sent", "t", NOW_NS));

        state.forget_before(floor);
        assert!(!state.exported.contains_key("old"));

        let candidates = [key("sent", "t", NOW_NS), key("late", "t", floor)];
        assert_eq!(unexported_ids(&state, &candidates), ["late"]);
    }

    #[tokio::test]
    async fn empty_api_key_is_missing_secret() {
        let secrets = Arc::new(RwLock::new(Secrets::new()));
        let err = resolve_api_key(&secrets, "")
            .await
            .expect_err("empty api_key must fail");
        assert!(
            err.to_string()
                .starts_with("Missing required secret: api_key"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn unresolved_secret_reference_is_missing_secret() {
        let secrets = Arc::new(RwLock::new(Secrets::new()));
        let err = resolve_api_key(&secrets, "${secrets:MANAGEMENT_TEST_UNSET_API_KEY}")
            .await
            .expect_err("missing secret must fail");
        assert!(
            err.to_string()
                .starts_with("Missing required secret: api_key"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn literal_api_key_is_kept() {
        let secrets = Arc::new(RwLock::new(Secrets::new()));
        let key = resolve_api_key(&secrets, "000000|bogus")
            .await
            .expect("literal api_key");
        assert_eq!(key.expose_secret(), "000000|bogus");
    }
}
