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

// OpenTelemetry 0.32 deprecated the Zipkin exporter in favor of OTLP. Spice still
// supports Zipkin task-history export; migrating to OTLP is tracked separately.
#![expect(
    deprecated,
    reason = "Zipkin exporter deprecated in opentelemetry 0.32; Spice still supports Zipkin export"
)]

use std::sync::Arc;

use app::spicepod::component::runtime::OutputLevel;
use app::{
    App,
    spicepod::component::runtime::{TaskHistoryCapturedContext, TracingConfig, ZeroDataRetention},
};
use opentelemetry::{InstrumentationScope, trace::TracerProvider as _};
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    trace::{
        SdkTracerProvider, SpanData, SpanExporter,
        span_processor_with_async_runtime::BatchSpanProcessor,
    },
};
use opentelemetry_zipkin::ZipkinExporter;
use reqwest::Client;
use runtime::{
    datafusion::DataFusion,
    task_history::{self, otel_exporter::ContextShapedSpanExporter},
};
use runtime_query_engine::query_engine::QueryEngine;
use std::time::Duration;
use tracing::Subscriber;
use tracing_subscriber::{EnvFilter, filter, fmt, layer::Layer, prelude::*, registry::LookupSpan};

#[path = "tracing/dependency_log.rs"]
mod dependency_log;
#[path = "tracing/otel_logs.rs"]
pub mod otel_logs;

#[derive(PartialEq, Debug)]
pub enum LogVerbosity {
    Default,
    Verbose,
    VeryVerbose,
    Specific(String),
}

impl LogVerbosity {
    pub(crate) fn from_flags_and_env_and_config(
        verbose: bool,
        very_verbose: bool,
        env_var: &str,
        config_output_level: Option<OutputLevel>,
    ) -> Self {
        if very_verbose {
            return LogVerbosity::VeryVerbose;
        }

        if verbose {
            return LogVerbosity::Verbose;
        }

        if let Ok(filter) = std::env::var(env_var) {
            return LogVerbosity::Specific(filter);
        }

        match config_output_level {
            Some(OutputLevel::VeryVerbose) => LogVerbosity::VeryVerbose,
            Some(OutputLevel::Verbose) => LogVerbosity::Verbose,
            None | Some(OutputLevel::Info) => LogVerbosity::Default,
        }
    }
}

const INTERNAL_COMPONENTS: &[&str] = &[
    "app",
    "task_history",
    "spiced",
    "runtime",
    "secrets",
    "data_components",
    "connector_graphql",
    // Which identity signs a GitHub App's JWTs when its private key is in a key service.
    "connector_github",
    "cayenne",
    "cache",
    "extensions",
    "spice_cloud",
    "llms",
    // Downloads from the Hugging Face Hub: what is downloaded, its progress, and a load that
    // falls back to the cache.
    "huggingface_hub",
    "tpc_extension",
    "workers",
    "search",
    "ballista",
    "datafusion",
    "runtime_rate_control",
];

const OFF_FILTERS: &str = "reqwest_retry::middleware=off,opentelemetry=warn,opentelemetry_sdk=off,delta_kernel::log_segment=off,delta_kernel::listed_log_files=off,aws_config::imds::region=off,aws_config::meta::credentials::chain=off,tower::buffer=off,h2::codec=off";
const OFF_UNLESS_VERY_VERBOSE_FILTERS: &str = "datafusion_datasource::source=off,datafusion_optimizer::utils=off,datafusion_optimizer::optimizer=off,datafusion::physical_planner=off,tantivy=warn,text_embeddings_backend_candle=error,rmcp::service=error";

fn specific_env_filter(filter: &str) -> String {
    format!("{OFF_FILTERS},{filter}")
}

fn env_filter_string(v: &LogVerbosity) -> String {
    fn internal_components(level: &str) -> String {
        INTERNAL_COMPONENTS
            .iter()
            .map(|component| format!("{component}={level}"))
            .collect::<Vec<_>>()
            .join(",")
    }

    match v {
        LogVerbosity::Default => format!(
            "{},{OFF_FILTERS},{OFF_UNLESS_VERY_VERBOSE_FILTERS},WARN",
            internal_components("INFO")
        ),
        LogVerbosity::Verbose => format!(
            "{},{OFF_FILTERS},{OFF_UNLESS_VERY_VERBOSE_FILTERS},INFO",
            internal_components("DEBUG")
        ),
        LogVerbosity::VeryVerbose => {
            format!("{},{OFF_FILTERS},DEBUG", internal_components("TRACE"))
        }
        LogVerbosity::Specific(filter) => specific_env_filter(filter),
    }
}

impl From<LogVerbosity> for EnvFilter {
    fn from(v: LogVerbosity) -> Self {
        EnvFilter::new(env_filter_string(&v))
    }
}

fn specific_filter_enables_trace_logging(filter: &str) -> bool {
    filter.split(',').map(str::trim).any(|directive| {
        matches!(
            directive.rsplit('=').next().map(str::trim),
            Some(level) if level.eq_ignore_ascii_case("trace")
        )
    })
}

fn should_include_otel_location(is_release_build: bool, verbosity: &LogVerbosity) -> bool {
    if !is_release_build {
        return true;
    }

    match verbosity {
        LogVerbosity::Default | LogVerbosity::Verbose => false,
        LogVerbosity::VeryVerbose => true,
        LogVerbosity::Specific(filter) => specific_filter_enables_trace_logging(filter),
    }
}

/// Build the Cloud Connect log-capture layer, or `None` when Cloud Connect
/// is not configured for this instance.
///
/// When present, the layer mirrors console output into a bounded in-memory
/// ring buffer (ANSI stripped) that the `GetLogs` control message reads.
/// It is added *alongside* the terminal `fmt` layer, so normal logging is
/// unchanged. The same `task_history` exclusion as the console layer is
/// applied so span-only records don't pollute the log tail.
fn cloud_connect_log_capture_layer<S>(
    cloud_connect_configured: bool,
) -> Option<Box<dyn Layer<S> + Send + Sync>>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    if !cloud_connect_configured {
        return None;
    }
    let ring = crate::log_capture::install(crate::log_capture::DEFAULT_CAPACITY);
    Some(
        fmt::layer()
            .with_ansi(false)
            .with_writer(ring)
            .with_filter(filter::filter_fn(|metadata| {
                metadata.target() != "task_history"
            }))
            .boxed(),
    )
}

/// The bounded, rotating log files a supervised runtime writes, shared between
/// every `fmt` layer that writes to them.
///
/// One handle behind a mutex rather than one per call: rotation renames the
/// live file, and two writers rotating independently would each keep their own
/// idea of which file they are appending to.
#[derive(Clone)]
struct ServiceLogWriter(Arc<std::sync::Mutex<runtime_cloud_connect::service_log::RotatingLog>>);

impl ServiceLogWriter {
    /// Open the log files for a service started with `--service-log-dir`.
    fn open(dir: &std::path::Path) -> std::io::Result<Self> {
        Ok(Self(Arc::new(std::sync::Mutex::new(
            runtime_cloud_connect::service_log::RotatingLog::open(dir)?,
        ))))
    }
}

impl std::io::Write for ServiceLogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // A poisoned mutex means another thread panicked mid-record. The
        // remedy is still to write this one: losing the log of a process that
        // is failing is losing the account of why.
        let mut log = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        log.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let mut log = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        log.flush()
    }
}

impl<'a> fmt::MakeWriter<'a> for ServiceLogWriter {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Build the layer that writes the console log to a supervised instance's own
/// bounded files, or `None` when this runtime was not started with
/// `--service-log-dir`.
///
/// Added *alongside* the terminal layer rather than replacing it: a supervisor
/// may also be capturing stdout, and a runtime started by hand with the flag
/// must still print to the terminal it was started from.
///
/// Never coloured. These files are read back by `spice cloud logs`
/// and by whatever an operator greps them with, and SGR escapes between the
/// level and the target defeat a pattern written the way the line reads.
///
/// # Errors
///
/// Returns an error when the directory or its live file cannot be opened. This
/// fails startup on purpose: these files are the only log a managed service
/// has, and a service that came up with nowhere to write them would be
/// diagnosed by nothing.
fn service_log_layer<S>(
    dir: Option<&std::path::Path>,
) -> std::io::Result<Option<Box<dyn Layer<S> + Send + Sync>>>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let Some(dir) = dir else {
        return Ok(None);
    };
    let writer = ServiceLogWriter::open(dir)?;
    Ok(Some(
        fmt::layer()
            .with_ansi(false)
            .with_writer(writer)
            .with_filter(filter::filter_fn(|metadata| {
                metadata.target() != "task_history"
            }))
            .boxed(),
    ))
}

/// The layer that writes the human-readable log to `writer`, `spiced`'s stdout
/// in production.
///
/// A query's trace id arrives as a field of an entered span, which the default
/// event format renders ahead of the target — see
/// `runtime::task_history::correlation`. Nothing here does that work.
///
/// `ansi` decides whether each line carries SGR escapes. It is a parameter
/// rather than a literal because the answer depends on where the writer points:
/// escapes are what make an interactive log readable, and what make a redirected
/// one unreadable — a captured `spice.log` full of `\x1b[2m` defeats any pattern
/// written the way the line reads.
fn console_layer<S, W>(ansi: bool, writer: W) -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'a> fmt::MakeWriter<'a> + Send + Sync + 'static,
{
    fmt::layer()
        .with_ansi(ansi)
        .with_writer(writer)
        .with_filter(filter::filter_fn(|metadata| {
            metadata.target() != "task_history"
        }))
}

/// Whether the task-history sink layer is installed, i.e. whether spans and
/// events on the `task_history` target are persisted to the
/// `runtime.task_history` table.
///
/// This is the *only* thing `runtime.task_history.enabled` governs. Every other
/// layer is installed either way — see [`init_tracing`].
fn task_history_sink_enabled(app: Option<&Arc<App>>) -> bool {
    app.is_none_or(|app| app.runtime.task_history.enabled)
}

/// Republishes events on the `task_history` target to the in-memory event
/// stream keyed by their span, which is what `/v1/chat/completions` reads to
/// stream a completion's intermediate progress (`event_stream::get_event_stream`).
///
/// It shares the `task_history` target but writes no task-history row, so it is
/// independent of `runtime.task_history.enabled`.
fn progress_layer<S>() -> impl Layer<S>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    event_stream::EventStreamLayer::new("progress").with_filter(filter::filter_fn(|metadata| {
        metadata.target() == "task_history"
    }))
}

pub(crate) async fn init_tracing(
    app: Option<&Arc<App>>,
    config: Option<&TracingConfig>,
    df: Arc<DataFusion>,
    verbosity: LogVerbosity,
    cloud_connect_configured: bool,
    service_log_dir: Option<&std::path::Path>,
    otel_logs: Option<otel_logs::LogsSink>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let include_otel_location = should_include_otel_location(!cfg!(debug_assertions), &verbosity);
    let log_level_cap = zero_retention_log_filter(app);
    let verbosity_capped = log_level_cap.is_some() && verbosity != LogVerbosity::Default;
    let filter: EnvFilter = verbosity.into();
    // The console layer writes to stdout, so stdout is the stream whose
    // terminal-ness decides this — not stderr. `NO_COLOR` and `FORCE_COLOR`
    // override it, and the answer is cached process-wide, which keeps this
    // subscriber and the CLI's own painted output in agreement.
    let ansi = ansi_colors::colors_enabled_for(ansi_colors::Target::Stdout);

    // One stack, one place that installs the `log` bridge. Only the
    // task-history sink is conditional: the progress event stream and
    // `LogTracer` serve consumers that never read the task-history table, so
    // gating them on the same setting silently turns off dependency logging and
    // chat progress streaming for anyone who disables the table.
    let task_history_layer = if task_history_sink_enabled(app) {
        Some(datafusion_task_history_tracing(df, app, config, include_otel_location).await?)
    } else {
        None
    };

    let subscriber = tracing_subscriber::registry()
        .with(filter)
        .with(log_level_cap)
        .with(task_history_layer)
        .with(progress_layer())
        .with(console_layer(ansi, std::io::stdout))
        .with(service_log_layer(service_log_dir).map_err(|e| {
            format!(
                "Failed to open the Spice service log directory {}: {e}. A managed service writes \
                 its only log here, so it is not started without one. Check the directory exists \
                 and that this account can write it, then re-run \
                 `spice cloud service install`. See: https://spiceai.org/docs",
                service_log_dir
                    .unwrap_or_else(|| std::path::Path::new(""))
                    .display()
            )
        })?)
        .with(cloud_connect_log_capture_layer(cloud_connect_configured))
        .with(otel_logs.map(otel_logs::layer));

    tracing::subscriber::set_global_default(subscriber)?;
    if verbosity_capped {
        tracing::warn!(
            "runtime.zero_data_retention is enabled, so no log line below INFO is written. The requested log verbosity (-v, -vv, runtime.output_level or SPICED_LOG) is ignored below INFO."
        );
    }
    // Routes `log` records — which most of the dependency graph, DataFusion
    // included, emits instead of `tracing` — into the subscriber above. Nothing
    // else installs a global `log` logger, so without this every one of them is
    // discarded.
    dependency_log::init()?;

    Ok(())
}

/// The dependency log targets that print a provider's request or response body, at WARN and
/// above: the `async_openai` client logs a server error's body, and a body it cannot parse, which can be
/// a completion or a provider error that quotes the prompt.
const ZERO_RETENTION_SILENCED_TARGETS: [&str; 2] = ["async_openai::client", "async_openai::error"];

/// Under `runtime.zero_data_retention: enabled`, the log lines any setting can enable: none below INFO,
/// which print request content (SQL text, prompts, tool results), and none from a target in
/// [`ZERO_RETENTION_SILENCED_TARGETS`]. The runtime logs its own line for a failed provider call.
fn zero_retention_log_filter(app: Option<&Arc<App>>) -> Option<filter::Targets> {
    app.is_some_and(|app| app.runtime.zero_data_retention.is_enabled())
        .then(|| {
            filter::Targets::new()
                .with_default(filter::LevelFilter::INFO)
                .with_targets(
                    ZERO_RETENTION_SILENCED_TARGETS
                        .map(|target| (target, filter::LevelFilter::OFF)),
                )
        })
}

async fn datafusion_task_history_tracing<S>(
    df: Arc<DataFusion>,
    app: Option<&Arc<App>>,
    config: Option<&TracingConfig>,
    include_otel_location: bool,
) -> Result<impl Layer<S> + use<S>, Box<dyn std::error::Error + Send + Sync>>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    let app_name = app.as_ref().map(|app| app.name.clone());

    let captured_output = app
        .as_ref()
        .map(|app| app.runtime.task_history.get_captured_output())
        .transpose()?
        .unwrap_or_default();

    let captured_context = app
        .as_ref()
        .map(|app| app.runtime.task_history.get_captured_context())
        .transpose()?
        .unwrap_or_default();

    let min_sql_duration_ms = app
        .as_ref()
        .map(|app| app.runtime.task_history.min_sql_duration_as_millis())
        .transpose()?
        .flatten();

    let captured_plan = app
        .as_ref()
        .map(|app| app.runtime.task_history.get_captured_plan())
        .transpose()?
        .unwrap_or_default();

    let min_plan_duration_ms = app
        .as_ref()
        .map(|app| app.runtime.task_history.min_plan_duration_as_millis())
        .transpose()?
        .flatten();

    df.set_plan_capture_config(
        runtime::datafusion::query::plan_capture::PlanCaptureConfig {
            captured_plan: captured_plan.clone(),
            min_plan_duration_ms,
            min_sql_duration_ms,
        },
    );

    // Compute node_id for cluster mode: "host:port"
    let node_id: Option<Arc<str>> = df.cluster_config.effective_role().and_then(|_| {
        let host = df.cluster_config.node_advertise_address()?;
        let port = df.cluster_config.node_bind_address().port();
        Some(format!("{host}:{port}").into())
    });

    let zero_data_retention = app.map_or_default(|app| app.runtime.zero_data_retention);
    let (ballista_transform, ballista_retention) =
        runtime::datafusion::query::stage_history::BallistaStageMiddleware::pair();
    let query_engine = std::sync::Arc::clone(&df) as std::sync::Arc<dyn QueryEngine>;
    let task_history_exporter = task_history::otel_exporter::TaskHistoryExporter::new(
        query_engine,
        captured_output,
        captured_context.clone(),
        min_sql_duration_ms,
        captured_plan,
        min_plan_duration_ms,
        node_id,
    )
    .with_transform(ballista_transform)
    .with_retention(ballista_retention)
    .with_zero_data_retention(zero_data_retention);

    let zipkin_exporter =
        zipkin_task_history_otel_exporter(config, &captured_context, zero_data_retention).await?;
    // `busy_ns` and `idle_ns` cost a clock read and a span-extension write on every
    // poll of every future instrumented with a task span, and the task history
    // table drops both (see `AUTOGENERATED_LABELS`). Only Zipkin shows them, so only
    // a Zipkin export pays for them.
    let track_inactivity = zipkin_exporter.is_some();

    let service_name = app_name
        .as_ref()
        .map_or_else(|| "Spice.ai".to_string(), Clone::clone);

    let provider = tracer_provider(task_history_exporter, zipkin_exporter, service_name, None);
    let scope = InstrumentationScope::builder("task_history")
        .with_version(env!("CARGO_PKG_VERSION"))
        .build();
    let tracer = provider.tracer_with_scope(scope);

    let layer = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_location(include_otel_location)
        .with_tracked_inactivity(track_inactivity)
        .with_filter(filter::filter_fn(|metadata| {
            metadata.target() == "task_history"
        }));

    Ok(layer)
}

/// The Zipkin export of the task spans, shaped by `captured_context` as the `task_history` table
/// is, so a prompt that `captured_context: redacted` keeps out of the table is not sent to Zipkin.
async fn zipkin_task_history_otel_exporter(
    config: Option<&TracingConfig>,
    captured_context: &TaskHistoryCapturedContext,
    zero_data_retention: ZeroDataRetention,
) -> Result<
    Option<ContextShapedSpanExporter<ZipkinExporter>>,
    Box<dyn std::error::Error + Send + Sync>,
> {
    let Some(config) = config else {
        return Ok(None);
    };
    if !config.zipkin_enabled {
        return Ok(None);
    }

    let Some(zipkin_endpoint) = config.zipkin_endpoint.as_ref() else {
        return Err("zipkin_endpoint is required when zipkin_enabled is true".into());
    };

    if !is_zipkin_endpoint_reachable(zipkin_endpoint).await {
        eprintln!(
            "Zipkin endpoint '{zipkin_endpoint}' is not reachable. Skipping Zipkin exporter initialization."
        );
        return Ok(None);
    }

    let collector_endpoint: String = zipkin_endpoint.clone();

    let zipkin = ZipkinExporter::builder()
        .with_collector_endpoint(collector_endpoint)
        .with_http_client(
            // Under the batch processor's 30 s export timeout, so a collector
            // that stops answering fails the request and is logged.
            Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(20))
                .build()?,
        )
        .build()?;

    Ok(Some(
        ContextShapedSpanExporter::new(zipkin, captured_context.clone())
            .with_zero_data_retention(zero_data_retention),
    ))
}

async fn is_zipkin_endpoint_reachable(endpoint: &str) -> bool {
    let Ok(client) = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(5))
        .build()
    else {
        return false;
    };

    let url = format!("{endpoint}?serviceName=test");

    match client.get(&url).send().await {
        Ok(response) => response.status().is_success(),
        Err(_) => false,
    }
}

/// Task history and Zipkin each get their own batch processor, queue and worker,
/// so a slow or unresponsive Zipkin collector never holds a task-history write.
/// `timing`, when set, replaces the processors' default delay between exports
/// and export timeout.
fn tracer_provider<T, Z>(
    task_history: T,
    zipkin: Option<Z>,
    service_name: String,
    timing: Option<(Duration, Duration)>,
) -> SdkTracerProvider
where
    T: SpanExporter + 'static,
    Z: SpanExporter + 'static,
{
    let batch_config = || {
        let builder = opentelemetry_sdk::trace::BatchConfigBuilder::default();
        match timing {
            Some((delay, timeout)) => builder
                .with_scheduled_delay(delay)
                .with_max_export_timeout(timeout),
            None => builder,
        }
        .build()
    };
    let mut provider = SdkTracerProvider::builder().with_span_processor(
        BatchSpanProcessor::builder(
            LoggedExporter {
                exporter: task_history,
                failure: "Failed to write to task history",
            },
            opentelemetry_sdk::runtime::Tokio,
        )
        .with_batch_config(batch_config())
        .build(),
    );
    if let Some(zipkin) = zipkin {
        provider = provider.with_span_processor(
            BatchSpanProcessor::builder(
                LoggedExporter {
                    exporter: zipkin,
                    failure: "Failed to send traces to Zipkin",
                },
                opentelemetry_sdk::runtime::Tokio,
            )
            .with_batch_config(batch_config())
            .build(),
        );
    }
    provider
        .with_resource(Resource::builder().with_service_name(service_name).build())
        .build()
}

/// A span exporter that logs a failed export: the batch processor's own logging
/// is off.
struct LoggedExporter<E> {
    exporter: E,
    failure: &'static str,
}

impl<E: SpanExporter> std::fmt::Debug for LoggedExporter<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoggedExporter")
            .field("failure", &self.failure)
            .finish_non_exhaustive()
    }
}

impl<E: SpanExporter> SpanExporter for LoggedExporter<E> {
    fn export(&self, batch: Vec<SpanData>) -> impl futures::Future<Output = OTelSdkResult> + Send {
        let export = self.exporter.export(batch);
        let failure = self.failure;
        async move {
            let result = export.await;
            if let Err(e) = &result {
                tracing::warn!("{failure}: {e}");
            }
            result
        }
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.exporter.shutdown_with_timeout(timeout)
    }

    fn shutdown(&self) -> OTelSdkResult {
        self.exporter.shutdown()
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.exporter.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.exporter.set_resource(resource);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt as _;
    use std::sync::Mutex;
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Debug, Clone, Default)]
    struct Recording(Arc<Mutex<usize>>);

    impl SpanExporter for Recording {
        fn export(
            &self,
            batch: Vec<SpanData>,
        ) -> impl futures::Future<Output = OTelSdkResult> + Send {
            let count = Arc::clone(&self.0);
            async move {
                *count.lock().expect("lock") += batch.len();
                Ok(())
            }
        }
    }

    /// A Zipkin collector that does not answer until `release` is set; counts the
    /// exports that started.
    #[derive(Debug, Clone)]
    struct Hanging {
        started: Arc<std::sync::atomic::AtomicUsize>,
        release: tokio::sync::watch::Receiver<bool>,
    }

    impl SpanExporter for Hanging {
        fn export(
            &self,
            _batch: Vec<SpanData>,
        ) -> impl futures::Future<Output = OTelSdkResult> + Send {
            let started = Arc::clone(&self.started);
            let mut release = self.release.clone();
            async move {
                started.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _ = release.wait_for(|released| *released).await;
                Ok(())
            }
        }
    }

    /// Task history keeps receiving batches while a Zipkin export never finishes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_history_keeps_writing_while_zipkin_hangs() {
        use opentelemetry::trace::{Span as _, Tracer as _};
        let recorded = Recording::default();
        let (release, release_rx) = tokio::sync::watch::channel(false);
        let zipkin = Hanging {
            started: Arc::default(),
            release: release_rx,
        };
        // The Zipkin export hangs until the end of the test, longer than a round's
        // 5 s, so a round fails unless task history has its own processor.
        let provider = tracer_provider(
            recorded.clone(),
            Some(zipkin.clone()),
            "test".to_string(),
            Some((Duration::from_millis(50), Duration::from_secs(30))),
        );
        let tracer = provider.tracer("test");
        // Bound after `tracer`, so it drops first when an assertion fails: the
        // hung export then ends and the provider shuts down at once.
        let release = release;
        for round in 1..=3 {
            for _ in 0..2 {
                tracer.start("span").end();
            }
            let want = round * 2;
            // The two processors export on their own schedules; wait for both.
            for _ in 0..100 {
                if *recorded.0.lock().expect("lock") >= want
                    && zipkin.started.load(std::sync::atomic::Ordering::SeqCst) >= 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(
                *recorded.0.lock().expect("lock"),
                want,
                "round {round}: task history must not wait for the Zipkin export"
            );
            assert!(
                zipkin.started.load(std::sync::atomic::Ordering::SeqCst) >= 1,
                "round {round}: the spans also went to the Zipkin exporter"
            );
        }
        // Let the hung export finish, so the provider shuts down at once.
        release.send(true).expect("release");
        drop(provider);
    }

    /// A Zipkin collector on a free local port that answers the reachability probe and keeps
    /// the body of every span batch posted to it.
    async fn zipkin_collector() -> (String, Arc<Mutex<Vec<String>>>) {
        use axum::{Router, body::Bytes, extract::State, routing::get};

        type Bodies = Arc<Mutex<Vec<String>>>;
        let bodies = Bodies::default();
        let app = Router::new()
            .route(
                "/api/v2/spans",
                get(|| async { "[]" }).post(
                    |State(bodies): State<Bodies>, body: Bytes| async move {
                        bodies
                            .lock()
                            .expect("lock")
                            .push(String::from_utf8_lossy(&body).into_owned());
                    },
                ),
            )
            .with_state(Arc::clone(&bodies));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let endpoint = format!(
            "http://{}/api/v2/spans",
            listener.local_addr().expect("addr")
        );
        tokio::spawn(async move { axum::serve(listener, app).await });
        (endpoint, bodies)
    }

    /// Sends an `ai` span, which holds a prompt, and a `sql_query` span through the Zipkin
    /// exporter `zipkin_task_history_otel_exporter` builds, and returns what the collector received.
    async fn zipkin_payload(
        captured_context: &TaskHistoryCapturedContext,
        zero_data_retention: ZeroDataRetention,
    ) -> String {
        use opentelemetry::{
            KeyValue,
            trace::{Span as _, Tracer as _},
        };

        let (zipkin_endpoint, bodies) = zipkin_collector().await;
        let config = TracingConfig {
            zipkin_enabled: true,
            zipkin_endpoint: Some(zipkin_endpoint),
        };
        let zipkin =
            zipkin_task_history_otel_exporter(Some(&config), captured_context, zero_data_retention)
                .await
                .expect("build the Zipkin exporter")
                .expect("the collector is reachable");

        let provider = tracer_provider(
            Recording::default(),
            Some(zipkin),
            "test".to_string(),
            Some((Duration::from_millis(50), Duration::from_secs(30))),
        );
        let tracer = provider.tracer("test");
        for (task, input) in [
            ("ai", "ai('secret-prompt', 'model')"),
            ("sql_query", "SELECT 'plain-sql-text'"),
        ] {
            let mut span = tracer.start(task);
            span.set_attribute(KeyValue::new("input", input));
            span.set_attribute(KeyValue::new("model", "plain-model-label"));
            span.end();
        }

        for _ in 0..100 {
            if !bodies.lock().expect("lock").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let payload = bodies.lock().expect("lock").join("\n");
        assert!(!payload.is_empty(), "Zipkin received no spans");
        provider.shutdown().expect("shutdown");
        payload
    }

    /// `captured_context: redacted` reaches the Zipkin export: a prompt is sent as
    /// `[redacted]`, while SQL text and the labels the runtime chooses are sent whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_redacted_span_reaches_zipkin_redacted() {
        let payload = zipkin_payload(
            &TaskHistoryCapturedContext::Redacted,
            ZeroDataRetention::Disabled,
        )
        .await;

        assert!(
            payload.contains("[redacted]"),
            "the prompt is replaced in {payload}"
        );
        assert!(
            !payload.contains("secret-prompt"),
            "the prompt must not reach Zipkin, got {payload}"
        );
        assert!(
            payload.contains("SELECT 'plain-sql-text'"),
            "SQL text is outside captured_context, got {payload}"
        );
        assert!(payload.contains("plain-model-label"));
    }

    /// `captured_context: full` is the opt-in to send content as it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_span_reaches_zipkin_whole() {
        let payload = zipkin_payload(
            &TaskHistoryCapturedContext::Full,
            ZeroDataRetention::Disabled,
        )
        .await;

        assert!(payload.contains("secret-prompt"), "got {payload}");
        assert!(!payload.contains("[redacted]"), "got {payload}");
    }

    /// Zero retention overrides `captured_context: full`: the collector receives both spans, with
    /// the prompt and the SQL text replaced, and the labels the runtime chooses kept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zero_retention_span_reaches_zipkin_without_content() {
        let payload = zipkin_payload(
            &TaskHistoryCapturedContext::Full,
            ZeroDataRetention::Enabled,
        )
        .await;

        assert!(
            !payload.contains("secret-prompt"),
            "the prompt must not reach Zipkin, got {payload}"
        );
        assert!(
            !payload.contains("plain-sql-text"),
            "SQL text is content under zero retention, got {payload}"
        );
        assert!(payload.contains("[redacted]"), "got {payload}");
        assert!(
            payload.contains("plain-model-label"),
            "the spans arrived, got {payload}"
        );
    }

    /// Sink for a probe subscriber's console output, so a test can assert on
    /// what the `fmt` layer actually wrote.
    #[derive(Clone, Default)]
    struct ProbeWriter(Arc<Mutex<Vec<u8>>>);

    impl ProbeWriter {
        fn contents(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().expect("probe buffer poisoned")).into_owned()
        }
    }

    impl std::io::Write for ProbeWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("probe buffer poisoned")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for ProbeWriter {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// Emits a `WARN` and an `ERROR` event on the `text_embeddings_backend_candle`
    /// target through a subscriber assembled the way `init_tracing` assembles it —
    /// the `EnvFilter` for `$verbosity` in front of the console `fmt` layer — and
    /// evaluates to everything that reached the console.
    ///
    /// A macro rather than a function because `tracing` bakes the event target into
    /// a `static` callsite, so it cannot be passed in as a value; each expansion
    /// then also gets its own callsite, which keeps the process-wide callsite
    /// interest cache from carrying one verbosity's verdict into the next.
    macro_rules! candle_console_output {
        ($verbosity:expr) => {{
            let probe = ProbeWriter::default();
            let env_filter: EnvFilter = $verbosity.into();
            let subscriber = tracing_subscriber::registry()
                .with(env_filter)
                .with(console_layer(false, probe.clone()));

            tracing::subscriber::with_default(subscriber, || {
                tracing::warn!(
                    target: "text_embeddings_backend_candle",
                    "the config.json contains hidden_act=gelu"
                );
                tracing::error!(
                    target: "text_embeddings_backend_candle",
                    "could not load model weights"
                );
            });

            probe.contents()
        }};
    }

    #[test]
    fn candle_gelu_notice_is_hidden_unless_very_verbose() {
        let default = candle_console_output!(LogVerbosity::Default);
        assert!(
            !default.contains("hidden_act=gelu"),
            "default verbosity should drop the candle GeLU notice, got: {default}"
        );
        assert!(
            default.contains("could not load model weights"),
            "default verbosity must still surface candle errors, got: {default}"
        );

        let verbose = candle_console_output!(LogVerbosity::Verbose);
        assert!(
            !verbose.contains("hidden_act=gelu"),
            "verbose should drop the candle GeLU notice, got: {verbose}"
        );
        assert!(
            verbose.contains("could not load model weights"),
            "verbose must still surface candle errors, got: {verbose}"
        );

        let very_verbose = candle_console_output!(LogVerbosity::VeryVerbose);
        assert!(
            very_verbose.contains("hidden_act=gelu"),
            "very verbose should reveal the candle GeLU notice, got: {very_verbose}"
        );
        assert!(
            very_verbose.contains("could not load model weights"),
            "very verbose must still surface candle errors, got: {very_verbose}"
        );
    }

    /// Runs `console_layer` the way `init_tracing` runs it and returns what
    /// reached the writer: a `runtime` event, plus a `task_history` event that
    /// the layer's filter must keep out of the console.
    fn console_layer_output(ansi: bool) -> String {
        let probe = ProbeWriter::default();
        let subscriber = tracing_subscriber::registry().with(console_layer(ansi, probe.clone()));

        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(
                target: "runtime::accelerated::refresh_task",
                "Failed to load data for dataset taxi_trips"
            );
            tracing::info!(target: "task_history", "sql_query");
        });

        probe.contents()
    }

    /// A redirected `spice.log` must be plain text. Colouring it unconditionally
    /// puts escapes between the level and the target, so a pattern written the
    /// way the line reads cannot match it.
    #[test]
    fn console_layer_omits_ansi_escapes_when_the_sink_is_not_a_terminal() {
        let plain = console_layer_output(false);

        assert!(
            !plain.contains('\x1b'),
            "an uncoloured console layer must emit no escape sequences, got: {plain:?}"
        );
        assert!(
            plain.contains("Failed to load data for dataset taxi_trips"),
            "the event itself must still reach the console, got: {plain}"
        );
        assert!(
            !plain.contains("sql_query"),
            "task_history records belong to the task-history table, not the console, got: {plain}"
        );
    }

    /// The point of the whole exercise: a query's records name the id that
    /// finds them — including records from a crate that knows nothing about
    /// task history — while a record outside any query claims no id.
    #[test]
    fn console_layer_names_the_trace_id_of_the_task_in_scope() {
        let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
        let probe = ProbeWriter::default();
        let subscriber = tracing_subscriber::registry().with(console_layer(false, probe.clone()));

        let request_context = runtime_request_context::RequestContext::builder(
            runtime_request_context::Protocol::Http,
        )
        .with_client_trace_id(Some(std::sync::Arc::from(trace_id)))
        .build();

        tracing::subscriber::with_default(subscriber, || {
            let trace = runtime::task_history::correlation::begin_task_trace(
                &tracing::Span::none(),
                &request_context,
            );
            trace.in_scope(|| {
                tracing::warn!(target: "data_components", "connection reset by peer");
            });
            tracing::warn!(target: "runtime", "loaded dataset taxi_trips");
        });

        let logged = probe.contents();
        let named = format!(
            "{}{{trace_id={trace_id}}}",
            runtime::task_history::correlation::TRACE_SPAN_NAME
        );

        let inside = logged
            .lines()
            .find(|line| line.contains("connection reset"))
            .expect("a record from another crate must reach the console");
        assert!(
            inside.contains(&named),
            "a query-derived record must name the query's trace id, got: {inside}"
        );

        let outside = logged
            .lines()
            .find(|line| line.contains("taxi_trips"))
            .expect("a record outside any task must reach the console");
        assert!(
            !outside.contains("trace_id"),
            "a record emitted outside a task has no id to claim, got: {outside}"
        );
    }

    /// The other half: the flag is what decides, so an interactive terminal keeps
    /// the colours it had before. A layer that dropped `ansi` on the floor would
    /// pass the test above for the wrong reason.
    #[test]
    fn console_layer_emits_ansi_escapes_when_the_sink_is_a_terminal() {
        let coloured = console_layer_output(true);

        assert!(
            coloured.contains('\x1b'),
            "a coloured console layer must emit escape sequences, got: {coloured:?}"
        );
        assert!(
            coloured.contains("Failed to load data for dataset taxi_trips"),
            "the event itself must still reach the console, got: {coloured}"
        );
    }

    #[test]
    fn returns_very_verbose_if_flag_set() {
        unsafe {
            std::env::set_var("TEST_LOG_ENV", "custom");
        }
        let result = LogVerbosity::from_flags_and_env_and_config(
            false,
            true,
            "TEST_LOG_ENV",
            Some(OutputLevel::Verbose),
        );
        unsafe {
            std::env::remove_var("TEST_LOG_ENV");
        }

        assert_eq!(result, LogVerbosity::VeryVerbose);
    }

    #[test]
    fn returns_specific_if_env_set() {
        unsafe {
            std::env::set_var("TEST_LOG_ENV", "custom");
        }
        let result = LogVerbosity::from_flags_and_env_and_config(
            false,
            false,
            "TEST_LOG_ENV",
            Some(OutputLevel::VeryVerbose),
        );
        unsafe {
            std::env::remove_var("TEST_LOG_ENV");
        }

        assert_eq!(result, LogVerbosity::Specific("custom".to_string()));
    }

    #[test]
    fn returns_very_verbose_from_config() {
        let result = LogVerbosity::from_flags_and_env_and_config(
            false,
            false,
            "NON_EXISTENT_ENV",
            Some(OutputLevel::VeryVerbose),
        );
        assert_eq!(result, LogVerbosity::VeryVerbose);
    }

    #[test]
    fn returns_default_when_none() {
        let result =
            LogVerbosity::from_flags_and_env_and_config(false, false, "NON_EXISTENT_ENV", None);
        assert_eq!(result, LogVerbosity::Default);
    }

    #[test]
    fn includes_otel_location_for_non_release_builds() {
        assert!(should_include_otel_location(false, &LogVerbosity::Default));
    }

    #[test]
    fn excludes_otel_location_for_release_builds_without_trace_logging() {
        assert!(!should_include_otel_location(true, &LogVerbosity::Default));
        assert!(!should_include_otel_location(true, &LogVerbosity::Verbose));
        assert!(!should_include_otel_location(
            true,
            &LogVerbosity::Specific("warn,task_history=info".to_string())
        ));
        assert!(!should_include_otel_location(
            true,
            &LogVerbosity::Specific("warn,task_history=debug".to_string())
        ));
    }

    #[test]
    fn includes_otel_location_for_release_trace_logging() {
        assert!(should_include_otel_location(
            true,
            &LogVerbosity::VeryVerbose
        ));
        assert!(should_include_otel_location(
            true,
            &LogVerbosity::Specific("trace".to_string())
        ));
        assert!(should_include_otel_location(
            true,
            &LogVerbosity::Specific("warn,task_history=trace".to_string())
        ));
    }

    #[test]
    fn specific_filter_keeps_off_filters() {
        assert_eq!(specific_env_filter("trace"), format!("{OFF_FILTERS},trace"));
    }

    #[test]
    fn verbose_filter_suppresses_opentelemetry_info() {
        assert!(env_filter_string(&LogVerbosity::Default).contains("opentelemetry=warn"));
        assert!(env_filter_string(&LogVerbosity::Verbose).contains("opentelemetry=warn"));
        assert!(env_filter_string(&LogVerbosity::VeryVerbose).contains("opentelemetry=warn"));
    }

    #[test]
    fn filters_tantivy_to_error() {
        assert!(env_filter_string(&LogVerbosity::Default).contains("tantivy=warn"));
        assert!(env_filter_string(&LogVerbosity::Verbose).contains("tantivy=warn"));
        assert!(!env_filter_string(&LogVerbosity::VeryVerbose).contains("tantivy=warn"));
    }

    #[test]
    fn default_filter_shows_graphql_retry_info_and_hides_debug() {
        let probe = ProbeWriter::default();
        let env_filter: EnvFilter = LogVerbosity::Default.into();
        let subscriber = tracing_subscriber::registry()
            .with(env_filter)
            .with(console_layer(false, probe.clone()));

        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                target: "connector_graphql::graphql::client",
                "Page fetch failed, will retry: example"
            );
            tracing::debug!(
                target: "connector_graphql::graphql::client",
                "graphql debug detail that stays hidden"
            );
        });

        let output = probe.contents();
        assert!(
            output.contains("Page fetch failed, will retry: example"),
            "{output}"
        );
        assert!(
            !output.contains("graphql debug detail that stays hidden"),
            "{output}"
        );
    }

    #[test]
    fn default_filter_shows_the_github_connectors_authentication_line() {
        let probe = ProbeWriter::default();
        let env_filter: EnvFilter = LogVerbosity::Default.into();
        let subscriber = tracing_subscriber::registry()
            .with(env_filter)
            .with(console_layer(false, probe.clone()));

        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                target: "connector_github",
                "Authenticated dataset 'issues' (github) as a GitHub App"
            );
            tracing::debug!(target: "connector_github", "github debug detail that stays hidden");
        });

        let output = probe.contents();
        assert!(
            output.contains("Authenticated dataset 'issues' (github) as a GitHub App"),
            "{output}"
        );
        assert!(
            !output.contains("github debug detail that stays hidden"),
            "{output}"
        );
    }

    fn app_with_zero_data_retention(zero_data_retention: ZeroDataRetention) -> Arc<App> {
        let mut app = app::AppBuilder::new("tracing-test").build();
        app.runtime.zero_data_retention = zero_data_retention;
        Arc::new(app)
    }

    /// `-vv` prints SQL text and prompts at DEBUG and TRACE; under zero retention no line below
    /// INFO is written, whatever verbosity is asked for.
    #[test]
    fn zero_retention_writes_no_line_below_info_at_any_verbosity() {
        for verbosity in [
            LogVerbosity::VeryVerbose,
            LogVerbosity::Verbose,
            LogVerbosity::Specific("trace".to_string()),
        ] {
            let probe = ProbeWriter::default();
            let env_filter: EnvFilter = verbosity.into();
            let subscriber = tracing_subscriber::registry()
                .with(env_filter)
                .with(zero_retention_log_filter(Some(
                    &app_with_zero_data_retention(ZeroDataRetention::Enabled),
                )))
                .with(console_layer(false, probe.clone()));

            tracing::subscriber::with_default(subscriber, || {
                tracing::info!(target: "runtime", "Loaded model 'gpt'");
                tracing::debug!(target: "runtime", "secret-value debug");
                tracing::trace!(target: "runtime", "secret-value trace");
            });

            let output = probe.contents();
            assert!(output.contains("Loaded model 'gpt'"), "{output}");
            assert!(!output.contains("secret-value"), "{output}");
        }
    }

    /// The `async_openai` client logs a provider body at WARN and ERROR, above the cap: under zero
    /// retention those targets write nothing, and the client's other lines still do.
    #[test]
    fn zero_retention_writes_no_provider_body_the_openai_client_logs() {
        let probe = ProbeWriter::default();
        let subscriber = tracing_subscriber::registry()
            .with(EnvFilter::from(LogVerbosity::Default))
            .with(zero_retention_log_filter(Some(
                &app_with_zero_data_retention(ZeroDataRetention::Enabled),
            )))
            .with(console_layer(false, probe.clone()));

        tracing::subscriber::with_default(subscriber, || {
            tracing::error!(target: "async_openai::error", "failed deserialization of: secret-value");
            tracing::warn!(target: "async_openai::client", "Server error: 500 - secret-value");
            tracing::warn!(target: "async_openai::rate_limit", "Rate limited: slow down");
        });

        let output = probe.contents();
        assert!(!output.contains("secret-value"), "{output}");
        assert!(output.contains("Rate limited: slow down"), "{output}");
    }

    #[test]
    fn standard_retention_keeps_the_requested_verbosity() {
        assert!(
            zero_retention_log_filter(Some(&app_with_zero_data_retention(
                ZeroDataRetention::Disabled
            )))
            .is_none()
        );
        assert!(zero_retention_log_filter(None).is_none());
    }

    fn app_with_task_history(enabled: bool) -> Arc<App> {
        let mut app = app::AppBuilder::new("tracing-test").build();
        app.runtime.task_history.enabled = enabled;
        Arc::new(app)
    }

    #[test]
    fn task_history_sink_follows_only_its_own_setting() {
        assert!(
            task_history_sink_enabled(None),
            "no app yet means no opt-out to honour"
        );
        assert!(task_history_sink_enabled(Some(&app_with_task_history(
            true
        ))));
        assert!(!task_history_sink_enabled(Some(&app_with_task_history(
            false
        ))));
    }

    /// The chat streaming API's progress events must survive
    /// `runtime.task_history.enabled: false`: they are read from an in-memory
    /// stream keyed by the span, not from the task-history table. This asserts
    /// the layer that publishes them, which [`init_tracing`] installs whatever
    /// the setting is.
    #[tokio::test]
    async fn progress_layer_publishes_task_history_events_to_the_event_stream() {
        let subscriber = tracing_subscriber::registry().with(progress_layer());

        // The span is dropped with the closure, which closes the channel, so
        // the stream below terminates on the events already buffered.
        let events = tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(target: "task_history", "sql_query");
            span.in_scope(|| {
                let events =
                    event_stream::get_event_stream().expect("an entered span has an event stream");
                tracing::info!(target: "task_history", progress = "loading model");
                // Same span and same field, but not the task_history target.
                tracing::info!(target: "spiced", progress = "not progress");
                events
            })
        });

        // A deadlock guard, not a wait: the channel is already closed, so the
        // stream terminates on the buffered events. Keep it short so a
        // regression that leaves the stream open fails fast.
        let published: Vec<String> =
            tokio::time::timeout(std::time::Duration::from_secs(1), events.collect())
                .await
                .expect("the progress stream must end when its span closes");
        assert_eq!(
            published,
            vec!["loading model".to_string()],
            "the task_history target — and only it — feeds the progress stream"
        );
    }
}
