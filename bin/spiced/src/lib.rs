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

#![allow(clippy::missing_errors_doc)]
#![recursion_limit = "256"]

// Windows users run `spiced` under WSL or in Docker, and the Windows `spice` CLI
// connects to it.
#[cfg(windows)]
compile_error!(
    "spiced does not build for native Windows. Run it under WSL or in Docker. See: https://spiceai.org/docs/installation"
);

use std::collections::HashMap;
use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::SetOnce;

use app::spicepod::component::runtime::{
    OtelExporterConfig, OtelSignal, Runtime as SpicepodRuntime, TelemetryConfig,
    validate_metric_prefix,
};
use app::{App, AppBuilder};
// Force-linkage for connectors that self-register via `register_data_connector!` (the linkme
// distributed slice). A crate contributes its slice entry only when it is actually linked, and a
// plain Cargo dependency is not enough -- the linker drops the unreferenced static -- so every
// connector needs a `use <crate> as _;` line here. `register_all()` then registers them at
// startup; no explicit `register_connector_factory` call is needed (except secondary-name aliases,
// handled in `register_external_connectors`).
use connector_abfs as _;
#[cfg(feature = "adbc")]
use connector_adbc as _;
#[cfg(feature = "clickhouse")]
use connector_clickhouse as _;
#[cfg(feature = "cosmosdb")]
use connector_cosmosdb as _;
#[cfg(feature = "databricks")]
use connector_databricks as _;
#[cfg(feature = "delta_lake")]
use connector_delta_lake as _;
#[cfg(feature = "dremio")]
use connector_dremio as _;
#[cfg(feature = "adbc")]
use connector_duckdb as _;
use connector_ducklake as _;
#[cfg(feature = "dynamodb")]
use connector_dynamodb as _;
#[cfg(feature = "elasticsearch")]
use connector_elasticsearch as _;
#[cfg(feature = "flightsql")]
use connector_flightsql as _;
#[cfg(feature = "ftp")]
use connector_ftp as _;
use connector_gcs as _;
use connector_git as _;
use connector_github as _;
use connector_glue as _;
use connector_graphql as _;
use connector_huggingface as _;
#[cfg(feature = "imap")]
use connector_imap as _;
#[cfg(feature = "kafka")]
use connector_kafka as _;
#[cfg(feature = "mongodb")]
use connector_mongodb as _;
#[cfg(feature = "mssql")]
use connector_mssql as _;
#[cfg(feature = "mysql")]
use connector_mysql as _;
#[cfg(feature = "nfs")]
use connector_nfs as _;
#[cfg(feature = "odbc")]
use connector_odbc as _;
#[cfg(feature = "oracle")]
use connector_oracle as _;
#[cfg(feature = "postgres")]
use connector_postgres as _;
#[cfg(feature = "scylladb")]
use connector_scylladb as _;
#[cfg(feature = "sftp")]
use connector_sftp as _;
#[cfg(feature = "sharepoint")]
use connector_sharepoint as _;
#[cfg(feature = "smb")]
use connector_smb as _;
#[cfg(feature = "snowflake")]
use connector_snowflake as _;
#[cfg(feature = "spark")]
use connector_spark as _;

// Same force-linkage for accelerator engines, which self-register via
// `register_data_accelerator!` into a linkme slice of their own.
use accelerator_cayenne as _;
use connector_spiceai as _;
// The llama.cpp engine registers itself for GGUF models through `llms::register_local_chat_engine!`.
#[cfg(feature = "llamacpp")]
use llms_llamacpp as _;
use opentelemetry::{Key, KeyValue, global};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::metrics::periodic_reader_with_async_runtime::PeriodicReader;
use opentelemetry_sdk::resource::{EnvResourceDetector, ResourceDetector as _};
use otel_arrow::OtelArrowExporter;
use podswatcher::PodsWatcher;
use runtime::cluster::ResolvedClusterConfig;
use runtime::config::{ClusterRole, Role};
use runtime::datafusion::DataFusion;
use runtime::otel_push_exporter::otlp_target;
use runtime::spice_metrics;
use runtime::{Runtime, auth::EndpointAuth, extension::ExtensionFactory};
use runtime_async::ManagedTokioRuntime;
use runtime_cloud_connect::SessionAck;
use runtime_secrets::ExposeSecret;
use snafu::prelude::*;
use spice_cloud::SpiceExtensionFactory;
use spiced_tracing::LogVerbosity;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;
#[cfg(feature = "tpc-extension")]
use tpc_extension::TpcExtensionFactory;
use util::{in_tracing_context, in_tracing_context_async};
use yaml::Value;

#[cfg(feature = "anonymous_telemetry")]
const TELEMETRY_DISABLED_SETTING_IGNORED_MESSAGE: &str = "Usage telemetry is anonymous and aggregated. In Spice.ai Open Source, setting runtime.telemetry.enabled: false in a Spicepod or passing --telemetry-enabled=false does not disable anonymous usage telemetry. To remove anonymous telemetry from an Open Source build, build from source without the anonymous_telemetry feature, or consider using Spice.ai Enterprise. Learn more at https://docs.spice.ai/docs/enterprise";

mod cloud_connect;
pub use cloud_connect::{
    BootstrapEnrollmentError, StateDirectoryError, bootstrap_enrollment as cloud_connect_bootstrap,
    prepare_state_directory as cloud_connect_prepare_state,
};
mod connection_report;
pub mod crash_handler;
mod log_capture;
pub mod open_file_limit;
mod runtime_lock;
pub use runtime_lock::{InstanceClaim, claim_instance_directory};
pub use spiced_args::{Args, ClientAuthMode, EnrollmentKeyArg, try_parse_from as try_parse_args};
#[path = "tracing.rs"]
mod spiced_tracing;
pub use spiced_tracing::otel_logs;
mod tls;

/// Registers the connector *aliases* — secondary names that reuse an existing connector's
/// factory under a different prefix (`abfss`, `gs`) or a legacy name.
///
/// The connectors themselves self-register into the `linkme` `DATA_CONNECTOR_REGISTRATIONS`
/// slice via `register_data_connector!` and are force-linked by the `use connector_* as _;`
/// block at the top of this module, so `runtime::dataconnector::register_all()` registers them
/// at startup. Only these alias/legacy names, which map a second string to the same factory,
/// need an explicit registration here.
pub async fn register_external_connectors() {
    use runtime::dataconnector::register_connector_factory;

    // Connectors self-register into the linkme slice (`register_data_connector!`) and are
    // force-linked via the `use connector_* as _;` block at the top of this module; `register_all()`
    // registers them at startup. Only secondary names that reuse a connector's factory under a
    // different prefix stay explicit here -- they are intentionally not separate schema entries:
    register_connector_factory("abfss", connector_abfs::factory()).await; // secure alias of abfs
    register_connector_factory("gs", connector_gcs::factory()).await; // alias of gcs
    register_connector_factory(
        connector_spiceai::LEGACY_CONNECTOR_NAME,
        connector_spiceai::legacy_factory(),
    )
    .await;
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to start Spice runtime: {source}"))]
    UnableToConstructSpiceApp { source: Box<app::Error> },

    #[snafu(display(
        "Failed to read the persisted Spice Cloud deployment at {}: {source}",
        path.display()
    ))]
    UnableToReadCloudManagedSpicepod {
        path: PathBuf,
        source: std::io::Error,
    },

    #[snafu(display("Unable to start Spice Runtime servers: {source}"))]
    UnableToStartServers { source: Box<runtime::Error> },

    #[snafu(display("{source}"))]
    StateLocationRefused { source: Box<runtime::Error> },

    #[snafu(display("Failed to load dataset: {source}"))]
    UnableToLoadDataset { source: Box<runtime::Error> },

    #[snafu(display(
        "A required parameter ({parameter}) is missing for data connector: {data_connector}",
    ))]
    RequiredParameterMissing {
        parameter: &'static str,
        data_connector: String,
    },

    #[snafu(display("Failed to initialize the query engine: {source}"))]
    UnableToCreateBackend {
        source: Box<runtime::datafusion::Error>,
    },

    #[snafu(display("Failed to start pods watcher: {source}"))]
    UnableToInitializePodsWatcher { source: runtime::NotifyError },

    #[snafu(display("Unable to configure TLS: {source}"))]
    UnableToInitializeTls { source: Box<dyn std::error::Error> },

    #[snafu(display("{source}"))]
    UnableToConfigureAuth { source: runtime::auth::Error },

    #[snafu(display(
        "Both `runtime.allowed_hosts` and the deprecated `runtime.mcp.allowed_hosts` are set. Remove `runtime.mcp.allowed_hosts`; `runtime.allowed_hosts` applies to `/v1/mcp` as well. See https://spiceai.org/docs/reference/spicepod/runtime#allowed_hosts"
    ))]
    BothAllowedHostsSet,

    #[snafu(display("{message}"))]
    InvalidOtelExporter { message: String },

    #[snafu(display("Unable to initialize tracing: {source}"))]
    UnableToInitializeTracing {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Unable to initialize metrics: {source}"))]
    UnableToInitializeMetrics { source: Box<dyn std::error::Error> },

    #[snafu(display("Failed to initialize the query processing runtime: {source}"))]
    UnableToInitializeDatafusionTokioRuntime {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Unexpected runtime error: {reason}"))]
    GenericError { reason: String },

    #[snafu(display("Invalid cluster configuration: {source}"))]
    InvalidClusterConfig { source: std::io::Error },

    #[snafu(display("Failed to apply the runtime overrides from `--set-runtime`. {reason}"))]
    FailedToApplyOverridesGeneric { reason: String },

    #[snafu(display(
        "Failed to apply the runtime override from `--set-runtime {path}={value}`. {reason}"
    ))]
    FailedToApplyOverride {
        path: String,
        value: String,
        reason: String,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Spawn a tokio task that listens for `SIGHUP` and asks the
/// process-wide [`runtime_tls::TlsControl`] to reload every TLS
/// material the runtime is watching. Mirrors the `nginx -s reload` /
/// `kill -HUP <pid>` convention.
///
/// The reload itself is **best-effort and asynchronous**:
/// `TlsControl::reload_all` enqueues a sentinel op on the watcher's
/// dispatcher channel and returns as soon as the op is queued. The
/// actual parse + validate + `ArcSwap::store` runs on the dispatcher
/// thread shortly after; operators that need to confirm the rotation
/// landed should watch the `tls_reload_total{result="ok"}` metric.
///
/// On Windows or other targets without SIGHUP semantics this is a
/// no-op: rotation still works via the polling filesystem watcher.
fn spawn_sighup_reload_task(control: std::sync::Arc<runtime_tls::TlsControl>) {
    #[cfg(unix)]
    {
        tokio::spawn(async move {
            use tokio::signal::unix::{SignalKind, signal};
            let mut sighup = match signal(SignalKind::hangup()) {
                Ok(s) => s,
                Err(err) => {
                    tracing::warn!("TLS reload: failed to install SIGHUP handler: {err}");
                    return;
                }
            };
            tracing::debug!("TLS reload: SIGHUP handler installed");
            while sighup.recv().await.is_some() {
                tracing::info!("TLS reload: SIGHUP received, reloading TLS material");
                if let Err(err) = control.reload_all() {
                    tracing::warn!("TLS reload: SIGHUP reload failed: {err}");
                }
            }
        });
    }
    #[cfg(not(unix))]
    {
        // Non-Unix platforms have no SIGHUP equivalent; rotation still
        // works via the polling filesystem watcher.
        let _ = control;
    }
}

/// How often to re-read the cgroup CPU share looking for an in-place pod resize.
///
/// Slow on purpose. A resize is a human- or VPA-scale event, the read is two small
/// pseudo-files, and the only outcome is a log line — so there is nothing to gain
/// from noticing it a minute sooner.
const CPU_SHARE_POLL: Duration = Duration::from_mins(1);

/// Watch for the pod being resized underneath us, and say so once when it happens.
///
/// The CPU budget resolves once at startup and every pool it sized captured its
/// width then, so a resize cannot be applied without a restart. What it can be is
/// visible: see [`cpu_budget::ShareDriftWatcher`] for why this reads the raw cgroup
/// share rather than the declared request (an environment variable cannot change
/// under a running container).
fn spawn_cpu_share_drift_task() {
    let watcher = cpu_budget::cpu_budget().share_drift_watcher();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(CPU_SHARE_POLL);
        // The first tick fires immediately and would compare the seed against
        // itself; skip straight to the cadence.
        ticker.tick().await;
        loop {
            ticker.tick().await;
            // Two small reads off a timer, but still filesystem work: keep it off
            // the async worker so a slow /sys cannot stall a runtime thread.
            let current = match tokio::task::spawn_blocking(cpu_budget::detect_cpu_share).await {
                Ok(share) => share,
                Err(err) => {
                    tracing::debug!("CPU share poll: read task failed: {err}");
                    continue;
                }
            };
            if let Some(drift) = watcher.observe(current) {
                tracing::warn!("{drift}");
            }
        }
    });
}

/// The parsed spicepod, where it came from, and the load error tolerated in
/// pods-watcher mode.
///
/// [`build_app`] runs before the runtime's thread pools are built so
/// `runtime.cpu.cores` can size them; its result is threaded into [`run`]
/// rather than re-derived, so the spicepod is loaded exactly once — including
/// the deployed one, whose `runtime.cpu.cores` therefore sizes the pools the
/// same way a local spicepod's does.
pub struct AppBundle {
    pub app: Option<Arc<App>>,
    /// Why the local `spicepod.yaml` did not load, in pods-watcher mode on an
    /// instance with a Cloud Connect identity, where that is not fatal.
    spicepod_load_error: Option<app::Error>,
    /// The spicepod the app was loaded from, when it came from the cloud-managed
    /// file. `None` means the runtime is serving something a deployment did not
    /// put there, so no redelivery can match it.
    running_deployment: Option<cloud_connect::CloudManagedSpicepod>,
    /// Deferred because `build_app` runs before tracing is initialized.
    deployment_note: Option<DeploymentNote>,
    /// The validated durable identity snapshot loaded before the runtime is
    /// built. Every Cloud Connect facility consumes this exact decision.
    cloud_connect_identity: Option<runtime_cloud_connect::ReconnectableIdentity>,
}

/// Resolve the CPU entitlement from all three configuration surfaces plus host
/// detection, install it as the process-wide budget, and log the budget in
/// effect.
///
/// Must run before any thread pool, `DataFusion` session, or accelerator is
/// created: [`cpu_budget::cpu_budget`] lazily detects into the same cell, so a
/// read beforehand pins the detected value.
///
/// Logs through whatever subscriber the caller holds. That is also before [`run`]
/// installs the global one, so the caller covers the whole startup window with a
/// temporary subscriber rather than each step carrying its own.
///
/// # Errors
///
/// Fails when the configured value is not a positive CPU quantity or `auto`.
/// An already-installed budget is a WARN, not an error — the detected value is
/// the pre-existing behaviour, and refusing to start over it would be worse
/// than sizing as trunk did.
pub fn install_cpu_budget(args: &Args, app: Option<&App>) -> Result<(), cpu_budget::Error> {
    let spicepod_cores = app
        .and_then(|app| app.runtime.cpu.as_ref())
        .and_then(|cpu| cpu.cores.as_ref())
        .map(ToString::to_string);
    let env_cores = cpu_budget::CpuConfig::env_cores();
    let mut config = cpu_budget::CpuConfig::from_sources(
        args.cpu_cores.as_deref(),
        env_cores.as_deref(),
        spicepod_cores.as_deref(),
    );
    if args.runtime.cluster.effective_role() == Role::Sidecar {
        config = config.for_sidecar();
    }

    let budget = cpu_budget::CpuBudget::resolve(&config, &cpu_budget::HostReadings::detect())?;
    if let Err(err) = budget.install() {
        tracing::warn!("{err}");
    }
    // Log the budget in effect, not the resolved candidate: when the install
    // lost to an earlier one, the summary and the Vortex declaration below must
    // still report the same numbers.
    cpu_budget::cpu_budget().log_summary();
    declare_vortex_parallelism();
    Ok(())
}

/// Declare the effective CPU entitlement to Vortex, so its host-derived
/// concurrency defaults (encode fan-out, per-worker scan lookahead) size
/// against the budget rather than the machine's core count.
///
/// Reads [`cpu_budget::cpu_budget`] so it declares whatever is actually in
/// effect. The declaration is first-write-wins on the Vortex side: a call
/// arriving after anything read the parallelism fails, and the warning names
/// the value that stayed in effect.
fn declare_vortex_parallelism() {
    let Some(cores) = std::num::NonZeroUsize::new(cpu_budget::cpu_budget().vortex_parallelism())
    else {
        // `CpuBudget::cores` is documented as at least 1.
        return;
    };
    if let Err(err) = vortex_utils::parallelism::set_available_parallelism(cores) {
        tracing::warn!("Failed to declare the CPU entitlement to Vortex: {err}");
    }
}

/// Frees the models the runtime's own engines still hold, for a process about to exit: ggml
/// aborts one that exits with memory allocated on an Apple GPU.
pub fn unload_models() {
    #[cfg(feature = "llamacpp")]
    llms_llamacpp::unload_all();
}

/// Run the runtime. `open_file_limit` is what raising the open file limit at
/// startup did, logged once the runtime's subscriber is installed.
pub async fn run(
    args: Args,
    app_bundle: AppBundle,
    open_file_limit: Option<open_file_limit::OpenFileLimit>,
) -> Result<()> {
    // Register external data connectors before runtime initialization.
    // This makes connectors from extracted crates available to the runtime.
    register_external_connectors().await;

    let prometheus_registry = args.metrics.map(|_| prometheus::Registry::new());

    let spicepod_path = args
        .spicepod
        .clone()
        .unwrap_or_else(|| env::current_dir().unwrap_or(PathBuf::from(".")));

    let AppBundle {
        app,
        spicepod_load_error,
        running_deployment,
        deployment_note,
        cloud_connect_identity,
    } = app_bundle;
    let cloud_connect_configured = cloud_connect_identity.is_some();
    // Deferred until tracing exists, and appended to below — everything about
    // which configuration this start is serving belongs in one place in the log.
    let mut deployment_notes: Vec<DeploymentNote> = deployment_note.into_iter().collect();
    let mut extension_factories: Vec<Box<dyn ExtensionFactory>> = vec![];

    if let Some(some_app) = &app
        && let Some(manifest) = some_app.extensions.get("spice_cloud")
    {
        let spice_extension_factory = SpiceExtensionFactory::new(manifest.clone());
        extension_factories.push(Box::new(spice_extension_factory));
    }

    #[cfg(feature = "tpc-extension")]
    if let Some(some_app) = &app
        && let Some(manifest) = some_app.extensions.get("tpc")
    {
        let tpc_extension_factory = TpcExtensionFactory::new(manifest.clone());
        extension_factories.push(Box::new(tpc_extension_factory));
    }

    // A scheduler or executor: an explicit `--role`, or an executor implied by `--scheduler-address`.
    let is_cluster_mode = args.runtime.cluster.cluster_role().is_some();

    let runtime_config = app.as_ref().map(|app| &app.runtime);
    let app_name = app.as_ref().map(|app| app.name.clone());
    let spicepod_tls_config = runtime_config.and_then(|rt| rt.tls.clone());
    let tracing_config = runtime_config.and_then(|rt| rt.tracing.clone());

    // Anonymous telemetry is a function of two inputs: the CLI flag and the
    // spicepod `runtime.telemetry` config.  For schedulers and standalone
    // instances the config is available immediately from the local spicepod.
    // Executors don't have a spicepod — they fetch the app definition from the
    // scheduler after joining the cluster — so the config is resolved later.
    // A `SetOnce` lets `start_anonymous_telemetry` wait for the value.
    let telemetry_config: Arc<SetOnce<TelemetryConfig>> = Arc::new(SetOnce::new());

    let is_executor = args.runtime.cluster.effective_role() == Role::Executor;

    if !is_executor {
        // Resolve immediately from the local spicepod (or use default).
        let config = runtime_config.map_or_default(|rt| rt.telemetry.clone());
        if let Some(exporter) = &config.otel_exporter {
            runtime::otel_push_exporter::validate_exporter(exporter)
                .map_err(|message| Error::InvalidOtelExporter { message })?;
        }
        let _ = telemetry_config.set(config);
    }

    // Configure Flight `DoPut` rate limits from the local spicepod runtime.flight settings.
    // Executors inherit their effective setting from the scheduler's app definition after they join the cluster.
    let flight_config = runtime_config.and_then(|rt| rt.flight.clone());
    let rate_limits = {
        let mut limits = runtime::flight::RateLimits::default();
        if let Some(ref flight) = flight_config {
            limits = limits.with_flight_write_enabled(flight.do_put_rate_limit_enabled);
        }
        limits
    };

    // Single, process-wide TLS reload control plane. Both public TLS
    // (HTTP / Flight / Metrics) and cluster mTLS register their reload
    // callbacks here so we have one watcher, one dispatcher thread, one
    // SIGHUP target. Created lazily on success of `TlsControl::new`; if
    // the watcher fails to spawn we surface the error eagerly.
    let tls_control = std::sync::Arc::new(runtime_tls::TlsControl::new().map_err(|e| {
        Error::UnableToInitializeTls {
            source: Box::new(e),
        }
    })?);

    let resolved_cluster_config = in_tracing_context(|| {
        ResolvedClusterConfig::try_new_with_tls(
            args.runtime.cluster.clone(),
            Some(tls_control.as_ref()),
        )
    });

    let mut builder = Runtime::builder()
        .with_app_opt(app.clone())
        // User configured extensions
        .with_extensions(extension_factories)
        // Extensions that will be auto-loaded if not explicitly loaded and requested by a component
        .with_autoload_extensions(HashMap::from([(
            "spice_cloud".to_string(),
            Box::new(SpiceExtensionFactory::default()) as Box<dyn ExtensionFactory>,
        )]))
        .with_datasets_health_monitor()
        .with_metrics_server_opt(args.metrics, prometheus_registry.clone())
        .with_runtime_config(args.runtime.clone())
        .with_rate_limits(rate_limits)
        .with_io_runtime(Handle::current())
        .with_http_api(Arc::new(runtime_http::SpiceHttpApi));

    // Create MetricsReader for cluster mode to enable on-demand OTLP metrics collection
    let metrics_reader = if is_cluster_mode {
        Some(telemetry::metrics_reader::MetricsReader::new())
    } else {
        None
    };

    // A reader of its own for the metrics Cloud Connect pushes to the control
    // plane. Separate from the cluster reader above rather than shared: each
    // reader registered with the meter provider gets its own pipeline and so
    // sees every data point, whereas two consumers of one reader would divide
    // them under delta temporality.
    //
    // Created here because readers are fixed when the meter provider is built,
    // which happens well before Cloud Connect starts. The durable identity was
    // already loaded and validated while building the app, and that same
    // decision gates log capture.
    let cloud_connect_metrics = if cloud_connect_configured {
        Some(telemetry::metrics_reader::MetricsReader::new_cumulative())
    } else {
        None
    };

    match resolved_cluster_config {
        Ok(resolved_cluster_config) => {
            // Validate that scheduler mode has state_location configured
            if resolved_cluster_config.effective_role() == Some(ClusterRole::Scheduler) {
                let has_state_location = app
                    .as_ref()
                    .is_some_and(|a| a.runtime.scheduler_state().is_some());
                if !has_state_location {
                    return Err(Error::InvalidClusterConfig {
                        source: std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "Scheduler mode requires `runtime.scheduler.state_location` or `runtime.state.location` to be configured in the spicepod. See: https://spiceai.org/docs/features/distributed-query",
                        ),
                    });
                }
            }

            builder = builder.with_resolved_cluster_config(resolved_cluster_config);
        }
        Err(e) if is_cluster_mode => {
            // If cluster mode is intended (explicit --role or implicit via --scheduler-address), surface the error
            return Err(Error::InvalidClusterConfig { source: e });
        }
        Err(_) => {
            // No cluster mode specified, silently continue in standalone mode
        }
    }

    // Add metrics reader to runtime for cluster observability
    if let Some(ref reader) = metrics_reader {
        builder = builder.with_metrics_reader(reader.clone());
    }

    if is_executor {
        builder = builder.with_telemetry_config(Arc::clone(&telemetry_config));
    }

    if args.pods_watcher_enabled && args.spicepod.is_none() {
        if cloud_connect_configured {
            // The watcher reconciles the *local* spicepod into the running app.
            // On any managed instance—including one still waiting for its first
            // deployment—that could later swap Cloud state out from under the
            // control plane while it continues reporting the deployment.
            deployment_notes.push(DeploymentNote::PodsWatcherDeclined);
        } else {
            let pods_watcher = PodsWatcher::new(spicepod_path.clone());
            builder = builder.with_pods_watcher(pods_watcher);
        }
    }

    // The global subscriber cannot be installed before this call: its
    // task-history layer is built from the `DataFusion` the runtime returns.
    // Without a window subscriber the build's own warnings — the coordinated
    // accelerator memory budget, invalid `runtime.query.*` values — are dropped.
    let rt = in_tracing_context_async(builder.try_build())
        .await
        .context(UnableToCreateBackendSnafu)?;

    // `logs` in `runtime.telemetry.otel_exporter.signals` also sends the log to
    // the exporter's endpoint. An executor learns that setting from the
    // scheduler, after the subscriber is installed, so it installs the layer
    // unarmed and arms it once the setting arrives (below).
    let otel_logs_config = telemetry_config.get().and_then(otel_logs_exporter).cloned();
    let otel_logs_sink =
        (is_executor || otel_logs_config.is_some()).then(otel_logs::LogsSink::default);

    spiced_tracing::init_tracing(
        app.as_ref(),
        tracing_config.as_ref(),
        rt.datafusion(),
        LogVerbosity::from_flags_and_env_and_config(
            args.verbose == 1,                      // -v or --verbose
            args.verbose >= 2 || args.very_verbose, // -vv or --very-verbose
            "SPICED_LOG",
            app.as_ref().and_then(|a| a.runtime.output_level),
        ),
        cloud_connect_configured,
        args.service_log_dir.as_deref(),
        otel_logs_sink.clone(),
    )
    .await
    .context(UnableToInitializeTracingSnafu)?;
    if rt.zero_data_retention().is_enabled() {
        tracing::info!(
            "Zero data retention: enabled. Task history, traces, logs, and caches keep no request content."
        );
    }

    if let (Some(sink), Some(exporter)) = (&otel_logs_sink, &otel_logs_config) {
        start_otel_logs(
            rt.secrets(),
            sink,
            exporter,
            telemetry_config.get().map(|c| &c.properties),
        )
        .await;
    }

    if let Some(open_file_limit) = &open_file_limit {
        open_file_limit.log();
    }

    if args.open_telemetry_deprecated {
        tracing::warn!(
            "`--open_telemetry` is deprecated and has no effect; it will be removed in a future version"
        );
    }

    // Log spicepod load error now that tracing is initialized
    if let Some(err) = spicepod_load_error {
        if awaiting_deployed_spicepod(cloud_connect_configured, &err) {
            tracing::info!(
                "Spice Cloud Connect: no local spicepod.yaml — this instance is waiting for an app to be deployed from Spice Cloud, and loads its components as soon as one arrives."
            );
        } else {
            tracing::warn!(
                "Starting in pods watcher mode without a valid spicepod.yaml. The runtime will load components once a valid spicepod.yaml is provided: {err}"
            );
        }
    }
    // Same reason: `build_app` chooses between the deployed spicepod and the
    // local one before tracing exists, and which one won is the first thing an
    // operator debugging a deployment looks for.
    for note in &deployment_notes {
        note.log();
    }

    // Configure the CPU runtime for DataFusion by default. Opt-out via `runtime.params.dedicated_thread_pool=disabled`
    match App::get_runtime_param_opt::<String>(&app, "dedicated_thread_pool").as_deref() {
        Some("sql_engine") | None => {
            // This needs to be created after tracing is set up, or else task_history events aren't emitted.
            //
            // A pod that streams CDC changes or ingests OTLP logs or traces runs its
            // analytical queries at nice 5, so on a saturated host ingest writes, key
            // lookups and the HTTP/gRPC runtime (nice 0) keep running promptly while
            // analytics take the CPU they leave, and compaction and refresh (nice 10 by
            // default) still yield to analytics.
            let ingests_otlp_records = runtime::builder::ingests_otlp_records(app.as_ref());
            if ingests_otlp_records {
                runtime::builder::warm_global_rayon_pool();
            }
            let mut cpu = ManagedTokioRuntime::builder().with_thread_name("spice-cpu");
            if runtime::builder::streams_cdc_changes(app.as_ref()) || ingests_otlp_records {
                cpu = cpu.with_nice(5);
            }
            let cpu_runtime = cpu
                .build()
                .boxed()
                .context(UnableToInitializeDatafusionTokioRuntimeSnafu)?;

            rt.datafusion().set_cpu_runtime(cpu_runtime);

            if ingests_otlp_records {
                let ingest_runtime = ManagedTokioRuntime::builder()
                    .with_thread_name("otlp-ingest")
                    .with_worker_threads(cpu_budget::cpu_budget().ingest_runtime_worker_threads())
                    .build()
                    .boxed()
                    .context(UnableToInitializeDatafusionTokioRuntimeSnafu)?;
                rt.datafusion().set_ingest_runtime(ingest_runtime);
            }

            // Queries that read a bounded set of rows by primary key run on their own
            // runtime, so a lookup does not queue behind the analytical queries
            // that keep the CPU runtime's workers busy.
            let interactive_runtime = ManagedTokioRuntime::builder()
                .with_thread_name("query-interactive")
                .with_worker_threads(cpu_budget::cpu_budget().interactive_query_worker_threads())
                .build()
                .boxed()
                .context(UnableToInitializeDatafusionTokioRuntimeSnafu)?;

            rt.datafusion().set_interactive_runtime(interactive_runtime);

            // Create a dedicated refresh runtime for acceleration refresh workers and
            // stale-while-revalidate background cache refresh tasks. This isolates refresh
            // workloads from query execution to prevent large refresh operations from
            // impacting query latency.
            // Uses low thread priority to minimize impact on latency-sensitive operations.
            let refresh_runtime = ManagedTokioRuntime::builder()
                .with_low_priority()
                .with_thread_name("refresh-worker")
                .build()
                .boxed()
                .context(UnableToInitializeDatafusionTokioRuntimeSnafu)?;

            rt.datafusion().set_refresh_runtime(refresh_runtime);

            // Dedicated, DEFAULT-priority (nice 0) runtime for the CDC changes-apply
            // loop (refresh_mode: changes). Split from the low-priority refresh runtime
            // above (which also runs bulk full/append refresh reads) so the
            // freshness-critical apply isn't scheduler-deprioritized on an
            // oversubscribed host. (Benchmarked nice-0 vs a nice-5 variant at SF50: equal
            // QPH, but nice-0 drained replication lag harder — cleared the stock backlog —
            // so it's the better default; the QPH cost vs the shared runtime was noise.)
            //
            // Skipped when no dataset streams changes: each runtime is `cores - 1`
            // worker threads, and `cdc_apply_runtime()` falls back to the refresh
            // runtime, so a pod that never runs the apply loop should not pay for it.
            if runtime::builder::streams_cdc_changes(app.as_ref()) {
                let cdc_apply_runtime = ManagedTokioRuntime::builder()
                    .with_thread_name("cdc-apply-worker")
                    .build()
                    .boxed()
                    .context(UnableToInitializeDatafusionTokioRuntimeSnafu)?;

                rt.datafusion().set_cdc_apply_runtime(cdc_apply_runtime);
            }

            // Process-global Cayenne budgets: the write path (encode concurrency, the
            // auto-tuner's memory budget, query admission) and the off-pool in-memory
            // CDC tier ceiling. These bound every Cayenne table, compacting or not, so
            // they are installed independently of the compaction runtime below — a
            // fleet of full-refresh tables refreshing at once needs the encode cap just
            // as much as a CDC fleet does, and a `mode: memory` pod holds its whole
            // dataset in the tier while never producing a file to compact.
            rt.datafusion().install_cayenne_global_budgets();

            // Bring up the dedicated compaction runtime whenever dedicated thread
            // pools are enabled. Cayenne can be activated lazily after startup (for
            // example via Iceberg DDL acceleration defaults), so install the runtime
            // handle even when the DataFusion builder did not carve a compaction
            // memory environment from the initial spicepod. `set_compaction_runtime`
            // injects the carved memory environment only when one is available.
            //
            // The one case we can rule out is a pod where no Cayenne table can
            // produce a file to compact: a whole-table replace leaves nothing to
            // consolidate, and `mode: memory` never writes a Vortex file at all, so
            // their background compactors are never even spawned. A table created
            // later by DDL in such a pod falls back to the ambient runtime
            // (`spawn_compaction` handles an uninstalled handle), trading isolation —
            // not correctness — for not reserving a pool the pod cannot use.
            if rt.datafusion().cayenne_workload().may_compact() {
                let nice = std::env::var("SPICED_TEST_COMPACTION_NICE")
                    .ok()
                    .and_then(|value| value.parse::<i32>().ok())
                    .filter(|value| (0..=19).contains(value))
                    .unwrap_or(5);
                let compaction_runtime = ManagedTokioRuntime::builder()
                    .with_nice(nice)
                    .with_thread_name("compaction-worker")
                    .build()
                    .boxed()
                    .context(UnableToInitializeDatafusionTokioRuntimeSnafu)?;

                rt.datafusion().set_compaction_runtime(compaction_runtime);
                tracing::info!("Dedicated Cayenne compaction workers configured with nice {nice}");
            }
        }
        Some("disabled") => {
            tracing::info!(
                "Dedicated SQL engine thread pool is disabled via runtime parameter `runtime.params.dedicated_thread_pool`."
            );
        }
        Some(other) => {
            tracing::warn!(
                "Invalid runtime parameter value for `runtime.params.dedicated_thread_pool`: `{other}`. Set to `disabled` or `sql_engine`. Continuing with dedicated SQL engine thread pool."
            );
        }
    }

    let otel_config = telemetry_config
        .get()
        .and_then(|c| c.otel_exporter.as_ref())
        .filter(|c| c.enabled && c.exports(OtelSignal::Metrics));

    // Cloud Connect counts: its reader only produces data once it is attached to
    // the meter provider built below, and an enrolled instance alone sets none
    // of the other three signals.
    let needs_metrics = prometheus_registry.is_some()
        || otel_config.is_some()
        || metrics_reader.is_some()
        || cloud_connect_metrics.is_some();

    if needs_metrics {
        // Resolve secrets in OTEL exporter headers before initializing metrics
        let resolved_otel_headers = if let Some(config) = otel_config {
            resolve_otel_headers(rt.secrets(), config).await
        } else {
            std::collections::HashMap::new()
        };

        // Pre-build resource attributes from `runtime.telemetry.properties`.
        // In standalone and scheduler modes the SetOnce is already filled at
        // this point. In executor mode the SetOnce is resolved later, after
        // the executor fetches the app definition from the scheduler — same
        // as `otel_config` above. Executors emit metrics through the cluster
        // on-demand reader and inherit attribution from the scheduler-side
        // pipeline, so a resource without properties here is consistent with
        // the surrounding executor config flow.
        let resource_attributes =
            telemetry_properties(telemetry_config.get().map(|c| &c.properties));
        let metric_prefix = telemetry_config.get().and_then(|c| c.metric_prefix.clone());

        init_metrics(
            &rt.datafusion(),
            MetricsInit {
                registry: prometheus_registry.clone(),
                otel_config,
                resolved_otel_headers,
                metrics_reader,
                cloud_connect_metrics: cloud_connect_metrics.clone(),
                resource_attributes,
                metric_prefix,
            },
        )
        .context(UnableToInitializeMetricsSnafu)?;

        // Metrics are now initialized (the Prometheus meter provider is installed).
        // Register the Cayenne compaction instruments so the carved pool-size gauge
        // plus the duration + exhaustion metrics appear in `/metrics` from startup.
        // The compaction runtime is set up earlier (before metrics init), so the
        // instruments must be (re)bound to the real meter here rather than at carve
        // time — otherwise they'd bind to the early noop meter and never export.
        if let Some(bytes) = rt.datafusion().compaction_memory_pool_bytes() {
            telemetry::cayenne::register_compaction_metrics(bytes);
        }

        // Per-runtime tokio thread/task gauges (alive tasks, workers, global-queue depth;
        // plus worker busy/park/steal under `--cfg tokio_unstable`) so `/metrics` shows
        // whether each runtime — notably the dedicated nice-0 `cdc_apply` runtime — is idle
        // or competing for cores. Pull-based: callbacks read `Handle::metrics()` at scrape time.
        let df = rt.datafusion();
        let mut tokio_handles: Vec<(&'static str, Handle)> = Vec::new();
        if let Some(h) = df.cpu_runtime() {
            tokio_handles.push(("cpu", h.clone()));
        }
        if let Some(h) = df.dedicated_ingest_runtime() {
            tokio_handles.push(("otlp_ingest", h.clone()));
        }
        if let Some(h) = df.interactive_runtime() {
            tokio_handles.push(("interactive", h.clone()));
        }
        if let Some(h) = df.refresh_runtime() {
            tokio_handles.push(("refresh", h.clone()));
        }
        if let Some(h) = df.cdc_apply_runtime() {
            tokio_handles.push(("cdc_apply", h.clone()));
        }
        if let Some(h) = df.compaction_runtime() {
            tokio_handles.push(("compaction", h.clone()));
        }
        tokio_handles.push(("main", Handle::current()));
        telemetry::register_tokio_runtime_metrics(tokio_handles);

        telemetry::register_data_retention_metric(if rt.zero_data_retention().is_enabled() {
            "zero"
        } else {
            "standard"
        });

        // The CPU entitlement every one of those pools was sized from.
        // `tokio_runtime_workers` above is the cross-check.
        let budget = cpu_budget::cpu_budget();
        spawn_cpu_share_drift_task();
        telemetry::register_cpu_budget_metrics(
            u64::try_from(budget.cores()).unwrap_or(u64::MAX),
            budget.millicores(),
            budget.source().as_str(),
            budget.limit_millicores(),
            budget.declared_request_millicores(),
        );

        // Cayenne write-path backpressure occupancy gauges (encode budget, in-memory
        // CDC tier byte budget, compaction semaphore). Pull-based observable gauges on
        // the global `cayenne` meter; registered here — after `init_metrics` — for the
        // same reason as the compaction metrics above (bind to the real Prometheus
        // meter, not the early noop one). Localizes *which* valve is stalling the CDC
        // apply path when ingest falls behind.
        accelerator_cayenne::register_cayenne_telemetry();
    }
    accelerator_cayenne::check_test_settings();

    // The global meter provider is now final: either `init_metrics` replaced the
    // startup noop provider above, or metrics are not configured and the noop one
    // stands. Operator instruments may cache from here on.
    //
    // This is outside the `needs_metrics` block on purpose. A deployment that
    // exports nothing still records into these instruments, and leaving the seal
    // off would make every such record rebuild its instrument forever rather than
    // once. Sealing after `init_metrics` — rather than relying on the first record
    // landing late enough — is what keeps a startup-time sampler's gauges on the
    // operator's provider (#12667).
    telemetry::seal_operator_meter_provider();

    let (tls_config, client_auth_mode) = tls::load_tls_config(
        &args,
        spicepod_tls_config.as_ref(),
        rt.secrets(),
        tls_control.as_ref(),
    )
    .await
    .context(UnableToInitializeTlsSnafu)?;

    // Where other instances send this one what only the writer of an
    // acceleration shared through `runtime.state.location` commits: the
    // internal address it serves `PublisherService` at, when it serves it
    // (`Runtime::serves_publisher`: `runtime.params.cayenne_vnext: enabled`,
    // over cluster mTLS or under `--allow-insecure-connections`). Recorded before any
    // dataset opens, so every writer lease it takes names it.
    if let Some(endpoint) = rt.publisher_endpoint() {
        util::instance_id::set_instance_endpoint(endpoint);
    }

    // Wire SIGHUP -> tls_control.reload_all() once. Both public and
    // cluster TLS register on the same `TlsControl`, so a single signal
    // pickup rotates everything atomically.
    spawn_sighup_reload_task(std::sync::Arc::clone(&tls_control));

    let telemetry_enabled = args.telemetry_enabled;
    let telemetry_config_clone = Arc::clone(&telemetry_config);
    let app_name_clone = app_name.clone();
    tokio::spawn(async move {
        start_anonymous_telemetry(
            telemetry_enabled,
            telemetry_config_clone,
            app_name_clone.as_ref(),
        )
        .await;
    });

    let rt = Arc::new(rt);

    if is_executor && let Some(sink) = otel_logs_sink {
        let telemetry_config = Arc::clone(&telemetry_config);
        let secrets = rt.secrets();
        tokio::spawn(async move {
            // Set once the executor has joined the cluster and bound the
            // scheduler's secrets, which header templates resolve through.
            let config = telemetry_config.wait().await;
            if let Some(exporter) = otel_logs_exporter(config) {
                start_otel_logs(secrets, &sink, exporter, Some(&config.properties)).await;
            }
        });
    }

    if needs_metrics {
        rt.init_cache_metrics();
        rt.init_component_metrics();
    }

    // Restore control-plane-delivered secrets from the local cache and register
    // their store BEFORE resolving API keys and loading components. Both
    // resolve `${ secrets:… }`, so a store installed after this point would
    // arrive too late for every API key and component that referenced one —
    // and a value a deployment rotates reaches the components holding the old
    // one only by loading them again, which is this path. Local files only, no
    // control-plane round trip, so this neither blocks nor fails when the
    // gateway is unreachable.
    let delivered_secrets =
        cloud_connect::restore_delivered_secrets(&rt, cloud_connect_identity.as_ref()).await;

    let cloned_rt = Arc::clone(&rt);
    let endpoint_auth = match app.as_ref() {
        Some(app) => EndpointAuth::new(rt.secrets(), app)
            .await
            .context(UnableToConfigureAuthSnafu)?,
        None => EndpointAuth::no_auth(),
    };

    // Compute the process-wide IdentitySource from the combination of
    // `runtime.auth` (recorded by `EndpointAuth::new`) and the
    // resolved public TLS `client_auth_mode`:
    //
    // | runtime.auth | client_auth_mode | IdentitySource |
    // |--------------|------------------|----------------|
    // | unset        | none             | Anonymous      |
    // | unset        | request          | Channel        |
    // | unset        | required         | Channel        |
    // | set          | none             | RuntimeAuth    |
    // | set          | request          | RuntimeAuth    |
    // | set          | required         | RuntimeAuth    | ("mTLS-as-channel")
    let runtime_auth_configured = endpoint_auth.http_auth.is_some();
    let identity_source = match (runtime_auth_configured, client_auth_mode) {
        (true, _) => runtime_auth::IdentitySource::RuntimeAuth,
        (false, ClientAuthMode::Request | ClientAuthMode::Required) => {
            runtime_auth::IdentitySource::Channel
        }
        (false, ClientAuthMode::None) => runtime_auth::IdentitySource::Anonymous,
    };
    if matches!(
        (runtime_auth_configured, client_auth_mode),
        (true, ClientAuthMode::Required)
    ) {
        tracing::info!(
            "mTLS-as-channel mode active: client cert AND `runtime.auth` credentials \
             are both required"
        );
    }
    if matches!(
        (runtime_auth_configured, client_auth_mode),
        (false, ClientAuthMode::Request)
    ) {
        tracing::warn!(
            "`client_auth: request` is set without `runtime.auth`, so a client that presents no certificate is served as a caller without credentials: read-only on a listener beyond loopback, and the local operator on a loopback-only listener. Use `client_auth: required` to refuse clients without a certificate, or configure `runtime.auth`. See https://spiceai.org/docs/api/auth"
        );
    }
    // A request without credentials writes only as the local operator, on a loopback-only
    // listener, so the warning applies only when there is one.
    let loopback_only_listener = util::net::is_loopback_addr(&args.runtime.http_bind_address)
        || util::net::is_loopback_addr(&args.runtime.flight_bind_address);
    if loopback_only_listener
        && let Some(app) = app.as_ref()
        && let Some(warning) =
            endpoint_auth.unauthenticated_writes_warning(app, client_auth_mode.into_spicepod())
    {
        tracing::warn!("{warning}");
    }
    let endpoint_auth = endpoint_auth.with_identity_source(identity_source);

    // `runtime.allowed_hosts`, and the MCP-only list it replaces.
    if let Some(app) = app.as_ref() {
        let mcp_allowed_hosts = app
            .runtime
            .mcp
            .as_ref()
            .and_then(|mcp| mcp.allowed_hosts.as_ref());
        match (app.runtime.allowed_hosts.as_ref(), mcp_allowed_hosts) {
            (Some(_), Some(_)) => return BothAllowedHostsSetSnafu.fail(),
            (None, Some(_)) => tracing::warn!(
                "`runtime.mcp.allowed_hosts` is deprecated and now applies to the whole HTTP API. Move its entries to `runtime.allowed_hosts`; `runtime.mcp.allowed_hosts` is removed in v2.6. See https://spiceai.org/docs/reference/spicepod/runtime#allowed_hosts"
            ),
            _ => {}
        }
    }
    let answers_any_host = app
        .as_ref()
        .and_then(|app| app.runtime.effective_allowed_hosts())
        .is_some_and(|hosts| hosts.iter().any(|host| host.trim() == "*"));
    if !is_executor
        && !runtime_auth_configured
        && !matches!(client_auth_mode, ClientAuthMode::Required)
        && !answers_any_host
    {
        tracing::info!(
            "{}",
            runtime_http::host_policy::no_authentication_message(
                &args.runtime.http_bind_address.to_string()
            )
        );
    }

    // Captured before `args` is moved into the server task below.
    let runtime_overrides = args.set_runtime.clone();

    // Cancelled when this process may no longer report itself as connected:
    // shutdown (it is a child of the runtime's shutdown token, so a cancelled
    // parent cancels it) or the server task ending, whichever comes first.
    let serving_ended = rt.status().shutdown_token();

    // The servers answer before `load_components` has given every component a status.
    rt.status().hold_ready_for_components();

    let server_thread = tokio::spawn({
        let serving_ended = serving_ended.clone();
        async move {
            let result =
                Box::pin(cloned_rt.start_servers(args.runtime, tls_config, endpoint_auth)).await;
            // Whatever the outcome — a bind that failed, or a clean
            // termination — the servers are not running after this point.
            serving_ended.cancel();
            result
        }
    });

    // The connection report's two latches. The connection half is filled by the
    // control client on the first message Spice Cloud sends back; the serving
    // half below, once the initial component load has settled and the server
    // task is still alive. Whichever arrives last releases the
    // report, and `serving_ended` withdraws it if the servers stop first.
    let session_ack = cloud_connect_configured.then(|| Arc::new(SessionAck::new()));
    let serving = CancellationToken::new();
    if let Some(ack) = &session_ack {
        connection_report::spawn(Arc::clone(ack), serving.clone(), serving_ended.clone());
    }

    // Spice Cloud Connect. Default off — activates only from the validated
    // durable identity snapshot loaded before the runtime was built (which a
    // successful `--token` bootstrap creates). Failures here are non-fatal:
    // spiced keeps running.
    //
    // Started BEFORE `load_components()` so the control plane holds a session
    // while components initialize. The load has no deadline — a dataset whose
    // source is unreachable is retried for as long as the runtime is up — so
    // gating the channel on a finished load lets a spicepod the runtime cannot
    // satisfy lock out the very deployment that would fix it, with no way back
    // short of an operator editing files on the host. Commands are answered
    // during the load and `GetStatus` reports the runtime as progressing until
    // it finishes; an `ApplySpicepod` waits for the load, under a bound of its
    // own, so it reconciles against a fully-registered app.
    let cloud_connect_handle = cloud_connect::maybe_start(
        Arc::clone(&rt),
        cloud_connect_identity,
        delivered_secrets,
        running_deployment,
        cloud_connect_metrics,
        runtime_overrides,
        session_ack,
    )
    .await;

    tokio::select! {
        () = Arc::clone(&rt).load_components() => {
            // The initial load has settled — every component the app declares
            // has been registered and had its first load attempt. This, rather
            // than `RuntimeStatus::is_ready`, is what says a *Cloud Connect*
            // instance is serving: a freshly enrolled one has no components at
            // all until its first deployment lands, and readiness over an empty
            // component set is never reported.
            if serving_ended.is_cancelled() {
                tracing::debug!("Runtime servers ended before startup completed");
            } else {
                serving.cancel();
            }
        },
        () = runtime::shutdown_signal() => {
            tracing::debug!("Cancelling runtime initializing!");
        },
        () = serving_ended.cancelled() => {
            tracing::debug!("Runtime servers ended before component initialization completed");
        },
    }

    let result = match server_thread.await {
        // Don't treat force terminated as an error
        Ok(Err(runtime::Error::ForceTerminated)) => Ok(()),
        Ok(Err(e @ runtime::Error::StateLocationRefused { .. })) => {
            Err(Error::StateLocationRefused {
                source: Box::new(e),
            })
        }
        Ok(ok) => ok.map_err(|e| Error::UnableToStartServers {
            source: Box::new(e),
        }),
        Err(_) => Err(Error::GenericError {
            reason: "Unable to start spiced".into(),
        }),
    };

    if let Some(cc) = cloud_connect_handle {
        cc.shutdown().await;
    }
    rt.shutdown().await;

    result
}

/// Whether a failed local spicepod load should be tolerated by starting on an
/// empty spicepod instead of exiting.
fn tolerates_missing_spicepod(args: &Args, error: &app::Error, cloud_managed_state: bool) -> bool {
    tolerates_missing_spicepod_when_cloud_managed(args, error, cloud_managed_state)
}

/// The local manifest [`AppBuilder::build_from_path`] resolves `spicepod_path`
/// to: the file itself, or `spicepod.yaml` inside the instance directory.
///
/// A remote URL resolves to neither — a manifest that is not on this machine
/// cannot be pointed at, so the notes that name it fall back to the path
/// itself.
fn local_spicepod_manifest(spicepod_path: &Path) -> Option<PathBuf> {
    if spicepod_path.is_file() {
        return Some(spicepod_path.to_path_buf());
    }
    let manifest = spicepod_path.join("spicepod.yaml");
    manifest.is_file().then_some(manifest)
}

/// Render a user-supplied path for a one-line log: `--spicepod` may contain
/// control characters that would otherwise split the warning.
fn display_path(path: &Path) -> String {
    path.display().to_string().replace(['\r', '\n'], " ")
}

/// Which note a cloud-managed instance attaches when a deployment loaded.
fn cloud_managed_deployed_note(local: Option<PathBuf>, deployed: PathBuf) -> DeploymentNote {
    match local {
        Some(local) => DeploymentNote::LocalSpicepodIgnored { local, deployed },
        None => DeploymentNote::Loaded { path: deployed },
    }
}

/// Which note a cloud-managed instance attaches when no deployment is served
/// and a local filesystem manifest loaded.
///
/// A remote `--spicepod` URL is not a local file: there is nothing on this
/// machine to copy into Spice Cloud, so this note stays off.
fn local_awaiting_note(
    cloud_managed: bool,
    already_noted: bool,
    local_manifest: Option<&Path>,
) -> Option<DeploymentNote> {
    if !cloud_managed || already_noted {
        return None;
    }
    Some(DeploymentNote::LocalAwaitingDeployment {
        path: local_manifest?.to_path_buf(),
    })
}

/// Pure policy behind [`tolerates_missing_spicepod`]. Configuration provenance
/// is deliberately separate from credential activation: an unusable identity
/// still means the instance has no local Spicepod, while it enables no Cloud
/// Connect facility.
fn tolerates_missing_spicepod_when_cloud_managed(
    args: &Args,
    error: &app::Error,
    cloud_managed_state: bool,
) -> bool {
    cloud_managed_state && args.spicepod.is_none() && error.is_spicepod_missing()
}

/// Whether an absent local spicepod is the expected state of this start rather
/// than something to warn about.
///
/// A Cloud-connected instance's app arrives by deployment, and the deployment is
/// what writes the file — so an empty instance directory is where a freshly
/// connected runtime is *supposed* to be while it waits. Reporting the local-only
/// "run spice init" guidance there describes a failure that is not happening and
/// sends operators looking for a broken configuration.
///
/// Everything else keeps the warning: a spicepod that exists but does not parse
/// is a real defect, and a missing one with no Cloud Connect identity means
/// nothing will ever arrive to fill it.
fn awaiting_deployed_spicepod(cloud_connect_configured: bool, error: &app::Error) -> bool {
    cloud_connect_configured && error.is_spicepod_missing()
}

/// Waits until the spicepod in `spicepod_path` loads, for a pods-watcher start
/// whose spicepod did not, and returns it.
///
/// The runtime decides its endpoint authentication once, from the spicepod it
/// starts with, and so does everything that depends on it: which routes need
/// credentials and how a client certificate is used. A runtime that started
/// without a spicepod would serve every endpoint without authentication until a
/// restart, whatever `runtime.auth` the spicepod set once it loaded. So nothing
/// is bound until the spicepod loads, and the runtime then starts as it does
/// from a valid one.
///
/// The spicepod is loaded again on every change the pods watcher reports, and
/// once more after the watch begins, so an edit made before then is not missed.
async fn wait_for_valid_spicepod(spicepod_path: &Path, error: &app::Error) -> Result<App> {
    tracing::warn!("{}", waiting_for_spicepod_warning(spicepod_path, error));
    let mut watcher = PodsWatcher::new(spicepod_path);
    let mut changes = watcher
        .watch()
        .await
        .context(UnableToInitializePodsWatcherSnafu)?;
    let mut last_error = error.to_string();
    loop {
        match AppBuilder::build_from_path(spicepod_path.to_path_buf()).await {
            Ok(app) => {
                tracing::info!("{}", spicepod_loaded_message(spicepod_path));
                return Ok(app);
            }
            Err(e) => {
                let message = e.to_string();
                if message != last_error {
                    tracing::warn!("{}", waiting_for_spicepod_warning(spicepod_path, &e));
                    last_error = message;
                }
            }
        }
        if changes.recv().await.is_none() {
            return Err(Error::GenericError {
                reason: format!(
                    "Stopped watching '{}' for spicepod changes before a valid spicepod.yaml loaded. Report this bug on GitHub: https://github.com/spiceai/spiceai/issues",
                    spicepod_path.display()
                ),
            });
        }
    }
}

/// The warning a pods-watcher start logs while its spicepod does not load.
fn waiting_for_spicepod_warning(spicepod_path: &Path, error: &app::Error) -> String {
    format!(
        "Failed to load the spicepod in '{}', so the runtime does not start serving until it loads. Fix spicepod.yaml and the runtime starts. Cause: {error}",
        spicepod_path.display()
    )
}

/// The message a pods-watcher start logs when the spicepod it waited for loads.
fn spicepod_loaded_message(spicepod_path: &Path) -> String {
    format!(
        "Loaded the spicepod in '{}'; starting the runtime.",
        spicepod_path.display()
    )
}

/// What `build_app` decided about which spicepod this start serves, logged once
/// tracing exists.
enum DeploymentNote {
    /// The runtime started on the deployed spicepod.
    Loaded { path: PathBuf },
    /// The deployed spicepod would not build, so the runtime fell back to the
    /// local configuration.
    Rejected { path: PathBuf, error: String },
    /// Neither the deployed spicepod nor the local one would build. The runtime
    /// starts with no app so the control plane can still reach it.
    NothingLoadable {
        path: PathBuf,
        error: String,
        local_error: String,
    },
    /// `--pods-watcher-enabled` was passed on a Cloud Connect managed instance.
    /// The watcher is not installed: reconciling the local spicepod into an app
    /// that arrives by deployment would swap that configuration out from under
    /// the control plane.
    PodsWatcherDeclined,
    /// A cloud-managed instance found no spicepod — neither deployed nor local —
    /// and started on an empty one.
    NoSpicepod,
    /// A cloud-managed instance whose first deployment has not landed yet
    /// started on the local spicepod.yaml, which serves until a deployment
    /// replaces it.
    LocalAwaitingDeployment { path: PathBuf },
    /// A cloud-managed instance serves the deployed spicepod while a local
    /// spicepod.yaml also exists: the local file is on disk but not read.
    LocalSpicepodIgnored { local: PathBuf, deployed: PathBuf },
}

impl DeploymentNote {
    /// Why a Cloud Connect managed instance does not watch the local spicepod.
    ///
    /// Names no deployment: this note also reaches an instance whose first
    /// deployment has not landed, one whose deployment did not build, and one
    /// with no spicepod at all.
    const PODS_WATCHER_DECLINED_MESSAGE: &str = "Spice Cloud Connect: `--pods-watcher-enabled` was ignored because this instance is Cloud Connect managed, so it will not reload when the local `spicepod.yaml` changes. Edit the app in Spice Cloud and deploy it there instead. See: https://spiceai.org/docs";

    fn log(&self) {
        match self {
            Self::Loaded { path } => tracing::info!(
                "Spice Cloud Connect: serving the deployed spicepod from {}",
                path.display()
            ),
            Self::Rejected { path, error } => tracing::error!(
                "Spice Cloud Connect: the deployed spicepod at {} could not be loaded, so this instance started on its local configuration instead. Deploy a corrected spicepod to replace it: {error}",
                path.display()
            ),
            Self::NothingLoadable {
                path,
                error,
                local_error,
            } => tracing::error!(
                "Spice Cloud Connect: this instance started with no configuration — the deployed spicepod at {} could not be loaded ({error}), and neither could the local one ({local_error}). It serves nothing until a deployment replaces the file; the runtime stays reachable so that deployment can land.",
                path.display()
            ),
            // `spice run` passes `--pods-watcher-enabled` on every runtime it
            // launches, so reaching this arm does not mean the operator asked
            // for the watcher.
            Self::PodsWatcherDeclined => {
                tracing::debug!("{}", Self::PODS_WATCHER_DECLINED_MESSAGE);
            }
            Self::NoSpicepod => {
                tracing::warn!("No existing spicepod was found. Starting Runtime without one.");
            }
            Self::LocalAwaitingDeployment { path } => {
                tracing::warn!("{}", Self::local_awaiting_deployment(path));
            }
            Self::LocalSpicepodIgnored { local, deployed } => {
                tracing::warn!("{}", Self::local_spicepod_ignored(local, deployed));
            }
        }
    }

    /// The local manifest a cloud-managed instance serves before its first
    /// deployment, and why a deployment to the portal is what makes it stick.
    fn local_awaiting_deployment(path: &Path) -> String {
        format!(
            "The Spicepod at '{}' will be replaced by Spice Cloud on the next deployment. See: https://spiceai.org/docs",
            display_path(path)
        )
    }

    /// A local manifest that coexists with the deployed one is not read.
    fn local_spicepod_ignored(local: &Path, deployed: &Path) -> String {
        format!(
            "The local '{}' is ignored: this instance serves the deployed spicepod at '{}'. Edit the project's Spicepod in Spice Cloud and deploy there instead. See: https://spiceai.org/docs",
            display_path(local),
            display_path(deployed)
        )
    }
}

async fn executor_spicepod(path: &Path) -> Result<Option<App>> {
    match AppBuilder::build_from_path(path).await {
        Ok(app) => Ok(Some(app)),
        // An executor can use an instance directory without a local manifest.
        // A missing dependency or a dangling manifest symlink must still fail.
        Err(error)
            if error.is_spicepod_missing()
                && path.is_dir()
                && ["spicepod.yaml", "spicepod.yml"].iter().all(|file| {
                    path.join(file)
                        .symlink_metadata()
                        .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
                }) =>
        {
            Ok(None)
        }
        Err(source) => Err(Error::UnableToConstructSpiceApp {
            source: Box::new(source),
        }),
    }
}

/// Load the spicepod and apply `--set-runtime` overrides.
///
/// Called from `main` before the multi-thread runtime is built, so
/// `runtime.cpu.cores` can size it; only local/remote YAML parsing happens
/// here, and the result is passed into [`run`].
///
/// A cloud-managed instance is loaded from the spicepod its last deployment
/// persisted rather than the instance directory's `spicepod.yaml` — see the
/// cloud-managed branch below.
pub async fn build_app(args: &Args) -> Result<AppBundle> {
    let cloud_connect_startup = cloud_connect::load_startup_state().await;
    let cloud_connect_config_dir = cloud_connect_startup.config_dir().to_path_buf();
    let cloud_managed_state = cloud_connect_startup.identity_observed();
    let cloud_connect_identity = cloud_connect_startup.into_identity();
    // An explicit `--role executor`, or one implied by `--scheduler-address`.
    let is_executor = args.runtime.cluster.effective_role() == Role::Executor;

    if is_executor {
        // If a spicepod is explicitly provided, load just the runtime config (e.g. flight rate
        // limits, telemetry) while using a default App for datasets/catalogs (those come from
        // the scheduler via the cluster protocol).
        if let Some(ref path) = args.spicepod
            && let Some(built_app) = executor_spicepod(path).await?
        {
            let mut app = App::default();
            // Retain local Flight, telemetry, and CPU config. An executor is the
            // deployment shape most likely to be running under a CPU request, so
            // `runtime.cpu` must come across too — everything else it needs
            // arrives from the scheduler.
            app.runtime.flight = built_app.runtime.flight;
            app.runtime.telemetry = built_app.runtime.telemetry;
            app.runtime.cpu = built_app.runtime.cpu;
            // Task history, traces and logs are built from it before the scheduler's app arrives.
            app.runtime.zero_data_retention = built_app.runtime.zero_data_retention;
            if app.runtime.zero_data_retention.is_enabled() {
                app.runtime.task_history.captured_context =
                    built_app.runtime.task_history.captured_context;
                app.runtime.caching.search_results = built_app.runtime.caching.search_results;
                app.runtime.caching.embeddings = built_app.runtime.caching.embeddings;
            }
            apply_app_overrides(&mut app, &args.set_runtime)?;
            tracing::info!("Starting as a cluster executor with runtime config from spicepod.");
            return Ok(AppBundle {
                app: Some(Arc::new(app)),
                spicepod_load_error: None,
                running_deployment: None,
                deployment_note: None,
                cloud_connect_identity,
            });
        }
        tracing::info!(
            "Starting as a cluster executor, without a Spicepod. The runtime will initialize its components upon joining the cluster."
        );
        let mut app = App::default();
        apply_app_overrides(&mut app, &args.set_runtime)?;
        return Ok(AppBundle {
            app: Some(Arc::new(app)),
            spicepod_load_error: None,
            running_deployment: None,
            deployment_note: None,
            cloud_connect_identity,
        });
    }

    // A cloud-managed instance serves what its last deployment persisted, not
    // the instance directory's `spicepod.yaml`: every deployment writes that
    // file, so reading anything else here would drop every deployment on the
    // floor at the moment it was meant to take effect.
    let mut deployment_note = None;
    let cloud_managed_spicepod =
        cloud_connect::cloud_managed_spicepod(&cloud_connect_config_dir, cloud_managed_state)
            .await
            .map_err(
                |cloud_connect::CloudManagedSpicepodReadError { path, source }| {
                    Error::UnableToReadCloudManagedSpicepod { path, source }
                },
            )?;
    let spicepod_path = args
        .spicepod
        .clone()
        .unwrap_or_else(|| env::current_dir().unwrap_or(PathBuf::from(".")));
    let local_manifest = local_spicepod_manifest(&spicepod_path);

    if let Some(deployed) = cloud_managed_spicepod {
        // Built from the bytes that were read and checked, not by reopening the
        // path, which could name another file by now.
        match AppBuilder::build_from_manifest_bytes(
            deployed.spicepod_yaml.as_bytes().to_vec(),
            &deployed.path,
        )
        .await
        {
            Ok(mut app) => {
                apply_app_overrides(&mut app, &args.set_runtime)?;
                deployment_note = Some(cloud_managed_deployed_note(
                    local_manifest,
                    deployed.path.clone(),
                ));
                return Ok(AppBundle {
                    app: Some(Arc::new(app)),
                    spicepod_load_error: None,
                    deployment_note,
                    running_deployment: Some(deployed),
                    cloud_connect_identity,
                });
            }
            Err(e) => {
                // Falling back rather than failing is what keeps a bad
                // deployment recoverable: the process comes up, Cloud Connect
                // connects, and the next deployment can replace the file. A
                // runtime that refused to start here would crash-loop with no
                // path back except an operator editing files on the host.
                deployment_note = Some(DeploymentNote::Rejected {
                    path: deployed.path,
                    error: e.to_string(),
                });
            }
        }
    }

    let mut spicepod_load_error: Option<app::Error> = None;

    let app: Option<Arc<App>> = match AppBuilder::build_from_path(spicepod_path.clone()).await {
        Ok(mut app) => {
            apply_app_overrides(&mut app, &args.set_runtime)?;
            // A cloud-managed instance with no deployment yet serves this
            // manifest only until the first deployment replaces it; the local
            // file is not part of the app, so it has to be copied into Spice
            // Cloud to survive the first deployment. A deployment that landed
            // but did not build (`Rejected`) already says the local manifest
            // is a fallback, so no second note.
            if let Some(note) = local_awaiting_note(
                cloud_managed_state,
                deployment_note.is_some(),
                local_manifest.as_deref(),
            ) {
                deployment_note = Some(note);
            }
            Some(Arc::new(app))
        }
        Err(e) => {
            if args.pods_watcher_enabled && args.spicepod.is_none() && !cloud_managed_state {
                if cloud_connect_identity.is_some() {
                    // Cloud Connect declines the pods watcher, so nothing would
                    // load this file: the instance starts and waits for a
                    // deployment instead.
                    spicepod_load_error = Some(e);
                    None
                } else {
                    let mut app = wait_for_valid_spicepod(&spicepod_path, &e).await?;
                    apply_app_overrides(&mut app, &args.set_runtime)?;
                    Some(Arc::new(app))
                }
            // `take()` cannot lose a note here: the `Loaded` case returned
            // above, so what is left is either nothing or the rejection this
            // arm folds the local failure into.
            } else if let Some(DeploymentNote::Rejected { path, error }) = deployment_note.take() {
                // Cloud-managed, and neither the deployed spicepod nor the
                // local one loads. Come up with no app at all rather than
                // exiting: Cloud Connect starts, reports the failure, and the
                // next deployment can replace the file. Exiting here would
                // crash-loop an instance whose only route back is the control
                // plane it just refused to reach.
                deployment_note = Some(DeploymentNote::NothingLoadable {
                    path,
                    error,
                    local_error: e.to_string(),
                });
                None
            } else if tolerates_missing_spicepod(args, &e, cloud_managed_state) {
                // A cloud-managed instance that has connected but not yet
                // received a deployment and has no local spicepod has no
                // spicepod anywhere. Come up on an empty spicepod so the control plane
                // can reach it and deploy one, rather than exiting with the
                // "run spice init" guidance that does not apply here.
                deployment_note = Some(DeploymentNote::NoSpicepod);
                let mut app = App::default();
                apply_app_overrides(&mut app, &args.set_runtime)?;
                Some(Arc::new(app))
            } else {
                // In normal mode, fail immediately if spicepod cannot be loaded
                return Err(Error::UnableToConstructSpiceApp {
                    source: Box::new(e),
                });
            }
        }
    };

    Ok(AppBundle {
        app,
        spicepod_load_error,
        running_deployment: None,
        deployment_note,
        cloud_connect_identity,
    })
}

/// The exporter configuration that sends logs, if `config` has one enabled.
fn otel_logs_exporter(config: &TelemetryConfig) -> Option<&OtelExporterConfig> {
    config
        .otel_exporter
        .as_ref()
        .filter(|exporter| exporter.enabled && exporter.exports(OtelSignal::Logs))
}

/// `config.headers` with their secret templates resolved, ready to send.
async fn resolve_otel_headers(
    secrets: Arc<tokio::sync::RwLock<runtime_secrets::Secrets>>,
    config: &OtelExporterConfig,
) -> HashMap<String, String> {
    runtime_secrets::get_params_with_secrets(secrets, &config.headers)
        .await
        .into_iter()
        .map(|(key, value)| (key, value.expose_secret().to_string()))
        .collect()
}

/// `runtime.telemetry.properties` as resource attributes.
fn telemetry_properties(properties: Option<&HashMap<String, String>>) -> Vec<KeyValue> {
    properties.map_or_default(|properties| {
        properties
            .iter()
            .map(|(k, v)| KeyValue::new(k.clone(), v.clone()))
            .collect()
    })
}

/// The resource every exported signal describes this process with.
///
/// Precedence, highest first: `runtime.telemetry.properties`, then the
/// environment (`OTEL_SERVICE_NAME` over `OTEL_RESOURCE_ATTRIBUTES`), then
/// defaults for `service.name` (`spiced`), `service.version` and
/// `service.instance.id` (`util::instance_id`: `SPICE_INSTANCE_ID`, else the
/// host name), so instances can be told apart.
/// Metrics and logs share it, so a backend can join one to the other.
fn exporter_resource(attributes: Vec<KeyValue>) -> Resource {
    let from_env = EnvResourceDetector::new().detect();
    let mut resolved = Vec::with_capacity(3 + attributes.len());
    let service_name = env::var("OTEL_SERVICE_NAME")
        .ok()
        .filter(|name| !name.is_empty())
        .or_else(|| {
            from_env
                .get(&Key::from_static_str("service.name"))
                .map(|name| name.to_string())
        })
        .unwrap_or_else(|| "spiced".to_string());
    resolved.push(KeyValue::new("service.name", service_name));
    let defaults = [
        ("service.version", env!("CARGO_PKG_VERSION")),
        ("service.instance.id", util::instance_id::instance_id()),
    ];
    for (key, value) in defaults {
        if from_env.get(&Key::from_static_str(key)).is_none() {
            resolved.push(KeyValue::new(key, value));
        }
    }
    resolved.extend(attributes);
    Resource::builder().with_attributes(resolved).build()
}

/// Starts exporting logs to the collector `exporter` names and reports the outcome.
///
/// A failure is logged and leaves logging on stdout only: the runtime starts
/// either way, as it does when the metrics exporter cannot start.
async fn start_otel_logs(
    secrets: Arc<tokio::sync::RwLock<runtime_secrets::Secrets>>,
    sink: &otel_logs::LogsSink,
    exporter: &OtelExporterConfig,
    properties: Option<&HashMap<String, String>>,
) {
    let headers = resolve_otel_headers(secrets, exporter).await;
    let resource = exporter_resource(telemetry_properties(properties));
    match otel_logs::start(sink, exporter, headers, resource) {
        Ok(()) => {
            if let Ok(target) = otlp_target(exporter, OtelSignal::Logs) {
                tracing::info!(
                    endpoint = %redact::redact_url_credentials(&target.endpoint),
                    protocol = target.protocol.as_str(),
                    "OTEL logs exporter enabled"
                );
            }
        }
        Err(e) => tracing::error!("Failed to initialize OTEL logs exporter: {e}"),
    }
}

/// Initializes the global [`SdkMeterProvider`] with whichever metric sinks the
/// caller has configured. Each reader is attached independently; any
/// combination is valid as long as at least one source is present.
///
/// Sinks and how they are turned on:
/// - **Prometheus scrape** (`registry` is `Some`): enabled by passing
///   `--metrics <addr>` on the command line. Also attaches the `spice_metrics`
///   periodic reader that writes runtime metrics into `DataFusion` for the local
///   task-history / observability tables.
/// - **Cluster on-demand OTLP** (`metrics_reader` is `Some`): enabled when
///   spiced runs as a cluster executor. The reader lets a scheduler pull
///   metrics over the control stream even when neither `--metrics` nor
///   `otel_exporter` is configured — this subsumes the former
///   `init_cluster_metrics_only` path.
/// - **OTEL push exporter** (`otel_config` is `Some` and enabled): enabled
///   purely by `runtime.telemetry.otel_exporter` in `spicepod.yaml`. No
///   command-line flag is required; works standalone or alongside the other
///   sinks. `resolved_otel_headers` must already have secret templates
///   resolved by the caller.
///
/// Caller is expected to short-circuit (not invoke this fn) when none of the
/// three sources is configured — otherwise an empty `MeterProvider` would be
/// installed.
struct MetricsInit<'a> {
    /// Prometheus scrape registry, when `/metrics` is served.
    registry: Option<prometheus::Registry>,
    /// OTEL push exporter, with the headers already resolved from secrets.
    otel_config: Option<&'a app::spicepod::component::runtime::OtelExporterConfig>,
    resolved_otel_headers: std::collections::HashMap<String, String>,
    /// On-demand reader for cluster metrics collection.
    metrics_reader: Option<telemetry::metrics_reader::MetricsReader>,
    /// On-demand reader for the metrics pushed over Cloud Connect.
    cloud_connect_metrics: Option<telemetry::metrics_reader::MetricsReader>,
    /// `runtime.telemetry.properties`, as dimensions on every exported metric.
    resource_attributes: Vec<KeyValue>,
    /// `runtime.telemetry.metric_prefix`, applied as an SDK-level view.
    metric_prefix: Option<String>,
}

fn init_metrics(
    df: &Arc<DataFusion>,
    init: MetricsInit<'_>,
) -> Result<(), Box<dyn std::error::Error>> {
    let MetricsInit {
        registry,
        otel_config,
        resolved_otel_headers,
        metrics_reader,
        cloud_connect_metrics,
        resource_attributes,
        metric_prefix,
    } = init;

    // Every reader attached below except the Prometheus scrape carries this
    // resource: OTEL push, cluster on-demand OTLP, Cloud Connect and
    // `runtime.metrics`. `exporter_resource` documents its precedence; the
    // scrape omits resource attributes (`without_target_info`).
    let mut provider_builder =
        SdkMeterProvider::builder().with_resource(exporter_resource(resource_attributes));

    // Optional metric name prefix (e.g. "spiceai.") configured under
    // `runtime.telemetry.metric_prefix`. Applied via an OTel View on the
    // MeterProvider, so the rename happens once at the SDK layer and is
    // observed by every reader attached below (Prometheus scrape, cluster
    // on-demand OTLP, OTEL push). The prefix is intentionally placed at the
    // telemetry level rather than under any single exporter because
    // OpenTelemetry 0.31's SDK does not support per-reader name transforms.
    // Character/length validity is enforced at spicepod parse time via
    // `validate_metric_prefix` (OTel instrument name syntax).
    if let Some(prefix) = metric_prefix.filter(|p| !p.is_empty()) {
        validate_metric_prefix(&prefix)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        tracing::info!(prefix = %prefix, "OTEL metrics name prefix enabled");
        provider_builder = provider_builder.with_view(
            move |instrument: &opentelemetry_sdk::metrics::Instrument| {
                let new_name = format!("{prefix}{}", instrument.name());
                match opentelemetry_sdk::metrics::Stream::builder()
                    .with_name(new_name.clone())
                    .build()
                {
                    Ok(stream) => Some(stream),
                    Err(e) => {
                        tracing::warn!(
                            instrument = %instrument.name(),
                            new_name = %new_name,
                            error = %e,
                            "Failed to apply OTEL metric prefix; instrument will keep its original name"
                        );
                        None
                    }
                }
            },
        );
    }

    // Case 1: Prometheus scrape
    if let Some(registry) = registry {
        provider_builder = provider_builder.with_reader(runtime::prometheus_reader(registry)?);

        let spice_metrics_exporter =
            OtelArrowExporter::new(spice_metrics::SpiceMetricsExporter::new(df));
        let spice_metrics_reader =
            PeriodicReader::builder(spice_metrics_exporter, opentelemetry_sdk::runtime::Tokio)
                .with_interval(Duration::from_secs(30))
                .build();
        provider_builder = provider_builder.with_reader(spice_metrics_reader);
    }

    // Case 2: Cluster on-demand OTLP
    if let Some(reader) = metrics_reader {
        provider_builder = provider_builder.with_reader(reader);
        tracing::debug!("Cluster metrics reader enabled for on-demand OTLP collection");
    }

    // Case 2b: Cloud Connect push. Its own reader, so the cumulative totals it
    // reports are unaffected by any other consumer collecting.
    if let Some(reader) = cloud_connect_metrics {
        provider_builder = provider_builder.with_reader(reader);
        tracing::debug!("Cloud Connect metrics reader enabled for pushed OTLP export");
    }

    // Case 3: OTEL push exporter
    if let Some(config) = otel_config {
        match create_otel_reader(config, resolved_otel_headers) {
            Ok(otel_reader) => {
                provider_builder = provider_builder.with_reader(otel_reader);
                if let Ok(target) = otlp_target(config, OtelSignal::Metrics) {
                    tracing::info!(
                        endpoint = %redact::redact_url_credentials(&target.endpoint),
                        protocol = target.protocol.as_str(),
                        push_interval = %config.push_interval,
                        temporality = ?config.temporality,
                        "OTEL metrics exporter enabled"
                    );
                }
            }
            Err(e) => {
                tracing::error!("Failed to initialize OTEL metrics exporter: {e}");
            }
        }
    }

    let provider = provider_builder.build();
    global::set_meter_provider(provider);

    Ok(())
}

/// Creates an OTEL periodic reader from the spicepod config
fn create_otel_reader(
    config: &app::spicepod::component::runtime::OtelExporterConfig,
    resolved_headers: std::collections::HashMap<String, String>,
) -> Result<runtime::otel_push_exporter::OtelPeriodicReader, runtime::otel_push_exporter::Error> {
    runtime::otel_push_exporter::create_otel_periodic_reader(config, resolved_headers)
}

async fn start_anonymous_telemetry(
    telemetry_enabled: Option<bool>,
    telemetry_config: Arc<SetOnce<TelemetryConfig>>,
    #[cfg(feature = "anonymous_telemetry")] spicepod_name: Option<&String>,
    #[cfg(not(feature = "anonymous_telemetry"))] _spicepod_name: Option<&String>,
) {
    // Always log hardware info at debug level regardless of telemetry settings
    // Use async version to avoid blocking the async runtime
    let hardware_info = telemetry::hardware::HardwareInfo::detect_async()
        .await
        .unwrap_or_else(|_| telemetry::hardware::HardwareInfo::detect());
    hardware_info.log_debug();

    #[cfg(not(feature = "anonymous_telemetry"))]
    {
        let _ = (telemetry_enabled, telemetry_config);
    }

    #[cfg(feature = "anonymous_telemetry")]
    {
        // Wait for the spicepod telemetry config to be resolved.  For schedulers
        // and standalone instances this is already set; for executors it will be
        // set once the app definition is fetched from the scheduler.
        let config = telemetry_config.wait().await;

        if should_warn_telemetry_disabled_setting_ignored(telemetry_enabled, config) {
            tracing::warn!("{TELEMETRY_DISABLED_SETTING_IGNORED_MESSAGE}");
        }

        let telemetry_properties: Vec<KeyValue> = config
            .properties
            .iter()
            .map(|(k, v)| KeyValue::new(k.clone(), v.clone()))
            .collect();

        telemetry::anonymous::start(
            spicepod_name.map_or_else(|| "unknown", String::as_str),
            telemetry_properties,
            cpu_budget::cpu_budget().configured_cores(),
            env!("GIT_COMMIT_SHA"),
        )
        .await;
    }
}

#[cfg(any(test, feature = "anonymous_telemetry"))]
fn should_warn_telemetry_disabled_setting_ignored(
    telemetry_enabled: Option<bool>,
    config: &TelemetryConfig,
) -> bool {
    #[cfg(feature = "anonymous_telemetry")]
    {
        telemetry_enabled == Some(false) || (telemetry_enabled.is_none() && !config.enabled)
    }

    #[cfg(not(feature = "anonymous_telemetry"))]
    {
        let _ = (telemetry_enabled, config);
        false
    }
}

/// Applies `--set-runtime` overrides to `app`. An override can turn on
/// `runtime.zero_data_retention: enabled` after the Spicepod loaded, so the components are checked
/// against it again.
fn apply_app_overrides(app: &mut App, overrides: &[(String, String)]) -> Result<()> {
    app.runtime = apply_overrides(app.runtime.clone(), overrides)?;
    if app.runtime.zero_data_retention.is_enabled() {
        let conflicts = app::zero_data_retention_conflicts(
            &app.models,
            &app.embeddings,
            &app.rerankers,
            &app.datasets,
            &app.tools,
        );
        if !conflicts.is_empty() {
            return Err(Error::UnableToConstructSpiceApp {
                source: Box::new(app::Error::ZeroDataRetentionConflict {
                    message: conflicts.join("\n"),
                }),
            });
        }
    }
    Ok(())
}

fn apply_overrides(
    runtime_config: SpicepodRuntime,
    overrides: &[(String, String)],
) -> Result<SpicepodRuntime> {
    if overrides.is_empty() {
        return Ok(runtime_config);
    }

    let mut yaml = match yaml::to_value(&runtime_config) {
        Ok(yaml) => yaml,
        Err(e) => {
            return FailedToApplyOverridesGenericSnafu {
                reason: format!("Runtime configuration is invalid YAML. {e}"),
            }
            .fail();
        }
    };

    for (path, value) in overrides {
        let yaml_value = yaml::from_str(value).unwrap_or_else(|_| Value::String(value.clone()));
        match apply_override(&mut yaml, path, yaml_value) {
            Ok(()) => (),
            Err(e) => {
                return FailedToApplyOverrideSnafu {
                    path: path.clone(),
                    value: value.clone(),
                    reason: format!("{e}"),
                }
                .fail();
            }
        }
    }

    match yaml::from_value(yaml) {
        Ok(runtime) => Ok(runtime),
        Err(e) => {
            FailedToApplyOverridesGenericSnafu {
                reason: format!(
                    "The runtime configuration after applying the overrides from `--set-runtime` is invalid. {e}"
                ),
            }
            .fail()
        }
    }
}

fn apply_override(
    yaml: &mut Value,
    path: &str,
    value: Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let parts: Vec<&str> = path.split('.').collect();
    let mut current = yaml;

    let parts_len = parts.len();
    for (i, part) in parts.into_iter().enumerate() {
        if i == parts_len - 1 {
            match current {
                Value::Mapping(map) => {
                    map.insert(Value::String(part.to_string()), value);
                    return Ok(());
                }
                Value::Null => {
                    let mut new_map = yaml::Mapping::new();
                    new_map.insert(Value::String(part.to_string()), value);
                    *current = Value::Mapping(new_map);
                    return Ok(());
                }
                _ => {
                    return Err(format!(
                        "Unable to apply override for {path}. Validate the override is correct and try again.",
                    )
                    .into())
                }
            }
        }

        match current {
            Value::Mapping(map) => {
                if !map.contains_key(&Value::String(part.to_string())) {
                    map.insert(
                        Value::String(part.to_string()),
                        Value::Mapping(yaml::Mapping::new()),
                    );
                }
                let key = Value::String(part.to_string());
                let Some(new_current) = map.get_mut(&key) else {
                    unreachable!("The key was inserted above if it was missing");
                };
                current = new_current;
            }
            _ => return Err(format!("Unable to apply override for {path}. Validate the override is correct and try again.").into()),
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser as _;

    #[cfg(feature = "anonymous_telemetry")]
    #[test]
    fn warns_when_spicepod_disables_telemetry_without_cli_override() {
        let config = TelemetryConfig {
            enabled: false,
            ..Default::default()
        };

        assert!(should_warn_telemetry_disabled_setting_ignored(
            None, &config
        ));
    }

    #[cfg(feature = "anonymous_telemetry")]
    #[test]
    fn warns_when_cli_disables_telemetry() {
        let config = TelemetryConfig::default();

        assert!(should_warn_telemetry_disabled_setting_ignored(
            Some(false),
            &config
        ));
    }

    #[cfg(not(feature = "anonymous_telemetry"))]
    #[test]
    fn does_not_warn_when_anonymous_telemetry_is_not_compiled() {
        let config = TelemetryConfig {
            enabled: false,
            ..Default::default()
        };

        assert!(!should_warn_telemetry_disabled_setting_ignored(
            None, &config
        ));

        assert!(!should_warn_telemetry_disabled_setting_ignored(
            Some(false),
            &config
        ));
    }

    #[cfg(not(feature = "anonymous_telemetry"))]
    #[tokio::test]
    async fn returns_without_telemetry_config_when_anonymous_telemetry_is_not_compiled() {
        let telemetry_config = Arc::new(SetOnce::new());

        tokio::time::timeout(
            std::time::Duration::from_millis(500),
            start_anonymous_telemetry(None, telemetry_config, None),
        )
        .await
        .expect("anonymous telemetry should return without waiting for telemetry config when the feature is disabled");
    }

    #[test]
    fn does_not_warn_when_spicepod_enables_telemetry() {
        let config = TelemetryConfig::default();

        assert!(!should_warn_telemetry_disabled_setting_ignored(
            None, &config
        ));
    }

    /// A canonically-shaped (but fake) enrollment key for parser tests.
    const TEST_ENROLLMENT_KEY: &str = "spice-enroll-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    /// The load failure a directory with no `spicepod.yaml` produces — what a
    /// freshly connected instance hits on startup.
    async fn missing_spicepod_error(dir: &std::path::Path) -> app::Error {
        AppBuilder::build_from_path(dir)
            .await
            .expect_err("a directory with no spicepod.yaml must fail to load")
    }

    #[tokio::test]
    async fn cloud_connect_starts_on_an_empty_spicepod_when_none_exists() {
        let dir = tempfile::tempdir().expect("temp dir");
        let error = missing_spicepod_error(dir.path()).await;

        let args = Args::parse_from(["spiced", "--token", TEST_ENROLLMENT_KEY]);
        assert!(tolerates_missing_spicepod(&args, &error, true));
    }

    #[tokio::test]
    async fn an_enrolled_instance_starts_without_the_explicit_flag_or_a_spicepod() {
        let dir = tempfile::tempdir().expect("temp dir");
        let error = missing_spicepod_error(dir.path()).await;

        let args = Args::parse_from(["spiced"]);
        assert!(tolerates_missing_spicepod_when_cloud_managed(
            &args, &error, true
        ));
    }

    #[tokio::test]
    async fn a_missing_spicepod_stays_fatal_without_cloud_connect() {
        let dir = tempfile::tempdir().expect("temp dir");
        let error = missing_spicepod_error(dir.path()).await;

        let args = Args::parse_from(["spiced"]);
        assert!(!tolerates_missing_spicepod(&args, &error, false));
    }

    #[tokio::test]
    async fn executor_accepts_an_empty_directory_and_applies_overrides() {
        let dir = tempfile::tempdir().expect("temp dir");
        let args = Args::parse_from([
            "spiced",
            "--scheduler-address",
            "http://127.0.0.1:50051",
            "--set-runtime",
            "zero_data_retention=enabled",
            dir.path().to_str().expect("path"),
        ]);
        let app = super::build_app(&args)
            .await
            .expect("empty executor directory")
            .app
            .expect("executor app");
        assert!(app.runtime.zero_data_retention.is_enabled());

        let path = dir.path().join("spicepod.yml");
        assert!(matches!(
            super::executor_spicepod(&path).await,
            Err(super::Error::UnableToConstructSpiceApp { .. })
        ));
        std::fs::write(&path, "runtime: [").expect("write");
        assert!(matches!(
            super::build_app(&args).await,
            Err(super::Error::UnableToConstructSpiceApp { .. })
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn executor_rejects_a_dangling_manifest_symlink() {
        let dir = tempfile::tempdir().expect("temp dir");
        std::os::unix::fs::symlink("missing.yaml", dir.path().join("spicepod.yaml"))
            .expect("symlink");
        assert!(matches!(
            super::executor_spicepod(dir.path()).await,
            Err(super::Error::UnableToConstructSpiceApp { .. })
        ));
    }

    #[tokio::test]
    async fn executor_enforces_its_spicepod_without_overrides() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("spicepod.yaml");
        let args = Args::parse_from([
            "spiced",
            "--scheduler-address",
            "http://127.0.0.1:50051",
            dir.path().to_str().expect("path"),
        ]);
        let spicepod = "version: v1\nkind: Spicepod\nname: executor\nruntime:\n";
        std::fs::write(&path, format!("{spicepod}  zero_data_retention: enabled\n"))
            .expect("write");
        let app = super::build_app(&args)
            .await
            .expect("load")
            .app
            .expect("executor app");
        assert!(app.runtime.zero_data_retention.is_enabled());
        assert_eq!(
            app.runtime.task_history.captured_context.as_ref(),
            "redacted"
        );
        assert!(
            app.runtime
                .caching
                .search_results
                .as_ref()
                .is_some_and(|c| !c.enabled)
        );
        assert!(
            app.runtime
                .caching
                .embeddings
                .as_ref()
                .is_some_and(|c| !c.enabled)
        );

        for invalid in ["zero_data_retention: true", "data_retention: zero"] {
            std::fs::write(&path, format!("{spicepod}  {invalid}\n")).expect("write");
            assert!(
                matches!(
                    super::build_app(&args).await,
                    Err(super::Error::UnableToConstructSpiceApp { .. })
                ),
                "{invalid}"
            );
        }
    }

    #[test]
    fn a_zero_retention_override_checks_the_loaded_models() {
        let mut app = AppBuilder::new("zdr").build();
        app.models.push(app::spicepod::component::model::Model::new(
            "openai:gpt-5-mini",
            "gpt",
        ));
        let error = apply_app_overrides(
            &mut app,
            &[("zero_data_retention".to_string(), "enabled".to_string())],
        )
        .expect_err("the override must not skip the model check");
        assert!(
            error.to_string().contains(
                "Model 'gpt' sends requests to openai, and runtime.zero_data_retention is enabled."
            ),
            "{error}"
        );

        let mut app = AppBuilder::new("zdr").build();
        apply_app_overrides(
            &mut app,
            &[("zero_data_retention".to_string(), "enabled".to_string())],
        )
        .expect("an app with no hosted model takes the override");
        assert!(app.runtime.zero_data_retention.is_enabled());
    }

    #[tokio::test]
    async fn a_zero_retention_spicepod_with_a_hosted_model_fails_to_load() {
        let dir = tempfile::tempdir().expect("temp dir");
        std::fs::write(
            dir.path().join("spicepod.yaml"),
            "version: v1\nkind: Spicepod\nname: zdr\nruntime:\n  zero_data_retention: enabled\nmodels:\n  - from: openai:gpt-5-mini\n    name: gpt\n",
        )
        .expect("write spicepod");
        let error = AppBuilder::build_from_path(dir.path())
            .await
            .expect_err("a hosted model without params.zero_data_retention must fail the load");
        assert!(
            error.to_string().starts_with(
                "Model 'gpt' sends requests to openai, and runtime.zero_data_retention is enabled."
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn an_explicitly_named_spicepod_stays_fatal_when_absent() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("spicepod.yaml");
        let error = AppBuilder::build_from_path(&path)
            .await
            .expect_err("a spicepod.yaml that does not exist must fail to load");

        let args = Args::parse_from([
            std::ffi::OsStr::new("spiced"),
            std::ffi::OsStr::new("--token"),
            std::ffi::OsStr::new(TEST_ENROLLMENT_KEY),
            path.as_os_str(),
        ]);
        assert_eq!(args.spicepod.as_deref(), Some(path.as_path()));
        assert!(!tolerates_missing_spicepod(&args, &error, true));
    }

    /// A spicepod that exists but does not parse must not be swallowed as
    /// "no spicepod" — the runtime would silently serve nothing.
    #[tokio::test]
    async fn a_malformed_spicepod_stays_fatal_under_cloud_connect() {
        let dir = tempfile::tempdir().expect("temp dir");
        std::fs::write(
            dir.path().join("spicepod.yaml"),
            "version: v1\nkind: Spicepod\nname: broken\ndatasets: 'not a list'\n",
        )
        .expect("write spicepod.yaml");
        let error = AppBuilder::build_from_path(dir.path())
            .await
            .expect_err("a malformed spicepod.yaml must fail to load");

        let args = Args::parse_from(["spiced", "--token", TEST_ENROLLMENT_KEY]);
        assert!(!tolerates_missing_spicepod(&args, &error, true));
    }

    /// A connected instance with no spicepod yet is waiting for a deployment, so
    /// the local-only failure guidance must not be reported for it.
    #[tokio::test]
    async fn a_connected_instance_awaiting_its_app_is_not_a_warning() {
        let dir = tempfile::tempdir().expect("temp dir");
        let error = missing_spicepod_error(dir.path()).await;

        assert!(awaiting_deployed_spicepod(true, &error));
    }

    /// The warning survives where it is still true: a missing spicepod with no
    /// Cloud Connect identity waiting to fill it, and a spicepod that exists but
    /// does not parse.
    #[tokio::test]
    async fn an_unexplained_or_malformed_spicepod_still_warns() {
        let dir = tempfile::tempdir().expect("temp dir");
        let missing = missing_spicepod_error(dir.path()).await;
        assert!(!awaiting_deployed_spicepod(false, &missing));

        let malformed_dir = tempfile::tempdir().expect("temp dir");
        std::fs::write(
            malformed_dir.path().join("spicepod.yaml"),
            "version: v1\nkind: Spicepod\nname: broken\ndatasets: 'not a list'\n",
        )
        .expect("write spicepod.yaml");
        let malformed = AppBuilder::build_from_path(malformed_dir.path())
            .await
            .expect_err("a malformed spicepod.yaml must fail to load");
        assert!(!awaiting_deployed_spicepod(true, &malformed));
    }

    /// `Debug` over the parsed arguments must never reproduce the `--token`
    /// value: argument structs get logged, panic reports format them, and a
    /// one-time bearer secret must not be one `{args:?}` away from a log line.
    #[test]
    fn parsed_args_debug_never_prints_the_enrollment_key() {
        let args = Args::parse_from(["spiced", "--token", TEST_ENROLLMENT_KEY]);
        let debug = format!("{args:?}");
        assert!(
            !debug.contains(TEST_ENROLLMENT_KEY),
            "Debug leaked the enrollment key: {debug}"
        );
        assert!(
            !debug.contains(&"A".repeat(32)),
            "Debug leaked the enrollment key secret: {debug}"
        );
        assert!(debug.contains("REDACTED"));
    }

    /// The raw argument survives clap parsing verbatim (validation happens
    /// later, in the bootstrap, where errors never echo the value).
    #[test]
    fn token_arg_round_trips_any_value() {
        let mut args = Args::parse_from(["spiced", "--token", "not-a-real-key"]);
        assert_eq!(
            args.token.as_ref().map(EnrollmentKeyArg::expose_secret),
            Some("not-a-real-key")
        );
        let token = args.token.take().expect("token is present");
        assert!(
            args.token.is_none(),
            "the bootstrap must be able to remove the raw argument before runtime startup"
        );
        assert_eq!(token.expose_secret(), "not-a-real-key");
    }

    #[test]
    fn token_arg_conflicts_with_repl_without_echoing_the_key() {
        let err = Args::try_parse_from(["spiced", "--repl", "--token", TEST_ENROLLMENT_KEY])
            .expect_err("--token must not be accepted when the runtime bootstrap is bypassed");
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
        assert!(
            !err.to_string().contains(TEST_ENROLLMENT_KEY),
            "clap conflict output must not reproduce the enrollment key"
        );
    }

    #[test]
    fn region_requires_token() {
        let err = Args::try_parse_from(["spiced", "--region", "us-west-2"])
            .expect_err("--region without --token must be rejected");
        assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);

        let args = Args::parse_from([
            "spiced",
            "--token",
            TEST_ENROLLMENT_KEY,
            "--region",
            "us-west-2",
        ]);
        assert_eq!(args.region.as_deref(), Some("us-west-2"));
    }

    #[test]
    fn does_not_warn_when_cli_enables_telemetry() {
        let config = TelemetryConfig {
            enabled: false,
            ..Default::default()
        };

        assert!(!should_warn_telemetry_disabled_setting_ignored(
            Some(true),
            &config
        ));
    }

    #[cfg(feature = "anonymous_telemetry")]
    #[test]
    fn telemetry_disabled_message_mentions_supported_disable_paths() {
        assert!(TELEMETRY_DISABLED_SETTING_IGNORED_MESSAGE.contains("anonymous and aggregated"));
        assert!(TELEMETRY_DISABLED_SETTING_IGNORED_MESSAGE.contains(
            "runtime.telemetry.enabled: false in a Spicepod or passing --telemetry-enabled=false does not disable anonymous usage telemetry"
        ));
        assert!(TELEMETRY_DISABLED_SETTING_IGNORED_MESSAGE.contains("--telemetry-enabled=false"));
        assert!(
            TELEMETRY_DISABLED_SETTING_IGNORED_MESSAGE
                .contains("without the anonymous_telemetry feature")
        );
        assert!(TELEMETRY_DISABLED_SETTING_IGNORED_MESSAGE.contains("Spice.ai Enterprise"));
    }

    #[test]
    fn the_local_awaiting_deployment_warning_names_the_file_and_how_to_fix_it() {
        let message = DeploymentNote::local_awaiting_deployment(Path::new("/tmp/spicepod.yaml"));
        assert!(message.contains("/tmp/spicepod.yaml"));
        assert!(message.contains("will be replaced by Spice Cloud"));
        assert!(!message.contains("Copy it to the project's Spicepod in Spice Cloud"));
        assert!(message.contains("https://spiceai.org/docs"));
        assert!(!message.contains('\n'));
    }

    #[test]
    fn the_declined_pods_watcher_note_claims_no_deployment() {
        let message = DeploymentNote::PODS_WATCHER_DECLINED_MESSAGE;
        assert!(message.contains("`--pods-watcher-enabled`"));
        assert!(message.contains("Cloud Connect managed"));
        assert!(message.contains("`spicepod.yaml`"));
        let lowercase = message.to_lowercase();
        assert!(!lowercase.contains("deployed"));
        assert!(!lowercase.contains("deployment"));
        assert!(message.contains("Edit the app in Spice Cloud and deploy it there instead"));
        assert!(message.contains("https://spiceai.org/docs"));
        assert!(!message.contains('\n'));
    }

    #[test]
    fn the_local_spicepod_ignored_warning_names_both_files() {
        let message = DeploymentNote::local_spicepod_ignored(
            Path::new("/tmp/spicepod.yaml"),
            Path::new("/tmp/config/spicepod-cloud-managed.yml"),
        );
        assert!(message.contains("/tmp/spicepod.yaml"));
        assert!(message.contains("/tmp/config/spicepod-cloud-managed.yml"));
        assert!(message.contains("is ignored"));
        assert!(
            message.contains("Edit the project's Spicepod in Spice Cloud and deploy there instead")
        );
        assert!(message.contains("https://spiceai.org/docs"));
        assert!(!message.contains('\n'));
    }

    #[test]
    fn a_loaded_deployment_with_a_local_manifest_is_ignored() {
        let note = cloud_managed_deployed_note(
            Some(PathBuf::from("/tmp/spicepod.yaml")),
            PathBuf::from("/tmp/config/spicepod-cloud-managed.yml"),
        );
        assert!(matches!(note, DeploymentNote::LocalSpicepodIgnored { .. }));
    }

    #[test]
    fn a_loaded_deployment_without_a_local_manifest_is_loaded() {
        let note = cloud_managed_deployed_note(
            None,
            PathBuf::from("/tmp/config/spicepod-cloud-managed.yml"),
        );
        assert!(matches!(note, DeploymentNote::Loaded { .. }));
    }

    #[test]
    fn no_deployment_with_a_local_manifest_awaits() {
        let note = local_awaiting_note(true, false, Some(Path::new("/tmp/spicepod.yaml")));
        assert!(matches!(
            note,
            Some(DeploymentNote::LocalAwaitingDeployment { .. })
        ));
    }

    #[test]
    fn a_rejected_deployment_does_not_add_awaiting() {
        let note = local_awaiting_note(true, true, Some(Path::new("/tmp/spicepod.yaml")));
        assert!(note.is_none());
    }

    #[test]
    fn a_remote_spicepod_url_does_not_get_the_local_awaiting_warning() {
        assert_eq!(
            local_spicepod_manifest(Path::new("s3://bucket/spicepod.yaml")),
            None
        );
        assert!(local_awaiting_note(true, false, None).is_none());
    }

    #[test]
    fn a_non_cloud_managed_start_does_not_await() {
        assert!(local_awaiting_note(false, false, Some(Path::new("/tmp/spicepod.yaml"))).is_none());
    }

    #[test]
    fn a_path_with_a_newline_stays_on_one_log_line() {
        let path = Path::new("/tmp/spice\npod.yaml");
        let awaiting = DeploymentNote::local_awaiting_deployment(path);
        let ignored = DeploymentNote::local_spicepod_ignored(path, Path::new("/tmp/deployed.yml"));
        assert!(awaiting.contains("/tmp/spice pod.yaml"));
        assert!(ignored.contains("/tmp/spice pod.yaml"));
        assert!(!awaiting.contains('\n'));
        assert!(!ignored.contains('\n'));
        assert!(awaiting.contains("'/tmp/spice pod.yaml'"));
        assert!(ignored.contains("'/tmp/spice pod.yaml'"));
    }

    #[test]
    fn local_spicepod_manifest_resolves_a_directory_to_its_spicepod_yaml() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest = dir.path().join("spicepod.yaml");
        std::fs::write(&manifest, "\n").expect("write spicepod.yaml");

        assert_eq!(local_spicepod_manifest(dir.path()), Some(manifest.clone()));

        // A path that is neither a file nor a directory holds no manifest.
        assert_eq!(
            local_spicepod_manifest(dir.path().join("absent").as_ref()),
            None
        );

        // A manifest file path resolves to itself when it exists.
        assert_eq!(local_spicepod_manifest(&manifest), Some(manifest));
    }

    const SPICEPOD_WITH_API_KEY: &str = "version: v1
kind: Spicepod
name: waits-for-spicepod
runtime:
  auth:
    api-key:
      enabled: true
      keys: [k1:rw]
";

    /// A pods-watcher start whose spicepod does not load waits for it, and
    /// returns it, `runtime.auth` included, once an edit makes it load.
    #[tokio::test]
    async fn a_pods_watcher_start_waits_until_its_spicepod_loads() {
        let dir = tempfile::tempdir().expect("temp dir");
        // Canonical, as the working directory `spiced` watches is: the platform
        // watcher reports canonical paths, and macOS temp directories are
        // reached through a symlink.
        let root = dir.path().canonicalize().expect("canonical temp dir");
        let manifest = root.join("spicepod.yaml");
        std::fs::write(&manifest, SPICEPOD_WITH_API_KEY.replace("keys:", "keyz:"))
            .expect("write a spicepod.yaml with an unknown field");
        let error = AppBuilder::build_from_path(&root)
            .await
            .expect_err("a spicepod with an unknown field does not load");

        let wait = wait_for_valid_spicepod(&root, &error);
        tokio::pin!(wait);
        assert!(
            tokio::time::timeout(Duration::from_millis(500), &mut wait)
                .await
                .is_err(),
            "the wait ended while the spicepod still did not load"
        );

        std::fs::write(&manifest, SPICEPOD_WITH_API_KEY).expect("write a valid spicepod.yaml");
        let app = tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .expect("the wait ends once the spicepod loads")
            .expect("the spicepod loads");
        assert_eq!(app.name, "waits-for-spicepod");
        let api_key = app
            .runtime
            .auth
            .as_ref()
            .and_then(|auth| auth.api_key.as_ref())
            .expect("the loaded spicepod keeps its `runtime.auth`");
        assert!(api_key.enabled);
        assert_eq!(api_key.keys.len(), 1);
    }

    #[tokio::test]
    async fn the_waiting_messages_name_the_directory_and_what_happens_next() {
        let dir = tempfile::tempdir().expect("temp dir");
        let error = missing_spicepod_error(dir.path()).await;

        assert_eq!(
            waiting_for_spicepod_warning(dir.path(), &error),
            format!(
                "Failed to load the spicepod in '{}', so the runtime does not start serving until it loads. Fix spicepod.yaml and the runtime starts. Cause: {error}",
                dir.path().display()
            )
        );
        assert_eq!(
            spicepod_loaded_message(dir.path()),
            format!(
                "Loaded the spicepod in '{}'; starting the runtime.",
                dir.path().display()
            )
        );
    }
}
