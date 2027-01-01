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

use std::{collections::HashMap, error::Error, sync::Arc, time::Duration};

use subtle::ConstantTimeEq;

use super::{
    caching::{Caching, ResultsCache},
    default_true, is_default,
};
use crate::metric::Metrics;
use crate::param::Params;
#[cfg(feature = "schemars")]
use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};

const TASK_HISTORY_RETENTION_MINIMUM: u64 = 60; // 1 minute
pub const DEFAULT_FLIGHT_ADAPTIVE_BATCH_SIZE_MAX: usize = 131_072;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
#[serde(try_from = "RuntimeDeserializer")]
pub struct Runtime {
    #[serde(default, skip_serializing_if = "is_default")]
    pub caching: Caching,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataset_load_parallelism: Option<usize>,

    /// If set, the runtime will configure all endpoints to use TLS
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsConfig>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub tracing: Option<TracingConfig>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub telemetry: TelemetryConfig,

    #[serde(skip_serializing_if = "HashMap::is_empty")]
    #[serde(default)]
    pub params: HashMap<String, String>,

    /// Turns adaptive tuning on or off for the whole runtime. `disabled` (default) derives
    /// Cayenne's knobs statically; `enabled` also runs its closed-loop controller.
    #[serde(default, skip_serializing_if = "is_default")]
    pub adaptive_tuning: AdaptiveTuning,

    /// Set to `enabled` to keep no request content after a response ends. Defaults to `disabled`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub zero_data_retention: ZeroDataRetention,

    #[serde(default, skip_serializing_if = "is_default")]
    pub task_history: TaskHistory,

    /// Forwards writes to the runtime's own tables (`task_history`, `metrics`)
    /// to a Drasi source, so continuous queries can react to Spice's own
    /// operational events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drasi: Option<crate::drasi::RuntimeDrasi>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<Auth>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub cors: CorsConfig,

    /// Extra host names the HTTP API answers to when the runtime does not
    /// require authentication; `*` answers to any host. An entry is a host
    /// (`spice.internal`), a `host:port`, a URL, or a name with a leading dot
    /// (`.corp.example`), which also matches every name under it. HTTP only;
    /// Flight is unaffected. Replaces the deprecated `runtime.mcp.allowed_hosts`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_hosts: Option<Vec<String>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub flight: Option<Flight>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp: Option<McpConfig>,

    /// Configures how long the runtime waits for connections to be gracefully drained
    /// and components to shut down cleanly during runtime termination
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shutdown_timeout: Option<String>,

    /// Controls when the runtime is considered ready for the `/v1/ready` endpoint.
    #[serde(default, skip_serializing_if = "is_default")]
    pub ready_state: RuntimeReadyState,

    /// Configures log level for the runtime. Can be overridden if flags or environment variables
    /// are set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_level: Option<OutputLevel>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<Query>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<Cpu>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<Metrics>,

    /// Shared object-store location for runtime state (`file://`, `s3://`,
    /// `abfs://`, `abfss://`, `gs://`). Used for SQL results-cache warmup, cluster
    /// source rate control, distributed query state and acceleration snapshots.
    /// Each feature writes under its own folder: `results-cache/`,
    /// `rate-control/`, `cluster/` and `snapshots/`. A
    /// `runtime.scheduler.state_location` overrides it for the scheduler, and a
    /// `snapshots.location` for snapshots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<RuntimeState>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduler: Option<Scheduler>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_rate_control: Option<SourceRateControl>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub functions: Functions,
}

impl Runtime {
    /// The host names the HTTP API answers to: `runtime.allowed_hosts`, or the
    /// deprecated `runtime.mcp.allowed_hosts` when only it is set.
    #[must_use]
    pub fn effective_allowed_hosts(&self) -> Option<&[String]> {
        self.allowed_hosts.as_deref().or_else(|| {
            self.mcp
                .as_ref()
                .and_then(|mcp| mcp.allowed_hosts.as_deref())
        })
    }

    /// Scheduler tuning config. When only `runtime.state` is set, the scheduler
    /// runs with default tuning. [`Self::scheduler_state`] gives where the
    /// scheduler keeps its state.
    #[must_use]
    pub fn resolved_scheduler(&self) -> Option<Scheduler> {
        match (&self.scheduler, &self.state) {
            (Some(scheduler), _) => Some(scheduler.clone()),
            (None, Some(_)) => Some(Scheduler::default()),
            (None, None) => None,
        }
    }

    /// Where the scheduler keeps cluster state: `runtime.scheduler.state_location`
    /// when set, else `runtime.state`. `runtime.scheduler.params`, when set,
    /// apply to either location.
    #[must_use]
    pub fn scheduler_state(&self) -> Option<StateLocation> {
        let scheduler = self.scheduler.as_ref();
        let params = scheduler.and_then(|scheduler| scheduler.params.as_ref());
        if let Some(location) = scheduler.and_then(|scheduler| scheduler.state_location.as_ref()) {
            return Some(StateLocation {
                location: location.clone(),
                params: params.cloned(),
                source: StateSource::FeatureSetting,
            });
        }
        self.state.as_ref().map(|state| StateLocation {
            location: state.location.clone(),
            params: params.or(state.params.as_ref()).cloned(),
            source: StateSource::RuntimeState,
        })
    }

    pub fn shutdown_timeout(&self) -> Result<Option<Duration>, Box<dyn Error + Send + Sync>> {
        if let Some(timeout_str) = &self.shutdown_timeout {
            let duration = duration_parse::parse_duration(timeout_str)
                .map_err(|e| format!("Failed to parse 'shutdown_timeout': {e}"))?;

            if duration.is_zero() {
                return Err("'shutdown_timeout' must be a positive duration greater than 0".into());
            }

            Ok(Some(duration))
        } else {
            Ok(None)
        }
    }
}

/// Controls when the runtime readiness probe reports the runtime as ready.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Default)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RuntimeReadyState {
    /// Runtime becomes ready after all registered components have reached `Ready` at least once.
    #[default]
    OnLoad,
    /// Runtime becomes ready once all components have been registered/initialized at least once,
    /// regardless of whether they are currently `Ready`, `Error`, or `Disabled`,
    /// as long as none is `ShuttingDown`.
    OnRegistration,
}

/// Turns adaptive tuning on or off for the whole runtime.
///
/// `disabled` (the default) derives Cayenne's knobs statically from the host and, where
/// available, the inferred schema. `enabled` additionally runs Cayenne's closed-loop
/// controller, which moves them within the statically derived bounds. The
/// `runtime.params.target_*` setpoints steer the controller and never turn it on.
///
/// Only the exact values `enabled` and `disabled` are accepted, matching the published
/// schema. Anything else, including a different case or surrounding whitespace, fails the
/// Spicepod load.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum AdaptiveTuning {
    /// Derive the knobs statically. No closed loop.
    #[default]
    Disabled,
    /// Run the closed-loop controller (preview).
    Enabled,
}

impl AdaptiveTuning {
    /// Resolve a raw value. Only `enabled` and `disabled` are valid.
    ///
    /// # Errors
    ///
    /// Returns a user-facing error naming the invalid value as written.
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw {
            "enabled" => Ok(Self::Enabled),
            "disabled" => Ok(Self::Disabled),
            _ => Err(invalid_tuning_message(raw)),
        }
    }

    #[must_use]
    pub fn is_enabled(self) -> bool {
        self == Self::Enabled
    }
}

// Not derived, so an invalid value reports the documented message rather than serde's
// generic unknown-variant or type text. A scalar that is not a string (`true`, `1`) is
// reported as written; `true`/`false` are deliberately not accepted as aliases.
impl<'de> Deserialize<'de> for AdaptiveTuning {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct AdaptiveTuningVisitor;

        impl serde::de::Visitor<'_> for AdaptiveTuningVisitor {
            type Value = AdaptiveTuning;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("`enabled` or `disabled`")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                AdaptiveTuning::parse(value).map_err(E::custom)
            }

            fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
                self.visit_str(&value.to_string())
            }

            fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
                self.visit_str(&value.to_string())
            }

            fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
                self.visit_str(&value.to_string())
            }

            fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
                self.visit_str(&value.to_string())
            }
        }

        deserializer.deserialize_any(AdaptiveTuningVisitor)
    }
}

/// Whether to prevent the runtime from keeping request content after a response ends.
///
/// `disabled` (the default) keeps what task history, traces, logs and caches are
/// configured to keep. `enabled` keeps no prompts, completions, embedding inputs, tool
/// arguments or results, search queries, or SQL text: task history and traces keep
/// metadata only, logs stop at INFO, the search and embeddings caches are off, and
/// a setting that would keep content fails the Spicepod load.
///
/// Only the exact values `disabled` and `enabled` are accepted.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ZeroDataRetention {
    #[default]
    Disabled,
    Enabled,
}

impl ZeroDataRetention {
    /// Resolve a raw value. Only `disabled` and `enabled` are valid.
    ///
    /// # Errors
    ///
    /// Returns a user-facing error naming the invalid value as written.
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw {
            "disabled" => Ok(Self::Disabled),
            "enabled" => Ok(Self::Enabled),
            _ => Err(format!(
                "Invalid `runtime.zero_data_retention` value '{raw}': expected `disabled` or `enabled`."
            )),
        }
    }

    #[must_use]
    pub fn is_enabled(self) -> bool {
        self == Self::Enabled
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Enabled => "enabled",
        }
    }
}

impl std::fmt::Display for ZeroDataRetention {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ZeroDataRetention {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ZeroDataRetentionVisitor;

        impl serde::de::Visitor<'_> for ZeroDataRetentionVisitor {
            type Value = ZeroDataRetention;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("`disabled` or `enabled`")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                ZeroDataRetention::parse(value).map_err(E::custom)
            }

            fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
                self.visit_str(&value.to_string())
            }

            fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
                self.visit_str(&value.to_string())
            }

            fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
                self.visit_str(&value.to_string())
            }

            fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
                self.visit_str(&value.to_string())
            }
        }

        deserializer.deserialize_any(ZeroDataRetentionVisitor)
    }
}

/// The error for a setting that would keep request content under `runtime.zero_data_retention: enabled`.
#[must_use]
pub fn zero_data_retention_conflict(setting: &str, value: &str, fix: &str) -> String {
    format!(
        "runtime.zero_data_retention is enabled, which does not allow {setting}: {value}. {fix}"
    )
}

/// Turn on what `runtime.zero_data_retention: enabled` requires, and refuse what it does not allow.
///
/// `captured_context: truncated` cannot be told apart from the default, so it becomes
/// `redacted`; `full` fails. The search and embeddings caches are keyed by request text,
/// so they are turned off, and enabling one explicitly fails.
fn apply_zero_data_retention(
    task_history: &mut TaskHistory,
    caching: &mut crate::component::caching::Caching,
    explicitly_enabled_caches: &[&str],
) -> Result<(), String> {
    if task_history.captured_output.as_ref() == "truncated" {
        return Err(zero_data_retention_conflict(
            "runtime.task_history.captured_output",
            "truncated",
            "Remove captured_output, or set it to none.",
        ));
    }
    match task_history.captured_context.as_ref() {
        "full" => {
            return Err(zero_data_retention_conflict(
                "runtime.task_history.captured_context",
                "full",
                "Remove captured_context, or set it to redacted.",
            ));
        }
        "truncated" => task_history.captured_context = "redacted".into(),
        _ => {}
    }
    if let Ok(plan) = task_history.get_captured_plan()
        && plan != TaskHistoryCapturedPlan::None
    {
        let value = task_history.captured_plan.as_deref().unwrap_or_default();
        return Err(zero_data_retention_conflict(
            "runtime.task_history.captured_plan",
            value,
            "Remove captured_plan, or set it to none.",
        ));
    }
    if let Some(cache) = explicitly_enabled_caches.first() {
        return Err(zero_data_retention_conflict(
            &format!("runtime.caching.{cache}.enabled"),
            "true",
            &format!("Remove runtime.caching.{cache}, or set enabled to false."),
        ));
    }
    let off = crate::component::caching::CacheConfig {
        enabled: false,
        ..crate::component::caching::CacheConfig::default()
    };
    caching.search_results = Some(off.clone());
    caching.embeddings = Some(off);
    Ok(())
}

/// Controls registration and execution surfaces for Spicepod user-defined functions.
///
/// Defaults to disabled. Operators must explicitly set
/// `runtime.functions.enabled: true` before the runtime registers top-level
/// `functions:` entries or exposes `tools:` entries as SQL functions via
/// `as_sql: true`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct Functions {
    #[serde(default)]
    pub enabled: bool,
}

impl Functions {
    #[must_use]
    pub fn enabled() -> Self {
        Self { enabled: true }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct TlsConfig {
    /// If set, the runtime will configure all endpoints to use TLS
    pub enabled: bool,

    /// A filesystem path to a file containing the PEM encoded certificate
    pub certificate_file: Option<String>,

    /// A PEM encoded certificate
    pub certificate: Option<String>,

    /// A filesystem path to a file containing the PEM encoded private key
    pub key_file: Option<String>,

    /// A PEM encoded private key
    pub key: Option<String>,

    /// Filesystem path to a PEM-encoded CA bundle used to verify client
    /// certificates when `client_auth_mode` is `request` or `required`.
    /// Eligible for hot-reload via the same watcher that picks up server
    /// cert / key rotations.
    pub client_auth_ca_file: Option<String>,

    /// Inline PEM (or `${ secrets:... }`) form of the client CA bundle.
    /// Mutually exclusive with `client_auth_ca_file`. Inline material is
    /// not hot-reloaded.
    pub client_auth_ca: Option<String>,

    /// How the runtime treats client certificates on the public TLS
    /// endpoints. Defaults to `none`, which preserves today's behavior
    /// (the server does not request a client cert during the TLS
    /// handshake). See [`ClientAuthMode`] for the full mode table.
    pub client_auth_mode: Option<ClientAuthMode>,
}

/// How the runtime treats client certificates on the public TLS
/// endpoints (HTTP, Flight, Metrics).
///
/// `None` is the out-of-the-box default and disables client-cert
/// authentication entirely — the server runs `with_no_client_auth()`
/// at the rustls layer and does not send a `CertificateRequest`. A
/// non-conforming client that nonetheless presents a cert is rejected
/// by rustls as a protocol violation.
///
/// `Request` opts in to *optional* mTLS: the server sends
/// `CertificateRequest` and accepts both no-cert and cert-bearing
/// handshakes. Presented certs must be signed by
/// `client_auth_ca` / `client_auth_ca_file` (an invalid cert is still
/// rejected at the handshake). When a cert is presented it is
/// promoted to the request's auth principal under
/// `IdentitySource::Channel`; when absent the request runs as the
/// anonymous principal. Useful for migration windows and for
/// audit-only deployments where every cert seen should be recorded
/// but not enforced.
///
/// `Required` enables strict mTLS: the server demands a valid client cert
/// (verified against `client_auth_ca` / `client_auth_ca_file`) for every
/// connection on the Flight listener; on the HTTP and metrics listeners the
/// TLS handshake admits no-cert connections so Kubernetes liveness and
/// readiness probes (`/health`, `/v1/ready`, and `/health` on the metrics
/// port) work without a client cert, and every other request whose
/// connection has no verified client cert, `/metrics` included, is
/// answered 401.
///
/// Whether a presented cert *also* becomes the request's auth
/// principal is determined separately by whether `runtime.auth` is
/// configured — see the `IdentitySource` enum at the binary
/// entrypoint. Briefly:
///
/// - `client_auth_mode: required` and no `runtime.auth`
///   → mTLS-as-identity (the cert is the principal).
/// - `client_auth_mode: required` plus `runtime.auth`
///   → mTLS-as-channel (the cert protects the channel; the
///   API key / OIDC token is the principal).
#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub enum ClientAuthMode {
    #[default]
    None,
    Request,
    Required,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct TracingConfig {
    pub zipkin_enabled: bool,
    pub zipkin_endpoint: Option<String>,
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum UserAgentCollection {
    #[default]
    Full,
    Disabled,
}

/// Default push interval for OTEL metrics (60 seconds)
fn default_otel_push_interval() -> String {
    "60s".to_string()
}

/// A kind of telemetry the OTEL exporter sends, in OpenTelemetry's own terms.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub enum OtelSignal {
    /// The runtime's metrics, pushed every `push_interval`.
    Metrics,
    /// The runtime's log records, as printed to stdout.
    Logs,
}

/// Metrics only: what `otel_exporter` sent before it could send anything else,
/// so an existing Spicepod keeps sending exactly that.
fn default_otel_signals() -> Vec<OtelSignal> {
    vec![OtelSignal::Metrics]
}

/// Aggregation temporality preference for the OTEL metrics push exporter.
///
/// Controls how counter and histogram values are encoded on the wire:
///
/// - **`Delta`** (default): each export contains the change since the previous
///   export. Required by Datadog's OTLP intake and recommended by AWS
///   `CloudWatch`, New Relic, and most push-based `SaaS` backends. Aligns with the
///   `OpenTelemetry` guidance for push exporters.
/// - **`Cumulative`**: each export carries the running total since process
///   start. Use this for `OTel` collectors that downstream into Prometheus or
///   other pull-based / cumulative-native backends.
/// - **`LowMemory`**: synchronous counters and histograms use delta; observable
///   counters, up-down counters, and gauges use cumulative. Delta lets the SDK
///   drop per-series state after each export, which reduces memory for
///   high-cardinality counters and histograms.
///
/// This setting only affects the OTLP push exporter; the runtime's Prometheus
/// scrape endpoint always exposes cumulative metrics regardless of this value.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub enum OtelTemporality {
    /// Delta temporality. Default — required by Datadog and recommended for
    /// push-based backends.
    #[default]
    Delta,
    /// Cumulative temporality. Use for `OTel` collectors that downstream into
    /// Prometheus or other cumulative-native backends.
    Cumulative,
    /// Synchronous counters and histograms use delta; observable counters,
    /// up-down counters, and gauges use cumulative.
    LowMemory,
}

/// Configuration for pushing metrics and logs to an OpenTelemetry collector.
///
/// The protocol is inferred from the endpoint:
/// - **HTTP**: When endpoint has `http://` or `https://` scheme, or contains `/v1/metrics`
/// - **gRPC**: When endpoint is just a hostname and optional port (defaults to 4317)
///
/// Without `endpoint`, the standard `OTEL_EXPORTER_OTLP_*` environment
/// variables supply the address and protocol.
///
/// `signals` chooses what is sent, and defaults to metrics only.
///
/// # Examples
///
/// gRPC (hostname only, port defaults to 4317):
/// ```yaml
/// otel_exporter:
///   enabled: true
///   endpoint: "otel-collector"
/// ```
///
/// With metric whitelist:
/// ```yaml
/// otel_exporter:
///   enabled: true
///   endpoint: "otel-collector:4317"
///   metrics:
///     - requests_total
///     - request_duration_seconds
/// ```
///
/// HTTP:
/// ```yaml
/// otel_exporter:
///   enabled: true
///   endpoint: "http://localhost:4318/v1/metrics"
/// ```
///
/// Metrics and logs:
/// ```yaml
/// otel_exporter:
///   endpoint: "otel-collector:4317"
///   signals: [metrics, logs]
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct OtelExporterConfig {
    /// Whether the OTEL exporter is enabled
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// The endpoint of the OTEL collector.
    ///
    /// For gRPC: use hostname with optional port (e.g., `otel-collector` or `localhost:4317`)
    /// For HTTP: use full URL (e.g., `http://localhost:4318/v1/metrics`)
    ///
    /// When omitted, the address comes from `OTEL_EXPORTER_OTLP_{SIGNAL}_ENDPOINT`,
    /// then `OTEL_EXPORTER_OTLP_ENDPOINT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// How often to push metrics to the collector (e.g., "30s", "1m", "5m")
    #[serde(default = "default_otel_push_interval")]
    pub push_interval: String,

    /// Optional whitelist of metric names to export.
    /// If not specified or empty, all metrics are exported.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metrics: Vec<String>,

    /// Optional headers to send with each export request.
    /// For HTTP: sent as HTTP headers. For gRPC: sent as metadata entries
    /// (keys must be lowercase ASCII, e.g. use `authorization` not `Authorization`).
    /// Values support secret replacement syntax (e.g., `${secrets:api_key}`).
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub headers: HashMap<String, String>,

    /// Aggregation temporality preference for exported metrics.
    ///
    /// Defaults to `delta`, which is required by Datadog and recommended for
    /// most push-based OTLP backends (`CloudWatch`, New Relic, etc.). Set to
    /// `cumulative` when forwarding to an `OTel` collector that feeds Prometheus
    /// or another cumulative-native backend. See [`OtelTemporality`] for
    /// details.
    #[serde(default)]
    pub temporality: OtelTemporality,

    /// What the exporter sends to `endpoint`: `metrics`, `logs`, or both.
    ///
    /// Defaults to `[metrics]`. `endpoint` and `headers` apply to every signal;
    /// `push_interval`, `temporality`, and `metrics` apply to metrics only.
    #[serde(default = "default_otel_signals")]
    pub signals: Vec<OtelSignal>,
}

impl OtelExporterConfig {
    /// Whether this exporter sends `signal`.
    #[must_use]
    pub fn exports(&self, signal: OtelSignal) -> bool {
        self.signals.contains(&signal)
    }

    /// Rejects a configuration the exporter cannot act on.
    ///
    /// # Errors
    ///
    /// Returns an error, worded for the Spicepod author, when `signals` is empty.
    pub fn validate(&self) -> Result<(), String> {
        if self.signals.is_empty() {
            return Err(format!(
                "runtime.telemetry.otel_exporter.signals is empty, so the exporter has nothing to send. List 'metrics', 'logs', or both, or remove 'otel_exporter'. See: {OTEL_EXPORTER_DOCS_URL}"
            ));
        }
        Ok(())
    }

    /// Parses the push interval string into a Duration
    ///
    /// # Errors
    ///
    /// Returns an error if the duration cannot be parsed
    pub fn push_interval_duration(
        &self,
    ) -> Result<std::time::Duration, Box<dyn Error + Send + Sync>> {
        let duration = duration_parse::parse_duration(&self.push_interval).map_err(|e| {
            format!(
                "Failed to parse 'push_interval' value '{}': {e}",
                self.push_interval
            )
        })?;

        if duration.is_zero() {
            return Err("'push_interval' must be a positive duration greater than 0".into());
        }

        Ok(duration)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct TelemetryConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub user_agent_collection: UserAgentCollection,
    /// Custom key/value attributes attached to telemetry metrics emitted by
    /// spiced. Applied as OpenTelemetry resource attributes on the runtime's
    /// `MeterProvider`, so they appear as dimensions on every metric exported
    /// via the Prometheus scrape endpoint, the cluster on-demand OTLP reader,
    /// and the `otel_exporter` push exporter, and as labels on anonymous
    /// usage telemetry. The log records `otel_exporter` sends carry the same
    /// resource. Does not affect tracing spans.
    /// Example: `{ environment: prod, region: us-west-2, team: data-platform }`.
    #[serde(default)]
    pub properties: HashMap<String, String>,
    /// Optional prefix prepended to every exported metric name.
    ///
    /// Useful for namespacing Spice metrics in shared backends (e.g. Datadog,
    /// Grafana Cloud) so they don't collide with metrics from other services.
    /// For example, with `metric_prefix: "spiceai."` the runtime metric
    /// `query_duration_ms` is exported as `spiceai.query_duration_ms`.
    ///
    /// The prefix is applied via an `OpenTelemetry` `View` on the runtime's
    /// `MeterProvider`, so it affects every metric reader attached to that
    /// provider — the Prometheus scrape endpoint (`--metrics`), the cluster
    /// on-demand OTLP reader, and the `otel_exporter` push reader.
    /// `OpenTelemetry` 0.31's SDK does not support per-reader name transforms,
    /// so this knob is intentionally placed at the telemetry level rather
    /// than under any single exporter.
    ///
    /// Validated against the `OpenTelemetry` instrument name syntax so prefixed
    /// names stay valid for OTLP backends and remain sanitizable to Prometheus
    /// legacy names (`[a-zA-Z_:][a-zA-Z0-9_:]*`). Must start with an ASCII
    /// letter, contain only ASCII letters, digits, `_`, `.`, `-`, or `/`, and
    /// be at most [`METRIC_PREFIX_MAX_LEN`] characters (128; ≥127 characters of
    /// headroom remain under the 255-char `OpenTelemetry` instrument name
    /// limit for the base metric name). A trailing `.` or `_` is recommended
    /// (e.g. `spiceai.`).
    /// See: <https://spiceai.org/docs/reference/spicepod/runtime#runtimetelemetrymetric_prefix>
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_prefix: Option<String>,
    /// Optional configuration for pushing metrics to an OpenTelemetry collector
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub otel_exporter: Option<OtelExporterConfig>,
}

/// Maximum length for `runtime.telemetry.metric_prefix`.
///
/// Cap at a round power of two so namespaces stay short. Prefixed names must
/// still fit the `OpenTelemetry` 255-character instrument name limit
/// (`prefix` + base metric name ≤ 255), so 128 leaves ≥127 characters of
/// headroom for the base name.
pub const METRIC_PREFIX_MAX_LEN: usize = 128;

/// Non-alphanumeric characters allowed in `OpenTelemetry` instrument names
/// (and therefore in `metric_prefix`). Matches the `OTel` Metrics API ABNF and
/// the Rust SDK's `INSTRUMENT_NAME_ALLOWED_NON_ALPHANUMERIC_CHARS`.
const METRIC_PREFIX_ALLOWED_NON_ALPHANUMERIC: [char; 4] = ['_', '.', '-', '/'];

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            user_agent_collection: UserAgentCollection::default(),
            properties: HashMap::new(),
            metric_prefix: None,
            otel_exporter: None,
        }
    }
}

/// Docs page for the `runtime.params` keys, linked from tuning diagnostics.
pub const RUNTIME_PARAMS_DOCS_URL: &str = "https://spiceai.org/docs/reference/spicepod/runtime";

/// Docs section for `runtime.telemetry.otel_exporter`, linked from its errors.
pub const OTEL_EXPORTER_DOCS_URL: &str =
    "https://spiceai.org/docs/reference/spicepod/runtime#runtimetelemetryotel_exporter";

/// The runtime-wide targets the adaptive controller steers toward, under `runtime.params`.
/// They steer the closed loop and never turn it on.
pub const TUNING_TARGET_PARAMS: &[&str] = &[
    "target_replication_lag",
    "target_freshness",
    "target_query_latency",
    "target_convergence_window",
    "target_qph",
];

/// Whether `runtime.params` sets any of [`TUNING_TARGET_PARAMS`].
#[must_use]
pub fn tuning_targets_set<S: std::hash::BuildHasher>(params: &HashMap<String, String, S>) -> bool {
    TUNING_TARGET_PARAMS
        .iter()
        .any(|key| params.contains_key(*key))
}

/// Dataset acceleration parameters that moved to `runtime.params` and are no longer read.
///
/// Each is listed in its prefixed and unprefixed spelling, since a user may write either.
pub const RETIRED_DATASET_TUNING_PARAMS: &[&str] = &[
    "cayenne_tuning",
    "tuning",
    "cayenne_goal_replication_lag",
    "goal_replication_lag",
    "cayenne_goal_freshness",
    "goal_freshness",
    "cayenne_goal_query_latency",
    "goal_query_latency",
    "cayenne_goal_convergence_window",
    "goal_convergence_window",
    "cayenne_goal_qph",
    "goal_qph",
];

/// Catalog parameters that moved to `runtime.params` and are no longer read.
pub const RETIRED_CATALOG_TUNING_PARAMS: &[&str] = &[
    "cayenne_tuning",
    "tuning",
    "cayenne_goal_replication_lag",
    "goal_replication_lag",
    "cayenne_goal_freshness",
    "goal_freshness",
    "cayenne_goal_query_latency",
    "goal_query_latency",
    "cayenne_goal_convergence_window",
    "goal_convergence_window",
    "cayenne_goal_qph",
    "goal_qph",
];

/// `runtime.params` keys renamed without the `cayenne_` prefix, as `(old, new)`. The old
/// names are no longer read.
pub const RENAMED_RUNTIME_TUNING_PARAMS: &[(&str, &str)] = &[
    ("cayenne_goal_replication_lag", "target_replication_lag"),
    ("cayenne_goal_freshness", "target_freshness"),
    ("cayenne_goal_query_latency", "target_query_latency"),
    (
        "cayenne_goal_convergence_window",
        "target_convergence_window",
    ),
    ("cayenne_goal_qph", "target_qph"),
];

/// One warning for each of `retired` that `params` still sets on a dataset or catalog.
///
/// `kind` is `"dataset"` or `"catalog"` and `name` the component's name. The result is
/// ordered as `retired` is, so the log is stable.
#[must_use]
pub fn retired_tuning_param_warnings<S: std::hash::BuildHasher>(
    kind: &str,
    name: &str,
    params: &HashMap<String, String, S>,
    retired: &[&str],
) -> Vec<String> {
    retired
        .iter()
        .filter(|key| params.contains_key(**key))
        .map(|key| {
            let bare = key.strip_prefix("cayenne_").unwrap_or(key);
            let replacement = if bare == "tuning" {
                "runtime.adaptive_tuning".to_string()
            } else if let Some(target) = bare.strip_prefix("goal_") {
                format!("runtime.params.target_{target}")
            } else {
                format!("runtime.params.{bare}")
            };
            let mut subject = kind.to_string();
            if let Some(first) = subject.get_mut(..1) {
                first.make_ascii_uppercase();
            }
            format!(
                "{subject} '{name}' sets `{key}`, which is no longer a {kind} parameter, so it has no effect. Set `{replacement}` instead. See: {RUNTIME_PARAMS_DOCS_URL}"
            )
        })
        .collect()
}

/// The warning for a `runtime.params` key that was renamed to `new_name`.
#[must_use]
pub fn renamed_runtime_param_warning(old_name: &str, new_name: &str) -> String {
    format!(
        "`runtime.params.{old_name}` has been renamed, so it has no effect. Set `runtime.params.{new_name}` instead. See: {RUNTIME_PARAMS_DOCS_URL}"
    )
}

/// The error for an unrecognized `runtime.adaptive_tuning` value.
#[must_use]
pub fn invalid_tuning_message(value: &str) -> String {
    format!(
        "Invalid `runtime.adaptive_tuning` value '{value}': expected `enabled` or `disabled`. See: {RUNTIME_PARAMS_DOCS_URL}"
    )
}

/// Validate `runtime.telemetry.metric_prefix` against OpenTelemetry instrument
/// name syntax so `{prefix}{instrument}` stays a valid metric name for OTLP
/// and maps cleanly through Prometheus name sanitization.
///
/// Non-empty prefixes must (mirroring the `OTel` Metrics API / SDK):
/// - start with an ASCII alphabetic character
/// - contain only ASCII alphanumeric characters, `_`, `.`, `-`, or `/`
/// - have length ≤ [`METRIC_PREFIX_MAX_LEN`] (128; leaves ≥127 characters of
///   headroom under the 255-char `OTel` instrument name limit for the base
///   metric name)
///
/// # Errors
///
/// Returns a user-facing error describing the violation and how to fix it.
pub fn validate_metric_prefix(prefix: &str) -> Result<(), String> {
    if prefix.is_empty() {
        return Ok(());
    }

    // Check character validity before length so non-ASCII input reports the
    // actionable "invalid character" error instead of a misleading length error
    // (UTF-8 byte length can exceed the limit even when char count does not).
    if !prefix
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic())
    {
        return Err(format!(
            "Invalid 'runtime.telemetry.metric_prefix' value {prefix:?}: must start with an ASCII letter (A-Z or a-z). Example: 'spiceai.'. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimetelemetrymetric_prefix"
        ));
    }

    if let Some(invalid) = prefix
        .chars()
        .find(|c| !c.is_ascii_alphanumeric() && !METRIC_PREFIX_ALLOWED_NON_ALPHANUMERIC.contains(c))
    {
        return Err(format!(
            "Invalid 'runtime.telemetry.metric_prefix' value {prefix:?}: contains invalid character {invalid:?}. Allowed characters are ASCII letters, digits, '_', '.', '-', and '/'. Example: 'spiceai.'. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimetelemetrymetric_prefix"
        ));
    }

    // Character count (not UTF-8 bytes) matches the OpenTelemetry ABNF limit.
    let char_len = prefix.chars().count();
    if char_len > METRIC_PREFIX_MAX_LEN {
        return Err(format!(
            "Invalid 'runtime.telemetry.metric_prefix' value {prefix:?}: length {char_len} exceeds the maximum of {METRIC_PREFIX_MAX_LEN} characters. Shorten the prefix so prefixed metric names stay within the OpenTelemetry 255-character instrument name limit. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimetelemetrymetric_prefix"
        ));
    }

    Ok(())
}

/// Configuration for the MCP (Model Context Protocol) HTTP endpoint (`POST /v1/mcp`).
///
/// Spice is dual-era: it serves the [`2026-07-28`](https://modelcontextprotocol.io/specification/2026-07-28/)
/// revision (stateless `server/discover`, per-request `_meta`, Streamable HTTP
/// `MCP-Protocol-Version` / `Mcp-Method` / `Mcp-Name` headers) and still
/// answers legacy `initialize` so existing Cursor/Claude clients keep working.
/// Unsupported versions return JSON-RPC `-32022` listing the versions this
/// runtime supports.
///
/// Browser `Origin` validation is not a field here: it uses
/// [`CorsConfig::mcp_allowed_origins`]. `"*"` (the CORS default) and an
/// empty list expand to localhost defaults so the rmcp list is never empty
/// (empty accepts every `Origin`). A concrete list rejects a mismatched
/// `Origin` with `HTTP` 403. Requests with no `Origin` still pass.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct McpConfig {
    /// Deprecated: use `runtime.allowed_hosts`, which applies to the whole HTTP
    /// API, `/v1/mcp` included. When `runtime.allowed_hosts` is not set, this
    /// list is used in its place; setting both is a configuration error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_hosts: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct Flight {
    pub max_message_size: Option<String>,

    /// Controls how `DataFusion` execution batch size is selected for Flight `DoGet` result streams.
    /// Defaults to adaptive sizing capped at 131072 rows per batch.
    #[serde(default, skip_serializing_if = "is_default")]
    pub batch_size: FlightBatchSize,

    /// Arrow IPC compression to use for Flight `DoGet` result batches.
    /// Defaults to `none` for broad client compatibility.
    #[serde(default, skip_serializing_if = "is_default")]
    pub ipc_compression: FlightIpcCompression,

    /// Whether to enable rate limiting on Flight `DoPut` (write) requests.
    /// Defaults to `true`. Set to `false` to disable write rate limiting for bulk ingest workloads.
    #[serde(default = "default_true")]
    pub do_put_rate_limit_enabled: bool,
}

impl Default for Flight {
    fn default() -> Self {
        Self {
            max_message_size: None,
            batch_size: FlightBatchSize::default(),
            ipc_compression: FlightIpcCompression::default(),
            do_put_rate_limit_enabled: true,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
#[serde(rename_all = "snake_case", tag = "mode")]
pub enum FlightBatchSize {
    /// Use the session's configured `DataFusion` execution batch size.
    Default,
    /// Increase the batch size for large estimated Flight result sets, capped by `max`.
    Adaptive { max: usize },
}

impl Default for FlightBatchSize {
    fn default() -> Self {
        Self::Adaptive {
            max: DEFAULT_FLIGHT_ADAPTIVE_BATCH_SIZE_MAX,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum FlightIpcCompression {
    #[default]
    None,
    Lz4Frame,
    Zstd,
}

impl Flight {
    pub fn max_message_size_bytes(&self) -> Result<Option<usize>, Box<dyn Error + Send + Sync>> {
        if let Some(size_str) = &self.max_message_size {
            let size_in_bytes = usize::try_from(
                byte_unit::Byte::parse_str(size_str, true)
                    .map_err(|e| {
                        format!("Failed to parse 'max_message_size' value '{size_str}': {e}")
                    })?
                    .as_u64(),
            )
            .unwrap_or_default();
            Ok(Some(size_in_bytes))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct TaskHistory {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_none")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub captured_output: Arc<str>,
    #[serde(default = "default_truncated")]
    #[cfg_attr(feature = "schemars", schemars(with = "TaskHistoryCapturedContext"))]
    pub captured_context: Arc<str>,
    #[serde(default = "default_retention_period")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub retention_period: Arc<str>,
    #[serde(default = "default_retention_check_interval")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub retention_check_interval: Arc<str>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub min_sql_duration: Option<Arc<str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub captured_plan: Option<Arc<str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub min_plan_duration: Option<Arc<str>>,
}

fn default_none() -> Arc<str> {
    "none".into()
}

fn default_truncated() -> Arc<str> {
    "truncated".into()
}

fn default_retention_period() -> Arc<str> {
    "8h".into()
}

fn default_retention_check_interval() -> Arc<str> {
    "15m".into()
}

impl Default for TaskHistory {
    fn default() -> Self {
        Self {
            enabled: true,
            captured_output: default_none(),
            captured_context: default_truncated(),
            retention_period: default_retention_period(),
            retention_check_interval: default_retention_check_interval(),
            min_sql_duration: None,
            captured_plan: None,
            min_plan_duration: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub enum TaskHistoryCapturedOutput {
    #[default]
    None,
    Truncated,
}

#[derive(Debug, Clone, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[cfg_attr(feature = "schemars", serde(rename_all = "snake_case"))]
pub enum TaskHistoryCapturedContext {
    Redacted,
    #[default]
    Truncated,
    Full,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub enum TaskHistoryCapturedPlan {
    #[default]
    None,
    Explain,
    ExplainAnalyze,
}

impl TaskHistory {
    pub fn get_captured_output(
        &self,
    ) -> Result<TaskHistoryCapturedOutput, Box<dyn Error + Send + Sync>> {
        if self.captured_output == "none".into() {
            return Ok(TaskHistoryCapturedOutput::None);
        } else if self.captured_output == "truncated".into() {
            return Ok(TaskHistoryCapturedOutput::Truncated);
        }

        Err(format!(
            "Expected \"none\" or \"truncated\" for \"captured_output\", but got: \"{}\"",
            self.captured_output
        )
        .into())
    }

    pub fn get_captured_context(
        &self,
    ) -> Result<TaskHistoryCapturedContext, Box<dyn Error + Send + Sync>> {
        match self.captured_context.as_ref() {
            "redacted" => Ok(TaskHistoryCapturedContext::Redacted),
            "truncated" => Ok(TaskHistoryCapturedContext::Truncated),
            "full" => Ok(TaskHistoryCapturedContext::Full),
            _ => Err(format!(
                "Expected \"redacted\", \"truncated\", or \"full\" for \"captured_context\", but got: \"{}\"",
                self.captured_context
            )
            .into()),
        }
    }

    pub fn get_captured_plan(
        &self,
    ) -> Result<TaskHistoryCapturedPlan, Box<dyn Error + Send + Sync>> {
        let Some(captured_plan) = &self.captured_plan else {
            return Ok(TaskHistoryCapturedPlan::None);
        };

        match captured_plan.to_lowercase().as_str() {
            "none" => Ok(TaskHistoryCapturedPlan::None),
            "explain" => Ok(TaskHistoryCapturedPlan::Explain),
            "explain analyze" => Ok(TaskHistoryCapturedPlan::ExplainAnalyze),
            _ => Err(format!(
                r#"Expected "none", "explain", or "explain analyze" for "captured_plan", but got: "{captured_plan}""#
            )
            .into()),
        }
    }

    fn retention_value_as_secs(
        value: &str,
        field: &str,
    ) -> Result<u64, Box<dyn Error + Send + Sync>> {
        let duration = duration_parse::parse_duration(value).map_err(|e| e.to_string())?;

        if duration.as_secs() < TASK_HISTORY_RETENTION_MINIMUM {
            return Err(format!(
                r#"Task history retention {field} must be at least {TASK_HISTORY_RETENTION_MINIMUM} seconds. To disable task history, set the property "enabled: false"."#,
            ).into());
        }

        Ok(duration.as_secs())
    }

    pub fn retention_period_as_secs(&self) -> Result<u64, Box<dyn Error + Send + Sync>> {
        Self::retention_value_as_secs(&self.retention_period, "period")
    }

    pub fn retention_check_interval_as_secs(&self) -> Result<u64, Box<dyn Error + Send + Sync>> {
        Self::retention_value_as_secs(&self.retention_check_interval, "check interval")
    }

    /// Parses the `min_sql_duration` field into milliseconds as f64. Returns `Ok(None)` if not set.
    ///
    /// # Errors
    ///
    /// Returns an error if the duration string cannot be parsed.
    pub fn min_sql_duration_as_millis(&self) -> Result<Option<f64>, Box<dyn Error + Send + Sync>> {
        let Some(min_sql_duration) = &self.min_sql_duration else {
            return Ok(None);
        };

        let duration =
            duration_parse::parse_duration(min_sql_duration.as_ref()).map_err(|e| e.to_string())?;

        Ok(Some(duration.as_secs_f64() * 1000.0))
    }

    /// Parses the `min_plan_duration` field into milliseconds as f64. Returns `Ok(None)` if not set.
    ///
    /// # Errors
    ///
    /// Returns an error if the duration string cannot be parsed.
    pub fn min_plan_duration_as_millis(&self) -> Result<Option<f64>, Box<dyn Error + Send + Sync>> {
        let Some(min_plan_duration) = &self.min_plan_duration else {
            return Ok(None);
        };

        let duration = duration_parse::parse_duration(min_plan_duration.as_ref())
            .map_err(|e| e.to_string())?;

        Ok(Some(duration.as_secs_f64() * 1000.0))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Auth {
    #[serde(alias = "api-key")]
    pub api_key: Option<ApiKeyAuth>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ApiKeyAuth {
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub keys: Vec<ApiKey>,
}

/// API key for authentication. Keys can be read-only or read-write.
/// The key value is redacted in Debug output to prevent credential leakage.
///
/// All comparisons (both `ApiKey` to `ApiKey` and `ApiKey` to `&str`) use
/// constant-time comparison via the `subtle` crate to prevent timing attacks.
///
/// YAML/JSON configuration accepts a string. Optional `:ro` (default) or `:rw`
/// suffix selects capability (for example `sk_live:rw`).
#[derive(Clone)]
pub enum ApiKey {
    ReadOnly { key: String },
    ReadWrite { key: String },
}

/// Aligns the generated Spicepod JSON Schema with [`Deserialize`] / [`Serialize`],
/// which accept and emit API keys as strings (not externally-tagged enum objects).
#[cfg(feature = "schemars")]
impl JsonSchema for ApiKey {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ApiKey".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::ApiKey").into()
    }

    fn json_schema(_generator: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "description": "API key for authentication. Keys can be read-only or read-write.
The key value is redacted in Debug output to prevent credential leakage.

Pass the key as a string. Optional `:ro` (default) or `:rw` suffix selects capability.

All comparisons (both `ApiKey` to `ApiKey` and `ApiKey` to `&str`) use
constant-time comparison via the `subtle` crate to prevent timing attacks.",
        })
    }
}

/// Constant-time comparison for `ApiKey` to `ApiKey`.
/// Both variants must match AND the key values must be equal using constant-time comparison.
impl PartialEq for ApiKey {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (ApiKey::ReadOnly { key: a }, ApiKey::ReadOnly { key: b })
            | (ApiKey::ReadWrite { key: a }, ApiKey::ReadWrite { key: b }) => {
                a.as_bytes().ct_eq(b.as_bytes()).into()
            }
            // Different variants are never equal
            _ => false,
        }
    }
}

impl Eq for ApiKey {}

/// Custom Debug implementation that redacts the key value to prevent
/// credential leakage in logs or error messages.
impl std::fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiKey::ReadOnly { .. } => f
                .debug_struct("ApiKey::ReadOnly")
                .field("key", &"[REDACTED]")
                .finish(),
            ApiKey::ReadWrite { .. } => f
                .debug_struct("ApiKey::ReadWrite")
                .field("key", &"[REDACTED]")
                .finish(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CorsConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Browser origins allowed when [`Self::enabled`] is true. Also the source
    /// for MCP Streamable HTTP `Origin` checks on `/v1/mcp` — see
    /// [`Self::mcp_allowed_origins`].
    #[serde(default = "default_allowed_origins")]
    pub allowed_origins: Vec<String>,
}

fn default_allowed_origins() -> Vec<String> {
    vec!["*".to_string()]
}

/// Localhost origins used when `runtime.cors.allowed_origins` is `"*"` or
/// empty. `"*"` is not a valid RFC 6454 origin; expanding it here keeps the
/// rmcp allow-list non-empty so default spicepods enforce the 2026-07-28
/// Origin check. Entries use rmcp's `:*` suffix so any port on that host
/// matches, including non-default ports such as `http://localhost:5173`,
/// without the portless-origin deprecation warning.
const DEFAULT_MCP_ALLOWED_ORIGINS: &[&str] = &[
    "http://localhost:*",
    "http://127.0.0.1:*",
    "http://[::1]:*",
    "https://localhost:*",
    "https://127.0.0.1:*",
    "https://[::1]:*",
];

impl Default for CorsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            allowed_origins: default_allowed_origins(),
        }
    }
}

/// The `Origin` allow-list for `/v1/mcp`, derived from
/// [`CorsConfig::allowed_origins`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpOrigins<'a> {
    /// `"*"` or an empty list: the localhost defaults, on any port (`:*`).
    LocalhostDefaults,
    /// A concrete list: an `Origin` must match the scheme, host and port of
    /// one entry. An omitted default port (80, 443) equals the explicit one.
    /// Portless user entries are left as written so that exact-port semantics
    /// stay unchanged; they are not rewritten with `:*`.
    Explicit(&'a [String]),
}

impl McpOrigins<'_> {
    /// The allow-list entries. The localhost defaults carry rmcp's `:*`
    /// any-port suffix. User-configured entries are passed through as-is.
    #[must_use]
    pub fn entries(self) -> Vec<String> {
        match self {
            Self::LocalhostDefaults => DEFAULT_MCP_ALLOWED_ORIGINS
                .iter()
                .map(ToString::to_string)
                .collect(),
            Self::Explicit(origins) => origins.to_vec(),
        }
    }
}

impl CorsConfig {
    /// The `/v1/mcp` `Origin` policy.
    ///
    /// `"*"` is not a valid RFC 6454 origin. CORS treats it as allow-all for
    /// browser HTTP, but MCP Streamable HTTP must validate `Origin` (DNS
    /// rebinding). Both `"*"` (the CORS default) and an empty list expand to
    /// localhost defaults so the allow-list is never empty — an empty rmcp
    /// list accepts every `Origin`.
    ///
    /// A concrete list is the 2026-07-28 Streamable HTTP origin policy:
    /// a mismatched `Origin` is 403. Requests with no `Origin` still pass.
    /// User-configured entries are not rewritten with `:*`; a portless
    /// entry keeps exact-port matching in Spice (scheme default port).
    #[must_use]
    pub fn mcp_origins(&self) -> McpOrigins<'_> {
        if self.allowed_origins.iter().any(|origin| origin == "*")
            || self.allowed_origins.is_empty()
        {
            McpOrigins::LocalhostDefaults
        } else {
            McpOrigins::Explicit(&self.allowed_origins)
        }
    }

    /// Origins to install on rmcp Streamable HTTP. See [`Self::mcp_origins`].
    #[must_use]
    pub fn mcp_allowed_origins(&self) -> Vec<String> {
        self.mcp_origins().entries()
    }
}

impl ApiKey {
    #[must_use]
    pub fn parse_str(input: &str) -> Self {
        if let Some((key, kind)) = input.rsplit_once(':') {
            match kind {
                "ro" => ApiKey::ReadOnly {
                    key: key.to_string(),
                },
                "rw" => ApiKey::ReadWrite {
                    key: key.to_string(),
                },
                _ => ApiKey::ReadOnly {
                    key: input.to_string(),
                },
            }
        } else {
            // Default to ReadOnly if no suffix is provided
            ApiKey::ReadOnly {
                key: input.to_string(),
            }
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.as_ref().is_empty()
    }
}

impl<'de> Deserialize<'de> for ApiKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let input = String::deserialize(deserializer)?;

        Ok(ApiKey::parse_str(&input))
    }
}

impl Serialize for ApiKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            ApiKey::ReadOnly { key } => serializer.serialize_str(key),
            ApiKey::ReadWrite { key } => serializer.serialize_str(&format!("{key}:rw")),
        }
    }
}

impl PartialEq<str> for ApiKey {
    /// Compares the API key with another string using constant-time comparison
    /// to prevent timing attacks that could leak key information.
    ///
    /// Uses the `subtle` crate which is specifically designed for cryptographic
    /// constant-time operations and handles edge cases like length differences
    /// correctly without leaking timing information.
    fn eq(&self, other: &str) -> bool {
        match self {
            ApiKey::ReadOnly { key } | ApiKey::ReadWrite { key } => {
                key.as_bytes().ct_eq(other.as_bytes()).into()
            }
        }
    }
}

impl AsRef<str> for ApiKey {
    fn as_ref(&self) -> &str {
        match self {
            ApiKey::ReadOnly { key } | ApiKey::ReadWrite { key } => key.as_str(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum OutputLevel {
    #[default]
    Info,
    Verbose,
    VeryVerbose,
}

/// How many CPUs the runtime should behave as though it has.
///
/// Detection reads a cgroup CPU *quota* and otherwise falls back to the node's
/// core count, so a Kubernetes pod that sets `resources.requests.cpu` without a
/// matching `resources.limits.cpu` is sized for the whole node. This section is
/// the explicit override, in the `GOMAXPROCS` / `-XX:ActiveProcessorCount`
/// idiom: one entitlement that feeds every thread pool, the query fan-out, and
/// accelerator concurrency coherently.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
#[serde(rename_all = "snake_case")]
pub struct Cpu {
    /// The CPU entitlement, as a Kubernetes CPU quantity: `4`, `3.5`, `3500m`.
    /// `auto` (the default) detects it, which on a pod that declares a CPU
    /// request means a bounded multiple of that request. `all` means every
    /// available core regardless of the request — a CPU limit, if one is set, is
    /// still respected, and a value set here still narrows an `all` coming from
    /// `SPICE_CPU_CORES` or `--cpu-cores`. Applied at startup only — the thread pools it sizes
    /// cannot be resized on a spicepod reload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores: Option<CpuQuantity>,
}

/// A CPU quantity, held verbatim so it can be echoed back in an error message.
///
/// Accepts a YAML number (`cores: 4`, `cores: 3.5`) or a string
/// (`cores: 3500m`, `cores: auto`, `cores: all`); it always serializes as a
/// string, so
/// `--set-runtime cpu.cores=…` round-trips through YAML unchanged. Validation
/// lives in `cpu_budget`, which is where the value is used.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(transparent)]
pub struct CpuQuantity(String);

impl CpuQuantity {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for CpuQuantity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for CpuQuantity {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ScalarVisitor;

        impl serde::de::Visitor<'_> for ScalarVisitor {
            type Value = CpuQuantity;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a CPU quantity such as 4, 3.5, 3500m, or auto")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(CpuQuantity(v.to_string()))
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(CpuQuantity(v.to_string()))
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(CpuQuantity(v.to_string()))
            }

            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(CpuQuantity(v.to_string()))
            }
        }

        deserializer.deserialize_any(ScalarVisitor)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub struct Query {
    /// Specifies the runtime memory limit. When configured, will spill to disk
    /// for supported queries larger than memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_limit: Option<String>,

    /// Configures where the runtime will store temporary files needed for operations like
    /// spilling to disk for queries & accelerations that are larger than memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temp_directory: Option<String>,

    /// Specifies the compression codec used when spilling data to disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spill_compression: Option<SpillCompression>,

    /// Maximum disk space that spilled data can use in total, for example
    /// `500GiB`. Defaults to 100 GiB. The runtime never uses more than 80% of
    /// the space available in `temp_directory` at startup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spill_limit: Option<String>,

    /// Overrides `DataFusion`'s local query target partition count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_partitions: Option<usize>,

    /// Bounds the number of query-executing plans that may run concurrently —
    /// ordinary queries, DDL/DML, and `EXECUTE`; lightweight session-state
    /// statements (`PREPARE`/`DEALLOCATE`/`SET`) are not gated. Excess plans wait
    /// (admission control) rather than oversubscribing the shared query runtime
    /// and memory pool and starving each other under load (e.g. analytical
    /// queries alongside CDC ingestion and compaction). The permit is held for
    /// the plan's full execution and result-streaming lifetime; a results-cache
    /// hit is never gated.
    ///
    /// Unset sizes the bound from the CPU budget (four plans per core). `0` opts
    /// out and leaves admission unbounded. Any other value is that limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_queries: Option<usize>,

    /// Prefer hash joins over sort-merge joins during physical planning. Maps to
    /// `datafusion.optimizer.prefer_hash_join`; defaults to `true` (hash joins).
    /// Set to `false` for very large analytical joins that would otherwise
    /// exhaust the query memory pool: `HashJoinExec` build sides are not
    /// spillable, whereas sort-merge joins spill to disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefer_hash_join: Option<bool>,

    /// Enable the cost-based eager-aggregation physical optimizer, which pushes a
    /// partial aggregation below a join when a statistics-based cost model
    /// predicts a large row reduction, then re-aggregates above the join. Maps to
    /// `datafusion.optimizer.enable_eager_aggregation`. Defaults to `true` in
    /// spiced (`DataFusion`'s own default is `false`); set to `false` to disable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eager_aggregation: Option<bool>,

    /// Minimum predicted row-reduction factor required for the eager-aggregation
    /// cost gate to push an aggregation below a join. Maps to
    /// `datafusion.optimizer.eager_aggregation_min_reduction_factor`; unset uses
    /// the `DataFusion` default (`4`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eager_aggregation_min_reduction_factor: Option<usize>,

    /// Absolute cap on the number of groups an eager-aggregation push may
    /// introduce (`0` = uncapped). Maps to
    /// `datafusion.optimizer.eager_aggregation_max_pushed_groups`; unset uses the
    /// `DataFusion` default (`0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eager_aggregation_max_pushed_groups: Option<usize>,

    /// Maximum wall-clock duration a query may run before it is automatically
    /// cancelled, as a human-readable duration (e.g. `30s`, `5m`). The clock
    /// covers the query's full lifetime: planning, admission-control waits
    /// (`max_concurrent_queries`), execution, and streaming results to the
    /// client. Applies to queries issued through the runtime's query APIs
    /// (HTTP, Flight, Flight SQL); internal runtime queries (acceleration
    /// refreshes, health checks) are exempt. Enforcement is cooperative
    /// (best-effort): the query is cancelled at its next cancellation
    /// checkpoint, so actual runtime can slightly exceed the configured
    /// value. On expiry the query fails with a timeout error: HTTP 504 /
    /// gRPC `DEADLINE_EXCEEDED` when the timeout is observed before the
    /// response starts; once results are already streaming the status can
    /// no longer change, so the in-progress stream is terminated with the
    /// error instead — data streamed before expiry will have been
    /// delivered, but the stream never ends silently as if complete.
    /// Unset = no timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,

    /// Whether the Cayenne query path should materialize a non-recursive CTE
    /// once and reuse the result at every reference.
    ///
    /// `DataFusion` inlines `WITH` bodies, so a CTE used twice is planned and
    /// executed twice. `auto` finds those multi-reference CTEs whose body is
    /// expensive (aggregation, join, window, distinct, sort, unnest, or union)
    /// and that scan a Cayenne-accelerated table, computes the body once into
    /// a memory-accounted buffer, and shares it. Simple pass-through CTEs are
    /// left inlined so projection pushdown can still prune columns.
    ///
    /// Default `disabled` preserves the inlining behavior. No-op on queries
    /// that do not scan Cayenne.
    ///
    /// ```yaml
    /// runtime:
    ///   query:
    ///     cte_materialization: auto   # disabled (default) | auto
    /// ```
    #[serde(default, skip_serializing_if = "is_default")]
    pub cte_materialization: CteMaterialization,

    /// Which failed queries are logged, to stdout and — when
    /// `runtime.telemetry.otel_exporter.signals` includes `logs` — to the OTLP
    /// endpoint. Default `none` logs nothing beyond a query refused for memory,
    /// because failed queries can be frequent.
    ///
    /// ```yaml
    /// runtime:
    ///   query:
    ///     log_errors: execution   # none (default) | execution | all
    /// ```
    #[serde(default, skip_serializing_if = "is_default")]
    pub log_errors: QueryErrorLogging,
}

/// Which failed queries `spiced` logs.
///
/// A failure is either a query rejected before it ran — a syntax error, or a
/// planning error such as an unknown table or column — which is the client's to
/// fix, or a valid query that failed while running — a source or object-store
/// error, a timeout, an internal error — which may need the operator.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum QueryErrorLogging {
    /// Log a query refused for want of memory as a warning, and every other
    /// failure at debug level only.
    #[default]
    None,
    /// Also log queries that failed while running, as warnings.
    Execution,
    /// Also log queries rejected before running, at info level.
    All,
}

/// How the Cayenne query path treats multi-reference `WITH` clauses.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum CteMaterialization {
    /// Inline every CTE at each reference (`DataFusion`'s default).
    #[default]
    Disabled,
    /// Materialize a CTE once when it is referenced more than once, its body is
    /// expensive, and it scans a Cayenne-accelerated table.
    Auto,
}

impl CteMaterialization {
    /// Returns `true` when CTE materialization should run on the Cayenne path.
    #[must_use]
    pub const fn is_auto(self) -> bool {
        matches!(self, Self::Auto)
    }
}

impl Query {
    pub fn timeout(&self) -> Result<Option<Duration>, Box<dyn Error + Send + Sync>> {
        if let Some(timeout_str) = &self.timeout {
            let duration = duration_parse::parse_duration(timeout_str)
                .map_err(|e| format!("Failed to parse 'runtime.query.timeout': {e}"))?;

            if duration.is_zero() {
                return Err(
                    "'runtime.query.timeout' must be a positive duration greater than 0".into(),
                );
            }

            Ok(Some(duration))
        } else {
            Ok(None)
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SpillCompression {
    #[default]
    Zstd,
    Lz4Frame,
    Uncompressed,
}

/// Shared object-store location for runtime state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct RuntimeState {
    /// Root URI (`file://`, `s3://`, `abfs://`, `abfss://`, `gs://`).
    pub location: String,

    /// Optional object store params (for example S3 `s3_region` / `s3_auth`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Params>,
}

/// The folder of `runtime.state.location` that holds the scheduler's cluster state.
pub const SCHEDULER_STATE_FOLDER: &str = "cluster";

/// `<location>/<folder>/`: where a feature keeps its objects in the
/// `runtime.state` location `location`. A location that is not a URL is joined
/// as text, so the feature's store still reports it as invalid.
#[must_use]
pub fn runtime_state_folder(location: &str, folder: &str) -> String {
    let folder = format!("{folder}/");
    match url::Url::parse(location) {
        Ok(mut url) => {
            if !url.path().ends_with('/') {
                let path = format!("{}/", url.path());
                url.set_path(&path);
            }
            url.join(&folder).map_or_else(
                |_| format!("{}/{folder}", location.trim_end_matches('/')),
                String::from,
            )
        }
        Err(_) => format!("{}/{folder}", location.trim_end_matches('/')),
    }
}

/// The `runtime.state.location` whose `folder/` is `location`, when `location`
/// is a URL whose last path segment is `folder`.
#[must_use]
pub fn runtime_state_location_holding(location: &str, folder: &str) -> Option<String> {
    let mut url = url::Url::parse(location).ok()?;
    let parent = url
        .path()
        .trim_end_matches('/')
        .strip_suffix(folder)?
        .to_string();
    if !parent.ends_with('/') {
        return None;
    }
    url.set_path(&parent);
    Some(url.to_string())
}

/// Whether `a` and `b` name the same folder, however their trailing `/` is written.
#[must_use]
pub fn same_folder(a: &str, b: &str) -> bool {
    fn normalized(location: &str) -> String {
        match url::Url::parse(location) {
            Ok(mut url) => {
                let path = format!("{}/", url.path().trim_end_matches('/'));
                url.set_path(&path);
                url.to_string()
            }
            Err(_) => format!("{}/", location.trim_end_matches('/')),
        }
    }
    normalized(a) == normalized(b)
}

/// An object-store location for one feature's shared state.
#[derive(Debug, Clone, PartialEq)]
pub struct StateLocation {
    /// Root URI (`file://`, `s3://`, `abfs://`, `abfss://`, `gs://`).
    pub location: String,

    /// Object store params for the location.
    pub params: Option<Params>,

    /// The setting that gave the location.
    pub source: StateSource,
}

impl From<&RuntimeState> for StateLocation {
    fn from(state: &RuntimeState) -> Self {
        Self {
            location: state.location.clone(),
            params: state.params.clone(),
            source: StateSource::RuntimeState,
        }
    }
}

/// The setting that gave a feature its state location.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateSource {
    /// `runtime.state`. Each feature keeps its objects in its own folder under
    /// the location.
    RuntimeState,
    /// The feature's own setting, such as `runtime.scheduler.state_location`.
    /// The feature keeps its objects at the location root.
    FeatureSetting,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct Scheduler {
    /// Deprecated: set `runtime.state.location`, which keeps cluster state in its
    /// `cluster/` folder. Root URI for shared cluster state (see
    /// [`Runtime::scheduler_state`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(extend("deprecated" = true)))]
    pub state_location: Option<String>,

    /// Deprecated: set `runtime.state.params`. Object store params for the shared
    /// cluster state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(extend("deprecated" = true)))]
    pub params: Option<Params>,

    /// How often the scheduler assigns accelerated table partitions to executors.
    #[serde(default = "default_partition_assignment_interval")]
    pub partition_assignment_interval: String,

    /// Maximum number of partition assignments made per assignment interval.
    #[serde(default = "default_max_partition_assignments_per_interval")]
    pub max_partition_assignments_per_interval: usize,

    /// Maximum partitions assigned to a single executor (soft limit).
    #[serde(default = "default_max_partitions_per_executor")]
    pub max_partitions_per_executor: usize,

    /// How long to wait for partition discovery before timing out.
    #[serde(default = "default_partition_discovery_timeout")]
    pub partition_discovery_timeout: String,
}

impl Default for Scheduler {
    fn default() -> Self {
        Self {
            state_location: None,
            params: None,
            partition_assignment_interval: default_partition_assignment_interval(),
            max_partition_assignments_per_interval: default_max_partition_assignments_per_interval(
            ),
            max_partitions_per_executor: default_max_partitions_per_executor(),
            partition_discovery_timeout: default_partition_discovery_timeout(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct SourceRateControl {
    /// How often each runtime refreshes and persists per-source rate-control
    /// state at `runtime.state.location`.
    #[serde(default = "default_rate_control_refresh_interval")]
    pub refresh_interval: String,

    /// Maximum number of concurrent GitHub HTTP requests for this authentication context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_concurrent_connections_limit: Option<usize>,
}

impl Default for SourceRateControl {
    fn default() -> Self {
        Self {
            refresh_interval: default_rate_control_refresh_interval(),
            github_concurrent_connections_limit: None,
        }
    }
}

#[must_use]
pub fn default_partition_assignment_interval() -> String {
    "30s".to_string()
}

#[must_use]
pub fn default_max_partition_assignments_per_interval() -> usize {
    100
}

#[must_use]
pub fn default_max_partitions_per_executor() -> usize {
    1000
}

#[must_use]
pub fn default_partition_discovery_timeout() -> String {
    "60s".to_string()
}

#[must_use]
pub fn default_rate_control_refresh_interval() -> String {
    "30s".to_string()
}

/// Helper struct for deserializing Runtime with custom logic for handling `memory_limit`/`temp_directory` deprecation
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeDeserializer {
    #[serde(default)]
    #[deprecated(since = "2.0.0", note = "Use `runtime.caching.sql_results` instead.")]
    pub results_cache: Option<ResultsCache>,
    #[serde(default)]
    pub caching: Option<Caching>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataset_load_parallelism: Option<usize>,
    /// If set, the runtime will configure all endpoints to use TLS
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tracing: Option<TracingConfig>,
    #[serde(default, skip_serializing_if = "is_default")]
    pub telemetry: TelemetryConfig,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    #[serde(default)]
    pub params: HashMap<String, String>,

    /// Turns adaptive tuning on or off for the whole runtime. `disabled` (default) derives
    /// Cayenne's knobs statically; `enabled` also runs its closed-loop controller.
    #[serde(default, skip_serializing_if = "is_default")]
    pub adaptive_tuning: AdaptiveTuning,
    #[serde(default, skip_serializing_if = "is_default")]
    pub zero_data_retention: ZeroDataRetention,
    #[serde(default, skip_serializing_if = "is_default")]
    pub task_history: TaskHistory,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drasi: Option<crate::drasi::RuntimeDrasi>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<Auth>,
    #[serde(default, skip_serializing_if = "is_default")]
    pub cors: CorsConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_hosts: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flight: Option<Flight>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp: Option<McpConfig>,
    /// Configures where the runtime will store temporary files needed for operations like
    /// spilling to disk for queries & accelerations that are larger than memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[deprecated(since = "1.8.1", note = "Use `runtime.query.temp_directory` instead.")]
    pub temp_directory: Option<String>,
    /// Specifies the runtime memory limit. When configured, will spill to disk
    /// for supported queries larger than memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[deprecated(since = "1.8.1", note = "Use `runtime.query.memory_limit` instead.")]
    pub memory_limit: Option<String>,
    /// Configures how long the runtime waits for connections to be gracefully drained
    /// and components to shut down cleanly during runtime termination
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shutdown_timeout: Option<String>,
    /// Controls when the runtime is considered ready for the `/v1/ready` endpoint.
    #[serde(default, skip_serializing_if = "is_default")]
    pub ready_state: RuntimeReadyState,
    /// Configures log level for the runtime. Can be overriden if flags or environment variables
    /// are set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_level: Option<OutputLevel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<Query>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<Cpu>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<Metrics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<RuntimeState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduler: Option<Scheduler>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_rate_control: Option<SourceRateControl>,
    #[serde(default, skip_serializing_if = "is_default")]
    pub functions: Functions,
}

#[expect(deprecated)]
impl TryFrom<RuntimeDeserializer> for Runtime {
    type Error = String;

    fn try_from(deserializer: RuntimeDeserializer) -> Result<Self, Self::Error> {
        let mut query = deserializer.query.unwrap_or_default();

        query.memory_limit = match (
            deserializer.memory_limit.clone(),
            query.memory_limit.clone(),
        ) {
            // prefer runtime.query.memory_limit
            (_, Some(memory_limit)) => Some(memory_limit),
            (Some(memory_limit), None) => {
                tracing::warn!(
                    "`runtime.memory_limit` is deprecated, use `runtime.query.memory_limit` instead",
                );
                Some(memory_limit)
            }
            (None, None) => None,
        };

        query.temp_directory = match (
            deserializer.temp_directory.clone(),
            query.temp_directory.clone(),
        ) {
            // prefer runtime.query.temp_directory
            (_, Some(temp_directory)) => Some(temp_directory),
            (Some(temp_directory), None) => {
                tracing::warn!(
                    "`runtime.temp_directory` is deprecated, use `runtime.query.temp_directory` instead",
                );
                Some(temp_directory)
            }
            (None, None) => None,
        };

        let explicitly_enabled_caches: Vec<&str> =
            deserializer.caching.as_ref().map_or_default(|caching| {
                [
                    ("search_results", caching.search_results.as_ref()),
                    ("embeddings", caching.embeddings.as_ref()),
                ]
                .into_iter()
                .filter(|(_, cache)| cache.is_some_and(|cache| cache.enabled))
                .map(|(name, _)| name)
                .collect()
            });

        // Convert deprecated runtime.results_cache to runtime.caching.sql_results
        let caching_was_explicit = deserializer.caching.is_some();
        let mut caching = deserializer.caching.unwrap_or_default();
        if let Some(results_cache) = deserializer.results_cache {
            tracing::warn!(
                "`runtime.results_cache` is deprecated, use `runtime.caching.sql_results` instead"
            );
            // Only apply the deprecated value if `caching.sql_results` wasn't explicitly set.
            // When `caching` is absent from YAML, `caching_was_explicit` is false, so we
            // apply the deprecated value. When `caching` IS in the YAML, we check whether
            // `sql_results` was also present (non-None) — if so, the new field takes priority.
            let sql_results_explicit = caching_was_explicit && caching.sql_results.is_some();
            if !sql_results_explicit {
                caching.sql_results = Some(results_cache.into());
            }
        }

        if let Some(prefix) = &deserializer.telemetry.metric_prefix {
            validate_metric_prefix(prefix)?;
        }

        if let Some(otel_exporter) = &deserializer.telemetry.otel_exporter {
            otel_exporter.validate()?;
        }

        if let Some(sql_results) = &caching.sql_results {
            crate::component::caching::validate_sql_results_warmup_config(sql_results)?;
        }

        let mut task_history = deserializer.task_history;
        if deserializer.zero_data_retention.is_enabled() {
            apply_zero_data_retention(&mut task_history, &mut caching, &explicitly_enabled_caches)?;
            // A failed query's error can quote its SQL literals or the values it read.
            let logged = match query.log_errors {
                QueryErrorLogging::None => None,
                QueryErrorLogging::Execution => Some("execution"),
                QueryErrorLogging::All => Some("all"),
            };
            if let Some(logged) = logged {
                return Err(zero_data_retention_conflict(
                    "runtime.query.log_errors",
                    logged,
                    "Remove log_errors, or set it to none.",
                ));
            }
        }

        Ok(Runtime {
            caching,
            dataset_load_parallelism: deserializer.dataset_load_parallelism,
            tls: deserializer.tls,
            tracing: deserializer.tracing,
            telemetry: deserializer.telemetry,
            params: deserializer.params,
            adaptive_tuning: deserializer.adaptive_tuning,
            zero_data_retention: deserializer.zero_data_retention,
            task_history,
            drasi: deserializer.drasi,
            auth: deserializer.auth,
            cors: deserializer.cors,
            allowed_hosts: deserializer.allowed_hosts,
            flight: deserializer.flight,
            mcp: deserializer.mcp,
            shutdown_timeout: deserializer.shutdown_timeout,
            ready_state: deserializer.ready_state,
            output_level: deserializer.output_level,
            query: if query == Query::default() {
                None
            } else {
                Some(query)
            },
            cpu: deserializer.cpu,
            metrics: deserializer.metrics,
            state: deserializer.state,
            scheduler: deserializer.scheduler,
            source_rate_control: deserializer.source_rate_control,
            functions: deserializer.functions,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use yaml;

    #[cfg(feature = "schemars")]
    #[test]
    fn test_api_key_json_schema_is_string() {
        use schemars::schema_for;
        let schema = schema_for!(ApiKey);
        let value = serde_json::to_value(&schema).expect("schema serializes");
        assert_eq!(
            value.get("type").and_then(|v| v.as_str()),
            Some("string"),
            "ApiKey JSON Schema must match string Deserialize/Serialize: {value}"
        );
        assert!(
            value.get("oneOf").is_none(),
            "ApiKey must not use externally-tagged object oneOf: {value}"
        );
    }

    #[test]
    fn test_runtime_rejects_warmup_with_sql_cache_key_type() {
        let yaml = r"
            caching:
              sql_results:
                enabled: true
                cache_key_type: sql
                warmup: on_first_refresh
        ";
        let err = yaml::from_str::<Runtime>(yaml)
            .expect_err("warmup + cache_key_type: sql must fail spicepod load");
        let message = err.to_string();
        assert!(
            message.contains("cache_key_type: plan") || message.contains("warmup"),
            "error must name the corrective action, got: {message}"
        );
    }

    #[test]
    fn test_deserialize_api_keys() {
        let yaml = r"
        api_key:
            enabled: true
            keys:
                - api-key-1
                - api-key-2:ro
                - api-key-3:rw
        ";

        let parsed: Auth = yaml::from_str(yaml).expect("Failed to parse Auth");

        let api_key = parsed.api_key.expect("api_key section exists");

        assert_eq!(
            api_key.keys[0],
            ApiKey::ReadOnly {
                key: "api-key-1".to_string()
            }
        );
        assert_eq!(
            api_key.keys[1],
            ApiKey::ReadOnly {
                key: "api-key-2".to_string()
            }
        );
        assert_eq!(
            api_key.keys[2],
            ApiKey::ReadWrite {
                key: "api-key-3".to_string()
            }
        );
    }

    #[test]
    fn test_deserialize_api_key_alternative_name() {
        let yaml = r"
        api-key:
            enabled: true
            keys:
                - api-key-1
        ";

        let parsed: Auth = yaml::from_str(yaml).expect("Failed to parse Auth");

        let api_key = parsed.api_key.expect("api_key section exists");

        assert_eq!(
            api_key.keys[0],
            ApiKey::ReadOnly {
                key: "api-key-1".to_string()
            }
        );
    }

    #[test]
    fn test_api_key_constant_time_comparison() {
        let key = ApiKey::ReadOnly {
            key: "secret-api-key-12345".to_string(),
        };

        // Test exact match
        assert_eq!(key, *"secret-api-key-12345");

        // Test mismatch at different positions
        assert!(key != *"xecret-api-key-12345"); // First char different
        assert!(key != *"secret-api-key-1234x"); // Last char different
        assert!(key != *"secret-xpi-key-12345"); // Middle char different

        // Test different lengths
        assert!(key != *"secret-api-key-1234"); // Shorter
        assert!(key != *"secret-api-key-123456"); // Longer
        assert!(key != *""); // Empty string

        // Test with ReadWrite variant
        let rw_key = ApiKey::ReadWrite {
            key: "rw-key".to_string(),
        };
        assert_eq!(rw_key, *"rw-key");
        assert!(rw_key != *"rw-key2");
    }

    #[test]
    fn test_api_key_debug_redaction() {
        let readonly_key = ApiKey::ReadOnly {
            key: "super-secret-key".to_string(),
        };
        let readwrite_key = ApiKey::ReadWrite {
            key: "another-secret".to_string(),
        };

        let readonly_debug = format!("{readonly_key:?}");
        let readwrite_debug = format!("{readwrite_key:?}");

        // Ensure the actual key values are NOT in the debug output
        assert!(
            !readonly_debug.contains("super-secret-key"),
            "Debug output should not contain the actual key"
        );
        assert!(
            !readwrite_debug.contains("another-secret"),
            "Debug output should not contain the actual key"
        );

        // Ensure [REDACTED] is present
        assert!(
            readonly_debug.contains("[REDACTED]"),
            "Debug output should contain [REDACTED]"
        );
        assert!(
            readwrite_debug.contains("[REDACTED]"),
            "Debug output should contain [REDACTED]"
        );

        // Ensure the variant name is present for debugging purposes
        assert!(
            readonly_debug.contains("ReadOnly"),
            "Debug output should indicate the variant type"
        );
        assert!(
            readwrite_debug.contains("ReadWrite"),
            "Debug output should indicate the variant type"
        );
    }

    #[test]
    fn test_deserialize_mcp_config_with_allowed_hosts() {
        let yaml = r"
        mcp:
          allowed_hosts:
            - localhost
            - example.com:8090
            - https://example.com
        ";
        let parsed: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let mcp = parsed.mcp.expect("mcp section should be present");
        let hosts = mcp.allowed_hosts.expect("allowed_hosts should be set");
        assert_eq!(
            hosts,
            vec![
                "localhost".to_string(),
                "example.com:8090".to_string(),
                "https://example.com".to_string(),
            ]
        );
    }

    #[test]
    fn test_deserialize_mcp_config_unknown_field_rejected() {
        let yaml = r"
        mcp:
          unknown_field: value
        ";
        let result: Result<Runtime, _> = yaml::from_str(yaml);
        // Rejected by the mcp section's `deny_unknown_fields`, naming the one valid key.
        assert_eq!(
            result
                .expect_err("unknown fields in the mcp section must be rejected")
                .to_string(),
            "unknown field `unknown_field`, expected `allowed_hosts`"
        );
    }

    /// `cores` must accept every shape an operator (or the Helm downward API)
    /// writes it in — a YAML integer, a YAML float, and a quoted millicore or
    /// `auto` string — and must always serialize back as a string so
    /// `--set-runtime cpu.cores=…` round-trips through YAML unchanged.
    #[test]
    fn test_cpu_cores_accepts_every_quantity_shape() {
        for (input, expected) in [
            ("cores: 4", "4"),
            ("cores: 3.5", "3.5"),
            ("cores: 3500m", "3500m"),
            ("cores: auto", "auto"),
            ("cores: \"2\"", "2"),
        ] {
            let parsed: Cpu = yaml::from_str(input).expect("parses");
            assert_eq!(
                parsed.cores.as_ref().map(CpuQuantity::as_str),
                Some(expected),
                "{input}"
            );
            let round_tripped: Cpu =
                yaml::from_value(yaml::to_value(&parsed).expect("serializes")).expect("re-parses");
            assert_eq!(round_tripped, parsed, "{input}");
        }
    }

    #[test]
    fn test_cpu_section_parses_from_runtime() {
        let runtime: Runtime = yaml::from_str("cpu:\n  cores: 3500m\n").expect("parses");
        assert_eq!(
            runtime
                .cpu
                .as_ref()
                .and_then(|cpu| cpu.cores.as_ref())
                .map(CpuQuantity::as_str),
            Some("3500m")
        );

        // Absent by default, and absent from the serialized form.
        let empty: Runtime = yaml::from_str("{}").expect("parses");
        assert_eq!(empty.cpu, None);
        let serialized = yaml::to_string(&empty).expect("serializes");
        assert!(!serialized.contains("cpu"), "{serialized}");
    }

    #[test]
    fn test_memory_limit_migration() {
        // Test when only memory_limit is present
        let yaml = r"
            memory_limit: 100MiB
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.query,
            Some(Query {
                memory_limit: Some("100MiB".to_string()),
                ..Query::default()
            })
        );

        // Test when only query.memory_limit is present
        let yaml = r"
            query:
                memory_limit: 200MiB
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.query,
            Some(Query {
                memory_limit: Some("200MiB".to_string()),
                ..Query::default()
            })
        );

        // Test when both are present
        let yaml = r"
            memory_limit: 100MiB
            query:
                memory_limit: 200MiB
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.query,
            Some(Query {
                memory_limit: Some("200MiB".to_string()),
                ..Query::default()
            })
        );

        // Test when neither is present
        let yaml = r"
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.query, None);
    }

    #[test]
    fn test_temp_directory_migration() {
        // Test when only temp_directory is present
        let yaml = r"
            temp_directory: '/foo'
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.query,
            Some(Query {
                temp_directory: Some("/foo".to_string()),
                ..Query::default()
            })
        );

        // Test when only query.temp_directory is present
        let yaml = r"
            query:
                temp_directory: '/bar'
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.query,
            Some(Query {
                temp_directory: Some("/bar".to_string()),
                ..Query::default()
            })
        );

        // Test when both are present
        let yaml = r"
            temp_directory: '/foo'
            query:
                temp_directory: '/bar'
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.query,
            Some(Query {
                temp_directory: Some("/bar".to_string()),
                ..Query::default()
            })
        );

        // Test when neither is present
        let yaml = r"
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.query, None);
    }

    #[test]
    fn test_max_concurrent_queries_parse() {
        // Set: nested under runtime.query parses into the new field.
        let yaml = r"
            query:
                max_concurrent_queries: 4
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.query.and_then(|q| q.max_concurrent_queries),
            Some(4)
        );

        // Absent → None (unbounded), guarding against a serde rename/regression.
        let yaml = r"
            query:
                target_partitions: 8
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime
                .query
                .as_ref()
                .and_then(|q| q.max_concurrent_queries),
            None
        );
    }

    #[test]
    fn test_query_timeout_parse() {
        // Set: nested under runtime.query parses into the new field and the
        // helper converts the human-readable duration.
        let yaml = r"
            query:
                timeout: 30s
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let query = runtime.query.expect("query section should be present");
        assert_eq!(query.timeout, Some("30s".to_string()));
        assert_eq!(
            query.timeout().expect("30s should parse"),
            Some(Duration::from_secs(30))
        );

        // Minute-granularity durations parse too.
        let query = Query {
            timeout: Some("5m".to_string()),
            ..Query::default()
        };
        assert_eq!(
            query.timeout().expect("5m should parse"),
            Some(Duration::from_mins(5))
        );

        // Absent → None (no timeout), guarding against a serde rename/regression.
        let yaml = r"
            query:
                target_partitions: 8
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let query = runtime.query.expect("query section should be present");
        assert_eq!(query.timeout, None);
        assert_eq!(query.timeout().expect("absent timeout is valid"), None);
    }

    #[test]
    fn test_query_timeout_invalid_values() {
        // Zero is rejected: it would mean "cancel every query immediately".
        let query = Query {
            timeout: Some("0s".to_string()),
            ..Query::default()
        };
        let err = query
            .timeout()
            .expect_err("zero timeout should be an error");
        assert!(
            err.to_string().contains("positive duration"),
            "unexpected error: {err}"
        );

        // Unparseable values are rejected with the field name in the message.
        let query = Query {
            timeout: Some("not-a-duration".to_string()),
            ..Query::default()
        };
        let err = query
            .timeout()
            .expect_err("garbage timeout should be an error");
        assert!(
            err.to_string().contains("runtime.query.timeout"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_query_log_errors_parses() {
        let empty: Runtime = yaml::from_str("{}").expect("parses");
        assert_eq!(
            empty.query.unwrap_or_default().log_errors,
            QueryErrorLogging::None,
            "failed queries are not logged unless asked for"
        );

        for (raw, expected) in [
            ("none", QueryErrorLogging::None),
            ("execution", QueryErrorLogging::Execution),
            ("all", QueryErrorLogging::All),
        ] {
            let runtime: Runtime = yaml::from_str(&format!(
                "
            query:
                log_errors: {raw}
        "
            ))
            .unwrap_or_else(|e| panic!("log_errors {raw} must parse: {e}"));
            assert_eq!(
                runtime.query.unwrap_or_default().log_errors,
                expected,
                "log_errors={raw}"
            );
        }

        let err = yaml::from_str::<Runtime>(
            r"
            query:
                log_errors: errors
        ",
        )
        .expect_err("an unknown value must be rejected");
        assert_eq!(
            err.to_string(),
            "unknown variant `errors`, expected one of `none`, `execution`, `all`"
        );
    }

    #[test]
    fn test_query_cte_materialization_parses() {
        let empty: Runtime = yaml::from_str("{}").expect("parses");
        assert_eq!(empty.query, None);

        let yaml = r"
            query:
                cte_materialization: auto
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("parses");
        let query = runtime.query.expect("query section should be present");
        assert_eq!(query.cte_materialization, CteMaterialization::Auto);
        assert!(query.cte_materialization.is_auto());

        let yaml = r"
            query:
                cte_materialization: disabled
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("parses");
        // `disabled` is the default, so a query section that only sets it is
        // dropped on deserialize (same as an omitted `query:`).
        assert_eq!(runtime.query, None);

        let yaml = r"
            query:
                cte_materialization: always
        ";
        let err = yaml::from_str::<Runtime>(yaml).expect_err("unknown variant");
        assert!(
            err.to_string().contains("cte_materialization") || err.to_string().contains("always"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_query_target_partitions_nested_in_full_spicepod() {
        // Verifies that the nested `runtime.query.target_partitions` form used
        // by real spicepods round-trips through serde into Spicepod itself
        // (not just an isolated Runtime struct). This is the actual path the
        // runtime takes at startup.
        let yaml = r"
version: v1
kind: Spicepod
name: test
runtime:
  query:
    target_partitions: 4
datasets:
  - from: file:data/foo.parquet
    name: foo
";
        let def: crate::spec::SpicepodDefinition =
            yaml::from_str(yaml).expect("Failed to parse SpicepodDefinition");
        assert_eq!(
            def.runtime.query.as_ref().and_then(|q| q.target_partitions),
            Some(4),
            "target_partitions should round-trip from YAML into SpicepodDefinition.runtime.query"
        );
    }

    #[test]
    fn test_query_target_partitions() {
        let yaml = r"
            query:
                target_partitions: 64
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.query.unwrap_or_default().target_partitions,
            Some(64)
        );
    }

    #[test]
    fn test_task_history_min_duration() {
        // Test default (no min_sql_duration)
        let task_history = TaskHistory::default();
        assert_eq!(task_history.min_sql_duration, None);
        assert_eq!(
            task_history
                .min_sql_duration_as_millis()
                .expect("should parse successfully"),
            None
        );

        // Test with various duration formats
        let test_cases = vec![
            ("5ms", 5.0),
            ("100ms", 100.0),
            ("1s", 1000.0),
            ("2.5s", 2500.0),
            ("1m", 60_000.0),
            ("1h", 3_600_000.0),
        ];

        for (duration_str, expected_ms) in test_cases {
            let task_history = TaskHistory {
                enabled: true,
                captured_output: "none".into(),
                captured_context: "truncated".into(),
                retention_period: "8h".into(),
                retention_check_interval: "15m".into(),
                min_sql_duration: Some(duration_str.into()),
                captured_plan: None,
                min_plan_duration: None,
            };

            let result = task_history
                .min_sql_duration_as_millis()
                .expect("should parse successfully");
            assert_eq!(
                result,
                Some(expected_ms),
                "Failed for duration: {duration_str}"
            );
        }

        // Test invalid duration
        let task_history = TaskHistory {
            enabled: true,
            captured_output: "none".into(),
            captured_context: "truncated".into(),
            retention_period: "8h".into(),
            retention_check_interval: "15m".into(),
            min_sql_duration: Some("invalid".into()),
            captured_plan: None,
            min_plan_duration: None,
        };
        assert!(
            task_history.min_sql_duration_as_millis().is_err(),
            "should fail for invalid duration"
        );
    }

    #[test]
    fn test_task_history_yaml_parsing() {
        // Test with min_sql_duration
        let yaml = r"
            task_history:
                enabled: true
                captured_output: truncated
                retention_period: 8h
                retention_check_interval: 15m
                min_sql_duration: 10ms
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.task_history.min_sql_duration, Some("10ms".into()));
        assert_eq!(
            runtime
                .task_history
                .min_sql_duration_as_millis()
                .expect("should parse"),
            Some(10.0)
        );

        // Test without min_sql_duration (should use default None)
        let yaml = r"
            task_history:
                enabled: true
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.task_history.min_sql_duration, None);
        assert_eq!(runtime.task_history.captured_context, "truncated".into());
        assert_eq!(
            runtime
                .task_history
                .get_captured_context()
                .expect("should parse"),
            TaskHistoryCapturedContext::Truncated
        );

        let yaml = r"
            task_history:
                enabled: true
                captured_context: redacted
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime
                .task_history
                .get_captured_context()
                .expect("should parse"),
            TaskHistoryCapturedContext::Redacted
        );

        let yaml = r"
            task_history:
                enabled: true
                captured_context: full
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime
                .task_history
                .get_captured_context()
                .expect("should parse"),
            TaskHistoryCapturedContext::Full
        );
    }

    #[test]
    fn test_task_history_captured_plan() {
        // Test default (None)
        let task_history = TaskHistory::default();
        assert_eq!(task_history.captured_plan, None);
        assert_eq!(
            task_history
                .get_captured_plan()
                .expect("should parse successfully"),
            TaskHistoryCapturedPlan::None
        );

        // Test "none"
        let task_history = TaskHistory {
            enabled: true,
            captured_output: "none".into(),
            captured_context: "truncated".into(),
            retention_period: "8h".into(),
            retention_check_interval: "15m".into(),
            min_sql_duration: None,
            captured_plan: Some("none".into()),
            min_plan_duration: None,
        };
        assert_eq!(
            task_history.get_captured_plan().expect("should parse"),
            TaskHistoryCapturedPlan::None
        );

        // Test "explain"
        let task_history = TaskHistory {
            enabled: true,
            captured_output: "none".into(),
            captured_context: "truncated".into(),
            retention_period: "8h".into(),
            retention_check_interval: "15m".into(),
            min_sql_duration: None,
            captured_plan: Some("explain".into()),
            min_plan_duration: None,
        };
        assert_eq!(
            task_history.get_captured_plan().expect("should parse"),
            TaskHistoryCapturedPlan::Explain
        );

        // Test "explain analyze"
        let task_history = TaskHistory {
            enabled: true,
            captured_output: "none".into(),
            captured_context: "truncated".into(),
            retention_period: "8h".into(),
            retention_check_interval: "15m".into(),
            min_sql_duration: None,
            captured_plan: Some("explain analyze".into()),
            min_plan_duration: None,
        };
        assert_eq!(
            task_history.get_captured_plan().expect("should parse"),
            TaskHistoryCapturedPlan::ExplainAnalyze
        );

        // Test invalid value
        let task_history = TaskHistory {
            enabled: true,
            captured_output: "none".into(),
            captured_context: "truncated".into(),
            retention_period: "8h".into(),
            retention_check_interval: "15m".into(),
            min_sql_duration: None,
            captured_plan: Some("invalid".into()),
            min_plan_duration: None,
        };
        assert!(
            task_history.get_captured_plan().is_err(),
            "should fail for invalid captured_plan"
        );
    }

    #[test]
    fn test_task_history_min_plan_duration() {
        // Test default (None)
        let task_history = TaskHistory::default();
        assert_eq!(task_history.min_plan_duration, None);
        assert_eq!(
            task_history
                .min_plan_duration_as_millis()
                .expect("should parse successfully"),
            None
        );

        // Test with various duration formats
        let test_cases = vec![
            ("5ms", 5.0),
            ("100ms", 100.0),
            ("1s", 1000.0),
            ("2.5s", 2500.0),
            ("1m", 60_000.0),
        ];

        for (duration_str, expected_ms) in test_cases {
            let task_history = TaskHistory {
                enabled: true,
                captured_output: "none".into(),
                captured_context: "truncated".into(),
                retention_period: "8h".into(),
                retention_check_interval: "15m".into(),
                min_sql_duration: None,
                captured_plan: Some("explain".into()),
                min_plan_duration: Some(duration_str.into()),
            };

            let result = task_history
                .min_plan_duration_as_millis()
                .expect("should parse successfully");
            assert_eq!(
                result,
                Some(expected_ms),
                "Failed for duration: {duration_str}"
            );
        }

        // Test invalid duration
        let task_history = TaskHistory {
            enabled: true,
            captured_output: "none".into(),
            captured_context: "truncated".into(),
            retention_period: "8h".into(),
            retention_check_interval: "15m".into(),
            min_sql_duration: None,
            captured_plan: Some("explain".into()),
            min_plan_duration: Some("invalid".into()),
        };
        assert!(
            task_history.min_plan_duration_as_millis().is_err(),
            "should fail for invalid duration"
        );
    }

    #[test]
    fn test_task_history_yaml_parsing_with_plan() {
        // Test with captured_plan and min_plan_duration
        let yaml = r"
            task_history:
                enabled: true
                captured_plan: explain analyze
                min_plan_duration: 100ms
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(
            runtime.task_history.captured_plan,
            Some("explain analyze".into())
        );
        assert_eq!(runtime.task_history.min_plan_duration, Some("100ms".into()));
        assert_eq!(
            runtime
                .task_history
                .get_captured_plan()
                .expect("should parse"),
            TaskHistoryCapturedPlan::ExplainAnalyze
        );
        assert_eq!(
            runtime
                .task_history
                .min_plan_duration_as_millis()
                .expect("should parse"),
            Some(100.0)
        );

        // Test with all options
        let yaml = r"
            task_history:
                enabled: true
                captured_output: truncated
                retention_period: 8h
                retention_check_interval: 15m
                min_sql_duration: 10ms
                captured_plan: explain
                min_plan_duration: 50ms
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.task_history.min_sql_duration, Some("10ms".into()));
        assert_eq!(runtime.task_history.captured_plan, Some("explain".into()));
        assert_eq!(runtime.task_history.min_plan_duration, Some("50ms".into()));
    }

    #[test]
    fn test_otel_exporter_config_parsing_grpc() {
        let yaml = r"
            telemetry:
                enabled: true
                otel_exporter:
                    endpoint: otel-collector:4317
                    push_interval: 30s
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");

        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(otel_config.endpoint.as_deref(), Some("otel-collector:4317"));
        assert_eq!(otel_config.push_interval, "30s");
    }

    #[test]
    fn test_otel_exporter_config_parsing_http() {
        let yaml = r"
            telemetry:
                enabled: true
                otel_exporter:
                    endpoint: http://localhost:4318/v1/metrics
                    push_interval: 1m
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");

        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(
            otel_config.endpoint.as_deref(),
            Some("http://localhost:4318/v1/metrics")
        );
        assert_eq!(otel_config.push_interval, "1m");
    }

    #[test]
    fn test_otel_exporter_config_defaults() {
        // Test with minimal config - push_interval should use default
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");

        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(otel_config.endpoint.as_deref(), Some("otel-collector"));
        assert_eq!(otel_config.push_interval, "60s"); // default
        assert_eq!(otel_config.temporality, OtelTemporality::Delta); // default
    }

    #[test]
    fn test_otel_exporter_temporality_default_is_delta() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(otel_config.temporality, OtelTemporality::Delta);
    }

    #[test]
    fn test_otel_exporter_temporality_parsing() {
        for (raw, expected) in [
            ("delta", OtelTemporality::Delta),
            ("cumulative", OtelTemporality::Cumulative),
            ("low_memory", OtelTemporality::LowMemory),
        ] {
            let yaml = format!(
                "
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
                    temporality: {raw}
        "
            );
            let runtime: Runtime = yaml::from_str(&yaml).expect("Failed to parse Runtime");
            let otel_config = runtime
                .telemetry
                .otel_exporter
                .expect("otel_exporter should be present");
            assert_eq!(otel_config.temporality, expected, "raw={raw}");
        }
    }

    #[test]
    fn test_otel_exporter_temporality_invalid_rejected() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
                    temporality: nonsense
        ";
        let result: Result<Runtime, _> = yaml::from_str(yaml);
        assert_eq!(
            result
                .expect_err("unknown temporality value must fail to parse")
                .to_string(),
            "unknown variant `nonsense`, expected one of `delta`, `cumulative`, `low_memory`"
        );
    }

    #[test]
    fn test_metric_prefix_default_is_none() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.telemetry.metric_prefix, None);
    }

    #[test]
    fn test_zero_data_retention_defaults_to_disabled_and_changes_nothing() {
        let runtime: Runtime = yaml::from_str("params: {}").expect("unset retention must parse");
        assert_eq!(runtime.zero_data_retention, ZeroDataRetention::Disabled);
        assert_eq!(runtime.task_history.captured_context.as_ref(), "truncated");
        assert!(runtime.caching.search_results.is_some_and(|c| c.enabled));
        assert!(runtime.caching.embeddings.is_some_and(|c| c.enabled));
    }

    #[test]
    fn test_zero_data_retention_enabled_redacts_task_history_and_turns_off_text_keyed_caches() {
        let runtime: Runtime =
            yaml::from_str("zero_data_retention: enabled\n").expect("enabled must parse");
        assert_eq!(runtime.zero_data_retention, ZeroDataRetention::Enabled);
        assert_eq!(runtime.task_history.captured_context.as_ref(), "redacted");
        assert_eq!(runtime.task_history.captured_output.as_ref(), "none");
        assert!(runtime.caching.search_results.is_some_and(|c| !c.enabled));
        assert!(runtime.caching.embeddings.is_some_and(|c| !c.enabled));
        assert!(
            runtime.caching.sql_results.is_some_and(|c| c.enabled),
            "the SQL results cache stays on; it skips plans that call AI functions"
        );
    }

    #[test]
    fn test_zero_data_retention_enabled_accepts_settings_that_keep_no_content() {
        let yaml = "
            zero_data_retention: enabled
            task_history:
              captured_context: redacted
              captured_output: none
              captured_plan: none
            caching:
              search_results:
                enabled: false
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("compatible settings must parse");
        assert_eq!(runtime.task_history.captured_context.as_ref(), "redacted");
    }

    #[test]
    fn test_zero_data_retention_enabled_refuses_settings_that_keep_content() {
        for (setting, expected) in [
            (
                "task_history:\n  captured_context: full\n",
                "runtime.zero_data_retention is enabled, which does not allow runtime.task_history.captured_context: full. Remove captured_context, or set it to redacted.",
            ),
            (
                "task_history:\n  captured_output: truncated\n",
                "runtime.zero_data_retention is enabled, which does not allow runtime.task_history.captured_output: truncated. Remove captured_output, or set it to none.",
            ),
            (
                "task_history:\n  captured_plan: explain analyze\n",
                "runtime.zero_data_retention is enabled, which does not allow runtime.task_history.captured_plan: explain analyze. Remove captured_plan, or set it to none.",
            ),
            (
                "caching:\n  search_results:\n    enabled: true\n",
                "runtime.zero_data_retention is enabled, which does not allow runtime.caching.search_results.enabled: true. Remove runtime.caching.search_results, or set enabled to false.",
            ),
            (
                "caching:\n  embeddings:\n    max_size: 128mb\n",
                "runtime.zero_data_retention is enabled, which does not allow runtime.caching.embeddings.enabled: true. Remove runtime.caching.embeddings, or set enabled to false.",
            ),
            (
                "query:\n  log_errors: execution\n",
                "runtime.zero_data_retention is enabled, which does not allow runtime.query.log_errors: execution. Remove log_errors, or set it to none.",
            ),
            (
                "query:\n  log_errors: all\n",
                "runtime.zero_data_retention is enabled, which does not allow runtime.query.log_errors: all. Remove log_errors, or set it to none.",
            ),
        ] {
            let yaml = format!("zero_data_retention: enabled\n{setting}");
            let error = yaml::from_str::<Runtime>(&yaml)
                .expect_err("a setting that keeps content must fail the load");
            assert!(
                error.to_string().contains(expected),
                "unexpected error for {setting:?}: {error}"
            );
        }
    }

    #[test]
    fn test_zero_data_retention_disabled_allows_content_settings() {
        let yaml = "
            zero_data_retention: disabled
            task_history:
              captured_context: full
              captured_output: truncated
        ";
        let runtime: Runtime =
            yaml::from_str(yaml).expect("disabled permits configured task history");
        assert_eq!(runtime.task_history.captured_context.as_ref(), "full");
    }

    #[test]
    fn test_zero_data_retention_is_matched_exactly() {
        for value in [
            "Enabled", "ENABLED", " enabled", "none", "true", "zero", "standard",
        ] {
            let error = yaml::from_str::<Runtime>(&format!("zero_data_retention: \"{value}\"\n"))
                .expect_err("only the exact schema values may load");
            assert!(
                error.to_string().contains(&format!(
                    "Invalid `runtime.zero_data_retention` value '{value}': expected `disabled` or `enabled`."
                )),
                "unexpected error for {value:?}: {error}"
            );
        }
    }

    #[test]
    fn test_zero_data_retention_rejects_boolean_and_legacy_settings() {
        for value in ["true", "false", "1", "null"] {
            let input = format!("zero_data_retention: {value}\n");
            assert!(yaml::from_str::<Runtime>(&input).is_err(), "{input}");
        }
        for value in ["zero", "standard"] {
            let input = format!("data_retention: {value}\n");
            let error = yaml::from_str::<Runtime>(&input).expect_err("unknown field");
            assert!(
                error.to_string().contains("unknown field `data_retention`"),
                "{error}"
            );
        }
    }

    #[test]
    fn test_zero_data_retention_round_trips() {
        let runtime: Runtime =
            yaml::from_str("zero_data_retention: enabled\n").expect("enabled must parse");
        let written = yaml::to_string(&runtime).expect("serialize");
        assert!(
            written.contains("zero_data_retention: enabled"),
            "{written}"
        );
        let read: Runtime = yaml::from_str(&written).expect("the written enabled must parse");
        assert_eq!(
            read.zero_data_retention,
            ZeroDataRetention::Enabled,
            "{written}"
        );

        let disabled: Runtime = yaml::from_str("params: {}").expect("parse");
        let written = yaml::to_string(&disabled).expect("serialize");
        assert!(!written.contains("zero_data_retention"), "{written}");
        let read: Runtime = yaml::from_str(&written).expect("the written disabled must parse");
        assert_eq!(
            read.zero_data_retention,
            ZeroDataRetention::Disabled,
            "{written}"
        );
    }

    #[test]
    fn test_adaptive_tuning_defaults_to_disabled() {
        let runtime: Runtime = yaml::from_str("params: {}").expect("unset tuning must parse");
        assert_eq!(runtime.adaptive_tuning, AdaptiveTuning::Disabled);
        assert!(!runtime.adaptive_tuning.is_enabled());
    }

    #[test]
    fn test_adaptive_tuning_accepts_enabled_and_disabled() {
        for (value, expected) in [
            ("disabled", AdaptiveTuning::Disabled),
            ("enabled", AdaptiveTuning::Enabled),
        ] {
            let yaml = format!("adaptive_tuning: \"{value}\"\n");
            let runtime: Runtime = yaml::from_str(&yaml).expect("valid tuning must parse");
            assert_eq!(runtime.adaptive_tuning, expected, "value {value:?}");
        }
    }

    #[test]
    fn test_adaptive_tuning_is_matched_exactly() {
        for value in ["ENABLED", "Disabled", " enabled", "disabled "] {
            let error = yaml::from_str::<Runtime>(&format!("adaptive_tuning: \"{value}\"\n"))
                .expect_err("only the exact schema values may load");
            assert!(
                error.to_string().contains(&invalid_tuning_message(value)),
                "unexpected error for {value:?}: {error}"
            );
        }
    }

    #[test]
    fn test_adaptive_tuning_invalid_value_fails_load() {
        let error = yaml::from_str::<Runtime>("adaptive_tuning: enablde\n")
            .expect_err("an invalid tuning value must fail the load");
        assert!(
            error
                .to_string()
                .contains(&invalid_tuning_message("enablde")),
            "unexpected error: {error}"
        );
        assert_eq!(
            invalid_tuning_message("enablde"),
            "Invalid `runtime.adaptive_tuning` value 'enablde': expected `enabled` or `disabled`. See: https://spiceai.org/docs/reference/spicepod/runtime"
        );
    }

    #[test]
    fn test_adaptive_tuning_rejects_non_string_scalars_with_the_documented_message() {
        for (yaml_value, rendered) in [("true", "true"), ("false", "false"), ("1", "1")] {
            let error = yaml::from_str::<Runtime>(&format!("adaptive_tuning: {yaml_value}\n"))
                .expect_err("a non-string value must fail the load");
            assert!(
                error
                    .to_string()
                    .contains(&invalid_tuning_message(rendered)),
                "unexpected error for {yaml_value}: {error}"
            );
        }
    }

    #[test]
    fn test_adaptive_tuning_rejects_non_string_json_scalars_with_the_documented_message() {
        for (json_value, rendered) in [
            ("true", "true"),
            ("false", "false"),
            ("1", "1"),
            ("1.5", "1.5"),
        ] {
            let error =
                serde_json::from_str::<Runtime>(&format!(r#"{{"adaptive_tuning": {json_value}}}"#))
                    .expect_err("a non-string value must fail the load");
            assert!(
                error
                    .to_string()
                    .contains(&invalid_tuning_message(rendered)),
                "unexpected error for {json_value}: {error}"
            );
        }
    }

    #[test]
    fn test_runtime_params_adaptive_tuning_does_not_enable_it() {
        let runtime: Runtime = yaml::from_str("params:\n  adaptive_tuning: enabled\n")
            .expect("an unrecognized runtime param must still parse");
        assert_eq!(runtime.adaptive_tuning, AdaptiveTuning::Disabled);
    }

    #[test]
    fn test_adaptive_tuning_serializes_only_when_set() {
        let enabled = Runtime {
            adaptive_tuning: AdaptiveTuning::Enabled,
            ..Runtime::default()
        };
        let yaml = yaml::to_string(&enabled).expect("serialize");
        assert!(yaml.contains("adaptive_tuning: enabled"), "{yaml}");
        let yaml = yaml::to_string(&Runtime::default()).expect("serialize");
        assert!(!yaml.contains("adaptive_tuning"), "{yaml}");
    }

    #[test]
    fn test_retired_tuning_param_warning_text() {
        let params = HashMap::from([("cayenne_tuning".to_string(), "enabled".to_string())]);
        assert_eq!(
            retired_tuning_param_warnings(
                "dataset",
                "orders",
                &params,
                RETIRED_DATASET_TUNING_PARAMS
            ),
            vec!["Dataset 'orders' sets `cayenne_tuning`, which is no longer a dataset parameter, so it has no effect. Set `runtime.adaptive_tuning` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string()]
        );
        let params = HashMap::from([("cayenne_goal_freshness".to_string(), "5s".to_string())]);
        assert_eq!(
            retired_tuning_param_warnings(
                "dataset",
                "orders",
                &params,
                RETIRED_DATASET_TUNING_PARAMS
            ),
            vec!["Dataset 'orders' sets `cayenne_goal_freshness`, which is no longer a dataset parameter, so it has no effect. Set `runtime.params.target_freshness` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string()]
        );
        let params = HashMap::from([
            ("tuning".to_string(), "enabled".to_string()),
            ("goal_freshness".to_string(), "5s".to_string()),
            ("cayenne_goal_qph".to_string(), "100".to_string()),
            ("goal_qph".to_string(), "100".to_string()),
        ]);
        assert_eq!(
            retired_tuning_param_warnings(
                "dataset",
                "orders",
                &params,
                RETIRED_DATASET_TUNING_PARAMS
            ),
            vec![
                "Dataset 'orders' sets `tuning`, which is no longer a dataset parameter, so it has no effect. Set `runtime.adaptive_tuning` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string(),
                "Dataset 'orders' sets `goal_freshness`, which is no longer a dataset parameter, so it has no effect. Set `runtime.params.target_freshness` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string(),
                "Dataset 'orders' sets `cayenne_goal_qph`, which is no longer a dataset parameter, so it has no effect. Set `runtime.params.target_qph` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string(),
                "Dataset 'orders' sets `goal_qph`, which is no longer a dataset parameter, so it has no effect. Set `runtime.params.target_qph` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string(),
            ]
        );
        let params = HashMap::from([("cayenne_tuning".to_string(), "disabled".to_string())]);
        assert_eq!(
            retired_tuning_param_warnings("catalog", "lake", &params, RETIRED_CATALOG_TUNING_PARAMS),
            vec!["Catalog 'lake' sets `cayenne_tuning`, which is no longer a catalog parameter, so it has no effect. Set `runtime.adaptive_tuning` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string()]
        );
        let params = HashMap::from([
            ("cayenne_goal_freshness".to_string(), "5s".to_string()),
            ("goal_qph".to_string(), "100".to_string()),
        ]);
        assert_eq!(
            retired_tuning_param_warnings("catalog", "lake", &params, RETIRED_CATALOG_TUNING_PARAMS),
            vec![
                "Catalog 'lake' sets `cayenne_goal_freshness`, which is no longer a catalog parameter, so it has no effect. Set `runtime.params.target_freshness` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string(),
                "Catalog 'lake' sets `goal_qph`, which is no longer a catalog parameter, so it has no effect. Set `runtime.params.target_qph` instead. See: https://spiceai.org/docs/reference/spicepod/runtime".to_string(),
            ]
        );
        assert_eq!(
            retired_tuning_param_warnings(
                "dataset",
                "orders",
                &HashMap::new(),
                RETIRED_DATASET_TUNING_PARAMS
            ),
            [] as [String; 0]
        );
    }

    #[test]
    fn test_renamed_runtime_param_warning_text() {
        assert_eq!(
            renamed_runtime_param_warning("cayenne_goal_freshness", "target_freshness"),
            "`runtime.params.cayenne_goal_freshness` has been renamed, so it has no effect. Set `runtime.params.target_freshness` instead. See: https://spiceai.org/docs/reference/spicepod/runtime"
        );
    }

    #[test]
    fn test_metric_prefix_parsing() {
        let yaml = r#"
            telemetry:
                metric_prefix: "spiceai."
                otel_exporter:
                    endpoint: otel-collector
        "#;
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.telemetry.metric_prefix.as_deref(), Some("spiceai."));
    }

    #[test]
    fn test_metric_prefix_underscore_separator_accepted() {
        let yaml = r#"
            telemetry:
                metric_prefix: "spiceai_"
        "#;
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.telemetry.metric_prefix.as_deref(), Some("spiceai_"));
    }

    #[test]
    fn test_metric_prefix_empty_accepted() {
        let yaml = r#"
            telemetry:
                metric_prefix: ""
        "#;
        let runtime: Runtime = yaml::from_str(yaml).expect("empty metric_prefix must parse");
        assert_eq!(runtime.telemetry.metric_prefix.as_deref(), Some(""));
        validate_metric_prefix("").expect("empty metric_prefix must be valid");
    }

    #[test]
    fn test_metric_prefix_leading_digit_rejected() {
        let yaml = r#"
            telemetry:
                metric_prefix: "1spice."
        "#;
        let result: Result<Runtime, _> = yaml::from_str(yaml);
        let err = result.expect_err("leading digit metric_prefix must fail to parse");
        assert!(
            err.to_string().contains("must start with an ASCII letter"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_metric_prefix_invalid_characters_rejected() {
        for invalid in ["spice ai.", "spiceai:", "spiceai@", "spiceai🚀."] {
            let yaml = format!(
                r#"
            telemetry:
                metric_prefix: "{invalid}"
        "#
            );
            let result: Result<Runtime, _> = yaml::from_str(&yaml);
            let err = result.expect_err("metric_prefix with invalid characters must fail to parse");
            assert!(
                err.to_string().contains("invalid character"),
                "unexpected error for '{invalid}': {err}"
            );
        }
    }

    #[test]
    fn test_metric_prefix_too_long_rejected() {
        let too_long = format!("{}{}", "a", "x".repeat(METRIC_PREFIX_MAX_LEN));
        assert_eq!(too_long.chars().count(), METRIC_PREFIX_MAX_LEN + 1);
        let yaml = format!(
            r#"
            telemetry:
                metric_prefix: "{too_long}"
        "#
        );
        let result: Result<Runtime, _> = yaml::from_str(&yaml);
        let err = result.expect_err("overlong metric_prefix must fail to parse");
        assert!(
            err.to_string().contains("exceeds the maximum"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_metric_prefix_non_ascii_reports_invalid_character_not_length() {
        // Multi-byte UTF-8 must fail on character validity, not a misleading
        // byte-length overflow (🚀 is 4 UTF-8 bytes).
        let err = validate_metric_prefix("spiceai🚀.")
            .expect_err("non-ASCII metric_prefix must be rejected");
        assert!(
            err.contains("invalid character"),
            "expected invalid-character error, got: {err}"
        );
        assert!(
            !err.contains("exceeds the maximum"),
            "non-ASCII must not be reported as a length error: {err}"
        );
    }

    #[test]
    fn test_metric_prefix_error_keeps_control_chars_on_one_line() {
        let err = validate_metric_prefix("spice\nai.")
            .expect_err("control characters in metric_prefix must be rejected");
        assert!(
            !err.contains('\n'),
            "error must stay on one line when prefix contains newlines: {err:?}"
        );
        assert!(
            err.contains("spice\\nai."),
            "prefix must be debug-escaped in the error: {err}"
        );
    }

    #[test]
    fn test_validate_metric_prefix_accepts_otel_charset() {
        let max_len = "a".repeat(METRIC_PREFIX_MAX_LEN);
        for valid in ["spiceai.", "spiceai_", "a", "A-B/c_d.e", max_len.as_str()] {
            validate_metric_prefix(valid)
                .unwrap_or_else(|e| panic!("expected '{valid}' to be valid: {e}"));
        }
    }

    #[test]
    fn test_validate_metric_prefix_rejects_prometheus_colon() {
        // Prometheus reserves ':' for recording rules; OTel instrument syntax
        // also disallows it. Keep both backends happy by rejecting colons.
        let err = validate_metric_prefix("spice:ai.")
            .expect_err("colon in metric_prefix must be rejected");
        assert!(err.contains("invalid character"));
    }

    #[test]
    fn test_otel_exporter_push_interval_duration_parsing() {
        let config = OtelExporterConfig {
            enabled: true,
            endpoint: Some("otel-collector".to_string()),
            push_interval: "30s".to_string(),
            metrics: vec![],
            headers: HashMap::new(),
            temporality: OtelTemporality::default(),
            signals: default_otel_signals(),
        };
        let duration = config
            .push_interval_duration()
            .expect("should parse duration");
        assert_eq!(duration, std::time::Duration::from_secs(30));

        let config_minutes = OtelExporterConfig {
            enabled: true,
            endpoint: Some("otel-collector".to_string()),
            push_interval: "5m".to_string(),
            metrics: vec![],
            headers: HashMap::new(),
            temporality: OtelTemporality::default(),
            signals: default_otel_signals(),
        };
        let duration = config_minutes
            .push_interval_duration()
            .expect("should parse duration");
        assert_eq!(duration, std::time::Duration::from_mins(5));

        let config_hours = OtelExporterConfig {
            enabled: true,
            endpoint: Some("otel-collector".to_string()),
            push_interval: "1h".to_string(),
            metrics: vec![],
            headers: HashMap::new(),
            temporality: OtelTemporality::default(),
            signals: default_otel_signals(),
        };
        let duration = config_hours
            .push_interval_duration()
            .expect("should parse duration");
        assert_eq!(duration, std::time::Duration::from_hours(1));

        // Sub-second intervals should also work
        let config_ms = OtelExporterConfig {
            enabled: true,
            endpoint: Some("otel-collector".to_string()),
            push_interval: "500ms".to_string(),
            metrics: vec![],
            headers: HashMap::new(),
            temporality: OtelTemporality::default(),
            signals: default_otel_signals(),
        };
        let duration = config_ms
            .push_interval_duration()
            .expect("should parse sub-second duration");
        assert_eq!(duration, std::time::Duration::from_millis(500));
    }

    #[test]
    fn test_otel_exporter_push_interval_zero_fails() {
        let config = OtelExporterConfig {
            enabled: true,
            endpoint: Some("otel-collector".to_string()),
            push_interval: "0s".to_string(),
            metrics: vec![],
            headers: HashMap::new(),
            temporality: OtelTemporality::default(),
            signals: default_otel_signals(),
        };
        let result = config.push_interval_duration();
        assert!(result.is_err());
        let Err(err) = result else {
            panic!("Expected error");
        };
        assert!(err.to_string().contains("greater than 0"));
    }

    #[test]
    fn test_otel_exporter_push_interval_invalid_fails() {
        let config = OtelExporterConfig {
            enabled: true,
            endpoint: Some("otel-collector".to_string()),
            push_interval: "invalid".to_string(),
            metrics: vec![],
            headers: HashMap::new(),
            temporality: OtelTemporality::default(),
            signals: default_otel_signals(),
        };
        let err = config
            .push_interval_duration()
            .expect_err("Expected an error for invalid push_interval");
        // The parse failure, naming the setting and its value, with the duration
        // parser's own reason after it.
        let parse_error = duration_parse::parse_duration("invalid")
            .expect_err("the duration parser rejects the same value");
        assert_eq!(
            err.to_string(),
            format!("Failed to parse 'push_interval' value 'invalid': {parse_error}")
        );
    }

    #[test]
    fn test_telemetry_config_without_otel_exporter() {
        let yaml = r"
            telemetry:
                enabled: true
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert!(runtime.telemetry.otel_exporter.is_none());
    }

    fn otel_exporter_from(yaml: &str) -> Result<OtelExporterConfig, String> {
        yaml::from_str::<Runtime>(yaml)
            .map_err(|e| e.to_string())
            .map(|runtime| {
                runtime
                    .telemetry
                    .otel_exporter
                    .expect("otel_exporter should be present")
            })
    }

    /// A Spicepod written before `signals` existed must keep sending metrics
    /// and nothing else.
    #[test]
    fn test_otel_exporter_signals_default_to_metrics_only() {
        let config = otel_exporter_from(
            r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
        ",
        )
        .expect("an exporter without signals must parse");
        assert_eq!(config.signals, vec![OtelSignal::Metrics]);
        assert!(config.exports(OtelSignal::Metrics));
        assert!(!config.exports(OtelSignal::Logs));
    }

    #[test]
    fn test_otel_exporter_signals_parsing() {
        for (raw, metrics, logs) in [
            ("[metrics, logs]", true, true),
            ("[logs]", false, true),
            ("[metrics]", true, false),
        ] {
            let config = otel_exporter_from(&format!(
                "
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
                    signals: {raw}
        "
            ))
            .unwrap_or_else(|e| panic!("signals {raw} must parse: {e}"));
            assert_eq!(
                config.exports(OtelSignal::Metrics),
                metrics,
                "signals={raw}"
            );
            assert_eq!(config.exports(OtelSignal::Logs), logs, "signals={raw}");
        }
    }

    #[test]
    fn test_otel_exporter_empty_signals_rejected() {
        let err = otel_exporter_from(
            r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
                    signals: []
        ",
        )
        .expect_err("an exporter with nothing to send must be rejected");
        assert_eq!(
            err,
            "runtime.telemetry.otel_exporter.signals is empty, so the exporter has nothing to send. List 'metrics', 'logs', or both, or remove 'otel_exporter'. See: https://spiceai.org/docs/reference/spicepod/runtime#runtimetelemetryotel_exporter"
        );
    }

    #[test]
    fn test_otel_exporter_unknown_signal_rejected() {
        let err = otel_exporter_from(
            r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
                    signals: [metrics, traces]
        ",
        )
        .expect_err("a signal the exporter cannot send must be rejected");
        assert_eq!(
            err,
            "unknown variant `traces`, expected `metrics` or `logs`"
        );
    }

    /// Without `endpoint` the exporter still parses, so the standard
    /// `OTEL_EXPORTER_OTLP_*` variables can supply the address.
    #[test]
    fn test_otel_exporter_endpoint_optional() {
        let config = otel_exporter_from(
            r"
            telemetry:
                otel_exporter:
                    signals: [logs]
        ",
        )
        .expect("an exporter without endpoint must parse");
        assert_eq!(config.endpoint, None);
        assert_eq!(config.signals, vec![OtelSignal::Logs]);
    }

    #[test]
    fn test_otel_exporter_enabled_default() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert!(otel_config.enabled); // default is true
    }

    #[test]
    fn test_otel_exporter_disabled() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    enabled: false
                    endpoint: otel-collector
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert!(!otel_config.enabled);
    }

    #[test]
    fn test_otel_exporter_with_metrics_whitelist() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector:4317
                    metrics:
                        - requests_total
                        - request_duration_seconds
                        - active_connections
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(otel_config.metrics.len(), 3);
        assert!(otel_config.metrics.contains(&"requests_total".to_string()));
        assert!(
            otel_config
                .metrics
                .contains(&"request_duration_seconds".to_string())
        );
        assert!(
            otel_config
                .metrics
                .contains(&"active_connections".to_string())
        );
    }

    #[test]
    fn test_otel_exporter_without_metrics_whitelist() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector:4317
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(otel_config.metrics, [] as [String; 0]); // no whitelist means all metrics
    }

    #[test]
    fn test_otel_exporter_with_telemetry_properties() {
        let yaml = r"
            telemetry:
                enabled: true
                properties:
                    environment: production
                    team: platform
                otel_exporter:
                    endpoint: otel-collector:4317
                    push_interval: 45s
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");

        assert!(runtime.telemetry.enabled);
        assert_eq!(
            runtime.telemetry.properties.get("environment"),
            Some(&"production".to_string())
        );
        assert_eq!(
            runtime.telemetry.properties.get("team"),
            Some(&"platform".to_string())
        );

        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(otel_config.endpoint.as_deref(), Some("otel-collector:4317"));
        assert_eq!(otel_config.push_interval, "45s");
    }

    #[test]
    fn test_otel_exporter_with_headers() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: https://otel.datadoghq.com/v1/metrics
                    push_interval: 30s
                    headers:
                        DD-API-KEY: my-api-key
                        X-Custom-Header: custom-value
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(
            otel_config.endpoint.as_deref(),
            Some("https://otel.datadoghq.com/v1/metrics")
        );
        assert_eq!(otel_config.headers.len(), 2);
        assert_eq!(
            otel_config.headers.get("DD-API-KEY"),
            Some(&"my-api-key".to_string())
        );
        assert_eq!(
            otel_config.headers.get("X-Custom-Header"),
            Some(&"custom-value".to_string())
        );
    }

    #[test]
    fn test_otel_exporter_headers_default_empty() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: otel-collector:4317
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert!(otel_config.headers.is_empty());
    }

    #[test]
    fn test_otel_exporter_with_secret_template_in_headers() {
        let yaml = r"
            telemetry:
                otel_exporter:
                    endpoint: https://otel.datadoghq.com/v1/metrics
                    headers:
                        DD-API-KEY: ${secrets:dd_api_key}
                        Authorization: Basic ${secrets:grafana_auth}
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let otel_config = runtime
            .telemetry
            .otel_exporter
            .expect("otel_exporter should be present");
        assert_eq!(otel_config.headers.len(), 2);
        assert_eq!(
            otel_config.headers.get("DD-API-KEY"),
            Some(&"${secrets:dd_api_key}".to_string())
        );
        assert_eq!(
            otel_config.headers.get("Authorization"),
            Some(&"Basic ${secrets:grafana_auth}".to_string())
        );
    }

    #[test]
    fn test_results_cache_backward_compat_migration() {
        // Test that deprecated `results_cache` is migrated to `caching.sql_results`
        let yaml = r"
            results_cache:
                enabled: true
                item_ttl: 5s
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let sql_results = runtime
            .caching
            .sql_results
            .expect("sql_results should be migrated from results_cache");
        assert!(sql_results.enabled);
        assert_eq!(sql_results.item_ttl, Some("5s".to_string()));

        // Test that `caching.sql_results` takes priority over deprecated `results_cache`
        let yaml = r"
            results_cache:
                enabled: false
                item_ttl: 10s
            caching:
                sql_results:
                    enabled: true
                    item_ttl: 30s
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let sql_results = runtime
            .caching
            .sql_results
            .expect("sql_results should be present");
        assert!(
            sql_results.enabled,
            "caching.sql_results should take priority"
        );
        assert_eq!(sql_results.item_ttl, Some("30s".to_string()));
    }

    #[test]
    fn test_runtime_ready_state_default() {
        let yaml = r"
            caching:
              sql_results:
                enabled: true
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.ready_state, RuntimeReadyState::OnLoad);
    }

    #[test]
    fn test_runtime_ready_state_on_registration() {
        let yaml = r"
            ready_state: on_registration
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert_eq!(runtime.ready_state, RuntimeReadyState::OnRegistration);
    }

    #[test]
    fn test_runtime_functions_disabled_by_default() {
        let runtime: Runtime = yaml::from_str("{}").expect("Failed to parse Runtime");
        assert!(!runtime.functions.enabled);
    }

    #[test]
    fn test_runtime_functions_can_be_enabled() {
        let yaml = r"
            functions:
                enabled: true
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        assert!(runtime.functions.enabled);
    }

    #[test]
    fn test_deserialize_mcp_config_bare_hostnames() {
        // Bare hostnames (default-like usage).
        let yaml = r"
            mcp:
              allowed_hosts:
                - localhost
                - 127.0.0.1
                - '::1'
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let mcp = runtime.mcp.expect("mcp section should be present");
        let hosts = mcp.allowed_hosts.expect("allowed_hosts should be set");
        assert_eq!(hosts, vec!["localhost", "127.0.0.1", "::1"]);
    }

    #[test]
    fn test_deserialize_mcp_config_host_port_pairs() {
        // host:port pair format.
        let yaml = r"
            mcp:
              allowed_hosts:
                - 'example.com:8090'
                - 'localhost:9000'
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let mcp = runtime.mcp.expect("mcp section should be present");
        let hosts = mcp.allowed_hosts.expect("allowed_hosts should be set");
        assert_eq!(hosts, vec!["example.com:8090", "localhost:9000"]);
    }

    #[test]
    fn test_deserialize_mcp_config_full_origin_urls() {
        // Full origin URL format.
        let yaml = r"
            mcp:
              allowed_hosts:
                - 'https://example.com'
                - 'http://app.internal:8080'
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let mcp = runtime.mcp.expect("mcp section should be present");
        let hosts = mcp.allowed_hosts.expect("allowed_hosts should be set");
        assert_eq!(
            hosts,
            vec!["https://example.com", "http://app.internal:8080"]
        );
    }

    #[test]
    fn test_deserialize_mcp_config_wildcard() {
        // Wildcard disables host checking.
        let yaml = r"
            mcp:
              allowed_hosts:
                - '*'
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let mcp = runtime.mcp.expect("mcp section should be present");
        let hosts = mcp.allowed_hosts.expect("allowed_hosts should be set");
        assert_eq!(hosts, vec!["*"]);
    }

    #[test]
    fn test_deserialize_tls_client_auth_default_none() {
        // The bare TLS section omits `client_auth_mode` — it should
        // deserialize to `None` and the default mode at use sites
        // should be `ClientAuthMode::None`.
        let yaml = r"
            tls:
              enabled: true
              certificate_file: /etc/spice/tls/server.crt
              key_file: /etc/spice/tls/server.key
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let tls = runtime.tls.expect("tls section should be present");
        assert!(tls.client_auth_mode.is_none());
        assert!(tls.client_auth_ca_file.is_none());
        assert!(tls.client_auth_ca.is_none());
        // Sanity: the enum's `Default` is `None`.
        assert_eq!(ClientAuthMode::default(), ClientAuthMode::None);
    }

    #[test]
    fn test_deserialize_tls_client_auth_required_with_ca() {
        let yaml = r"
            tls:
              enabled: true
              certificate_file: /etc/spice/tls/server.crt
              key_file: /etc/spice/tls/server.key
              client_auth_mode: required
              client_auth_ca_file: /etc/spice/tls/client-ca.crt
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let tls = runtime.tls.expect("tls section should be present");
        assert_eq!(tls.client_auth_mode, Some(ClientAuthMode::Required));
        assert_eq!(
            tls.client_auth_ca_file.as_deref(),
            Some("/etc/spice/tls/client-ca.crt")
        );
    }

    #[test]
    fn test_deserialize_tls_client_auth_request_with_ca() {
        let yaml = r"
            tls:
              enabled: true
              certificate_file: /etc/spice/tls/server.crt
              key_file: /etc/spice/tls/server.key
              client_auth_mode: request
              client_auth_ca_file: /etc/spice/tls/client-ca.crt
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let tls = runtime.tls.expect("tls section should be present");
        assert_eq!(tls.client_auth_mode, Some(ClientAuthMode::Request));
    }

    #[test]
    fn test_deserialize_tls_client_auth_inline_ca() {
        let yaml = r"
            tls:
              enabled: true
              certificate_file: /etc/spice/tls/server.crt
              key_file: /etc/spice/tls/server.key
              client_auth_mode: required
              client_auth_ca: |
                -----BEGIN CERTIFICATE-----
                MIIBhTCCASug...
                -----END CERTIFICATE-----
        ";
        let runtime: Runtime = yaml::from_str(yaml).expect("Failed to parse Runtime");
        let tls = runtime.tls.expect("tls section should be present");
        assert_eq!(tls.client_auth_mode, Some(ClientAuthMode::Required));
        assert!(
            tls.client_auth_ca
                .as_deref()
                .is_some_and(|ca| ca.contains("BEGIN CERTIFICATE"))
        );
        assert!(tls.client_auth_ca_file.is_none());
    }

    #[test]
    fn test_deserialize_tls_client_auth_unknown_mode_rejected() {
        // Validates `#[serde(rename_all = "snake_case", deny_unknown_fields)]`
        // by feeding a non-existent variant. This is the operator-typo
        // guard that ensures `client_auth_mode: requuired` doesn't
        // silently fall through to the default `none`.
        let yaml = r"
            tls:
              enabled: true
              certificate_file: /etc/spice/tls/server.crt
              key_file: /etc/spice/tls/server.key
              client_auth_mode: requuired
        ";
        let result: Result<Runtime, _> = yaml::from_str(yaml);
        assert_eq!(
            result
                .expect_err("expected unknown client_auth_mode value to be rejected")
                .to_string(),
            "unknown variant `requuired`, expected one of `none`, `request`, `required`"
        );
    }

    #[test]
    fn mcp_allowed_origins_default_wildcard_expands_to_localhost() {
        let origins = CorsConfig::default().mcp_allowed_origins();
        assert!(
            origins.iter().any(|origin| origin == "http://localhost:*"),
            "default CORS * must expand to localhost defaults, got {origins:?}"
        );
        assert!(
            !origins.is_empty(),
            "default CORS * must not leave the rmcp Origin list empty"
        );
        assert!(
            !origins.iter().any(|origin| origin == "*"),
            "rmcp does not treat * as a wildcard Origin, got {origins:?}"
        );
    }

    #[test]
    fn mcp_allowed_origins_defaults_use_any_port_suffix() {
        let origins = CorsConfig::default().mcp_allowed_origins();
        assert_eq!(
            origins,
            vec![
                "http://localhost:*".to_string(),
                "http://127.0.0.1:*".to_string(),
                "http://[::1]:*".to_string(),
                "https://localhost:*".to_string(),
                "https://127.0.0.1:*".to_string(),
                "https://[::1]:*".to_string(),
            ],
            "default MCP origins must use rmcp's `:*` any-port suffix"
        );
        assert!(
            origins.iter().all(|origin| origin.ends_with(":*")),
            "no default MCP origin may be portless, got {origins:?}"
        );
    }

    #[test]
    fn mcp_allowed_origins_wildcard_expands_to_localhost() {
        let cors = CorsConfig {
            enabled: true,
            allowed_origins: vec!["*".to_string()],
        };
        let origins = cors.mcp_allowed_origins();
        assert!(
            origins.iter().any(|origin| origin == "http://localhost:*"),
            "CORS * must expand to localhost defaults, got {origins:?}"
        );
        assert!(
            !origins.is_empty(),
            "CORS * must not leave the rmcp Origin list empty"
        );
    }

    #[test]
    fn mcp_allowed_origins_empty_list_expands_to_localhost() {
        let cors = CorsConfig {
            enabled: true,
            allowed_origins: vec![],
        };
        let origins = cors.mcp_allowed_origins();
        assert!(
            origins.iter().any(|origin| origin == "http://localhost:*"),
            "empty CORS list (no *) must expand to localhost defaults, got {origins:?}"
        );
        assert!(
            !origins.iter().any(|origin| origin == "*"),
            "rmcp does not treat * as a wildcard Origin, got {origins:?}"
        );
    }

    #[test]
    fn mcp_allowed_origins_concrete_list_is_used_as_is() {
        let cors = CorsConfig {
            enabled: true,
            allowed_origins: vec!["https://app.example.com".to_string()],
        };
        assert_eq!(
            cors.mcp_allowed_origins(),
            vec!["https://app.example.com".to_string()]
        );
    }

    #[test]
    fn runtime_state_folder_joins_the_folder_to_the_location() {
        for (location, expected) in [
            ("s3://my-bucket/spice/", "s3://my-bucket/spice/snapshots/"),
            ("s3://my-bucket/spice", "s3://my-bucket/spice/snapshots/"),
            ("s3://my-bucket", "s3://my-bucket/snapshots/"),
            ("s3://my-bucket/", "s3://my-bucket/snapshots/"),
            ("file:///", "file:///snapshots/"),
            (
                "file:///var/spice/state",
                "file:///var/spice/state/snapshots/",
            ),
            (
                "abfss://container@account.dfs.core.windows.net/spice/",
                "abfss://container@account.dfs.core.windows.net/spice/snapshots/",
            ),
            ("abfs://container", "abfs://container/snapshots/"),
            ("gs://bucket/a%20b/", "gs://bucket/a%20b/snapshots/"),
            ("not a url", "not a url/snapshots/"),
        ] {
            assert_eq!(
                runtime_state_folder(location, "snapshots"),
                expected,
                "{location}"
            );
        }
    }

    #[test]
    fn runtime_state_location_holding_is_the_parent_of_the_folder() {
        for (location, expected) in [
            (
                "s3://my-bucket/spice/cluster/",
                Some("s3://my-bucket/spice/"),
            ),
            (
                "s3://my-bucket/spice/cluster",
                Some("s3://my-bucket/spice/"),
            ),
            ("s3://my-bucket/cluster/", Some("s3://my-bucket/")),
            ("file:///var/spice/cluster", Some("file:///var/spice/")),
            ("s3://my-bucket/spice/my-cluster/", None),
            ("s3://my-bucket/spice/", None),
            ("not a url/cluster/", None),
        ] {
            assert_eq!(
                runtime_state_location_holding(location, SCHEDULER_STATE_FOLDER).as_deref(),
                expected,
                "{location}"
            );
            if let Some(parent) = expected {
                assert!(same_folder(
                    &runtime_state_folder(parent, SCHEDULER_STATE_FOLDER),
                    location
                ));
            }
        }
        assert!(same_folder("s3://b/p", "s3://b/p/"));
        assert!(!same_folder("s3://b/p/", "s3://b/q/"));
    }
}
