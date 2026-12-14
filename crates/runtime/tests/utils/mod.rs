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

#![allow(dead_code, clippy::allow_attributes)]

// Accelerator engines are their own crates and self-register through a linkme slice. A
// dev-dependency alone does not put an entry in a test binary — the linker drops the
// unreferenced static — and every integration binary links separately, so each one that
// exercises an engine needs its own reference. `integration.rs`'s
// `accelerator_crates_register_their_engines` guards the mechanism; this is where the
// binaries that share these helpers get it.
use accelerator_cayenne as _;

use std::{
    fmt::Display,
    future::Future,
    sync::{Arc, LazyLock},
    time::Duration,
};

use opentelemetry::{InstrumentationScope, global, trace::TracerProvider as _};
use opentelemetry_sdk::{
    Resource,
    metrics::SdkMeterProvider,
    runtime::TokioCurrentThread,
    trace::{SdkTracerProvider, span_processor_with_async_runtime::BatchSpanProcessor},
};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use runtime::{Runtime, task_history::otel_exporter::TaskHistoryExporter};
use serde::Deserialize;
use spicepod::component::runtime::{TaskHistoryCapturedContext, TaskHistoryCapturedOutput};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::{EnvFilter, Layer, filter, fmt, layer::SubscriberExt};

use arrow::array::RecordBatch;
use chrono::Timelike;
use futures::StreamExt;
use runtime_request_context::{Protocol, RequestContext, RequestContextBuilder, UserAgent};

pub(crate) mod sql_clients;

/// The one `MeterProvider` for the test process, installed before any instrument
/// exists: instruments bind to the provider installed when they are first used, so
/// force this before building a runtime whose metrics a test reads.
pub(crate) static PROMETHEUS: LazyLock<prometheus::Registry> =
    LazyLock::new(install_prometheus_meter_provider);

/// Installs a `MeterProvider` backed by a scrapable Prometheus registry, as
/// `spiced` does for the `--metrics` endpoint.
fn install_prometheus_meter_provider() -> prometheus::Registry {
    let registry = prometheus::Registry::new();

    let exporter = opentelemetry_prometheus::exporter()
        .with_registry(registry.clone())
        .without_scope_info()
        .without_units()
        .without_counter_suffixes()
        .without_target_info()
        .build()
        .expect("to build the prometheus exporter");

    let provider = SdkMeterProvider::builder()
        .with_resource(Resource::builder().build())
        .with_reader(exporter)
        .build();
    global::set_meter_provider(provider);

    registry
}

/// The summed value of counter `name` over the series whose `label` is `value`; `0`
/// before any is recorded.
pub(crate) fn counter_with_label(
    registry: &prometheus::Registry,
    name: &str,
    label: &str,
    value: &str,
) -> f64 {
    metric_value(registry, name, &[(label, value)])
}

/// The sum of `name` over the series that carry every label in `labels`; a histogram
/// counts its samples. `0` before any is recorded.
pub(crate) fn metric_value(
    registry: &prometheus::Registry,
    name: &str,
    labels: &[(&str, &str)],
) -> f64 {
    metric_series(registry, name, labels)
        .iter()
        .map(|(_, value)| value)
        .sum()
}

/// The series of `name` that carry every label in `labels`, as `(labels, value)`; a
/// histogram's value is its sample count.
pub(crate) fn metric_series(
    registry: &prometheus::Registry,
    name: &str,
    labels: &[(&str, &str)],
) -> Vec<(Vec<(String, String)>, f64)> {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .map(|metric| {
            let metric_labels: Vec<(String, String)> = metric
                .get_label()
                .iter()
                .map(|pair| (pair.name().to_string(), pair.value().to_string()))
                .collect();
            let value = match metric.get_histogram().as_ref() {
                // Exact: a sample count is a small integer.
                #[expect(clippy::cast_precision_loss)]
                Some(histogram) => histogram.get_sample_count() as f64,
                None => metric.get_counter().value(),
            };
            (metric_labels, value)
        })
        .filter(|(metric_labels, _)| {
            labels.iter().all(|(name, value)| {
                metric_labels
                    .iter()
                    .any(|(metric_name, metric_value)| metric_name == name && metric_value == value)
            })
        })
        .collect()
}

pub(crate) static TEST_REQUEST_CONTEXT: LazyLock<Arc<RequestContext>> = LazyLock::new(|| {
    Arc::new(
        RequestContext::builder(Protocol::Internal)
            .with_user_agent(UserAgent::from_ua_str(&format!(
                "spiceci/{}",
                env!("CARGO_PKG_VERSION")
            )))
            .build(),
    )
});

pub(crate) async fn runtime_ready_check(rt: &Runtime) {
    runtime_ready_check_with_timeout(rt, Duration::from_mins(2)).await;
}

pub(crate) async fn runtime_ready_check_with_timeout(rt: &Runtime, duration: Duration) {
    assert!(
        wait_until_true(duration, || async { rt.status().is_ready() }).await,
        "the runtime did not become ready within {duration:?} — {}",
        describe_component_statuses(rt)
    );
}

/// Name every registered component and the state it is in.
///
/// The readiness wait elapses identically whether a component failed to load, is
/// still initializing, or was never registered at all, so on its own it says only
/// that the runtime is not ready. `ComponentStatus::Error` carries the message that
/// put the component in that state, so naming the states turns the timeout into the
/// reason for it.
fn describe_component_statuses(rt: &Runtime) -> String {
    let statuses = rt.status().get_all_statuses();
    if statuses.is_empty() {
        return "no components were registered".to_string();
    }

    let mut described: Vec<String> = statuses
        .iter()
        .map(|(component, status)| format!("{component}: {status:?}"))
        .collect();
    // `get_all_statuses` returns a `HashMap`, so sort for a stable message.
    described.sort();
    described.join(", ")
}

pub(crate) async fn runtime_ready_check_with_timeout_err(
    rt: &Runtime,
    duration: Duration,
) -> Result<(), ()> {
    if wait_until_true(duration, || async { rt.status().is_ready() }).await {
        Ok(())
    } else {
        Err(())
    }
}

pub(crate) async fn wait_until_true<F, Fut>(max_wait: Duration, mut f: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let start = std::time::Instant::now();

    while start.elapsed() < max_wait {
        if f().await {
            return true;
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    false
}

/// Returns how long to sleep to land `wait` seconds after the next wall-clock second that
/// is a multiple of `nearest_second`.
///
/// Most callers change something a cron-scheduled refresh should pick up, sleep here, then
/// assert the refresh happened. That only holds when the boundary this targets is one whose
/// tick has not fired yet, so the boundary is always strictly in the future. A reading that
/// already sits on a boundary second therefore counts as a whole period away: that second's
/// tick fired before the caller's change existed, so only the following tick can pick it up
/// (#13759).
///
/// The reading is truncated to whole seconds, so the sleep can end up to a second past
/// the boundary rather than before it. That direction spends none of the caller's grace.
pub(crate) fn time_till_second(nearest_second: u32, wait: Option<u32>) -> Duration {
    time_till_second_at(chrono::Utc::now().second(), nearest_second, wait)
}

/// [`time_till_second`] against a supplied clock reading, so the boundary arithmetic can
/// be checked without waiting for a boundary to come round.
fn time_till_second_at(now_second: u32, nearest_second: u32, wait: Option<u32>) -> Duration {
    // Cron restarts its `*/n` count every minute, so a period that does not divide 60 has
    // a short final gap this arithmetic does not model: `*/7` runs at :56 and then :00,
    // which it would place at :63. Every caller uses 10, 15 or 30; refuse the rest here
    // rather than let a future one sleep through the tick it is waiting for.
    assert!(
        nearest_second > 0 && nearest_second < 60 && 60 % nearest_second == 0,
        "nearest_second must divide 60"
    );

    // In `1..=nearest_second`.
    let till_boundary = nearest_second - now_second % nearest_second;

    Duration::from_secs(u64::from(till_boundary) + u64::from(wait.unwrap_or(0)))
}

#[cfg(test)]
mod time_till_second_tests {
    use super::{Duration, time_till_second_at};

    #[test]
    fn a_reading_between_boundaries_waits_out_the_remainder() {
        assert_eq!(time_till_second_at(7, 15, None), Duration::from_secs(8));
        assert_eq!(
            time_till_second_at(7, 15, Some(5)),
            Duration::from_secs(13),
            "the grace is added to the wait for the boundary, not to the boundary"
        );
    }

    #[test]
    fn a_reading_inside_a_boundary_second_waits_for_the_next_boundary() {
        // The tick at :15 has already run, so a sleep of only the grace ends before the
        // tick that can see the caller's change (#13759, as seen by
        // `acceleration::cron::test_append_cron_schedule`).
        assert_eq!(
            time_till_second_at(15, 15, Some(5)),
            Duration::from_secs(20),
            "a boundary second is behind us, not ahead"
        );
        assert_eq!(time_till_second_at(0, 30, None), Duration::from_secs(30));
        assert_eq!(
            time_till_second_at(30, 30, Some(20)),
            Duration::from_secs(50)
        );
    }

    #[test]
    fn no_reading_waits_longer_than_one_period() {
        // One period is the ceiling the callers' nextest slow-timeout is sized for. 60 is
        // the second chrono reports during a leap second; every accepted period divides
        // it, so it needs no case of its own.
        for nearest in [10_u32, 15, 30] {
            for second in 0..=60 {
                let waited = time_till_second_at(second, nearest, None);
                assert!(
                    waited > Duration::ZERO && waited <= Duration::from_secs(u64::from(nearest)),
                    "second {second} with period {nearest} waited {waited:?}"
                );
            }
        }
    }

    #[test]
    #[should_panic(expected = "nearest_second must divide 60")]
    fn a_period_that_does_not_divide_60_is_refused() {
        let _ = time_till_second_at(59, 7, None);
    }
}

pub(crate) async fn verify_env_secret_exists(secret_name: &str) -> Result<(), String> {
    let mut secrets = runtime_secrets::Secrets::new();
    // Will automatically load `env` as the default
    secrets
        .load_from(&[])
        .await
        .map_err(|err| err.to_string())?;

    secrets
        .get_secret(secret_name)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("Secret {secret_name} not found"))?;

    Ok(())
}

/// The value of `env_var`, or `None` when it is unset or empty.
pub(crate) fn nonempty_env(env_var: &str) -> Option<String> {
    std::env::var(env_var)
        .ok()
        .filter(|value| !value.is_empty())
}

/// A `(param, "${ env:<env_var> }")` pair for an AWS session token, or `None`
/// when `env_var` is unset or empty.
///
/// CI uses short-lived AWS credentials, which need the token. Local runs use
/// static keys without one, and there the parameter is left out so an
/// unresolved `${ env:... }` does not log a missing-secret error.
pub(crate) fn aws_session_token_param(param: &str, env_var: &str) -> Option<(String, String)> {
    nonempty_env(env_var).map(|_| (param.to_string(), format!("${{ env:{env_var} }}")))
}

pub(crate) fn test_request_context() -> Arc<RequestContext> {
    Arc::clone(&TEST_REQUEST_CONTEXT)
}

/// The context of a collector on this machine exporting to a runtime without `runtime.auth`:
/// the local operator, which may write. A test that calls a handler directly, without the
/// listener's auth middleware, runs the call in this context.
pub(crate) fn local_operator_context() -> Arc<RequestContext> {
    use runtime_auth::AuthRequestContext as _;

    let context = Arc::new(RequestContextBuilder::new(Protocol::Flight).build());
    context
        .set_auth_principal(
            Arc::new(runtime_auth::anonymous::LocalPrincipal) as runtime_auth::AuthPrincipalRef
        )
        .expect("auth principal should be set");
    context
}

/// `N` distinct free ports. Every listener stays bound until all `N` are picked, so the
/// operating system cannot return the same port twice.
pub(crate) fn free_ports<const N: usize>() -> [u16; N] {
    let listeners: [std::net::TcpListener; N] = std::array::from_fn(|_| {
        std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port")
    });
    listeners.map(|listener| listener.local_addr().expect("local addr").port())
}

pub(crate) async fn run_query(
    rt: &Arc<Runtime>,
    query: &str,
) -> Result<Vec<RecordBatch>, anyhow::Error> {
    let mut result = rt.datafusion().query_builder(query).build().run().await?;

    let mut results: Vec<RecordBatch> = vec![];
    while let Some(batch) = result.data.next().await {
        results.push(batch?);
    }

    Ok(results)
}

/// The SQL each federated scan in an `EXPLAIN` sends to the remote engine, one
/// per line, and empty when nothing federated.
///
/// `base_sql=` is the only part of a plan that says what the remote engine is
/// asked to evaluate -- the logical plan above it names the `DataFusion`
/// function whether or not it was pushed down -- so a test claiming a call did
/// or did not reach the source reads this rather than the whole plan.
///
/// Returns an error rather than an empty string when the plan will not format:
/// "nothing federated" and "the assertion could not be made" must not look the
/// same to a caller asserting emptiness.
pub(crate) fn pushed_down_sql(plan: &[RecordBatch]) -> Result<String, anyhow::Error> {
    federated_sql(plan, "base_sql=")
}

/// The rest of each federated scan's line after `field` in an `EXPLAIN`, one
/// per line. [`pushed_down_sql`] reads `base_sql=`; a test asserting what an
/// executor's own rewrites send reads `rewritten_executor_sql=`, the last field
/// on that line.
pub(crate) fn federated_sql(plan: &[RecordBatch], field: &str) -> Result<String, anyhow::Error> {
    let rendered = to_pretty_display(plan)?.to_string();
    Ok(rendered
        .split(field)
        .skip(1)
        .map(|tail| tail.split('\n').next().unwrap_or_default().to_string())
        .collect::<Vec<_>>()
        .join("\n"))
}

pub(crate) fn to_pretty_display(batches: &[RecordBatch]) -> Result<impl Display, anyhow::Error> {
    let pretty = arrow::util::pretty::pretty_format_batches(batches)
        .map_err(|e| anyhow::Error::msg(e.to_string()))?;

    Ok(pretty)
}

pub(crate) fn init_tracing_with_task_history(
    default_level: Option<&str>,
    rt: &Runtime,
) -> (DefaultGuard, SdkTracerProvider) {
    init_tracing_with_task_history_captured_context(
        default_level,
        rt,
        TaskHistoryCapturedContext::Truncated,
    )
}

pub(crate) fn init_tracing_with_task_history_captured_context(
    default_level: Option<&str>,
    rt: &Runtime,
    captured_context: TaskHistoryCapturedContext,
) -> (DefaultGuard, SdkTracerProvider) {
    init_tracing_with_task_history_plan_capture(
        default_level,
        rt,
        captured_context,
        spicepod::component::runtime::TaskHistoryCapturedPlan::None,
        None,
        None,
    )
}

/// Like [`init_tracing_with_task_history_captured_context`], but also configures
/// plan capture mode/thresholds on both the exporter and `DataFusion` (for the
/// execution-time `ExplainAnalyze` path).
pub(crate) fn init_tracing_with_task_history_plan_capture(
    default_level: Option<&str>,
    rt: &Runtime,
    captured_context: TaskHistoryCapturedContext,
    captured_plan: spicepod::component::runtime::TaskHistoryCapturedPlan,
    min_plan_duration_ms: Option<f64>,
    min_sql_duration_ms: Option<f64>,
) -> (DefaultGuard, SdkTracerProvider) {
    let filter = match (default_level, std::env::var("SPICED_LOG").ok()) {
        (_, Some(log)) => EnvFilter::new(log),
        (Some(level), None) => EnvFilter::new(level),
        _ => EnvFilter::new("runtime=debug,INFO"),
    };

    let fmt_layer = fmt::layer().with_ansi(true).with_filter(filter);

    rt.datafusion().set_plan_capture_config(
        runtime::datafusion::query::plan_capture::PlanCaptureConfig {
            captured_plan: captured_plan.clone(),
            min_plan_duration_ms,
            min_sql_duration_ms,
        },
    );

    let (ballista_transform, ballista_retention) =
        runtime::datafusion::query::stage_history::BallistaStageMiddleware::pair();
    let query_engine: std::sync::Arc<dyn runtime_query_engine::query_engine::QueryEngine> =
        rt.datafusion();
    let task_history_exporter = TaskHistoryExporter::new(
        query_engine,
        TaskHistoryCapturedOutput::Truncated,
        captured_context,
        min_sql_duration_ms,
        captured_plan,
        min_plan_duration_ms,
        None, // scheduler_id - not in cluster mode for tests
    )
    .with_transform(ballista_transform)
    .with_retention(ballista_retention);

    // Tests hang if we don't use TokioCurrentThread here (similar to https://github.com/open-telemetry/opentelemetry-rust/issues/868)
    let processor = BatchSpanProcessor::builder(task_history_exporter, TokioCurrentThread).build();

    let provider = SdkTracerProvider::builder()
        .with_span_processor(processor)
        .build();

    let scope = InstrumentationScope::builder("task_history")
        .with_version(env!("CARGO_PKG_VERSION"))
        .build();
    let tracer = provider.tracer_with_scope(scope);

    let task_history_layer = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_filter(filter::filter_fn(|metadata| {
            metadata.target() == "task_history"
        }));

    let subscriber = tracing_subscriber::registry()
        .with(fmt_layer)
        .with(task_history_layer);

    let guard = tracing::subscriber::set_default(subscriber);

    (guard, provider)
}

/// Export every finished `task_history` span without blocking the test's runtime.
///
/// `SdkTracerProvider::force_flush` blocks its thread until the batch processor
/// finishes exporting. Under `#[tokio::test]` that thread is the only one driving
/// the runtime, so an export that needs the runtime to make progress stalls until
/// the processor's 30-second timeout, which drops the batch. Flushing from a
/// blocking-pool thread leaves the runtime free to run.
///
/// A flush error is printed rather than returned, so the wait that follows still
/// decides the test, and its failure arrives beside the error that explains it.
pub(crate) async fn flush_task_history(provider: &SdkTracerProvider) {
    let provider = provider.clone();
    match tokio::task::spawn_blocking(move || provider.force_flush()).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => eprintln!("task_history flush failed: {e}"),
        Err(e) => eprintln!("task_history flush task did not complete: {e}"),
    }
}

/// Response structure for xAI models list API
#[derive(Debug, Deserialize)]
struct XaiModelsResponse {
    data: Vec<XaiModel>,
}

#[derive(Debug, Deserialize)]
struct XaiModel {
    id: String,
}

/// Response structure for xAI API errors
#[derive(Debug, Deserialize)]
struct XaiErrorResponse {
    error: Option<XaiError>,
}

#[derive(Debug, Deserialize)]
struct XaiError {
    message: String,
    code: Option<String>,
}

/// Verify that a specific model is available from xAI.
/// This calls the xAI models API directly to check if the model exists.
/// Returns Ok(()) if the model is available, Err with a descriptive message otherwise.
pub(crate) async fn verify_xai_model_available(model_id: &str) -> Result<(), String> {
    let api_key = std::env::var("SPICE_XAI_API_KEY")
        .map_err(|_| "SPICE_XAI_API_KEY environment variable not set".to_string())?;

    let client = reqwest::Client::new();
    let url = format!("https://api.x.ai/v1/models/{model_id}");

    let response = client
        .get(&url)
        .header(AUTHORIZATION, format!("Bearer {api_key}"))
        .header(CONTENT_TYPE, "application/json")
        .send()
        .await
        .map_err(|e| format!("Failed to connect to xAI API: {e}"))?;

    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|e| format!("Failed to read xAI API response: {e}"))?;

    if status.is_success() {
        Ok(())
    } else {
        // Try to parse error response for better error message
        if let Ok(error_resp) = serde_json::from_str::<XaiErrorResponse>(&body)
            && let Some(error) = error_resp.error
        {
            return Err(format!(
                "xAI model '{model_id}' not available: {} (code: {})",
                error.message,
                error.code.unwrap_or_else(|| "unknown".to_string())
            ));
        }
        Err(format!(
            "xAI model '{model_id}' not available (HTTP {status}): {body}"
        ))
    }
}

/// List all available xAI models
pub(crate) async fn list_xai_models() -> Result<Vec<String>, String> {
    let api_key = std::env::var("SPICE_XAI_API_KEY")
        .map_err(|_| "SPICE_XAI_API_KEY environment variable not set".to_string())?;

    let client = reqwest::Client::new();

    let response = client
        .get("https://api.x.ai/v1/models")
        .header(AUTHORIZATION, format!("Bearer {api_key}"))
        .header(CONTENT_TYPE, "application/json")
        .send()
        .await
        .map_err(|e| format!("Failed to connect to xAI API: {e}"))?;

    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|e| format!("Failed to read xAI API response: {e}"))?;

    if status.is_success() {
        let models: XaiModelsResponse = serde_json::from_str(&body)
            .map_err(|e| format!("Failed to parse xAI models response: {e}. Body: {body}"))?;
        Ok(models.data.into_iter().map(|m| m.id).collect())
    } else {
        if let Ok(error_resp) = serde_json::from_str::<XaiErrorResponse>(&body)
            && let Some(error) = error_resp.error
        {
            return Err(format!(
                "Failed to list xAI models: {} (code: {})",
                error.message,
                error.code.unwrap_or_else(|| "unknown".to_string())
            ));
        }
        Err(format!("Failed to list xAI models (HTTP {status}): {body}"))
    }
}

/// How the tests' Anthropic models authenticate. CI sets the workload identity federation IDs
/// (secrets of the `ci` environment), so its models exchange the job's GitHub OIDC token and
/// refresh it; a local run can use an auth token or an API key instead.
#[derive(Clone, Copy)]
enum AnthropicCredential {
    WorkloadIdentity,
    AuthToken,
    ApiKey,
}

/// The audience CI's `OpenAI` workload identity provider expects, unless
/// `OPENAI_WIF_AUDIENCE` names another.
const OPENAI_DEFAULT_AUDIENCE: &str = "https://api.openai.com";

fn env_set(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|value| !value.is_empty())
}

fn env_value(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} environment variable not set"))
}

fn openai_audience() -> String {
    std::env::var("OPENAI_WIF_AUDIENCE")
        .ok()
        .filter(|audience| !audience.is_empty())
        .unwrap_or_else(|| OPENAI_DEFAULT_AUDIENCE.to_string())
}

/// Whether the tests' `OpenAI` models authenticate with workload identity federation: when
/// `OPENAI_IDENTITY_PROVIDER_ID` is set, as in CI, and otherwise with `SPICE_OPENAI_API_KEY`.
fn openai_uses_workload_identity() -> bool {
    env_set("OPENAI_IDENTITY_PROVIDER_ID")
}

/// The secret a test checks for before it calls `OpenAI`.
pub(crate) fn openai_credential_secret() -> &'static str {
    if openai_uses_workload_identity() {
        "OPENAI_IDENTITY_PROVIDER_ID"
    } else {
        "SPICE_OPENAI_API_KEY"
    }
}

fn string_params(params: Vec<(&str, String)>) -> Vec<(String, serde_json::Value)> {
    params
        .into_iter()
        .map(|(key, value)| (key.to_string(), serde_json::Value::String(value)))
        .collect()
}

/// The params that authenticate an `OpenAI` model or embedding.
pub(crate) fn openai_credential_params() -> Vec<(String, serde_json::Value)> {
    string_params(if openai_uses_workload_identity() {
        vec![
            (
                "openai_identity_provider_id",
                "${ secrets:OPENAI_IDENTITY_PROVIDER_ID }".to_string(),
            ),
            (
                "openai_service_account_id",
                "${ secrets:OPENAI_SERVICE_ACCOUNT_ID }".to_string(),
            ),
            ("openai_identity_token_audience", openai_audience()),
        ]
    } else {
        vec![(
            "openai_api_key",
            "${ secrets:SPICE_OPENAI_API_KEY }".to_string(),
        )]
    })
}

/// The bearer token a test sends to `OpenAI` itself: an exchanged workload identity token, or the
/// API key.
async fn openai_bearer() -> Result<String, String> {
    use token_provider::TokenProvider as _;
    use token_provider::workload_identity::{
        Exchange, SubjectTokenSource, WorkloadIdentityTokenProvider,
    };
    if !openai_uses_workload_identity() {
        return env_value("SPICE_OPENAI_API_KEY");
    }
    let source = SubjectTokenSource::github_actions_from_env(openai_audience())
        .map_err(|e| e.to_string())?;
    let provider = WorkloadIdentityTokenProvider::try_new(
        "the tests' OpenAI availability check",
        source,
        Exchange::openai(
            env_value("OPENAI_IDENTITY_PROVIDER_ID")?,
            env_value("OPENAI_SERVICE_ACCOUNT_ID")?,
        ),
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(provider.get_token())
}

/// Verify that a specific model is available from `OpenAI`.
pub(crate) async fn verify_openai_model_available(model_id: &str) -> Result<(), String> {
    let api_key = openai_bearer().await?;

    let client = reqwest::Client::new();
    let url = format!("https://api.openai.com/v1/models/{model_id}");

    let response = client
        .get(&url)
        .header(AUTHORIZATION, format!("Bearer {api_key}"))
        .header(CONTENT_TYPE, "application/json")
        .send()
        .await
        .map_err(|e| format!("Failed to connect to OpenAI API: {e}"))?;

    let status = response.status();

    if status.is_success() {
        Ok(())
    } else {
        let body = response
            .text()
            .await
            .map_err(|e| format!("Failed to read OpenAI API response: {e}"))?;
        Err(format!(
            "OpenAI model '{model_id}' not available (HTTP {status}): {body}"
        ))
    }
}

/// The secret holding a short-lived Anthropic access token, which Anthropic accepts only as a
/// bearer token, so a model sends it as `anthropic_auth_token`.
const ANTHROPIC_AUTH_TOKEN_SECRET: &str = "SPICE_ANTHROPIC_AUTH_TOKEN";

/// The secret holding an Anthropic API key, sent as `anthropic_api_key`.
const ANTHROPIC_API_KEY_SECRET: &str = "SPICE_ANTHROPIC_API_KEY";

/// Workload identity federation when `ANTHROPIC_FEDERATION_RULE_ID` is set, as in CI; otherwise
/// [`ANTHROPIC_AUTH_TOKEN_SECRET`] when it is set, and [`ANTHROPIC_API_KEY_SECRET`] last.
fn anthropic_credential() -> AnthropicCredential {
    if env_set("ANTHROPIC_FEDERATION_RULE_ID") {
        AnthropicCredential::WorkloadIdentity
    } else if env_set(ANTHROPIC_AUTH_TOKEN_SECRET) {
        AnthropicCredential::AuthToken
    } else {
        AnthropicCredential::ApiKey
    }
}

/// The secret a test checks for before it calls Anthropic.
pub(crate) fn anthropic_credential_secret() -> &'static str {
    match anthropic_credential() {
        AnthropicCredential::WorkloadIdentity => "ANTHROPIC_FEDERATION_RULE_ID",
        AnthropicCredential::AuthToken => ANTHROPIC_AUTH_TOKEN_SECRET,
        AnthropicCredential::ApiKey => ANTHROPIC_API_KEY_SECRET,
    }
}

/// The params that authenticate an Anthropic model.
pub(crate) fn anthropic_credential_params() -> Vec<(String, serde_json::Value)> {
    let secret = |name: &str| format!("${{ secrets:{name} }}");
    string_params(match anthropic_credential() {
        AnthropicCredential::WorkloadIdentity => {
            let mut params = vec![
                (
                    "anthropic_federation_rule_id",
                    secret("ANTHROPIC_FEDERATION_RULE_ID"),
                ),
                (
                    "anthropic_organization_id",
                    secret("ANTHROPIC_ORGANIZATION_ID"),
                ),
                (
                    "anthropic_service_account_id",
                    secret("ANTHROPIC_SERVICE_ACCOUNT_ID"),
                ),
            ];
            if env_set("ANTHROPIC_WORKSPACE_ID") {
                params.push(("anthropic_workspace_id", secret("ANTHROPIC_WORKSPACE_ID")));
            }
            params
        }
        AnthropicCredential::AuthToken => {
            vec![("anthropic_auth_token", secret(ANTHROPIC_AUTH_TOKEN_SECRET))]
        }
        AnthropicCredential::ApiKey => {
            vec![("anthropic_api_key", secret(ANTHROPIC_API_KEY_SECRET))]
        }
    })
}

/// The credential a test sends to Anthropic itself, and whether it goes as a bearer token.
async fn anthropic_credential_value() -> Result<(String, bool), String> {
    use token_provider::TokenProvider as _;
    use token_provider::workload_identity::{
        ANTHROPIC_AUDIENCE, Exchange, SubjectTokenSource, WorkloadIdentityTokenProvider,
    };
    match anthropic_credential() {
        AnthropicCredential::WorkloadIdentity => {
            let source = SubjectTokenSource::github_actions_from_env(ANTHROPIC_AUDIENCE)
                .map_err(|e| e.to_string())?;
            let provider = WorkloadIdentityTokenProvider::try_new(
                "the tests' Anthropic availability check",
                source,
                Exchange::anthropic(
                    env_value("ANTHROPIC_FEDERATION_RULE_ID")?,
                    env_value("ANTHROPIC_ORGANIZATION_ID")?,
                    env_value("ANTHROPIC_SERVICE_ACCOUNT_ID")?,
                    std::env::var("ANTHROPIC_WORKSPACE_ID")
                        .ok()
                        .filter(|id| !id.is_empty()),
                ),
            )
            .await
            .map_err(|e| e.to_string())?;
            Ok((provider.get_token(), true))
        }
        AnthropicCredential::AuthToken => Ok((env_value(ANTHROPIC_AUTH_TOKEN_SECRET)?, true)),
        AnthropicCredential::ApiKey => Ok((env_value(ANTHROPIC_API_KEY_SECRET)?, false)),
    }
}

/// Anthropic doesn't have a models list API, so we validate using a minimal messages request.
/// This sends a minimal request to check if the model is accessible.
pub(crate) async fn verify_anthropic_model_available(model_id: &str) -> Result<(), String> {
    let (credential, bearer) = anthropic_credential_value().await?;

    let client = reqwest::Client::new();

    // Send a minimal request to check model availability
    let body = serde_json::json!({
        "model": model_id,
        "max_tokens": 1,
        "messages": [{"role": "user", "content": "hi"}]
    });

    let request = client.post("https://api.anthropic.com/v1/messages");
    let request = if bearer {
        request.bearer_auth(&credential)
    } else {
        request.header("x-api-key", &credential)
    };
    let response = request
        .header("anthropic-version", "2023-06-01")
        .header(CONTENT_TYPE, "application/json")
        .body(body.to_string())
        .send()
        .await
        .map_err(|e| format!("Failed to connect to Anthropic API: {e}"))?;

    let status = response.status();

    if status.is_success() {
        Ok(())
    } else {
        let body = response
            .text()
            .await
            .map_err(|e| format!("Failed to read Anthropic API response: {e}"))?;

        // Check for specific error types
        if status.as_u16() == 404 {
            return Err(format!(
                "Anthropic model '{model_id}' not found. Verify the model identifier is correct."
            ));
        }

        Err(format!(
            "Anthropic model '{model_id}' not available (HTTP {status}): {body}"
        ))
    }
}

/// Verify that a Bedrock model is accessible.
/// Since Bedrock uses AWS SDK authentication, we verify by checking if the model ID
/// matches known Bedrock model patterns.
/// For runtime verification, the actual health check happens when the model is loaded.
pub(crate) fn verify_bedrock_model_available(model_id: &str) -> Result<(), String> {
    // Bedrock model IDs follow specific patterns
    // Examples: amazon.titan-embed-text-v1, anthropic.claude-3-sonnet-20240229-v1:0
    let valid_prefixes = [
        "amazon.",
        "anthropic.",
        "cohere.",
        "meta.",
        "mistral.",
        "ai21.",
        "stability.",
    ];

    // Check if model ID matches any known provider prefix
    if valid_prefixes
        .iter()
        .any(|prefix| model_id.starts_with(prefix))
    {
        // For Bedrock, we rely on AWS SDK authentication at runtime
        // Here we just validate the format is correct
        Ok(())
    } else {
        Err(format!(
            "Bedrock model '{model_id}' does not match known model ID patterns. \
             Expected format: <provider>.<model-name>[-version] \
             (e.g., amazon.titan-embed-text-v1, anthropic.claude-3-sonnet-20240229-v1:0)"
        ))
    }
}

/// Verify models from multiple providers in parallel, failing fast if any model is unavailable.
/// Returns Ok(()) if all models are available, or an error listing all unavailable models.
pub(crate) async fn verify_models_available(
    models: &[(&str, &str)], // Vec of (provider, model_id) tuples
) -> Result<(), String> {
    use futures::future::join_all;

    let futures: Vec<_> = models
        .iter()
        .map(|(provider, model_id)| async move {
            let result = match *provider {
                "openai" => verify_openai_model_available(model_id).await,
                "anthropic" => verify_anthropic_model_available(model_id).await,
                "xai" => verify_xai_model_available(model_id).await,
                "bedrock" => verify_bedrock_model_available(model_id),
                _ => Err(format!("Unknown provider: {provider}")),
            };
            (format!("{provider}:{model_id}"), result)
        })
        .collect();

    let results = join_all(futures).await;
    let errors: Vec<String> = results
        .into_iter()
        .filter_map(|(model, result)| result.err().map(|e| format!("{model}: {e}")))
        .collect();

    if errors.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "The following models are not available:\n{}",
            errors.join("\n")
        ))
    }
}

/// Helper struct for building model verification lists
pub struct ModelVerificationBuilder {
    models: Vec<(String, String)>,
}

impl ModelVerificationBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self { models: Vec::new() }
    }

    #[must_use]
    pub fn openai(mut self, model_id: &str) -> Self {
        self.models
            .push(("openai".to_string(), model_id.to_string()));
        self
    }

    #[must_use]
    pub fn anthropic(mut self, model_id: &str) -> Self {
        self.models
            .push(("anthropic".to_string(), model_id.to_string()));
        self
    }

    #[must_use]
    pub fn xai(mut self, model_id: &str) -> Self {
        self.models.push(("xai".to_string(), model_id.to_string()));
        self
    }

    #[must_use]
    pub fn bedrock(mut self, model_id: &str) -> Self {
        self.models
            .push(("bedrock".to_string(), model_id.to_string()));
        self
    }

    /// Verify all added models are available
    pub async fn verify(self) -> Result<(), String> {
        let model_refs: Vec<(&str, &str)> = self
            .models
            .iter()
            .map(|(p, m)| (p.as_str(), m.as_str()))
            .collect();
        verify_models_available(&model_refs).await
    }
}

impl Default for ModelVerificationBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Registers all external data connectors for integration tests.
///
/// This function must be called before creating a runtime in tests that use
/// connectors from the extracted crates (e.g., duckdb, postgres, mysql, etc.).
/// Without this, the runtime won't be able to find connectors like "duckdb".
///
/// This function is idempotent - calling it multiple times is safe and efficient
/// as the registration only happens once.
///
/// # Example
///
/// ```ignore
/// #[tokio::test]
/// async fn test_duckdb_connector() {
///     register_test_connectors().await;
///     let rt = Runtime::builder().build().await;
///     // Now duckdb connector is available
/// }
/// ```
pub(crate) async fn register_test_connectors() {
    // Simply register all connectors. This is idempotent since the registry
    // is a HashMap and duplicate inserts just overwrite with the same value.
    // We avoid using OnceCell to prevent any potential async synchronization issues.
    do_register_test_connectors().await;
}

async fn do_register_test_connectors() {
    use runtime::dataconnector::register_connector_factory;

    tracing::debug!("Starting connector registration for tests");

    // Register all connectors - dev-dependencies are always compiled regardless of features
    register_connector_factory(
        connector_clickhouse::CONNECTOR_NAME,
        connector_clickhouse::factory(),
    )
    .await;
    register_connector_factory(
        connector_dynamodb::CONNECTOR_NAME,
        connector_dynamodb::factory(),
    )
    .await;
    register_connector_factory(
        connector_delta_lake::CONNECTOR_NAME,
        connector_delta_lake::factory(),
    )
    .await;
    register_connector_factory(
        connector_dremio::CONNECTOR_NAME,
        connector_dremio::factory(),
    )
    .await;
    register_connector_factory(
        connector_duckdb::CONNECTOR_NAME,
        connector_duckdb::factory(),
    )
    .await;
    register_connector_factory(
        connector_flightsql::CONNECTOR_NAME,
        connector_flightsql::factory(),
    )
    .await;
    register_connector_factory(connector_ftp::CONNECTOR_NAME, connector_ftp::factory()).await;
    register_connector_factory(
        connector_graphql::CONNECTOR_NAME,
        connector_graphql::factory(),
    )
    .await;
    register_connector_factory(connector_imap::CONNECTOR_NAME, connector_imap::factory()).await;
    register_connector_factory(
        connector_mongodb::CONNECTOR_NAME,
        connector_mongodb::factory(),
    )
    .await;
    register_connector_factory(connector_mssql::CONNECTOR_NAME, connector_mssql::factory()).await;
    register_connector_factory(connector_mysql::CONNECTOR_NAME, connector_mysql::factory()).await;
    // Note: connector-odbc is not registered here because it requires the unixODBC system library
    // ODBC tests should use feature gates and run in environments with ODBC installed
    register_connector_factory(
        connector_oracle::CONNECTOR_NAME,
        connector_oracle::factory(),
    )
    .await;
    register_connector_factory(
        connector_postgres::CONNECTOR_NAME,
        connector_postgres::factory(),
    )
    .await;
    register_connector_factory(
        connector_scylladb::CONNECTOR_NAME,
        connector_scylladb::factory(),
    )
    .await;
    register_connector_factory(connector_sftp::CONNECTOR_NAME, connector_sftp::factory()).await;
    register_connector_factory(
        connector_sharepoint::CONNECTOR_NAME,
        connector_sharepoint::factory(),
    )
    .await;
    register_connector_factory(connector_smb::CONNECTOR_NAME, connector_smb::factory()).await;
    register_connector_factory(
        connector_snowflake::CONNECTOR_NAME,
        connector_snowflake::factory(),
    )
    .await;
    register_connector_factory(connector_spark::CONNECTOR_NAME, connector_spark::factory()).await;

    // Connectors extracted into dedicated crates (registered the same way as in `bin/spiced`).
    register_connector_factory(connector_abfs::CONNECTOR_NAME, connector_abfs::factory()).await;
    // Also register the "abfss" prefix (secure variant uses the same factory)
    register_connector_factory("abfss", connector_abfs::factory()).await;
    register_connector_factory(connector_adbc::CONNECTOR_NAME, connector_adbc::factory()).await;
    register_connector_factory(
        connector_cosmosdb::CONNECTOR_NAME,
        connector_cosmosdb::factory(),
    )
    .await;
    register_connector_factory(
        connector_ducklake::CONNECTOR_NAME,
        connector_ducklake::factory(),
    )
    .await;
    register_connector_factory(connector_gcs::CONNECTOR_NAME, connector_gcs::factory()).await;
    // Also register the "gs" prefix alias for GCS
    register_connector_factory("gs", connector_gcs::factory()).await;
    register_connector_factory(connector_git::CONNECTOR_NAME, connector_git::factory()).await;
    register_connector_factory(
        connector_github::CONNECTOR_NAME,
        connector_github::factory(),
    )
    .await;
    // `connector-glue` and `connector-spiceai` register these factories, which live in
    // `runtime`, from crates that depend on `runtime`; registering them here keeps those
    // crates out of `runtime`'s dev-dependencies.
    register_connector_factory(
        "glue",
        runtime::dataconnector::glue::GlueDataConnectorFactory::new_arc(),
    )
    .await;
    register_connector_factory(connector_kafka::CONNECTOR_NAME, connector_kafka::factory()).await;
    register_connector_factory(
        "spice.ai",
        runtime::dataconnector::spiceai::SpiceAIFactory::new_arc(),
    )
    .await;
    // Also register the legacy "spiceai" prefix
    register_connector_factory(
        "spiceai",
        runtime::dataconnector::spiceai::SpiceAIFactory::new_arc(),
    )
    .await;

    tracing::debug!("Completed connector registration for tests");
}

/// Fails the calling test unless it runs in a process of its own.
///
/// nextest runs every test in its own process; plain `cargo test` runs a
/// binary's tests on threads of one process. A test that changes process-global
/// state calls this before changing it, so under `cargo test` it fails with
/// instructions instead of changing the state every neighbouring test runs under.
/// `why` names that state.
pub fn require_process_per_test(why: &str) {
    assert!(
        std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test"),
        "{why}, so it must run in a process of its own. Run it with \
         `cargo nextest run -p runtime --test integration <test name>`: plain \
         `cargo test` runs every test in the binary on threads of one process"
    );
}

/// Whether any `.vortex` file exists under `dir` — the gate a Cayenne test uses to
/// prove its rows reached a file rather than staying in the metastore's inline tier.
pub(crate) fn has_vortex_file(dir: &std::path::Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        if path.is_dir() {
            has_vortex_file(&path)
        } else {
            path.extension().is_some_and(|ext| ext == "vortex")
        }
    })
}
