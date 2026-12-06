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

//! Tasks the AI and search endpoints start join the trace a request's
//! `traceparent` pins.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use app::AppBuilder;
use opentelemetry::trace::{SpanId, TraceId, TracerProvider as _};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SdkTracerProvider, SpanData, SpanExporter},
};
use runtime::{Runtime, auth::EndpointAuth, config::Config};
use tracing_subscriber::{Layer as _, filter, layer::SubscriberExt as _};

use super::LOCALHOST;

#[derive(Debug, Clone, Default)]
struct Captured(Arc<Mutex<Vec<SpanData>>>);

impl SpanExporter for Captured {
    fn export(&self, batch: Vec<SpanData>) -> impl std::future::Future<Output = OTelSdkResult> {
        self.0.lock().expect("capture lock").extend(batch);
        std::future::ready(Ok(()))
    }
}

/// Starts a runtime with no models and no datasets, and returns its HTTP base
/// URL once it reports ready.
async fn start_empty_runtime() -> anyhow::Result<String> {
    // Both listeners are bound before either is dropped, so the two ports differ.
    let flight_listener = std::net::TcpListener::bind(SocketAddr::new(LOCALHOST, 0))?;
    let http_listener = std::net::TcpListener::bind(SocketAddr::new(LOCALHOST, 0))?;
    let flight_port = flight_listener.local_addr()?.port();
    let http_port = http_listener.local_addr()?.port();
    drop(flight_listener);
    drop(http_listener);

    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(AppBuilder::new("trace_join").build())
            .build()
            .await,
    );
    Arc::clone(&rt).load_components().await;
    let api_config = Config::new()
        .with_http_bind_address(SocketAddr::new(LOCALHOST, http_port))
        .with_flight_bind_address(SocketAddr::new(LOCALHOST, flight_port));
    tokio::spawn(async move {
        Box::pin(rt.start_servers(api_config, None, EndpointAuth::default())).await
    });

    let base_url = format!("http://127.0.0.1:{http_port}");
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let status = client
            .get(format!("{base_url}/v1/ready"))
            .send()
            .await
            .map(|r| r.status());
        match status {
            Ok(status) if status.is_success() => return Ok(base_url),
            last if Instant::now() >= deadline => {
                anyhow::bail!("runtime was not ready within 60s; last /v1/ready: {last:?}")
            }
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

/// A chat, responses, messages, decision, NSQL or search request is recorded in
/// the trace its `traceparent` pins, as a child of the caller's span: the
/// handler records the pinned id before anything starts its task span. Were
/// the task numbered by the SDK instead, the task-history exporter would
/// rewrite its rows to the pinned id with a scan of `runtime.task_history` per
/// request.
///
/// A model the runtime does not have, or no searchable dataset, still opens the
/// task, so no model, dataset or credential is needed.
#[tokio::test]
async fn ai_and_search_tasks_join_the_trace_their_traceparent_pins() -> anyhow::Result<()> {
    let captured = Captured::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(captured.clone())
        .build();
    let _tracing = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("trace-join-test"))
                .with_filter(filter::filter_fn(|metadata| {
                    metadata.target() == "task_history"
                })),
        ),
    );

    let base_url = start_empty_runtime().await?;
    let caller = SpanId::from_hex("b7ad6b7169203331").expect("valid span id");
    for (trace_id, path, body, task) in [
        (
            "5b8efff798038103d269b633813fc60c",
            "v1/chat/completions",
            r#"{"model":"none","messages":[{"role":"user","content":"hi"}]}"#,
            "ai_chat",
        ),
        (
            "6e0c63257de34c926f9efcd03927272e",
            "v1/responses",
            r#"{"model":"none","input":"hi"}"#,
            "ai_chat",
        ),
        (
            "7d1f2c3b4a5968778695a4b3c2d1e0f1",
            "v1/messages",
            r#"{"model":"none","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}"#,
            "ai_chat",
        ),
        (
            "8e2a3b4c5d6e7f8091a2b3c4d5e6f708",
            "v1/decisions",
            r#"{"model":"none","input":"x","questions":[{"type":"predicate","instructions":"?"}]}"#,
            "ai_decision",
        ),
        (
            "a04c5d6e7f8091a2b3c4d5e6f708192a",
            "v1/nsql",
            r#"{"model":"none","query":"how many rows?"}"#,
            "nsql",
        ),
        (
            "9f3b4c5d6e7f8091a2b3c4d5e6f70819",
            "v1/search",
            r#"{"text":"hi"}"#,
            "search",
        ),
    ] {
        let trace_id = TraceId::from_hex(trace_id).expect("valid trace id");
        let response = reqwest::Client::new()
            .post(format!("{base_url}/{path}"))
            .header("content-type", "application/json")
            .header("traceparent", format!("00-{trace_id}-{caller}-01"))
            .body(body)
            .send()
            .await?;
        let status = response.status();
        // The task span closes once the response is read to its end.
        let _ = response.text().await;
        provider.force_flush()?;

        let parent = {
            let spans = captured.0.lock().expect("capture lock");
            spans
                .iter()
                .find(|span| span.name == task && span.span_context.trace_id() == trace_id)
                .map(|span| span.parent_span_id)
        };
        let parent = parent.ok_or_else(|| {
            anyhow::anyhow!("{path} ({status}): no `{task}` span in the pinned trace")
        })?;
        assert_eq!(parent, caller, "{path}");
    }
    Ok(())
}
