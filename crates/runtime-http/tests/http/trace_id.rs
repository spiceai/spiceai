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

//! The trace id an HTTP caller reads back for a query.
//!
//! MCP is served over the same HTTP server, and the id is returned by the
//! layer that wraps every route, so these cover it too.

use std::sync::{Arc, Mutex};

use app::AppBuilder;
use opentelemetry::trace::{SpanId, TraceId, TracerProvider as _};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SdkTracerProvider, SpanData, SpanExporter},
};
use reqwest::Client;
use runtime::Runtime;
use runtime_request_context::{
    SPICE_INSTANCE_ID_HEADER, SPICE_TRACE_ID_HEADER as TRACE_ID_HEADER, normalize_trace_id,
};
use tracing_subscriber::{Layer as _, filter, layer::SubscriberExt as _};

use super::start_runtime_http_server;
use crate::utils::{register_test_connectors, runtime_ready_check, test_request_context};
use crate::{configure_test_datafusion, init_tracing};

const PINNED: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

async fn start() -> Result<(Arc<Runtime>, String), String> {
    register_test_connectors().await;
    configure_test_datafusion();

    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(AppBuilder::new("trace_id_test").build())
            .build()
            .await,
    );
    Arc::clone(&rt).load_components().await;
    runtime_ready_check(&rt).await;

    let base_url = start_runtime_http_server(Arc::clone(&rt)).await?;
    Ok((rt, base_url))
}

/// Posts `sql` to `/v1/sql`, returning the response status, the trace id it
/// carried, and the instance it named, if any.
async fn post_sql(
    base_url: &str,
    sql: &str,
    pin: Option<&str>,
) -> (reqwest::StatusCode, String, Option<String>) {
    let mut request = Client::new()
        .post(format!("{base_url}/v1/sql"))
        .body(sql.to_string());
    if let Some(pin) = pin {
        request = request.header(TRACE_ID_HEADER, pin);
    }

    let response = request
        .send()
        .await
        .expect("the request reaches the runtime");
    let status = response.status();
    let trace_id = response
        .headers()
        .get(TRACE_ID_HEADER)
        .unwrap_or_else(|| panic!("the response must carry `{TRACE_ID_HEADER}`"))
        .to_str()
        .expect("a trace id is ASCII")
        .to_string();
    let instance_id = response
        .headers()
        .get(SPICE_INSTANCE_ID_HEADER)
        .map(|value| value.to_str().expect("an instance id is ASCII").to_string());

    (status, trace_id, instance_id)
}

/// A caller that pinned nothing still gets an id back, and a *failing* query
/// gets one too — the id is written by the layer wrapping every route, below
/// the point a handler's error becomes a response, so the query most worth
/// correlating is not the one that loses its id. Each query gets its own. Both
/// also name the instance that served them. A path no route matches and a
/// request from an origin the runtime refuses never reach authentication, so
/// they name no instance.
#[tokio::test]
async fn http_returns_the_trace_id_for_a_query_and_for_a_failure() -> Result<(), String> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (rt, base_url) = start().await?;

            let (status, succeeded, instance) = post_sql(&base_url, "SELECT 1 AS n", None).await;
            assert!(status.is_success(), "SELECT 1 should succeed, got {status}");
            assert_eq!(instance.as_deref(), Some(util::instance_id::instance_id()));
            assert!(
                normalize_trace_id(&succeeded).is_some(),
                "not a usable trace id: `{succeeded}`"
            );

            let (status, failed, instance) =
                post_sql(&base_url, "SELECT * FROM no_such_table", None).await;
            assert!(
                !status.is_success(),
                "a query naming no table should fail, got {status}"
            );
            assert_eq!(
                instance.as_deref(),
                Some(util::instance_id::instance_id()),
                "a failure must name the instance too"
            );
            assert!(
                normalize_trace_id(&failed).is_some(),
                "a failed query must still name an id, got `{failed}`"
            );

            assert_ne!(succeeded, failed, "each query gets its own id");

            let unrouted = Client::new()
                .get(format!("{base_url}/v1/no_such_path"))
                .send()
                .await
                .expect("the request reaches the runtime");
            assert_eq!(unrouted.status(), reqwest::StatusCode::NOT_FOUND);
            assert_eq!(
                unrouted.headers().get(SPICE_INSTANCE_ID_HEADER),
                None,
                "a path that matches no route must not name the instance"
            );

            for probe in ["/health", "/v1/ready"] {
                let response = Client::new()
                    .get(format!("{base_url}{probe}"))
                    .send()
                    .await
                    .expect("the request reaches the runtime");
                assert!(
                    response.status().is_success(),
                    "{probe}: {}",
                    response.status()
                );
                assert_eq!(
                    response.headers().get(SPICE_INSTANCE_ID_HEADER),
                    None,
                    "{probe} is open to anyone, so it must not name the instance"
                );
            }

            let refused_origin = Client::new()
                .post(format!("{base_url}/v1/sql"))
                .header(reqwest::header::ORIGIN, "https://evil.example")
                .body("SELECT 1 AS n")
                .send()
                .await
                .expect("the request reaches the runtime");
            assert_eq!(refused_origin.status(), reqwest::StatusCode::FORBIDDEN);
            assert_eq!(
                refused_origin.headers().get(SPICE_INSTANCE_ID_HEADER),
                None,
                "a request the origin check refused must not name the instance"
            );

            rt.shutdown().await;
            Ok(())
        })
        .await
}

/// A caller that pins an id is told the id it sent, not one of the runtime's.
#[tokio::test]
async fn http_returns_a_pinned_trace_id_unchanged() -> Result<(), String> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (rt, base_url) = start().await?;

            let (status, trace_id, _) = post_sql(&base_url, "SELECT 1 AS n", Some(PINNED)).await;
            assert!(status.is_success(), "SELECT 1 should succeed, got {status}");
            assert_eq!(trace_id, PINNED);

            rt.shutdown().await;
            Ok(())
        })
        .await
}

#[derive(Debug, Clone, Default)]
struct Captured(Arc<Mutex<Vec<SpanData>>>);

impl SpanExporter for Captured {
    fn export(&self, batch: Vec<SpanData>) -> impl std::future::Future<Output = OTelSdkResult> {
        self.0.lock().expect("capture lock").extend(batch);
        std::future::ready(Ok(()))
    }
}

/// The query an HTTP request runs is recorded in the trace its `traceparent`
/// pins, as a child of the caller's span, before its span starts.
/// Were it numbered by the SDK instead, the task-history exporter would rewrite
/// its rows to the pinned id with a scan of `runtime.task_history` per request.
#[tokio::test]
async fn an_http_query_joins_the_trace_its_traceparent_pins() -> Result<(), String> {
    let captured = Captured::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(captured.clone())
        .build();
    let _tracing = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("http-trace-id-test"))
                .with_filter(filter::filter_fn(|metadata| {
                    metadata.target() == "task_history"
                })),
        ),
    );

    test_request_context()
        .scope(async {
            let (rt, base_url) = start().await?;

            let trace_id = TraceId::from_hex(PINNED).expect("valid trace id");
            let caller = SpanId::from_hex("b7ad6b7169203331").expect("valid span id");
            let response = Client::new()
                .post(format!("{base_url}/v1/sql"))
                .header("traceparent", format!("00-{trace_id}-{caller}-01"))
                .body("SELECT 1 AS n")
                .send()
                .await
                .map_err(|e| e.to_string())?;
            assert!(response.status().is_success(), "{}", response.status());
            // The task span closes once the response is read to its end.
            let _ = response.text().await;
            provider.force_flush().map_err(|e| e.to_string())?;

            let parent = {
                let spans = captured.0.lock().expect("capture lock");
                spans
                    .iter()
                    .find(|span| {
                        span.name == "sql_query" && span.span_context.trace_id() == trace_id
                    })
                    .map(|span| span.parent_span_id)
                    .ok_or("no `sql_query` span in the pinned trace")?
            };
            assert_eq!(parent, caller);

            rt.shutdown().await;
            Ok(())
        })
        .await
}
