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

//! Trace export to an OpenTelemetry endpoint: `runtime.telemetry.otel_exporter`
//! with `traces` in `signals`.
//!
//! A built `spiced` sends to an OTLP receiver this test serves, over gRPC for
//! one run and HTTP for another, the way it would send to an OpenTelemetry
//! Collector. Each span is checked against the `runtime.task_history` row of
//! the same task, the record the span is specified to mirror.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use prost::Message as _;

use crate::otel_logs::{STARTUP, Spiced, hex, spawn, spiced_in, typed, unused_local_addr};

/// A trace id a client pins with `spice-trace-id`.
const PINNED: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
/// The trace and span a client's W3C `traceparent` names.
const TRACEPARENT_TRACE: &str = "0af7651916cd43dd8448eb211c80319c";
const UNSAMPLED_TRACE: &str = "1af7651916cd43dd8448eb211c80319d";
const CALLER_SPAN: &str = "b7ad6b7169203331";
/// Trace ids pinned for the two runs of one query, and for a failed one.
const FIRST_RUN: &str = "2af7651916cd43dd8448eb211c80319e";
const SECOND_RUN: &str = "3af7651916cd43dd8448eb211c80319f";
const FAILED: &str = "5af7651916cd43dd8448eb211c8031a0";

/// OTLP `Span.SpanKind` values.
const SPAN_KIND_INTERNAL: i32 = 1;
const SPAN_KIND_SERVER: i32 = 2;
/// OTLP `Status.StatusCode` values.
const STATUS_UNSET: i32 = 0;
const STATUS_ERROR: i32 = 2;

/// One span as an OTLP receiver got it.
#[derive(Clone, Debug)]
struct ReceivedSpan {
    name: String,
    trace_id: String,
    span_id: String,
    /// Empty when the span has no parent.
    parent_span_id: String,
    kind: i32,
    status_code: i32,
    status_message: String,
    /// Each attribute as `<type>:<value>`, so a test can assert the type.
    attributes: BTreeMap<String, String>,
    /// The attributes of the resource it was sent under, typed the same way.
    resource: BTreeMap<String, String>,
    events: usize,
}

/// Every span an OTLP receiver has been sent.
#[derive(Clone, Default)]
struct SpanInbox(Arc<Mutex<Vec<ReceivedSpan>>>);

impl SpanInbox {
    fn push(&self, request: ExportTraceServiceRequest) {
        let mut received = self.0.lock().expect("span inbox");
        for resource_spans in request.resource_spans {
            let resource: BTreeMap<String, String> = resource_spans
                .resource
                .into_iter()
                .flat_map(|resource| resource.attributes)
                .map(|kv| (kv.key, typed(kv.value.and_then(|v| v.value).as_ref())))
                .collect();
            for span in resource_spans
                .scope_spans
                .into_iter()
                .flat_map(|scope| scope.spans)
            {
                let status = span.status.unwrap_or_default();
                received.push(ReceivedSpan {
                    name: span.name,
                    trace_id: hex(&span.trace_id),
                    span_id: hex(&span.span_id),
                    parent_span_id: hex(&span.parent_span_id),
                    kind: span.kind,
                    status_code: status.code,
                    status_message: status.message,
                    attributes: span
                        .attributes
                        .into_iter()
                        .map(|kv| (kv.key, typed(kv.value.and_then(|v| v.value).as_ref())))
                        .collect(),
                    resource: resource.clone(),
                    events: span.events.len(),
                });
            }
        }
    }

    fn all(&self) -> Vec<ReceivedSpan> {
        self.0.lock().expect("span inbox").clone()
    }

    fn in_trace(&self, trace_id: &str) -> Vec<ReceivedSpan> {
        self.all()
            .into_iter()
            .filter(|span| span.trace_id == trace_id)
            .collect()
    }

    /// The spans of `trace_id`, once at least one has arrived within `within`.
    fn wait_for_trace(
        &self,
        spiced: &mut Spiced,
        trace_id: &str,
        within: Duration,
    ) -> Vec<ReceivedSpan> {
        let deadline = Instant::now() + within;
        loop {
            let spans = self.in_trace(trace_id);
            if !spans.is_empty() {
                return spans;
            }
            assert!(
                Instant::now() < deadline,
                "no span of trace {trace_id} within {within:?}; received: {:#?}\n{}",
                self.all(),
                spiced.report()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

struct GrpcTraces(SpanInbox);

#[tonic::async_trait]
impl TraceService for GrpcTraces {
    async fn export(
        &self,
        request: tonic::Request<ExportTraceServiceRequest>,
    ) -> Result<tonic::Response<ExportTraceServiceResponse>, tonic::Status> {
        self.0.push(request.into_inner());
        Ok(tonic::Response::new(ExportTraceServiceResponse::default()))
    }
}

/// Counts the log records a receiver is sent.
#[derive(Clone, Default)]
struct LogCount(Arc<Mutex<Vec<String>>>);

#[tonic::async_trait]
impl LogsService for LogCount {
    async fn export(
        &self,
        request: tonic::Request<ExportLogsServiceRequest>,
    ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
        let mut bodies = self.0.lock().expect("log bodies");
        for record in request
            .into_inner()
            .resource_logs
            .into_iter()
            .flat_map(|resource| resource.scope_logs)
            .flat_map(|scope| scope.log_records)
        {
            bodies.push(format!("{:?}", record.body.and_then(|body| body.value)));
        }
        Ok(tonic::Response::new(ExportLogsServiceResponse::default()))
    }
}

/// Serves the OTLP traces and logs services over gRPC on a loopback port.
fn serve_grpc(rt: &tokio::runtime::Runtime, spans: SpanInbox, logs: LogCount) -> SocketAddr {
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .expect("bind the gRPC receiver");
    let address = listener.local_addr().expect("the receiver has an address");
    rt.spawn(
        tonic::transport::Server::builder()
            .add_service(TraceServiceServer::new(GrpcTraces(spans)))
            .add_service(LogsServiceServer::new(logs))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    address
}

/// Serves OTLP/HTTP on a loopback port, at `/v1/traces` only: a request to any
/// other path is a 404, so a wrong traces URL loses every span.
fn serve_http(rt: &tokio::runtime::Runtime, spans: SpanInbox) -> SocketAddr {
    let app = axum::Router::new().route(
        "/v1/traces",
        axum::routing::post(move |body: axum::body::Bytes| {
            let spans = spans.clone();
            async move {
                match ExportTraceServiceRequest::decode(body) {
                    Ok(request) => {
                        spans.push(request);
                        (
                            axum::http::StatusCode::OK,
                            [(axum::http::header::CONTENT_TYPE, "application/x-protobuf")],
                            ExportTraceServiceResponse::default().encode_to_vec(),
                        )
                    }
                    Err(_) => (
                        axum::http::StatusCode::BAD_REQUEST,
                        [(axum::http::header::CONTENT_TYPE, "text/plain")],
                        b"not an OTLP traces request".to_vec(),
                    ),
                }
            }
        }),
    );
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .expect("bind the HTTP receiver");
    let address = listener.local_addr().expect("the receiver has an address");
    rt.spawn(async move { axum::serve(listener, app).await });
    address
}

/// Writes a Spicepod with an accelerated `trips` dataset and `runtime` as its
/// runtime section, in `dir`.
fn write_spicepod(dir: &Path, name: &str, runtime: &str) {
    std::fs::write(
        dir.join("trips.csv"),
        "id,city,amount\n1,Seattle,10.5\n2,Portland,7.25\n3,Boise,3.0\n",
    )
    .expect("write the dataset");
    std::fs::write(
        dir.join("spicepod.yaml"),
        format!(
            "version: v1
kind: Spicepod
name: {name}
runtime:
{runtime}
datasets:
  - from: file:{data}
    name: trips
    params:
      file_format: csv
    acceleration:
      enabled: true
",
            data = dir.join("trips.csv").display()
        ),
    )
    .expect("write the spicepod");
}

/// The `runtime.telemetry` section that exports `signals` to `endpoint`.
fn telemetry(endpoint: &str, signals: &str) -> String {
    format!(
        "  telemetry:
    otel_exporter:
      endpoint: {endpoint}
      push_interval: 1s
      signals: {signals}
"
    )
}

/// Starts `spiced` on the Spicepod in `dir` under the pod name `pod-a`, with
/// spans exported shortly after they end, and waits until it answers SQL.
fn start(rt: &tokio::runtime::Runtime, dir: &Path) -> (Spiced, SocketAddr) {
    let http = unused_local_addr();
    let mut spiced = spawn(
        spiced_in(dir, http)
            .env("OTEL_RESOURCE_ATTRIBUTES", "k8s.pod.name=pod-a")
            .env("OTEL_BSP_SCHEDULE_DELAY", "100"),
    );
    let deadline = Instant::now() + STARTUP;
    loop {
        let (status, _) = sql(rt, http, "SELECT count(*) FROM trips", &[]);
        if status == Some(200) {
            return (spiced, http);
        }
        assert!(
            Instant::now() < deadline,
            "spiced did not answer SQL within {STARTUP:?}\n{}",
            spiced.report()
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Runs `query` over HTTP with `headers`; the status (`None` when `spiced` is
/// not answering yet) and the JSON body.
fn sql(
    rt: &tokio::runtime::Runtime,
    http: SocketAddr,
    query: &str,
    headers: &[(&str, &str)],
) -> (Option<u16>, serde_json::Value) {
    rt.block_on(async {
        let mut request = reqwest::Client::new()
            .post(format!("http://{http}/v1/sql"))
            .header("Content-Type", "text/plain")
            .body(query.to_string());
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let Ok(response) = request.send().await else {
            return (None, serde_json::Value::Null);
        };
        let status = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        (
            Some(status),
            serde_json::from_str(&body).unwrap_or(serde_json::Value::String(body)),
        )
    })
}

/// The `runtime.task_history` row of the `sql_query` task in `trace_id`,
/// waiting until it is written.
fn task_history_row(
    rt: &tokio::runtime::Runtime,
    http: SocketAddr,
    spiced: &mut Spiced,
    trace_id: &str,
) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        let (_, rows) = sql(
            rt,
            http,
            &format!(
                "SELECT task, input, labels, trace_id, span_id, parent_span_id, error_message FROM runtime.task_history WHERE trace_id = '{trace_id}' AND task = 'sql_query'"
            ),
            &[],
        );
        if let Some(rows) = rows.as_array()
            && !rows.is_empty()
        {
            assert_eq!(rows.len(), 1, "one row for trace {trace_id}: {rows:#?}");
            return rows[0].clone();
        }
        assert!(
            Instant::now() < deadline,
            "trace {trace_id} never reached runtime.task_history: {rows}\n{}",
            spiced.report()
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// A row's `labels` as a map, however the JSON encodes the map column.
fn labels(row: &serde_json::Value) -> BTreeMap<String, String> {
    let as_text = |value: &serde_json::Value| match value {
        serde_json::Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    match &row["labels"] {
        serde_json::Value::Object(map) => map
            .iter()
            .map(|(key, value)| (key.clone(), as_text(value)))
            .collect(),
        serde_json::Value::Array(entries) => entries
            .iter()
            .map(|entry| (as_text(&entry["key"]), as_text(&entry["value"])))
            .collect(),
        other => panic!("labels is a map: {other}"),
    }
}

/// A span's attributes without their types, as task history stores labels.
fn untyped(attributes: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    attributes
        .iter()
        .map(|(key, value)| {
            let value = value.split_once(':').map_or(value.as_str(), |(_, v)| v);
            (key.clone(), value.to_string())
        })
        .collect()
}

fn only(spans: Vec<ReceivedSpan>) -> ReceivedSpan {
    assert_eq!(spans.len(), 1, "expected one span, got {spans:#?}");
    spans.into_iter().next().expect("one span")
}

/// `spiced` sends one span per query to `endpoint`, as the specification
/// describes, and each span is the query's `runtime.task_history` row.
fn exports_query_spans(
    rt: &tokio::runtime::Runtime,
    spans: &SpanInbox,
    name: &str,
    endpoint: &str,
) {
    let dir = tempfile::tempdir().expect("create the spicepod directory");
    write_spicepod(
        dir.path(),
        name,
        &telemetry(endpoint, "[metrics, logs, traces]"),
    );
    let (mut spiced, http) = start(rt, dir.path());

    // A query under a trace id pinned with `spice-trace-id`.
    let (status, _) = sql(
        rt,
        http,
        "SELECT id, city FROM trips WHERE amount > 5 ORDER BY id",
        &[("spice-trace-id", PINNED)],
    );
    assert_eq!(status, Some(200));
    let row = task_history_row(rt, http, &mut spiced, PINNED);
    let span = only(spans.wait_for_trace(&mut spiced, PINNED, Duration::from_secs(30)));
    assert_eq!(
        (
            span.name.as_str(),
            span.trace_id.as_str(),
            span.parent_span_id.as_str(),
            span.kind,
            span.status_code,
            span.events,
        ),
        ("sql_query", PINNED, "", SPAN_KIND_SERVER, STATUS_UNSET, 0),
        "{span:#?}"
    );
    assert_eq!(row["span_id"].as_str(), Some(span.span_id.as_str()));
    assert_eq!(
        span.resource.get("k8s.pod.name").map(String::as_str),
        Some("string:pod-a"),
        "{:?}",
        span.resource
    );
    assert_eq!(
        untyped(&span.attributes),
        labels(&row),
        "the attributes are the row's labels"
    );
    for (key, value) in [
        ("protocol", "string:Http"),
        ("datasets", "string:trips"),
        ("rows_produced", "string:2"),
        ("accelerated", "bool:true"),
    ] {
        assert_eq!(
            span.attributes.get(key).map(String::as_str),
            Some(value),
            "{key}: {:?}",
            span.attributes
        );
    }
    assert!(
        !span.attributes.contains_key("input")
            && !span.attributes.contains_key("results_cache_hit"),
        "no SQL text, and the first run is not a cache hit: {:?}",
        span.attributes
    );

    // A sampled `traceparent`: the span joins the caller's trace under its span.
    let (status, _) = sql(
        rt,
        http,
        "SELECT city FROM trips WHERE id = 1",
        &[(
            "traceparent",
            &format!("00-{TRACEPARENT_TRACE}-{CALLER_SPAN}-01"),
        )],
    );
    assert_eq!(status, Some(200));
    let row = task_history_row(rt, http, &mut spiced, TRACEPARENT_TRACE);
    let span = only(spans.wait_for_trace(&mut spiced, TRACEPARENT_TRACE, Duration::from_secs(30)));
    assert_eq!(
        (
            span.trace_id.as_str(),
            span.parent_span_id.as_str(),
            span.kind
        ),
        (TRACEPARENT_TRACE, CALLER_SPAN, SPAN_KIND_SERVER)
    );
    assert_eq!(
        (row["span_id"].as_str(), row["parent_span_id"].as_str()),
        (Some(span.span_id.as_str()), Some(CALLER_SPAN))
    );

    // An unsampled `traceparent`: task history records it, nothing is exported.
    let (status, _) = sql(
        rt,
        http,
        "SELECT city FROM trips WHERE id = 2",
        &[(
            "traceparent",
            &format!("00-{UNSAMPLED_TRACE}-{CALLER_SPAN}-00"),
        )],
    );
    assert_eq!(status, Some(200));
    let unsampled_row = task_history_row(rt, http, &mut spiced, UNSAMPLED_TRACE);
    assert_eq!(unsampled_row["parent_span_id"].as_str(), Some(CALLER_SPAN));

    // The same query twice: the second is answered by the results cache. Its
    // span is exported after the unsampled one would have been.
    for trace in [FIRST_RUN, SECOND_RUN] {
        let (status, _) = sql(
            rt,
            http,
            "SELECT city, amount FROM trips ORDER BY amount",
            &[("spice-trace-id", trace)],
        );
        assert_eq!(status, Some(200));
    }
    let first = only(spans.wait_for_trace(&mut spiced, FIRST_RUN, Duration::from_secs(30)));
    let second = only(spans.wait_for_trace(&mut spiced, SECOND_RUN, Duration::from_secs(30)));
    assert_eq!(first.attributes.get("results_cache_hit"), None);
    assert_eq!(
        second
            .attributes
            .get("results_cache_hit")
            .map(String::as_str),
        Some("bool:true"),
        "{:?}",
        second.attributes
    );
    assert_eq!(
        spans.in_trace(UNSAMPLED_TRACE).len(),
        0,
        "a trace the caller did not sample is not exported"
    );

    // A query that fails to parse.
    let (status, _) = sql(rt, http, "SELEC 1", &[("spice-trace-id", FAILED)]);
    assert_eq!(status, Some(400));
    let row = task_history_row(rt, http, &mut spiced, FAILED);
    let span = only(spans.wait_for_trace(&mut spiced, FAILED, Duration::from_secs(30)));
    assert_eq!(
        (
            span.status_code,
            Some(span.status_message.as_str()),
            span.kind
        ),
        (
            STATUS_ERROR,
            row["error_message"].as_str(),
            SPAN_KIND_SERVER
        ),
        "{span:#?}"
    );
    assert_eq!(
        (
            span.attributes.get("error.type").map(String::as_str),
            span.attributes.get("error_code").map(String::as_str)
        ),
        (Some("string:SyntaxError"), Some("string:SyntaxError"))
    );

    assert!(
        spans
            .all()
            .iter()
            .all(|span| span.kind == SPAN_KIND_SERVER || span.kind == SPAN_KIND_INTERNAL),
        "every span is a server or internal span"
    );
}

#[cfg(unix)]
#[test]
fn spiced_exports_query_spans_over_grpc() {
    let rt = tokio::runtime::Runtime::new().expect("receiver runtime");
    let spans = SpanInbox::default();
    let receiver = serve_grpc(&rt, spans.clone(), LogCount::default());
    exports_query_spans(&rt, &spans, "otel-traces-grpc", &receiver.to_string());
}

#[cfg(unix)]
#[test]
fn spiced_exports_query_spans_over_http() {
    let rt = tokio::runtime::Runtime::new().expect("receiver runtime");
    let spans = SpanInbox::default();
    let receiver = serve_http(&rt, spans.clone());
    exports_query_spans(
        &rt,
        &spans,
        "otel-traces-http",
        &format!("http://{receiver}/v1/metrics"),
    );
}

/// Without `traces` in `signals`, no span is sent, while the logs are.
#[cfg(unix)]
#[test]
fn spiced_exports_no_spans_without_the_traces_signal() {
    let rt = tokio::runtime::Runtime::new().expect("receiver runtime");
    let spans = SpanInbox::default();
    let logs = LogCount::default();
    let receiver = serve_grpc(&rt, spans.clone(), logs.clone());
    let dir = tempfile::tempdir().expect("create the spicepod directory");
    write_spicepod(
        dir.path(),
        "otel-traces-off",
        &telemetry(&receiver.to_string(), "[metrics, logs]"),
    );
    let (mut spiced, http) = start(&rt, dir.path());

    let (status, _) = sql(
        &rt,
        http,
        "SELECT id FROM trips",
        &[("spice-trace-id", PINNED)],
    );
    assert_eq!(status, Some(200));
    task_history_row(&rt, http, &mut spiced, PINNED);
    let deadline = Instant::now() + Duration::from_secs(30);
    while logs.0.lock().expect("log bodies").is_empty() {
        assert!(Instant::now() < deadline, "no log record was exported");
        std::thread::sleep(Duration::from_millis(50));
    }
    // Well past the 100 ms delay after which an installed exporter sends.
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(spans.all().len(), 0, "{:#?}", spans.all());
}

/// Exporting spans changes nothing in `runtime.task_history`: the same query
/// records the same row with traces off and on, and its exported span has the
/// row's span id.
#[cfg(unix)]
#[test]
fn task_history_rows_are_the_same_with_traces_on_and_off() {
    const QUERY: &str = "SELECT id, city FROM trips WHERE amount > 5 ORDER BY id";
    let rt = tokio::runtime::Runtime::new().expect("receiver runtime");
    let spans = SpanInbox::default();
    let receiver = serve_grpc(&rt, spans.clone(), LogCount::default());
    let traceparent = format!("00-{PINNED}-{CALLER_SPAN}-01");
    let headers = [
        ("spice-trace-id", PINNED),
        ("traceparent", traceparent.as_str()),
    ];

    let row_with = |signals: &str| {
        let dir = tempfile::tempdir().expect("create the spicepod directory");
        write_spicepod(
            dir.path(),
            "otel-traces-parity",
            &telemetry(&receiver.to_string(), signals),
        );
        let (mut spiced, http) = start(&rt, dir.path());
        let (status, _) = sql(&rt, http, QUERY, &headers);
        assert_eq!(status, Some(200));
        let row = task_history_row(&rt, http, &mut spiced, PINNED);
        let span_id = row["span_id"].as_str().map(str::to_string);
        let mut labels = labels(&row);
        // Measured anew on every run.
        labels.remove("query_execution_duration_ms");
        let compared = (
            row["task"].clone(),
            row["input"].clone(),
            labels,
            row["trace_id"].clone(),
            row["parent_span_id"].clone(),
        );
        (compared, span_id, spiced)
    };

    let (without_traces, _, _off) = row_with("[metrics]");
    assert_eq!(spans.all().len(), 0, "{:#?}", spans.all());
    let (with_traces, span_id, mut on) = row_with("[metrics, traces]");
    assert_eq!(with_traces, without_traces);
    assert_eq!(
        without_traces.1.as_str(),
        Some(QUERY),
        "the row keeps the SQL text"
    );

    let span = only(spans.wait_for_trace(&mut on, PINNED, Duration::from_secs(30)));
    assert_eq!(Some(span.span_id), span_id);
}

/// With `runtime.task_history.enabled: false`, a query's span is still exported
/// under its trace id with the query's labels, and no row is written.
#[cfg(unix)]
#[test]
fn spiced_exports_spans_with_task_history_disabled() {
    let rt = tokio::runtime::Runtime::new().expect("receiver runtime");
    let spans = SpanInbox::default();
    let receiver = serve_grpc(&rt, spans.clone(), LogCount::default());
    let dir = tempfile::tempdir().expect("create the spicepod directory");
    write_spicepod(
        dir.path(),
        "otel-traces-no-task-history",
        &format!(
            "{}  task_history:\n    enabled: false\n",
            telemetry(&receiver.to_string(), "[traces]")
        ),
    );
    let (mut spiced, http) = start(&rt, dir.path());

    let (status, _) = sql(
        &rt,
        http,
        "SELECT id FROM trips WHERE id = 3",
        &[("spice-trace-id", PINNED)],
    );
    assert_eq!(status, Some(200));
    let span = only(spans.wait_for_trace(&mut spiced, PINNED, Duration::from_secs(30)));
    assert_eq!(
        (
            span.name.as_str(),
            span.parent_span_id.as_str(),
            span.kind,
            span.attributes.get("protocol").map(String::as_str),
        ),
        ("sql_query", "", SPAN_KIND_SERVER, Some("string:Http"))
    );

    let (status, body) = sql(
        &rt,
        http,
        "SELECT count(*) AS n FROM runtime.task_history",
        &[],
    );
    // The table is not created at all when task history is off.
    assert_eq!(
        (status, body),
        (
            Some(400),
            serde_json::Value::String(
                "Failed to execute query: Error during planning: table 'spice.runtime.task_history' not found"
                    .to_string()
            )
        ),
        "no task-history row is written"
    );
}
