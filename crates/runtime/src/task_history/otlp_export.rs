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

//! The spans of the tasks `runtime.task_history` records, as they are sent to an
//! OpenTelemetry endpoint when `runtime.telemetry.otel_exporter.signals`
//! includes `traces`.
//!
//! A span carries what the task's row carries — its task name, trace id, span
//! id, parent, error, and labels — and nothing that can hold data: no SQL text
//! (`input`), no `captured_output`, and none of the labels task history leaves
//! out.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::future::Either;
use opentelemetry::{
    Key, KeyValue, Value,
    trace::{SpanContext, SpanId, SpanKind, Status, TraceId},
};
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    trace::{SpanData, SpanEvents, SpanExporter},
};

use super::correlation::{TRACE_JOIN_ANCHOR, is_caller_unsampled};
use super::otel_exporter::{
    PLAN_CAPTURE_LABEL, SpanTransform, TaskHistoryExporter, filter_event_keys,
};

/// Attributes a task carries for task history's own use, which name the row
/// rather than describe the task, or can carry data.
const NOT_EXPORTED: [&str; 6] = [
    "trace_id",
    "parent_id",
    "task_override",
    "input",
    "captured_output",
    PLAN_CAPTURE_LABEL,
];

/// Sends each task span to `inner` as [`otlp_span`] maps it.
pub struct OtlpTaskSpanExporter<E> {
    inner: E,
    transforms: Vec<Arc<dyn SpanTransform>>,
}

impl<E> OtlpTaskSpanExporter<E> {
    pub fn new(inner: E) -> Self {
        Self {
            inner,
            transforms: Vec::new(),
        }
    }

    /// Runs `transform` on every span before it is mapped, as the task-history
    /// exporter does, so a span and its row agree.
    #[must_use]
    pub fn with_transform(mut self, transform: Arc<dyn SpanTransform>) -> Self {
        self.transforms.push(transform);
        self
    }
}

impl<E: std::fmt::Debug> std::fmt::Debug for OtlpTaskSpanExporter<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpTaskSpanExporter")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<E: SpanExporter> SpanExporter for OtlpTaskSpanExporter<E> {
    fn export(
        &self,
        batch: Vec<SpanData>,
    ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
        let spans: Vec<SpanData> = batch
            .into_iter()
            .filter_map(|mut span| {
                for transform in &self.transforms {
                    transform.transform(&mut span);
                }
                otlp_span(span)
            })
            .collect();
        if spans.is_empty() {
            Either::Left(std::future::ready(Ok(())))
        } else {
            Either::Right(self.inner.export(spans))
        }
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn shutdown(&self) -> OTelSdkResult {
        self.inner.shutdown()
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

/// The value of attribute `key` on any of `span`'s events, where task history
/// reads its overrides from.
fn event_attribute<'a>(span: &'a SpanData, key: &str) -> Option<&'a Value> {
    span.events.iter().find_map(|event| {
        event
            .attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| &kv.value)
    })
}

/// `span` as it is exported over OTLP, or `None` when its caller's
/// `traceparent` did not sample its trace.
///
/// - Name: the task, as in `runtime.task_history.task`.
/// - Trace id: the row's — a valid `trace_id` override, else the span's own.
/// - Parent: the parent task's span; for a task without one, a valid
///   `parent_id` override (the caller's `traceparent` span), else none.
/// - Kind: `Server` for the request's first task — one without a parent task
///   that names its `protocol` — else `Internal`.
/// - Status: an error with the row's `error_message`, else unset.
/// - Attributes: the row's labels, with their types, plus `error.type` (the
///   `error_code` label) when the task failed. No events.
#[must_use]
pub fn otlp_span(mut span: SpanData) -> Option<SpanData> {
    if is_caller_unsampled(&span.span_context) {
        return None;
    }

    if let Some(task) = event_attribute(&span, "task_override") {
        span.name = Cow::Owned(task.as_str().into_owned());
    }

    if let Some(trace_id) = event_attribute(&span, "trace_id")
        .and_then(|trace_id| runtime_request_context::normalize_trace_id(&trace_id.as_str()))
        .and_then(|trace_id| TraceId::from_hex(&trace_id).ok())
    {
        let context = &span.span_context;
        span.span_context = SpanContext::new(
            trace_id,
            context.span_id(),
            context.trace_flags(),
            context.is_remote(),
            context.trace_state().clone(),
        );
    }

    let has_parent_task = span.parent_span_id != SpanId::INVALID
        && span.parent_span_id != TRACE_JOIN_ANCHOR
        && !span.parent_span_is_remote;
    if span.parent_span_id == TRACE_JOIN_ANCHOR || span.parent_span_id == SpanId::INVALID {
        let caller = event_attribute(&span, "parent_id")
            .and_then(|parent_id| SpanId::from_hex(&parent_id.as_str()).ok())
            .filter(|parent_id| *parent_id != SpanId::INVALID);
        span.parent_span_id = caller.unwrap_or(SpanId::INVALID);
        span.parent_span_is_remote = caller.is_some();
    }

    let error_message = TaskHistoryExporter::error_message(&span.events);
    let mut labels: HashMap<Key, Value> = span
        .attributes
        .iter()
        .filter(|kv| filter_event_keys(kv.key.as_str()))
        .map(|kv| (kv.key.clone(), kv.value.clone()))
        .collect();
    labels.extend(
        span.events
            .iter()
            .filter(|event| event.name == "labels")
            .flat_map(|event| &event.attributes)
            .filter(|kv| filter_event_keys(kv.key.as_str()))
            .map(|kv| (kv.key.clone(), kv.value.clone())),
    );
    if span
        .attributes
        .iter()
        .any(|kv| kv.key.as_str() == "runtime_query" && kv.value == Value::Bool(true))
    {
        labels.insert(Key::from_static_str("runtime_query"), Value::Bool(true));
    }
    for key in NOT_EXPORTED {
        labels.remove(&Key::from_static_str(key));
    }
    if error_message.is_some()
        && let Some(error_code) = labels.get(&Key::from_static_str("error_code")).cloned()
    {
        labels.insert(
            Key::from_static_str("error.type"),
            Value::from(error_code.as_str().into_owned()),
        );
    }

    span.span_kind = if !has_parent_task && labels.contains_key(&Key::from_static_str("protocol")) {
        SpanKind::Server
    } else {
        SpanKind::Internal
    };
    span.status = error_message.map_or(Status::Unset, |message| Status::error(message.to_string()));

    let mut attributes: Vec<KeyValue> = labels
        .into_iter()
        .map(|(key, value)| KeyValue::new(key, value))
        .collect();
    attributes.sort_unstable_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
    span.attributes = attributes;
    span.events = SpanEvents::default();
    Some(span)
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{Event, TraceFlags, TraceState};
    use std::time::SystemTime;

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const OTHER_TRACE: &str = "0af7651916cd43dd8448eb211c80319c";
    const SPAN: &str = "00f067aa0ba902b7";
    const CALLER: &str = "b7ad6b7169203331";
    const PARENT_TASK: &str = "53995c3f42cd8ad8";

    fn span_id(hex: &str) -> SpanId {
        SpanId::from_hex(hex).expect("valid span id")
    }

    fn event(name: &str, attributes: Vec<KeyValue>) -> Event {
        Event::new(name.to_string(), SystemTime::UNIX_EPOCH, attributes, 0)
    }

    /// A finished `sql_query` span as `tracing-opentelemetry` hands it to an
    /// exporter, with its labels and the bookkeeping task history reads.
    fn sql_query(parent: SpanId, remote_parent: bool, events: Vec<Event>) -> SpanData {
        let mut span_events = SpanEvents::default();
        span_events.events = events;
        SpanData {
            span_context: SpanContext::new(
                TraceId::from_hex(TRACE).expect("valid trace id"),
                span_id(SPAN),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            ),
            parent_span_id: parent,
            parent_span_is_remote: remote_parent,
            span_kind: SpanKind::Internal,
            name: "sql_query".into(),
            start_time: SystemTime::UNIX_EPOCH,
            end_time: SystemTime::UNIX_EPOCH,
            attributes: vec![
                KeyValue::new("input", "SELECT secret FROM customers"),
                KeyValue::new("runtime_query", false),
                KeyValue::new("thread.name", "query-1"),
                KeyValue::new("code.lineno", 12_i64),
                KeyValue::new("busy_ns", 100_i64),
                KeyValue::new("plan_capture", true),
            ],
            dropped_attributes_count: 0,
            events: span_events,
            links: opentelemetry_sdk::trace::SpanLinks::default(),
            status: Status::Unset,
            instrumentation_scope: opentelemetry::InstrumentationScope::builder("task_history")
                .build(),
        }
    }

    fn query_labels() -> Vec<Event> {
        vec![
            event(
                "labels",
                vec![
                    KeyValue::new("rows_produced", "3"),
                    KeyValue::new("results_cache_hit", true),
                ],
            ),
            event(
                "labels",
                vec![
                    KeyValue::new("protocol", "Http"),
                    KeyValue::new("datasets", "trips"),
                    KeyValue::new("prompt", "a user's prompt"),
                    KeyValue::new("metadata", "{\"user\":\"a\"}"),
                ],
            ),
            event(
                "captured_output",
                vec![KeyValue::new("captured_output", "[{\"secret\":1}]")],
            ),
        ]
    }

    fn attributes(span: &SpanData) -> Vec<(String, Value)> {
        span.attributes
            .iter()
            .map(|kv| (kv.key.to_string(), kv.value.clone()))
            .collect()
    }

    fn exported(span: SpanData) -> SpanData {
        otlp_span(span).expect("a sampled span is exported")
    }

    /// A request's first task: no parent task, a `protocol` label, the labels
    /// task history stores with their types, and none of what it leaves out.
    #[test]
    fn a_query_is_a_server_span_with_its_typed_labels_only() {
        let span = exported(sql_query(SpanId::INVALID, false, query_labels()));

        assert_eq!(span.name, "sql_query");
        assert_eq!(span.span_context.trace_id().to_string(), TRACE);
        assert_eq!(span.span_context.span_id().to_string(), SPAN);
        assert_eq!(span.parent_span_id, SpanId::INVALID);
        assert!(!span.parent_span_is_remote);
        assert_eq!(span.span_kind, SpanKind::Server);
        assert_eq!(span.status, Status::Unset);
        assert_eq!(
            attributes(&span),
            vec![
                ("datasets".to_string(), Value::from("trips")),
                ("protocol".to_string(), Value::from("Http")),
                ("results_cache_hit".to_string(), Value::Bool(true)),
                ("rows_produced".to_string(), Value::from("3")),
            ]
        );
        assert!(span.events.is_empty(), "no events: {:?}", span.events);
    }

    /// The anchor a joined trace hangs on names no span, so a task under it
    /// has no parent; a caller's `traceparent` span is the parent when the
    /// task carries it.
    #[test]
    fn the_join_anchor_is_no_parent_and_the_callers_span_is() {
        let anchored = exported(sql_query(TRACE_JOIN_ANCHOR, true, query_labels()));
        assert_eq!(anchored.parent_span_id, SpanId::INVALID);
        assert!(!anchored.parent_span_is_remote);
        assert_eq!(anchored.span_kind, SpanKind::Server);

        // Joined under the caller's span: kept as the remote parent.
        let joined = exported(sql_query(span_id(CALLER), true, query_labels()));
        assert_eq!(joined.parent_span_id, span_id(CALLER));
        assert!(joined.parent_span_is_remote);
        assert_eq!(joined.span_kind, SpanKind::Server);
    }

    /// A task that could not join its pinned trace carries the ids as
    /// overrides, which the span takes, as the row does.
    #[test]
    fn override_trace_and_parent_ids_are_applied() {
        let mut events = query_labels();
        events.push(event(
            "",
            vec![
                KeyValue::new("trace_id", OTHER_TRACE),
                KeyValue::new("parent_id", CALLER),
            ],
        ));
        let span = exported(sql_query(SpanId::INVALID, false, events));

        assert_eq!(span.span_context.trace_id().to_string(), OTHER_TRACE);
        assert_eq!(span.span_context.span_id().to_string(), SPAN);
        assert_eq!(span.parent_span_id, span_id(CALLER));
        assert!(span.parent_span_is_remote);
        assert_eq!(span.span_kind, SpanKind::Server);
        assert!(
            attributes(&span)
                .iter()
                .all(|(key, _)| key != "trace_id" && key != "parent_id"),
            "{:?}",
            span.attributes
        );
    }

    /// An invalid override is ignored, as task history ignores it.
    #[test]
    fn invalid_overrides_are_ignored() {
        let mut events = query_labels();
        events.push(event(
            "",
            vec![
                KeyValue::new("trace_id", "not-a-trace"),
                KeyValue::new("parent_id", "zz"),
            ],
        ));
        let span = exported(sql_query(SpanId::INVALID, false, events));
        assert_eq!(span.span_context.trace_id().to_string(), TRACE);
        assert_eq!(span.parent_span_id, SpanId::INVALID);
    }

    /// A task started by another keeps that task as its parent, over the
    /// caller's span it also records, and is internal; so is a task without a
    /// `protocol`, such as a refresh.
    #[test]
    fn a_nested_task_is_internal_under_its_parent_task() {
        let mut events = query_labels();
        events.push(event("", vec![KeyValue::new("parent_id", CALLER)]));
        let nested = exported(sql_query(span_id(PARENT_TASK), false, events));
        assert_eq!(nested.parent_span_id, span_id(PARENT_TASK));
        assert!(!nested.parent_span_is_remote);
        assert_eq!(nested.span_kind, SpanKind::Internal);

        let refresh = exported(sql_query(
            SpanId::INVALID,
            false,
            vec![event("labels", vec![KeyValue::new("dataset", "trips")])],
        ));
        assert_eq!(refresh.span_kind, SpanKind::Internal);
    }

    /// The name is the task's, as in the `task` column.
    #[test]
    fn task_override_names_the_span() {
        let span = exported(sql_query(
            SpanId::INVALID,
            false,
            vec![event(
                "labels",
                vec![
                    KeyValue::new("task_override", "tool_use::sql"),
                    KeyValue::new("protocol", "Http"),
                ],
            )],
        ));
        assert_eq!(span.name, "tool_use::sql");
        assert_eq!(
            attributes(&span),
            vec![("protocol".to_string(), Value::from("Http"))]
        );
    }

    /// A failed task is an error span with the row's message and its error
    /// code as `error.type`.
    #[test]
    fn a_failed_task_has_error_status_and_type() {
        let mut events = query_labels();
        events.push(event(
            "labels",
            vec![KeyValue::new("error_code", "SyntaxError")],
        ));
        events.push(event(
            "SQL error: ParserError(\"Expected: an expression\")",
            vec![KeyValue::new("level", "ERROR")],
        ));
        let span = exported(sql_query(SpanId::INVALID, false, events));

        assert_eq!(
            span.status,
            Status::error("SQL error: ParserError(\"Expected: an expression\")")
        );
        let attributes = attributes(&span);
        assert!(
            attributes.contains(&("error.type".to_string(), Value::from("SyntaxError"))),
            "{attributes:?}"
        );
        assert!(
            attributes.contains(&("error_code".to_string(), Value::from("SyntaxError"))),
            "{attributes:?}"
        );
    }

    /// A runtime-issued query keeps the label task history gives it.
    #[test]
    fn a_runtime_query_keeps_its_label() {
        let mut span = sql_query(SpanId::INVALID, false, query_labels());
        span.attributes.push(KeyValue::new("runtime_query", true));
        let span = exported(span);
        assert!(
            attributes(&span).contains(&("runtime_query".to_string(), Value::Bool(true))),
            "{:?}",
            span.attributes
        );
    }

    /// A trace its caller did not sample is not exported.
    #[test]
    fn an_unsampled_trace_is_skipped() {
        let mut span = sql_query(span_id(CALLER), true, query_labels());
        span.span_context = SpanContext::new(
            span.span_context.trace_id(),
            span.span_context.span_id(),
            TraceFlags::SAMPLED,
            false,
            TraceState::from_key_value([("spice", "unsampled")]).expect("valid trace state"),
        );
        assert!(otlp_span(span).is_none());
    }
}
