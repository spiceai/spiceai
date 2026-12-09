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

//! The trace id every task carries, whether or not `runtime.task_history` is
//! recording.
//!
//! A failed query and the log records explaining it are only findable together
//! if they share an id. The `task_history` table has always had one — the
//! `trace_id` column — but nothing put it on the log, and with
//! `runtime.task_history.enabled: false` no id was minted at all: the
//! OpenTelemetry layer that numbers spans is not installed, so a failure and
//! the connector warning that caused it had nothing in common but a timestamp.
//!
//! [`begin_task_trace`] is the whole contract: given a task's `task_history`
//! span, it writes any client-pinned id to the row and returns the span that
//! puts the same id on the log. The two must not be done apart — the row and
//! the log would name different ids — which is why there is one function and
//! not three.
//!
//! There is no compiler check that a task-history span gets one: a task that
//! skips [`begin_task_trace`] still records a row, but its log records are not
//! correlatable. Today only the SQL query path calls it.
//!
//! A record logged in a task's span alone — as the query runtime polls a
//! query's plan, outside the span [`begin_task_trace`] returns — sees only the
//! span's OpenTelemetry trace id. [`task_history_trace_id`] turns that into the
//! id the task's row is written under.

use std::sync::{Arc, LazyLock};

use dashmap::DashMap;
use opentelemetry::{
    Context,
    trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState},
};
use opentelemetry_sdk::trace::{IdGenerator, RandomIdGenerator};
use runtime_request_context::RequestContext;
use tracing::Span;
use tracing_opentelemetry::{OpenTelemetrySpanExt, SetParentError};
use tracing_subscriber::{Registry, registry::LookupSpan};

/// Name of the span created by [`begin_task_trace`]. It is what prefixes each
/// console record the task produces: `query{trace_id=…}:`.
pub const TRACE_SPAN_NAME: &str = "query";

/// Target of that span.
///
/// Named explicitly rather than left to the module path so the `runtime` prefix
/// — which is what keeps the span enabled under the default log filter — cannot
/// be lost to a move. It is also how a nested task recognises that a trace span
/// is already in scope.
const TRACE_SPAN_TARGET: &str = "runtime::query::trace";

/// The field of that span that holds the trace id, as 32 lowercase hex digits.
pub const TRACE_ID_FIELD: &str = "trace_id";

/// Whether `metadata` is that of the span [`begin_task_trace`] returns, which
/// is how a log sink other than the console finds the id a record belongs to.
#[must_use]
pub fn is_task_trace_span(metadata: &tracing::Metadata<'_>) -> bool {
    metadata.target() == TRACE_SPAN_TARGET && metadata.name() == TRACE_SPAN_NAME
}

/// Puts `task_span` on the task's trace id — joining the trace a client pinned
/// or one already returned to the client, or recording a pinned id it cannot
/// join — then returns the span that carries the same id onto the log.
///
/// Enter the returned span around the whole task — planning, execution, and
/// result streaming — so a failure raised at any point in that window is
/// attributable.
///
/// A nested task (a cache fill, NSQL's generated SQL, a sub-query) opens its own
/// trace, so its records read `query{outer}:query{inner}:`. That is one prefix
/// per nesting level rather than one, but it is honest — the ids differ when
/// nothing is pinned and task history is off — and suppressing it would take a
/// walk of the entered span stack that `tracing` does not expose here.
#[must_use]
pub fn begin_task_trace(task_span: &Span, request_context: &RequestContext) -> Span {
    join_propagated_trace(task_span, request_context);
    record_task_history_trace_id(task_span, request_context);

    let trace_id = resolve_trace_id(request_context, task_span);

    // Record it, so the response can name the id the work was recorded under.
    // A protocol that hands the id out before the query runs (Flight SQL's
    // `GetFlightInfo`) has already put it here and this is a no-op; one that
    // cannot — HTTP, MCP — has no id to return until a task resolves one, and
    // this is where that happens.
    request_context.propagate_trace_id(Arc::clone(&trace_id));
    // An id resolved here must not let a nested task claim the trace root.
    let _ = request_context.claim_propagated_trace();

    // Deliberately NOT `target: "task_history"`: that target is what the
    // console layer filters out, and this span exists to be seen there. It is
    // equally excluded from the task-history exporter, which wants only spans
    // on that target — this span records no task. The default event format
    // renders an entered span as `name{fields}:` ahead of the target, so every
    // record emitted while the task runs carries the id.
    tracing::info_span!(target: TRACE_SPAN_TARGET, TRACE_SPAN_NAME, trace_id = %trace_id)
}

/// Records the trace id the client pinned — via `spice-trace-id` or W3C
/// `traceparent` — on `span`, overriding the `trace_id` column of the
/// `task_history` row, plus the `parent_span_id` column when the client sent a
/// `traceparent` naming the span this task is a child of.
///
/// Only a *pinned* id is recorded. An id the runtime resolves for itself
/// already is the span's trace id, and re-declaring it would make the exporter
/// rewrite every row of the trace to the value it already holds.
///
/// Call it before `span` is first entered or its OpenTelemetry context is read.
/// A task at the root of its request's task tree then joins the pinned trace
/// (see [`join_pinned_trace`]), so its
/// row and the rows under it already carry the id and nothing is rewritten.
///
/// Otherwise the exporter writes `span`'s row under the pinned id, with the
/// rows of its trace written before it, which include those of the tasks it
/// started. Until `span` closes, [`task_history_trace_id`] gives the pinned id
/// for that trace too.
///
/// This should not be used for any span within a HTTP API that has [HTTP Spans](https://opentelemetry.io/docs/specs/semconv/http/http-spans/) created, as they are incompatible (both the `span` input and the span created for the HTTP handler will have the same `parent_span_id`, even though the `input` span would become a child of the HTTP span)
pub fn record_task_history_trace_id(span: &Span, request_context: &RequestContext) {
    let Some(trace_id) = request_context.client_trace_id() else {
        return;
    };

    join_pinned_trace(span, request_context, trace_id);

    match same_trace_parent_span(request_context, trace_id) {
        Some(parent_span_id) => {
            tracing::info!(target: "task_history", parent: span, trace_id = %trace_id, parent_id = %parent_span_id);
        }
        None => {
            tracing::info!(target: "task_history", parent: span, trace_id = %trace_id);
        }
    }

    declare_pinned_trace(span, trace_id);
}

/// The trace id of a log record in the OpenTelemetry trace `trace_id`: the id
/// a client pinned, while a task of that trace that took it in
/// [`record_task_history_trace_id`] is open, and otherwise `trace_id` itself.
///
/// For a record that can see only the OpenTelemetry context of the task it is
/// logged in. A task that joined the pinned trace already has the pinned id. A
/// task that could not join keeps the trace id the SDK generated, and the
/// pinned id is applied when its row is written (see `TaskSpan::write`), so it
/// is the one the rows of that task and the tasks it started name.
#[must_use]
pub fn task_history_trace_id(trace_id: TraceId) -> TraceId {
    PINNED_TRACES
        .get(&trace_id)
        .map_or(trace_id, |trace| trace.pinned)
}

/// The OpenTelemetry trace ids whose `runtime.task_history` rows are rewritten
/// to a client-pinned id, while a task that declared it is open.
static PINNED_TRACES: LazyLock<DashMap<TraceId, PinnedTrace>> = LazyLock::new(DashMap::new);

struct PinnedTrace {
    pinned: TraceId,
    /// The open tasks that declared it. A nested task re-declares its parent's.
    declarations: usize,
}

/// One task's entry in [`PINNED_TRACES`], kept in the task span's extensions so
/// that the span closing withdraws it.
struct PinnedTraceDeclaration(TraceId);

impl PinnedTraceDeclaration {
    fn new(trace_id: TraceId, pinned: TraceId) -> Self {
        PINNED_TRACES
            .entry(trace_id)
            .and_modify(|trace| trace.declarations += 1)
            .or_insert(PinnedTrace {
                pinned,
                declarations: 1,
            });
        Self(trace_id)
    }
}

impl Drop for PinnedTraceDeclaration {
    fn drop(&mut self) {
        PINNED_TRACES.remove_if_mut(&self.0, |_, trace| {
            trace.declarations -= 1;
            trace.declarations == 0
        });
    }
}

/// Puts `pinned` in [`PINNED_TRACES`] for `span`'s trace until `span` closes.
fn declare_pinned_trace(span: &Span, pinned: &str) {
    // Parsed as the exporter parses the override, which it ignores when this
    // fails.
    let Some(pinned) = runtime_request_context::normalize_trace_id(pinned)
        .and_then(|pinned| TraceId::from_hex(&pinned).ok())
    else {
        return;
    };
    // This starts the span, after which its parent cannot be set; a root task
    // joined the pinned trace before this, in `join_pinned_trace`.
    let trace_id = span.context().span().span_context().trace_id();
    if trace_id == TraceId::INVALID || trace_id == pinned {
        return;
    }
    span.with_subscriber(|(id, dispatch)| {
        // Without the registry there is nowhere to keep the declaration that
        // withdraws the entry, so there is no entry.
        if let Some(task) = dispatch
            .downcast_ref::<Registry>()
            .and_then(|registry| registry.span(id))
        {
            task.extensions_mut()
                .replace(PinnedTraceDeclaration::new(trace_id, pinned));
        }
    });
}

/// The trace id to return to the client for work this request has not started
/// yet, recorded so everything the request goes on to do adopts it.
///
/// For the first RPC of an exchange that answers the client before the query
/// runs — Flight SQL's `GetFlightInfo`. A pinned id is returned unchanged; a
/// caller that pinned nothing gets a freshly minted one, and that id then
/// reaches the RPC which does run the query (see `flight::traced_ticket`), so
/// the two name one trace.
pub fn publish_trace_id(request_context: &RequestContext) -> Arc<str> {
    if let Some(pinned) = request_context.client_trace_id() {
        return Arc::clone(pinned);
    }
    Arc::clone(request_context.propagate_trace_id(mint_trace_id()))
}

/// A fresh trace id, from the exporter's own generator so one minted here is
/// the same shape and quality as one it would have written.
fn mint_trace_id() -> Arc<str> {
    Arc::from(RandomIdGenerator::default().new_trace_id().to_string())
}

/// The span [`join_propagated_trace`] and [`join_pinned_trace`] anchor a joined
/// trace on when the client named no span of that trace.
///
/// A span context is only valid with *both* ids, so joining a trace costs a
/// span id even though no span answers to it. A constant rather than a fresh
/// id per query: it names nothing either way, and a value the exporter already
/// knows needs no attribute to carry it across.
///
/// The exporter drops it from the `parent_span_id` column — left in place it
/// would point at a row that is never written.
pub const TRACE_JOIN_ANCHOR: SpanId = SpanId::from_bytes(*b"spictrac");

/// Puts `task_span` in the trace whose id an earlier RPC of this exchange
/// already returned to the client, so the row it writes carries that id.
///
/// Joining the trace — rather than declaring the id as an override — is what
/// keeps this free. An override is reconciled after the fact by
/// `TaskSpan::write`, which scans `runtime.task_history` for every row already
/// written under the id being replaced and rewrites them; that is a scan per
/// query. A joined trace is simply the span's own id, correct at write time,
/// and child spans (`ballista_stage` rows) inherit it for free.
///
/// A client-pinned id is joined by [`join_pinned_trace`] instead.
///
/// No-op when the task-history layer is not installed — there is no `OTel`
/// span to place, and [`resolve_trace_id`] falls back to the propagated id
/// directly for the log.
fn join_propagated_trace(task_span: &Span, request_context: &RequestContext) {
    if request_context.client_trace_id().is_some() {
        return;
    }
    // Only the request's first task anchors itself. A nested task — a cache
    // fill, NSQL's generated SQL, a sub-query — is already in this trace
    // through the task above it, and anchoring it too would replace its real
    // parent with one that names nothing, flattening the `task_history` tree.
    let Some(propagated) = request_context.claim_propagated_trace() else {
        return;
    };
    let Ok(trace_id) = TraceId::from_hex(propagated) else {
        // Unreachable for an id this runtime minted; a corrupted one costs
        // correlation, not the query.
        tracing::warn!("Ignoring malformed propagated trace id '{propagated}'");
        return;
    };
    join_trace(task_span, trace_id, TRACE_JOIN_ANCHOR, false);
}

/// Puts `task_span` in the trace the client pinned, as a child of the
/// client's `traceparent` span when that names the same trace, so its row and
/// the rows of every task under it are written under the pinned id and there is
/// no override to reconcile.
///
/// Only a task at the root of its request's task tree joins. A nested task is
/// already in the trace through the task above it, and setting its parent would
/// replace the real one. Nor does a task join when an earlier RPC of this
/// exchange returned a different id: it keeps a trace of its own, and the
/// pinned id is applied as an override.
///
/// The span must not have been entered, nor its OpenTelemetry context read:
/// either starts it, and a started span keeps its parent. Such a task falls
/// back to the override.
fn join_pinned_trace(task_span: &Span, request_context: &RequestContext, pinned: &str) {
    if request_context
        .propagated_trace_id()
        .is_some_and(|propagated| propagated.as_ref() != pinned)
        || !is_task_root(task_span)
    {
        return;
    }
    let Some(trace_id) = runtime_request_context::normalize_trace_id(pinned)
        .and_then(|pinned| TraceId::from_hex(&pinned).ok())
    else {
        return;
    };
    let caller = same_trace_parent(request_context, pinned);
    let parent = caller.map_or(TRACE_JOIN_ANCHOR, |caller| caller.span_id);
    let unsampled = caller.is_some_and(|caller| !caller.trace_flags.is_sampled());
    join_trace(task_span, trace_id, parent, unsampled);
}

/// Whether no span enclosing `task_span` records a `task_history` row.
fn is_task_root(task_span: &Span) -> bool {
    task_span
        .with_subscriber(|(id, dispatch)| {
            dispatch
                .downcast_ref::<Registry>()
                .and_then(|registry| registry.span(id))
                .is_some_and(|task| {
                    task.scope()
                        .skip(1)
                        .all(|ancestor| ancestor.metadata().target() != "task_history")
                })
        })
        .unwrap_or(false)
}

/// The `tracestate` entry that marks a trace its caller did not sample; see
/// [`is_caller_unsampled`].
const CALLER_UNSAMPLED: (&str, &str) = ("spice", "unsampled");

/// Whether the caller's `traceparent` did not sample the trace of the span with
/// `span_context`, so its spans are left out of the OTLP traces export.
///
/// The mark is set on the remote parent of the request's first task, and every
/// span of that trace inherits it from its parent.
#[must_use]
pub fn is_caller_unsampled(span_context: &SpanContext) -> bool {
    span_context.trace_state().get(CALLER_UNSAMPLED.0) == Some(CALLER_UNSAMPLED.1)
}

/// Makes `task_span` a child of span `parent` in trace `trace_id`, marked
/// [`is_caller_unsampled`] when `unsampled`.
fn join_trace(task_span: &Span, trace_id: TraceId, parent: SpanId, unsampled: bool) {
    let trace_state = if unsampled {
        TraceState::from_key_value([CALLER_UNSAMPLED]).unwrap_or_default()
    } else {
        TraceState::default()
    };
    let parent = Context::new().with_remote_span_context(SpanContext::new(
        trace_id,
        parent,
        // Whatever the caller's flags say: an unsampled task writes no row.
        TraceFlags::SAMPLED,
        true,
        trace_state,
    ));

    // The other errors are expected whenever there is no row to place: with
    // `runtime.task_history.enabled: false` the layer is absent, and the span
    // may be filtered out. The log still gets the id from `resolve_trace_id`.
    if matches!(
        task_span.set_parent(parent),
        Err(SetParentError::AlreadyStarted)
    ) {
        tracing::debug!("Not joining trace {trace_id}: the task span already started");
    }
}

/// The `traceparent` span this task is a child of, but only when that span
/// belongs to `trace_id`.
///
/// A caller that pins `spice-trace-id` while a proxy injects a `traceparent`
/// sends two different traces. A span id is only meaningful inside its own
/// trace, so recording it under the pinned id would put an edge in the
/// task-history tree — and in the context shipped to executors — that exists in
/// no caller's graph. Anything joining on `(trace_id, parent_span_id)` would
/// follow it.
pub fn same_trace_parent_span(
    request_context: &RequestContext,
    trace_id: &str,
) -> Option<opentelemetry::trace::SpanId> {
    same_trace_parent(request_context, trace_id).map(|trace_parent| trace_parent.span_id)
}

/// The caller's `traceparent`, when it belongs to `trace_id`; see
/// [`same_trace_parent_span`].
fn same_trace_parent<'a>(
    request_context: &'a RequestContext,
    trace_id: &str,
) -> Option<&'a runtime_request_context::TraceParent> {
    request_context
        .trace_parent()
        .as_ref()
        .filter(|trace_parent| trace_parent.trace_id.to_string() == trace_id)
}

/// The trace id for a task, given the `task_history` span recording it, from
/// the first of these that applies:
///
/// 1. the id the client pinned;
/// 2. the id an earlier RPC of this exchange already returned to the client —
///    [`join_propagated_trace`] has put the span in that trace, so this is the
///    span's own id too, but it is read from the request because the join is a
///    no-op when task history is off;
/// 3. the span's own OpenTelemetry trace id, when task history is recording.
///    Reusing it is what makes a log record and the row it belongs to name the
///    same id, at no cost — the alternative, minting an id here and rewriting
///    every row to match, is a full scan of the task-history table per query;
/// 4. a freshly generated id, when task history is disabled and there is no
///    span context to borrow.
fn resolve_trace_id(request_context: &RequestContext, task_span: &Span) -> Arc<str> {
    if let Some(settled) = request_context.settled_trace_id() {
        return Arc::clone(settled);
    }

    // `TraceId::INVALID` is what an unnumbered span reports, which is every
    // span when the task-history layer is not installed.
    let span_trace_id = task_span.context().span().span_context().trace_id();
    if span_trace_id == TraceId::INVALID {
        return mint_trace_id();
    }

    Arc::from(span_trace_id.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use runtime_request_context::{Protocol, RequestContextBuilder, TRACE_ID_HEX_LEN};

    const PINNED: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    /// Real SDK spans prove that a root task joins a client-pinned or
    /// propagated trace, under the client's W3C parent when it names the same
    /// trace, and that a nested task keeps its real parent.
    #[test]
    fn a_root_task_joins_its_trace_and_a_nested_task_keeps_its_parent() {
        use opentelemetry::trace::TracerProvider;
        use opentelemetry_sdk::{
            error::OTelSdkResult,
            trace::{SdkTracerProvider, SpanData, SpanExporter},
        };
        use runtime_request_context::TraceParent;
        use tracing_subscriber::{Layer as _, layer::SubscriberExt as _};

        #[derive(Debug)]
        struct Capture(Arc<std::sync::Mutex<Vec<SpanData>>>);

        impl SpanExporter for Capture {
            fn export(
                &self,
                batch: Vec<SpanData>,
            ) -> impl std::future::Future<Output = OTelSdkResult> {
                self.0.lock().expect("capture lock").extend(batch);
                std::future::ready(Ok(()))
            }
        }

        let pinned = TraceId::from_hex(PINNED).expect("valid trace id");
        let caller = SpanId::from_hex("b7ad6b7169203331").expect("valid parent id");
        // A root that joins the pinned or propagated trace has a parent; one that
        // does not, none. The `traceparent` span is the parent only when it is
        // in the trace joined.
        for (pin, traceparent, propagated, root_parent) in [
            (Some(PINNED), Some(PINNED), Some(PINNED), caller),
            (
                Some(PINNED),
                Some(PINNED),
                Some(PROPAGATED),
                SpanId::INVALID,
            ),
            (Some(PINNED), Some(PINNED), None, caller),
            (Some(PINNED), Some(PROPAGATED), None, TRACE_JOIN_ANCHOR),
            (Some(PINNED), None, None, TRACE_JOIN_ANCHOR),
            (None, None, Some(PINNED), TRACE_JOIN_ANCHOR),
            (None, None, None, SpanId::INVALID),
        ] {
            let spans = Arc::new(std::sync::Mutex::new(Vec::new()));
            let provider = SdkTracerProvider::builder()
                .with_simple_exporter(Capture(Arc::clone(&spans)))
                .build();
            let subscriber = tracing_subscriber::registry().with(
                tracing_opentelemetry::layer()
                    .with_tracer(provider.tracer("nested-trace-test"))
                    .with_filter(tracing_subscriber::filter::filter_fn(|metadata| {
                        metadata.target() == "task_history"
                    })),
            );
            let mut builder = RequestContextBuilder::new(Protocol::FlightSQL)
                .with_client_trace_id(pin.map(Arc::from));
            if let Some(traceparent) = traceparent {
                builder = builder.with_trace_parent(Some(TraceParent {
                    trace_id: TraceId::from_hex(traceparent).expect("valid trace id"),
                    span_id: caller,
                    trace_flags: TraceFlags::SAMPLED,
                }));
            }
            let request = builder.build();
            if let Some(propagated) = propagated {
                request.propagate_trace_id(Arc::from(propagated));
            }

            tracing::subscriber::with_default(subscriber, || {
                let root = tracing::info_span!(target: "task_history", "root");
                let trace = begin_task_trace(&root, &request);
                let _trace = trace.enter();
                let _root = root.enter();
                let child = tracing::info_span!(target: "task_history", "child");
                let _child_trace = begin_task_trace(&child, &request);
            });
            provider.force_flush().expect("flush captured spans");
            let spans = spans.lock().expect("capture lock");
            let root = spans.iter().find(|span| span.name == "root").expect("root");
            let child = spans
                .iter()
                .find(|span| span.name == "child")
                .expect("child");
            assert_eq!(
                root.span_context.trace_id() == pinned,
                root_parent != SpanId::INVALID
            );
            assert_eq!(child.span_context.trace_id(), root.span_context.trace_id());
            assert_eq!(child.parent_span_id, root.span_context.span_id());
            assert_eq!(root.parent_span_id, root_parent);
        }
    }

    /// A caller's unsampled `traceparent` marks every span of the request's
    /// trace — the root task and the tasks it starts, numbered by
    /// `tracing-opentelemetry` — while they stay sampled, so task history still
    /// records them. A sampled caller, or one whose `traceparent` names another
    /// trace than the pinned one, marks nothing.
    #[test]
    fn an_unsampled_caller_marks_every_span_of_its_trace() {
        use opentelemetry::trace::TracerProvider;
        use opentelemetry_sdk::{
            error::OTelSdkResult,
            trace::{SdkTracerProvider, SpanData, SpanExporter},
        };
        use runtime_request_context::TraceParent;
        use tracing_subscriber::{Layer as _, layer::SubscriberExt as _};

        #[derive(Debug)]
        struct Capture(Arc<std::sync::Mutex<Vec<SpanData>>>);

        impl SpanExporter for Capture {
            fn export(
                &self,
                batch: Vec<SpanData>,
            ) -> impl std::future::Future<Output = OTelSdkResult> {
                self.0.lock().expect("capture lock").extend(batch);
                std::future::ready(Ok(()))
            }
        }

        let caller = SpanId::from_hex("b7ad6b7169203331").expect("valid parent id");
        for (traceparent_trace, flags, marked) in [
            (PINNED, TraceFlags::default(), true),
            (PINNED, TraceFlags::SAMPLED, false),
            (PROPAGATED, TraceFlags::default(), false),
        ] {
            let spans = Arc::new(std::sync::Mutex::new(Vec::new()));
            let provider = SdkTracerProvider::builder()
                .with_simple_exporter(Capture(Arc::clone(&spans)))
                .build();
            let subscriber = tracing_subscriber::registry().with(
                tracing_opentelemetry::layer()
                    .with_tracer(provider.tracer("unsampled-test"))
                    .with_filter(tracing_subscriber::filter::filter_fn(|metadata| {
                        metadata.target() == "task_history"
                    })),
            );
            let request = RequestContextBuilder::new(Protocol::Http)
                .with_client_trace_id(Some(Arc::from(PINNED)))
                .with_trace_parent(Some(TraceParent {
                    trace_id: TraceId::from_hex(traceparent_trace).expect("valid trace id"),
                    span_id: caller,
                    trace_flags: flags,
                }))
                .build();

            tracing::subscriber::with_default(subscriber, || {
                let root = tracing::info_span!(target: "task_history", "root");
                let trace = begin_task_trace(&root, &request);
                let _trace = trace.enter();
                let _root = root.enter();
                let child = tracing::info_span!(target: "task_history", "child");
                let _child = child.enter();
                let grandchild = tracing::info_span!(target: "task_history", "grandchild");
                drop(grandchild);
            });
            provider.force_flush().expect("flush captured spans");
            let spans = spans.lock().expect("capture lock");
            let mut seen: Vec<(&str, bool, bool)> = spans
                .iter()
                .map(|span| {
                    (
                        span.name.as_ref(),
                        is_caller_unsampled(&span.span_context),
                        span.span_context.is_sampled(),
                    )
                })
                .collect();
            seen.sort_unstable();
            assert_eq!(
                seen,
                vec![
                    ("child", marked, true),
                    ("grandchild", marked, true),
                    ("root", marked, true),
                ],
                "traceparent {traceparent_trace} with flags {flags:?}"
            );
        }
    }

    /// Each task at the root of a request joins its pinned trace, not only the
    /// first: a request can start several, one after another.
    #[test]
    fn every_root_task_of_a_pinned_request_joins_its_trace() {
        use opentelemetry::trace::TracerProvider;
        use opentelemetry_sdk::trace::SdkTracerProvider;
        use runtime_request_context::TraceParent;
        use tracing_subscriber::{Layer as _, layer::SubscriberExt as _};

        let pinned = TraceId::from_hex(PINNED).expect("valid trace id");
        let caller = SpanId::from_hex("b7ad6b7169203331").expect("valid parent id");
        let provider = SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("root-join-test"))
                .with_filter(tracing_subscriber::filter::filter_fn(|metadata| {
                    metadata.target() == "task_history"
                })),
        );
        let request = RequestContextBuilder::new(Protocol::Http)
            .with_client_trace_id(Some(Arc::from(PINNED)))
            .with_trace_parent(Some(TraceParent {
                trace_id: pinned,
                span_id: caller,
                trace_flags: TraceFlags::SAMPLED,
            }))
            .build();

        tracing::subscriber::with_default(subscriber, || {
            for _ in 0..2 {
                let root = tracing::info_span!(target: "task_history", "root");
                let _trace = begin_task_trace(&root, &request);
                assert_eq!(root.context().span().span_context().trace_id(), pinned);
            }
        });
    }

    fn unpinned() -> RequestContext {
        RequestContextBuilder::new(Protocol::Http).build()
    }

    fn pinned() -> RequestContext {
        RequestContextBuilder::new(Protocol::Http)
            .with_client_trace_id(Some(Arc::from(PINNED)))
            .build()
    }

    /// The console renders this span as `name{fields}:`, so the name, the
    /// target that keeps it enabled, and the id being its only field are all
    /// part of what an operator greps for.
    #[test]
    fn trace_span_renders_the_id_and_nothing_else() {
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry());

        let span = begin_task_trace(&Span::none(), &pinned());
        let metadata = span.metadata().expect("the span has metadata");

        assert_eq!(metadata.name(), TRACE_SPAN_NAME);
        assert_eq!(metadata.target(), TRACE_SPAN_TARGET);
        assert_eq!(
            metadata
                .fields()
                .iter()
                .map(|f| f.name())
                .collect::<Vec<_>>(),
            vec!["trace_id"],
            "the console renders every field of this span, so the id must be the only one"
        );
        assert!(
            TRACE_SPAN_TARGET.starts_with("runtime"),
            "the default log filter enables `runtime` targets; another prefix \
             would leave the span disabled and the id unlogged"
        );
    }

    /// A pinned id plus a proxy-injected `traceparent` name two different
    /// traces, so the `traceparent` span is not this task's parent under the
    /// pinned id. Recording it would put an edge in the task-history tree that
    /// exists in no caller's graph.
    #[test]
    fn a_parent_span_from_another_trace_is_not_recorded() {
        use opentelemetry::trace::{SpanId, TraceId as OtelTraceId};
        use runtime_request_context::TraceParent;

        let other_trace = OtelTraceId::from_hex("0af7651916cd43dd8448eb211c80319c")
            .expect("hardcoded trace id is valid hex");
        let span_id = SpanId::from_hex("b7ad6b7169203331").expect("hardcoded span id is valid hex");

        let conflicting = RequestContextBuilder::new(Protocol::Http)
            .with_client_trace_id(Some(Arc::from(PINNED)))
            .with_trace_parent(Some(TraceParent {
                trace_id: other_trace,
                span_id,
                trace_flags: TraceFlags::SAMPLED,
            }))
            .build();
        assert_eq!(same_trace_parent_span(&conflicting, PINNED), None);

        // The agreeing case is what the parent column is for, and still works.
        let agreeing = RequestContextBuilder::new(Protocol::Http)
            .with_trace_parent(Some(TraceParent {
                trace_id: other_trace,
                span_id,
                trace_flags: TraceFlags::SAMPLED,
            }))
            .build();
        assert_eq!(
            same_trace_parent_span(&agreeing, &other_trace.to_string()),
            Some(span_id)
        );
    }

    /// No client id and no task-history layer installed — the span carries no
    /// trace id to borrow, so one is minted rather than left empty.
    ///
    /// Two calls give two ids, which is right for two tasks and a trap for one:
    /// a caller that resolves again later, rather than holding the span it
    /// already has, logs the second half of a task under an id the first half
    /// never mentioned — see `QueryHandle::trace_span`.
    #[test]
    fn resolve_generates_a_distinct_id_per_call() {
        let ctx = unpinned();

        let first = resolve_trace_id(&ctx, &Span::none());
        assert_eq!(first.len(), 32);
        assert!(
            first
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
        assert_ne!(first, resolve_trace_id(&ctx, &Span::none()));
    }

    /// The other half of that trap: a *pinned* id is stable across calls, so a
    /// re-resolve looks harmless in exactly the configuration most people run
    /// and forks the id only when task history is off and nothing is pinned.
    #[test]
    fn resolve_is_stable_across_calls_when_the_client_pinned_an_id() {
        let ctx = pinned();

        assert_eq!(&*resolve_trace_id(&ctx, &Span::none()), PINNED);
        assert_eq!(&*resolve_trace_id(&ctx, &Span::none()), PINNED);
    }

    const PROPAGATED: &str = "0af7651916cd43dd8448eb211c80319c";

    /// The whole point of propagating an id through a Flight ticket: the task
    /// that runs the query adopts the id an earlier RPC already returned,
    /// rather than generating one the client never saw.
    #[test]
    fn resolve_adopts_a_propagated_id_instead_of_generating_one() {
        let ctx = unpinned();
        ctx.propagate_trace_id(Arc::from(PROPAGATED));

        assert_eq!(&*resolve_trace_id(&ctx, &Span::none()), PROPAGATED);
        assert_eq!(
            &*resolve_trace_id(&ctx, &Span::none()),
            PROPAGATED,
            "an adopted id is stable, unlike a generated one"
        );
    }

    /// A client that pinned an id gets that id, even on a request whose ticket
    /// carries one: the pinned id is the caller's and is what it correlates on.
    #[test]
    fn a_pinned_id_beats_a_propagated_one() {
        let ctx = pinned();
        ctx.propagate_trace_id(Arc::from(PROPAGATED));

        assert_eq!(&*resolve_trace_id(&ctx, &Span::none()), PINNED);
    }

    /// Only the request's top task anchors itself on the trace. A nested task
    /// is already in it through the task above, and re-anchoring would trade
    /// that task's real parent for one that names nothing.
    #[test]
    fn only_the_first_task_of_a_request_joins_the_trace() {
        let ctx = unpinned();
        ctx.propagate_trace_id(Arc::from(PROPAGATED));

        assert_eq!(
            ctx.claim_propagated_trace().map(AsRef::as_ref),
            Some(PROPAGATED),
            "the top task joins"
        );
        assert!(
            ctx.claim_propagated_trace().is_none(),
            "a nested task must not re-anchor"
        );

        assert_eq!(
            &*resolve_trace_id(&ctx, &Span::none()),
            PROPAGATED,
            "a nested task still logs under the same id"
        );
    }

    /// A second id cannot move a request already numbered — the task that read
    /// the first has already logged under it.
    #[test]
    fn the_first_propagated_id_wins() {
        let ctx = unpinned();
        ctx.propagate_trace_id(Arc::from(PROPAGATED));
        ctx.propagate_trace_id(Arc::from(PINNED));

        assert_eq!(&*resolve_trace_id(&ctx, &Span::none()), PROPAGATED);
    }

    /// `GetFlightInfo` returns the id before the query runs, and `DoGet` has to
    /// end up on the same one, so the minting has to happen exactly once.
    #[test]
    fn publish_mints_one_id_and_records_it_for_the_request() {
        let ctx = unpinned();

        let published = publish_trace_id(&ctx);
        assert_eq!(published.len(), TRACE_ID_HEX_LEN);
        assert_eq!(
            publish_trace_id(&ctx),
            published,
            "a second call must return the id already handed to the client"
        );
        assert_eq!(
            ctx.propagated_trace_id().map(AsRef::as_ref),
            Some(&*published),
            "the id has to be on the request, or the task would resolve another"
        );
        assert_eq!(&*resolve_trace_id(&ctx, &Span::none()), &*published);
    }

    /// A pinned id is returned as-is and not recorded as propagated: it is
    /// already the request's settled id, and the task that runs the query
    /// joins it itself.
    #[test]
    fn publish_returns_a_pinned_id_without_adopting_it() {
        let ctx = pinned();

        assert_eq!(&*publish_trace_id(&ctx), PINNED);
        assert!(ctx.propagated_trace_id().is_none());
    }

    /// Two requests get two ids — the id identifies a query, not a connection,
    /// which is the whole reason a pooled client cannot pin one up front.
    #[test]
    fn publish_mints_a_distinct_id_per_request() {
        assert_ne!(publish_trace_id(&unpinned()), publish_trace_id(&unpinned()));
    }
}
