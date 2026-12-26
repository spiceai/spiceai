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

//! The OTLP traces store: one Cayenne table with a narrow, fixed schema that holds every span
//! of an export.
//!
//! A `from: otlp:traces` dataset stores them ([`crate::otlp_datasets`]). Each span becomes one
//! row whose columns are the OTLP `Span` fields, with the resource and scope columns of the
//! logs store. Span, resource and scope attributes are JSON objects in the metrics store's
//! encoding, and a span's events and links are JSON arrays, so a new attribute key never
//! changes the schema.
//!
//! Like logs, spans are appended without deduplicating. OTLP delivery is at least once, so a
//! retried export is stored again, as the OTLP specification accepts for telemetry. A key of
//! `(trace_id, span_id)` would not make retries safe either: SDKs and proxies do send distinct
//! spans that share an id, and a key would keep only one of them.

use std::fmt::{self, Write as _};
use std::sync::{Arc, LazyLock, Weak};

use arrow::array::{
    ArrayBuilder, ArrayRef, Int64Builder, StringBuilder, TimestampNanosecondBuilder, UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use opentelemetry::metrics::Counter;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::TraceService;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::trace::v1::{Span, span, status};
use runtime_query_engine::query_engine::QueryEngine;
use tonic::{Request, Response, Status, async_trait};

use crate::Runtime;
use crate::opentelemetry_logs::{
    MAX_LOGS_MESSAGE_BYTES, METER, ResourceColumns, ScopeColumns, UTC, append_id, encoded_id_len,
    non_empty, now_unix_nanos, run_batch_builder, timestamp_type,
};
use crate::opentelemetry_store::{AttributesJson, JsonString};
use crate::otlp_datasets::{OtlpSignal, SignalStore};

/// The traces store's time column: when the span started.
pub const TRACES_TIME_COLUMN: &str = "timestamp";

/// Rows per traces store batch. Bounds the memory one batch takes, since resource and scope
/// columns repeat on every row.
pub const MAX_TRACES_BATCH_ROWS: usize = 8192;

/// Expanded string bytes per traces store batch. This keeps every `Utf8` column well below
/// its 32-bit Arrow offset limit when resource and scope values repeat across many rows.
const MAX_TRACES_BATCH_STRING_BYTES: usize = 256 * 1024 * 1024;

/// Expanded string bytes per traces export, across all its batches. Resource and scope values
/// repeat on every row, so a small export can otherwise expand to an unbounded size.
const MAX_TRACES_EXPORT_STRING_BYTES: usize = 4 * MAX_TRACES_MESSAGE_BYTES;

/// Largest OTLP traces message the gRPC receiver accepts: the logs receiver's bound, which is
/// also the bound on an OTLP/HTTP body. The gRPC default of 4 MiB rejects a Collector batch of
/// 8,192 spans with a few attributes each.
pub const MAX_TRACES_MESSAGE_BYTES: usize = MAX_LOGS_MESSAGE_BYTES;

/// The fixed schema of the OTLP traces store table.
pub static TRACES_STORE_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new(TRACES_TIME_COLUMN, timestamp_type(), false),
        Field::new("end_timestamp", timestamp_type(), true),
        Field::new("duration_ns", DataType::Int64, true),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        Field::new("parent_span_id", DataType::Utf8, true),
        Field::new("trace_state", DataType::Utf8, true),
        Field::new("flags", DataType::UInt32, true),
        Field::new("span_name", DataType::Utf8, true),
        Field::new("span_kind", DataType::Utf8, true),
        Field::new("status_code", DataType::Utf8, true),
        Field::new("status_message", DataType::Utf8, true),
        Field::new("attributes", DataType::Utf8, true),
        Field::new("events", DataType::Utf8, true),
        Field::new("links", DataType::Utf8, true),
        Field::new("dropped_attributes_count", DataType::UInt32, true),
        Field::new("dropped_events_count", DataType::UInt32, true),
        Field::new("dropped_links_count", DataType::UInt32, true),
        Field::new("service_name", DataType::Utf8, true),
        Field::new("resource_attributes", DataType::Utf8, true),
        Field::new("resource_schema_url", DataType::Utf8, true),
        Field::new("scope_name", DataType::Utf8, true),
        Field::new("scope_version", DataType::Utf8, true),
        Field::new("scope_attributes", DataType::Utf8, true),
        Field::new("scope_schema_url", DataType::Utf8, true),
    ]))
});

/// Spans committed to each traces store dataset. Ingest throughput is its rate.
static SPANS_WRITTEN: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("otlp_spans_written")
        .with_description(
            "Cumulative number of OpenTelemetry spans written to each traces dataset.",
        )
        .build()
});

/// A span's kind as stored: the OTLP name in lowercase, or `None` when it is unspecified or a
/// value this version of OTLP does not define.
fn span_kind_name(kind: i32) -> Option<&'static str> {
    match span::SpanKind::try_from(kind).ok()? {
        span::SpanKind::Unspecified => None,
        span::SpanKind::Internal => Some("internal"),
        span::SpanKind::Server => Some("server"),
        span::SpanKind::Client => Some("client"),
        span::SpanKind::Producer => Some("producer"),
        span::SpanKind::Consumer => Some("consumer"),
    }
}

/// A span's status code as stored: `ok` or `error`, or `None` when it is unset, absent, or a
/// value this version of OTLP does not define.
fn status_code_name(
    status: Option<&opentelemetry_proto::tonic::trace::v1::Status>,
) -> Option<&'static str> {
    match status::StatusCode::try_from(status?.code).ok()? {
        status::StatusCode::Unset => None,
        status::StatusCode::Ok => Some("ok"),
        status::StatusCode::Error => Some("error"),
    }
}

/// A trace or span id in a JSON document: lowercase hex as a string, or `null` when it is
/// absent or all zero, as the id columns store it.
struct IdJson<'a>(&'a [u8]);

impl fmt::Display for IdJson<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.iter().all(|byte| *byte == 0) {
            return f.write_str("null");
        }
        f.write_char('"')?;
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        f.write_char('"')
    }
}

/// A span's events as a JSON array, in the order the span lists them:
/// `[{"time_unix_nano":"…","name":…,"attributes":{…},"dropped_attributes_count":…}]`.
/// The time is a decimal string, as OTLP/JSON writes 64-bit integers: a nanosecond time is
/// past 2^53, so a JSON number would be rounded by readers that parse numbers as doubles.
struct EventsJson<'a>(&'a [span::Event]);

impl fmt::Display for EventsJson<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_char('[')?;
        for (i, event) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_char(',')?;
            }
            write!(
                f,
                "{{\"time_unix_nano\":\"{}\",\"name\":{},\"attributes\":{},\"dropped_attributes_count\":{}}}",
                event.time_unix_nano,
                JsonString(&event.name),
                AttributesJson::new(&event.attributes),
                event.dropped_attributes_count
            )?;
        }
        f.write_char(']')
    }
}

/// A string in a JSON document, or `null` when it is empty, as the string columns store an
/// empty value.
struct OptionalJsonString<'a>(&'a str);

impl fmt::Display for OptionalJsonString<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            f.write_str("null")
        } else {
            JsonString(self.0).fmt(f)
        }
    }
}

/// A span's links as a JSON array, in the order the span lists them:
/// `[{"trace_id":…,"span_id":…,"trace_state":…,"flags":…,"attributes":{…},"dropped_attributes_count":…}]`.
/// An empty id or trace state is `null`, as in the span's own columns.
struct LinksJson<'a>(&'a [span::Link]);

impl fmt::Display for LinksJson<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_char('[')?;
        for (i, link) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_char(',')?;
            }
            write!(
                f,
                "{{\"trace_id\":{},\"span_id\":{},\"trace_state\":{},\"flags\":{},\"attributes\":{},\"dropped_attributes_count\":{}}}",
                IdJson(&link.trace_id),
                IdJson(&link.span_id),
                OptionalJsonString(&link.trace_state),
                link.flags,
                AttributesJson::new(&link.attributes),
                link.dropped_attributes_count
            )?;
        }
        f.write_char(']')
    }
}

/// When the span started: its start time, else its end time, else when Spice received it.
/// Never 0, so time filters and retention see every span.
fn span_time(span: &Span, received_unix_nano: u64) -> u64 {
    if span.start_time_unix_nano != 0 {
        span.start_time_unix_nano
    } else if span.end_time_unix_nano != 0 {
        span.end_time_unix_nano
    } else {
        received_unix_nano
    }
}

/// Values that need conversion or validation before a span can be appended.
struct PreparedSpan {
    timestamp: i64,
    end_timestamp: Option<i64>,
    /// `end - start`, when the span has both; negative when it ends before it starts, as sent.
    duration_ns: Option<i64>,
    attributes: String,
    events: String,
    links: String,
    string_bytes: usize,
}

impl PreparedSpan {
    /// `None` when a time of the span is past the last instant a nanosecond timestamp holds.
    fn new(
        resource: &ResourceColumns<'_>,
        scope: &ScopeColumns<'_>,
        span: &Span,
        received_unix_nano: u64,
    ) -> Option<Self> {
        let timestamp = i64::try_from(span_time(span, received_unix_nano)).ok()?;
        let end_timestamp = match span.end_time_unix_nano {
            0 => None,
            end => Some(i64::try_from(end).ok()?),
        };
        let duration_ns = match (span.start_time_unix_nano, end_timestamp) {
            // Both fit an i64, so their difference does too.
            (start @ 1.., Some(end)) => i64::try_from(start).ok().map(|start| end - start),
            _ => None,
        };
        let attributes = AttributesJson::new(&span.attributes).to_string();
        let events = EventsJson(&span.events).to_string();
        let links = LinksJson(&span.links).to_string();
        let status = span.status.as_ref();
        let string_bytes = [
            encoded_id_len(&span.trace_id),
            encoded_id_len(&span.span_id),
            encoded_id_len(&span.parent_span_id),
            span.trace_state.len(),
            span.name.len(),
            span_kind_name(span.kind).map_or(0, str::len),
            status_code_name(status).map_or(0, str::len),
            status.map_or(0, |status| status.message.len()),
            attributes.len(),
            events.len(),
            links.len(),
            resource.service_name.as_deref().map_or(0, str::len),
            resource.attributes.len(),
            resource.schema_url.map_or(0, str::len),
            scope.name.map_or(0, str::len),
            scope.version.map_or(0, str::len),
            scope.attributes.len(),
            scope.schema_url.map_or(0, str::len),
        ]
        .into_iter()
        .fold(0_usize, usize::saturating_add);
        Some(Self {
            timestamp,
            end_timestamp,
            duration_ns,
            attributes,
            events,
            links,
            string_bytes,
        })
    }
}

/// Builders for every column of [`TRACES_STORE_SCHEMA`].
struct TracesBuilders {
    timestamp: TimestampNanosecondBuilder,
    end_timestamp: TimestampNanosecondBuilder,
    duration_ns: Int64Builder,
    trace_id: StringBuilder,
    span_id: StringBuilder,
    parent_span_id: StringBuilder,
    trace_state: StringBuilder,
    flags: UInt32Builder,
    span_name: StringBuilder,
    span_kind: StringBuilder,
    status_code: StringBuilder,
    status_message: StringBuilder,
    attributes: StringBuilder,
    events: StringBuilder,
    links: StringBuilder,
    dropped_attributes_count: UInt32Builder,
    dropped_events_count: UInt32Builder,
    dropped_links_count: UInt32Builder,
    service_name: StringBuilder,
    resource_attributes: StringBuilder,
    resource_schema_url: StringBuilder,
    scope_name: StringBuilder,
    scope_version: StringBuilder,
    scope_attributes: StringBuilder,
    scope_schema_url: StringBuilder,
    /// Scratch for an id's hex, reused across spans.
    id_scratch: String,
}

impl TracesBuilders {
    fn with_capacity(rows: usize) -> Self {
        let strings = || StringBuilder::with_capacity(rows, 0);
        let timestamps = || TimestampNanosecondBuilder::with_capacity(rows).with_timezone(UTC);
        Self {
            timestamp: timestamps(),
            end_timestamp: timestamps(),
            duration_ns: Int64Builder::with_capacity(rows),
            trace_id: strings(),
            span_id: strings(),
            parent_span_id: strings(),
            trace_state: strings(),
            flags: UInt32Builder::with_capacity(rows),
            span_name: strings(),
            span_kind: strings(),
            status_code: strings(),
            status_message: strings(),
            attributes: strings(),
            events: strings(),
            links: strings(),
            dropped_attributes_count: UInt32Builder::with_capacity(rows),
            dropped_events_count: UInt32Builder::with_capacity(rows),
            dropped_links_count: UInt32Builder::with_capacity(rows),
            service_name: strings(),
            resource_attributes: strings(),
            resource_schema_url: strings(),
            scope_name: strings(),
            scope_version: strings(),
            scope_attributes: strings(),
            scope_schema_url: strings(),
            id_scratch: String::new(),
        }
    }

    fn len(&self) -> usize {
        self.timestamp.len()
    }

    fn append(
        &mut self,
        resource: &ResourceColumns<'_>,
        scope: &ScopeColumns<'_>,
        span: &Span,
        prepared: &PreparedSpan,
    ) {
        let status = span.status.as_ref();
        self.timestamp.append_value(prepared.timestamp);
        self.end_timestamp.append_option(prepared.end_timestamp);
        self.duration_ns.append_option(prepared.duration_ns);
        append_id(&mut self.trace_id, &span.trace_id, &mut self.id_scratch);
        append_id(&mut self.span_id, &span.span_id, &mut self.id_scratch);
        append_id(
            &mut self.parent_span_id,
            &span.parent_span_id,
            &mut self.id_scratch,
        );
        self.trace_state.append_option(non_empty(&span.trace_state));
        self.flags.append_value(span.flags);
        self.span_name.append_option(non_empty(&span.name));
        self.span_kind.append_option(span_kind_name(span.kind));
        self.status_code.append_option(status_code_name(status));
        self.status_message
            .append_option(status.and_then(|status| non_empty(&status.message)));
        self.attributes.append_value(&prepared.attributes);
        self.events.append_value(&prepared.events);
        self.links.append_value(&prepared.links);
        self.dropped_attributes_count
            .append_value(span.dropped_attributes_count);
        self.dropped_events_count
            .append_value(span.dropped_events_count);
        self.dropped_links_count
            .append_value(span.dropped_links_count);
        self.service_name
            .append_option(resource.service_name.as_deref());
        self.resource_attributes.append_value(&resource.attributes);
        self.resource_schema_url.append_option(resource.schema_url);
        self.scope_name.append_option(scope.name);
        self.scope_version.append_option(scope.version);
        self.scope_attributes.append_value(&scope.attributes);
        self.scope_schema_url.append_option(scope.schema_url);
    }

    /// The rows appended since the last call, as a batch. The builders are left empty.
    fn finish(&mut self) -> Result<RecordBatch, ArrowError> {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.end_timestamp.finish()),
            Arc::new(self.duration_ns.finish()),
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(self.parent_span_id.finish()),
            Arc::new(self.trace_state.finish()),
            Arc::new(self.flags.finish()),
            Arc::new(self.span_name.finish()),
            Arc::new(self.span_kind.finish()),
            Arc::new(self.status_code.finish()),
            Arc::new(self.status_message.finish()),
            Arc::new(self.attributes.finish()),
            Arc::new(self.events.finish()),
            Arc::new(self.links.finish()),
            Arc::new(self.dropped_attributes_count.finish()),
            Arc::new(self.dropped_events_count.finish()),
            Arc::new(self.dropped_links_count.finish()),
            Arc::new(self.service_name.finish()),
            Arc::new(self.resource_attributes.finish()),
            Arc::new(self.resource_schema_url.finish()),
            Arc::new(self.scope_name.finish()),
            Arc::new(self.scope_version.finish()),
            Arc::new(self.scope_attributes.finish()),
            Arc::new(self.scope_schema_url.finish()),
        ];
        RecordBatch::try_new(Arc::clone(&TRACES_STORE_SCHEMA), columns)
    }
}

/// Number of spans in an export.
#[must_use]
pub fn span_count(request: &ExportTraceServiceRequest) -> usize {
    request
        .resource_spans
        .iter()
        .flat_map(|r| &r.scope_spans)
        .map(|s| s.spans.len())
        .sum()
}

/// The traces store batches of an export, and how many of its spans could not be stored.
pub struct TracesBatches {
    pub batches: Vec<RecordBatch>,
    /// Spans with a time past the last instant a nanosecond timestamp holds.
    pub rejected: usize,
}

/// Every span of `request`, in order, as traces store batches of at most `max_rows` rows.
/// `received_unix_nano` is the time of a span that has neither a start nor an end time.
///
/// # Errors
///
/// `InvalidArgumentError` when one span, or the whole export, expands to more string bytes
/// than a batch or an export holds, and another error if a batch cannot be assembled.
pub fn export_to_batches(
    request: &ExportTraceServiceRequest,
    received_unix_nano: u64,
    max_rows: usize,
) -> Result<TracesBatches, ArrowError> {
    export_to_batches_with_limits(
        request,
        received_unix_nano,
        max_rows,
        MAX_TRACES_BATCH_STRING_BYTES,
        MAX_TRACES_EXPORT_STRING_BYTES,
    )
}

fn export_to_batches_with_limits(
    request: &ExportTraceServiceRequest,
    received_unix_nano: u64,
    max_rows: usize,
    max_string_bytes: usize,
    max_export_string_bytes: usize,
) -> Result<TracesBatches, ArrowError> {
    let max_rows = max_rows.max(1);
    let max_string_bytes = max_string_bytes.max(1);
    let total = span_count(request);
    let mut batches = Vec::with_capacity(total.div_ceil(max_rows));
    let mut rejected = 0;
    let mut batch_string_bytes = 0_usize;
    let mut export_string_bytes = 0_usize;
    let mut builders = TracesBuilders::with_capacity(total.min(max_rows));
    for resource_spans in &request.resource_spans {
        let resource = ResourceColumns::new(
            resource_spans
                .resource
                .as_ref()
                .map_or(&[][..], |r| r.attributes.as_slice()),
            &resource_spans.schema_url,
        );
        for scope_spans in &resource_spans.scope_spans {
            let scope = ScopeColumns::new(scope_spans.scope.as_ref(), &scope_spans.schema_url);
            for span in &scope_spans.spans {
                let Some(prepared) = PreparedSpan::new(&resource, &scope, span, received_unix_nano)
                else {
                    rejected += 1;
                    continue;
                };
                if prepared.string_bytes > max_string_bytes {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "The OpenTelemetry traces export contains one span that expands to {} string bytes, above the per-batch limit of {max_string_bytes} bytes; reduce the span's attributes, events or links",
                        prepared.string_bytes
                    )));
                }
                export_string_bytes = export_string_bytes.saturating_add(prepared.string_bytes);
                if export_string_bytes > max_export_string_bytes {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "The OpenTelemetry traces export expands to more than {max_export_string_bytes} string bytes, with resource and scope attributes repeated on every span; send its spans in smaller exports"
                    )));
                }
                if builders.len() > 0
                    && batch_string_bytes.saturating_add(prepared.string_bytes) > max_string_bytes
                {
                    batches.push(builders.finish()?);
                    batch_string_bytes = 0;
                }
                builders.append(&resource, &scope, span, &prepared);
                batch_string_bytes = batch_string_bytes.saturating_add(prepared.string_bytes);
                if builders.len() == max_rows {
                    batches.push(builders.finish()?);
                    batch_string_bytes = 0;
                }
            }
        }
    }
    if builders.len() > 0 {
        batches.push(builders.finish()?);
    }
    Ok(TracesBatches { batches, rejected })
}

/// The partial-success message for spans whose time a timestamp cannot hold.
const OUT_OF_RANGE_TIME_MESSAGE: &str = "Spans with a start_time_unix_nano or end_time_unix_nano after 2262-04-11T23:47:16Z were rejected: no timestamp can hold them.";

/// The OpenTelemetry traces ingest service (the `TraceService::export` handler).
pub struct TracesIngestService {
    /// The `from: otlp:traces` datasets every export is stored in.
    pub(crate) store: SignalStore,
}

#[async_trait]
impl TraceService for TracesIngestService {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> std::result::Result<Response<ExportTraceServiceResponse>, Status> {
        crate::auth::write_access::ensure_otlp_grpc_write_access().await?;
        let request = request.into_inner();
        let spans = span_count(&request);
        if spans == 0 {
            return Ok(Response::new(ExportTraceServiceResponse::default()));
        }
        let targets = self.store.ready_targets().await?;
        // Built on the rayon pool: an export can hold hundreds of thousands of spans, and
        // converting them on the gRPC or HTTP runtime would stall every other request it
        // serves, including `/health`.
        let received_unix_nano = now_unix_nanos();
        let TracesBatches { batches, rejected } =
            run_batch_builder(OtlpSignal::Traces, request, move |request| {
                export_to_batches(request, received_unix_nano, MAX_TRACES_BATCH_ROWS)
            })
            .await?;
        if batches.is_empty() {
            return Err(Status::invalid_argument(format!(
                "All {rejected} spans were rejected. {OUT_OF_RANGE_TIME_MESSAGE}"
            )));
        }
        self.store
            .store(&targets, &batches, spans - rejected)
            .await?;
        let partial_success = (rejected > 0).then(|| ExportTracePartialSuccess {
            rejected_spans: i64::try_from(rejected).unwrap_or(i64::MAX),
            error_message: OUT_OF_RANGE_TIME_MESSAGE.to_string(),
        });
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success,
        }))
    }
}

/// Builds the OpenTelemetry traces ingest service.
///
/// Exposed so the handler can be driven directly (e.g. in tests) without a gRPC transport;
/// production wiring goes through `create_traces_service`.
#[must_use]
pub fn build_traces_service(
    datafusion: Arc<dyn QueryEngine>,
    runtime: Option<Weak<Runtime>>,
) -> TracesIngestService {
    crate::otlp_staging::check_settings();
    TracesIngestService {
        store: SignalStore::new(OtlpSignal::Traces, datafusion, runtime, &SPANS_WRITTEN),
    }
}

/// Creates the OpenTelemetry `TraceService` server for the Flight gRPC port.
#[must_use]
pub(crate) fn create_traces_service(
    datafusion: Arc<dyn QueryEngine>,
    runtime: Option<Weak<Runtime>>,
) -> crate::otlp_receiver::GrpcService<TracesIngestService> {
    crate::otlp_receiver::GrpcService::new(
        build_traces_service(datafusion, runtime),
        Some(MAX_TRACES_MESSAGE_BYTES),
    )
}

#[cfg(test)]
pub(crate) mod tests;
