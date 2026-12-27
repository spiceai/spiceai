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

//! The traces store's columns, checked against the OTLP `Span` fields they come from
//! (opentelemetry-proto `trace/v1/trace.proto`), and the ingest service's answers.

use super::*;
use crate::otlp_datasets::StoreTarget;
use arrow::array::AsArray;
use arrow::datatypes::{Int64Type, TimestampNanosecondType, UInt32Type};
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans};
use parking_lot::Mutex;
use runtime_auth::{AuthPrincipalRef, AuthRequestContext};
use runtime_query_engine::query_engine::Error as QueryEngineError;
use runtime_query_engine::query_engine::QueryRequest;
use runtime_query_engine::query_engine::Result as QueryEngineResult;
use runtime_query_engine::query_engine::UpdateType;
use runtime_request_context::{Protocol, RequestContext, RequestContextBuilder};
use serde_json::{Value as JsonValue, json};

/// When the test's exports arrive.
const RECEIVED: u64 = 1_800_000_000_000_000_000;

const TRACE_ID: [u8; 16] = [
    0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c,
];
const SPAN_ID: [u8; 8] = [0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74];
const PARENT_SPAN_ID: [u8; 8] = [0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a];

fn kv(key: &str, value: any_value::Value) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue { value: Some(value) }),
        key_strindex: 0,
    }
}

fn s(key: &str, value: &str) -> KeyValue {
    kv(key, any_value::Value::StringValue(value.to_string()))
}

fn i(key: &str, value: i64) -> KeyValue {
    kv(key, any_value::Value::IntValue(value))
}

fn request_with(resource: Vec<KeyValue>, spans: Vec<Span>) -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: resource,
                ..Resource::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "checkout-lib".to_string(),
                    version: "1.2.0".to_string(),
                    attributes: vec![s("scope.k", "v")],
                    ..InstrumentationScope::default()
                }),
                spans,
                schema_url: "https://opentelemetry.io/schemas/1.24.0".to_string(),
            }],
            schema_url: "https://opentelemetry.io/schemas/1.26.0".to_string(),
        }],
    }
}

/// An export of `spans` with no resource and no scope, so each span's string bytes are its own
/// plus the `{}` of the absent resource and scope attributes.
fn bare_request(spans: Vec<Span>) -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

/// A span with every field set.
fn full_span() -> Span {
    Span {
        trace_id: TRACE_ID.to_vec(),
        span_id: SPAN_ID.to_vec(),
        trace_state: "rojo=00f067aa0ba902b7".to_string(),
        parent_span_id: PARENT_SPAN_ID.to_vec(),
        flags: 0x301,
        name: "GET /orders".to_string(),
        kind: span::SpanKind::Server as i32,
        start_time_unix_nano: 1_700_000_000_000_000_000,
        end_time_unix_nano: 1_700_000_000_250_000_000,
        attributes: vec![s("http.method", "GET"), i("http.status_code", 500)],
        dropped_attributes_count: 2,
        events: vec![span::Event {
            time_unix_nano: 1_700_000_000_100_000_000,
            name: "exception".to_string(),
            attributes: vec![s("exception.message", "boom \"quoted\"")],
            dropped_attributes_count: 1,
        }],
        dropped_events_count: 3,
        links: vec![span::Link {
            trace_id: vec![0x11; 16],
            span_id: vec![0x22; 8],
            trace_state: "k=v".to_string(),
            attributes: vec![s("link.k", "x")],
            dropped_attributes_count: 0,
            flags: 0x100,
        }],
        dropped_links_count: 4,
        status: Some(opentelemetry_proto::tonic::trace::v1::Status {
            message: "upstream failed".to_string(),
            code: status::StatusCode::Error as i32,
        }),
    }
}

fn single_batch(request: &ExportTraceServiceRequest) -> RecordBatch {
    let TracesBatches { batches, rejected } =
        export_to_batches(request, RECEIVED, MAX_TRACES_BATCH_ROWS).expect("batches");
    assert_eq!(rejected, 0);
    assert_eq!(batches.len(), 1);
    batches.into_iter().next().expect("one batch")
}

fn strings(batch: &RecordBatch, column: &str) -> Vec<Option<String>> {
    batch
        .column_by_name(column)
        .unwrap_or_else(|| panic!("column {column}"))
        .as_string::<i32>()
        .iter()
        .map(|value| value.map(ToString::to_string))
        .collect()
}

fn timestamps(batch: &RecordBatch, column: &str) -> Vec<Option<i64>> {
    batch
        .column_by_name(column)
        .unwrap_or_else(|| panic!("column {column}"))
        .as_primitive::<TimestampNanosecondType>()
        .iter()
        .collect()
}

fn i64s(batch: &RecordBatch, column: &str) -> Vec<Option<i64>> {
    batch
        .column_by_name(column)
        .unwrap_or_else(|| panic!("column {column}"))
        .as_primitive::<Int64Type>()
        .iter()
        .collect()
}

fn u32s(batch: &RecordBatch, column: &str) -> Vec<Option<u32>> {
    batch
        .column_by_name(column)
        .unwrap_or_else(|| panic!("column {column}"))
        .as_primitive::<UInt32Type>()
        .iter()
        .collect()
}

fn json_column(batch: &RecordBatch, column: &str) -> Vec<JsonValue> {
    strings(batch, column)
        .into_iter()
        .map(|value| serde_json::from_str(&value.expect("a JSON value")).expect("valid JSON"))
        .collect()
}

#[test]
fn every_span_field_is_stored_in_its_column() {
    let request = request_with(vec![s("service.name", "checkout")], vec![full_span()]);
    let batch = single_batch(&request);
    assert_eq!(batch.schema(), *TRACES_STORE_SCHEMA);
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        timestamps(&batch, "timestamp"),
        vec![Some(1_700_000_000_000_000_000)]
    );
    assert_eq!(
        timestamps(&batch, "end_timestamp"),
        vec![Some(1_700_000_000_250_000_000)]
    );
    assert_eq!(i64s(&batch, "duration_ns"), vec![Some(250_000_000)]);
    assert_eq!(
        strings(&batch, "trace_id"),
        vec![Some("5b8efff798038103d269b633813fc60c".into())]
    );
    assert_eq!(
        strings(&batch, "span_id"),
        vec![Some("eee19b7ec3c1b174".into())]
    );
    assert_eq!(
        strings(&batch, "parent_span_id"),
        vec![Some("000000000000002a".into())]
    );
    assert_eq!(
        strings(&batch, "trace_state"),
        vec![Some("rojo=00f067aa0ba902b7".into())]
    );
    assert_eq!(u32s(&batch, "flags"), vec![Some(0x301)]);
    assert_eq!(
        strings(&batch, "span_name"),
        vec![Some("GET /orders".into())]
    );
    assert_eq!(strings(&batch, "span_kind"), vec![Some("server".into())]);
    assert_eq!(strings(&batch, "status_code"), vec![Some("error".into())]);
    assert_eq!(
        strings(&batch, "status_message"),
        vec![Some("upstream failed".into())]
    );
    assert_eq!(
        json_column(&batch, "attributes"),
        vec![json!({"http.method": "GET", "http.status_code": 500})]
    );
    assert_eq!(
        json_column(&batch, "events"),
        vec![json!([{
            "time_unix_nano": "1700000000100000000",
            "name": "exception",
            "attributes": {"exception.message": "boom \"quoted\""},
            "dropped_attributes_count": 1
        }])]
    );
    assert_eq!(
        json_column(&batch, "links"),
        vec![json!([{
            "trace_id": "11111111111111111111111111111111",
            "span_id": "2222222222222222",
            "trace_state": "k=v",
            "flags": 256,
            "attributes": {"link.k": "x"},
            "dropped_attributes_count": 0
        }])]
    );
    assert_eq!(u32s(&batch, "dropped_attributes_count"), vec![Some(2)]);
    assert_eq!(u32s(&batch, "dropped_events_count"), vec![Some(3)]);
    assert_eq!(u32s(&batch, "dropped_links_count"), vec![Some(4)]);
    assert_eq!(
        strings(&batch, "service_name"),
        vec![Some("checkout".into())]
    );
    assert_eq!(
        json_column(&batch, "resource_attributes"),
        vec![json!({"service.name": "checkout"})]
    );
    assert_eq!(
        strings(&batch, "resource_schema_url"),
        vec![Some("https://opentelemetry.io/schemas/1.26.0".into())]
    );
    assert_eq!(
        strings(&batch, "scope_name"),
        vec![Some("checkout-lib".into())]
    );
    assert_eq!(strings(&batch, "scope_version"), vec![Some("1.2.0".into())]);
    assert_eq!(
        json_column(&batch, "scope_attributes"),
        vec![json!({"scope.k": "v"})]
    );
    assert_eq!(
        strings(&batch, "scope_schema_url"),
        vec![Some("https://opentelemetry.io/schemas/1.24.0".into())]
    );
}

#[test]
fn unset_fields_are_null_and_time_falls_back() {
    let unset = Span::default();
    let end_only = Span {
        end_time_unix_nano: 2_000,
        ..Span::default()
    };
    let request = bare_request(vec![unset, end_only]);
    let batch = single_batch(&request);
    // No start: the end; neither: the time Spice received the export.
    assert_eq!(
        timestamps(&batch, "timestamp"),
        vec![Some(i64::try_from(RECEIVED).expect("fits")), Some(2_000)]
    );
    assert_eq!(timestamps(&batch, "end_timestamp"), vec![None, Some(2_000)]);
    // A duration needs both a start and an end.
    assert_eq!(i64s(&batch, "duration_ns"), vec![None, None]);
    for column in [
        "trace_id",
        "span_id",
        "parent_span_id",
        "trace_state",
        "span_name",
        "span_kind",
        "status_code",
        "status_message",
        "service_name",
        "resource_schema_url",
        "scope_name",
        "scope_version",
        "scope_schema_url",
    ] {
        assert_eq!(strings(&batch, column), vec![None, None], "{column}");
    }
    for column in ["attributes", "resource_attributes", "scope_attributes"] {
        assert_eq!(
            json_column(&batch, column),
            vec![json!({}), json!({})],
            "{column}"
        );
    }
    assert_eq!(json_column(&batch, "events"), vec![json!([]), json!([])]);
    assert_eq!(json_column(&batch, "links"), vec![json!([]), json!([])]);
    assert_eq!(u32s(&batch, "flags"), vec![Some(0), Some(0)]);
    assert_eq!(u32s(&batch, "dropped_events_count"), vec![Some(0), Some(0)]);
}

#[test]
fn all_zero_ids_are_null_as_w3c_trace_context_invalid_ids() {
    let span = Span {
        trace_id: vec![0; 16],
        span_id: vec![0; 8],
        parent_span_id: vec![0; 8],
        links: vec![span::Link {
            trace_id: vec![0; 16],
            span_id: Vec::new(),
            ..span::Link::default()
        }],
        start_time_unix_nano: 10,
        ..Span::default()
    };
    let batch = single_batch(&request_with(vec![], vec![span]));
    assert_eq!(strings(&batch, "trace_id"), vec![None]);
    assert_eq!(strings(&batch, "span_id"), vec![None]);
    assert_eq!(strings(&batch, "parent_span_id"), vec![None]);
    assert_eq!(
        json_column(&batch, "links"),
        vec![json!([{
            "trace_id": null,
            "span_id": null,
            "trace_state": null,
            "flags": 0,
            "attributes": {},
            "dropped_attributes_count": 0
        }])]
    );
}

#[test]
fn kinds_and_status_codes_are_lowercase_and_unspecified_ones_null() {
    let kinds = [
        (span::SpanKind::Unspecified as i32, None),
        (span::SpanKind::Internal as i32, Some("internal")),
        (span::SpanKind::Server as i32, Some("server")),
        (span::SpanKind::Client as i32, Some("client")),
        (span::SpanKind::Producer as i32, Some("producer")),
        (span::SpanKind::Consumer as i32, Some("consumer")),
        // A kind a later OTLP version may define.
        (6, None),
        (-1, None),
    ];
    let spans = kinds
        .iter()
        .map(|(kind, _)| Span {
            kind: *kind,
            start_time_unix_nano: 1,
            ..Span::default()
        })
        .collect();
    let batch = single_batch(&request_with(vec![], spans));
    assert_eq!(
        strings(&batch, "span_kind"),
        kinds
            .iter()
            .map(|(_, name)| name.map(ToString::to_string))
            .collect::<Vec<_>>()
    );

    let codes = [
        (None, None),
        (Some(status::StatusCode::Unset as i32), None),
        (Some(status::StatusCode::Ok as i32), Some("ok")),
        (Some(status::StatusCode::Error as i32), Some("error")),
        (Some(3), None),
    ];
    let spans = codes
        .iter()
        .map(|(code, _)| Span {
            status: code.map(|code| opentelemetry_proto::tonic::trace::v1::Status {
                message: String::new(),
                code,
            }),
            start_time_unix_nano: 1,
            ..Span::default()
        })
        .collect();
    let batch = single_batch(&request_with(vec![], spans));
    assert_eq!(
        strings(&batch, "status_code"),
        codes
            .iter()
            .map(|(_, name)| name.map(ToString::to_string))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_span_that_ends_before_it_starts_keeps_its_negative_duration() {
    let span = Span {
        start_time_unix_nano: 5_000,
        end_time_unix_nano: 4_000,
        ..Span::default()
    };
    let batch = single_batch(&request_with(vec![], vec![span]));
    assert_eq!(i64s(&batch, "duration_ns"), vec![Some(-1_000)]);
}

#[test]
fn spans_with_times_no_timestamp_holds_are_rejected_and_the_rest_stored() {
    let last = u64::try_from(i64::MAX).expect("fits");
    let span = |start, end| Span {
        start_time_unix_nano: start,
        end_time_unix_nano: end,
        ..Span::default()
    };
    let request = request_with(
        vec![],
        vec![
            span(last, 0),
            span(last + 1, 0),
            span(1, last + 1),
            span(0, u64::MAX),
            span(5, 6),
        ],
    );
    let TracesBatches { batches, rejected } =
        export_to_batches(&request, RECEIVED, MAX_TRACES_BATCH_ROWS).expect("batches");
    assert_eq!(rejected, 3);
    let times: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|b| timestamps(b, "timestamp"))
        .collect();
    assert_eq!(times, vec![Some(i64::MAX), Some(5)]);
}

#[test]
fn spans_are_split_into_batches_by_rows_and_string_bytes_in_order() {
    let spans: Vec<Span> = (1..=5)
        .map(|start| Span {
            name: "x".repeat(100),
            start_time_unix_nano: start,
            ..Span::default()
        })
        .collect();
    let request = bare_request(spans);
    let TracesBatches { batches, rejected } =
        export_to_batches(&request, RECEIVED, 2).expect("batches");
    assert_eq!(rejected, 0);
    let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, vec![2, 2, 1]);
    let times: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|b| timestamps(b, "timestamp"))
        .collect();
    assert_eq!(times, (1..=5).map(Some).collect::<Vec<_>>());

    // Each span holds 100 name bytes and the `{}` or `[]` JSON of its attributes, events,
    // links, and the absent resource and scope attributes: 110 bytes, so two fit a batch of
    // 250 and a third does not.
    let TracesBatches { batches, .. } =
        export_to_batches_with_limits(&request, RECEIVED, 100, 250, usize::MAX).expect("batches");
    let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, vec![2, 2, 1]);
}

#[test]
fn a_span_or_export_too_large_to_store_is_refused() {
    // 1,000 name bytes and the five `{}` or `[]` of its JSON columns: 1,010 bytes.
    let request = bare_request(vec![Span {
        name: "x".repeat(1_000),
        start_time_unix_nano: 1,
        ..Span::default()
    }]);
    let Err(ArrowError::InvalidArgumentError(message)) =
        export_to_batches_with_limits(&request, RECEIVED, 10, 999, usize::MAX)
    else {
        panic!("a span larger than a batch must be refused");
    };
    assert_eq!(
        message,
        "The OpenTelemetry traces export contains one span that expands to 1010 string bytes, above the per-batch limit of 999 bytes; reduce the span's attributes, events or links"
    );
    let Err(ArrowError::InvalidArgumentError(message)) =
        export_to_batches_with_limits(&request, RECEIVED, 10, usize::MAX, 1_005)
    else {
        panic!("an export larger than the export limit must be refused");
    };
    assert_eq!(
        message,
        "The OpenTelemetry traces export expands to more than 1005 string bytes, with resource and scope attributes repeated on every span; send its spans in smaller exports"
    );
}

#[test]
fn new_attribute_keys_do_not_change_the_schema() {
    let mut wider = full_span();
    wider.attributes.push(s("brand_new_key", "x"));
    let a = single_batch(&request_with(vec![], vec![full_span()]));
    let b = single_batch(&request_with(vec![s("new.resource.key", "y")], vec![wider]));
    assert_eq!(a.schema(), b.schema());
}

/// Records every write the export path makes, failing writes to `failing` tables.
/// A query engine that records the writes of an OTLP export, for the tests of the ingest
/// services of the append-only signals.
pub(crate) struct FakeQueryEngine {
    session: Arc<SessionContext>,
    writable: Vec<String>,
    failing: Vec<String>,
    /// Each accepted write: the table, the schema it was written in and the batches it carried.
    pub(crate) writes: Mutex<Vec<(String, SchemaRef, Vec<RecordBatch>)>>,
}

impl std::fmt::Debug for FakeQueryEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeQueryEngine").finish_non_exhaustive()
    }
}

impl FakeQueryEngine {
    pub(crate) fn new(writable: &[&str], failing: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            session: Arc::new(SessionContext::new()),
            writable: writable.iter().map(ToString::to_string).collect(),
            failing: failing.iter().map(ToString::to_string).collect(),
            writes: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl QueryEngine for FakeQueryEngine {
    fn session_context(&self) -> &Arc<SessionContext> {
        &self.session
    }

    async fn get_table(&self, _table_ref: &TableReference) -> Option<Arc<dyn TableProvider>> {
        None
    }

    fn get_table_sync(&self, _table_ref: &TableReference) -> Option<Arc<dyn TableProvider>> {
        None
    }

    fn table_exists(&self, _table_ref: &TableReference) -> bool {
        false
    }

    async fn get_arrow_schema(&self, table_ref: TableReference) -> QueryEngineResult<Schema> {
        Err(QueryEngineError::GetSchema {
            table_ref: table_ref.to_string(),
            source: DataFusionError::Plan("not used by an OTLP export".to_string()),
        })
    }

    fn get_user_table_names(&self) -> Vec<TableReference> {
        Vec::new()
    }

    fn get_public_table_names(&self) -> QueryEngineResult<Vec<String>> {
        Ok(Vec::new())
    }

    fn is_writable(&self, table_ref: &TableReference) -> bool {
        self.writable.contains(&table_ref.to_string())
    }

    fn is_path_catalog_writable(&self, _table_ref: &TableReference) -> bool {
        false
    }

    async fn execute_query(
        &self,
        _request: QueryRequest,
    ) -> QueryEngineResult<SendableRecordBatchStream> {
        unimplemented!("an OTLP export path does not run queries")
    }

    async fn execute_plan(
        &self,
        _plan: LogicalPlan,
    ) -> QueryEngineResult<SendableRecordBatchStream> {
        unimplemented!("an OTLP export path does not run plans")
    }

    async fn write_data(
        &self,
        table_ref: &TableReference,
        schema: Arc<Schema>,
        data: Vec<RecordBatch>,
        update_type: UpdateType,
    ) -> QueryEngineResult<()> {
        assert!(matches!(update_type, UpdateType::Append));
        for batch in &data {
            assert_eq!(
                batch.schema(),
                schema,
                "every batch is in the written schema"
            );
        }
        if self.failing.contains(&table_ref.to_string()) {
            return Err(QueryEngineError::WriteData {
                table_ref: table_ref.to_string(),
                source: DataFusionError::Plan("write failed".to_string()),
            });
        }
        self.writes
            .lock()
            .push((table_ref.to_string(), schema, data));
        Ok(())
    }
}

fn service(engine: &Arc<FakeQueryEngine>, targets: Vec<StoreTarget>) -> TracesIngestService {
    let mut service = build_traces_service(Arc::clone(engine) as Arc<dyn QueryEngine>, None);
    service.store.targets_override = Some(targets);
    service
}

fn all_columns(tables: &[&str]) -> Vec<StoreTarget> {
    tables
        .iter()
        .map(|t| StoreTarget::all_columns(OtlpSignal::Traces, TableReference::from(*t)))
        .collect()
}

fn spans(n: u64) -> ExportTraceServiceRequest {
    request_with(
        vec![s("service.name", "checkout")],
        (1..=n)
            .map(|start| Span {
                start_time_unix_nano: start,
                ..full_span()
            })
            .collect(),
    )
}

pub(crate) fn local_operator() -> Arc<RequestContext> {
    let context = Arc::new(RequestContextBuilder::new(Protocol::Flight).build());
    context
        .set_auth_principal(Arc::new(runtime_auth::anonymous::LocalPrincipal) as AuthPrincipalRef)
        .expect("auth principal should be set");
    context
}

#[tokio::test]
async fn every_traces_dataset_receives_the_whole_export_in_one_write() {
    let engine = FakeQueryEngine::new(&["traces_a", "traces_b"], &[]);
    let service = service(&engine, all_columns(&["traces_a", "traces_b"]));
    let count = u64::try_from(MAX_TRACES_BATCH_ROWS).expect("fits") + 5;
    let response = local_operator()
        .scope(service.export(Request::new(spans(count))))
        .await
        .expect("stored")
        .into_inner();
    assert_eq!(response.partial_success, None);
    let writes = engine.writes.lock();
    let tables: Vec<&str> = writes.iter().map(|(t, _, _)| t.as_str()).collect();
    assert_eq!(
        tables,
        vec!["traces_a", "traces_b"],
        "one write per dataset"
    );
    for (table, schema, batches) in writes.iter() {
        assert_eq!(*schema, *TRACES_STORE_SCHEMA, "{table}");
        let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes, vec![MAX_TRACES_BATCH_ROWS, 5], "{table}");
    }
}

#[tokio::test]
async fn a_dataset_with_columns_receives_only_those_columns() {
    let engine = FakeQueryEngine::new(&["traces"], &[]);
    let projection = crate::otlp_datasets::store_projection(
        OtlpSignal::Traces,
        ["span_name", "timestamp", "duration_ns"],
        Some("timestamp"),
    )
    .expect("valid columns");
    let target = StoreTarget::new(
        OtlpSignal::Traces,
        TableReference::from("traces"),
        projection,
    );
    let service = service(&engine, vec![target]);
    local_operator()
        .scope(service.export(Request::new(spans(2))))
        .await
        .expect("stored");
    let writes = engine.writes.lock();
    let [(table, schema, batches)] = writes.as_slice() else {
        panic!("one write, got {}", writes.len());
    };
    assert_eq!(table, "traces");
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["span_name", "timestamp", "duration_ns"]);
    assert_eq!(
        strings(&batches[0], "span_name"),
        vec![Some("GET /orders".into()), Some("GET /orders".into())]
    );
    assert_eq!(timestamps(&batches[0], "timestamp"), vec![Some(1), Some(2)]);
    // The spans of `spans` end at `full_span`'s end, so each lasts until then.
    assert_eq!(
        i64s(&batches[0], "duration_ns"),
        vec![
            Some(1_700_000_000_250_000_000 - 1),
            Some(1_700_000_000_250_000_000 - 2)
        ]
    );
}

#[tokio::test]
async fn no_traces_dataset_is_unimplemented_and_names_the_fix() {
    let engine = FakeQueryEngine::new(&[], &[]);
    let service = service(&engine, Vec::new());
    let status = local_operator()
        .scope(service.export(Request::new(spans(3))))
        .await
        .expect_err("nothing can store the export");
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    assert_eq!(
        status.message(),
        "No dataset stores OpenTelemetry traces, so this export was not stored. Add a dataset with `from: otlp:traces`, `access: read_write` and Cayenne acceleration. See: https://spiceai.org/docs/components/data-connectors/otlp"
    );
    assert!(engine.writes.lock().is_empty());
}

/// An export that arrives while a traces dataset is still loading, as during startup, is
/// retried rather than dropped, and is not stored in the datasets that already loaded.
#[tokio::test]
async fn a_traces_dataset_still_loading_asks_the_exporter_to_retry() {
    let engine = FakeQueryEngine::new(&["traces_a"], &[]);
    let service = service(&engine, all_columns(&["traces_a", "traces_b"]));
    let status = local_operator()
        .scope(service.export(Request::new(spans(3))))
        .await
        .expect_err("traces_b cannot store the export yet");
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(
        status.message(),
        "The OpenTelemetry traces dataset 'traces_b' is not loaded yet, so this export was not stored; retry the export"
    );
    assert!(engine.writes.lock().is_empty());
}

#[tokio::test]
async fn a_failed_write_asks_the_exporter_to_retry() {
    let engine = FakeQueryEngine::new(&["traces"], &["traces"]);
    let service = service(&engine, all_columns(&["traces"]));
    let status = local_operator()
        .scope(service.export(Request::new(spans(3))))
        .await
        .expect_err("the write fails");
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(
        status.message(),
        "Failed to write to the OpenTelemetry traces dataset 'traces'; retry the export"
    );
}

#[tokio::test]
async fn an_export_with_no_spans_succeeds_and_writes_nothing() {
    let engine = FakeQueryEngine::new(&[], &[]);
    let service = service(&engine, Vec::new());
    let response = local_operator()
        .scope(service.export(Request::new(ExportTraceServiceRequest::default())))
        .await
        .expect("an empty export stores nothing and succeeds")
        .into_inner();
    assert_eq!(response.partial_success, None);
    assert!(engine.writes.lock().is_empty());
}

#[tokio::test]
async fn rejected_spans_are_a_partial_success_and_all_rejected_an_invalid_argument() {
    let engine = FakeQueryEngine::new(&["traces"], &[]);
    let service = service(&engine, all_columns(&["traces"]));
    let too_late = Span {
        start_time_unix_nano: u64::MAX,
        ..Span::default()
    };
    let request = request_with(
        vec![],
        vec![
            too_late.clone(),
            Span {
                start_time_unix_nano: 7,
                ..Span::default()
            },
        ],
    );
    let response = local_operator()
        .scope(service.export(Request::new(request)))
        .await
        .expect("one span is stored")
        .into_inner();
    assert_eq!(
        response.partial_success,
        Some(ExportTracePartialSuccess {
            rejected_spans: 1,
            error_message: OUT_OF_RANGE_TIME_MESSAGE.to_string(),
        })
    );
    {
        let writes = engine.writes.lock();
        assert_eq!(writes.len(), 1);
        assert_eq!(timestamps(&writes[0].2[0], "timestamp"), vec![Some(7)]);
    }

    let status = local_operator()
        .scope(service.export(Request::new(request_with(vec![], vec![too_late]))))
        .await
        .expect_err("no span can be stored");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "All 1 spans were rejected. Spans with a start_time_unix_nano or end_time_unix_nano after 2262-04-11T23:47:16Z were rejected: no timestamp can hold them."
    );
    assert_eq!(engine.writes.lock().len(), 1, "nothing more was written");
}

/// An export without credentials, from a caller the runtime serves read-only (it reached a
/// runtime without `runtime.auth` over the network), is refused before anything is stored.
#[tokio::test]
async fn an_export_without_credentials_is_denied_and_writes_nothing() {
    let engine = FakeQueryEngine::new(&["traces"], &[]);
    let service = service(&engine, all_columns(&["traces"]));
    let status = Arc::new(RequestContextBuilder::new(Protocol::Flight).build())
        .scope(service.export(Request::new(spans(1))))
        .await
        .expect_err("an export without credentials must not be stored");
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
    assert_eq!(
        status.message(),
        runtime_auth::anonymous::write_route_refusal()
    );
    assert!(engine.writes.lock().is_empty());
}
