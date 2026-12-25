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

//! The profiles receiver's answers: what an export is told, which datasets it is written to,
//! and the refusal of a development version Spice does not read. The rows of an export are
//! tested with [`otlp_profiles::store`].

use super::*;
use crate::opentelemetry_logs::LOGS_STORE_SCHEMA;
use crate::opentelemetry_store::AttributesJson;
use crate::opentelemetry_traces::tests::{FakeQueryEngine, local_operator};
use crate::otlp_datasets::StoreTarget;
use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use arrow::record_batch::RecordBatch;
use datafusion::common::TableReference;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, KeyValue, KeyValueList, any_value,
};
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, KeyValueAndUnit, Line, Location, Profile, ProfilesDictionary, ResourceProfiles,
    Sample, ScopeProfiles, Stack,
};
use otlp_profiles::{DictionaryError, ReferenceError, ShapeError, Table};
use runtime_request_context::{Protocol, RequestContextBuilder};

/// When the test's exports arrive.
const RECEIVED: u64 = 1_800_000_000_000_000_000;

/// A dictionary of one function, `main`, at location 1, the only location of stack 1.
fn dictionary() -> ProfilesDictionary {
    ProfilesDictionary {
        string_table: vec![String::new(), "main".to_string()],
        function_table: vec![
            Function::default(),
            Function {
                name_strindex: 1,
                ..Function::default()
            },
        ],
        location_table: vec![
            Location::default(),
            Location {
                lines: vec![Line {
                    function_index: 1,
                    line: 7,
                    column: 0,
                }],
                ..Location::default()
            },
        ],
        stack_table: vec![
            Stack::default(),
            Stack {
                location_indices: vec![1],
            },
        ],
        ..ProfilesDictionary::default()
    }
}

fn sample(stack_index: i32, values: &[i64], timestamps: &[u64]) -> Sample {
    Sample {
        stack_index,
        values: values.to_vec(),
        timestamps_unix_nano: timestamps.to_vec(),
        ..Sample::default()
    }
}

fn profile(samples: Vec<Sample>) -> Profile {
    Profile {
        samples,
        time_unix_nano: 1_700_000_000_000_000_000,
        ..Profile::default()
    }
}

/// An export of `profiles` under one resource and one scope, with `dictionary`.
fn request_with(
    dictionary: ProfilesDictionary,
    profiles: Vec<Profile>,
) -> ExportProfilesServiceRequest {
    ExportProfilesServiceRequest {
        resource_profiles: vec![ResourceProfiles {
            resource: None,
            scope_profiles: vec![ScopeProfiles {
                scope: None,
                profiles,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
        dictionary: Some(dictionary),
    }
}

fn request(profiles: Vec<Profile>) -> ExportProfilesServiceRequest {
    request_with(dictionary(), profiles)
}

fn strings(batch: &RecordBatch, column: &str) -> Vec<Option<String>> {
    batch
        .column_by_name(column)
        .unwrap_or_else(|| panic!("column {column}"))
        .as_string_view()
        .iter()
        .map(|value| value.map(str::to_string))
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

#[expect(
    clippy::unnecessary_wraps,
    reason = "compared with a column value, which is an `Option`"
)]
fn some(text: &str) -> Option<String> {
    Some(text.to_string())
}

fn missing(table: Table, index: i32, len: usize) -> Rejection {
    Rejection::Reference(ReferenceError::Missing { table, index, len })
}

/// The profiles store's timestamps are the logs store's: nanoseconds in UTC, so a join or a
/// comparison between the two needs no cast. Its text columns are string views, which a
/// write to a Cayenne table takes as they are.
#[test]
fn the_store_schema_has_the_time_column_of_the_other_stores() {
    let time = PROFILES_STORE_SCHEMA
        .field_with_name(PROFILES_TIME_COLUMN)
        .expect("the time column");
    let logs_time = LOGS_STORE_SCHEMA
        .field_with_name(crate::opentelemetry_logs::LOGS_TIME_COLUMN)
        .expect("the logs time column");
    assert_eq!(time.data_type(), logs_time.data_type());
    assert!(!time.is_nullable());
    assert_eq!(OtlpSignal::Profiles.store_schema(), *PROFILES_STORE_SCHEMA);
    assert_eq!(OtlpSignal::Profiles.required_columns(), ["timestamp"]);
    assert_eq!(
        OtlpSignal::Profiles.time_column(),
        ("timestamp", "timestamptz")
    );
    let text_columns = PROFILES_STORE_SCHEMA
        .fields()
        .iter()
        .filter(|field| *field.data_type() == arrow::datatypes::DataType::Utf8View)
        .count();
    assert_eq!(text_columns, 20);
    assert_eq!(PROFILES_STORE_SCHEMA.fields().len(), 26);
}

/// Every kind of attribute value is written as [`AttributesJson`] writes it for the logs,
/// metrics and traces stores, so one query reads the attributes of every signal.
#[test]
fn attribute_values_are_written_as_the_other_stores_write_them() {
    use any_value::Value::{
        ArrayValue as Array, BoolValue, BytesValue, DoubleValue, IntValue, KvlistValue, StringValue,
    };
    let any = |value| AnyValue { value: Some(value) };
    let inline = |key: &str, value: Option<AnyValue>| KeyValue {
        key: key.to_string(),
        value,
        key_strindex: 0,
    };
    let values = vec![
        (
            "a.string",
            any(StringValue("héllo \"q\" \\ \n\u{1}".to_string())),
        ),
        ("a.bool", any(BoolValue(true))),
        ("an.int", any(IntValue(i64::MIN))),
        ("a.double", any(DoubleValue(1.5))),
        ("a.whole.double", any(DoubleValue(2.0))),
        ("a.small.double", any(DoubleValue(1e-7))),
        ("a.nan", any(DoubleValue(f64::NAN))),
        ("an.infinity", any(DoubleValue(f64::NEG_INFINITY))),
        ("some.bytes", any(BytesValue(vec![0, 255, 16]))),
        ("no.value", AnyValue { value: None }),
        (
            "an.array",
            any(Array(ArrayValue {
                values: vec![
                    any(IntValue(1)),
                    any(StringValue("x".to_string())),
                    AnyValue { value: None },
                ],
            })),
        ),
        (
            "a.list",
            any(KvlistValue(KeyValueList {
                values: vec![
                    inline("z", Some(any(IntValue(1)))),
                    inline("a", Some(any(BoolValue(false)))),
                    inline("z", Some(any(IntValue(2)))),
                    inline("n", None),
                ],
            })),
        ),
        // A repeated key keeps its last value.
        ("a.bool", any(BoolValue(false))),
    ];
    let mut dictionary = dictionary();
    let mut inline_attributes = Vec::new();
    let mut indices = Vec::new();
    for (key, value) in &values {
        dictionary.string_table.push((*key).to_string());
        dictionary.attribute_table.push(KeyValueAndUnit {
            key_strindex: i32::try_from(dictionary.string_table.len() - 1).expect("small"),
            value: Some(value.clone()),
            unit_strindex: 0,
        });
        indices.push(i32::try_from(dictionary.attribute_table.len()).expect("small"));
        inline_attributes.push(inline(key, Some(value.clone())));
    }
    // Index 0 of the attribute table is its zero entry.
    dictionary
        .attribute_table
        .insert(0, KeyValueAndUnit::default());
    let batches = export_to_batches(
        &request_with(
            dictionary,
            vec![profile(vec![Sample {
                attribute_indices: indices,
                ..sample(1, &[1], &[])
            }])],
        ),
        RECEIVED,
        &LIMITS,
    )
    .expect("converts");
    assert_eq!(batches.rejected, 0);
    assert_eq!(
        strings(&batches.batches[0], "attributes"),
        vec![Some(AttributesJson::new(&inline_attributes).to_string())]
    );
}

/// What an export is told when none of it is stored.
#[test]
fn an_export_that_cannot_be_stored_is_told_why() {
    let mut no_zero_entry = dictionary();
    no_zero_entry.string_table[0] = "cpu".to_string();
    let message = |error: ArrowError| match error {
        ArrowError::InvalidArgumentError(message) => message,
        other => panic!("expected an invalid argument, got {other:?}"),
    };
    assert_eq!(
        message(
            build_batches(
                &request_with(no_zero_entry, vec![profile(vec![sample(1, &[1], &[])])]),
                RECEIVED,
                &LIMITS
            )
            .expect_err("the export is refused")
        ),
        "The OpenTelemetry profiles export was not stored: its `string_table` does not start with the zero entry that OTLP requires at index 0, so no index in the export can be read. Send an OTLP Profiles development version 1 export. See: https://spiceai.org/docs/components/data-connectors/otlp"
    );
    assert_eq!(
        refused_export_message(&StoreError::UnreadableDictionary {
            source: DictionaryError::NoZeroEntry {
                table: Table::Stack
            }
        })
        .as_deref(),
        Some(
            "The OpenTelemetry profiles export was not stored: its `stack_table` does not start with the zero entry that OTLP requires at index 0, so no index in the export can be read. Send an OTLP Profiles development version 1 export. See: https://spiceai.org/docs/components/data-connectors/otlp"
        )
    );
    assert_eq!(
        refused_export_message(&StoreError::ExportTooLarge { limit: 536_870_912 }).as_deref(),
        Some(
            "The OpenTelemetry profiles export was not stored: the text of its rows, such as their stacks and attributes, is more than 536870912 bytes. Send its profiles in smaller exports. See: https://spiceai.org/docs/components/data-connectors/otlp"
        )
    );
    assert_eq!(
        refused_export_message(&StoreError::Batch {
            source: ArrowError::ComputeError("x".to_string())
        }),
        None
    );
    assert_eq!(
        refused_export_message(&StoreError::TooManyRows { limit: 1_048_576 }).as_deref(),
        Some(
            "The OpenTelemetry profiles export was not stored: it holds more than 1048576 sample observations. Send its profiles in smaller exports. See: https://spiceai.org/docs/components/data-connectors/otlp"
        )
    );
    // The receiver's bounds: batches of 8,192 rows, 1,048,576 rows an export, and 512 MiB
    // of text an export, four times the largest message.
    assert_eq!(
        LIMITS,
        Limits {
            batch_rows: 8192,
            export_rows: 1024 * 1024,
            export_string_bytes: 512 * 1024 * 1024,
        }
    );
}

/// A failure to assemble an export's batches is not the sender's: it is answered `INTERNAL`,
/// also when Arrow reports it as an invalid argument, which an export refused for what it
/// holds is answered with.
#[tokio::test]
async fn a_batch_that_cannot_be_assembled_is_not_the_senders_error() {
    let status = crate::opentelemetry_logs::run_batch_builder(OtlpSignal::Profiles, (), |()| {
        Err::<(), _>(export_error(&StoreError::Batch {
            source: ArrowError::InvalidArgumentError("columns differ".to_string()),
        }))
    })
    .await
    .expect_err("the export is not stored");
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(
        status.message(),
        "Failed to convert the OTLP profiles export: Compute error: Invalid argument error: columns differ"
    );
    // An export refused for what it holds is the sender's to change.
    let status = crate::opentelemetry_logs::run_batch_builder(OtlpSignal::Profiles, (), |()| {
        Err::<(), _>(export_error(&StoreError::TooManyRows { limit: 7 }))
    })
    .await
    .expect_err("the export is not stored");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

/// P2 and the message for an export of which nothing was stored.
#[test]
fn the_rejection_messages_name_the_count_and_the_first_reason() {
    assert_eq!(
        rejected_profiles_message(1, &missing(Table::Stack, 5, 5)),
        "1 profile was rejected and not stored. The first rejected profile: `stack_table` entry 5 is referenced, and the export holds 5."
    );
    assert_eq!(
        rejected_profiles_message(
            3,
            &Rejection::Shape(ShapeError::Mismatched {
                values: 2,
                timestamps: 1
            })
        ),
        "3 profiles were rejected and not stored. The first rejected profile: a sample has 2 values and 1 timestamps."
    );
    assert_eq!(
        rejected_profiles_message(2, &Rejection::Shape(ShapeError::Empty)),
        "2 profiles were rejected and not stored. The first rejected profile: a sample has neither a value nor a timestamp."
    );
    assert_eq!(
        rejected_profiles_message(2, &Rejection::Time),
        "2 profiles were rejected and not stored. The first rejected profile: a time is after 2262-04-11T23:47:16Z."
    );
    assert_eq!(
        rejected_profiles_message(1, &Rejection::Duration),
        "1 profile was rejected and not stored. The first rejected profile: its duration is more than 9223372036854775807 nanoseconds."
    );
    assert_eq!(
        all_profiles_rejected_message(1, &Rejection::Time),
        "The export's profile was rejected and not stored. The first rejected profile: a time is after 2262-04-11T23:47:16Z."
    );
    assert_eq!(
        all_profiles_rejected_message(
            4,
            &Rejection::Reference(ReferenceError::TooManyFrames { limit: 4096 })
        ),
        "All 4 profiles of the export were rejected and not stored. The first rejected profile: a stack has more than 4096 frames."
    );
}

fn headers(values: &[&str]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for value in values {
        headers.append(
            "otlp-profiles-development-version",
            HeaderValue::from_str(value).expect("a header value"),
        );
    }
    headers
}

/// P1: OTLP's table for the development version an export declares. An export that declares
/// none is version 1, and anything but one `1` is refused.
#[test]
fn an_export_is_refused_for_the_development_version_it_declares() {
    assert_eq!(development_version_refusal(&HeaderMap::new()), None);
    assert_eq!(development_version_refusal(&headers(&["1"])), None);
    // An HTTP/1 header name in any case is the same header.
    let mut mixed_case = HeaderMap::new();
    mixed_case.insert(
        axum::http::HeaderName::from_bytes(b"OTLP-Profiles-Development-Version").expect("a name"),
        HeaderValue::from_static("2"),
    );
    for headers in [headers(&["2"]), mixed_case] {
        assert_eq!(
            development_version_refusal(&headers).as_deref(),
            Some(
                "This export declares OTLP Profiles development version 2, and this version of Spice reads version 1, so the export was not stored. Upgrade Spice, or send version 1. See: https://spiceai.org/docs/components/data-connectors/otlp"
            )
        );
    }
    assert_eq!(
        development_version_refusal(&headers(&["v1"])).as_deref(),
        Some(
            "This export's `OTLP-Profiles-Development-Version` header is 'v1', which is not a development version, so the export was not stored. Send `OTLP-Profiles-Development-Version: 1`, or leave the header out. See: https://spiceai.org/docs/components/data-connectors/otlp"
        )
    );
    assert_eq!(
        development_version_refusal(&headers(&["1", "1"])).as_deref(),
        Some(
            "This export sends the `OTLP-Profiles-Development-Version` header 2 times, so its development version is unknown and the export was not stored. Send the header once, or leave it out. See: https://spiceai.org/docs/components/data-connectors/otlp"
        )
    );
}

/// W1 is logged once per refused version, for a bounded number of versions, and once for a
/// header that is not one version.
#[test]
fn a_refused_version_is_logged_once() {
    let unsupported = |version: &str| VersionError::Unsupported {
        version: version.to_string(),
    };
    assert_eq!(
        development_version_warning(&unsupported("2")),
        "OpenTelemetry profiles exports that declare development version 2 are refused, and their profiles are lost: this version of Spice reads version 1. Upgrade Spice. See: https://spiceai.org/docs/components/data-connectors/otlp"
    );
    assert_eq!(
        development_version_warning(&VersionError::Repeated { count: 2 }),
        "OpenTelemetry profiles exports whose `OTLP-Profiles-Development-Version` header is not one development version are refused, and their profiles are lost. Send `OTLP-Profiles-Development-Version: 1`, or leave the header out. See: https://spiceai.org/docs/components/data-connectors/otlp"
    );
    let mut warned = WarnedRefusals::default();
    assert!(warned.first(&unsupported("2")));
    assert!(!warned.first(&unsupported("2")));
    assert!(warned.first(&unsupported("3")));
    assert!(warned.first(&VersionError::Repeated { count: 2 }));
    assert!(!warned.first(&VersionError::Repeated { count: 3 }));
    assert!(warned.first(&VersionError::Malformed {
        value: "x".to_string()
    }));
    assert!(!warned.first(&VersionError::Malformed {
        value: "y".to_string()
    }));
    // Versions 4 to 9 fill the eight that are logged; a ninth is not.
    for version in 4..=9 {
        assert!(
            warned.first(&unsupported(&version.to_string())),
            "{version}"
        );
    }
    assert!(!warned.first(&unsupported("10")));
    assert!(!warned.first(&unsupported("2")));
    assert_eq!(warned.versions.len(), MAX_WARNED_VERSIONS);
}

fn service(engine: &Arc<FakeQueryEngine>, targets: Vec<StoreTarget>) -> ProfilesIngestService {
    let mut service = build_profiles_service(Arc::clone(engine) as Arc<dyn QueryEngine>, None);
    service.store.targets_override = Some(targets);
    service
}

fn all_columns(tables: &[&str]) -> Vec<StoreTarget> {
    tables
        .iter()
        .map(|table| StoreTarget::all_columns(OtlpSignal::Profiles, TableReference::from(*table)))
        .collect()
}

/// An export of `n` rows: one sample with `n` values.
fn rows(n: usize) -> ExportProfilesServiceRequest {
    let values: Vec<i64> = (1..=i64::try_from(n).expect("fits")).collect();
    request(vec![profile(vec![sample(1, &values, &[])])])
}

#[tokio::test]
async fn every_profiles_dataset_receives_the_whole_export_in_one_write() {
    let engine = FakeQueryEngine::new(&["profiles_a", "profiles_b"], &[]);
    let service = service(&engine, all_columns(&["profiles_a", "profiles_b"]));
    let response = local_operator()
        .scope(service.export(Request::new(rows(MAX_PROFILES_BATCH_ROWS + 5))))
        .await
        .expect("stored")
        .into_inner();
    assert_eq!(response.partial_success, None);
    let writes = engine.writes.lock();
    let tables: Vec<&str> = writes.iter().map(|(table, _, _)| table.as_str()).collect();
    assert_eq!(
        tables,
        vec!["profiles_a", "profiles_b"],
        "one write per dataset"
    );
    for (table, schema, batches) in writes.iter() {
        assert_eq!(*schema, *PROFILES_STORE_SCHEMA, "{table}");
        let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes, vec![MAX_PROFILES_BATCH_ROWS, 5], "{table}");
    }
}

#[tokio::test]
async fn a_dataset_with_columns_receives_only_those_columns() {
    let engine = FakeQueryEngine::new(&["profiles"], &[]);
    let projection = crate::otlp_datasets::store_projection(
        OtlpSignal::Profiles,
        ["function", "timestamp", "value"],
        Some("timestamp"),
    )
    .expect("the columns are the store's");
    let target = StoreTarget::new(
        OtlpSignal::Profiles,
        TableReference::from("profiles"),
        projection,
    );
    let service = service(&engine, vec![target]);
    local_operator()
        .scope(service.export(Request::new(rows(2))))
        .await
        .expect("stored");
    let writes = engine.writes.lock();
    let (_, schema, batches) = &writes[0];
    let names: Vec<&str> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(names, vec!["function", "timestamp", "value"]);
    assert_eq!(i64s(&batches[0], "value"), vec![Some(1), Some(2)]);
    assert_eq!(
        strings(&batches[0], "function"),
        vec![some("main"), some("main")]
    );
}

#[tokio::test]
async fn no_profiles_dataset_is_unimplemented_and_names_the_fix() {
    let engine = FakeQueryEngine::new(&[], &[]);
    let service = service(&engine, vec![]);
    let status = local_operator()
        .scope(service.export(Request::new(rows(1))))
        .await
        .expect_err("no dataset stores profiles");
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    assert_eq!(
        status.message(),
        "No dataset stores OpenTelemetry profiles, so this export was not stored. Add a dataset with `from: otlp:profiles`, `access: read_write` and Cayenne acceleration. See: https://spiceai.org/docs/components/data-connectors/otlp"
    );
    assert!(engine.writes.lock().is_empty());
}

#[tokio::test]
async fn a_failed_write_asks_the_exporter_to_retry() {
    let engine = FakeQueryEngine::new(&["profiles"], &["profiles"]);
    let service = service(&engine, all_columns(&["profiles"]));
    let status = local_operator()
        .scope(service.export(Request::new(rows(1))))
        .await
        .expect_err("the write fails");
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(
        status.message(),
        "Failed to write to the OpenTelemetry profiles dataset 'profiles'; retry the export"
    );
}

/// Each dataset is written on its own, in the order the export's datasets are found in,
/// which this test gives (`store_targets` finds them in the Spicepod's order). When the
/// write to one fails, the datasets written before it keep the export, the ones after it
/// are not written, and the exporter is asked to retry it, which stores it in the first
/// ones again: OTLP delivery is at least once, for profiles as for logs and spans.
#[tokio::test]
async fn a_failed_write_to_one_dataset_leaves_the_others_written() {
    let tables = ["profiles_a", "profiles_b", "profiles_c"];
    let engine = FakeQueryEngine::new(&tables, &["profiles_b"]);
    let service = service(&engine, all_columns(&tables));
    // Each write: its table and the values of its rows.
    let written = |engine: &FakeQueryEngine| -> Vec<(String, Vec<i64>)> {
        engine
            .writes
            .lock()
            .iter()
            .map(|(table, _, batches)| {
                let values = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column_by_name("value")
                            .expect("a value column")
                            .as_primitive::<Int64Type>()
                            .values()
                            .to_vec()
                    })
                    .collect();
                (table.clone(), values)
            })
            .collect()
    };
    let first = ("profiles_a".to_string(), vec![1, 2, 3]);
    // The export, and the retry the exporter makes: each is stored in the first dataset.
    for attempts in 1..=2 {
        let status = local_operator()
            .scope(service.export(Request::new(rows(3))))
            .await
            .expect_err("the second write fails");
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            status.message(),
            "Failed to write to the OpenTelemetry profiles dataset 'profiles_b'; retry the export"
        );
        assert_eq!(written(&engine), vec![first.clone(); attempts]);
    }
}

/// The path of the export method of OTLP's `ProfilesService`, as the specification's
/// `profiles_service.proto` names its package, its service and its method.
const GRPC_EXPORT_PATH: &str =
    "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export";

/// Sends `request` to `service` as the OTLP/gRPC receiver on the Flight port takes it, in
/// one uncompressed gRPC frame. Returns the response in the answer's one frame, or the
/// status of an error answer.
///
/// An answer is gRPC over HTTP 200, and has its status once: a response is one frame
/// followed by the status `OK` in the trailers, and an error is its status in the headers
/// with no frame after them.
async fn grpc_export(
    service: ProfilesIngestService,
    request: &ExportProfilesServiceRequest,
) -> Result<ExportProfilesServiceResponse, (tonic::Code, String)> {
    use prost::Message as _;
    use tonic::codegen::Service as _;
    let message = request.encode_to_vec();
    let mut frame = vec![0];
    frame.extend(u32::try_from(message.len()).expect("fits").to_be_bytes());
    frame.extend(message);
    let http = tonic::codegen::http::Request::builder()
        .method("POST")
        .uri(format!("http://localhost{GRPC_EXPORT_PATH}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(http_body_util::Full::new(axum::body::Bytes::from(frame)))
        .expect("a request");
    let (head, body) = local_operator()
        .scope(grpc_service(service).call(http))
        .await
        .expect("infallible")
        .into_parts();
    assert_eq!(head.status, axum::http::StatusCode::OK);
    assert_eq!(
        head.headers.get("content-type").map(HeaderValue::as_bytes),
        Some(b"application/grpc".as_slice())
    );
    let answer = http_body_util::BodyExt::collect(body)
        .await
        .expect("the answer's body");
    let in_headers = tonic::Status::from_header_map(&head.headers);
    let in_trailers = answer.trailers().and_then(tonic::Status::from_header_map);
    let frame = answer.to_bytes();
    match (in_headers, in_trailers) {
        (Some(error), None) => {
            assert_ne!(error.code(), tonic::Code::Ok, "a response has a frame");
            assert!(frame.is_empty(), "an error is answered without a frame");
            return Err((error.code(), error.message().to_string()));
        }
        (None, Some(status)) => {
            assert_eq!(status.code(), tonic::Code::Ok, "{}", status.message());
        }
        (in_headers, in_trailers) => panic!(
            "an answer has its gRPC status once, got {in_headers:?} in the headers and {in_trailers:?} in the trailers"
        ),
    }
    // One frame that is not compressed: a zero byte, the message's length, the message.
    let (prefix, message) = frame.split_at_checked(5).expect("a frame");
    let mut expected_prefix = vec![0];
    expected_prefix.extend(u32::try_from(message.len()).expect("fits").to_be_bytes());
    assert_eq!(prefix, expected_prefix);
    Ok(ExportProfilesServiceResponse::decode(message).expect("a response"))
}

/// An export past a bound of the receiver is refused whole over gRPC and over HTTP, with an
/// error exporters do not retry, and none of it is written. Both are sent through the
/// receiver, as bytes: the status a sender is answered with is the transport's.
#[tokio::test]
async fn an_export_past_a_bound_is_refused_on_both_transports_and_writes_nothing() {
    const DOCS: &str = "https://spiceai.org/docs/components/data-connectors/otlp";
    let engine = FakeQueryEngine::new(&["profiles"], &[]);
    let with_limits = |limits: Limits| {
        let mut service = service(&engine, all_columns(&["profiles"]));
        service.limits = limits;
        service
    };
    let mut json_headers = HeaderMap::new();
    json_headers.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    // Three observations, as the JSON a sender writes.
    let three_rows = r#"{"resourceProfiles":[{"scopeProfiles":[{"profiles":[{"samples":[{"values":["1","2","3"]}]}]}]}]}"#;

    for (limits, message) in [
        (
            Limits {
                export_rows: 2,
                ..LIMITS
            },
            format!(
                "The OpenTelemetry profiles export was not stored: it holds more than 2 sample observations. Send its profiles in smaller exports. See: {DOCS}"
            ),
        ),
        (
            Limits {
                export_string_bytes: 10,
                ..LIMITS
            },
            format!(
                "The OpenTelemetry profiles export was not stored: the text of its rows, such as their stacks and attributes, is more than 10 bytes. Send its profiles in smaller exports. See: {DOCS}"
            ),
        ),
    ] {
        assert_eq!(
            grpc_export(with_limits(limits), &rows(3)).await,
            Err((tonic::Code::InvalidArgument, message.clone()))
        );
        let response = local_operator()
            .scope(crate::otlp_receiver::handle(
                &with_limits(limits),
                &json_headers,
                axum::body::Bytes::from_static(three_rows.as_bytes()),
            ))
            .await;
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("a body");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).expect("JSON"),
            serde_json::json!({ "code": 3, "message": message })
        );
        assert!(engine.writes.lock().is_empty(), "nothing is written");
    }

    // An export of as many observations as the bound, and one within the receiver's own
    // bounds, are stored over both: each is answered as a full success and writes its
    // three observations to the dataset once.
    let mut stored = 0;
    let mut stored_once_more = |engine: &FakeQueryEngine| {
        stored += 1;
        let writes = engine.writes.lock();
        assert_eq!(writes.len(), stored);
        let (table, _, batches) = &writes[stored - 1];
        let values: Vec<Option<i64>> = batches
            .iter()
            .flat_map(|batch| i64s(batch, "value"))
            .collect();
        assert_eq!(
            (table.as_str(), values),
            ("profiles", vec![Some(1), Some(2), Some(3)])
        );
    };
    for limits in [
        Limits {
            export_rows: 3,
            ..LIMITS
        },
        LIMITS,
    ] {
        assert_eq!(
            grpc_export(with_limits(limits), &rows(3)).await,
            Ok(ExportProfilesServiceResponse::default())
        );
        stored_once_more(&engine);
        let response = local_operator()
            .scope(crate::otlp_receiver::handle(
                &with_limits(limits),
                &json_headers,
                axum::body::Bytes::from_static(three_rows.as_bytes()),
            ))
            .await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("a body");
        // A full success has no `partialSuccess`.
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).expect("JSON"),
            serde_json::json!({})
        );
        stored_once_more(&engine);
    }
}

/// A profiles message larger than a gRPC server takes unless told otherwise (4 MiB) is
/// stored: a profile's dictionary is often larger. Here the function's name alone is
/// 5 MiB.
#[tokio::test]
async fn a_grpc_message_larger_than_the_default_bound_is_stored() {
    const NAME_BYTES: usize = 5 * 1024 * 1024;
    let engine = FakeQueryEngine::new(&["profiles"], &[]);
    let mut dictionary = dictionary();
    dictionary.string_table[1] = "f".repeat(NAME_BYTES);
    let export = request_with(dictionary, vec![profile(vec![sample(1, &[7], &[])])]);
    assert_eq!(
        grpc_export(service(&engine, all_columns(&["profiles"])), &export).await,
        Ok(ExportProfilesServiceResponse::default())
    );
    let writes = engine.writes.lock();
    assert_eq!(writes.len(), 1);
    let functions = strings(&writes[0].2[0], "function");
    assert_eq!(
        functions
            .iter()
            .map(|name| name.as_ref().map(String::len))
            .collect::<Vec<_>>(),
        vec![Some(NAME_BYTES)]
    );
    assert_eq!(i64s(&writes[0].2[0], "value"), vec![Some(7)]);
}

/// An export with no profile, and one whose profiles hold no sample, are accepted and write
/// nothing.
#[tokio::test]
async fn an_export_with_nothing_to_store_succeeds_and_writes_nothing() {
    let engine = FakeQueryEngine::new(&["profiles"], &[]);
    let service = service(&engine, all_columns(&["profiles"]));
    for request in [
        ExportProfilesServiceRequest::default(),
        request(vec![]),
        request(vec![profile(vec![]), profile(vec![])]),
    ] {
        let response = local_operator()
            .scope(service.export(Request::new(request)))
            .await
            .expect("accepted")
            .into_inner();
        assert_eq!(response.partial_success, None);
    }
    assert!(engine.writes.lock().is_empty());
}

#[tokio::test]
async fn rejected_profiles_are_a_partial_success_and_all_rejected_an_invalid_argument() {
    let engine = FakeQueryEngine::new(&["profiles"], &[]);
    let ingest = service(&engine, all_columns(&["profiles"]));
    let dangling = || profile(vec![sample(9, &[1], &[])]);
    let response = local_operator()
        .scope(ingest.export(Request::new(request(vec![
            dangling(),
            profile(vec![sample(1, &[7], &[])]),
            dangling(),
        ]))))
        .await
        .expect("one profile is stored")
        .into_inner();
    assert_eq!(
        response.partial_success,
        Some(ExportProfilesPartialSuccess {
            rejected_profiles: 2,
            error_message: "2 profiles were rejected and not stored. The first rejected profile: `stack_table` entry 9 is referenced, and the export holds 2.".to_string(),
        })
    );
    {
        let writes = engine.writes.lock();
        assert_eq!(writes.len(), 1);
        assert_eq!(i64s(&writes[0].2[0], "value"), vec![Some(7)]);
    }

    // A rejected profile beside one that holds no sample: nothing to write, and still a
    // partial success, since the other profile was accepted.
    let response = local_operator()
        .scope(ingest.export(Request::new(request(vec![dangling(), profile(vec![])]))))
        .await
        .expect("one profile is accepted")
        .into_inner();
    assert_eq!(
        response
            .partial_success
            .map(|partial| partial.rejected_profiles),
        Some(1)
    );

    let status = local_operator()
        .scope(ingest.export(Request::new(request(vec![dangling(), dangling()]))))
        .await
        .expect_err("no profile can be stored");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "All 2 profiles of the export were rejected and not stored. The first rejected profile: `stack_table` entry 9 is referenced, and the export holds 2."
    );
    assert_eq!(engine.writes.lock().len(), 1, "nothing more was written");

    // The gRPC receiver answers the same: the partial success is the message of its
    // response, and an export of which nothing is stored is an error status.
    let engine = FakeQueryEngine::new(&["profiles"], &[]);
    assert_eq!(
        grpc_export(
            service(&engine, all_columns(&["profiles"])),
            &request(vec![
                dangling(),
                profile(vec![sample(1, &[7], &[])]),
                dangling(),
            ])
        )
        .await,
        Ok(ExportProfilesServiceResponse {
            partial_success: Some(ExportProfilesPartialSuccess {
                rejected_profiles: 2,
                error_message: "2 profiles were rejected and not stored. The first rejected profile: `stack_table` entry 9 is referenced, and the export holds 2.".to_string(),
            }),
        })
    );
    assert_eq!(
        grpc_export(
            service(&engine, all_columns(&["profiles"])),
            &request(vec![dangling(), dangling()])
        )
        .await,
        Err((
            tonic::Code::InvalidArgument,
            "All 2 profiles of the export were rejected and not stored. The first rejected profile: `stack_table` entry 9 is referenced, and the export holds 2.".to_string()
        ))
    );
    let writes = engine.writes.lock();
    assert_eq!(writes.len(), 1);
    assert_eq!(i64s(&writes[0].2[0], "value"), vec![Some(7)]);
}

/// An export without credentials, from a caller the runtime serves read-only (it reached a
/// runtime without `runtime.auth` over the network), is refused before anything is stored.
#[tokio::test]
async fn an_export_without_credentials_is_denied_and_writes_nothing() {
    let engine = FakeQueryEngine::new(&["profiles"], &[]);
    let service = service(&engine, all_columns(&["profiles"]));
    let status = Arc::new(RequestContextBuilder::new(Protocol::Flight).build())
        .scope(service.export(Request::new(rows(1))))
        .await
        .expect_err("an export without credentials must not be stored");
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
    assert_eq!(
        status.message(),
        runtime_auth::anonymous::write_route_refusal()
    );
    assert!(engine.writes.lock().is_empty());
}
