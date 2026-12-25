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

//! The rows of the store, checked against the OTLP messages they come from
//! (opentelemetry-proto `profiles/v1development/profiles.proto`).
//!
//! The seeded test reads each generated export a second time, with code that shares
//! nothing with the conversion: tables indexed directly, JSON built with `serde_json`.
//! Stack ids are checked against the reference xxHash implementation (libxxhash 0.8.4,
//! `XXH3_128bits`).

use super::*;
use crate::Table;
use arrow::array::AsArray;
use arrow::datatypes::{DataType, Int64Type, TimestampNanosecondType, UInt32Type};
use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, KeyValueAndUnit, Line, Link, Location, Mapping, ProfilesDictionary, ResourceProfiles,
    ScopeProfiles, Stack, ValueType,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::{Map, Value as JsonValue, json};

/// The limits of the tests that do not test a limit.
const LIMITS: Limits = Limits {
    batch_rows: 8192,
    export_rows: 1024 * 1024,
    export_string_bytes: 512 * 1024 * 1024,
};

/// When the test's exports arrive.
const RECEIVED: u64 = 1_800_000_000_000_000_000;

const TRACE_ID: [u8; 16] = [
    0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c,
];
const SPAN_ID: [u8; 8] = [0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74];

/// The string table of [`dictionary`].
const STRINGS: [&str; 21] = [
    "",
    "cpu",
    "nanoseconds",
    "main",
    "runtime.mallocgc",
    "malloc.go",
    "/usr/bin/checkout",
    "profile.frame.type",
    "go",
    "thread.name",
    "worker-1",
    "process.executable.build_id.gnu",
    "9f3c",
    "service.name",
    "checkout",
    "host.name",
    "web-1",
    "main.go",
    "_main",
    "samples",
    "count",
];

/// The index of `text` in [`STRINGS`].
fn strindex(text: &str) -> i32 {
    let position = STRINGS
        .iter()
        .position(|string| *string == text)
        .unwrap_or_else(|| panic!("'{text}' is in the string table"));
    i32::try_from(position).expect("a small table")
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "compared with, or assigned to, a field or a column value, which is an `Option`"
)]
fn value(value: any_value::Value) -> Option<AnyValue> {
    Some(AnyValue { value: Some(value) })
}

fn text(text: &str) -> Option<AnyValue> {
    value(any_value::Value::StringValue(text.to_string()))
}

fn attribute(key: &str, value: Option<AnyValue>) -> KeyValueAndUnit {
    KeyValueAndUnit {
        key_strindex: strindex(key),
        value,
        unit_strindex: 0,
    }
}

fn inline(key: &str, value: Option<AnyValue>) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value,
        key_strindex: 0,
    }
}

/// A dictionary with one entry of each kind the tests name by index:
///
/// - attributes 1 `profile.frame.type: go`, 2 `thread.name: worker-1` (its value a
///   string-table reference), 3 `process.executable.build_id.gnu: 9f3c`, 4 `host.name: web-1`,
///   5 `thread.name: worker-2`;
/// - functions 1 `runtime.mallocgc` in `malloc.go`, 2 `main` (`_main`) in `main.go`, defined
///   at line 40;
/// - mappings 1 `/usr/bin/checkout` with attribute 3, 2 the same file with its memory range;
/// - locations 1 (mapping 1, one line), 2 (mapping 2, `runtime.mallocgc` inlined into
///   `main`), 3 (an address and nothing else);
/// - stacks 1 `[1, 2]`, 2 `[3, 0]`, 3 `[1, 2]` again, 4 `[2]`;
/// - links 1 a span, 2 all-zero ids.
fn dictionary() -> ProfilesDictionary {
    ProfilesDictionary {
        string_table: STRINGS.map(str::to_string).to_vec(),
        attribute_table: vec![
            KeyValueAndUnit::default(),
            attribute("profile.frame.type", text("go")),
            attribute(
                "thread.name",
                value(any_value::Value::StringValueStrindex(strindex("worker-1"))),
            ),
            attribute("process.executable.build_id.gnu", text("9f3c")),
            attribute("host.name", text("web-1")),
            attribute("thread.name", text("worker-2")),
        ],
        function_table: vec![
            Function::default(),
            Function {
                name_strindex: strindex("runtime.mallocgc"),
                system_name_strindex: 0,
                filename_strindex: strindex("malloc.go"),
                start_line: 0,
            },
            Function {
                name_strindex: strindex("main"),
                system_name_strindex: strindex("_main"),
                filename_strindex: strindex("main.go"),
                start_line: 40,
            },
        ],
        mapping_table: vec![
            Mapping::default(),
            Mapping {
                memory_start: 0,
                memory_limit: 0,
                file_offset: 0,
                filename_strindex: strindex("/usr/bin/checkout"),
                attribute_indices: vec![3],
            },
            Mapping {
                memory_start: 0x40_0000,
                memory_limit: 0x50_0000,
                file_offset: 0x1000,
                filename_strindex: strindex("/usr/bin/checkout"),
                attribute_indices: vec![],
            },
        ],
        location_table: vec![
            Location::default(),
            Location {
                mapping_index: 1,
                address: 0x41_a2f0,
                lines: vec![Line {
                    function_index: 1,
                    line: 1029,
                    column: 0,
                }],
                attribute_indices: vec![1],
            },
            Location {
                mapping_index: 2,
                address: 0x40_1000,
                lines: vec![
                    Line {
                        function_index: 1,
                        line: 7,
                        column: 3,
                    },
                    Line {
                        function_index: 2,
                        line: 42,
                        column: 0,
                    },
                ],
                attribute_indices: vec![],
            },
            Location {
                mapping_index: 0,
                address: 0xdead_beef,
                lines: vec![],
                attribute_indices: vec![],
            },
        ],
        stack_table: vec![
            Stack::default(),
            Stack {
                location_indices: vec![1, 2],
            },
            Stack {
                location_indices: vec![3, 0],
            },
            Stack {
                location_indices: vec![1, 2],
            },
            Stack {
                location_indices: vec![2],
            },
        ],
        link_table: vec![
            Link::default(),
            Link {
                trace_id: TRACE_ID.to_vec(),
                span_id: SPAN_ID.to_vec(),
            },
            Link {
                trace_id: vec![0; 16],
                span_id: vec![0; 8],
            },
        ],
    }
}

/// The text of a stack's id: 128 bits as hexadecimal digits.
const STACK_ID_BYTES: usize = 32;

/// The frame of location 1: the frame the store's specification shows.
const MALLOC_FRAME: &str = r#"{"function":"runtime.mallocgc","file":"malloc.go","line":1029,"address":"0x41a2f0","attributes":{"profile.frame.type":"go"},"mapping":{"file":"/usr/bin/checkout","attributes":{"process.executable.build_id.gnu":"9f3c"}}}"#;

/// The frames of location 2: `runtime.mallocgc` inlined into `main`.
const INLINED_FRAMES: &str = r#"{"function":"runtime.mallocgc","file":"malloc.go","line":7,"column":3,"inlined":true,"address":"0x401000","mapping":{"file":"/usr/bin/checkout","memory_start":"0x400000","memory_limit":"0x500000","file_offset":"0x1000"}},{"function":"main","system_name":"_main","file":"main.go","line":42,"start_line":40,"address":"0x401000","mapping":{"file":"/usr/bin/checkout","memory_start":"0x400000","memory_limit":"0x500000","file_offset":"0x1000"}}"#;

#[expect(
    clippy::unnecessary_wraps,
    reason = "compared with, or assigned to, a field or a column value, which is an `Option`"
)]
fn cpu() -> Option<ValueType> {
    Some(ValueType {
        type_strindex: strindex("cpu"),
        unit_strindex: strindex("nanoseconds"),
    })
}

fn sample(stack_index: i32, values: &[i64], timestamps: &[u64]) -> Sample {
    Sample {
        stack_index,
        attribute_indices: vec![],
        link_index: 0,
        values: values.to_vec(),
        timestamps_unix_nano: timestamps.to_vec(),
    }
}

fn profile(samples: Vec<Sample>) -> Profile {
    Profile {
        sample_type: cpu(),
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
            resource: Some(Resource {
                attributes: vec![inline("service.name", text("checkout"))],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_profiles: vec![ScopeProfiles {
                scope: Some(InstrumentationScope {
                    name: "profiler".to_string(),
                    version: "1.0".to_string(),
                    attributes: vec![inline("mode", value(any_value::Value::BoolValue(true)))],
                    dropped_attributes_count: 0,
                }),
                profiles,
                schema_url: "https://scope".to_string(),
            }],
            schema_url: "https://resource".to_string(),
        }],
        dictionary: Some(dictionary),
    }
}

fn request(profiles: Vec<Profile>) -> ExportProfilesServiceRequest {
    request_with(dictionary(), profiles)
}

fn converted(request: &ExportProfilesServiceRequest) -> Batches {
    export_to_batches(request, RECEIVED, &LIMITS).expect("the export converts")
}

/// The single batch of an export in which every profile is stored.
fn single_batch(request: &ExportProfilesServiceRequest) -> RecordBatch {
    let Batches {
        mut batches,
        rows,
        rejected,
        first_rejection,
    } = converted(request);
    assert_eq!((rejected, first_rejection), (0, None));
    assert_eq!(batches.len(), 1, "one batch");
    let batch = batches.remove(0);
    assert_eq!(batch.num_rows(), rows);
    batch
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

#[expect(
    clippy::unnecessary_wraps,
    reason = "compared with, or assigned to, a field or a column value, which is an `Option`"
)]
fn some(text: &str) -> Option<String> {
    Some(text.to_string())
}

/// Every column of a row, from the fields of its sample, profile, resource and scope.
#[test]
fn every_field_is_stored_in_its_column() {
    let profile = Profile {
        sample_type: cpu(),
        samples: vec![Sample {
            stack_index: 1,
            attribute_indices: vec![2, 4],
            link_index: 1,
            values: vec![250],
            timestamps_unix_nano: vec![1_700_000_000_500_000_000],
        }],
        time_unix_nano: 1_700_000_000_000_000_000,
        duration_nano: 10_000_000_000,
        period_type: Some(ValueType {
            type_strindex: strindex("samples"),
            unit_strindex: strindex("count"),
        }),
        period: 10_000_000,
        profile_id: (1..=16).collect(),
        dropped_attributes_count: 3,
        original_payload_format: "pprof".to_string(),
        original_payload: vec![1, 2, 3],
        attribute_indices: vec![4],
    };
    let batch = single_batch(&request(vec![profile]));
    assert_eq!(batch.schema(), *SCHEMA);
    assert_eq!(
        timestamps(&batch, "timestamp"),
        vec![Some(1_700_000_000_500_000_000)]
    );
    assert_eq!(i64s(&batch, "value"), vec![Some(250)]);
    assert_eq!(strings(&batch, "sample_type"), vec![some("cpu")]);
    assert_eq!(strings(&batch, "sample_unit"), vec![some("nanoseconds")]);
    assert_eq!(strings(&batch, "function"), vec![some("runtime.mallocgc")]);
    assert_eq!(
        strings(&batch, "stack"),
        vec![Some(format!("[{MALLOC_FRAME},{INLINED_FRAMES}]"))]
    );
    assert_eq!(
        strings(&batch, "attributes"),
        vec![some(r#"{"host.name":"web-1","thread.name":"worker-1"}"#)]
    );
    assert_eq!(
        strings(&batch, "trace_id"),
        vec![some("5b8efff798038103d269b633813fc60c")]
    );
    assert_eq!(strings(&batch, "span_id"), vec![some("eee19b7ec3c1b174")]);
    assert_eq!(
        strings(&batch, "profile_id"),
        vec![some("0102030405060708090a0b0c0d0e0f10")]
    );
    assert_eq!(
        timestamps(&batch, "profile_timestamp"),
        vec![Some(1_700_000_000_000_000_000)]
    );
    assert_eq!(
        i64s(&batch, "profile_duration_ns"),
        vec![Some(10_000_000_000)]
    );
    assert_eq!(strings(&batch, "period_type"), vec![some("samples")]);
    assert_eq!(strings(&batch, "period_unit"), vec![some("count")]);
    assert_eq!(i64s(&batch, "period"), vec![Some(10_000_000)]);
    assert_eq!(
        strings(&batch, "profile_attributes"),
        vec![some(r#"{"host.name":"web-1"}"#)]
    );
    assert_eq!(u32s(&batch, "dropped_attributes_count"), vec![Some(3)]);
    assert_eq!(
        strings(&batch, "original_payload_format"),
        vec![some("pprof")]
    );
    assert_eq!(strings(&batch, "service_name"), vec![some("checkout")]);
    assert_eq!(
        strings(&batch, "resource_attributes"),
        vec![some(r#"{"service.name":"checkout"}"#)]
    );
    assert_eq!(
        strings(&batch, "resource_schema_url"),
        vec![some("https://resource")]
    );
    assert_eq!(strings(&batch, "scope_name"), vec![some("profiler")]);
    assert_eq!(strings(&batch, "scope_version"), vec![some("1.0")]);
    assert_eq!(
        strings(&batch, "scope_attributes"),
        vec![some(r#"{"mode":true}"#)]
    );
    assert_eq!(
        strings(&batch, "scope_schema_url"),
        vec![some("https://scope")]
    );
    // Every column was compared.
    assert_eq!(batch.num_columns(), 26);
}

/// A profile that sets nothing but one value: the columns of what it leaves out are NULL,
/// its attributes are empty objects, and its stack is the empty array.
#[test]
fn unset_fields_are_null() {
    let request = ExportProfilesServiceRequest {
        resource_profiles: vec![ResourceProfiles {
            resource: None,
            scope_profiles: vec![ScopeProfiles {
                scope: None,
                profiles: vec![Profile {
                    samples: vec![sample(0, &[1], &[])],
                    ..Profile::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
        dictionary: None,
    };
    let batch = single_batch(&request);
    let received = i64::try_from(RECEIVED).expect("fits");
    assert_eq!(timestamps(&batch, "timestamp"), vec![Some(received)]);
    assert_eq!(i64s(&batch, "value"), vec![Some(1)]);
    assert_eq!(strings(&batch, "stack"), vec![some("[]")]);
    assert_eq!(
        strings(&batch, "stack_id"),
        vec![some("39347ff402b6c53d831154110e30ac6a")]
    );
    for column in [
        "attributes",
        "profile_attributes",
        "resource_attributes",
        "scope_attributes",
    ] {
        assert_eq!(strings(&batch, column), vec![some("{}")], "{column}");
    }
    for column in [
        "sample_type",
        "sample_unit",
        "function",
        "trace_id",
        "span_id",
        "profile_id",
        "period_type",
        "period_unit",
        "original_payload_format",
        "service_name",
        "resource_schema_url",
        "scope_name",
        "scope_version",
        "scope_schema_url",
    ] {
        assert_eq!(strings(&batch, column), vec![None], "{column}");
    }
    assert_eq!(timestamps(&batch, "profile_timestamp"), vec![None]);
    // "For instant profiles like live heap snapshot, the duration can be zero": 0 is a
    // duration, not a missing one.
    assert_eq!(i64s(&batch, "profile_duration_ns"), vec![Some(0)]);
    assert_eq!(i64s(&batch, "period"), vec![None]);
    assert_eq!(u32s(&batch, "dropped_attributes_count"), vec![Some(0)]);
}

/// OTLP's three shapes of a sample (`profiles.proto`, `Sample`): values only, timestamps
/// only where each timestamp is one observation, and as many values as timestamps. Each
/// observation is a row, so the values of a sample's rows add up to its total.
#[test]
fn each_observation_of_a_sample_is_a_row() {
    let started = 1_700_000_000_000_000_000_i64;
    let batch = single_batch(&request(vec![profile(vec![
        // A total of 10, as one value, as ten timestamps, and as four timed values.
        sample(1, &[10], &[]),
        sample(2, &[], &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
        sample(4, &[1, 2, 3, 4], &[11, 12, 13, 14]),
        // Several values without a time of their own.
        sample(0, &[5, 5], &[]),
    ])]));
    assert_eq!(
        i64s(&batch, "value"),
        [10, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 3, 4, 5, 5]
            .map(Some)
            .to_vec()
    );
    // A row without a time of its own has the profile's.
    assert_eq!(
        timestamps(&batch, "timestamp"),
        [
            started, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, started, started
        ]
        .map(Some)
        .to_vec()
    );
    let stack_ids = strings(&batch, "stack_id");
    let values = i64s(&batch, "value");
    for (rows, total) in [(0..1, 10), (1..11, 10), (11..15, 10), (15..17, 10)] {
        let of_sample: i64 = values[rows.clone()].iter().flatten().sum();
        assert_eq!(of_sample, total, "rows {rows:?}");
        // Every row of a sample has its stack.
        assert!(
            stack_ids[rows.clone()]
                .iter()
                .all(|id| *id == stack_ids[rows.start])
        );
    }
}

/// "A row's time is when the sample was observed; else the profile's start; else when Spice
/// received it." A listed timestamp of 0 is the Unix epoch: OTLP gives it no other meaning.
#[test]
fn a_row_takes_its_time_from_the_observation_then_the_profile_then_the_receipt() {
    let with_start = profile(vec![
        sample(1, &[1], &[5]),
        sample(1, &[1], &[]),
        sample(1, &[1], &[0]),
    ]);
    let without_start = Profile {
        time_unix_nano: 0,
        ..profile(vec![sample(1, &[1], &[6]), sample(1, &[1], &[])])
    };
    let batch = single_batch(&request(vec![with_start, without_start]));
    let received = i64::try_from(RECEIVED).expect("fits");
    assert_eq!(
        timestamps(&batch, "timestamp"),
        vec![
            Some(5),
            Some(1_700_000_000_000_000_000),
            Some(0),
            Some(6),
            Some(received)
        ]
    );
    assert_eq!(
        timestamps(&batch, "profile_timestamp"),
        vec![
            Some(1_700_000_000_000_000_000),
            Some(1_700_000_000_000_000_000),
            Some(1_700_000_000_000_000_000),
            None,
            None
        ]
    );
}

/// A stack is a JSON array of frames, leaf first. A frame holds only the keys it has a value
/// for; an inlined line is its own frame, before the frame it was inlined into; a location
/// without a line keeps its address; and location 0 is an empty frame, so the stack keeps
/// its depth. `function` is the leaf's.
#[test]
fn a_stack_is_its_frames_leaf_first_with_only_the_keys_each_has() {
    let batch = single_batch(&request(vec![profile(vec![
        sample(1, &[1], &[]),
        sample(2, &[1], &[]),
        sample(4, &[1], &[]),
        sample(0, &[1], &[]),
    ])]));
    assert_eq!(
        strings(&batch, "stack"),
        vec![
            Some(format!("[{MALLOC_FRAME},{INLINED_FRAMES}]")),
            some(r#"[{"address":"0xdeadbeef"},{}]"#),
            Some(format!("[{INLINED_FRAMES}]")),
            some("[]"),
        ]
    );
    assert_eq!(
        strings(&batch, "function"),
        vec![
            some("runtime.mallocgc"),
            None,
            some("runtime.mallocgc"),
            None
        ]
    );
    for stack in strings(&batch, "stack").into_iter().flatten() {
        serde_json::from_str::<JsonValue>(&stack)
            .unwrap_or_else(|error| panic!("{stack}: {error}"));
    }
}

/// `stack_id` is the `XXH3_128bits` hash of the stack's text as 32 hexadecimal digits. The
/// expected ids are what libxxhash 0.8.4 gives for the same bytes.
#[test]
fn a_stack_id_is_the_xxh3_128_hash_of_the_stack() {
    assert_eq!(stack_id(""), "99aa06d3014798d86001c324468d497f");
    assert_eq!(stack_id("[]"), "39347ff402b6c53d831154110e30ac6a");
    assert_eq!(
        stack_id(r#"[{"function":"main"}]"#),
        "cb30d5f2ac1abe4123ffdc7e067e1ccb"
    );
    // Stacks 1 and 3 name the same locations, so they are one stack.
    let batch = single_batch(&request(vec![profile(vec![
        sample(1, &[1], &[]),
        sample(3, &[1], &[]),
        sample(2, &[1], &[]),
        sample(0, &[1], &[]),
    ])]));
    let ids = strings(&batch, "stack_id");
    let stacks = strings(&batch, "stack");
    assert_eq!(ids[0], ids[1]);
    assert_ne!(ids[0], ids[2]);
    assert_eq!(ids[3], some("39347ff402b6c53d831154110e30ac6a"));
    for (id, stack) in ids.iter().zip(&stacks) {
        let (id, stack) = (
            id.as_ref().expect("an id"),
            stack.as_ref().expect("a stack"),
        );
        assert_eq!(*id, stack_id(stack));
        assert_eq!(id.len(), 32);
        assert!(
            id.bytes()
                .all(|digit| digit.is_ascii_digit() || (b'a'..=b'f').contains(&digit))
        );
    }
}

fn attributes_of(dictionary: ProfilesDictionary, indices: Vec<i32>) -> String {
    let batch = single_batch(&request_with(
        dictionary,
        vec![profile(vec![Sample {
            attribute_indices: indices,
            ..sample(0, &[1], &[])
        }])],
    ));
    strings(&batch, "attributes")
        .remove(0)
        .expect("attributes are never NULL")
}

/// A sample's attributes are a JSON object in the encoding of the logs, metrics and traces
/// stores: keys sorted, a repeated key keeping its last value, index 0 naming no attribute.
#[test]
fn attributes_are_a_json_object_with_sorted_keys_and_the_last_value_of_a_repeated_key() {
    assert_eq!(
        attributes_of(dictionary(), vec![2, 4, 1]),
        r#"{"host.name":"web-1","profile.frame.type":"go","thread.name":"worker-1"}"#
    );
    // Attributes 2 and 5 are both `thread.name`.
    assert_eq!(
        attributes_of(dictionary(), vec![2, 5]),
        r#"{"thread.name":"worker-2"}"#
    );
    assert_eq!(
        attributes_of(dictionary(), vec![5, 0, 2]),
        r#"{"thread.name":"worker-1"}"#
    );
    assert_eq!(attributes_of(dictionary(), vec![0, 0]), "{}");
}

/// A profiles export may write a resource's or a scope's attribute keys, and the strings
/// they hold, as string-table references (`KeyValue.key_strindex`,
/// `AnyValue.string_value_strindex`). `service_name` is read through one too.
#[test]
fn resource_and_scope_attributes_written_as_references_are_stored_as_their_strings() {
    let reference = |text: &str| value(any_value::Value::StringValueStrindex(strindex(text)));
    let by_index = |key: &str, value| KeyValue {
        key: String::new(),
        value,
        key_strindex: strindex(key),
    };
    let mut request = request(vec![profile(vec![sample(0, &[1], &[])])]);
    let resource_profiles = &mut request.resource_profiles[0];
    resource_profiles.resource = Some(Resource {
        attributes: vec![
            by_index("service.name", reference("checkout")),
            by_index("host.name", text("inline-host")),
            inline("zone", reference("web-1")),
        ],
        dropped_attributes_count: 0,
        entity_refs: vec![],
    });
    resource_profiles.scope_profiles[0].scope = Some(InstrumentationScope {
        name: "profiler".to_string(),
        version: String::new(),
        attributes: vec![by_index("thread.name", reference("worker-1"))],
        dropped_attributes_count: 0,
    });
    let batch = single_batch(&request);
    assert_eq!(strings(&batch, "service_name"), vec![some("checkout")]);
    assert_eq!(
        strings(&batch, "resource_attributes"),
        vec![some(
            r#"{"host.name":"inline-host","service.name":"checkout","zone":"web-1"}"#
        )]
    );
    assert_eq!(
        strings(&batch, "scope_attributes"),
        vec![some(r#"{"thread.name":"worker-1"}"#)]
    );
    assert_eq!(strings(&batch, "scope_version"), vec![None]);

    // A repeated `service.name` keeps its last value, as the attributes do.
    request.resource_profiles[0].resource = Some(Resource {
        attributes: vec![
            inline("service.name", text("first")),
            by_index("service.name", reference("checkout")),
        ],
        dropped_attributes_count: 0,
        entity_refs: vec![],
    });
    let batch = single_batch(&request);
    assert_eq!(strings(&batch, "service_name"), vec![some("checkout")]);
    assert_eq!(
        strings(&batch, "resource_attributes"),
        vec![some(r#"{"service.name":"checkout"}"#)]
    );

    // A `service.name` that is not a string names no service, as in the other stores.
    request.resource_profiles[0].resource = Some(Resource {
        attributes: vec![inline("service.name", value(any_value::Value::IntValue(7)))],
        dropped_attributes_count: 0,
        entity_refs: vec![],
    });
    assert_eq!(strings(&single_batch(&request), "service_name"), vec![None]);
}

/// OTLP gives a dictionary entry no meaning but its value: a processor may remove a
/// duplicate, which "MUST NOT have any observable effects for consumers". So an entry whose
/// fields are zero or name the empty string is the zero entry, whichever index it has: a
/// mapping that says nothing is no mapping, and an attribute with no key, value or unit is no
/// attribute. The stack, and so its id, is the one a processor would leave after it removed
/// the second empty string.
#[test]
fn an_entry_that_says_nothing_is_not_set_whichever_index_it_has() {
    let duplicated = ProfilesDictionary {
        string_table: vec![String::new(), String::new(), "main".to_string()],
        function_table: vec![
            Function::default(),
            Function {
                name_strindex: 2,
                ..Function::default()
            },
        ],
        // Mapping 1 names the second empty string as its file.
        mapping_table: vec![
            Mapping::default(),
            Mapping {
                filename_strindex: 1,
                ..Mapping::default()
            },
        ],
        location_table: vec![
            Location::default(),
            Location {
                mapping_index: 1,
                address: 0x10,
                lines: vec![Line {
                    function_index: 1,
                    line: 0,
                    column: 0,
                }],
                // Attribute 1 has the second empty string as its key and unit.
                attribute_indices: vec![1],
            },
        ],
        attribute_table: vec![
            KeyValueAndUnit::default(),
            KeyValueAndUnit {
                key_strindex: 1,
                value: None,
                unit_strindex: 1,
            },
            // An empty key with a value is an attribute.
            KeyValueAndUnit {
                key_strindex: 1,
                value: value(any_value::Value::IntValue(7)),
                unit_strindex: 0,
            },
        ],
        stack_table: vec![
            Stack::default(),
            Stack {
                location_indices: vec![1],
            },
        ],
        link_table: vec![Link::default()],
    };
    // The same export after a processor removed the duplicate string.
    let mut deduplicated = duplicated.clone();
    deduplicated.string_table = vec![String::new(), "main".to_string()];
    deduplicated.function_table[1].name_strindex = 1;
    deduplicated.mapping_table[1].filename_strindex = 0;
    deduplicated.attribute_table[1] = KeyValueAndUnit::default();
    deduplicated.attribute_table[2].key_strindex = 0;
    let rows = |dictionary: ProfilesDictionary| {
        // No sample type: the shared helper's names are not in this string table.
        let batch = single_batch(&request_with(
            dictionary,
            vec![Profile {
                sample_type: None,
                ..profile(vec![Sample {
                    attribute_indices: vec![1, 2],
                    ..sample(1, &[1], &[])
                }])
            }],
        ));
        (
            strings(&batch, "stack"),
            strings(&batch, "stack_id"),
            strings(&batch, "attributes"),
        )
    };
    let stored = rows(duplicated);
    assert_eq!(
        stored,
        (
            vec![some(r#"[{"function":"main","address":"0x10"}]"#)],
            vec![some("b92ed66a2965386bc78040fbc5b387a1")],
            vec![some(r#"{"":7}"#)],
        )
    );
    assert_eq!(stored, rows(deduplicated));
}

/// An export names a string, a location or a stack by index as often as it likes, so a few
/// bytes describe text of any size. The text an export's stacks and attributes render to is
/// held to the bound on the export's rows while it is written, whether or not a profile that
/// names it is stored.
#[test]
fn text_that_a_small_export_expands_to_is_bounded_while_it_is_rendered() {
    let refused = |request: &ExportProfilesServiceRequest, export_string_bytes: usize| {
        let limits = Limits {
            export_string_bytes,
            ..LIMITS
        };
        match export_to_batches(request, RECEIVED, &limits) {
            Ok(batches) => Err(batches.rows),
            Err(StoreError::ExportTooLarge { limit }) => Ok(limit),
            Err(other) => panic!("expected the export to be too large, got {other:?}"),
        }
    };

    // One location named three times by one stack, in one row.
    let mut dictionary = dictionary();
    dictionary.stack_table.push(Stack {
        location_indices: vec![1, 1, 1],
    });
    let request = request_with(dictionary, vec![profile(vec![sample(5, &[1], &[])])]);
    let stack = strings(&single_batch(&request), "stack")
        .remove(0)
        .expect("a stack");
    assert_eq!(
        stack,
        format!("[{MALLOC_FRAME},{MALLOC_FRAME},{MALLOC_FRAME}]")
    );
    // What is rendered: the location once, the stack, the attributes of the resource and of
    // the scope, and the empty attributes of the profile and its sample (one list, rendered
    // once). The attributes of the location and of its mapping are in its frame: each is a
    // value of the attribute table, rendered once, and the list that names it.
    let attributes = r#""go""#.len()
        + r#"{"profile.frame.type":"go"}"#.len()
        + r#""9f3c""#.len()
        + r#"{"process.executable.build_id.gnu":"9f3c"}"#.len();
    let scope_and_resource = r#"{"service.name":"checkout"}"#.len() + r#"{"mode":true}"#.len();
    let rendered = MALLOC_FRAME.len()
        + stack.len()
        + STACK_ID_BYTES
        + attributes
        + scope_and_resource
        + "{}".len();
    // And what the batch holds: each text of its one row.
    let held = held_text_bytes(&single_batch(&request));
    assert!(held > stack.len(), "{held}");
    assert_eq!(refused(&request, rendered + held), Err(1), "at the bound");
    assert_eq!(
        refused(&request, rendered + held - 1),
        Ok(rendered + held - 1),
        "one byte less"
    );

    // A stack that names one location 4,096 times is refused before it is written out:
    // the bound is far below its size.
    let mut dictionary = self::dictionary();
    dictionary.stack_table.push(Stack {
        location_indices: vec![1; MAX_STACK_FRAMES],
    });
    let request = request_with(dictionary, vec![profile(vec![sample(5, &[1], &[])])]);
    assert_eq!(refused(&request, 100_000), Ok(100_000));

    // An attribute value that names one string many times.
    let mut dictionary = self::dictionary();
    dictionary.attribute_table.push(attribute(
        "thread.name",
        value(any_value::Value::ArrayValue(ArrayValue {
            values: vec![
                AnyValue {
                    value: Some(any_value::Value::StringValueStrindex(strindex(
                        "process.executable.build_id.gnu"
                    ))),
                };
                1000
            ],
        })),
    ));
    let request = request_with(
        dictionary,
        vec![profile(vec![Sample {
            attribute_indices: vec![6],
            ..sample(0, &[1], &[])
        }])],
    );
    assert_eq!(refused(&request, 10_000), Ok(10_000));
    assert_eq!(refused(&request, 1_000_000), Err(1));

    // An attribute is rendered once, whichever lists name it: two samples whose lists both
    // name attribute 2, one of them twice, take its value once and each list once.
    let named_twice = request_with(
        self::dictionary(),
        vec![profile(vec![
            Sample {
                attribute_indices: vec![2],
                ..sample(0, &[1], &[])
            },
            Sample {
                attribute_indices: vec![2, 2],
                ..sample(0, &[1], &[])
            },
        ])],
    );
    let lists = 2 * r#"{"thread.name":"worker-1"}"#.len();
    let named = r#""worker-1""#.len()
        + lists
        + "[]".len()
        + STACK_ID_BYTES
        + scope_and_resource
        + "{}".len()
        + held_text_bytes(&single_batch(&named_twice));
    assert_eq!(refused(&named_twice, named), Err(2), "at the bound");
    assert_eq!(
        refused(&named_twice, named - 1),
        Ok(named - 1),
        "one byte less"
    );

    // An id is as long as its sender made it, and a link is named by many samples: a
    // thousand samples that name one link of a long trace id take the id once.
    let mut dictionary = self::dictionary();
    dictionary.link_table.push(Link {
        trace_id: vec![0xab; 1000],
        span_id: vec![1, 2, 3],
    });
    let linked = request_with(
        dictionary,
        vec![profile(
            (0..1000)
                .map(|_| Sample {
                    link_index: 3,
                    ..sample(0, &[1], &[])
                })
                .collect(),
        )],
    );
    let batch = single_batch(&linked);
    assert_eq!(strings(&batch, "trace_id")[999], Some("ab".repeat(1000)));
    // An id of an unexpected length is stored as sent.
    assert_eq!(strings(&batch, "span_id")[0], some("010203"));
    assert_eq!(text_buffer_bytes(&batch, "trace_id"), 2000);
    let ids = 2000
        + 6
        + "[]".len()
        + STACK_ID_BYTES
        + scope_and_resource
        + "{}".len()
        + held_text_bytes(&batch);
    assert_eq!(refused(&linked, ids), Err(1000), "at the bound");
    assert_eq!(refused(&linked, ids - 1), Ok(ids - 1), "one byte less");

    // Profiles that are rejected still had their stacks rendered: twenty profiles, each
    // with its own stack of 64 frames and a sample that names no link.
    let mut dictionary = self::dictionary();
    let mut profiles = Vec::new();
    for depth in 0..20 {
        dictionary.stack_table.push(Stack {
            location_indices: vec![1; 64 + depth],
        });
        profiles.push(profile(vec![Sample {
            link_index: 9,
            ..sample(5 + i32::try_from(depth).expect("small"), &[1], &[])
        }]));
    }
    let request = request_with(dictionary, profiles);
    let Batches { rows, rejected, .. } = converted(&request);
    assert_eq!((rows, rejected), (0, 20));
    assert_eq!(refused(&request, 100_000), Ok(100_000));
}

/// The size of rendered text is checked while it is written, after each entry of an array,
/// of a key-value list and of a set of attributes, and after each frame of a location, so
/// what is written before an export is refused is the bound and one entry, not the size the
/// export describes.
#[test]
fn rendered_text_stops_growing_at_the_bound() {
    let dictionary = dictionary();
    let resolver = Dictionary::new(Some(&dictionary)).expect("a dictionary");
    let integers = AnyValue {
        value: Some(any_value::Value::ArrayValue(ArrayValue {
            values: [1, 2, 3]
                .map(|integer| AnyValue {
                    value: Some(any_value::Value::IntValue(integer)),
                })
                .to_vec(),
        })),
    };
    // `[1,2,3]`: six bytes are written when the last entry is checked.
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&integers),
            6
        ),
        Ok(())
    );
    assert_eq!(out, "[1,2,3]");
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&integers),
            5
        ),
        Err(RenderError::TooLarge)
    );
    assert_eq!(out, "[1,2,3");
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&integers),
            3
        ),
        Err(RenderError::TooLarge)
    );
    assert_eq!(
        out, "[1,2",
        "nothing is written after the entry that passed the bound"
    );

    // `{"a":1,"b":2}`: twelve bytes are written when the last entry is checked.
    let one = AnyValue {
        value: Some(any_value::Value::IntValue(1)),
    };
    let two = AnyValue {
        value: Some(any_value::Value::IntValue(2)),
    };
    let attributes = [
        Attribute {
            key: "b",
            value: Some(&two),
            unit: "",
        },
        Attribute {
            key: "a",
            value: Some(&one),
            unit: "",
        },
    ];
    assert_eq!(
        attributes_json(&resolver, &mut LongKeys::default(), &attributes, 12),
        Ok(r#"{"a":1,"b":2}"#.to_string())
    );
    assert_eq!(
        attributes_json(&resolver, &mut LongKeys::default(), &attributes, 11),
        Err(RenderError::TooLarge)
    );
    let list = AnyValue {
        value: Some(any_value::Value::KvlistValue(KeyValueList {
            values: vec![
                inline("a", Some(one.clone())),
                inline("b", Some(two.clone())),
            ],
        })),
    };
    // A key that does not fit is not written: `{"a":1,` is the 7 bytes there are.
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&list),
            7
        ),
        Err(RenderError::TooLarge)
    );
    assert_eq!(out, r#"{"a":1,"#);
    // A key is checked before its value is written: with room for the key `"b"` and not
    // for its colon, the value is not written.
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&list),
            10
        ),
        Err(RenderError::TooLarge)
    );
    assert_eq!(out, r#"{"a":1,"b":"#);
    // Five lists, one inside the other, whose keys name the same string of 33 bytes with
    // its quotes: in 40 bytes the first key is written, and the second, which would end
    // at byte 69, is not.
    let key = strindex("process.executable.build_id.gnu");
    let nested = (0..5).fold(one.clone(), |inner, _| AnyValue {
        value: Some(any_value::Value::KvlistValue(KeyValueList {
            values: vec![KeyValue {
                key: String::new(),
                value: Some(inner),
                key_strindex: key,
            }],
        })),
    });
    let one_key = r#"{"process.executable.build_id.gnu":"#;
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&nested),
            40
        ),
        Err(RenderError::TooLarge)
    );
    assert_eq!(out, format!("{one_key}{{"));
    // The whole value, less the last brace, is written when the last check is made.
    let whole = 5 * one_key.len() + "1".len() + 4;
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&nested),
            whole
        ),
        Ok(())
    );
    assert_eq!(out, format!("{}1{}", one_key.repeat(5), "}".repeat(5)));
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&nested),
            whole - 1
        ),
        Err(RenderError::TooLarge)
    );
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&list),
            5
        ),
        Err(RenderError::TooLarge)
    );
    assert_eq!(out, r#"{"a":1"#);

    // A list of attributes: the three values are rendered first (17 bytes), and the second
    // value is not copied into the list once it would pass what is left.
    let values = r#""web-1""#.len() + r#""9f3c""#.len() + r#""go""#.len();
    let whole = r#"{"host.name":"web-1","process.executable.build_id.gnu":"9f3c","profile.frame.type":"go"}"#;
    let mut rendered = Rendered::new(resolver, values + 60);
    let mut json = String::new();
    assert_eq!(
        rendered.write_attributes(&[4, 3, 1], &mut json),
        Err(RenderError::TooLarge)
    );
    assert_eq!(
        json,
        r#"{"host.name":"web-1","process.executable.build_id.gnu":"#
    );
    let mut rendered = Rendered::new(resolver, values + whole.len() - 1);
    let mut json = String::new();
    assert_eq!(rendered.write_attributes(&[4, 3, 1], &mut json), Ok(()));
    assert_eq!(json, whole);

    // Location 2 is two frames: the second is not written once the first passed the bound.
    let first_frame = INLINED_FRAMES
        .split_once(r#",{"function":"main""#)
        .expect("two frames")
        .0;
    let mut rendered = Rendered::new(resolver, first_frame.len() - 1);
    let (mut frames, mut json) = (Vec::new(), String::new());
    assert_eq!(
        rendered.write_frames(2, &mut frames, &mut json),
        Err(RenderError::TooLarge)
    );
    assert_eq!(json, first_frame);
    // The location and its mapping have no attributes, which is `{}`, rendered once.
    let both_frames = INLINED_FRAMES.len() + "{}".len();
    let mut rendered = Rendered::new(resolver, both_frames);
    let (mut frames, mut json) = (Vec::new(), String::new());
    assert_eq!(rendered.write_frames(2, &mut frames, &mut json), Ok(()));
    assert_eq!(json, INLINED_FRAMES);
    let mut rendered = Rendered::new(resolver, both_frames - 1);
    let (mut frames, mut json) = (Vec::new(), String::new());
    assert_eq!(
        rendered.write_frames(2, &mut frames, &mut json),
        Err(RenderError::TooLarge)
    );
    assert_eq!(json, INLINED_FRAMES);
}

/// `system_name` is the name the system knows a function by, such as a mangled name. A
/// profiler with one name for a function writes it in both fields (the pprof files Go
/// writes do), and the frame then holds it once.
#[test]
fn a_system_name_is_stored_when_it_is_another_name() {
    let stack_of = |name: &str, system_name: &str| {
        let mut dictionary = dictionary();
        dictionary.function_table.push(Function {
            name_strindex: strindex(name),
            system_name_strindex: strindex(system_name),
            filename_strindex: 0,
            start_line: 0,
        });
        dictionary.location_table.push(Location {
            lines: vec![Line {
                function_index: 3,
                line: 0,
                column: 0,
            }],
            ..Location::default()
        });
        dictionary.stack_table.push(Stack {
            location_indices: vec![4],
        });
        let batch = single_batch(&request_with(
            dictionary,
            vec![profile(vec![sample(5, &[1], &[])])],
        ));
        strings(&batch, "stack").remove(0).expect("a stack")
    };
    assert_eq!(stack_of("main", "main"), r#"[{"function":"main"}]"#);
    assert_eq!(
        stack_of("main", "_main"),
        r#"[{"function":"main","system_name":"_main"}]"#
    );
    assert_eq!(stack_of("main", ""), r#"[{"function":"main"}]"#);
    assert_eq!(stack_of("", "_main"), r#"[{"system_name":"_main"}]"#);
}

/// A mapping is written with whichever of its fields it has, and left out only when it has
/// none.
#[test]
fn a_mapping_is_written_with_the_fields_it_has() {
    let stack_of = |mapping: Mapping| {
        let mut dictionary = dictionary();
        dictionary.mapping_table.push(mapping);
        dictionary.location_table.push(Location {
            mapping_index: 3,
            address: 0x10,
            lines: vec![],
            attribute_indices: vec![],
        });
        dictionary.stack_table.push(Stack {
            location_indices: vec![4],
        });
        let batch = single_batch(&request_with(
            dictionary,
            vec![profile(vec![sample(5, &[1], &[])])],
        ));
        strings(&batch, "stack").remove(0).expect("a stack")
    };
    for (mapping, expected) in [
        (
            Mapping {
                memory_start: 0x1000,
                ..Mapping::default()
            },
            r#"[{"address":"0x10","mapping":{"memory_start":"0x1000"}}]"#,
        ),
        (
            Mapping {
                memory_limit: u64::MAX,
                ..Mapping::default()
            },
            r#"[{"address":"0x10","mapping":{"memory_limit":"0xffffffffffffffff"}}]"#,
        ),
        (
            Mapping {
                file_offset: 0x40,
                ..Mapping::default()
            },
            r#"[{"address":"0x10","mapping":{"file_offset":"0x40"}}]"#,
        ),
        (
            Mapping {
                filename_strindex: strindex("main.go"),
                ..Mapping::default()
            },
            r#"[{"address":"0x10","mapping":{"file":"main.go"}}]"#,
        ),
        (
            Mapping {
                attribute_indices: vec![4],
                ..Mapping::default()
            },
            r#"[{"address":"0x10","mapping":{"attributes":{"host.name":"web-1"}}}]"#,
        ),
        // Attribute 0 names no attribute, so this mapping says nothing.
        (
            Mapping {
                attribute_indices: vec![0],
                ..Mapping::default()
            },
            r#"[{"address":"0x10"}]"#,
        ),
    ] {
        assert_eq!(stack_of(mapping), expected);
    }
}

/// All-zero and absent ids are NULL, as in the logs and traces stores.
#[test]
fn all_zero_ids_are_null() {
    let linked = |link_index| Sample {
        link_index,
        ..sample(0, &[1], &[])
    };
    let batch = single_batch(&request(vec![Profile {
        profile_id: vec![0; 16],
        ..profile(vec![linked(0), linked(1), linked(2)])
    }]));
    assert_eq!(
        strings(&batch, "trace_id"),
        vec![None, some("5b8efff798038103d269b633813fc60c"), None]
    );
    assert_eq!(
        strings(&batch, "span_id"),
        vec![None, some("eee19b7ec3c1b174"), None]
    );
    assert_eq!(strings(&batch, "profile_id"), vec![None, None, None]);
}

fn missing(table: Table, index: i32, len: usize) -> Rejection {
    Rejection::Reference(ReferenceError::Missing { table, index, len })
}

/// The stored rows of an export of `profiles` as `(value, sample_type)`, with how many of
/// the profiles were rejected and why the first was.
fn stored(
    dictionary: ProfilesDictionary,
    profiles: Vec<Profile>,
) -> (Vec<Option<i64>>, usize, Option<Rejection>) {
    let Batches {
        batches,
        rows,
        rejected,
        first_rejection,
    } = converted(&request_with(dictionary, profiles));
    let values: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|batch| i64s(batch, "value"))
        .collect();
    assert_eq!(values.len(), rows);
    (values, rejected, first_rejection)
}

/// A profile that names an entry its export does not hold is not stored, and no row of it
/// is: not the samples before the bad reference either. The export's other profiles are.
#[test]
fn a_profile_with_a_dangling_reference_is_rejected_whole_and_the_others_are_stored() {
    type Break = fn(&mut ProfilesDictionary);
    let good = || profile(vec![sample(1, &[7], &[])]);
    let strings = STRINGS.len();
    let cases: Vec<(&str, Profile, Rejection)> = vec![
        (
            "a sample's stack",
            profile(vec![sample(1, &[1], &[]), sample(5, &[2], &[])]),
            missing(Table::Stack, 5, 5),
        ),
        (
            "a sample's stack, negative",
            profile(vec![sample(-1, &[1], &[])]),
            missing(Table::Stack, -1, 5),
        ),
        (
            "a sample's link",
            profile(vec![Sample {
                link_index: 3,
                ..sample(1, &[1], &[])
            }]),
            missing(Table::Link, 3, 3),
        ),
        (
            "a sample's attribute",
            profile(vec![Sample {
                attribute_indices: vec![1, 6],
                ..sample(1, &[1], &[])
            }]),
            missing(Table::Attribute, 6, 6),
        ),
        (
            "the profile's attribute",
            Profile {
                attribute_indices: vec![6],
                ..good()
            },
            missing(Table::Attribute, 6, 6),
        ),
        (
            "the sample type",
            Profile {
                sample_type: Some(ValueType {
                    type_strindex: 21,
                    unit_strindex: 0,
                }),
                ..good()
            },
            missing(Table::String, 21, strings),
        ),
        (
            "the period unit",
            Profile {
                period_type: Some(ValueType {
                    type_strindex: 0,
                    unit_strindex: i32::MAX,
                }),
                ..good()
            },
            missing(Table::String, i32::MAX, strings),
        ),
    ];
    for (what, bad, rejection) in cases {
        let (values, rejected, first_rejection) = stored(dictionary(), vec![good(), bad, good()]);
        assert_eq!(values, vec![Some(7), Some(7)], "{what}");
        assert_eq!((rejected, first_rejection), (1, Some(rejection)), "{what}");
    }

    // A reference under a stack: a location, a mapping, a function, and their strings and
    // attributes.
    let under_a_stack: Vec<(&str, Break, Rejection)> = vec![
        (
            "a stack's location",
            |dictionary| dictionary.stack_table[1].location_indices[1] = 4,
            missing(Table::Location, 4, 4),
        ),
        (
            "a location's mapping",
            |dictionary| dictionary.location_table[1].mapping_index = 3,
            missing(Table::Mapping, 3, 3),
        ),
        (
            "a line's function",
            |dictionary| dictionary.location_table[2].lines[1].function_index = 3,
            missing(Table::Function, 3, 3),
        ),
        (
            "a function's name",
            |dictionary| dictionary.function_table[1].name_strindex = 21,
            missing(Table::String, 21, strings),
        ),
        (
            "a function's file",
            |dictionary| dictionary.function_table[2].filename_strindex = -5,
            missing(Table::String, -5, strings),
        ),
        (
            "a mapping's file",
            |dictionary| dictionary.mapping_table[2].filename_strindex = 21,
            missing(Table::String, 21, strings),
        ),
        (
            "a location's attribute",
            |dictionary| dictionary.location_table[1].attribute_indices = vec![6],
            missing(Table::Attribute, 6, 6),
        ),
        (
            "a mapping's attribute",
            |dictionary| dictionary.mapping_table[1].attribute_indices = vec![3, 9],
            missing(Table::Attribute, 9, 6),
        ),
        (
            "an attribute's key",
            |dictionary| dictionary.attribute_table[1].key_strindex = 21,
            missing(Table::String, 21, strings),
        ),
        (
            "a string an attribute's value names",
            |dictionary| {
                dictionary.attribute_table[1].value =
                    value(any_value::Value::StringValueStrindex(21));
            },
            missing(Table::String, 21, strings),
        ),
    ];
    for (what, break_it, rejection) in under_a_stack {
        let mut dictionary = dictionary();
        break_it(&mut dictionary);
        // Stack 2 names none of the broken entries, so its profile is stored; the two
        // profiles of stack 1 are rejected, and the broken entry is followed once.
        let (values, rejected, first_rejection) = stored(
            dictionary,
            vec![
                profile(vec![sample(2, &[9], &[])]),
                profile(vec![sample(2, &[1], &[]), sample(1, &[2], &[])]),
                profile(vec![sample(1, &[3], &[])]),
            ],
        );
        assert_eq!(values, vec![Some(9)], "{what}");
        assert_eq!((rejected, first_rejection), (2, Some(rejection)), "{what}");
    }
}

/// The reason an export is given is that of its first rejected profile, in the order the
/// export lists its profiles.
#[test]
fn the_first_rejected_profile_gives_the_reason() {
    let bad_stack = || profile(vec![sample(5, &[1], &[])]);
    let no_observation = || profile(vec![sample(1, &[], &[])]);
    let (values, rejected, first_rejection) = stored(
        dictionary(),
        vec![
            bad_stack(),
            profile(vec![sample(1, &[7], &[])]),
            no_observation(),
        ],
    );
    assert_eq!(values, vec![Some(7)]);
    assert_eq!(
        (rejected, first_rejection),
        (2, Some(missing(Table::Stack, 5, 5)))
    );
    let (_, rejected, first_rejection) = stored(dictionary(), vec![no_observation(), bad_stack()]);
    assert_eq!(
        (rejected, first_rejection),
        (2, Some(Rejection::Shape(ShapeError::Empty)))
    );
}

/// A resource's attributes are on every row of its profiles, and a scope's on every row of
/// its own, so a reference in them that cannot be followed rejects all of those profiles.
#[test]
fn a_dangling_reference_in_a_resource_or_scope_rejects_every_profile_under_it() {
    let dangling = KeyValue {
        key: String::new(),
        value: None,
        key_strindex: 99,
    };
    let scope_profiles = |attributes: Vec<KeyValue>, total: i64| ScopeProfiles {
        scope: Some(InstrumentationScope {
            attributes,
            ..InstrumentationScope::default()
        }),
        profiles: vec![profile(vec![sample(1, &[total], &[])]), profile(vec![])],
        schema_url: String::new(),
    };
    let resource_profiles =
        |attributes: Vec<KeyValue>, scopes: Vec<ScopeProfiles>| ResourceProfiles {
            resource: Some(Resource {
                attributes,
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_profiles: scopes,
            schema_url: String::new(),
        };
    let request = ExportProfilesServiceRequest {
        resource_profiles: vec![
            // Four profiles under a resource that cannot be read.
            resource_profiles(
                vec![dangling.clone()],
                vec![scope_profiles(vec![], 1), scope_profiles(vec![], 2)],
            ),
            // Two under a scope that cannot be read, and two that are stored.
            resource_profiles(
                vec![],
                vec![scope_profiles(vec![dangling], 3), scope_profiles(vec![], 4)],
            ),
        ],
        dictionary: Some(dictionary()),
    };
    let Batches {
        batches,
        rows,
        rejected,
        first_rejection,
    } = converted(&request);
    assert_eq!(rows, 1);
    assert_eq!(i64s(&batches[0], "value"), vec![Some(4)]);
    assert_eq!(rejected, 6);
    assert_eq!(
        first_rejection,
        Some(missing(Table::String, 99, STRINGS.len()))
    );

    // An attribute that names its key twice is ambiguous.
    let ambiguous = KeyValue {
        key: "service.name".to_string(),
        value: None,
        key_strindex: strindex("host.name"),
    };
    let Batches {
        rejected,
        first_rejection,
        ..
    } = converted(&ExportProfilesServiceRequest {
        resource_profiles: vec![resource_profiles(
            vec![ambiguous],
            vec![scope_profiles(vec![], 1)],
        )],
        dictionary: Some(dictionary()),
    });
    assert_eq!(rejected, 2);
    assert_eq!(
        first_rejection,
        Some(Rejection::Reference(ReferenceError::AmbiguousKey {
            key: "service.name".to_string(),
            key_strindex: strindex("host.name"),
        }))
    );
}

/// "A Sample MUST have at least one values or `timestamps_unix_nano` entry", and when it has
/// both they are paired, so their counts are equal.
#[test]
fn a_sample_that_is_not_observations_rejects_its_profile() {
    for (bad, shape) in [
        (sample(1, &[], &[]), ShapeError::Empty),
        (
            sample(1, &[1, 2], &[5]),
            ShapeError::Mismatched {
                values: 2,
                timestamps: 1,
            },
        ),
        (
            sample(1, &[1], &[5, 6, 7]),
            ShapeError::Mismatched {
                values: 1,
                timestamps: 3,
            },
        ),
    ] {
        let (values, rejected, first_rejection) = stored(
            dictionary(),
            vec![
                profile(vec![sample(1, &[4], &[]), bad]),
                profile(vec![sample(1, &[6], &[])]),
            ],
        );
        assert_eq!(values, vec![Some(6)], "{shape:?}");
        assert_eq!(
            (rejected, first_rejection),
            (1, Some(Rejection::Shape(shape)))
        );
    }
}

/// A nanosecond timestamp holds up to 2262-04-11T23:47:16Z, the last second before
/// `i64::MAX` nanoseconds. A later time is not stored as another time.
#[test]
fn a_time_no_timestamp_holds_rejects_its_profile() {
    let last = u64::try_from(i64::MAX).expect("positive");
    let good = || profile(vec![sample(1, &[6], &[])]);
    for (bad, rejection) in [
        (
            profile(vec![sample(1, &[1], &[5]), sample(1, &[1], &[last + 1])]),
            Rejection::Time,
        ),
        (
            Profile {
                time_unix_nano: u64::MAX,
                ..good()
            },
            Rejection::Time,
        ),
        (
            Profile {
                duration_nano: last + 1,
                ..good()
            },
            Rejection::Duration,
        ),
    ] {
        let (values, rejected, first_rejection) = stored(dictionary(), vec![bad, good()]);
        assert_eq!(values, vec![Some(6)], "{rejection:?}");
        assert_eq!((rejected, first_rejection), (1, Some(rejection)));
    }
    // The last instant and the longest duration are stored.
    let batch = single_batch(&request(vec![Profile {
        time_unix_nano: last,
        duration_nano: last,
        ..profile(vec![sample(1, &[1], &[last])])
    }]));
    assert_eq!(timestamps(&batch, "timestamp"), vec![Some(i64::MAX)]);
    assert_eq!(
        timestamps(&batch, "profile_timestamp"),
        vec![Some(i64::MAX)]
    );
    assert_eq!(i64s(&batch, "profile_duration_ns"), vec![Some(i64::MAX)]);
}

/// A stack of more than [`MAX_STACK_FRAMES`] frames rejects its profile; one of exactly that
/// many is stored whole.
#[test]
fn a_stack_deeper_than_the_limit_rejects_its_profile() {
    let mut dictionary = dictionary();
    // Location 3 is one frame, and location 2 is two.
    dictionary.stack_table.push(Stack {
        location_indices: vec![3; MAX_STACK_FRAMES],
    });
    dictionary.stack_table.push(Stack {
        location_indices: vec![3; MAX_STACK_FRAMES + 1],
    });
    let mut inlined = vec![3; MAX_STACK_FRAMES - 1];
    inlined.push(2);
    dictionary.stack_table.push(Stack {
        location_indices: inlined,
    });
    let (values, rejected, first_rejection) = stored(
        dictionary.clone(),
        vec![
            profile(vec![sample(5, &[1], &[])]),
            profile(vec![sample(6, &[2], &[])]),
            profile(vec![sample(7, &[3], &[])]),
        ],
    );
    assert_eq!(values, vec![Some(1)]);
    assert_eq!(
        (rejected, first_rejection),
        (
            2,
            Some(Rejection::Reference(ReferenceError::TooManyFrames {
                limit: MAX_STACK_FRAMES
            }))
        )
    );
    let batch = single_batch(&request_with(
        dictionary,
        vec![profile(vec![sample(5, &[1], &[])])],
    ));
    let stack: JsonValue =
        serde_json::from_str(strings(&batch, "stack")[0].as_ref().expect("a stack")).expect("JSON");
    assert_eq!(stack.as_array().map(Vec::len), Some(MAX_STACK_FRAMES));
}

/// "A dictionary MUST have a zero value encoded as the first element." A sender that keeps
/// a real entry there means something else by every index, so nothing of the export is read.
#[test]
fn a_dictionary_that_starts_with_a_real_entry_refuses_the_export() {
    let mut dictionary = dictionary();
    dictionary.string_table[0] = "cpu".to_string();
    let error = export_to_batches(
        &request_with(dictionary, vec![profile(vec![sample(1, &[1], &[])])]),
        RECEIVED,
        &LIMITS,
    )
    .expect_err("the export is refused");
    assert!(
        matches!(
            error,
            StoreError::UnreadableDictionary {
                source: DictionaryError::NoZeroEntry {
                    table: Table::String
                }
            }
        ),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "`string_table` does not start with the zero entry that OTLP requires at index 0"
    );
}

fn batch_sizes(request: &ExportProfilesServiceRequest, limits: &Limits) -> Vec<usize> {
    export_to_batches(request, RECEIVED, limits)
        .expect("converts")
        .batches
        .iter()
        .map(RecordBatch::num_rows)
        .collect()
}

#[test]
fn rows_are_split_into_batches_in_order() {
    let values: Vec<i64> = (1..=10).collect();
    let two_profiles = request(vec![
        profile(vec![sample(1, &values[..4], &[])]),
        profile(vec![sample(2, &values[4..], &[])]),
    ]);
    let by_rows = Limits {
        batch_rows: 4,
        ..LIMITS
    };
    let Batches { batches, rows, .. } =
        export_to_batches(&two_profiles, RECEIVED, &by_rows).expect("converts");
    assert_eq!(rows, 10);
    let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, vec![4, 4, 2]);
    let stored: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|batch| i64s(batch, "value"))
        .collect();
    assert_eq!(stored, values.iter().copied().map(Some).collect::<Vec<_>>());
    // Each row keeps its own sample's stack and function across the cuts.
    let functions: Vec<Option<String>> = batches
        .iter()
        .flat_map(|batch| strings(batch, "function"))
        .collect();
    let mut expected = vec![some("runtime.mallocgc"); 4];
    expected.extend(vec![None; 6]);
    assert_eq!(functions, expected);
    for batch in &batches {
        assert_eq!(batch.schema(), *SCHEMA);
    }
    // A batch size of 0 is one row a batch, not no batch.
    assert_eq!(
        batch_sizes(
            &two_profiles,
            &Limits {
                batch_rows: 0,
                ..LIMITS
            }
        ),
        vec![1; 10]
    );
    assert_eq!(batch_sizes(&two_profiles, &LIMITS), vec![10]);
    assert_eq!(
        batch_sizes(&request(vec![profile(vec![])]), &LIMITS),
        Vec::<usize>::new()
    );
}

/// The bytes of text the buffers of a batch hold: every text of more than twelve bytes,
/// once.
fn held_text_bytes(batch: &RecordBatch) -> usize {
    SCHEMA
        .fields()
        .iter()
        .filter(|field| *field.data_type() == DataType::Utf8View)
        .map(|field| text_buffer_bytes(batch, field.name()))
        .sum()
}

/// The bytes of the buffers a text column's rows view.
fn text_buffer_bytes(batch: &RecordBatch, column: &str) -> usize {
    batch
        .column_by_name(column)
        .unwrap_or_else(|| panic!("column {column}"))
        .as_string_view()
        .data_buffers()
        .iter()
        .map(arrow::buffer::Buffer::len)
        .sum()
}

/// An export holds a stack once, and so do its rows: every row of a stack views the one
/// copy of its text, in every batch of the export, so the text an export's rows take does
/// not grow with the number of rows.
#[test]
fn rows_share_one_copy_of_their_text() {
    let stack = format!("[{MALLOC_FRAME},{INLINED_FRAMES}]");
    let values: Vec<i64> = (1..=1000).collect();
    // A thousand observations of stack 1, and one of stack 2.
    let export = request(vec![profile(vec![
        sample(1, &values, &[]),
        sample(2, &[1], &[]),
    ])]);
    let batch = single_batch(&export);
    let stacks = strings(&batch, "stack");
    assert_eq!(stacks.len(), 1001);
    assert!(
        stacks[..1000]
            .iter()
            .all(|text| *text == Some(stack.clone()))
    );
    assert_eq!(stacks[1000], some(r#"[{"address":"0xdeadbeef"},{}]"#));
    // The two stacks, once each: not a thousand copies of the first.
    assert_eq!(
        text_buffer_bytes(&batch, "stack"),
        stack.len() + r#"[{"address":"0xdeadbeef"},{}]"#.len()
    );
    // The two stack ids, once each, and the resource's attributes once.
    assert_eq!(text_buffer_bytes(&batch, "stack_id"), 2 * 32);
    assert_eq!(
        text_buffer_bytes(&batch, "resource_attributes"),
        r#"{"service.name":"checkout"}"#.len()
    );

    // Rows that are not next to each other share the copy too: fifty samples that alternate
    // between the two stacks hold each stack once.
    let alternating = request(vec![profile(
        (0..50)
            .flat_map(|_| [sample(1, &[1], &[]), sample(2, &[1], &[])])
            .collect(),
    )]);
    let batch_of_alternating = single_batch(&alternating);
    assert_eq!(batch_of_alternating.num_rows(), 100);
    assert_eq!(
        text_buffer_bytes(&batch_of_alternating, "stack"),
        stack.len() + r#"[{"address":"0xdeadbeef"},{}]"#.len()
    );
    assert_eq!(
        strings(&batch_of_alternating, "function")[..4],
        [
            some("runtime.mallocgc"),
            None,
            some("runtime.mallocgc"),
            None
        ]
    );

    // A batch is written on its own, so each batch of an export holds its own copy of the
    // texts its rows view, and the export is charged for every copy.
    let cut = Limits {
        batch_rows: 100,
        ..LIMITS
    };
    let Batches { batches, .. } = export_to_batches(&export, RECEIVED, &cut).expect("converts");
    assert_eq!(batches.len(), 11);
    for batch in &batches[..10] {
        assert_eq!(text_buffer_bytes(batch, "stack"), stack.len());
    }
    assert_eq!(
        text_buffer_bytes(&batches[10], "stack"),
        r#"[{"address":"0xdeadbeef"},{}]"#.len()
    );
    let all: Vec<Option<String>> = batches
        .iter()
        .flat_map(|batch| strings(batch, "stack"))
        .collect();
    assert_eq!(all, stacks);
    let in_one_batch = held_text_bytes(&batch);
    let in_eleven: usize = batches.iter().map(held_text_bytes).sum();
    assert!(in_eleven > 9 * stack.len() && in_one_batch < 2 * stack.len());
    // What the export renders to is the same however it is cut: its four locations, its
    // two stacks and their ids, the attributes of location 1 and of its mapping (each a
    // value and the list that names it), those of the resource and of the scope, and the
    // empty attributes of the profile and its samples. The bound the export just meets is
    // that and what its batches hold.
    let unnamed_stack = r#"[{"address":"0xdeadbeef"},{}]"#;
    let rendered = MALLOC_FRAME.len()
        + INLINED_FRAMES.len()
        + r#"{"address":"0xdeadbeef"}"#.len()
        + "{}".len()
        + stack.len()
        + unnamed_stack.len()
        + 2 * STACK_ID_BYTES
        + r#""go""#.len()
        + r#"{"profile.frame.type":"go"}"#.len()
        + r#""9f3c""#.len()
        + r#"{"process.executable.build_id.gnu":"9f3c"}"#.len()
        + r#"{"service.name":"checkout"}"#.len()
        + r#"{"mode":true}"#.len()
        + "{}".len();
    let outcome = |limits: Limits| {
        export_to_batches(&export, RECEIVED, &limits)
            .map(|converted| converted.rows)
            .map_err(|error| error.to_string())
    };
    for (cut_into, held) in [(LIMITS, in_one_batch), (cut, in_eleven)] {
        let bound = rendered + held;
        assert_eq!(
            outcome(Limits {
                export_string_bytes: bound,
                ..cut_into
            }),
            Ok(1001),
            "at the bound"
        );
        assert_eq!(
            outcome(Limits {
                export_string_bytes: bound - 1,
                ..cut_into
            }),
            Err(format!(
                "the export takes more than {} bytes of text",
                bound - 1
            )),
            "one byte less"
        );
    }
}

/// An export of more sample observations than an export may hold is refused whole: a row
/// takes memory of its own, and one sample can list millions of values.
#[test]
fn an_export_of_more_rows_than_its_bound_is_refused() {
    let values: Vec<i64> = (1..=10).collect();
    let export = request(vec![
        profile(vec![sample(1, &values[..6], &[])]),
        profile(vec![sample(1, &[], &[1, 2, 3, 4])]),
    ]);
    let limits = |export_rows| Limits {
        export_rows,
        ..LIMITS
    };
    assert_eq!(
        export_to_batches(&export, RECEIVED, &limits(10))
            .expect("at the bound")
            .rows,
        10
    );
    let error = export_to_batches(&export, RECEIVED, &limits(9)).expect_err("past the bound");
    assert!(
        matches!(error, StoreError::TooManyRows { limit: 9 }),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "the export holds more than 9 sample observations"
    );
    // The bound is on what an export submits, so that it bounds the work the export asks
    // for: the observations of a profile that is rejected count, and so do those of a
    // sample that lists more timestamps than values. Nothing is resolved first: the export
    // is refused for its rows although its dictionary cannot be read.
    let with_rejected = request(vec![
        profile(vec![sample(1, &values[..6], &[])]),
        profile(vec![sample(9, &values[..3], &[1, 2, 3, 4])]),
    ]);
    let Batches { rows, rejected, .. } =
        export_to_batches(&with_rejected, RECEIVED, &limits(10)).expect("six rows are stored");
    assert_eq!((rows, rejected), (6, 1));
    let error = export_to_batches(&with_rejected, RECEIVED, &limits(9)).expect_err("ten rows");
    assert!(
        matches!(error, StoreError::TooManyRows { limit: 9 }),
        "{error:?}"
    );
    let mut unreadable = with_rejected;
    unreadable.dictionary = Some(ProfilesDictionary {
        string_table: vec!["cpu".to_string()],
        ..ProfilesDictionary::default()
    });
    assert!(matches!(
        export_to_batches(&unreadable, RECEIVED, &limits(9)),
        Err(StoreError::TooManyRows { limit: 9 })
    ));
    assert!(matches!(
        export_to_batches(&unreadable, RECEIVED, &limits(10)),
        Err(StoreError::UnreadableDictionary { .. })
    ));
}

/// An export that renders to more text than an export may is refused whole.
#[test]
fn an_export_that_renders_past_its_bound_is_refused() {
    let export = request(vec![profile(vec![sample(1, &[1], &[])])]);
    let error = export_to_batches(
        &export,
        RECEIVED,
        &Limits {
            export_string_bytes: 100,
            ..LIMITS
        },
    )
    .expect_err("past the bound");
    assert!(
        matches!(error, StoreError::ExportTooLarge { limit: 100 }),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "the export takes more than 100 bytes of text"
    );
}

/// The reason of each rejection, as the response to an export gives it.
#[test]
fn a_rejection_says_why_the_profile_was_not_stored() {
    assert_eq!(
        missing(Table::Stack, 5, 5).to_string(),
        "`stack_table` entry 5 is referenced, and the export holds 5"
    );
    assert_eq!(
        Rejection::Shape(ShapeError::Mismatched {
            values: 2,
            timestamps: 1
        })
        .to_string(),
        "a sample has 2 values and 1 timestamps"
    );
    assert_eq!(
        Rejection::Shape(ShapeError::Empty).to_string(),
        "a sample has neither a value nor a timestamp"
    );
    assert_eq!(
        Rejection::Time.to_string(),
        "a time is after 2262-04-11T23:47:16Z"
    );
    assert_eq!(
        Rejection::Duration.to_string(),
        "its duration is more than 9223372036854775807 nanoseconds"
    );
    assert_eq!(
        Rejection::Reference(ReferenceError::TooManyFrames { limit: 4096 }).to_string(),
        "a stack has more than 4096 frames"
    );
}

/// A JSON string is escaped as `serde_json` escapes it, which is how the logs, metrics and
/// traces stores write theirs.
#[test]
fn a_json_string_is_escaped_as_serde_json_escapes_it() {
    let mut texts: Vec<String> = vec![
        String::new(),
        "plain".to_string(),
        "quote \" backslash \\ slash /".to_string(),
        "\u{8}\u{9}\u{a}\u{c}\u{d}".to_string(),
        "héllo ☃ 𝄞 \u{7f} \u{80} \u{2028}".to_string(),
    ];
    // Every control character, alone and between other characters.
    texts.extend((0..0x20_u8).map(|byte| char::from(byte).to_string()));
    texts.extend((0..0x20_u8).map(|byte| format!("a{}é", char::from(byte))));
    let mut rng = StdRng::seed_from_u64(0x0751_5eed);
    for _ in 0..2_000 {
        let length = rng.random_range(0..12);
        texts.push(
            (0..length)
                .map(|_| match rng.random_range(0..6) {
                    0 => char::from(rng.random_range(0..0x20_u8)),
                    1 => '"',
                    2 => '\\',
                    3 => 'é',
                    4 => '𝄞',
                    _ => char::from(rng.random_range(0x20..0x7f_u8)),
                })
                .collect(),
        );
    }
    for text in &texts {
        let escaped = serde_json::to_string(text).expect("a string serializes");
        let mut written = String::new();
        assert_eq!(push_json_string(&mut written, text, usize::MAX), Ok(()));
        assert_eq!(written, escaped, "{text:?}");
        // Under every bound it is written whole or refused, and what a refused text left
        // behind is at most one escape, of six bytes for one, past the bound.
        for limit in 0..=escaped.len() + 1 {
            let mut written = String::new();
            let outcome = push_json_string(&mut written, text, limit);
            if limit >= escaped.len() {
                assert_eq!((outcome, written.as_str()), (Ok(()), escaped.as_str()));
            } else {
                assert_eq!(outcome, Err(RenderError::TooLarge), "{text:?} in {limit}");
                assert!(written.len() <= limit + 5, "{text:?} in {limit}: {written}");
                assert!(escaped.starts_with(&written), "{text:?} in {limit}");
            }
        }
    }
}

/// A text is refused before it is written past the bound, not once it is held. A text of
/// control characters is six times as long escaped, and a frame names up to four texts,
/// each of which an export can make as long as its body: checked only once a frame is
/// written, a body of some megabytes is gigabytes of text before it is refused.
#[test]
fn a_text_is_refused_before_it_is_written_past_the_bound() {
    // A plain text that is one byte too long with its quotes: none of it is written.
    let mut out = String::from("[");
    assert_eq!(
        push_json_string(&mut out, &"x".repeat(98), 100),
        Err(RenderError::TooLarge)
    );
    assert_eq!(out, "[");
    assert_eq!(push_json_string(&mut out, &"x".repeat(97), 100), Ok(()));
    assert_eq!(out.len(), 100);

    // 1,000 control characters are 6,002 bytes escaped and quoted. In 2,000 bytes the
    // writing stops at the 200th: its 1,200 bytes, the opening quote, the 800 characters
    // left and the closing quote are 2,002. After the 199th they were 1,997.
    let controls = "\u{1}".repeat(1_000);
    let mut out = String::new();
    assert_eq!(push_json_string(&mut out, &controls, 6_002), Ok(()));
    assert_eq!(out.len(), 6_002);
    let mut out = String::new();
    assert_eq!(
        push_json_string(&mut out, &controls, 2_000),
        Err(RenderError::TooLarge)
    );
    assert_eq!(out.len(), 1 + 200 * 6);

    // The same text as a function's name and file, and as its mapping's file: a frame of
    // more than 18,000 bytes. Its location has no attributes, `{}`, which leaves 2,000 of
    // 2,002 bytes. The name starts after the 12 bytes of `{"function":`, and stops at its
    // 198th character: 13 + 198 * 6 + 802 + 1 is 2,004, and after the 197th it was 1,999.
    let long_texts = ProfilesDictionary {
        string_table: vec![String::new(), controls],
        function_table: vec![
            Function::default(),
            Function {
                name_strindex: 1,
                filename_strindex: 1,
                ..Default::default()
            },
        ],
        mapping_table: vec![
            Mapping::default(),
            Mapping {
                filename_strindex: 1,
                ..Default::default()
            },
        ],
        location_table: vec![
            Location::default(),
            Location {
                mapping_index: 1,
                lines: vec![Line {
                    function_index: 1,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ],
        stack_table: vec![
            Stack::default(),
            Stack {
                location_indices: vec![1],
            },
        ],
        attribute_table: vec![KeyValueAndUnit::default()],
        link_table: vec![Link::default()],
    };
    let resolver = Dictionary::new(Some(&long_texts)).expect("a dictionary");
    let mut rendered = Rendered::new(resolver, 2_002);
    let (mut frames, mut json) = (Vec::new(), String::new());
    assert_eq!(
        rendered.write_frames(1, &mut frames, &mut json),
        Err(RenderError::TooLarge)
    );
    assert_eq!(json.len(), 13 + 198 * 6);
    // With room for the whole frame it is written: three texts of 6,002 bytes, and the
    // 41 bytes of `{"function":,"file":,"mapping":{"file":}}`. One byte less is refused.
    let frame = 3 * 6_002 + r#"{"function":,"file":,"mapping":{"file":}}"#.len();
    assert_eq!(frame, 18_047);
    let mut rendered = Rendered::new(resolver, 2 + frame);
    let (mut frames, mut json) = (Vec::new(), String::new());
    assert_eq!(rendered.write_frames(1, &mut frames, &mut json), Ok(()));
    assert_eq!(json.len(), frame);
    let mut rendered = Rendered::new(resolver, 2 + frame - 1);
    let (mut frames, mut json) = (Vec::new(), String::new());
    assert_eq!(
        rendered.write_frames(1, &mut frames, &mut json),
        Err(RenderError::TooLarge)
    );

    // A frame's attributes are a copy of a text every frame of its location holds, and
    // its mapping's of one every location in the mapping holds: neither is copied past
    // the bound. Location 1 of the fixture renders 79 bytes of attributes first (the
    // values `"go"` and `"9f3c"`, and the two lists that hold them), and then its frame.
    let fixture = dictionary();
    let resolver = Dictionary::new(Some(&fixture)).expect("a dictionary");
    let attributes = r#""go""#.len()
        + r#"{"profile.frame.type":"go"}"#.len()
        + r#""9f3c""#.len()
        + r#"{"process.executable.build_id.gnu":"9f3c"}"#.len();
    assert_eq!(attributes, 79);
    for (before_the_copy, copy) in [
        (
            r#"{"function":"runtime.mallocgc","file":"malloc.go","line":1029,"address":"0x41a2f0","attributes":"#,
            r#"{"profile.frame.type":"go"}"#,
        ),
        (
            r#"{"function":"runtime.mallocgc","file":"malloc.go","line":1029,"address":"0x41a2f0","attributes":{"profile.frame.type":"go"},"mapping":{"file":"/usr/bin/checkout","attributes":"#,
            r#"{"process.executable.build_id.gnu":"9f3c"}"#,
        ),
    ] {
        assert!(MALLOC_FRAME.starts_with(&format!("{before_the_copy}{copy}")));
        // One byte short of the copy.
        let bound = attributes + before_the_copy.len() + copy.len() - 1;
        let mut rendered = Rendered::new(resolver, bound);
        let (mut frames, mut json) = (Vec::new(), String::new());
        assert_eq!(
            rendered.write_frames(1, &mut frames, &mut json),
            Err(RenderError::TooLarge)
        );
        assert_eq!(json, before_the_copy);
    }

    // Bytes are four characters for every three, in the 12 of `{"bytes":""}`: 3,000 bytes
    // are 4,012, and nothing is written of a value that does not fit.
    let bytes = AnyValue {
        value: Some(any_value::Value::BytesValue(vec![0xff; 3_000])),
    };
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&bytes),
            4_012
        ),
        Ok(())
    );
    assert_eq!(out.len(), 4_012);
    let mut out = String::new();
    assert_eq!(
        write_value(
            &mut out,
            &resolver,
            &mut LongKeys::default(),
            Some(&bytes),
            4_011
        ),
        Err(RenderError::TooLarge)
    );
    assert_eq!(out, "");
}

/// A list of attributes is found by its contents, which costs its length, so a location
/// finds its own list and its mapping's once: not once for each of its lines, and a
/// mapping's not once for each location in it. An export of a few megabytes otherwise
/// asks for the hashing of terabytes.
///
/// What is under test is a cost, so the test counts it: the bytes a conversion gives its
/// hashers. Each list is read once to be found, four bytes an entry, with 4,096 lines or
/// 2,000 locations as with one.
#[test]
fn a_list_of_attributes_is_found_once_for_a_location_and_once_for_a_mapping() {
    const LONG_LIST: usize = 200_000;
    // Location 1 lists `lines` lines and a long list of attributes; `locations` more
    // locations are in mapping 1, which has a long list of its own. Each list names one
    // attribute again and again, so it is long and its text is short.
    let export = |lines: usize, locations: usize| {
        let line = Line {
            function_index: 1,
            ..Default::default()
        };
        let mut location_table = vec![
            Location::default(),
            Location {
                mapping_index: 1,
                lines: vec![line; lines],
                attribute_indices: vec![1; LONG_LIST],
                ..Default::default()
            },
        ];
        location_table.extend((0x1000_u64..).take(locations).map(|address| Location {
            mapping_index: 1,
            address,
            ..Default::default()
        }));
        let mut stack_table = vec![
            Stack::default(),
            Stack {
                location_indices: vec![1],
            },
        ];
        // The other locations, 1,000 to a stack.
        let others: Vec<i32> = (2..).take(locations).collect();
        stack_table.extend(others.chunks(1_000).map(|chunk| Stack {
            location_indices: chunk.to_vec(),
        }));
        let samples = (1..stack_table.len())
            .map(|stack| sample(i32::try_from(stack).expect("a small table"), &[1], &[]))
            .collect();
        let dictionary = ProfilesDictionary {
            string_table: ["", "main", "a", "b"].map(str::to_string).to_vec(),
            function_table: vec![
                Function::default(),
                Function {
                    name_strindex: 1,
                    ..Default::default()
                },
            ],
            mapping_table: vec![
                Mapping::default(),
                Mapping {
                    memory_start: 0x1000,
                    // Another list than the location's: one entry longer, of another
                    // attribute.
                    attribute_indices: vec![2; LONG_LIST + 1],
                    ..Default::default()
                },
            ],
            location_table,
            stack_table,
            attribute_table: vec![
                KeyValueAndUnit::default(),
                KeyValueAndUnit {
                    key_strindex: 2,
                    value: value(any_value::Value::IntValue(1)),
                    unit_strindex: 0,
                },
                KeyValueAndUnit {
                    key_strindex: 3,
                    value: value(any_value::Value::IntValue(2)),
                    unit_strindex: 0,
                },
            ],
            link_table: vec![Link::default()],
        };
        // A profile that names nothing but its stacks.
        let profile = Profile {
            samples,
            time_unix_nano: 1_700_000_000_000_000_000,
            ..Profile::default()
        };
        request_with(dictionary, vec![profile])
    };
    // The location's list and the mapping's: every other list is empty.
    let entries = LONG_LIST + (LONG_LIST + 1);
    for (lines, locations, rows) in [(1, 0, 1), (MAX_STACK_FRAMES, 0, 1), (1, 2_000, 3)] {
        work::take_bytes_hashed();
        work::take_bytes_compared();
        let batches =
            export_to_batches(&export(lines, locations), RECEIVED, &LIMITS).expect("stored");
        assert_eq!((batches.rows, batches.rejected), (rows, 0));
        let hashed = work::take_bytes_hashed();
        // A list found once is compared with no other: the lists found again, those of
        // the other locations, are empty.
        assert_eq!(
            work::take_bytes_compared(),
            0,
            "{lines} lines and {locations} locations"
        );
        // A list found once is hashed once: four bytes an entry.
        let found_once = 4 * entries;
        // What else is hashed is small for each thing the export names: an entry's
        // attribute is found by its index and its key of one byte is placed, in well
        // under 64 bytes, and a line, a location or a row is found by a few indices and
        // addresses, in well under 256.
        let at_most = found_once + 64 * entries + 256 * (lines + locations + rows);
        // A list found once more for each line is 3 GB more, and for each location
        // 1.6 GB: the bound is 30 MB.
        assert!(
            (found_once..=at_most).contains(&hashed),
            "{lines} lines and {locations} locations hashed {hashed} bytes, not {found_once} to {at_most}"
        );
    }
    // The lines are frames of the stack, each with the attributes of its location and of
    // its mapping, and the locations are stored with those of the mapping.
    let batch = single_batch(&export(3, 2));
    assert_eq!(
        strings(&batch, "stack"),
        vec![
            some(
                r#"[{"function":"main","inlined":true,"attributes":{"a":1},"mapping":{"memory_start":"0x1000","attributes":{"b":2}}},{"function":"main","inlined":true,"attributes":{"a":1},"mapping":{"memory_start":"0x1000","attributes":{"b":2}}},{"function":"main","attributes":{"a":1},"mapping":{"memory_start":"0x1000","attributes":{"b":2}}}]"#
            ),
            some(
                r#"[{"address":"0x1000","mapping":{"memory_start":"0x1000","attributes":{"b":2}}},{"address":"0x1001","mapping":{"memory_start":"0x1000","attributes":{"b":2}}}]"#
            ),
        ]
    );
}

/// An attribute with the key at string `key` and the integer `number`.
fn numbered(key: i32, number: i64) -> KeyValueAndUnit {
    KeyValueAndUnit {
        key_strindex: key,
        value: value(any_value::Value::IntValue(number)),
        unit_strindex: 0,
    }
}

/// Two keys with the same text are one key, wherever each is held: at one string of the
/// string table that two attributes name, at two strings of it, or in the attribute
/// itself. A key of more than 64 bytes is found by where it is held, and a shorter one by
/// its text, and each gives the same attributes.
#[test]
fn keys_with_the_same_text_are_one_key_wherever_they_are_held() {
    let long = "k".repeat(65);
    let short = "k".repeat(64);
    // As long as `long`, and after it in order: it differs in its last byte.
    let other = format!("{short}l");
    let dictionary = || ProfilesDictionary {
        string_table: [
            "",
            long.as_str(),
            long.as_str(),
            short.as_str(),
            short.as_str(),
            other.as_str(),
            "list",
        ]
        .map(str::to_string)
        .to_vec(),
        attribute_table: vec![
            KeyValueAndUnit::default(),
            numbered(1, 1),
            numbered(2, 2),
            numbered(3, 3),
            numbered(4, 4),
            numbered(5, 5),
            // A list whose first key is held in the list, and whose second is string 1.
            KeyValueAndUnit {
                key_strindex: 6,
                value: value(any_value::Value::KvlistValue(KeyValueList {
                    values: vec![
                        inline(&long, value(any_value::Value::IntValue(1))),
                        KeyValue {
                            key: String::new(),
                            value: value(any_value::Value::IntValue(2)),
                            key_strindex: 1,
                        },
                        inline("b", value(any_value::Value::IntValue(3))),
                        inline("b", value(any_value::Value::IntValue(4))),
                    ],
                })),
                unit_strindex: 0,
            },
            // The same key twice, at string 1.
            numbered(1, 7),
        ],
        function_table: vec![Function::default()],
        mapping_table: vec![Mapping::default()],
        location_table: vec![Location::default()],
        stack_table: vec![Stack::default()],
        link_table: vec![Link::default()],
    };
    for (indices, attributes) in [
        // Strings 1 and 2 hold one text: the later attribute gives the value.
        (vec![1, 2], format!(r#"{{"{long}":2}}"#)),
        (vec![2, 1], format!(r#"{{"{long}":1}}"#)),
        // Attributes 1 and 7 name string 1.
        (vec![7, 1], format!(r#"{{"{long}":1}}"#)),
        (vec![1, 7, 2, 7], format!(r#"{{"{long}":7}}"#)),
        // The same of keys of 64 bytes, at strings 3 and 4.
        (vec![3, 4], format!(r#"{{"{short}":4}}"#)),
        (vec![4, 3, 4, 3], format!(r#"{{"{short}":3}}"#)),
        // A key is before a longer key it starts, and `k` is before `l`.
        (
            vec![5, 1, 3, 5, 2],
            format!(r#"{{"{short}":3,"{long}":2,"{other}":5}}"#),
        ),
        // In a list that is a value, too; `b` is before `k`.
        (vec![6], format!(r#"{{"list":{{"b":4,"{long}":2}}}}"#)),
    ] {
        // A profile that names no string of its own.
        let profile = Profile {
            samples: vec![Sample {
                attribute_indices: indices.clone(),
                ..sample(0, &[1], &[])
            }],
            time_unix_nano: 1_700_000_000_000_000_000,
            ..Profile::default()
        };
        let batch = single_batch(&request_with(dictionary(), vec![profile]));
        assert_eq!(
            strings(&batch, "attributes"),
            vec![some(&attributes)],
            "{indices:?}"
        );
    }
}

/// A list names an attribute as often as it likes, and many attributes name one string as
/// their key, so a few bytes repeat a key of any length. The key's text is hashed once
/// for each place that holds it: a list of 2,000 entries that name two strings of 4 MiB
/// hashes 8 MiB, and not 8 GiB.
///
/// What is under test is a cost, so the test counts it: the bytes a conversion gives its
/// hashers.
#[test]
fn a_long_key_is_read_once_however_often_it_is_named() {
    const ENTRIES: usize = 2_000;
    // Strings 1 and 2 hold the same text, and attributes 1 and 2 are named in turn.
    let export = |key: &str| {
        let dictionary = ProfilesDictionary {
            string_table: ["", key, key].map(str::to_string).to_vec(),
            attribute_table: vec![KeyValueAndUnit::default(), numbered(1, 1), numbered(2, 2)],
            function_table: vec![Function::default()],
            mapping_table: vec![Mapping::default()],
            location_table: vec![Location::default()],
            stack_table: vec![Stack::default()],
            link_table: vec![Link::default()],
        };
        let profile = Profile {
            samples: vec![Sample {
                attribute_indices: [1, 2].repeat(ENTRIES / 2),
                ..sample(0, &[1], &[])
            }],
            time_unix_nano: 1_700_000_000_000_000_000,
            ..Profile::default()
        };
        request_with(dictionary, vec![profile])
    };
    // The bytes a conversion of `request` gives its hashers, and the bytes of long texts
    // it compares.
    let read = |request: &ExportProfilesServiceRequest, attributes: &str| {
        work::take_bytes_hashed();
        work::take_bytes_compared();
        let batches = export_to_batches(request, RECEIVED, &LIMITS).expect("stored");
        assert_eq!((batches.rows, batches.rejected), (1, 0));
        let batch = batches.batches.first().expect("one batch");
        assert_eq!(strings(batch, "attributes"), vec![some(attributes)]);
        (work::take_bytes_hashed(), work::take_bytes_compared())
    };
    // What each naming of a key hashes, apart from the text of a long key: its index in
    // the list, its attribute's index, and its key's own text when that is at most 64
    // bytes, or else where the key is held and the number of its text. Well under 256
    // bytes with a few for the row.
    let namings = 256 * (ENTRIES + 1);
    // A key of at most 64 bytes is its own text, hashed each time it is named.
    let (hashed, compared) = read(&export("k"), r#"{"k":2}"#);
    assert!(hashed <= namings, "{hashed}");
    assert_eq!(compared, 0);
    let short = "k".repeat(64);
    let (short_hashed, compared) = read(&export(&short), &format!(r#"{{"{short}":2}}"#));
    assert!(
        (ENTRIES * short.len()..=namings).contains(&short_hashed),
        "{short_hashed}"
    );
    assert_eq!(compared, 0);
    // A longer text is hashed once for each of the two strings that hold it, and compared
    // once, where the second string is found to hold the text of the first. A key of 65
    // bytes is the shortest of them: 2,000 namings hash less than those of the key one
    // byte shorter did, which hashed its 64 bytes each time.
    let least = "k".repeat(65);
    let (least_hashed, compared) = read(&export(&least), &format!(r#"{{"{least}":2}}"#));
    assert!(
        (2 * least.len()..short_hashed).contains(&least_hashed),
        "{least_hashed}, and {short_hashed} for the key of 64 bytes"
    );
    assert_eq!(compared, least.len());
    // One more reading of a key of 4 MiB is 4 MiB more, and the namings are under 1 MiB.
    let long = "k".repeat(4 << 20);
    let (long_hashed, compared) = read(&export(&long), &format!(r#"{{"{long}":2}}"#));
    assert!(
        (2 * long.len()..=2 * long.len() + namings).contains(&long_hashed),
        "{long_hashed}"
    );
    assert_eq!(compared, long.len());
}

/// A long list of attributes that is found first is not read again as more lists are
/// found: each list is hashed once, when it is looked up, however many lists the export
/// has. One sample has a list of 200,000 entries, and 10,000 more samples a list each.
#[test]
fn a_long_list_is_hashed_once_however_many_lists_are_found_after_it() {
    const LONG_LIST: usize = 200_000;
    const LISTS: usize = 10_000;
    // Attribute `n` has the key `a` and the value `n`.
    let mut attribute_table = vec![KeyValueAndUnit::default()];
    attribute_table.extend(
        (1..=LISTS).map(|number| numbered(1, i64::try_from(number).expect("a small table"))),
    );
    let dictionary = ProfilesDictionary {
        string_table: ["", "a"].map(str::to_string).to_vec(),
        attribute_table,
        function_table: vec![Function::default()],
        mapping_table: vec![Mapping::default()],
        location_table: vec![Location::default()],
        stack_table: vec![Stack::default()],
        link_table: vec![Link::default()],
    };
    // The long list first, and then a list of one attribute for each attribute.
    let mut samples = vec![Sample {
        attribute_indices: vec![1; LONG_LIST],
        ..sample(0, &[1], &[])
    }];
    samples.extend((1..=LISTS).map(|number| Sample {
        attribute_indices: vec![i32::try_from(number).expect("a small table")],
        ..sample(0, &[1], &[])
    }));
    let profile = Profile {
        samples,
        time_unix_nano: 1_700_000_000_000_000_000,
        ..Profile::default()
    };
    let request = request_with(dictionary, vec![profile]);
    work::take_bytes_hashed();
    work::take_bytes_compared();
    let batches = export_to_batches(&request, RECEIVED, &LIMITS).expect("stored");
    let hashed = work::take_bytes_hashed();
    assert_eq!((batches.rows, batches.rejected), (1 + LISTS, 0));
    // No two of the lists are the same, so none is compared with another.
    assert_eq!(work::take_bytes_compared(), 0);
    // Each list is hashed once to be found: four bytes an entry.
    let entries = LONG_LIST + LISTS;
    let found_once = 4 * entries;
    // What else is hashed: an entry's attribute is found by its index, and its key of
    // one byte is placed, in under 28 bytes, and a row is found by a few indices and
    // addresses, in well under 256. The long list read again each time the lists found
    // outgrow their map, 12 times for 10,000 lists, is 9.6 MB more: the bound is 9 MB.
    let at_most = found_once + 28 * entries + 256 * (1 + LISTS);
    assert!(
        (found_once..=at_most).contains(&hashed),
        "hashed {hashed} bytes, not {found_once} to {at_most}"
    );
    // Every sample has its own attribute's value, the first the value named last.
    let attributes: Vec<Option<String>> = batches
        .batches
        .iter()
        .flat_map(|batch| strings(batch, "attributes"))
        .collect();
    let expected: Vec<Option<String>> = std::iter::once(1)
        .chain(1..=LISTS)
        .map(|number| some(&format!(r#"{{"a":{number}}}"#)))
        .collect();
    assert_eq!(attributes, expected);
}

/// A list with many long keys hashes each place that holds one once, however many keys
/// there are: the keys already found are not hashed again as more are found, a key of
/// 4 MiB that is found first among them. Each of 1,000 keys of 65 bytes is held at two
/// strings and named four times, and keeps the value it was given last.
#[test]
fn many_long_keys_are_each_hashed_once_for_each_place_that_holds_them() {
    const KEYS: usize = 1_000;
    let texts: Vec<String> = (0..KEYS).map(|number| format!("{number:065}")).collect();
    // After every key of 65 bytes in order: it starts with a letter, and they with digits.
    let longest = "k".repeat(4 << 20);
    // Strings 1..=1,000 hold the texts, and strings 1,001..=2,000 hold them again. The
    // last string holds the longest key.
    let mut string_table = vec![String::new()];
    string_table.extend(texts.iter().cloned());
    string_table.extend(texts.iter().cloned());
    string_table.push(longest.clone());
    // Attribute `n` has the key at string `n` and the value `n`.
    let mut attribute_table = vec![KeyValueAndUnit::default()];
    attribute_table.extend((1..=2 * KEYS + 1).map(|number| {
        let number = i32::try_from(number).expect("a small table");
        numbered(number, i64::from(number))
    }));
    // The longest key first, so it is held while every other key is found.
    let all: Vec<i32> = std::iter::once(2 * KEYS + 1)
        .chain(1..=2 * KEYS)
        .map(|number| i32::try_from(number).expect("a small table"))
        .collect();
    let dictionary = ProfilesDictionary {
        string_table,
        attribute_table,
        function_table: vec![Function::default()],
        mapping_table: vec![Mapping::default()],
        location_table: vec![Location::default()],
        stack_table: vec![Stack::default()],
        link_table: vec![Link::default()],
    };
    let profile = Profile {
        samples: vec![Sample {
            // Every attribute, and then every attribute again.
            attribute_indices: [all.clone(), all].concat(),
            ..sample(0, &[1], &[])
        }],
        time_unix_nano: 1_700_000_000_000_000_000,
        ..Profile::default()
    };
    let request = request_with(dictionary, vec![profile]);
    work::take_bytes_hashed();
    work::take_bytes_compared();
    let batch = single_batch(&request);
    let hashed = work::take_bytes_hashed();
    // A text is compared once, where the second string that holds it is found: the 1,000
    // texts of 65 bytes, and not the longest key, which one string holds.
    assert_eq!(work::take_bytes_compared(), KEYS * 65);
    // Each place that holds a long key, once.
    let places = longest.len() + 2 * KEYS * 65;
    // What each of the 4,002 namings hashes apart from that, as more keys are found:
    // well under 256 bytes. One more reading of the longest key is 4 MiB more, and the
    // namings are 1 MiB.
    let at_most = places + 256 * (2 * (2 * KEYS + 1));
    assert!(
        (places..=at_most).contains(&hashed),
        "hashed {hashed} bytes, not {places} to {at_most}"
    );
    // The keys in order, each with the value of the attribute that named it last: the one
    // with its key at the second string that holds the text.
    let mut expected: Vec<String> = texts
        .iter()
        .enumerate()
        .map(|(number, text)| format!(r#""{text}":{}"#, KEYS + number + 1))
        .collect();
    expected.push(format!(r#""{longest}":{}"#, 2 * KEYS + 1));
    assert_eq!(
        strings(&batch, "attributes"),
        vec![some(&format!("{{{}}}", expected.join(",")))]
    );
}

/// A map keyed by something long, a text or a list, places a key by the hash it was
/// given and reads nothing of the key for it, and two keys are one key only when their
/// contents are the same, also when their hashes are.
#[test]
fn what_is_long_is_placed_by_its_hash_and_told_apart_by_its_contents() {
    /// Records what is written to it.
    #[derive(Default)]
    struct Written(Vec<u8>);
    impl Hasher for Written {
        fn write(&mut self, bytes: &[u8]) {
            self.0.extend_from_slice(bytes);
        }
        fn finish(&self) -> u64 {
            0
        }
    }
    let text = "k".repeat(1 << 20);
    let mut written = Written::default();
    Hashed {
        hash: 0x0102_0304_0506_0708,
        value: text.as_str(),
    }
    .hash(&mut written);
    assert_eq!(written.0, 0x0102_0304_0506_0708_u64.to_ne_bytes());
    // A list of indices is placed the same way.
    let list = vec![1_i32; 1 << 20];
    let mut written = Written::default();
    Hashed {
        hash: 9,
        value: list.as_slice(),
    }
    .hash(&mut written);
    assert_eq!(written.0, 9_u64.to_ne_bytes());

    let key = |hash, value: &'static str| Hashed { hash, value };
    work::take_bytes_compared();
    assert!(key(1, "a") == key(1, "a"));
    assert!(key(1, "a") != key(1, "b"), "one hash, two texts");
    // The contents were read for both: the hashes were the same.
    assert_eq!(work::take_bytes_compared(), 2);
    // With another hash, a key is another key, and its contents are not read.
    assert!(key(1, "a") != key(2, "a"));
    assert_eq!(work::take_bytes_compared(), 0);
    // What is made for a map has the hash that map's hasher gives the value.
    let hashing = Hashing::default();
    assert_eq!(Hashed::new(&hashing, "a").hash, hashing.hash_one("a"));
    assert!(Hashed::new(&hashing, "a") == Hashed::new(&hashing, "a"));
}

/// An attribute value keeps its JSON type; the values JSON has no form for are tagged, so
/// they are not read as strings; and a string or key written as a string-table reference is
/// written as its string.
#[test]
fn attribute_values_keep_their_type_and_references_are_written_as_their_strings() {
    use any_value::Value::{
        ArrayValue as Array, BoolValue, BytesValue, DoubleValue, IntValue, KvlistValue,
        StringValue, StringValueStrindex,
    };
    let any = |value| AnyValue { value: Some(value) };
    let reference = |text: &str| any(StringValueStrindex(strindex(text)));
    let mut dictionary = dictionary();
    let values = vec![
        ("cpu", any(StringValue("a \"q\"".to_string()))),
        ("nanoseconds", any(BoolValue(true))),
        ("main", any(IntValue(i64::MIN))),
        ("runtime.mallocgc", any(DoubleValue(1.5))),
        ("malloc.go", any(DoubleValue(2.0))),
        ("/usr/bin/checkout", any(DoubleValue(f64::NAN))),
        ("profile.frame.type", any(DoubleValue(f64::NEG_INFINITY))),
        ("go", any(BytesValue(vec![0, 255, 16]))),
        ("thread.name", AnyValue { value: None }),
        (
            "worker-1",
            any(Array(ArrayValue {
                values: vec![any(IntValue(1)), reference("go"), AnyValue { value: None }],
            })),
        ),
        (
            "9f3c",
            any(KvlistValue(KeyValueList {
                values: vec![
                    inline("z", Some(any(IntValue(1)))),
                    KeyValue {
                        key: String::new(),
                        value: Some(reference("web-1")),
                        key_strindex: strindex("cpu"),
                    },
                    inline("z", Some(any(IntValue(2)))),
                    inline("n", None),
                ],
            })),
        ),
    ];
    let mut indices = Vec::new();
    for (key, value) in values {
        dictionary.attribute_table.push(KeyValueAndUnit {
            key_strindex: strindex(key),
            value: Some(value),
            // Units are not stored.
            unit_strindex: strindex("nanoseconds"),
        });
        indices.push(i32::try_from(dictionary.attribute_table.len() - 1).expect("small"));
    }
    assert_eq!(
        attributes_of(dictionary, indices),
        concat!(
            r#"{"/usr/bin/checkout":{"double":"NaN"},"9f3c":{"cpu":"web-1","n":null,"z":2},"#,
            r#""cpu":"a \"q\"","go":{"bytes":"AP8Q"},"main":-9223372036854775808,"#,
            r#""malloc.go":2.0,"nanoseconds":true,"profile.frame.type":{"double":"-inf"},"#,
            r#""runtime.mallocgc":1.5,"thread.name":null,"worker-1":[1,"go",null]}"#
        )
    );
}

/// A row as the test reads it back, and as the second reading of an export expects it.
#[derive(Debug, Clone, PartialEq)]
struct ExpectedRow {
    timestamp: i64,
    value: i64,
    sample_type: Option<String>,
    sample_unit: Option<String>,
    function: Option<String>,
    stack: JsonValue,
    attributes: JsonValue,
    trace_id: Option<String>,
    span_id: Option<String>,
    profile_id: Option<String>,
    profile_timestamp: Option<i64>,
    profile_duration_ns: Option<i64>,
    period_type: Option<String>,
    period_unit: Option<String>,
    period: Option<i64>,
    profile_attributes: JsonValue,
    dropped_attributes_count: u32,
    original_payload_format: Option<String>,
    service_name: Option<String>,
    resource_attributes: JsonValue,
    resource_schema_url: Option<String>,
    scope_name: Option<String>,
    scope_version: Option<String>,
    scope_attributes: JsonValue,
    scope_schema_url: Option<String>,
}

/// The rows of `batches`, with each row's stack id and stack text.
fn read_rows(batches: &[RecordBatch]) -> (Vec<ExpectedRow>, Vec<(String, String)>) {
    let mut rows = Vec::new();
    let mut stacks = Vec::new();
    let parsed = |text: Option<String>| -> JsonValue {
        let text = text.expect("a JSON column is never NULL");
        serde_json::from_str(&text).unwrap_or_else(|error| panic!("{text}: {error}"))
    };
    for batch in batches {
        let text = |column: &str| strings(batch, column);
        let columns = (
            timestamps(batch, "timestamp"),
            i64s(batch, "value"),
            timestamps(batch, "profile_timestamp"),
            i64s(batch, "profile_duration_ns"),
            i64s(batch, "period"),
            u32s(batch, "dropped_attributes_count"),
        );
        let texts: Vec<Vec<Option<String>>> = [
            "sample_type",
            "sample_unit",
            "function",
            "stack",
            "attributes",
            "trace_id",
            "span_id",
            "profile_id",
            "period_type",
            "period_unit",
            "profile_attributes",
            "original_payload_format",
            "service_name",
            "resource_attributes",
            "resource_schema_url",
            "scope_name",
            "scope_version",
            "scope_attributes",
            "scope_schema_url",
        ]
        .iter()
        .map(|column| text(column))
        .collect();
        let stack_ids = text("stack_id");
        for row in 0..batch.num_rows() {
            let at = |column: usize| texts[column][row].clone();
            stacks.push((
                stack_ids[row].clone().expect("a stack id is never NULL"),
                at(3).expect("a stack is never NULL"),
            ));
            rows.push(ExpectedRow {
                timestamp: columns.0[row].expect("a timestamp is never NULL"),
                value: columns.1[row].expect("a value is never NULL"),
                sample_type: at(0),
                sample_unit: at(1),
                function: at(2),
                stack: parsed(at(3)),
                attributes: parsed(at(4)),
                trace_id: at(5),
                span_id: at(6),
                profile_id: at(7),
                profile_timestamp: columns.2[row],
                profile_duration_ns: columns.3[row],
                period_type: at(8),
                period_unit: at(9),
                period: columns.4[row],
                profile_attributes: parsed(at(10)),
                dropped_attributes_count: columns.5[row].expect("a count is never NULL"),
                original_payload_format: at(11),
                service_name: at(12),
                resource_attributes: parsed(at(13)),
                resource_schema_url: at(14),
                scope_name: at(15),
                scope_version: at(16),
                scope_attributes: parsed(at(17)),
                scope_schema_url: at(18),
            });
        }
    }
    (rows, stacks)
}

/// The second reading of an export: `None` wherever a reference names an entry the export
/// does not hold, which rejects the profile that follows it.
struct Reading<'a> {
    dictionary: &'a ProfilesDictionary,
}

/// The entry `index` names: `None` when the table does not hold it, `Some(None)` for index
/// 0 and for an entry that repeats the zero entry.
#[expect(
    clippy::option_option,
    reason = "the outer `None` is an entry the table does not hold, the inner one an entry that is not set"
)]
fn at<T: Default + PartialEq>(table: &[T], index: i32) -> Option<Option<&T>> {
    if index == 0 {
        return Some(None);
    }
    let entry = table.get(usize::try_from(index).ok()?)?;
    Some((*entry != T::default()).then_some(entry))
}

fn hex(bytes: &[u8]) -> Option<String> {
    (!bytes.iter().all(|byte| *byte == 0)).then(|| {
        bytes.iter().fold(String::new(), |mut digits, byte| {
            write!(digits, "{byte:02x}").expect("writing to a string");
            digits
        })
    })
}

fn optional(text: &str) -> Option<String> {
    (!text.is_empty()).then(|| text.to_string())
}

impl Reading<'_> {
    fn string(&self, index: i32) -> Option<&str> {
        Some(at(&self.dictionary.string_table, index)?.map_or("", String::as_str))
    }

    fn value(&self, value: Option<&AnyValue>) -> Option<JsonValue> {
        use base64::Engine;
        let Some(value) = value.and_then(|value| value.value.as_ref()) else {
            return Some(JsonValue::Null);
        };
        Some(match value {
            any_value::Value::StringValue(text) => json!(text),
            any_value::Value::StringValueStrindex(index) => json!(self.string(*index)?),
            any_value::Value::BoolValue(flag) => json!(flag),
            any_value::Value::IntValue(integer) => json!(integer),
            any_value::Value::DoubleValue(double) => json!(double),
            any_value::Value::BytesValue(bytes) => {
                json!({ "bytes": base64::engine::general_purpose::STANDARD.encode(bytes) })
            }
            any_value::Value::ArrayValue(array) => JsonValue::Array(
                array
                    .values
                    .iter()
                    .map(|value| self.value(Some(value)))
                    .collect::<Option<_>>()?,
            ),
            any_value::Value::KvlistValue(list) => {
                let mut object = Map::new();
                for entry in &list.values {
                    object.insert(
                        self.key(entry)?.to_string(),
                        self.value(entry.value.as_ref())?,
                    );
                }
                JsonValue::Object(object)
            }
        })
    }

    fn key<'k>(&'k self, entry: &'k KeyValue) -> Option<&'k str> {
        match (entry.key.is_empty(), entry.key_strindex) {
            (_, 0) => Some(&entry.key),
            (true, index) => self.string(index),
            (false, _) => None,
        }
    }

    /// The attributes `indices` name; a later one replaces an earlier one of its key.
    fn attributes(&self, indices: &[i32]) -> Option<JsonValue> {
        let mut object = Map::new();
        for index in indices {
            let Some(attribute) = at(&self.dictionary.attribute_table, *index)? else {
                continue;
            };
            let unit = self.string(attribute.unit_strindex)?;
            let key = self.string(attribute.key_strindex)?;
            let value = self.value(attribute.value.as_ref())?;
            // An entry with no key, unit or value names no attribute. A value with nothing
            // set is no value: it reads as JSON null.
            if key.is_empty() && unit.is_empty() && value.is_null() {
                continue;
            }
            object.insert(key.to_string(), value);
        }
        Some(JsonValue::Object(object))
    }

    fn keyed_attributes(&self, attributes: &[KeyValue]) -> Option<(JsonValue, Option<String>)> {
        let mut object = Map::new();
        let mut service_name = None;
        for attribute in attributes {
            let key = self.key(attribute)?;
            let value = self.value(attribute.value.as_ref())?;
            if key == "service.name" {
                let is_text = matches!(
                    attribute
                        .value
                        .as_ref()
                        .and_then(|value| value.value.as_ref()),
                    Some(
                        any_value::Value::StringValue(_) | any_value::Value::StringValueStrindex(_)
                    )
                );
                service_name = is_text
                    .then(|| value.as_str().map(str::to_string))
                    .flatten();
            }
            object.insert(key.to_string(), value);
        }
        Some((JsonValue::Object(object), service_name))
    }

    /// The frames of a stack, leaf first, and the leaf's function.
    fn stack(&self, index: i32) -> Option<(JsonValue, Option<String>)> {
        let mut frames = Vec::new();
        let mut function = None;
        let locations = at(&self.dictionary.stack_table, index)?
            .map_or(&[][..], |stack| stack.location_indices.as_slice());
        for location_index in locations {
            let location = at(&self.dictionary.location_table, *location_index)?;
            let mut shared = Map::new();
            if let Some(location) = location {
                if location.address != 0 {
                    shared.insert(
                        "address".to_string(),
                        json!(format!("{:#x}", location.address)),
                    );
                }
                let attributes = self.attributes(&location.attribute_indices)?;
                if attributes != json!({}) {
                    shared.insert("attributes".to_string(), attributes);
                }
                if let Some(mapping) = at(&self.dictionary.mapping_table, location.mapping_index)? {
                    let mut of_mapping = Map::new();
                    let file = self.string(mapping.filename_strindex)?;
                    if !file.is_empty() {
                        of_mapping.insert("file".to_string(), json!(file));
                    }
                    for (key, number) in [
                        ("memory_start", mapping.memory_start),
                        ("memory_limit", mapping.memory_limit),
                        ("file_offset", mapping.file_offset),
                    ] {
                        if number != 0 {
                            of_mapping.insert(key.to_string(), json!(format!("{number:#x}")));
                        }
                    }
                    let attributes = self.attributes(&mapping.attribute_indices)?;
                    if attributes != json!({}) {
                        of_mapping.insert("attributes".to_string(), attributes);
                    }
                    if !of_mapping.is_empty() {
                        shared.insert("mapping".to_string(), JsonValue::Object(of_mapping));
                    }
                }
            }
            let lines = location.map_or(&[][..], |location| location.lines.as_slice());
            let first_of_stack = frames.is_empty();
            if lines.is_empty() {
                frames.push(JsonValue::Object(shared));
                continue;
            }
            for (position, line) in lines.iter().enumerate() {
                let mut frame = shared.clone();
                if let Some(function_entry) =
                    at(&self.dictionary.function_table, line.function_index)?
                {
                    let name = self.string(function_entry.name_strindex)?;
                    let system_name = self.string(function_entry.system_name_strindex)?;
                    let file = self.string(function_entry.filename_strindex)?;
                    // The system's name for the function is stored when it is another name.
                    for (key, text) in [
                        ("function", name),
                        (
                            "system_name",
                            if system_name == name { "" } else { system_name },
                        ),
                        ("file", file),
                    ] {
                        if !text.is_empty() {
                            frame.insert(key.to_string(), json!(text));
                        }
                    }
                    if function_entry.start_line != 0 {
                        frame.insert("start_line".to_string(), json!(function_entry.start_line));
                    }
                }
                if line.line != 0 {
                    frame.insert("line".to_string(), json!(line.line));
                }
                if line.column != 0 {
                    frame.insert("column".to_string(), json!(line.column));
                }
                if position + 1 < lines.len() {
                    frame.insert("inlined".to_string(), json!(true));
                }
                if first_of_stack && position == 0 {
                    function = frame
                        .get("function")
                        .and_then(JsonValue::as_str)
                        .map(str::to_string);
                }
                frames.push(JsonValue::Object(frame));
            }
        }
        (frames.len() <= MAX_STACK_FRAMES).then_some((JsonValue::Array(frames), function))
    }

    /// The rows of one profile, or `None` when it is rejected.
    fn profile(
        &self,
        profile: &Profile,
        resource: &ResourceProfiles,
        scope: &ScopeProfiles,
    ) -> Option<Vec<ExpectedRow>> {
        let in_range = |unix_nano: u64| i64::try_from(unix_nano).ok();
        let (resource_attributes, service_name) = self.keyed_attributes(
            resource
                .resource
                .as_ref()
                .map_or(&[][..], |resource| resource.attributes.as_slice()),
        )?;
        let (scope_attributes, _) = self.keyed_attributes(
            scope
                .scope
                .as_ref()
                .map_or(&[][..], |scope| scope.attributes.as_slice()),
        )?;
        let value_type = |value_type: Option<&ValueType>| match value_type {
            Some(value_type) => Some((
                optional(self.string(value_type.type_strindex)?),
                optional(self.string(value_type.unit_strindex)?),
            )),
            None => Some((None, None)),
        };
        let (sample_type, sample_unit) = value_type(profile.sample_type.as_ref())?;
        let (period_type, period_unit) = value_type(profile.period_type.as_ref())?;
        let profile_attributes = self.attributes(&profile.attribute_indices)?;
        let profile_timestamp = match profile.time_unix_nano {
            0 => None,
            time => Some(in_range(time)?),
        };
        let profile_duration_ns = Some(in_range(profile.duration_nano)?);
        let mut rows = Vec::new();
        for sample in &profile.samples {
            let (values, times) = (&sample.values, &sample.timestamps_unix_nano);
            let observed: Vec<(Option<u64>, i64)> = match (values.len(), times.len()) {
                (0, 0) => return None,
                (_, 0) => values.iter().map(|value| (None, *value)).collect(),
                (0, _) => times.iter().map(|time| (Some(*time), 1)).collect(),
                (values_len, times_len) if values_len == times_len => times
                    .iter()
                    .zip(values)
                    .map(|(time, value)| (Some(*time), *value))
                    .collect(),
                _ => return None,
            };
            let (stack, function) = self.stack(sample.stack_index)?;
            let attributes = self.attributes(&sample.attribute_indices)?;
            let link = at(&self.dictionary.link_table, sample.link_index)?;
            for (time, value) in observed {
                let timestamp = match (time, profile_timestamp) {
                    (Some(time), _) => in_range(time)?,
                    (None, Some(started)) => started,
                    (None, None) => in_range(RECEIVED)?,
                };
                rows.push(ExpectedRow {
                    timestamp,
                    value,
                    sample_type: sample_type.clone(),
                    sample_unit: sample_unit.clone(),
                    function: function.clone(),
                    stack: stack.clone(),
                    attributes: attributes.clone(),
                    trace_id: link.and_then(|link| hex(&link.trace_id)),
                    span_id: link.and_then(|link| hex(&link.span_id)),
                    profile_id: hex(&profile.profile_id),
                    profile_timestamp,
                    profile_duration_ns,
                    period_type: period_type.clone(),
                    period_unit: period_unit.clone(),
                    period: (profile.period != 0).then_some(profile.period),
                    profile_attributes: profile_attributes.clone(),
                    dropped_attributes_count: profile.dropped_attributes_count,
                    original_payload_format: optional(&profile.original_payload_format),
                    service_name: service_name.clone(),
                    resource_attributes: resource_attributes.clone(),
                    resource_schema_url: optional(&resource.schema_url),
                    scope_name: scope.scope.as_ref().and_then(|scope| optional(&scope.name)),
                    scope_version: scope
                        .scope
                        .as_ref()
                        .and_then(|scope| optional(&scope.version)),
                    scope_attributes: scope_attributes.clone(),
                    scope_schema_url: optional(&scope.schema_url),
                });
            }
        }
        Some(rows)
    }
}

/// The rows the second reading expects of `request`, and how many profiles it rejects.
fn expected_rows(request: &ExportProfilesServiceRequest) -> (Vec<ExpectedRow>, usize) {
    let empty = ProfilesDictionary::default();
    let reading = Reading {
        dictionary: request.dictionary.as_ref().unwrap_or(&empty),
    };
    let mut rows = Vec::new();
    let mut rejected = 0;
    for resource in &request.resource_profiles {
        for scope in &resource.scope_profiles {
            for profile in &scope.profiles {
                match reading.profile(profile, resource, scope) {
                    Some(of_profile) => rows.extend(of_profile),
                    None => rejected += 1,
                }
            }
        }
    }
    (rows, rejected)
}

const WORDS: [&str; 8] = [
    "main",
    "runtime.mallocgc",
    "héllo \"q\" \\ \n",
    "/usr/bin/app",
    "cpu",
    "nanoseconds",
    "service.name",
    "thread.name",
];

/// An index into a table of `len` entries: usually one it holds, 0 often, and now and then
/// one it does not hold.
fn generated_index(rng: &mut StdRng, len: usize, dangling: u32) -> i32 {
    if rng.random_ratio(1, dangling) {
        return *[i32::try_from(len).expect("small"), -1, i32::MAX]
            .get(rng.random_range(0..3))
            .expect("one of three");
    }
    if len == 0 || rng.random_ratio(1, 5) {
        return 0;
    }
    i32::try_from(rng.random_range(0..len)).expect("small")
}

fn generated_any_value(rng: &mut StdRng, strings: usize, dangling: u32, depth: u32) -> AnyValue {
    use any_value::Value::{
        ArrayValue as Array, BoolValue, BytesValue, DoubleValue, IntValue, KvlistValue,
        StringValue, StringValueStrindex,
    };
    let kinds = if depth == 0 { 7 } else { 9 };
    let value = match rng.random_range(0..kinds) {
        0 => return AnyValue { value: None },
        1 => StringValue(WORDS[rng.random_range(0..WORDS.len())].to_string()),
        2 => BoolValue(rng.random()),
        3 => IntValue(rng.random_range(-1000..1000)),
        4 => DoubleValue(f64::from(rng.random_range(-1000_i32..1000)) / 8.0),
        5 => BytesValue((0..rng.random_range(0..4)).map(|_| rng.random()).collect()),
        6 => StringValueStrindex(generated_index(rng, strings, dangling)),
        7 => Array(ArrayValue {
            values: (0..rng.random_range(0..3))
                .map(|_| generated_any_value(rng, strings, dangling, depth - 1))
                .collect(),
        }),
        _ => KvlistValue(KeyValueList {
            values: (0..rng.random_range(0..3))
                .map(|_| generated_key_value(rng, strings, dangling, depth - 1))
                .collect(),
        }),
    };
    AnyValue { value: Some(value) }
}

/// A key written inline or as a reference, and rarely as both, which is ambiguous.
fn generated_key_value(rng: &mut StdRng, strings: usize, dangling: u32, depth: u32) -> KeyValue {
    let inline = rng.random_ratio(1, 2);
    let both = rng.random_ratio(1, dangling);
    KeyValue {
        key: if inline || both {
            WORDS[rng.random_range(0..WORDS.len())].to_string()
        } else {
            String::new()
        },
        value: rng
            .random_ratio(3, 4)
            .then(|| generated_any_value(rng, strings, dangling, depth)),
        key_strindex: if !inline || both {
            // Not 0 when both are set: an index of 0 is "not set".
            generated_index(rng, strings, dangling).max(i32::from(both))
        } else {
            0
        },
    }
}

/// A dictionary whose references mostly resolve: one in `dangling` names an entry its table
/// does not hold.
fn generated_dictionary(rng: &mut StdRng, dangling: u32) -> ProfilesDictionary {
    let mut string_table = vec![String::new()];
    string_table.extend(
        (0..rng.random_range(1..12)).map(|_| WORDS[rng.random_range(0..WORDS.len())].to_string()),
    );
    let strings = string_table.len();
    let attributes = rng.random_range(1..6);
    let functions = rng.random_range(1..6);
    let mappings = rng.random_range(1..4);
    let locations = rng.random_range(1..8);
    let indices = |rng: &mut StdRng, len: usize| -> Vec<i32> {
        (0..rng.random_range(0..3))
            .map(|_| generated_index(rng, len, dangling))
            .collect()
    };
    let mut attribute_table = vec![KeyValueAndUnit::default()];
    attribute_table.extend((1..attributes).map(|_| {
        KeyValueAndUnit {
            key_strindex: generated_index(rng, strings, dangling),
            value: rng
                .random_ratio(4, 5)
                .then(|| generated_any_value(rng, strings, dangling, 2)),
            unit_strindex: generated_index(rng, strings, dangling),
        }
    }));
    let mut function_table = vec![Function::default()];
    function_table.extend((1..functions).map(|_| Function {
        name_strindex: generated_index(rng, strings, dangling),
        system_name_strindex: generated_index(rng, strings, dangling),
        filename_strindex: generated_index(rng, strings, dangling),
        start_line: rng.random_range(0..3),
    }));
    let mut mapping_table = vec![Mapping::default()];
    mapping_table.extend((1..mappings).map(|_| Mapping {
        memory_start: rng.random_range(0..3) * 0x1000,
        memory_limit: rng.random_range(0..3) * 0x10_0000,
        file_offset: rng.random_range(0..2) * 0x40,
        filename_strindex: generated_index(rng, strings, dangling),
        attribute_indices: indices(rng, attributes),
    }));
    let mut location_table = vec![Location::default()];
    location_table.extend((1..locations).map(|_| {
        Location {
            mapping_index: generated_index(rng, mappings, dangling),
            address: if rng.random_ratio(1, 4) {
                0
            } else {
                rng.random()
            },
            lines: (0..rng.random_range(0..4))
                .map(|_| Line {
                    function_index: generated_index(rng, functions, dangling),
                    line: rng.random_range(0..5),
                    column: rng.random_range(0..2),
                })
                .collect(),
            attribute_indices: indices(rng, attributes),
        }
    }));
    let mut stack_table = vec![Stack::default()];
    stack_table.extend((0..rng.random_range(1..8)).map(|_| {
        Stack {
            location_indices: (0..rng.random_range(0..6))
                .map(|_| generated_index(rng, locations, dangling))
                .collect(),
        }
    }));
    let mut link_table = vec![Link::default()];
    link_table.extend((0..rng.random_range(0..3)).map(|_| Link {
        trace_id: if rng.random_ratio(1, 4) {
            vec![0; 16]
        } else {
            (0..16).map(|_| rng.random()).collect()
        },
        span_id: (0..8).map(|_| rng.random()).collect(),
    }));
    ProfilesDictionary {
        mapping_table,
        location_table,
        function_table,
        link_table,
        string_table,
        attribute_table,
        stack_table,
    }
}

fn generated_profile(rng: &mut StdRng, dictionary: &ProfilesDictionary, dangling: u32) -> Profile {
    let strings = dictionary.string_table.len();
    let attributes = dictionary.attribute_table.len();
    let value_type = |rng: &mut StdRng| {
        rng.random_ratio(3, 4).then(|| ValueType {
            type_strindex: generated_index(rng, strings, dangling),
            unit_strindex: generated_index(rng, strings, dangling),
        })
    };
    // A time is rarely past what a timestamp holds, and a sample is rarely not observations.
    let time = |rng: &mut StdRng| match rng.random_range(0..dangling * 4) {
        0 => u64::MAX,
        1..=8 => 0,
        _ => rng.random_range(1..2_000_000_000_000_000_000_u64),
    };
    let samples = (0..rng.random_range(0..5))
        .map(|_| {
            let (values, times) = match rng.random_range(0..dangling * 3) {
                0 => (0, 0),
                1 => (2, 3),
                shape => match shape % 3 {
                    0 => (rng.random_range(1..4), 0),
                    1 => (0, rng.random_range(1..4)),
                    _ => {
                        let both = rng.random_range(1..4);
                        (both, both)
                    }
                },
            };
            Sample {
                stack_index: generated_index(rng, dictionary.stack_table.len(), dangling),
                attribute_indices: (0..rng.random_range(0..3))
                    .map(|_| generated_index(rng, attributes, dangling))
                    .collect(),
                link_index: generated_index(rng, dictionary.link_table.len(), dangling),
                values: (0..values).map(|_| rng.random_range(-5..1000)).collect(),
                timestamps_unix_nano: (0..times).map(|_| time(rng)).collect(),
            }
        })
        .collect();
    Profile {
        sample_type: value_type(rng),
        samples,
        time_unix_nano: time(rng),
        duration_nano: if rng.random_ratio(1, dangling * 4) {
            u64::MAX
        } else {
            rng.random_range(0..3) * 1_000_000_000
        },
        period_type: value_type(rng),
        period: rng.random_range(0..3) * 10_000_000,
        profile_id: match rng.random_range(0..3) {
            0 => Vec::new(),
            1 => vec![0; 16],
            _ => (0..16).map(|_| rng.random()).collect(),
        },
        dropped_attributes_count: rng.random_range(0..3),
        original_payload_format: if rng.random() {
            "pprof".to_string()
        } else {
            String::new()
        },
        original_payload: Vec::new(),
        attribute_indices: (0..rng.random_range(0..3))
            .map(|_| generated_index(rng, attributes, dangling))
            .collect(),
    }
}

fn generated_request(rng: &mut StdRng, dangling: u32) -> ExportProfilesServiceRequest {
    let dictionary = generated_dictionary(rng, dangling);
    let strings = dictionary.string_table.len();
    let resource_profiles = (0..rng.random_range(1..3))
        .map(|_| ResourceProfiles {
            resource: rng.random_ratio(3, 4).then(|| Resource {
                attributes: (0..rng.random_range(0..3))
                    .map(|_| generated_key_value(rng, strings, dangling * 2, 1))
                    .collect(),
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_profiles: (0..rng.random_range(1..3))
                .map(|_| ScopeProfiles {
                    scope: rng.random_ratio(3, 4).then(|| InstrumentationScope {
                        name: if rng.random() {
                            "profiler".to_string()
                        } else {
                            String::new()
                        },
                        version: if rng.random() {
                            "1.0".to_string()
                        } else {
                            String::new()
                        },
                        attributes: (0..rng.random_range(0..2))
                            .map(|_| generated_key_value(rng, strings, dangling * 2, 1))
                            .collect(),
                        dropped_attributes_count: 0,
                    }),
                    profiles: (0..rng.random_range(1..4))
                        .map(|_| generated_profile(rng, &dictionary, dangling))
                        .collect(),
                    schema_url: if rng.random() {
                        "https://scope".to_string()
                    } else {
                        String::new()
                    },
                })
                .collect(),
            schema_url: if rng.random() {
                "https://resource".to_string()
            } else {
                String::new()
            },
        })
        .collect();
    ExportProfilesServiceRequest {
        resource_profiles,
        dictionary: Some(dictionary),
    }
}

/// Seeded exports, whose references sometimes name entries they do not hold: the stored
/// rows are those a second reading of the export gives, column by column, a rejected
/// profile stores no row, each stack id names one stack, and the values of the stored rows
/// add up to the totals of the stored profiles.
#[test]
fn seeded_exports_store_the_rows_a_second_reading_gives() {
    let seed: u64 = 0x0751_5eed;
    let mut rng = StdRng::seed_from_u64(seed);
    let (mut exports_with_rejections, mut rejected_profiles, mut stored_rows) = (0, 0, 0);
    let (mut inlined_frames, mut exports_with_no_rejection) = (0, 0);
    for export in 0..600 {
        // Every other export has no bad reference at all, so most of its profiles are stored.
        let dangling = if export % 2 == 0 { 40 } else { 100_000 };
        let request = generated_request(&mut rng, dangling);
        let (expected, expected_rejected) = expected_rows(&request);
        let Batches {
            batches,
            rows,
            rejected,
            first_rejection,
        } = export_to_batches(
            &request,
            RECEIVED,
            &Limits {
                batch_rows: 7,
                ..LIMITS
            },
        )
        .unwrap_or_else(|error| panic!("seed {seed:#x}, export {export}: {error}"));
        let (actual, stacks) = read_rows(&batches);
        assert_eq!(
            rejected, expected_rejected,
            "seed {seed:#x}, export {export}"
        );
        assert_eq!(first_rejection.is_some(), rejected > 0, "export {export}");
        assert_eq!(actual.len(), rows, "export {export}");
        assert_eq!(
            actual.len(),
            expected.len(),
            "seed {seed:#x}, export {export}"
        );
        for (row, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(
                actual, expected,
                "seed {seed:#x}, export {export}, row {row}"
            );
        }
        // One stack per id, and one id per stack.
        let mut stack_of: HashMap<&str, &str> = HashMap::new();
        let mut id_of: HashMap<&str, &str> = HashMap::new();
        for (id, stack) in &stacks {
            assert_eq!(
                *stack_of.entry(id).or_insert(stack),
                stack,
                "export {export}"
            );
            assert_eq!(*id_of.entry(stack).or_insert(id), id, "export {export}");
        }
        assert!(batches.iter().all(|batch| batch.num_rows() <= 7));
        exports_with_rejections += usize::from(rejected > 0);
        exports_with_no_rejection += usize::from(rejected == 0);
        rejected_profiles += rejected;
        stored_rows += rows;
        inlined_frames += expected
            .iter()
            .flat_map(|row| row.stack.as_array().into_iter().flatten())
            .filter(|frame| frame.get("inlined").is_some())
            .count();
    }
    // The run stored and rejected enough for both paths to have been compared many times.
    assert!(
        exports_with_rejections >= 100
            && exports_with_no_rejection >= 250
            && rejected_profiles >= 200
            && stored_rows >= 5_000
            && inlined_frames >= 2_000,
        "{exports_with_rejections} exports with rejections, {exports_with_no_rejection} without, {rejected_profiles} rejected profiles, {stored_rows} rows, {inlined_frames} inlined frames"
    );
}
