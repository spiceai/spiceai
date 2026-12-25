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

//! Expected values come from the OTLP specification's *JSON Protobuf Encoding* section, the
//! proto3 JSON mapping it builds on, the payloads of the `OpenTelemetry` Collector's own
//! profiles JSON tests, and, for field names, the JSON that `opentelemetry-proto` generates
//! from the `.proto` files.

use super::*;
use crate::tests::Rng;
use prost::Message as _;
use serde_json::{Value, json};
use std::fmt::Write as _;

fn decoded(body: &str) -> ExportProfilesServiceRequest {
    decode(body.as_bytes()).unwrap_or_else(|error| panic!("{body} must decode: {error}"))
}

fn refused(body: &str) -> String {
    match decode(body.as_bytes()) {
        Ok(request) => panic!("{body} must be refused, and decoded to {request:?}"),
        Err(error) => error.to_string(),
    }
}

fn text(value: &str) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::StringValue(value.to_string())),
    }
}

fn key_value(key: &str, value: AnyValue) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(value),
        key_strindex: 0,
    }
}

/// The zero entries of the Collector's profiles JSON tests (`zeroTablesJSON`).
const ZERO_TABLES: &str = r#""mappingTable":[{}],"locationTable":[{}],"functionTable":[{}],"linkTable":[{}],"stackTable":[{}]"#;

fn zero_tables() -> ProfilesDictionary {
    ProfilesDictionary {
        mapping_table: vec![Mapping::default()],
        location_table: vec![Location::default()],
        function_table: vec![Function::default()],
        link_table: vec![Link::default()],
        string_table: Vec::new(),
        attribute_table: Vec::new(),
        stack_table: vec![Stack::default()],
    }
}

/// One export as a sender writes it: 64-bit integers as strings, ids in hexadecimal, bytes
/// in base64, and no field that holds its default. Every field of every message is set, and
/// the expected messages name every field, so a field added to a message fails to compile
/// here until the JSON sets it.
#[test]
fn every_field_of_every_message_is_read() {
    let body = r#"{
      "resourceProfiles": [{
        "resource": {
          "attributes": [
            {"key": "service.name", "value": {"stringValue": "checkout"}},
            {"keyStrindex": 3, "value": {"stringValueStrindex": 4}}
          ],
          "droppedAttributesCount": 2,
          "entityRefs": [{"schemaUrl": "https://e", "type": "service", "idKeys": ["service.name"], "descriptionKeys": ["service.version"]}]
        },
        "scopeProfiles": [{
          "scope": {"name": "profiler", "version": "1.2", "attributes": [{"key": "mode", "value": {"boolValue": true}}], "droppedAttributesCount": 3},
          "profiles": [{
            "sampleType": {"typeStrindex": 1, "unitStrindex": 2},
            "samples": [{"stackIndex": 1, "attributeIndices": [1, 2], "linkIndex": 1, "values": ["9007199254740993", 5], "timestampsUnixNano": ["1700000000000000001", "1700000000000000002"]}],
            "timeUnixNano": "1700000000000000000",
            "durationNano": "10000000000",
            "periodType": {"typeStrindex": 1, "unitStrindex": 2},
            "period": "10000000",
            "profileId": "0102030405060708090a0b0c0d0e0f10",
            "droppedAttributesCount": 4,
            "originalPayloadFormat": "pprof",
            "originalPayload": "AAEC/w==",
            "attributeIndices": [3]
          }],
          "schemaUrl": "https://scope"
        }],
        "schemaUrl": "https://resource"
      }],
      "dictionary": {
        "mappingTable": [{}, {"memoryStart": "4194304", "memoryLimit": "18446744073709551615", "fileOffset": "4096", "filenameStrindex": 5, "attributeIndices": [1]}],
        "locationTable": [{}, {"mappingIndex": 1, "address": "4301552", "lines": [{"functionIndex": 1, "line": "1029", "column": "7"}], "attributeIndices": [2]}],
        "functionTable": [{}, {"nameStrindex": 6, "systemNameStrindex": 7, "filenameStrindex": 8, "startLine": "1000"}],
        "linkTable": [{}, {"traceId": "5B8EFFF798038103D269B633813FC60C", "spanId": "eee19b7ec3c1b174"}],
        "stringTable": ["", "cpu", "nanoseconds", "host.name", "web-1", "/usr/bin/checkout", "runtime.mallocgc", "_runtime.mallocgc", "malloc.go"],
        "attributeTable": [
          {},
          {"keyStrindex": 3, "value": {"intValue": "-7"}, "unitStrindex": 2},
          {"keyStrindex": 3, "value": {"arrayValue": {"values": [{"doubleValue": 1.5}, {"bytesValue": "/w=="}, {"kvlistValue": {"values": [{"key": "k", "value": {"stringValue": "v"}}]}}]}}},
          {"keyStrindex": 3, "value": {"boolValue": false}}
        ],
        "stackTable": [{}, {"locationIndices": [1, 0]}]
      }
    }"#;
    let value_type = ValueType {
        type_strindex: 1,
        unit_strindex: 2,
    };
    let expected = ExportProfilesServiceRequest {
        resource_profiles: vec![ResourceProfiles {
            resource: Some(Resource {
                attributes: vec![
                    key_value("service.name", text("checkout")),
                    KeyValue {
                        key: String::new(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValueStrindex(4)),
                        }),
                        key_strindex: 3,
                    },
                ],
                dropped_attributes_count: 2,
                entity_refs: vec![EntityRef {
                    schema_url: "https://e".to_string(),
                    r#type: "service".to_string(),
                    id_keys: vec!["service.name".to_string()],
                    description_keys: vec!["service.version".to_string()],
                }],
            }),
            scope_profiles: vec![ScopeProfiles {
                scope: Some(InstrumentationScope {
                    name: "profiler".to_string(),
                    version: "1.2".to_string(),
                    attributes: vec![key_value(
                        "mode",
                        AnyValue {
                            value: Some(any_value::Value::BoolValue(true)),
                        },
                    )],
                    dropped_attributes_count: 3,
                }),
                profiles: vec![Profile {
                    sample_type: Some(value_type),
                    samples: vec![Sample {
                        stack_index: 1,
                        attribute_indices: vec![1, 2],
                        link_index: 1,
                        // 2^53 + 1: a JSON reader that parses numbers as doubles cannot
                        // hold it, which is why senders write it as a string.
                        values: vec![9_007_199_254_740_993, 5],
                        timestamps_unix_nano: vec![
                            1_700_000_000_000_000_001,
                            1_700_000_000_000_000_002,
                        ],
                    }],
                    time_unix_nano: 1_700_000_000_000_000_000,
                    duration_nano: 10_000_000_000,
                    period_type: Some(value_type),
                    period: 10_000_000,
                    profile_id: (1..=16).collect(),
                    dropped_attributes_count: 4,
                    original_payload_format: "pprof".to_string(),
                    original_payload: vec![0, 1, 2, 255],
                    attribute_indices: vec![3],
                }],
                schema_url: "https://scope".to_string(),
            }],
            schema_url: "https://resource".to_string(),
        }],
        dictionary: Some(ProfilesDictionary {
            mapping_table: vec![
                Mapping::default(),
                Mapping {
                    memory_start: 4_194_304,
                    memory_limit: u64::MAX,
                    file_offset: 4096,
                    filename_strindex: 5,
                    attribute_indices: vec![1],
                },
            ],
            location_table: vec![
                Location::default(),
                Location {
                    mapping_index: 1,
                    address: 4_301_552,
                    lines: vec![Line {
                        function_index: 1,
                        line: 1029,
                        column: 7,
                    }],
                    attribute_indices: vec![2],
                },
            ],
            function_table: vec![
                Function::default(),
                Function {
                    name_strindex: 6,
                    system_name_strindex: 7,
                    filename_strindex: 8,
                    start_line: 1000,
                },
            ],
            link_table: vec![
                Link::default(),
                Link {
                    trace_id: vec![
                        0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33,
                        0x81, 0x3f, 0xc6, 0x0c,
                    ],
                    span_id: vec![0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74],
                },
            ],
            string_table: [
                "",
                "cpu",
                "nanoseconds",
                "host.name",
                "web-1",
                "/usr/bin/checkout",
                "runtime.mallocgc",
                "_runtime.mallocgc",
                "malloc.go",
            ]
            .map(str::to_string)
            .to_vec(),
            attribute_table: vec![
                KeyValueAndUnit::default(),
                KeyValueAndUnit {
                    key_strindex: 3,
                    value: Some(AnyValue {
                        value: Some(any_value::Value::IntValue(-7)),
                    }),
                    unit_strindex: 2,
                },
                KeyValueAndUnit {
                    key_strindex: 3,
                    value: Some(AnyValue {
                        value: Some(any_value::Value::ArrayValue(ArrayValue {
                            values: vec![
                                AnyValue {
                                    value: Some(any_value::Value::DoubleValue(1.5)),
                                },
                                AnyValue {
                                    value: Some(any_value::Value::BytesValue(vec![255])),
                                },
                                AnyValue {
                                    value: Some(any_value::Value::KvlistValue(KeyValueList {
                                        values: vec![key_value("k", text("v"))],
                                    })),
                                },
                            ],
                        })),
                    }),
                    unit_strindex: 0,
                },
                KeyValueAndUnit {
                    key_strindex: 3,
                    value: Some(AnyValue {
                        value: Some(any_value::Value::BoolValue(false)),
                    }),
                    unit_strindex: 0,
                },
            ],
            stack_table: vec![
                Stack::default(),
                Stack {
                    location_indices: vec![1, 0],
                },
            ],
        }),
    };
    assert_eq!(decoded(body), expected);
}

/// The payloads of the Collector's `pdata/pprofile/json_test.go`: what the reference
/// implementation writes and reads.
#[test]
fn the_payloads_of_the_collector_tests_decode() {
    // An unknown field is ignored (OTLP: receivers MUST ignore fields with unknown names).
    let unknown = decoded(&format!(
        r#"{{"resourceProfiles":[],"dictionary":{{{ZERO_TABLES},"stringTable":[""],"attributeTable":[{{}}]}},"unexpected":"value"}}"#
    ));
    assert_eq!(
        unknown,
        ExportProfilesServiceRequest {
            resource_profiles: Vec::new(),
            dictionary: Some(ProfilesDictionary {
                string_table: vec![String::new()],
                attribute_table: vec![KeyValueAndUnit::default()],
                ..zero_tables()
            }),
        }
    );
    let nested_unknown = decoded(r#"{"resourceProfiles":[{"resource":{},"unexpected":"value"}]}"#);
    assert_eq!(
        nested_unknown.resource_profiles,
        vec![ResourceProfiles {
            resource: Some(Resource::default()),
            scope_profiles: Vec::new(),
            schema_url: String::new(),
        }]
    );

    // A sample that leaves out its values, and an attribute written with string-table
    // references.
    let merged = decoded(&format!(
        r#"{{"resourceProfiles":[{{"resource":{{"attributes":[{{"key":"service.name","value":{{"stringValue":"a"}}}}]}},"scopeProfiles":[{{"profiles":[{{"samples":[{{"attributeIndices":[1]}}]}}]}}]}}],
"dictionary":{{{ZERO_TABLES},"stringTable":["","k","value-a"],"attributeTable":[{{}},{{"keyStrindex":1,"value":{{"stringValueStrindex":2}}}}]}}}}"#
    ));
    assert_eq!(
        merged,
        ExportProfilesServiceRequest {
            resource_profiles: vec![ResourceProfiles {
                resource: Some(Resource {
                    attributes: vec![key_value("service.name", text("a"))],
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                scope_profiles: vec![ScopeProfiles {
                    scope: None,
                    profiles: vec![Profile {
                        samples: vec![Sample {
                            attribute_indices: vec![1],
                            ..Sample::default()
                        }],
                        ..Profile::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
            dictionary: Some(ProfilesDictionary {
                string_table: ["", "k", "value-a"].map(str::to_string).to_vec(),
                attribute_table: vec![
                    KeyValueAndUnit::default(),
                    KeyValueAndUnit {
                        key_strindex: 1,
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValueStrindex(2)),
                        }),
                        unit_strindex: 0,
                    },
                ],
                ..zero_tables()
            }),
        }
    );

    // A string-table reference inside an array value.
    let nested = decoded(&format!(
        r#"{{"resourceProfiles":[{{"scopeProfiles":[{{"profiles":[{{"attributeIndices":[1]}}]}}]}}],
"dictionary":{{{ZERO_TABLES},"stringTable":["","probe"],"attributeTable":[{{}},{{"keyStrindex":1,"value":{{"arrayValue":{{"values":[{{"stringValueStrindex":1}}]}}}}}}]}}}}"#
    ));
    let attribute_table = nested.dictionary.expect("a dictionary").attribute_table;
    assert_eq!(
        attribute_table.get(1),
        Some(&KeyValueAndUnit {
            key_strindex: 1,
            value: Some(AnyValue {
                value: Some(any_value::Value::ArrayValue(ArrayValue {
                    values: vec![AnyValue {
                        value: Some(any_value::Value::StringValueStrindex(1)),
                    }],
                })),
            }),
            unit_strindex: 0,
        })
    );
}

fn sample_of(body: &str) -> Sample {
    let request = decoded(&format!(
        r#"{{"resourceProfiles":[{{"scopeProfiles":[{{"profiles":[{{"samples":[{body}]}}]}}]}}]}}"#
    ));
    request
        .resource_profiles
        .into_iter()
        .flat_map(|resource| resource.scope_profiles)
        .flat_map(|scope| scope.profiles)
        .flat_map(|profile| profile.samples)
        .next()
        .expect("one sample")
}

fn sample_error(body: &str) -> String {
    refused(&format!(
        r#"{{"resourceProfiles":[{{"scopeProfiles":[{{"profiles":[{{"samples":[{body}]}}]}}]}}]}}"#
    ))
}

/// proto3 JSON: an integer is a number or a decimal string, `null` is the field's default,
/// and a field is named in lowerCamelCase. The Collector also reads the `.proto` spelling.
#[test]
fn a_field_is_read_from_each_form_a_sender_may_write() {
    let expected = Sample {
        stack_index: 7,
        attribute_indices: vec![1, 2],
        link_index: 3,
        values: vec![-5, 6],
        timestamps_unix_nano: vec![u64::MAX, 8],
    };
    for body in [
        r#"{"stackIndex":7,"attributeIndices":[1,2],"linkIndex":3,"values":[-5,6],"timestampsUnixNano":[18446744073709551615,8]}"#,
        r#"{"stackIndex":"7","attributeIndices":["1","2"],"linkIndex":"3","values":["-5","6"],"timestampsUnixNano":["18446744073709551615","8"]}"#,
        r#"{"stack_index":7,"attribute_indices":[1,2],"link_index":3,"values":[-5,6],"timestamps_unix_nano":["18446744073709551615",8]}"#,
        // Whole numbers written with a fraction or an exponent.
        r#"{"stackIndex":7.0,"attributeIndices":[1e0,2],"linkIndex":0.3e1,"values":[-5.0,6],"timestampsUnixNano":["18446744073709551615",8.0]}"#,
    ] {
        assert_eq!(sample_of(body), expected, "{body}");
    }
    // Left out, or null: the default.
    for body in [
        "{}",
        r#"{"stackIndex":null,"attributeIndices":null,"linkIndex":null,"values":null,"timestampsUnixNano":null}"#,
        r#"{"stackIndex":0,"attributeIndices":[],"linkIndex":0,"values":[],"timestampsUnixNano":[]}"#,
    ] {
        assert_eq!(sample_of(body), Sample::default(), "{body}");
    }
    assert_eq!(
        decoded(r#"{"resourceProfiles":null,"dictionary":null}"#),
        ExportProfilesServiceRequest::default()
    );
    assert_eq!(decoded("{}"), ExportProfilesServiceRequest::default());
}

/// A number its field cannot hold, or that is not whole, is an error: never a value cut to
/// fit.
#[test]
fn a_number_a_field_cannot_hold_is_an_error() {
    for (body, expected) in [
        (r#"{"stackIndex":2147483648}"#, "2147483648 is not an int32"),
        (
            r#"{"stackIndex":-2147483649}"#,
            "-2147483649 is not an int32",
        ),
        (
            r#"{"stackIndex":"2147483648"}"#,
            "'2147483648' is not an int32",
        ),
        (r#"{"stackIndex":1.5}"#, "1.5 is not an int32"),
        (r#"{"stackIndex":"1.5"}"#, "'1.5' is not an int32"),
        (r#"{"stackIndex":"+1"}"#, "'+1' is not an int32"),
        (r#"{"stackIndex":""}"#, "'' is not an int32"),
        (r#"{"stackIndex":" 1"}"#, "' 1' is not an int32"),
        (r#"{"stackIndex":"0x10"}"#, "'0x10' is not an int32"),
        (
            r#"{"values":[9223372036854775808]}"#,
            "9223372036854775808 is not an int64",
        ),
        (
            r#"{"values":["9223372036854775808"]}"#,
            "'9223372036854775808' is not an int64",
        ),
        (r#"{"timestampsUnixNano":[-1]}"#, "-1 is not an uint64"),
        (r#"{"timestampsUnixNano":["-1"]}"#, "'-1' is not an uint64"),
        (
            r#"{"timestampsUnixNano":[18446744073709551616]}"#,
            "18446744073709551616 is not an uint64",
        ),
        (
            r#"{"timestampsUnixNano":[1.8446744073709551616e19]}"#,
            "1.8446744073709551616e19 is not an uint64",
        ),
        (r#"{"timestampsUnixNano":[-0.5]}"#, "-0.5 is not an uint64"),
        (r#"{"values":[1e-1]}"#, "1e-1 is not an int64"),
        (
            r#"{"values":[1.00000000000000000001]}"#,
            "1.00000000000000000001 is not an int64",
        ),
        (
            r#"{"values":[9007199254740993.5]}"#,
            "9007199254740993.5 is not an int64",
        ),
        (r#"{"values":[1e19]}"#, "1e19 is not an int64"),
        (r#"{"values":[1e99999]}"#, "1e99999 is not an int64"),
        (
            r#"{"values":[1e99999999999999999999]}"#,
            "1e99999999999999999999 is not an int64",
        ),
        (r#"{"stackIndex":"1e-1"}"#, "'1e-1' is not an int32"),
        (r#"{"stackIndex":"1."}"#, "'1.' is not an int32"),
        (r#"{"stackIndex":".5e1"}"#, "'.5e1' is not an int32"),
        (r#"{"stackIndex":"1e"}"#, "'1e' is not an int32"),
        (r#"{"stackIndex":"1e+"}"#, "'1e+' is not an int32"),
        (r#"{"stackIndex":"-"}"#, "'-' is not an int32"),
        (r#"{"stackIndex":"--1"}"#, "'--1' is not an int32"),
        (r#"{"stackIndex":"1 "}"#, "'1 ' is not an int32"),
        (r#"{"stackIndex":"1e2x"}"#, "'1e2x' is not an int32"),
        (r#"{"stackIndex":"0x1e2"}"#, "'0x1e2' is not an int32"),
        (r#"{"stackIndex":"1e10"}"#, "'1e10' is not an int32"),
        // Zeros before a digit are read in plain decimal digits only.
        (r#"{"stackIndex":"01e1"}"#, "'01e1' is not an int32"),
        (r#"{"stackIndex":"-01.0"}"#, "'-01.0' is not an int32"),
    ] {
        let error = sample_error(body);
        assert!(error.starts_with(expected), "{body}: {error}");
    }
    // An error repeats the start of a value, not megabytes of it.
    let digits = "9".repeat(1_000_000);
    let start = "9".repeat(64);
    for (body, expected) in [
        (
            format!(r#"{{"values":["{digits}"]}}"#),
            format!("'{start}…' is not an int64 at line 1 column "),
        ),
        (
            format!(r#"{{"values":[{digits}]}}"#),
            format!("{start}… is not an int64 at line 1 column "),
        ),
        (
            format!(r#"{{"values":[{digits}e0]}}"#),
            format!("{start}… is not an int64 at line 1 column "),
        ),
        (
            format!(r#"{{"values":[1],"timestampsUnixNano":[1],"stackIndex":"x{digits}"}}"#),
            format!("'x{}…' is not an int32 at line 1 column ", "9".repeat(63)),
        ),
    ] {
        let error = sample_error(&body);
        assert!(
            error.starts_with(&expected),
            "{}",
            error.chars().take(200).collect::<String>()
        );
        assert!(error.len() < expected.len() + 10, "{} bytes", error.len());
    }
    // A string holds a number as JSON writes one, read as the number is: from its digits.
    // Zero is zero with any exponent, and zeros that start a fraction are not digits of the
    // number, however many there are.
    assert_eq!(
        sample_of(&format!(
            concat!(
                r#"{{"stackIndex":"1e2","linkIndex":"-1.50e1","values":["2.0","9007199254740993e0","#,
                r#""-0","0e9223372036854775808",0e9223372036854775808,-0.0e-9223372036854775809,"#,
                r#"0.{zeros}1e40,"0.{zeros}1E+40","007"],"timestampsUnixNano":["1.8446744073709551615e19"]}}"#
            ),
            zeros = "0".repeat(39)
        )),
        Sample {
            stack_index: 100,
            link_index: -15,
            values: vec![2, 9_007_199_254_740_993, 0, 0, 0, 0, 1, 1, 7],
            timestamps_unix_nano: vec![u64::MAX],
            ..Sample::default()
        }
    );
    // The limits themselves are held.
    assert_eq!(
        sample_of(
            r#"{"stackIndex":2147483647,"linkIndex":-2147483648,"values":[9223372036854775807,"-9223372036854775808",9007199254740992.0]}"#
        ),
        Sample {
            stack_index: i32::MAX,
            link_index: i32::MIN,
            values: vec![i64::MAX, i64::MIN, 9_007_199_254_740_992],
            ..Sample::default()
        }
    );
    // A number written with a fraction or an exponent is read from its digits, not from the
    // double a JSON reader would round it to: 2^53 + 1 written with an exponent is
    // 2^53 + 1, where its nearest double is 2^53.
    assert_eq!(
        sample_of(concat!(
            r#"{"values":[9007199254740993e0,1e17,-9223372036854775808.0,922337203685477580.7e1,"#,
            r#"0.0000000000000000005e19,-0,0e99999,0.0,100,12300e-2,1.5E+1],"#,
            r#""timestampsUnixNano":[18446744073709551615.0,1.8446744073709551615e19,1844674407370955161.5E1]}"#
        )),
        Sample {
            values: vec![
                9_007_199_254_740_993,
                100_000_000_000_000_000,
                i64::MIN,
                i64::MAX,
                5,
                0,
                0,
                0,
                100,
                123,
                15,
            ],
            timestamps_unix_nano: vec![u64::MAX; 3],
            ..Sample::default()
        }
    );
}

/// A value of the wrong JSON type is an error that names what the field holds.
#[test]
fn a_value_of_the_wrong_type_is_an_error() {
    for (body, expected) in [
        (
            r#"{"stackIndex":true}"#,
            "invalid type: boolean `true`, expected an int32 as a number or a decimal string",
        ),
        (
            r#"{"stackIndex":[1]}"#,
            "invalid type: sequence, expected an int32 as a number or a decimal string",
        ),
        (
            r#"{"stackIndex":{}}"#,
            "invalid type: map, expected an int32 as a number or a decimal string",
        ),
        (
            r#"{"values":7}"#,
            "invalid type: integer `7`, expected a sequence",
        ),
        (
            r#"{"values":"7"}"#,
            "invalid type: string \"7\", expected a sequence",
        ),
        // An entry of an array is never null: proto3 JSON has no null entry.
        (
            r#"{"values":[null]}"#,
            "invalid type: null, expected an int64 as a number or a decimal string",
        ),
    ] {
        let error = sample_error(body);
        assert!(error.starts_with(expected), "{body}: {error}");
    }
    for (body, expected) in [
        (
            "[]",
            "invalid type: sequence, expected a JSON object for `ExportProfilesServiceRequest`",
        ),
        (
            "null",
            "invalid type: null, expected a JSON object for `ExportProfilesServiceRequest`",
        ),
        (
            "7",
            "invalid type: integer `7`, expected a JSON object for `ExportProfilesServiceRequest`",
        ),
        (
            r#"{"resourceProfiles":[null]}"#,
            "invalid type: null, expected a JSON object for `ResourceProfiles`",
        ),
        (
            r#"{"dictionary":[]}"#,
            "invalid type: sequence, expected a JSON object for `ProfilesDictionary`",
        ),
        (
            r#"{"dictionary":{"stringTable":[7]}}"#,
            "invalid type: integer `7`, expected a string",
        ),
        (
            r#"{"dictionary":{"stringTable":[null]}}"#,
            "invalid type: null, expected a string",
        ),
        (
            r#"{"dictionary":{"attributeTable":[{"value":{"boolValue":"true"}}]}}"#,
            "invalid type: string \"true\", expected a boolean",
        ),
        (
            r#"{"dictionary":{"attributeTable":[{"value":{"stringValue":7}}]}}"#,
            "invalid type: integer `7`, expected a string",
        ),
        (
            r#"{"dictionary":{"attributeTable":[{"value":[]}]}}"#,
            "invalid type: sequence, expected a JSON object for `AnyValue`",
        ),
        ("", "EOF while parsing a value"),
        ("{", "EOF while parsing an object"),
    ] {
        let error = refused(body);
        assert!(error.starts_with(expected), "{body}: {error}");
    }
}

/// A message is a JSON object. `serde`'s derived readers also take an array as the fields
/// in order, which would read `[5]` as a sample of stack 5.
#[test]
fn a_message_written_as_an_array_is_an_error() {
    let error = sample_error("[5]");
    assert!(
        error.starts_with("invalid type: sequence, expected a JSON object for `Sample`"),
        "{error}"
    );
    let error = refused(r#"{"dictionary":{"functionTable":[[1,2,3,4]]}}"#);
    assert!(
        error.starts_with("invalid type: sequence, expected a JSON object for `Function`"),
        "{error}"
    );
    let error = refused(r#"{"dictionary":{"attributeTable":[{"value":{"arrayValue":[]}}]}}"#);
    assert!(
        error.starts_with("invalid type: sequence, expected a JSON object for `ArrayValue`"),
        "{error}"
    );
}

/// A field given twice has no single value, under one spelling or under both.
#[test]
fn a_field_given_twice_is_an_error() {
    for (body, expected) in [
        (
            r#"{"stackIndex":1,"stackIndex":2}"#,
            "duplicate field `stackIndex`",
        ),
        (
            r#"{"stackIndex":1,"stack_index":1}"#,
            "duplicate field `stackIndex`",
        ),
        (r#"{"values":[1],"values":[1]}"#, "duplicate field `values`"),
    ] {
        let error = sample_error(body);
        assert!(error.starts_with(expected), "{body}: {error}");
    }
    let error = refused(r#"{"dictionary":{},"dictionary":{}}"#);
    assert!(error.starts_with("duplicate field `dictionary`"), "{error}");
}

fn attribute_value(body: &str) -> Option<AnyValue> {
    let request = decoded(&format!(
        r#"{{"dictionary":{{"attributeTable":[{{"value":{body}}}]}}}}"#
    ));
    request
        .dictionary
        .expect("a dictionary")
        .attribute_table
        .into_iter()
        .next()
        .expect("one attribute")
        .value
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "compared with a field of a message, which is an `Option`"
)]
fn value(value: any_value::Value) -> Option<AnyValue> {
    Some(AnyValue { value: Some(value) })
}

/// An attribute value is the member of its `oneof` the object sets. A member is set even
/// when it holds its default, `null` sets none, and two members are an error.
#[test]
fn an_attribute_value_is_the_one_field_it_sets() {
    use any_value::Value::{
        ArrayValue as Array, BoolValue, BytesValue, DoubleValue, IntValue, KvlistValue,
        StringValue, StringValueStrindex,
    };
    assert_eq!(attribute_value("null"), None);
    assert_eq!(attribute_value("{}"), Some(AnyValue { value: None }));
    assert_eq!(
        attribute_value(r#"{"stringValue":null,"intValue":null}"#),
        Some(AnyValue { value: None })
    );
    assert_eq!(
        attribute_value(r#"{"stringValue":""}"#),
        value(StringValue(String::new()))
    );
    assert_eq!(
        attribute_value(r#"{"boolValue":false}"#),
        value(BoolValue(false))
    );
    assert_eq!(attribute_value(r#"{"intValue":0}"#), value(IntValue(0)));
    assert_eq!(
        attribute_value(r#"{"intValue":"-42"}"#),
        value(IntValue(-42))
    );
    assert_eq!(
        attribute_value(r#"{"int_value":"-42"}"#),
        value(IntValue(-42))
    );
    assert_eq!(
        attribute_value(r#"{"doubleValue":0}"#),
        value(DoubleValue(0.0))
    );
    assert_eq!(
        attribute_value(r#"{"doubleValue":2.5}"#),
        value(DoubleValue(2.5))
    );
    assert_eq!(
        attribute_value(r#"{"doubleValue":"2.5"}"#),
        value(DoubleValue(2.5))
    );
    assert_eq!(
        attribute_value(r#"{"doubleValue":"1e3"}"#),
        value(DoubleValue(1000.0))
    );
    assert_eq!(
        attribute_value(r#"{"doubleValue":"Infinity"}"#),
        value(DoubleValue(f64::INFINITY))
    );
    assert_eq!(
        attribute_value(r#"{"doubleValue":"-Infinity"}"#),
        value(DoubleValue(f64::NEG_INFINITY))
    );
    match attribute_value(r#"{"doubleValue":"NaN"}"#) {
        Some(AnyValue {
            value: Some(DoubleValue(nan)),
        }) => assert!(nan.is_nan()),
        other => panic!("expected NaN, and decoded {other:?}"),
    }
    assert_eq!(
        attribute_value(r#"{"bytesValue":""}"#),
        value(BytesValue(Vec::new()))
    );
    assert_eq!(
        attribute_value(r#"{"stringValueStrindex":"3"}"#),
        value(StringValueStrindex(3))
    );
    assert_eq!(
        attribute_value(r#"{"arrayValue":{}}"#),
        value(Array(ArrayValue { values: Vec::new() }))
    );
    assert_eq!(
        attribute_value(r#"{"kvlistValue":{"values":[{"keyStrindex":2}]}}"#),
        value(KvlistValue(KeyValueList {
            values: vec![KeyValue {
                key: String::new(),
                value: None,
                key_strindex: 2,
            }],
        }))
    );

    for body in [
        r#"{"stringValue":"a","intValue":1}"#,
        r#"{"stringValue":"","stringValueStrindex":0}"#,
        r#"{"boolValue":false,"doubleValue":0}"#,
    ] {
        let error = refused(&format!(
            r#"{{"dictionary":{{"attributeTable":[{{"value":{body}}}]}}}}"#
        ));
        assert!(
            error.starts_with("an attribute value sets more than one of its fields"),
            "{body}: {error}"
        );
    }
    for body in [
        r#"{"doubleValue":"inf"}"#,
        r#"{"doubleValue":"nan"}"#,
        r#"{"doubleValue":"infinity"}"#,
        r#"{"doubleValue":""}"#,
        r#"{"doubleValue":"1.5x"}"#,
        r#"{"doubleValue":true}"#,
    ] {
        let error = refused(&format!(
            r#"{{"dictionary":{{"attributeTable":[{{"value":{body}}}]}}}}"#
        ));
        assert!(
            error.contains("expected a double as a number"),
            "{body}: {error}"
        );
    }
}

fn link_of(body: &str) -> Result<Link, String> {
    decode(format!(r#"{{"dictionary":{{"linkTable":[{body}]}}}}"#).as_bytes())
        .map(|request| {
            request
                .dictionary
                .expect("a dictionary")
                .link_table
                .into_iter()
                .next()
                .expect("one link")
        })
        .map_err(|error| error.to_string())
}

fn profile_of(body: &str) -> Result<Profile, String> {
    decode(
        format!(r#"{{"resourceProfiles":[{{"scopeProfiles":[{{"profiles":[{body}]}}]}}]}}"#)
            .as_bytes(),
    )
    .map(|request| {
        request
            .resource_profiles
            .into_iter()
            .flat_map(|resource| resource.scope_profiles)
            .flat_map(|scope| scope.profiles)
            .next()
            .expect("one profile")
    })
    .map_err(|error| error.to_string())
}

/// OTLP: `traceId` and `spanId` are case-insensitive hexadecimal in every message, and not
/// base64.
#[test]
fn span_ids_are_hexadecimal_in_either_case() {
    let expected = Link {
        trace_id: vec![
            0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f,
            0xc6, 0x0c,
        ],
        span_id: vec![0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74],
    };
    for body in [
        r#"{"traceId":"5B8EFFF798038103D269B633813FC60C","spanId":"EEE19B7EC3C1B174"}"#,
        r#"{"traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174"}"#,
        r#"{"trace_id":"5b8eFFf798038103d269B633813fc60c","span_id":"eeE19b7ec3c1b174"}"#,
    ] {
        assert_eq!(link_of(body), Ok(expected.clone()), "{body}");
    }
    assert_eq!(
        link_of(r#"{"traceId":"","spanId":null}"#),
        Ok(Link::default())
    );
    for body in [
        // An odd number of digits, a character that is no digit, base64, and bytes as an
        // array of numbers.
        r#"{"traceId":"5b8"}"#,
        r#"{"traceId":"5b8efff798038103d269b633813fc60g"}"#,
        r#"{"spanId":"7uGbfsPBsXQ="}"#,
        r#"{"spanId":[238,225]}"#,
        r#"{"spanId":7}"#,
    ] {
        let error = link_of(body).expect_err(body);
        assert!(
            error.contains("expected an id as a hexadecimal string"),
            "{body}: {error}"
        );
    }
}

/// proto3 JSON: bytes are base64, and a reader accepts the standard and the URL-safe
/// alphabet, with or without padding. The Collector writes a profile id as hexadecimal.
#[test]
fn bytes_are_base64_and_a_profile_id_is_hexadecimal_or_base64() {
    // 0xfb 0xff 0xfe is "+//+" in the standard alphabet and "-__-" in the URL-safe one.
    for body in [
        r#"{"originalPayload":"+//+"}"#,
        r#"{"originalPayload":"-__-"}"#,
        r#"{"original_payload":"+//+"}"#,
    ] {
        assert_eq!(
            profile_of(body).map(|profile| profile.original_payload),
            Ok(vec![0xfb, 0xff, 0xfe]),
            "{body}"
        );
    }
    // One byte, padded and not.
    for body in [
        r#"{"originalPayload":"/w=="}"#,
        r#"{"originalPayload":"/w"}"#,
    ] {
        assert_eq!(
            profile_of(body).map(|profile| profile.original_payload),
            Ok(vec![0xff]),
            "{body}"
        );
    }
    let id: Vec<u8> = (1..=16).collect();
    for body in [
        // The Collector's form, in either case, then base64 of the same 16 bytes.
        r#"{"profileId":"0102030405060708090a0b0c0d0e0f10"}"#,
        r#"{"profileId":"0102030405060708090A0B0C0D0E0F10"}"#,
        r#"{"profileId":"AQIDBAUGBwgJCgsMDQ4PEA=="}"#,
        r#"{"profileId":"AQIDBAUGBwgJCgsMDQ4PEA"}"#,
        r#"{"profile_id":"AQIDBAUGBwgJCgsMDQ4PEA=="}"#,
    ] {
        assert_eq!(
            profile_of(body).map(|profile| profile.profile_id),
            Ok(id.clone()),
            "{body}"
        );
    }
    assert_eq!(
        profile_of(r#"{"profileId":""}"#).map(|profile| profile.profile_id),
        Ok(Vec::new())
    );
    // Only a profile id is read as hexadecimal: 32 characters that are all hexadecimal
    // digits are base64 in every other field, where they are 24 bytes and not 16.
    let digits = "0".repeat(32);
    let as_base64: Vec<u8> = [0xd3, 0x4d, 0x34].repeat(8);
    assert_eq!(
        profile_of(&format!(
            r#"{{"originalPayload":"{digits}","profileId":"{digits}"}}"#
        ))
        .map(|profile| (profile.original_payload, profile.profile_id)),
        Ok((as_base64.clone(), vec![0; 16]))
    );
    assert_eq!(
        attribute_value(&format!(r#"{{"bytesValue":"{digits}"}}"#)),
        value(any_value::Value::BytesValue(as_base64))
    );
    for (body, expected) in [
        (
            r#"{"originalPayload":"*"}"#,
            "expected bytes as a base64 string",
        ),
        (
            r#"{"originalPayload":"+/-_"}"#,
            "expected bytes as a base64 string",
        ),
        (
            r#"{"originalPayload":[1,2]}"#,
            "expected bytes as a base64 string",
        ),
        (
            r#"{"profileId":"01 02"}"#,
            "expected a profile id as 32 hexadecimal digits or as a base64 string",
        ),
        (
            r#"{"profileId":[1,2]}"#,
            "expected a profile id as 32 hexadecimal digits or as a base64 string",
        ),
    ] {
        let error = profile_of(body).expect_err(body);
        assert!(error.contains(expected), "{body}: {error}");
    }
}

/// An error repeats the start of the value it refuses: a sender can write megabytes where
/// an id, bytes or a double belong, and the error is what the sender is answered with.
#[test]
fn an_error_repeats_only_the_start_of_a_value() {
    let long = "g".repeat(1_000_000);
    let start = "g".repeat(64);
    let errors = [
        (
            link_of(&format!(r#"{{"traceId":"{long}"}}"#)).expect_err("no id"),
            format!(
                "invalid value: string \"{start}…\", expected an id as a hexadecimal string at line 1 column "
            ),
        ),
        (
            profile_of(&format!(r#"{{"originalPayload":"!{long}"}}"#)).expect_err("no bytes"),
            format!(
                "invalid value: string \"!{}…\", expected bytes as a base64 string at line 1 column ",
                "g".repeat(63)
            ),
        ),
        (
            profile_of(&format!(r#"{{"profileId":"!{long}"}}"#)).expect_err("no profile id"),
            format!(
                "invalid value: string \"!{}…\", expected a profile id as 32 hexadecimal digits or as a base64 string at line 1 column ",
                "g".repeat(63)
            ),
        ),
        (
            refused(&format!(
                r#"{{"dictionary":{{"attributeTable":[{{"value":{{"doubleValue":"{long}"}}}}]}}}}"#
            )),
            format!(
                "invalid value: string \"{start}…\", expected a double as a number, or as a string holding a number, \"NaN\", \"Infinity\" or \"-Infinity\" at line 1 column "
            ),
        ),
    ];
    for (error, expected) in errors {
        assert!(
            error.starts_with(&expected),
            "{}",
            error.chars().take(300).collect::<String>()
        );
        assert!(error.len() < expected.len() + 10, "{} bytes", error.len());
    }
}

/// `serde_json` reads at most 128 nested values, so a value nested deeper is an error and
/// not a stack overflow.
#[test]
fn a_value_nested_past_what_json_reads_is_an_error() {
    let levels = 200;
    let body = format!(
        r#"{{"dictionary":{{"attributeTable":[{{"value":{}{{"intValue":1}}{}}}]}}}}"#,
        r#"{"arrayValue":{"values":["#.repeat(levels),
        "]}}".repeat(levels)
    );
    let error = refused(&body);
    assert!(error.starts_with("recursion limit exceeded"), "{error}");
}

const WORDS: [&str; 6] = [
    "",
    "cpu",
    "nanoseconds",
    "main",
    "héllo \"q\" \\ \n",
    "/usr/bin/app",
];

fn generated_value(rng: &mut Rng, depth: usize) -> AnyValue {
    use any_value::Value::{
        ArrayValue as Array, BoolValue, BytesValue, DoubleValue, IntValue, KvlistValue,
        StringValue, StringValueStrindex,
    };
    let kinds = if depth == 0 { 7 } else { 9 };
    let value = match rng.below(kinds) {
        0 => return AnyValue { value: None },
        1 => StringValue(rng.pick(&WORDS).to_string()),
        2 => BoolValue(rng.below(2) == 1),
        3 => IntValue(generated_i64(rng)),
        // Finite: NaN is not equal to itself, and has its own test.
        #[expect(clippy::cast_precision_loss, reason = "any double will do")]
        4 => DoubleValue(generated_i64(rng) as f64 / 8.0),
        5 => BytesValue(generated_bytes(rng, 5)),
        6 => StringValueStrindex(generated_i32(rng)),
        7 => Array(ArrayValue {
            values: (0..rng.below(3))
                .map(|_| generated_value(rng, depth - 1))
                .collect(),
        }),
        _ => KvlistValue(KeyValueList {
            values: (0..rng.below(3))
                .map(|_| generated_key_value(rng, depth - 1))
                .collect(),
        }),
    };
    AnyValue { value: Some(value) }
}

fn generated_key_value(rng: &mut Rng, depth: usize) -> KeyValue {
    KeyValue {
        key: rng.pick(&WORDS).to_string(),
        value: (rng.below(4) > 0).then(|| generated_value(rng, depth)),
        key_strindex: generated_i32(rng),
    }
}

/// Zero, small, and the limits, so defaults, ordinary values and values past 2^53 all occur.
fn generated_i64(rng: &mut Rng) -> i64 {
    match rng.below(6) {
        0 => 0,
        1 => i64::MAX,
        2 => i64::MIN,
        3 => 9_007_199_254_740_993,
        _ => i64::try_from(rng.below(2000)).expect("small") - 1000,
    }
}

fn generated_u64(rng: &mut Rng) -> u64 {
    match rng.below(5) {
        0 => 0,
        1 => u64::MAX,
        2 => 1_700_000_000_000_000_000,
        _ => rng.next() % 1000,
    }
}

fn generated_i32(rng: &mut Rng) -> i32 {
    match rng.below(5) {
        0 => 0,
        1 => i32::MAX,
        2 => i32::MIN,
        _ => i32::try_from(rng.below(64)).expect("small"),
    }
}

fn generated_u32(rng: &mut Rng) -> u32 {
    match rng.below(4) {
        0 => 0,
        1 => u32::MAX,
        _ => u32::try_from(rng.below(64)).expect("small"),
    }
}

fn generated_bytes(rng: &mut Rng, max: usize) -> Vec<u8> {
    (0..rng.below(max + 1))
        .map(|_| u8::try_from(rng.below(256)).expect("a byte"))
        .collect()
}

fn generated_indices(rng: &mut Rng) -> Vec<i32> {
    (0..rng.below(4)).map(|_| generated_i32(rng)).collect()
}

fn generated_text(rng: &mut Rng) -> String {
    rng.pick(&WORDS).to_string()
}

fn generated_value_type(rng: &mut Rng) -> Option<ValueType> {
    (rng.below(3) > 0).then(|| ValueType {
        type_strindex: generated_i32(rng),
        unit_strindex: generated_i32(rng),
    })
}

fn generated_profile(rng: &mut Rng) -> Profile {
    Profile {
        sample_type: generated_value_type(rng),
        samples: (0..rng.below(4))
            .map(|_| Sample {
                stack_index: generated_i32(rng),
                attribute_indices: generated_indices(rng),
                link_index: generated_i32(rng),
                values: (0..rng.below(4)).map(|_| generated_i64(rng)).collect(),
                timestamps_unix_nano: (0..rng.below(4)).map(|_| generated_u64(rng)).collect(),
            })
            .collect(),
        time_unix_nano: generated_u64(rng),
        duration_nano: generated_u64(rng),
        period_type: generated_value_type(rng),
        period: generated_i64(rng),
        // Empty, or the 16 bytes OTLP gives a profile id.
        profile_id: if rng.below(3) == 0 {
            Vec::new()
        } else {
            (0..16)
                .map(|_| u8::try_from(rng.below(256)).expect("a byte"))
                .collect()
        },
        dropped_attributes_count: generated_u32(rng),
        original_payload_format: generated_text(rng),
        original_payload: generated_bytes(rng, 9),
        attribute_indices: generated_indices(rng),
    }
}

fn generated_dictionary(rng: &mut Rng) -> ProfilesDictionary {
    ProfilesDictionary {
        mapping_table: (0..rng.below(3))
            .map(|_| Mapping {
                memory_start: generated_u64(rng),
                memory_limit: generated_u64(rng),
                file_offset: generated_u64(rng),
                filename_strindex: generated_i32(rng),
                attribute_indices: generated_indices(rng),
            })
            .collect(),
        location_table: (0..rng.below(3))
            .map(|_| Location {
                mapping_index: generated_i32(rng),
                address: generated_u64(rng),
                lines: (0..rng.below(3))
                    .map(|_| Line {
                        function_index: generated_i32(rng),
                        line: generated_i64(rng),
                        column: generated_i64(rng),
                    })
                    .collect(),
                attribute_indices: generated_indices(rng),
            })
            .collect(),
        function_table: (0..rng.below(3))
            .map(|_| Function {
                name_strindex: generated_i32(rng),
                system_name_strindex: generated_i32(rng),
                filename_strindex: generated_i32(rng),
                start_line: generated_i64(rng),
            })
            .collect(),
        link_table: (0..rng.below(3))
            .map(|_| Link {
                trace_id: generated_bytes(rng, 16),
                span_id: generated_bytes(rng, 8),
            })
            .collect(),
        string_table: (0..rng.below(4)).map(|_| generated_text(rng)).collect(),
        attribute_table: (0..rng.below(4))
            .map(|_| KeyValueAndUnit {
                key_strindex: generated_i32(rng),
                value: (rng.below(4) > 0).then(|| generated_value(rng, 2)),
                unit_strindex: generated_i32(rng),
            })
            .collect(),
        stack_table: (0..rng.below(3))
            .map(|_| Stack {
                location_indices: generated_indices(rng),
            })
            .collect(),
    }
}

fn generated_request(rng: &mut Rng) -> ExportProfilesServiceRequest {
    ExportProfilesServiceRequest {
        resource_profiles: (0..rng.below(3))
            .map(|_| ResourceProfiles {
                resource: (rng.below(3) > 0).then(|| Resource {
                    attributes: (0..rng.below(3))
                        .map(|_| generated_key_value(rng, 2))
                        .collect(),
                    dropped_attributes_count: generated_u32(rng),
                    entity_refs: (0..rng.below(2))
                        .map(|_| EntityRef {
                            schema_url: generated_text(rng),
                            r#type: generated_text(rng),
                            id_keys: (0..rng.below(3)).map(|_| generated_text(rng)).collect(),
                            description_keys: (0..rng.below(3))
                                .map(|_| generated_text(rng))
                                .collect(),
                        })
                        .collect(),
                }),
                scope_profiles: (0..rng.below(3))
                    .map(|_| ScopeProfiles {
                        scope: (rng.below(3) > 0).then(|| InstrumentationScope {
                            name: generated_text(rng),
                            version: generated_text(rng),
                            attributes: (0..rng.below(3))
                                .map(|_| generated_key_value(rng, 1))
                                .collect(),
                            dropped_attributes_count: generated_u32(rng),
                        }),
                        profiles: (0..rng.below(3)).map(|_| generated_profile(rng)).collect(),
                        schema_url: generated_text(rng),
                    })
                    .collect(),
                schema_url: generated_text(rng),
            })
            .collect(),
        dictionary: (rng.below(4) > 0).then(|| generated_dictionary(rng)),
    }
}

/// The members of an attribute value's `oneof`: present means set, so they are never
/// dropped or made `null`.
const ONEOF_MEMBERS: [&str; 8] = [
    "stringValue",
    "boolValue",
    "intValue",
    "doubleValue",
    "arrayValue",
    "kvlistValue",
    "bytesValue",
    "stringValueStrindex",
];

fn snake_case(key: &str) -> String {
    let mut snake = String::with_capacity(key.len() + 4);
    for character in key.chars() {
        if character.is_ascii_uppercase() {
            snake.push('_');
        }
        snake.push(character.to_ascii_lowercase());
    }
    snake
}

fn bytes_of(array: &[Value]) -> Vec<u8> {
    array
        .iter()
        .map(|byte| {
            u8::try_from(byte.as_u64().expect("a byte as a number")).expect("a byte in range")
        })
        .collect()
}

/// How many fields of each written form a run produced, so the test can require that every
/// form was exercised.
#[derive(Debug, Default)]
struct Forms {
    hexadecimal_ids: usize,
    base64_payloads: usize,
    numbers_as_strings: usize,
    defaults_left_out: usize,
    defaults_as_null: usize,
    proto_names: usize,
}

/// Rewrites the JSON `opentelemetry-proto` generates into the forms OTLP lets a sender
/// write, chosen at random: `traceId` and `spanId` in hexadecimal of either case and other
/// bytes in base64 (the generated JSON writes both as arrays of numbers), a number as a
/// string, a field that holds its default left out or `null`, and a name as the `.proto`
/// file spells it.
fn sender_form(value: Value, rng: &mut Rng, forms: &mut Forms) -> Value {
    match value {
        Value::Object(fields) => {
            let mut written = serde_json::Map::new();
            for (key, field) in fields {
                let field = match (key.as_str(), field) {
                    ("traceId" | "spanId", Value::Array(bytes)) => {
                        forms.hexadecimal_ids += 1;
                        let upper = rng.below(2) == 0;
                        Value::String(bytes_of(&bytes).iter().fold(
                            String::new(),
                            |mut digits, byte| {
                                if upper {
                                    write!(digits, "{byte:02X}")
                                } else {
                                    write!(digits, "{byte:02x}")
                                }
                                .expect("writing to a string");
                                digits
                            },
                        ))
                    }
                    ("originalPayload", Value::Array(bytes)) => {
                        use base64::engine::general_purpose::{
                            STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD,
                        };
                        forms.base64_payloads += 1;
                        let bytes = bytes_of(&bytes);
                        Value::String(match rng.below(4) {
                            0 => STANDARD.encode(bytes),
                            1 => STANDARD_NO_PAD.encode(bytes),
                            2 => URL_SAFE.encode(bytes),
                            _ => URL_SAFE_NO_PAD.encode(bytes),
                        })
                    }
                    (_, field) => sender_form(field, rng, forms),
                };
                let is_default = match &field {
                    Value::Null => true,
                    Value::Number(number) => number.as_f64() == Some(0.0),
                    Value::String(text) => text.is_empty(),
                    Value::Array(entries) => entries.is_empty(),
                    Value::Bool(_) | Value::Object(_) => false,
                };
                let field = if is_default && !ONEOF_MEMBERS.contains(&key.as_str()) {
                    match rng.below(3) {
                        0 => {
                            forms.defaults_left_out += 1;
                            continue;
                        }
                        1 => {
                            forms.defaults_as_null += 1;
                            Value::Null
                        }
                        _ => field,
                    }
                } else {
                    field
                };
                let key = if rng.below(4) == 0 && snake_case(&key) != key {
                    forms.proto_names += 1;
                    snake_case(&key)
                } else {
                    key
                };
                written.insert(key, field);
            }
            Value::Object(written)
        }
        Value::Array(entries) => Value::Array(
            entries
                .into_iter()
                .map(|entry| sender_form(entry, rng, forms))
                .collect(),
        ),
        Value::Number(number) if rng.below(3) == 0 => {
            forms.numbers_as_strings += 1;
            Value::String(number.to_string())
        }
        other => other,
    }
}

/// A seeded export, written as JSON by `opentelemetry-proto`'s generated serializer (which
/// takes each field's name from the `.proto` files) and rewritten into the forms a sender
/// may use, decodes to the export it was written from.
#[test]
fn seeded_exports_decode_from_every_form_a_sender_may_write() {
    use opentelemetry_proto_json::tonic::collector::profiles::v1development::ExportProfilesServiceRequest as GeneratedJson;

    let mut forms = Forms::default();
    let mut fields = 0;
    for seed in 0..400_u64 {
        let mut rng = Rng(seed);
        let request = generated_request(&mut rng);
        let generated = GeneratedJson::decode(request.encode_to_vec().as_slice())
            .unwrap_or_else(|error| panic!("seed {seed}: the generated type must decode: {error}"));
        let json = serde_json::to_value(&generated).unwrap_or_else(|error| {
            panic!("seed {seed}: the generated type must serialize: {error}")
        });
        fields += json.to_string().matches(':').count();
        let body = sender_form(json, &mut rng, &mut forms).to_string();
        match decode(body.as_bytes()) {
            Ok(decoded) => assert_eq!(decoded, request, "seed {seed}: {body}"),
            Err(error) => panic!("seed {seed}: {body} must decode: {error}"),
        }
    }
    // Each form occurs often enough that a decoder which misread it would fail a seed.
    assert!(fields >= 20_000, "{fields} fields");
    assert!(forms.hexadecimal_ids >= 300, "{forms:?}");
    assert!(forms.base64_payloads >= 300, "{forms:?}");
    assert!(forms.numbers_as_strings >= 3_000, "{forms:?}");
    assert!(forms.defaults_left_out >= 1_500, "{forms:?}");
    assert!(forms.defaults_as_null >= 1_500, "{forms:?}");
    assert!(forms.proto_names >= 1_500, "{forms:?}");
}

/// `json!` keeps this honest: the same export written by hand with `serde_json`, not by the
/// generated serializer, decodes to the same messages.
#[test]
fn an_export_built_with_serde_json_decodes() {
    let body = json!({
        "resourceProfiles": [{
            "scopeProfiles": [{
                "profiles": [{
                    "samples": [{ "stackIndex": 1, "values": ["3"] }],
                    "timeUnixNano": "1700000000000000000",
                }],
            }],
        }],
        "dictionary": { "stackTable": [{}, { "locationIndices": [0] }] },
    });
    assert_eq!(
        decoded(&body.to_string()),
        ExportProfilesServiceRequest {
            resource_profiles: vec![ResourceProfiles {
                resource: None,
                scope_profiles: vec![ScopeProfiles {
                    scope: None,
                    profiles: vec![Profile {
                        samples: vec![Sample {
                            stack_index: 1,
                            values: vec![3],
                            ..Sample::default()
                        }],
                        time_unix_nano: 1_700_000_000_000_000_000,
                        ..Profile::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
            dictionary: Some(ProfilesDictionary {
                stack_table: vec![
                    Stack::default(),
                    Stack {
                        location_indices: vec![0],
                    },
                ],
                ..ProfilesDictionary::default()
            }),
        }
    );
}
