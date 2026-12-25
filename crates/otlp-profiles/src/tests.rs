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

//! Expected values come from the comments of `profiles.proto` (OTLP Profiles development
//! version 1): the three shapes of a sample with a total of 10, `memcpy` inlined into
//! `printf`, and index 0 as "not set" in every table.

use super::*;
use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};
use opentelemetry_proto::tonic::profiles::v1development::Line;

/// `SplitMix64`: a small seeded generator, so every failure names the seed that reproduces it.
pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        let n = u64::try_from(n).expect("a table length fits in 64 bits");
        usize::try_from(self.next() % n).expect("a value below a table length fits")
    }

    pub(crate) fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        *items
            .get(self.below(items.len()))
            .expect("an index below the length is held")
    }
}

/// More frames than any stack of these tests has.
const LIMIT: usize = 64;

/// A change that breaks one reference of [`dictionary`].
type Break = fn(&mut ProfilesDictionary);

fn index(position: usize) -> i32 {
    i32::try_from(position).expect("a test table is small")
}

fn sample(values: &[i64], timestamps: &[u64]) -> Sample {
    Sample {
        values: values.to_vec(),
        timestamps_unix_nano: timestamps.to_vec(),
        ..Sample::default()
    }
}

fn observed(sample: &Sample) -> Vec<(Option<u64>, i64)> {
    observations(sample)
        .expect("the sample has a shape OTLP allows")
        .map(|observation| (observation.timestamp_unix_nano, observation.value))
        .collect()
}

/// A string value written inline.
fn text(value: &str) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::StringValue(value.to_string())),
    }
}

/// A string value written as a reference into the string table.
fn text_at(index: i32) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::StringValueStrindex(index)),
    }
}

fn array(values: Vec<AnyValue>) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::ArrayValue(ArrayValue { values })),
    }
}

fn list(values: Vec<KeyValue>) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::KvlistValue(KeyValueList { values })),
    }
}

fn int(value: i64) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::IntValue(value)),
    }
}

const STRINGS: [&str; 15] = [
    "",                   // 0
    "memcpy",             // 1
    "printf",             // 2
    "main",               // 3
    "string.c",           // 4
    "stdio.c",            // 5
    "main.c",             // 6
    "/usr/lib/libc.so.6", // 7
    "__memcpy_avx2",      // 8
    "thread.name",        // 9
    "worker-1",           // 10
    "allocation_size",    // 11
    "bytes",              // 12
    "cpu",                // 13
    "nanoseconds",        // 14
];

/// A dictionary with `memcpy` inlined into `printf`, called by `main` (stack 1), and an
/// address-only leaf called by `main` (stack 2).
fn dictionary() -> ProfilesDictionary {
    ProfilesDictionary {
        string_table: STRINGS.iter().map(ToString::to_string).collect(),
        function_table: vec![
            Function::default(),
            Function {
                name_strindex: 1,
                system_name_strindex: 8,
                filename_strindex: 4,
                start_line: 20,
            },
            Function {
                name_strindex: 2,
                system_name_strindex: 0,
                filename_strindex: 5,
                start_line: 40,
            },
            Function {
                name_strindex: 3,
                system_name_strindex: 0,
                filename_strindex: 6,
                start_line: 7,
            },
        ],
        mapping_table: vec![
            Mapping::default(),
            Mapping {
                memory_start: 0x1000,
                memory_limit: 0x2000,
                file_offset: 0,
                filename_strindex: 7,
                attribute_indices: vec![],
            },
        ],
        location_table: vec![
            Location::default(),
            Location {
                mapping_index: 1,
                address: 0x1010,
                lines: vec![
                    Line {
                        function_index: 1,
                        line: 25,
                        column: 3,
                    },
                    Line {
                        function_index: 2,
                        line: 44,
                        column: 0,
                    },
                ],
                attribute_indices: vec![],
            },
            Location {
                mapping_index: 0,
                address: 0,
                lines: vec![Line {
                    function_index: 3,
                    line: 9,
                    column: 0,
                }],
                attribute_indices: vec![],
            },
            Location {
                mapping_index: 1,
                address: 0x1abc,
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
                location_indices: vec![3, 2],
            },
        ],
        link_table: vec![
            Link::default(),
            Link {
                trace_id: vec![0x5b; 16],
                span_id: vec![0xee; 8],
            },
        ],
        attribute_table: vec![
            KeyValueAndUnit::default(),
            KeyValueAndUnit {
                key_strindex: 9,
                value: Some(text_at(10)),
                unit_strindex: 0,
            },
            KeyValueAndUnit {
                key_strindex: 11,
                value: Some(int(128)),
                unit_strindex: 12,
            },
        ],
    }
}

fn resolver(dictionary: &ProfilesDictionary) -> Dictionary<'_> {
    Dictionary::new(Some(dictionary)).expect("every table starts with its zero entry")
}

fn missing(table: Table, index: i32, len: usize) -> ReferenceError {
    ReferenceError::Missing { table, index, len }
}

#[test]
fn each_shape_of_a_total_of_ten_gives_observations_that_add_up_to_ten() {
    // "Report of a stacktrace at 10 timestamps (consumers must assume the value is 1 for
    // each point)".
    let timestamps: Vec<u64> = (1..=10).collect();
    let at_ten_timestamps = observed(&sample(&[], &timestamps));
    assert_eq!(
        at_ten_timestamps,
        timestamps
            .iter()
            .map(|time| (Some(*time), 1))
            .collect::<Vec<_>>()
    );

    // "Report of a stacktrace with an aggregated value without timestamps".
    let aggregated = observed(&sample(&[10], &[]));
    assert_eq!(aggregated, vec![(None, 10)]);

    // "Report of a stacktrace at 4 timestamps where each point records a specific value".
    let paired = observed(&sample(&[2, 2, 3, 3], &[1, 2, 3, 4]));
    assert_eq!(
        paired,
        vec![(Some(1), 2), (Some(2), 2), (Some(3), 3), (Some(4), 3)]
    );

    for shape in [at_ten_timestamps, aggregated, paired] {
        assert_eq!(shape.iter().map(|(_, value)| value).sum::<i64>(), 10);
    }
}

#[test]
fn several_values_without_timestamps_are_one_observation_each() {
    assert_eq!(observed(&sample(&[4, 6], &[])), vec![(None, 4), (None, 6)]);
    // Values no 64-bit total holds are still observations: nothing is added up here.
    assert_eq!(
        observed(&sample(&[i64::MAX, 1, i64::MIN], &[])),
        vec![(None, i64::MAX), (None, 1), (None, i64::MIN)]
    );
}

#[test]
fn a_listed_timestamp_is_kept_as_sent() {
    assert_eq!(
        observed(&sample(&[5, 7], &[0, u64::MAX])),
        vec![(Some(0), 5), (Some(u64::MAX), 7)]
    );
}

#[test]
fn a_sample_with_no_observation_or_unpaired_ones_is_an_error() {
    assert_eq!(
        observations(&sample(&[], &[])).err(),
        Some(ShapeError::Empty)
    );
    assert_eq!(
        observations(&sample(&[10], &[7, 8])).err(),
        Some(ShapeError::Mismatched {
            values: 1,
            timestamps: 2
        })
    );
    assert_eq!(
        observations(&sample(&[1, 2, 3], &[7, 8])).err(),
        Some(ShapeError::Mismatched {
            values: 3,
            timestamps: 2
        })
    );
}

#[test]
fn inlined_lines_are_frames_from_the_innermost_and_the_stack_is_leaf_first() {
    let dictionary = dictionary();
    let frames = resolver(&dictionary)
        .frames(1, LIMIT)
        .expect("every reference of stack 1 is in its table");
    let inlined_into = dictionary.location_table.get(1);
    let caller = dictionary.location_table.get(2);
    let libc = dictionary.mapping_table.get(1);
    assert_eq!(
        frames,
        vec![
            // "if memcpy() is inlined into printf: lines[0].function_name == "memcpy",
            // lines[1].function_name == "printf"".
            Frame {
                function: "memcpy",
                system_name: "__memcpy_avx2",
                file: "string.c",
                start_line: 20,
                line: 25,
                column: 3,
                inlined: true,
                location: inlined_into,
                mapping: libc,
                mapping_file: "/usr/lib/libc.so.6",
            },
            Frame {
                function: "printf",
                system_name: "",
                file: "stdio.c",
                start_line: 40,
                line: 44,
                column: 0,
                inlined: false,
                location: inlined_into,
                mapping: libc,
                mapping_file: "/usr/lib/libc.so.6",
            },
            Frame {
                function: "main",
                system_name: "",
                file: "main.c",
                start_line: 7,
                line: 9,
                column: 0,
                inlined: false,
                location: caller,
                mapping: None,
                mapping_file: "",
            },
        ]
    );
    assert!(inlined_into.is_some() && caller.is_some() && libc.is_some());
}

#[test]
fn a_location_without_a_line_is_one_frame_with_its_address_and_mapping() {
    let dictionary = dictionary();
    let frames = resolver(&dictionary)
        .frames(2, LIMIT)
        .expect("every reference of stack 2 is in its table");
    let functions: Vec<&str> = frames.iter().map(|frame| frame.function).collect();
    // The leaf has no name even though its caller has one.
    assert_eq!(functions, vec!["", "main"]);
    let leaf = frames.first().expect("the stack has a leaf");
    assert_eq!(leaf.location.map(|location| location.address), Some(0x1abc));
    assert_eq!(leaf.mapping_file, "/usr/lib/libc.so.6");
    assert!(!leaf.inlined);
}

#[test]
fn index_zero_is_not_set_in_every_table() {
    let dictionary = dictionary();
    let resolver = resolver(&dictionary);
    assert_eq!(resolver.string(0), Ok(""));
    assert_eq!(resolver.link(0), Ok(None));
    assert_eq!(resolver.frames(0, LIMIT), Ok(vec![]));
    assert_eq!(resolver.attributes(&[0, 0]), Ok(vec![]));
    assert_eq!(resolver.value_type(None), Ok(("", "")));
    assert_eq!(
        resolver.value_type(Some(&ValueType::default())),
        Ok(("", ""))
    );

    // A stack that names location 0 keeps the frame, so its depth is the sender's.
    let mut with_null_location = dictionary.clone();
    with_null_location.stack_table.push(Stack {
        location_indices: vec![0, 2],
    });
    let frames = Dictionary::new(Some(&with_null_location))
        .expect("every table starts with its zero entry")
        .frames(3, LIMIT)
        .expect("location 0 is always a valid reference");
    assert_eq!(
        frames
            .iter()
            .map(|frame| (frame.function, frame.location.is_some()))
            .collect::<Vec<_>>(),
        vec![("", false), ("main", true)]
    );
}

#[test]
fn the_last_entry_of_a_table_resolves_and_the_next_index_does_not() {
    let dictionary = dictionary();
    let resolver = resolver(&dictionary);

    assert_eq!(resolver.string(14), Ok("nanoseconds"));
    for (bad, len) in [(15, 15), (-1, 15), (i32::MAX, 15), (i32::MIN, 15)] {
        assert_eq!(resolver.string(bad), Err(missing(Table::String, bad, len)));
    }

    assert_eq!(
        resolver
            .link(1)
            .map(|link| link.map(|link| link.span_id.clone())),
        Ok(Some(vec![0xee; 8]))
    );
    assert_eq!(resolver.link(2), Err(missing(Table::Link, 2, 2)));
    assert_eq!(resolver.link(-1), Err(missing(Table::Link, -1, 2)));

    assert_eq!(resolver.frames(3, LIMIT), Err(missing(Table::Stack, 3, 3)));
    assert_eq!(
        resolver.frames(-1, LIMIT),
        Err(missing(Table::Stack, -1, 3))
    );

    assert_eq!(
        resolver.attributes(&[1, 3]),
        Err(missing(Table::Attribute, 3, 3))
    );
    assert_eq!(
        resolver.attributes(&[-1]),
        Err(missing(Table::Attribute, -1, 3))
    );

    assert_eq!(
        resolver.value_type(Some(&ValueType {
            type_strindex: 13,
            unit_strindex: 14
        })),
        Ok(("cpu", "nanoseconds"))
    );
    assert_eq!(
        resolver.value_type(Some(&ValueType {
            type_strindex: 15,
            unit_strindex: 14
        })),
        Err(missing(Table::String, 15, 15))
    );
    assert_eq!(
        resolver.value_type(Some(&ValueType {
            type_strindex: 13,
            unit_strindex: 15
        })),
        Err(missing(Table::String, 15, 15))
    );
}

/// Each case breaks one nested reference of an otherwise valid dictionary, and names the
/// error following stack 1 (or attribute 1 or 2) must give.
#[test]
fn a_dangling_reference_anywhere_under_a_stack_or_an_attribute_is_an_error() {
    let stack_cases: [(&str, Break, ReferenceError); 7] = [
        (
            "a stack's location",
            |d| d.stack_table[1].location_indices[1] = 4,
            missing(Table::Location, 4, 4),
        ),
        (
            "a location's mapping",
            |d| d.location_table[1].mapping_index = 2,
            missing(Table::Mapping, 2, 2),
        ),
        (
            "a mapping's file name",
            |d| d.mapping_table[1].filename_strindex = 15,
            missing(Table::String, 15, 15),
        ),
        (
            "a line's function",
            |d| d.location_table[1].lines[1].function_index = -7,
            missing(Table::Function, -7, 4),
        ),
        (
            "a function's name",
            |d| d.function_table[3].name_strindex = 99,
            missing(Table::String, 99, 15),
        ),
        (
            "a function's system name",
            |d| d.function_table[1].system_name_strindex = 15,
            missing(Table::String, 15, 15),
        ),
        (
            "a function's file name",
            |d| d.function_table[2].filename_strindex = i32::MAX,
            missing(Table::String, i32::MAX, 15),
        ),
    ];
    for (what, break_it, expected) in stack_cases {
        let mut dictionary = dictionary();
        break_it(&mut dictionary);
        assert_eq!(
            resolver(&dictionary).frames(1, LIMIT),
            Err(expected),
            "{what} is dangling"
        );
    }

    let attribute_cases: [(&str, Break, ReferenceError); 5] = [
        (
            "an attribute's key",
            |d| d.attribute_table[1].key_strindex = 15,
            missing(Table::String, 15, 15),
        ),
        (
            "an attribute's unit",
            |d| d.attribute_table[2].unit_strindex = -1,
            missing(Table::String, -1, 15),
        ),
        (
            "an attribute's string value",
            |d| d.attribute_table[1].value = Some(text_at(15)),
            missing(Table::String, 15, 15),
        ),
        (
            "a string value inside an array",
            |d| d.attribute_table[2].value = Some(array(vec![text("inline"), text_at(16)])),
            missing(Table::String, 16, 15),
        ),
        (
            "a key inside a key-value list",
            |d| {
                d.attribute_table[2].value = Some(list(vec![KeyValue {
                    key: String::new(),
                    value: Some(text("v")),
                    key_strindex: 17,
                }]));
            },
            missing(Table::String, 17, 15),
        ),
    ];
    for (what, break_it, expected) in attribute_cases {
        let mut dictionary = dictionary();
        break_it(&mut dictionary);
        assert_eq!(
            resolver(&dictionary).attributes(&[1, 2]),
            Err(expected),
            "{what} is dangling"
        );
    }
}

#[test]
fn attributes_carry_their_key_unit_and_the_value_as_sent() {
    let dictionary = dictionary();
    let (size, thread) = (int(128), text_at(10));
    assert_eq!(
        resolver(&dictionary).attributes(&[2, 0, 1]),
        Ok(vec![
            Attribute {
                key: "allocation_size",
                value: Some(&size),
                unit: "bytes",
            },
            // The value stays a reference into the string table, which holds "worker-1".
            Attribute {
                key: "thread.name",
                value: Some(&thread),
                unit: "",
            },
        ])
    );
    assert_eq!(resolver(&dictionary).string(10), Ok("worker-1"));
}

#[test]
fn resource_attribute_keys_are_read_from_the_string_table_and_their_values_are_checked() {
    let dictionary = dictionary();
    let resolver = resolver(&dictionary);
    let nested_entry = KeyValue {
        key: String::new(),
        value: Some(array(vec![text_at(13), AnyValue { value: None }])),
        key_strindex: 11,
    };
    let attributes = vec![
        KeyValue {
            key: "service.name".to_string(),
            value: Some(text("checkout")),
            key_strindex: 0,
        },
        KeyValue {
            key: String::new(),
            value: Some(text_at(10)),
            key_strindex: 9,
        },
        KeyValue {
            key: "nested".to_string(),
            value: Some(list(vec![nested_entry.clone()])),
            key_strindex: 0,
        },
        KeyValue {
            key: "no.value".to_string(),
            value: None,
            key_strindex: 0,
        },
    ];
    let read = resolver
        .keyed_attributes(&attributes)
        .expect("every reference is in the string table");
    assert_eq!(
        read.iter().map(|a| (a.key, a.unit)).collect::<Vec<_>>(),
        vec![
            ("service.name", ""),
            ("thread.name", ""),
            ("nested", ""),
            ("no.value", "")
        ]
    );
    assert_eq!(
        read.iter().map(|a| a.value).collect::<Vec<_>>(),
        attributes
            .iter()
            .map(|a| a.value.as_ref())
            .collect::<Vec<_>>()
    );
    assert_eq!(resolver.key(&nested_entry), Ok("allocation_size"));

    // "key MUST NOT be set if key_strindex is used.", at the top level and in a list.
    let both_forms = KeyValue {
        key: "service.name".to_string(),
        value: None,
        key_strindex: 9,
    };
    let ambiguous = ReferenceError::AmbiguousKey {
        key: "service.name".to_string(),
        key_strindex: 9,
    };
    assert_eq!(
        resolver.keyed_attributes(std::slice::from_ref(&both_forms)),
        Err(ambiguous.clone())
    );
    assert_eq!(
        resolver.keyed_attributes(&[KeyValue {
            key: "outer".to_string(),
            value: Some(list(vec![both_forms])),
            key_strindex: 0,
        }]),
        Err(ambiguous)
    );
    assert_eq!(
        resolver.keyed_attributes(&[KeyValue {
            key: String::new(),
            value: None,
            key_strindex: 15,
        }]),
        Err(missing(Table::String, 15, 15))
    );
    assert_eq!(
        resolver.keyed_attributes(&[KeyValue {
            key: "outer".to_string(),
            value: Some(array(vec![text("inline"), array(vec![text_at(15)])])),
            key_strindex: 0,
        }]),
        Err(missing(Table::String, 15, 15))
    );
}

#[test]
fn a_stack_with_more_frames_than_the_limit_is_an_error() {
    let dictionary = dictionary();
    let resolver = resolver(&dictionary);
    // Stack 1 has two locations and three frames: one location holds two lines.
    assert_eq!(resolver.frames(1, 3).map(|frames| frames.len()), Ok(3));
    assert_eq!(
        resolver.frames(1, 2),
        Err(ReferenceError::TooManyFrames { limit: 2 })
    );
    assert_eq!(
        resolver.frames(1, 1),
        Err(ReferenceError::TooManyFrames { limit: 1 })
    );
    // Stack 2 has two frames: a location without a line counts as one.
    assert_eq!(resolver.frames(2, 2).map(|frames| frames.len()), Ok(2));
    assert_eq!(
        resolver.frames(2, 1),
        Err(ReferenceError::TooManyFrames { limit: 1 })
    );
    assert_eq!(resolver.frames(0, 0), Ok(vec![]));

    // One location with two lines is two frames, so a limit of one refuses it.
    let mut one_location = dictionary.clone();
    one_location.stack_table.push(Stack {
        location_indices: vec![1],
    });
    let resolver =
        Dictionary::new(Some(&one_location)).expect("every table starts with its zero entry");
    assert_eq!(resolver.frames(3, 2).map(|frames| frames.len()), Ok(2));
    assert_eq!(
        resolver.frames(3, 1),
        Err(ReferenceError::TooManyFrames { limit: 1 })
    );
}

/// `leaf` inside `levels` nested arrays.
fn nested(leaf: AnyValue, levels: usize) -> AnyValue {
    (0..levels).fold(leaf, |value, _| array(vec![value]))
}

#[test]
fn a_value_nested_past_the_limit_is_an_error_and_one_at_the_limit_is_checked() {
    let mut dictionary = dictionary();
    let at_the_limit = nested(text_at(13), MAX_VALUE_DEPTH);
    let past_the_limit = nested(text_at(13), MAX_VALUE_DEPTH + 1);
    let dangling_at_the_limit = nested(text_at(15), MAX_VALUE_DEPTH);
    let lists_past_the_limit = (0..=MAX_VALUE_DEPTH).fold(text("leaf"), |value, _| {
        list(vec![KeyValue {
            key: "k".to_string(),
            value: Some(value),
            key_strindex: 0,
        }])
    });
    {
        let resolver = resolver(&dictionary);
        assert_eq!(resolver.check_value(&at_the_limit), Ok(()));
        assert_eq!(
            resolver.check_value(&past_the_limit),
            Err(ReferenceError::ValueTooDeep)
        );
        assert_eq!(
            resolver.check_value(&dangling_at_the_limit),
            Err(missing(Table::String, 15, 15))
        );
        assert_eq!(
            resolver.check_value(&lists_past_the_limit),
            Err(ReferenceError::ValueTooDeep)
        );
    }
    // The same rule holds for a value of the attribute table.
    dictionary.attribute_table[2].value = Some(past_the_limit);
    assert_eq!(
        resolver(&dictionary).attributes(&[2]),
        Err(ReferenceError::ValueTooDeep)
    );
}

#[test]
fn a_table_that_starts_with_a_real_entry_is_an_error_and_an_empty_one_is_not() {
    let cases: [(Table, Break); 7] = [
        (Table::Attribute, |d| {
            d.attribute_table.remove(0);
        }),
        (Table::Function, |d| {
            d.function_table.remove(0);
        }),
        (Table::Link, |d| {
            d.link_table.remove(0);
        }),
        (Table::Location, |d| {
            d.location_table.remove(0);
        }),
        (Table::Mapping, |d| {
            d.mapping_table.remove(0);
        }),
        (Table::Stack, |d| {
            d.stack_table.remove(0);
        }),
        (Table::String, |d| {
            d.string_table.remove(0);
        }),
    ];
    for (table, remove_zero_entry) in cases {
        let mut dictionary = dictionary();
        remove_zero_entry(&mut dictionary);
        assert_eq!(
            Dictionary::new(Some(&dictionary)).err(),
            Some(DictionaryError::NoZeroEntry { table }),
            "{table} lost its zero entry"
        );
    }

    // With no dictionary, or one with empty tables, only "not set" resolves.
    let empty = ProfilesDictionary::default();
    for resolver in [
        Dictionary::new(None).expect("no dictionary holds no entry"),
        Dictionary::new(Some(&empty)).expect("empty tables hold no entry"),
    ] {
        assert_eq!(resolver.string(0), Ok(""));
        assert_eq!(resolver.frames(0, LIMIT), Ok(vec![]));
        assert_eq!(resolver.string(1), Err(missing(Table::String, 1, 0)));
        assert_eq!(resolver.frames(1, LIMIT), Err(missing(Table::Stack, 1, 0)));
        assert_eq!(resolver.link(1), Err(missing(Table::Link, 1, 0)));
        assert_eq!(
            resolver.attributes(&[1]),
            Err(missing(Table::Attribute, 1, 0))
        );
    }
}

/// A generated location: `None` for location 0, else the function names of its lines from
/// the innermost, where "" is a line that names function 0.
type GeneratedLocation = Option<Vec<&'static str>>;

const NAMES: [&str; 6] = ["", "alpha", "beta", "gamma", "delta", "epsilon"];

/// The index of the function named `name`, added with its string when the tables do not
/// hold it yet; 0 for "".
fn function_index(dictionary: &mut ProfilesDictionary, name: &str) -> i32 {
    if name.is_empty() {
        return 0;
    }
    let strings = &mut dictionary.string_table;
    let string = index(strings.iter().position(|s| s == name).unwrap_or_else(|| {
        strings.push(name.to_string());
        strings.len() - 1
    }));
    let functions = &mut dictionary.function_table;
    index(
        functions
            .iter()
            .position(|function| function.name_strindex == string)
            .unwrap_or_else(|| {
                functions.push(Function {
                    name_strindex: string,
                    ..Function::default()
                });
                functions.len() - 1
            }),
    )
}

/// The source line of the `position`th line of a generated location.
fn generated_line(position: usize) -> i64 {
    10 + i64::try_from(position).expect("a location has a few lines")
}

/// The dictionary that describes `stacks`: stack `i` is entry `i + 1` of its stack table.
/// The string table starts with a string no function names, so a function's index is never
/// the index of its name.
fn encode(stacks: &[Vec<GeneratedLocation>]) -> ProfilesDictionary {
    let mut dictionary = ProfilesDictionary {
        string_table: vec![String::new(), "no function has this name".to_string()],
        function_table: vec![Function::default()],
        mapping_table: vec![Mapping::default()],
        location_table: vec![Location::default()],
        stack_table: vec![Stack::default()],
        link_table: vec![Link::default()],
        attribute_table: vec![KeyValueAndUnit::default()],
    };
    for stack in stacks {
        let mut location_indices = Vec::new();
        for location in stack {
            let Some(names) = location else {
                location_indices.push(0);
                continue;
            };
            let lines = names
                .iter()
                .enumerate()
                .map(|(position, name)| Line {
                    function_index: function_index(&mut dictionary, name),
                    line: generated_line(position),
                    column: 0,
                })
                .collect();
            location_indices.push(index(dictionary.location_table.len()));
            dictionary.location_table.push(Location {
                mapping_index: 0,
                address: 1,
                lines,
                attribute_indices: vec![],
            });
        }
        dictionary.stack_table.push(Stack { location_indices });
    }
    dictionary
}

/// What the test compares of a frame: its function, whether it is inlined, whether it has a
/// location, and its source line.
type FrameFacts<'a> = (&'a str, bool, bool, i64);

/// The frames `stack` was generated to have.
fn generated_frames(stack: &[GeneratedLocation]) -> Vec<FrameFacts<'static>> {
    let mut frames = Vec::new();
    for location in stack {
        let mut of_location: Vec<FrameFacts<'static>> = location
            .iter()
            .flatten()
            .enumerate()
            .map(|(position, name)| (*name, true, true, generated_line(position)))
            .collect();
        match of_location.last_mut() {
            // Only the outermost line of a location is not inlined.
            Some(outermost) => outermost.1 = false,
            // Location 0, or a location with no line: one frame with no function or line.
            None => of_location.push(("", false, location.is_some(), 0)),
        }
        frames.extend(of_location);
    }
    frames
}

/// Stacks are generated first and then written as a dictionary, so the expected frames do
/// not come from reading the tables. Each seed then breaks one reference under one stack
/// and expects exactly the error that names it.
#[test]
fn seeded_stacks_resolve_to_the_frames_they_were_generated_from() {
    let (mut named_frames, mut inlined_frames) = (0_u32, 0_u32);
    // Frames with no function: of location 0, of a location with no line, and of a line that
    // names function 0.
    let mut unnamed_frames = [0_u32; 3];
    let mut broken = [0_u32; 3];
    for seed in 0..400_u64 {
        let mut rng = Rng(seed);
        let stacks: Vec<Vec<GeneratedLocation>> = (0..=rng.below(4))
            .map(|_| {
                (0..rng.below(5))
                    .map(|_| {
                        (rng.below(8) > 0)
                            .then(|| (0..rng.below(4)).map(|_| rng.pick(&NAMES)).collect())
                    })
                    .collect()
            })
            .collect();
        let dictionary = encode(&stacks);
        let resolver = resolver(&dictionary);
        for (position, stack) in stacks.iter().enumerate() {
            let frames: Vec<FrameFacts<'_>> = resolver
                .frames(index(position + 1), LIMIT)
                .unwrap_or_else(|error| panic!("seed {seed}, stack {position}: {error}"))
                .iter()
                .map(|frame| {
                    (
                        frame.function,
                        frame.inlined,
                        frame.location.is_some(),
                        frame.line,
                    )
                })
                .collect();
            let expected = generated_frames(stack);
            assert_eq!(frames, expected, "seed {seed}, stack {position}");
            for (name, is_inlined, located, line) in expected {
                named_frames += u32::from(!name.is_empty());
                inlined_frames += u32::from(is_inlined);
                if name.is_empty() {
                    let kind = match (located, line) {
                        (false, _) => 0,
                        (true, 0) => 1,
                        (true, _) => 2,
                    };
                    unnamed_frames[kind] += 1;
                }
            }
        }

        // Break one reference under one stack that has a location.
        let candidates: Vec<usize> = (0..stacks.len())
            .filter(|position| stacks.get(*position).is_some_and(|stack| !stack.is_empty()))
            .collect();
        if candidates.is_empty() {
            continue;
        }
        let position = rng.pick(&candidates);
        let stack = stacks.get(position).expect("a candidate is a stack");
        let at = rng.below(stack.len());
        let names = stack.get(at).and_then(Option::as_ref);
        let line = names
            .filter(|names| !names.is_empty())
            .map(|names| rng.below(names.len()));
        let name = line.and_then(|line| names.and_then(|names| names.get(line)).copied());
        let mut kinds = vec![0];
        if line.is_some() {
            kinds.push(1);
        }
        if name.is_some_and(|name| !name.is_empty()) {
            kinds.push(2);
        }
        let kind = rng.pick(&kinds);
        let mut dictionary = dictionary;
        let location = usize::try_from(dictionary.stack_table[position + 1].location_indices[at])
            .expect("a generated index is not negative");
        let bad = |len: usize, rng: &mut Rng| rng.pick(&[index(len), -1, i32::MAX, i32::MIN]);
        let expected = match kind {
            0 => {
                let len = dictionary.location_table.len();
                let bad = bad(len, &mut rng);
                dictionary.stack_table[position + 1].location_indices[at] = bad;
                missing(Table::Location, bad, len)
            }
            1 => {
                let len = dictionary.function_table.len();
                let bad = bad(len, &mut rng);
                let line = line.expect("kind 1 has a line");
                dictionary.location_table[location].lines[line].function_index = bad;
                missing(Table::Function, bad, len)
            }
            _ => {
                let len = dictionary.string_table.len();
                let bad = bad(len, &mut rng);
                let line = line.expect("kind 2 has a line");
                let function =
                    usize::try_from(dictionary.location_table[location].lines[line].function_index)
                        .expect("a generated index is not negative");
                dictionary.function_table[function].name_strindex = bad;
                missing(Table::String, bad, len)
            }
        };
        broken[kind] += 1;
        assert_eq!(
            Dictionary::new(Some(&dictionary))
                .expect("every table still starts with its zero entry")
                .frames(index(position + 1), LIMIT),
            Err(expected),
            "seed {seed}, stack {position}, location {at}, kind {kind}"
        );
    }
    // Every kind of frame and of broken reference was exercised, many times over.
    assert!(
        named_frames >= 1_000
            && inlined_frames >= 600
            && unnamed_frames.iter().all(|count| *count >= 100)
            && broken
                .iter()
                .zip([100, 40, 20])
                .all(|(count, least)| *count >= least),
        "named {named_frames}, inlined {inlined_frames}, unnamed {unnamed_frames:?}, broken {broken:?}"
    );
}

/// OTLP gives a dictionary entry no meaning but its value: a processor may remove a
/// duplicate, which "MUST NOT have any observable effects for consumers". So an entry that
/// repeats the zero entry is index 0, in every table.
#[test]
fn an_entry_that_repeats_the_zero_entry_is_not_set() {
    let dictionary = ProfilesDictionary {
        string_table: vec![String::new(), String::new(), "main".to_string()],
        function_table: vec![
            Function::default(),
            Function::default(),
            Function {
                name_strindex: 2,
                ..Function::default()
            },
        ],
        mapping_table: vec![Mapping::default(), Mapping::default()],
        location_table: vec![
            Location::default(),
            Location::default(),
            // In a mapping that repeats the zero mapping, with one line that names a
            // function that repeats the zero function and one that names `main`.
            Location {
                mapping_index: 1,
                address: 5,
                lines: vec![
                    Line {
                        function_index: 1,
                        line: 3,
                        column: 0,
                    },
                    Line {
                        function_index: 2,
                        line: 4,
                        column: 0,
                    },
                ],
                attribute_indices: vec![],
            },
        ],
        stack_table: vec![
            Stack::default(),
            Stack::default(),
            Stack {
                location_indices: vec![1, 2],
            },
        ],
        link_table: vec![Link::default(), Link::default()],
        attribute_table: vec![KeyValueAndUnit::default(), KeyValueAndUnit::default()],
    };
    let resolver = resolver(&dictionary);
    assert_eq!(resolver.string(1), Ok(""));
    assert_eq!(resolver.link(1), Ok(None));
    assert_eq!(resolver.attributes(&[1, 0, 1]), Ok(vec![]));
    assert_eq!(resolver.frames(1, LIMIT), Ok(vec![]));
    let frames = resolver.frames(2, LIMIT).expect("every reference resolves");
    let facts: Vec<_> = frames
        .iter()
        .map(|frame| {
            (
                frame.function,
                frame.line,
                frame.inlined,
                frame.location.map(|location| location.address),
                frame.mapping.is_some(),
            )
        })
        .collect();
    assert_eq!(
        facts,
        vec![
            // Location 1 repeats location 0: one frame with no location.
            ("", 0, false, None, false),
            // Function 1 repeats function 0: a line with no function. Mapping 1 repeats
            // mapping 0: no mapping.
            ("", 3, true, Some(5), false),
            ("main", 4, false, Some(5), false),
        ]
    );
    // An index past the repeated entry is still an error.
    assert_eq!(resolver.link(2), Err(missing(Table::Link, 2, 2)));
}

/// Every entry of an array and of a key-value list is checked, not only the first.
#[test]
fn a_dangling_reference_after_a_valid_entry_of_a_list_is_an_error() {
    let dictionary = dictionary();
    let resolver = resolver(&dictionary);
    let len = dictionary.string_table.len();
    let dangling = index(len);
    let entry = |key_strindex: i32, value: Option<AnyValue>| KeyValue {
        key: String::new(),
        value,
        key_strindex,
    };
    let error = Err(missing(Table::String, dangling, len));

    // A key after a valid entry, a value after a valid entry, and the last of three array
    // entries.
    assert_eq!(
        resolver.check_value(&list(vec![
            entry(1, Some(text_at(1))),
            entry(dangling, None)
        ])),
        error
    );
    assert_eq!(
        resolver.check_value(&list(vec![
            entry(1, Some(text_at(1))),
            entry(1, Some(text_at(dangling))),
        ])),
        error
    );
    assert_eq!(
        resolver.check_value(&array(vec![text_at(1), int(7), text_at(dangling)])),
        error
    );
    // The same values with the last reference in range are accepted.
    let last = index(len - 1);
    assert_eq!(
        resolver.check_value(&list(vec![entry(1, Some(text_at(1))), entry(last, None)])),
        Ok(())
    );
    assert_eq!(
        resolver.check_value(&list(vec![
            entry(1, Some(text_at(1))),
            entry(1, Some(text_at(last))),
        ])),
        Ok(())
    );
    assert_eq!(
        resolver.check_value(&array(vec![text_at(1), int(7), text_at(last)])),
        Ok(())
    );
}

/// A stack's locations and a location's frames can be read on their own, so a caller can
/// read each location once however many stacks name it.
#[test]
fn a_stack_gives_its_locations_and_a_location_its_frames() {
    let dictionary = dictionary();
    let resolver = resolver(&dictionary);
    assert_eq!(resolver.stack(0), Ok(&[][..]));
    assert_eq!(
        resolver.stack(1),
        Ok(dictionary.stack_table[1].location_indices.as_slice())
    );
    let len = dictionary.stack_table.len();
    assert_eq!(
        resolver.stack(index(len)),
        Err(missing(Table::Stack, index(len), len))
    );

    // The frames of each location of stack 1, appended in order, are the stack's frames.
    let mut frames = Vec::new();
    for location in resolver.stack(1).expect("stack 1") {
        resolver
            .location_frames(*location, LIMIT, &mut frames)
            .expect("the location resolves");
    }
    assert_eq!(Ok(frames), resolver.frames(1, LIMIT));

    // The limit is on what `frames` holds after the call, also when it already holds more.
    let mut held = resolver.frames(1, LIMIT).expect("stack 1");
    let before = held.len();
    assert!(before >= 2);
    assert_eq!(
        resolver.location_frames(0, before, &mut held),
        Err(ReferenceError::TooManyFrames { limit: before })
    );
    assert_eq!(
        resolver.location_frames(0, 1, &mut held),
        Err(ReferenceError::TooManyFrames { limit: 1 })
    );
    assert_eq!(resolver.location_frames(0, before + 1, &mut held), Ok(()));
    assert_eq!(held.len(), before + 1);
}

/// The zero entry is "one with all default field values". The `OpenTelemetry` Collector
/// (0.167.0) writes the zero attribute as `{"value": {}}`: a value that is present and has
/// nothing set. That is the zero entry, and so is a link whose ids are all zero bytes; an
/// entry that sets anything is not.
#[test]
fn a_zero_entry_may_hold_an_empty_value_or_all_zero_ids() {
    type Change = fn(&mut ProfilesDictionary);
    let empty_value = KeyValueAndUnit {
        key_strindex: 0,
        value: Some(AnyValue { value: None }),
        unit_strindex: 0,
    };
    let zero_ids = Link {
        trace_id: vec![0; 16],
        span_id: vec![0; 8],
    };
    let dictionary = ProfilesDictionary {
        string_table: vec![String::new(), "thread.name".to_string()],
        attribute_table: vec![
            empty_value.clone(),
            KeyValueAndUnit {
                key_strindex: 1,
                value: Some(text("worker-1")),
                unit_strindex: 0,
            },
            // The zero entry again, under index 2.
            empty_value,
        ],
        link_table: vec![zero_ids.clone(), zero_ids],
        ..ProfilesDictionary::default()
    };
    let resolver = Dictionary::new(Some(&dictionary)).expect("each table starts with zero");
    let attributes = resolver
        .attributes(&[0, 1, 2])
        .expect("every index resolves");
    assert_eq!(
        attributes
            .iter()
            .map(|attribute| attribute.key)
            .collect::<Vec<_>>(),
        vec!["thread.name"]
    );
    assert_eq!(resolver.link(1), Ok(None));

    // An entry that sets a key, a unit, a value or an id is not the zero entry.
    let cases: [(Change, Table); 5] = [
        (|d| d.attribute_table[0].key_strindex = 1, Table::Attribute),
        (|d| d.attribute_table[0].unit_strindex = 1, Table::Attribute),
        (
            |d| d.attribute_table[0].value = Some(text("")),
            Table::Attribute,
        ),
        (|d| d.link_table[0].trace_id = vec![0, 1], Table::Link),
        (|d| d.link_table[0].span_id = vec![1], Table::Link),
    ];
    for (change, table) in cases {
        let mut altered = dictionary.clone();
        change(&mut altered);
        assert_eq!(
            Dictionary::new(Some(&altered)).err(),
            Some(DictionaryError::NoZeroEntry { table })
        );
    }
}

/// An error repeats a bounded part of what the sender wrote: an attribute key can be of any
/// size, and a caller may keep the error for every attribute that names it.
#[test]
fn an_ambiguous_key_is_reported_cut_to_64_characters() {
    let dictionary = dictionary();
    let resolver = resolver(&dictionary);
    let long = KeyValue {
        key: "k".repeat(1000),
        value: None,
        key_strindex: 1,
    };
    assert_eq!(
        resolver.key(&long),
        Err(ReferenceError::AmbiguousKey {
            key: format!("{}…", "k".repeat(64)),
            key_strindex: 1,
        })
    );
    let short = KeyValue {
        key: "é".repeat(64),
        value: None,
        key_strindex: 1,
    };
    assert_eq!(
        resolver.key(&short),
        Err(ReferenceError::AmbiguousKey {
            key: "é".repeat(64),
            key_strindex: 1,
        })
    );
}

/// One attribute is read as the lists that name it read it: index 0, and an entry that says
/// nothing, name no attribute.
#[test]
fn one_attribute_is_read_as_a_list_reads_it() {
    let dictionary = dictionary();
    let resolver = resolver(&dictionary);
    assert_eq!(resolver.attribute(0), Ok(None));
    let len = dictionary.attribute_table.len();
    assert_eq!(
        resolver.attribute(index(len)),
        Err(missing(Table::Attribute, index(len), len))
    );
    // The two attributes of the dictionary, as it writes them: a key, a value as sent (the
    // first a reference into the string table), and a unit.
    let (thread, size) = (text_at(10), int(128));
    assert_eq!(
        resolver.attribute(1),
        Ok(Some(Attribute {
            key: "thread.name",
            value: Some(&thread),
            unit: "",
        }))
    );
    assert_eq!(
        resolver.attribute(2),
        Ok(Some(Attribute {
            key: "allocation_size",
            value: Some(&size),
            unit: "bytes",
        }))
    );
    // A list reads each index it names the same way, in its order, and skips index 0.
    assert_eq!(
        resolver.attributes(&[2, 0, 1, 2]),
        Ok(vec![
            Attribute {
                key: "allocation_size",
                value: Some(&size),
                unit: "bytes",
            },
            Attribute {
                key: "thread.name",
                value: Some(&thread),
                unit: "",
            },
            Attribute {
                key: "allocation_size",
                value: Some(&size),
                unit: "bytes",
            },
        ])
    );
}
