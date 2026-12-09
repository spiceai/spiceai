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

//! Differential tests: every body decodes through [`decode_export`] to exactly what prost's
//! `ExportLogsServiceRequest::decode` returns for it (compared as re-encoded bytes, so `NaN` and
//! negative zero compare by their bits), and the parallel path runs whenever it should.

#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "the generator draws fields of every width from one u64 stream"
)]

use super::*;
use opentelemetry_proto::tonic::common::v1::{
    ArrayValue, EntityRef, InstrumentationScope, KeyValueList,
};
use opentelemetry_proto::tonic::resource::v1::Resource;

/// The parallel threshold the differential cases decode at, low enough that thousands of them stay
/// fast; `small_and_empty_exports_decode_with_prost` checks [`PARALLEL_MIN_RECORDS`] itself.
const MIN_RECORDS: usize = 512;

/// `SplitMix64`: a small seeded generator, so every failure names the seed that reproduces it.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(n as u64)).expect("fits")
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn string(&mut self) -> String {
        const WORDS: [&str; 8] = [
            "", "svc", "GET /api", "timeout", "é", "日本", "a\"b\\c", "\n\t",
        ];
        let words = self.index(4);
        (0..words)
            .map(|_| WORDS[self.index(WORDS.len())])
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn bytes(&mut self, max: usize) -> Vec<u8> {
        let len = self.index(max + 1);
        (0..len).map(|_| (self.next() & 0xff) as u8).collect()
    }

    fn double(&mut self) -> f64 {
        match self.below(6) {
            0 => f64::NAN,
            1 => -0.0,
            2 => f64::INFINITY,
            3 => f64::NEG_INFINITY,
            _ => f64::from_bits(self.next()),
        }
    }

    fn any_value(&mut self, depth: usize) -> AnyValue {
        let leaf = depth == 0 || self.chance(70);
        let value = match if leaf {
            self.below(7)
        } else {
            7 + self.below(2)
        } {
            0 => None,
            1 => Some(any_value::Value::StringValue(self.string())),
            2 => Some(any_value::Value::BoolValue(self.chance(50))),
            3 => Some(any_value::Value::IntValue(self.next() as i64)),
            4 => Some(any_value::Value::DoubleValue(self.double())),
            5 => Some(any_value::Value::BytesValue(self.bytes(12))),
            6 => Some(any_value::Value::StringValueStrindex(self.next() as i32)),
            7 => Some(any_value::Value::ArrayValue(ArrayValue {
                values: (0..self.index(4))
                    .map(|_| self.any_value(depth - 1))
                    .collect(),
            })),
            _ => Some(any_value::Value::KvlistValue(KeyValueList {
                values: self.attributes(depth - 1),
            })),
        };
        AnyValue { value }
    }

    fn attributes(&mut self, depth: usize) -> Vec<KeyValue> {
        (0..self.index(6))
            .map(|_| KeyValue {
                key: self.string(),
                value: (!self.chance(10)).then(|| self.any_value(depth)),
                key_strindex: if self.chance(10) {
                    self.next() as i32
                } else {
                    0
                },
            })
            .collect()
    }

    fn id(&mut self, len: usize) -> Vec<u8> {
        match self.below(4) {
            0 => Vec::new(),
            1 => vec![0; len],
            2 => self.bytes(len + 3),
            _ => (0..len).map(|_| (self.next() & 0xff) as u8).collect(),
        }
    }

    fn record(&mut self, depth: usize) -> LogRecord {
        LogRecord {
            time_unix_nano: if self.chance(20) { 0 } else { self.next() },
            observed_time_unix_nano: if self.chance(30) { 0 } else { self.next() },
            severity_number: (self.next() % 30) as i32 - 2,
            severity_text: self.string(),
            body: (!self.chance(10)).then(|| self.any_value(depth)),
            attributes: self.attributes(depth),
            dropped_attributes_count: self.below(3) as u32,
            flags: self.next() as u32,
            trace_id: self.id(16),
            span_id: self.id(8),
            event_name: self.string(),
        }
    }

    fn export(&mut self, records: usize, depth: usize) -> ExportLogsServiceRequest {
        let resources = 1 + self.index(3);
        let mut remaining = records;
        let resource_logs = (0..resources)
            .map(|r| {
                let scopes = 1 + self.index(3);
                ResourceLogs {
                    resource: (!self.chance(10)).then(|| Resource {
                        attributes: self.attributes(depth),
                        dropped_attributes_count: self.below(2) as u32,
                        entity_refs: (0..self.index(2))
                            .map(|_| EntityRef {
                                schema_url: self.string(),
                                r#type: self.string(),
                                id_keys: vec![self.string()],
                                description_keys: vec![self.string()],
                            })
                            .collect(),
                    }),
                    scope_logs: (0..scopes)
                        .map(|s| {
                            let last = r + 1 == resources && s + 1 == scopes;
                            let n = if last {
                                remaining
                            } else {
                                self.index(remaining + 1)
                            };
                            remaining -= n;
                            ScopeLogs {
                                scope: (!self.chance(10)).then(|| InstrumentationScope {
                                    name: self.string(),
                                    version: self.string(),
                                    attributes: self.attributes(depth),
                                    dropped_attributes_count: self.below(2) as u32,
                                }),
                                log_records: (0..n).map(|_| self.record(depth)).collect(),
                                schema_url: self.string(),
                            }
                        })
                        .collect(),
                    schema_url: self.string(),
                }
            })
            .collect();
        ExportLogsServiceRequest { resource_logs }
    }
}

/// prost's answer for `body`, as comparable text: the re-encoded message, or the error.
fn prost_answer(body: &[u8]) -> Result<Vec<u8>, String> {
    ExportLogsServiceRequest::decode(body)
        .map(|request| request.encode_to_vec())
        .map_err(|error| error.to_string())
}

fn our_answer(body: &[u8]) -> Result<Vec<u8>, String> {
    decode_export_from(body, MIN_RECORDS)
        .map(|request| request.encode_to_vec())
        .map_err(|error| error.to_string())
}

/// Asserts `body` decodes as prost decodes it, and whether the parallel path took it.
fn assert_agrees(body: &[u8], parallel: bool, case: &str) {
    assert_eq!(
        our_answer(body),
        prost_answer(body),
        "{case}: decode_export differs from prost"
    );
    assert_eq!(
        decode_parallel_from(body, MIN_RECORDS).is_some(),
        parallel,
        "{case}: expected the parallel path to {}run",
        if parallel { "" } else { "not " }
    );
}

fn key(number: u32, wire_type: u64) -> Vec<u8> {
    varint((u64::from(number) << 3) | wire_type)
}

fn varint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return out;
        }
        out.push(byte | 0x80);
    }
}

fn len_field(number: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = key(number, WIRE_LEN);
    out.extend(varint(payload.len() as u64));
    out.extend_from_slice(payload);
    out
}

/// One unknown field of each wire type prost skips: varint, fixed64, length-delimited, fixed32.
fn unknown_fields(number: u32) -> Vec<u8> {
    let mut out = key(number, WIRE_VARINT);
    out.extend(varint(300));
    out.extend(key(number + 1, WIRE_FIXED64));
    out.extend([1, 2, 3, 4, 5, 6, 7, 8]);
    out.extend(len_field(number + 2, b"\xff\x00junk"));
    out.extend(key(number + 3, WIRE_FIXED32));
    out.extend([9, 9, 9, 9]);
    out
}

fn records(rng: &mut Rng, n: usize) -> Vec<Vec<u8>> {
    (0..n).map(|_| rng.record(3).encode_to_vec()).collect()
}

#[test]
fn random_exports_decode_as_prost_does() {
    for seed in 0..120_u64 {
        let mut rng = Rng(seed);
        let n = match seed % 4 {
            0 => rng.index(MIN_RECORDS),
            _ => MIN_RECORDS + rng.index(2_000),
        };
        let depth = 1 + rng.index(6);
        let body = rng.export(n, depth).encode_to_vec();
        assert_agrees(
            &body,
            n >= MIN_RECORDS,
            &format!("seed {seed} ({n} records, depth {depth})"),
        );
    }
}

#[test]
fn repeated_reordered_and_unknown_fields_merge_as_prost_merges_them() {
    let mut rng = Rng(7);
    let resource_a = Resource {
        attributes: rng.attributes(2),
        dropped_attributes_count: 1,
        entity_refs: Vec::new(),
    }
    .encode_to_vec();
    let resource_b = Resource {
        attributes: rng.attributes(2),
        dropped_attributes_count: 0,
        entity_refs: Vec::new(),
    }
    .encode_to_vec();
    let scope_a = InstrumentationScope {
        name: "first".into(),
        version: "1".into(),
        attributes: rng.attributes(2),
        dropped_attributes_count: 2,
    }
    .encode_to_vec();
    let scope_b = InstrumentationScope {
        name: "second".into(),
        version: String::new(),
        attributes: Vec::new(),
        dropped_attributes_count: 0,
    }
    .encode_to_vec();
    // A scope whose records are split around a repeated scope, schema URL and unknown fields.
    let mut scope_logs = Vec::new();
    scope_logs.extend(unknown_fields(10));
    for (i, record) in records(&mut rng, 700).iter().enumerate() {
        if i == 3 {
            scope_logs.extend(len_field(1, &scope_a));
            scope_logs.extend(len_field(3, b"schema-1"));
        }
        if i == 400 {
            scope_logs.extend(len_field(1, &scope_b));
            scope_logs.extend(unknown_fields(20));
            scope_logs.extend(len_field(3, b"schema-2"));
        }
        scope_logs.extend(len_field(2, record));
    }
    let mut resource_logs = Vec::new();
    resource_logs.extend(len_field(3, b"resource-schema-1"));
    resource_logs.extend(len_field(2, &scope_logs));
    resource_logs.extend(len_field(1, &resource_a));
    resource_logs.extend(unknown_fields(30));
    resource_logs.extend(len_field(2, &scope_logs));
    resource_logs.extend(len_field(1, &resource_b));
    resource_logs.extend(len_field(3, b"resource-schema-2"));
    let mut body = unknown_fields(40);
    body.extend(len_field(1, &resource_logs));
    body.extend(unknown_fields(50));
    body.extend(len_field(1, &resource_logs));
    assert_agrees(&body, true, "repeated, reordered and unknown fields");
}

#[test]
fn bodies_the_walk_cannot_vouch_for_decode_with_prost() {
    let mut rng = Rng(11);
    let mut scope_logs = Vec::new();
    for record in records(&mut rng, 600) {
        scope_logs.extend(len_field(2, &record));
    }
    let wrap = |scope_logs: &[u8]| len_field(1, &len_field(2, scope_logs));

    // `log_records` framed as a varint: prost rejects it.
    let mut wrong_wire = scope_logs.clone();
    wrong_wire.extend(key(2, WIRE_VARINT));
    wrong_wire.extend(varint(1));
    assert_agrees(&wrap(&wrong_wire), false, "log_records as a varint");

    // An unknown group (start and end): prost skips it, the walk declines it.
    let mut group = scope_logs.clone();
    group.extend(key(9, 3));
    group.extend(key(10, WIRE_VARINT));
    group.extend(varint(5));
    group.extend(key(9, 4));
    assert_agrees(&wrap(&group), false, "unknown group");

    // An undefined wire type.
    let mut undefined = scope_logs.clone();
    undefined.extend(key(9, 7));
    assert_agrees(&wrap(&undefined), false, "wire type 7");

    // Field number 0 and a key above u32::MAX.
    let mut zero = scope_logs.clone();
    zero.push(0);
    zero.extend(varint(1));
    assert_agrees(&wrap(&zero), false, "field number 0");
    let mut big_key = scope_logs.clone();
    big_key.extend(varint((1_u64 << 33) | WIRE_VARINT));
    big_key.extend(varint(1));
    assert_agrees(&wrap(&big_key), false, "key above u32::MAX");

    // A varint of eleven bytes, and one whose tenth byte overflows 64 bits.
    let mut long_varint = scope_logs.clone();
    long_varint.extend(key(9, WIRE_VARINT));
    long_varint.extend([0x80; 10]);
    long_varint.push(0);
    assert_agrees(&wrap(&long_varint), false, "eleven-byte varint");
    let mut overflow = scope_logs.clone();
    overflow.extend(key(9, WIRE_VARINT));
    overflow.extend([0xff; 9]);
    overflow.push(0x02);
    assert_agrees(&wrap(&overflow), false, "varint past 64 bits");
    // The largest valid varint is still read.
    let mut max_varint = scope_logs.clone();
    max_varint.extend(key(9, WIRE_VARINT));
    max_varint.extend([0xff; 9]);
    max_varint.push(0x01);
    assert_agrees(&wrap(&max_varint), true, "u64::MAX varint");

    // A length past the end.
    let mut past_end = scope_logs.clone();
    past_end.extend(key(9, WIRE_LEN));
    past_end.extend(varint(1_000));
    past_end.extend([1, 2, 3]);
    assert_agrees(&wrap(&past_end), false, "length past the end");

    // A record prost rejects: invalid UTF-8 in severity_text.
    let mut bad_utf8 = scope_logs.clone();
    bad_utf8.extend(len_field(2, &len_field(3, b"\xff\xfe")));
    assert_agrees(&wrap(&bad_utf8), false, "invalid UTF-8 in a record");

    // Invalid UTF-8 in the scope's schema URL, outside any record.
    let mut bad_schema = scope_logs.clone();
    bad_schema.extend(len_field(3, b"\xc3\x28"));
    assert_agrees(&wrap(&bad_schema), false, "invalid UTF-8 in schema_url");

    // A fixed64 field cut short at the end of the body.
    let mut short_fixed = scope_logs;
    short_fixed.extend(key(9, WIRE_FIXED64));
    short_fixed.extend([1, 2, 3]);
    assert_agrees(&wrap(&short_fixed), false, "truncated fixed64");
}

/// An `AnyValue` nested `levels` deep: key-value lists around a string.
fn nested(levels: usize) -> AnyValue {
    let mut value = AnyValue {
        value: Some(any_value::Value::StringValue("leaf".into())),
    };
    for level in 1..levels {
        value = if level % 2 == 0 {
            AnyValue {
                value: Some(any_value::Value::ArrayValue(ArrayValue {
                    values: vec![value],
                })),
            }
        } else {
            AnyValue {
                value: Some(any_value::Value::KvlistValue(KeyValueList {
                    values: vec![KeyValue {
                        key: "k".into(),
                        value: Some(value),
                        key_strindex: 0,
                    }],
                })),
            }
        };
    }
    value
}

#[test]
fn deep_values_decode_with_prost_up_to_and_past_its_limit() {
    let mut rng = Rng(13);
    for (levels, parallel) in [
        (MAX_PARALLEL_VALUE_DEPTH, true),
        (MAX_PARALLEL_VALUE_DEPTH + 1, false),
        // Around and past prost's limit of 100 nested messages.
        (40, false),
        (48, false),
        (70, false),
    ] {
        for place in ["body", "attribute", "resource", "scope"] {
            let mut request = rng.export(MIN_RECORDS + 10, 2);
            let deep = nested(levels);
            let resource_logs = &mut request.resource_logs[0];
            match place {
                "body" => resource_logs.scope_logs[0].log_records.push(LogRecord {
                    body: Some(deep),
                    ..LogRecord::default()
                }),
                "attribute" => resource_logs.scope_logs[0].log_records.push(LogRecord {
                    attributes: vec![KeyValue {
                        key: "deep".into(),
                        value: Some(deep),
                        key_strindex: 0,
                    }],
                    ..LogRecord::default()
                }),
                "resource" => {
                    resource_logs
                        .resource
                        .get_or_insert_with(Resource::default)
                        .attributes
                        .push(KeyValue {
                            key: "deep".into(),
                            value: Some(deep),
                            key_strindex: 0,
                        });
                }
                _ => {
                    resource_logs.scope_logs[0]
                        .scope
                        .get_or_insert_with(InstrumentationScope::default)
                        .attributes
                        .push(KeyValue {
                            key: "deep".into(),
                            value: Some(deep),
                            key_strindex: 0,
                        });
                }
            }
            let body = request.encode_to_vec();
            assert_agrees(&body, parallel, &format!("{levels} levels in a {place}"));
        }
    }
    // Past prost's limit both reject the export with prost's message.
    let mut request = rng.export(MIN_RECORDS, 1);
    request.resource_logs[0].scope_logs[0]
        .log_records
        .push(LogRecord {
            body: Some(nested(80)),
            ..LogRecord::default()
        });
    let body = request.encode_to_vec();
    assert!(
        prost_answer(&body)
            .expect_err("80 levels exceed prost's limit")
            .contains("recursion limit"),
        "prost's error names the recursion limit"
    );
    assert_agrees(&body, false, "past prost's recursion limit");
}

#[test]
fn small_and_empty_exports_decode_with_prost() {
    let mut rng = Rng(17);
    assert_agrees(&[], false, "empty body");
    // The production threshold, through the public functions.
    let small = rng.export(PARALLEL_MIN_RECORDS - 1, 2).encode_to_vec();
    assert_eq!(
        decode_export(&small)
            .map(|request| request.encode_to_vec())
            .map_err(|e| e.to_string()),
        prost_answer(&small),
        "one record short of the parallel threshold: decode_export differs from prost"
    );
    assert!(
        decode_parallel(&small).is_none(),
        "one record short of the parallel threshold: the parallel path ran"
    );
    let exact = rng.export(PARALLEL_MIN_RECORDS, 2).encode_to_vec();
    assert_eq!(
        decode_export(&exact)
            .map(|request| request.encode_to_vec())
            .map_err(|e| e.to_string()),
        prost_answer(&exact),
        "exactly the parallel threshold: decode_export differs from prost"
    );
    assert!(
        decode_parallel(&exact).is_some(),
        "exactly the parallel threshold: the parallel path did not run"
    );
}

#[test]
fn truncated_and_mutated_bodies_decode_as_prost_does() {
    let mut rng = Rng(19);
    let body = rng.export(MIN_RECORDS + 88, 3).encode_to_vec();
    for i in 0..400 {
        let cut = rng.index(body.len());
        let truncated = &body[..cut];
        assert_eq!(
            our_answer(truncated),
            prost_answer(truncated),
            "truncation {i} at byte {cut} of {}",
            body.len()
        );
    }
    let mut ran_parallel = 0;
    for i in 0..1_500 {
        let mut mutated = body.clone();
        for _ in 0..=rng.index(3) {
            let at = rng.index(mutated.len());
            match rng.below(3) {
                0 => mutated[at] ^= 1 << rng.below(8),
                1 => mutated[at] = (rng.next() & 0xff) as u8,
                _ => {
                    mutated.insert(at, (rng.next() & 0xff) as u8);
                }
            }
        }
        assert_eq!(
            our_answer(&mutated),
            prost_answer(&mutated),
            "mutation {i} (seed 19)"
        );
        ran_parallel += usize::from(decode_parallel_from(&mutated, MIN_RECORDS).is_some());
    }
    // Most single-byte changes land inside a string or number and still decode; the parallel path
    // must have taken a share of them, or the comparison above checked only the fallback.
    assert!(
        ran_parallel > 100,
        "the parallel path took only {ran_parallel} of 1,500 mutated bodies"
    );
}

/// The values the parallel path reads to decode `body`, from a budget that never runs out.
fn parallel_reads(body: &[u8]) -> usize {
    let budget = ValueBudget::new(usize::MAX);
    assert!(
        decode_parallel_budgeted(body, MIN_RECORDS, &budget).is_some(),
        "the parallel path decodes the body"
    );
    usize::MAX - budget.0.load(Ordering::Relaxed)
}

/// The values prost reads to decode `body` in one sequential pass, counted as the parallel path
/// counts its own reads: one per `advance` or `get_u8` of the body.
fn sequential_reads(body: &[u8]) -> usize {
    let budget = ValueBudget::new(usize::MAX);
    assert!(
        BudgetReader::new(&budget)
            .decode::<ExportLogsServiceRequest>(body)
            .is_some(),
        "prost decodes the body"
    );
    usize::MAX - budget.0.load(Ordering::Relaxed)
}

/// A budgeted parallel decode reads no more values than its budget holds: one short of the values
/// the body needs, it declines whichever task runs short, and with room for every task's unread
/// claim it decodes the body as prost does. It never needs fewer values than a sequential decode
/// reads, so a body it accepts under a bound is one the sequential decode accepts under it too.
#[test]
fn a_budget_bounds_the_values_the_parallel_decode_reads() {
    let mut rng = Rng(23);
    for case in 0..20 {
        let records = MIN_RECORDS + rng.index(MIN_RECORDS);
        let body = rng.export(records, 2).encode_to_vec();
        let needed = parallel_reads(&body);
        let sequential = sequential_reads(&body);
        assert!(
            needed >= sequential,
            "case {case} (seed 23): the parallel path read {needed} values, a sequential decode {sequential}"
        );
        assert!(
            decode_parallel_budgeted(&body, MIN_RECORDS, &ValueBudget::new(needed - 1)).is_none(),
            "case {case} (seed 23): decoded with one value fewer than it reads"
        );
        let decoded = decode_parallel_budgeted(
            &body,
            MIN_RECORDS,
            &ValueBudget::new(needed + MAX_TASKS_PER_EXPORT * BUDGET_CLAIM),
        )
        .expect("decodes within the budget");
        assert_eq!(
            Ok(decoded.encode_to_vec()),
            prost_answer(&body),
            "case {case} (seed 23): the budgeted decode differs from prost"
        );
    }
}
