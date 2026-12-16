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

//! prost's sequential decode of an OTLP logs export against [`otlp_logs_decode::decode_export`],
//! for exports shaped like a service's request logs: one resource, one scope, a text body and
//! ten attributes per record. As in `spiced`, memory comes from snmalloc and each decoded export is
//! dropped on another thread than the one that decoded it (`spiced`'s batch build drops it on a
//! rayon worker), so the cost of freeing records allocated elsewhere lands where it does there.

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, SamplingMode, criterion_group, criterion_main};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;

#[global_allocator]
static ALLOC: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

fn string(key: &str, value: String) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value)),
        }),
        key_strindex: 0,
    }
}

fn int(key: &str, value: i64) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::IntValue(value)),
        }),
        key_strindex: 0,
    }
}

fn export(records: u64) -> Vec<u8> {
    let log_records = (0..records)
        .map(|i| LogRecord {
            time_unix_nano: 1_764_000_000_000_000_000 + i * 1_000,
            observed_time_unix_nano: 1_764_000_000_000_000_000 + i * 1_000 + 7,
            severity_number: 9,
            severity_text: "INFO".to_string(),
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue(format!(
                    "GET /api/v1/orders/{i} 200 {}ms user=u{} region=us-west-2 request handled by checkout pod",
                    i % 500,
                    i % 9_973
                ))),
            }),
            attributes: vec![
                string("http.method", "GET".to_string()),
                string("http.route", format!("/api/v1/orders/{}", i % 50)),
                int("http.status_code", [200, 200, 200, 404, 500][usize::try_from(i % 5).unwrap_or_default()]),
                int("duration_ms", i64::try_from(i % 500).unwrap_or_default()),
                string("k8s.pod.name", format!("checkout-{}", i % 32)),
                string("k8s.namespace.name", "prod".to_string()),
                string("user.id", format!("u{}", i % 9_973)),
                string("client.address", format!("10.0.{}.{}", i % 256, (i * 7) % 256)),
                string("error.type", String::new()),
                int("retry", i64::try_from(i % 3).unwrap_or_default()),
            ],
            dropped_attributes_count: 0,
            flags: 1,
            trace_id: (u128::from(i) + 1).to_le_bytes().to_vec(),
            span_id: (i + 1).to_le_bytes().to_vec(),
            event_name: String::new(),
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![
                    string("service.name", "checkout".to_string()),
                    string("host.name", "node-17".to_string()),
                    string("cloud.region", "us-west-2".to_string()),
                ],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "checkout.http".to_string(),
                    version: "1.4.0".to_string(),
                    attributes: Vec::new(),
                    dropped_attributes_count: 0,
                }),
                log_records,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

/// The time to decode `body` `iters` times, each export dropped on a thread of its own.
fn decode_dropping_elsewhere<T: Send + 'static>(
    iters: u64,
    body: &[u8],
    decode: impl Fn(&[u8]) -> T,
) -> Duration {
    let (tx, rx) = std::sync::mpsc::channel::<T>();
    let dropper = std::thread::spawn(move || rx.into_iter().for_each(drop));
    let start = Instant::now();
    for _ in 0..iters {
        let _ = tx.send(decode(black_box(body)));
    }
    let elapsed = start.elapsed();
    drop(tx);
    let _ = dropper.join();
    elapsed
}

fn decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("decode_logs_export");
    // Flat sampling with 1,000 samples, so a P99 over the samples has ten samples beyond it.
    group
        .sampling_mode(SamplingMode::Flat)
        .sample_size(1_000)
        .measurement_time(Duration::from_secs(15));
    for records in [1_000_u64, 3_000, 5_000, 20_000] {
        let body = export(records);
        group.bench_with_input(BenchmarkId::new("prost", records), &body, |b, body| {
            b.iter_custom(|iters| {
                decode_dropping_elsewhere(iters, body, |body: &[u8]| {
                    ExportLogsServiceRequest::decode(body)
                })
            });
        });
        group.bench_with_input(
            BenchmarkId::new("decode_export", records),
            &body,
            |b, body| {
                b.iter_custom(|iters| {
                    decode_dropping_elsewhere(iters, body, otlp_logs_decode::decode_export)
                });
            },
        );
    }
    group.finish();
}

criterion_group!(benches, decode);
criterion_main!(benches);
