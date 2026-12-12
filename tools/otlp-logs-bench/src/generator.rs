/*
Copyright 2026 The Spice.ai OSS Authors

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

use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::fmt::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

const TEMPLATES: &[&str] = &[
    "Handled HTTP POST /v2/orders request from edge gateway status=200 latency_ms=14 region=us-east-1 pool=primary",
    "Completed cache lookup for session payload hit=true shard=12 bytes=4096 upstream=checkout-api",
    "Retrying downstream RPC to inventory-service attempt=2 backoff_ms=120 circuit=half_open",
    "Connection pool saturation warning active=94 idle=6 wait_queue=18 db=orders-replica-2",
    "Failed to validate payment authorization token err=deadline_exceeded upstream=billing-gateway retryable=true",
    "Flushed telemetry batch to sink queue depth=42 compression=zstd records=512",
];

pub struct PreEncodedBatch {
    pub payload: Bytes,
    pub rows: u64,
    pub raw_bytes: u64,
}

/// Pre-built, pre-encoded OTLP protobuf ring buffer.
///
/// Building and protobuf-encoding all batches once before the timed run starts removes
/// generator CPU and heap allocation from the hot writer loop.
pub struct PreBuiltBatchRing {
    batches: Vec<PreEncodedBatch>,
}

impl PreBuiltBatchRing {
    #[must_use]
    pub fn build(
        seed: u64,
        ring_size: usize,
        batch_size: usize,
        services: usize,
        needle_token: &str,
    ) -> Self {
        let count = ring_size.max(1);
        let mut batches = Vec::with_capacity(count);
        for slot in 0..count {
            let mut batch_gen =
                LogBatchGenerator::new(seed, slot, services, needle_token.to_string());
            let batch = batch_gen.next_batch(batch_size);
            let encoded = batch.request.encode_to_vec();
            batches.push(PreEncodedBatch {
                payload: Bytes::from(encoded),
                rows: batch.rows,
                raw_bytes: batch.raw_bytes,
            });
        }
        Self { batches }
    }

    #[must_use]
    pub fn from_batches(batches: Vec<PreEncodedBatch>) -> Self {
        Self { batches }
    }

    #[must_use]
    pub fn get(&self, index: usize) -> &PreEncodedBatch {
        &self.batches[index % self.batches.len()]
    }
}

pub struct GeneratedBatch {
    pub request: ExportLogsServiceRequest,
    pub rows: u64,
    pub raw_bytes: u64,
    pub sampled_trace_id: Option<String>,
}

pub struct LogBatchGenerator {
    rng: StdRng,
    services: usize,
    needle_token: String,
    writer_id: usize,
    seq: u64,
}

impl LogBatchGenerator {
    #[must_use]
    pub fn new(seed: u64, writer_id: usize, services: usize, needle_token: String) -> Self {
        let mixed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add((writer_id as u64 + 1).wrapping_mul(1_442_695_040_888_963_407));
        Self {
            rng: StdRng::seed_from_u64(mixed),
            services: services.max(1),
            needle_token,
            writer_id,
            seq: 0,
        }
    }

    pub fn next_batch(&mut self, batch_size: usize) -> GeneratedBatch {
        let now_ns = now_unix_nanos();
        let group_count = 4.min(self.services).min(batch_size.max(1));
        let per_group = batch_size / group_count;
        let remainder = batch_size % group_count;

        let mut resource_logs = Vec::with_capacity(group_count);
        let mut raw_bytes: u64 = 0;
        let mut sampled_trace_id = None;

        for g in 0..group_count {
            let count = per_group + usize::from(g < remainder);
            // Guarantee svc-07 gets regular traffic for Q1/Q2 queries.
            let svc_idx = if g == 0 && self.services > 7 && self.seq.is_multiple_of(8) {
                7
            } else {
                self.rng.random_range(0..self.services)
            };
            let svc_name = format!("svc-{svc_idx:02}");
            let mut log_records = Vec::with_capacity(count);

            for i in 0..count {
                self.seq += 1;
                let roll: u8 = self.rng.random_range(0..100);
                let (sev_num, sev_text) = if roll < 90 {
                    (9, "INFO")
                } else if roll < 98 {
                    (13, "WARN")
                } else {
                    (17, "ERROR")
                };

                let tpl = TEMPLATES[self.rng.random_range(0..TEMPLATES.len())];
                let inject_needle = svc_idx == 7 && self.seq.is_multiple_of(250);
                let body = if inject_needle {
                    format!(
                        "{tpl} req_id=w{}-{} {} tenant=t-{svc_idx:02}",
                        self.writer_id, self.seq, self.needle_token
                    )
                } else {
                    format!(
                        "{tpl} req_id=w{}-{} tenant=t-{svc_idx:02}",
                        self.writer_id, self.seq
                    )
                };

                let mut trace_bytes = [0u8; 16];
                trace_bytes[0..8].copy_from_slice(&(self.writer_id as u64).to_be_bytes());
                trace_bytes[8..16].copy_from_slice(&self.seq.to_be_bytes());
                let span_bytes = self.seq.to_be_bytes().to_vec();

                if sampled_trace_id.is_none() && i == 0 && g == 0 {
                    sampled_trace_id = Some(hex_encode(&trace_bytes));
                }

                // Approximate JSON-equivalent raw log size (body + service + envelope fields).
                raw_bytes += (body.len() + svc_name.len() + 96) as u64;

                log_records.push(LogRecord {
                    time_unix_nano: now_ns.saturating_add(i as u64),
                    observed_time_unix_nano: now_ns.saturating_add(i as u64),
                    severity_number: sev_num,
                    severity_text: sev_text.to_string(),
                    body: Some(AnyValue {
                        value: Some(any_value::Value::StringValue(body)),
                    }),
                    attributes: vec![
                        kv("http.method", "POST"),
                        kv("env", "bench"),
                        kv("writer", &format!("w{}", self.writer_id)),
                    ],
                    trace_id: trace_bytes.to_vec(),
                    span_id: span_bytes,
                    flags: 1,
                    event_name: String::new(),
                    ..LogRecord::default()
                });
            }

            resource_logs.push(ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![
                        kv("service.name", &svc_name),
                        kv("deployment.environment", "local-bench"),
                    ],
                    ..Resource::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records,
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            });
        }

        GeneratedBatch {
            request: ExportLogsServiceRequest { resource_logs },
            rows: batch_size as u64,
            raw_bytes,
            sampled_trace_id,
        }
    }
}

#[must_use]
pub fn single_probe_request(
    trace_bytes: [u8; 16],
    service: &str,
    token: &str,
) -> ExportLogsServiceRequest {
    let now_ns = now_unix_nanos();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![kv("service.name", service)],
                ..Resource::default()
            }),
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    time_unix_nano: now_ns,
                    observed_time_unix_nano: now_ns,
                    severity_number: 17,
                    severity_text: "ERROR".to_string(),
                    body: Some(AnyValue {
                        value: Some(any_value::Value::StringValue(format!(
                            "freshness probe record {token}"
                        ))),
                    }),
                    attributes: vec![kv("probe", "true")],
                    trace_id: trace_bytes.to_vec(),
                    span_id: vec![1, 2, 3, 4, 5, 6, 7, 8],
                    flags: 1,
                    ..LogRecord::default()
                }],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    }
}

#[must_use]
pub fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

#[must_use]
pub fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1_765_000_000_000_000_000, |d| {
            u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
        })
}

fn kv(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(v.to_string())),
        }),
        ..KeyValue::default()
    }
}
