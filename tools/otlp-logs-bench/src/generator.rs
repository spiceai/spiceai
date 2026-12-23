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

use anyhow::{Result, bail};
use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use prost::encoding::{WireType, decode_key, decode_varint};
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

/// An encoded export request whose rows get their times when it is sent.
pub struct PreEncodedBatch {
    payload: Vec<u8>,
    /// Where each row's times are in `payload`, and how long after the batch's first
    /// row each of them is.
    times: Vec<(usize, u64)>,
    pub rows: u64,
    pub raw_bytes: u64,
}

impl PreEncodedBatch {
    pub fn new(request: &ExportLogsServiceRequest, rows: u64, raw_bytes: u64) -> Result<Self> {
        let payload = request.encode_to_vec();
        let mut times = Vec::new();
        find_times(&payload, 0, LOG_RECORD_PATH, &mut times)?;
        let first = times.iter().map(|(_, time)| *time).min().unwrap_or(0);
        for (_, time) in &mut times {
            *time -= first;
        }
        Ok(Self {
            payload,
            times,
            rows,
            raw_bytes,
        })
    }

    /// The request to send, with its first row at `now_ns`.
    #[must_use]
    pub fn payload_at(&self, now_ns: u64) -> Bytes {
        let mut payload = self.payload.clone();
        for (at, after) in &self.times {
            let time = now_ns.saturating_add(*after);
            payload[*at..*at + size_of::<u64>()].copy_from_slice(&time.to_le_bytes());
        }
        payload.into()
    }
}

/// The field numbers that lead from an `ExportLogsServiceRequest` to its log records:
/// `resource_logs`, `scope_logs`, `log_records`.
const LOG_RECORD_PATH: &[u32] = &[1, 2, 2];
/// `time_unix_nano` and `observed_time_unix_nano` of a log record.
const TIME_FIELDS: [u32; 2] = [1, 11];

/// Adds the position and the value of each time field in `message`, which starts at
/// `start` in the payload and holds log records at `path`.
fn find_times(
    message: &[u8],
    start: usize,
    path: &[u32],
    times: &mut Vec<(usize, u64)>,
) -> Result<()> {
    let mut rest = message;
    while !rest.is_empty() {
        let (field, wire_type) = decode_key(&mut rest)?;
        let len = match wire_type {
            WireType::Varint => {
                decode_varint(&mut rest)?;
                0
            }
            WireType::SixtyFourBit => size_of::<u64>(),
            WireType::ThirtyTwoBit => size_of::<u32>(),
            WireType::LengthDelimited => {
                usize::try_from(decode_varint(&mut rest)?).unwrap_or(usize::MAX)
            }
            WireType::StartGroup | WireType::EndGroup => 0,
        };
        let at = message.len() - rest.len();
        let Some((value, after)) = rest.split_at_checked(len) else {
            bail!("a field is longer than its message");
        };
        rest = after;
        match path {
            [next, deeper @ ..] if field == *next => find_times(value, start + at, deeper, times)?,
            [] if TIME_FIELDS.contains(&field) => {
                if let Ok(time) = value.try_into() {
                    times.push((start + at, u64::from_le_bytes(time)));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Pre-built, pre-encoded OTLP protobuf ring buffer.
///
/// Building and protobuf-encoding all batches once before the timed run starts keeps
/// generator CPU out of the hot writer loop. The batches repeat when a run sends more
/// than the ring holds, so [`PreEncodedBatch::payload_at`] stamps the rows of each send.
pub struct PreBuiltBatchRing {
    batches: Vec<PreEncodedBatch>,
}

impl PreBuiltBatchRing {
    pub fn build(
        seed: u64,
        ring_size: usize,
        batch_size: usize,
        services: usize,
        needle_token: &str,
    ) -> Result<Self> {
        let count = ring_size.max(1);
        let mut batches = Vec::with_capacity(count);
        for slot in 0..count {
            let mut batch_gen =
                LogBatchGenerator::new(seed, slot, services, needle_token.to_string());
            let batch = batch_gen.next_batch(batch_size);
            batches.push(PreEncodedBatch::new(
                &batch.request,
                batch.rows,
                batch.raw_bytes,
            )?);
        }
        Ok(Self { batches })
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Every row of `payload`, with its two times.
    fn rows(payload: Bytes) -> Vec<(u64, u64, LogRecord)> {
        let request = ExportLogsServiceRequest::decode(payload).expect("a valid request");
        let scopes = request.resource_logs.into_iter().flat_map(|r| r.scope_logs);
        scopes
            .flat_map(|scope| scope.log_records)
            .map(|mut row| {
                let time = std::mem::take(&mut row.time_unix_nano);
                (time, std::mem::take(&mut row.observed_time_unix_nano), row)
            })
            .collect()
    }

    #[test]
    fn a_batch_sent_again_has_the_time_of_that_send_and_the_same_rows() {
        let ring = PreBuiltBatchRing::build(7, 2, 10, 2, "NEEDLE").expect("ring");
        let sends = [1_800_000_000_000_000_000, 1_800_000_060_000_000_123];
        let [first, again] = sends.map(|now| rows(ring.get(1).payload_at(now)));
        assert_eq!(first.len(), 10);
        for (now, rows) in sends.into_iter().zip([&first, &again]) {
            // Two services with five rows each, a nanosecond apart.
            let times: Vec<_> = rows.iter().map(|(time, _, _)| time - now).collect();
            assert_eq!(times, [0, 1, 2, 3, 4, 0, 1, 2, 3, 4]);
            assert!(rows.iter().all(|(time, observed, _)| time == observed));
        }
        for ((_, _, first), (_, _, again)) in first.iter().zip(&again) {
            assert_eq!(first, again);
        }
    }
}
