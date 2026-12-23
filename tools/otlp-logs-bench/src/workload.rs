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

use crate::cluster::LocalCluster;
use crate::corpus;
use crate::generator::{
    LogBatchGenerator, PreBuiltBatchRing, hex_encode, now_unix_nanos, single_probe_request,
};
use crate::metrics::{
    CorrectnessMetrics, ExportSample, FreshnessMetrics, IngestMetrics, LatencySummary,
    NodeCorrectness, QueryMetric,
};
use crate::s3_proxy::{S3OpCounters, S3OpSnapshot};
use anyhow::{Context, Result};
use bytes::{Buf, BufMut, Bytes};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use prost::Message;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tonic::Status;
use tonic::client::Grpc;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::transport::{Channel, Endpoint};

const LOGS_EXPORT_PATH: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";

#[derive(Debug, Clone, Default)]
struct PreEncodedLogsCodec;

#[derive(Debug, Clone, Default)]
struct RawBytesEncoder;

impl Encoder for RawBytesEncoder {
    type Item = Bytes;
    type Error = Status;

    fn encode(
        &mut self,
        item: Self::Item,
        dst: &mut EncodeBuf<'_>,
    ) -> std::result::Result<(), Self::Error> {
        dst.put_slice(&item);
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
struct ExportLogsResponseDecoder;

impl Decoder for ExportLogsResponseDecoder {
    type Item = ExportLogsServiceResponse;
    type Error = Status;

    fn decode(
        &mut self,
        src: &mut DecodeBuf<'_>,
    ) -> std::result::Result<Option<Self::Item>, Self::Error> {
        let len = src.remaining();
        let bytes = src.copy_to_bytes(len);
        ExportLogsServiceResponse::decode(bytes)
            .map(Some)
            .map_err(|err| Status::internal(format!("decode ExportLogsServiceResponse: {err}")))
    }
}

impl Codec for PreEncodedLogsCodec {
    type Encode = Bytes;
    type Decode = ExportLogsServiceResponse;
    type Encoder = RawBytesEncoder;
    type Decoder = ExportLogsResponseDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawBytesEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        ExportLogsResponseDecoder
    }
}

async fn send_pre_encoded_export(
    grpc: &mut Grpc<Channel>,
    payload: Bytes,
) -> std::result::Result<(), Status> {
    grpc.ready()
        .await
        .map_err(|err| Status::unavailable(format!("gRPC channel not ready: {err}")))?;
    let path = http::uri::PathAndQuery::from_static(LOGS_EXPORT_PATH);
    let _ = grpc
        .unary(tonic::Request::new(payload), path, PreEncodedLogsCodec)
        .await?;
    Ok(())
}

/// Upper bound on establishing one OTLP gRPC connection, HTTP/2 handshake included.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Pause between attempts when a writer cannot connect.
const CONNECT_RETRY_DELAY: Duration = Duration::from_millis(200);

/// Connects once to `endpoint`, failing if the connection is not ready within [`CONNECT_TIMEOUT`].
async fn connect_bounded(endpoint: &Endpoint) -> Result<Channel> {
    tokio::time::timeout(
        CONNECT_TIMEOUT,
        endpoint.clone().connect_timeout(CONNECT_TIMEOUT).connect(),
    )
    .await
    .map_err(|_| anyhow::anyhow!("no OTLP gRPC connection within {CONNECT_TIMEOUT:?}"))?
    .map_err(Into::into)
}

/// Connects to `url`, retrying until it succeeds or `stop` is set. Returns `None` once stopped.
///
/// `connect_failures` counts failed attempts, so a run whose writers could not all connect says so.
async fn connect_until_stopped(
    url: &str,
    keepalive: Option<Duration>,
    stop: &AtomicBool,
    connect_failures: &AtomicU64,
) -> Option<Channel> {
    let endpoint = match grpc_endpoint(url.to_string(), keepalive) {
        Ok(ep) => ep,
        Err(err) => {
            eprintln!("[otlp-logs-bench] Invalid OTLP endpoint '{url}': {err}");
            return None;
        }
    };
    while !stop.load(Ordering::Relaxed) {
        if let Ok(channel) = connect_bounded(&endpoint).await {
            return Some(channel);
        }
        connect_failures.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(CONNECT_RETRY_DELAY).await;
    }
    None
}

/// Export outcomes shared by the writers and the freshness probe.
#[derive(Debug, Default)]
struct ExportCounters {
    acked_exports: AtomicU64,
    acked_rows: AtomicU64,
    raw_bytes: AtomicU64,
    failed_exports: AtomicU64,
    timed_out_exports: AtomicU64,
    timed_out_rows: AtomicU64,
    connect_failures: AtomicU64,
    /// Nanoseconds from the start of ingest to the latest acknowledged writer export.
    last_ack_nanos: AtomicU64,
}

impl ExportCounters {
    /// Records an export that got no reply within the export timeout.
    fn record_timeout(&self, rows: u64) {
        self.failed_exports.fetch_add(1, Ordering::Relaxed);
        self.timed_out_exports.fetch_add(1, Ordering::Relaxed);
        self.timed_out_rows.fetch_add(rows, Ordering::Relaxed);
    }
}

/// Where one OTLP writer sends: the node's URL, its index among the nodes taking writes, and the
/// HTTP/2 keepalive for its connections.
struct ExportTarget {
    url: String,
    node: usize,
    keepalive: Option<Duration>,
}

/// One writer's exports: every acknowledged one, and every failed one (timed-out ones included)
/// with how long it took to fail.
#[derive(Debug, Default)]
struct WriterSamples {
    acked: Vec<ExportSample>,
    failed: Vec<ExportSample>,
    /// The latency in milliseconds of each timed-out export, each the whole timeout or more.
    timed_out_ms: Vec<f64>,
}

/// One OTLP writer: sends ring batches to `target` until `stop` is set, and returns every
/// export it sent.
///
/// Each export (channel readiness, request, and reply) is bounded by `export_timeout`. A timed-out
/// export counts as failed, and the writer drops its connection and opens a new one: a connection
/// that lost one reply tends to lose the next one too.
async fn run_export_writer(
    target: ExportTarget,
    ring: Arc<PreBuiltBatchRing>,
    next_slot: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    counters: Arc<ExportCounters>,
    export_timeout: Duration,
    start: Instant,
) -> WriterSamples {
    let ExportTarget {
        url,
        node,
        keepalive,
    } = target;
    let mut samples = WriterSamples {
        acked: Vec::with_capacity(512),
        ..WriterSamples::default()
    };
    let Some(channel) =
        connect_until_stopped(&url, keepalive, &stop, &counters.connect_failures).await
    else {
        return samples;
    };
    let mut grpc = Grpc::new(channel);

    while !stop.load(Ordering::Relaxed) {
        let slot = next_slot.fetch_add(1, Ordering::Relaxed);
        let batch = ring.get(slot);
        let payload = batch.payload_at(now_unix_nanos());
        let t0 = Instant::now();
        let sent =
            tokio::time::timeout(export_timeout, send_pre_encoded_export(&mut grpc, payload)).await;
        let sample = ExportSample {
            sent_at_secs: t0.duration_since(start).as_secs_f64(),
            latency_ms: t0.elapsed().as_secs_f64() * 1000.0,
            node,
            rows: batch.rows,
        };
        match sent {
            Ok(Ok(())) => {
                samples.acked.push(sample);
                counters.acked_exports.fetch_add(1, Ordering::Relaxed);
                counters.acked_rows.fetch_add(batch.rows, Ordering::Relaxed);
                counters
                    .raw_bytes
                    .fetch_add(batch.raw_bytes, Ordering::Relaxed);
                let since_start = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                counters
                    .last_ack_nanos
                    .fetch_max(since_start, Ordering::Relaxed);
            }
            Ok(Err(_)) => {
                samples.failed.push(sample);
                counters.failed_exports.fetch_add(1, Ordering::Relaxed);
            }
            Err(_elapsed) => {
                // The export waited the whole timeout; keep that wait in the latency tail.
                samples.timed_out_ms.push(sample.latency_ms);
                samples.failed.push(sample);
                counters.record_timeout(batch.rows);
                let Some(channel) =
                    connect_until_stopped(&url, keepalive, &stop, &counters.connect_failures).await
                else {
                    break;
                };
                grpc = Grpc::new(channel);
            }
        }
    }
    samples
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    WriterOnly,
    AllNodes,
}

impl WriteMode {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WriterOnly => "writer-only",
            Self::AllNodes => "all-nodes",
        }
    }
}

pub struct WorkloadConfig {
    pub writers: usize,
    pub batch_size: usize,
    pub ring_size: usize,
    pub duration: Duration,
    pub services: usize,
    pub seed: u64,
    pub needle_token: String,
    pub write_mode: WriteMode,
    pub post_query_runs: usize,
    /// HTTP/2 PING interval on every OTLP gRPC connection; `None` sends none.
    pub grpc_keepalive: Option<Duration>,
    pub corpus_dir: Option<std::path::PathBuf>,
    pub corpus_max_date: Option<String>,
    /// Longest one OTLP export (channel readiness, request, and reply) may take. An export that
    /// exceeds it counts as failed and timed out, and its writer reconnects: a connection that
    /// lost one reply tends to lose the next one too.
    pub export_timeout: Duration,
}

/// How long a connection may leave an HTTP/2 PING unanswered before its exports
/// fail. A PING goes out every keepalive interval, so a stall fails its exports
/// within the interval plus this.
const GRPC_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

fn grpc_endpoint(url: String, keepalive: Option<Duration>) -> Result<Endpoint> {
    let endpoint = Endpoint::from_shared(url)?;
    Ok(match keepalive {
        Some(interval) => endpoint
            .http2_keep_alive_interval(interval)
            .keep_alive_timeout(GRPC_KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true),
        None => endpoint,
    })
}

pub struct WorkloadOutput {
    pub ingest: IngestMetrics,
    pub freshness: FreshnessMetrics,
    pub queries: Vec<QueryMetric>,
    pub correctness: CorrectnessMetrics,
    pub ingest_s3_snapshot: S3OpSnapshot,
}

struct QuerySpec {
    id: &'static str,
    name: &'static str,
    sql: String,
}

pub async fn run_workload(
    cluster: &LocalCluster,
    cfg: &WorkloadConfig,
    s3_counters: Option<&S3OpCounters>,
) -> Result<WorkloadOutput> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;

    let writer_idx = cluster.detect_writer_node_index(&http).await;
    // Prefer a non-writer replica for queries when running > 1 node, else node 0.
    let query_idx = if cluster.nodes.len() > 1 {
        (writer_idx + 1) % cluster.nodes.len()
    } else {
        writer_idx
    };

    let target_flight_urls: Vec<String> = match cfg.write_mode {
        WriteMode::WriterOnly => vec![cluster.nodes[writer_idx].flight_url()],
        WriteMode::AllNodes => cluster
            .nodes
            .iter()
            .map(crate::cluster::NodeHandle::flight_url)
            .collect(),
    };
    let writer_flight_url = cluster.nodes[writer_idx].flight_url();
    let query_http_url = cluster.nodes[query_idx].http_url();

    // Send 1 small warmup batch so the table schema/manifest exists and we have a unique
    // single-row trace_id for exact Q3 Trace Lookup (never repeated by the ring buffer).
    let mut warmup_gen =
        LogBatchGenerator::new(cfg.seed, 9999, cfg.services, cfg.needle_token.clone());
    let warmup_batch = warmup_gen.next_batch(cfg.batch_size.min(100));
    let mut warmup_client = LogsServiceClient::new(
        connect_bounded(&grpc_endpoint(
            writer_flight_url.clone(),
            cfg.grpc_keepalive,
        )?)
        .await
        .context("Failed to connect OTLP gRPC client for warmup")?,
    );
    tokio::time::timeout(
        cfg.export_timeout,
        warmup_client.export(warmup_batch.request),
    )
    .await
    .map_err(|_| {
        anyhow::anyhow!(
            "Warmup OTLP export got no reply within {:?}",
            cfg.export_timeout
        )
    })?
    .context("Warmup OTLP export failed")?;
    let warmup_rows = warmup_batch.rows;
    let unique_trace_id = warmup_batch
        .sampled_trace_id
        .unwrap_or_else(|| "00000000000000000000000000000001".to_string());

    // Pre-build and protobuf-encode the batch ring before starting the timed clock.
    let (ring, query_service, query_tok1, query_tok2, is_corpus) = if let Some(ref corpus_dir) =
        cfg.corpus_dir
    {
        let (corpus_ring, qctx) = corpus::load_corpus_ring(
            corpus_dir,
            cfg.corpus_max_date.as_deref(),
            cfg.ring_size,
            "cloud_replay",
        )?;
        eprintln!(
            "[otlp-logs-bench] Loaded real corpus ({} chunks, sources={}) | service='{}' tokens=('{}', '{}')",
            qctx.chunks_loaded,
            qctx.source_summary,
            qctx.primary_service,
            qctx.body_search_token,
            qctx.secondary_token
        );
        (
            Arc::new(corpus_ring),
            qctx.primary_service,
            qctx.body_search_token,
            qctx.secondary_token,
            true,
        )
    } else {
        (
            Arc::new(PreBuiltBatchRing::build(
                cfg.seed,
                cfg.ring_size,
                cfg.batch_size,
                cfg.services,
                &cfg.needle_token,
            )?),
            "svc-07".to_string(),
            cfg.needle_token.clone(),
            "error".to_string(),
            false,
        )
    };
    let next_slot = Arc::new(AtomicUsize::new(0));

    let stop = Arc::new(AtomicBool::new(false));
    let counters = Arc::new(ExportCounters::default());
    let export_timeout = cfg.export_timeout;

    let start = Instant::now();

    // Spawn concurrent OTLP gRPC writers pulling pre-encoded payloads from the ring buffer.
    let writer_tasks: Vec<_> = (0..cfg.writers)
        .map(|w| {
            let node = w % target_flight_urls.len();
            tokio::spawn(run_export_writer(
                ExportTarget {
                    url: target_flight_urls[node].clone(),
                    node,
                    keepalive: cfg.grpc_keepalive,
                },
                Arc::clone(&ring),
                Arc::clone(&next_slot),
                Arc::clone(&stop),
                Arc::clone(&counters),
                export_timeout,
                start,
            ))
        })
        .collect();

    // Spawn concurrent freshness probe task (~1 probe per second during ingest).
    let probe_rows = Arc::new(AtomicU64::new(0));
    let timed_out_probes = Arc::new(AtomicU64::new(0));
    let probe_export_timeouts = Arc::new(AtomicU64::new(0));
    let probe_latencies: Arc<Mutex<Vec<Duration>>> = Arc::new(Mutex::new(Vec::new()));
    let freshness_task = {
        let stop = Arc::clone(&stop);
        let probe_rows = Arc::clone(&probe_rows);
        let timed_out_probes = Arc::clone(&timed_out_probes);
        let probe_latencies = Arc::clone(&probe_latencies);
        let writer_url = writer_flight_url.clone();
        let query_url = query_http_url.clone();
        let http = http.clone();
        let needle = cfg.needle_token.clone();
        let counters = Arc::clone(&counters);
        let probe_export_timeouts = Arc::clone(&probe_export_timeouts);
        let keepalive = cfg.grpc_keepalive;

        tokio::spawn(async move {
            let Some(channel) =
                connect_until_stopped(&writer_url, keepalive, &stop, &counters.connect_failures)
                    .await
            else {
                return;
            };
            let mut client = LogsServiceClient::new(channel);
            let mut probe_seq: u64 = 1;

            while !stop.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let mut trace_bytes = [0u8; 16];
                trace_bytes[0..8].copy_from_slice(&0xF00D_CAFE_0000_0000u64.to_be_bytes());
                trace_bytes[8..16].copy_from_slice(&probe_seq.to_be_bytes());
                let trace_hex = hex_encode(&trace_bytes);
                probe_seq += 1;

                let req = single_probe_request(trace_bytes, "svc-07", &needle);
                match tokio::time::timeout(export_timeout, client.export(req)).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(_)) => {
                        counters.failed_exports.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    Err(_elapsed) => {
                        // Counted like a writer timeout, so the saved result records it.
                        probe_export_timeouts.fetch_add(1, Ordering::Relaxed);
                        counters.record_timeout(1);
                        let Some(channel) = connect_until_stopped(
                            &writer_url,
                            keepalive,
                            &stop,
                            &counters.connect_failures,
                        )
                        .await
                        else {
                            break;
                        };
                        client = LogsServiceClient::new(channel);
                        continue;
                    }
                }
                probe_rows.fetch_add(1, Ordering::Relaxed);
                let acked_at = Instant::now();

                let sql =
                    format!("SELECT count(*) AS n FROM otel_logs WHERE trace_id = '{trace_hex}'");
                let mut visible = false;
                while acked_at.elapsed() < Duration::from_secs(15) {
                    if let Ok(rows) = run_sql_json(&http, &query_url, &sql).await
                        && first_u64(&rows).unwrap_or(0) >= 1
                    {
                        probe_latencies.lock().await.push(acked_at.elapsed());
                        visible = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                if !visible {
                    timed_out_probes.fetch_add(1, Ordering::Relaxed);
                }
            }
        })
    };

    // Spawn concurrent during-ingest query runner (polls Q1..Q4 every ~1.5s while ingest runs).
    let during_latencies: Arc<Mutex<[Vec<Duration>; 4]>> =
        Arc::new(Mutex::new(std::array::from_fn(|_| Vec::new())));
    let during_failures: Arc<Mutex<[u64; 4]>> = Arc::new(Mutex::new([0; 4]));
    let during_query_task = {
        let stop = Arc::clone(&stop);
        let during_latencies = Arc::clone(&during_latencies);
        let during_failures = Arc::clone(&during_failures);
        let trace_id = unique_trace_id.clone();
        let query_url = query_http_url.clone();
        let http = http.clone();
        let svc = query_service.clone();
        let tok1 = query_tok1.clone();
        let tok2 = query_tok2.clone();

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let specs = build_query_specs(&svc, &tok1, &tok2, &trace_id, is_corpus);
            while !stop.load(Ordering::Relaxed) {
                for (i, spec) in specs.iter().enumerate() {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let t0 = Instant::now();
                    if run_sql_json(&http, &query_url, &spec.sql).await.is_ok() {
                        during_latencies.lock().await[i].push(t0.elapsed());
                    } else {
                        during_failures.lock().await[i] += 1;
                    }
                }
                tokio::time::sleep(Duration::from_millis(750)).await;
            }
        })
    };

    // Wait for configured ingest duration, then signal stop.
    tokio::time::sleep(cfg.duration).await;
    stop.store(true, Ordering::Relaxed);

    let mut export_samples = Vec::with_capacity(8192);
    let mut failed_export_samples = Vec::new();
    // Acknowledged and timed-out exports: a timed-out export's wait stays in the latency tail.
    let mut export_latencies_ms = Vec::with_capacity(8192);
    for t in writer_tasks {
        if let Ok(samples) = t.await {
            export_latencies_ms.extend(samples.acked.iter().map(|sample| sample.latency_ms));
            export_latencies_ms.extend(samples.timed_out_ms);
            export_samples.extend(samples.acked);
            failed_export_samples.extend(samples.failed);
        }
    }
    // The ingest window is the configured duration, extended by exports in flight at the stop
    // that were acknowledged after it, but not by writers that waited out a lost reply.
    let last_ack = Duration::from_nanos(counters.last_ack_nanos.load(Ordering::Relaxed));
    let elapsed_secs = cfg.duration.max(last_ack).as_secs_f64();
    let _ = freshness_task.await;
    let _ = during_query_task.await;
    // Snapshot S3 ops right after ingest finishes, before post-ingest query iterations run.
    let ingest_s3_snapshot = s3_counters.map_or_else(S3OpSnapshot::default, S3OpCounters::snapshot);

    let total_acked_exports = counters.acked_exports.load(Ordering::Relaxed);
    let total_failed_exports = counters.failed_exports.load(Ordering::Relaxed);
    let total_timed_out_exports = counters.timed_out_exports.load(Ordering::Relaxed);
    let total_timed_out_rows = counters.timed_out_rows.load(Ordering::Relaxed);
    let total_connect_failures = counters.connect_failures.load(Ordering::Relaxed);
    let total_probe_export_timeouts = probe_export_timeouts.load(Ordering::Relaxed);
    let total_writer_export_timeouts =
        total_timed_out_exports.saturating_sub(total_probe_export_timeouts);
    if total_timed_out_exports + total_connect_failures > 0 {
        eprintln!(
            "[otlp-logs-bench] {total_writer_export_timeouts} writer exports and \
             {total_probe_export_timeouts} freshness-probe exports got no reply within \
             {export_timeout:?} (each counted as failed and timed out, and its sender \
             reconnected); {total_connect_failures} connection attempts failed and were retried"
        );
    }
    if total_timed_out_exports > 0 {
        // A lost reply does not say whether the server stored the rows, and the row-count
        // check below counts only acknowledged rows.
        eprintln!(
            "[otlp-logs-bench] The {total_timed_out_exports} timed-out exports carried \
             {total_timed_out_rows} rows that may or may not be stored; a row-count mismatch \
             of up to that many rows can come from them"
        );
    }
    let total_acked_rows = counters.acked_rows.load(Ordering::Relaxed);
    let total_probe_rows = probe_rows.load(Ordering::Relaxed);
    let total_raw_bytes = counters.raw_bytes.load(Ordering::Relaxed);

    // `failed_exports` includes freshness-probe failures, so the attempts include the
    // acknowledged probes (one row each) as well.
    let total_attempts = total_acked_exports + total_probe_rows + total_failed_exports;
    #[expect(clippy::cast_precision_loss, reason = "counts fit comfortably in f64")]
    let error_rate_pct = if total_attempts == 0 {
        0.0
    } else {
        (total_failed_exports as f64 / total_attempts as f64) * 100.0
    };
    #[expect(clippy::cast_precision_loss, reason = "counts fit comfortably in f64")]
    let sustained_rows_per_sec = total_acked_rows as f64 / elapsed_secs.max(0.001);
    #[expect(clippy::cast_precision_loss, reason = "bytes fit comfortably in f64")]
    let sustained_raw_mib_per_sec =
        (total_raw_bytes as f64 / (1024.0 * 1024.0)) / elapsed_secs.max(0.001);

    let ingest = IngestMetrics {
        elapsed_secs,
        acked_exports: total_acked_exports,
        failed_exports: total_failed_exports,
        timed_out_exports: total_timed_out_exports,
        timed_out_rows: total_timed_out_rows,
        connect_failures: total_connect_failures,
        acked_rows: total_acked_rows,
        probe_rows: total_probe_rows,
        raw_bytes: total_raw_bytes,
        sustained_rows_per_sec,
        sustained_raw_mib_per_sec,
        error_rate_pct,
        export_latency: LatencySummary::from_millis(&export_latencies_ms),
        export_samples,
        failed_export_samples,
    };

    let freshness = FreshnessMetrics {
        probe_latency: LatencySummary::from_durations(&probe_latencies.lock().await),
        timed_out_probes: timed_out_probes.load(Ordering::Relaxed),
    };

    // Post-ingest 4-query suite + EXPLAIN VERBOSE file counts.
    let post_specs = build_query_specs(
        &query_service,
        &query_tok1,
        &query_tok2,
        &unique_trace_id,
        is_corpus,
    );
    let during_lats = during_latencies.lock().await;
    let during_fails = during_failures.lock().await;

    let mut queries = Vec::with_capacity(post_specs.len());
    for (i, spec) in post_specs.iter().enumerate() {
        let mut post_lats = Vec::with_capacity(cfg.post_query_runs);
        let mut failures = during_fails[i];
        let mut last_row_count = None;

        for _ in 0..cfg.post_query_runs {
            let t0 = Instant::now();
            match run_sql_json(&http, &query_http_url, &spec.sql).await {
                Ok(rows) => {
                    post_lats.push(t0.elapsed());
                    last_row_count = Some(rows.len() as u64);
                }
                Err(_) => {
                    failures += 1;
                }
            }
        }

        let files_scanned = extract_files_scanned(&http, &query_http_url, &spec.sql).await;

        queries.push(QueryMetric {
            id: spec.id.to_string(),
            name: spec.name.to_string(),
            sql: spec.sql.clone(),
            during_ingest: LatencySummary::from_durations(&during_lats[i]),
            post_ingest: LatencySummary::from_durations(&post_lats),
            post_ingest_rows: last_row_count,
            files_scanned,
            failures,
        });
    }

    // Exact row-count correctness check across every node.
    let expected_rows = warmup_rows + total_acked_rows + total_probe_rows;
    let mut node_results = Vec::with_capacity(cluster.nodes.len());
    let mut all_match = true;

    for (idx, node) in cluster.nodes.iter().enumerate() {
        let observed = run_sql_json(
            &http,
            &node.http_url(),
            "SELECT count(*) AS n FROM otel_logs",
        )
        .await
        .ok()
        .and_then(|rows| first_u64(&rows));
        let matches = observed == Some(expected_rows);
        if !matches {
            all_match = false;
        }
        node_results.push(NodeCorrectness {
            node_id: node.node_id.clone(),
            observed_rows: observed,
            matches_expected: matches,
            peak_rss_mib: node.peak_rss_mib(),
            avg_cpu_cores: node.avg_cpu_cores(),
            is_writer: Some(idx == writer_idx),
        });
    }

    let correctness = CorrectnessMetrics {
        expected_rows,
        all_nodes_match: all_match,
        failover_gap_secs: None,
        nodes: node_results,
    };

    Ok(WorkloadOutput {
        ingest,
        freshness,
        queries,
        correctness,
        ingest_s3_snapshot,
    })
}

fn escape_sql_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\'' => out.push_str("''"),
            '\\' => out.push_str("\\\\"),
            '%' => out.push_str("\\%"),
            '_' => out.push_str("\\_"),
            other => out.push(other),
        }
    }
    out
}

/// Builds the 4-query suite.
///
/// Synthetic mode preserves exact pre-existing Q1-Q4 SQL and names for apples-to-apples comparisons.
/// Corpus mode models Q1-Q4 on Hippodrome's three families (Log Fetch, Term Count, Group-by) plus Trace Lookup.
fn build_query_specs(
    service: &str,
    tok1: &str,
    tok2: &str,
    trace_id: &str,
    is_corpus: bool,
) -> Vec<QuerySpec> {
    let svc_escaped = service.replace('\'', "''");
    let trace_escaped = trace_id.replace('\'', "''");
    if !is_corpus {
        let needle_escaped = escape_sql_like(tok1);
        return vec![
            QuerySpec {
                id: "Q1",
                name: "Recent Errors (5m)",
                sql: "SELECT timestamp, service_name, body \
                      FROM otel_logs \
                      WHERE service_name = 'svc-07' AND severity_number >= 17 \
                        AND timestamp >= now() - INTERVAL '5 minutes' \
                      ORDER BY timestamp DESC LIMIT 50"
                    .to_string(),
            },
            QuerySpec {
                id: "Q2",
                name: "Body Search (LIKE)",
                sql: format!(
                    "SELECT count(*) AS n \
                     FROM otel_logs \
                     WHERE service_name = 'svc-07' AND body LIKE '%{needle_escaped}%' ESCAPE '\\'"
                ),
            },
            QuerySpec {
                id: "Q3",
                name: "Trace Lookup (=)",
                sql: format!(
                    "SELECT timestamp, service_name, severity_text, body \
                     FROM otel_logs \
                     WHERE trace_id = '{trace_escaped}'"
                ),
            },
            QuerySpec {
                id: "Q4",
                name: "Service Aggregation",
                sql: "SELECT service_name, severity_text, count(*) AS cnt \
                      FROM otel_logs \
                      GROUP BY service_name, severity_text \
                      ORDER BY cnt DESC"
                    .to_string(),
            },
        ];
    }

    let tok1_escaped = escape_sql_like(tok1);
    let tok2_escaped = escape_sql_like(tok2);
    vec![
        QuerySpec {
            id: "Q1",
            name: "Log Fetch (Recent)",
            sql: format!(
                "SELECT timestamp, service_name, severity_text, body \
                 FROM otel_logs \
                 WHERE service_name = '{svc_escaped}' AND severity_number >= 13 \
                   AND timestamp >= now() - INTERVAL '30 minutes' \
                 ORDER BY timestamp DESC LIMIT 100"
            ),
        },
        QuerySpec {
            id: "Q2",
            name: "Term Count (OR/LIKE)",
            sql: format!(
                "SELECT count(*) AS n \
                 FROM otel_logs \
                 WHERE body ILIKE '%{tok1_escaped}%' ESCAPE '\\' \
                    OR body ILIKE '%{tok2_escaped}%' ESCAPE '\\'"
            ),
        },
        QuerySpec {
            id: "Q3",
            name: "Trace Lookup (=)",
            sql: format!(
                "SELECT timestamp, service_name, severity_text, body \
                 FROM otel_logs \
                 WHERE trace_id = '{trace_escaped}'"
            ),
        },
        QuerySpec {
            id: "Q4",
            name: "Group-By Histogram",
            sql: format!(
                "SELECT date_trunc('minute', timestamp) AS minute, service_name, count(*) AS cnt \
                 FROM otel_logs \
                 WHERE body ILIKE '%{tok1_escaped}%' ESCAPE '\\' \
                    OR body ILIKE '%{tok2_escaped}%' ESCAPE '\\' \
                 GROUP BY minute, service_name \
                 ORDER BY cnt DESC LIMIT 20"
            ),
        },
    ]
}

async fn run_sql_json(
    http: &reqwest::Client,
    base_url: &str,
    sql: &str,
) -> Result<Vec<serde_json::Value>> {
    let resp = http
        .post(format!("{base_url}/v1/sql"))
        .header("Accept", "application/json")
        .body(sql.to_string())
        .send()
        .await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("SQL query failed ({status}): {body}");
    }
    let val: serde_json::Value = resp.json().await?;
    Ok(val.as_array().cloned().unwrap_or_default())
}

fn first_u64(rows: &[serde_json::Value]) -> Option<u64> {
    let first = rows.first()?.as_object()?;
    first.values().next()?.as_u64()
}

async fn extract_files_scanned(http: &reqwest::Client, base_url: &str, sql: &str) -> Option<usize> {
    // Use EXPLAIN VERBOSE so DataFusion does not truncate `file_groups` to 5 preview entries.
    let explain_sql = format!("EXPLAIN VERBOSE {sql}");
    let rows = run_sql_json(http, base_url, &explain_sql).await.ok()?;
    for row in &rows {
        if let Some(obj) = row.as_object()
            && obj.get("plan_type").and_then(|v| v.as_str()) == Some("physical_plan")
            && let Some(plan) = obj.get("plan").and_then(|v| v.as_str())
        {
            let count = plan.matches(".vortex").count();
            if count > 0 {
                return Some(count);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
        LogsService, LogsServiceServer,
    };

    /// Accepts every export and never replies, as on a connection whose reply was lost.
    struct NeverReplies;

    #[tonic::async_trait]
    impl LogsService for NeverReplies {
        async fn export(
            &self,
            _request: tonic::Request<ExportLogsServiceRequest>,
        ) -> std::result::Result<tonic::Response<ExportLogsServiceResponse>, Status> {
            std::future::pending().await
        }
    }

    // Regression test: a lost export reply hung the run forever.
    #[tokio::test]
    async fn writer_counts_a_lost_reply_as_timed_out_and_reconnects() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a local port for the stub OTLP server");
        let addr = listener.local_addr().expect("stub server address");
        let accepted = Arc::new(AtomicU64::new(0));
        let incoming = {
            let accepted = Arc::clone(&accepted);
            futures::stream::unfold(listener, move |listener| {
                let accepted = Arc::clone(&accepted);
                async move {
                    let next = listener.accept().await.map(|(stream, _)| {
                        accepted.fetch_add(1, Ordering::Relaxed);
                        stream
                    });
                    Some((next, listener))
                }
            })
        };
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(LogsServiceServer::new(NeverReplies))
                .serve_with_incoming(incoming),
        );

        let ring = Arc::new(PreBuiltBatchRing::build(7, 2, 10, 2, "NEEDLE").expect("ring"));
        let rows_per_batch = ring.get(0).rows;
        let stop = Arc::new(AtomicBool::new(false));
        let counters = Arc::new(ExportCounters::default());
        let export_timeout = Duration::from_millis(200);
        let writer = tokio::spawn(run_export_writer(
            ExportTarget {
                url: format!("http://{addr}"),
                node: 0,
                keepalive: None,
            },
            ring,
            Arc::new(AtomicUsize::new(0)),
            Arc::clone(&stop),
            Arc::clone(&counters),
            export_timeout,
            Instant::now(),
        ));

        tokio::time::sleep(Duration::from_secs(1)).await;
        stop.store(true, Ordering::Relaxed);
        let samples = tokio::time::timeout(Duration::from_secs(5), writer)
            .await
            .expect("the writer must stop although no export ever gets a reply")
            .expect("writer task");

        let timed_out = counters.timed_out_exports.load(Ordering::Relaxed);
        assert!(
            timed_out >= 2,
            "1 s of 200 ms timeouts must time out at least 2 exports, got {timed_out}"
        );
        assert_eq!(counters.acked_exports.load(Ordering::Relaxed), 0);
        assert_eq!(counters.failed_exports.load(Ordering::Relaxed), timed_out);
        assert_eq!(
            counters.timed_out_rows.load(Ordering::Relaxed),
            timed_out * rows_per_batch
        );
        assert!(samples.acked.is_empty());
        assert_eq!(samples.timed_out_ms.len() as u64, timed_out);
        assert_eq!(samples.failed.len() as u64, timed_out);
        let timeout_ms = export_timeout.as_secs_f64() * 1000.0;
        assert!(samples.timed_out_ms.iter().all(|ms| *ms >= timeout_ms));
        assert!(
            samples
                .failed
                .iter()
                .all(|sample| sample.latency_ms >= timeout_ms)
        );
        // One connection to start and one after each timed-out export, except possibly the
        // last, whose reconnect stops because the run has stopped.
        let connections = accepted.load(Ordering::Relaxed);
        assert!(
            connections == timed_out || connections == timed_out + 1,
            "expected a new connection after each timed-out export: {connections} connections \
             for {timed_out} timed-out exports"
        );
    }
}
