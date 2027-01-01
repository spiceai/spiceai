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

//! Cluster scenario driver (`otlp-logs-bench scenario`) for long-running OTLP log ingest,
//! concurrent log-analytics SQL queries, freshness probes, and OTLP metrics export against an
//! external Spice runtime (e.g. Kubernetes `log-ingest-query` soak runs).

use crate::corpus::ChunkEntry;
use crate::generator::now_unix_nanos;
use anyhow::{Context, Result};
use clap::Parser;
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Gauge, Histogram as OtlpHistogram, HistogramDataPoint, Metric,
    NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, metric, number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
use tonic::codec::CompressionEncoding;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};

/// Explicit latency histogram bucket bounds in milliseconds, matching Prometheus `histogram_quantile`.
const LATENCY_BOUNDS_MS: &[f64] = &[
    1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 30000.0,
    60000.0,
];

const MAX_GRPC_MSG_BYTES: usize = 32 * 1024 * 1024;
const INGEST_TENANT_SALT: u64 = 0x9e37_79b9_7f4a_7c15;
const QUERY_TENANT_SALT: u64 = 0xbf58_476d_1ce4_e5b9;
const FRESHNESS_TENANT_SALT: u64 = 0x94d0_49bb_1331_11eb;
const SEARCH_PROBE_TENANT_SALT: u64 = 0xd6e8_feb8_6659_fd93;
const BLOCK_SALT: u64 = 0xa076_1d64_78bd_642f;

/// Query families, in the order metrics and summaries list them. `search` runs only with
/// `--search-table`.
const QUERY_FAMILIES: [&str; 4] = ["count", "groupby", "fetch", "search"];

/// How long a search probe waits between asking an endpoint whether it finds the probe: the
/// first wait, and the longest, which the wait grows to by half each time. Growing keeps a table
/// that never finds probes from flooding the server while about `timeout / interval` probes
/// wait at once.
const SEARCH_PROBE_POLL: Duration = Duration::from_millis(250);
const SEARCH_PROBE_POLL_MAX: Duration = Duration::from_secs(1);

/// Timeout of a search probe's OTLP write.
const SEARCH_PROBE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Timeout of one search probe query.
const SEARCH_PROBE_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum TenantDistribution {
    Zipf,
    Uniform,
}

impl TenantDistribution {
    fn as_str(self) -> &'static str {
        match self {
            Self::Zipf => "zipf",
            Self::Uniform => "uniform",
        }
    }
}

#[derive(Debug, Clone)]
struct TenantPool {
    column: String,
    distribution: TenantDistribution,
    blocks: usize,
    tenants: usize,
    names: Vec<String>,
    zipf_cdf: Vec<f64>,
}

#[derive(Debug, Clone, Copy)]
struct TenantScope<'a> {
    column: &'a str,
    tenant: &'a str,
}

impl TenantPool {
    fn from_args(args: &ScenarioArgs) -> Result<Option<Self>> {
        if args.tenant_blocks == 0 {
            anyhow::bail!("--tenant-blocks must be at least 1");
        }
        if args.tenants == 0 {
            return Ok(None);
        }
        let col = args.tenant_column.trim();
        if col != "scope_name" {
            anyhow::bail!("Unsupported --tenant-column '{col}'; supported values: scope_name");
        }
        let total = args
            .tenants
            .checked_mul(args.tenant_blocks)
            .context("--tenants × --tenant-blocks is too large")?;
        let width = total.to_string().len().max(2);
        let names: Vec<String> = (1..=total).map(|i| format!("tenant-{i:0width$}")).collect();
        // With one Zipf distribution across all blocks, the busiest tenant's
        // volume would grow as we scale traffic and tenant count together.
        let mut zipf_cdf = Vec::with_capacity(args.tenants);
        let mut sum = 0.0f64;
        for rank in 1..=args.tenants {
            #[expect(clippy::cast_precision_loss, reason = "tenant rank fits in f64")]
            {
                sum += 1.0 / (rank as f64);
            }
            zipf_cdf.push(sum);
        }
        if sum > 0.0 {
            for v in &mut zipf_cdf {
                *v /= sum;
            }
            if let Some(last) = zipf_cdf.last_mut() {
                *last = 1.0;
            }
        }
        Ok(Some(Self {
            column: col.to_string(),
            distribution: args.tenant_distribution,
            blocks: args.tenant_blocks,
            tenants: args.tenants,
            names,
            zipf_cdf,
        }))
    }

    fn pick(&self, seq: u64, salt: u64) -> &str {
        let h = splitmix64(seq.wrapping_add(salt));
        match self.distribution {
            TenantDistribution::Uniform => {
                #[expect(clippy::cast_possible_truncation, reason = "modulo fits in usize")]
                let idx = (h % self.names.len() as u64) as usize;
                &self.names[idx]
            }
            TenantDistribution::Zipf => {
                #[expect(clippy::cast_precision_loss, reason = "53-bit uniform mantissa")]
                let u = ((h >> 11) as f64) * (1.0 / ((1u64 << 53) as f64));
                let rank = self
                    .zipf_cdf
                    .partition_point(|&c| c <= u)
                    .min(self.tenants - 1);
                #[expect(clippy::cast_possible_truncation, reason = "modulo fits in usize")]
                let block = if self.blocks > 1 {
                    (splitmix64(h ^ BLOCK_SALT) % self.blocks as u64) as usize
                } else {
                    0
                };
                &self.names[block * self.tenants + rank]
            }
        }
    }

    fn scope<'a>(&'a self, tenant: &'a str) -> TenantScope<'a> {
        TenantScope {
            column: &self.column,
            tenant,
        }
    }
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Which SQL queries the scenario's query loop sends (`--query-mix`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum QueryMix {
    LogAnalytics,
    Fts,
}

#[derive(Debug, Clone, Parser)]
pub struct ScenarioArgs {
    /// Spice OTLP gRPC endpoints (`host:port` or `http(s)://host:port`), comma-separated. Ingest
    /// workers and the offered rate are split evenly across the endpoints; freshness probes write
    /// to the first one.
    #[arg(
        long,
        env = "SPICE_FLIGHT_ENDPOINT",
        value_delimiter = ',',
        default_value = "127.0.0.1:50051"
    )]
    pub flight_endpoint: Vec<String>,

    /// Spice HTTP endpoint URL.
    #[arg(
        long,
        env = "SPICE_HTTP_ENDPOINT",
        default_value = "http://127.0.0.1:8090"
    )]
    pub http_endpoint: String,

    /// OTLP/HTTP metrics collector endpoint (empty disables push).
    #[arg(long, env = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", default_value = "")]
    pub otel_metrics_endpoint: String,

    /// Unique run identifier attached to replayed logs and OTLP metrics.
    #[arg(long, env = "RUN_ID", default_value = "local")]
    pub run_id: String,

    /// Scenario name for the `test_scenario` and `scenario` labels on every OTLP
    /// metric, so dashboards can tell apart scenarios that run this tool.
    #[arg(
        long,
        env = "SCENARIO_TEST_SCENARIO",
        default_value = "log-ingest-query"
    )]
    pub test_scenario: String,

    /// Scenario configuration name (e.g. `recommended`, `baseline`).
    #[arg(long, env = "SCENARIO_CONFIG", default_value = "recommended")]
    pub config: String,

    /// Load profile (`full` or `smoke`).
    #[arg(long, env = "PROFILE", default_value = "full")]
    pub profile: String,

    /// GitHub Actions run ID label.
    #[arg(long, env = "GITHUB_RUN_ID", default_value = "unknown")]
    pub github_run_id: String,

    /// GitHub Actions run attempt label.
    #[arg(long, env = "GITHUB_RUN_ATTEMPT", default_value = "1")]
    pub github_run_attempt: String,

    /// GitHub ref label.
    #[arg(long, env = "GITHUB_REF_LABEL", default_value = "local")]
    pub github_ref: String,

    /// Git SHA label.
    #[arg(
        long,
        env = "GIT_SHA",
        default_value = "0000000000000000000000000000000000000000"
    )]
    pub git_sha: String,

    /// Resolved Spice runtime version label.
    #[arg(long, env = "INSTANCE_VERSION", default_value = "unknown")]
    pub version: String,

    /// Runtime build variant label (e.g. `jemalloc`).
    #[arg(long, env = "SCENARIO_VARIANT", default_value = "jemalloc")]
    pub variant: String,

    /// Workflow trigger label.
    #[arg(long, env = "TRIGGER", default_value = "manual")]
    pub trigger: String,

    /// Number of standard Spice units (e.g. replicas).
    #[arg(long, default_value_t = 1.0)]
    pub units: f64,

    /// CPU cores per standard unit.
    #[arg(long, default_value_t = 16.0)]
    pub unit_cores: f64,

    /// Memory GiB per standard unit.
    #[arg(long, default_value_t = 48.0)]
    pub unit_memory_gib: f64,

    /// Minimum concurrent OTLP gRPC ingest workers, rounded up to a multiple of the endpoint count.
    /// Each ramp step adds workers until the step's offered rate needs a mean Export latency of
    /// at most `--max-ingest-p99-ms`, up to 1024 workers.
    #[arg(long, default_value_t = 16)]
    pub ingest_workers: usize,

    /// Spreads ingest frames over the current hour and the hours before it, this many hours in
    /// all, so that a prefill writes that many hourly partitions. Freshness probes keep current
    /// timestamps.
    #[arg(long, default_value_t = 1)]
    pub backfill_hours: u64,

    /// Hours added to every ingest timestamp; negative values write into the past. Rows shifted
    /// into the future stay inside the queries' `now() - INTERVAL` windows until the clock passes
    /// them.
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    pub ingest_time_shift_hours: i64,

    /// Pooled OTLP gRPC HTTP/2 channels per flight endpoint.
    #[arg(long, default_value_t = 4)]
    pub grpc_conns: usize,

    /// Duration of each adaptive ramp step in seconds.
    #[arg(long, default_value_t = 60)]
    pub ramp_step_seconds: u64,

    /// Duration of the sustained soak phase in seconds.
    #[arg(long, default_value_t = 3600)]
    pub soak_seconds: u64,

    /// Raw MiB/s the soak offers, whatever the ramp found. `0` soaks at the highest ramp step that
    /// passed.
    #[arg(long, env = "SCENARIO_SOAK_MIB", default_value_t = 0.0)]
    pub soak_mib: f64,

    /// Comma-separated adaptive ramp target rates in raw MiB/s.
    #[arg(
        long,
        env = "RAMP_STEPS_MIB",
        default_value = "5,10,20,40,75,125,200,300,450,650,900,1200,1600,2000,2500"
    )]
    pub ramp_steps_mib: String,

    /// Steady concurrent SQL query rate (queries/s).
    #[arg(long, default_value_t = 2.0)]
    pub query_qps: f64,

    /// Maximum concurrent in-flight SQL queries.
    #[arg(long, default_value_t = 8)]
    pub max_query_in_flight: usize,

    /// Per-query HTTP timeout in seconds.
    #[arg(long, default_value_t = 60)]
    pub query_timeout_seconds: u64,

    /// Interval between freshness probes in seconds (`0` disables probes).
    #[arg(long, default_value_t = 5)]
    pub freshness_interval_seconds: u64,

    /// Maximum wait for a freshness probe record to become queryable in seconds.
    #[arg(long, default_value_t = 30)]
    pub freshness_timeout_seconds: u64,

    /// Table that `text_search` searches, such as `otel_logs` or a copy of it with a full-text
    /// index on `body`. When set, the query mix adds full-text searches of it, and search probes
    /// measure how long a new row takes to be found on each `--search-http-endpoint`. Empty
    /// runs neither.
    #[arg(long, env = "SCENARIO_SEARCH_TABLE", default_value = "")]
    pub search_table: String,

    /// The SQL query mix. `log-analytics` runs `LIKE` counts, group-bys and fetches over
    /// `otel_logs`, plus `text_search` of `--search-table` when it is set. `fts` runs only
    /// `text_match` counts, group-bys and fetches over `--search-table`, in the shapes of the
    /// Hippodrome log search queries (`test/scenario/search/hippodrome.yaml`), and before any load
    /// fails the run if `EXPLAIN` shows a query that the full-text index does not answer.
    #[arg(long, value_enum, default_value = "log-analytics")]
    pub query_mix: QueryMix,

    /// Spice HTTP endpoints the search probes poll, comma-separated, such as the per-pod DNS
    /// names of a headless Service. Defaults to `--http-endpoint`.
    #[arg(long, env = "SCENARIO_SEARCH_HTTP_ENDPOINT", value_delimiter = ',')]
    pub search_http_endpoint: Vec<String>,

    /// Interval between search probes in seconds (`0` disables them). Probes overlap: each
    /// starts on schedule whatever the earlier ones are waiting for.
    #[arg(long, default_value_t = 3)]
    pub search_probe_interval_seconds: u64,

    /// How long a search probe waits, from its acknowledgement, for each endpoint to find it.
    #[arg(long, default_value_t = 60)]
    pub search_probe_timeout_seconds: u64,

    /// Ramp and soak SLA ceiling for ingest error ratio.
    #[arg(long, default_value_t = 0.005)]
    pub max_ingest_error_ratio: f64,

    /// Ramp and soak SLA floor for achieved/offered ingest throughput ratio.
    #[arg(long, default_value_t = 0.85)]
    pub min_achieved_ratio: f64,

    /// Ramp and soak SLA ceiling for the ratio of offered SQL queries dropped because
    /// `--max-query-in-flight` queries were already running.
    #[arg(long, default_value_t = 0.05)]
    pub max_query_drop_ratio: f64,

    /// Ramp and soak SLA floor for freshness probe coverage: probes visible within
    /// `--freshness-timeout-seconds` over all probes run plus the times, scheduled every
    /// `--freshness-interval-seconds`, that passed while a failed probe ran.
    #[arg(long, default_value_t = 0.9)]
    pub min_freshness_coverage: f64,

    /// Ramp and soak SLA ceiling for ingest write p99 (ms).
    #[arg(long, default_value_t = 2000.0)]
    pub max_ingest_p99_ms: f64,

    /// Ramp and soak SLA ceiling for concurrent log query p99 (ms).
    #[arg(long, default_value_t = 5000.0)]
    pub max_query_p99_ms: f64,

    /// Ramp and soak SLA ceiling for freshness latency p99 (ms).
    #[arg(long, default_value_t = 10000.0)]
    pub max_freshness_p99_ms: f64,

    /// Count `otel_logs` rows before the first Export and after the last, and fail the soak
    /// unless the table gained every row the run's Exports acknowledged; rows beyond those are
    /// reported as `extra_rows`. Exports in flight when the run stops finish first. Other writers'
    /// rows must be left out with `--verify-rows-where`.
    #[arg(long, env = "SCENARIO_VERIFY_ROWS", default_value_t = false)]
    pub verify_rows: bool,

    /// With `--verify-rows`, how long to keep counting after the run for acknowledged rows to
    /// become queryable.
    #[arg(long, default_value_t = 60)]
    pub verify_rows_wait_seconds: u64,

    /// With `--verify-rows`, an SQL predicate both counts add, to leave out rows other writers
    /// send to `otel_logs` (for example `scope_name LIKE 'tenant-%'`). The counts always skip
    /// rows older than this run's earliest ingest timestamp, so retention of older rows does not
    /// change them.
    #[arg(long, env = "SCENARIO_VERIFY_ROWS_WHERE", default_value = "")]
    pub verify_rows_where: String,

    /// Output path for `headline.json`.
    #[arg(long, env = "HEADLINE_PATH", default_value = "/results/headline.json")]
    pub headline_path: PathBuf,

    /// Output path for `summary.json`.
    #[arg(long, env = "SUMMARY_PATH", default_value = "/results/summary.json")]
    pub summary_path: PathBuf,

    /// Output path for the per-minute JSON Lines time series. Defaults to `timeseries.jsonl` in
    /// the directory of `--summary-path`.
    #[arg(long, env = "TIMESERIES_PATH")]
    pub timeseries_path: Option<PathBuf>,

    /// Local directory containing `manifest/chunks.jsonl` and `.otlp.zst` chunks.
    #[arg(long, env = "CORPUS_DIR", default_value = "")]
    pub corpus_dir: String,

    /// RustFS/S3 endpoint URL for real log corpus chunks.
    #[arg(long, env = "CORPUS_S3_ENDPOINT", default_value = "")]
    pub corpus_s3_endpoint: String,

    /// RustFS/S3 bucket name for real log corpus chunks.
    #[arg(long, env = "CORPUS_S3_BUCKET", default_value = "")]
    pub corpus_s3_bucket: String,

    /// Optional S3 key prefix inside `--corpus-s3-bucket`.
    #[arg(long, env = "CORPUS_S3_PREFIX", default_value = "")]
    pub corpus_s3_prefix: String,

    /// S3 region for corpus reads.
    #[arg(long, env = "CORPUS_S3_REGION", default_value = "us-east-1")]
    pub corpus_s3_region: String,

    /// Maximum raw MiB to preload into the in-memory replay ring.
    #[arg(long, default_value_t = 512)]
    pub ring_mib: u64,

    /// Allow synthetic logs when no corpus is provided (for local dev/CI self-tests only).
    #[arg(long, default_value_t = false)]
    pub synthetic_fallback: bool,

    /// Number of simulated tenants per block (`0` disables multi-tenant scoping).
    #[arg(long, env = "SCENARIO_TENANTS", default_value_t = 0)]
    pub tenants: usize,

    /// Number of independent copies of the `--tenants` population. Tenant IDs span
    /// `tenants × blocks`. Each block gets an equal share of traffic with the same
    /// distribution, so the largest tenant's volume stays fixed as traffic scales with blocks.
    #[arg(long, env = "TENANT_BLOCKS", default_value_t = 1)]
    pub tenant_blocks: usize,

    /// `otel_logs` column used to carry tenant identity when `--tenants > 0`.
    #[arg(long, env = "SCENARIO_TENANT_COLUMN", default_value = "scope_name")]
    pub tenant_column: String,

    /// Tenant traffic distribution when `--tenants > 0`.
    #[arg(
        long,
        value_enum,
        env = "SCENARIO_TENANT_DISTRIBUTION",
        default_value_t = TenantDistribution::Zipf
    )]
    pub tenant_distribution: TenantDistribution,
}

#[derive(Debug, Clone)]
struct ScenarioConfig {
    args: ScenarioArgs,
    ramp_steps_mib: Vec<f64>,
    tenant_pool: Option<TenantPool>,
    write_key: String,
    read_key: String,
    corpus_s3_access_key: String,
    corpus_s3_secret_key: String,
}

/// Version of the `summary.json` layout. Version 2 records every OTLP Export in the ingest
/// latency percentiles, failed ones at their elapsed time; version 1 recorded only successful
/// Exports, so its ingest percentiles are not comparable with version 2's.
const SUMMARY_SCHEMA_VERSION: u32 = 2;

/// `--verify-rows`: the pause between counts after the run, and the timeout of one count.
const ROW_CHECK_POLL: Duration = Duration::from_secs(5);
const ROW_COUNT_TIMEOUT: Duration = Duration::from_secs(60);

/// Upper bound on ingest workers, whatever the offered rate.
const MAX_INGEST_WORKERS: usize = 1024;

/// Worker utilization at or above which every ingest worker is inside an Export nearly all the
/// time, so the generator cannot offer more than it does.
const GENERATOR_SATURATED_UTILIZATION: f64 = 0.95;

/// Length of one row of the per-minute time series; ramp step and soak boundaries also end a row.
const TIMESERIES_BUCKET: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Serialize)]
struct RampStepResult {
    step: usize,
    offered_mib_per_sec: f64,
    achieved_mib_per_sec: f64,
    tb_per_day_per_unit: f64,
    tb_per_day_total: f64,
    ingest_requests: u64,
    ingest_errors: u64,
    ingest_p99_ms: Option<f64>,
    ingest_p999_ms: Option<f64>,
    ingest_stall_seconds: f64,
    ingest_workers: usize,
    ingest_worker_utilization: f64,
    generator_saturated: bool,
    query_requests: u64,
    query_errors: u64,
    query_offered: u64,
    query_dropped: u64,
    query_p99_ms: Option<f64>,
    freshness_p99_ms: Option<f64>,
    freshness_scheduled: u64,
    freshness_coverage: Option<f64>,
    cross_tenant_leaks: u64,
    passed: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    breach_reason: String,
}

/// Occurrences of one kind of error over the whole run. Offsets are seconds since the scenario
/// started; `soak_start_offset_seconds` in the summary places them against the soak.
#[derive(Debug, Clone, Serialize, PartialEq)]
struct ErrorKindSummary {
    count: u64,
    first_offset_seconds: f64,
    last_offset_seconds: f64,
    example: String,
}

#[derive(Debug, Clone, Serialize)]
struct FamilySummary {
    count: u64,
    errors: u64,
    p99_ms: Option<f64>,
    max_ms: f64,
    cache_hits: u64,
}

#[derive(Debug, Clone, Serialize)]
struct QuerySummary {
    family: String,
    count: u64,
    errors: u64,
    empty: u64,
    cache_hits: u64,
    p99_ms: Option<f64>,
    max_ms: f64,
    rows_min: Option<usize>,
    rows_max: Option<usize>,
}

#[derive(Debug, Clone, Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat JSON summary read by harness scripts"
)]
struct Headline {
    schema_version: u32,
    ingest_latency_includes_failed: bool,
    run_id: String,
    profile: String,
    #[serde(skip_serializing_if = "is_false")]
    cancelled: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    cancelled_phase: String,
    units: f64,
    unit_cores: f64,
    unit_memory_gib: f64,
    tenants: usize,
    tenant_blocks: usize,
    #[serde(skip_serializing_if = "String::is_empty")]
    tenant_column: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    tenant_distribution: String,
    cross_tenant_leaks: u64,
    corpus_synthetic: bool,
    corpus_chunks_loaded: usize,
    corpus_ring_frames: usize,
    corpus_ring_raw_bytes: u64,
    corpus_sources: BTreeMap<String, usize>,
    soak_duration_seconds: f64,
    soak_offered_mib_per_sec: f64,
    soak_achieved_mib_per_sec: f64,
    tb_per_day_per_unit: f64,
    tb_per_day_total: f64,
    mb_per_sec_per_core: f64,
    soak_rows: u64,
    soak_raw_bytes: u64,
    soak_rows_per_second: f64,
    soak_start_offset_seconds: Option<f64>,
    ingest_p99_ms: Option<f64>,
    ingest_p999_ms: Option<f64>,
    ingest_errors: u64,
    ingest_requests: u64,
    /// Worker-seconds spent inside failed Exports.
    ingest_stall_seconds: f64,
    /// `ingest_stall_seconds` over the time all soak Exports took.
    ingest_stall_ratio: f64,
    ingest_workers: usize,
    ingest_worker_utilization: f64,
    /// Ingest workers were inside Exports at least 95% of the soak, so the offered rate is an
    /// upper bound on what the generator sent. Below the 1024-worker limit, workers are sized for
    /// Exports that take `--max-ingest-p99-ms`, so this means Exports took longer than that.
    generator_saturated: bool,
    /// Mean Exports in flight over the soak.
    ingest_in_flight_mean: f64,
    /// CPU cores this process used over the soak, against the cores it may use.
    generator_cpu_cores: Option<f64>,
    generator_cpu_available_cores: f64,
    /// The generator, not the server, limited the soak (its CPU, or too few workers for the rate,
    /// all busy, with Exports within the P99 limit), so the soak rate is not a valid server
    /// result; the soak fails.
    generator_bound: bool,
    query_requests: u64,
    query_offered: u64,
    query_dropped: u64,
    query_drop_ratio: Option<f64>,
    query_achieved_qps: f64,
    query_p99_ms: Option<f64>,
    query_errors: u64,
    query_cache_hits: u64,
    freshness_samples: u64,
    freshness_errors: u64,
    /// Scheduled probe times that passed while a failed probe ran.
    freshness_skipped: u64,
    freshness_scheduled: u64,
    freshness_coverage: Option<f64>,
    freshness_p99_ms: Option<f64>,
    /// Soak gates: achieved rate, ingest errors, query drops, freshness coverage, the ingest,
    /// query and freshness P99 limits and cross-tenant leaks, with the thresholds the ramp steps
    /// use; a cancelled or generator-bound run; and with `--verify-rows` the row check.
    soak_passed: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    soak_breach_reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    row_check: Option<RowCheck>,
    /// `--search-table`; empty when the run did not search.
    #[serde(skip_serializing_if = "String::is_empty")]
    search_table: String,
    /// The soak's search probes on each `--search-http-endpoint`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    search_probes: Vec<SearchProbeSummary>,
    /// Search probes in the soak whose write failed, so no endpoint was polled for them.
    #[serde(skip_serializing_if = "Option::is_none")]
    search_probe_write_errors: Option<u64>,
    /// Scheduled soak search probes not started because their timeout would end after the soak:
    /// the soak's last `--search-probe-timeout-seconds` plus the write timeout go unsampled.
    #[serde(skip_serializing_if = "Option::is_none")]
    search_probes_not_started: Option<u64>,
    ramp_ceiling_reached: bool,
    ramp_steps: Vec<RampStepResult>,
    ingest_error_kinds: BTreeMap<String, ErrorKindSummary>,
    query_error_kinds: BTreeMap<String, ErrorKindSummary>,
    families: BTreeMap<String, FamilySummary>,
    queries: BTreeMap<String, QuerySummary>,
    endpoints: Vec<EndpointSummary>,
}

/// Ingest totals for one flight endpoint over the whole run (ramp and soak). `rows` and
/// `raw_bytes` count acknowledged exports only.
#[derive(Debug, Clone, Serialize)]
struct EndpointSummary {
    endpoint: String,
    ingest_workers: usize,
    rows: u64,
    raw_bytes: u64,
    ingest_requests: u64,
    ingest_errors: u64,
}

/// The soak's search probes on one endpoint. `search_*` times run from a probe's
/// acknowledgement until `text_search` found it on this endpoint, `sql_*` times until SQL saw the
/// row there; percentiles cover the probes found, `probes` of them in all.
#[derive(Debug, Clone, Serialize, PartialEq)]
struct SearchProbeSummary {
    endpoint: String,
    probes: u64,
    found: u64,
    missed: u64,
    sql_missed: u64,
    /// Probe queries that failed or timed out, by query.
    sql_query_errors: u64,
    search_query_errors: u64,
    /// Milliseconds from the write's acknowledgement, counting each missed probe as slower than
    /// every find: `None` when the percentile falls among the misses (beyond the timeout), and
    /// the maximum is `None` once any probe missed.
    search_p99_ms: Option<f64>,
    search_p999_ms: Option<f64>,
    search_max_ms: Option<f64>,
    sql_p99_ms: Option<f64>,
    sql_max_ms: Option<f64>,
}

/// `--verify-rows` result: `otel_logs` rows against the rows the run's Exports carried,
/// freshness probes included.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
struct RowCheck {
    table_rows_before: u64,
    /// `None` when no count succeeded after the last Export.
    table_rows_after: Option<u64>,
    acked_rows: u64,
    /// Rows in failed Exports, which the table may or may not hold.
    unconfirmed_rows: u64,
    /// The table gained exactly `acked_rows`.
    exact: bool,
    /// Rows the table gained beyond `acked_rows`: failed Exports that landed, or duplicates
    /// when more than `unconfirmed_rows`. Reported, not a breach.
    extra_rows: Option<i128>,
    #[serde(skip_serializing_if = "String::is_empty")]
    count_error: String,
    /// The count both sides ran, so a harness can count again, for example after a restart.
    count_sql: String,
}

impl RowCheck {
    fn rows_added(&self) -> Option<i128> {
        self.table_rows_after
            .map(|after| i128::from(after) - i128::from(self.table_rows_before))
    }

    /// Why the table does not show every acknowledged row to queries.
    fn breach(&self) -> Option<String> {
        let Some(added) = self.rows_added() else {
            return Some(format!(
                "row check: otel_logs was not counted after the run: {}",
                self.count_error
            ));
        };
        let acked = i128::from(self.acked_rows);
        (added < acked).then(|| {
            let trailing = if self.count_error.is_empty() {
                String::new()
            } else {
                format!(" (later counts failed: {})", self.count_error)
            };
            format!(
                "row check: otel_logs gained {added} rows but the run's Exports acknowledged {acked}{trailing}"
            )
        })
    }
}

/// Rows the run's Exports carried, by whether the Export succeeded.
#[derive(Debug, Default)]
struct RowLedger {
    acked: AtomicU64,
    unconfirmed: AtomicU64,
}

impl RowLedger {
    /// Records an Export of `rows` rows: on success the rows less any the server rejected in a
    /// partial success are acknowledged; a failed Export's rows are unconfirmed.
    fn record(
        &self,
        rows: u64,
        res: &std::result::Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status>,
    ) {
        match res {
            Ok(resp) => {
                let rejected = resp
                    .get_ref()
                    .partial_success
                    .as_ref()
                    .map_or(0, |p| u64::try_from(p.rejected_log_records).unwrap_or(0));
                self.acked
                    .fetch_add(rows.saturating_sub(rejected), Ordering::Relaxed);
            }
            Err(_) => {
                self.unconfirmed.fetch_add(rows, Ordering::Relaxed);
            }
        }
    }
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if signature"
)]
fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Debug, Clone)]
struct ReplayFrame {
    template: ExportLogsServiceRequest,
    rows: u64,
    raw_bytes: u64,
}

#[derive(Debug, Clone)]
struct ScenarioCorpusRing {
    frames: Vec<ReplayFrame>,
    total_rows: u64,
    total_raw_bytes: u64,
    chunks_loaded: usize,
    source_summary: BTreeMap<String, usize>,
    services: Vec<String>,
    high_terms: Vec<String>,
    low_terms: Vec<String>,
    /// Common two-word and four-word runs of body words, for phrase queries.
    phrases: Vec<String>,
    long_phrases: Vec<String>,
    synthetic: bool,
}

/// Runs the cluster scenario benchmark and returns `Ok(true)` if interrupted by `SIGTERM`/`SIGINT`
/// after flushing partial metrics and writing `headline.json`/`summary.json`.
pub async fn run_scenario(args: &ScenarioArgs) -> Result<bool> {
    let ramp_steps_mib = parse_ramp_steps(&args.ramp_steps_mib)?;
    fixed_soak_rate(args)?;
    validate_search_table(&args.search_table)?;
    anyhow::ensure!(
        args.query_mix != QueryMix::Fts || !args.search_table.is_empty(),
        "--query-mix fts needs --search-table"
    );
    let tenant_pool = TenantPool::from_args(args)?;
    let cfg = ScenarioConfig {
        args: args.clone(),
        ramp_steps_mib,
        tenant_pool,
        write_key: std::env::var("SPICE_WRITE_KEY").unwrap_or_default(),
        read_key: std::env::var("SPICE_API_KEY").unwrap_or_default(),
        corpus_s3_access_key: std::env::var("CORPUS_S3_ACCESS_KEY").unwrap_or_default(),
        corpus_s3_secret_key: std::env::var("CORPUS_S3_SECRET_KEY").unwrap_or_default(),
    };

    let ring = Arc::new(load_scenario_corpus(&cfg).await?);
    #[expect(clippy::cast_precision_loss, reason = "display MiB fits in f64")]
    let ring_mib = ring.total_raw_bytes as f64 / (1024.0 * 1024.0);
    eprintln!(
        "loaded corpus: synthetic={} chunks={} frames={} rows={} raw={ring_mib:.1} MiB services={}",
        ring.synthetic,
        ring.chunks_loaded,
        ring.frames.len(),
        ring.total_rows,
        ring.services.len()
    );

    let cancel = Arc::new(CancelToken::new());
    let signal_cancel = Arc::clone(&cancel);
    tokio::spawn(async move {
        wait_for_termination_signal().await;
        signal_cancel.cancel();
    });

    let headline = run_benchmark(&cfg, &ring, Arc::clone(&cancel)).await?;

    write_json_file(&cfg.args.headline_path, &headline)?;
    write_json_file(&cfg.args.summary_path, &headline)?;

    if let Some(rc) = &headline.row_check {
        eprintln!(
            "ROW CHECK: acked_rows={} unconfirmed_rows={} table_rows_before={} table_rows_after={} extra_rows={} exact={}",
            rc.acked_rows,
            rc.unconfirmed_rows,
            rc.table_rows_before,
            rc.table_rows_after
                .map_or_else(|| "unknown".to_string(), |n| n.to_string()),
            rc.extra_rows
                .map_or_else(|| "unknown".to_string(), |n| n.to_string()),
            rc.exact
        );
    }
    let status_suffix = if headline.cancelled {
        format!(" [CANCELLED during {}]", headline.cancelled_phase)
    } else {
        String::new()
    };
    eprintln!(
        "RESULT: {:.1} GB/day per unit ({:.2} MB/s/core), {:.1} GB/day total | query_errors={} ingest_errors={} ingest_stall={:.0}s ({:.1}% of Export time) cache_hits={} cross_tenant_leaks={} soak_passed={}{status_suffix}",
        headline.tb_per_day_per_unit * 1000.0,
        headline.mb_per_sec_per_core,
        headline.tb_per_day_total * 1000.0,
        headline.query_errors,
        headline.ingest_errors,
        headline.ingest_stall_seconds,
        headline.ingest_stall_ratio * 100.0,
        headline.query_cache_hits,
        headline.cross_tenant_leaks,
        headline.soak_passed
    );
    for p in &headline.search_probes {
        // `None` with misses means beyond the timeout.
        let ms = |v: Option<f64>, missed: u64| {
            v.map_or_else(
                || if missed > 0 { "> timeout" } else { "none" }.to_string(),
                |v| format!("{v:.0} ms"),
            )
        };
        eprintln!(
            "SEARCH PROBES ({}): {} found of {} (missed={} sql_errors={} search_errors={}) search p99={} p99.9={} max={} | sql p99={}",
            p.endpoint,
            p.found,
            p.probes,
            p.missed,
            p.sql_query_errors,
            p.search_query_errors,
            ms(p.search_p99_ms, p.missed),
            ms(p.search_p999_ms, p.missed),
            ms(p.search_max_ms, p.missed),
            ms(p.sql_p99_ms, p.sql_missed)
        );
    }
    if headline.generator_bound {
        eprintln!("GENERATOR-BOUND: the soak rate is not a valid server result");
    }
    if !headline.soak_passed {
        eprintln!("SOAK BREACH: {}", headline.soak_breach_reason);
    }

    Ok(headline.cancelled)
}

async fn wait_for_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).ok();
        let ctrl_c = tokio::signal::ctrl_c();
        if let Some(ref mut sigterm) = term {
            tokio::select! {
                _ = sigterm.recv() => {}
                _ = ctrl_c => {}
            }
        } else {
            let _ = ctrl_c.await;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

struct CancelToken {
    flag: AtomicBool,
    notify: Notify,
}

impl CancelToken {
    fn new() -> Self {
        Self {
            flag: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let notified = self.notify.notified();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }

    /// Sleeps for `dur` unless cancelled; returns `true` if the full duration elapsed.
    async fn sleep(&self, dur: Duration) -> bool {
        if dur.is_zero() {
            return !self.is_cancelled();
        }
        tokio::select! {
            () = self.cancelled() => false,
            () = tokio::time::sleep(dur) => true,
        }
    }
}

struct ByteRateLimiter {
    inner: Mutex<RateLimiterState>,
    /// Waiters take tokens one at a time in arrival order, so only the first one polls `inner`.
    turn: tokio::sync::Mutex<()>,
}

struct RateLimiterState {
    bytes_per_sec: f64,
    tokens: f64,
    max_burst: f64,
    last_refill: Instant,
}

impl ByteRateLimiter {
    fn new(mib_per_sec: f64) -> Self {
        let bps = mib_per_sec.max(0.1) * 1024.0 * 1024.0;
        Self {
            inner: Mutex::new(RateLimiterState {
                bytes_per_sec: bps,
                tokens: bps * 0.25,
                max_burst: (bps * 0.5).max(4.0 * 1024.0 * 1024.0),
                last_refill: Instant::now(),
            }),
            turn: tokio::sync::Mutex::new(()),
        }
    }

    fn set_rate_mib(&self, mib_per_sec: f64) {
        let bps = mib_per_sec.max(0.1) * 1024.0 * 1024.0;
        let mut st = lock_unpoisoned(&self.inner);
        st.bytes_per_sec = bps;
        st.max_burst = (bps * 0.5).max(4.0 * 1024.0 * 1024.0);
        if st.tokens > st.max_burst {
            st.tokens = st.max_burst;
        }
    }

    async fn wait(&self, cancel: &CancelToken, n_bytes: u64) -> bool {
        #[expect(
            clippy::cast_precision_loss,
            reason = "batch raw byte size fits in f64"
        )]
        let need = n_bytes as f64;
        let _turn = tokio::select! {
            turn = self.turn.lock() => turn,
            () = cancel.cancelled() => return false,
        };
        loop {
            if cancel.is_cancelled() {
                return false;
            }
            let wait_secs = {
                let mut st = lock_unpoisoned(&self.inner);
                let now = Instant::now();
                let elapsed = now.saturating_duration_since(st.last_refill).as_secs_f64();
                if elapsed > 0.0 {
                    st.tokens = (st.tokens + elapsed * st.bytes_per_sec).min(st.max_burst);
                    st.last_refill = now;
                }
                if st.tokens >= need || st.tokens >= st.max_burst * 0.99 {
                    st.tokens -= need;
                    return true;
                }
                ((need - st.tokens) / st.bytes_per_sec).clamp(0.002, 0.25)
            };
            if !cancel.sleep(Duration::from_secs_f64(wait_secs)).await {
                return false;
            }
        }
    }
}

struct Histogram {
    inner: Mutex<HistogramInner>,
}

struct HistogramInner {
    buckets: Vec<u64>,
    count: u64,
    sum: f64,
    max_val: f64,
    samples: Vec<f64>,
    max_keep: usize,
    seen: u64,
    rng: StdRng,
}

#[derive(Debug, Clone)]
struct HistogramSnapshot {
    count: u64,
    sum: f64,
    max: f64,
    buckets: Vec<u64>,
}

impl Histogram {
    fn new(max_keep: usize) -> Self {
        let cap = if max_keep == 0 { 200_000 } else { max_keep };
        Self {
            inner: Mutex::new(HistogramInner {
                buckets: vec![0; LATENCY_BOUNDS_MS.len() + 1],
                count: 0,
                sum: 0.0,
                max_val: 0.0,
                samples: Vec::new(),
                max_keep: cap,
                seen: 0,
                rng: StdRng::seed_from_u64(0x5a17_c0de_9e37_79b9),
            }),
        }
    }

    fn observe(&self, v: f64) {
        if !v.is_finite() || v < 0.0 {
            return;
        }
        let mut inner = lock_unpoisoned(&self.inner);
        inner.count += 1;
        inner.sum += v;
        if v > inner.max_val {
            inner.max_val = v;
        }
        let idx = LATENCY_BOUNDS_MS.partition_point(|b| *b < v);
        inner.buckets[idx] += 1;

        inner.seen += 1;
        let seen = inner.seen;
        if inner.samples.len() < inner.max_keep {
            inner.samples.push(v);
        } else {
            let slot = inner.rng.random_range(0..seen);
            if let Ok(slot_idx) = usize::try_from(slot)
                && slot_idx < inner.max_keep
            {
                inner.samples[slot_idx] = v;
            }
        }
    }

    fn snapshot(&self) -> HistogramSnapshot {
        let inner = lock_unpoisoned(&self.inner);
        HistogramSnapshot {
            count: inner.count,
            sum: inner.sum,
            max: inner.max_val,
            buckets: inner.buckets.clone(),
        }
    }

    fn percentile(&self, q: f64) -> Option<f64> {
        let mut samples = {
            let inner = lock_unpoisoned(&self.inner);
            if inner.samples.is_empty() {
                return None;
            }
            inner.samples.clone()
        };
        samples.sort_by(f64::total_cmp);
        #[expect(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "percentile index fits in usize"
        )]
        let raw_idx = (q * samples.len() as f64).ceil().max(1.0) as usize - 1;
        let idx = raw_idx.min(samples.len() - 1);
        Some(samples[idx])
    }

    /// The nearest-rank `q` percentile of the observed values together with `censored` more that
    /// are larger than all of them (probes that timed out): `None` when it falls among those, or
    /// when there are no values.
    fn percentile_censored(&self, q: f64, censored: u64) -> Option<f64> {
        let (mut samples, observed) = {
            let inner = lock_unpoisoned(&self.inner);
            if inner.samples.is_empty() {
                return None;
            }
            (inner.samples.clone(), inner.seen)
        };
        samples.sort_by(f64::total_cmp);
        #[expect(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "ranks fit in u64"
        )]
        let rank = (q * (observed + censored) as f64).ceil().max(1.0) as u64;
        if rank > observed {
            return None;
        }
        // The kept samples are a uniform sample of the observed values; scale the rank to them.
        let n = samples.len() as u64;
        let idx = usize::try_from((rank * n).div_ceil(observed).max(1) - 1).ok()?;
        samples.get(idx.min(samples.len() - 1)).copied()
    }
}

struct QueryStat {
    family: &'static str,
    hist: Histogram,
    inner: Mutex<QueryStatCounters>,
}

#[derive(Default)]
struct QueryStatCounters {
    errors: u64,
    empty: u64,
    cache_hits: u64,
    rows_min: Option<usize>,
    rows_max: Option<usize>,
}

impl QueryStat {
    fn new(family: &'static str) -> Self {
        Self {
            family,
            hist: Histogram::new(50_000),
            inner: Mutex::new(QueryStatCounters::default()),
        }
    }

    fn record(&self, res: &QueryResult) {
        let mut c = lock_unpoisoned(&self.inner);
        if res.cache_hit {
            c.cache_hits += 1;
        }
        if res.err.is_some() {
            c.errors += 1;
            return;
        }
        if res.rows == 0 {
            c.empty += 1;
        }
        c.rows_min = Some(c.rows_min.map_or(res.rows, |m| m.min(res.rows)));
        c.rows_max = Some(c.rows_max.map_or(res.rows, |m| m.max(res.rows)));
        drop(c);
        self.hist.observe(res.duration_ms);
    }
}

struct WindowCounters {
    inner: Mutex<WindowScalarCounters>,
    ingest_hist: Histogram,
    query_hist: Histogram,
    freshness_hist: Histogram,
    per_family: BTreeMap<&'static str, QueryStat>,
    per_query: BTreeMap<&'static str, QueryStat>,
}

#[derive(Default, Clone, Copy, PartialEq)]
struct WindowScalarCounters {
    raw_bytes: u64,
    rows: u64,
    ingest_ok: u64,
    ingest_err: u64,
    /// Sum of every Export's duration: the worker-milliseconds spent waiting on the sink.
    ingest_busy_ms: f64,
    /// Sum of failed Exports' durations.
    ingest_stall_ms: f64,
    query_ok: u64,
    query_err: u64,
    query_dropped: u64,
    query_offered: u64,
    query_cache_hit: u64,
    cross_tenant_leaks: u64,
    freshness_err: u64,
    freshness_skipped: u64,
}

impl WindowScalarCounters {
    fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

impl WindowCounters {
    fn new() -> Self {
        let mut per_family = BTreeMap::new();
        for fam in QUERY_FAMILIES {
            per_family.insert(fam, QueryStat::new(fam));
        }
        let mut per_query = BTreeMap::new();
        for spec in SCENARIO_QUERY_MIX
            .iter()
            .chain(SEARCH_QUERY_MIX)
            .chain(FTS_QUERY_MIX)
        {
            per_query.insert(spec.name, QueryStat::new(spec.family));
        }
        Self {
            inner: Mutex::new(WindowScalarCounters::default()),
            ingest_hist: Histogram::new(200_000),
            query_hist: Histogram::new(200_000),
            freshness_hist: Histogram::new(50_000),
            per_family,
            per_query,
        }
    }

    fn record_ingest(&self, rows: u64, raw_bytes: u64, dur_ms: f64, ok: bool) {
        {
            let mut st = lock_unpoisoned(&self.inner);
            st.ingest_busy_ms += dur_ms;
            if ok {
                st.ingest_ok += 1;
                st.rows += rows;
                st.raw_bytes += raw_bytes;
            } else {
                st.ingest_err += 1;
                st.ingest_stall_ms += dur_ms;
            }
        }
        self.ingest_hist.observe(dur_ms);
    }

    fn record_query_offered(&self) {
        lock_unpoisoned(&self.inner).query_offered += 1;
    }

    fn record_query_dropped(&self) {
        lock_unpoisoned(&self.inner).query_dropped += 1;
    }

    fn record_query(&self, spec: &QuerySpec, res: &QueryResult) {
        {
            let mut st = lock_unpoisoned(&self.inner);
            if res.cache_hit {
                st.query_cache_hit += 1;
            }
            st.cross_tenant_leaks += res.cross_tenant_leaks;
            if res.err.is_some() {
                st.query_err += 1;
            } else {
                st.query_ok += 1;
            }
        }
        if res.err.is_none() {
            self.query_hist.observe(res.duration_ms);
        }
        if let Some(fam) = self.per_family.get(spec.family) {
            fam.record(res);
        }
        if let Some(qs) = self.per_query.get(spec.name) {
            qs.record(res);
        }
    }

    fn record_freshness(&self, dur_ms: f64, ok: bool) {
        if !ok {
            lock_unpoisoned(&self.inner).freshness_err += 1;
            return;
        }
        self.freshness_hist.observe(dur_ms);
    }

    fn record_freshness_skipped(&self, n: u64) {
        lock_unpoisoned(&self.inner).freshness_skipped += n;
    }

    fn scalars(&self) -> WindowScalarCounters {
        *lock_unpoisoned(&self.inner)
    }

    /// The load numbers of this window as the SLA gates read them, from the snapshot `s` of its
    /// scalars.
    fn gate_input(
        &self,
        s: &WindowScalarCounters,
        offered_mib: f64,
        dur_sec: f64,
    ) -> WindowGateInput {
        let dur = if dur_sec <= 0.0 { 1.0 } else { dur_sec };
        #[expect(clippy::cast_precision_loss, reason = "byte count fits in f64")]
        let achieved_mib = s.raw_bytes as f64 / dur / (1024.0 * 1024.0);
        let freshness_samples = self.freshness_hist.snapshot().count;
        WindowGateInput {
            offered_mib,
            achieved_mib,
            ingest_requests: s.ingest_ok + s.ingest_err,
            ingest_errors: s.ingest_err,
            query_requests: s.query_ok + s.query_err,
            query_errors: s.query_err,
            query_offered: s.query_offered,
            query_dropped: s.query_dropped,
            freshness_samples,
            freshness_scheduled: freshness_samples + s.freshness_err + s.freshness_skipped,
            cross_tenant_leaks: s.cross_tenant_leaks,
        }
    }
}

/// The current ramp step or soak window and the current row of the per-minute time series.
/// Between phases both are windows that nothing reads.
struct ActiveWindows {
    cur: Mutex<[Arc<WindowCounters>; 2]>,
}

impl ActiveWindows {
    fn new() -> Self {
        Self {
            cur: Mutex::new([
                Arc::new(WindowCounters::new()),
                Arc::new(WindowCounters::new()),
            ]),
        }
    }

    /// Both current windows. Events that belong together, such as a query offered and then
    /// dropped, are recorded through one pair so that they land in the same windows.
    fn current(&self) -> RecordingWindows {
        let [phase, minute] = &*lock_unpoisoned(&self.cur);
        RecordingWindows([Arc::clone(phase), Arc::clone(minute)])
    }

    /// Replaces the time series window and returns the one it replaced.
    fn swap_minute(&self, next: Arc<WindowCounters>) -> Arc<WindowCounters> {
        std::mem::replace(&mut lock_unpoisoned(&self.cur)[1], next)
    }

    /// Replaces both windows at once and returns the time series window it replaced.
    fn swap_both(
        &self,
        phase: Arc<WindowCounters>,
        minute: Arc<WindowCounters>,
    ) -> Arc<WindowCounters> {
        let mut cur = lock_unpoisoned(&self.cur);
        cur[0] = phase;
        std::mem::replace(&mut cur[1], minute)
    }
}

/// Records each event into a ramp step or soak window and a time series row.
struct RecordingWindows([Arc<WindowCounters>; 2]);

impl RecordingWindows {
    fn record_ingest(&self, rows: u64, raw_bytes: u64, dur_ms: f64, ok: bool) {
        for w in &self.0 {
            w.record_ingest(rows, raw_bytes, dur_ms, ok);
        }
    }

    fn record_query_offered(&self) {
        for w in &self.0 {
            w.record_query_offered();
        }
    }

    fn record_query_dropped(&self) {
        for w in &self.0 {
            w.record_query_dropped();
        }
    }

    fn record_query(&self, spec: &QuerySpec, res: &QueryResult) {
        for w in &self.0 {
            w.record_query(spec, res);
        }
    }

    fn record_freshness(&self, dur_ms: f64, ok: bool) {
        for w in &self.0 {
            w.record_freshness(dur_ms, ok);
        }
    }

    fn record_freshness_skipped(&self, n: u64) {
        for w in &self.0 {
            w.record_freshness_skipped(n);
        }
    }
}

struct MetricsRegistry {
    start_time_ns: u64,
    resource_attrs: BTreeMap<String, String>,
    units: f64,
    unit_cores: f64,
    multi_tenant: bool,
    state: Mutex<MetricsState>,
    ingest: Vec<EndpointIngest>,
    freshness_hist_ramp: Histogram,
    freshness_hist_soak: Histogram,
    query_hists: BTreeMap<(&'static str, &'static str), Histogram>,
    /// One per search probe endpoint; empty without `--search-table`.
    search_probes: Vec<EndpointSearchProbe>,
    /// Search probes whose write failed, by phase.
    search_probe_write_errors: Mutex<PhaseCounters>,
    /// Soak search probes not started because they could not end inside the soak.
    search_probes_not_started: AtomicU64,
}

struct MetricsState {
    phase_name: &'static str,
    phase_num: f64,
    offered_mib_per_sec: f64,
    achieved_mib_per_sec: f64,
    tb_per_day_per_unit: f64,
    tb_per_day_total: f64,
    soak_tb_per_day: f64,
    soak_tb_per_day_total: f64,
    mb_per_sec_per_core: f64,
    has_soak_tb: bool,
    soak_cancelled: bool,
    query_ok: PhaseCounters,
    query_err: ErrorCounts,
    query_cache: PhaseCounters,
    query_dropped: PhaseCounters,
    cross_tenant_leaks: PhaseCounters,
    freshness_err: PhaseCounters,
}

#[derive(Default, Clone, Copy)]
struct PhaseCounters {
    ramp: u64,
    soak: u64,
}

impl PhaseCounters {
    fn add(&mut self, phase: &str, delta: u64) {
        if phase == "soak" {
            self.soak += delta;
        } else {
            self.ramp += delta;
        }
    }

    fn get(self, phase: &str) -> u64 {
        if phase == "soak" {
            self.soak
        } else {
            self.ramp
        }
    }

    fn total(self) -> u64 {
        self.ramp.saturating_add(self.soak)
    }
}

#[derive(Clone, Copy)]
enum MetricErrorKind {
    Timeout,
    Error,
}

#[derive(Default, Clone, Copy)]
struct ErrorCounts {
    total: PhaseCounters,
    timeouts: PhaseCounters,
}

impl ErrorCounts {
    fn record(&mut self, phase: &str, kind: MetricErrorKind) {
        self.total.add(phase, 1);
        if matches!(kind, MetricErrorKind::Timeout) {
            self.timeouts.add(phase, 1);
        }
    }

    fn total(self) -> u64 {
        self.total.total()
    }

    fn series(self, attrs: &[KeyValue]) -> [(Vec<KeyValue>, PhaseCounters); 2] {
        let errors = PhaseCounters {
            ramp: self.total.ramp - self.timeouts.ramp,
            soak: self.total.soak - self.timeouts.soak,
        };
        [("timeout", self.timeouts), ("error", errors)].map(|(kind, counts)| {
            let mut labels = attrs.to_vec();
            labels.push(kv_str("kind", kind));
            (labels, counts)
        })
    }
}

struct EndpointIngest {
    endpoint: String,
    counts: Mutex<IngestCounts>,
    hist_ramp: Histogram,
    hist_soak: Histogram,
}

#[derive(Default, Clone, Copy)]
struct IngestCounts {
    raw_bytes: PhaseCounters,
    rows: PhaseCounters,
    ok: PhaseCounters,
    err: ErrorCounts,
}

impl EndpointIngest {
    fn new(endpoint: String) -> Self {
        Self {
            endpoint,
            counts: Mutex::new(IngestCounts::default()),
            hist_ramp: Histogram::new(100_000),
            hist_soak: Histogram::new(200_000),
        }
    }

    fn counts(&self) -> IngestCounts {
        *lock_unpoisoned(&self.counts)
    }

    fn attrs(&self) -> Vec<KeyValue> {
        vec![kv_str("endpoint", &self.endpoint)]
    }
}

/// Search probe results on one `--search-http-endpoint`, by phase.
struct EndpointSearchProbe {
    endpoint: String,
    counts: Mutex<SearchProbeCounts>,
    search_ramp: Histogram,
    search_soak: Histogram,
    sql_ramp: Histogram,
    sql_soak: Histogram,
}

#[derive(Default, Clone, Copy)]
struct SearchProbeCounts {
    /// Probes this endpoint was polled for.
    probes: PhaseCounters,
    /// Probes `text_search` did not find within the timeout.
    missed: PhaseCounters,
    /// Probes SQL did not see within the timeout.
    sql_missed: PhaseCounters,
    /// Probe SQL queries that failed or timed out.
    sql_errors: PhaseCounters,
    /// Probe `text_search` queries that failed or timed out.
    search_errors: PhaseCounters,
}

impl EndpointSearchProbe {
    fn new(endpoint: String) -> Self {
        Self {
            endpoint,
            counts: Mutex::new(SearchProbeCounts::default()),
            search_ramp: Histogram::new(50_000),
            search_soak: Histogram::new(50_000),
            sql_ramp: Histogram::new(50_000),
            sql_soak: Histogram::new(50_000),
        }
    }

    fn record(&self, phase: &str, outcome: &SearchProbeOutcome) {
        {
            let mut c = lock_unpoisoned(&self.counts);
            c.probes.add(phase, 1);
            c.sql_errors.add(phase, outcome.sql_errors);
            c.search_errors.add(phase, outcome.search_errors);
            if outcome.search_ms.is_none() {
                c.missed.add(phase, 1);
            }
            if outcome.sql_ms.is_none() {
                c.sql_missed.add(phase, 1);
            }
        }
        let (search, sql) = if phase == "soak" {
            (&self.search_soak, &self.sql_soak)
        } else {
            (&self.search_ramp, &self.sql_ramp)
        };
        if let Some(ms) = outcome.search_ms {
            search.observe(ms);
        }
        if let Some(ms) = outcome.sql_ms {
            sql.observe(ms);
        }
    }

    fn counts(&self) -> SearchProbeCounts {
        *lock_unpoisoned(&self.counts)
    }

    fn attrs(&self) -> Vec<KeyValue> {
        vec![kv_str("endpoint", &self.endpoint)]
    }

    /// The soak's results.
    fn soak_summary(&self) -> SearchProbeSummary {
        let c = self.counts();
        let found = c.probes.soak.saturating_sub(c.missed.soak);
        SearchProbeSummary {
            endpoint: self.endpoint.clone(),
            probes: c.probes.soak,
            found,
            missed: c.missed.soak,
            sql_missed: c.sql_missed.soak,
            sql_query_errors: c.sql_errors.soak,
            search_query_errors: c.search_errors.soak,
            // A missed probe took longer than the timeout, so a percentile that falls among the
            // misses, and the maximum once any probe missed, are unknown: `None`.
            search_p99_ms: self
                .search_soak
                .percentile_censored(0.99, c.missed.soak)
                .map(round2),
            search_p999_ms: self
                .search_soak
                .percentile_censored(0.999, c.missed.soak)
                .map(round2),
            search_max_ms: (found > 0 && c.missed.soak == 0)
                .then(|| round2(self.search_soak.snapshot().max)),
            sql_p99_ms: self
                .sql_soak
                .percentile_censored(0.99, c.sql_missed.soak)
                .map(round2),
            sql_max_ms: (c.probes.soak > c.sql_missed.soak && c.sql_missed.soak == 0)
                .then(|| round2(self.sql_soak.snapshot().max)),
        }
    }
}

impl MetricsRegistry {
    fn new(
        resource_attrs: BTreeMap<String, String>,
        units: f64,
        unit_cores: f64,
        multi_tenant: bool,
        endpoints: &[String],
        search_endpoints: &[String],
    ) -> Self {
        let mut query_hists = BTreeMap::new();
        for phase in ["ramp", "soak"] {
            let cap = if phase == "soak" { 100_000 } else { 50_000 };
            for fam in QUERY_FAMILIES {
                query_hists.insert((phase, fam), Histogram::new(cap));
            }
        }
        Self {
            start_time_ns: now_unix_nanos(),
            resource_attrs,
            units: units.max(1e-6),
            unit_cores: unit_cores.max(1e-6),
            multi_tenant,
            state: Mutex::new(MetricsState {
                phase_name: "ramp",
                phase_num: 0.0,
                offered_mib_per_sec: 0.0,
                achieved_mib_per_sec: 0.0,
                tb_per_day_per_unit: 0.0,
                tb_per_day_total: 0.0,
                soak_tb_per_day: 0.0,
                soak_tb_per_day_total: 0.0,
                mb_per_sec_per_core: 0.0,
                has_soak_tb: false,
                soak_cancelled: false,
                query_ok: PhaseCounters::default(),
                query_err: ErrorCounts::default(),
                query_cache: PhaseCounters::default(),
                query_dropped: PhaseCounters::default(),
                cross_tenant_leaks: PhaseCounters::default(),
                freshness_err: PhaseCounters::default(),
            }),
            ingest: endpoints
                .iter()
                .map(|ep| EndpointIngest::new(ep.clone()))
                .collect(),
            freshness_hist_ramp: Histogram::new(50_000),
            freshness_hist_soak: Histogram::new(50_000),
            query_hists,
            search_probes: search_endpoints
                .iter()
                .map(|ep| EndpointSearchProbe::new(ep.clone()))
                .collect(),
            search_probe_write_errors: Mutex::new(PhaseCounters::default()),
            search_probes_not_started: AtomicU64::new(0),
        }
    }

    /// Records how one search probe ended.
    fn record_search_probe(&self, phase: &str, result: &SearchProbeResult) {
        match result {
            SearchProbeResult::Measured(outcomes) => {
                for (ep, outcome) in self.search_probes.iter().zip(outcomes) {
                    ep.record(phase, outcome);
                }
            }
            SearchProbeResult::WriteFailed => {
                lock_unpoisoned(&self.search_probe_write_errors).add(phase, 1);
            }
            SearchProbeResult::NotStarted => {
                self.search_probes_not_started
                    .fetch_add(1, Ordering::Relaxed);
            }
            SearchProbeResult::Cancelled => {}
        }
    }

    fn set_phase(&self, phase: &'static str) {
        let mut st = lock_unpoisoned(&self.state);
        st.phase_name = phase;
        st.phase_num = if phase == "soak" { 1.0 } else { 0.0 };
    }

    fn phase(&self) -> &'static str {
        lock_unpoisoned(&self.state).phase_name
    }

    fn set_cancelled(&self, cancelled: bool) {
        lock_unpoisoned(&self.state).soak_cancelled = cancelled;
    }

    fn update_rates(&self, offered_mib: f64, achieved_mib: f64, mark_soak_headline: bool) {
        let mut st = lock_unpoisoned(&self.state);
        st.offered_mib_per_sec = offered_mib;
        st.achieved_mib_per_sec = achieved_mib;
        let raw_bps = achieved_mib * 1024.0 * 1024.0;
        st.tb_per_day_per_unit = (raw_bps * 86_400.0) / 1e12 / self.units;
        st.tb_per_day_total = st.tb_per_day_per_unit * self.units;
        st.mb_per_sec_per_core = (raw_bps / 1e6) / (self.units * self.unit_cores);
        if mark_soak_headline {
            st.soak_tb_per_day = st.tb_per_day_per_unit;
            st.soak_tb_per_day_total = st.tb_per_day_total;
            st.has_soak_tb = true;
        }
    }

    fn record_ingest(
        &self,
        endpoint: usize,
        phase: &str,
        rows: u64,
        raw_bytes: u64,
        dur_ms: f64,
        error: Option<MetricErrorKind>,
    ) {
        let ep = &self.ingest[endpoint];
        {
            let mut c = lock_unpoisoned(&ep.counts);
            if let Some(kind) = error {
                c.err.record(phase, kind);
            } else {
                c.ok.add(phase, 1);
                c.rows.add(phase, rows);
                c.raw_bytes.add(phase, raw_bytes);
            }
        }
        if phase == "soak" {
            ep.hist_soak.observe(dur_ms);
        } else {
            ep.hist_ramp.observe(dur_ms);
        }
    }

    fn record_query(&self, phase: &'static str, family: &'static str, res: &QueryResult) {
        {
            let mut st = lock_unpoisoned(&self.state);
            if res.cache_hit {
                st.query_cache.add(phase, 1);
            }
            if res.cross_tenant_leaks > 0 {
                st.cross_tenant_leaks.add(phase, res.cross_tenant_leaks);
            }
            if let Some(err) = &res.err {
                st.query_err.record(phase, err.metric_kind);
                return;
            }
            st.query_ok.add(phase, 1);
        }
        if let Some(h) = self.query_hists.get(&(phase, family)) {
            h.observe(res.duration_ms);
        }
    }

    fn total_cross_tenant_leaks(&self) -> u64 {
        let c = lock_unpoisoned(&self.state).cross_tenant_leaks;
        c.ramp.saturating_add(c.soak)
    }

    fn record_query_dropped(&self, phase: &str) {
        lock_unpoisoned(&self.state).query_dropped.add(phase, 1);
    }

    fn record_freshness(&self, phase: &str, dur_ms: f64, ok: bool) {
        if !ok {
            lock_unpoisoned(&self.state).freshness_err.add(phase, 1);
            return;
        }
        if phase == "soak" {
            self.freshness_hist_soak.observe(dur_ms);
        } else {
            self.freshness_hist_ramp.observe(dur_ms);
        }
    }

    fn build_otlp_request(&self, now_ns: u64) -> ExportMetricsServiceRequest {
        let (
            phase,
            phase_num,
            offered,
            achieved,
            tb_day,
            tb_day_total,
            soak_tb,
            soak_tb_total,
            has_soak_tb,
            soak_cancelled,
            mb_core,
            q_err,
            q_cache,
            q_drop,
            q_leaks,
            f_err,
        ) = {
            let st = lock_unpoisoned(&self.state);
            (
                st.phase_name,
                st.phase_num,
                st.offered_mib_per_sec,
                st.achieved_mib_per_sec,
                st.tb_per_day_per_unit,
                st.tb_per_day_total,
                st.soak_tb_per_day,
                st.soak_tb_per_day_total,
                st.has_soak_tb,
                st.soak_cancelled,
                st.mb_per_sec_per_core,
                st.query_err,
                st.query_cache,
                st.query_dropped,
                st.cross_tenant_leaks,
                st.freshness_err,
            )
        };

        let phase_attr = vec![kv_str("phase", phase)];
        let in_counts: Vec<(Vec<KeyValue>, IngestCounts)> = self
            .ingest
            .iter()
            .map(|ep| (ep.attrs(), ep.counts()))
            .collect();
        let in_series =
            |pick: fn(&IngestCounts) -> PhaseCounters| -> Vec<(Vec<KeyValue>, PhaseCounters)> {
                in_counts
                    .iter()
                    .map(|(attrs, c)| (attrs.clone(), pick(c)))
                    .collect()
            };
        let in_hists: Vec<(Vec<KeyValue>, PhaseHistograms)> = self
            .ingest
            .iter()
            .map(|ep| {
                (
                    ep.attrs(),
                    [
                        ("ramp", ep.hist_ramp.snapshot()),
                        ("soak", ep.hist_soak.snapshot()),
                    ],
                )
            })
            .collect();
        let f_hists = [
            ("ramp", self.freshness_hist_ramp.snapshot()),
            ("soak", self.freshness_hist_soak.snapshot()),
        ];

        let mut metrics = vec![
            gauge_metric(
                "log_ingest_query_tb_per_day_per_unit",
                tb_day,
                now_ns,
                phase_attr.clone(),
            ),
            gauge_metric(
                "log_ingest_query_tb_per_day_total",
                tb_day_total,
                now_ns,
                phase_attr.clone(),
            ),
            gauge_metric(
                "log_ingest_query_mb_per_sec_per_core",
                mb_core,
                now_ns,
                phase_attr.clone(),
            ),
            gauge_metric(
                "log_ingest_query_offered_mib_per_sec",
                offered,
                now_ns,
                phase_attr.clone(),
            ),
            gauge_metric(
                "log_ingest_query_achieved_mib_per_sec",
                achieved,
                now_ns,
                phase_attr,
            ),
            gauge_metric("log_ingest_query_phase", phase_num, now_ns, Vec::new()),
            sum_phase_series_metric(
                "log_ingest_query_raw_bytes_total",
                &in_series(|c| c.raw_bytes),
                self.start_time_ns,
                now_ns,
            ),
            sum_phase_series_metric(
                "log_ingest_query_rows_total",
                &in_series(|c| c.rows),
                self.start_time_ns,
                now_ns,
            ),
            sum_phase_series_metric(
                "log_ingest_query_ingest_errors_total",
                &in_counts
                    .iter()
                    .flat_map(|(attrs, c)| c.err.series(attrs))
                    .collect::<Vec<_>>(),
                self.start_time_ns,
                now_ns,
            ),
            sum_phase_series_metric(
                "log_ingest_query_query_errors_total",
                &q_err.series(&[]),
                self.start_time_ns,
                now_ns,
            ),
            sum_phase_metric(
                "log_ingest_query_cache_hits_total",
                q_cache,
                self.start_time_ns,
                now_ns,
            ),
            sum_phase_metric(
                "log_ingest_query_query_dropped_total",
                q_drop,
                self.start_time_ns,
                now_ns,
            ),
            sum_phase_metric(
                "log_ingest_query_freshness_errors_total",
                f_err,
                self.start_time_ns,
                now_ns,
            ),
            hist_phase_series_metric(
                "log_ingest_query_ingest_duration_ms",
                &in_hists,
                self.start_time_ns,
                now_ns,
            ),
            hist_phase_metric(
                "log_ingest_query_freshness_ms",
                &f_hists,
                self.start_time_ns,
                now_ns,
            ),
            hist_query_metric(
                "log_ingest_query_query_duration_ms",
                &self.query_hists,
                self.start_time_ns,
                now_ns,
            ),
        ];

        if !self.search_probes.is_empty() {
            let counts: Vec<(Vec<KeyValue>, SearchProbeCounts)> = self
                .search_probes
                .iter()
                .map(|ep| (ep.attrs(), ep.counts()))
                .collect();
            let series =
                |pick: fn(&SearchProbeCounts) -> PhaseCounters| -> Vec<(Vec<KeyValue>, PhaseCounters)> {
                    counts
                        .iter()
                        .map(|(attrs, c)| (attrs.clone(), pick(c)))
                        .collect()
                };
            let hists = |pick: fn(&EndpointSearchProbe) -> [&Histogram; 2]| {
                self.search_probes
                    .iter()
                    .map(|ep| {
                        let [ramp, soak] = pick(ep);
                        (
                            ep.attrs(),
                            [("ramp", ramp.snapshot()), ("soak", soak.snapshot())],
                        )
                    })
                    .collect::<Vec<_>>()
            };
            metrics.extend([
                sum_phase_series_metric(
                    "log_ingest_query_search_probes_total",
                    &series(|c| c.probes),
                    self.start_time_ns,
                    now_ns,
                ),
                sum_phase_series_metric(
                    "log_ingest_query_search_probe_misses_total",
                    &series(|c| c.missed),
                    self.start_time_ns,
                    now_ns,
                ),
                sum_phase_series_metric(
                    "log_ingest_query_search_probe_query_errors_total",
                    &counts
                        .iter()
                        .flat_map(|(attrs, c)| {
                            [("sql", c.sql_errors), ("text_search", c.search_errors)]
                                .into_iter()
                                .map(move |(query, n)| {
                                    let mut attrs = attrs.clone();
                                    attrs.push(kv_str("query", query));
                                    (attrs, n)
                                })
                        })
                        .collect::<Vec<_>>(),
                    self.start_time_ns,
                    now_ns,
                ),
                sum_phase_metric(
                    "log_ingest_query_search_probe_write_errors_total",
                    *lock_unpoisoned(&self.search_probe_write_errors),
                    self.start_time_ns,
                    now_ns,
                ),
                hist_phase_series_metric(
                    "log_ingest_query_search_freshness_ms",
                    &hists(|ep| [&ep.search_ramp, &ep.search_soak]),
                    self.start_time_ns,
                    now_ns,
                ),
                hist_phase_series_metric(
                    "log_ingest_query_search_probe_sql_visible_ms",
                    &hists(|ep| [&ep.sql_ramp, &ep.sql_soak]),
                    self.start_time_ns,
                    now_ns,
                ),
            ]);
        }

        if self.multi_tenant {
            metrics.push(sum_phase_metric(
                "log_ingest_query_cross_tenant_leaks_total",
                q_leaks,
                self.start_time_ns,
                now_ns,
            ));
        }

        if has_soak_tb {
            let (cancelled_str, cancelled_num) = if soak_cancelled {
                ("true", 1.0)
            } else {
                ("false", 0.0)
            };
            metrics.push(gauge_metric(
                "log_ingest_query_soak_tb_per_day_per_unit",
                soak_tb,
                now_ns,
                vec![kv_str("cancelled", cancelled_str)],
            ));
            metrics.push(gauge_metric(
                "log_ingest_query_soak_tb_per_day_total",
                soak_tb_total,
                now_ns,
                vec![kv_str("cancelled", cancelled_str)],
            ));
            metrics.push(gauge_metric(
                "log_ingest_query_cancelled",
                cancelled_num,
                now_ns,
                Vec::new(),
            ));
        }

        let res_attrs: Vec<KeyValue> = self
            .resource_attrs
            .iter()
            .map(|(k, v)| kv_str(k, v))
            .collect();

        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: res_attrs,
                    ..Resource::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(InstrumentationScope {
                        name: "otlp-logs-bench".to_string(),
                        ..InstrumentationScope::default()
                    }),
                    metrics,
                    ..ScopeMetrics::default()
                }],
                ..ResourceMetrics::default()
            }],
        }
    }

    async fn push_otlp(&self, client: &reqwest::Client, endpoint: &str) -> Result<()> {
        if endpoint.is_empty() {
            return Ok(());
        }
        let payload = self.build_otlp_request(now_unix_nanos()).encode_to_vec();
        let resp = client
            .post(endpoint)
            .header("Content-Type", "application/x-protobuf")
            .body(payload)
            .send()
            .await
            .context("OTLP metrics push request failed")?;
        if !resp.status().is_success() {
            anyhow::bail!("OTLP metrics push HTTP {}", resp.status().as_u16());
        }
        Ok(())
    }
}

fn kv_str(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(v.to_string())),
        }),
        ..KeyValue::default()
    }
}

fn gauge_metric(name: &str, val: f64, now_ns: u64, attrs: Vec<KeyValue>) -> Metric {
    Metric {
        name: name.to_string(),
        data: Some(metric::Data::Gauge(Gauge {
            data_points: vec![NumberDataPoint {
                attributes: attrs,
                time_unix_nano: now_ns,
                value: Some(number_data_point::Value::AsDouble(val)),
                ..NumberDataPoint::default()
            }],
        })),
        ..Metric::default()
    }
}

fn sum_phase_metric(name: &str, counts: PhaseCounters, start_ns: u64, now_ns: u64) -> Metric {
    sum_phase_series_metric(name, &[(Vec::new(), counts)], start_ns, now_ns)
}

/// Cumulative sum with one data point per phase for each series, labeled `phase` plus the
/// series attributes.
fn sum_phase_series_metric(
    name: &str,
    series: &[(Vec<KeyValue>, PhaseCounters)],
    start_ns: u64,
    now_ns: u64,
) -> Metric {
    let data_points = series
        .iter()
        .flat_map(|(attrs, counts)| {
            ["ramp", "soak"].into_iter().map(move |phase| {
                let mut attributes = vec![kv_str("phase", phase)];
                attributes.extend(attrs.iter().cloned());
                NumberDataPoint {
                    attributes,
                    start_time_unix_nano: start_ns,
                    time_unix_nano: now_ns,
                    value: Some(number_data_point::Value::AsInt(
                        i64::try_from(counts.get(phase)).unwrap_or(i64::MAX),
                    )),
                    ..NumberDataPoint::default()
                }
            })
        })
        .collect();
    Metric {
        name: name.to_string(),
        data: Some(metric::Data::Sum(Sum {
            aggregation_temporality: i32::from(AggregationTemporality::Cumulative),
            is_monotonic: true,
            data_points,
        })),
        ..Metric::default()
    }
}

/// Ramp and soak snapshots of one latency histogram.
type PhaseHistograms = [(&'static str, HistogramSnapshot); 2];

fn hist_phase_metric(name: &str, by_phase: &PhaseHistograms, start_ns: u64, now_ns: u64) -> Metric {
    hist_phase_series_metric(name, &[(Vec::new(), by_phase.clone())], start_ns, now_ns)
}

fn hist_phase_series_metric(
    name: &str,
    series: &[(Vec<KeyValue>, PhaseHistograms)],
    start_ns: u64,
    now_ns: u64,
) -> Metric {
    let data_points = series
        .iter()
        .flat_map(|(attrs, by_phase)| {
            by_phase.iter().map(move |(phase, snap)| {
                let mut attributes = vec![kv_str("phase", phase)];
                attributes.extend(attrs.iter().cloned());
                HistogramDataPoint {
                    attributes,
                    start_time_unix_nano: start_ns,
                    time_unix_nano: now_ns,
                    count: snap.count,
                    sum: Some(snap.sum),
                    explicit_bounds: LATENCY_BOUNDS_MS.to_vec(),
                    bucket_counts: snap.buckets.clone(),
                    ..HistogramDataPoint::default()
                }
            })
        })
        .collect();
    Metric {
        name: name.to_string(),
        data: Some(metric::Data::Histogram(OtlpHistogram {
            aggregation_temporality: i32::from(AggregationTemporality::Cumulative),
            data_points,
        })),
        ..Metric::default()
    }
}

fn hist_query_metric(
    name: &str,
    by_phase_fam: &BTreeMap<(&'static str, &'static str), Histogram>,
    start_ns: u64,
    now_ns: u64,
) -> Metric {
    let mut data_points = Vec::with_capacity(6);
    for phase in ["ramp", "soak"] {
        for fam in QUERY_FAMILIES {
            if let Some(h) = by_phase_fam.get(&(phase, fam)) {
                let snap = h.snapshot();
                data_points.push(HistogramDataPoint {
                    attributes: vec![kv_str("phase", phase), kv_str("family", fam)],
                    start_time_unix_nano: start_ns,
                    time_unix_nano: now_ns,
                    count: snap.count,
                    sum: Some(snap.sum),
                    explicit_bounds: LATENCY_BOUNDS_MS.to_vec(),
                    bucket_counts: snap.buckets,
                    ..HistogramDataPoint::default()
                });
            }
        }
    }
    Metric {
        name: name.to_string(),
        data: Some(metric::Data::Histogram(OtlpHistogram {
            aggregation_temporality: i32::from(AggregationTemporality::Cumulative),
            data_points,
        })),
        ..Metric::default()
    }
}

#[derive(Clone, Copy)]
struct QuerySpec {
    name: &'static str,
    family: &'static str,
    weight: usize,
    /// `(seq, vocabulary, tenant, --search-table)` to the query's SQL.
    build: fn(u64, &ScenarioCorpusRing, Option<TenantScope<'_>>, &str) -> String,
}

fn tenant_where_prefix(scope: Option<TenantScope<'_>>) -> String {
    match scope {
        Some(s) => format!("{} = '{}' AND ", s.column, sql_str_lit(s.tenant)),
        None => String::new(),
    }
}

fn fetch_select_cols(scope: Option<TenantScope<'_>>) -> String {
    match scope {
        Some(s) => format!("timestamp, {}, service_name, severity_text, body", s.column),
        None => "timestamp, service_name, severity_text, body".to_string(),
    }
}

fn build_scenario_sql(
    spec: &QuerySpec,
    seq: u64,
    ring: &ScenarioCorpusRing,
    scope: Option<TenantScope<'_>>,
    search_table: &str,
) -> Result<String> {
    let sql = (spec.build)(seq, ring, scope, search_table);
    if let Some(s) = scope {
        let required = format!("WHERE {} = '{}'", s.column, sql_str_lit(s.tenant));
        if !sql.contains(&required) {
            anyhow::bail!(
                "query '{}' missing required tenant predicate '{required}'",
                spec.name
            );
        }
    }
    Ok(sql)
}

const SCENARIO_QUERY_MIX: &[QuerySpec] = &[
    // Counts (50%)
    QuerySpec {
        name: "count_term_hi",
        family: "count",
        weight: 10,
        build: |seq, v, scope, _| {
            let tp = tenant_where_prefix(scope);
            let t = sql_like_lit(pick(&v.high_terms, seq));
            format!(
                "SELECT count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND body LIKE '%{t}%' ESCAPE '\\'"
            )
        },
    },
    QuerySpec {
        name: "count_term_lo",
        family: "count",
        weight: 10,
        build: |seq, v, scope, _| {
            let tp = tenant_where_prefix(scope);
            let t = sql_like_lit(pick(&v.low_terms, seq));
            format!(
                "SELECT count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND body LIKE '%{t}%' ESCAPE '\\'"
            )
        },
    },
    QuerySpec {
        name: "count_and_2",
        family: "count",
        weight: 10,
        build: |seq, v, scope, _| {
            let tp = tenant_where_prefix(scope);
            let t1 = sql_like_lit(pick(&v.high_terms, seq));
            let t2 = sql_like_lit(pick(&v.low_terms, seq + 1));
            format!(
                "SELECT count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND body LIKE '%{t1}%' ESCAPE '\\' AND body LIKE '%{t2}%' ESCAPE '\\'"
            )
        },
    },
    QuerySpec {
        name: "count_or_2",
        family: "count",
        weight: 8,
        build: |seq, v, scope, _| {
            let tp = tenant_where_prefix(scope);
            let t1 = sql_like_lit(pick(&v.low_terms, seq));
            let t2 = sql_like_lit(pick(&v.low_terms, seq + 1));
            format!(
                "SELECT count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND (body LIKE '%{t1}%' ESCAPE '\\' OR body LIKE '%{t2}%' ESCAPE '\\')"
            )
        },
    },
    QuerySpec {
        name: "count_window_15m",
        family: "count",
        weight: 6,
        build: |_, _, scope, _| {
            let tp = tenant_where_prefix(scope);
            format!(
                "SELECT count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '15 minutes' AND severity_text IN ('ERROR', 'WARN')"
            )
        },
    },
    QuerySpec {
        name: "count_service_term",
        family: "count",
        weight: 6,
        build: |seq, v, scope, _| {
            let tp = tenant_where_prefix(scope);
            let svc = sql_str_lit(pick(&v.services, seq));
            let t = sql_like_lit(pick(&v.high_terms, seq));
            format!(
                "SELECT count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND service_name = '{svc}' AND body LIKE '%{t}%' ESCAPE '\\'"
            )
        },
    },
    // Group-bys (25%)
    QuerySpec {
        name: "groupby_severity",
        family: "groupby",
        weight: 9,
        build: |_, _, scope, _| {
            let tp = tenant_where_prefix(scope);
            format!(
                "SELECT severity_text, count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' GROUP BY severity_text ORDER BY cnt DESC"
            )
        },
    },
    QuerySpec {
        name: "groupby_top20_service",
        family: "groupby",
        weight: 9,
        build: |_, _, scope, _| {
            let tp = tenant_where_prefix(scope);
            format!(
                "SELECT service_name, count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' GROUP BY service_name ORDER BY cnt DESC LIMIT 20"
            )
        },
    },
    QuerySpec {
        name: "groupby_minute_hist",
        family: "groupby",
        weight: 7,
        build: |seq, v, scope, _| {
            let tp = tenant_where_prefix(scope);
            let t = sql_like_lit(pick(&v.high_terms, seq));
            format!(
                "SELECT date_trunc('minute', timestamp) AS bucket, count(*) AS cnt FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND body LIKE '%{t}%' ESCAPE '\\' GROUP BY bucket ORDER BY bucket DESC LIMIT 60"
            )
        },
    },
    // Log Fetches (25%)
    QuerySpec {
        name: "fetch_recent_top100",
        family: "fetch",
        weight: 9,
        build: |_, _, scope, _| {
            let cols = fetch_select_cols(scope);
            let tp = tenant_where_prefix(scope);
            format!(
                "SELECT {cols} FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '30 minutes' ORDER BY timestamp DESC LIMIT 100"
            )
        },
    },
    QuerySpec {
        name: "fetch_error_top100",
        family: "fetch",
        weight: 8,
        build: |_, _, scope, _| {
            let cols = fetch_select_cols(scope);
            let tp = tenant_where_prefix(scope);
            format!(
                "SELECT {cols} FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND severity_text IN ('ERROR', 'FATAL') ORDER BY timestamp DESC LIMIT 100"
            )
        },
    },
    QuerySpec {
        name: "fetch_service_top100",
        family: "fetch",
        weight: 8,
        build: |seq, v, scope, _| {
            let cols = fetch_select_cols(scope);
            let tp = tenant_where_prefix(scope);
            let svc = sql_str_lit(pick(&v.services, seq));
            format!(
                "SELECT {cols} FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND service_name = '{svc}' ORDER BY timestamp DESC LIMIT 100"
            )
        },
    },
];

/// Full-text searches of `--search-table` that join the mix when it is set, a quarter of it.
/// Like log fetches, they return the matching rows, so a multi-tenant run checks each row's
/// tenant.
const SEARCH_QUERY_MIX: &[QuerySpec] = &[
    QuerySpec {
        name: "search_term_hi",
        family: "search",
        weight: 12,
        build: |seq, v, scope, table| {
            let cols = fetch_select_cols(scope);
            let tp = tenant_where_prefix(scope);
            let t = sql_str_lit(pick(&v.high_terms, seq));
            format!(
                "SELECT {cols} FROM text_search({table}, '{t}', limit => 100) WHERE {tp}timestamp >= now() - INTERVAL '1 hour'"
            )
        },
    },
    QuerySpec {
        name: "search_term_lo",
        family: "search",
        weight: 12,
        build: |seq, v, scope, table| {
            let cols = fetch_select_cols(scope);
            let tp = tenant_where_prefix(scope);
            let t = sql_str_lit(pick(&v.low_terms, seq));
            format!(
                "SELECT {cols} FROM text_search({table}, '{t}', limit => 100) WHERE {tp}timestamp >= now() - INTERVAL '1 hour'"
            )
        },
    },
    QuerySpec {
        name: "search_service_term",
        family: "search",
        weight: 9,
        build: |seq, v, scope, table| {
            let cols = fetch_select_cols(scope);
            let tp = tenant_where_prefix(scope);
            let svc = sql_str_lit(pick(&v.services, seq));
            let t = sql_str_lit(pick(&v.high_terms, seq));
            format!(
                "SELECT {cols} FROM text_search({table}, '{t}', limit => 100) WHERE {tp}timestamp >= now() - INTERVAL '1 hour' AND service_name = '{svc}'"
            )
        },
    },
];

/// The queries a run sends: the log-analytics mix, plus the full-text searches with
/// `--search-table`.
/// Time windows of the windowed `fts` queries: the Hippodrome queries' `6 hours` and
/// `30 minutes`, scaled down to a run that holds at most a few hours of logs.
const FTS_WIDE_WINDOW: &str = "1 hour";
const FTS_NARROW_WINDOW: &str = "15 minutes";

/// `text_match(body, '<query>')`, the boolean full-text predicate that reads the index.
fn text_match(query: &str) -> String {
    format!("text_match(body, '{}')", sql_str_lit(query))
}

fn since(window: &str) -> String {
    format!(" AND timestamp >= now() - INTERVAL '{window}'")
}

fn fts_count(table: &str, scope: Option<TenantScope<'_>>, query: &str, and: &str) -> String {
    let tp = tenant_where_prefix(scope);
    let m = text_match(query);
    format!("SELECT count(*) AS cnt FROM {table} WHERE {tp}{m}{and}")
}

/// `SELECT <keys>, count(*) ... GROUP BY <keys>` followed by `tail` (an `ORDER BY` or nothing).
fn fts_group_by(
    table: &str,
    scope: Option<TenantScope<'_>>,
    keys: &str,
    query: &str,
    and: &str,
    tail: &str,
) -> String {
    let tp = tenant_where_prefix(scope);
    let m = text_match(query);
    format!("SELECT {keys}, count(*) AS cnt FROM {table} WHERE {tp}{m}{and} GROUP BY {keys}{tail}")
}

fn fts_minute_histogram(table: &str, scope: Option<TenantScope<'_>>, query: &str) -> String {
    let tp = tenant_where_prefix(scope);
    let m = text_match(query);
    format!(
        "SELECT date_trunc('minute', timestamp) AS minute, count(*) AS cnt FROM {table} WHERE {tp}{m} GROUP BY minute ORDER BY minute"
    )
}

/// Up to 100 matching rows, newest first when `newest_first`. `query` empty fetches without a
/// full-text condition.
fn fts_fetch(
    table: &str,
    scope: Option<TenantScope<'_>>,
    query: &str,
    and: &str,
    newest_first: bool,
) -> String {
    let tp = tenant_where_prefix(scope);
    let cols = fetch_select_cols(scope);
    let cond = if query.is_empty() {
        // Keeps `WHERE <tenant> AND ...` valid with no full-text condition.
        "true".to_string()
    } else {
        text_match(query)
    };
    let order = if newest_first {
        " ORDER BY timestamp DESC"
    } else {
        ""
    };
    format!("SELECT {cols} FROM {table} WHERE {tp}{cond}{and}{order} LIMIT 100")
}

fn service_is(v: &ScenarioCorpusRing, seq: u64) -> String {
    format!(
        " AND service_name = '{}'",
        sql_str_lit(pick(&v.services, seq))
    )
}

/// `+a +b ...`: every term.
fn all_of(terms: &[&str]) -> String {
    terms
        .iter()
        .map(|t| format!("+{t}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// `+(a b ...)`: at least one term.
fn any_of(terms: &[&str]) -> String {
    format!("+({})", terms.join(" "))
}

/// At least two of four terms, as a disjunction of the six pairs.
fn two_of_four(t: [&str; 4]) -> String {
    t.iter()
        .enumerate()
        .flat_map(|(i, a)| t[i + 1..].iter().map(move |b| format!("(+{a} +{b})")))
        .collect::<Vec<_>>()
        .join(" ")
}

fn phrase(p: &str) -> String {
    format!("\"{p}\"")
}

/// Regexes on the index's terms, which are lowercased and may be stemmed. Each keeps the start of
/// a corpus term, which stemming leaves alone, except the suffix regex.
fn regex_prefix(t: &str) -> String {
    format!("body:/{}.*/", t.get(..4).unwrap_or(t))
}

fn regex_infix(t: &str) -> String {
    format!("body:/.*{}.*/", t.get(1..4).unwrap_or(t))
}

fn regex_suffix(t: &str) -> String {
    format!(
        "body:/.*{}/",
        t.get(t.len().saturating_sub(3)..).unwrap_or(t)
    )
}

fn regex_one_char_wildcard(t: &str) -> String {
    match (t.get(..1), t.get(2..4)) {
        (Some(first), Some(rest)) => format!("body:/{first}.{rest}.*/"),
        _ => regex_prefix(t),
    }
}

fn hi(v: &ScenarioCorpusRing, seq: u64) -> &str {
    pick(&v.high_terms, seq)
}

fn lo(v: &ScenarioCorpusRing, seq: u64) -> &str {
    pick(&v.low_terms, seq)
}

/// `--query-mix fts`: the shapes of the Hippodrome log search queries
/// (`test/scenario/search/hippodrome.yaml`) as `text_match` over `--search-table`, with terms,
/// phrases and services from the replayed corpus, each scoped to one tenant. Counts are half the
/// mix, group-bys and fetches a quarter each, as in the log-analytics mix. The comments give the
/// Hippodrome query each one follows.
const FTS_QUERY_MIX: &[QuerySpec] = &[
    // Counts (50%)
    QuerySpec {
        name: "fts_count_term_hi",
        family: "count",
        weight: 3, // Q01
        build: |seq, v, scope, table| fts_count(table, scope, hi(v, seq), ""),
    },
    QuerySpec {
        name: "fts_count_term_lo",
        family: "count",
        weight: 3, // Q02
        build: |seq, v, scope, table| fts_count(table, scope, lo(v, seq), ""),
    },
    QuerySpec {
        name: "fts_count_and_2",
        family: "count",
        weight: 3, // Q03
        build: |seq, v, scope, table| {
            fts_count(table, scope, &all_of(&[hi(v, seq), hi(v, seq + 1)]), "")
        },
    },
    QuerySpec {
        name: "fts_count_and_4",
        family: "count",
        weight: 2, // Q04
        build: |seq, v, scope, table| {
            fts_count(
                table,
                scope,
                &all_of(&[hi(v, seq), hi(v, seq + 1), hi(v, seq + 2), lo(v, seq)]),
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_count_or_2",
        family: "count",
        weight: 3, // Q06
        build: |seq, v, scope, table| {
            fts_count(table, scope, &any_of(&[hi(v, seq), hi(v, seq + 1)]), "")
        },
    },
    QuerySpec {
        name: "fts_count_or_4",
        family: "count",
        weight: 2, // Q07
        build: |seq, v, scope, table| {
            fts_count(
                table,
                scope,
                &any_of(&[hi(v, seq), hi(v, seq + 1), lo(v, seq), lo(v, seq + 1)]),
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_count_or_8",
        family: "count",
        weight: 2, // Q08
        build: |seq, v, scope, table| {
            let t: Vec<&str> = (0..8).map(|i| lo(v, seq + i)).collect();
            fts_count(table, scope, &any_of(&t), "")
        },
    },
    QuerySpec {
        name: "fts_count_two_of_four",
        family: "count",
        weight: 2, // Q09
        build: |seq, v, scope, table| {
            fts_count(
                table,
                scope,
                &two_of_four([hi(v, seq), hi(v, seq + 1), hi(v, seq + 2), lo(v, seq)]),
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_count_phrase_2",
        family: "count",
        weight: 3, // Q10
        build: |seq, v, scope, table| fts_count(table, scope, &phrase(pick(&v.phrases, seq)), ""),
    },
    QuerySpec {
        name: "fts_count_phrase_4",
        family: "count",
        weight: 3, // Q11, Q12
        build: |seq, v, scope, table| {
            fts_count(table, scope, &phrase(pick(&v.long_phrases, seq)), "")
        },
    },
    QuerySpec {
        name: "fts_count_phrase_or_term",
        family: "count",
        weight: 2, // Q14
        build: |seq, v, scope, table| {
            fts_count(
                table,
                scope,
                &format!("{} {}", phrase(pick(&v.long_phrases, seq)), hi(v, seq)),
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_count_phrase_and_term",
        family: "count",
        weight: 2, // Q15
        build: |seq, v, scope, table| {
            fts_count(
                table,
                scope,
                &format!("+{} +{}", phrase(pick(&v.long_phrases, seq)), hi(v, seq)),
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_count_regex_prefix",
        family: "count",
        weight: 3, // Q16-Q18, Q20, Q21, Q25
        build: |seq, v, scope, table| fts_count(table, scope, &regex_prefix(hi(v, seq)), ""),
    },
    QuerySpec {
        name: "fts_count_regex_one_char",
        family: "count",
        weight: 2, // Q19
        build: |seq, v, scope, table| {
            fts_count(table, scope, &regex_one_char_wildcard(hi(v, seq)), "")
        },
    },
    QuerySpec {
        name: "fts_count_regex_suffix",
        family: "count",
        weight: 2, // Q26
        build: |seq, v, scope, table| fts_count(table, scope, &regex_suffix(hi(v, seq)), ""),
    },
    QuerySpec {
        name: "fts_count_regex_infix",
        family: "count",
        weight: 2, // Q27
        build: |seq, v, scope, table| fts_count(table, scope, &regex_infix(lo(v, seq)), ""),
    },
    QuerySpec {
        name: "fts_count_and_not",
        family: "count",
        weight: 2, // Q28
        build: |seq, v, scope, table| {
            fts_count(
                table,
                scope,
                &format!("+{} -{}", hi(v, seq), hi(v, seq + 1)),
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_count_or_not",
        family: "count",
        weight: 2, // Q29
        build: |seq, v, scope, table| {
            fts_count(
                table,
                scope,
                &format!("{} -{}", any_of(&[hi(v, seq), hi(v, seq + 1)]), lo(v, seq)),
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_count_term_window",
        family: "count",
        weight: 3, // Q30
        build: |seq, v, scope, table| fts_count(table, scope, hi(v, seq), &since(FTS_WIDE_WINDOW)),
    },
    QuerySpec {
        name: "fts_count_term_service_window",
        family: "count",
        weight: 2, // Q31
        build: |seq, v, scope, table| {
            fts_count(
                table,
                scope,
                hi(v, seq),
                &format!("{}{}", service_is(v, seq), since(FTS_WIDE_WINDOW)),
            )
        },
    },
    QuerySpec {
        name: "fts_count_or_8_window",
        family: "count",
        weight: 2, // Q32
        build: |seq, v, scope, table| {
            let t: Vec<&str> = (0..8).map(|i| lo(v, seq + i)).collect();
            fts_count(table, scope, &any_of(&t), &since(FTS_WIDE_WINDOW))
        },
    },
    // Group-bys (25%). `service_name` stands in for Hippodrome's `ScopeName`, which is the
    // tenant here.
    QuerySpec {
        name: "fts_groupby_severity_or",
        family: "groupby",
        weight: 3, // Q54
        build: |seq, v, scope, table| {
            fts_group_by(
                table,
                scope,
                "severity_text",
                &any_of(&[hi(v, seq), hi(v, seq + 1)]),
                "",
                " ORDER BY cnt DESC",
            )
        },
    },
    QuerySpec {
        name: "fts_groupby_severity_term",
        family: "groupby",
        weight: 3, // Q55
        build: |seq, v, scope, table| {
            fts_group_by(
                table,
                scope,
                "severity_text",
                lo(v, seq),
                "",
                " ORDER BY cnt DESC",
            )
        },
    },
    QuerySpec {
        name: "fts_groupby_severity_and_unordered",
        family: "groupby",
        weight: 2, // Q56
        build: |seq, v, scope, table| {
            fts_group_by(
                table,
                scope,
                "severity_text",
                &all_of(&[hi(v, seq), hi(v, seq + 1)]),
                "",
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_groupby_service_or_top20",
        family: "groupby",
        weight: 3, // Q57
        build: |seq, v, scope, table| {
            fts_group_by(
                table,
                scope,
                "service_name",
                &any_of(&[hi(v, seq), hi(v, seq + 1)]),
                "",
                " ORDER BY cnt DESC LIMIT 20",
            )
        },
    },
    QuerySpec {
        name: "fts_groupby_service_regex",
        family: "groupby",
        weight: 2, // Q58
        build: |seq, v, scope, table| {
            fts_group_by(
                table,
                scope,
                "service_name",
                &regex_prefix(hi(v, seq)),
                "",
                " ORDER BY cnt DESC LIMIT 20",
            )
        },
    },
    QuerySpec {
        name: "fts_groupby_service_or_unordered",
        family: "groupby",
        weight: 2, // Q60
        build: |seq, v, scope, table| {
            fts_group_by(
                table,
                scope,
                "service_name",
                &any_of(&[hi(v, seq), hi(v, seq + 1)]),
                "",
                "",
            )
        },
    },
    QuerySpec {
        name: "fts_groupby_minute_term",
        family: "groupby",
        weight: 2, // Q61, Q65
        build: |seq, v, scope, table| fts_minute_histogram(table, scope, hi(v, seq)),
    },
    QuerySpec {
        name: "fts_groupby_minute_and",
        family: "groupby",
        weight: 2, // Q62
        build: |seq, v, scope, table| {
            fts_minute_histogram(table, scope, &all_of(&[hi(v, seq), hi(v, seq + 1)]))
        },
    },
    QuerySpec {
        name: "fts_groupby_minute_phrase",
        family: "groupby",
        weight: 2, // Q63
        build: |seq, v, scope, table| {
            fts_minute_histogram(table, scope, &phrase(pick(&v.long_phrases, seq)))
        },
    },
    QuerySpec {
        name: "fts_groupby_minute_or_3",
        family: "groupby",
        weight: 2, // Q64
        build: |seq, v, scope, table| {
            fts_minute_histogram(
                table,
                scope,
                &any_of(&[hi(v, seq), hi(v, seq + 1), lo(v, seq)]),
            )
        },
    },
    QuerySpec {
        name: "fts_groupby_severity_term_service",
        family: "groupby",
        weight: 1, // Q66
        build: |seq, v, scope, table| {
            fts_group_by(
                table,
                scope,
                "severity_text",
                hi(v, seq),
                &service_is(v, seq),
                " ORDER BY cnt DESC",
            )
        },
    },
    QuerySpec {
        name: "fts_groupby_severity_service_or",
        family: "groupby",
        weight: 1, // Q67
        build: |seq, v, scope, table| {
            fts_group_by(
                table,
                scope,
                "severity_text, service_name",
                &any_of(&[hi(v, seq), hi(v, seq + 1)]),
                "",
                " ORDER BY cnt DESC LIMIT 20",
            )
        },
    },
    // Recent fetches (25%), newest first and then unordered.
    QuerySpec {
        name: "fts_fetch_and_service",
        family: "fetch",
        weight: 2, // Q68
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &all_of(&[hi(v, seq), hi(v, seq + 1)]),
                &format!("{}{}", service_is(v, seq), since(FTS_NARROW_WINDOW)),
                true,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_or_severity",
        family: "fetch",
        weight: 2, // Q69
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &any_of(&[hi(v, seq), hi(v, seq + 1), lo(v, seq)]),
                &format!(" AND severity_number >= 13{}", since(FTS_NARROW_WINDOW)),
                true,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_term",
        family: "fetch",
        weight: 2, // Q70
        build: |seq, v, scope, table| {
            fts_fetch(table, scope, hi(v, seq), &since(FTS_WIDE_WINDOW), true)
        },
    },
    QuerySpec {
        name: "fts_fetch_phrase",
        family: "fetch",
        weight: 2, // Q71
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &phrase(pick(&v.long_phrases, seq)),
                &since(FTS_WIDE_WINDOW),
                true,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_term_service",
        family: "fetch",
        weight: 2, // Q72
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                lo(v, seq),
                &format!("{}{}", service_is(v, seq), since(FTS_NARROW_WINDOW)),
                true,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_service_tail",
        family: "fetch",
        weight: 1, // Q73, no full-text condition
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                "",
                &format!("{}{}", service_is(v, seq), since(FTS_NARROW_WINDOW)),
                true,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_regex",
        family: "fetch",
        weight: 2, // Q74
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &regex_prefix(hi(v, seq)),
                &since(FTS_WIDE_WINDOW),
                true,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_or_3",
        family: "fetch",
        weight: 2, // Q75
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &any_of(&[hi(v, seq), lo(v, seq), lo(v, seq + 1)]),
                &since(FTS_NARROW_WINDOW),
                true,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_and_service_unordered",
        family: "fetch",
        weight: 2, // Q76
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &all_of(&[hi(v, seq), hi(v, seq + 1)]),
                &format!("{}{}", service_is(v, seq), since(FTS_NARROW_WINDOW)),
                false,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_or_severity_unordered",
        family: "fetch",
        weight: 2, // Q77
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &any_of(&[hi(v, seq), hi(v, seq + 1), lo(v, seq)]),
                &format!(" AND severity_number >= 13{}", since(FTS_NARROW_WINDOW)),
                false,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_term_unordered",
        family: "fetch",
        weight: 2, // Q78
        build: |seq, v, scope, table| {
            fts_fetch(table, scope, hi(v, seq), &since(FTS_WIDE_WINDOW), false)
        },
    },
    QuerySpec {
        name: "fts_fetch_phrase_unordered",
        family: "fetch",
        weight: 1, // Q79
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &phrase(pick(&v.long_phrases, seq)),
                &since(FTS_WIDE_WINDOW),
                false,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_term_service_unordered",
        family: "fetch",
        weight: 1, // Q80
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                lo(v, seq),
                &format!("{}{}", service_is(v, seq), since(FTS_NARROW_WINDOW)),
                false,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_regex_unordered",
        family: "fetch",
        weight: 1, // Q82
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &regex_prefix(hi(v, seq)),
                &since(FTS_WIDE_WINDOW),
                false,
            )
        },
    },
    QuerySpec {
        name: "fts_fetch_or_3_unordered",
        family: "fetch",
        weight: 1, // Q83
        build: |seq, v, scope, table| {
            fts_fetch(
                table,
                scope,
                &any_of(&[hi(v, seq), lo(v, seq), lo(v, seq + 1)]),
                &since(FTS_NARROW_WINDOW),
                false,
            )
        },
    },
];

fn query_mix(args: &ScenarioArgs) -> Vec<QuerySpec> {
    match args.query_mix {
        QueryMix::LogAnalytics => {
            let mut mix = SCENARIO_QUERY_MIX.to_vec();
            if !args.search_table.is_empty() {
                mix.extend_from_slice(SEARCH_QUERY_MIX);
            }
            mix
        }
        QueryMix::Fts => FTS_QUERY_MIX.to_vec(),
    }
}

struct WeightedPicker {
    slots: Vec<QuerySpec>,
    seq: AtomicU64,
}

impl WeightedPicker {
    fn new(specs: &[QuerySpec]) -> Self {
        let total_weight: usize = specs.iter().map(|s| s.weight).sum();
        let mut slots = Vec::with_capacity(total_weight);
        // Smooth weighted round-robin so short ramp steps hit all query families evenly.
        let mut cur: Vec<isize> = vec![0; specs.len()];
        let total_i = isize::try_from(total_weight).unwrap_or(isize::MAX);
        for _ in 0..total_weight {
            let mut best_idx = 0usize;
            let mut best_val = isize::MIN;
            for (i, s) in specs.iter().enumerate() {
                cur[i] += isize::try_from(s.weight).unwrap_or(0);
                if cur[i] > best_val {
                    best_val = cur[i];
                    best_idx = i;
                }
            }
            cur[best_idx] -= total_i;
            slots.push(specs[best_idx]);
        }
        Self {
            slots,
            seq: AtomicU64::new(0),
        }
    }

    fn next(&self) -> (QuerySpec, u64) {
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        #[expect(clippy::cast_possible_truncation, reason = "modulo fits in usize")]
        let idx = (n % self.slots.len() as u64) as usize;
        (self.slots[idx], n)
    }
}

struct QueryResult {
    duration_ms: f64,
    rows: usize,
    cache_hit: bool,
    cross_tenant_leaks: u64,
    err: Option<ScenarioError>,
}

struct ScenarioError {
    metric_kind: MetricErrorKind,
    /// Grouping key for the error summary: the error class and its root cause, digits folded.
    kind: String,
    message: String,
}

impl ScenarioError {
    fn from_reqwest(err: &reqwest::Error) -> Self {
        let root = root_cause(err);
        let timeout = err.is_timeout();
        let class = if timeout {
            "timeout"
        } else if err.is_connect() {
            "connect"
        } else if err.is_body() {
            "body"
        } else if err.is_decode() {
            "decode"
        } else if err.is_request() {
            "request"
        } else {
            "other"
        };
        Self {
            // reqwest also reports OS socket timeouts as is_timeout().
            metric_kind: if timeout && !root.is::<std::io::Error>() {
                MetricErrorKind::Timeout
            } else {
                MetricErrorKind::Error
            },
            kind: format!("{class}: {}", error_kind_text(&root.to_string())),
            message: error_chain(err),
        }
    }

    fn from_status(status: &tonic::Status) -> Self {
        let code = status.code();
        let root = root_cause(status);
        let mut message = format!("{code:?}: {}", status.message());
        let cause = if let Some(source) = std::error::Error::source(status) {
            let chain = error_chain(source);
            if !message.contains(&chain) {
                message.push_str(": ");
                message.push_str(&chain);
            }
            root.to_string()
        } else {
            status.message().to_string()
        };
        Self {
            metric_kind: if root.is::<tonic::TimeoutExpired>() {
                MetricErrorKind::Timeout
            } else {
                MetricErrorKind::Error
            },
            kind: format!("{code:?}: {}", error_kind_text(&cause)),
            message,
        }
    }

    fn http_status(code: u16, body: &str) -> Self {
        Self {
            metric_kind: MetricErrorKind::Error,
            kind: format!("HTTP {code}: {}", error_kind_text(body)),
            message: format!("HTTP {code}: {body}"),
        }
    }

    fn other(kind: &str, message: String) -> Self {
        Self {
            metric_kind: MetricErrorKind::Error,
            kind: kind.to_string(),
            message,
        }
    }
}

/// The error's message followed by each source's message, so a transport error keeps its root
/// cause, such as `operation timed out` or `connection closed before message completed`.
fn error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(e) = source {
        let msg = e.to_string();
        if !out.contains(&msg) {
            out.push_str(": ");
            out.push_str(&msg);
        }
        source = e.source();
    }
    out
}

fn root_cause<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> &'a (dyn std::error::Error + 'static) {
    let mut cur = err;
    while let Some(next) = cur.source() {
        cur = next;
    }
    cur
}

/// Folds each number, and each word of hex digits that contains a digit (such as each part of a
/// UUID), to `N` and keeps the first 80 bytes, so errors that differ only in numbers or ids share
/// one kind.
fn error_kind_text(s: &str) -> String {
    let is_word = |c: char| c.is_ascii_alphanumeric();
    let mut out = String::new();
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        if out.len() >= 80 {
            break;
        }
        if !is_word(c) {
            out.push(c);
            rest = &rest[c.len_utf8()..];
            continue;
        }
        let end = rest.find(|c: char| !is_word(c)).unwrap_or(rest.len());
        let (word, tail) = rest.split_at(end);
        rest = tail;
        if word.contains(|c: char| c.is_ascii_digit())
            && word.chars().all(|c| c.is_ascii_hexdigit())
        {
            out.push('N');
            continue;
        }
        let mut in_digits = false;
        for c in word.chars() {
            if c.is_ascii_digit() {
                if !in_digits {
                    out.push('N');
                }
                in_digits = true;
            } else {
                in_digits = false;
                out.push(c);
            }
        }
    }
    out.truncate(out.floor_char_boundary(80));
    out.trim().to_string()
}

fn truncate_chars(s: &str, max_bytes: usize) -> String {
    let mut end = s.len().min(max_bytes);
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

/// Most distinct error kinds kept; later kinds count under `other`.
const MAX_ERROR_KINDS: usize = 32;

/// Run-wide error counts by kind, with the first and last time each kind was seen.
struct ErrorKinds {
    start: Instant,
    kinds: Mutex<BTreeMap<String, ErrorKindSummary>>,
}

impl ErrorKinds {
    fn new(start: Instant) -> Self {
        Self {
            start,
            kinds: Mutex::new(BTreeMap::new()),
        }
    }

    /// Counts one error and returns its offset in seconds since the scenario started.
    fn record(&self, err: &ScenarioError) -> f64 {
        let mut kinds = lock_unpoisoned(&self.kinds);
        let offset = round2(self.start.elapsed().as_secs_f64());
        let kind = if kinds.len() >= MAX_ERROR_KINDS && !kinds.contains_key(&err.kind) {
            "other".to_string()
        } else {
            err.kind.clone()
        };
        kinds
            .entry(kind)
            .and_modify(|k| {
                k.count += 1;
                k.last_offset_seconds = k.last_offset_seconds.max(offset);
            })
            .or_insert_with(|| ErrorKindSummary {
                count: 1,
                first_offset_seconds: offset,
                last_offset_seconds: offset,
                example: truncate_chars(&err.message, 300),
            });
        offset
    }

    fn snapshot(&self) -> BTreeMap<String, ErrorKindSummary> {
        lock_unpoisoned(&self.kinds).clone()
    }
}

async fn execute_sql(
    client: &reqwest::Client,
    endpoint: &str,
    read_key: &str,
    sql: &str,
    timeout: Duration,
    verify_tenant_rows: Option<TenantScope<'_>>,
) -> QueryResult {
    let start = Instant::now();
    let url = format!("{}/v1/sql", endpoint.trim_end_matches('/'));
    let mut req = client
        .post(url)
        .timeout(timeout)
        .header("Content-Type", "text/plain")
        .header("Cache-Control", "no-cache")
        .body(sql.to_string());
    if !read_key.is_empty() {
        req = req.header("X-API-Key", read_key);
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            return QueryResult {
                duration_ms: start.elapsed().as_secs_f64() * 1000.0,
                rows: 0,
                cache_hit: false,
                cross_tenant_leaks: 0,
                err: Some(ScenarioError::from_reqwest(&err)),
            };
        }
    };
    let status = resp.status();
    let cache_hit = resp
        .headers()
        .get("Results-Cache-Status")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| {
            let u = s.trim().to_ascii_uppercase();
            u == "HIT" || u == "STALE"
        });
    let body = match resp.bytes().await {
        Ok(b) => b,
        Err(err) => {
            return QueryResult {
                duration_ms: start.elapsed().as_secs_f64() * 1000.0,
                rows: 0,
                cache_hit,
                cross_tenant_leaks: 0,
                err: Some(ScenarioError::from_reqwest(&err)),
            };
        }
    };
    let dur = start.elapsed().as_secs_f64() * 1000.0;
    if !status.is_success() {
        let msg = truncate_chars(String::from_utf8_lossy(&body).trim(), 200);
        return QueryResult {
            duration_ms: dur,
            rows: 0,
            cache_hit,
            cross_tenant_leaks: 0,
            err: Some(ScenarioError::http_status(status.as_u16(), &msg)),
        };
    }
    match serde_json::from_slice::<Vec<serde_json::Value>>(&body) {
        Ok(rows) => {
            let mut cross_tenant_leaks = 0u64;
            if let Some(scope) = verify_tenant_rows {
                for row in &rows {
                    let got = row.get(scope.column).and_then(serde_json::Value::as_str);
                    if got != Some(scope.tenant) {
                        cross_tenant_leaks += 1;
                    }
                }
            }
            QueryResult {
                duration_ms: dur,
                rows: rows.len(),
                cache_hit,
                cross_tenant_leaks,
                err: None,
            }
        }
        Err(err) => QueryResult {
            duration_ms: dur,
            rows: 0,
            cache_hit,
            cross_tenant_leaks: 0,
            err: Some(ScenarioError::other(
                "decode SQL JSON",
                format!("decode SQL JSON: {err}"),
            )),
        },
    }
}

async fn run_benchmark(
    cfg: &ScenarioConfig,
    ring: &Arc<ScenarioCorpusRing>,
    cancel: Arc<CancelToken>,
) -> Result<Headline> {
    let fixed_soak = fixed_soak_rate(&cfg.args)?;
    let endpoints: Vec<String> = cfg
        .args
        .flight_endpoint
        .iter()
        .map(|ep| ep.trim())
        .filter(|ep| !ep.is_empty())
        .map(str::to_string)
        .collect();
    anyhow::ensure!(
        !endpoints.is_empty(),
        "--flight-endpoint needs at least one endpoint"
    );
    let n_conns = cfg.args.grpc_conns.max(1);
    let mut channels: Vec<Vec<Channel>> = Vec::with_capacity(endpoints.len());
    for endpoint in &endpoints {
        let grpc_uri = normalize_grpc_endpoint(endpoint);
        let mut conns = Vec::with_capacity(n_conns);
        for _ in 0..n_conns {
            let ep = Endpoint::from_shared(grpc_uri.clone())
                .with_context(|| format!("Invalid flight endpoint '{grpc_uri}'"))?
                .connect_timeout(Duration::from_secs(10));
            conns.push(ep.connect_lazy());
        }
        channels.push(conns);
    }
    let sql_client = reqwest::Client::builder()
        .pool_max_idle_per_host(cfg.args.max_query_in_flight.max(1) * 2)
        .pool_idle_timeout(Duration::from_secs(60))
        .build()?;
    let otel_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let row_verify = if cfg.args.verify_rows {
        let sql = row_count_sql(&cfg.args, chrono::Utc::now().timestamp());
        let before = count_table_rows(&sql_client, &cfg.args.http_endpoint, &cfg.read_key, &sql)
            .await
            .context("--verify-rows: counting otel_logs before the run")?;
        Some((sql, before, Arc::new(RowLedger::default())))
    } else {
        None
    };
    let row_ledger = row_verify.as_ref().map(|(_, _, ledger)| Arc::clone(ledger));
    if cfg.args.query_mix == QueryMix::Fts {
        require_text_match_from_index(cfg, ring, &sql_client).await?;
    }

    let res_attrs = resource_attributes(&cfg.args);

    let search_probe_endpoints = if search_probes_enabled(&cfg.args) {
        search_endpoints(&cfg.args)
    } else {
        Vec::new()
    };
    let metrics = Arc::new(MetricsRegistry::new(
        res_attrs,
        cfg.args.units,
        cfg.args.unit_cores,
        cfg.tenant_pool.is_some(),
        &endpoints,
        &search_probe_endpoints,
    ));

    let run_start = Instant::now();
    let work_cancel = Arc::new(CancelToken::new());
    let windows = Arc::new(ActiveWindows::new());
    let ingest_error_kinds = Arc::new(ErrorKinds::new(run_start));
    let query_error_kinds = Arc::new(ErrorKinds::new(run_start));
    // Each endpoint gets its own limiter at an equal share of the offered rate, so a slower
    // endpoint's workers do not lose tokens to the others.
    #[expect(clippy::cast_precision_loss, reason = "endpoint count fits in f64")]
    let endpoint_rate_share = 1.0 / endpoints.len() as f64;
    let limiters: Vec<Arc<ByteRateLimiter>> = endpoints
        .iter()
        .map(|_| {
            Arc::new(ByteRateLimiter::new(
                cfg.ramp_steps_mib[0] * endpoint_rate_share,
            ))
        })
        .collect();
    let set_offered_rate = |total_mib: f64| {
        for limiter in &limiters {
            limiter.set_rate_mib(total_mib * endpoint_rate_share);
        }
    };
    let current_offered_bits = Arc::new(AtomicU64::new(cfg.ramp_steps_mib[0].to_bits()));
    let total_ack_bytes = Arc::new(AtomicU64::new(0));
    let logged_query_err = Arc::new(AtomicU64::new(0));
    let logged_tenant_leak = Arc::new(AtomicU64::new(0));
    let tenant_pool = cfg.tenant_pool.clone().map(Arc::new);

    let mut worker_tasks = JoinSet::new();

    // 1. Ingest worker pool replaying real corpus frames across pooled OTLP/gRPC channels. It
    // grows at each ramp step so that the generator does not cap the offered rate.
    let auth_header = (!cfg.write_key.is_empty())
        .then(|| {
            MetadataValue::try_from(format!("Bearer {}", cfg.write_key))
                .context("Invalid SPICE_WRITE_KEY metadata value")
        })
        .transpose()?;
    #[expect(clippy::cast_precision_loss, reason = "ring sizes fit in f64")]
    let frame_mib =
        ring.total_raw_bytes as f64 / ring.frames.len().max(1) as f64 / (1024.0 * 1024.0);
    let mut pool = IngestPool {
        channels: channels.clone(),
        n_conns,
        ring: Arc::clone(ring),
        limiters: limiters.clone(),
        work_cancel: Arc::clone(&work_cancel),
        metrics: Arc::clone(&metrics),
        windows: Arc::clone(&windows),
        error_kinds: Arc::clone(&ingest_error_kinds),
        frame_cursor: Arc::new(AtomicU64::new(0)),
        total_ack_bytes: Arc::clone(&total_ack_bytes),
        logged_errors: Arc::new(AtomicU64::new(0)),
        run_id: cfg.args.run_id.clone(),
        backfill_hours: cfg.args.backfill_hours,
        ingest_time_shift_hours: cfg.args.ingest_time_shift_hours,
        auth_header: auth_header.clone(),
        tenant_pool: tenant_pool.clone(),
        rows: row_ledger.clone(),
        workers: 0,
    };
    let workers_for_rate = |mib: f64| {
        ingest_workers_for_rate(
            cfg.args.ingest_workers,
            endpoints.len(),
            mib,
            frame_mib,
            cfg.args.max_ingest_p99_ms,
        )
    };
    let worker_count = Arc::new(AtomicUsize::new(0));

    // 2. Concurrent log-analytics SQL query loop (open-loop ticker, bounded in-flight semaphore).
    if cfg.args.query_qps > 0.0 {
        let work_cancel = Arc::clone(&work_cancel);
        let ring = Arc::clone(ring);
        let metrics = Arc::clone(&metrics);
        let windows = Arc::clone(&windows);
        let query_error_kinds = Arc::clone(&query_error_kinds);
        let sql_client = sql_client.clone();
        let http_endpoint = cfg.args.http_endpoint.clone();
        let read_key = cfg.read_key.clone();
        let query_timeout = Duration::from_secs(cfg.args.query_timeout_seconds.max(1));
        let query_qps = cfg.args.query_qps;
        let max_in_flight = cfg.args.max_query_in_flight.max(1);
        let logged_query_err = Arc::clone(&logged_query_err);
        let logged_tenant_leak = Arc::clone(&logged_tenant_leak);
        let tenant_pool = tenant_pool.clone();
        let search_table = cfg.args.search_table.clone();
        let mix = query_mix(&cfg.args);

        worker_tasks.spawn(async move {
            let picker = Arc::new(WeightedPicker::new(&mix));
            let sem = Arc::new(Semaphore::new(max_in_flight));
            let interval = Duration::from_secs_f64((1.0 / query_qps).max(0.001));
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut in_flight = JoinSet::new();

            loop {
                tokio::select! {
                    () = work_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        while in_flight.try_join_next().is_some() {}
                        let tick_windows = windows.current();
                        tick_windows.record_query_offered();
                        if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
                            let (spec, seq) = picker.next();
                            let chosen_tenant = tenant_pool
                                .as_deref()
                                .map(|p| (p.column.clone(), p.pick(seq, QUERY_TENANT_SALT).to_string()));
                            let scope = chosen_tenant
                                .as_ref()
                                .map(|(col, tenant)| TenantScope { column: col.as_str(), tenant: tenant.as_str() });
                            let sql = match build_scenario_sql(&spec, seq, &ring, scope, &search_table) {
                                Ok(s) => s,
                                Err(err) => {
                                    let err = ScenarioError::other("query build", err.to_string());
                                    query_error_kinds.record(&err);
                                    if logged_query_err.fetch_add(1, Ordering::Relaxed) < 5 {
                                        eprintln!("warn: query {} build error: {}", spec.name, err.message);
                                    }
                                    let res = QueryResult {
                                        duration_ms: 0.0,
                                        rows: 0,
                                        cache_hit: false,
                                        cross_tenant_leaks: 0,
                                        err: Some(err),
                                    };
                                    let phase = metrics.phase();
                                    metrics.record_query(phase, spec.family, &res);
                                    tick_windows.record_query(&spec, &res);
                                    drop(permit);
                                    continue;
                                }
                            };
                            let sql_client = sql_client.clone();
                            let http_endpoint = http_endpoint.clone();
                            let read_key = read_key.clone();
                            let work_cancel = Arc::clone(&work_cancel);
                            let metrics = Arc::clone(&metrics);
                            let windows = Arc::clone(&windows);
                            let query_error_kinds = Arc::clone(&query_error_kinds);
                            let logged_query_err = Arc::clone(&logged_query_err);
                            let logged_tenant_leak = Arc::clone(&logged_tenant_leak);
                            in_flight.spawn(async move {
                                let _permit = permit;
                                let verify_rows = matches!(spec.family, "fetch" | "search").then(|| {
                                    chosen_tenant.as_ref().map(|(col, tenant)| TenantScope {
                                        column: col.as_str(),
                                        tenant: tenant.as_str(),
                                    })
                                }).flatten();
                                let res = tokio::select! {
                                    () = work_cancel.cancelled() => return,
                                    r = execute_sql(&sql_client, &http_endpoint, &read_key, &sql, query_timeout, verify_rows) => r,
                                };
                                if work_cancel.is_cancelled() {
                                    return;
                                }
                                let phase = metrics.phase();
                                if let Some(ref err) = res.err {
                                    let offset = query_error_kinds.record(err);
                                    if logged_query_err.fetch_add(1, Ordering::Relaxed) < 5 {
                                        eprintln!(
                                            "warn: query {} error at {offset:.1}s after {:.0} ms: {}",
                                            spec.name, res.duration_ms, err.message
                                        );
                                    }
                                }
                                if res.cross_tenant_leaks > 0
                                    && logged_tenant_leak.fetch_add(1, Ordering::Relaxed) < 5
                                {
                                    eprintln!(
                                        "error: cross-tenant leak on {} (expected {:?}, leaked_rows={})",
                                        spec.name,
                                        chosen_tenant.as_ref().map(|(_, t)| t.as_str()),
                                        res.cross_tenant_leaks
                                    );
                                }
                                metrics.record_query(phase, spec.family, &res);
                                windows.current().record_query(&spec, &res);
                            });
                        } else {
                            let phase = metrics.phase();
                            metrics.record_query_dropped(phase);
                            tick_windows.record_query_dropped();
                        }
                    }
                }
            }
            while in_flight.join_next().await.is_some() {}
        });
    }

    // 3. End-to-end freshness probe loop (write unique sentinel -> poll SQL until visible). Probes
    // start on a fixed schedule. Scheduled times that pass while a failed probe runs count as
    // skipped; a probe that becomes visible late only delays the schedule.
    if cfg.args.freshness_interval_seconds > 0 {
        let ch = channels[0][0].clone();
        let sql_client = sql_client.clone();
        let cfg_clone = cfg.clone();
        let work_cancel = Arc::clone(&work_cancel);
        let metrics = Arc::clone(&metrics);
        let windows = Arc::clone(&windows);
        let auth_header = auth_header.clone();
        let row_ledger = row_ledger.clone();

        worker_tasks.spawn(async move {
            let mut logs_client = LogsServiceClient::new(ch)
                .send_compressed(CompressionEncoding::Gzip)
                .max_encoding_message_size(MAX_GRPC_MSG_BYTES);
            let interval = Duration::from_secs(cfg_clone.args.freshness_interval_seconds);
            let schedule_start = Instant::now();
            let mut tick: u32 = 1;
            let mut probe_seq = 0u64;
            loop {
                let due = schedule_start + interval.saturating_mul(tick);
                if !work_cancel
                    .sleep(due.saturating_duration_since(Instant::now()))
                    .await
                {
                    return;
                }
                probe_seq += 1;
                let (dur_ms, ok) = run_freshness_probe(
                    &mut logs_client,
                    &sql_client,
                    &cfg_clone,
                    auth_header.as_ref(),
                    &work_cancel,
                    probe_seq,
                    row_ledger.as_deref(),
                )
                .await;
                if work_cancel.is_cancelled() {
                    return;
                }
                let phase = metrics.phase();
                metrics.record_freshness(phase, dur_ms, ok);
                let probe_windows = windows.current();
                probe_windows.record_freshness(dur_ms, ok);
                let (skipped, next_tick) =
                    freshness_schedule_after(tick, schedule_start.elapsed(), interval, ok);
                if skipped > 0 {
                    probe_windows.record_freshness_skipped(u64::from(skipped));
                }
                tick = next_tick;
            }
        });
    }

    // 3b. Search probes (write a row with a unique token, poll each search endpoint until SQL
    // sees it and `text_search` finds it). One starts every interval whatever the earlier ones
    // wait for, so a slow index does not thin out the samples. A probe counts in the phase it
    // starts in, and a soak probe starts only when its deadline falls inside the soak, so every
    // soak probe runs to its end under soak load; only SIGTERM/SIGINT drops a started probe.
    let search_probe_soak_end: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    if !search_probe_endpoints.is_empty() {
        let soak_end = Arc::clone(&search_probe_soak_end);
        let ch = channels[0][0].clone();
        let sql_client = sql_client.clone();
        let cfg_clone = Arc::new(cfg.clone());
        let work_cancel = Arc::clone(&work_cancel);
        let run_cancel = Arc::clone(&cancel);
        let metrics = Arc::clone(&metrics);
        let auth_header = auth_header.clone();
        let row_ledger = row_ledger.clone();
        let run_salt = now_unix_nanos();

        worker_tasks.spawn(async move {
            let interval = Duration::from_secs(cfg_clone.args.search_probe_interval_seconds);
            let schedule_start = Instant::now();
            let mut probes = JoinSet::new();
            for seq in 1u64.. {
                let due = schedule_start
                    + interval.saturating_mul(u32::try_from(seq).unwrap_or(u32::MAX));
                if !work_cancel
                    .sleep(due.saturating_duration_since(Instant::now()))
                    .await
                {
                    break;
                }
                while probes.try_join_next().is_some() {}
                let phase = metrics.phase();
                let timeout =
                    Duration::from_secs(cfg_clone.args.search_probe_timeout_seconds.max(1));
                // A soak probe's timeout must end inside the soak; it is checked again once the
                // write is acknowledged, which the timeout runs from.
                // A soak without a known end admits nothing.
                let end_by = (phase == "soak")
                    .then(|| (*lock_unpoisoned(&soak_end)).unwrap_or_else(Instant::now));
                if end_by.is_some_and(|end| Instant::now() + timeout > end) {
                    metrics
                        .search_probes_not_started
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let ch = ch.clone();
                let sql_client = sql_client.clone();
                let cfg = Arc::clone(&cfg_clone);
                let run_cancel = Arc::clone(&run_cancel);
                let metrics = Arc::clone(&metrics);
                let auth_header = auth_header.clone();
                let row_ledger = row_ledger.clone();
                probes.spawn(async move {
                    let mut logs_client = LogsServiceClient::new(ch)
                        .send_compressed(CompressionEncoding::Gzip)
                        .max_encoding_message_size(MAX_GRPC_MSG_BYTES);
                    let result = run_search_probe(
                        &mut logs_client,
                        &sql_client,
                        &cfg,
                        auth_header.as_ref(),
                        &run_cancel,
                        &SearchProbeRow::new(run_salt, seq, end_by),
                        row_ledger.as_deref(),
                    )
                    .await;
                    if run_cancel.is_cancelled() {
                        return;
                    }
                    metrics.record_search_probe(phase, &result);
                });
            }
            while probes.join_next().await.is_some() {}
        });
    }

    // 4. Periodic OTLP/HTTP metrics pusher (every 15s, keeping Grafana live during the run).
    let push_cancel = Arc::new(CancelToken::new());
    let push_task = if cfg.args.otel_metrics_endpoint.is_empty() {
        None
    } else {
        let push_cancel = Arc::clone(&push_cancel);
        let metrics = Arc::clone(&metrics);
        let total_ack_bytes = Arc::clone(&total_ack_bytes);
        let current_offered_bits = Arc::clone(&current_offered_bits);
        let otel_client = otel_client.clone();
        let endpoint = cfg.args.otel_metrics_endpoint.clone();
        Some(tokio::spawn(async move {
            let mut last_bytes = 0u64;
            let mut last_tick = Instant::now();
            loop {
                if !push_cancel.sleep(Duration::from_secs(15)).await {
                    return;
                }
                let now = Instant::now();
                let cur_bytes = total_ack_bytes.load(Ordering::Relaxed);
                let dt = now.saturating_duration_since(last_tick).as_secs_f64();
                if dt > 0.0 && cur_bytes >= last_bytes {
                    #[expect(clippy::cast_precision_loss, reason = "byte delta fits in f64")]
                    let mib = (cur_bytes - last_bytes) as f64 / (1024.0 * 1024.0) / dt;
                    let offered = f64::from_bits(current_offered_bits.load(Ordering::Relaxed));
                    metrics.update_rates(offered, mib, false);
                }
                last_bytes = cur_bytes;
                last_tick = now;
                if let Err(err) = metrics.push_otlp(&otel_client, &endpoint).await {
                    eprintln!("warn: OTLP metrics push failed: {err}");
                }
            }
        }))
    };

    // 5. Per-minute time series, also cut at every ramp step and soak boundary.
    let series = Arc::new(Timeseries::open(&timeseries_path(&cfg.args), run_start));
    let series_cancel = Arc::new(CancelToken::new());
    let series_task = {
        let series = Arc::clone(&series);
        let series_cancel = Arc::clone(&series_cancel);
        let windows = Arc::clone(&windows);
        let metrics = Arc::clone(&metrics);
        let current_offered_bits = Arc::clone(&current_offered_bits);
        let worker_count = Arc::clone(&worker_count);
        tokio::spawn(async move {
            while series_cancel.sleep(Duration::from_secs(1)).await {
                series.tick(
                    &windows,
                    Instant::now(),
                    metrics.phase(),
                    f64::from_bits(current_offered_bits.load(Ordering::Relaxed)),
                    worker_count.load(Ordering::Relaxed),
                );
            }
        })
    };
    // A ramp step or soak window starts once its rate and workers are set and stops before it is
    // read, so events completing while a step is judged and the next one is set up count nowhere.
    let begin_phase = |planned: Duration| {
        let win = Arc::new(WindowCounters::new());
        series.begin(&windows, Arc::clone(&win), planned);
        (win, Instant::now())
    };
    let end_phase = |pool: &IngestPool, phase_start: Instant| {
        let ended = series.end(
            &windows,
            metrics.phase(),
            f64::from_bits(current_offered_bits.load(Ordering::Relaxed)),
            pool.workers,
        );
        ended.saturating_duration_since(phase_start).as_secs_f64()
    };

    // Phase 1: Adaptive ramp (find highest SLA-passing step).
    metrics.set_phase("ramp");
    let mut ramp_steps = Vec::new();
    let mut last_passing_rate = cfg.ramp_steps_mib[0];
    let mut any_passed = false;
    let mut cancelled = false;
    let mut cancelled_phase = String::new();
    let mut final_win: Option<Arc<WindowCounters>> = None;
    let mut final_dur_sec = 0.0;
    let mut final_offered = cfg.ramp_steps_mib[0];
    let mut soak_start_offset_seconds = None;

    for (i, &step_mib) in cfg.ramp_steps_mib.iter().enumerate() {
        pool.grow_to(workers_for_rate(step_mib), &mut worker_tasks);
        worker_count.store(pool.workers, Ordering::Relaxed);
        current_offered_bits.store(step_mib.to_bits(), Ordering::Relaxed);
        set_offered_rate(step_mib);
        let (step_win, step_start) = begin_phase(Duration::from_secs(cfg.args.ramp_step_seconds));

        eprintln!(
            "[ramp step {}/{}] offering {step_mib:.1} MiB/s raw for {}s with {} ingest workers",
            i + 1,
            cfg.ramp_steps_mib.len(),
            cfg.args.ramp_step_seconds,
            pool.workers
        );
        let step_completed = cancel
            .sleep(Duration::from_secs(cfg.args.ramp_step_seconds))
            .await;
        let dur_sec = end_phase(&pool, step_start);
        let res = evaluate_step_sla(cfg, i, step_mib, dur_sec, &step_win, pool.workers);
        metrics.update_rates(step_mib, res.achieved_mib_per_sec, false);
        if !step_completed {
            cancelled = true;
            cancelled_phase = "ramp".to_string();
            final_win = Some(step_win);
            final_dur_sec = dur_sec;
            final_offered = step_mib;
            eprintln!(
                "[ramp step {}] cancelled after {dur_sec:.1}s (achieved={:.2} MiB/s, {:.1} GB/day/unit)",
                res.step,
                res.achieved_mib_per_sec,
                res.tb_per_day_per_unit * 1000.0
            );
            ramp_steps.push(res);
            break;
        }
        eprintln!(
            "[ramp step {}] achieved={:.2} MiB/s ({:.1} GB/day/unit) in_err={} stall={:.0}s q_err={} q_drop={} workers={} util={:.2}{} passed={} {}",
            res.step,
            res.achieved_mib_per_sec,
            res.tb_per_day_per_unit * 1000.0,
            res.ingest_errors,
            res.ingest_stall_seconds,
            res.query_errors,
            res.query_dropped,
            res.ingest_workers,
            res.ingest_worker_utilization,
            if res.generator_saturated {
                " (generator saturated)"
            } else {
                ""
            },
            res.passed,
            res.breach_reason
        );
        let passed = res.passed;
        ramp_steps.push(res);
        if passed {
            last_passing_rate = step_mib;
            any_passed = true;
        } else {
            break;
        }
    }

    // Phase 2: Sustained soak at `--soak-mib`, or at the discovered ceiling (skipped if cancelled
    // in ramp).
    let mut soak_cpu_start = None;
    if !cancelled {
        // Set before the phase, so a probe that sees the soak also sees its end. The soak starts
        // just after this, so this end is never later than the soak's own.
        *lock_unpoisoned(&search_probe_soak_end) =
            Some(Instant::now() + Duration::from_secs(cfg.args.soak_seconds));
        metrics.set_phase("soak");
        let soak_rate = fixed_soak.unwrap_or(last_passing_rate);
        pool.grow_to(workers_for_rate(soak_rate), &mut worker_tasks);
        worker_count.store(pool.workers, Ordering::Relaxed);
        current_offered_bits.store(soak_rate.to_bits(), Ordering::Relaxed);
        set_offered_rate(soak_rate);
        soak_cpu_start = process_cpu_seconds();
        let (soak_win, soak_start) = begin_phase(Duration::from_secs(cfg.args.soak_seconds));
        soak_start_offset_seconds = Some(round2(
            soak_start
                .saturating_duration_since(run_start)
                .as_secs_f64(),
        ));
        eprintln!(
            "[soak] holding {soak_rate:.1} MiB/s raw for {}s with {} ingest workers",
            cfg.args.soak_seconds, pool.workers
        );
        let soak_completed = cancel
            .sleep(Duration::from_secs(cfg.args.soak_seconds))
            .await;
        final_dur_sec = end_phase(&pool, soak_start);
        if !soak_completed {
            cancelled = true;
            cancelled_phase = "soak".to_string();
            eprintln!("[soak] cancelled after {final_dur_sec:.1}s; flushing partial metrics");
        }
        final_win = Some(soak_win);
        final_offered = soak_rate;
    }
    let soak_cpu_end = process_cpu_seconds();

    work_cancel.cancel();
    while worker_tasks.join_next().await.is_some() {}
    series_cancel.cancel();
    let _ = series_task.await;
    // A cancelled run (SIGTERM/SIGINT) skips the count so it writes its results promptly.
    let row_check = match &row_verify {
        Some((sql, before, ledger)) if cancelled => Some(RowCheck {
            table_rows_before: *before,
            acked_rows: ledger.acked.load(Ordering::Relaxed),
            unconfirmed_rows: ledger.unconfirmed.load(Ordering::Relaxed),
            count_error: "the run was cancelled".to_string(),
            count_sql: sql.clone(),
            ..RowCheck::default()
        }),
        Some((sql, before, ledger)) => Some(
            final_row_check(
                &sql_client,
                &cfg.args.http_endpoint,
                &cfg.read_key,
                sql,
                *before,
                ledger,
                Duration::from_secs(cfg.args.verify_rows_wait_seconds),
            )
            .await,
        ),
        None => None,
    };

    let soak_win = final_win.unwrap_or_else(|| Arc::new(WindowCounters::new()));
    let soak_dur_sec = if final_dur_sec <= 0.0 {
        1.0
    } else {
        final_dur_sec
    };
    let s = soak_win.scalars();
    #[expect(clippy::cast_precision_loss, reason = "byte/row counts fit in f64")]
    let soak_raw_bps = s.raw_bytes as f64 / soak_dur_sec;
    let soak_achieved_mib = soak_raw_bps / (1024.0 * 1024.0);
    let units = cfg.args.units.max(1e-6);
    let unit_cores = cfg.args.unit_cores.max(1e-6);
    let tb_per_day_per_unit = (soak_raw_bps * 86_400.0) / 1e12 / units;
    let tb_per_day_total = tb_per_day_per_unit * units;
    let mb_per_sec_per_core = (soak_raw_bps / 1e6) / (units * unit_cores);

    metrics.set_cancelled(cancelled);
    metrics.update_rates(final_offered, soak_achieved_mib, true);
    push_cancel.cancel();
    if let Some(handle) = push_task {
        let _ = handle.await;
    }
    if !cfg.args.otel_metrics_endpoint.is_empty()
        && let Err(err) = metrics
            .push_otlp(&otel_client, &cfg.args.otel_metrics_endpoint)
            .await
    {
        eprintln!("warn: final OTLP metrics push failed: {err}");
    }

    let active_mix = query_mix(&cfg.args);
    let mut families = BTreeMap::new();
    for (&name, st) in &soak_win.per_family {
        if !active_mix.iter().any(|spec| spec.family == name) {
            continue;
        }
        let snap = st.hist.snapshot();
        let c = lock_unpoisoned(&st.inner);
        families.insert(
            name.to_string(),
            FamilySummary {
                count: snap.count,
                errors: c.errors,
                p99_ms: st.hist.percentile(0.99),
                max_ms: round2(snap.max),
                cache_hits: c.cache_hits,
            },
        );
    }

    let mut queries = BTreeMap::new();
    for (&name, st) in &soak_win.per_query {
        if !active_mix.iter().any(|spec| spec.name == name) {
            continue;
        }
        let snap = st.hist.snapshot();
        let c = lock_unpoisoned(&st.inner);
        queries.insert(
            name.to_string(),
            QuerySummary {
                family: st.family.to_string(),
                count: snap.count,
                errors: c.errors,
                empty: c.empty,
                cache_hits: c.cache_hits,
                p99_ms: st.hist.percentile(0.99),
                max_ms: round2(snap.max),
                rows_min: c.rows_min,
                rows_max: c.rows_max,
            },
        );
    }

    let soak_gate = soak_win.gate_input(&s, final_offered, soak_dur_sec);
    let soak_ingest_p99 = soak_win.ingest_hist.percentile(0.99);
    let mut soak_breaches = Vec::new();
    if cancelled {
        soak_breaches.push(format!("run cancelled during the {cancelled_phase}"));
    }
    soak_breaches.extend(load_gate_breaches(&cfg.args, &soak_gate));
    soak_breaches.extend(latency_breaches(
        &cfg.args,
        soak_ingest_p99,
        soak_win.query_hist.percentile(0.99),
        soak_win.freshness_hist.percentile(0.99),
    ));
    // A leak fails the ramp step it happens in, so the soak can run clean after one.
    soak_breaches.extend(cross_tenant_breach(metrics.total_cross_tenant_leaks()));
    soak_breaches.extend(row_check.as_ref().and_then(RowCheck::breach));
    let soak_utilization = worker_utilization(s.ingest_busy_ms, pool.workers, soak_dur_sec);
    let generator_cpu_cores = soak_cpu_start
        .zip(soak_cpu_end)
        .map(|(start, end)| round2((end - start).max(0.0) / soak_dur_sec));
    #[expect(clippy::cast_precision_loss, reason = "millicores fit in f64")]
    let generator_cpu_available_cores = cpu_budget::cpu_budget().millicores() as f64 / 1000.0;
    let generator_bound = generator_bound_reason(
        soak_utilization,
        pool.workers,
        workers_short_of_rate(
            pool.workers,
            final_offered,
            frame_mib,
            cfg.args.max_ingest_p99_ms,
        ),
        fell_short_with_healthy_exports(&cfg.args, &soak_gate, soak_ingest_p99),
        generator_cpu_cores,
        generator_cpu_available_cores,
    );
    soak_breaches.extend(generator_bound.clone());
    #[expect(clippy::cast_precision_loss, reason = "counts fit in f64")]
    let soak_rows_per_sec = round2(s.rows as f64 / soak_dur_sec);
    #[expect(clippy::cast_precision_loss, reason = "counts fit in f64")]
    let query_achieved_qps = round2(s.query_ok as f64 / soak_dur_sec);

    let (tenant_column, tenant_distribution) = cfg.tenant_pool.as_ref().map_or_else(
        || (String::new(), String::new()),
        |p| (p.column.clone(), p.distribution.as_str().to_string()),
    );
    let workers_per_endpoint = pool.workers / endpoints.len();

    Ok(Headline {
        schema_version: SUMMARY_SCHEMA_VERSION,
        ingest_latency_includes_failed: true,
        run_id: cfg.args.run_id.clone(),
        profile: cfg.args.profile.clone(),
        cancelled,
        cancelled_phase,
        units: cfg.args.units,
        unit_cores: cfg.args.unit_cores,
        unit_memory_gib: cfg.args.unit_memory_gib,
        tenants: cfg.tenant_pool.as_ref().map_or(0, |p| p.names.len()),
        tenant_blocks: cfg.args.tenant_blocks,
        tenant_column,
        tenant_distribution,
        cross_tenant_leaks: metrics.total_cross_tenant_leaks(),
        corpus_synthetic: ring.synthetic,
        corpus_chunks_loaded: ring.chunks_loaded,
        corpus_ring_frames: ring.frames.len(),
        corpus_ring_raw_bytes: ring.total_raw_bytes,
        corpus_sources: ring.source_summary.clone(),
        soak_duration_seconds: round2(soak_dur_sec),
        soak_offered_mib_per_sec: round2(final_offered),
        soak_achieved_mib_per_sec: round2(soak_achieved_mib),
        tb_per_day_per_unit: round4(tb_per_day_per_unit),
        tb_per_day_total: round4(tb_per_day_total),
        mb_per_sec_per_core: round2(mb_per_sec_per_core),
        soak_rows: s.rows,
        soak_raw_bytes: s.raw_bytes,
        soak_rows_per_second: soak_rows_per_sec,
        soak_start_offset_seconds,
        ingest_p99_ms: soak_ingest_p99,
        ingest_p999_ms: soak_win.ingest_hist.percentile(0.999),
        ingest_errors: s.ingest_err,
        ingest_requests: s.ingest_ok + s.ingest_err,
        ingest_stall_seconds: round2(s.ingest_stall_ms / 1000.0),
        ingest_stall_ratio: if s.ingest_busy_ms > 0.0 {
            round4(s.ingest_stall_ms / s.ingest_busy_ms)
        } else {
            0.0
        },
        ingest_workers: pool.workers,
        ingest_worker_utilization: soak_utilization,
        ingest_in_flight_mean: round2(s.ingest_busy_ms / (soak_dur_sec * 1000.0)),
        generator_saturated: soak_utilization >= GENERATOR_SATURATED_UTILIZATION,
        generator_cpu_cores,
        generator_cpu_available_cores,
        generator_bound: generator_bound.is_some(),
        query_requests: s.query_ok + s.query_err,
        query_offered: s.query_offered,
        query_dropped: s.query_dropped,
        query_drop_ratio: soak_gate.query_drop_ratio().map(round4),
        query_achieved_qps,
        query_p99_ms: soak_win.query_hist.percentile(0.99),
        query_errors: s.query_err,
        query_cache_hits: s.query_cache_hit,
        freshness_samples: soak_gate.freshness_samples,
        freshness_errors: s.freshness_err,
        freshness_skipped: s.freshness_skipped,
        freshness_scheduled: soak_gate.freshness_scheduled,
        freshness_coverage: soak_gate.freshness_coverage().map(round4),
        freshness_p99_ms: soak_win.freshness_hist.percentile(0.99),
        soak_passed: soak_breaches.is_empty(),
        soak_breach_reason: soak_breaches.join("; "),
        row_check,
        search_table: cfg.args.search_table.clone(),
        search_probes: metrics
            .search_probes
            .iter()
            .map(EndpointSearchProbe::soak_summary)
            .collect(),
        search_probe_write_errors: (!metrics.search_probes.is_empty())
            .then(|| lock_unpoisoned(&metrics.search_probe_write_errors).soak),
        search_probes_not_started: (!metrics.search_probes.is_empty())
            .then(|| metrics.search_probes_not_started.load(Ordering::Relaxed)),
        ramp_ceiling_reached: any_passed,
        ramp_steps,
        ingest_error_kinds: ingest_error_kinds.snapshot(),
        query_error_kinds: query_error_kinds.snapshot(),
        families,
        queries,
        endpoints: metrics
            .ingest
            .iter()
            .map(|ep| {
                let c = ep.counts();
                EndpointSummary {
                    endpoint: ep.endpoint.clone(),
                    ingest_workers: workers_per_endpoint,
                    rows: c.rows.total(),
                    raw_bytes: c.raw_bytes.total(),
                    ingest_requests: c.ok.total().saturating_add(c.err.total()),
                    ingest_errors: c.err.total(),
                }
            })
            .collect(),
    })
}

/// Replays corpus frames to the flight endpoints, one worker per in-flight Export.
struct IngestPool {
    channels: Vec<Vec<Channel>>,
    n_conns: usize,
    ring: Arc<ScenarioCorpusRing>,
    limiters: Vec<Arc<ByteRateLimiter>>,
    work_cancel: Arc<CancelToken>,
    metrics: Arc<MetricsRegistry>,
    windows: Arc<ActiveWindows>,
    error_kinds: Arc<ErrorKinds>,
    frame_cursor: Arc<AtomicU64>,
    total_ack_bytes: Arc<AtomicU64>,
    logged_errors: Arc<AtomicU64>,
    run_id: String,
    backfill_hours: u64,
    ingest_time_shift_hours: i64,
    auth_header: Option<MetadataValue<tonic::metadata::Ascii>>,
    tenant_pool: Option<Arc<TenantPool>>,
    /// Set with `--verify-rows`: workers finish their Export when the run stops and record it.
    rows: Option<Arc<RowLedger>>,
    workers: usize,
}

impl IngestPool {
    /// Starts workers until the pool holds `target`. Worker `i` goes to the endpoint and
    /// channel `ingest_worker_slot` gives, so a `target` that is a multiple of the endpoint
    /// count keeps every endpoint at the same worker count.
    fn grow_to(&mut self, target: usize, tasks: &mut JoinSet<()>) {
        while self.workers < target {
            self.spawn_worker(self.workers, tasks);
            self.workers += 1;
        }
    }

    fn spawn_worker(&self, i: usize, tasks: &mut JoinSet<()>) {
        let (endpoint_idx, conn_idx) = ingest_worker_slot(i, self.channels.len(), self.n_conns);
        let ch = self.channels[endpoint_idx][conn_idx].clone();
        let ring = Arc::clone(&self.ring);
        let limiter = Arc::clone(&self.limiters[endpoint_idx]);
        let work_cancel = Arc::clone(&self.work_cancel);
        let metrics = Arc::clone(&self.metrics);
        let windows = Arc::clone(&self.windows);
        let error_kinds = Arc::clone(&self.error_kinds);
        let frame_cursor = Arc::clone(&self.frame_cursor);
        let total_ack_bytes = Arc::clone(&self.total_ack_bytes);
        let logged_errors = Arc::clone(&self.logged_errors);
        let run_id = self.run_id.clone();
        let backfill_hours = self.backfill_hours;
        let ingest_time_shift_hours = self.ingest_time_shift_hours;
        let auth_header = self.auth_header.clone();
        let tenant_pool = self.tenant_pool.clone();
        let rows = self.rows.clone();

        tasks.spawn(async move {
            let mut client = LogsServiceClient::new(ch)
                .send_compressed(CompressionEncoding::Gzip)
                .max_encoding_message_size(MAX_GRPC_MSG_BYTES);
            while !work_cancel.is_cancelled() {
                let idx = frame_cursor.fetch_add(1, Ordering::Relaxed);
                #[expect(clippy::cast_possible_truncation, reason = "modulo fits in usize")]
                let frame = &ring.frames[(idx % ring.frames.len() as u64) as usize];
                if !limiter.wait(&work_cancel, frame.raw_bytes).await {
                    return;
                }
                let tenant = tenant_pool
                    .as_deref()
                    .map(|p| p.pick(idx, INGEST_TENANT_SALT));
                let base_ns = ingest_timestamp_ns(
                    now_unix_nanos(),
                    idx,
                    backfill_hours,
                    ingest_time_shift_hours,
                );
                let payload = clone_for_replay(frame, &run_id, base_ns, tenant);
                let mut req = tonic::Request::new(payload);
                req.set_timeout(Duration::from_secs(30));
                if let Some(ref auth) = auth_header {
                    req.metadata_mut().insert("authorization", auth.clone());
                }
                let start = Instant::now();
                let res = if let Some(ledger) = &rows {
                    let res = client.export(req).await;
                    ledger.record(frame.rows, &res);
                    res
                } else {
                    tokio::select! {
                        () = work_cancel.cancelled() => return,
                        r = client.export(req) => r,
                    }
                };
                let dur_ms = start.elapsed().as_secs_f64() * 1000.0;
                if work_cancel.is_cancelled() {
                    return;
                }
                let phase = metrics.phase();
                let error = match res {
                    Ok(_) => {
                        total_ack_bytes.fetch_add(frame.raw_bytes, Ordering::Relaxed);
                        None
                    }
                    Err(status) => {
                        let err = ScenarioError::from_status(&status);
                        let offset = error_kinds.record(&err);
                        if logged_errors.fetch_add(1, Ordering::Relaxed) < 5 {
                            eprintln!(
                                "warn: ingest export error at {offset:.1}s after {dur_ms:.0} ms: {}",
                                err.message
                            );
                        }
                        Some(err.metric_kind)
                    }
                };
                metrics.record_ingest(endpoint_idx, phase, frame.rows, frame.raw_bytes, dur_ms, error);
                windows
                    .current()
                    .record_ingest(frame.rows, frame.raw_bytes, dur_ms, error.is_none());
            }
        });
    }
}

/// The first timestamp of frame `idx`: `now_ns` shifted by `shift_hours`, then moved back by
/// fewer than `backfill_hours` whole hours, picked by a hash of `idx` so that the hour does not
/// follow the frame's place in the corpus ring.
fn ingest_timestamp_ns(now_ns: u64, idx: u64, backfill_hours: u64, shift_hours: i64) -> u64 {
    const HOUR_NS: u64 = 3_600_000_000_000;
    let shift = shift_hours.unsigned_abs().saturating_mul(HOUR_NS);
    let shifted = if shift_hours < 0 {
        now_ns.saturating_sub(shift)
    } else {
        now_ns.saturating_add(shift)
    };
    shifted.saturating_sub((splitmix64(idx) % backfill_hours.max(1)).saturating_mul(HOUR_NS))
}

/// Ingest workers to run at `offered_mib`: enough that, holding one `frame_mib` Export each for
/// `latency_budget_ms`, they still offer the whole rate. At least `floor`, at most
/// `MAX_INGEST_WORKERS` unless `floor` asks for more, rounded up to a multiple of `n_endpoints`.
fn ingest_workers_for_rate(
    floor: usize,
    n_endpoints: usize,
    offered_mib: f64,
    frame_mib: f64,
    latency_budget_ms: f64,
) -> usize {
    let n_endpoints = n_endpoints.max(1);
    let needed = offered_mib * (latency_budget_ms / 1000.0) / frame_mib;
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "clamped to MAX_INGEST_WORKERS before the cast"
    )]
    let needed = if needed.is_finite() && needed > 0.0 {
        needed.ceil().min(MAX_INGEST_WORKERS as f64) as usize
    } else {
        0
    };
    floor.max(needed).max(1).div_ceil(n_endpoints) * n_endpoints
}

/// Share of `workers × dur_sec` worker-seconds that `busy_ms` covers, at most 1.
fn worker_utilization(busy_ms: f64, workers: usize, dur_sec: f64) -> f64 {
    if workers == 0 || dur_sec <= 0.0 {
        return 0.0;
    }
    #[expect(clippy::cast_precision_loss, reason = "worker count fits in f64")]
    let capacity_ms = workers as f64 * dur_sec * 1000.0;
    round4((busy_ms / capacity_ms).min(1.0))
}

/// For the freshness probe scheduled at `tick` that ended `elapsed` after the schedule started:
/// the later scheduled times it overran, which count as skipped only when the probe failed, and
/// the next tick to probe at.
fn freshness_schedule_after(
    tick: u32,
    elapsed: Duration,
    interval: Duration,
    ok: bool,
) -> (u32, u32) {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "elapsed schedule ticks fit in u32"
    )]
    let passed = (elapsed.as_secs_f64() / interval.as_secs_f64()) as u32;
    let overran = passed.saturating_sub(tick);
    (if ok { 0 } else { overran }, passed.max(tick) + 1)
}

/// Maps ingest worker `i` to `(endpoint, channel)` so that every endpoint gets the same number
/// of workers and each endpoint's workers spread over its channels.
fn ingest_worker_slot(i: usize, n_endpoints: usize, n_conns: usize) -> (usize, usize) {
    (i % n_endpoints, (i / n_endpoints) % n_conns)
}

/// Load and SLA numbers of one ramp step or the soak, as the gates read them.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct WindowGateInput {
    offered_mib: f64,
    achieved_mib: f64,
    ingest_requests: u64,
    ingest_errors: u64,
    query_requests: u64,
    query_errors: u64,
    query_offered: u64,
    query_dropped: u64,
    freshness_samples: u64,
    freshness_scheduled: u64,
    cross_tenant_leaks: u64,
}

impl WindowGateInput {
    fn ingest_error_ratio(&self) -> f64 {
        if self.ingest_requests == 0 {
            return 0.0;
        }
        #[expect(clippy::cast_precision_loss, reason = "request counts fit in f64")]
        let ratio = self.ingest_errors as f64 / self.ingest_requests as f64;
        ratio
    }

    fn query_drop_ratio(&self) -> Option<f64> {
        #[expect(clippy::cast_precision_loss, reason = "query counts fit in f64")]
        (self.query_offered > 0).then(|| self.query_dropped as f64 / self.query_offered as f64)
    }

    fn freshness_coverage(&self) -> Option<f64> {
        #[expect(clippy::cast_precision_loss, reason = "probe counts fit in f64")]
        (self.freshness_scheduled > 0)
            .then(|| self.freshness_samples as f64 / self.freshness_scheduled as f64)
    }
}

/// Breaches of the load gates that ramp steps and the soak share.
fn load_gate_breaches(args: &ScenarioArgs, w: &WindowGateInput) -> Vec<String> {
    let mut reasons = Vec::new();
    if w.ingest_requests == 0 {
        reasons.push("zero ingest requests completed".to_string());
    }
    let err_ratio = w.ingest_error_ratio();
    if err_ratio > args.max_ingest_error_ratio {
        reasons.push(format!(
            "ingest error ratio {err_ratio:.4} > {:.4}",
            args.max_ingest_error_ratio
        ));
    }
    if w.achieved_mib < w.offered_mib * args.min_achieved_ratio {
        reasons.push(format!(
            "achieved {:.2} MiB/s < {:.0}% of {:.2} MiB/s offered",
            w.achieved_mib,
            args.min_achieved_ratio * 100.0,
            w.offered_mib
        ));
    }
    if w.query_requests > 0 && w.query_errors == w.query_requests {
        reasons.push(format!(
            "no SQL query succeeded ({} failed)",
            w.query_errors
        ));
    }
    if let Some(ratio) = w.query_drop_ratio()
        && ratio > args.max_query_drop_ratio
    {
        reasons.push(format!(
            "query drop ratio {ratio:.4} > {:.4} ({} of {} offered)",
            args.max_query_drop_ratio, w.query_dropped, w.query_offered
        ));
    }
    if let Some(coverage) = w.freshness_coverage()
        && coverage < args.min_freshness_coverage
    {
        reasons.push(format!(
            "freshness coverage {coverage:.4} < {:.2} ({} of {} probes visible)",
            args.min_freshness_coverage, w.freshness_samples, w.freshness_scheduled
        ));
    }
    reasons
}

/// `--soak-mib` when set (above 0), or `None` to soak at the highest ramp step that passed.
fn fixed_soak_rate(args: &ScenarioArgs) -> Result<Option<f64>> {
    anyhow::ensure!(
        args.soak_mib.is_finite() && args.soak_mib >= 0.0,
        "--soak-mib must be a finite rate in MiB/s, or 0 to soak at the highest passing ramp step (got {})",
        args.soak_mib
    );
    Ok((args.soak_mib > 0.0).then_some(args.soak_mib))
}

/// Breaches of the ingest, query and freshness P99 limits that ramp steps and the soak share.
fn latency_breaches(
    args: &ScenarioArgs,
    ingest_p99: Option<f64>,
    query_p99: Option<f64>,
    freshness_p99: Option<f64>,
) -> Vec<String> {
    [
        ("ingest", ingest_p99, args.max_ingest_p99_ms),
        ("query", query_p99, args.max_query_p99_ms),
        ("freshness", freshness_p99, args.max_freshness_p99_ms),
    ]
    .into_iter()
    .filter_map(|(name, p99, max)| {
        p99.filter(|p| *p > max)
            .map(|p| format!("{name} p99 {p:.1} ms > {max:.0} ms"))
    })
    .collect()
}

/// Share of its cores at or above which the generator's own CPU limits the offered rate.
const GENERATOR_CPU_BOUND_SHARE: f64 = 0.9;

/// The soak fell short of `--min-achieved-ratio` of its offered rate while its Exports stayed
/// within the error-ratio and ingest P99 limits.
fn fell_short_with_healthy_exports(
    args: &ScenarioArgs,
    gate: &WindowGateInput,
    ingest_p99: Option<f64>,
) -> bool {
    gate.achieved_mib < gate.offered_mib * args.min_achieved_ratio
        && gate.ingest_error_ratio() <= args.max_ingest_error_ratio
        && ingest_p99.is_some_and(|p| p <= args.max_ingest_p99_ms)
}

/// Whether `workers` are fewer than `offered_mib` needs when each Export of `frame_mib` takes
/// `latency_budget_ms`: the pool hit `MAX_INGEST_WORKERS` before it could size for the rate.
fn workers_short_of_rate(
    workers: usize,
    offered_mib: f64,
    frame_mib: f64,
    latency_budget_ms: f64,
) -> bool {
    let needed = offered_mib * (latency_budget_ms / 1000.0) / frame_mib;
    #[expect(clippy::cast_precision_loss, reason = "worker counts fit in f64")]
    let workers = workers as f64;
    needed.is_finite() && needed > workers
}

/// Why the generator, not the server, limited the soak: it used nearly all the CPU it may use,
/// or its `workers` were too few for the rate (`workers_short`), inside Exports nearly all the
/// time, and the soak fell short of its achieved-rate gate while the Exports themselves were
/// healthy (`short_with_healthy_exports`: error ratio and ingest P99 within their limits). Busy
/// workers with failing or slow Exports are a server result, which the server's gates judge.
fn generator_bound_reason(
    utilization: f64,
    workers: usize,
    workers_short: bool,
    short_with_healthy_exports: bool,
    cpu_cores: Option<f64>,
    available_cores: f64,
) -> Option<String> {
    if workers_short && short_with_healthy_exports && utilization >= GENERATOR_SATURATED_UTILIZATION
    {
        return Some(format!(
            "generator-bound: all {workers} ingest workers were inside Exports {:.0}% of the soak and it fell short of the offered rate with healthy Exports, so the rate is not a valid server result",
            utilization * 100.0
        ));
    }
    cpu_cores
        .filter(|cores| *cores >= available_cores * GENERATOR_CPU_BOUND_SHARE)
        .map(|cores| {
            format!(
                "generator-bound: the generator used {cores:.1} of {available_cores:.1} cores, so the rate is not a valid server result"
            )
        })
}

/// CPU seconds this process has used, from `/proc/self/stat`; `None` off Linux.
fn process_cpu_seconds() -> Option<f64> {
    /// Clock ticks per second of `/proc` times (`USER_HZ`), 100 on Linux.
    const USER_HZ: f64 = 100.0;
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // Fields after the parenthesised command name; utime and stime are fields 14 and 15.
    let rest = stat.rsplit_once(')')?.1;
    let mut fields = rest.split_whitespace().skip(11);
    let utime: f64 = fields.next()?.parse().ok()?;
    let stime: f64 = fields.next()?.parse().ok()?;
    Some((utime + stime) / USER_HZ)
}

fn cross_tenant_breach(leaks: u64) -> Option<String> {
    (leaks > 0).then(|| format!("cross-tenant leaks detected: {leaks}"))
}

fn evaluate_step_sla(
    cfg: &ScenarioConfig,
    step_idx: usize,
    offered: f64,
    dur_sec: f64,
    win: &WindowCounters,
    workers: usize,
) -> RampStepResult {
    let s = win.scalars();
    let gate = win.gate_input(&s, offered, dur_sec);
    let raw_bps = gate.achieved_mib * 1024.0 * 1024.0;
    let units = cfg.args.units.max(1e-6);
    let tb_per_day = (raw_bps * 86_400.0) / 1e12 / units;
    let in_p99 = win.ingest_hist.percentile(0.99);
    let q_p99 = win.query_hist.percentile(0.99);
    let f_p99 = win.freshness_hist.percentile(0.99);

    let mut reasons = load_gate_breaches(&cfg.args, &gate);
    reasons.extend(latency_breaches(&cfg.args, in_p99, q_p99, f_p99));
    reasons.extend(cross_tenant_breach(s.cross_tenant_leaks));
    let utilization = worker_utilization(s.ingest_busy_ms, workers, dur_sec);

    RampStepResult {
        step: step_idx + 1,
        offered_mib_per_sec: round2(offered),
        achieved_mib_per_sec: round2(gate.achieved_mib),
        tb_per_day_per_unit: round4(tb_per_day),
        tb_per_day_total: round4(tb_per_day * units),
        ingest_requests: gate.ingest_requests,
        ingest_errors: s.ingest_err,
        ingest_p99_ms: in_p99,
        ingest_p999_ms: win.ingest_hist.percentile(0.999),
        ingest_stall_seconds: round2(s.ingest_stall_ms / 1000.0),
        ingest_workers: workers,
        ingest_worker_utilization: utilization,
        generator_saturated: utilization >= GENERATOR_SATURATED_UTILIZATION,
        query_requests: s.query_ok + s.query_err,
        query_errors: s.query_err,
        query_offered: s.query_offered,
        query_dropped: s.query_dropped,
        query_p99_ms: q_p99,
        freshness_p99_ms: f_p99,
        freshness_scheduled: gate.freshness_scheduled,
        freshness_coverage: gate.freshness_coverage().map(round4),
        cross_tenant_leaks: s.cross_tenant_leaks,
        passed: reasons.is_empty(),
        breach_reason: reasons.join("; "),
    }
}

/// `--timeseries-path`, or `timeseries.jsonl` beside `--summary-path`; empty when neither is set.
fn timeseries_path(args: &ScenarioArgs) -> PathBuf {
    if let Some(path) = &args.timeseries_path {
        return path.clone();
    }
    if args.summary_path.as_os_str().is_empty() {
        return PathBuf::new();
    }
    args.summary_path
        .parent()
        .map_or_else(PathBuf::new, Path::to_path_buf)
        .join("timeseries.jsonl")
}

/// One row of the time series: the numbers of one minute, or of the part of a minute before a
/// ramp step or soak boundary. Offsets are seconds since the scenario started.
#[derive(Debug, Serialize)]
struct TimeseriesRow {
    start_offset_seconds: f64,
    duration_seconds: f64,
    phase: &'static str,
    offered_mib_per_sec: f64,
    achieved_mib_per_sec: f64,
    ingest_requests: u64,
    ingest_errors: u64,
    ingest_stall_seconds: f64,
    ingest_p99_ms: Option<f64>,
    ingest_workers: usize,
    ingest_worker_utilization: f64,
    query_offered: u64,
    query_dropped: u64,
    query_errors: u64,
    query_p99_ms: Option<f64>,
    freshness_samples: u64,
    freshness_errors: u64,
    freshness_skipped: u64,
    freshness_p99_ms: Option<f64>,
}

/// Appends one JSON line per time series row and flushes it, so a run that dies keeps the rows
/// written before.
struct Timeseries {
    run_start: Instant,
    state: Mutex<TimeseriesState>,
}

struct TimeseriesState {
    out: Option<std::io::BufWriter<std::fs::File>>,
    /// The start of the current row and the planned end of its phase; none between phases.
    row: Option<(Instant, Instant)>,
}

impl Timeseries {
    fn open(path: &Path, run_start: Instant) -> Self {
        let out = if path.as_os_str().is_empty() {
            None
        } else {
            let opened = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map_or(Ok(()), std::fs::create_dir_all)
                .and_then(|()| std::fs::File::create(path));
            match opened {
                Ok(file) => Some(std::io::BufWriter::new(file)),
                Err(err) => {
                    eprintln!("warn: time series disabled: {}: {err}", path.display());
                    None
                }
            }
        };
        Self {
            run_start,
            state: Mutex::new(TimeseriesState { out, row: None }),
        }
    }

    /// Starts a ramp step or soak that should last `planned`: `phase_win` and a new row start
    /// receiving events. Events recorded between phases are dropped.
    fn begin(&self, windows: &ActiveWindows, phase_win: Arc<WindowCounters>, planned: Duration) {
        let mut st = lock_unpoisoned(&self.state);
        windows.swap_both(phase_win, Arc::new(WindowCounters::new()));
        let now = Instant::now();
        st.row = Some((now, now + planned));
    }

    /// Ends the current row once it spans `TIMESERIES_BUCKET`, unless its phase ends within a
    /// second, so that no row is a sliver before a phase boundary.
    fn tick(
        &self,
        windows: &ActiveWindows,
        now: Instant,
        phase: &'static str,
        offered_mib: f64,
        workers: usize,
    ) {
        let mut st = lock_unpoisoned(&self.state);
        let Some((row_start, phase_end)) = st.row else {
            return;
        };
        if now.saturating_duration_since(row_start) < TIMESERIES_BUCKET
            || now + Duration::from_secs(1) >= phase_end
        {
            return;
        }
        let win = windows.swap_minute(Arc::new(WindowCounters::new()));
        st.row = Some((now, phase_end));
        self.write_row(&mut st, &win, row_start, now, phase, offered_mib, workers);
    }

    /// Ends the current ramp step or soak: its window stops receiving events, and the last row
    /// is written. Returns when the phase ended.
    fn end(
        &self,
        windows: &ActiveWindows,
        phase: &'static str,
        offered_mib: f64,
        workers: usize,
    ) -> Instant {
        let mut st = lock_unpoisoned(&self.state);
        let win = windows.swap_both(
            Arc::new(WindowCounters::new()),
            Arc::new(WindowCounters::new()),
        );
        let now = Instant::now();
        if let Some((row_start, _)) = st.row.take() {
            self.write_row(&mut st, &win, row_start, now, phase, offered_mib, workers);
        }
        now
    }

    #[expect(clippy::too_many_arguments, reason = "one row's context")]
    fn write_row(
        &self,
        st: &mut TimeseriesState,
        win: &WindowCounters,
        row_start: Instant,
        row_end: Instant,
        phase: &'static str,
        offered_mib: f64,
        workers: usize,
    ) {
        use std::io::Write;
        let dur_sec = row_end.saturating_duration_since(row_start).as_secs_f64();
        let s = win.scalars();
        if st.out.is_none()
            || (dur_sec < 1.0 && s.is_empty() && win.freshness_hist.snapshot().count == 0)
        {
            return;
        }
        let gate = win.gate_input(&s, offered_mib, dur_sec);
        let row = TimeseriesRow {
            start_offset_seconds: round2(
                row_start
                    .saturating_duration_since(self.run_start)
                    .as_secs_f64(),
            ),
            duration_seconds: round2(dur_sec),
            phase,
            offered_mib_per_sec: round2(offered_mib),
            achieved_mib_per_sec: round2(gate.achieved_mib),
            ingest_requests: gate.ingest_requests,
            ingest_errors: s.ingest_err,
            ingest_stall_seconds: round2(s.ingest_stall_ms / 1000.0),
            ingest_p99_ms: win.ingest_hist.percentile(0.99),
            ingest_workers: workers,
            ingest_worker_utilization: worker_utilization(s.ingest_busy_ms, workers, dur_sec),
            query_offered: s.query_offered,
            query_dropped: s.query_dropped,
            query_errors: s.query_err,
            query_p99_ms: win.query_hist.percentile(0.99),
            freshness_samples: gate.freshness_samples,
            freshness_errors: s.freshness_err,
            freshness_skipped: s.freshness_skipped,
            freshness_p99_ms: win.freshness_hist.percentile(0.99),
        };
        let written = st.out.as_mut().map(|out| {
            serde_json::to_writer(&mut *out, &row)
                .map_err(std::io::Error::other)
                .and_then(|()| out.write_all(b"\n"))
                .and_then(|()| out.flush())
        });
        if let Some(Err(err)) = written {
            eprintln!("warn: time series disabled after a write error: {err}");
            st.out = None;
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum FreshnessPoll {
    Visible,
    NotYet,
    Error,
}

async fn run_freshness_probe(
    logs_client: &mut LogsServiceClient<Channel>,
    sql_client: &reqwest::Client,
    cfg: &ScenarioConfig,
    auth_header: Option<&MetadataValue<tonic::metadata::Ascii>>,
    cancel: &CancelToken,
    seq: u64,
    rows: Option<&RowLedger>,
) -> (f64, bool) {
    let marker = format!("freshness-probe-{}-{seq}", cfg.args.run_id);
    let probe_scope = cfg
        .tenant_pool
        .as_ref()
        .map(|p| p.scope(p.pick(seq, FRESHNESS_TENANT_SALT)));
    let start = Instant::now();
    let now_ns = now_unix_nanos();
    let payload = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![
                    kv_str("service.name", "log-ingest-query-freshness-probe"),
                    kv_str("log.source", "freshness_probe"),
                    kv_str("run_id", &cfg.args.run_id),
                ],
                ..Resource::default()
            }),
            scope_logs: vec![ScopeLogs {
                scope: probe_scope.map(|s| InstrumentationScope {
                    name: s.tenant.to_string(),
                    ..InstrumentationScope::default()
                }),
                log_records: vec![LogRecord {
                    time_unix_nano: now_ns,
                    observed_time_unix_nano: now_ns,
                    severity_text: "INFO".to_string(),
                    severity_number: 9,
                    body: Some(AnyValue {
                        value: Some(any_value::Value::StringValue(marker.clone())),
                    }),
                    ..LogRecord::default()
                }],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    };
    let mut req = tonic::Request::new(payload);
    req.set_timeout(Duration::from_secs(10));
    if let Some(auth) = auth_header {
        req.metadata_mut().insert("authorization", auth.clone());
    }
    let export_start = Instant::now();
    let write_res = if let Some(ledger) = rows {
        let res = logs_client.export(req).await;
        ledger.record(1, &res);
        if cancel.is_cancelled() {
            return (start.elapsed().as_secs_f64() * 1000.0, false);
        }
        res
    } else {
        tokio::select! {
            () = cancel.cancelled() => return (start.elapsed().as_secs_f64() * 1000.0, false),
            r = logs_client.export(req) => r,
        }
    };
    let export_ms = export_start.elapsed().as_secs_f64() * 1000.0;
    let tp = tenant_where_prefix(probe_scope);
    let sql = format!(
        "SELECT count(*) AS n FROM otel_logs WHERE {tp}timestamp >= now() - INTERVAL '5 minutes' AND body = '{}'",
        sql_str_lit(&marker)
    );
    let deadline = start + Duration::from_secs(cfg.args.freshness_timeout_seconds.max(1));
    let mut polls = 0;
    let mut sql_ms = 0.0;
    let (result, finished) = loop {
        let poll_start = Instant::now();
        let left = deadline.saturating_duration_since(poll_start);
        if write_res.is_err() || left.is_zero() {
            break (FreshnessPoll::Error, poll_start);
        }
        polls += 1;
        let count = tokio::select! {
            () = cancel.cancelled() => return (start.elapsed().as_secs_f64() * 1000.0, false),
            r = count_rows_within(sql_client, &cfg.args.http_endpoint, &cfg.read_key, &sql, left) => r,
        };
        let answered = Instant::now();
        sql_ms += (answered - poll_start).as_secs_f64() * 1000.0;
        let result = match count {
            Ok(0) if answered < deadline => FreshnessPoll::NotYet,
            Ok(1..) if answered <= deadline => FreshnessPoll::Visible,
            _ => FreshnessPoll::Error,
        };
        if result != FreshnessPoll::NotYet {
            break (result, answered);
        }
        let wait = Duration::from_millis(150).min(deadline - answered);
        if !cancel.sleep(wait).await {
            return (start.elapsed().as_secs_f64() * 1000.0, false);
        }
    };
    let dur_ms = (finished - start).as_secs_f64() * 1000.0;
    if !cancel.is_cancelled() {
        eprintln!(
            "[freshness] seq={seq} result={result:?} dur_ms={dur_ms:.3} export_ms={export_ms:.3} sql_ms={sql_ms:.3} polls={polls}"
        );
    }
    (dur_ms, result == FreshnessPoll::Visible)
}

/// `count(*)` of `otel_logs` rows that `--verify-rows` compares: rows stamped at or after the
/// earliest timestamp this run writes, less a margin, and matching `--verify-rows-where` when
/// set. Replayed rows are stamped from `now_secs` plus `--ingest-time-shift-hours` back to
/// `--backfill-hours` - 1 hours before that, never before the epoch; freshness and search
/// probes, when they run, carry the current time.
fn row_count_sql(args: &ScenarioArgs, now_secs: i64) -> String {
    const MARGIN_SECS: i64 = 300;
    let backfill_secs = i64::try_from(args.backfill_hours.max(1) - 1)
        .unwrap_or(i64::MAX)
        .saturating_mul(3600);
    let replay_earliest = now_secs
        .saturating_add(args.ingest_time_shift_hours.saturating_mul(3600))
        .saturating_sub(backfill_secs);
    let earliest = if args.freshness_interval_seconds > 0 || search_probes_enabled(args) {
        replay_earliest.min(now_secs)
    } else {
        replay_earliest
    }
    .saturating_sub(MARGIN_SECS)
    .max(0);
    let since = chrono::DateTime::from_timestamp(earliest, 0).map_or_else(
        || "1970-01-01T00:00:00Z".to_string(),
        |t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    );
    let extra = args.verify_rows_where.trim();
    if extra.is_empty() {
        format!("SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '{since}'")
    } else {
        format!(
            "SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '{since}' AND ({extra})"
        )
    }
}

/// Runs a `count(*) AS n` query.
async fn count_table_rows(
    client: &reqwest::Client,
    endpoint: &str,
    read_key: &str,
    sql: &str,
) -> Result<u64> {
    count_rows_within(client, endpoint, read_key, sql, ROW_COUNT_TIMEOUT).await
}

/// Fails unless the full-text index answers every `text_match` query of the mix. When it does not,
/// the call stays in a filter that builds an in-memory index for every batch: the results are the
/// same, but the run would not measure the index.
async fn require_text_match_from_index(
    cfg: &ScenarioConfig,
    ring: &ScenarioCorpusRing,
    client: &reqwest::Client,
) -> Result<()> {
    let tenant = cfg
        .tenant_pool
        .as_ref()
        .map(|p| (p.column.as_str(), p.pick(0, QUERY_TENANT_SALT)));
    let scope = tenant.map(|(column, tenant)| TenantScope { column, tenant });
    let timeout = Duration::from_secs(cfg.args.query_timeout_seconds.max(1));
    let mut checked = 0usize;
    let mut not_from_index = Vec::new();
    for spec in query_mix(&cfg.args) {
        let sql = build_scenario_sql(&spec, 0, ring, scope, &cfg.args.search_table)?;
        if !sql.contains(TEXT_MATCH_CALL) {
            continue;
        }
        let plan = explain_within(
            client,
            &cfg.args.http_endpoint,
            &cfg.read_key,
            &sql,
            timeout,
        )
        .await
        .with_context(|| format!("EXPLAIN of query {} failed: {sql}", spec.name))?;
        checked += 1;
        if !INDEX_MATCH_NODES.iter().any(|node| plan.contains(node)) {
            not_from_index.push(spec.name);
        }
    }
    anyhow::ensure!(
        not_from_index.is_empty(),
        "the full-text index of {} does not answer text_match in {} of {checked} queries ({}): \
         their plans do not read it, and text_match builds an index per batch",
        cfg.args.search_table,
        not_from_index.len(),
        not_from_index.join(", ")
    );
    eprintln!(
        "text_match: the full-text index of {} answers all {checked} queries",
        cfg.args.search_table
    );
    Ok(())
}

const TEXT_MATCH_CALL: &str = "text_match(";

/// The plan nodes that read a full-text index, Tantivy or object-native.
const INDEX_MATCH_NODES: [&str; 2] = ["TextMatchExec", "NativeMatchExec"];

/// The `EXPLAIN` output of `sql`, as the response body text.
async fn explain_within(
    client: &reqwest::Client,
    endpoint: &str,
    read_key: &str,
    sql: &str,
    timeout: Duration,
) -> Result<String> {
    let url = format!("{}/v1/sql", endpoint.trim_end_matches('/'));
    let mut req = client
        .post(url)
        .timeout(timeout)
        .header("Content-Type", "text/plain")
        .header("Cache-Control", "no-cache")
        .body(format!("EXPLAIN {sql}"));
    if !read_key.is_empty() {
        req = req.header("X-API-Key", read_key);
    }
    let resp = req.send().await?;
    let status = resp.status();
    let body = resp.text().await?;
    anyhow::ensure!(status.is_success(), "HTTP {status}: {body}");
    Ok(body)
}

/// Runs a `count(*) AS n` query that must answer within `timeout`.
async fn count_rows_within(
    client: &reqwest::Client,
    endpoint: &str,
    read_key: &str,
    sql: &str,
    timeout: Duration,
) -> Result<u64> {
    let url = format!("{}/v1/sql", endpoint.trim_end_matches('/'));
    let mut req = client
        .post(url)
        .timeout(timeout)
        .header("Content-Type", "text/plain")
        .header("Cache-Control", "no-cache")
        .body(sql.to_string());
    if !read_key.is_empty() {
        req = req.header("X-API-Key", read_key);
    }
    let resp = req.send().await?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("HTTP {status}: {body}");
    }
    let rows = resp
        .json::<Vec<serde_json::Map<String, serde_json::Value>>>()
        .await?;
    let [row] = rows.as_slice() else {
        anyhow::bail!("count(*) returned {} rows, expected one", rows.len());
    };
    row.get("n")
        .and_then(serde_json::Value::as_u64)
        .context("count(*) returned an invalid count")
}

/// Counts `otel_logs` after the run until it holds `before` plus every acknowledged row or
/// `wait` passes, since acknowledged rows can take a moment to become queryable.
async fn final_row_check(
    client: &reqwest::Client,
    endpoint: &str,
    read_key: &str,
    sql: &str,
    before: u64,
    ledger: &RowLedger,
    wait: Duration,
) -> RowCheck {
    let acked_rows = ledger.acked.load(Ordering::Relaxed);
    let expected = before.saturating_add(acked_rows);
    let deadline = Instant::now() + wait;
    let mut after = None;
    let mut count_error = String::new();
    loop {
        match count_table_rows(client, endpoint, read_key, sql).await {
            Ok(n) => {
                after = Some(n);
                count_error.clear();
                if n >= expected {
                    break;
                }
            }
            Err(err) => count_error = format!("{err:#}"),
        }
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        tokio::time::sleep(ROW_CHECK_POLL.min(deadline - now)).await;
    }
    let mut check = RowCheck {
        table_rows_before: before,
        table_rows_after: after,
        acked_rows,
        unconfirmed_rows: ledger.unconfirmed.load(Ordering::Relaxed),
        exact: after == Some(expected),
        extra_rows: None,
        count_error,
        count_sql: sql.to_string(),
    };
    check.extra_rows = check
        .rows_added()
        .map(|added| added - i128::from(acked_rows));
    check
}

/// What one search probe saw on one endpoint: milliseconds from the probe's acknowledgement
/// until the row was visible to SQL and until `text_search` found it, `None` when it was not by
/// `--search-probe-timeout-seconds`, and the polls of each that failed or timed out.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct SearchProbeOutcome {
    sql_ms: Option<f64>,
    search_ms: Option<f64>,
    sql_errors: u64,
    search_errors: u64,
}

/// One search probe: its number in the run, the token its row carries, and for a soak probe
/// the end of the soak, which its timeout must end by.
struct SearchProbeRow {
    seq: u64,
    token: String,
    end_by: Option<Instant>,
}

impl SearchProbeRow {
    fn new(run_salt: u64, seq: u64, end_by: Option<Instant>) -> Self {
        Self {
            seq,
            token: search_probe_token(run_salt, seq),
            end_by,
        }
    }
}

/// How a search probe ended.
#[derive(Debug, Clone, PartialEq)]
enum SearchProbeResult {
    /// What each `--search-http-endpoint` saw.
    Measured(Vec<SearchProbeOutcome>),
    /// The write failed or the server rejected the row.
    WriteFailed,
    /// The write was acknowledged too late for the timeout to end inside the soak, so nothing
    /// was polled.
    NotStarted,
    /// SIGTERM/SIGINT stopped the run.
    Cancelled,
}

/// A probe row's search token: lowercase letters only, so the tokenizer keeps it whole, and
/// unique to the run (`run_salt`) and the probe (`seq`), so rows of earlier runs never match.
fn search_probe_token(run_salt: u64, seq: u64) -> String {
    let mut h = Sha256::new();
    h.update(run_salt.to_le_bytes());
    h.update(seq.to_le_bytes());
    let digest = h.finalize();
    let mut token = String::with_capacity(22);
    token.push_str("zq");
    for b in &digest[..10] {
        token.push(char::from(b'a' + (b >> 4)));
        token.push(char::from(b'a' + (b & 0x0f)));
    }
    token
}

/// The two queries a search probe polls with: the row by its `body` through SQL, and through
/// `text_search` for its token. Both keep the probe's tenant predicate; the SQL reads only the
/// seconds around the probe's timestamp.
fn search_probe_sql(
    table: &str,
    token: &str,
    body: &str,
    probe_secs: i64,
    scope: Option<TenantScope<'_>>,
) -> (String, String) {
    let tp = tenant_where_prefix(scope);
    let since = chrono::DateTime::from_timestamp(probe_secs.saturating_sub(5), 0).map_or_else(
        || "1970-01-01T00:00:00Z".to_string(),
        |t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    );
    let body = sql_str_lit(body);
    (
        format!(
            "SELECT count(*) AS n FROM {table} WHERE {tp}timestamp >= TIMESTAMP '{since}' AND body = '{body}'"
        ),
        format!(
            "SELECT count(*) AS n FROM text_search({table}, '{token}', limit => 10) WHERE {tp}body = '{body}'"
        ),
    )
}

/// Writes one row whose `body` carries a unique token, then polls every
/// `--search-http-endpoint` until SQL sees the row and `text_search` finds it, or until
/// `--search-probe-timeout-seconds` after the acknowledgement. Returns `None` when the write
/// failed or the run stopped first.
async fn run_search_probe(
    logs_client: &mut LogsServiceClient<Channel>,
    sql_client: &reqwest::Client,
    cfg: &ScenarioConfig,
    auth_header: Option<&MetadataValue<tonic::metadata::Ascii>>,
    cancel: &CancelToken,
    probe: &SearchProbeRow,
    rows: Option<&RowLedger>,
) -> SearchProbeResult {
    let token = probe.token.as_str();
    let body = format!("search-probe {token}");
    let probe_scope = cfg
        .tenant_pool
        .as_ref()
        .map(|p| p.scope(p.pick(probe.seq, SEARCH_PROBE_TENANT_SALT)));
    let now_ns = now_unix_nanos();
    let payload = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![
                    kv_str("service.name", "log-ingest-query-search-probe"),
                    kv_str("log.source", "search_probe"),
                    kv_str("run_id", &cfg.args.run_id),
                ],
                ..Resource::default()
            }),
            scope_logs: vec![ScopeLogs {
                scope: probe_scope.map(|s| InstrumentationScope {
                    name: s.tenant.to_string(),
                    ..InstrumentationScope::default()
                }),
                log_records: vec![LogRecord {
                    time_unix_nano: now_ns,
                    observed_time_unix_nano: now_ns,
                    severity_text: "INFO".to_string(),
                    severity_number: 9,
                    body: Some(AnyValue {
                        value: Some(any_value::Value::StringValue(body.clone())),
                    }),
                    ..LogRecord::default()
                }],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    };
    let mut req = tonic::Request::new(payload);
    req.set_timeout(SEARCH_PROBE_WRITE_TIMEOUT);
    if let Some(auth) = auth_header {
        req.metadata_mut().insert("authorization", auth.clone());
    }
    // The ledger must see every Export that reaches the server, so with `--verify-rows` the
    // Export finishes even when the run stops.
    let write_res = if let Some(ledger) = rows {
        let res = logs_client.export(req).await;
        ledger.record(1, &res);
        res
    } else {
        tokio::select! {
            () = cancel.cancelled() => return SearchProbeResult::Cancelled,
            r = logs_client.export(req) => r,
        }
    };
    let rejected = write_res.as_ref().is_ok_and(|resp| {
        resp.get_ref()
            .partial_success
            .as_ref()
            .is_some_and(|p| p.rejected_log_records > 0)
    });
    if cancel.is_cancelled() {
        return SearchProbeResult::Cancelled;
    }
    if write_res.is_err() || rejected {
        return SearchProbeResult::WriteFailed;
    }
    let acked = Instant::now();
    let timeout = Duration::from_secs(cfg.args.search_probe_timeout_seconds.max(1));
    if probe.end_by.is_some_and(|end| acked + timeout > end) {
        return SearchProbeResult::NotStarted;
    }

    #[expect(
        clippy::cast_possible_wrap,
        reason = "seconds since the epoch fit in i64"
    )]
    let probe_secs = (now_ns / 1_000_000_000) as i64;
    let (sql, search) = search_probe_sql(
        &cfg.args.search_table,
        token,
        &body,
        probe_secs,
        probe_scope,
    );
    let deadline = acked + timeout;
    let polls = search_endpoints(&cfg.args).into_iter().map(|endpoint| {
        let (sql, search) = (&sql, &search);
        async move {
            // Independent, so a slow answer to one never keeps the other from asking.
            let poll = |query| {
                poll_until_found(
                    sql_client,
                    &endpoint,
                    &cfg.read_key,
                    query,
                    acked,
                    deadline,
                    cancel,
                )
            };
            let ((sql_ms, sql_errors), (search_ms, search_errors)) =
                tokio::join!(poll(sql), poll(search));
            SearchProbeOutcome {
                sql_ms,
                search_ms,
                sql_errors,
                search_errors,
            }
        }
    });
    let outcomes = futures::future::join_all(polls).await;
    if cancel.is_cancelled() {
        SearchProbeResult::Cancelled
    } else {
        SearchProbeResult::Measured(outcomes)
    }
}

/// Asks `endpoint` with the `count(*) AS n` query `sql` until it counts a row or `deadline`
/// passes: every 250 ms at first, growing to every second. Returns the milliseconds from
/// `acked` until it counted one, `None` when it did not by the deadline, and the queries that
/// failed or timed out. An answer after the deadline is a miss, however it reads.
async fn poll_until_found(
    client: &reqwest::Client,
    endpoint: &str,
    read_key: &str,
    sql: &str,
    acked: Instant,
    deadline: Instant,
    cancel: &CancelToken,
) -> (Option<f64>, u64) {
    let mut errors = 0;
    let mut wait = SEARCH_PROBE_POLL;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return (None, errors);
        }
        let res = count_rows_within(
            client,
            endpoint,
            read_key,
            sql,
            SEARCH_PROBE_QUERY_TIMEOUT.min(left),
        )
        .await;
        let answered = Instant::now();
        match res {
            Ok(n) if n >= 1 && answered <= deadline => {
                return (Some((answered - acked).as_secs_f64() * 1000.0), errors);
            }
            // A request the deadline cut short counts too, so an endpoint that does not answer
            // shows as errors, not only as misses.
            Err(_) => errors += 1,
            Ok(_) => {}
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() || !cancel.sleep(wait.min(left)).await {
            return (None, errors);
        }
        wait = (wait * 3 / 2).min(SEARCH_PROBE_POLL_MAX);
    }
}

/// Whether the run writes search probes, whose rows carry the current time.
fn search_probes_enabled(args: &ScenarioArgs) -> bool {
    !args.search_table.is_empty() && args.search_probe_interval_seconds > 0
}

/// The endpoints search probes poll: `--search-http-endpoint`, or `--http-endpoint` alone.
fn search_endpoints(args: &ScenarioArgs) -> Vec<String> {
    let endpoints: Vec<String> = args
        .search_http_endpoint
        .iter()
        .map(|ep| ep.trim())
        .filter(|ep| !ep.is_empty())
        .map(str::to_string)
        .collect();
    if endpoints.is_empty() {
        vec![args.http_endpoint.clone()]
    } else {
        endpoints
    }
}

/// Checks `--search-table` before the run: a table name made of letters, digits, `_` and `.`,
/// since it goes into SQL as written.
fn validate_search_table(table: &str) -> Result<()> {
    let valid = table.is_empty()
        || (table
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && table
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.'));
    anyhow::ensure!(
        valid,
        "--search-table '{table}' is not a table name: use letters, digits, '_' and '.', starting with a letter or '_'"
    );
    Ok(())
}

async fn load_scenario_corpus(cfg: &ScenarioConfig) -> Result<ScenarioCorpusRing> {
    let max_bytes = cfg.args.ring_mib.max(1).saturating_mul(1024 * 1024);

    if !cfg.args.corpus_dir.is_empty() {
        let dir = PathBuf::from(&cfg.args.corpus_dir);
        let ring = load_corpus_from_dir(&dir, max_bytes)?;
        if ring.frames.is_empty() {
            anyhow::bail!(
                "Corpus directory '{}' yielded zero OTLP frames",
                dir.display()
            );
        }
        return Ok(ring);
    }

    if !cfg.args.corpus_s3_bucket.is_empty() {
        let ring = load_corpus_from_s3(cfg, max_bytes).await?;
        if ring.frames.is_empty() {
            anyhow::bail!(
                "S3 corpus s3://{}/{} yielded zero OTLP frames",
                cfg.args.corpus_s3_bucket,
                cfg.args.corpus_s3_prefix
            );
        }
        return Ok(ring);
    }

    if cfg.args.synthetic_fallback {
        return Ok(build_synthetic_ring());
    }

    anyhow::bail!(
        "No real log corpus configured (set --corpus-s3-bucket or --corpus-dir); refusing to fall back to synthetic logs"
    );
}

fn load_corpus_from_dir(dir: &Path, max_raw_bytes: u64) -> Result<ScenarioCorpusRing> {
    let manifest_path = dir.join("manifest").join("chunks.jsonl");
    let entries = if manifest_path.exists() {
        let raw = std::fs::read(&manifest_path)
            .with_context(|| format!("Failed to read {}", manifest_path.display()))?;
        parse_chunks_jsonl(&raw)?
    } else {
        let chunks_root = dir.join("chunks");
        let mut out = Vec::new();
        collect_zst_entries(dir, &chunks_root, &mut out)?;
        out.sort_by(|a, b| a.path.cmp(&b.path));
        out
    };
    load_chunks_sync(&entries, max_raw_bytes, |rel| {
        let p = dir.join(rel);
        std::fs::read(&p).with_context(|| format!("Failed to read {}", p.display()))
    })
}

fn collect_zst_entries(root: &Path, dir: &Path, out: &mut Vec<ChunkEntry>) -> Result<()> {
    for entry in std::fs::read_dir(dir)
        .with_context(|| format!("Failed to scan corpus directory {}", dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        let meta = std::fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_zst_entries(root, &path, out)?;
        } else if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.ends_with(".otlp.zst"))
        {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let source = infer_source_from_path(&rel);
            out.push(ChunkEntry {
                path: rel,
                source,
                dt: String::new(),
                sha256: String::new(),
                frames: 0,
                rows: 0,
                raw_bytes: 0,
                zst_bytes: 0,
                created_at: String::new(),
            });
        }
    }
    Ok(())
}

async fn load_corpus_from_s3(
    cfg: &ScenarioConfig,
    max_raw_bytes: u64,
) -> Result<ScenarioCorpusRing> {
    let region = if cfg.args.corpus_s3_region.is_empty() {
        "us-east-1"
    } else {
        cfg.args.corpus_s3_region.as_str()
    };
    let mut builder = AmazonS3Builder::from_env()
        .with_bucket_name(&cfg.args.corpus_s3_bucket)
        .with_region(region);
    if !cfg.args.corpus_s3_endpoint.is_empty() {
        let ep = &cfg.args.corpus_s3_endpoint;
        builder = builder
            .with_endpoint(ep)
            .with_virtual_hosted_style_request(false);
        if ep.starts_with("http://") {
            builder = builder.with_allow_http(true);
        }
    }
    if !cfg.corpus_s3_access_key.is_empty() {
        builder = builder.with_access_key_id(&cfg.corpus_s3_access_key);
    }
    if !cfg.corpus_s3_secret_key.is_empty() {
        builder = builder.with_secret_access_key(&cfg.corpus_s3_secret_key);
    }
    let store: Arc<dyn ObjectStore> = Arc::new(builder.build().with_context(|| {
        format!(
            "Failed to build S3 store for corpus bucket '{}'",
            cfg.args.corpus_s3_bucket
        )
    })?);

    let prefix = cfg.args.corpus_s3_prefix.trim_matches('/');
    let join_key = |rel: &str| -> ObjectPath {
        if prefix.is_empty() {
            ObjectPath::from(rel)
        } else {
            ObjectPath::from(format!("{prefix}/{rel}"))
        }
    };

    let manifest_key = join_key("manifest/chunks.jsonl");
    let entries = match store.get(&manifest_key).await {
        Ok(obj) => {
            let bytes = obj.bytes().await?;
            parse_chunks_jsonl(&bytes)?
        }
        Err(manifest_err) => {
            let list_prefix = join_key("chunks/");
            let metas: Vec<_> = store
                .list(Some(&list_prefix))
                .try_collect()
                .await
                .with_context(|| {
                    format!(
                        "Failed to list s3://{}/{list_prefix} (manifest read failed: {manifest_err})",
                        cfg.args.corpus_s3_bucket
                    )
                })?;
            let mut out = Vec::new();
            for item in metas {
                let key = item.location.as_ref();
                if !key.ends_with(".otlp.zst") {
                    continue;
                }
                let rel = if prefix.is_empty() {
                    key.to_string()
                } else {
                    key.strip_prefix(&format!("{prefix}/"))
                        .unwrap_or(key)
                        .to_string()
                };
                let source = infer_source_from_path(&rel);
                out.push(ChunkEntry {
                    path: rel,
                    source,
                    dt: String::new(),
                    sha256: String::new(),
                    frames: 0,
                    rows: 0,
                    raw_bytes: 0,
                    zst_bytes: 0,
                    created_at: String::new(),
                });
            }
            out.sort_by(|a, b| a.path.cmp(&b.path));
            out
        }
    };

    if entries.is_empty() {
        anyhow::bail!("Corpus manifest contains zero chunks");
    }

    let ordered = interleave_by_source(&entries);
    let mut ring = ScenarioCorpusRing {
        frames: Vec::new(),
        total_rows: 0,
        total_raw_bytes: 0,
        chunks_loaded: 0,
        source_summary: BTreeMap::new(),
        services: Vec::new(),
        high_terms: Vec::new(),
        low_terms: Vec::new(),
        phrases: Vec::new(),
        long_phrases: Vec::new(),
        synthetic: false,
    };
    let mut vocab = VocabularyCounts::default();

    for entry in ordered {
        if ring.total_raw_bytes >= max_raw_bytes && !ring.frames.is_empty() {
            break;
        }
        validate_rel_path(&entry.path)?;
        let key = join_key(&entry.path);
        let compressed = store
            .get(&key)
            .await
            .with_context(|| format!("Failed to fetch s3://{}/{key}", cfg.args.corpus_s3_bucket))?
            .bytes()
            .await?;
        append_compressed_chunk(&entry, &compressed, max_raw_bytes, &mut ring, &mut vocab)?;
    }

    vocab.finalize_into(&mut ring);
    Ok(ring)
}

fn load_chunks_sync<F>(
    entries: &[ChunkEntry],
    max_raw_bytes: u64,
    mut fetch: F,
) -> Result<ScenarioCorpusRing>
where
    F: FnMut(&str) -> Result<Vec<u8>>,
{
    if entries.is_empty() {
        anyhow::bail!("Corpus manifest contains zero chunks");
    }
    let ordered = interleave_by_source(entries);
    let mut ring = ScenarioCorpusRing {
        frames: Vec::new(),
        total_rows: 0,
        total_raw_bytes: 0,
        chunks_loaded: 0,
        source_summary: BTreeMap::new(),
        services: Vec::new(),
        high_terms: Vec::new(),
        low_terms: Vec::new(),
        phrases: Vec::new(),
        long_phrases: Vec::new(),
        synthetic: false,
    };
    let mut vocab = VocabularyCounts::default();

    for entry in ordered {
        if ring.total_raw_bytes >= max_raw_bytes && !ring.frames.is_empty() {
            break;
        }
        validate_rel_path(&entry.path)?;
        let compressed = fetch(&entry.path)?;
        append_compressed_chunk(&entry, &compressed, max_raw_bytes, &mut ring, &mut vocab)?;
    }

    vocab.finalize_into(&mut ring);
    Ok(ring)
}

fn append_compressed_chunk(
    entry: &ChunkEntry,
    compressed: &[u8],
    max_raw_bytes: u64,
    ring: &mut ScenarioCorpusRing,
    vocab: &mut VocabularyCounts,
) -> Result<()> {
    if !entry.sha256.is_empty() {
        let mut h = Sha256::new();
        h.update(compressed);
        let got = hex::encode(h.finalize());
        if !got.eq_ignore_ascii_case(&entry.sha256) {
            anyhow::bail!(
                "SHA-256 mismatch on {}: got {got} want {}",
                entry.path,
                entry.sha256
            );
        }
    }
    let uncompressed = zstd::stream::decode_all(compressed)
        .with_context(|| format!("zstd decompress failed for {}", entry.path))?;
    let frames = decode_frames(&uncompressed)
        .with_context(|| format!("decode frames failed for {}", entry.path))?;
    for f in frames {
        vocab.observe(&f.template);
        ring.total_rows += f.rows;
        ring.total_raw_bytes += f.raw_bytes;
        ring.frames.push(f);
        if ring.total_raw_bytes >= max_raw_bytes {
            break;
        }
    }
    ring.chunks_loaded += 1;
    let src = if entry.source.is_empty() {
        "unknown".to_string()
    } else {
        entry.source.clone()
    };
    *ring.source_summary.entry(src).or_insert(0) += 1;
    Ok(())
}

fn parse_chunks_jsonl(raw: &[u8]) -> Result<Vec<ChunkEntry>> {
    let text = std::str::from_utf8(raw).context("chunks.jsonl is not valid UTF-8")?;
    let mut entries = Vec::new();
    let mut seen = HashSet::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let entry: ChunkEntry =
            serde_json::from_str(trimmed).context("Failed to decode chunks.jsonl entry")?;
        validate_rel_path(&entry.path)?;
        if seen.insert(entry.path.clone()) {
            entries.push(entry);
        }
    }
    Ok(entries)
}

fn validate_rel_path(p: &str) -> Result<()> {
    if p.is_empty() || p.starts_with('/') || p.contains('\\') {
        anyhow::bail!("Invalid corpus relative path '{p}'");
    }
    for comp in Path::new(p).components() {
        match comp {
            Component::Normal(_) => {}
            _ => anyhow::bail!("Unsafe corpus relative path '{p}'"),
        }
    }
    Ok(())
}

fn infer_source_from_path(p: &str) -> String {
    for seg in p.split('/') {
        if let Some(src) = seg.strip_prefix("source=")
            && !src.is_empty()
        {
            return src.to_string();
        }
    }
    "unknown".to_string()
}

fn interleave_by_source(entries: &[ChunkEntry]) -> Vec<ChunkEntry> {
    let mut by_source: BTreeMap<String, Vec<ChunkEntry>> = BTreeMap::new();
    for e in entries {
        let src = if e.source.is_empty() {
            "unknown".to_string()
        } else {
            e.source.clone()
        };
        by_source.entry(src).or_default().push(e.clone());
    }
    let mut out = Vec::with_capacity(entries.len());
    let mut idx = 0usize;
    while out.len() < entries.len() {
        let mut progressed = false;
        for list in by_source.values() {
            if let Some(item) = list.get(idx) {
                out.push(item.clone());
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
        idx += 1;
    }
    out
}

fn decode_frames(buf: &[u8]) -> Result<Vec<ReplayFrame>> {
    let mut frames = Vec::new();
    let mut off = 0usize;
    while off < buf.len() {
        if off + 4 > buf.len() {
            anyhow::bail!("Truncated frame length at offset {off}");
        }
        let len = u32::from_le_bytes(
            buf[off..off + 4]
                .try_into()
                .context("frame length header")?,
        ) as usize;
        off += 4;
        if len == 0 || off + len > buf.len() {
            anyhow::bail!(
                "Invalid frame length {len} at offset {} (buf {})",
                off - 4,
                buf.len()
            );
        }
        let req = ExportLogsServiceRequest::decode(&buf[off..off + len])
            .context("Failed to decode ExportLogsServiceRequest")?;
        off += len;
        let (rows, raw_bytes) = measure_request(&req);
        if rows > 0 {
            frames.push(ReplayFrame {
                template: req,
                rows,
                raw_bytes,
            });
        }
    }
    Ok(frames)
}

fn measure_request(req: &ExportLogsServiceRequest) -> (u64, u64) {
    let mut rows = 0u64;
    let mut raw_bytes = 0u64;
    for rl in &req.resource_logs {
        let mut res_bytes = 0u64;
        if let Some(ref res) = rl.resource {
            for kv in &res.attributes {
                res_bytes += (kv.key.len() + any_value_len(kv.value.as_ref()) + 4) as u64;
            }
        }
        for sl in &rl.scope_logs {
            for lr in &sl.log_records {
                rows += 1;
                let mut b = (any_value_len(lr.body.as_ref()) + lr.severity_text.len() + 32) as u64;
                for kv in &lr.attributes {
                    b += (kv.key.len() + any_value_len(kv.value.as_ref()) + 4) as u64;
                }
                if res_bytes > 0 {
                    b += res_bytes.min(256);
                }
                raw_bytes += b;
            }
        }
    }
    (rows, raw_bytes)
}

fn any_value_len(val: Option<&AnyValue>) -> usize {
    let Some(v) = val else {
        return 0;
    };
    match v.value.as_ref() {
        Some(any_value::Value::StringValue(s)) => s.len(),
        Some(_) => v.encoded_len(),
        None => 0,
    }
}

/// Services, search terms and phrases counted over a sample of the corpus's records.
#[derive(Default)]
struct VocabularyCounts {
    services: HashMap<String, u64>,
    terms: HashMap<String, u64>,
    phrases: HashMap<String, u64>,
    long_phrases: HashMap<String, u64>,
}

impl VocabularyCounts {
    fn observe(&mut self, req: &ExportLogsServiceRequest) {
        const SAMPLE_BUDGET: usize = 32;
        for rl in &req.resource_logs {
            let svc = rl
                .resource
                .as_ref()
                .and_then(|r| {
                    r.attributes.iter().find_map(|kv| {
                        if kv.key == "service.name" {
                            match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                                Some(any_value::Value::StringValue(s)) => Some(s.as_str()),
                                _ => None,
                            }
                        } else {
                            None
                        }
                    })
                })
                .unwrap_or("");
            for sl in &rl.scope_logs {
                if !svc.is_empty() && !sl.log_records.is_empty() {
                    *self.services.entry(svc.to_string()).or_insert(0) +=
                        sl.log_records.len() as u64;
                }
                for lr in sl.log_records.iter().take(SAMPLE_BUDGET) {
                    if let Some(any_value::Value::StringValue(body)) =
                        lr.body.as_ref().and_then(|b| b.value.as_ref())
                    {
                        for tok in extract_safe_tokens(body) {
                            *self.terms.entry(tok).or_insert(0) += 1;
                        }
                        let words = phrase_words(body);
                        for (len, counts) in [(2, &mut self.phrases), (4, &mut self.long_phrases)] {
                            for run in words.windows(len).filter(|w| w.iter().all(Option::is_some))
                            {
                                let phrase = run
                                    .iter()
                                    .flatten()
                                    .map(String::as_str)
                                    .collect::<Vec<_>>()
                                    .join(" ");
                                *counts.entry(phrase).or_insert(0) += 1;
                            }
                        }
                    }
                }
            }
        }
    }
}

fn extract_safe_tokens(body: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let flush = |cur: &mut String, out: &mut Vec<String>| {
        if (5..=24).contains(&cur.len()) {
            let lower = cur.to_ascii_lowercase();
            if is_good_search_token(&lower) {
                out.push(lower);
            }
        }
        cur.clear();
    };
    for &b in body.as_bytes() {
        if out.len() >= 6 {
            break;
        }
        if b.is_ascii_alphabetic() {
            cur.push(char::from(b));
        } else {
            flush(&mut cur, &mut out);
        }
    }
    if out.len() < 6 {
        flush(&mut cur, &mut out);
    }
    out
}

fn is_good_search_token(s: &str) -> bool {
    !matches!(
        s,
        "https"
            | "false"
            | "true"
            | "const"
            | "return"
            | "string"
            | "value"
            | "index"
            | "total"
            | "level"
    )
}

impl VocabularyCounts {
    fn finalize_into(self, ring: &mut ScenarioCorpusRing) {
        let mut svcs: Vec<(&String, u64)> = self
            .services
            .iter()
            .filter(|(k, _)| !k.is_empty() && !k.contains(['\'', '"', '\\', ';', '%']))
            .map(|(k, &v)| (k, v))
            .collect();
        svcs.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        let mut services: Vec<String> = svcs.into_iter().take(16).map(|(k, _)| k.clone()).collect();
        if services.is_empty() {
            services.push("spiced".to_string());
        }

        let mut terms: Vec<(&String, u64)> = self.terms.iter().map(|(k, &v)| (k, v)).collect();
        terms.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        let mut high_terms: Vec<String> =
            terms.iter().take(12).map(|(k, _)| (*k).clone()).collect();
        let mut low_terms = Vec::new();
        if terms.len() > 20 {
            for (k, _) in terms.iter().skip(terms.len() / 2).take(12) {
                low_terms.push((*k).clone());
            }
        }
        if high_terms.is_empty() {
            high_terms = ["runtime", "query", "dataset", "refresh"]
                .into_iter()
                .map(String::from)
                .collect();
        }
        if low_terms.is_empty() {
            low_terms = ["timeout", "error", "failed", "evicted"]
                .into_iter()
                .map(String::from)
                .collect();
        }
        let phrases = most_common(&self.phrases, 12)
            .unwrap_or_else(|| vec![format!("{} {}", high_terms[0], low_terms[0])]);
        let long_phrases = most_common(&self.long_phrases, 12).unwrap_or_else(|| phrases.clone());
        ring.services = services;
        ring.high_terms = high_terms;
        ring.low_terms = low_terms;
        ring.phrases = phrases;
        ring.long_phrases = long_phrases;
    }
}

/// The `n` most frequent keys, most frequent first, or `None` when there are none.
fn most_common(counts: &HashMap<String, u64>, n: usize) -> Option<Vec<String>> {
    let mut sorted: Vec<(&String, u64)> = counts.iter().map(|(k, &v)| (k, v)).collect();
    sorted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    let top: Vec<String> = sorted.into_iter().take(n).map(|(k, _)| k.clone()).collect();
    (!top.is_empty()).then_some(top)
}

/// The leading words of `body` split as a full-text tokenizer would, lowercased. A word a phrase
/// may not contain is `None`: one with digits, outside 3..=24 letters, or an English stop word,
/// which an index may drop.
fn phrase_words(body: &str) -> Vec<Option<String>> {
    const MAX_WORDS: usize = 64;
    body.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty())
        .take(MAX_WORDS)
        .map(|w| {
            let w = w.to_ascii_lowercase();
            let usable = (3..=24).contains(&w.len())
                && w.bytes().all(|b| b.is_ascii_alphabetic())
                && !ENGLISH_STOP_WORDS.contains(&w.as_str());
            usable.then_some(w)
        })
        .collect()
}

/// Lucene's English stop words.
const ENGLISH_STOP_WORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it",
    "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "there", "these",
    "they", "this", "to", "was", "will", "with",
];

fn clone_for_replay(
    frame: &ReplayFrame,
    run_id: &str,
    base_ns: u64,
    tenant: Option<&str>,
) -> ExportLogsServiceRequest {
    let mut cloned = frame.template.clone();
    let mut idx = 0u64;
    for rl in &mut cloned.resource_logs {
        let res = rl.resource.get_or_insert_with(Resource::default);
        upsert_attr(&mut res.attributes, "log.source", "cloud_replay");
        upsert_attr(&mut res.attributes, "run_id", run_id);
        for sl in &mut rl.scope_logs {
            if let Some(t) = tenant {
                sl.scope
                    .get_or_insert_with(InstrumentationScope::default)
                    .name = t.to_string();
            }
            for lr in &mut sl.log_records {
                let ts = base_ns.saturating_add(idx);
                idx += 1;
                lr.time_unix_nano = ts;
                lr.observed_time_unix_nano = ts;
            }
        }
    }
    cloned
}

fn upsert_attr(attrs: &mut Vec<KeyValue>, key: &str, val: &str) {
    for kv in attrs.iter_mut() {
        if kv.key == key {
            kv.value = Some(AnyValue {
                value: Some(any_value::Value::StringValue(val.to_string())),
            });
            return;
        }
    }
    attrs.push(kv_str(key, val));
}

fn build_synthetic_ring() -> ScenarioCorpusRing {
    let services = [
        "spiced/runtime",
        "gha/ci-runner",
        "k8s/ingress",
        "spice/query",
    ];
    let severities = [("INFO", 9), ("INFO", 9), ("WARN", 13), ("ERROR", 17)];
    let mut frames = Vec::with_capacity(8);
    let mut total_rows = 0u64;
    let mut total_raw = 0u64;
    for f in 0..8usize {
        let mut rls = Vec::with_capacity(services.len());
        for (s_idx, svc) in services.iter().enumerate() {
            let mut recs = Vec::with_capacity(125);
            for i in 0..125usize {
                let (sev_text, sev_num) = severities[(i + f + s_idx) % severities.len()];
                let body = format!(
                    "synthetic fallback log frame={f} seq={i} service={svc} dataset refresh query timeout={} status=ok",
                    i % 17 == 0
                );
                recs.push(LogRecord {
                    severity_text: sev_text.to_string(),
                    severity_number: sev_num,
                    body: Some(AnyValue {
                        value: Some(any_value::Value::StringValue(body)),
                    }),
                    ..LogRecord::default()
                });
            }
            rls.push(ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", svc)],
                    ..Resource::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records: recs,
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            });
        }
        let req = ExportLogsServiceRequest { resource_logs: rls };
        let (rows, raw) = measure_request(&req);
        frames.push(ReplayFrame {
            template: req,
            rows,
            raw_bytes: raw,
        });
        total_rows += rows;
        total_raw += raw;
    }
    let mut source_summary = BTreeMap::new();
    source_summary.insert("synthetic_fallback".to_string(), 1);
    ScenarioCorpusRing {
        frames,
        total_rows,
        total_raw_bytes: total_raw,
        chunks_loaded: 1,
        source_summary,
        services: services.into_iter().map(String::from).collect(),
        high_terms: ["dataset", "refresh", "query", "status"]
            .into_iter()
            .map(String::from)
            .collect(),
        low_terms: ["timeout", "error", "failed"]
            .into_iter()
            .map(String::from)
            .collect(),
        phrases: vec!["refresh dataset".to_string()],
        long_phrases: vec!["failed refresh dataset query".to_string()],
        synthetic: true,
    }
}

fn parse_ramp_steps(raw: &str) -> Result<Vec<f64>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let v: f64 = p
            .parse()
            .with_context(|| format!("Invalid ramp step MiB/s '{p}'"))?;
        if !v.is_finite() || v <= 0.0 {
            anyhow::bail!("Invalid ramp step MiB/s '{p}'");
        }
        out.push(v);
    }
    if out.is_empty() {
        anyhow::bail!("At least one ramp step is required");
    }
    Ok(out)
}

fn normalize_grpc_endpoint(ep: &str) -> String {
    let trimmed = ep.trim();
    if trimmed.contains("://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

fn pick(list: &[String], seq: u64) -> &str {
    if list.is_empty() {
        return "error";
    }
    #[expect(clippy::cast_possible_truncation, reason = "modulo fits in usize")]
    let idx = (seq % list.len() as u64) as usize;
    &list[idx]
}

fn sql_str_lit(s: &str) -> String {
    s.replace('\'', "''")
}

fn sql_like_lit(s: &str) -> String {
    sql_str_lit(
        &s.replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_"),
    )
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn round4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

/// The OTLP resource attributes every metric of a run carries.
fn resource_attributes(args: &ScenarioArgs) -> BTreeMap<String, String> {
    let mut res_attrs = BTreeMap::new();
    res_attrs.insert("test_scenario".to_string(), args.test_scenario.clone());
    res_attrs.insert("scenario".to_string(), args.test_scenario.clone());
    res_attrs.insert("service.name".to_string(), "otlp-logs-bench".to_string());
    res_attrs.insert("config".to_string(), args.config.clone());
    res_attrs.insert("run_id".to_string(), args.run_id.clone());
    res_attrs.insert("profile".to_string(), args.profile.clone());
    res_attrs.insert("github_run_id".to_string(), args.github_run_id.clone());
    res_attrs.insert(
        "github_run_attempt".to_string(),
        args.github_run_attempt.clone(),
    );
    res_attrs.insert("github_ref".to_string(), args.github_ref.clone());
    res_attrs.insert("git_sha".to_string(), args.git_sha.clone());
    res_attrs.insert("version".to_string(), args.version.clone());
    res_attrs.insert("variant".to_string(), args.variant.clone());
    res_attrs.insert("trigger".to_string(), args.trigger.clone());
    res_attrs.insert("units".to_string(), format_units(args.units));
    res_attrs
}

fn format_units(v: f64) -> String {
    if (v - v.round()).abs() < 1e-9 {
        format!("{v:.0}")
    } else {
        format!("{v}")
    }
}

fn write_json_file<T: Serialize>(path: &Path, val: &T) -> Result<()> {
    if path.as_os_str().is_empty() {
        return Ok(());
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let mut bytes = serde_json::to_vec_pretty(val)?;
    bytes.push(b'\n');
    std::fs::write(path, bytes).with_context(|| format!("Failed to write {}", path.display()))?;
    Ok(())
}

fn lock_unpoisoned<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::{get, post};
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
    use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
        LogsService, LogsServiceServer,
    };
    use tokio::net::TcpListener;
    use tonic::transport::Server;
    use tonic::{Request, Response, Status};

    /// Search probe rows written, by `body`, with when the mock took them.
    type SearchMarkers = Arc<Mutex<HashMap<String, Instant>>>;

    struct MockLogsServer {
        write_key: String,
        markers: Arc<Mutex<HashSet<(String, String)>>>,
        search_markers: SearchMarkers,
        /// Rejects search probe rows in an OTLP partial success.
        reject_search_probes: Arc<AtomicBool>,
        /// How long an Export that carries a search probe row takes to answer.
        search_probe_write_delay: Arc<Mutex<Duration>>,
        records: Arc<AtomicU64>,
        seen_scopes: Arc<Mutex<HashSet<String>>>,
        empty_scopes: Arc<AtomicU64>,
    }

    #[tonic::async_trait]
    impl LogsService for MockLogsServer {
        async fn export(
            &self,
            request: Request<ExportLogsServiceRequest>,
        ) -> std::result::Result<Response<ExportLogsServiceResponse>, Status> {
            let expected = format!("Bearer {}", self.write_key);
            let got = request
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if got != expected {
                return Err(Status::unauthenticated("invalid write key"));
            }
            let req = request.into_inner();
            let carries_probe = req.resource_logs.iter().any(|rl| {
                rl.scope_logs.iter().any(|sl| {
                    sl.log_records.iter().any(|lr| {
                        matches!(
                            lr.body.as_ref().and_then(|b| b.value.as_ref()),
                            Some(any_value::Value::StringValue(body)) if body.starts_with("search-probe ")
                        )
                    })
                })
            });
            if carries_probe {
                let delay = *lock_unpoisoned(&self.search_probe_write_delay);
                tokio::time::sleep(delay).await;
            }
            let mut rejected = 0i64;
            for rl in &req.resource_logs {
                for sl in &rl.scope_logs {
                    let scope_name = sl.scope.as_ref().map_or_default(|s| s.name.as_str());
                    if scope_name.is_empty() {
                        self.empty_scopes.fetch_add(1, Ordering::Relaxed);
                    } else {
                        lock_unpoisoned(&self.seen_scopes).insert(scope_name.to_string());
                    }
                    for lr in &sl.log_records {
                        self.records.fetch_add(1, Ordering::Relaxed);
                        if let Some(any_value::Value::StringValue(body)) =
                            lr.body.as_ref().and_then(|b| b.value.as_ref())
                            && body.starts_with("freshness-probe-")
                        {
                            lock_unpoisoned(&self.markers)
                                .insert((scope_name.to_string(), body.clone()));
                        }
                        if let Some(any_value::Value::StringValue(body)) =
                            lr.body.as_ref().and_then(|b| b.value.as_ref())
                            && body.starts_with("search-probe ")
                        {
                            if self.reject_search_probes.load(Ordering::SeqCst) {
                                // A rejected row is not stored.
                                self.records.fetch_sub(1, Ordering::Relaxed);
                                rejected += 1;
                                continue;
                            }
                            lock_unpoisoned(&self.search_markers)
                                .insert(body.clone(), Instant::now());
                        }
                    }
                }
            }
            Ok(Response::new(ExportLogsServiceResponse {
                partial_success: (rejected > 0).then(|| {
                    opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess {
                        rejected_log_records: rejected,
                        error_message: "rejected".to_string(),
                    }
                }),
            }))
        }
    }

    #[derive(Clone)]
    struct MockHttpState {
        read_key: String,
        markers: Arc<Mutex<HashSet<(String, String)>>>,
        search_markers: SearchMarkers,
        /// How long after a search probe row is written `text_search` finds it; `None` never.
        index_lag: Arc<Mutex<Option<Duration>>>,
        /// How long a search probe's `text_search` takes to answer.
        search_delay: Arc<Mutex<Duration>>,
        /// How long a search probe's SQL takes to answer.
        probe_sql_delay: Arc<Mutex<Duration>>,
        manifest: Bytes,
        chunk: Bytes,
        metrics_reqs: Arc<Mutex<Vec<ExportMetricsServiceRequest>>>,
        require_tenant_predicate: bool,
        /// Fetch queries still to answer with another tenant's row.
        tenant_leaks: Arc<AtomicU64>,
        seen_queries: Arc<Mutex<Vec<String>>>,
        records: Arc<AtomicU64>,
        /// Written records that `count(*)` leaves out, as if the table lost them.
        lost_rows: Arc<AtomicU64>,
        /// When above 0, `lost_rows` are hidden only from the first this many row counts.
        lost_for_counts: Arc<AtomicU64>,
        /// Row counts so far, and the call numbers (from 1) that answer HTTP 500.
        count_calls: Arc<AtomicU64>,
        failing_counts: Arc<Mutex<HashSet<u64>>>,
    }

    fn build_test_chunk() -> Result<(Bytes, Bytes, String)> {
        let mut recs = Vec::with_capacity(64);
        for i in 0..64usize {
            recs.push(LogRecord {
                time_unix_nano: now_unix_nanos(),
                severity_text: "INFO".to_string(),
                severity_number: 9,
                body: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(format!(
                        "smoke dataset refresh timeout seq={i}"
                    ))),
                }),
                ..LogRecord::default()
            });
        }
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "spiced/smoke")],
                    ..Resource::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records: recs,
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            }],
        };
        let encoded = req.encode_to_vec();
        let mut frame_buf = Vec::with_capacity(4 + encoded.len());
        frame_buf.extend_from_slice(&u32::try_from(encoded.len())?.to_le_bytes());
        frame_buf.extend_from_slice(&encoded);
        let compressed = zstd::bulk::compress(&frame_buf, 3)?;
        let mut h = Sha256::new();
        h.update(&compressed);
        let sha = hex::encode(h.finalize());
        let rel = "chunks/source=smoke/dt=2026-12-10/part-0001.otlp.zst".to_string();
        let entry = ChunkEntry {
            path: rel.clone(),
            source: "smoke".to_string(),
            dt: "2026-12-10".to_string(),
            sha256: sha,
            frames: 1,
            rows: 64,
            raw_bytes: 4096,
            zst_bytes: compressed.len() as u64,
            created_at: "2026-12-10T00:00:00Z".to_string(),
        };
        let mut manifest_line = serde_json::to_vec(&entry)?;
        manifest_line.push(b'\n');
        Ok((Bytes::from(manifest_line), Bytes::from(compressed), rel))
    }

    fn extract_scope_name_literal(sql: &str) -> Option<&str> {
        let rest = sql.split("WHERE scope_name = '").nth(1)?;
        rest.split('\'').next()
    }

    async fn handle_sql(
        State(st): State<MockHttpState>,
        headers: HeaderMap,
        body: String,
    ) -> (StatusCode, String) {
        let key = headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if key != st.read_key {
            return (StatusCode::UNAUTHORIZED, "unauthorized".to_string());
        }
        let cc = headers
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if cc != "no-cache" {
            return (StatusCode::BAD_REQUEST, "missing no-cache".to_string());
        }
        lock_unpoisoned(&st.seen_queries).push(body.clone());
        if let Some(sql) = body.strip_prefix("EXPLAIN ") {
            // A table named `*_unindexed` has no full-text index, so text_match stays a filter.
            let plan = if sql.contains("_unindexed") {
                "Filter: text_match(t.body, Utf8(\\\"q\\\"))"
            } else {
                "TableScan: t, full_filters=[text_match(t.body, Utf8(\\\"q\\\"))]\\nTextMatchExec q=\\\"q\\\""
            };
            return (
                StatusCode::OK,
                format!("[{{\"plan_type\":\"logical_plan\",\"plan\":\"{plan}\"}}]"),
            );
        }
        if body.contains("search-probe ") {
            let probe_body = body
                .split("body = '")
                .nth(1)
                .and_then(|rest| rest.split('\'').next())
                .unwrap_or_default();
            let written = lock_unpoisoned(&st.search_markers).get(probe_body).copied();
            let found = if body.contains("FROM text_search(") {
                let delay = *lock_unpoisoned(&st.search_delay);
                tokio::time::sleep(delay).await;
                let lag = *lock_unpoisoned(&st.index_lag);
                written
                    .zip(lag)
                    .is_some_and(|(at, lag)| at.elapsed() >= lag)
            } else {
                let delay = *lock_unpoisoned(&st.probe_sql_delay);
                tokio::time::sleep(delay).await;
                written.is_some()
            };
            return (StatusCode::OK, format!("[{{\"n\":{}}}]", u8::from(found)));
        }
        if body.starts_with("SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '") {
            let call = st.count_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if lock_unpoisoned(&st.failing_counts).contains(&call) {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "count failed".to_string(),
                );
            }
            let hide_for = st.lost_for_counts.load(Ordering::SeqCst);
            let lost = if hide_for == 0 || call <= hide_for {
                st.lost_rows.load(Ordering::SeqCst)
            } else {
                0
            };
            let n = st.records.load(Ordering::SeqCst).saturating_sub(lost);
            return (StatusCode::OK, format!("[{{\"n\":{n}}}]"));
        }
        let tenant = extract_scope_name_literal(&body);
        if st.require_tenant_predicate && tenant.is_none() {
            return (
                StatusCode::BAD_REQUEST,
                format!("missing scope_name predicate in SQL: {body}"),
            );
        }
        if body.contains("freshness-probe-") {
            let found = {
                let markers = lock_unpoisoned(&st.markers);
                markers
                    .iter()
                    .any(|(scope, m)| body.contains(m) && tenant.unwrap_or("") == scope.as_str())
            };
            let n = u8::from(found);
            return (StatusCode::OK, format!("[{{\"n\":{n}}}]"));
        }
        if body.starts_with("SELECT timestamp, scope_name,") {
            let leak = st
                .tenant_leaks
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            let returned_tenant = if leak {
                "tenant-leaked"
            } else {
                tenant.unwrap_or("")
            };
            return (
                StatusCode::OK,
                format!(
                    "[{{\"timestamp\":\"2026-12-11T00:00:00Z\",\"scope_name\":\"{returned_tenant}\",\"service_name\":\"spiced/smoke\",\"severity_text\":\"INFO\",\"body\":\"ok\"}}]"
                ),
            );
        }
        (StatusCode::OK, "[{\"cnt\":1}]".to_string())
    }

    async fn handle_metrics(
        State(st): State<MockHttpState>,
        headers: HeaderMap,
        body: Bytes,
    ) -> StatusCode {
        let ct = headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if ct != "application/x-protobuf" {
            return StatusCode::UNSUPPORTED_MEDIA_TYPE;
        }
        match ExportMetricsServiceRequest::decode(body) {
            Ok(req) => {
                lock_unpoisoned(&st.metrics_reqs).push(req);
                StatusCode::OK
            }
            Err(_) => StatusCode::BAD_REQUEST,
        }
    }

    /// Holds each export for `hold` and records the peak number of exports in flight at once.
    struct HoldingLogsServer {
        hold: Duration,
        in_flight: Arc<AtomicU64>,
        peak: Arc<AtomicU64>,
    }

    struct InFlightGuard(Arc<AtomicU64>);

    impl Drop for InFlightGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[tonic::async_trait]
    impl LogsService for HoldingLogsServer {
        async fn export(
            &self,
            _request: Request<ExportLogsServiceRequest>,
        ) -> std::result::Result<Response<ExportLogsServiceResponse>, Status> {
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            let _guard = InFlightGuard(Arc::clone(&self.in_flight));
            self.peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(self.hold).await;
            Ok(Response::new(ExportLogsServiceResponse::default()))
        }
    }

    async fn start_holding_server(
        hold: Duration,
    ) -> Result<(String, Arc<AtomicU64>, tokio::task::JoinHandle<()>)> {
        let lis = TcpListener::bind("127.0.0.1:0").await?;
        let addr = lis.local_addr()?;
        let peak = Arc::new(AtomicU64::new(0));
        let srv = HoldingLogsServer {
            hold,
            in_flight: Arc::new(AtomicU64::new(0)),
            peak: Arc::clone(&peak),
        };
        let handle = tokio::spawn(async move {
            let incoming = futures::stream::unfold(lis, |lis| async move {
                let res = lis.accept().await.map(|(s, _)| s);
                Some((res, lis))
            });
            let _ = Server::builder()
                .add_service(
                    LogsServiceServer::new(srv)
                        .accept_compressed(CompressionEncoding::Gzip)
                        .max_decoding_message_size(MAX_GRPC_MSG_BYTES),
                )
                .serve_with_incoming(incoming)
                .await;
        });
        Ok((format!("{addr}"), peak, handle))
    }

    struct MockServers {
        grpc_ep: String,
        http_ep: String,
        metrics_reqs: Arc<Mutex<Vec<ExportMetricsServiceRequest>>>,
        seen_scopes: Arc<Mutex<HashSet<String>>>,
        empty_scopes: Arc<AtomicU64>,
        seen_queries: Arc<Mutex<Vec<String>>>,
        records: Arc<AtomicU64>,
        index_lag: Arc<Mutex<Option<Duration>>>,
        search_delay: Arc<Mutex<Duration>>,
        probe_sql_delay: Arc<Mutex<Duration>>,
        reject_search_probes: Arc<AtomicBool>,
        search_probe_write_delay: Arc<Mutex<Duration>>,
        lost_rows: Arc<AtomicU64>,
        lost_for_counts: Arc<AtomicU64>,
        count_calls: Arc<AtomicU64>,
        failing_counts: Arc<Mutex<HashSet<u64>>>,
        grpc_handle: tokio::task::JoinHandle<()>,
        http_handle: tokio::task::JoinHandle<()>,
    }

    async fn start_mock_servers(
        require_tenant_predicate: bool,
        tenant_leaks: u64,
    ) -> Result<MockServers> {
        let markers = Arc::new(Mutex::new(HashSet::new()));
        let search_markers: SearchMarkers = Arc::new(Mutex::new(HashMap::new()));
        let index_lag = Arc::new(Mutex::new(None));
        let search_delay = Arc::new(Mutex::new(Duration::ZERO));
        let probe_sql_delay = Arc::new(Mutex::new(Duration::ZERO));
        let reject_search_probes = Arc::new(AtomicBool::new(false));
        let search_probe_write_delay = Arc::new(Mutex::new(Duration::ZERO));
        let records = Arc::new(AtomicU64::new(0));
        let seen_scopes = Arc::new(Mutex::new(HashSet::new()));
        let empty_scopes = Arc::new(AtomicU64::new(0));
        let seen_queries = Arc::new(Mutex::new(Vec::new()));
        let metrics_reqs = Arc::new(Mutex::new(Vec::new()));
        let lost_rows = Arc::new(AtomicU64::new(0));
        let lost_for_counts = Arc::new(AtomicU64::new(0));
        let count_calls = Arc::new(AtomicU64::new(0));
        let failing_counts = Arc::new(Mutex::new(HashSet::new()));
        let (manifest, chunk, rel) = build_test_chunk()?;

        let grpc_lis = TcpListener::bind("127.0.0.1:0").await?;
        let grpc_addr = grpc_lis.local_addr()?;
        let grpc_srv = MockLogsServer {
            write_key: "test-write-key".to_string(),
            markers: Arc::clone(&markers),
            search_markers: Arc::clone(&search_markers),
            reject_search_probes: Arc::clone(&reject_search_probes),
            search_probe_write_delay: Arc::clone(&search_probe_write_delay),
            records: Arc::clone(&records),
            seen_scopes: Arc::clone(&seen_scopes),
            empty_scopes: Arc::clone(&empty_scopes),
        };
        let grpc_handle = tokio::spawn(async move {
            let incoming = futures::stream::unfold(grpc_lis, |lis| async move {
                let res = lis.accept().await.map(|(s, _)| s);
                Some((res, lis))
            });
            let _ = Server::builder()
                .add_service(
                    LogsServiceServer::new(grpc_srv)
                        .accept_compressed(CompressionEncoding::Gzip)
                        .max_decoding_message_size(MAX_GRPC_MSG_BYTES),
                )
                .serve_with_incoming(incoming)
                .await;
        });

        let state = MockHttpState {
            read_key: "test-read-key".to_string(),
            markers: Arc::clone(&markers),
            search_markers,
            index_lag: Arc::clone(&index_lag),
            search_delay: Arc::clone(&search_delay),
            probe_sql_delay: Arc::clone(&probe_sql_delay),
            manifest,
            chunk,
            metrics_reqs: Arc::clone(&metrics_reqs),
            require_tenant_predicate,
            tenant_leaks: Arc::new(AtomicU64::new(tenant_leaks)),
            seen_queries: Arc::clone(&seen_queries),
            records: Arc::clone(&records),
            lost_rows: Arc::clone(&lost_rows),
            lost_for_counts: Arc::clone(&lost_for_counts),
            count_calls: Arc::clone(&count_calls),
            failing_counts: Arc::clone(&failing_counts),
        };
        let manifest_route = "/log-corpus/manifest/chunks.jsonl";
        let expected_rel = rel;
        let app = Router::new()
            .route("/v1/sql", post(handle_sql))
            .route("/v1/metrics", post(handle_metrics))
            .route(
                manifest_route,
                get(|State(s): State<MockHttpState>| async move { s.manifest.clone() }),
            )
            .route(
                "/log-corpus/{*key}",
                get(
                    move |State(s): State<MockHttpState>,
                          axum::extract::Path(key): axum::extract::Path<String>| {
                        let expected = expected_rel.clone();
                        async move {
                            if key == expected {
                                (StatusCode::OK, s.chunk.clone())
                            } else {
                                (StatusCode::NOT_FOUND, Bytes::new())
                            }
                        }
                    },
                ),
            )
            .with_state(state);

        let http_lis = TcpListener::bind("127.0.0.1:0").await?;
        let http_addr = http_lis.local_addr()?;
        let http_handle = tokio::spawn(async move {
            let _ = axum::serve(http_lis, app).await;
        });

        Ok(MockServers {
            grpc_ep: format!("{grpc_addr}"),
            http_ep: format!("http://{http_addr}"),
            metrics_reqs,
            seen_scopes,
            empty_scopes,
            seen_queries,
            records,
            index_lag,
            search_delay,
            probe_sql_delay,
            reject_search_probes,
            search_probe_write_delay,
            lost_rows,
            lost_for_counts,
            count_calls,
            failing_counts,
            grpc_handle,
            http_handle,
        })
    }

    fn base_scenario_config(
        grpc_ep: String,
        http_ep: String,
        ramp_step_seconds: u64,
        soak_seconds: u64,
    ) -> ScenarioConfig {
        let args = ScenarioArgs {
            flight_endpoint: vec![grpc_ep],
            http_endpoint: http_ep.clone(),
            otel_metrics_endpoint: format!("{http_ep}/v1/metrics"),
            run_id: "unit-test-run".to_string(),
            test_scenario: "log-ingest-query".to_string(),
            config: "recommended".to_string(),
            profile: "smoke".to_string(),
            github_run_id: "1".to_string(),
            github_run_attempt: "1".to_string(),
            github_ref: "trunk".to_string(),
            git_sha: "abc12345".to_string(),
            version: "2.5.0-test".to_string(),
            variant: "jemalloc".to_string(),
            trigger: "test".to_string(),
            units: 1.0,
            unit_cores: 16.0,
            unit_memory_gib: 48.0,
            ingest_workers: 2,
            backfill_hours: 1,
            ingest_time_shift_hours: 0,
            grpc_conns: 1,
            ramp_step_seconds,
            soak_seconds,
            soak_mib: 0.0,
            ramp_steps_mib: "0.2".to_string(),
            query_qps: 5.0,
            max_query_in_flight: 4,
            query_timeout_seconds: 5,
            freshness_interval_seconds: 1,
            freshness_timeout_seconds: 5,
            search_table: String::new(),
            query_mix: QueryMix::LogAnalytics,
            search_http_endpoint: Vec::new(),
            search_probe_interval_seconds: 1,
            search_probe_timeout_seconds: 5,
            max_ingest_error_ratio: 0.05,
            min_achieved_ratio: 0.5,
            max_query_drop_ratio: 0.05,
            min_freshness_coverage: 0.9,
            max_ingest_p99_ms: 5000.0,
            max_query_p99_ms: 5000.0,
            max_freshness_p99_ms: 5000.0,
            verify_rows: false,
            verify_rows_wait_seconds: 60,
            verify_rows_where: String::new(),
            headline_path: PathBuf::new(),
            summary_path: PathBuf::new(),
            timeseries_path: None,
            corpus_dir: String::new(),
            corpus_s3_endpoint: http_ep,
            corpus_s3_bucket: "log-corpus".to_string(),
            corpus_s3_prefix: String::new(),
            corpus_s3_region: "us-east-1".to_string(),
            ring_mib: 16,
            synthetic_fallback: false,
            tenants: 0,
            tenant_blocks: 1,
            tenant_column: "scope_name".to_string(),
            tenant_distribution: TenantDistribution::Zipf,
        };
        ScenarioConfig {
            args,
            ramp_steps_mib: vec![0.2],
            tenant_pool: None,
            write_key: "test-write-key".to_string(),
            read_key: "test-read-key".to_string(),
            corpus_s3_access_key: "smoke".to_string(),
            corpus_s3_secret_key: "smoke".to_string(),
        }
    }

    #[tokio::test]
    async fn freshness_respects_the_probe_deadline_and_retries_only_zero_counts() -> Result<()> {
        let (grpc, _, server) = start_holding_server(Duration::from_millis(600)).await?;
        let channel = Endpoint::from_shared(format!("http://{grpc}"))?
            .connect()
            .await?;
        let mut logs = LogsServiceClient::new(channel);
        let client = reqwest::Client::new();
        let visible = r#"[{"n":1}]"#;
        let mut outcomes = Vec::new();
        // A 600 ms export leaves too little of a 1 s budget for an 800 ms query.
        // Every retry sees the row, so retrying an error would mask the failure.
        for (delay, timeout, status, body) in [
            (6000, 8, StatusCode::OK, visible),
            (800, 1, StatusCode::OK, visible),
            (3000, 1, StatusCode::OK, visible),
            (0, 2, StatusCode::OK, r#"[{"n":0}]"#),
            (0, 2, StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            (0, 2, StatusCode::OK, "[]"),
            (0, 2, StatusCode::OK, r#"[{"n":0},{"n":1}]"#),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}", listener.local_addr()?);
            let mut cfg = base_scenario_config(grpc.clone(), url, 1, 1);
            cfg.args.freshness_timeout_seconds = timeout;
            let polls = Arc::new(AtomicUsize::new(0));
            let app = Router::new()
                .route(
                    "/v1/sql",
                    post(move |State(seen): State<Arc<AtomicUsize>>| async move {
                        let attempt = seen.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        if attempt == 0 {
                            (status, body)
                        } else {
                            (StatusCode::OK, visible)
                        }
                    }),
                )
                .with_state(Arc::clone(&polls));
            let http = tokio::spawn(async move { axum::serve(listener, app).await });
            let cancel = CancelToken::new();
            let probe = run_freshness_probe(&mut logs, &client, &cfg, None, &cancel, 1, None);
            // A late answer must fail promptly, even if the server keeps working.
            let (_, ok) = tokio::time::timeout(Duration::from_secs(timeout + 1), probe).await?;
            outcomes.push((ok, polls.load(Ordering::Relaxed)));
            http.abort();
        }
        server.abort();
        assert_eq!(
            outcomes,
            [
                (true, 1),
                (false, 1),
                (false, 1),
                (true, 2),
                (false, 1),
                (false, 1),
                (false, 1)
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn scenario_e2e_s3_corpus_ramp_soak_and_otlp_metrics() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 1, 2);

        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        assert!(!ring.synthetic);
        assert_eq!(ring.chunks_loaded, 1);

        let cancel = Arc::new(CancelToken::new());
        let headline = run_benchmark(&cfg, &ring, cancel).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        assert!(!headline.cancelled);
        assert!(headline.tb_per_day_per_unit > 0.0);
        assert_eq!(headline.ingest_errors, 0);
        assert_eq!(headline.query_errors, 0);
        assert_eq!(headline.cross_tenant_leaks, 0);
        assert!(headline.query_requests > 0);
        assert!(headline.freshness_samples > 0);
        assert!(!headline.corpus_synthetic);
        assert!(!headline.generator_bound);
        if cfg!(target_os = "linux") {
            assert!(headline.generator_cpu_cores.is_some());
        }

        let pushed = lock_unpoisoned(&srv.metrics_reqs);
        assert!(!pushed.is_empty(), "final OTLP metrics must be pushed");
        let last = pushed.last().context("last metrics request")?;
        let names: HashSet<&str> = last.resource_metrics[0].scope_metrics[0]
            .metrics
            .iter()
            .map(|m| m.name.as_str())
            .collect();
        for required in [
            "log_ingest_query_tb_per_day_per_unit",
            "log_ingest_query_tb_per_day_total",
            "log_ingest_query_soak_tb_per_day_per_unit",
            "log_ingest_query_soak_tb_per_day_total",
            "log_ingest_query_cancelled",
            "log_ingest_query_ingest_duration_ms",
            "log_ingest_query_query_duration_ms",
            "log_ingest_query_freshness_ms",
        ] {
            assert!(names.contains(required), "missing metric {required}");
        }
        assert!(
            !names.contains("log_ingest_query_cross_tenant_leaks_total"),
            "single-tenant run must not publish cross_tenant_leaks series"
        );
        Ok(())
    }

    /// Runs a scenario with full-text search of `otel_logs_fts` through two search endpoints,
    /// against a mock whose index finds a probe `index_lag` after its write (`None`: never),
    /// with a 3 s soak and probes that wait `timeout_secs`. `setup` adjusts the mock first.
    async fn run_search_scenario(
        index_lag: Option<Duration>,
        timeout_secs: u64,
        setup: impl FnOnce(&MockServers),
    ) -> Result<(Headline, MockServers)> {
        let srv = start_mock_servers(false, 0).await?;
        *lock_unpoisoned(&srv.index_lag) = index_lag;
        setup(&srv);
        let mut cfg = base_scenario_config(srv.grpc_ep.clone(), srv.http_ep.clone(), 1, 3);
        cfg.args.search_table = "otel_logs_fts".to_string();
        cfg.args.search_http_endpoint = vec![srv.http_ep.clone(), format!("{}/", srv.http_ep)];
        cfg.args.search_probe_interval_seconds = 1;
        cfg.args.search_probe_timeout_seconds = timeout_secs;
        cfg.args.verify_rows = true;
        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();
        Ok((headline, srv))
    }

    #[tokio::test]
    async fn search_probes_time_text_search_on_every_endpoint() -> Result<()> {
        let lag = Duration::from_millis(600);
        let (headline, srv) = run_search_scenario(Some(lag), 2, |_| {}).await?;

        assert_eq!(headline.search_table, "otel_logs_fts");
        assert_eq!(
            headline.search_probes.len(),
            2,
            "{:?}",
            headline.search_probes
        );
        for p in &headline.search_probes {
            assert!(p.probes > 0, "{p:?}");
            assert_eq!(p.found, p.probes, "every probe is found: {p:?}");
            assert_eq!(
                (
                    p.missed,
                    p.sql_missed,
                    p.sql_query_errors,
                    p.search_query_errors
                ),
                (0, 0, 0, 0),
                "{p:?}"
            );
            let p99 = p.search_p99_ms.context("search p99")?;
            assert!(p99 >= 600.0, "found before the index had it: {p:?}");
            assert!(p.search_max_ms.context("search max")? >= p99, "{p:?}");
            assert!(p.sql_p99_ms.is_some(), "{p:?}");
        }
        assert_eq!(headline.search_probe_write_errors, Some(0));

        // Probe rows are written like any other, so the row check counts them.
        let rc = headline.row_check.context("row_check")?;
        assert!(rc.exact, "{rc:?}");
        assert_eq!(rc.acked_rows, srv.records.load(Ordering::SeqCst));

        let queries = lock_unpoisoned(&srv.seen_queries);
        let searches: Vec<&String> = queries
            .iter()
            .filter(|q| q.contains("FROM text_search(otel_logs_fts, '"))
            .collect();
        assert!(
            searches.iter().any(|q| q.contains("search-probe zq")),
            "no probe searched"
        );
        assert!(
            searches.iter().any(|q| q.contains("limit => 100")),
            "the query mix sent no full-text search"
        );
        assert!(headline.families.contains_key("search"));
        drop(queries);

        let pushed = lock_unpoisoned(&srv.metrics_reqs);
        let last = pushed.last().context("final metrics push")?;
        let metrics = &last.resource_metrics[0].scope_metrics[0].metrics;
        let freshness = metrics
            .iter()
            .find(|m| m.name == "log_ingest_query_search_freshness_ms")
            .context("log_ingest_query_search_freshness_ms")?;
        let Some(metric::Data::Histogram(h)) = &freshness.data else {
            anyhow::bail!("log_ingest_query_search_freshness_ms is not a histogram");
        };
        let endpoints: HashSet<String> = h
            .data_points
            .iter()
            .flat_map(|dp| &dp.attributes)
            .filter(|kv| kv.key == "endpoint")
            .filter_map(
                |kv| match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                    Some(any_value::Value::StringValue(s)) => Some(s.clone()),
                    _ => None,
                },
            )
            .collect();
        assert_eq!(endpoints.len(), 2, "{endpoints:?}");
        Ok(())
    }

    #[tokio::test]
    async fn search_probes_count_rows_the_index_never_finds_as_missed() -> Result<()> {
        let (headline, _srv) = run_search_scenario(None, 2, |_| {}).await?;

        assert_eq!(headline.search_probes.len(), 2);
        for p in &headline.search_probes {
            assert!(p.probes > 0, "{p:?}");
            assert_eq!((p.found, p.missed), (0, p.probes), "{p:?}");
            assert_eq!(p.search_p99_ms, None, "{p:?}");
            assert_eq!(p.search_max_ms, None, "{p:?}");
            // SQL still sees each row, so the misses are the index's.
            assert_eq!(p.sql_missed, 0, "{p:?}");
        }
        Ok(())
    }

    /// A soak probe starts only when its deadline falls inside the soak, so none runs on after
    /// the load stops: with a 5 s timeout and a 3 s soak, the soak has no probes.
    #[tokio::test]
    async fn soak_search_probes_end_inside_the_soak() -> Result<()> {
        let (headline, _srv) = run_search_scenario(None, 5, |_| {}).await?;
        assert_eq!(headline.search_probes.len(), 2);
        for p in &headline.search_probes {
            assert_eq!(p.probes, 0, "{p:?}");
        }
        // The three scheduled in the 3 s soak are reported as not started.
        assert!(
            headline.search_probes_not_started.context("not started")? >= 2,
            "{:?}",
            headline.search_probes_not_started
        );
        Ok(())
    }

    /// A soak probe whose write is acknowledged too late for its timeout to end inside the soak
    /// is not polled, so none is measured after the load stops.
    #[tokio::test]
    async fn soak_search_probes_acknowledged_too_late_are_not_started() -> Result<()> {
        let (headline, _srv) = run_search_scenario(Some(Duration::ZERO), 1, |srv| {
            *lock_unpoisoned(&srv.search_probe_write_delay) = Duration::from_millis(2500);
        })
        .await?;
        for p in &headline.search_probes {
            assert_eq!(p.probes, 0, "{p:?}");
        }
        assert!(
            headline.search_probes_not_started.context("not started")? >= 1,
            "{:?}",
            headline.search_probes_not_started
        );
        assert_eq!(headline.search_probe_write_errors, Some(0));
        Ok(())
    }

    /// Probes started in the soak are counted even when they end after the load stops being
    /// measured: a never-indexed table still reports every soak probe as missed.
    #[tokio::test]
    async fn soak_search_probes_count_even_when_they_end_at_the_soak_end() -> Result<()> {
        let (headline, _srv) = run_search_scenario(None, 1, |_| {}).await?;
        for p in &headline.search_probes {
            assert!(p.probes >= 2, "{p:?}");
            assert_eq!((p.found, p.missed), (0, p.probes), "{p:?}");
        }
        Ok(())
    }

    /// SQL answering slowly never keeps `text_search` from being asked.
    #[tokio::test]
    async fn slow_probe_sql_does_not_hide_text_search() -> Result<()> {
        let (headline, _srv) = run_search_scenario(Some(Duration::ZERO), 1, |srv| {
            *lock_unpoisoned(&srv.probe_sql_delay) = Duration::from_millis(1500);
        })
        .await?;
        for p in &headline.search_probes {
            assert!(p.probes > 0, "{p:?}");
            assert_eq!((p.found, p.missed), (p.probes, 0), "{p:?}");
            assert_eq!(p.sql_missed, p.probes, "{p:?}");
        }
        Ok(())
    }

    /// `text_search` answering only after the probe's deadline is a miss, not a find.
    #[tokio::test]
    async fn search_probe_answers_after_the_deadline_are_misses() -> Result<()> {
        let (headline, _srv) = run_search_scenario(Some(Duration::ZERO), 1, |srv| {
            *lock_unpoisoned(&srv.search_delay) = Duration::from_millis(1500);
        })
        .await?;
        for p in &headline.search_probes {
            assert!(p.probes > 0, "{p:?}");
            assert_eq!((p.found, p.missed), (0, p.probes), "{p:?}");
            // Each probe's text_search timed out at the deadline: a miss, and an error.
            assert!(p.search_query_errors >= p.probes, "{p:?}");
            assert_eq!(p.sql_query_errors, 0, "{p:?}");
            assert_eq!(p.sql_missed, 0, "{p:?}");
        }
        Ok(())
    }

    /// A probe row the server rejects is a failed write: nothing is polled for it, and it is not
    /// an index miss.
    #[tokio::test]
    async fn rejected_search_probe_rows_are_write_errors() -> Result<()> {
        let (headline, srv) = run_search_scenario(Some(Duration::ZERO), 2, |srv| {
            srv.reject_search_probes.store(true, Ordering::SeqCst);
        })
        .await?;
        assert!(headline.search_probe_write_errors.context("write errors")? > 0);
        for p in &headline.search_probes {
            assert_eq!(p.probes, 0, "{p:?}");
        }
        assert!(
            lock_unpoisoned(&srv.seen_queries)
                .iter()
                .all(|q| !q.contains("search-probe")),
            "polled for a rejected probe"
        );
        // The ledger leaves out the rejected rows, so the row check still holds.
        let rc = headline.row_check.context("row_check")?;
        assert!(rc.exact, "{rc:?}");
        Ok(())
    }

    #[tokio::test]
    async fn without_search_table_nothing_searches() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let cfg = base_scenario_config(srv.grpc_ep.clone(), srv.http_ep.clone(), 1, 2);
        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        assert_eq!(headline.search_probes, Vec::new());
        assert_eq!(headline.search_probe_write_errors, None);
        assert!(!headline.families.contains_key("search"));
        assert!(headline.queries.values().all(|q| q.family != "search"));
        assert!(
            lock_unpoisoned(&srv.seen_queries)
                .iter()
                .all(|q| !q.contains("text_search") && !q.contains("search-probe")),
        );
        Ok(())
    }

    /// Nearest-rank percentiles over 1..=95 ms plus 5 timed-out probes (100 in all): rank
    /// ceil(q * 100). Ranks up to 95 are observed values; above that the value is unknown.
    #[test]
    fn fts_mix_matches_text_on_the_search_table_for_one_tenant() -> Result<()> {
        let weight = |family: &str| -> usize {
            FTS_QUERY_MIX
                .iter()
                .filter(|s| s.family == family)
                .map(|s| s.weight)
                .sum()
        };
        assert_eq!(
            (weight("count"), weight("groupby"), weight("fetch")),
            (50, 25, 25)
        );
        let names: HashSet<&str> = FTS_QUERY_MIX.iter().map(|s| s.name).collect();
        assert_eq!(names.len(), FTS_QUERY_MIX.len(), "query names are unique");

        let ring = build_synthetic_ring();
        let scope = TenantScope {
            column: "scope_name",
            tenant: "tenant-07",
        };
        for spec in FTS_QUERY_MIX {
            for seq in 0..16 {
                let sql = build_scenario_sql(spec, seq, &ring, Some(scope), "otel_logs_fts")?;
                assert!(
                    sql.contains(" FROM otel_logs_fts WHERE scope_name = 'tenant-07' AND "),
                    "{}: {sql}",
                    spec.name
                );
                assert!(!sql.contains(" LIKE "), "{}: {sql}", spec.name);
                assert_eq!(
                    sql.contains("text_match(body, '"),
                    spec.name != "fts_fetch_service_tail",
                    "{}: {sql}",
                    spec.name
                );
                if spec.family == "fetch" {
                    assert!(
                        sql.starts_with("SELECT timestamp, scope_name,"),
                        "{} must project scope_name for leak checks: {sql}",
                        spec.name
                    );
                }
            }
        }
        let mut args = base_scenario_config(String::new(), String::new(), 1, 2).args;
        args.search_table = "otel_logs_fts".to_string();
        assert!(query_mix(&args).iter().all(|s| !s.name.starts_with("fts_")));
        args.query_mix = QueryMix::Fts;
        assert_eq!(query_mix(&args).len(), FTS_QUERY_MIX.len());
        Ok(())
    }

    #[test]
    fn fts_query_strings_follow_the_tantivy_syntax() {
        assert_eq!(all_of(&["failed", "order"]), "+failed +order");
        assert_eq!(any_of(&["error", "failed"]), "+(error failed)");
        assert_eq!(
            two_of_four(["a", "b", "c", "d"]),
            "(+a +b) (+a +c) (+a +d) (+b +c) (+b +d) (+c +d)"
        );
        assert_eq!(phrase("place order"), "\"place order\"");
        assert_eq!(regex_prefix("charge"), "body:/char.*/");
        assert_eq!(regex_infix("connect"), "body:/.*onn.*/");
        assert_eq!(regex_suffix("connection"), "body:/.*ion/");
        assert_eq!(regex_one_char_wildcard("cache"), "body:/c.ch.*/");
        assert_eq!(text_match("it's"), "text_match(body, 'it''s')");
    }

    #[test]
    fn phrases_skip_stop_words_numbers_and_short_words() {
        let words = phrase_words("Failed to place order 42 times for user-id");
        let words: Vec<Option<&str>> = words.iter().map(Option::as_deref).collect();
        assert_eq!(
            words,
            [
                Some("failed"),
                None,
                Some("place"),
                Some("order"),
                None,
                Some("times"),
                None,
                Some("user"),
                None
            ]
        );
    }

    #[tokio::test]
    async fn fts_mix_needs_the_index_to_answer_text_match() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let mut cfg = base_scenario_config(srv.grpc_ep.clone(), srv.http_ep.clone(), 1, 2);
        cfg.args.query_mix = QueryMix::Fts;
        cfg.args.search_probe_interval_seconds = 0;
        let ring = Arc::new(load_scenario_corpus(&cfg).await?);

        cfg.args.search_table = "otel_logs_unindexed".to_string();
        let err = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new()))
            .await
            .expect_err("text_match answered per batch fails the run");
        assert!(
            err.to_string().contains("does not answer text_match"),
            "{err:#}"
        );
        assert!(
            lock_unpoisoned(&srv.seen_queries)
                .iter()
                .all(|q| q.starts_with("EXPLAIN ") || !q.contains("text_match")),
            "no text_match query runs before the check passes"
        );

        cfg.args.search_table = "otel_logs_fts".to_string();
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        assert!(!headline.queries.is_empty());
        assert!(headline.queries.keys().all(|name| name.starts_with("fts_")));
        assert!(!headline.families.contains_key("search"));
        let seen = lock_unpoisoned(&srv.seen_queries);
        let explained = seen
            .iter()
            .filter(|q| q.starts_with("EXPLAIN ") && q.contains("FROM otel_logs_fts "))
            .count();
        assert_eq!(explained, FTS_QUERY_MIX.len() - 1);
        assert!(seen.iter().all(|q| !q.contains(" LIKE '%")));
        Ok(())
    }

    #[test]
    fn censored_percentiles_count_misses_as_slower_than_every_find() {
        let h = Histogram::new(1_000);
        for v in 1..=95 {
            h.observe(f64::from(v));
        }
        assert_eq!(h.percentile_censored(0.5, 5), Some(50.0));
        assert_eq!(h.percentile_censored(0.95, 5), Some(95.0));
        assert_eq!(h.percentile_censored(0.96, 5), None);
        assert_eq!(h.percentile_censored(0.99, 5), None);
        assert_eq!(h.percentile_censored(0.99, 0), Some(95.0));
        assert_eq!(Histogram::new(10).percentile_censored(0.5, 3), None);
        // A kept sample of 10 out of 95 still answers by scaled rank.
        let kept = Histogram::new(10);
        for v in 1..=95 {
            kept.observe(f64::from(v));
        }
        assert!(kept.percentile_censored(0.5, 5).is_some());
        assert_eq!(kept.percentile_censored(0.99, 5), None);
    }

    #[test]
    fn search_probe_tokens_are_letters_unique_per_run_and_probe() {
        let a = search_probe_token(1, 1);
        assert_eq!(a.len(), 22);
        assert!(a.chars().all(|c| c.is_ascii_lowercase()), "{a}");
        assert_ne!(a, search_probe_token(1, 2));
        assert_ne!(a, search_probe_token(2, 1));
        assert_eq!(a, search_probe_token(1, 1));
    }

    #[test]
    fn search_probe_sql_keeps_the_tenant_and_the_probe_window() {
        let scope = TenantScope {
            column: "scope_name",
            tenant: "tenant-03",
        };
        let (sql, search) = search_probe_sql(
            "otel_logs",
            "zqabc",
            "search-probe zqabc",
            1_797_000_000,
            Some(scope),
        );
        assert_eq!(
            sql,
            "SELECT count(*) AS n FROM otel_logs WHERE scope_name = 'tenant-03' AND timestamp >= TIMESTAMP '2026-12-11T14:39:55Z' AND body = 'search-probe zqabc'"
        );
        assert_eq!(
            search,
            "SELECT count(*) AS n FROM text_search(otel_logs, 'zqabc', limit => 10) WHERE scope_name = 'tenant-03' AND body = 'search-probe zqabc'"
        );
        let (_, search) = search_probe_sql("t", "zq", "search-probe zq", 0, None);
        assert_eq!(
            search,
            "SELECT count(*) AS n FROM text_search(t, 'zq', limit => 10) WHERE body = 'search-probe zq'"
        );
    }

    #[test]
    fn search_table_must_be_a_table_name() {
        for ok in [
            "",
            "otel_logs",
            "otel_logs_fts",
            "spice.public.otel_logs",
            "_t1",
        ] {
            assert!(validate_search_table(ok).is_ok(), "{ok}");
        }
        for bad in ["1t", "otel_logs; DROP", "t'", "a-b", " t"] {
            assert!(validate_search_table(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn scenario_e2e_verify_rows_counts_every_acknowledged_row() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let mut cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 1, 2);
        cfg.args.verify_rows = true;

        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        let rc = headline.row_check.context("row_check")?;
        let written = srv.records.load(Ordering::SeqCst);
        assert!(rc.acked_rows > 0);
        assert_eq!(
            rc.acked_rows, written,
            "every row the server took was acknowledged"
        );
        assert_eq!(rc.unconfirmed_rows, 0);
        assert_eq!(rc.table_rows_before, 0);
        assert_eq!(rc.table_rows_after, Some(written));
        assert!(rc.exact);
        assert_eq!(rc.extra_rows, Some(0));
        assert!(
            !headline.soak_breach_reason.contains("row check"),
            "{}",
            headline.soak_breach_reason
        );
        Ok(())
    }

    #[tokio::test]
    async fn scenario_e2e_verify_rows_fails_the_soak_when_acknowledged_rows_are_missing()
    -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        srv.lost_rows.store(10, Ordering::SeqCst);
        let mut cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 1, 2);
        cfg.args.verify_rows = true;
        cfg.args.verify_rows_wait_seconds = 1;

        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        assert_eq!(headline.ingest_errors, 0);
        let rc = headline.row_check.context("row_check")?;
        assert!(!rc.exact);
        assert_eq!(
            rc.table_rows_after,
            Some(rc.acked_rows - 10),
            "the count leaves out the lost rows"
        );
        assert!(!headline.soak_passed);
        assert!(
            headline.soak_breach_reason.contains(&format!(
                "row check: otel_logs gained {} rows but the run's Exports acknowledged {}",
                rc.acked_rows - 10,
                rc.acked_rows
            )),
            "{}",
            headline.soak_breach_reason
        );
        Ok(())
    }

    #[tokio::test]
    async fn scenario_soak_offers_soak_mib_whatever_the_ramp_found() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let mut cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 1, 2);
        cfg.args.soak_mib = 0.4;

        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        assert!((headline.ramp_steps[0].offered_mib_per_sec - 0.2).abs() < f64::EPSILON);
        assert!((headline.soak_offered_mib_per_sec - 0.4).abs() < f64::EPSILON);
        assert!(
            headline.soak_achieved_mib_per_sec > 0.25,
            "the soak must send at its own rate, not the ramp's: {}",
            headline.soak_achieved_mib_per_sec
        );
        Ok(())
    }

    #[tokio::test]
    async fn scenario_e2e_verify_rows_counts_again_until_late_rows_are_visible() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        // Count 1 runs before the run; count 2, the first after it, misses ten rows.
        srv.lost_rows.store(10, Ordering::SeqCst);
        srv.lost_for_counts.store(2, Ordering::SeqCst);
        let mut cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 1, 2);
        cfg.args.verify_rows = true;
        cfg.args.verify_rows_wait_seconds = 15;

        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        let rc = headline.row_check.context("row_check")?;
        assert!(rc.exact, "{rc:?}");
        assert_eq!(srv.count_calls.load(Ordering::SeqCst), 3);
        assert!(
            !headline.soak_breach_reason.contains("row check"),
            "{}",
            headline.soak_breach_reason
        );
        Ok(())
    }

    /// A ledger that acknowledged `rows` rows.
    fn ledger_with(rows: u64) -> RowLedger {
        let ledger = RowLedger::default();
        ledger.acked.store(rows, Ordering::Relaxed);
        ledger
    }

    /// Runs `final_row_check` against `srv` for a ledger of 100 acknowledged rows and a 2 s wait,
    /// shorter than the 5 s poll, and returns the check and how long it took.
    async fn check_100_rows(srv: &MockServers) -> (RowCheck, Duration) {
        let sql = row_count_sql(
            &base_scenario_config(String::new(), String::new(), 1, 1).args,
            0,
        );
        let started = Instant::now();
        let rc = final_row_check(
            &reqwest::Client::new(),
            &srv.http_ep,
            "test-read-key",
            &sql,
            0,
            &ledger_with(100),
            Duration::from_secs(2),
        )
        .await;
        (rc, started.elapsed())
    }

    #[tokio::test]
    async fn final_row_check_counts_again_at_the_deadline() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        // The first count misses every row; the second sees them all.
        srv.records.store(100, Ordering::SeqCst);
        srv.lost_rows.store(100, Ordering::SeqCst);
        srv.lost_for_counts.store(1, Ordering::SeqCst);
        let (rc, took) = check_100_rows(&srv).await;
        srv.grpc_handle.abort();
        srv.http_handle.abort();
        assert!(rc.exact, "{rc:?}");
        assert_eq!(srv.count_calls.load(Ordering::SeqCst), 2);
        assert!(
            took >= Duration::from_millis(1900) && took < Duration::from_secs(4),
            "the second count comes at the 2 s deadline, not earlier or a poll later: {took:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn final_row_check_keeps_a_trailing_count_error() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        srv.records.store(90, Ordering::SeqCst);
        lock_unpoisoned(&srv.failing_counts).insert(2);
        let (rc, _) = check_100_rows(&srv).await;
        srv.grpc_handle.abort();
        srv.http_handle.abort();
        assert_eq!(rc.table_rows_after, Some(90));
        assert!(rc.count_error.contains("500"), "{rc:?}");
        assert!(
            rc.breach()
                .is_some_and(|b| b.contains("later counts failed")),
            "{:?}",
            rc.breach()
        );
        Ok(())
    }

    #[tokio::test]
    async fn final_row_check_forgets_an_error_a_later_count_answers() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        srv.records.store(100, Ordering::SeqCst);
        lock_unpoisoned(&srv.failing_counts).insert(1);
        let (rc, _) = check_100_rows(&srv).await;
        srv.grpc_handle.abort();
        srv.http_handle.abort();
        assert!(rc.exact, "{rc:?}");
        assert_eq!(rc.count_error, "");
        Ok(())
    }

    #[tokio::test]
    async fn scenario_e2e_verify_rows_skips_the_count_when_cancelled() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let mut cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 1, 30);
        cfg.args.verify_rows = true;

        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let cancel = Arc::new(CancelToken::new());
        let cancel_trigger = Arc::clone(&cancel);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2200)).await;
            cancel_trigger.cancel();
        });
        let headline = run_benchmark(&cfg, &ring, cancel).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        let rc = headline.row_check.context("row_check")?;
        assert_eq!(rc.table_rows_after, None);
        assert_eq!(rc.count_error, "the run was cancelled");
        assert!(rc.acked_rows > 0);
        assert!(
            headline.soak_breach_reason.contains(
                "row check: otel_logs was not counted after the run: the run was cancelled"
            ),
            "{}",
            headline.soak_breach_reason
        );
        Ok(())
    }

    #[test]
    fn soak_and_ramp_steps_share_the_latency_limits() {
        let mut args = production_gate_args();
        args.max_query_p99_ms = 5000.0;
        args.max_freshness_p99_ms = 10000.0;
        assert_eq!(
            latency_breaches(&args, Some(1999.0), Some(4999.0), Some(9999.0)),
            Vec::<String>::new()
        );
        assert_eq!(
            latency_breaches(&args, None, None, None),
            Vec::<String>::new()
        );
        assert_eq!(
            latency_breaches(&args, Some(2500.0), Some(4000.0), Some(12000.0)),
            vec![
                "ingest p99 2500.0 ms > 2000 ms".to_string(),
                "freshness p99 12000.0 ms > 10000 ms".to_string()
            ]
        );
    }

    #[test]
    fn generator_bound_when_workers_fall_short_or_cpu_saturates() {
        assert_eq!(
            generator_bound_reason(0.5, 64, false, true, Some(3.0), 16.0),
            None
        );
        assert_eq!(
            generator_bound_reason(0.5, 64, false, true, None, 16.0),
            None
        );
        assert_eq!(
            generator_bound_reason(0.97, 211, false, true, Some(1.0), 16.0),
            None,
            "busy workers sized for the rate mean slow Exports, which the server's gates judge"
        );
        assert_eq!(
            generator_bound_reason(0.97, 1024, true, false, Some(1.0), 16.0),
            None,
            "too few workers, but the soak met its rate or its Exports failed or were slow"
        );
        assert_eq!(
            generator_bound_reason(0.97, 1026, true, true, Some(1.0), 16.0).as_deref(),
            Some(
                "generator-bound: all 1026 ingest workers were inside Exports 97% of the soak and it fell short of the offered rate with healthy Exports, so the rate is not a valid server result"
            )
        );
        assert_eq!(
            generator_bound_reason(0.5, 64, false, true, Some(1.4), 1.5).as_deref(),
            Some(
                "generator-bound: the generator used 1.4 of 1.5 cores, so the rate is not a valid server result"
            ),
            "a fractional CPU limit can still be reached"
        );
    }

    #[test]
    fn generator_bound_on_workers_needs_them_busy() {
        assert_eq!(
            generator_bound_reason(0.9, 1026, true, true, Some(1.0), 16.0),
            None,
            "workers with idle time did not limit the rate"
        );
    }

    #[test]
    fn soak_falls_short_with_healthy_exports_only_below_its_rate_with_good_exports() {
        let args = production_gate_args();
        // 100 MiB/s offered for 60 s: 6000 MiB if the soak keeps up.
        let mib = 1024 * 1024;
        let gate = |ok, ok_ms, failed, sent_mib: u64| {
            let win = replay_soak(ok, ok_ms, failed, 1500.0, sent_mib * mib, 0, 0, (0, 0, 0));
            win.gate_input(&win.scalars(), 100.0, 60.0)
        };
        let p99 = |ms| Some(ms);
        assert!(fell_short_with_healthy_exports(
            &args,
            &gate(1000, 500.0, 0, 3000),
            p99(500.0)
        ));
        assert!(
            !fell_short_with_healthy_exports(&args, &gate(1000, 500.0, 0, 6000), p99(500.0)),
            "kept up with the offered rate"
        );
        assert!(
            !fell_short_with_healthy_exports(&args, &gate(1000, 500.0, 1000, 3000), p99(1500.0)),
            "half the Exports failed"
        );
        assert!(
            !fell_short_with_healthy_exports(&args, &gate(1000, 3000.0, 0, 3000), p99(3000.0)),
            "Exports over the P99 limit"
        );
        assert!(
            !fell_short_with_healthy_exports(&args, &gate(0, 0.0, 0, 0), None),
            "no Export completed"
        );
    }

    #[test]
    fn workers_fall_short_only_when_the_rate_needs_more_than_the_pool() {
        // 486 MiB/s of 0.95 MiB frames at 2 s per Export needs 1023.2 workers.
        assert!(!workers_short_of_rate(1024, 486.0, 0.95, 2000.0));
        assert!(workers_short_of_rate(1024, 650.0, 0.95, 2000.0));
        assert!(
            !workers_short_of_rate(2000, 650.0, 0.95, 2000.0),
            "a raised floor covers it"
        );
        assert!(
            !workers_short_of_rate(1025, 484.6, 0.95, 2000.0),
            "endpoint rounding is not a cap"
        );
        assert!(!workers_short_of_rate(16, f64::NAN, 0.95, 2000.0));
    }

    #[test]
    fn row_ledger_leaves_out_rejected_rows_and_counts_failed_exports_as_unconfirmed() {
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess;
        let ledger = RowLedger::default();
        let partial = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 3,
                error_message: String::new(),
            }),
        };
        ledger.record(10, &Ok(Response::new(partial)));
        ledger.record(5, &Ok(Response::new(ExportLogsServiceResponse::default())));
        ledger.record(4, &Err(Status::unavailable("down")));
        assert_eq!(ledger.acked.load(Ordering::Relaxed), 12);
        assert_eq!(ledger.unconfirmed.load(Ordering::Relaxed), 4);
    }

    #[test]
    fn soak_mib_must_be_a_finite_rate() -> Result<()> {
        let mut args = base_scenario_config(String::new(), String::new(), 60, 3600).args;
        assert_eq!(fixed_soak_rate(&args)?, None);
        args.soak_mib = 0.4;
        assert_eq!(fixed_soak_rate(&args)?, Some(0.4));
        for bad in [f64::INFINITY, f64::NAN, -5.0] {
            args.soak_mib = bad;
            assert!(fixed_soak_rate(&args).is_err(), "{bad} must be refused");
        }
        Ok(())
    }

    #[test]
    fn process_cpu_seconds_reads_this_process() -> Result<()> {
        if !cfg!(target_os = "linux") {
            return Ok(());
        }
        // The process total includes other test threads, so only the lower bound holds.
        let start = process_cpu_seconds().context("cpu seconds at start")?;
        let spin_until = Instant::now() + Duration::from_millis(400);
        let mut x = 0u64;
        while Instant::now() < spin_until {
            x = std::hint::black_box(x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1));
        }
        let spent = process_cpu_seconds().context("cpu seconds at end")? - start;
        assert!(
            spent >= 0.05,
            "400 ms of spinning read as {spent} CPU seconds"
        );
        Ok(())
    }

    #[test]
    fn row_count_covers_this_runs_timestamps_and_the_where_predicate() {
        let mut args = base_scenario_config(String::new(), String::new(), 60, 3600).args;
        // 2026-12-16T12:00:00Z, shifted one hour back to 11:00, rows from one backfill hour before
        // that (10:00), less the five-minute margin.
        args.backfill_hours = 2;
        args.ingest_time_shift_hours = -1;
        assert_eq!(
            row_count_sql(&args, 1_797_422_400),
            "SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '2026-12-16T09:55:00Z'"
        );
        args.verify_rows_where = " scope_name LIKE 'tenant-%' ".to_string();
        assert_eq!(
            row_count_sql(&args, 1_797_422_400),
            "SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '2026-12-16T09:55:00Z' AND (scope_name LIKE 'tenant-%')"
        );
        // Shifted into the future, replayed rows start tomorrow, but freshness probes carry the
        // current time, so the bound stays at now less the margin.
        args.verify_rows_where = String::new();
        args.backfill_hours = 1;
        args.ingest_time_shift_hours = 24;
        assert_eq!(
            row_count_sql(&args, 1_797_422_400),
            "SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '2026-12-16T11:55:00Z'"
        );
        // Without freshness probes nothing is stamped now, so the bound follows the replay.
        args.freshness_interval_seconds = 0;
        assert_eq!(
            row_count_sql(&args, 1_797_422_400),
            "SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '2026-12-17T11:55:00Z'"
        );
        // Search probes carry the current time too.
        args.search_table = "otel_logs_fts".to_string();
        assert_eq!(
            row_count_sql(&args, 1_797_422_400),
            "SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '2026-12-16T11:55:00Z'"
        );
        args.search_probe_interval_seconds = 0;
        assert_eq!(
            row_count_sql(&args, 1_797_422_400),
            "SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '2026-12-17T11:55:00Z'"
        );
        args.search_table = String::new();
        args.search_probe_interval_seconds = 1;
        // Never before the epoch, like the ingest timestamps.
        args.ingest_time_shift_hours = -4_000_000;
        assert_eq!(
            row_count_sql(&args, 1_797_422_400),
            "SELECT count(*) AS n FROM otel_logs WHERE timestamp >= TIMESTAMP '1970-01-01T00:00:00Z'"
        );
    }

    #[test]
    fn row_check_needs_every_acknowledged_row_visible() {
        let check = |before, after, acked, unconfirmed| RowCheck {
            table_rows_before: before,
            table_rows_after: after,
            acked_rows: acked,
            unconfirmed_rows: unconfirmed,
            ..RowCheck::default()
        };
        assert_eq!(check(100, Some(150), 50, 0).breach(), None);
        assert_eq!(
            check(100, Some(153), 50, 5).breach(),
            None,
            "failed Exports may land"
        );
        assert_eq!(
            check(100, Some(149), 50, 0).breach().as_deref(),
            Some("row check: otel_logs gained 49 rows but the run's Exports acknowledged 50")
        );
        let trailing = RowCheck {
            count_error: "HTTP 500: boom".to_string(),
            ..check(100, Some(149), 50, 0)
        };
        assert_eq!(
            trailing.breach().as_deref(),
            Some(
                "row check: otel_logs gained 49 rows but the run's Exports acknowledged 50 (later counts failed: HTTP 500: boom)"
            )
        );
        assert_eq!(
            check(100, Some(90), 50, 0).breach().as_deref(),
            Some("row check: otel_logs gained -10 rows but the run's Exports acknowledged 50")
        );
        assert_eq!(
            check(100, Some(156), 50, 5).breach(),
            None,
            "rows beyond those sent are duplicates: reported in extra_rows, not a breach"
        );
        let failed = RowCheck {
            count_error: "HTTP 500: boom".to_string(),
            ..check(100, None, 50, 0)
        };
        assert_eq!(
            failed.breach().as_deref(),
            Some("row check: otel_logs was not counted after the run: HTTP 500: boom")
        );
    }

    #[tokio::test]
    async fn scenario_e2e_graceful_cancel_preserves_metrics_and_marks_cancelled() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 1, 30);

        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let cancel = Arc::new(CancelToken::new());
        let cancel_trigger = Arc::clone(&cancel);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2200)).await;
            cancel_trigger.cancel();
        });

        let headline = run_benchmark(&cfg, &ring, cancel).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        assert!(headline.cancelled);
        assert_eq!(headline.cancelled_phase, "soak");
        assert!(!headline.soak_passed);
        assert!(
            headline
                .soak_breach_reason
                .starts_with("run cancelled during the soak"),
            "{}",
            headline.soak_breach_reason
        );
        assert!(headline.tb_per_day_per_unit > 0.0);
        assert!(headline.soak_duration_seconds < 10.0);

        let pushed = lock_unpoisoned(&srv.metrics_reqs);
        let last = pushed.last().context("final cancelled metrics push")?;
        let cancelled_metric = last.resource_metrics[0].scope_metrics[0]
            .metrics
            .iter()
            .find(|m| m.name == "log_ingest_query_cancelled")
            .context("log_ingest_query_cancelled metric")?;
        let val = match cancelled_metric.data.as_ref() {
            Some(metric::Data::Gauge(g)) => match g.data_points[0].value.as_ref() {
                Some(number_data_point::Value::AsDouble(v)) => *v,
                other => anyhow::bail!("unexpected cancelled value {other:?}"),
            },
            other => anyhow::bail!("unexpected metric data {other:?}"),
        };
        assert!((val - 1.0).abs() < f64::EPSILON);

        let soak_metric = last.resource_metrics[0].scope_metrics[0]
            .metrics
            .iter()
            .find(|m| m.name == "log_ingest_query_soak_tb_per_day_per_unit")
            .context("soak gauge")?;
        let has_cancelled_true = match soak_metric.data.as_ref() {
            Some(metric::Data::Gauge(g)) => g.data_points[0].attributes.iter().any(|kv| {
                kv.key == "cancelled"
                    && matches!(
                        kv.value.as_ref().and_then(|v| v.value.as_ref()),
                        Some(any_value::Value::StringValue(s)) if s == "true"
                    )
            }),
            _ => false,
        };
        assert!(has_cancelled_true, "soak gauge must carry cancelled=true");
        Ok(())
    }

    #[tokio::test]
    async fn scenario_spreads_ingest_workers_evenly_across_endpoints() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let mut sinks = Vec::new();
        for _ in 0..3 {
            sinks.push(start_holding_server(Duration::from_millis(300)).await?);
        }
        let mut cfg = base_scenario_config(String::new(), srv.http_ep.clone(), 1, 1);
        cfg.args.flight_endpoint = sinks.iter().map(|(ep, _, _)| ep.clone()).collect();
        cfg.args.ingest_workers = 16;
        cfg.args.grpc_conns = 2;
        cfg.args.query_qps = 0.0;
        cfg.args.freshness_interval_seconds = 0;
        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        // At a 100 ms latency budget, 17.5 frames per 100 ms need 18 workers: 6 per endpoint.
        cfg.args.max_ingest_p99_ms = 100.0;
        #[expect(clippy::cast_precision_loss, reason = "test ring sizes fit in f64")]
        let frame_mib = ring.total_raw_bytes as f64 / ring.frames.len() as f64 / (1024.0 * 1024.0);
        cfg.ramp_steps_mib = vec![17.5 * frame_mib / 0.1];

        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();
        for (_, _, handle) in &sinks {
            handle.abort();
        }

        // Each export is held long enough that every worker assigned to an endpoint is in
        // flight there at once, and the workers are busy for most of the step.
        assert_eq!(headline.ramp_steps[0].ingest_workers, 18);
        assert!(
            headline.ramp_steps[0].ingest_worker_utilization > 0.5,
            "{:?}",
            headline.ramp_steps[0]
        );
        for (ep, peak, _) in &sinks {
            assert_eq!(
                peak.load(Ordering::SeqCst),
                6,
                "peak exports in flight at {ep}"
            );
        }
        let summary: Vec<(String, usize, u64)> = headline
            .endpoints
            .iter()
            .map(|e| (e.endpoint.clone(), e.ingest_workers, e.ingest_errors))
            .collect();
        let expected: Vec<(String, usize, u64)> =
            sinks.iter().map(|(ep, _, _)| (ep.clone(), 6, 0)).collect();
        assert_eq!(summary, expected);
        assert!(headline.endpoints.iter().all(|e| e.rows > 0));

        let pushed = lock_unpoisoned(&srv.metrics_reqs);
        let last = pushed.last().context("final metrics push")?;
        for name in [
            "log_ingest_query_rows_total",
            "log_ingest_query_raw_bytes_total",
            "log_ingest_query_ingest_errors_total",
            "log_ingest_query_ingest_duration_ms",
        ] {
            let metric = last.resource_metrics[0].scope_metrics[0]
                .metrics
                .iter()
                .find(|m| m.name == name)
                .with_context(|| format!("metric {name}"))?;
            let attrs: Vec<&Vec<KeyValue>> = match metric.data.as_ref() {
                Some(metric::Data::Sum(sum)) => {
                    sum.data_points.iter().map(|p| &p.attributes).collect()
                }
                Some(metric::Data::Histogram(h)) => {
                    h.data_points.iter().map(|p| &p.attributes).collect()
                }
                other => anyhow::bail!("unexpected data for {name}: {other:?}"),
            };
            let mut points: Vec<Vec<(&str, &str)>> = attrs
                .iter()
                .map(|a| {
                    let mut kvs: Vec<(&str, &str)> = a
                        .iter()
                        .map(|kv| {
                            let val = match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                                Some(any_value::Value::StringValue(s)) => s.as_str(),
                                _ => "",
                            };
                            (kv.key.as_str(), val)
                        })
                        .collect();
                    kvs.sort_unstable();
                    kvs
                })
                .collect();
            points.sort();
            let mut want = Vec::new();
            for (ep, _, _) in &sinks {
                let endpoint = ("endpoint", ep.as_str());
                for phase in [("phase", "ramp"), ("phase", "soak")] {
                    if name == "log_ingest_query_ingest_errors_total" {
                        for kind in ["timeout", "error"] {
                            want.push(vec![endpoint, ("kind", kind), phase]);
                        }
                    } else {
                        want.push(vec![endpoint, phase]);
                    }
                }
            }
            want.sort();
            assert_eq!(points, want, "data point attributes on {name}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn scenario_splits_offered_rate_evenly_across_endpoints() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        // A 400 ms latency budget keeps the pool at 36 workers, 12 per endpoint. The last endpoint
        // holds each export for 200 ms: its 12 workers can take 60 exports/s, twice its share of
        // the offered rate, but far less than the two instant endpoints.
        let mut sinks = Vec::new();
        for hold_ms in [0, 0, 200] {
            sinks.push(start_holding_server(Duration::from_millis(hold_ms)).await?);
        }
        let mut cfg = base_scenario_config(String::new(), srv.http_ep.clone(), 1, 3);
        cfg.args.flight_endpoint = sinks.iter().map(|(ep, _, _)| ep.clone()).collect();
        cfg.args.ingest_workers = 36;
        cfg.args.max_ingest_p99_ms = 400.0;
        cfg.args.grpc_conns = 1;
        cfg.args.query_qps = 0.0;
        cfg.args.freshness_interval_seconds = 0;
        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let frame_raw_bytes = ring.frames[0].raw_bytes;
        assert!(ring.frames.iter().all(|f| f.raw_bytes == frame_raw_bytes));
        // 30 exports/s per endpoint.
        #[expect(clippy::cast_precision_loss, reason = "test frame size fits in f64")]
        let total_mib = 3.0 * 30.0 * frame_raw_bytes as f64 / (1024.0 * 1024.0);
        cfg.ramp_steps_mib = vec![total_mib];

        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();
        for (_, _, handle) in &sinks {
            handle.abort();
        }

        assert_eq!(headline.ingest_workers, 36);
        let total: u64 = headline.endpoints.iter().map(|e| e.rows).sum();
        assert!(total > 0);
        for e in &headline.endpoints {
            #[expect(clippy::cast_precision_loss, reason = "row counts fit in f64")]
            let share = e.rows as f64 / total as f64;
            assert!(
                (share - 1.0 / 3.0).abs() < 0.04,
                "endpoint {} got {share:.3} of {total} rows: {:?}",
                e.endpoint,
                headline.endpoints
            );
        }
        Ok(())
    }

    #[test]
    fn tenant_pool_single_block_preserves_picks() -> Result<()> {
        let mut args = base_scenario_config(String::new(), String::new(), 1, 1).args;
        args.tenants = 32;
        let zipf = TenantPool::from_args(&args)?.context("zipf pool")?;
        args.tenant_distribution = TenantDistribution::Uniform;
        let uniform = TenantPool::from_args(&args)?.context("uniform pool")?;

        for (seq, salt, zipf_name, uniform_name) in [
            (0, INGEST_TENANT_SALT, "tenant-03", "tenant-21"),
            (42, QUERY_TENANT_SALT, "tenant-29", "tenant-22"),
            (1, FRESHNESS_TENANT_SALT, "tenant-01", "tenant-27"),
            (u64::MAX, SEARCH_PROBE_TENANT_SALT, "tenant-06", "tenant-32"),
        ] {
            assert_eq!(zipf.pick(seq, salt), zipf_name);
            assert_eq!(uniform.pick(seq, salt), uniform_name);
        }
        Ok(())
    }

    #[test]
    fn tenant_pool_rejects_zero_blocks() -> Result<()> {
        let args = ScenarioArgs::try_parse_from(["scenario", "--tenant-blocks", "0"])?;
        let err = TenantPool::from_args(&args).expect_err("zero blocks must be rejected");
        assert_eq!(err.to_string(), "--tenant-blocks must be at least 1");
        Ok(())
    }

    #[test]
    fn tenant_pool_splits_traffic_evenly_with_zipf_skew_in_each_block() -> Result<()> {
        let mut args = base_scenario_config(String::new(), String::new(), 1, 1).args;
        args.tenants = 32;
        let single = TenantPool::from_args(&args)?.context("single block")?;
        args.tenant_blocks = 3;
        let blocked = TenantPool::from_args(&args)?.context("three blocks")?;

        let mut counts = HashMap::new();
        let mut single_top = 0u32;
        for seq in 0..300_000 {
            *counts
                .entry(blocked.pick(seq, INGEST_TENANT_SALT))
                .or_insert(0u32) += 1;
            single_top += u32::from(single.pick(seq, INGEST_TENANT_SALT) == "tenant-01");
        }
        assert_eq!(counts.len(), 96);
        let single_share = f64::from(single_top) / 300_000.0;
        for first in [1, 33, 65] {
            let total: u32 = (first..first + 32)
                .map(|id| counts[format!("tenant-{id:02}").as_str()])
                .sum();
            assert!(
                (98_000..=102_000).contains(&total),
                "block starting at {first} got {total} picks"
            );
            let top = counts[format!("tenant-{first:02}").as_str()];
            let share = f64::from(top) / f64::from(total);
            assert!(
                (share - single_share).abs() < 0.005,
                "tenant {first} share {share} vs {single_share}"
            );
        }
        Ok(())
    }

    #[test]
    fn tenant_pool_zipf_and_uniform_and_column_validation() -> Result<()> {
        let mut cfg = base_scenario_config(
            "127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
            1,
            1,
        );
        cfg.args.tenants = 32;
        cfg.args.tenant_column = "tenant_id".to_string();
        assert!(
            TenantPool::from_args(&cfg.args).is_err(),
            "unsupported tenant column must be rejected"
        );

        cfg.args.tenant_column = "scope_name".to_string();
        cfg.args.tenant_distribution = TenantDistribution::Zipf;
        let zipf = TenantPool::from_args(&cfg.args)?.context("zipf pool")?;
        let mut counts: HashMap<&str, u64> = HashMap::new();
        for seq in 0..10_000u64 {
            *counts
                .entry(zipf.pick(seq, INGEST_TENANT_SALT))
                .or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 32, "all 32 tenants must be sampled");
        let top = counts["tenant-01"];
        let tail = counts["tenant-32"];
        assert!(
            top > tail * 5,
            "zipf top tenant ({top}) must dominate tail ({tail})"
        );

        cfg.args.tenant_distribution = TenantDistribution::Uniform;
        let uniform = TenantPool::from_args(&cfg.args)?.context("uniform pool")?;
        let mut ucounts: HashMap<&str, u64> = HashMap::new();
        for seq in 0..32_000u64 {
            *ucounts
                .entry(uniform.pick(seq, QUERY_TENANT_SALT))
                .or_insert(0) += 1;
        }
        assert_eq!(ucounts.len(), 32);
        assert!(
            ucounts.values().all(|&c| (850..=1150).contains(&c)),
            "uniform hashed distribution out of expected band: {ucounts:?}"
        );
        // Salt decorrelates uniform picks from raw sequence modulo.
        assert_ne!(
            (0..16u64)
                .map(|s| uniform.pick(s, INGEST_TENANT_SALT))
                .collect::<Vec<_>>(),
            (0..16u64)
                .map(|s| uniform.pick(s, QUERY_TENANT_SALT))
                .collect::<Vec<_>>()
        );

        // Every query, full-text searches included, carries the tenant predicate, and fetches
        // and searches select scope_name.
        let ring = build_synthetic_ring();
        let scope = zipf.scope("tenant-07");
        for spec in SCENARIO_QUERY_MIX.iter().chain(SEARCH_QUERY_MIX) {
            let sql = build_scenario_sql(spec, 3, &ring, Some(scope), "otel_logs_fts")?;
            assert!(
                sql.contains("WHERE scope_name = 'tenant-07' AND "),
                "{} missing tenant predicate: {sql}",
                spec.name
            );
            if spec.family == "search" {
                assert!(
                    sql.contains(" FROM text_search(otel_logs_fts, '"),
                    "{} must search --search-table: {sql}",
                    spec.name
                );
            }
            if matches!(spec.family, "fetch" | "search") {
                assert!(
                    sql.starts_with("SELECT timestamp, scope_name,"),
                    "{} must project scope_name for leak checks: {sql}",
                    spec.name
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn scenario_e2e_multi_tenant_scoping() -> Result<()> {
        let srv = start_mock_servers(true, 0).await?;
        let mut cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 1, 2);
        cfg.args.tenants = 32;
        cfg.args.tenant_blocks = 4;
        cfg.args.tenant_column = "scope_name".to_string();
        cfg.args.tenant_distribution = TenantDistribution::Zipf;
        cfg.args.query_qps = 20.0;
        cfg.tenant_pool = TenantPool::from_args(&cfg.args)?;

        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        assert_eq!(headline.tenants, 128);
        assert_eq!(headline.tenant_blocks, 4);
        assert_eq!(headline.tenant_column, "scope_name");
        assert_eq!(headline.tenant_distribution, "zipf");
        assert_eq!(headline.query_errors, 0);
        assert_eq!(headline.cross_tenant_leaks, 0);
        assert!(headline.freshness_samples > 0);
        assert_eq!(
            srv.empty_scopes.load(Ordering::Relaxed),
            0,
            "all multi-tenant batches and probes must stamp ScopeLogs.scope.name"
        );
        let scopes = lock_unpoisoned(&srv.seen_scopes);
        assert!(!scopes.is_empty());
        assert!(
            scopes
                .iter()
                .all(|s| s.starts_with("tenant-") && s.len() == "tenant-001".len()),
            "unexpected scopes: {scopes:?}"
        );
        drop(scopes);
        let queries = lock_unpoisoned(&srv.seen_queries);
        assert!(!queries.is_empty());
        assert!(
            queries
                .iter()
                .all(|q| q.contains("WHERE scope_name = 'tenant-")),
            "every query and probe must carry single-tenant WHERE scope_name = '...'"
        );
        drop(queries);
        let pushed = lock_unpoisoned(&srv.metrics_reqs);
        let last = pushed.last().context("final multi-tenant metrics push")?;
        assert!(
            last.resource_metrics[0].scope_metrics[0]
                .metrics
                .iter()
                .any(|m| m.name == "log_ingest_query_cross_tenant_leaks_total"),
            "multi-tenant run must publish cross_tenant_leaks metric"
        );
        Ok(())
    }

    #[tokio::test]
    async fn scenario_e2e_cross_tenant_leak_detected() -> Result<()> {
        let leak_srv = start_mock_servers(true, 1).await?;
        let mut leak_cfg = base_scenario_config(leak_srv.grpc_ep, leak_srv.http_ep, 1, 1);
        leak_cfg.args.tenants = 8;
        leak_cfg.args.tenant_column = "scope_name".to_string();
        leak_cfg.args.tenant_distribution = TenantDistribution::Uniform;
        leak_cfg.args.query_qps = 40.0;
        leak_cfg.tenant_pool = TenantPool::from_args(&leak_cfg.args)?;

        let leak_ring = Arc::new(load_scenario_corpus(&leak_cfg).await?);
        let leak_headline =
            run_benchmark(&leak_cfg, &leak_ring, Arc::new(CancelToken::new())).await?;
        leak_srv.grpc_handle.abort();
        leak_srv.http_handle.abort();

        assert_eq!(
            leak_headline.cross_tenant_leaks, 1,
            "leaked rows from another tenant must be counted"
        );
        assert!(
            !leak_headline.ramp_steps[0].passed
                && leak_headline.ramp_steps[0]
                    .breach_reason
                    .contains("cross-tenant leaks detected"),
            "cross-tenant leak must fail the ramp step SLA: {:?}",
            leak_headline.ramp_steps[0]
        );
        assert!(
            !leak_headline.soak_passed
                && leak_headline
                    .soak_breach_reason
                    .contains("cross-tenant leaks detected: 1"),
            "a leak during the ramp must fail the soak: {}",
            leak_headline.soak_breach_reason
        );
        Ok(())
    }

    /// Rejects every Export with `UNAVAILABLE` after holding it for `hold`.
    struct FailingLogsServer {
        hold: Duration,
    }

    #[tonic::async_trait]
    impl LogsService for FailingLogsServer {
        async fn export(
            &self,
            _request: Request<ExportLogsServiceRequest>,
        ) -> std::result::Result<Response<ExportLogsServiceResponse>, Status> {
            tokio::time::sleep(self.hold).await;
            Err(Status::unavailable("sink stalled"))
        }
    }

    #[tokio::test]
    async fn failed_exports_enter_latency_stall_and_error_kinds() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let lis = TcpListener::bind("127.0.0.1:0").await?;
        let grpc_ep = format!("{}", lis.local_addr()?);
        let sink = tokio::spawn(async move {
            let incoming = futures::stream::unfold(lis, |lis| async move {
                let res = lis.accept().await.map(|(s, _)| s);
                Some((res, lis))
            });
            let _ = Server::builder()
                .add_service(
                    LogsServiceServer::new(FailingLogsServer {
                        hold: Duration::from_millis(50),
                    })
                    .accept_compressed(CompressionEncoding::Gzip)
                    .max_decoding_message_size(MAX_GRPC_MSG_BYTES),
                )
                .serve_with_incoming(incoming)
                .await;
        });
        let mut cfg = base_scenario_config(grpc_ep, srv.http_ep.clone(), 1, 1);
        cfg.args.query_qps = 0.0;
        cfg.args.freshness_interval_seconds = 0;
        cfg.args.ingest_workers = 2;
        cfg.args.max_ingest_p99_ms = 1.0;
        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();
        sink.abort();

        assert_eq!(headline.schema_version, 2);
        assert!(headline.ingest_latency_includes_failed);
        let step = &headline.ramp_steps[0];
        assert!(step.ingest_errors > 0 && step.ingest_errors == step.ingest_requests);
        assert!(
            step.ingest_p99_ms.is_some_and(|p| p >= 50.0),
            "failed exports must enter the step's latency percentiles: {step:?}"
        );
        assert!(headline.ingest_errors > 0);
        assert_eq!(headline.ingest_errors, headline.ingest_requests);
        assert!(headline.ingest_p99_ms.is_some_and(|p| p >= 50.0));
        assert!(headline.ingest_p999_ms.is_some_and(|p| p >= 50.0));
        #[expect(clippy::cast_precision_loss, reason = "test counts fit in f64")]
        let min_stall = headline.ingest_errors as f64 * 0.05;
        assert!(
            headline.ingest_stall_seconds >= min_stall - 0.01,
            "stall {} < {min_stall}",
            headline.ingest_stall_seconds
        );
        assert!(
            (headline.ingest_stall_ratio - 1.0).abs() < f64::EPSILON,
            "{}",
            headline.ingest_stall_ratio
        );

        let kinds: Vec<&String> = headline.ingest_error_kinds.keys().collect();
        assert_eq!(kinds, vec!["Unavailable: sink stalled"]);
        let kind = &headline.ingest_error_kinds["Unavailable: sink stalled"];
        assert_eq!(kind.count, step.ingest_errors + headline.ingest_errors);
        assert!(kind.first_offset_seconds <= kind.last_offset_seconds);
        assert!(
            headline
                .soak_start_offset_seconds
                .is_some_and(|soak| kind.last_offset_seconds >= soak)
        );
        assert_eq!(kind.example, "Unavailable: sink stalled");

        assert!(!headline.soak_passed);
        assert!(
            headline
                .soak_breach_reason
                .starts_with("ingest error ratio 1.0000 > 0.0500; achieved 0.00 MiB/s < 50% of"),
            "{}",
            headline.soak_breach_reason
        );
        assert!(
            headline.soak_breach_reason.contains("ingest p99 "),
            "the soak gates on the ingest P99 too: {}",
            headline.soak_breach_reason
        );
        Ok(())
    }

    fn check_error_metric(
        registry: &MetricsRegistry,
        name: &str,
        phase: &str,
        total: i64,
        timeouts: i64,
    ) -> Result<()> {
        let request = registry.build_otlp_request(now_unix_nanos());
        let metrics = &request.resource_metrics[0].scope_metrics[0].metrics;
        let metric = metrics
            .iter()
            .find(|m| m.name == name)
            .context("error counter")?;
        let Some(metric::Data::Sum(sum)) = &metric.data else {
            anyhow::bail!("{name} is not a sum");
        };
        assert_eq!(sum.data_points.len(), 4, "{name}");
        for p in ["ramp", "soak"] {
            let count = |kind| -> Result<i64> {
                let point = sum
                    .data_points
                    .iter()
                    .find(|dp| {
                        dp.attributes.contains(&kv_str("phase", p))
                            && dp.attributes.contains(&kv_str("kind", kind))
                    })
                    .with_context(|| format!("{name} {p} {kind}"))?;
                let Some(number_data_point::Value::AsInt(n)) = point.value else {
                    anyhow::bail!("{name} is not an integer counter");
                };
                Ok(n)
            };
            let timeout = count("timeout")?;
            assert_eq!(timeout, if p == phase { timeouts } else { 0 }, "{name} {p}");
            assert_eq!(
                timeout + count("error")?,
                if p == phase { total } else { 0 },
                "{name} {p}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn query_errors_keep_their_root_cause() -> Result<()> {
        let app = Router::new()
            .route(
                "/slow/v1/sql",
                post(|| async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    "[]"
                }),
            )
            .route(
                "/oom/v1/sql",
                post(|| async {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Resources exhausted: Failed to allocate 10485760 bytes",
                    )
                }),
            );
        let http_lis = TcpListener::bind("127.0.0.1:0").await?;
        let http_addr = http_lis.local_addr()?;
        let http = tokio::spawn(async move {
            let _ = axum::serve(http_lis, app).await;
        });
        // Accepts each connection, reads the request, then closes without answering.
        let closing = TcpListener::bind("127.0.0.1:0").await?;
        let closing_addr = closing.local_addr()?;
        let close_server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = closing.accept().await {
                let mut buf = [0u8; 1024];
                let _ = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
                drop(sock);
            }
        });
        let client = reqwest::Client::new();
        let registry = MetricsRegistry::new(BTreeMap::new(), 1.0, 1.0, false, &[], &[]);
        let run = |endpoint: String| {
            let client = client.clone();
            let metrics = &registry;
            async move {
                let res = execute_sql(
                    &client,
                    &endpoint,
                    "",
                    "SELECT 1",
                    Duration::from_millis(200),
                    None,
                )
                .await;
                metrics.record_query("soak", "count", &res);
                res.err.context("query must fail")
            }
        };

        let name = "log_ingest_query_query_errors_total";
        let timeout = run(format!("http://{http_addr}/slow")).await?;
        check_error_metric(&registry, name, "soak", 1, 1)?;
        assert_eq!(timeout.kind, "timeout: operation timed out");
        assert!(
            timeout.message.ends_with(": operation timed out"),
            "{}",
            timeout.message
        );

        let closed = run(format!("http://{closing_addr}")).await?;
        assert_eq!(
            closed.kind, "request: connection closed before message completed",
            "{}",
            closed.message
        );

        let oom = run(format!("http://{http_addr}/oom")).await?;
        assert_eq!(
            oom.kind,
            "HTTP 500: Resources exhausted: Failed to allocate N bytes"
        );
        assert_eq!(
            oom.message,
            "HTTP 500: Resources exhausted: Failed to allocate 10485760 bytes"
        );

        check_error_metric(&registry, name, "soak", 3, 1)?;

        let kinds = ErrorKinds::new(Instant::now());
        for i in 0..(MAX_ERROR_KINDS + 3) {
            kinds.record(&ScenarioError::other(
                &format!("kind-{i:03}"),
                "boom".to_string(),
            ));
        }
        kinds.record(&timeout);
        kinds.record(&timeout);
        let snap = kinds.snapshot();
        assert_eq!(snap.len(), MAX_ERROR_KINDS + 1);
        assert_eq!(snap["other"].count, 5);
        http.abort();
        close_server.abort();
        Ok(())
    }

    #[test]
    fn ingest_error_metric_counts_only_client_deadlines_as_timeouts() -> Result<()> {
        let registry =
            MetricsRegistry::new(BTreeMap::new(), 1.0, 1.0, false, &["sink".into()], &[]);
        let deadline =
            ScenarioError::from_status(&Status::from_error(Box::new(tonic::TimeoutExpired(()))));
        assert_eq!(deadline.kind, "Cancelled: Timeout expired");
        let name = "log_ingest_query_ingest_errors_total";
        registry.record_ingest(0, "ramp", 0, 0, 0.0, Some(deadline.metric_kind));
        check_error_metric(&registry, name, "ramp", 1, 1)?;

        for status in [
            Status::from_error(Box::new(std::io::Error::from(std::io::ErrorKind::TimedOut))),
            Status::cancelled("Timeout expired"),
        ] {
            let err = ScenarioError::from_status(&status);
            registry.record_ingest(0, "ramp", 0, 0, 0.0, Some(err.metric_kind));
        }
        check_error_metric(&registry, name, "ramp", 3, 1)
    }

    fn production_gate_args() -> ScenarioArgs {
        let mut args = base_scenario_config(String::new(), String::new(), 60, 3600).args;
        args.max_ingest_error_ratio = 0.005;
        args.min_achieved_ratio = 0.85;
        args.max_query_drop_ratio = 0.05;
        args.min_freshness_coverage = 0.9;
        args.max_ingest_p99_ms = 2000.0;
        args
    }

    /// Records a soak with the given outcome counts into a fresh window. Every successful export
    /// takes `ok_ms`, every failed one `failed_ms`; `raw_bytes` is the soak's acknowledged total.
    #[expect(
        clippy::too_many_arguments,
        reason = "one argument per replayed counter"
    )]
    fn replay_soak(
        ok: u64,
        ok_ms: f64,
        failed: u64,
        failed_ms: f64,
        raw_bytes: u64,
        query_offered: u64,
        query_dropped: u64,
        freshness: (u64, u64, u64),
    ) -> WindowCounters {
        let win = WindowCounters::new();
        for i in 0..ok {
            win.record_ingest(1, if i == 0 { raw_bytes } else { 0 }, ok_ms, true);
        }
        for _ in 0..failed {
            win.record_ingest(0, 0, failed_ms, false);
        }
        for i in 0..query_offered {
            win.record_query_offered();
            if i < query_dropped {
                win.record_query_dropped();
            }
        }
        let (samples, errors, skipped) = freshness;
        for _ in 0..samples {
            win.record_freshness(500.0, true);
        }
        for _ in 0..errors {
            win.record_freshness(30_000.0, false);
        }
        win.record_freshness_skipped(skipped);
        win
    }

    #[test]
    fn live_runs_fail_the_soak_and_step_gates_with_their_causes() {
        let args = production_gate_args();

        // The counts each run recorded. Their runner did not count skipped probe times, so the
        // freshness coverage here is an upper bound.
        // Run 49345569617 (`recommended`): 1,848 of 1,955 soak exports timed out, 0.03 MiB/s
        // of 5 offered, one of 277 freshness probes became visible.
        let soak = replay_soak(
            107,
            500.0,
            1848,
            29_925.0,
            115_116_542,
            7200,
            0,
            (1, 276, 0),
        );
        let gate = soak.gate_input(&soak.scalars(), 5.0, 3600.0);
        assert_eq!(
            load_gate_breaches(&args, &gate),
            vec![
                "ingest error ratio 0.9453 > 0.0050",
                "achieved 0.03 MiB/s < 85% of 5.00 MiB/s offered",
                "freshness coverage 0.0036 < 0.90 (1 of 277 probes visible)",
            ]
        );
        // Its ramp step 1: 16 of 16 exports timed out at 30 s. The step's Export p99 was empty.
        let cfg = ScenarioConfig {
            args: args.clone(),
            ..base_scenario_config(String::new(), String::new(), 60, 3600)
        };
        let step_win = replay_soak(0, 0.0, 16, 30_000.0, 0, 0, 0, (0, 0, 0));
        let step = evaluate_step_sla(&cfg, 0, 5.0, 60.0, &step_win, 16);
        assert_eq!(
            step.breach_reason,
            "ingest error ratio 1.0000 > 0.0050; achieved 0.00 MiB/s < 85% of 5.00 MiB/s offered; ingest p99 30000.0 ms > 2000 ms"
        );
        assert!((step.ingest_stall_seconds - 480.0).abs() < f64::EPSILON);
        assert!(!step.generator_saturated);

        // Run 49345067659 (`experiment-dev`): 796 of 189,884 soak exports timed out at 30 s,
        // 49.77 MiB/s of 75 offered, 1,934 of 7,200 queries dropped, 814 of 838 probes visible.
        let soak = replay_soak(
            189_088,
            178.0,
            796,
            30_000.0,
            187_870_618_893,
            7200,
            1934,
            (814, 24, 0),
        );
        let gate = soak.gate_input(&soak.scalars(), 75.0, 3600.0);
        assert_eq!(
            load_gate_breaches(&args, &gate),
            vec![
                "achieved 49.77 MiB/s < 85% of 75.00 MiB/s offered",
                "query drop ratio 0.2686 > 0.0500 (1934 of 7200 offered)",
            ]
        );
        assert_eq!(gate.freshness_coverage().map(round4), Some(0.9714));
        let s = soak.scalars();
        // 41% of the 16 workers' time, and of the time all Exports took, was spent in timeouts.
        assert!((worker_utilization(s.ingest_stall_ms, 16, 3600.0) - 0.4146).abs() < 1e-9);
        assert!((s.ingest_stall_ms / s.ingest_busy_ms - 0.4150).abs() < 1e-4);

        // Every query of a window failed.
        let all_failed = WindowGateInput {
            query_requests: 40,
            query_errors: 40,
            ..gate
        };
        assert!(
            load_gate_breaches(&args, &all_failed)
                .contains(&"no SQL query succeeded (40 failed)".to_string())
        );
        assert_eq!(soak.ingest_hist.percentile(0.99), Some(178.0));
        assert_eq!(soak.ingest_hist.percentile(0.999), Some(30_000.0));
    }

    #[test]
    fn step_reports_generator_saturation() {
        let cfg = ScenarioConfig {
            args: production_gate_args(),
            ..base_scenario_config(String::new(), String::new(), 60, 3600)
        };
        // 16 workers each busy for the whole 60 s step with 229 ms exports.
        let win = replay_soak(4184, 229.0, 0, 0.0, 4184 * 1_000_000, 0, 0, (0, 0, 0));
        let step = evaluate_step_sla(&cfg, 5, 125.0, 60.0, &win, 16);
        assert!(step.generator_saturated, "{step:?}");
        assert!(step.ingest_worker_utilization > 0.99);
        let idle = replay_soak(4184, 50.0, 0, 0.0, 4184 * 1_000_000, 0, 0, (0, 0, 0));
        assert!(!evaluate_step_sla(&cfg, 5, 125.0, 60.0, &idle, 16).generator_saturated);
    }

    #[test]
    fn error_kinds_fold_numbers_and_ids() {
        let timeout = |id: &str| {
            error_kind_text(&format!(
                "Query {id} exceeded the configured timeout of 30s and was cancelled. \
                 Increase 'runtime.query.timeout' or optimize the query."
            ))
        };
        let kind = timeout("0b7f6a2e-3c1d-4e5f-9a8b-7c6d5e4f3a2b");
        assert_eq!(kind, timeout("f3e2d1c0-b9a8-4765-8432-10fedcba9876"));
        assert_eq!(
            kind,
            "Query N-N-N-N-N exceeded the configured timeout of Ns and was cancelled. Increas"
        );
        assert_eq!(
            error_kind_text("request req-0b7f6a2e-3c1d timed out"),
            error_kind_text("request req-f3e2d1c0-b9a8 timed out")
        );
        assert_eq!(
            error_kind_text("Failed to allocate 1048576 bytes for batch 12"),
            "Failed to allocate N bytes for batch N"
        );
    }

    #[test]
    fn ingest_timestamps_backfill_whole_hours_and_shift() {
        let hour = 3_600_000_000_000;
        let now = 1_000 * hour;
        assert_eq!(ingest_timestamp_ns(now, 5, 1, 0), now);
        assert_eq!(ingest_timestamp_ns(now, 5, 0, 0), now);
        // Every frame of a 4-frame ring reaches each of 8 hours.
        for frame in 0..4 {
            let mut hours = [0u32; 8];
            for i in (frame..4_000).step_by(4) {
                let back = now - ingest_timestamp_ns(now, i, 8, 0);
                assert_eq!(back % hour, 0);
                hours[usize::try_from(back / hour).expect("hour index")] += 1;
            }
            assert!(hours.iter().all(|&n| n > 80), "{hours:?}");
        }
        assert_eq!(ingest_timestamp_ns(now, 0, 1, 24), now + 24 * hour);
        let back = now + 24 * hour - ingest_timestamp_ns(now, 1, 2, 24);
        assert!(back == 0 || back == hour);
        assert_eq!(ingest_timestamp_ns(now, 0, 1, -6), now - 6 * hour);
    }

    #[test]
    fn ingest_workers_scale_with_the_offered_rate() {
        // 125 MiB/s of 0.95 MiB frames within a 2 s mean latency needs 264 workers.
        assert_eq!(ingest_workers_for_rate(16, 1, 125.0, 0.95, 2000.0), 264);
        assert_eq!(ingest_workers_for_rate(16, 1, 5.0, 0.95, 2000.0), 16);
        assert_eq!(ingest_workers_for_rate(16, 3, 5.0, 0.95, 2000.0), 18);
        assert_eq!(
            ingest_workers_for_rate(16, 1, 2500.0, 0.95, 2000.0),
            MAX_INGEST_WORKERS
        );
        assert_eq!(ingest_workers_for_rate(2000, 1, 1.0, 0.95, 2000.0), 2000);
        assert_eq!(ingest_workers_for_rate(16, 1, 125.0, 0.0, 2000.0), 16);
    }

    #[test]
    fn failed_freshness_probes_skip_the_times_they_overran() {
        let interval = Duration::from_secs(3);
        // Ends before the next scheduled time: nothing skipped.
        assert_eq!(
            freshness_schedule_after(4, Duration::from_millis(12_500), interval, false),
            (0, 5)
        );
        // Scheduled at 12 s, failed at 19.5 s: the 15 s and 18 s times passed unprobed.
        assert_eq!(
            freshness_schedule_after(4, Duration::from_millis(19_500), interval, false),
            (2, 7)
        );
        // The same overrun by a probe that became visible only delays the schedule.
        assert_eq!(
            freshness_schedule_after(4, Duration::from_millis(19_500), interval, true),
            (0, 7)
        );
    }

    #[tokio::test]
    async fn timeseries_has_a_row_per_phase_boundary() -> Result<()> {
        let srv = start_mock_servers(false, 0).await?;
        let dir = tempfile::tempdir()?;
        let mut cfg = base_scenario_config(srv.grpc_ep, srv.http_ep, 2, 2);
        cfg.args.summary_path = dir.path().join("summary.json");
        let ring = Arc::new(load_scenario_corpus(&cfg).await?);
        let headline = run_benchmark(&cfg, &ring, Arc::new(CancelToken::new())).await?;
        srv.grpc_handle.abort();
        srv.http_handle.abort();

        let raw = std::fs::read_to_string(dir.path().join("timeseries.jsonl"))?;
        let rows: Vec<serde_json::Value> = raw
            .lines()
            .map(serde_json::from_str)
            .collect::<std::result::Result<_, _>>()?;
        let phases: Vec<&str> = rows.iter().filter_map(|r| r["phase"].as_str()).collect();
        assert_eq!(phases, vec!["ramp", "soak"], "{raw}");
        let total = |key: &str| rows.iter().filter_map(|r| r[key].as_u64()).sum::<u64>();
        assert_eq!(
            total("ingest_requests"),
            headline.ramp_steps[0].ingest_requests + headline.ingest_requests
        );
        assert_eq!(
            total("query_offered"),
            headline.ramp_steps[0].query_offered + headline.query_offered
        );
        assert!(total("query_offered") > 0);
        assert!(
            rows.iter()
                .all(|r| r["duration_seconds"].as_f64() >= Some(1.0))
        );
        assert!(rows[1]["start_offset_seconds"].as_f64() >= rows[0]["duration_seconds"].as_f64());
        Ok(())
    }

    #[test]
    fn the_scenario_label_defaults_to_log_ingest_query_and_can_be_set() -> Result<()> {
        let labels = |extra: &[&str]| -> Result<(String, String)> {
            let args = ScenarioArgs::try_parse_from(["scenario"].iter().chain(extra))?;
            let attrs = resource_attributes(&args);
            Ok((attrs["test_scenario"].clone(), attrs["scenario"].clone()))
        };
        let default = "log-ingest-query".to_string();
        assert_eq!(labels(&[])?, (default.clone(), default));
        let other = "search-freshness".to_string();
        assert_eq!(
            labels(&["--test-scenario", "search-freshness"])?,
            (other.clone(), other)
        );
        Ok(())
    }

    #[test]
    fn timeseries_defaults_beside_the_summary() -> Result<()> {
        let args =
            ScenarioArgs::try_parse_from(["scenario", "--summary-path", "/results/summary.json"])?;
        assert_eq!(
            timeseries_path(&args),
            PathBuf::from("/results/timeseries.jsonl")
        );
        Ok(())
    }

    #[test]
    fn timeseries_rows_end_each_minute_but_not_just_before_a_phase_boundary() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("timeseries.jsonl");
        let series = Timeseries::open(&path, Instant::now());
        let windows = ActiveWindows::new();
        let rows = || -> Result<usize> { Ok(std::fs::read_to_string(&path)?.lines().count()) };
        let record = || windows.current().record_ingest(10, 1024, 5.0, true);

        series.begin(
            &windows,
            Arc::new(WindowCounters::new()),
            Duration::from_secs(122),
        );
        let start = Instant::now();
        record();
        series.tick(&windows, start + Duration::from_secs(30), "ramp", 1.0, 1);
        assert_eq!(rows()?, 0);
        series.tick(&windows, start + Duration::from_secs(61), "ramp", 1.0, 1);
        assert_eq!(rows()?, 1);
        record();
        // The step ends at 122 s: a row ending at 121.5 s would leave a sliver after it.
        series.tick(
            &windows,
            start + Duration::from_millis(121_500),
            "ramp",
            1.0,
            1,
        );
        assert_eq!(rows()?, 1);
        series.end(&windows, "ramp", 1.0, 1);
        assert_eq!(rows()?, 2);

        // Between phases nothing is written.
        record();
        series.tick(&windows, start + Duration::from_secs(300), "ramp", 1.0, 1);
        assert_eq!(rows()?, 2);
        // The next phase drops what was recorded before it began.
        series.begin(
            &windows,
            Arc::new(WindowCounters::new()),
            Duration::from_secs(60),
        );
        series.end(&windows, "soak", 1.0, 1);
        assert_eq!(rows()?, 2);
        Ok(())
    }
}
