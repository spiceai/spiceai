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

//! `read-bench`: a read-only query benchmark of object-native Cayenne on a static `otel_logs`
//! snapshot.
//!
//! `populate` writes the snapshot once: a `RustFS` bucket bind-mounted from `--data-dir`, filled
//! by replaying a log corpus through one `spiced` configured like the `log-ingest-query`
//! scenario, with timestamps spread evenly over whole hours. It waits for compaction to settle,
//! reopens the snapshot to take an inventory, and records the vocabulary and the anchor
//! timestamp the queries use in place of `now()`.
//!
//! `run` measures one storage arm (`cold-s3` or `warm-nvme`) against that snapshot with no
//! ingestion: first-run latency on a freshly started `spiced`, repeated-run percentiles,
//! `/metrics` and S3 request deltas, `EXPLAIN ANALYZE`, and optional CPU profiles.
//!
//! `report` renders the snapshot inventory and two arms' results as Markdown.

use crate::cluster::{NodeHandle, NodeSpec, spawn_node};
use crate::generator::now_unix_nanos;
use crate::s3_proxy::{ClassSnapshot, RustfsOptions, S3Backend, S3ClassSnapshot, S3LatencyMode};
use crate::scenario::{
    INGEST_TENANT_SALT, MAX_GRPC_MSG_BYTES, MixQuery, ScenarioCorpusRing, TenantDistribution,
    TenantPool, build_synthetic_ring, clone_for_replay, load_corpus_from_dir, scenario_mix_queries,
    wait_for_termination_signal,
};
use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand, ValueEnum};
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tonic::codec::CompressionEncoding;
use tonic::transport::Endpoint;

const BUCKET: &str = "read-bench";
const STATE_PREFIX: &str = "state-read-bench/";
/// Credentials of the loopback-only `RustFS` container that holds the snapshot.
const ACCESS_KEY: &str = "readbench";
const SECRET_KEY: &str = "readbench-secret";
const MANIFEST_FILE: &str = "snapshot.json";
const MANIFEST_SCHEMA_VERSION: u32 = 1;
const HOUR_NS: u64 = 3_600_000_000_000;
const FRAME_SALT: u64 = 0x2545_f491_4f6c_dd1d;
/// The fewest attempts a percentile is reported from: ten beyond it.
const P99_MIN_SAMPLES: usize = 1_000;
const P999_MIN_SAMPLES: usize = 10_000;

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[derive(Subcommand)]
pub enum ReadBenchCommand {
    /// Write a static `otel_logs` snapshot into `--data-dir` (once).
    Populate(Box<PopulateArgs>),
    /// Measure one storage arm against the snapshot in `--data-dir`, with no ingestion.
    Run(Box<RunArgs>),
    /// Render the snapshot inventory and two arms' results as Markdown.
    Report(ReportArgs),
}

#[derive(Parser)]
pub struct PopulateArgs {
    /// `spiced` binary.
    #[arg(long, default_value = "target/release/spiced")]
    spiced: PathBuf,

    /// Snapshot root: `rustfs/` (the bucket), `snapshot.json` and node working directories.
    /// Must not hold a snapshot yet.
    #[arg(long)]
    data_dir: PathBuf,

    /// Harvested corpus (`manifest/chunks.jsonl` and `.otlp.zst` chunks) to replay.
    #[arg(long, conflicts_with = "synthetic")]
    corpus_dir: Option<PathBuf>,

    /// Replay the small built-in synthetic corpus instead of `--corpus-dir` (self-tests only).
    #[arg(long)]
    synthetic: bool,

    /// Maximum raw MiB of the corpus to load into the replay ring.
    #[arg(long, default_value_t = 1024)]
    ring_mib: u64,

    /// Raw MiB of log data to write in all, at least. A record's raw bytes are its body, severity
    /// text and attributes, as the scenario counts them; the encoded OTLP requests are smaller.
    #[arg(long, default_value_t = 4096)]
    target_raw_mib: u64,

    /// Tenants stamped into `scope_name` (`tenant-01`..), Zipf-distributed by frame.
    #[arg(long, default_value_t = 32)]
    tenants: usize,

    /// Whole hours the timestamps span, ending at the start of the current hour, so the snapshot
    /// has exactly this many hourly partitions.
    #[arg(long, default_value_t = 2)]
    hours: u64,

    /// Concurrent OTLP Export workers.
    #[arg(long, default_value_t = 32)]
    writers: usize,

    /// OTLP gRPC channels shared by the workers.
    #[arg(long, default_value_t = 4)]
    grpc_conns: usize,

    /// `--cpu-cores` for `spiced`.
    #[arg(long, default_value_t = 16)]
    cpu_cores: usize,

    /// Seconds without a data-file write (PUT or DELETE of a `.vortex` object) before the
    /// snapshot counts as settled.
    #[arg(long, default_value_t = 120)]
    settle_quiet_secs: u64,

    /// Longest wait for the snapshot to settle, over every reopen.
    #[arg(long, default_value_t = 7200)]
    settle_timeout_secs: u64,

    /// Reopens with the scenario's settings after ingest, each until no data file is written for
    /// `--settle-quiet-secs`, to record whether a restart compacts again.
    #[arg(long, default_value_t = 1)]
    reopen_cycles: usize,

    /// Vocabulary index (`seq`) the anchor check builds its queries with.
    #[arg(long, default_value_t = 0)]
    seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Arm {
    /// No warm tier (`cayenne_warm_tier_mb: 0`): every read memory misses goes to S3.
    ColdS3,
    /// A warm tier on local disk, filled by a pre-warm pass and kept across a restart.
    WarmNvme,
}

impl Arm {
    fn as_str(self) -> &'static str {
        match self {
            Self::ColdS3 => "cold-s3",
            Self::WarmNvme => "warm-nvme",
        }
    }
}

#[derive(Parser)]
pub struct RunArgs {
    /// `spiced` binary.
    #[arg(long, default_value = "target/release/spiced")]
    spiced: PathBuf,

    /// Snapshot root written by `read-bench populate`.
    #[arg(long)]
    data_dir: PathBuf,

    /// Storage arm.
    #[arg(long, value_enum)]
    arm: Arm,

    /// Latency the S3 proxy adds to every request (`none`, `<N>ms` or `s3-standard`).
    #[arg(long, default_value = "20ms")]
    s3_latency: String,

    /// Tenants to query (default: the two the snapshot's inventory covers, its first and
    /// sixteenth). Each must have rows in the snapshot.
    #[arg(long, value_delimiter = ',')]
    tenants: Vec<String>,

    /// Only these queries of the mix (default: all 12).
    #[arg(long, value_delimiter = ',')]
    queries: Vec<String>,

    /// Vocabulary index (`seq`) each query's terms and service are picked with.
    #[arg(long, default_value_t = 0)]
    seq: u64,

    /// Timed repetitions of each query in the repeated phase.
    #[arg(long, default_value_t = 200)]
    runs: usize,

    /// Untimed repetitions before the timed ones.
    #[arg(long, default_value_t = 3)]
    warmup: usize,

    /// Concurrent clients in the repeated phase and while profiling.
    #[arg(long, default_value_t = 1)]
    concurrency: usize,

    /// Restart `spiced` before each first run, so every first run starts with empty memory
    /// caches. Without it, first runs follow one another on one process.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    cold_restart_each: bool,

    /// `runtime.params.cayenne_segment_cache_mb` (the hot tier); unset keeps the automatic size.
    #[arg(long)]
    segment_cache_mb: Option<u64>,

    /// `runtime.params.cayenne_warm_tier_mb` for `warm-nvme`.
    #[arg(long, default_value_t = 16_384)]
    warm_tier_mb: u64,

    /// `--cpu-cores` for `spiced`.
    #[arg(long, default_value_t = 16)]
    cpu_cores: usize,

    /// Tenant whose queries get `EXPLAIN ANALYZE` (default: the first of `--tenants`; empty
    /// skips it).
    #[arg(long)]
    explain_tenant: Option<String>,

    /// Queries to CPU-profile with macOS `sample` on the explain tenant, after the timed runs.
    #[arg(long, value_delimiter = ',')]
    profile: Vec<String>,

    /// Seconds each profile samples.
    #[arg(long, default_value_t = 10)]
    profile_secs: u64,

    /// Per-query HTTP timeout in seconds.
    #[arg(long, default_value_t = 300)]
    query_timeout_secs: u64,

    /// Optional rotating multi-tenant / multi-term mix phase on a fresh process (0 disables).
    /// Cycles through Zipf tenants and rotating vocabulary terms with zero warm-up so cache
    /// admission and cross-tenant miss amplification are measured directly.
    #[arg(long, default_value_t = 0)]
    rotating_runs: usize,

    /// Results JSON.
    #[arg(long)]
    out: PathBuf,
}

#[derive(Parser)]
pub struct ReportArgs {
    /// Snapshot root (for `snapshot.json`).
    #[arg(long)]
    data_dir: PathBuf,
    /// `read-bench run` results, one per arm.
    #[arg(required = true)]
    results: Vec<PathBuf>,
}

pub async fn run(cmd: ReadBenchCommand) -> Result<()> {
    match cmd {
        ReadBenchCommand::Populate(args) => until_interrupted(populate(&args)).await,
        ReadBenchCommand::Run(args) => until_interrupted(run_arm(&args)).await,
        ReadBenchCommand::Report(args) => {
            print!("{}", render_report(&args)?);
            Ok(())
        }
    }
}

/// Runs `work` until it ends or the process gets `SIGINT` or `SIGTERM`. A signal drops `work`,
/// which stops `spiced` and removes the `RustFS` container before the process exits; a removal
/// that fails prints its own warning.
async fn until_interrupted(work: impl Future<Output = Result<()>>) -> Result<()> {
    tokio::select! {
        result = work => result,
        () = wait_for_termination_signal() => bail!("interrupted by a signal"),
    }
}

// ---------------------------------------------------------------------------------------------
// Snapshot manifest

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotManifest {
    schema_version: u32,
    created_utc: String,
    spiced_version: String,
    git_sha: String,
    corpus: CorpusInfo,
    config: PopulateConfig,
    window_start_ns: u64,
    window_end_ns: u64,
    ingest: IngestLedger,
    settle: SettleInfo,
    anchor: Anchor,
    vocabulary: Vocabulary,
    inventory: Inventory,
    anchor_checks: Vec<AnchorCheck>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CorpusInfo {
    dir: String,
    synthetic: bool,
    chunks: usize,
    frames: usize,
    ring_rows: u64,
    ring_raw_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PopulateConfig {
    tenants: usize,
    distribution: String,
    hours: u64,
    target_raw_mib: u64,
    writers: usize,
    cpu_cores: usize,
    spicepod: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct IngestLedger {
    frames: u64,
    rows: u64,
    raw_bytes: u64,
    seconds: f64,
    rows_per_tenant: BTreeMap<String, u64>,
    raw_bytes_per_tenant: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SettleInfo {
    seconds_to_visible: f64,
    seconds_to_settle: f64,
    data_writes_after_ingest: ClassSnapshot,
    /// Data-file writes of each reopen-and-settle cycle after ingest, with the scenario's
    /// settings (maintenance on).
    #[serde(default)]
    reopen_cycles: Vec<ClassSnapshot>,
    /// Proxy requests while the snapshot was reopened for the inventory; data-file writes must
    /// be zero for the snapshot to be static.
    reopen_requests: S3ClassSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Anchor {
    /// `MAX(timestamp)` of the snapshot, in the column's unit since the epoch.
    t_max_raw: i64,
    t_max_utc: String,
    column_type: String,
    /// What replaces `now()` in every query.
    expr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Vocabulary {
    services: Vec<String>,
    high_terms: Vec<String>,
    low_terms: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TenantInventory {
    rows: u64,
    body_bytes: u64,
    /// Raw OTLP bytes the populate run sent for the tenant (the generator's ledger).
    raw_bytes_sent: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct FileStats {
    count: usize,
    bytes: u64,
    min: u64,
    p10: u64,
    p50: u64,
    p90: u64,
    max: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct Inventory {
    total_rows: u64,
    /// SQL row count per tenant, against the generator's ledger.
    rows_per_tenant: BTreeMap<String, u64>,
    ledger_matches: bool,
    tenants: BTreeMap<String, TenantInventory>,
    t_min_utc: String,
    t_max_utc: String,
    /// Every `.vortex` object in the bucket, including files compaction replaced that are not
    /// reclaimed yet.
    vortex_files: FileStats,
    /// `.vortex` objects per directory under `data/`.
    files_by_partition: BTreeMap<String, FileStats>,
    /// Rows by `severity_text`, whole table.
    severity: BTreeMap<String, u64>,
    /// For each queried tenant, rows in the anchored last hour matching each `LIKE` term and
    /// service the queries pick with `--seq`, and the tenant's distinct services in that hour.
    term_hits: BTreeMap<String, BTreeMap<String, u64>>,
    /// Live files the engine scans for the whole table (`files_scanned` of `EXPLAIN`).
    live_files: u64,
    /// Live files per hourly partition, by the hour's start (UTC).
    live_files_by_hour: BTreeMap<String, u64>,
    other_objects: usize,
    other_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct AnchorCheck {
    query: String,
    tenant: String,
    /// The `now()` and anchored logical plans (constant folding, coercion, pushed-down filters)
    /// are the same once literal values are masked.
    plans_match: bool,
    /// The physical plans also match. They may not: `now()` is later than `MAX(timestamp)`,
    /// so its window prunes to fewer files, which can change partitioning.
    #[serde(default)]
    physical_match: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    now_plan: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    anchored_plan: String,
}

/// Holds `<data-dir>/.lock` exclusively: two invocations on one directory would start two
/// `RustFS` servers on the same files.
fn lock_data_dir(data_dir: &Path) -> Result<std::fs::File> {
    let path = data_dir.join(".lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("Failed to open {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => bail!(
            "another read-bench is using {}; wait for it to finish",
            data_dir.display()
        ),
        Err(std::fs::TryLockError::Error(e)) => {
            Err(e).with_context(|| format!("Failed to lock {}", path.display()))
        }
    }
}

fn manifest_path(data_dir: &Path) -> PathBuf {
    data_dir.join(MANIFEST_FILE)
}

/// SHA-256 of `snapshot.json`, which identifies the snapshot in the results measured on it.
fn manifest_digest(data_dir: &Path) -> Result<String> {
    let path = manifest_path(data_dir);
    let bytes =
        std::fs::read(&path).with_context(|| format!("Failed to read {}", path.display()))?;
    Ok(hex::encode(Sha256::digest(&bytes)))
}

/// Whether results are of the snapshot with `digest` and `anchor_expr`. `Ok(true)` when their
/// digest says so; `Ok(false)` when they carry no digest and only the time anchor matches,
/// which two snapshots written in the same hour can share.
fn measured_on_snapshot(
    result_digest: Option<&str>,
    result_anchor_expr: &str,
    digest: &str,
    anchor_expr: &str,
) -> Result<bool> {
    ensure!(
        result_anchor_expr == anchor_expr,
        "its queries are anchored at {result_anchor_expr}, the snapshot's at {anchor_expr}"
    );
    let Some(result_digest) = result_digest else {
        return Ok(false);
    };
    ensure!(
        result_digest == digest,
        "its snapshot's `snapshot.json` has SHA-256 {result_digest}, this one's {digest}"
    );
    Ok(true)
}

fn load_manifest(data_dir: &Path) -> Result<SnapshotManifest> {
    let path = manifest_path(data_dir);
    let bytes =
        std::fs::read(&path).with_context(|| format!("Failed to read {}", path.display()))?;
    let m: SnapshotManifest = serde_json::from_slice(&bytes)
        .with_context(|| format!("Failed to parse {}", path.display()))?;
    ensure!(
        m.schema_version == MANIFEST_SCHEMA_VERSION,
        "{} has schema version {}, this build reads {MANIFEST_SCHEMA_VERSION}",
        path.display(),
        m.schema_version
    );
    Ok(m)
}

fn ring_with_vocabulary(v: &Vocabulary) -> ScenarioCorpusRing {
    let mut ring = build_synthetic_ring();
    ring.frames.clear();
    ring.services.clone_from(&v.services);
    ring.high_terms.clone_from(&v.high_terms);
    ring.low_terms.clone_from(&v.low_terms);
    ring
}

/// Fails when a service or term the queries quote contains `now()`: anchoring replaces every
/// `now()` in the SQL text, so it would rewrite that literal too.
fn ensure_anchorable(v: &Vocabulary) -> Result<()> {
    for word in v.services.iter().chain(&v.high_terms).chain(&v.low_terms) {
        ensure!(
            !word.contains("now()"),
            "the vocabulary entry '{word}' contains now(), which the time anchor would rewrite"
        );
    }
    Ok(())
}

/// The scenario mix for `tenant`, with every `now()` replaced by the anchor.
fn anchored_queries(
    v: &Vocabulary,
    anchor_expr: &str,
    seq: u64,
    tenant: &str,
) -> Result<Vec<MixQuery>> {
    ensure_anchorable(v)?;
    let ring = ring_with_vocabulary(v);
    let mut qs = scenario_mix_queries(&ring, seq, Some(tenant))?;
    for q in &mut qs {
        ensure!(
            q.sql.contains("now()"),
            "query '{}' has no now() to anchor: {}",
            q.name,
            q.sql
        );
        q.sql = q.sql.replace("now()", anchor_expr);
    }
    Ok(qs)
}

// ---------------------------------------------------------------------------------------------
// Spicepod

enum WarmTier<'a> {
    Off,
    Dir { path: &'a Path, mb: u64 },
}

struct PodOptions<'a> {
    s3_endpoint: &'a str,
    warm_tier: WarmTier<'a>,
    segment_cache_mb: Option<u64>,
    temp_dir: &'a Path,
    /// Turn off background compaction (`cayenne_compaction_background_interval_ms: 0`). With
    /// no writes nothing else compacts, so the files read stay the snapshot's files.
    frozen: bool,
}

/// The `log-ingest-query` recommended Spicepod's `otel_logs` sink, on the snapshot bucket,
/// without retention (rows must not age out of a static snapshot) or other datasets.
fn render_spicepod(o: &PodOptions<'_>) -> String {
    let mut params = String::from("    cayenne_vnext: enabled\n");
    match o.warm_tier {
        WarmTier::Off => params.push_str("    cayenne_warm_tier_mb: '0'\n"),
        WarmTier::Dir { path, mb } => {
            let _ = writeln!(params, "    cayenne_warm_tier_mb: '{mb}'");
            let _ = writeln!(params, "    cayenne_warm_tier_path: '{}'", path.display());
        }
    }
    if let Some(mb) = o.segment_cache_mb {
        let _ = writeln!(params, "    cayenne_segment_cache_mb: '{mb}'");
    }
    let frozen = if o.frozen {
        "        cayenne_compaction_background_interval_ms: '0'\n"
    } else {
        ""
    };
    format!(
        "version: v1
kind: Spicepod
name: otlp-read-bench
runtime:
  params:
{params}  caching:
    sql_results:
      enabled: false
  query:
    temp_directory: '{temp}'
  state:
    location: s3://{BUCKET}/{STATE_PREFIX}
    params:
      s3_endpoint: {endpoint}
      s3_auth: key
      s3_region: us-east-1
      s3_key: {ACCESS_KEY}
      s3_secret: {SECRET_KEY}
      allow_http: 'true'
datasets:
  - from: otlp:logs
    name: otel_logs
    access: read_write
    time_column: timestamp
    time_format: timestamptz
    acceleration:
      enabled: true
      engine: cayenne
      mode: file
      refresh_mode: append
      partition_by:
        - date_trunc('hour', timestamp)
      params:
        cayenne_cluster_by: scope_name
{frozen}",
        temp = o.temp_dir.display(),
        endpoint = o.s3_endpoint,
    )
}

async fn start_backend(data_dir: &Path, latency: S3LatencyMode) -> Result<S3Backend> {
    S3Backend::start_rustfs_with(
        RustfsOptions {
            // Named for the directory, so Docker refuses a second server on the same files.
            container_name: format!(
                "otlp-read-bench-rustfs-{}",
                &hex::encode(Sha256::digest(data_dir.as_os_str().as_encoded_bytes()))[..12]
            ),
            access_key: ACCESS_KEY.to_string(),
            secret_key: SECRET_KEY.to_string(),
            bucket: BUCKET.to_string(),
            data_dir: Some(&data_dir.join("rustfs")),
        },
        latency,
    )
    .await
}

struct Node {
    spiced: PathBuf,
    work_dir: PathBuf,
    spicepod: String,
    cpu_cores: usize,
    handle: Option<NodeHandle>,
}

impl Node {
    async fn start(&mut self) -> Result<()> {
        self.stop();
        std::fs::create_dir_all(self.work_dir.join("tmp"))?;
        self.handle = Some(
            spawn_node(&NodeSpec {
                spiced_path: &self.spiced,
                node_id: "read-bench",
                work_dir: &self.work_dir,
                spicepod_yaml: &self.spicepod,
                cpu_cores: Some(self.cpu_cores),
                extra_args: &[],
                metrics: true,
                rust_log: "warn,runtime=info",
            })
            .await?,
        );
        Ok(())
    }

    fn stop(&mut self) {
        if let Some(mut h) = self.handle.take() {
            h.stop_graceful();
        }
    }

    fn handle(&self) -> Result<&NodeHandle> {
        self.handle.as_ref().context("spiced is not running")
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
    }
}

// ---------------------------------------------------------------------------------------------
// SQL

struct Sql {
    client: reqwest::Client,
    timeout: Duration,
}

struct SqlAnswer {
    rows: Vec<serde_json::Value>,
    ms: f64,
}

impl Sql {
    fn new(timeout: Duration) -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder().build()?,
            timeout,
        })
    }

    async fn query(&self, base: &str, sql: &str) -> Result<SqlAnswer> {
        let start = Instant::now();
        let resp = self
            .client
            .post(format!("{base}/v1/sql"))
            .timeout(self.timeout)
            .header("Content-Type", "text/plain")
            .header("Cache-Control", "no-cache")
            .body(sql.to_string())
            .send()
            .await
            .with_context(|| format!("Failed to send SQL: {sql}"))?;
        let status = resp.status();
        let body = resp.bytes().await?;
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        if !status.is_success() {
            bail!(
                "SQL failed with {status}: {}\nSQL: {sql}",
                String::from_utf8_lossy(&body)
            );
        }
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&body)
            .with_context(|| format!("Failed to decode SQL JSON for: {sql}"))?;
        Ok(SqlAnswer { rows, ms })
    }

    async fn scalar_u64(&self, base: &str, sql: &str, col: &str) -> Result<u64> {
        let a = self.query(base, sql).await?;
        let v = a
            .rows
            .first()
            .and_then(|r| r.get(col))
            .with_context(|| format!("no '{col}' in the answer to: {sql}"))?;
        json_u64(v).with_context(|| format!("'{col}' is not a count: {v}"))
    }

    async fn explain(&self, base: &str, sql: &str) -> Result<String> {
        let a = self.query(base, sql).await?;
        let mut out = String::new();
        for row in &a.rows {
            let kind = row.get("plan_type").and_then(|v| v.as_str()).unwrap_or("");
            let plan = row.get("plan").and_then(|v| v.as_str()).unwrap_or("");
            let _ = writeln!(out, "-- {kind}\n{plan}");
        }
        Ok(out)
    }
}

fn json_u64(v: &serde_json::Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_i64().and_then(|n| u64::try_from(n).ok()))
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

fn json_i64(v: &serde_json::Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

/// Digest of an answer as a multiset of rows (order-insensitive) and as a sequence.
fn answer_digest(rows: &[serde_json::Value]) -> (String, String) {
    let mut lines: Vec<String> = rows.iter().map(ToString::to_string).collect();
    let ordered = hex::encode(Sha256::digest(lines.join("\n").as_bytes()));
    lines.sort_unstable();
    let multiset = hex::encode(Sha256::digest(lines.join("\n").as_bytes()));
    (multiset, ordered)
}

// ---------------------------------------------------------------------------------------------
// Metrics

/// Every `cayenne_*` and `state_store_*` series of a Prometheus scrape.
#[derive(Debug, Clone, Default)]
struct Scrape(BTreeMap<String, f64>);

async fn scrape(client: &reqwest::Client, node: &NodeHandle) -> Result<Scrape> {
    let url = node.metrics_url().context("node has no metrics port")?;
    let text = client
        .get(&url)
        .timeout(Duration::from_secs(10))
        .send()
        .await?
        .text()
        .await?;
    let mut out = BTreeMap::new();
    for line in text.lines() {
        if line.starts_with('#')
            || !(line.starts_with("cayenne_") || line.starts_with("state_store_"))
        {
            continue;
        }
        // `name{labels} value` (labels may contain spaces inside quotes).
        let split_at = line
            .rfind('}')
            .map_or_else(|| line.find(' '), |i| Some(i + 1));
        let Some(i) = split_at else { continue };
        let (series, rest) = line.split_at(i);
        if let Some(v) = rest
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<f64>().ok())
        {
            out.insert(series.trim().to_string(), v);
        }
    }
    Ok(Scrape(out))
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct MetricsDelta {
    /// `cayenne_read_bytes` by tier; absent where the series is not published (no warm tier).
    hot_bytes: Option<f64>,
    warm_bytes: Option<f64>,
    cold_bytes: Option<f64>,
    /// `state_store_read_bytes_total{feature="cayenne_data"}` and over all features.
    store_read_bytes_data: f64,
    store_read_bytes_all: f64,
    /// `state_store_request_duration_ms` sample count, `feature="cayenne_data"` and all.
    store_requests_data: f64,
    store_requests_all: f64,
    /// `cayenne_scan_files_listed_total` and `cayenne_scan_files_pruned_total`.
    #[serde(default)]
    files_listed: f64,
    #[serde(default)]
    files_pruned: f64,
    /// Every series that changed.
    changed: BTreeMap<String, f64>,
}

fn label_is(series: &str, key: &str, value: &str) -> bool {
    series.contains(&format!("{key}=\"{value}\""))
}

fn metrics_delta(before: &Scrape, after: &Scrape) -> MetricsDelta {
    let mut d = MetricsDelta::default();
    for (series, after_v) in &after.0 {
        let before_v = before.0.get(series).copied().unwrap_or(0.0);
        let delta = after_v - before_v;
        let name = series.split('{').next().unwrap_or(series);
        if name.starts_with("cayenne_read_bytes") {
            for (tier, slot) in [
                ("hot", &mut d.hot_bytes),
                ("warm", &mut d.warm_bytes),
                ("cold", &mut d.cold_bytes),
            ] {
                if label_is(series, "tier", tier) {
                    *slot = Some(slot.unwrap_or(0.0) + delta);
                }
            }
        }
        if name.starts_with("state_store_read_bytes") {
            d.store_read_bytes_all += delta;
            if label_is(series, "feature", "cayenne_data") {
                d.store_read_bytes_data += delta;
            }
        }
        if name == "state_store_request_duration_ms_count" {
            d.store_requests_all += delta;
            if label_is(series, "feature", "cayenne_data") {
                d.store_requests_data += delta;
            }
        }
        if name == "cayenne_scan_files_listed_total" {
            d.files_listed += delta;
        }
        if name == "cayenne_scan_files_pruned_total" {
            d.files_pruned += delta;
        }
        if delta.abs() > 0.0 && !name.ends_with("_bucket") && !series.contains("quantile=") {
            d.changed.insert(series.clone(), delta);
        }
    }
    d
}

fn gauge(s: &Scrape, prefix: &str, tier: &str) -> Option<f64> {
    s.0.iter()
        .find(|(k, _)| k.starts_with(prefix) && label_is(k, "tier", tier))
        .map(|(_, v)| *v)
}

// ---------------------------------------------------------------------------------------------
// populate

#[expect(clippy::too_many_lines, reason = "one linear procedure")]
async fn populate(args: &PopulateArgs) -> Result<()> {
    ensure!(
        args.tenants >= 16,
        "--tenants must be at least 16 (the sixteenth tenant is queried)"
    );
    ensure!(args.hours >= 1, "--hours must be at least 1");
    let spiced = args
        .spiced
        .canonicalize()
        .with_context(|| format!("spiced not found at {}", args.spiced.display()))?;
    std::fs::create_dir_all(&args.data_dir)?;
    let data_dir = args.data_dir.canonicalize()?;
    let _lock = lock_data_dir(&data_dir)?;
    ensure!(
        !manifest_path(&data_dir).exists() && !data_dir.join("rustfs").exists(),
        "{} already holds a snapshot; populate into an empty directory",
        data_dir.display()
    );

    let ring = match (&args.corpus_dir, args.synthetic) {
        (Some(dir), false) => load_corpus_from_dir(dir, args.ring_mib.saturating_mul(1 << 20))?,
        (None, true) => build_synthetic_ring(),
        _ => bail!("pass --corpus-dir or --synthetic"),
    };
    ensure!(!ring.frames.is_empty(), "the corpus has no frames");
    ensure!(
        ring.frames.iter().all(|f| f.raw_bytes > 0),
        "the corpus has a frame with no bytes"
    );
    let vocabulary = Vocabulary {
        services: ring.services.clone(),
        high_terms: ring.high_terms.clone(),
        low_terms: ring.low_terms.clone(),
    };
    ensure_anchorable(&vocabulary)?;
    eprintln!(
        "[read-bench] corpus: {} chunks, {} frames, {} rows, {:.1} MiB raw, {} services, high terms {:?}, low terms {:?}",
        ring.chunks_loaded,
        ring.frames.len(),
        ring.total_rows,
        mib(ring.total_raw_bytes),
        ring.services.len(),
        ring.high_terms,
        ring.low_terms
    );

    let backend = start_backend(&data_dir, S3LatencyMode::None).await?;
    let node_dir = data_dir.join("nodes").join("populate");
    let spicepod = render_spicepod(&PodOptions {
        s3_endpoint: &backend.proxy_endpoint,
        warm_tier: WarmTier::Off,
        segment_cache_mb: None,
        temp_dir: &node_dir.join("tmp"),
        frozen: false,
    });
    let frozen_spicepod = render_spicepod(&PodOptions {
        s3_endpoint: &backend.proxy_endpoint,
        warm_tier: WarmTier::Off,
        segment_cache_mb: None,
        temp_dir: &node_dir.join("tmp"),
        frozen: true,
    });
    let mut node = Node {
        spiced: spiced.clone(),
        work_dir: node_dir,
        spicepod: spicepod.clone(),
        cpu_cores: args.cpu_cores,
        handle: None,
    };
    node.start().await?;
    let sql = Sql::new(Duration::from_secs(600))?;

    // Timestamps: frame i of n starts at start + i * span / n, so the snapshot covers
    // [start, end) evenly, in the order the frames are sent.
    let now = now_unix_nanos();
    let window_end_ns = now - now % HOUR_NS;
    let window_start_ns = window_end_ns - args.hours * HOUR_NS;
    let span = args.hours * HOUR_NS;
    let target_raw = args.target_raw_mib.saturating_mul(1 << 20);
    let frame_raw_bytes: Vec<u64> = ring.frames.iter().map(|f| f.raw_bytes).collect();
    let n_frames = frames_for_target(&frame_raw_bytes, target_raw);
    let max_frame_rows = ring.frames.iter().map(|f| f.rows).max().unwrap_or(1);
    ensure!(
        span / n_frames > max_frame_rows,
        "{n_frames} frames over {} h leave fewer nanoseconds per frame than rows in a frame",
        args.hours
    );
    eprintln!(
        "[read-bench] writing {n_frames} frames (at least {} MiB raw) over [{}, {}) with {} writers",
        args.target_raw_mib,
        utc(window_start_ns),
        utc(window_end_ns),
        args.writers
    );

    let pool = Arc::new(TenantPool::new(args.tenants, TenantDistribution::Zipf));
    let names: Vec<String> = pool.names().to_vec();
    // The tenants the inventory and the anchor check cover: the largest, and a small one.
    let probe_tenants = [names[0].clone(), names[15].clone()];
    let tenant_rows: Arc<Vec<AtomicU64>> =
        Arc::new((0..names.len()).map(|_| AtomicU64::new(0)).collect());
    let tenant_raw: Arc<Vec<AtomicU64>> =
        Arc::new((0..names.len()).map(|_| AtomicU64::new(0)).collect());
    let cursor = Arc::new(AtomicU64::new(0));
    let acked_rows = Arc::new(AtomicU64::new(0));
    let acked_raw = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicBool::new(false));
    let ring = Arc::new(ring);

    let flight = node.handle()?.flight_url();
    let mut channels = Vec::with_capacity(args.grpc_conns.max(1));
    for _ in 0..args.grpc_conns.max(1) {
        channels.push(Endpoint::from_shared(flight.clone())?.connect().await?);
    }
    let start = Instant::now();
    let mut tasks = JoinSet::new();
    for w in 0..args.writers.max(1) {
        let ch = channels[w % channels.len()].clone();
        let ring = Arc::clone(&ring);
        let pool = Arc::clone(&pool);
        let names = names.clone();
        let tenant_rows = Arc::clone(&tenant_rows);
        let tenant_raw = Arc::clone(&tenant_raw);
        let cursor = Arc::clone(&cursor);
        let acked_rows = Arc::clone(&acked_rows);
        let acked_raw = Arc::clone(&acked_raw);
        let failed = Arc::clone(&failed);
        tasks.spawn(async move {
            let mut client = LogsServiceClient::new(ch)
                .send_compressed(CompressionEncoding::Gzip)
                .max_encoding_message_size(MAX_GRPC_MSG_BYTES);
            loop {
                let idx = cursor.fetch_add(1, Ordering::Relaxed);
                if idx >= n_frames || failed.load(Ordering::Relaxed) {
                    return Ok::<(), anyhow::Error>(());
                }
                // A hashed pick, not ring order: the ring is grouped by source and repository, and
                // live ingestion interleaves services within every minute.
                let frame = &ring.frames[pick_frame(idx, ring.frames.len())];
                let tenant = pool.pick(idx, INGEST_TENANT_SALT);
                let t_idx = names.iter().position(|n| n == tenant).unwrap_or(0);
                #[expect(clippy::cast_possible_truncation, reason = "idx * span / n < span")]
                let base_ns = window_start_ns
                    + (u128::from(idx) * u128::from(span) / u128::from(n_frames)) as u64;
                let payload = clone_for_replay(frame, "read-bench", base_ns, Some(tenant));
                let mut req = tonic::Request::new(payload);
                req.set_timeout(Duration::from_secs(300));
                if let Err(status) = client.export(req).await {
                    failed.store(true, Ordering::Relaxed);
                    bail!("Export of frame {idx} failed: {status}");
                }
                acked_rows.fetch_add(frame.rows, Ordering::Relaxed);
                acked_raw.fetch_add(frame.raw_bytes, Ordering::Relaxed);
                tenant_rows[t_idx].fetch_add(frame.rows, Ordering::Relaxed);
                tenant_raw[t_idx].fetch_add(frame.raw_bytes, Ordering::Relaxed);
            }
        });
    }
    let progress = {
        let acked_raw = Arc::clone(&acked_raw);
        let acked_rows = Arc::clone(&acked_rows);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                let secs = start.elapsed().as_secs_f64();
                let raw = acked_raw.load(Ordering::Relaxed);
                eprintln!(
                    "[read-bench] {secs:.0}s: {} rows, {:.0} MiB raw ({:.1} MiB/s)",
                    acked_rows.load(Ordering::Relaxed),
                    mib(raw),
                    mib(raw) / secs.max(1e-3)
                );
            }
        })
    };
    let mut first_err = None;
    while let Some(res) = tasks.join_next().await {
        if let Err(e) = res.map_err(anyhow::Error::from).and_then(|r| r)
            && first_err.is_none()
        {
            first_err = Some(e);
        }
    }
    progress.abort();
    if let Some(e) = first_err {
        return Err(e.context("ingest failed; the snapshot is incomplete, delete --data-dir"));
    }
    let ingest_secs = start.elapsed().as_secs_f64();
    let mut ledger = IngestLedger {
        frames: n_frames,
        rows: acked_rows.load(Ordering::Relaxed),
        raw_bytes: acked_raw.load(Ordering::Relaxed),
        seconds: ingest_secs,
        ..IngestLedger::default()
    };
    for (i, name) in names.iter().enumerate() {
        ledger
            .rows_per_tenant
            .insert(name.clone(), tenant_rows[i].load(Ordering::Relaxed));
        ledger
            .raw_bytes_per_tenant
            .insert(name.clone(), tenant_raw[i].load(Ordering::Relaxed));
    }
    eprintln!(
        "[read-bench] ingest done: {} rows, {:.0} MiB raw in {ingest_secs:.0}s",
        ledger.rows,
        mib(ledger.raw_bytes)
    );

    // Every acknowledged row visible.
    let base = node.handle()?.http_url();
    let visible_start = Instant::now();
    loop {
        let n = sql
            .scalar_u64(&base, "SELECT count(*) AS n FROM otel_logs", "n")
            .await?;
        if n == ledger.rows {
            break;
        }
        ensure!(
            n < ledger.rows,
            "otel_logs holds {n} rows, more than the {} acknowledged",
            ledger.rows
        );
        ensure!(
            visible_start.elapsed() < Duration::from_mins(15),
            "only {n} of {} acknowledged rows visible after 900 s",
            ledger.rows
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let seconds_to_visible = visible_start.elapsed().as_secs_f64();

    // Settle: no data-file write for `settle_quiet_secs`. A restarted writer may resume
    // maintenance, so reopen and settle again until a whole reopen writes no data file.
    let settle_start = Instant::now();
    let after_ingest = backend.counters.class_snapshot();
    wait_data_quiet(&backend, args, settle_start).await?;
    let data_writes_after_ingest = backend
        .counters
        .class_snapshot()
        .data
        .delta_since(&after_ingest.data);
    eprintln!(
        "[read-bench] settled after {:.0}s ({} data PUTs, {} data DELETEs since ingest ended)",
        settle_start.elapsed().as_secs_f64(),
        data_writes_after_ingest.put_ops,
        data_writes_after_ingest.delete_ops
    );
    node.stop();
    // Reopens with the scenario's settings: a restarted writer may compact again. Recorded, then
    // the inventory reopen freezes maintenance and must write nothing.
    let mut reopen_cycles = Vec::new();
    for _ in 0..args.reopen_cycles {
        let before = backend.counters.class_snapshot();
        node.start().await?;
        wait_data_quiet(&backend, args, settle_start).await?;
        node.stop();
        let cycle = backend
            .counters
            .class_snapshot()
            .data
            .delta_since(&before.data);
        eprintln!(
            "[read-bench] reopen {}: {} data PUTs, {} data DELETEs",
            reopen_cycles.len() + 1,
            cycle.put_ops,
            cycle.delete_ops
        );
        reopen_cycles.push(cycle);
    }
    let seconds_to_settle = settle_start.elapsed().as_secs_f64();

    // Reopen with no ingestion and maintenance frozen: inventory, anchor, and the check that
    // reopening writes no data.
    node.spicepod.clone_from(&frozen_spicepod);
    let reopen_before = backend.counters.class_snapshot();
    node.start().await?;
    let base = node.handle()?.http_url();
    let total_rows = sql
        .scalar_u64(&base, "SELECT count(*) AS n FROM otel_logs", "n")
        .await?;
    ensure!(
        total_rows == ledger.rows,
        "reopened snapshot holds {total_rows} rows, {} were acknowledged",
        ledger.rows
    );
    let per_tenant = sql
        .query(
            &base,
            "SELECT scope_name, count(*) AS n, sum(octet_length(body)) AS body_bytes FROM otel_logs GROUP BY scope_name ORDER BY scope_name",
        )
        .await?;
    let mut inventory = Inventory {
        total_rows,
        ..Inventory::default()
    };
    for row in &per_tenant.rows {
        let name = row
            .get("scope_name")
            .and_then(|v| v.as_str())
            .unwrap_or("<null>")
            .to_string();
        let n = row.get("n").and_then(json_u64).unwrap_or(0);
        let body_bytes = row.get("body_bytes").and_then(json_u64).unwrap_or(0);
        inventory.rows_per_tenant.insert(name.clone(), n);
        if probe_tenants.contains(&name) {
            inventory.tenants.insert(
                name.clone(),
                TenantInventory {
                    rows: n,
                    body_bytes,
                    raw_bytes_sent: ledger.raw_bytes_per_tenant.get(&name).copied().unwrap_or(0),
                },
            );
        }
    }
    let ledger_nonzero: BTreeMap<String, u64> = ledger
        .rows_per_tenant
        .iter()
        .filter(|(_, n)| **n > 0)
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    inventory.ledger_matches = inventory.rows_per_tenant == ledger_nonzero;
    ensure!(
        inventory.ledger_matches,
        "per-tenant SQL counts {:?} differ from the generator's ledger {:?}",
        inventory.rows_per_tenant,
        ledger_nonzero
    );

    let ty = sql
        .query(
            &base,
            "SELECT arrow_typeof(max(timestamp)) AS ty, CAST(max(timestamp) AS BIGINT) AS t_max, CAST(max(timestamp) AS VARCHAR) AS t_max_s, CAST(min(timestamp) AS VARCHAR) AS t_min_s FROM otel_logs",
        )
        .await?;
    let row = ty.rows.first().context("no answer for MAX(timestamp)")?;
    let column_type = row
        .get("ty")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let t_max_raw = row
        .get("t_max")
        .and_then(json_i64)
        .context("MAX(timestamp) is not a number")?;
    let t_max_utc = row
        .get("t_max_s")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    inventory.t_max_utc.clone_from(&t_max_utc);
    inventory.t_min_utc = row
        .get("t_min_s")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();

    // The anchor must have now()'s type, so the plans differ only in the literal.
    let now_ty = sql
        .query(&base, "SELECT arrow_typeof(now()) AS ty")
        .await?
        .rows
        .first()
        .and_then(|r| r.get("ty"))
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    ensure!(
        column_type.starts_with("Timestamp(ns"),
        "otel_logs.timestamp is {column_type}; the anchor expects nanoseconds"
    );
    // From the integer, not a timestamp string: a string literal is parsed in the session's
    // time zone.
    let anchor_expr = format!("arrow_cast({t_max_raw}, '{now_ty}')");
    let types = sql
        .query(
            &base,
            &format!("SELECT arrow_typeof({anchor_expr}) AS anchor_ty, CAST({anchor_expr} AS BIGINT) AS anchor_ns"),
        )
        .await?;
    let trow = types
        .rows
        .first()
        .context("no answer for the anchor type")?;
    let anchor_ty = trow.get("anchor_ty").and_then(|v| v.as_str()).unwrap_or("");
    ensure!(
        now_ty == anchor_ty,
        "anchor {anchor_expr} has type {anchor_ty}, now() has {now_ty}"
    );
    let anchor_ns = trow.get("anchor_ns").and_then(json_i64).unwrap_or_default();
    ensure!(
        anchor_ns == t_max_raw,
        "anchor {anchor_expr} is {anchor_ns} ns, MAX(timestamp) is {t_max_raw}"
    );
    let above = sql
        .scalar_u64(
            &base,
            &format!("SELECT count(*) AS n FROM otel_logs WHERE timestamp > {anchor_expr}"),
            "n",
        )
        .await?;
    let at = sql
        .scalar_u64(
            &base,
            &format!("SELECT count(*) AS n FROM otel_logs WHERE timestamp = {anchor_expr}"),
            "n",
        )
        .await?;
    ensure!(
        above == 0 && at >= 1,
        "anchor {anchor_expr} is not MAX(timestamp): {above} rows above it, {at} at it"
    );
    eprintln!(
        "[read-bench] anchor: MAX(timestamp) = {t_max_utc} ({column_type}, raw {t_max_raw}); anchor = {anchor_ns} ns"
    );

    // Anchor check: the `now()` and anchored queries plan identically, literals masked.
    let mut anchor_checks = Vec::new();
    let ring_v = ring_with_vocabulary(&vocabulary);
    for tenant in &probe_tenants {
        for q in scenario_mix_queries(&ring_v, args.seq, Some(tenant))? {
            let now_plan = sql.explain(&base, &format!("EXPLAIN {}", q.sql)).await?;
            let anchored_sql = q.sql.replace("now()", &anchor_expr);
            let anchored_plan = sql
                .explain(&base, &format!("EXPLAIN {anchored_sql}"))
                .await?;
            // Two plans the answer does not carry are not a match.
            let logical_now = plan_section(&now_plan, "logical_plan");
            let plans_match = !logical_now.is_empty()
                && mask_literals(logical_now)
                    == mask_literals(plan_section(&anchored_plan, "logical_plan"));
            let physical_match = mask_literals(plan_section(&now_plan, "physical_plan"))
                == mask_literals(plan_section(&anchored_plan, "physical_plan"));
            if !plans_match {
                eprintln!(
                    "[read-bench] WARN anchor check: '{}' ({tenant}) plans differ beyond literals",
                    q.name
                );
            }
            anchor_checks.push(AnchorCheck {
                query: q.name.to_string(),
                tenant: tenant.clone(),
                plans_match,
                physical_match,
                now_plan: if plans_match && physical_match {
                    String::new()
                } else {
                    now_plan
                },
                anchored_plan: if plans_match && physical_match {
                    String::new()
                } else {
                    anchored_plan
                },
            });
        }
    }

    let sev = sql
        .query(
            &base,
            "SELECT severity_text, count(*) AS n FROM otel_logs GROUP BY severity_text ORDER BY severity_text",
        )
        .await?;
    for row in &sev.rows {
        inventory.severity.insert(
            row.get("severity_text")
                .and_then(|v| v.as_str())
                .unwrap_or("<null>")
                .to_string(),
            row.get("n").and_then(json_u64).unwrap_or(0),
        );
    }
    let v_ring = ring_with_vocabulary(&vocabulary);
    let mut probes: Vec<(String, String)> = Vec::new();
    for (label, list, i) in [
        ("high", &v_ring.high_terms, args.seq),
        ("low", &v_ring.low_terms, args.seq),
        ("low", &v_ring.low_terms, args.seq + 1),
    ] {
        if let Some(t) = pick_term(list, i) {
            probes.push((
                format!("{label} term '{t}'"),
                format!("body LIKE '%{}%' ESCAPE '\\'", like_escape(t)),
            ));
        }
    }
    if let Some(svc) = pick_term(&v_ring.services, args.seq) {
        probes.push((
            format!("service '{svc}'"),
            format!("service_name = '{}'", svc.replace('\'', "''")),
        ));
    }
    for tenant in &probe_tenants {
        let mut hits = BTreeMap::new();
        let window =
            format!("scope_name = '{tenant}' AND timestamp >= {anchor_expr} - INTERVAL '1 hour'");
        hits.insert(
            "rows (last hour)".to_string(),
            sql.scalar_u64(
                &base,
                &format!("SELECT count(*) AS n FROM otel_logs WHERE {window}"),
                "n",
            )
            .await?,
        );
        hits.insert(
            "distinct services (last hour)".to_string(),
            sql.scalar_u64(
                &base,
                &format!("SELECT count(DISTINCT service_name) AS n FROM otel_logs WHERE {window}"),
                "n",
            )
            .await?,
        );
        for (label, pred) in &probes {
            hits.insert(
                label.clone(),
                sql.scalar_u64(
                    &base,
                    &format!("SELECT count(*) AS n FROM otel_logs WHERE {window} AND {pred}"),
                    "n",
                )
                .await?,
            );
        }
        inventory.term_hits.insert(tenant.clone(), hits);
    }

    inventory.live_files = files_scanned(
        &sql.explain(
            &base,
            "EXPLAIN SELECT max(octet_length(body)) FROM otel_logs",
        )
        .await?,
    )
    .context("no files_scanned in the plan of a full scan")?;
    for h in 0..args.hours {
        let lo = window_start_ns + h * HOUR_NS;
        let plan = sql
            .explain(
                &base,
                &format!(
                    "EXPLAIN SELECT max(octet_length(body)) FROM otel_logs WHERE timestamp >= arrow_cast({lo}, '{now_ty}') AND timestamp < arrow_cast({}, '{now_ty}')",
                    lo + HOUR_NS
                ),
            )
            .await?;
        inventory
            .live_files_by_hour
            .insert(utc(lo), files_scanned(&plan).unwrap_or(0));
    }

    tokio::time::sleep(Duration::from_secs(30)).await;
    node.stop();
    let reopen_requests = backend
        .counters
        .class_snapshot()
        .delta_since(&reopen_before);
    ensure!(
        reopen_requests.data.writes() == 0,
        "reopening the settled snapshot for the inventory wrote data files ({} PUT, {} DELETE): it is not static",
        reopen_requests.data.put_ops,
        reopen_requests.data.delete_ops
    );

    let objects = backend.list_objects()?;
    let (vortex, other): (Vec<_>, Vec<_>) =
        objects.iter().partition(|(k, _)| k.ends_with(".vortex"));
    inventory.vortex_files = data_file_stats(&objects);
    inventory.other_objects = other.len();
    inventory.other_bytes = other.iter().map(|(_, s)| *s).sum();
    let mut by_part: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for (key, size) in &vortex {
        by_part.entry(partition_of(key)).or_default().push(*size);
    }
    inventory.files_by_partition = by_part
        .into_iter()
        .map(|(k, v)| (k, file_stats(v)))
        .collect();

    let manifest = SnapshotManifest {
        schema_version: MANIFEST_SCHEMA_VERSION,
        created_utc: chrono::Utc::now().to_rfc3339(),
        spiced_version: spiced_version(&spiced),
        git_sha: git_sha(),
        corpus: CorpusInfo {
            dir: args
                .corpus_dir
                .as_ref()
                .map_or_else(|| "synthetic".to_string(), |d| d.display().to_string()),
            synthetic: ring.synthetic,
            chunks: ring.chunks_loaded,
            frames: ring.frames.len(),
            ring_rows: ring.total_rows,
            ring_raw_bytes: ring.total_raw_bytes,
        },
        config: PopulateConfig {
            tenants: args.tenants,
            distribution: "zipf".to_string(),
            hours: args.hours,
            target_raw_mib: args.target_raw_mib,
            writers: args.writers,
            cpu_cores: args.cpu_cores,
            spicepod: spicepod.replace(&backend.proxy_endpoint, "<proxy>"),
        },
        window_start_ns,
        window_end_ns,
        ingest: ledger,
        settle: SettleInfo {
            seconds_to_visible,
            seconds_to_settle,
            data_writes_after_ingest,
            reopen_cycles,
            reopen_requests,
        },
        anchor: Anchor {
            t_max_raw,
            t_max_utc,
            column_type,
            expr: anchor_expr,
        },
        vocabulary,
        inventory,
        anchor_checks,
    };
    std::fs::write(
        manifest_path(&data_dir),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    eprintln!(
        "[read-bench] snapshot written: {} ({} rows, {} .vortex files, {:.1} MiB)",
        manifest_path(&data_dir).display(),
        manifest.inventory.total_rows,
        manifest.inventory.vortex_files.count,
        mib(manifest.inventory.vortex_files.bytes)
    );
    drop(node);
    drop(backend);
    Ok(())
}

/// Waits until no data file has been written for `--settle-quiet-secs`.
async fn wait_data_quiet(backend: &S3Backend, args: &PopulateArgs, since: Instant) -> Result<()> {
    let mut last = backend.counters.class_snapshot();
    let mut quiet_since = Instant::now();
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let now_snap = backend.counters.class_snapshot();
        if now_snap.data.writes() != last.data.writes() {
            quiet_since = Instant::now();
            last = now_snap;
        }
        if quiet_since.elapsed() >= Duration::from_secs(args.settle_quiet_secs) {
            return Ok(());
        }
        ensure!(
            since.elapsed() < Duration::from_secs(args.settle_timeout_secs),
            "data files still being written after {} s",
            args.settle_timeout_secs
        );
    }
}

/// The frame the `idx`-th export sends. A hashed pick, not ring order: the ring is grouped by
/// source and repository, and live ingestion interleaves services within every minute.
fn pick_frame(idx: u64, frames: usize) -> usize {
    #[expect(clippy::cast_possible_truncation, reason = "modulo fits in usize")]
    let i = (splitmix64(idx ^ FRAME_SALT) % frames as u64) as usize;
    i
}

/// How many exports, picking frames as [`pick_frame`] does, send at least `target_raw` bytes.
/// Every frame size must be above zero.
fn frames_for_target(frame_raw_bytes: &[u64], target_raw: u64) -> u64 {
    let mut sent = 0u64;
    let mut frames = 0u64;
    while sent < target_raw || frames == 0 {
        sent = sent.saturating_add(frame_raw_bytes[pick_frame(frames, frame_raw_bytes.len())]);
        frames += 1;
    }
    frames
}

/// The object-key directory of a data file that names its hourly partition, or the whole
/// directory when none does.
fn partition_of(key: &str) -> String {
    let dir = key.rsplit_once('/').map_or("", |(d, _)| d);
    dir.split_once("/data/")
        .map_or(dir, |(_, rest)| rest)
        .to_string()
}

/// The stats of the bucket's data files, as the inventory records them.
fn data_file_stats(objects: &[(String, u64)]) -> FileStats {
    file_stats(
        objects
            .iter()
            .filter(|(key, _)| key.ends_with(".vortex"))
            .map(|(_, size)| *size)
            .collect(),
    )
}

/// An arm measures the data files `populate` left in the bucket. With other files, or none, it
/// would measure something else under the snapshot's name.
fn ensure_bucket_holds_snapshot(found: &FileStats, left: &FileStats) -> Result<()> {
    ensure!(
        found == left,
        "the bucket does not hold the data files `populate` left: it has {} of {} bytes (sizes {} to {}), the snapshot {} of {} bytes (sizes {} to {}). `populate` a new snapshot",
        found.count,
        found.bytes,
        found.min,
        found.max,
        left.count,
        left.bytes,
        left.min,
        left.max
    );
    Ok(())
}

fn file_stats(mut sizes: Vec<u64>) -> FileStats {
    sizes.sort_unstable();
    let pick = |q: f64| -> u64 {
        if sizes.is_empty() {
            return 0;
        }
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "index into a non-empty vector"
        )]
        let i = ((q * (sizes.len() - 1) as f64).round() as usize).min(sizes.len() - 1);
        sizes[i]
    };
    FileStats {
        count: sizes.len(),
        bytes: sizes.iter().sum(),
        min: pick(0.0),
        p10: pick(0.1),
        p50: pick(0.5),
        p90: pick(0.9),
        max: pick(1.0),
    }
}

/// `list[seq % len]`, as the scenario's `pick` chooses.
fn pick_term(list: &[String], seq: u64) -> Option<&str> {
    if list.is_empty() {
        return None;
    }
    #[expect(clippy::cast_possible_truncation, reason = "modulo fits in usize")]
    Some(list[(seq % list.len() as u64) as usize].as_str())
}

/// Escapes `%`, `_` and `\` for a `LIKE ... ESCAPE '\'` pattern and doubles quotes.
fn like_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
        .replace('\'', "''")
}

/// `files_scanned=N` of the plan's Cayenne scan, summed over scans.
fn files_scanned(plan: &str) -> Option<u64> {
    let re = regex::Regex::new(r"files_scanned=(\d+)").unwrap_or_else(|_| unreachable!());
    let mut found = None;
    for c in re.captures_iter(plan) {
        let n: u64 = c[1].parse().ok()?;
        found = Some(found.unwrap_or(0) + n);
    }
    found
}

/// The `-- <kind>` section of `Sql::explain` output.
fn plan_section<'a>(explain: &'a str, kind: &str) -> &'a str {
    let marker = format!("-- {kind}\n");
    let Some(start) = explain.find(&marker).map(|i| i + marker.len()) else {
        return "";
    };
    let rest = &explain[start..];
    rest.find("\n-- ").map_or(rest, |end| &rest[..end])
}

/// Plan text with every number and the scan's file list masked, so two plans that differ only
/// in a constant, and in which files that constant prunes, compare equal.
fn mask_literals(plan: &str) -> String {
    let re_files =
        regex::Regex::new(r"file_groups=\{.*?\]\]?\}").unwrap_or_else(|_| unreachable!());
    let re_num = regex::Regex::new(r"\d+").unwrap_or_else(|_| unreachable!());
    re_num
        .replace_all(&re_files.replace_all(plan, "file_groups=<files>"), "<n>")
        .into_owned()
}

// ---------------------------------------------------------------------------------------------
// run

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArmResults {
    metadata: RunMetadata,
    /// Warm arm: warm-tier bytes resident before and after the restart that follows pre-warm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    warm_restart: Option<WarmRestart>,
    measurements: Vec<Measurement>,
    /// Optional rotating multi-tenant / multi-term mix results (`--rotating-runs > 0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rotating: Option<RotatingSummary>,
    explains: Vec<ExplainCapture>,
    profiles: Vec<ProfileCapture>,
    /// Proxy requests over the whole arm; data-file writes must be zero.
    s3_total: S3ClassSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RunMetadata {
    arm: Arm,
    started_utc: String,
    git_sha: String,
    spiced_version: String,
    host: String,
    s3_latency: String,
    tenants: Vec<String>,
    seq: u64,
    runs: usize,
    warmup: usize,
    concurrency: usize,
    cold_restart_each: bool,
    segment_cache_mb: Option<u64>,
    warm_tier_mb: Option<u64>,
    cpu_cores: usize,
    anchor_expr: String,
    /// SHA-256 of the `snapshot.json` of the snapshot the arm measured.
    #[serde(default)]
    snapshot_digest: Option<String>,
    spicepod: String,
    /// `vm.loadavg` when the arm started and ended: other work on the host skews latency.
    #[serde(default)]
    load_start: String,
    #[serde(default)]
    load_end: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WarmRestart {
    resident_before: Option<f64>,
    resident_after: Option<f64>,
    capacity_after: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Measurement {
    /// `prewarm` (warm arm), `first` (first run on a fresh process), `repeat`.
    phase: String,
    tenant: String,
    query: String,
    family: String,
    weight: usize,
    sql: String,
    /// Timed runs that answered, and timed runs that failed. The percentiles are over both: a
    /// failed run ranks as slower than every answer, so a percentile among the failures is
    /// `None`.
    samples: usize,
    errors: usize,
    p50_ms: Option<f64>,
    /// `None` below 1,000 runs.
    p99_ms: Option<f64>,
    /// `None` below 10,000 runs.
    p999_ms: Option<f64>,
    /// The slowest run that answered.
    max_ms: f64,
    rows: usize,
    digest: String,
    ordered_digest: String,
    /// The first rows of the first answer, for reading counts in the report.
    #[serde(default)]
    preview: String,
    /// Samples whose answer differed from the first one.
    digest_mismatches: usize,
    metrics: MetricsDelta,
    s3: S3ClassSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RotatingQueryStats {
    query: String,
    samples: usize,
    errors: usize,
    p50_ms: Option<f64>,
    p99_ms: Option<f64>,
    max_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RotatingSummary {
    total_queries: usize,
    errors: usize,
    concurrency: usize,
    wall_secs: f64,
    p50_ms: Option<f64>,
    p99_ms: Option<f64>,
    max_ms: f64,
    metrics: MetricsDelta,
    s3: S3ClassSnapshot,
    per_query: Vec<RotatingQueryStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ExplainCapture {
    tenant: String,
    query: String,
    ms: f64,
    files_scanned: Option<u64>,
    plan: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProfileCapture {
    tenant: String,
    query: String,
    seconds: u64,
    queries_completed: u64,
    file: String,
    /// On-CPU samples (`sample`'s top-of-stack counts without idle waits).
    #[serde(default)]
    on_cpu_samples: u64,
    /// On-CPU samples by category of the frame on top of the stack.
    #[serde(default)]
    categories: BTreeMap<String, u64>,
    /// The heaviest on-CPU frames by self time, demangled: (frame, samples).
    top_frames: Vec<(String, u64)>,
}

/// Nearest-rank percentile `q` over `sorted` successful latencies and `failures` failed
/// attempts, which rank as slower than every success. `None` below `min_samples` attempts, and
/// when the percentile falls among the failures.
fn percentile(sorted: &[f64], failures: usize, q: f64, min_samples: usize) -> Option<f64> {
    let attempts = sorted.len() + failures;
    if attempts == 0 || attempts < min_samples {
        return None;
    }
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "nearest-rank index"
    )]
    let rank = ((q * attempts as f64).ceil() as usize).clamp(1, attempts);
    sorted.get(rank - 1).copied()
}

/// Cuts `s` to at most `max` bytes, on a character boundary.
fn truncate_utf8(s: &mut String, max: usize) {
    if s.len() > max {
        s.truncate(s.floor_char_boundary(max));
    }
}

/// The first rows of an answer as JSON, at most 300 bytes.
fn answer_preview(rows: &[serde_json::Value]) -> String {
    let mut preview = serde_json::to_string(&rows[..rows.len().min(3)]).unwrap_or_default();
    truncate_utf8(&mut preview, 300);
    preview
}

struct Sample {
    ms: f64,
    rows: usize,
    preview: String,
    digest: String,
    ordered: String,
}

struct Ctx<'a> {
    sql: Arc<Sql>,
    metrics_client: reqwest::Client,
    backend: &'a S3Backend,
}

/// Runs `sql` `runs` times on `concurrency` clients (after `warmup` untimed runs) and returns
/// the measurement with metric and S3 deltas over the timed runs.
#[expect(clippy::too_many_arguments, reason = "internal driver")]
async fn measure(
    ctx: &Ctx<'_>,
    node: &NodeHandle,
    phase: &str,
    tenant: &str,
    q: &MixQuery,
    runs: usize,
    warmup: usize,
    concurrency: usize,
) -> Result<Measurement> {
    let base = node.http_url();
    for _ in 0..warmup {
        ctx.sql.query(&base, &q.sql).await?;
    }
    let m_before = scrape(&ctx.metrics_client, node).await?;
    let s_before = ctx.backend.counters.class_snapshot();
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = JoinSet::new();
    for _ in 0..concurrency.max(1) {
        let sql = Arc::clone(&ctx.sql);
        let next = Arc::clone(&next);
        let base = base.clone();
        let text = q.sql.clone();
        tasks.spawn(async move {
            let mut out = Vec::new();
            let mut errors = Vec::new();
            while next.fetch_add(1, Ordering::Relaxed) < runs as u64 {
                match sql.query(&base, &text).await {
                    Ok(a) => {
                        let (digest, ordered) = answer_digest(&a.rows);
                        let preview = if out.is_empty() {
                            answer_preview(&a.rows)
                        } else {
                            String::new()
                        };
                        out.push(Sample {
                            ms: a.ms,
                            rows: a.rows.len(),
                            preview,
                            digest,
                            ordered,
                        });
                    }
                    Err(e) => errors.push(e.to_string()),
                }
            }
            (out, errors)
        });
    }
    let mut samples = Vec::with_capacity(runs);
    let mut errors = Vec::new();
    while let Some(r) = tasks.join_next().await {
        let (s, e) = r?;
        samples.extend(s);
        errors.extend(e);
    }
    let s_after = ctx.backend.counters.class_snapshot();
    let m_after = scrape(&ctx.metrics_client, node).await?;
    if let Some(e) = errors.first() {
        eprintln!(
            "[read-bench] {} error(s) on {} ({tenant}): {e}",
            errors.len(),
            q.name
        );
    }
    let first = samples.first().context(format!(
        "every run of {} ({tenant}) failed: {}",
        q.name,
        errors.first().map_or("", String::as_str)
    ))?;
    let digest = first.digest.clone();
    let ordered_digest = first.ordered.clone();
    let rows = first.rows;
    let preview = first.preview.clone();
    let digest_mismatches = samples.iter().filter(|s| s.digest != digest).count();
    let mut lat: Vec<f64> = samples.iter().map(|s| s.ms).collect();
    lat.sort_by(f64::total_cmp);
    Ok(Measurement {
        phase: phase.to_string(),
        tenant: tenant.to_string(),
        query: q.name.to_string(),
        family: q.family.to_string(),
        weight: q.weight,
        sql: q.sql.clone(),
        samples: lat.len(),
        errors: errors.len(),
        p50_ms: percentile(&lat, errors.len(), 0.50, 1),
        p99_ms: percentile(&lat, errors.len(), 0.99, P99_MIN_SAMPLES),
        p999_ms: percentile(&lat, errors.len(), 0.999, P999_MIN_SAMPLES),
        max_ms: lat.last().copied().unwrap_or(0.0),
        rows,
        digest,
        ordered_digest,
        preview,
        digest_mismatches,
        metrics: metrics_delta(&m_before, &m_after),
        s3: s_after.delta_since(&s_before),
    })
}

/// Salt of the rotating phase's tenant draws. It is not `INGEST_TENANT_SALT`, so the queries do
/// not replay the order the tenants were written in.
const ROTATING_TENANT_SALT: u64 = 0x2545_f491_4f6c_dd1d;

/// Most Zipf draws to spend on one request before giving up on finding a tenant with rows.
const ROTATING_MAX_DRAWS: u64 = 100_000;

/// The rotating phase's (query name, SQL) sequence. Request `i` takes the next Zipf-picked tenant
/// that has rows in the snapshot and the next query of the mix, and a query's `k`-th turn builds
/// its SQL with vocabulary index `k`, so its terms and service change from turn to turn.
///
/// `tenants` is the size of the pool the snapshot was written with. A draw that lands on a tenant
/// without rows is discarded, which keeps the Zipf weights among the tenants that have rows.
fn rotating_schedule(
    vocabulary: &Vocabulary,
    anchor_expr: &str,
    tenants: usize,
    rows_per_tenant: &BTreeMap<String, u64>,
    total_queries: usize,
    only_queries: &[String],
) -> Result<Vec<(String, String)>> {
    let pool = TenantPool::new(tenants.max(1), TenantDistribution::Zipf);
    let has_rows = |tenant: &str| rows_per_tenant.get(tenant).is_some_and(|rows| *rows > 0);
    let mut draws = 0u64;
    let mut next_tenant = || -> Result<&str> {
        for _ in 0..ROTATING_MAX_DRAWS {
            let tenant = pool.pick(draws, ROTATING_TENANT_SALT);
            draws += 1;
            if has_rows(tenant) {
                return Ok(tenant);
            }
        }
        bail!(
            "no tenant with rows in the snapshot among {ROTATING_MAX_DRAWS} picks from its {tenants} tenants"
        )
    };
    let queries_for = |turn: u64, tenant: &str| -> Result<Vec<MixQuery>> {
        let mut qs = anchored_queries(vocabulary, anchor_expr, turn, tenant)?;
        if !only_queries.is_empty() {
            qs.retain(|q| only_queries.iter().any(|n| n == q.name));
        }
        Ok(qs)
    };
    let mix_len = queries_for(0, &pool.names()[0])?.len() as u64;
    ensure!(mix_len > 0, "no queries matched for rotating run");
    let mut schedule = Vec::with_capacity(total_queries);
    for seq in 0..total_queries as u64 {
        let tenant = next_tenant()?;
        let mut qs = queries_for(seq / mix_len, tenant)?;
        #[expect(clippy::cast_possible_truncation, reason = "modulo fits in usize")]
        let chosen = qs.swap_remove((seq % mix_len) as usize);
        schedule.push((chosen.name.to_string(), chosen.sql));
    }
    Ok(schedule)
}

/// Runs a deterministic rotating multi-tenant / multi-term sequence on a fresh process with zero
/// warm-up, exposing cross-tenant cache admission and miss amplification directly.
async fn measure_rotating(
    ctx: &Ctx<'_>,
    node: &NodeHandle,
    manifest: &SnapshotManifest,
    total_queries: usize,
    concurrency: usize,
    only_queries: &[String],
) -> Result<RotatingSummary> {
    let schedule = Arc::new(rotating_schedule(
        &manifest.vocabulary,
        &manifest.anchor.expr,
        manifest.config.tenants,
        &manifest.inventory.rows_per_tenant,
        total_queries,
        only_queries,
    )?);
    let base = node.http_url();
    let m_before = scrape(&ctx.metrics_client, node).await?;
    let s_before = ctx.backend.counters.class_snapshot();
    let start = Instant::now();
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = JoinSet::new();
    for _ in 0..concurrency.max(1) {
        let sql = Arc::clone(&ctx.sql);
        let schedule = Arc::clone(&schedule);
        let next = Arc::clone(&next);
        let base = base.clone();
        tasks.spawn(async move {
            let mut ok: Vec<(String, f64)> = Vec::new();
            let mut errs: Vec<(String, String)> = Vec::new();
            loop {
                #[expect(clippy::cast_possible_truncation, reason = "index fits in usize")]
                let idx = next.fetch_add(1, Ordering::Relaxed) as usize;
                let Some((name, text)) = schedule.get(idx) else {
                    break;
                };
                match sql.query(&base, text).await {
                    Ok(a) => ok.push((name.clone(), a.ms)),
                    Err(e) => errs.push((name.clone(), e.to_string())),
                }
            }
            (ok, errs)
        });
    }
    let mut all_lat: Vec<f64> = Vec::with_capacity(total_queries);
    let mut by_query: BTreeMap<String, (Vec<f64>, usize)> = BTreeMap::new();
    let mut total_errors = 0usize;
    while let Some(r) = tasks.join_next().await {
        let (ok, errs) = r?;
        for (name, ms) in ok {
            all_lat.push(ms);
            by_query.entry(name).or_default().0.push(ms);
        }
        for (name, err) in errs {
            total_errors += 1;
            let entry = by_query.entry(name.clone()).or_default();
            entry.1 += 1;
            if entry.1 == 1 {
                eprintln!("[read-bench] rotating error on {name}: {err}");
            }
        }
    }
    let wall_secs = start.elapsed().as_secs_f64();
    let s_after = ctx.backend.counters.class_snapshot();
    let m_after = scrape(&ctx.metrics_client, node).await?;
    all_lat.sort_by(f64::total_cmp);
    let mut per_query = Vec::with_capacity(by_query.len());
    for (query, (mut lats, errors)) in by_query {
        lats.sort_by(f64::total_cmp);
        per_query.push(RotatingQueryStats {
            query,
            samples: lats.len(),
            errors,
            p50_ms: percentile(&lats, errors, 0.50, 1),
            p99_ms: percentile(&lats, errors, 0.99, P99_MIN_SAMPLES),
            max_ms: lats.last().copied().unwrap_or(0.0),
        });
    }
    Ok(RotatingSummary {
        total_queries: all_lat.len(),
        errors: total_errors,
        concurrency: concurrency.max(1),
        wall_secs,
        p50_ms: percentile(&all_lat, total_errors, 0.50, 1),
        p99_ms: percentile(&all_lat, total_errors, 0.99, P99_MIN_SAMPLES),
        max_ms: all_lat.last().copied().unwrap_or(0.0),
        metrics: metrics_delta(&m_before, &m_after),
        s3: s_after.delta_since(&s_before),
        per_query,
    })
}

fn log_measurement(m: &Measurement) {
    eprintln!(
        "[read-bench] {:<8} {:<9} {:<22} n={:<5} p50={:>9} p99={:>9} max={:>9.1} rows={:<4} s3_get={:<6} s3_get_mib={:<8.1} hot/warm/cold MiB={}/{}/{}{}",
        m.phase,
        m.tenant,
        m.query,
        m.samples,
        fmt_ms(m.p50_ms),
        fmt_ms(m.p99_ms),
        m.max_ms,
        m.rows,
        m.s3.data.get_ops,
        mib(m.s3.data.get_bytes),
        fmt_mib(m.metrics.hot_bytes),
        fmt_mib(m.metrics.warm_bytes),
        fmt_mib(m.metrics.cold_bytes),
        if m.digest_mismatches > 0 {
            format!(" DIGEST MISMATCHES={}", m.digest_mismatches)
        } else {
            String::new()
        }
    );
}

#[expect(clippy::too_many_lines, reason = "one linear procedure")]
async fn run_arm(args: &RunArgs) -> Result<()> {
    let spiced = args
        .spiced
        .canonicalize()
        .with_context(|| format!("spiced not found at {}", args.spiced.display()))?;
    let data_dir = args.data_dir.canonicalize()?;
    let _lock = lock_data_dir(&data_dir)?;
    let manifest = load_manifest(&data_dir)?;
    let snapshot_digest = manifest_digest(&data_dir)?;
    let latency = S3LatencyMode::parse(&args.s3_latency)?;
    // What the flags name is checked before anything starts: a mistake found after the timed
    // phases would lose them.
    ensure!(
        args.arm != Arm::WarmNvme || args.warm_tier_mb > 0,
        "--arm warm-nvme needs a warm tier, and --warm-tier-mb is 0"
    );
    let tenants = resolve_tenants(&manifest.inventory, &args.tenants)?;
    let explain_tenant = args
        .explain_tenant
        .clone()
        .unwrap_or_else(|| tenants[0].clone());
    let plan = arm_plan(
        &manifest.vocabulary,
        &manifest.anchor.expr,
        args.seq,
        &tenants,
        &args.queries,
    )?;
    if !args.profile.is_empty() {
        ensure!(cfg!(target_os = "macos"), "--profile needs macOS `sample`");
        let (_, qs) = plan
            .iter()
            .find(|(t, _)| *t == explain_tenant)
            .context("--profile needs --explain-tenant among --tenants")?;
        for name in &args.profile {
            ensure!(
                qs.iter().any(|q| q.name == name),
                "--profile names '{name}', which is not among the queries this arm runs"
            );
        }
    }
    let load_start = load_average();
    if let Some(parent) = args.out.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let backend = start_backend(&data_dir, latency).await?;
    ensure_bucket_holds_snapshot(
        &data_file_stats(&backend.list_objects()?),
        &manifest.inventory.vortex_files,
    )?;
    let s3_start = backend.counters.class_snapshot();

    let node_dir = data_dir.join("nodes").join(args.arm.as_str());
    if node_dir.exists() {
        std::fs::remove_dir_all(&node_dir)?;
    }
    let warm_dir = node_dir.join("warm-tier");
    let warm_tier = match args.arm {
        Arm::ColdS3 => WarmTier::Off,
        Arm::WarmNvme => WarmTier::Dir {
            path: &warm_dir,
            mb: args.warm_tier_mb,
        },
    };
    let spicepod = render_spicepod(&PodOptions {
        s3_endpoint: &backend.proxy_endpoint,
        warm_tier,
        segment_cache_mb: args.segment_cache_mb,
        temp_dir: &node_dir.join("tmp"),
        frozen: true,
    });
    let mut node = Node {
        spiced: spiced.clone(),
        work_dir: node_dir.clone(),
        spicepod: spicepod.clone(),
        cpu_cores: args.cpu_cores,
        handle: None,
    };
    let ctx = Ctx {
        sql: Arc::new(Sql::new(Duration::from_secs(args.query_timeout_secs))?),
        metrics_client: reqwest::Client::new(),
        backend: &backend,
    };

    let mut measurements = Vec::new();
    let mut warm_restart = None;

    if args.arm == Arm::WarmNvme {
        // Pre-warm: every query once per tenant, then let the warm tier finish its fills.
        node.start().await?;
        for (tenant, qs) in &plan {
            for q in qs {
                let m = measure(&ctx, node.handle()?, "prewarm", tenant, q, 1, 0, 1).await?;
                log_measurement(&m);
                measurements.push(m);
            }
        }
        let resident = wait_resident_stable(&ctx, node.handle()?).await?;
        ensure!(
            resident > 0.0,
            "the warm tier holds nothing after the pre-warm pass ran every query, so the arm would measure cold reads"
        );
        node.stop();
        node.start().await?;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let (after, capacity) = warm_tier_after_restart(&ctx, node.handle()?).await?;
        eprintln!(
            "[read-bench] warm tier resident: {} MiB before restart, {} MiB after",
            fmt_mib(Some(resident)),
            fmt_mib(Some(after))
        );
        warm_restart = Some(WarmRestart {
            resident_before: Some(resident),
            resident_after: Some(after),
            capacity_after: Some(capacity),
        });
    }

    // First runs: each on a freshly started process (empty memory caches).
    if !args.cold_restart_each {
        start_for_timed_phase(&mut node, &ctx, args.arm).await?;
    }
    for (tenant, qs) in &plan {
        for q in qs {
            if args.cold_restart_each {
                start_for_timed_phase(&mut node, &ctx, args.arm).await?;
            }
            let m = measure(&ctx, node.handle()?, "first", tenant, q, 1, 0, 1).await?;
            log_measurement(&m);
            measurements.push(m);
        }
    }

    // Repeated runs on one process.
    start_for_timed_phase(&mut node, &ctx, args.arm).await?;
    for (tenant, qs) in &plan {
        for q in qs {
            let m = measure(
                &ctx,
                node.handle()?,
                "repeat",
                tenant,
                q,
                args.runs,
                args.warmup,
                args.concurrency,
            )
            .await?;
            log_measurement(&m);
            measurements.push(m);
        }
    }

    // Optional rotating multi-tenant / multi-term phase on a fresh process (no warm-up).
    let rotating = if args.rotating_runs > 0 {
        start_for_timed_phase(&mut node, &ctx, args.arm).await?;
        let rot = measure_rotating(
            &ctx,
            node.handle()?,
            &manifest,
            args.rotating_runs,
            args.concurrency,
            &args.queries,
        )
        .await?;
        eprintln!(
            "[read-bench] rotating n={} conc={} wall={:.1}s p50={} p99={} max={:.1}ms s3_get={} s3_get_mib={:.1} hot/warm/cold MiB={}/{}/{}",
            rot.total_queries,
            rot.concurrency,
            rot.wall_secs,
            fmt_ms(rot.p50_ms),
            fmt_ms(rot.p99_ms),
            rot.max_ms,
            rot.s3.data.get_ops,
            mib(rot.s3.data.get_bytes),
            fmt_mib(rot.metrics.hot_bytes),
            fmt_mib(rot.metrics.warm_bytes),
            fmt_mib(rot.metrics.cold_bytes),
        );
        Some(rot)
    } else {
        None
    };

    // EXPLAIN ANALYZE on the explain tenant, after the timed runs.
    let mut explains = Vec::new();
    if let Some((tenant, qs)) = plan.iter().find(|(t, _)| *t == explain_tenant) {
        let base = node.handle()?.http_url();
        for q in qs {
            let start = Instant::now();
            let text = ctx
                .sql
                .explain(&base, &format!("EXPLAIN ANALYZE {}", q.sql))
                .await?;
            explains.push(ExplainCapture {
                tenant: tenant.clone(),
                query: q.name.to_string(),
                ms: start.elapsed().as_secs_f64() * 1000.0,
                files_scanned: files_scanned(&text),
                plan: text,
            });
        }
    }

    // CPU profiles.
    let mut profiles = Vec::new();
    if !args.profile.is_empty() {
        let (tenant, qs) = plan
            .iter()
            .find(|(t, _)| *t == explain_tenant)
            .context("--profile needs --explain-tenant among --tenants")?;
        let out_dir = args
            .out
            .parent()
            .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
        for name in &args.profile {
            let q = qs
                .iter()
                .find(|q| q.name == name)
                .with_context(|| format!("no query named '{name}'"))?;
            let file = out_dir.join(format!("profile-{}-{tenant}-{name}.txt", args.arm.as_str()));
            let p = profile_query(&ctx, node.handle()?, tenant, q, args, &file).await?;
            eprintln!(
                "[read-bench] profiled {name}: {} queries in {} s -> {}",
                p.queries_completed, p.seconds, p.file
            );
            profiles.push(p);
        }
    }
    node.stop();

    let s3_total = backend.counters.class_snapshot().delta_since(&s3_start);
    let results = ArmResults {
        metadata: RunMetadata {
            arm: args.arm,
            started_utc: chrono::Utc::now().to_rfc3339(),
            git_sha: git_sha(),
            spiced_version: spiced_version(&spiced),
            host: host_description(),
            s3_latency: latency.display_name(),
            tenants,
            seq: args.seq,
            runs: args.runs,
            warmup: args.warmup,
            concurrency: args.concurrency,
            cold_restart_each: args.cold_restart_each,
            segment_cache_mb: args.segment_cache_mb,
            warm_tier_mb: (args.arm == Arm::WarmNvme).then_some(args.warm_tier_mb),
            cpu_cores: args.cpu_cores,
            anchor_expr: manifest.anchor.expr.clone(),
            snapshot_digest: Some(snapshot_digest),
            spicepod: spicepod.replace(&backend.proxy_endpoint, "<proxy>"),
            load_start,
            load_end: load_average(),
        },
        warm_restart,
        measurements,
        rotating,
        explains,
        profiles,
        s3_total,
    };
    if let Some(parent) = args.out.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&args.out, serde_json::to_vec_pretty(&results)?)?;
    eprintln!("[read-bench] wrote {}", args.out.display());
    drop(node);
    drop(backend);
    ensure_snapshot_unchanged(&results.s3_total.data).with_context(|| {
        format!(
            "the snapshot changed while the arm measured it; {} holds what was measured",
            args.out.display()
        )
    })
}

/// An arm measures a static snapshot: it must neither write nor delete a data file.
fn ensure_snapshot_unchanged(data: &ClassSnapshot) -> Result<()> {
    ensure!(
        data.writes() == 0,
        "the arm wrote {} and deleted {} data file(s)",
        data.put_ops,
        data.delete_ops
    );
    Ok(())
}

/// The tenants an arm queries: `requested`, or the tenants the snapshot's inventory covers when
/// none is requested. Each must have rows in the snapshot.
fn resolve_tenants(inventory: &Inventory, requested: &[String]) -> Result<Vec<String>> {
    let tenants: Vec<String> = if requested.is_empty() {
        inventory.tenants.keys().cloned().collect()
    } else {
        requested.to_vec()
    };
    ensure!(
        !tenants.is_empty(),
        "the snapshot's inventory covers no tenant; pass --tenants"
    );
    for tenant in &tenants {
        ensure!(
            inventory
                .rows_per_tenant
                .get(tenant)
                .is_some_and(|rows| *rows > 0),
            "tenant '{tenant}' has no rows in the snapshot; its {} tenants are {} to {}",
            inventory.rows_per_tenant.len(),
            inventory
                .rows_per_tenant
                .keys()
                .next()
                .map_or("none", String::as_str),
            inventory
                .rows_per_tenant
                .keys()
                .next_back()
                .map_or("none", String::as_str)
        );
    }
    Ok(tenants)
}

/// The queries an arm runs for each tenant: the anchored mix, or the `only` queries of it.
/// Fails on a name the mix does not have.
fn arm_plan(
    vocabulary: &Vocabulary,
    anchor_expr: &str,
    seq: u64,
    tenants: &[String],
    only: &[String],
) -> Result<Vec<(String, Vec<MixQuery>)>> {
    let mut plan = Vec::with_capacity(tenants.len());
    for tenant in tenants {
        let mut qs = anchored_queries(vocabulary, anchor_expr, seq, tenant)?;
        for name in only {
            ensure!(
                qs.iter().any(|q| q.name == name),
                "no query named '{name}'; the mix has {}",
                qs.iter().map(|q| q.name).collect::<Vec<_>>().join(", ")
            );
        }
        if !only.is_empty() {
            qs.retain(|q| only.iter().any(|n| n == q.name));
        }
        plan.push((tenant.clone(), qs));
    }
    Ok(plan)
}

/// The warm tier's (resident, capacity) bytes. `spiced` publishes a capacity of 0 when the tier
/// is off or its directory could not be opened, so only a capacity above 0 is a warm tier in use.
fn warm_tier_bytes(s: &Scrape) -> Result<(f64, f64)> {
    let resident = gauge(s, "cayenne_resident_bytes", "warm").context(
        "`spiced` publishes no `cayenne_resident_bytes{tier=\"warm\"}`: the warm tier is not in use",
    )?;
    let capacity = gauge(s, "cayenne_capacity_bytes", "warm").context(
        "`spiced` publishes no `cayenne_capacity_bytes{tier=\"warm\"}`: the warm tier is not in use",
    )?;
    ensure!(
        capacity > 0.0,
        "`spiced` reports a warm tier of 0 bytes: it is off, or its directory could not be opened"
    );
    Ok((resident, capacity))
}

/// What a `spiced` that restarted after the pre-warm pass kept in its warm tier: the (resident,
/// capacity) bytes once the tier holds something.
fn warm_tier_kept(s: &Scrape) -> Result<Option<(f64, f64)>> {
    let (resident, capacity) = warm_tier_bytes(s)?;
    Ok((resident > 0.0).then_some((resident, capacity)))
}

/// The warm tier's (resident, capacity) bytes of a `spiced` that restarted after the pre-warm
/// pass. Fails when the tier is not in use, and when it is still empty 60 s after the restart.
async fn warm_tier_after_restart(ctx: &Ctx<'_>, node: &NodeHandle) -> Result<(f64, f64)> {
    let start = Instant::now();
    loop {
        let s = scrape(&ctx.metrics_client, node).await?;
        if let Some(bytes) = warm_tier_kept(&s).context("after a restart")? {
            return Ok(bytes);
        }
        ensure!(
            start.elapsed() < Duration::from_mins(1),
            "the warm tier is empty 60 s after `spiced` restarted: it kept nothing of what the pre-warm pass cached, so the arm would measure cold reads"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Starts a fresh `spiced` for a timed phase. In the warm arm it must come up with the warm tier
/// in use and holding bytes; without them the phase would measure cold reads.
async fn start_for_timed_phase(node: &mut Node, ctx: &Ctx<'_>, arm: Arm) -> Result<()> {
    node.start().await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    if arm == Arm::WarmNvme {
        warm_tier_after_restart(ctx, node.handle()?).await?;
    }
    Ok(())
}

/// Waits until the warm tier's resident bytes have not changed for 10 s, and returns them.
/// Fails when `spiced` has no warm tier in use, and when the bytes still change after 300 s.
async fn wait_resident_stable(ctx: &Ctx<'_>, node: &NodeHandle) -> Result<f64> {
    let start = Instant::now();
    let mut last = None;
    let mut stable_since = Instant::now();
    loop {
        let s = scrape(&ctx.metrics_client, node).await?;
        let (cur, _) = warm_tier_bytes(&s)?;
        if last != Some(cur) {
            last = Some(cur);
            stable_since = Instant::now();
        }
        if stable_since.elapsed() >= Duration::from_secs(10) {
            return Ok(cur);
        }
        ensure!(
            start.elapsed() < Duration::from_mins(5),
            "the warm tier's resident bytes still change after 300 s"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Runs `q` in a loop on `--concurrency` clients while macOS `sample` profiles `spiced`.
async fn profile_query(
    ctx: &Ctx<'_>,
    node: &NodeHandle,
    tenant: &str,
    q: &MixQuery,
    args: &RunArgs,
    file: &Path,
) -> Result<ProfileCapture> {
    let base = node.http_url();
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let mut tasks = JoinSet::new();
    for _ in 0..args.concurrency.max(1) {
        let sql = Arc::clone(&ctx.sql);
        let stop = Arc::clone(&stop);
        let done = Arc::clone(&done);
        let base = base.clone();
        let text = q.sql.clone();
        tasks.spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                if sql.query(&base, &text).await.is_ok() {
                    done.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = done.load(Ordering::Relaxed);
    let pid = node.pid().to_string();
    let secs = args.profile_secs.to_string();
    let file_s = file.display().to_string();
    let status = tokio::task::spawn_blocking(move || {
        Command::new("sample")
            .args([
                pid.as_str(),
                secs.as_str(),
                "-mayDie",
                "-file",
                file_s.as_str(),
            ])
            .output()
    })
    .await?
    .context("Failed to run macOS `sample`")?;
    let completed = done.load(Ordering::Relaxed) - before;
    stop.store(true, Ordering::Relaxed);
    while tasks.join_next().await.is_some() {}
    ensure!(
        status.status.success(),
        "`sample` failed: {}",
        String::from_utf8_lossy(&status.stderr)
    );
    let text = std::fs::read_to_string(file).with_context(|| {
        format!(
            "`sample` wrote no profile to {}: {}",
            file.display(),
            String::from_utf8_lossy(&status.stdout)
        )
    })?;
    let top = parse_sample_top(&text);
    Ok(ProfileCapture {
        tenant: tenant.to_string(),
        query: q.name.to_string(),
        seconds: args.profile_secs,
        queries_completed: completed,
        file: file.display().to_string(),
        on_cpu_samples: top.iter().map(|(_, n)| n).sum(),
        categories: categorize(&top),
        top_frames: top.into_iter().take(40).collect(),
    })
}

/// Frames a thread waits in rather than runs.
const IDLE_FRAMES: &[&str] = &[
    "__psynch_cvwait",
    "semaphore_wait_trap",
    "semaphore_timedwait_trap",
    "kevent",
    "__workq_kernreturn",
    "mach_msg2_trap",
    "swtch_pri",
    "__semwait_signal",
    "__select",
    "read  (in libsystem_kernel",
];

/// Coarse buckets for the frame on top of the stack, first match wins.
const CATEGORIES: &[(&str, &[&str])] = &[
    (
        "like / string match",
        &[
            "like",
            "memchr",
            "memmem",
            "regex",
            "contains",
            "starts_with",
            "ends_with",
        ],
    ),
    (
        "sort / top-k",
        &[
            "topk",
            "sort",
            "binary_heap",
            "lexsort",
            "row_converter",
            "RowConverter",
        ],
    ),
    (
        "hash aggregate",
        &[
            "aggregate",
            "group_values",
            "groupvalues",
            "hash_join",
            "hashbrown",
            "accumulator",
        ],
    ),
    (
        "vortex decode / scan",
        &["vortex", "onpair", "fsst", "fastlanes", "bitpack", "alp"],
    ),
    ("arrow kernels", &["arrow_", "arrow::"]),
    (
        "planning / sql",
        &[
            "sqlparser",
            "sql_to_rel",
            "optimizer",
            "datafusion_expr",
            "analyzer",
            "planner",
        ],
    ),
    (
        "allocation",
        &[
            "malloc", "free", "snmalloc", "alloc::", "realloc", "madvise",
        ],
    ),
    (
        "memcpy / memcmp",
        &[
            "_platform_memmove",
            "_platform_memcmp",
            "_platform_memset",
            "bzero",
        ],
    ),
    (
        "object store / io",
        &[
            "object_store",
            "reqwest",
            "hyper",
            "h2::",
            "tokio::io",
            "pread",
            "pwrite",
        ],
    ),
    ("tokio / runtime", &["tokio", "parking_lot", "crossbeam"]),
];

fn categorize(frames: &[(String, u64)]) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    for (name, n) in frames {
        let lower = name.to_ascii_lowercase();
        let cat = CATEGORIES
            .iter()
            .find(|(_, keys)| keys.iter().any(|k| lower.contains(&k.to_ascii_lowercase())))
            .map_or("other", |(c, _)| c);
        *out.entry(cat.to_string()).or_insert(0) += n;
    }
    out
}

/// The "Sort by top of stack" section of macOS `sample` output without idle waits:
/// (demangled frame, samples), heaviest first.
fn parse_sample_top(text: &str) -> Vec<(String, u64)> {
    let mut out = Vec::new();
    let mut in_section = false;
    for line in text.lines() {
        if line.starts_with("Sort by top of stack") {
            in_section = true;
            continue;
        }
        if !in_section {
            continue;
        }
        let t = line.trim();
        if t.is_empty() || t.starts_with("Binary Images") {
            if !out.is_empty() {
                break;
            }
            continue;
        }
        if let Some((name, count)) = t.rsplit_once(char::is_whitespace)
            && let Ok(n) = count.trim().parse::<u64>()
        {
            let name = name.trim();
            if IDLE_FRAMES.iter().any(|idle| name.starts_with(idle)) {
                continue;
            }
            // `symbol  (in image)`: demangle the symbol, keep the image.
            let (sym, image) = name
                .split_once("  (in ")
                .map_or((name, ""), |(s, i)| (s, i));
            let demangled = format!("{:#}", rustc_demangle::demangle(sym));
            let frame = if image.is_empty() {
                demangled
            } else {
                format!("{demangled}  (in {image}")
            };
            out.push((frame, n));
        }
    }
    out.sort_by_key(|f| std::cmp::Reverse(f.1));
    out
}

// ---------------------------------------------------------------------------------------------
// report

fn render_report(args: &ReportArgs) -> Result<String> {
    let data_dir = args.data_dir.canonicalize()?;
    let m = load_manifest(&data_dir)?;
    let digest = manifest_digest(&data_dir)?;
    let mut arms: Vec<ArmResults> = Vec::new();
    let mut matched_by_anchor_only: Vec<String> = Vec::new();
    for p in &args.results {
        let bytes = std::fs::read(p).with_context(|| format!("Failed to read {}", p.display()))?;
        let arm: ArmResults = serde_json::from_slice(&bytes)
            .with_context(|| format!("Failed to parse {}", p.display()))?;
        let identified = measured_on_snapshot(
            arm.metadata.snapshot_digest.as_deref(),
            &arm.metadata.anchor_expr,
            &digest,
            &m.anchor.expr,
        )
        .map_err(|why| {
            anyhow::anyhow!(
                "{} was measured on another snapshot than the one in {}: {why}",
                p.display(),
                args.data_dir.display()
            )
        })?;
        if !identified {
            matched_by_anchor_only.push(format!("`{}`", p.display()));
        }
        arms.push(arm);
    }
    let mut out = String::new();
    let inv = &m.inventory;
    let _ = writeln!(out, "## Snapshot\n");
    let _ = writeln!(
        out,
        "- Written by `{}` at `{}`; window `{}`..`{}` ({} h); `MAX(timestamp)` = `{}` (`{}`)",
        m.spiced_version,
        m.git_sha,
        utc(m.window_start_ns),
        utc(m.window_end_ns),
        m.config.hours,
        m.anchor.t_max_utc,
        m.anchor.column_type
    );
    let _ = writeln!(
        out,
        "- Corpus: {} ({} chunks, {} rows, {:.0} MiB raw in the ring)",
        if m.corpus.synthetic {
            "synthetic"
        } else {
            "harvested GitHub Actions logs"
        },
        m.corpus.chunks,
        m.corpus.ring_rows,
        mib(m.corpus.ring_raw_bytes)
    );
    let _ = writeln!(
        out,
        "- Ingested {} rows, {:.0} MiB raw OTLP in {:.0} s; all visible after {:.0} s; settled after {:.0} s more ({} data PUTs, {} data DELETEs after ingest)",
        m.ingest.rows,
        mib(m.ingest.raw_bytes),
        m.ingest.seconds,
        m.settle.seconds_to_visible,
        m.settle.seconds_to_settle,
        m.settle.data_writes_after_ingest.put_ops,
        m.settle.data_writes_after_ingest.delete_ops
    );
    let _ = writeln!(
        out,
        "- SQL rows {} = ledger: {}; reopening wrote {} data PUTs, {} data DELETEs",
        inv.total_rows,
        inv.ledger_matches,
        m.settle.reopen_requests.data.put_ops,
        m.settle.reopen_requests.data.delete_ops
    );
    for (name, t) in &inv.tenants {
        #[expect(clippy::cast_precision_loss, reason = "display ratio")]
        let share = t.rows as f64 / inv.total_rows.max(1) as f64 * 100.0;
        let _ = writeln!(
            out,
            "- `{name}`: {} rows ({share:.1}%), {:.0} MiB of `body`, {:.0} MiB raw OTLP",
            t.rows,
            mib(t.body_bytes),
            mib(t.raw_bytes_sent)
        );
    }
    let f = &inv.vortex_files;
    let _ = writeln!(
        out,
        "- `.vortex` files: {} ({:.1} MiB); size min/p10/p50/p90/max = {:.1}/{:.1}/{:.1}/{:.1}/{:.1} MiB; other objects: {} ({:.1} MiB)",
        f.count,
        mib(f.bytes),
        mib(f.min),
        mib(f.p10),
        mib(f.p50),
        mib(f.p90),
        mib(f.max),
        inv.other_objects,
        mib(inv.other_bytes)
    );
    let _ = writeln!(
        out,
        "- Live files (`files_scanned` of a full count): {}; per hourly partition: {}",
        inv.live_files,
        inv.live_files_by_hour
            .iter()
            .map(|(h, n)| format!("`{h}` {n}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let mismatched: Vec<_> = m.anchor_checks.iter().filter(|c| !c.plans_match).collect();
    let _ = writeln!(
        out,
        "- Anchor check: {} of {} `now()` logical plans match the anchored plan with literals masked ({} physical plans also match){}",
        m.anchor_checks.len() - mismatched.len(),
        m.anchor_checks.len(),
        m.anchor_checks.iter().filter(|c| c.physical_match).count(),
        if mismatched.is_empty() {
            String::new()
        } else {
            format!(
                " (differ: {})",
                mismatched
                    .iter()
                    .map(|c| format!("{}/{}", c.query, c.tenant))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    );
    if !matched_by_anchor_only.is_empty() {
        let _ = writeln!(
            out,
            "- Not shown to be of this snapshot (the results name no snapshot; only the time anchor matches): {}",
            matched_by_anchor_only.join(", ")
        );
    }

    for a in &arms {
        let md = &a.metadata;
        let _ = writeln!(
            out,
            "\n## Arm `{}`\n\n- Host load average at start `{}`, at end `{}`\n- S3 latency `{}`, segment cache {} MiB, warm tier {} MiB, {} cores, {} timed runs (+{} warm-up) at concurrency {}, first runs on a fresh process: {}",
            md.arm.as_str(),
            md.load_start,
            md.load_end,
            md.s3_latency,
            md.segment_cache_mb
                .map_or_else(|| "auto".to_string(), |v| v.to_string()),
            md.warm_tier_mb
                .map_or_else(|| "0".to_string(), |v| v.to_string()),
            md.cpu_cores,
            md.runs,
            md.warmup,
            md.concurrency,
            md.cold_restart_each
        );
        let _ = writeln!(
            out,
            "- Whole arm: {} data GETs ({:.1} MiB), {} data PUTs, {} data DELETEs, {} other GETs, {} other PUTs",
            a.s3_total.data.get_ops,
            mib(a.s3_total.data.get_bytes),
            a.s3_total.data.put_ops,
            a.s3_total.data.delete_ops,
            a.s3_total.other.get_ops,
            a.s3_total.other.put_ops
        );
        if a.s3_total.data.writes() > 0 {
            let _ = writeln!(
                out,
                "- **The arm changed the snapshot's data files, so it did not measure a static snapshot**"
            );
        }
        if let Some(w) = &a.warm_restart {
            let _ = writeln!(
                out,
                "- Warm tier resident: {} MiB before restart, {} MiB after (capacity {} MiB)",
                fmt_mib(w.resident_before),
                fmt_mib(w.resident_after),
                fmt_mib(w.capacity_after)
            );
        }
        let _ = writeln!(
            out,
            "\n| tenant | query | files scanned/live | listed/pruned per q | first ms | first data GETs | first cold MiB | p50 ms | p99 ms | p99.9 ms | max ms | n | errors | GETs/q | S3 MiB/q | hot MiB/q | warm MiB/q | cold MiB/q | rows |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
        );
        for rep in a.measurements.iter().filter(|x| x.phase == "repeat") {
            let first = a
                .measurements
                .iter()
                .find(|x| x.phase == "first" && x.tenant == rep.tenant && x.query == rep.query);
            // Requests and bytes are those of every timed run, failed ones included.
            #[expect(clippy::cast_precision_loss, reason = "per-query averages")]
            let n = (rep.samples + rep.errors).max(1) as f64;
            #[expect(clippy::cast_precision_loss, reason = "per-query averages")]
            let per_q = |v: u64| v as f64 / n;
            let files = a
                .explains
                .iter()
                .find(|e| e.tenant == rep.tenant && e.query == rep.query)
                .and_then(|e| e.files_scanned)
                .map_or_else(|| "-".to_string(), |f| format!("{f}/{}", inv.live_files));
            let _ = writeln!(
                out,
                "| {} | {} | {files} | {:.0}/{:.0} | {} | {} | {} | {} | {} | {} | {:.1} | {} | {} | {:.1} | {:.2} | {} | {} | {} | {} |",
                rep.tenant,
                rep.query,
                rep.metrics.files_listed / n,
                rep.metrics.files_pruned / n,
                first.map_or_else(|| "-".to_string(), |f| format!("{:.1}", f.max_ms)),
                first.map_or_else(|| "-".to_string(), |f| f.s3.data.get_ops.to_string()),
                first.map_or_else(
                    || "-".to_string(),
                    |f| format!("{:.1}", mib(f.s3.data.get_bytes))
                ),
                fmt_ms(rep.p50_ms),
                fmt_ms(rep.p99_ms),
                fmt_ms(rep.p999_ms),
                rep.max_ms,
                rep.samples,
                rep.errors,
                per_q(rep.s3.data.get_ops),
                per_q(rep.s3.data.get_bytes) / 1_048_576.0,
                fmt_mib(rep.metrics.hot_bytes.map(|v| v / n)),
                fmt_mib(rep.metrics.warm_bytes.map(|v| v / n)),
                fmt_mib(rep.metrics.cold_bytes.map(|v| v / n)),
                rep.rows
            );
        }
    }

    // Answers, from the first arm's first runs.
    if let Some(a) = arms.first() {
        let _ = writeln!(
            out,
            "\n## Answers (`{}` first runs)\n\n| tenant | query | rows | first rows |\n|---|---|---:|---|",
            a.metadata.arm.as_str()
        );
        for x in a.measurements.iter().filter(|x| x.phase == "first") {
            let mut p = x.preview.replace('|', "\\|");
            truncate_utf8(&mut p, 120);
            let _ = writeln!(out, "| {} | {} | {} | `{p}` |", x.tenant, x.query, x.rows);
        }
    }

    // EXPLAIN ANALYZE and profiles.
    for a in &arms {
        if !a.explains.is_empty() {
            let _ = writeln!(
                out,
                "\n## `EXPLAIN ANALYZE` (`{}`, after the timed runs)\n\n| tenant | query | ms | files scanned/live | operators | predicate pushed into the scan | heaviest operators (elapsed_compute) |\n|---|---|---:|---:|---|---|---|",
                a.metadata.arm.as_str()
            );
            for e in &a.explains {
                let s = summarize_plan(&e.plan);
                let _ = writeln!(
                    out,
                    "| {} | {} | {:.1} | {}/{} | {} | `{}` | {} |",
                    e.tenant,
                    e.query,
                    e.ms,
                    e.files_scanned
                        .map_or_else(|| "-".to_string(), |f| f.to_string()),
                    inv.live_files,
                    s.operators.join(" > "),
                    s.scan_predicate.replace('|', "\\|"),
                    s.heaviest
                        .iter()
                        .map(|(op, t)| format!("{op} {t}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
        }
        for p in &a.profiles {
            #[expect(clippy::cast_precision_loss, reason = "display shares")]
            let total = p.on_cpu_samples.max(1) as f64;
            let mut cats: Vec<_> = p.categories.iter().collect();
            cats.sort_by(|x, y| y.1.cmp(x.1));
            let _ = writeln!(
                out,
                "\n### Profile `{}` {} (`{}`): {} queries in {} s, {} on-CPU samples\n\n- By category of the frame on top of the stack: {}\n- Heaviest frames:",
                p.query,
                p.tenant,
                a.metadata.arm.as_str(),
                p.queries_completed,
                p.seconds,
                p.on_cpu_samples,
                cats.iter()
                    .map(|(c, n)| {
                        #[expect(clippy::cast_precision_loss, reason = "display shares")]
                        let share = **n as f64 / total * 100.0;
                        format!("{c} {share:.0}%")
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            for (frame, n) in p.top_frames.iter().take(12) {
                let mut f = frame.clone();
                truncate_utf8(&mut f, 140);
                #[expect(clippy::cast_precision_loss, reason = "display shares")]
                let share = *n as f64 / total * 100.0;
                let _ = writeln!(out, "  - {share:.1}% `{f}`");
            }
        }
    }

    // Correctness across arms.
    if arms.len() >= 2 {
        let _ = writeln!(out, "\n## Correctness across arms\n");
        let mut bad = Vec::new();
        let mut reordered = Vec::new();
        let mut unmatched = Vec::new();
        let mut compared = 0usize;
        for x in arms[0].measurements.iter().filter(|x| x.phase != "prewarm") {
            for other in &arms[1..] {
                let pair = |y: &Measurement| {
                    format!(
                        "{}/{} ({} {} vs {} {})",
                        x.tenant,
                        x.query,
                        arms[0].metadata.arm.as_str(),
                        x.phase,
                        other.metadata.arm.as_str(),
                        y.phase
                    )
                };
                let mut matched = false;
                for y in other
                    .measurements
                    .iter()
                    .filter(|y| y.phase != "prewarm" && y.tenant == x.tenant && y.query == x.query)
                {
                    // Answers to different SQL (another `--seq`) say nothing about each other.
                    if x.sql != y.sql {
                        continue;
                    }
                    matched = true;
                    compared += 1;
                    if x.digest != y.digest || x.digest_mismatches > 0 || y.digest_mismatches > 0 {
                        bad.push(pair(y));
                    } else if x.ordered_digest != y.ordered_digest && x.sql.contains("ORDER BY") {
                        reordered.push(pair(y));
                    }
                }
                if !matched {
                    unmatched.push(format!(
                        "{}/{} {} (`{}`)",
                        x.tenant,
                        x.query,
                        x.phase,
                        other.metadata.arm.as_str()
                    ));
                }
            }
        }
        let list = |items: &[String]| {
            if items.is_empty() {
                "none".to_string()
            } else {
                items.join(", ")
            }
        };
        let empty: Vec<_> = arms[0]
            .measurements
            .iter()
            .filter(|x| x.phase == "repeat" && x.rows == 0)
            .map(|x| format!("{}/{}", x.tenant, x.query))
            .collect();
        let _ = writeln!(
            out,
            "- {compared} (arm, phase) pairs compared by answer digest; mismatches: {}",
            list(&bad)
        );
        let _ = writeln!(
            out,
            "- Same rows in another order, for queries with `ORDER BY`: {}",
            list(&reordered)
        );
        let _ = writeln!(
            out,
            "- Measured in `{}` with no measurement of the same SQL in another arm: {}",
            arms[0].metadata.arm.as_str(),
            list(&unmatched)
        );
        let _ = writeln!(out, "- Queries with empty answers: {}", list(&empty));
    }

    // Weighted bottlenecks.
    let _ = writeln!(
        out,
        "\n## Weighted bottlenecks (weight x repeated-run latency: p99 where it is reported, else the slowest run that answered)\n"
    );
    for a in &arms {
        let mut rows: Vec<(f64, &Measurement, f64)> = a
            .measurements
            .iter()
            .filter(|x| x.phase == "repeat")
            .map(|x| {
                let lat = x.p99_ms.unwrap_or(x.max_ms);
                #[expect(clippy::cast_precision_loss, reason = "weights are small")]
                let w = x.weight as f64;
                (w * lat, x, lat)
            })
            .collect();
        let total: f64 = rows.iter().map(|r| r.0).sum();
        rows.sort_by(|a, b| b.0.total_cmp(&a.0));
        let _ = writeln!(
            out,
            "### `{}`\n\n| rank | tenant | query | weight | latency ms | share | errors |\n|---:|---|---|---:|---:|---:|---:|",
            a.metadata.arm.as_str()
        );
        for (i, (score, x, lat)) in rows.iter().enumerate() {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {lat:.1} | {:.1}% | {} |",
                i + 1,
                x.tenant,
                x.query,
                x.weight,
                score / total.max(1e-9) * 100.0,
                x.errors
            );
        }
        let _ = writeln!(out);
    }

    // Rotating multi-tenant / multi-term mix summary, when present.
    if arms.iter().any(|a| a.rotating.is_some()) {
        let _ = writeln!(out, "## Rotating multi-tenant / multi-term mix\n");
        for a in &arms {
            let Some(rot) = &a.rotating else {
                continue;
            };
            let _ = writeln!(
                out,
                "### `{}` (`n={}`, concurrency `{}`, wall `{:.1}s`, p50 `{}`, p99 `{}`, max `{:.1} ms`, S3 data GETs `{}` / `{:.1} MiB`, hot/warm/cold `{}/{}/{}` MiB)\n",
                a.metadata.arm.as_str(),
                rot.total_queries,
                rot.concurrency,
                rot.wall_secs,
                fmt_ms(rot.p50_ms),
                fmt_ms(rot.p99_ms),
                rot.max_ms,
                rot.s3.data.get_ops,
                mib(rot.s3.data.get_bytes),
                fmt_mib(rot.metrics.hot_bytes),
                fmt_mib(rot.metrics.warm_bytes),
                fmt_mib(rot.metrics.cold_bytes),
            );
            let _ = writeln!(
                out,
                "| query | n | errors | p50 ms | p99 ms | max ms |\n|---|---:|---:|---:|---:|---:|"
            );
            for q in &rot.per_query {
                let _ = writeln!(
                    out,
                    "| {} | {} | {} | {} | {} | {:.1} |",
                    q.query,
                    q.samples,
                    q.errors,
                    fmt_ms(q.p50_ms),
                    fmt_ms(q.p99_ms),
                    q.max_ms
                );
            }
            let _ = writeln!(out);
        }
    }
    Ok(out)
}

struct PlanSummary {
    operators: Vec<String>,
    scan_predicate: String,
    heaviest: Vec<(String, String)>,
}

/// The physical plan's operator chain, the predicate on its `DataSourceExec`, and the three
/// operators with the largest `elapsed_compute`.
fn summarize_plan(explain: &str) -> PlanSummary {
    let physical = {
        let p = plan_section(explain, "physical_plan");
        if p.is_empty() {
            plan_section(explain, "Plan with Metrics")
        } else {
            p
        }
    };
    let body = if physical.is_empty() {
        explain
    } else {
        physical
    };
    let re_elapsed = regex::Regex::new(r"elapsed_compute=([0-9.]+)(ns|µs|us|ms|s)\b")
        .unwrap_or_else(|_| unreachable!());
    let mut operators = Vec::new();
    let mut scan_predicate = String::new();
    let mut timed: Vec<(String, f64, String)> = Vec::new();
    for line in body.lines() {
        let t = line.trim_start();
        if t.is_empty() || t.starts_with("--") {
            continue;
        }
        let name: String = t
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if name.is_empty() || !name.ends_with("Exec") {
            continue;
        }
        let short = name.trim_end_matches("Exec").to_string();
        let label = if name == "SortExec" && t.contains("TopK") {
            "SortTopK".to_string()
        } else if name == "AggregateExec" {
            let mode = t
                .split("mode=")
                .nth(1)
                .and_then(|m| m.split(',').next())
                .unwrap_or("");
            format!("Aggregate({mode})")
        } else {
            short
        };
        if !matches!(
            label.as_str(),
            "Projection" | "BytesProcessed" | "SchemaCastScan" | "CoalesceBatches"
        ) {
            operators.push(label.clone());
        }
        if name == "DataSourceExec"
            && let Some(rest) = t.split("predicate: ").nth(1)
        {
            scan_predicate = rest.split(", metrics=").next().unwrap_or(rest).to_string();
        }
        if let Some(c) = re_elapsed.captures(t) {
            let v: f64 = c[1].parse().unwrap_or(0.0);
            let ns = v * match &c[2] {
                "ns" => 1.0,
                "µs" | "us" => 1e3,
                "ms" => 1e6,
                _ => 1e9,
            };
            timed.push((label, ns, format!("{}{}", &c[1], &c[2])));
        }
    }
    timed.sort_by(|a, b| b.1.total_cmp(&a.1));
    PlanSummary {
        operators,
        scan_predicate,
        heaviest: timed.into_iter().take(3).map(|(l, _, t)| (l, t)).collect(),
    }
}

// ---------------------------------------------------------------------------------------------
// helpers

#[expect(clippy::cast_precision_loss, reason = "display MiB")]
fn mib(bytes: u64) -> f64 {
    bytes as f64 / 1_048_576.0
}

fn fmt_mib(v: Option<f64>) -> String {
    v.map_or_else(|| "n/a".to_string(), |b| format!("{:.1}", b / 1_048_576.0))
}

fn fmt_ms(v: Option<f64>) -> String {
    v.map_or_else(|| "n/a".to_string(), |ms| format!("{ms:.1}"))
}

fn utc(ns: u64) -> String {
    i64::try_from(ns)
        .ok()
        .map(chrono::DateTime::from_timestamp_nanos)
        .map_or_else(|| ns.to_string(), |d| d.to_rfc3339())
}

fn spiced_version(spiced: &Path) -> String {
    Command::new(spiced)
        .arg("--version")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map_or_else(
            || "unknown".to_string(),
            |o| String::from_utf8_lossy(&o.stdout).trim().to_string(),
        )
}

fn git_sha() -> String {
    Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map_or_else(
            || "unknown".to_string(),
            |o| String::from_utf8_lossy(&o.stdout).trim().to_string(),
        )
}

fn load_average() -> String {
    Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map_or_else(String::new, |o| {
            String::from_utf8_lossy(&o.stdout).trim().to_string()
        })
}

fn host_description() -> String {
    let sysctl = |k: &str| {
        Command::new("sysctl")
            .args(["-n", k])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    };
    match (
        sysctl("machdep.cpu.brand_string"),
        sysctl("hw.ncpu"),
        sysctl("hw.memsize").and_then(|m| m.parse::<u64>().ok()),
    ) {
        (Some(cpu), Some(n), Some(mem)) => {
            format!(
                "{cpu}, {n} CPUs, {} GiB, {}",
                mem >> 30,
                std::env::consts::OS
            )
        }
        _ => format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masked_plans_ignore_only_literal_values() {
        let now = "FilterExec: timestamp@0 >= 1734567890123456789 AND scope_name@1 = tenant-01";
        let anchored =
            "FilterExec: timestamp@0 >= 1734560000000000000 AND scope_name@1 = tenant-01";
        let other = "FilterExec: CAST(timestamp@0 AS Int64) >= 1734560000000000000 AND scope_name@1 = tenant-01";
        let scan_a = "CayenneAccelerationExec: files_scanned=17\n  DataSourceExec: file_groups={2 groups: [[a.vortex:0..10], [b.vortex:0..5]]}, file_type=vortex, predicate: ts@0 >= 1";
        let scan_b = "CayenneAccelerationExec: files_scanned=18\n  DataSourceExec: file_groups={2 groups: [[c.vortex:0..10]]}, file_type=vortex, predicate: ts@0 >= 2";
        assert_eq!(mask_literals(scan_a), mask_literals(scan_b));
        assert_eq!(mask_literals(now), mask_literals(anchored));
        assert_ne!(mask_literals(now), mask_literals(other));
    }

    #[test]
    fn nearest_rank_percentiles_need_enough_samples() {
        let v: Vec<f64> = (1..=1000).map(f64::from).collect();
        assert_eq!(percentile(&v, 0, 0.5, 1), Some(500.0));
        assert_eq!(percentile(&v, 0, 0.99, P99_MIN_SAMPLES), Some(990.0));
        assert_eq!(percentile(&v[..999], 0, 0.99, P99_MIN_SAMPLES), None);
        assert_eq!(percentile(&v, 0, 0.999, P999_MIN_SAMPLES), None);
        assert_eq!(percentile(&[], 0, 0.5, 1), None);
    }

    #[test]
    fn failed_runs_rank_as_slower_than_every_answer() {
        let v: Vec<f64> = (1..=1000).map(f64::from).collect();
        // 990 answers and 10 failures: P99 is the slowest answer. One more failure puts it
        // among the failures.
        assert_eq!(
            percentile(&v[..990], 10, 0.99, P99_MIN_SAMPLES),
            Some(990.0)
        );
        assert_eq!(percentile(&v[..989], 11, 0.99, P99_MIN_SAMPLES), None);
        assert_eq!(percentile(&v[..989], 11, 0.5, 1), Some(500.0));
        assert_eq!(percentile(&[], 3, 0.5, 1), None);
    }

    #[test]
    fn previews_are_cut_on_a_character_boundary() {
        // Byte 300 of the serialized rows falls inside the first three-byte character.
        let rows =
            vec![serde_json::json!({ "body": format!("{}\u{754c}\u{754c}", "a".repeat(288)) })];
        let json = serde_json::to_string(&rows).expect("serialize the rows");
        assert!(
            !json.is_char_boundary(300),
            "the fixture must split a character"
        );
        let preview = answer_preview(&rows);
        assert_eq!(preview.len(), 298);
        assert!(json.starts_with(&preview));

        let mut short = "ab".to_string();
        truncate_utf8(&mut short, 300);
        assert_eq!(short, "ab");
    }

    fn vocabulary() -> Vocabulary {
        Vocabulary {
            services: (0..4).map(|i| format!("svc-{i}")).collect(),
            high_terms: (0..12).map(|i| format!("high{i:02}")).collect(),
            low_terms: (0..12).map(|i| format!("low{i:02}")).collect(),
        }
    }

    const ANCHOR: &str = "arrow_cast(1797965990954774368, 'Timestamp(ns, \"UTC\")')";

    #[test]
    fn tenants_come_from_the_snapshot_and_unknown_ones_are_rejected() {
        // Names are as wide as the tenant count, so a 100-tenant snapshot has no `tenant-01`.
        let names = TenantPool::new(100, TenantDistribution::Zipf)
            .names()
            .to_vec();
        assert_eq!(
            (names[0].as_str(), names[15].as_str()),
            ("tenant-001", "tenant-016")
        );
        let inventory = Inventory {
            rows_per_tenant: BTreeMap::from([
                ("tenant-001".to_string(), 10),
                ("tenant-016".to_string(), 3),
                ("tenant-050".to_string(), 1),
            ]),
            tenants: BTreeMap::from([
                ("tenant-001".to_string(), TenantInventory::default()),
                ("tenant-016".to_string(), TenantInventory::default()),
            ]),
            ..Inventory::default()
        };
        assert_eq!(
            resolve_tenants(&inventory, &[]).expect("the inventoried tenants"),
            ["tenant-001", "tenant-016"]
        );
        assert_eq!(
            resolve_tenants(&inventory, &["tenant-050".to_string()]).expect("a tenant with rows"),
            ["tenant-050"]
        );
        let err = resolve_tenants(&inventory, &["tenant-01".to_string()])
            .expect_err("a tenant the snapshot does not have");
        assert_eq!(
            err.to_string(),
            "tenant 'tenant-01' has no rows in the snapshot; its 3 tenants are tenant-001 to tenant-050"
        );
    }

    #[test]
    fn arm_plan_anchors_every_query_and_rejects_unknown_names() {
        let v = vocabulary();
        let tenants = ["tenant-01".to_string()];
        let all = arm_plan(&v, ANCHOR, 0, &tenants, &[]).expect("the whole mix");
        assert_eq!(all[0].1.len(), 12);
        assert!(
            all[0]
                .1
                .iter()
                .all(|q| !q.sql.contains("now()") && q.sql.contains(ANCHOR))
        );
        let one = arm_plan(&v, ANCHOR, 0, &tenants, &["count_term_hi".to_string()])
            .expect("one query of the mix");
        assert_eq!(
            one[0].1.iter().map(|q| q.name).collect::<Vec<_>>(),
            ["count_term_hi"]
        );
        let Err(err) = arm_plan(&v, ANCHOR, 0, &tenants, &["count_term_high".to_string()]) else {
            panic!("a misspelled query name is accepted");
        };
        assert!(
            err.to_string()
                .starts_with("no query named 'count_term_high'; the mix has count_term_hi, "),
            "{err}"
        );
    }

    #[test]
    fn anchoring_rejects_a_vocabulary_entry_that_contains_now() {
        let mut v = vocabulary();
        v.services[0] = "refresh-now()".to_string();
        let Err(err) = anchored_queries(&v, ANCHOR, 0, "tenant-01") else {
            panic!("a service named with now() is anchored");
        };
        assert_eq!(
            err.to_string(),
            "the vocabulary entry 'refresh-now()' contains now(), which the time anchor would rewrite"
        );
    }

    #[test]
    fn rotating_schedule_changes_each_query_terms_from_turn_to_turn() {
        // 12 queries and 12 high terms: a query's turns must not all land on one term.
        let every_tenant: BTreeMap<String, u64> = TenantPool::new(32, TenantDistribution::Zipf)
            .names()
            .iter()
            .map(|name| (name.clone(), 1))
            .collect();
        let schedule = rotating_schedule(&vocabulary(), ANCHOR, 32, &every_tenant, 1200, &[])
            .expect("the schedule");
        assert_eq!(schedule.len(), 1200);
        let turns: Vec<&str> = schedule
            .iter()
            .filter(|(name, _)| name == "count_term_hi")
            .map(|(_, sql)| {
                sql.split("LIKE '%")
                    .nth(1)
                    .and_then(|rest| rest.split('%').next())
                    .unwrap_or_default()
            })
            .collect();
        assert_eq!(turns.len(), 100);
        let terms: std::collections::BTreeSet<&str> = turns.iter().copied().collect();
        assert_eq!(terms.len(), 12, "{terms:?}");
        assert_eq!(&turns[..3], ["high00", "high01", "high02"]);
    }

    #[test]
    fn rotating_schedule_queries_only_tenants_with_rows() {
        // A small snapshot leaves tenants of the pool without rows; one more is listed with 0.
        let pool = TenantPool::new(100, TenantDistribution::Zipf);
        let mut rows: BTreeMap<String, u64> = pool
            .names()
            .iter()
            .step_by(3)
            .map(|name| (name.clone(), 500))
            .collect();
        rows.insert("tenant-002".to_string(), 0);
        let tenant_of = |sql: &str| -> String {
            sql.split("scope_name = '")
                .nth(1)
                .and_then(|rest| rest.split('\'').next())
                .unwrap_or_default()
                .to_string()
        };

        let schedule =
            rotating_schedule(&vocabulary(), ANCHOR, 100, &rows, 1200, &[]).expect("the schedule");
        let queried: std::collections::BTreeSet<String> =
            schedule.iter().map(|(_, sql)| tenant_of(sql)).collect();
        let without_rows: Vec<&String> = queried
            .iter()
            .filter(|tenant| rows.get(*tenant).is_none_or(|n| *n == 0))
            .collect();
        assert!(without_rows.is_empty(), "queried {without_rows:?}");
        assert!(queried.len() > 10, "only {queried:?}");
        assert!(queried.contains("tenant-001"), "{queried:?}");
        // The picks are the pool's own draws with the tenants without rows left out.
        let expected: Vec<String> = (0u64..)
            .map(|draw| pool.pick(draw, ROTATING_TENANT_SALT).to_string())
            .filter(|tenant| rows.get(tenant).is_some_and(|n| *n > 0))
            .take(5)
            .collect();
        let got: Vec<String> = schedule
            .iter()
            .take(5)
            .map(|(_, sql)| tenant_of(sql))
            .collect();
        assert_eq!(got, expected);

        let Err(err) = rotating_schedule(&vocabulary(), ANCHOR, 100, &BTreeMap::new(), 12, &[])
        else {
            panic!("a snapshot without rows has no tenant to query");
        };
        assert_eq!(
            err.to_string(),
            "no tenant with rows in the snapshot among 100000 picks from its 100 tenants"
        );
    }

    #[test]
    fn the_rotating_phase_does_not_replay_the_order_tenants_were_written_in() {
        // A sparse snapshot: 10,000 tenants and 1,243 frames, each stamped with an ingest draw.
        let pool = TenantPool::new(10_000, TenantDistribution::Zipf);
        let written: Vec<String> = (0..1243)
            .map(|frame| pool.pick(frame, INGEST_TENANT_SALT).to_string())
            .collect();
        let rows: BTreeMap<String, u64> = written.iter().map(|t| (t.clone(), 500)).collect();
        let schedule = rotating_schedule(&vocabulary(), ANCHOR, 10_000, &rows, 1243, &[])
            .expect("the schedule");
        let queried: Vec<String> = schedule
            .iter()
            .map(|(_, sql)| {
                sql.split("scope_name = '")
                    .nth(1)
                    .and_then(|rest| rest.split('\'').next())
                    .unwrap_or_default()
                    .to_string()
            })
            .collect();
        assert!(queried.iter().all(|tenant| rows.contains_key(tenant)));
        assert_ne!(queried, written);
        // Replaying the frames would query every tenant that has rows, most of them once.
        // Zipf draws among those tenants repeat the large ones and reach fewer.
        let distinct: std::collections::BTreeSet<&String> = queried.iter().collect();
        assert!(
            distinct.len() * 3 < rows.len() * 2,
            "{} of {} tenants queried",
            distinct.len(),
            rows.len()
        );
    }

    #[test]
    fn a_restarted_warm_tier_that_holds_nothing_is_not_warm() {
        let scrape_of = |resident: f64, capacity: f64| {
            Scrape(BTreeMap::from([
                (
                    "cayenne_resident_bytes{tier=\"warm\"}".to_string(),
                    resident,
                ),
                (
                    "cayenne_capacity_bytes{tier=\"warm\"}".to_string(),
                    capacity,
                ),
            ]))
        };
        let kept = |s: &Scrape| warm_tier_kept(s).map_err(|err| err.to_string());
        assert_eq!(kept(&scrape_of(6.0, 7.0)), Ok(Some((6.0, 7.0))));
        assert_eq!(kept(&scrape_of(0.0, 7.0)), Ok(None));
        assert_eq!(
            kept(&scrape_of(0.0, 0.0)),
            Err("`spiced` reports a warm tier of 0 bytes: it is off, or its directory could not be opened".to_string())
        );
    }

    #[test]
    fn an_arm_needs_the_data_files_populate_left() {
        let objects = |sizes: &[u64]| -> Vec<(String, u64)> {
            let mut objects: Vec<(String, u64)> = sizes
                .iter()
                .enumerate()
                .map(|(i, size)| (format!("state/data/{i}.vortex"), *size))
                .collect();
            objects.push(("state/meta/head".to_string(), 5));
            objects
        };
        let left = data_file_stats(&objects(&[10, 30]));
        assert_eq!(
            (left.count, left.bytes, left.min, left.max),
            (2, 40, 10, 30)
        );
        let check = |sizes: &[u64]| {
            ensure_bucket_holds_snapshot(&data_file_stats(&objects(sizes)), &left)
                .map_err(|err| err.to_string())
        };
        assert_eq!(check(&[30, 10]), Ok(()));
        assert_eq!(
            check(&[]),
            Err("the bucket does not hold the data files `populate` left: it has 0 of 0 bytes (sizes 0 to 0), the snapshot 2 of 40 bytes (sizes 10 to 30). `populate` a new snapshot".to_string())
        );
        // As many files and bytes, but not the same files.
        assert_eq!(
            check(&[20, 20]),
            Err("the bucket does not hold the data files `populate` left: it has 2 of 40 bytes (sizes 20 to 20), the snapshot 2 of 40 bytes (sizes 10 to 30). `populate` a new snapshot".to_string())
        );
    }

    #[test]
    fn results_are_matched_to_their_snapshot_by_digest() {
        let on = |digest: Option<&str>, anchor: &str| {
            measured_on_snapshot(digest, anchor, "aa11", ANCHOR).map_err(|err| err.to_string())
        };
        assert_eq!(on(Some("aa11"), ANCHOR), Ok(true));
        // Two snapshots written in the same hour can share the anchor.
        assert_eq!(
            on(Some("bb22"), ANCHOR),
            Err("its snapshot's `snapshot.json` has SHA-256 bb22, this one's aa11".to_string())
        );
        assert_eq!(on(None, ANCHOR), Ok(false));
        assert_eq!(
            on(Some("aa11"), "arrow_cast(1, 'Timestamp(ns)')"),
            Err(format!(
                "its queries are anchored at arrow_cast(1, 'Timestamp(ns)'), the snapshot's at {ANCHOR}"
            ))
        );
    }

    #[test]
    fn a_warm_tier_of_no_capacity_is_not_in_use() {
        let scrape_of = |series: &[(&str, f64)]| {
            Scrape(
                series
                    .iter()
                    .map(|(name, value)| ((*name).to_string(), *value))
                    .collect(),
            )
        };
        let resident = "cayenne_resident_bytes{tier=\"warm\"}";
        let capacity = "cayenne_capacity_bytes{tier=\"warm\"}";
        let bytes = |s: &Scrape| warm_tier_bytes(s).map_err(|err| err.to_string());

        assert_eq!(
            bytes(&scrape_of(&[(resident, 6.0), (capacity, 7.0)])),
            Ok((6.0, 7.0))
        );
        // What `spiced` publishes with the tier off, or when its directory cannot be opened.
        assert_eq!(
            bytes(&scrape_of(&[(resident, 0.0), (capacity, 0.0)])),
            Err("`spiced` reports a warm tier of 0 bytes: it is off, or its directory could not be opened".to_string())
        );
        assert_eq!(
            bytes(&scrape_of(&[(capacity, 7.0)])),
            Err("`spiced` publishes no `cayenne_resident_bytes{tier=\"warm\"}`: the warm tier is not in use".to_string())
        );
        // Another tier's gauges are not the warm tier's.
        assert_eq!(
            bytes(&scrape_of(&[
                ("cayenne_resident_bytes{tier=\"hot\"}", 6.0),
                ("cayenne_capacity_bytes{tier=\"hot\"}", 7.0)
            ])),
            Err("`spiced` publishes no `cayenne_resident_bytes{tier=\"warm\"}`: the warm tier is not in use".to_string())
        );
    }

    #[test]
    fn an_arm_that_writes_or_deletes_a_data_file_changed_the_snapshot() {
        let changed = |put_ops: u64, delete_ops: u64| {
            ensure_snapshot_unchanged(&ClassSnapshot {
                get_ops: 40,
                put_ops,
                delete_ops,
                ..ClassSnapshot::default()
            })
            .map_err(|err| err.to_string())
        };
        assert_eq!(changed(0, 0), Ok(()));
        assert_eq!(
            changed(2, 0),
            Err("the arm wrote 2 and deleted 0 data file(s)".to_string())
        );
        assert_eq!(
            changed(0, 3),
            Err("the arm wrote 0 and deleted 3 data file(s)".to_string())
        );
    }

    #[test]
    fn populate_sends_at_least_the_target_bytes() {
        let sizes = [64 * 1024, 1984 * 1024];
        let target = 8 << 20;
        let sent =
            |frames: u64| -> u64 { (0..frames).map(|i| sizes[pick_frame(i, sizes.len())]).sum() };
        let frames = frames_for_target(&sizes, target);
        assert!(sent(frames) >= target, "{} bytes", sent(frames));
        assert!(sent(frames - 1) < target, "{} bytes", sent(frames - 1));
        assert_eq!(frames_for_target(&sizes, 0), 1);
    }

    #[test]
    fn sample_top_of_stack_section_is_parsed_without_idle_frames() {
        let text = "Call graph:\n  1 main\n\nSort by top of stack, same collapsed (when >= 5):\n        __psynch_cvwait  (in libsystem_kernel.dylib)        900\n        memchr::find  (in spiced)        45\n        vortex::decode  (in spiced)        120\n\nBinary Images:\n";
        let top = parse_sample_top(text);
        assert_eq!(
            top,
            vec![
                ("vortex::decode  (in spiced)".to_string(), 120),
                ("memchr::find  (in spiced)".to_string(), 45)
            ]
        );
        assert_eq!(
            categorize(&top),
            BTreeMap::from([
                ("vortex decode / scan".to_string(), 120),
                ("like / string match".to_string(), 45)
            ])
        );
    }
}
