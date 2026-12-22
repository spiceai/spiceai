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

mod cayenne_harvest;
mod cluster;
mod corpus;
mod generator;
mod harvest;
mod metrics;
mod read_bench;
mod s3_proxy;
mod scenario;
mod scorecard;
mod workload;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use cluster::{LocalCluster, StateLocationConfig};
use metrics::{BenchResult, RunMetadata, ScoreBreakdown, StorageMetrics};
use s3_proxy::{S3Backend, S3LatencyMode, collect_local_vortex_sizes};
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use workload::{WorkloadConfig, WriteMode, run_workload};

const FTS_PENDING_NOTE: &str = "FTS: omitted";

#[derive(Parser)]
#[command(
    name = "otlp-logs-bench",
    about = "Self-contained local testbed & scorecard for OTLP log ingest into object-native Cayenne"
)]
struct Cli {
    /// Disable ANSI color output.
    #[arg(long, global = true)]
    no_color: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a self-contained OTLP log ingest + query benchmark and render the scorecard.
    Run(Box<RunArgs>),
    /// Compare two saved JSON benchmark runs side by side.
    Compare {
        /// Baseline JSON result path.
        baseline: PathBuf,
        /// Candidate JSON result path.
        candidate: PathBuf,
    },
    /// Render a saved JSON benchmark result as a terminal scorecard.
    Show {
        /// Saved JSON result path.
        path: PathBuf,
    },
    /// Render a mock color preview of the single-run and compare scorecards.
    Preview,
    /// Harvest or inspect a real-log OTLP corpus (`.otlp.zst` chunks + manifests).
    Corpus {
        #[command(subcommand)]
        command: CorpusCommands,
    },
    /// Drive an external Spice runtime with adaptive ramp/soak corpus replay, concurrent SQL queries, freshness probes, and OTLP metrics export.
    Scenario(Box<scenario::ScenarioArgs>),
    /// Read-only query benchmark on a static `otel_logs` snapshot: `populate` it once, then
    /// `run` one storage arm at a time and `report` them.
    ReadBench {
        #[command(subcommand)]
        command: read_bench::ReadBenchCommand,
    },
}

#[derive(Subcommand)]
enum CorpusCommands {
    /// Incrementally harvest real logs into sanitized `.otlp.zst` chunks.
    Harvest(Box<HarvestArgs>),
    /// Inspect an existing corpus directory's chunks, sources, and extracted queries.
    Inspect {
        /// Corpus root directory.
        dir: PathBuf,
    },
}

#[derive(Parser)]
struct HarvestArgs {
    /// Output corpus root directory (created if missing; safe to re-run incrementally).
    #[arg(long)]
    out: PathBuf,

    /// Comma-separated sources: `github-actions`, `github-artifacts`, `spice-sql`, `local-files`, `cayenne-vnext`.
    #[arg(long, value_delimiter = ',', default_values_t = vec![
        "github-actions".to_string(),
    ])]
    sources: Vec<String>,

    /// GitHub repositories (`owner/name`) for `github-actions` harvesting (defaults to public `spiceai/*` repos).
    #[arg(long, value_delimiter = ',')]
    repos: Vec<String>,

    /// Repository (`owner/name`) to download log artifacts from when `github-artifacts` is enabled.
    #[arg(long)]
    artifacts_repo: Option<String>,

    /// Maximum new completed workflow runs to download per repo in this invocation.
    #[arg(long, default_value_t = 30)]
    max_runs_per_repo: usize,

    /// Maximum new log artifacts to download when `github-artifacts` is enabled.
    #[arg(long, default_value_t = 25)]
    max_artifacts: usize,

    /// Soft cap on newly harvested uncompressed log volume in MiB (`0` = uncapped).
    #[arg(long, default_value_t = 1_024)]
    target_raw_mib: u64,

    /// Concurrent download workers for GitHub log/artifact archives.
    #[arg(long, default_value_t = 6)]
    concurrency: usize,

    /// Records packed per OTLP protobuf frame inside each `.otlp.zst` chunk.
    #[arg(long, default_value_t = harvest::default_frame_batch_size())]
    frame_batch_size: usize,

    /// Target uncompressed MiB per `.otlp.zst` chunk file before rolling over.
    #[arg(long, default_value_t = 32)]
    chunk_mib: u64,

    /// Minimum remaining GitHub REST API calls/hour reserved for other tools before pausing.
    #[arg(long, default_value_t = harvest::DEFAULT_GITHUB_RATE_LIMIT_RESERVE)]
    github_rate_limit_reserve: u64,

    /// Live Spice SQL base URL (e.g. `http://127.0.0.1:8090`) for `spice-sql` export.
    #[arg(long)]
    spice_sql: Option<String>,

    /// Optional API key sent as `X-API-Key` when querying `--spice-sql`.
    #[arg(long)]
    spice_sql_api_key: Option<String>,

    /// Local directory or file of raw logs (`.log`, `.txt`, `.jsonl`, `.zst`) for `local-files` source.
    #[arg(long)]
    local_logs: Option<PathBuf>,

    /// Source partition name used when ingesting `--local-logs`.
    #[arg(long, default_value = "k8s_local")]
    local_source_name: String,

    /// Object-native Cayenne `runtime.state.location` (`s3://<bucket>/<prefix>`, `file:///path`, or local path) for `cayenne-vnext`.
    #[arg(long)]
    cayenne_state_location: Option<String>,

    /// Dataset name inside the Cayenne catalog to read when `cayenne-vnext` is enabled.
    #[arg(long, default_value = "otel_logs")]
    cayenne_dataset: String,

    /// Output corpus source partition (`chunks/source=<name>/...`) for `cayenne-vnext`.
    #[arg(long, default_value = "live_cluster")]
    cayenne_source_name: String,

    /// Optional S3-compatible endpoint URL (e.g. `http://rustfs.spiceai-testing:9000`) for `cayenne-vnext`.
    #[arg(long)]
    cayenne_s3_endpoint: Option<String>,

    /// AWS region for S3-compatible `cayenne-vnext` state locations.
    #[arg(long, default_value = "us-east-1")]
    cayenne_s3_region: String,

    /// Comma-separated `log.source` values to skip when harvesting `cayenne-vnext` (prevents replay loops).
    #[arg(long, value_delimiter = ',', default_values_t = cayenne_harvest::DEFAULT_EXCLUDE_LOG_SOURCES.iter().map(|s| (*s).to_string()).collect::<Vec<_>>())]
    cayenne_exclude_sources: Vec<String>,

    /// When set, keep only `cayenne-vnext` rows whose `log.source` equals this value.
    #[arg(long)]
    cayenne_include_source: Option<String>,

    /// Chronological time-window size in minutes per `cayenne-vnext` scan.
    #[arg(long, default_value_t = 10)]
    cayenne_window_minutes: u64,

    /// Safety lag in seconds behind current UTC time when scanning a live `cayenne-vnext` store.
    #[arg(long, default_value_t = 5)]
    cayenne_safety_lag_seconds: u64,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum BackendArg {
    S3,
    Local,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum WriteModeArg {
    WriterOnly,
    AllNodes,
}

#[derive(Parser)]
struct RunArgs {
    /// Path to the `spiced` binary to benchmark.
    #[arg(long, default_value = "target/release/spiced")]
    spiced: PathBuf,

    /// Human-readable label for this run (shown on scorecard and saved filename).
    #[arg(long, default_value = "trunk-baseline")]
    label: String,

    /// Storage backend: `s3` (local `RustFS` via Docker + counting proxy) or `local` (`file://`).
    #[arg(long, value_enum, default_value_t = BackendArg::S3)]
    backend: BackendArg,

    /// S3 latency profile (`s3-standard`, `none`, or `<N>ms` such as `20ms`). Only for `--backend s3`.
    #[arg(long, default_value = "s3-standard")]
    s3_latency: String,

    /// Number of local `spiced` instances sharing `runtime.state.location`.
    #[arg(long, default_value_t = 1)]
    nodes: usize,

    /// Where OTLP log writers send traffic (`writer-only` for trunk; `all-nodes` for multi-node).
    #[arg(long, value_enum, default_value_t = WriteModeArg::WriterOnly)]
    write_mode: WriteModeArg,

    /// Number of concurrent OTLP gRPC export workers.
    #[arg(long, default_value_t = 64)]
    writers: usize,

    /// Log records per OTLP export request.
    #[arg(long, default_value_t = 4000)]
    batch_size: usize,

    /// Number of distinct pre-built, pre-encoded batches in the zero-copy ring buffer.
    #[arg(long, default_value_t = 64)]
    ring_size: usize,

    /// Timed ingest duration in seconds.
    #[arg(long, default_value_t = 30)]
    duration_secs: u64,

    /// Seconds one OTLP export may wait for its reply before it counts as failed and the writer
    /// reconnects. Without a bound, one lost reply would hang the run.
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..))]
    export_timeout_secs: u64,

    /// Number of distinct synthetic `service_name` values.
    #[arg(long, default_value_t = 64)]
    services: usize,

    /// Deterministic PRNG seed.
    #[arg(long, default_value_t = 42)]
    seed: u64,

    /// Number of post-ingest iterations per query (Q1-Q4).
    #[arg(long, default_value_t = 20)]
    post_query_runs: usize,

    /// Optional `runtime.query.memory_limit` in the generated `spicepod.yaml` (e.g. `4GiB`, `2GiB`).
    #[arg(long)]
    memory_limit: Option<String>,

    /// Optional CPU budget per `spiced` node (passed via `--cpu-cores`). When set, `total_cores = nodes * cpu_per_node`; otherwise uses the host's CPU count.
    #[arg(long)]
    cpu_per_node: Option<usize>,

    /// An extra argument for every `spiced` node, after the harness's own (repeat
    /// for several, e.g. `--spiced-arg=--allow-insecure-connections`).
    #[arg(long = "spiced-arg", allow_hyphen_values = true)]
    spiced_args: Vec<String>,

    /// Send an HTTP/2 PING on every OTLP gRPC connection (writers, probe, warmup) every
    /// N seconds, and fail an export with `Unavailable` once its connection leaves a
    /// PING unanswered for 20 s, so a stall fails within N + 20 s. Off by default, so a
    /// stalled connection holds its writer.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    grpc_keepalive_secs: Option<u64>,

    /// Optional `partition_by` expressions on the `otel_logs` dataset (repeatable).
    #[arg(long)]
    partition_by: Vec<String>,

    /// Optional path to a harvested real-log corpus directory (replaces synthetic generation).
    #[arg(long)]
    corpus: Option<PathBuf>,

    /// Optional upper UTC date bound (`YYYY-MM-DD`) when replaying `--corpus` for frozen A/B runs.
    #[arg(long)]
    corpus_max_date: Option<String>,

    /// Optional path to write the JSON result. Defaults to `results-<date>-<sha>.json`.
    #[arg(long)]
    out: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let use_color =
        !cli.no_color && std::env::var_os("NO_COLOR").is_none() && std::io::stdout().is_terminal();

    match cli.command {
        Commands::Preview => {
            let (base, cand) = scorecard::sample_preview_results();
            // Force color in preview unless explicitly disabled by --no-color or NO_COLOR.
            let preview_color = !cli.no_color && std::env::var_os("NO_COLOR").is_none();
            println!("{}", scorecard::render_single(&base, preview_color));
            println!("{}", scorecard::render_compare(&base, &cand, preview_color));
        }
        Commands::Show { path } => {
            let bytes = std::fs::read(&path)
                .with_context(|| format!("Failed to read {}", path.display()))?;
            let result: BenchResult = serde_json::from_slice(&bytes)?;
            println!("{}", scorecard::render_single(&result, use_color));
        }
        Commands::Compare {
            baseline,
            candidate,
        } => {
            let base: BenchResult = serde_json::from_slice(
                &std::fs::read(&baseline)
                    .with_context(|| format!("Failed to read {}", baseline.display()))?,
            )?;
            let cand: BenchResult = serde_json::from_slice(
                &std::fs::read(&candidate)
                    .with_context(|| format!("Failed to read {}", candidate.display()))?,
            )?;
            println!("{}", scorecard::render_compare(&base, &cand, use_color));
        }
        Commands::Corpus { command } => match command {
            CorpusCommands::Inspect { dir } => {
                print!("{}", corpus::format_corpus_inspection(&dir)?);
            }
            CorpusCommands::Harvest(h) => {
                let h = *h;
                let repos = if h.repos.is_empty() {
                    harvest::DEFAULT_GITHUB_REPOS
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect()
                } else {
                    h.repos
                };
                let cayenne_options = h.cayenne_state_location.map(|state_location| {
                    cayenne_harvest::CayenneHarvestOptions {
                        state_location,
                        dataset: h.cayenne_dataset,
                        s3_endpoint: h.cayenne_s3_endpoint,
                        s3_region: h.cayenne_s3_region,
                        exclude_sources: h
                            .cayenne_exclude_sources
                            .into_iter()
                            .filter(|s| !s.is_empty())
                            .collect(),
                        include_source: h.cayenne_include_source,
                        window_minutes: h.cayenne_window_minutes,
                        safety_lag_seconds: h.cayenne_safety_lag_seconds,
                    }
                });
                harvest::run_harvest(&harvest::HarvestConfig {
                    out_dir: h.out,
                    sources: h.sources,
                    repos,
                    artifacts_repo: h.artifacts_repo,
                    max_runs_per_repo: h.max_runs_per_repo,
                    max_artifacts: h.max_artifacts,
                    target_raw_mib: h.target_raw_mib,
                    concurrency: h.concurrency,
                    frame_batch_size: h.frame_batch_size,
                    chunk_mib: h.chunk_mib,
                    github_rate_limit_reserve: h.github_rate_limit_reserve,
                    spice_sql_url: h.spice_sql,
                    spice_sql_api_key: h.spice_sql_api_key,
                    local_logs_dir: h.local_logs,
                    local_source_name: h.local_source_name,
                    cayenne_options,
                    cayenne_source_name: h.cayenne_source_name,
                })
                .await?;
            }
        },
        Commands::Run(args) => {
            let args = *args;
            let result = execute_run(&args).await?;
            let out_path = args.out.unwrap_or_else(|| {
                let date = result
                    .metadata
                    .run_id
                    .split('-')
                    .next()
                    .unwrap_or(&result.metadata.run_id);
                let sha = result.metadata.git_sha.as_deref().unwrap_or("unknown");
                PathBuf::from(format!("results-{date}-{sha}.json"))
            });
            if let Some(parent) = out_path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(&out_path, serde_json::to_vec_pretty(&result)?)?;
            println!("\n{}", scorecard::render_single(&result, use_color));
            println!("Saved {}", out_path.display());
        }
        Commands::ReadBench { command } => read_bench::run(command).await?,
        Commands::Scenario(args) => {
            let cancelled = scenario::run_scenario(&args).await?;
            if cancelled {
                std::process::exit(130);
            }
        }
    }

    Ok(())
}

async fn execute_run(args: &RunArgs) -> Result<BenchResult> {
    let spiced_path = args
        .spiced
        .canonicalize()
        .with_context(|| format!("spiced binary not found at '{}'", args.spiced.display()))?;
    let spiced_version = detect_spiced_version(&spiced_path);
    let git_sha = detect_git_sha();

    let now = chrono::Utc::now();
    let run_id = now.format("%Y%m%d-%H%M%S").to_string();
    let needle_token = format!("NEEDLE_{run_id}");

    let mut s3_backend: Option<S3Backend> = None;
    let mut local_state_dir: Option<tempfile::TempDir> = None;

    let (backend_name, latency_desc, state_cfg) = match args.backend {
        BackendArg::S3 => {
            let mode = S3LatencyMode::parse(&args.s3_latency)?;
            eprintln!(
                "[otlp-logs-bench] Starting RustFS + counting proxy ({})...",
                mode.display_name()
            );
            let backend = S3Backend::start_rustfs(&run_id, mode).await?;
            let cfg = StateLocationConfig::S3 {
                endpoint: backend.proxy_endpoint.clone(),
                bucket: backend.bucket.clone(),
                access_key: backend.access_key.clone(),
                secret_key: backend.secret_key.clone(),
            };
            s3_backend = Some(backend);
            ("s3".to_string(), mode.display_name(), cfg)
        }
        BackendArg::Local => {
            let dir = tempfile::Builder::new()
                .prefix("otlp-logs-state-")
                .tempdir()?;
            let cfg = StateLocationConfig::LocalDir(dir.path().to_path_buf());
            local_state_dir = Some(dir);
            ("local".to_string(), "local file://".to_string(), cfg)
        }
    };

    eprintln!(
        "[otlp-logs-bench] Starting {} spiced instance(s) using {}...",
        args.nodes,
        spiced_path.display()
    );
    let cluster = LocalCluster::start(
        &spiced_path,
        args.nodes,
        &state_cfg,
        &args.partition_by,
        args.memory_limit.as_deref(),
        args.cpu_per_node,
        &args.spiced_args,
    )
    .await?;

    let metrics_http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .context("Failed to create metrics HTTP client")?;

    // Reset S3 and CPU counters right before the timed workload so startup ops don't pollute measurements.
    if let Some(ref s3) = s3_backend {
        s3.counters.reset();
    }
    for node in &cluster.nodes {
        node.reset_cpu_stats();
    }
    let compaction_before = scrape_cluster_compaction_metrics(&metrics_http, &cluster).await;

    let write_mode = match args.write_mode {
        WriteModeArg::WriterOnly => WriteMode::WriterOnly,
        WriteModeArg::AllNodes => WriteMode::AllNodes,
    };

    eprintln!(
        "[otlp-logs-bench] Running {}s OTLP ingest ({} writers x {} rows/batch, ring={}, mode={}) + live queries...",
        args.duration_secs,
        args.writers,
        args.batch_size,
        args.ring_size,
        write_mode.as_str()
    );
    let workload_out = run_workload(
        &cluster,
        &WorkloadConfig {
            writers: args.writers,
            batch_size: args.batch_size,
            ring_size: args.ring_size,
            duration: Duration::from_secs(args.duration_secs),
            services: args.services,
            seed: args.seed,
            needle_token,
            write_mode,
            post_query_runs: args.post_query_runs,
            grpc_keepalive: args.grpc_keepalive_secs.map(Duration::from_secs),
            corpus_dir: args.corpus.clone(),
            corpus_max_date: args.corpus_max_date.clone(),
            export_timeout: Duration::from_secs(args.export_timeout_secs),
        },
        s3_backend.as_ref().map(|s| s.counters.as_ref()),
    )
    .await?;

    // Collect compaction metrics, storage & S3 stats before shutting down.
    let compaction_after = scrape_cluster_compaction_metrics(&metrics_http, &cluster).await;
    let compaction_metrics =
        metrics::compaction_metric_deltas(&compaction_before, &compaction_after);

    let (s3_snap, tracked_s3, mut file_sizes) = if let Some(ref s3) = s3_backend {
        let sizes = s3.list_vortex_file_sizes().unwrap_or_default();
        (workload_out.ingest_s3_snapshot, true, sizes)
    } else {
        let sizes = local_state_dir
            .as_ref()
            .map_or_else(Vec::new, |d| collect_local_vortex_sizes(d.path()));
        (s3_proxy::S3OpSnapshot::default(), false, sizes)
    };

    file_sizes.sort_unstable();
    let live_data_files = file_sizes.len();
    let total_vortex_bytes: u64 = file_sizes.iter().sum();
    let median_file_bytes = if file_sizes.is_empty() {
        0
    } else {
        file_sizes[file_sizes.len() / 2]
    };

    let total_ops = s3_snap.put_ops
        + s3_snap.get_ops
        + s3_snap.head_ops
        + s3_snap.delete_ops
        + s3_snap.list_ops;
    let million_rows = {
        #[expect(clippy::cast_precision_loss, reason = "row counts fit in f64")]
        let rows = (workload_out.ingest.acked_rows + workload_out.ingest.probe_rows) as f64;
        (rows / 1_000_000.0).max(1e-6)
    };
    #[expect(clippy::cast_precision_loss, reason = "op counts fit in f64")]
    let ops_per_1m_rows = if tracked_s3 {
        total_ops as f64 / million_rows
    } else {
        0.0
    };
    #[expect(clippy::cast_precision_loss, reason = "op counts fit in f64")]
    let puts_per_1m_rows = if tracked_s3 {
        s3_snap.put_ops as f64 / million_rows
    } else {
        0.0
    };
    #[expect(clippy::cast_precision_loss, reason = "byte counts fit in f64")]
    let storage_ratio = (workload_out.ingest.raw_bytes > 0 && total_vortex_bytes > 0)
        .then(|| total_vortex_bytes as f64 / workload_out.ingest.raw_bytes as f64);

    #[expect(clippy::cast_precision_loss, reason = "op/byte counts fit in f64")]
    let est_s3_usd_per_tb = if tracked_s3 && workload_out.ingest.raw_bytes > 0 {
        // AWS S3 Standard US-East-1 API pricing: $0.005 / 1k PUT/POST/LIST, $0.0004 / 1k GET/HEAD.
        let api_usd = (s3_snap.put_ops + s3_snap.list_ops) as f64 * 5e-6
            + (s3_snap.get_ops + s3_snap.head_ops) as f64 * 4e-7;
        let raw_tb = workload_out.ingest.raw_bytes as f64 / 1_000_000_000_000.0;
        Some(api_usd / raw_tb)
    } else {
        None
    };

    let storage = StorageMetrics {
        tracked_s3,
        put_ops: s3_snap.put_ops,
        get_ops: s3_snap.get_ops,
        head_ops: s3_snap.head_ops,
        delete_ops: s3_snap.delete_ops,
        list_ops: s3_snap.list_ops,
        conflicts_412: s3_snap.conflicts_412,
        ops_per_1m_rows,
        puts_per_1m_rows,
        est_s3_usd_per_tb,
        live_data_files,
        median_file_bytes,
        total_vortex_bytes,
        storage_ratio,
    };

    let host_cpus = usize::try_from(cpu_budget::cpu_budget().millicores().div_ceil(1000))
        .unwrap_or(1)
        .max(1);
    let total_cores = args
        .cpu_per_node
        .map_or(host_cpus, |c| c.saturating_mul(args.nodes.max(1)));

    let score = ScoreBreakdown::compute(
        &workload_out.ingest,
        &workload_out.freshness,
        &workload_out.queries,
        &storage,
        &workload_out.correctness,
        total_cores,
    );

    let metadata = RunMetadata {
        run_id,
        timestamp_utc: now.to_rfc3339(),
        label: args.label.clone(),
        spiced_path: spiced_path.display().to_string(),
        spiced_version,
        git_sha,
        backend: backend_name,
        s3_latency: latency_desc,
        nodes: args.nodes,
        write_mode: write_mode.as_str().to_string(),
        writers: args.writers,
        batch_size: args.batch_size,
        duration_secs: args.duration_secs,
        services: args.services,
        seed: args.seed,
        partition_by: args.partition_by.clone(),
        grpc_keepalive_secs: args.grpc_keepalive_secs,
        memory_limit: args.memory_limit.clone(),
        cpu_per_node: args.cpu_per_node,
        total_cores,
        host_os: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
        host_cpus,
    };

    drop(cluster);
    if let Some(mut s3) = s3_backend {
        s3.cleanup();
    }

    Ok(BenchResult {
        metadata,
        score,
        ingest: workload_out.ingest,
        freshness: workload_out.freshness,
        queries: workload_out.queries,
        fts_status: FTS_PENDING_NOTE.to_string(),
        storage,
        correctness: workload_out.correctness,
        compaction_metrics,
    })
}

async fn scrape_cluster_compaction_metrics(
    http: &reqwest::Client,
    cluster: &LocalCluster,
) -> std::collections::BTreeMap<String, f64> {
    let mut totals = std::collections::BTreeMap::new();
    for node in &cluster.nodes {
        let Some(url) = node.metrics_url() else {
            continue;
        };
        let Ok(resp) = http.get(&url).send().await else {
            continue;
        };
        let Ok(text) = resp.text().await else {
            continue;
        };
        for (series, val) in metrics::parse_compaction_metrics(&text) {
            *totals.entry(series).or_insert(0.0) += val;
        }
    }
    totals
}

fn detect_spiced_version(spiced: &Path) -> String {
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

fn detect_git_sha() -> Option<String> {
    let out = Command::new("jj")
        .args([
            "--no-pager",
            "log",
            "-r",
            "@-",
            "-T",
            "commit_id.short(8)",
            "--no-graph",
        ])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty());
    out.or_else(|| {
        Command::new("git")
            .args(["rev-parse", "--short=8", "HEAD"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .filter(|s| !s.is_empty())
    })
}
