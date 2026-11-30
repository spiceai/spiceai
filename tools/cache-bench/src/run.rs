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

//! One run: one arm, one workload, one or more phases, in this process. Each
//! phase appends one JSON line to `--out`, and the sources of this binary are
//! written next to it as `src-<hash>/`.

use std::collections::HashMap;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::Args;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt as _};
use object_store::path::Path;
use serde_json::json;
use url::Url;
use vortex::VortexSessionDefault;
use vortex::session::VortexSession;
use vortex_datafusion::{ScanConcurrency, VortexFormat, VortexTableOptions, install_process_segment_cache};

use crate::arms::{self, ArmContext, CacheCounters, QueryHook};
use crate::column_map::ColumnMap;
use crate::modeled::{ModeledStore, PROFILES, Profile, Regions};
use crate::sources;
use crate::store::StoreArgs;
use crate::workload::{self, Rng, WORKLOADS, digest, pct};

/// The URL every arm's store is registered under.
const STORE_URL: &str = "s3://bench";

#[derive(Args, Clone, Debug)]
pub struct RunArgs {
    #[command(flatten)]
    pub store: StoreArgs,
    #[arg(long, default_value = "lineitem")]
    pub table: String,
    /// `name[:key=value,...]`; see `cache-bench arms`.
    #[arg(long)]
    pub arm: String,
    /// Latency added to the remote store: s3 | express | none. Default: s3 for
    /// `--store dir`, none for `--store s3`.
    #[arg(long)]
    pub profile: Option<String>,
    /// Keep the disk cache from a previous process (the restart phases).
    #[arg(long)]
    pub reuse_cache: bool,
    /// Process segment cache size.
    #[arg(long, default_value_t = 512)]
    pub mem_mb: u64,
    /// Disk cache budget; 0 means unbounded.
    #[arg(long, default_value_t = 0)]
    pub disk_mb: u64,
    /// point-uniform | point-hot | partkey | q6 | q1
    #[arg(long)]
    pub workload: String,
    /// Comma-separated phase names. `warm` runs `--warmup` queries first; the
    /// others only name the phase (cold, first, restart, restart-fresh).
    #[arg(long, default_value = "cold,warm")]
    pub phases: String,
    /// Measured queries per phase, per client.
    #[arg(long, default_value_t = 1000)]
    pub samples: usize,
    /// Queries before the `warm` phase, per client.
    #[arg(long, default_value_t = 200)]
    pub warmup: usize,
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Clients issuing queries at the same time, each with its own seeded stream.
    #[arg(long, default_value_t = 1)]
    pub concurrency: usize,
    /// JSON lines file to append to; sources go next to it.
    #[arg(long)]
    pub out: PathBuf,
    /// Free-form label; `@<commit>+src<hash>` is appended.
    #[arg(long, default_value = "")]
    pub label: String,
    /// Marks a repeated arm, e.g. `aa` for the second arm of an A/A pair.
    #[arg(long, default_value = "")]
    pub tag: String,
}

struct ClientResult {
    lat: Vec<f64>,
    rows: usize,
    digest: u64,
}

/// What a query needs beyond the session: the arm's query hook, and for the
/// `maint-read` workload the store and the file it reads in full.
#[derive(Clone)]
struct QueryEnv {
    hook: Option<Arc<dyn QueryHook>>,
    maint: Option<(Arc<dyn ObjectStore>, Path)>,
}

/// Runs one query of `workload`: latency in ms, rows, digest.
async fn one_query(ctx: &SessionContext, workload: &str, rng: &mut Rng, env: &QueryEnv) -> Result<(f64, usize, u64)> {
    let sql = workload::query(workload, rng)?;
    if let Some(h) = &env.hook {
        h.begin_query();
    }
    if workload == workload::IDLE {
        let t = Instant::now();
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        return Ok((t.elapsed().as_secs_f64() * 1000.0, 0, 0));
    }
    if workload == workload::MAINT_READ {
        // A modeled maintenance (compaction) read: one GET of a whole file.
        let (store, path) = env.maint.as_ref().context("maint-read without a file")?;
        let t = Instant::now();
        let bytes = store.get(path).await?.bytes().await?;
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        return Ok((ms, 1, workload::bytes_digest(&bytes)));
    }
    let t = Instant::now();
    let batches = ctx.sql(&sql).await?.collect().await?;
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    let rows = batches.iter().map(datafusion::arrow::array::RecordBatch::num_rows).sum::<usize>();
    Ok((ms, rows, digest(&batches)?))
}

async fn warm(ctx: &SessionContext, workload: &str, rng: &mut Rng, n: usize, env: &QueryEnv) -> Result<()> {
    for _ in 0..n {
        one_query(ctx, workload, rng, env).await?;
    }
    Ok(())
}

async fn measure(ctx: &SessionContext, workload: &str, rng: &mut Rng, n: usize, env: &QueryEnv) -> Result<ClientResult> {
    let mut lat = Vec::with_capacity(n);
    let mut rows = 0usize;
    let mut phase_digest = 0u64;
    for _ in 0..n {
        let (ms, r, d) = one_query(ctx, workload, rng, env).await?;
        lat.push(ms);
        rows += r;
        phase_digest = phase_digest.wrapping_mul(31).wrapping_add(d);
    }
    Ok(ClientResult {
        lat,
        rows,
        digest: phase_digest,
    })
}

/// One phase of a run.
struct PhaseSpec {
    name: String,
    workload: String,
    /// Measured queries per client; `None`: the run's `--samples`.
    samples: Option<usize>,
}

/// `name`, `name=workload` or `name=workload:N`: a phase, the workload it runs
/// (default the run's `--workload`) and its measured queries (default
/// `--samples`).
fn phase_specs(phases: &str, default_workload: &str) -> Result<Vec<PhaseSpec>> {
    phases
        .split(',')
        .map(|p| {
            let (name, rest) = p.split_once('=').unwrap_or((p, default_workload));
            let (wl, samples) = match rest.split_once(':') {
                Some((w, n)) => (w, Some(n.parse::<usize>().with_context(|| format!("phase '{p}': bad sample count"))?)),
                None => (rest, None),
            };
            workload::validate(wl)?;
            Ok(PhaseSpec {
                name: name.to_string(),
                workload: wl.to_string(),
                samples,
            })
        })
        .collect()
}

/// Runs `f` once per client: inline for one client, as concurrent tasks for
/// more. Returns the clients' streams and results in client order.
async fn per_client<T, F, Fut>(ctx: &SessionContext, rngs: Vec<Rng>, f: F) -> Result<(Vec<Rng>, Vec<T>)>
where
    T: Send + 'static,
    F: Fn(SessionContext, Rng) -> Fut,
    Fut: Future<Output = Result<(Rng, T)>> + Send + 'static,
{
    let mut out_rngs = Vec::with_capacity(rngs.len());
    let mut results = Vec::with_capacity(rngs.len());
    if rngs.len() == 1 {
        for rng in rngs {
            let (rng, r) = f(ctx.clone(), rng).await?;
            out_rngs.push(rng);
            results.push(r);
        }
    } else {
        let handles: Vec<_> = rngs.into_iter().map(|rng| tokio::spawn(f(ctx.clone(), rng))).collect();
        for h in handles {
            let (rng, r) = h.await??;
            out_rngs.push(rng);
            results.push(r);
        }
    }
    Ok((out_rngs, results))
}

/// `reader_depth`: Vortex splits in flight per opened file
/// (`ScanConcurrency::Explicit`); `None` keeps the default (`Auto`).
fn listing_options(reader_depth: Option<usize>) -> ListingOptions {
    let mut opts = VortexTableOptions::default();
    if let Some(n) = reader_depth {
        opts.scan_concurrency = ScanConcurrency::Explicit(n);
    }
    let format = VortexFormat::new_with_process_segment_cache(VortexSession::default(), opts);
    ListingOptions::new(Arc::new(format)).with_file_extension(".vortex")
}

/// Footer and zone-map regions of the table's files, read off the clock from
/// the unmodeled store, for the per-region GET counters. Files whose footer
/// cannot be read have no regions (their GETs count as data).
async fn regions(setup: &Arc<dyn ObjectStore>, table: &str) -> Result<HashMap<Path, Regions>> {
    let metas: Vec<object_store::ObjectMeta> = setup.list(Some(&Path::from(table))).try_collect().await?;
    let mut out = HashMap::new();
    for m in metas {
        if let Ok(map) = ColumnMap::read(setup, &m.location, m.size).await {
            out.insert(
                m.location,
                Regions {
                    footer: map.tail.clone(),
                    stats: map.stats.clone(),
                },
            );
        }
    }
    Ok(out)
}

#[expect(clippy::cast_precision_loss, reason = "the cast is a JSON number")]
pub async fn run(args: RunArgs) -> Result<()> {
    let arm = arms::parse(&args.arm)?;
    workload::validate(&args.workload)?;
    let specs = phase_specs(&args.phases, &args.workload)?;
    let profile_name = args.profile.clone().unwrap_or_else(|| args.store.default_profile().to_string());
    let profile = Profile::by_name(&profile_name)
        .with_context(|| format!("unknown profile '{profile_name}'; expected {PROFILES}"))?;
    anyhow::ensure!(args.concurrency > 0, "--concurrency must be at least 1");

    let out_dir = args
        .out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map_or_else(|| PathBuf::from("."), PathBuf::from);
    std::fs::create_dir_all(&out_dir)?;
    sources::write_snapshot(&out_dir)?;
    let label = format!("{}@{}", args.label, sources::label_suffix());

    let raw = args.store.raw()?;
    let remote = Arc::new(ModeledStore::new(Arc::clone(&raw), profile.clone(), args.seed));
    let ctx_arm = ArmContext {
        remote: Arc::clone(&remote),
        raw_remote: Arc::clone(&raw),
        data_dir: args.store.data_dir.clone(),
        cache_dir: args.store.cache_dir.clone(),
        disk_budget_bytes: if args.disk_mb == 0 { u64::MAX / 2 } else { args.disk_mb * 1024 * 1024 },
        reuse_cache: args.reuse_cache,
        store_url: STORE_URL.to_string(),
    };
    let built = arm.build(&ctx_arm).await?;
    let store = Arc::clone(&built.store);
    let store_url = Url::parse(STORE_URL)?;
    let table_url = ListingTableUrl::parse(format!("{STORE_URL}/{}/", args.table))?;

    // Schema from a separate session, so the measured one starts with empty caches.
    let schema = {
        let ctx = SessionContext::new();
        ctx.register_object_store(&store_url, Arc::clone(&built.setup_store));
        listing_options(None).infer_schema(&ctx.state(), &table_url).await?
    };

    // Memory caches as Cayenne has them: the process-wide segment cache and
    // the footer cache.
    let cache_cfg = CacheManagerConfig::default().with_metadata_cache_limit(64 << 20);
    let rt = RuntimeEnvBuilder::new().with_cache_manager(cache_cfg).build_arc()?;
    rt.register_object_store(&store_url, Arc::clone(&store));
    let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), rt);
    install_process_segment_cache(args.mem_mb * 1024 * 1024);
    let cfg = ListingTableConfig::new(table_url.clone())
        .with_listing_options(listing_options(built.reader_depth))
        .with_schema(Arc::clone(&schema));
    remote.set_regions(regions(&built.setup_store, &args.table).await?);

    // Per-file statistics as the metastore provides them: computed off the clock
    // from the unmodeled store and shared with the measured table, so it prunes
    // files without opening them, as Cayenne's listing-time pruning does.
    let stats_cache = RuntimeEnvBuilder::new()
        .build_arc()?
        .cache_manager
        .get_file_statistic_cache()
        .context("no statistics cache")?;
    {
        let setup = SessionContext::new();
        setup.register_object_store(&store_url, Arc::clone(&built.setup_store));
        let cfg = ListingTableConfig::new(table_url)
            .with_listing_options(listing_options(None))
            .with_schema(Arc::clone(&schema));
        setup.register_table("t", Arc::new(ListingTable::try_new(cfg)?.with_cache(Some(Arc::clone(&stats_cache)))))?;
        setup.sql("SELECT * FROM t WHERE l_orderkey = 0").await?.create_physical_plan().await?;
    }
    ctx.register_table("t", Arc::new(ListingTable::try_new(cfg)?.with_cache(Some(stats_cache))))?;

    let mut prewarm_secs = None;
    if let Some(bg) = &built.background {
        let files: Vec<Path> = store
            .list(Some(&Path::from(args.table.as_str())))
            .map_ok(|m| m.location)
            .try_collect()
            .await?;
        prewarm_secs = bg.on_open(&files).await?;
    }

    // The file a `maint-read` phase reads: the table's largest (ties by path).
    let maint = if specs.iter().any(|s| s.workload == workload::MAINT_READ) {
        let mut metas: Vec<object_store::ObjectMeta> =
            built.setup_store.list(Some(&Path::from(args.table.as_str()))).try_collect().await?;
        metas.sort_by(|a, b| b.size.cmp(&a.size).then_with(|| a.location.cmp(&b.location)));
        let m = metas.into_iter().next().context("maint-read: the table has no files")?;
        Some((Arc::clone(&store), m.location))
    } else {
        None
    };
    let env = QueryEnv {
        hook: built.query_hook.clone(),
        maint,
    };

    let params = arm.params();
    let block_kb = params.get("block_kb").and_then(|v| v.parse::<u64>().ok());
    let prefetch = params.get("prefetch").map_or("off", String::as_str);
    let n_clients = u64::try_from(args.concurrency)?;
    let mut rngs: Vec<Rng> = (0..n_clients).map(|c| Rng::for_client(args.seed, c)).collect();
    let mut out = std::fs::OpenOptions::new().create(true).append(true).open(&args.out)?;
    for spec in &specs {
        let (phase, phase_workload) = (spec.name.as_str(), &spec.workload);
        if phase == "warm" {
            let (warmup, workload, env) = (args.warmup, phase_workload.clone(), env.clone());
            let (r, _) = per_client(&ctx, rngs, move |c, mut rng| {
                let (workload, env) = (workload.clone(), env.clone());
                async move {
                    warm(&c, &workload, &mut rng, warmup, &env).await?;
                    Ok((rng, ()))
                }
            })
            .await?;
            rngs = r;
        }
        let before = remote.stats.snapshot();
        let regions_before = remote.stats.regions_snapshot();
        let disk_before = built.stats.counters();
        let started = Instant::now();
        let started_unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        let (samples, workload, env) = (spec.samples.unwrap_or(args.samples), phase_workload.clone(), env.clone());
        let (r, clients) = per_client(&ctx, rngs, move |c, mut rng| {
            let (workload, env) = (workload.clone(), env.clone());
            async move {
                let res = measure(&c, &workload, &mut rng, samples, &env).await?;
                Ok((rng, res))
            }
        })
        .await?;
        rngs = r;
        let wall = started.elapsed().as_secs_f64();
        let after = remote.stats.snapshot();
        let regions_after = remote.stats.regions_snapshot();
        let rd: Vec<u64> = regions_after.iter().zip(regions_before.iter()).map(|(a, b)| a - b).collect();
        let disk_after = built.stats.counters();
        let dd = diff(disk_after, disk_before);
        let residency = built.stats.residency().await;
        let arm_info = built.stats.info().await;

        let mut raw_lat = Vec::new();
        let mut rows = 0usize;
        let mut phase_digest = 0u64;
        let mut per_client_json = Vec::new();
        for (i, c) in clients.iter().enumerate() {
            raw_lat.extend_from_slice(&c.lat);
            rows += c.rows;
            phase_digest = if clients.len() == 1 {
                c.digest
            } else {
                phase_digest.wrapping_mul(31).wrapping_add(c.digest)
            };
            let mut sorted = c.lat.clone();
            sorted.sort_by(f64::total_cmp);
            per_client_json.push(json!({
                "client": i, "n": sorted.len(), "p99_ms": pct(&sorted, 0.99), "p999_ms": pct(&sorted, 0.999),
                "max_ms": sorted.last(), "rows": c.rows, "digest": format!("{:016x}", c.digest),
            }));
        }
        let first_ms = raw_lat.first().copied();
        let mut lat = raw_lat.clone();
        lat.sort_by(f64::total_cmp);
        let mut line = json!({
            "label": label, "arm": arm.name(), "arm_params": params, "tag": args.tag,
            "src": sources::SRC_HASH, "git": sources::GIT_HEAD,
            "store": args.store.store.as_str(), "profile": profile.name, "workload": phase_workload,
            "phase": phase, "n": lat.len(), "concurrency": args.concurrency,
            "mem_mb": args.mem_mb, "disk_mb": args.disk_mb, "block_kb": block_kb,
            "prewarm": prefetch == "prewarm", "prewarm_secs": prewarm_secs, "prefetch_all": prefetch == "open",
            "first_ms": first_ms, "p50_ms": pct(&lat, 0.5), "p90_ms": pct(&lat, 0.9), "p99_ms": pct(&lat, 0.99),
            "p999_ms": pct(&lat, 0.999), "max_ms": lat.last(), "wall_secs": wall, "started_unix_ms": started_unix_ms,
            "remote_gets": after.0 - before.0, "remote_get_bytes": after.1 - before.1,
            "remote_heads": after.2 - before.2, "remote_lists": after.3 - before.3,
            "remote_gets_footer": rd[0], "remote_gets_stats": rd[1], "remote_gets_data": rd[2],
            "remote_bytes_footer": rd[3], "remote_bytes_stats": rd[4],
            "remote_slow_draws": rd[5], "remote_extra_attempts": rd[6], "remote_second_wins": rd[7],
            "reader_depth": built.reader_depth,
            "disk_hit_bytes": dd.hit_bytes, "disk_fill_served_bytes": dd.fill_served_bytes,
            "disk_fetched_bytes": dd.fetched_bytes, "disk_fallbacks": dd.fallback_reads, "disk_bypass": dd.bypass_reads,
            "disk_resident_bytes": residency.map(|r| r.0), "disk_entries": residency.map(|r| r.1),
            "open_secs": built.stats.open_secs(), "table": args.table,
            "rows": rows, "digest": format!("{phase_digest:016x}"), "seed": args.seed, "lat_ms": raw_lat,
            "qps": lat.len() as f64 / wall, "arm_info": arm_info,
        });
        if clients.len() > 1
            && let Some(obj) = line.as_object_mut()
        {
            obj.insert("clients".to_string(), serde_json::Value::Array(per_client_json));
        }
        println!("{line}");

        writeln!(out, "{line}")?;
    }
    Ok(())
}

fn diff(a: CacheCounters, b: CacheCounters) -> CacheCounters {
    CacheCounters {
        hit_bytes: a.hit_bytes - b.hit_bytes,
        fill_served_bytes: a.fill_served_bytes - b.fill_served_bytes,
        fetched_bytes: a.fetched_bytes - b.fetched_bytes,
        fallback_reads: a.fallback_reads - b.fallback_reads,
        bypass_reads: a.bypass_reads - b.bypass_reads,
    }
}

pub fn workloads_help() -> &'static str {
    WORKLOADS
}
