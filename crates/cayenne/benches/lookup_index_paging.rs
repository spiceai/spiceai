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

#![allow(clippy::expect_used)]
#![allow(clippy::cast_precision_loss)]
#![allow(clippy::cast_possible_truncation)]
#![allow(clippy::cast_possible_wrap)]
#![allow(clippy::cast_sign_loss)]

//! Point lookups by a secondary index with its runs in memory, and with them
//! paged to local disk.
//!
//! Two tables take the same rows, each on a memory pool of its own of the same
//! size, and answer the same lookups of random keys, in an order that rotates.
//! The table in memory is measured twice, as the A/A noise. A pool the index
//! does not fit in shows what paging is worth; one it fits in shows its cost,
//! with `PAGING_BENCH_ALWAYS=1`, since runs are otherwise paged out only under
//! memory pressure.
//!
//! Knobs: `PAGING_BENCH_ROWS` (default 8,000,000), `PAGING_BENCH_POOL_MIB` (default 256),
//! `PAGING_BENCH_LOOKUPS` (per arm, default 20,000), `PAGING_BENCH_FILE_MIB`
//! (target size of a data file, default Cayenne's).

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use cayenne::lookup_index::{IndexPaging, IndexPersistence};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{
    CayenneCatalog, CayenneContext, CayenneTableProvider, CayenneTableProviderBuilder,
    MetadataCatalog,
};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionContext;
use datafusion_expr::dml::InsertOp;

const LOAD_BATCH: usize = 65_536;
const SETTLE: Duration = Duration::from_secs(300);

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |value| value.parse().expect(name))
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("service", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

/// A bijection of the row number, so keys arrive in no order.
fn service(id: i64) -> String {
    format!("SV{:016x}", (id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15))
}

fn rows(ids: std::ops::Range<i64>) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids.clone())),
            Arc::new(StringArray::from_iter_values(ids.clone().map(service))),
            Arc::new(StringArray::from_iter_values(
                ids.map(|id| format!("payload-{id:016x}")),
            )),
        ],
    )
    .expect("batch")
}

struct Arm {
    name: &'static str,
    table: Arc<CayenneTableProvider>,
    ctx: SessionContext,
}

impl Arm {
    async fn open(
        catalog: &Arc<CayenneCatalog>,
        base: &std::path::Path,
        name: &'static str,
        pool: usize,
        persistence: IndexPersistence,
    ) -> Self {
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(pool)))
            .build_arc()
            .expect("runtime env");
        let default = VortexConfig::default().target_vortex_file_size_mb;
        let file_mib = env_usize("PAGING_BENCH_FILE_MIB", default);
        let vortex_config = VortexConfig {
            compaction_background_interval_ms: 0,
            target_vortex_file_size_mb: file_mib,
            ..VortexConfig::default()
        };
        let context = CayenneContext::new(&vortex_config, Arc::clone(&env), name);
        let table =
            CayenneTableProviderBuilder::new(Arc::clone(catalog) as Arc<dyn MetadataCatalog>, env)
                .with_context(context)
                .with_index_persistence(persistence)
                .with_secondary_indexes(vec![vec!["service".to_string()]])
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    primary_key: Vec::new(),
                    on_conflict: None,
                    base_path: base.to_string_lossy().to_string(),
                    partition_column: None,
                    vortex_config,
                })
                .await
                .expect("create table");
        let table = Arc::new(table);
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        Self { name, table, ctx }
    }

    async fn load(&self, batches: Vec<RecordBatch>) {
        let exec = MemorySourceConfig::try_new_exec(&[batches], schema(), None).expect("exec");
        let plan = self
            .table
            .insert_into(&self.ctx.state(), exec, InsertOp::Overwrite)
            .await
            .expect("insert plan");
        datafusion_physical_plan::collect(plan, self.ctx.task_ctx())
            .await
            .expect("insert");
    }

    async fn lookup(&self, id: i64) -> Duration {
        let sql = format!("SELECT id FROM t WHERE service = '{}'", service(id));
        let started = Instant::now();
        let plan = self.ctx.sql(&sql).await.expect("plan");
        let batches = plan.collect().await.expect("lookup");
        let elapsed = started.elapsed();
        let found: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
                ids.expect("ids").values().to_vec()
            })
            .collect();
        assert_eq!(found, [id], "'{}'", self.name);
        elapsed
    }

    /// Looks keys up, which requests a build of any file no run covers, until
    /// every file is covered or no build has ended for a while.
    async fn settle(&self, rows: i64) {
        let deadline = Instant::now() + SETTLE;
        let (mut ended, mut since) = (0, Instant::now());
        for id in (0..rows).step_by(7919).cycle() {
            self.lookup(id).await;
            let counters = self.table.lookup_index_counters().expect("indexed");
            let now = counters.builds_published + counters.builds_unpublished;
            if now != ended {
                (ended, since) = (now, Instant::now());
            }
            if since.elapsed() > Duration::from_secs(20) {
                break;
            }
            assert!(Instant::now() < deadline, "'{}' never settled", self.name);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let index_bytes = self.table.lookup_index_counters().expect("indexed");
        let index_bytes = index_bytes.index_bytes;
        // Reads the files back into an index of its own, which a pool that
        // is too small for the table's index refuses.
        match self.table.verify_lookup_index_against_read_back().await {
            Ok(verified) => {
                assert!(verified.mismatches.is_empty(), "{:?}", verified.mismatches);
                println!(
                    "{:<8} index bytes in memory={index_bytes} files covered={} not covered={}",
                    self.name, verified.files, verified.uncovered_files
                );
            }
            Err(error) => println!(
                "{:<8} index bytes in memory={index_bytes} not read back: {error}",
                self.name
            ),
        }
    }
}

fn report(label: &str, mut samples: Vec<Duration>) {
    samples.sort_unstable();
    let at = |q: f64| {
        let index = ((samples.len() as f64 * q).ceil() as usize).clamp(1, samples.len()) - 1;
        samples[index].as_secs_f64() * 1e3
    };
    println!(
        "{label:<12} n={} p99={:.3}ms p99.9={:.3}ms",
        samples.len(),
        at(0.99),
        at(0.999)
    );
}

async fn run() {
    let total = env_usize("PAGING_BENCH_ROWS", 8_000_000) as i64;
    let pool = env_usize("PAGING_BENCH_POOL_MIB", 256) << 20;
    let lookups = env_usize("PAGING_BENCH_LOOKUPS", 20_000);
    let paging = if env_usize("PAGING_BENCH_ALWAYS", 0) == 1 {
        IndexPaging::Always
    } else {
        IndexPaging::UnderPressure
    };
    let build = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    println!("rows={total} pool={pool} paging={paging:?} build={build}");

    let dir = tempfile::tempdir().expect("temp dir");
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).expect("data dir");
    let database = dir.path().join("catalog.db");
    let catalog = CayenneCatalog::new(format!("sqlite://{}", database.display())).expect("catalog");
    let catalog = Arc::new(catalog);
    catalog.init().await.expect("catalog init");
    let paged = IndexPersistence::Paged(paging);
    let memory = Arm::open(&catalog, &data, "memory", pool, IndexPersistence::Enabled).await;
    let paged = Arm::open(&catalog, &data, "paged", pool, paged).await;
    let started = Instant::now();
    let batches: Vec<RecordBatch> = (0..total)
        .step_by(LOAD_BATCH)
        .map(|first| rows(first..total.min(first + LOAD_BATCH as i64)))
        .collect();
    memory.load(batches.clone()).await;
    paged.load(batches).await;
    println!("loaded in {:.0?}", started.elapsed());
    memory.settle(total).await;
    paged.settle(total).await;
    println!("settled after {:.0?}", started.elapsed());

    let arms = [&memory, &paged, &memory];
    let mut samples = [Vec::new(), Vec::new(), Vec::new()];
    let mut random = 0x2545_F491_4F6C_DD1D_u64;
    for round in 0..lookups {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        // Each arm its own key, so none finds pages of the OS warmed for it.
        for turn in 0..arms.len() {
            let arm = (round + turn) % arms.len();
            let id = random.wrapping_add(arm as u64 * 0x9E37_79B9) % total as u64;
            samples[arm].push(arms[arm].lookup(id as i64).await);
        }
    }
    let [first, paged_samples, second] = samples;
    report("memory (A)", first);
    report("memory (A')", second);
    report("paged (B)", paged_samples);
    for arm in [&memory, &paged] {
        println!("{} {:?}", arm.name, arm.table.lookup_index_counters());
    }
}

fn main() {
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(run());
}
