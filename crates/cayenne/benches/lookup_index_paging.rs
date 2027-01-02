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
//! Three tables take the same rows, each on a memory pool of its own of the
//! same size: two with their runs in memory, which give the A/A noise, and one
//! with them paged. Operations go to the tables in an order that rotates. A
//! pool the index does not fit in shows what paging is worth; one it fits in
//! shows its cost, with `PAGING_BENCH_ALWAYS=1`, since runs are otherwise paged
//! out only under memory pressure.
//!
//! `PAGING_BENCH_CLIENTS` looks keys up from that many tasks at once.
//! `PAGING_BENCH_UPSERTS` measures that many upserts per table instead, each of
//! `PAGING_BENCH_UPSERT_ROWS` rows (default 256), half of them of random
//! existing keys, into tables with a primary key that is indexed too. The rows
//! are counted and their keys summed at the end.
//!
//! Knobs: `PAGING_BENCH_ROWS` (default 8,000,000), `PAGING_BENCH_POOL_MIB` (default 256),
//! `PAGING_BENCH_LOOKUPS` (per arm, default 20,000), `PAGING_BENCH_FILE_MIB`
//! (target size of a data file, default Cayenne's).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use cayenne::lookup_index::{IndexPaging, IndexPersistence};
use cayenne::metadata::{CreateTableOptions, DeletionMode, VortexConfig};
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
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};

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
        upserts: bool,
    ) -> Self {
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(pool)))
            .build_arc()
            .expect("runtime env");
        let default = VortexConfig::default().target_vortex_file_size_mb;
        let file_mib = env_usize("PAGING_BENCH_FILE_MIB", default);
        let mut indexes = vec![vec!["service".to_string()]];
        let mut key = Vec::new();
        let mut deletion_mode = VortexConfig::default().deletion_mode;
        if upserts {
            key.push("id".to_string());
            indexes.push(key.clone());
            // One that deletes by position looks no upserted key up in an index.
            deletion_mode = DeletionMode::Key;
        }
        let vortex_config = VortexConfig {
            deletion_mode,
            compaction_background_interval_ms: 0,
            target_vortex_file_size_mb: file_mib,
            ..VortexConfig::default()
        };
        let context = CayenneContext::new(&vortex_config, Arc::clone(&env), name);
        let table =
            CayenneTableProviderBuilder::new(Arc::clone(catalog) as Arc<dyn MetadataCatalog>, env)
                .with_context(context)
                .with_index_persistence(persistence)
                .with_secondary_indexes(indexes)
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    on_conflict: upserts
                        .then(|| OnConflict::Upsert(ColumnReference::new(key.clone()))),
                    primary_key: key,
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

    async fn write(&self, batches: Vec<RecordBatch>, op: InsertOp) {
        let exec = MemorySourceConfig::try_new_exec(&[batches], schema(), None).expect("exec");
        let plan = self
            .table
            .insert_into(&self.ctx.state(), exec, op)
            .await
            .expect("insert plan");
        datafusion_physical_plan::collect(plan, self.ctx.task_ctx())
            .await
            .expect("insert");
    }

    /// The row count and the sum of the ids.
    async fn totals(&self) -> (i64, i64) {
        let plan = self.ctx.sql("SELECT COUNT(*), SUM(id) FROM t").await;
        let batches = plan.expect("plan").collect().await.expect("totals");
        let value = |column: usize| {
            let values = batches[0].column(column).as_any();
            values.downcast_ref::<Int64Array>().expect("int64").value(0)
        };
        (value(0), value(1))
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

/// A percentile with fewer than 10 samples beyond it is not given.
fn report(label: &str, mut samples: Vec<Duration>) {
    samples.sort_unstable();
    let at = |per_mille: usize| {
        let beyond = samples.len() * (1000 - per_mille) / 1000;
        if beyond < 10 {
            return "n/a".to_string();
        }
        let sample = samples[samples.len() - beyond - 1];
        format!("{:.3}ms", sample.as_secs_f64() * 1e3)
    };
    let (p99, p999) = (at(990), at(999));
    println!("{label:<12} n={} p99={p99} p99.9={p999}", samples.len());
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
    let clients = env_usize("PAGING_BENCH_CLIENTS", 1);
    let upserts = env_usize("PAGING_BENCH_UPSERTS", 0);
    let paged = IndexPersistence::Paged(paging);
    let mut arms = Vec::new();
    for (name, persistence) in [
        ("memory", IndexPersistence::Enabled),
        ("paged", paged),
        ("memory2", IndexPersistence::Enabled),
    ] {
        let arm = Arm::open(&catalog, &data, name, pool, persistence, upserts > 0).await;
        arms.push(Arc::new(arm));
    }
    let started = Instant::now();
    let batches: Vec<RecordBatch> = (0..total)
        .step_by(LOAD_BATCH)
        .map(|first| rows(first..total.min(first + LOAD_BATCH as i64)))
        .collect();
    for arm in &arms {
        arm.write(batches.clone(), InsertOp::Overwrite).await;
    }
    drop(batches);
    println!("loaded in {:.0?}", started.elapsed());
    for arm in &arms {
        arm.settle(total).await;
    }
    println!("settled after {:.0?}", started.elapsed());

    let samples = if upserts > 0 {
        measure_upserts(&arms, total, upserts).await
    } else {
        measure_lookups(&arms, total, lookups, clients).await
    };
    for (label, samples) in ["memory (A)", "paged (B)", "memory (A')"]
        .into_iter()
        .zip(samples)
    {
        report(label, samples);
    }
    for arm in &arms {
        println!("{} {:?}", arm.name, arm.table.lookup_index_counters());
    }
}

const SEED: u64 = 0x2545_F491_4F6C_DD1D;

struct Random(u64);

impl Random {
    fn below(&mut self, limit: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as i64
    }
}

/// At least `lookups` in each table. Several clients all look up in one table
/// at a time, in turns of 1,000 lookups.
async fn measure_lookups(
    arms: &[Arc<Arm>],
    total: i64,
    lookups: usize,
    clients: usize,
) -> Vec<Vec<Duration>> {
    let mut samples = vec![Vec::new(); arms.len()];
    let turn = if clients == 1 { 1 } else { 1000 };
    for round in 0..lookups.div_ceil(turn) {
        for next in 0..arms.len() {
            let at = (round + next) % arms.len();
            let running: Vec<_> = (0..clients)
                .map(|client| {
                    let arm = Arc::clone(&arms[at]);
                    // Keys of its own, so none finds the OS warmed for it.
                    let nonce = (round * arms.len() + at) * clients + client;
                    let mut random = Random(SEED.wrapping_mul(2 * nonce as u64 + 1));
                    tokio::spawn(async move {
                        let mut taken = Vec::new();
                        for _ in 0..turn.div_ceil(clients) {
                            taken.push(arm.lookup(random.below(total)).await);
                        }
                        taken
                    })
                })
                .collect();
            for client in running {
                samples[at].extend(client.await.expect("client"));
            }
        }
    }
    samples
}

/// The same upserts into every table.
async fn measure_upserts(arms: &[Arc<Arm>], total: i64, upserts: usize) -> Vec<Vec<Duration>> {
    let half = env_usize("PAGING_BENCH_UPSERT_ROWS", 256) as i64 / 2;
    let mut samples = vec![Vec::new(); arms.len()];
    let mut random = Random(SEED);
    let mut end = total;
    for round in 0..upserts {
        let existing: BTreeSet<i64> = (0..half).map(|_| random.below(total)).collect();
        let mut parts: Vec<RecordBatch> = existing.into_iter().map(|id| rows(id..id + 1)).collect();
        parts.push(rows(end..end + half));
        end += half;
        let batch = arrow::compute::concat_batches(&schema(), &parts).expect("concat");
        for next in 0..arms.len() {
            let at = (round + next) % arms.len();
            let batch = vec![batch.clone()];
            let started = Instant::now();
            arms[at].write(batch, InsertOp::Append).await;
            samples[at].push(started.elapsed());
        }
    }
    for arm in arms {
        assert_eq!(
            arm.totals().await,
            (end, end * (end - 1) / 2),
            "'{}'",
            arm.name
        );
    }
    println!("each table holds each of {end} keys once");
    samples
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
