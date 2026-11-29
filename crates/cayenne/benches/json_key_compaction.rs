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

//! What a compaction of files that store JSON key columns costs.
//!
//! Each sample builds a fresh append-only table on the local filesystem, appends
//! `JSON_KEY_COMPACTION_FILES` files of `JSON_KEY_COMPACTION_ROWS` logs-like rows
//! each (an id, a timestamp, an OpenTelemetry-like attributes document and a
//! body), every file storing its document column's frequent keys, while
//! compaction is held off. It then releases compaction and times the small-file
//! compaction that merges them, from the release to the merged snapshot's
//! commit, whichever pass (the explicit one, or the one the appends scheduled)
//! runs it.
//!
//! With `JSON_KEY_COMPACTION_PLAIN` set, every document is prefixed with text,
//! so none is an object and no file stores key columns: the cost of the same
//! compaction without them.
//!
//! Each sample also measures the CPU time (user and system) the process spent
//! over the same window: the compaction's encode and key work spread over many
//! cores, so on an idle machine the wall time hides much of what it takes from
//! a busy one.
//!
//! Prints, for both, the sample count, P90, P99 (from 1,000 samples), P99.9
//! (from 10,000) and the maximum, in milliseconds. `JSON_KEY_COMPACTION_CSV`
//! names a file each sample's wall and CPU time are appended to, so interleaved
//! runs of two builds can be combined.
//!
//! Run with `cargo bench -p cayenne --bench json_key_compaction`.

#![allow(clippy::expect_used, clippy::cast_precision_loss)]

use std::fmt::Write as _;
use std::io::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneCatalog, CayenneTableProvider, LastSmallFileCompactPath, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;

/// A small seeded generator, so every run measures the same documents.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
const STATUSES: [u64; 6] = [200, 201, 204, 404, 500, 503];
const AGENTS: [&str; 3] = [
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
    "curl/8.5.0",
    "okhttp/4.12.0",
];

/// One attributes document of an HTTP service's request log: the keys every
/// request carries, and keys only some carry.
fn attributes(rng: &mut Rng) -> String {
    let mut doc = format!(
        r#"{{"http.request.method":"{}","url.path":"/api/v1/items/{}","http.response.status_code":{},"duration_ms":{},"client.address":"10.0.{}.{}","server.address":"api.example.com","user_agent.original":"{}","trace.sampled":{}"#,
        METHODS[usize::try_from(rng.below(4)).expect("fits")],
        rng.below(200),
        STATUSES[usize::try_from(rng.below(6)).expect("fits")],
        rng.below(5000),
        rng.below(256),
        rng.below(256),
        AGENTS[usize::try_from(rng.below(3)).expect("fits")],
        rng.below(2) == 0,
    );
    if rng.below(10) < 3 {
        doc.push_str(r#","error.type":"timeout""#);
    }
    if rng.below(10) < 2 {
        write!(
            doc,
            r#","db.statement":"SELECT * FROM items WHERE id = {} AND tenant = 'tenant-{}'""#,
            rng.below(1_000_000),
            rng.below(50)
        )
        .expect("write to a string");
    }
    doc.push('}');
    doc
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("attributes", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
    ]))
}

/// The rows of one appended file: ids from `first`.
fn file_rows(
    schema: &SchemaRef,
    rng: &mut Rng,
    first: i64,
    rows: usize,
    plain: bool,
) -> RecordBatch {
    let ids: Vec<i64> = (first..first + i64::try_from(rows).expect("fits")).collect();
    let mut docs = StringBuilder::with_capacity(rows, rows * 320);
    let mut bodies = StringBuilder::with_capacity(rows, rows * 48);
    for id in &ids {
        let doc = attributes(rng);
        if plain {
            docs.append_value(format!("request attributes: {doc}"));
        } else {
            docs.append_value(doc);
        }
        bodies.append_value(format!("request {id} handled in {} ms", rng.below(5000)));
    }
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids.clone())) as ArrayRef,
            Arc::new(Int64Array::from(
                ids.iter().map(|id| id * 1_000).collect::<Vec<_>>(),
            )),
            Arc::new(docs.finish()),
            Arc::new(bodies.finish()),
        ],
    )
    .expect("batch")
}

async fn append(table: &CayenneTableProvider, batch: RecordBatch) {
    let ctx = SessionContext::new();
    let schema = batch.schema();
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).expect("input");
    let plan = table
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("plan the append");
    collect(plan, ctx.task_ctx()).await.expect("append");
}

/// The CPU time, user and system, this process has used.
fn process_cpu_time() -> Duration {
    // SAFETY: `getrusage` fills the `rusage` it is given and reads nothing else.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &raw mut usage), 0);
        usage
    };
    let time = |value: libc::timeval| {
        Duration::from_secs(u64::try_from(value.tv_sec).expect("non-negative"))
            + Duration::from_micros(u64::try_from(value.tv_usec).expect("non-negative"))
    };
    time(usage.ru_utime) + time(usage.ru_stime)
}

/// One sample: the wall and CPU time from releasing compaction to the commit of
/// the pass that merged the files.
async fn sample(files: usize, rows: usize, seed: u64, plain: bool) -> (Duration, Duration) {
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let data_path = temp_dir.path().join("data");
    tokio::fs::create_dir_all(&data_path)
        .await
        .expect("data dir");
    let db_path = temp_dir.path().join("bench.db");
    let catalog = Arc::new(
        CayenneCatalog::new(format!("sqlite://{}", db_path.to_string_lossy())).expect("catalog"),
    );
    catalog.init().await.expect("catalog init");
    let schema = schema();
    let ctx = SessionContext::new();
    let table = Arc::new(
        CayenneTableProvider::create_table(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            CreateTableOptions {
                table_name: "logs".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: data_path.to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_trigger_files: files,
                    compaction_max_files_per_pick: files,
                    compaction_max_levels: 1,
                    compaction_background_interval_ms: 0,
                    ..VortexConfig::default()
                },
            },
            ctx.runtime_env(),
        )
        .await
        .expect("create the table"),
    );
    let mut rng = Rng(seed);
    let held = table.hold_compaction().await;
    for file in 0..files {
        let first = i64::try_from(file * rows).expect("fits");
        append(&table, file_rows(&schema, &mut rng, first, rows, plain)).await;
    }
    let start = Instant::now();
    let cpu_start = process_cpu_time();
    drop(held);
    let ran = table.maybe_compact_small_files().await.expect("compaction");
    table
        .drain_in_flight_maintenance()
        .await
        .expect("drain maintenance");
    let elapsed = start.elapsed();
    let cpu = process_cpu_time().saturating_sub(cpu_start);
    assert!(
        ran || table.last_small_file_compact_path() != LastSmallFileCompactPath::None,
        "the files were never compacted"
    );
    assert_eq!(
        table.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset,
        "the small-file compaction must be the subset rewrite"
    );
    (elapsed, cpu)
}

fn env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// The value at quantile `per_mille / 1000` of sorted `values`, or `None` with
/// fewer than ten samples beyond it.
fn quantile(sorted: &[f64], per_mille: usize) -> Option<f64> {
    let beyond = sorted.len() * (1000 - per_mille) / 1000;
    if beyond < 10 {
        return None;
    }
    let index = (sorted.len() * per_mille).div_ceil(1000).saturating_sub(1);
    sorted.get(index).copied()
}

fn main() {
    let samples = env("JSON_KEY_COMPACTION_SAMPLES", 1000);
    let files = env("JSON_KEY_COMPACTION_FILES", 4);
    let rows = env("JSON_KEY_COMPACTION_ROWS", 16_384);
    let seed_base = u64::try_from(env("JSON_KEY_COMPACTION_SEED", 1)).expect("fits");
    let arm = std::env::var("JSON_KEY_COMPACTION_ARM").unwrap_or_default();
    let plain = std::env::var("JSON_KEY_COMPACTION_PLAIN").is_ok();
    let mut csv = std::env::var("JSON_KEY_COMPACTION_CSV").ok().map(|path| {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("open the CSV file")
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let mut walls = Vec::with_capacity(samples);
    let mut cpus = Vec::with_capacity(samples);
    for index in 0..samples {
        let seed = seed_base + u64::try_from(index).expect("fits");
        let (wall, cpu) = runtime.block_on(sample(files, rows, seed, plain));
        let wall_ms = wall.as_secs_f64() * 1_000.0;
        let cpu_ms = cpu.as_secs_f64() * 1_000.0;
        if let Some(csv) = csv.as_mut() {
            writeln!(csv, "{arm},{seed},{wall_ms:.3},{cpu_ms:.3}").expect("write the CSV file");
        }
        walls.push(wall_ms);
        cpus.push(cpu_ms);
    }
    let show =
        |value: Option<f64>| value.map_or_else(|| "n/a".to_string(), |ms| format!("{ms:.1}"));
    for (name, values) in [("wall", &mut walls), ("cpu", &mut cpus)] {
        values.sort_by(f64::total_cmp);
        println!(
            "json_key_compaction arm={arm} files={files} rows_per_file={rows} {name} samples={} p90_ms={} p99_ms={} p99.9_ms={} max_ms={}",
            values.len(),
            show(quantile(values, 900)),
            show(quantile(values, 990)),
            show(quantile(values, 999)),
            show(values.last().copied()),
        );
    }
}
