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

//! Sustained staged-transaction throughput on the durable local object store.

use super::fixture::{TestResult, commit};
use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use cayenne::metadata::{CreateTableOptions, DeletionMode, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use cayenne::provider::CayenneContext;
use cayenne::{CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog};
use datafusion::datasource::{TableProvider, memory::MemorySourceConfig};
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_expr::dml::InsertOp;
use datafusion_physical_plan::collect;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use futures::TryStreamExt;
use object_store::{ObjectStore, path::Path};
use object_store_occ::LocalConditionalPut;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const SEED_ROWS: usize = 1_048_576;
const PAYLOAD_BYTES: usize = 240;
const QUIET_QUERIES: usize = 20_000;

/// The primary key's type: an exact-word integer or a hashed string.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum KeyType {
    Int,
    Str,
}

impl KeyType {
    fn data_type(self) -> DataType {
        match self {
            Self::Int => DataType::Int64,
            Self::Str => DataType::Utf8,
        }
    }

    /// Key, version and payload bytes of one row; Arrow offsets and storage
    /// encoding are excluded.
    fn logical_row_bytes(self) -> usize {
        let key = match self {
            Self::Int => 8,
            Self::Str => 16,
        };
        key + 8 + PAYLOAD_BYTES
    }

    fn keys(self, keys: &[i64]) -> ArrayRef {
        match self {
            Self::Int => Arc::new(Int64Array::from_iter_values(keys.iter().copied())),
            Self::Str => Arc::new(StringArray::from_iter_values(
                keys.iter().map(|key| string_key(*key)),
            )),
        }
    }

    fn literal(self, key: i64) -> String {
        match self {
            Self::Int => key.to_string(),
            Self::Str => format!("'{}'", string_key(key)),
        }
    }
}

/// A 16-byte key whose order differs from the integer's, so string keys do
/// not arrive sorted.
fn string_key(key: i64) -> String {
    format!(
        "{:016x}",
        key.cast_unsigned().wrapping_mul(0x9e37_79b9_7f4a_7c15)
    )
}

fn parse_key(kind: KeyType, column: &ArrayRef, row: usize) -> TestResult<i64> {
    Ok(match kind {
        KeyType::Int => column
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("integer keys")
            .value(row),
        KeyType::Str => {
            let hashed = u64::from_str_radix(column.as_string::<i32>().value(row), 16)?;
            // The multiplier is odd, so its inverse modulo 2^64 recovers the key.
            hashed.wrapping_mul(0xf1de_83e1_9937_733d).cast_signed()
        }
    })
}

fn schema(kind: KeyType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("OrderId", kind.data_type(), false),
        Field::new("Version", DataType::Int64, false),
        Field::new("Payload", DataType::Binary, false),
    ]))
}

// Deterministic synthetic data, varied by key and version rather than padding.
#[expect(
    clippy::chunks_exact_to_as_chunks,
    reason = "Keep the benchmark input generator identical across comparison runs"
)]
fn payload(key: i64, version: i64) -> [u8; PAYLOAD_BYTES] {
    let mut state = u64::from_ne_bytes(key.to_ne_bytes())
        ^ u64::from_ne_bytes(version.to_ne_bytes()).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut bytes = [0; PAYLOAD_BYTES];
    for word in bytes.chunks_exact_mut(8) {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        word.copy_from_slice(&state.to_le_bytes());
    }
    bytes
}

fn batch(kind: KeyType, keys: &[i64], version: i64) -> TestResult<RecordBatch> {
    let mut values = BinaryBuilder::with_capacity(keys.len(), keys.len() * PAYLOAD_BYTES);
    for key in keys {
        values.append_value(payload(*key, version));
    }
    Ok(RecordBatch::try_new(
        schema(kind),
        vec![
            kind.keys(keys),
            Arc::new(Int64Array::from_value(version, keys.len())),
            Arc::new(values.finish()),
        ],
    )?)
}

/// Resident set size of this process, in bytes.
fn rss_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|statm| statm.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map_or(0, |pages| pages * 4096)
}

fn percentile(samples: &[f64], per_mille: usize) -> f64 {
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[(sorted.len() * per_mille).div_ceil(1000).max(1) - 1]
}

/// A uniformly chosen seed key; every seed key stays live through the writes.
fn random_seed_key(state: &mut u64) -> i64 {
    (splitmix(state) % SEED_ROWS as u64).cast_signed()
}

fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

async fn state(
    catalog: &Arc<ObjectNativeCatalog>,
    table: &Arc<CayenneTableProvider>,
    phase: &str,
) -> TestResult {
    let metadata = catalog.get_table("throughput").await?;
    let mut live = catalog
        .get_all_snapshot_sequences(table.table_id())
        .await?
        .into_keys()
        .collect::<HashSet<_>>();
    let protected = live
        .iter()
        .filter(|id| **id != metadata.current_snapshot_id)
        .count();
    live.insert(metadata.current_snapshot_id);
    let files = catalog
        .get_all_snapshot_files(table.table_id())
        .await?
        .into_iter()
        .filter(|file| live.contains(&file.snapshot_id))
        .map(|file| (file.file_path, file.file_size_bytes))
        .collect::<BTreeMap<_, _>>();
    let retired = catalog
        .retired_files(table.table_id())
        .await?
        .map(|files| files.len());
    let runs = catalog.list_index_runs(table.table_id()).await?;
    println!(
        "state phase={phase} live_files={} live_bytes={} protected_snapshots={protected} retired_files={retired:?} persisted_runs={} persisted_run_rows={} rss_bytes={} index_bytes={} lookup={:?}",
        files.len(),
        files.values().sum::<i64>(),
        runs.len(),
        runs.iter().map(|run| run.row_count).sum::<u64>(),
        rss_bytes(),
        table
            .lookup_index_counters()
            .map_or(0, |counters| counters.index_bytes),
        table.lookup_index_counters()
    );
    Ok(())
}

async fn validate(
    table: &Arc<CayenneTableProvider>,
    kind: KeyType,
    expected: &[i64],
) -> TestResult {
    let ctx = query_context(table)?;
    let mut output = ctx
        .sql("SELECT \"OrderId\", \"Version\", \"Payload\" FROM t")
        .await?
        .execute_stream()
        .await?;
    let mut seen = vec![false; expected.len()];
    let mut count = 0_usize;
    while let Some(batch) = output.try_next().await? {
        let keys = arrow::compute::cast(batch.column(0), &kind.data_type())?;
        let versions = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("versions");
        let values = batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("payloads");
        for row in 0..batch.num_rows() {
            assert!(!keys.is_null(row) && !versions.is_null(row) && !values.is_null(row));
            let key = parse_key(kind, &keys, row)?;
            let index = usize::try_from(key)?;
            assert!(index < expected.len(), "unexpected key {key}");
            assert!(!seen[index], "duplicate key {key}");
            seen[index] = true;
            assert_eq!(
                versions.value(row),
                expected[index],
                "version for key {key}"
            );
            assert_eq!(
                values.value(row),
                payload(key, expected[index]),
                "payload for key {key}"
            );
            count += 1;
        }
    }
    assert_eq!(count, expected.len());
    assert!(seen.into_iter().all(|value| value));
    println!(
        "validated rows={count} payload_bytes={} every_key_version_and_payload=true",
        count * PAYLOAD_BYTES
    );
    Ok(())
}

fn query_context(table: &Arc<CayenneTableProvider>) -> TestResult<SessionContext> {
    let ctx = SessionContext::new_with_config_rt(
        SessionConfig::new()
            .with_target_partitions(cpu_budget::cpu_budget().main_runtime_worker_threads()),
        table.runtime_env(),
    );
    ctx.register_table("t", Arc::clone(table) as Arc<dyn TableProvider>)?;
    Ok(ctx)
}

/// One point lookup of a seed key, which every write keeps live: it must
/// return exactly that key, once.
async fn point_query(ctx: &SessionContext, kind: KeyType, key: i64) -> TestResult<f64> {
    let sql = format!(
        "SELECT \"OrderId\", \"Version\" FROM t WHERE \"OrderId\" = {}",
        kind.literal(key)
    );
    let start = Instant::now();
    let batches = ctx.sql(&sql).await?.collect().await?;
    let elapsed = start.elapsed().as_secs_f64() * 1000.0;
    let mut found = 0;
    for batch in &batches {
        let keys = arrow::compute::cast(batch.column(0), &kind.data_type())?;
        for row in 0..batch.num_rows() {
            assert_eq!(parse_key(kind, &keys, row)?, key, "{sql}");
            found += 1;
        }
    }
    assert_eq!(found, 1, "point lookup must return exactly one row: {sql}");
    Ok(elapsed)
}

fn report_latencies(label: &str, samples: &[f64]) {
    let max = samples.iter().copied().fold(0.0, f64::max);
    let p99 = (samples.len() >= 1_000).then(|| percentile(samples, 990));
    let p999 = (samples.len() >= 10_000).then(|| percentile(samples, 999));
    println!(
        "latency label={label} samples={} p99_ms={p99:?} p999_ms={p999:?} max_ms={max:.6}",
        samples.len()
    );
}

/// What one arm's table keeps: the automatic primary-key index, and whether
/// staged upserts validate through it. `index-only` maintains the index but
/// validates the ordinary way, which isolates the index's own cost.
#[derive(Clone, Copy)]
struct Arm {
    automatic: bool,
    validate: bool,
}

impl Arm {
    fn parse(value: &str) -> TestResult<Self> {
        match value {
            "none" => Ok(Self {
                automatic: false,
                validate: false,
            }),
            "automatic" | "backfill" => Ok(Self {
                automatic: true,
                validate: true,
            }),
            "index-only" => Ok(Self {
                automatic: true,
                validate: false,
            }),
            _ => Err("arm must be none, automatic, index-only or backfill".into()),
        }
    }
}

async fn open_table(
    catalog: &Arc<ObjectNativeCatalog>,
    runtime: &Arc<RuntimeEnv>,
    store: &Arc<dyn ObjectStore>,
    data_url: &str,
    kind: KeyType,
    arm: Arm,
    create: bool,
) -> TestResult<Arc<CayenneTableProvider>> {
    let config = VortexConfig {
        deletion_mode: DeletionMode::Key,
        ..Default::default()
    };
    let context = CayenneContext::new(&config, Arc::clone(runtime), "throughput");
    let mut builder = CayenneTableProviderBuilder::new(
        Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
        Arc::clone(runtime),
    )
    .with_context(context)
    .with_object_store(ObjectStoreConfig {
        url: url::Url::parse(data_url)?,
        store: Arc::clone(store),
    });
    if arm.automatic {
        builder = builder.with_automatic_primary_key_index();
    }
    let provider = if create {
        builder
            .create(CreateTableOptions {
                table_name: "throughput".to_string(),
                schema: schema(kind),
                primary_key: vec!["OrderId".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "OrderId".to_string(),
                ]))),
                base_path: data_url.to_string(),
                partition_column: None,
                vortex_config: config,
            })
            .await?
    } else {
        builder.open("throughput").await?
    };
    Ok(Arc::new(if arm.validate {
        provider
    } else {
        provider.without_indexed_upsert_validation()
    }))
}

/// One isolated arm; the driver orders fresh processes A/A and A/B/B/A.
#[expect(
    clippy::cast_precision_loss,
    clippy::too_many_lines,
    reason = "Throughput rates are floating point; exact integer byte counts are reported separately"
)]
pub async fn run() -> TestResult {
    let reader = telemetry::metrics_reader::MetricsReader::new_cumulative();
    opentelemetry::global::set_meter_provider(
        opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(reader.clone())
            .build(),
    );
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .try_init();
    let args = std::env::args()
        .skip_while(|value| value != "--throughput")
        .skip(1)
        .collect::<Vec<_>>();
    if args.len() != 6 {
        return Err("usage: --throughput <batch_rows> <transactions> <insert|mixed|update> <none|automatic|index-only|backfill> <int|string> <query_clients>".into());
    }
    let batch_rows = args[0].parse::<usize>()?;
    let transactions = args[1].parse::<usize>()?;
    let workload = args[2].as_str();
    let backfill = args[3] == "backfill";
    let arm = Arm::parse(&args[3])?;
    // A minimum time per transaction, to compare arms at one ingest rate.
    let pace = std::env::var("INDEXED_UPSERT_PACE_MS")
        .ok()
        .map(|ms| ms.parse::<u64>().map(Duration::from_millis))
        .transpose()?;
    let kind = match args[4].as_str() {
        "int" => KeyType::Int,
        "string" => KeyType::Str,
        _ => return Err("key type must be int or string".into()),
    };
    let query_clients = args[5].parse::<usize>()?;
    if batch_rows == 0
        || batch_rows > SEED_ROWS
        || transactions == 0
        || !["insert", "mixed", "update"].contains(&workload)
    {
        return Err(
            "positive batches no larger than seed rows and insert/mixed/update required".into(),
        );
    }
    let row_bytes = kind.logical_row_bytes();
    let directory = tempfile::Builder::new()
        .prefix("cayenne-throughput-")
        .tempdir()?;
    let root = directory.path().canonicalize()?;
    let prefix = root.to_string_lossy().trim_start_matches('/').to_string();
    let store: Arc<dyn ObjectStore> = Arc::new(
        LocalConditionalPut::new_durable_keyed_by_absolute_path(&root)?,
    );
    let open_catalog = || async {
        let catalog = Arc::new(
            ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&store),
                Path::from(format!("{prefix}/cayenne/v1/catalog")),
                &format!("file:///{prefix}/cayenne/v1"),
            )
            .await?,
        );
        catalog.init().await?;
        TestResult::Ok(catalog)
    };
    let catalog = open_catalog().await?;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024 * 1024)))
        .build_arc()?;
    println!(
        "setup storage=durable_local root={} seed_rows={SEED_ROWS} logical_row_bytes={row_bytes} key_type={kind:?} batch_rows={batch_rows} transactions={transactions} workload={workload} arm={} query_clients={query_clients} cores={} rss_bytes={}",
        root.display(),
        args[3],
        cpu_budget::cpu_budget().main_runtime_worker_threads(),
        rss_bytes()
    );
    let data_url = format!(
        "file:///{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder("throughput")
    );
    // The backfill arm seeds a table without the index, as an older release
    // wrote it, then reopens it with the automatic index.
    let mut table = open_table(
        &catalog,
        &runtime,
        &store,
        &data_url,
        kind,
        if backfill { Arm::parse("none")? } else { arm },
        true,
    )
    .await?;
    let seed = (0..SEED_ROWS)
        .step_by(65_536)
        .map(|start| {
            let keys = (start..start + 65_536)
                .map(i64::try_from)
                .collect::<Result<Vec<_>, _>>()?;
            batch(kind, &keys, 0)
        })
        .collect::<TestResult<Vec<_>>>()?;
    let seed_start = Instant::now();
    {
        let ctx = query_context(&table)?;
        let input = MemorySourceConfig::try_new_exec(&[seed], schema(kind), None)?;
        let plan = table
            .insert_into(&ctx.state(), input, InsertOp::Append)
            .await?;
        collect(plan, ctx.task_ctx()).await?;
    }
    table.drain_in_flight_maintenance().await?;
    table.catch_up_lookup_index().await;
    println!(
        "seed seconds={:.6} logical_mb_s={:.6} rss_bytes={}",
        seed_start.elapsed().as_secs_f64(),
        (SEED_ROWS * row_bytes) as f64 / 1e6 / seed_start.elapsed().as_secs_f64(),
        rss_bytes()
    );
    if backfill {
        table.quiesce().await;
        drop(table);
        let reopen_start = Instant::now();
        table = open_table(&catalog, &runtime, &store, &data_url, kind, arm, false).await?;
        table.catch_up_lookup_index().await;
        let opened = reopen_start.elapsed().as_secs_f64();
        let mut peak = rss_bytes();
        loop {
            let coverage = table.verify_lookup_index_against_read_back().await?;
            peak = peak.max(rss_bytes());
            if coverage.uncovered_files == 0 {
                println!(
                    "backfill open_s={opened:.6} covered_s={:.6} files={} peak_rss_bytes={peak} index_bytes={}",
                    reopen_start.elapsed().as_secs_f64(),
                    coverage.files,
                    table
                        .lookup_index_counters()
                        .map_or(0, |counters| counters.index_bytes)
                );
                break;
            }
            if reopen_start.elapsed() > Duration::from_secs(600) {
                return Err("backfill did not cover every file in 600 s".into());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    assert!(table.spawn_background_compaction(cayenne::compaction_budget()));
    state(&catalog, &table, "seed").await?;
    compaction_metrics("seed", &reader)?;

    // Concurrent point lookups of seed keys, which stay live through every
    // write, so each must return exactly one row.
    let stop = Arc::new(AtomicBool::new(false));
    // Peak RSS through the writes and the maintenance drain after them.
    let drained = Arc::new(AtomicBool::new(false));
    let peak_rss = Arc::new(AtomicU64::new(rss_bytes()));
    let rss_sampler = {
        let (drained, peak_rss) = (Arc::clone(&drained), Arc::clone(&peak_rss));
        tokio::spawn(async move {
            while !drained.load(Ordering::Relaxed) {
                peak_rss.fetch_max(rss_bytes(), Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    let clients = (0..query_clients)
        .map(|client| {
            let (stop, table) = (Arc::clone(&stop), Arc::clone(&table));
            tokio::spawn(async move {
                let ctx = query_context(&table).map_err(|error| error.to_string())?;
                let mut state = 0x5eed_0000 + client as u64;
                let mut samples = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let key = random_seed_key(&mut state);
                    samples.push(
                        point_query(&ctx, kind, key)
                            .await
                            .map_err(|error| error.to_string())?,
                    );
                }
                Result::<_, String>::Ok(samples)
            })
        })
        .collect::<Vec<_>>();

    let mut expected = vec![0_i64; SEED_ROWS];
    let mut next_key = SEED_ROWS;
    let mut latencies = Vec::with_capacity(transactions);
    let mut windows = Vec::new();
    let mut window_rows = 0_usize;
    let mut window_start = Instant::now();
    // Time spent reading catalog state at window boundaries, left out of the rates.
    let mut observed = Duration::ZERO;
    let start = Instant::now();
    for sequence in 0..transactions {
        let period = Instant::now();
        let version = i64::try_from(sequence + 1)?;
        let mut keys = Vec::with_capacity(batch_rows);
        for row in 0..batch_rows {
            let update = workload == "update" || (workload == "mixed" && row % 2 == 0);
            let key = if update {
                // Odd multiplier permutes the power-of-two seed range exactly.
                let ordinal = if workload == "mixed" {
                    sequence * batch_rows.div_ceil(2) + row / 2
                } else {
                    sequence * batch_rows + row
                };
                (ordinal * 1_000_003) % SEED_ROWS
            } else {
                let key = next_key;
                next_key += 1;
                expected.push(0);
                key
            };
            expected[key] = version;
            keys.push(i64::try_from(key)?);
        }
        let input = batch(kind, &keys, version)?;
        let operation = Instant::now();
        commit(&table, input).await?;
        latencies.push(operation.elapsed().as_secs_f64() * 1000.0);
        if let Some(pace) = pace {
            tokio::time::sleep(pace.saturating_sub(period.elapsed())).await;
        }
        window_rows += batch_rows;
        if (sequence + 1) % (transactions / 4).max(1) == 0 || sequence + 1 == transactions {
            let seconds = window_start.elapsed().as_secs_f64();
            let mb_s = (window_rows * row_bytes) as f64 / 1e6 / seconds;
            windows.push(mb_s);
            println!(
                "window committed_transactions={} elapsed_s={:.6} logical_mb_s={mb_s:.6} indexed_batches={} rss_bytes={}",
                sequence + 1,
                start.elapsed().saturating_sub(observed).as_secs_f64(),
                table.indexed_upsert_batches(),
                rss_bytes()
            );
            let observation = Instant::now();
            state(&catalog, &table, &format!("window{}", sequence + 1)).await?;
            observed += observation.elapsed();
            window_rows = 0;
            window_start = Instant::now();
        }
    }
    let ack_seconds = start.elapsed().saturating_sub(observed).as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let mut concurrent = Vec::new();
    for client in clients {
        concurrent.extend(client.await??);
    }
    let drain_start = Instant::now();
    state(&catalog, &table, "acknowledged").await?;
    compaction_metrics("acknowledged", &reader)?;
    tokio::time::timeout(
        Duration::from_secs(300),
        table.drain_in_flight_maintenance(),
    )
    .await??;
    let drain_seconds = drain_start.elapsed().as_secs_f64();
    let drain_inclusive_seconds = start.elapsed().saturating_sub(observed).as_secs_f64();
    drained.store(true, Ordering::Relaxed);
    rss_sampler.await?;
    let bytes = (transactions * batch_rows * row_bytes) as u64;
    println!(
        "throughput key_type={kind:?} workload={workload} arm={} batch_rows={batch_rows} transactions={transactions} query_clients={query_clients} pace_ms={} logical_input_bytes={bytes} acknowledgement_s={ack_seconds:.6} drain_s={drain_seconds:.6} drain_inclusive_s={drain_inclusive_seconds:.6} ack_mb_s={:.6} drain_inclusive_mb_s={:.6} indexed_batches={} max_transaction_ms={:.6} samples={} peak_rss_bytes={} windows_mb_s={windows:?}\ntransaction_samples_ms={latencies:?}",
        args[3],
        pace.map_or(0, |pace| pace.as_millis()),
        bytes as f64 / 1e6 / ack_seconds,
        bytes as f64 / 1e6 / drain_inclusive_seconds,
        table.indexed_upsert_batches(),
        latencies.iter().copied().fold(0.0, f64::max),
        latencies.len(),
        peak_rss.load(Ordering::Relaxed)
    );
    report_latencies("transaction", &latencies);
    if query_clients > 0 {
        report_latencies("concurrent_point_query", &concurrent);
    }
    state(&catalog, &table, "drained").await?;
    compaction_metrics("drained", &reader)?;
    // For a heap profile of the writes alone, without the lookups and checks.
    if std::env::var_os("INDEXED_UPSERT_STOP_AFTER_DRAIN").is_some() {
        println!("validation=skipped reason=INDEXED_UPSERT_STOP_AFTER_DRAIN");
        return Ok(());
    }

    // Quiet point lookups after the writes, one client, random seed keys.
    let ctx = query_context(&table)?;
    let plan = ctx
        .sql(&format!(
            "EXPLAIN ANALYZE SELECT \"OrderId\", \"Version\" FROM t WHERE \"OrderId\" = {}",
            kind.literal(12_345)
        ))
        .await?
        .collect()
        .await?;
    println!(
        "point_query_plan\n{}",
        arrow::util::pretty::pretty_format_batches(&plan)?
    );
    let mut state = 0x9e37_u64;
    for _ in 0..1_000 {
        point_query(&ctx, kind, random_seed_key(&mut state)).await?;
    }
    // A table without an index scans for every lookup, so its arm can ask for
    // fewer samples; P99 needs 1,000 and P99.9 10,000.
    let quiet_queries = std::env::var("INDEXED_UPSERT_QUIET_QUERIES")
        .ok()
        .map(|n| n.parse::<usize>())
        .transpose()?
        .unwrap_or(QUIET_QUERIES);
    let mut quiet = Vec::with_capacity(quiet_queries);
    for _ in 0..quiet_queries {
        quiet.push(point_query(&ctx, kind, random_seed_key(&mut state)).await?);
    }
    report_latencies("quiet_point_query", &quiet);
    drop(ctx);
    validate(&table, kind, &expected).await?;
    table.quiesce().await;
    drop(table);
    drop(catalog);
    let reopened = open_table(
        &open_catalog().await?,
        &runtime,
        &store,
        &data_url,
        kind,
        arm,
        false,
    )
    .await?;
    validate(&reopened, kind, &expected).await?;
    reopened.quiesce().await;
    println!("complete success=true");
    Ok(())
}

fn compaction_metrics(
    phase: &str,
    reader: &telemetry::metrics_reader::MetricsReader,
) -> TestResult {
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::reader::MetricReader as _;
    let mut metrics = ResourceMetrics::default();
    reader.collect(&mut metrics)?;
    for metric in metrics
        .scope_metrics()
        .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
    {
        if !metric.name().starts_with("cayenne_compaction_") {
            continue;
        }
        if let AggregatedMetrics::U64(MetricData::Histogram(histogram)) = metric.data() {
            for point in histogram.data_points() {
                println!(
                    "maintenance phase={phase} metric={} attributes={:?} count={} sum={}",
                    metric.name(),
                    point.attributes().collect::<Vec<_>>(),
                    point.count(),
                    point.sum()
                );
            }
        }
        if let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() {
            for point in sum.data_points() {
                println!(
                    "maintenance phase={phase} metric={} attributes={:?} value={}",
                    metric.name(),
                    point.attributes().collect::<Vec<_>>(),
                    point.value()
                );
            }
        }
    }
    Ok(())
}
