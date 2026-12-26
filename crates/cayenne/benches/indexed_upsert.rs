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

//! Paired staged-write comparisons over object-native Cayenne tables.
#![expect(
    clippy::expect_used,
    reason = "benchmark assertions fail on invalid results"
)]

#[path = "../tests/common/indexed_upsert.rs"]
mod fixture;

/// The bench's copy of `common::table_builder_on_store`, which the integration
/// tests use: the SQLite metastore pairs only with local data files.
fn table_builder_on_store(
    catalog: Arc<dyn cayenne::MetadataCatalog>,
    runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    config: cayenne::metadata::ObjectStoreConfig,
) -> cayenne::CayenneTableProviderBuilder {
    assert!(
        !catalog.as_any().is::<cayenne::CayenneCatalog>(),
        "Cayenne pairs the SQLite metastore only with local data files (data files at '{}')",
        config.url
    );
    cayenne::CayenneTableProviderBuilder::new(catalog, runtime_env).with_object_store(config)
}
#[path = "indexed_upsert/throughput.rs"]
mod throughput;
use arrow::array::RecordBatch;
use cayenne::CayenneTableProvider;
use fixture::{Fixture, TestResult, commit, context, read, rows, seed, stream};
use std::sync::Arc;
use std::time::Instant;

// spiced's default allocator, so RSS is what a release build retains: glibc's
// per-thread arenas keep memory freed on the blocking pool's threads resident.
#[global_allocator]
static GLOBAL: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

const SAMPLES: usize = 1_000;
const COMMITTED_SAMPLES: usize = 1_024;

fn p99(samples: &[f64]) -> f64 {
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[(sorted.len() * 99).div_ceil(100) - 1]
}

async fn staged(table: &Arc<CayenneTableProvider>, batch: &RecordBatch) -> TestResult<f64> {
    let start = Instant::now();
    let token = table.transaction_write_token().await;
    let staged = table
        .begin_staged_upsert_occ(token, stream(batch.clone()), 1)
        .await?;
    let elapsed = start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(staged.row_count(), batch.num_rows() as u64);
    staged.rollback().await?;
    Ok(elapsed)
}

async fn benchmark() -> TestResult {
    for count in [65_536_i64, 262_144] {
        for phase in ["loaded", "compacted"] {
            let fixture = Fixture::new().await?;
            let baseline = fixture.open("bench", true, false, None).await?;
            let input = (0..count).map(|id| (id, id * 17 + 3)).collect::<Vec<_>>();
            seed(&baseline, rows(&input)).await?;
            baseline.catch_up_lookup_index().await;
            if phase == "compacted" {
                assert!(
                    baseline.force_full_compaction().await?,
                    "compacted fixture must rewrite"
                );
                baseline.catch_up_lookup_index().await;
            }
            let native = Arc::new(
                baseline
                    .clone_for_write_operations()
                    .with_indexed_upsert_validation(),
            );
            let compaction_guard = baseline.hold_compaction().await;
            let batch = rows(
                &(0..256)
                    .map(|id| {
                        let key = if id % 2 == 0 {
                            (id * 997) % count
                        } else {
                            count + id
                        };
                        (key, -id - 1)
                    })
                    .collect::<Vec<_>>(),
            );
            let before = native.indexed_upsert_batches();
            for _ in 0..5 {
                staged(&baseline, &batch).await?;
                staged(&native, &batch).await?;
            }
            assert_eq!(
                native.indexed_upsert_batches() - before,
                5,
                "indexed validation did not run"
            );
            let mut aa = [Vec::new(), Vec::new()];
            for i in 0..SAMPLES {
                aa[i % 2].push(staged(&baseline, &batch).await?);
                aa[1 - i % 2].push(staged(&baseline, &batch).await?);
            }
            println!(
                "aa phase={phase} rows={count} first_p99_ms={:.3} second_p99_ms={:.3} ratio={:.3}\naa_first_samples_ms={:?}\naa_second_samples_ms={:?}",
                p99(&aa[0]),
                p99(&aa[1]),
                p99(&aa[0]) / p99(&aa[1]),
                aa[0],
                aa[1]
            );
            let mut existing = Vec::new();
            let mut indexed = Vec::new();
            for i in 0..SAMPLES {
                if i % 2 == 0 {
                    existing.push(staged(&baseline, &batch).await?);
                    indexed.push(staged(&native, &batch).await?);
                } else {
                    indexed.push(staged(&native, &batch).await?);
                    existing.push(staged(&baseline, &batch).await?);
                }
            }
            assert_eq!(
                native.indexed_upsert_batches() - before,
                (SAMPLES + 5) as u64
            );
            println!(
                "staging phase={phase} rows={count} batch_rows=256 baseline_p99_ms={:.3} indexed_p99_ms={:.3} speedup={:.3}\nbaseline_samples_ms={existing:?}\nindexed_samples_ms={indexed:?}",
                p99(&existing),
                p99(&indexed),
                p99(&existing) / p99(&indexed)
            );
            let scan_baseline = fixture.open("primary_key_only", false, false, None).await?;
            seed(&scan_baseline, rows(&input)).await?;
            if phase == "compacted" {
                assert!(scan_baseline.force_full_compaction().await?);
            }
            let _scan_compaction = scan_baseline.hold_compaction().await;
            let scan_ctx = context(&scan_baseline)?;
            let base_ctx = context(&baseline)?;
            let native_ctx = context(&native)?;
            let sql = format!(
                "SELECT \"OrderId\", \"Payload\" FROM t WHERE \"OrderId\" = {}",
                count / 2
            );
            let expected = vec![vec![count / 2, (count / 2) * 17 + 3]];
            println!("query phase={phase} rows={count} sql={sql} expected={expected:?}");
            for (arm, ctx) in [&scan_ctx, &base_ctx, &native_ctx].into_iter().enumerate() {
                let explain = ctx.sql(&format!("EXPLAIN {sql}")).await?.collect().await?;
                let plan = arrow::util::pretty::pretty_format_batches(&explain)?.to_string();
                assert_eq!(
                    plan.contains("lookup_index=OrderId,"),
                    arm != 0,
                    "arm={arm}: {plan}"
                );
                println!("plan arm={arm}\n{plan}");
            }
            for _ in 0..5 {
                assert_eq!(read(&base_ctx, &sql).await?, expected);
                assert_eq!(read(&native_ctx, &sql).await?, expected);
            }
            let mut query_aa = [Vec::new(), Vec::new()];
            for i in 0..SAMPLES {
                for arm in [i % 2, 1 - i % 2] {
                    let start = Instant::now();
                    let answer = read(&base_ctx, &sql).await?;
                    query_aa[arm].push(start.elapsed().as_secs_f64() * 1000.0);
                    assert_eq!(answer, expected);
                }
            }
            println!(
                "query_aa phase={phase} rows={count} first_p99_ms={:.3} second_p99_ms={:.3} ratio={:.3}\nquery_aa_first_samples_ms={:?}\nquery_aa_second_samples_ms={:?}",
                p99(&query_aa[0]),
                p99(&query_aa[1]),
                p99(&query_aa[0]) / p99(&query_aa[1]),
                query_aa[0],
                query_aa[1]
            );
            let mut query = [Vec::new(), Vec::new()];
            for i in 0..SAMPLES {
                for arm in [i % 2, 1 - i % 2] {
                    let ctx = if arm == 0 { &base_ctx } else { &native_ctx };
                    let start = Instant::now();
                    let answer = read(ctx, &sql).await?;
                    query[arm].push(start.elapsed().as_secs_f64() * 1000.0);
                    assert_eq!(answer, expected);
                }
            }
            println!(
                "query_result phase={phase} rows={count} baseline_p99_ms={:.3} indexed_p99_ms={:.3}\nquery_baseline_samples_ms={:?}\nquery_indexed_samples_ms={:?}",
                p99(&query[0]),
                p99(&query[1]),
                query[0],
                query[1]
            );
            for _ in 0..5 {
                assert_eq!(read(&scan_ctx, &sql).await?, expected);
            }
            let mut scan_aa = [Vec::new(), Vec::new()];
            let mut scan_comparison = [Vec::new(), Vec::new()];
            for i in 0..SAMPLES {
                for arm in [i % 2, 1 - i % 2] {
                    let start = Instant::now();
                    let answer = read(&scan_ctx, &sql).await?;
                    scan_aa[arm].push(start.elapsed().as_secs_f64() * 1000.0);
                    assert_eq!(answer, expected);
                }
            }
            for i in 0..SAMPLES {
                for arm in [i % 2, 1 - i % 2] {
                    let ctx = if arm == 0 { &scan_ctx } else { &native_ctx };
                    let start = Instant::now();
                    let answer = read(ctx, &sql).await?;
                    scan_comparison[arm].push(start.elapsed().as_secs_f64() * 1000.0);
                    assert_eq!(answer, expected);
                }
            }
            println!(
                "primary_key_query phase={phase} rows={count} scan_aa_first_p99_ms={:.3} scan_aa_second_p99_ms={:.3} scan_p99_ms={:.3} lookup_p99_ms={:.3} speedup={:.3}\nscan_aa_first_samples_ms={:?}\nscan_aa_second_samples_ms={:?}\nscan_samples_ms={:?}\nlookup_samples_ms={:?}",
                p99(&scan_aa[0]),
                p99(&scan_aa[1]),
                p99(&scan_comparison[0]),
                p99(&scan_comparison[1]),
                p99(&scan_comparison[0]) / p99(&scan_comparison[1]),
                scan_aa[0],
                scan_aa[1],
                scan_comparison[0],
                scan_comparison[1],
            );
            assert_eq!(
                read(
                    &base_ctx,
                    "SELECT \"OrderId\", \"Payload\" FROM t ORDER BY \"OrderId\""
                )
                .await?,
                input.iter().map(|&(k, v)| vec![k, v]).collect::<Vec<_>>()
            );
            drop(compaction_guard);
            // One acknowledged write after the rollback runs verifies the
            // published row result. Its latency is not part of the staging result.
            commit(&native, batch.clone()).await?;
            let mut model = input
                .iter()
                .copied()
                .collect::<std::collections::BTreeMap<_, _>>();
            for id in 0..256 {
                let key = if id % 2 == 0 {
                    (id * 997) % count
                } else {
                    count + id
                };
                model.insert(key, -id - 1);
            }
            let committed_rows = read(
                &native_ctx,
                "SELECT \"OrderId\", \"Payload\" FROM t ORDER BY \"OrderId\"",
            )
            .await?;
            assert_eq!(
                committed_rows,
                model
                    .into_iter()
                    .map(|(k, v)| vec![k, v])
                    .collect::<Vec<_>>()
            );
            println!("committed_rows phase={phase} rows={count} actual={committed_rows:?}");
            println!(
                "checked phase={phase} rows={count} staged_writes={} query_answers={} indexed_batches={} lookup={:?}",
                SAMPLES * 4 + 10,
                SAMPLES * 8 + 15,
                native.indexed_upsert_batches(),
                native.lookup_index_counters()
            );
        }
    }
    committed_benchmark().await?;
    large_query_benchmark().await?;
    Ok(())
}

// Separate tables keep the two arms at the same logical version. Compaction
// is included in the timer rather than hidden between acknowledged writes.
async fn committed_benchmark() -> TestResult {
    let count = 65_536_i64;
    for indexed_validation in [false, true] {
        let fixture = Fixture::new().await?;
        let tables = [
            fixture.open("commit_a", true, false, None).await?,
            fixture
                .open("commit_b", true, indexed_validation, None)
                .await?,
        ];
        let input = (0..count).map(|id| (id, id * 17 + 3)).collect::<Vec<_>>();
        for table in &tables {
            seed(table, rows(&input)).await?;
            table.catch_up_lookup_index().await;
        }
        let mut model = input
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        let mut timings = [Vec::new(), Vec::new()];
        for i in 0..COMMITTED_SAMPLES {
            let sequence = i64::try_from(i)?;
            let changes = (0..256_i64)
                .map(|id| {
                    let key = if id % 2 == 0 {
                        (id * 997) % count
                    } else {
                        count + sequence * 128 + id / 2
                    };
                    (key, -sequence * 256 - id - 1)
                })
                .collect::<Vec<_>>();
            let batch = rows(&changes);
            model.extend(changes);
            for arm in [i % 2, 1 - i % 2] {
                let start = Instant::now();
                commit(&tables[arm], batch.clone()).await?;
                if (i + 1) % 64 == 0 {
                    assert!(
                        tables[arm].force_full_compaction().await?,
                        "commit benchmark compaction must rewrite"
                    );
                }
                timings[arm].push(start.elapsed().as_secs_f64() * 1000.0);
            }
        }
        if indexed_validation {
            assert!(
                tables[1].indexed_upsert_batches() > 0,
                "commit benchmark did not run indexed validation"
            );
        }
        let expected = model
            .into_iter()
            .map(|(k, v)| vec![k, v])
            .collect::<Vec<_>>();
        for (arm, table) in tables.iter().enumerate() {
            let ctx = context(table)?;
            let actual = read(
                &ctx,
                "SELECT \"OrderId\", \"Payload\" FROM t ORDER BY \"OrderId\"",
            )
            .await?;
            assert_eq!(actual, expected);
            println!(
                "commit_rows indexed_validation={indexed_validation} arm={arm} actual={actual:?}"
            );
        }
        for (arm, samples) in timings.iter().enumerate() {
            let ordinary = samples
                .iter()
                .enumerate()
                .filter(|(i, _)| (i + 1) % 64 != 0)
                .map(|(_, ms)| *ms)
                .collect::<Vec<_>>();
            let maintenance = samples
                .iter()
                .enumerate()
                .filter(|(i, _)| (i + 1) % 64 == 0)
                .map(|(_, ms)| *ms)
                .collect::<Vec<_>>();
            assert!(ordinary.len() >= 1000);
            println!(
                "commit_breakdown indexed_validation={indexed_validation} arm={arm} ordinary_samples={} ordinary_p99_ms={:.3} maintenance_samples={} maintenance_max_ms={:.3}",
                ordinary.len(),
                p99(&ordinary),
                maintenance.len(),
                maintenance.iter().copied().fold(0.0, f64::max)
            );
        }
        println!(
            "committed indexed_validation={indexed_validation} initial_rows={count} batch_rows=256 samples={COMMITTED_SAMPLES} compaction_every=64 first_p99_ms={:.3} second_p99_ms={:.3} ratio={:.3} indexed_batches={}/{}\ncommit_first_samples_ms={:?}\ncommit_second_samples_ms={:?}",
            p99(&timings[0]),
            p99(&timings[1]),
            p99(&timings[0]) / p99(&timings[1]),
            tables[1].indexed_upsert_batches(),
            COMMITTED_SAMPLES,
            timings[0],
            timings[1]
        );
    }
    Ok(())
}

async fn large_query_benchmark() -> TestResult {
    let count = 4_194_304_i64;
    let fixture = Fixture::new().await?;
    let tables = [
        fixture.open("shuffled_scan", false, false, None).await?,
        fixture.open("shuffled_lookup", true, true, None).await?,
    ];
    // An odd multiplier permutes a power-of-two domain without duplicate keys.
    let input = (0..count)
        .map(|row| {
            let id = (row * 1_000_003) % count;
            (id, id * 17 + 3)
        })
        .collect::<Vec<_>>();
    for table in &tables {
        seed(table, rows(&input)).await?;
    }
    tables[1].catch_up_lookup_index().await;
    let _holds = [
        tables[0].hold_compaction().await,
        tables[1].hold_compaction().await,
    ];
    let contexts = [context(&tables[0])?, context(&tables[1])?];
    let key = count / 2 + 17;
    let sql = format!("SELECT \"OrderId\", \"Payload\" FROM t WHERE \"OrderId\" = {key}");
    let expected = vec![vec![key, key * 17 + 3]];
    for (arm, ctx) in contexts.iter().enumerate() {
        let plan = ctx.sql(&format!("EXPLAIN {sql}")).await?.collect().await?;
        let plan = arrow::util::pretty::pretty_format_batches(&plan)?.to_string();
        assert_eq!(plan.contains("lookup_index=OrderId,"), arm == 1, "{plan}");
        println!("large_query_plan rows={count} arm={arm} sql={sql} expected={expected:?}\n{plan}");
        for _ in 0..5 {
            assert_eq!(read(ctx, &sql).await?, expected);
        }
    }
    let mut aa = [Vec::new(), Vec::new()];
    let mut ab = [Vec::new(), Vec::new()];
    for i in 0..SAMPLES {
        for arm in [i % 2, 1 - i % 2] {
            let start = Instant::now();
            let actual = read(&contexts[0], &sql).await?;
            aa[arm].push(start.elapsed().as_secs_f64() * 1000.0);
            assert_eq!(actual, expected);
        }
    }
    for i in 0..SAMPLES {
        for arm in [i % 2, 1 - i % 2] {
            let start = Instant::now();
            let actual = read(&contexts[arm], &sql).await?;
            ab[arm].push(start.elapsed().as_secs_f64() * 1000.0);
            assert_eq!(actual, expected);
        }
    }
    println!(
        "large_query rows={count} samples={SAMPLES} aa_first_p99_ms={:.3} aa_second_p99_ms={:.3} scan_p99_ms={:.3} lookup_p99_ms={:.3} speedup={:.3} checked_row={expected:?}\nlarge_aa_first_ms={:?}\nlarge_aa_second_ms={:?}\nlarge_scan_ms={:?}\nlarge_lookup_ms={:?}",
        p99(&aa[0]),
        p99(&aa[1]),
        p99(&ab[0]),
        p99(&ab[1]),
        p99(&ab[0]) / p99(&ab[1]),
        aa[0],
        aa[1],
        ab[0],
        ab[1]
    );
    Ok(())
}

fn main() -> TestResult {
    if std::env::args().any(|arg| arg == "--throughput") {
        return tokio::runtime::Builder::new_multi_thread()
            .worker_threads(cpu_budget::cpu_budget().main_runtime_worker_threads())
            .enable_all()
            .build()?
            .block_on(throughput::run());
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            if std::env::args().any(|arg| arg == "--query-scale") {
                large_query_benchmark().await
            } else {
                benchmark().await
            }
        })
}
