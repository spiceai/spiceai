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

//! Append latency on a table whose appends land inline while background inline
//! flushes run, the shape of a logs sink: no primary key, appends of
//! `INLINE_FLUSH_BENCH_ROWS` rows (default 5 000) back to back, and a flush
//! every 131 072 inline rows. Reports the tail of the per-append latency and
//! checks every appended row is read once at the end.
//!
//! Run in a release build: `cargo test -p cayenne --release --test integration
//! -- --ignored --nocapture inline_flush_latency_bench`.

use crate::common;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use cayenne::MetadataCatalog;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use datafusion::prelude::SessionContext;
use std::sync::Arc;
use std::time::{Duration, Instant};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn env_or(name: &str, default: i64) -> i64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
    ]))
}

fn batch(schema: &SchemaRef, ids: std::ops::Range<i64>) -> RecordBatch {
    let bodies: Vec<String> = ids
        .clone()
        .map(|id| format!("level=info msg=\"request served\" seq={id}"))
        .collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(bodies)),
        ],
    )
    .expect("bench batch")
}

/// Run on a multi-threaded runtime, as the runtime runs a table: the
/// background flush encodes on another worker while the appends run.
fn run_multi_thread<F, Fut>(backend: common::BackendType, test_fn: F) -> Result<(), String>
where
    F: FnOnce(common::TestFixture) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = TestResult> + 'static,
{
    let outcome = std::thread::Builder::new()
        .stack_size(common::TEST_STACK_SIZE)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(common::TEST_STACK_SIZE)
                .enable_all()
                .build()
                .map_err(|e| format!("failed to build tokio runtime: {e}"))?
                .block_on(async move {
                    common::run_with_backend(backend, test_fn)
                        .await
                        .map_err(|e| e.to_string())
                })
        })
        .map_err(|e| format!("failed to spawn test thread: {e}"))?
        .join();
    match outcome {
        Ok(result) => result,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// The latency at quantile `q` of `sorted`, or `None` when fewer than ten
/// samples lie beyond it.
fn quantile(sorted: &[Duration], q: f64) -> Option<Duration> {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "a sample index well inside f64's exact integer range"
    )]
    let index = ((sorted.len() as f64) * q).ceil() as usize;
    let index = index.saturating_sub(1).min(sorted.len().saturating_sub(1));
    (sorted.len() - index > 10).then(|| sorted[index])
}

#[test]
#[ignore = "benchmark; run explicitly in a release build with --ignored"]
fn inline_flush_latency_bench_sqlite() -> Result<(), String> {
    run_multi_thread(
        common::BackendType::Sqlite,
        append_latency_while_flushes_run,
    )
}

#[test]
#[ignore = "benchmark; run explicitly in a release build with --ignored"]
fn inline_flush_latency_bench_object_native() -> Result<(), String> {
    run_multi_thread(
        common::BackendType::ObjectNative,
        append_latency_while_flushes_run,
    )
}

async fn append_latency_while_flushes_run(fixture: common::TestFixture) -> TestResult {
    let appends = env_or("INLINE_FLUSH_BENCH_APPENDS", 10_000);
    let rows = env_or("INLINE_FLUSH_BENCH_ROWS", 5_000);
    let flush_rows = env_or("INLINE_FLUSH_BENCH_FLUSH_ROWS", 131_072);
    let schema = schema();
    let name = "inline_flush_latency_bench";
    let table = fixture
        .data_store
        .create(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            SessionContext::new().runtime_env(),
            CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: usize::try_from(rows)? * 2,
                    inline_max_bytes: 64 * 1024 * 1024,
                    inline_max_buffer_bytes: 64 * 1024 * 1024,
                    inline_flush_max_rows: flush_rows,
                    inline_flush_max_segments: 1_000_000,
                    inline_flush_max_bytes: 1 << 30,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            },
        )
        .await?;
    let table_id = table.table_id().to_string();

    let mut latencies = Vec::with_capacity(usize::try_from(appends)?);
    let started = Instant::now();
    for append in 0..appends {
        let input = batch(&schema, append * rows..(append + 1) * rows);
        let start = Instant::now();
        common::insert_batch(&table, input).await?;
        latencies.push(start.elapsed());
    }
    let elapsed = started.elapsed();
    table.drain_in_flight_maintenance().await?;

    let inline_rows = fixture.catalog.get_inlined_data_count(&table_id).await?;
    let ctx = SessionContext::new();
    ctx.register_table("logs", Arc::new(table))?;
    let counted = ctx
        .sql("SELECT COUNT(*), COUNT(DISTINCT id), MIN(id), MAX(id) FROM logs")
        .await?
        .collect()
        .await?;
    let column = |index: usize| -> i64 {
        counted[0]
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("an Int64 aggregate")
            .value(0)
    };
    let total = appends * rows;
    assert_eq!(
        (column(0), column(1), column(2), column(3)),
        (total, total, 0, total - 1),
        "every appended row is read once"
    );

    latencies.sort_unstable();
    let over = |threshold: Duration| latencies.iter().filter(|l| **l > threshold).count();
    let format = |q: Option<Duration>| {
        q.map_or_else(
            || "n/a (fewer than 10 samples beyond)".to_string(),
            |d| format!("{:.2} ms", d.as_secs_f64() * 1000.0),
        )
    };
    println!(
        "inline_flush_latency_bench backend={} appends={} rows_per_append={rows} flush_rows={flush_rows} \
         elapsed={:.1}s inline_rows_left={inline_rows} p99={} p99.9={} max={:.2} ms over_50ms={} over_150ms={}",
        fixture.backend_type.name(),
        latencies.len(),
        elapsed.as_secs_f64(),
        format(quantile(&latencies, 0.99)),
        format(quantile(&latencies, 0.999)),
        latencies.last().map_or(0.0, |d| d.as_secs_f64() * 1000.0),
        over(Duration::from_millis(50)),
        over(Duration::from_millis(150)),
    );
    Ok(())
}
