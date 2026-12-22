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

//! Planning cost of a time-window query on an hour-keyed table in the
//! object-native location, by the number of files the table holds.
//!
//! `HOUR_KEY_BENCH_FILES=<n> cargo test --release -p cayenne --test integration
//! hour_key_planning -- --ignored --nocapture`

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayRef, Int32Array, RecordBatch, StringArray, TimestampNanosecondArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use cayenne::MetadataCatalog;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::provider::partition_key::PartitionKeyField;
use datafusion::datasource::TableProvider;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionContext, col, lit};

use crate::common;

const TABLE: &str = "otel_logs";
const HOURS: i64 = 24;
const ROWS_PER_FILE: usize = 4;
const TENANTS: usize = 32;
const HOUR_NS: i64 = 3_600_000_000_000;
const QUERY: &str = "SELECT body FROM otel_logs WHERE scope_name = 'scope-7' AND timestamp >= now() - INTERVAL '1 hour'";

fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

/// The OTLP logs store's columns.
fn schema() -> Arc<Schema> {
    let text = |name: &str| Field::new(name, DataType::Utf8, true);
    Arc::new(Schema::new(vec![
        Field::new("timestamp", ts_type(), false),
        Field::new("observed_timestamp", ts_type(), true),
        Field::new("severity_number", DataType::Int32, true),
        text("severity_text"),
        text("body"),
        text("attributes"),
        text("trace_id"),
        text("span_id"),
        Field::new("flags", DataType::UInt32, true),
        text("event_name"),
        text("service_name"),
        text("resource_attributes"),
        text("resource_schema_url"),
        text("scope_name"),
        text("scope_version"),
        text("scope_attributes"),
        text("scope_schema_url"),
    ]))
}

/// The time and scope of row `row` of hour `h` (its position in the append's
/// hours) in append `seq`.
fn row_of(hour: i64, h: usize, seq: usize, row: usize) -> (i64, usize) {
    let offset = i64::try_from((seq * 7 + row * 13 + h) % 3_600).expect("small") * 1_000_000_000;
    (hour + offset, (seq + row) % TENANTS)
}

/// `ROWS_PER_FILE` rows in each of `hours` (hour starts, ns), so an append
/// writes one file per hour.
fn batch(hours: &[i64], seq: usize) -> RecordBatch {
    let mut times = Vec::new();
    let mut scopes = Vec::new();
    let mut bodies = Vec::new();
    for (h, hour) in hours.iter().enumerate() {
        for row in 0..ROWS_PER_FILE {
            let (time, scope) = row_of(*hour, h, seq, row);
            times.push(time);
            scopes.push(format!("scope-{scope}"));
            bodies.push(format!("body {seq} {h} {row}"));
        }
    }
    let n = times.len();
    let text = |value: &str| -> ArrayRef { Arc::new(StringArray::from(vec![value; n])) };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampNanosecondArray::from(times.clone()).with_timezone("UTC")),
        Arc::new(TimestampNanosecondArray::from(times).with_timezone("UTC")),
        Arc::new(Int32Array::from(vec![9; n])),
        text("INFO"),
        Arc::new(StringArray::from(bodies)),
        text("{}"),
        text("0123456789abcdef0123456789abcdef"),
        text("0123456789abcdef"),
        Arc::new(UInt32Array::from(vec![1; n])),
        text(""),
        text("svc"),
        text("{}"),
        text(""),
        Arc::new(StringArray::from(scopes)),
        text("1.0"),
        text("{}"),
        text(""),
    ];
    RecordBatch::try_new(schema(), columns).expect("batch")
}

fn planned_files(plan: &dyn ExecutionPlan) -> usize {
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::datasource::source::DataSourceExec;
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
    {
        return config
            .file_groups
            .iter()
            .map(datafusion_datasource::file_groups::FileGroup::len)
            .sum();
    }
    plan.children()
        .iter()
        .map(|child| planned_files(child.as_ref()))
        .sum()
}

async fn plan(ctx: &SessionContext) -> (Duration, usize) {
    let start = Instant::now();
    let plan = ctx
        .sql(QUERY)
        .await
        .expect("sql")
        .create_physical_plan()
        .await
        .expect("plan");
    let elapsed = start.elapsed();
    (elapsed, planned_files(plan.as_ref()))
}

fn percentile_us(sorted: &[Duration], p: f64) -> u128 {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "a rank within a bench sample count"
    )]
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1].as_micros()
}

fn report(name: &str, files: usize, samples: &mut [Duration]) {
    if samples.is_empty() {
        return;
    }
    samples.sort_unstable();
    println!(
        "HOUR_KEY_BENCH {name:<14} table_files={files:<6} n={:<5} p50={:>8}us p99={:>8}us max={:>8}us",
        samples.len(),
        percentile_us(samples, 50.0),
        percentile_us(samples, 99.0),
        samples.last().map_or(0, Duration::as_micros),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark; run with --release --ignored --nocapture"]
async fn hour_key_planning() -> Result<(), Box<dyn std::error::Error>> {
    let target_files: usize = std::env::var("HOUR_KEY_BENCH_FILES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(700);
    let warm_samples: usize = std::env::var("HOUR_KEY_BENCH_SAMPLES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1_000);
    let append_samples: usize = std::env::var("HOUR_KEY_BENCH_APPEND_SAMPLES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(100);

    let fixture = common::TestFixture::new(common::BackendType::ObjectNative).await?;
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: TABLE.to_string(),
                    schema: schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path(TABLE),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 0,
                        inline_max_bytes: 0,
                        compaction_background_interval_ms: 0,
                        compaction_trigger_files: usize::MAX,
                        compaction_trigger_protected_snapshots: usize::MAX,
                        compaction_trigger_snapshot_age_ms: u64::MAX,
                        ..VortexConfig::default()
                    },
                },
                |builder| {
                    builder.with_partition_key(vec![PartitionKeyField {
                        name: "hour".to_string(),
                        expression: "date_trunc('hour', timestamp)".to_string(),
                        expr: datafusion::functions::expr_fn::date_trunc(
                            lit("hour"),
                            col("timestamp"),
                        ),
                    }])
                },
            )
            .await?,
    );
    table.init_scan_view_cache();
    ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;

    let now_ns = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos(),
    )?;
    let current_hour = now_ns - now_ns.rem_euclid(HOUR_NS);
    let all_hours: Vec<i64> = (0..HOURS).map(|h| current_hour - h * HOUR_NS).collect();

    let fill_start = Instant::now();
    let appends = target_files.div_ceil(usize::try_from(HOURS)?);
    for seq in 0..appends {
        common::insert_batch(&table, batch(&all_hours, seq)).await?;
    }
    let fill = fill_start.elapsed();
    let table_meta = fixture.catalog.get_table(TABLE).await?;
    let files = fixture
        .catalog
        .get_snapshot_files(&table_meta.table_id, &table_meta.current_snapshot_id)
        .await?
        .len();
    println!(
        "HOUR_KEY_BENCH fill appends={appends} table_files={files} took={:.1}s",
        fill.as_secs_f64()
    );

    // A fixed window, half an hour into the previous hour, answers exactly the
    // rows generated in it: the benchmark measures plans that read the right files.
    let since = current_hour - HOUR_NS / 2;
    let expected = (0..appends)
        .flat_map(|seq| {
            let all_hours = &all_hours;
            all_hours.iter().enumerate().flat_map(move |(h, hour)| {
                (0..ROWS_PER_FILE).map(move |row| row_of(*hour, h, seq, row))
            })
        })
        .filter(|(time, scope)| *scope == 7 && *time >= since)
        .count();
    let fixed = format!(
        "SELECT count(*) FROM otel_logs WHERE scope_name = 'scope-7' AND timestamp >= \
         arrow_cast({since}, 'Timestamp(Nanosecond, Some(\"UTC\"))')"
    );
    let frame = ctx.sql(&fixed).await?;
    let fixed_planned = planned_files(frame.clone().create_physical_plan().await?.as_ref());
    let counted = frame.collect().await?[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .expect("count is Int64")
        .value(0);
    assert_eq!(usize::try_from(counted)?, expected, "{fixed}");
    println!("HOUR_KEY_BENCH fixed_window rows={counted} planned_files={fixed_planned}");

    // Warm the listing and statistics caches.
    for _ in 0..20 {
        plan(&ctx).await;
    }
    let mut warm = Vec::with_capacity(warm_samples);
    let mut warm_planned = 0;
    for _ in 0..warm_samples {
        let (elapsed, planned) = plan(&ctx).await;
        warm.push(elapsed);
        warm_planned = planned;
    }

    // The first plan after an append into the current hour.
    let mut after_append = Vec::with_capacity(append_samples);
    let mut append = Vec::with_capacity(append_samples);
    let mut append_planned = 0;
    for seq in 0..append_samples {
        let start = Instant::now();
        common::insert_batch(&table, batch(&[current_hour], appends + seq)).await?;
        append.push(start.elapsed());
        let (elapsed, planned) = plan(&ctx).await;
        after_append.push(elapsed);
        append_planned = planned;
    }
    println!("HOUR_KEY_BENCH planned_files warm={warm_planned} after_append={append_planned}");
    report("warm", files, &mut warm);
    report("after_append", files + append_samples, &mut after_append);
    report("append", files + append_samples, &mut append);
    Ok(())
}
