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

//! Per-scan cost of the filter of a retention period.
//!
//! Every scan of a table with a retention period builds the filter that
//! keeps the rows the period shows and reads through it. This bench
//! measures what one scan pays for that, for each kind of time column a
//! period accepts: a timestamp, a date, an ISO-8601 text and an epoch in
//! seconds.
//!
//! Each table holds `ROWS` rows in one data file. Half are thirty days old,
//! which a period of one hour hides whether a date is compared as a date or
//! as its midnight, and half are a day ahead.
//!
//! Lanes, per time column:
//!
//! - `plan/<time>`: `scan()` alone. It builds the plan and reads no row.
//! - `point/<time>`: `SELECT id FROM t WHERE id = k`, planned and run.
//! - `count/<time>`: `SELECT count(*) FROM t`, planned and run.
//!
//! The bench uses the public API alone, so one source file measures two
//! commits: `cargo bench -p cayenne --bench retention_scan_filter`.

#![expect(
    clippy::expect_used,
    reason = "a bench stops at the first failure of its setup"
)]

use std::hint::black_box;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{ArrayRef, Date32Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{
    CayenneCatalog, CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog,
    TimeRetentionFilterBuilder,
};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion::datasource::TableProvider;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::SessionContext;

const ROWS: i64 = 100_000;
const PERIOD_SECONDS: u64 = 3_600;

#[derive(Clone, Copy)]
enum Time {
    Timestamp,
    Date,
    Text,
    EpochSeconds,
}

impl Time {
    const ALL: [Self; 4] = [Self::Timestamp, Self::Date, Self::Text, Self::EpochSeconds];

    fn label(self) -> &'static str {
        match self {
            Self::Timestamp => "timestamp",
            Self::Date => "date",
            Self::Text => "text",
            Self::EpochSeconds => "epoch_seconds",
        }
    }

    fn data_type(self) -> DataType {
        match self {
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Date => DataType::Date32,
            Self::Text => DataType::Utf8,
            Self::EpochSeconds => DataType::Int64,
        }
    }

    /// The nanoseconds in one unit of an epoch column.
    fn unix_scale(self) -> Option<u128> {
        matches!(self, Self::EpochSeconds).then_some(1_000_000_000)
    }

    fn column(self, seconds: &[i64]) -> ArrayRef {
        match self {
            Self::Timestamp => Arc::new(
                TimestampMicrosecondArray::from_iter_values(
                    seconds.iter().map(|seconds| seconds * 1_000_000),
                )
                .with_timezone("UTC"),
            ),
            Self::Date => Arc::new(Date32Array::from_iter_values(seconds.iter().map(
                |seconds| i32::try_from(seconds.div_euclid(86_400)).expect("a day that fits"),
            ))),
            Self::Text => Arc::new(StringArray::from_iter_values(seconds.iter().map(
                |seconds| {
                    chrono::DateTime::from_timestamp(*seconds, 0)
                        .expect("a time")
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                },
            ))),
            Self::EpochSeconds => Arc::new(Int64Array::from_iter_values(seconds.iter().copied())),
        }
    }
}

async fn table_of(time: Time, dir: &std::path::Path) -> Arc<CayenneTableProvider> {
    let name = format!("retention_{}", time.label());
    let metadata_dir = dir.join(format!("{name}_metadata"));
    std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(
        CayenneCatalog::new(format!("sqlite://{}/cayenne.db", metadata_dir.display()))
            .expect("catalog"),
    );
    catalog.init().await.expect("catalog initialized");

    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("t", time.data_type(), true),
    ]));
    let retention = TimeRetentionFilterBuilder::try_new_with_unix_scale(
        "t",
        PERIOD_SECONDS,
        &schema,
        time.unix_scale(),
    )
    .expect("retention filter");
    let table = Arc::new(
        CayenneTableProviderBuilder::new(Arc::clone(&catalog), Arc::new(RuntimeEnv::default()))
            .with_time_retention_filter_builder(retention)
            .create(CreateTableOptions {
                table_name: name.clone(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: dir.join(format!("{name}_data")).display().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    inline_max_buffer_bytes: 0,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("table"),
    );

    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("a clock after 1970")
            .as_secs(),
    )
    .expect("seconds that fit");
    let seconds: Vec<i64> = (0..ROWS)
        .map(|id| {
            if id % 2 == 0 {
                now - 30 * 86_400
            } else {
                now + 86_400
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
            time.column(&seconds),
        ],
    )
    .expect("rows");
    let ctx = SessionContext::new();
    let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        schema,
        None,
    )
    .expect("rows to insert");
    let insert = table
        .insert_into(&ctx.state(), input, datafusion_expr::dml::InsertOp::Append)
        .await
        .expect("insert planned");
    datafusion_physical_plan::collect(insert, ctx.task_ctx())
        .await
        .expect("rows inserted");
    table
}

async fn rows_of(ctx: &SessionContext, sql: &str) -> usize {
    ctx.sql(sql)
        .await
        .expect("query planned")
        .collect()
        .await
        .expect("query run")
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

fn bench_retention_scan_filter(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let dir = tempfile::tempdir().expect("temp dir");

    let mut group = c.benchmark_group("retention_scan_filter");
    for time in Time::ALL {
        let table = rt.block_on(table_of(time, dir.path()));
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("table registered");
        // The period shows the half of the rows that are ahead.
        let shown = rt.block_on(rows_of(&ctx, "SELECT id FROM t"));
        assert_eq!(
            shown,
            usize::try_from(ROWS / 2).expect("rows"),
            "{}",
            time.label()
        );

        group.bench_function(BenchmarkId::new("plan", time.label()), |bencher| {
            bencher.to_async(&rt).iter(|| async {
                black_box(
                    table
                        .scan(&ctx.state(), None, &[], None)
                        .await
                        .expect("scan planned"),
                )
            });
        });
        group.bench_function(BenchmarkId::new("point", time.label()), |bencher| {
            bencher.to_async(&rt).iter(|| async {
                black_box(rows_of(&ctx, "SELECT id FROM t WHERE id = 4243").await)
            });
        });
        group.bench_function(BenchmarkId::new("count", time.label()), |bencher| {
            bencher
                .to_async(&rt)
                .iter(|| async { black_box(rows_of(&ctx, "SELECT count(*) FROM t").await) });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_retention_scan_filter);
criterion_main!(benches);
