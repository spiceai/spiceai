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

//! Per-scan cost of a scan that projects, on a table that keeps its rows in
//! memory.
//!
//! A scan of such a table picks the columns it asks for from each batch the
//! table holds. The table can hold batches written before a column was
//! added, so the scan first checks that a batch has each asked column at its
//! place. This bench measures a scan of a table whose schema never changed,
//! where that check is all the scan adds.
//!
//! The table holds `ROWS` rows of an id and `COLUMNS` values in batches of
//! `BATCH_ROWS` rows.
//!
//! Lanes:
//!
//! - `point/two_columns`: `SELECT id, c3 FROM t WHERE id = k`.
//! - `point/every_column`: `SELECT * FROM t WHERE id = k`.
//! - `full/one_column`: `SELECT sum(c3) FROM t`.
//! - `full/every_column`: `SELECT * FROM t`.
//! - `count`: `SELECT count(*) FROM t`.
//!
//! The bench uses the public API alone, so one source file measures two
//! commits: `cargo bench -p cayenne --bench mem_tier_projected_scan`.

#![expect(
    clippy::expect_used,
    reason = "a bench stops at the first failure of its setup"
)]

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneCatalog, CayenneTableProvider, MetadataCatalog};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion::datasource::TableProvider;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::SessionContext;

const ROWS: i64 = 1_000_000;
const BATCH_ROWS: i64 = 8_192;
const COLUMNS: usize = 8;

fn schema() -> SchemaRef {
    let mut fields = vec![Field::new("id", DataType::Int64, false)];
    fields
        .extend((0..COLUMNS).map(|column| Field::new(format!("c{column}"), DataType::Int64, true)));
    Arc::new(Schema::new(fields))
}

fn batch(schema: &SchemaRef, start: i64, rows: i64) -> RecordBatch {
    let mut columns: Vec<ArrayRef> =
        vec![Arc::new(Int64Array::from_iter_values(start..start + rows))];
    for column in 0..COLUMNS {
        let offset = i64::try_from(column).expect("a column count that fits");
        columns.push(Arc::new(Int64Array::from_iter_values(
            (start..start + rows).map(|id| id.wrapping_mul(31).wrapping_add(offset)),
        )));
    }
    RecordBatch::try_new(Arc::clone(schema), columns).expect("rows")
}

async fn table_in_memory(dir: &std::path::Path) -> Arc<CayenneTableProvider> {
    let metadata_dir = dir.join("metadata");
    std::fs::create_dir_all(&metadata_dir).expect("metadata dir");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(
        CayenneCatalog::new(format!("sqlite://{}/cayenne.db", metadata_dir.display()))
            .expect("catalog"),
    );
    catalog.init().await.expect("catalog initialized");
    let schema = schema();
    let table = Arc::new(
        CayenneTableProvider::create_table(
            catalog,
            CreateTableOptions {
                table_name: "t".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: dir.join("data").display().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    memory_mode: true,
                    cdc_mem_tier_shards: 1,
                    cdc_mem_tier_max_bytes: 1 << 30,
                    ..VortexConfig::default()
                },
            },
            Arc::new(RuntimeEnv::default()),
        )
        .await
        .expect("table"),
    );

    let ctx = SessionContext::new();
    let mut start = 0;
    while start < ROWS {
        let rows = BATCH_ROWS.min(ROWS - start);
        let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[vec![batch(&schema, start, rows)]],
            Arc::clone(&schema),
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
        start += rows;
    }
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

fn bench_mem_tier_projected_scan(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let dir = tempfile::tempdir().expect("temp dir");
    let table = rt.block_on(table_in_memory(dir.path()));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("table registered");
    let every_row = usize::try_from(ROWS).expect("rows");
    assert_eq!(rt.block_on(rows_of(&ctx, "SELECT id FROM t")), every_row);

    let mut group = c.benchmark_group("mem_tier_projected_scan");
    for (lane, sql, rows) in [
        (
            BenchmarkId::new("point", "two_columns"),
            "SELECT id, c3 FROM t WHERE id = 424243",
            1,
        ),
        (
            BenchmarkId::new("point", "every_column"),
            "SELECT * FROM t WHERE id = 424243",
            1,
        ),
        (
            BenchmarkId::new("full", "one_column"),
            "SELECT sum(c3) FROM t",
            1,
        ),
        (
            BenchmarkId::new("full", "every_column"),
            "SELECT * FROM t",
            every_row,
        ),
        (
            BenchmarkId::from_parameter("count"),
            "SELECT count(*) FROM t",
            1,
        ),
    ] {
        assert_eq!(rt.block_on(rows_of(&ctx, sql)), rows, "{sql}");
        group.bench_function(lane, |bencher| {
            bencher
                .to_async(&rt)
                .iter(|| async { black_box(rows_of(&ctx, sql).await) });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_mem_tier_projected_scan);
criterion_main!(benches);
