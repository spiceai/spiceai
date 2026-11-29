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

//! Cayenne file-mode regression for an ungrouped `count` over a `NOT IN` whose
//! subquery yields a NULL (backport of #15727).
//!
//! Eager aggregation pushes a partial `COUNT` below the null-aware `LeftAnti`
//! join and merges it with `SUM`. `SUM` over zero rows is `NULL`, so `count(*)`
//! failed its non-nullable schema check and `count(id)` returned `NULL`. Cayenne
//! scans report distinct-count statistics, which is what lets the rule's cost
//! gate fire. Expected answer: 0.

#![cfg(not(target_os = "windows"))]

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::ensure;
use app::AppBuilder;
use arrow::array::{Array as _, Int32Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::pretty::pretty_format_batches;
use datafusion::parquet::arrow::ArrowWriter;
use futures::TryStreamExt;
use runtime::Runtime;
use spicepod::component::caching::SQLResultsCacheConfig;
use spicepod::{
    acceleration::{Acceleration, Mode, RefreshMode},
    component::dataset::Dataset,
    param::Params,
};

use crate::configure_test_datafusion;
use crate::utils::{runtime_ready_check, test_request_context};

const ROW_COUNT: i64 = 3000;

async fn execute_sql(rt: &Arc<Runtime>, sql: &str) -> Result<Vec<RecordBatch>, anyhow::Error> {
    rt.datafusion()
        .query_builder(sql)
        .build()
        .run()
        .await
        .map_err(|e| anyhow::anyhow!("Query failed: {e}"))?
        .data
        .try_collect()
        .await
        .map_err(|e| anyhow::anyhow!("Failed to collect results: {e}"))
}

fn write_source_parquet(path: &std::path::Path) -> Result<(), anyhow::Error> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("qty", DataType::Int32, true),
    ]));
    let ids: Vec<i64> = (0..ROW_COUNT).collect();
    let qty: Vec<Option<i32>> = (0..ROW_COUNT)
        .map(|id| {
            if id % 11 == 0 {
                None
            } else {
                Some(i32::try_from(id % 50).expect("qty fits i32"))
            }
        })
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int32Array::from(qty)),
        ],
    )?;
    let file = std::fs::File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

async fn count_n(rt: &Arc<Runtime>, sql: &str) -> Result<i64, anyhow::Error> {
    let batches = execute_sql(rt, sql).await?;
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .ok_or_else(|| anyhow::anyhow!("{sql} returned no rows"))?;
    ensure!(
        batch.num_columns() == 1,
        "{sql} returned {} columns",
        batch.num_columns()
    );
    let column = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow::anyhow!("{sql} column is not Int64"))?;
    ensure!(!column.is_null(0), "{sql} returned NULL instead of 0");
    Ok(column.value(0))
}

/// `count(*)` and `count(id)` over a Cayenne file acceleration stay 0 when the
/// `NOT IN` subquery holds a NULL, and the plan is the eager-aggregation rewrite
/// (`AggregateExec aggr=[__eager_p0_0]` under a null-aware `LeftAnti` join).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cayenne_count_over_not_in_with_a_null_is_zero() -> Result<(), anyhow::Error> {
    let _tracing = crate::init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let temp_dir = tempfile::tempdir()?;
            let parquet = temp_dir.path().join("t.parquet");
            write_source_parquet(&parquet)?;

            configure_test_datafusion();

            let mut dataset = Dataset::new(format!("file://{}", parquet.display()), "t_cay");
            dataset.params = Some(Params::from_string_map(HashMap::from([(
                "file_format".to_string(),
                "parquet".to_string(),
            )])));
            dataset.acceleration = Some(Acceleration {
                enabled: true,
                engine: Some("cayenne".to_string()),
                mode: Mode::File,
                refresh_mode: Some(RefreshMode::Full),
                params: Some(Params::from_string_map(HashMap::from([
                    (
                        "cayenne_file_path".to_string(),
                        temp_dir.path().join("cayenne").display().to_string(),
                    ),
                    (
                        "cayenne_metadata_dir".to_string(),
                        temp_dir.path().join("metadata").display().to_string(),
                    ),
                ]))),
                ..Acceleration::default()
            });

            let app = AppBuilder::new("cayenne_eager_agg_not_in")
                .with_dataset(dataset)
                .with_sql_cache(SQLResultsCacheConfig {
                    enabled: false,
                    ..Default::default()
                })
                .build();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::anyhow!("Timeout waiting for components to load"));
                }
                () = Arc::clone(&rt).load_components() => {}
            }
            runtime_ready_check(&rt).await;

            let loaded = count_n(&rt, "SELECT count(*) AS n FROM t_cay").await?;
            ensure!(
                loaded == ROW_COUNT,
                "expected {ROW_COUNT} loaded rows, got {loaded}"
            );

            let explain = execute_sql(
                &rt,
                "EXPLAIN SELECT count(*) AS n FROM t_cay WHERE qty NOT IN (SELECT CAST(NULL AS INT))",
            )
            .await?;
            let plan = pretty_format_batches(&explain)?.to_string();
            ensure!(
                plan.contains("__eager_p0_0"),
                "eager aggregation must push a partial COUNT below the anti join, or this test \
                 no longer exercises the rewrite: {plan}"
            );
            ensure!(
                plan.contains("HashJoinExec")
                    && plan.contains("LeftAnti")
                    && plan.contains("null_aware"),
                "the count has to run over a null-aware LeftAnti join: {plan}"
            );

            for sql in [
                "SELECT count(*) AS n FROM t_cay WHERE qty NOT IN (SELECT CAST(NULL AS INT))",
                "SELECT count(id) AS n FROM t_cay WHERE qty NOT IN (SELECT CAST(NULL AS INT))",
                "SELECT count(*) AS n FROM t_cay WHERE qty NOT IN (SELECT qty FROM t_cay WHERE id <= 20)",
                "SELECT count(id) AS n FROM t_cay WHERE qty NOT IN (SELECT qty FROM t_cay WHERE id <= 20)",
            ] {
                let n = count_n(&rt, sql).await?;
                ensure!(n == 0, "{sql} returned {n}, expected 0. Plan: {plan}");
            }

            Ok(())
        })
        .await
}
