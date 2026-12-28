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

//! Guards for upstream `DataFusion` wrong-results fixes that the `spiceai-54` fork
//! carries as backports (see `docs/dev/fork_patches.md`). Each test runs the
//! fix's upstream regression query in a session built from the configuration
//! every Spice session starts from, and fails if the backport is lost when the
//! fork is re-cut.

use std::path::Path;

use arrow::array::RecordBatch;
use arrow::util::display::array_value_to_string;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};

use crate::session_config::get_df_default_config;

/// A session built from the configuration every Spice session starts from.
fn spice_session(configure: impl FnOnce(&mut SessionConfig)) -> SessionContext {
    let mut config = get_df_default_config();
    configure(&mut config);
    SessionContext::new_with_config(config)
}

async fn run_statements(ctx: &SessionContext, statements: &[&str]) {
    for statement in statements {
        ctx.sql(statement)
            .await
            .expect("setup statement plans")
            .collect()
            .await
            .expect("setup statement runs");
    }
}

/// The rows `sql` returns, in order, rendered as `a,b,…` with NULL spelled out,
/// or the error it fails with.
async fn answer(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
    let batches = ctx
        .sql(sql)
        .await
        .map_err(|error| error.to_string())?
        .collect()
        .await
        .map_err(|error| error.to_string())?;
    render(&batches)
}

/// The rows of `batches`, rendered as in [`answer`].
fn render(batches: &[RecordBatch]) -> Result<Vec<String>, String> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut rendered = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                rendered.push(if column.is_null(row) {
                    "NULL".to_string()
                } else {
                    array_value_to_string(column, row).map_err(|error| error.to_string())?
                });
            }
            rows.push(rendered.join(","));
        }
    }
    Ok(rows)
}

/// [`answer`], sorted, for a query whose row order SQL does not fix.
async fn sorted_answer(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
    let mut rows = answer(ctx, sql).await?;
    rows.sort_unstable();
    Ok(rows)
}

fn sorted(rows: &[&str]) -> Vec<String> {
    let mut rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
    rows.sort_unstable();
    rows
}

fn owned(rows: &[&str]) -> Vec<String> {
    rows.iter().map(ToString::to_string).collect()
}

/// apache/datafusion#22810. `NOT IN (subquery)` is a null-aware anti join, and
/// `SortMergeJoinExec` has no null-aware mode; with `prefer_hash_join` off the
/// planner picked it anyway, and the NULL in the subquery stopped excluding rows.
#[tokio::test(flavor = "multi_thread")]
async fn not_in_stays_a_hash_join_when_sort_merge_joins_are_preferred() {
    let ctx = spice_session(|config| {
        config.options_mut().optimizer.prefer_hash_join = false;
        config.options_mut().execution.target_partitions = 4;
    });
    run_statements(
        &ctx,
        &[
            "CREATE TABLE nia_left(x INT) AS VALUES (1), (2), (3), (4)",
            "CREATE TABLE nia_right(y INT) AS VALUES (2), (NULL)",
        ],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT x FROM nia_left WHERE x NOT IN (SELECT y FROM nia_right) ORDER BY x"
        )
        .await,
        Ok(Vec::new()),
        "a NULL among the subquery's values leaves no row selected"
    );
}

/// apache/datafusion#23684. The `TopK` aggregation over `max(y)` dropped the
/// groups whose maximum is NULL.
#[tokio::test(flavor = "multi_thread")]
async fn topk_aggregation_keeps_groups_whose_max_is_null() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE topk_mixed(s VARCHAR, y BIGINT) AS VALUES ('n1', CAST(NULL AS BIGINT)), ('n2', CAST(NULL AS BIGINT)), ('v1', 10), ('v2', 20), ('v3', 30)"],
    )
    .await;
    let top = |order: &str| {
        format!(
            "SELECT max_y FROM (SELECT s, max(y) AS max_y FROM topk_mixed GROUP BY s) ORDER BY max_y {order} LIMIT 4"
        )
    };
    assert_eq!(
        answer(&ctx, &top("DESC NULLS LAST")).await,
        Ok(owned(&["30", "20", "10", "NULL"]))
    );
    assert_eq!(
        answer(&ctx, &top("DESC NULLS FIRST")).await,
        Ok(owned(&["NULL", "NULL", "30", "20"]))
    );
}

/// apache/datafusion#24247. The simplifier folded `log(a, 1)`, `log(a, a)`,
/// `power(a, 0)` and their kin to constants, which is wrong where `a` is NULL.
#[tokio::test(flavor = "multi_thread")]
async fn log_and_power_simplification_keeps_null() {
    let ctx = spice_session(|_| {});
    assert_eq!(
        answer(
            &ctx,
            "SELECT log(a, 1) IS NULL, log(a, a) IS NULL, log(a, power(a, b)) IS NULL, power(a, 0) IS NULL, power(a, log(a, b)) IS NULL FROM (VALUES (CAST(NULL AS DOUBLE), CAST(2.0 AS DOUBLE))) AS t(a, b)"
        )
        .await,
        Ok(owned(&["true,true,true,true,true"]))
    );
}

/// apache/datafusion#24248. The simplifier folded `(a XOR b) XOR a` to `b` and
/// `a XOR a` to `0`, which is wrong where `a` is NULL.
#[tokio::test(flavor = "multi_thread")]
async fn xor_simplification_keeps_null() {
    let ctx = spice_session(|_| {});
    assert_eq!(
        sorted_answer(
            &ctx,
            "SELECT (a # b) # a AS l, a # (b # a) AS r, a # a AS s FROM (VALUES (CAST(NULL AS INT), 7), (3, 7)) AS t(a, b)"
        )
        .await,
        Ok(sorted(&["7,7,0", "NULL,NULL,NULL"]))
    );
}

/// apache/datafusion#24380. The simplifier folded `col ~ '.*'` to `true`, which
/// is wrong where `col` is NULL.
#[tokio::test(flavor = "multi_thread")]
async fn regex_match_all_simplification_keeps_null() {
    let ctx = spice_session(|_| {});
    assert_eq!(
        answer(
            &ctx,
            "WITH vals(id, col) AS (VALUES (1, 'foo'), (2, ''), (3, CAST(NULL AS VARCHAR))) SELECT col, col ~ '.*' FROM vals ORDER BY id"
        )
        .await,
        Ok(owned(&["foo,true", ",true", "NULL,NULL"]))
    );
}

/// apache/datafusion#24686. Merging nested projections that each redefine `i`
/// substituted the wrong layer, so six `i + 1` layers added three.
#[tokio::test(flavor = "multi_thread")]
async fn nested_projections_keep_every_layer() {
    let ctx = spice_session(|_| {});
    run_statements(&ctx, &["CREATE TABLE np(i INT) AS VALUES (3), (4), (5)"]).await;
    assert_eq!(
        sorted_answer(
            &ctx,
            "SELECT i FROM (SELECT i + 1 AS i FROM (SELECT i + 1 AS i FROM (SELECT i + 1 AS i FROM (SELECT i + 1 AS i FROM (SELECT i + 1 AS i FROM (SELECT i + 1 AS i FROM np))))))"
        )
        .await,
        Ok(sorted(&["9", "10", "11"]))
    );
}

/// apache/datafusion#24958. A sort pushed below a `GlobalLimitExec` ignored its
/// `skip`, so `LIMIT 4 OFFSET 3` returned one row. A sort is pushed there only
/// when it refines the sort directly below the limit, as `b, a` refines `b`.
#[tokio::test(flavor = "multi_thread")]
async fn a_sort_over_limit_offset_keeps_every_row() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE t1(a INT, b INT) AS VALUES (1, 1), (2, 1), (3, 1), (4, 2), (5, 2), (6, 3), (7, 3), (8, 4)"],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT * FROM (SELECT a, b FROM t1 ORDER BY b LIMIT 4 OFFSET 3) ORDER BY b, a"
        )
        .await,
        Ok(owned(&["4,2", "5,2", "6,3", "7,3"]))
    );
}

/// apache/datafusion#24997. `COUNT` with `ORDER BY` counted only its first
/// argument, and grouped it panicked.
#[tokio::test(flavor = "multi_thread")]
async fn count_with_order_by_counts_every_argument() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE count_order_by_t(a INT, b INT, c INT) AS VALUES (1, NULL, 10), (2, 20, 10), (3, 30, 20), (NULL, 40, 20)"],
    )
    .await;
    assert_eq!(
        answer(&ctx, "SELECT COUNT(a, c ORDER BY b) FROM count_order_by_t").await,
        Ok(owned(&["3"]))
    );
    assert_eq!(
        sorted_answer(
            &ctx,
            "SELECT c, COUNT(a ORDER BY b) FROM count_order_by_t GROUP BY c"
        )
        .await,
        Ok(sorted(&["10,2", "20,1"]))
    );
}

/// apache/datafusion#25348. `3 NOT IN (subquery)` compares a constant, and its
/// plan ignored a NULL among the subquery's values.
#[tokio::test(flavor = "multi_thread")]
async fn constant_not_in_sees_the_subquerys_null() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE naconst_t1(id INT) AS VALUES (1), (2)",
            "CREATE TABLE naconst_t2(id INT) AS VALUES (1), (NULL)",
        ],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT id FROM naconst_t1 WHERE 3 NOT IN (SELECT id FROM naconst_t2) ORDER BY id"
        )
        .await,
        Ok(Vec::new())
    );
}

/// A correlated `NOT IN (subquery)` in a `WHERE` clause is planned as the
/// `NOT EXISTS` it equals there. The fork's null-aware hash join takes a single
/// key and checks the subquery's NULLs over every row, so with a correlation it
/// applied the NULL rules to the correlation key, missed that the correlation
/// excludes a NULL, or failed to plan. The expected rows are `SQLite`'s.
#[tokio::test(flavor = "multi_thread")]
async fn correlated_not_in_is_answered_as_not_exists() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE nacorr_t1(id INT, g INT) AS VALUES (1, 1), (2, 2), (3, NULL), (NULL, 1)",
            "CREATE TABLE nacorr_t2(id INT, g INT) AS VALUES (1, 1), (NULL, 2), (4, NULL), (2, 3)",
        ],
    )
    .await;
    let cases: [(&str, &[&str]); 4] = [
        (
            "SELECT id FROM nacorr_t1 WHERE 3 NOT IN \
             (SELECT nacorr_t2.id FROM nacorr_t2 WHERE nacorr_t2.g = nacorr_t1.g)",
            &["1", "3", "NULL"],
        ),
        (
            "SELECT id FROM nacorr_t1 WHERE nacorr_t1.id NOT IN \
             (SELECT nacorr_t2.id FROM nacorr_t2 WHERE nacorr_t2.g = nacorr_t1.g)",
            &["3"],
        ),
        (
            "SELECT id FROM nacorr_t1 WHERE 3 NOT IN \
             (SELECT nacorr_t2.id FROM nacorr_t2 WHERE nacorr_t2.g > nacorr_t1.g)",
            &["2", "3"],
        ),
        (
            "SELECT id FROM nacorr_t1 WHERE nacorr_t1.id NOT IN \
             (SELECT nacorr_t2.id FROM nacorr_t2 WHERE nacorr_t2.g > nacorr_t1.g)",
            &["3"],
        ),
    ];
    let mut answers = Vec::with_capacity(cases.len());
    for (sql, _) in cases {
        answers.push((sql, sorted_answer(&ctx, sql).await));
    }
    let expected: Vec<_> = cases
        .iter()
        .map(|(sql, rows)| (*sql, Ok(sorted(rows))))
        .collect();
    assert_eq!(answers, expected);
}

/// apache/datafusion#24516. A scalar subquery that returns no rows is NULL, but its
/// nullability came from its projected field, so `IS NULL` over one whose field is
/// non-nullable was folded to `false`.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_scalar_subquery_is_null() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE essq_t(id INT) AS VALUES (1), (2)",
            "CREATE TABLE essq_u(z INT NOT NULL)",
        ],
    )
    .await;
    assert_eq!(
        (
            answer(&ctx, "SELECT (SELECT 1 WHERE FALSE) IS NULL").await,
            sorted_answer(
                &ctx,
                "SELECT id FROM essq_t WHERE (SELECT z FROM essq_u) IS NULL"
            )
            .await,
        ),
        (Ok(owned(&["true"])), Ok(sorted(&["1", "2"])))
    );
}

/// apache/datafusion#23429, which #24516 is written against. `x IN (subquery)` is
/// NULL when `x` matches no row and the subquery holds a NULL, but its nullability
/// came from `x` alone, and the simplifier folds on it (`A = A` to `true`).
#[tokio::test(flavor = "multi_thread")]
async fn an_in_subquery_over_a_nullable_column_is_nullable() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE innl_s(c INT NOT NULL) AS VALUES (1), (2)",
            "CREATE TABLE innl_t(a INT) AS VALUES (2), (NULL)",
        ],
    )
    .await;
    let plan = ctx
        .sql("SELECT c IN (SELECT a FROM innl_t) AS in_t FROM innl_s")
        .await
        .expect("the query plans");
    assert!(
        plan.schema()
            .field_with_unqualified_name("in_t")
            .expect("the IN column")
            .is_nullable(),
        "an IN over a subquery that can hold a NULL is nullable"
    );
}

/// apache/datafusion#25227. Parquet column statistics were cast along with the
/// column, so `MAX(CAST(a AS INT))` over the strings `'1'`, `'100'`, `'2'` was
/// answered from the string maximum `'2'`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cast_aggregate_is_not_answered_from_uncast_statistics() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("cast_strings.parquet");
    let ctx = spice_session(|_| {});
    write_parquet(
        &ctx,
        "SELECT * FROM (VALUES ('1'), ('100'), ('2')) AS t(a)",
        &path,
    )
    .await;
    run_statements(
        &ctx,
        &[&format!(
            "CREATE EXTERNAL TABLE cast_stats_strings STORED AS PARQUET LOCATION '{}'",
            path.display()
        )],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT MIN(CAST(a AS INT)), MAX(CAST(a AS INT)) FROM cast_stats_strings"
        )
        .await,
        Ok(owned(&["1,100"]))
    );
}

async fn write_parquet(ctx: &SessionContext, select: &str, path: &Path) {
    run_statements(
        ctx,
        &[&format!(
            "COPY ({select}) TO '{}' STORED AS PARQUET",
            path.display()
        )],
    )
    .await;
}

/// spiceai/datafusion#252. `FilterPushdown` gives a hash join its dynamic filter
/// after `JoinSelection` has chosen the build side, and `HashJoinExec::swap_inputs`
/// rejects a join that has one. A plan that is optimized twice (a table provider
/// that returns an optimized sub-plan from `scan`, as `vector_search` does) runs
/// `JoinSelection` again on such a join, so the join must keep its order.
#[test]
fn join_selection_keeps_the_order_of_a_join_with_a_dynamic_filter() {
    use arrow::array::{Int32Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::config::ConfigOptions;
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::join_selection::JoinSelection;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use std::sync::Arc;

    let source = |name: &str, rows: i32| -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from_iter_values(0..rows))],
        )
        .expect("batch matches its schema");
        MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)
            .expect("memory source builds")
    };
    // The build (left) side is bigger, so statistics alone would swap the inputs.
    let (big, small) = (source("big_col", 10_000), source("small_col", 10));
    let probe_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("small_col", 0));
    let join = |dynamic_filter: Option<Arc<DynamicFilterPhysicalExpr>>| {
        let join = HashJoinExec::try_new(
            Arc::clone(&big),
            Arc::clone(&small),
            vec![(Arc::new(Column::new("big_col", 0)), Arc::clone(&probe_key))],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .expect("join builds");
        let join = match dynamic_filter {
            Some(filter) => join
                .with_dynamic_filter_expr(filter)
                .expect("filter matches the probe side"),
            None => join,
        };
        Arc::new(join) as Arc<dyn ExecutionPlan>
    };
    let select = |plan| {
        JoinSelection::new()
            .optimize(plan, &ConfigOptions::new())
            .expect("join selection succeeds")
    };

    // Without a dynamic filter the bigger build side is swapped behind a projection.
    assert!(
        select(join(None)).downcast_ref::<HashJoinExec>().is_none(),
        "the join should swap when it has no dynamic filter"
    );

    let filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&probe_key)],
        lit(true),
    ));
    let kept = select(join(Some(filter)));
    let kept = kept
        .downcast_ref::<HashJoinExec>()
        .expect("a join with a dynamic filter keeps its inputs");
    assert_eq!(kept.left().schema().field(0).name(), "big_col");
    assert_eq!(kept.dynamic_expressions_produced().len(), 1);
}

/// spiceai/datafusion#287. With more than one `COUNT(DISTINCT …)` the plan keeps
/// the generic `ScalarValue` set per aggregate instead of rewriting a single
/// distinct into a `GROUP BY`. A list or struct value read from a batch is a
/// one-row slice that shares the batch's buffers, so each stored distinct value
/// must be a compacted copy: kept as a slice, each one is charged the whole
/// batch, and 50,000 three-element lists asked for tens of GB and failed with
/// `ResourcesExhausted`.
///
/// Spilling is disabled and the pool is 256 MiB, which the real distinct state
/// (a few MB per aggregate) fits many times over. Four partitions run the
/// partial and final aggregates, so the merged state's values are checked too.
#[tokio::test(flavor = "multi_thread")]
async fn several_count_distinct_over_nested_values_charge_each_value_once() {
    use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    const POOL_BYTES: usize = 256 * 1024 * 1024;

    let mut config = get_df_default_config();
    config.options_mut().execution.target_partitions = 4;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(POOL_BYTES, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()
        .expect("runtime builds");
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    run_statements(
        &ctx,
        &["CREATE TABLE distinct_nested AS SELECT value AS id, \
           [value, value + 1, value % 7] AS l, \
           named_struct('a', value, 'b', value % 7) AS s, \
           CAST(value % 5 AS INT) AS grp \
           FROM generate_series(0, 49999)"],
    )
    .await;

    for (sql, expected) in [
        (
            "SELECT count(DISTINCT l), count(DISTINCT grp) FROM distinct_nested",
            vec!["50000,5".to_string()],
        ),
        (
            "SELECT count(DISTINCT s), count(DISTINCT grp) FROM distinct_nested",
            vec!["50000,5".to_string()],
        ),
        (
            "SELECT grp, count(DISTINCT l), count(DISTINCT s) FROM distinct_nested \
             GROUP BY grp ORDER BY grp",
            (0..5).map(|grp| format!("{grp},10000,10000")).collect(),
        ),
    ] {
        assert_eq!(
            answer(&ctx, sql).await,
            Ok(expected),
            "{sql} must fit in a {POOL_BYTES}-byte pool"
        );
    }
}

/// spiceai/datafusion#279 and #280. A join with a high fan-out yields many output
/// batches per input batch without polling an input, so unless each output batch
/// spends the cooperative budget, the task running it never yields: a cancelled
/// or timed-out query cannot stop it, and on a single-threaded runtime nothing
/// else runs. Each query here runs on a single-threaded runtime and must give its
/// 100 ms read timeout a chance to fire. A sort-merge join sorts its inputs
/// first, and that read yields, so its inputs are finite and share one key.
#[test]
fn every_join_yields_to_the_scheduler() {
    let mut never_yielded = Vec::new();
    for (operator, prefer_hash_join, sql) in [
        (
            "HashJoinExec",
            true,
            "SELECT max(a.value + b.value) FROM range(1, 10000) b JOIN range(1, 1000000000000) a ON a.value % 2 = b.value % 2",
        ),
        (
            "SortMergeJoinExec",
            false,
            "SELECT max(a.value + b.value) FROM range(1, 20000) b JOIN range(1, 20000) a ON a.value / 1000000 = b.value / 1000000",
        ),
        (
            "NestedLoopJoinExec",
            true,
            "SELECT max(a.value + b.value) FROM range(1, 10000) b JOIN range(1, 1000000000000) a ON a.value + b.value > 1",
        ),
        (
            "CrossJoinExec",
            true,
            "SELECT max(a.value + b.value) FROM range(1, 10000) b CROSS JOIN range(1, 1000000000000) a",
        ),
    ] {
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("runtime builds");
            let result = runtime.block_on(async {
                let ctx = spice_session(|config| {
                    config.options_mut().optimizer.prefer_hash_join = prefer_hash_join;
                    // One partition keeps repartition exchanges, which yield on their own, out
                    // of the plan. A sort-merge join is planned only over several partitions.
                    if prefer_hash_join {
                        config.options_mut().execution.target_partitions = 1;
                    }
                });
                let plan = ctx
                    .sql(sql)
                    .await
                    .expect("query plans")
                    .create_physical_plan()
                    .await
                    .expect("physical plan");
                let shown = datafusion::physical_plan::displayable(plan.as_ref())
                    .indent(false)
                    .to_string();
                assert!(
                    shown.contains(operator),
                    "{sql} is not planned with {operator}:\n{shown}"
                );
                let mut stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())
                    .expect("query executes");
                tokio::time::timeout(
                    std::time::Duration::from_millis(100),
                    futures::StreamExt::next(&mut stream),
                )
                .await
                .is_err()
            });
            let _ = done.send(result);
        });
        if finished.recv_timeout(std::time::Duration::from_secs(30)) != Ok(true) {
            never_yielded.push(operator);
        }
    }
    assert!(
        never_yielded.is_empty(),
        "{never_yielded:?} never yielded, so their queries' read timeouts could not fire"
    );
}

/// The SQL planner refuses a data type nested more than 64 array or struct
/// levels deep, and still plans one at the limit.
#[tokio::test(flavor = "multi_thread")]
async fn a_cast_to_a_type_nested_past_the_limit_is_refused() {
    let ctx = spice_session(|_| {});
    assert_eq!(
        answer(
            &ctx,
            &format!("SELECT CAST(NULL AS INT{}) IS NULL", "[]".repeat(64))
        )
        .await,
        Ok(owned(&["true"]))
    );
    let error = answer(
        &ctx,
        &format!("SELECT CAST(NULL AS INT{}) IS NULL", "[]".repeat(65)),
    )
    .await
    .expect_err("65 levels exceed the limit");
    assert!(
        error.contains("SQL data type nesting depth exceeds the maximum of 64"),
        "{error}"
    );
}

/// Array and struct levels count toward the same limit: a type alternating
/// `ARRAY<…>` and `STRUCT<…>` plans at 64 levels and is refused at 65.
#[tokio::test(flavor = "multi_thread")]
async fn a_cast_to_a_mixed_array_and_struct_type_past_the_limit_is_refused() {
    // PostgreSQL, the dialect Spice sessions default to, has no `STRUCT<…>` type syntax.
    let ctx = spice_session(|config| {
        config.options_mut().sql_parser.dialect = datafusion::common::config::Dialect::Generic;
    });
    let nested = |levels: usize| {
        (0..levels).fold("INT".to_string(), |inner, level| {
            if level % 2 == 0 {
                format!("ARRAY<{inner}>")
            } else {
                format!("STRUCT<a {inner}>")
            }
        })
    };
    assert_eq!(
        answer(
            &ctx,
            &format!("SELECT CAST(NULL AS {}) IS NULL", nested(64))
        )
        .await,
        Ok(owned(&["true"]))
    );
    let error = answer(
        &ctx,
        &format!("SELECT CAST(NULL AS {}) IS NULL", nested(65)),
    )
    .await
    .expect_err("65 levels exceed the limit");
    assert!(
        error.contains("SQL data type nesting depth exceeds the maximum of 64"),
        "{error}"
    );
}

/// apache/datafusion#23188, carried by spiceai/datafusion#306. `SIMILAR TO` was
/// planned as an unanchored POSIX regex match, so `%` and `_` were literal and a
/// pattern matched anywhere in the string: `'abc' SIMILAR TO 'a%'` was false and
/// `'abc' SIMILAR TO 'b'` was true. It is a SQL pattern again: `%` is any string,
/// `_` is one character, `.` is a literal, and the whole string must match. The
/// answer is the same from a literal, an in-memory table and a Parquet table.
#[tokio::test(flavor = "multi_thread")]
async fn similar_to_matches_the_whole_string_with_sql_wildcards() {
    let ctx = spice_session(|_| {});
    assert_eq!(
        answer(
            &ctx,
            "SELECT 'abc' SIMILAR TO 'a%', 'x' SIMILAR TO '_', 'abc' SIMILAR TO 'b', \
             'abc' NOT SIMILAR TO 'b', 'a.' SIMILAR TO 'a.', 'ab' SIMILAR TO 'a.'"
        )
        .await,
        Ok(owned(&["true,true,false,true,true,false"])),
        "SIMILAR TO is anchored, with `%` and `_` as wildcards and `.` as a literal"
    );

    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("similar_to_segments.parquet");
    write_parquet(
        &ctx,
        "SELECT * FROM (VALUES ('AUTOMOBILE'), ('BUILDING'), ('FURNITURE'), ('MACHINERY'), \
         ('HOUSEHOLD'), (NULL)) AS t(s)",
        &path,
    )
    .await;
    run_statements(
        &ctx,
        &[
            "CREATE TABLE similar_to_memory(s VARCHAR) AS VALUES ('AUTOMOBILE'), ('BUILDING'), \
             ('FURNITURE'), ('MACHINERY'), ('HOUSEHOLD'), (NULL)",
            &format!(
                "CREATE EXTERNAL TABLE similar_to_parquet STORED AS PARQUET LOCATION '{}'",
                path.display()
            ),
        ],
    )
    .await;
    for table in ["similar_to_memory", "similar_to_parquet"] {
        for (predicate, expected) in [
            (
                "s SIMILAR TO '(AUTO|BUILD)%'",
                &["AUTOMOBILE", "BUILDING"][..],
            ),
            (
                "s NOT SIMILAR TO '(AUTO|BUILD)%'",
                &["FURNITURE", "HOUSEHOLD", "MACHINERY"][..],
            ),
            ("s SIMILAR TO 'MACHIN'", &[][..]),
            ("s SIMILAR TO '%URE'", &["FURNITURE"][..]),
            ("s SIMILAR TO 'HOUSEHOL_'", &["HOUSEHOLD"][..]),
        ] {
            assert_eq!(
                sorted_answer(&ctx, &format!("SELECT s FROM {table} WHERE {predicate}")).await,
                Ok(sorted(expected)),
                "{table} WHERE {predicate}"
            );
        }
    }

    // `ESCAPE` is refused rather than answered as if it were not there.
    let error = answer(&ctx, "SELECT 'a%b' SIMILAR TO 'a!%b' ESCAPE '!'")
        .await
        .expect_err("SIMILAR TO ... ESCAPE must fail, not return a wrong answer");
    assert!(
        error.contains("SIMILAR TO does not support escape_char"),
        "{error}"
    );
}

/// Runs upstream's reproducer for apache/datafusion#24891 once: a grouped
/// `COUNT(DISTINCT …)` whose hash `RepartitionExec` has two inputs and a memory
/// pool small enough that both spill to the same output partition. Returns the
/// rows it answers and the spills its `RepartitionExec`s made.
async fn grouped_count_distinct_through_a_spilling_repartition()
-> datafusion::error::Result<(usize, usize)> {
    use std::sync::Arc;

    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::physical_plan::{collect, repartition::RepartitionExec};

    let runtime = RuntimeEnvBuilder::new()
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory),
        )
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024)))
        .build_arc()?;
    // Two inputs give each spill pool two concurrent writers; small batches
    // reach the spill path many times while no spill file grows large enough
    // to rotate.
    let config = get_df_default_config()
        .with_target_partitions(2)
        .with_batch_size(64);
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features()
            .build(),
    );
    for statement in [
        "CREATE TABLE trace_events AS SELECT v % 13 AS g, \
         CASE WHEN v % 29 = 0 THEN NULL ELSE md5(CAST(v % 337 AS VARCHAR)) END AS trace_id \
         FROM generate_series(1, 40000) AS t(v)",
        "CREATE VIEW tv AS SELECT g, arrow_cast(trace_id, 'Utf8View') AS trace_id FROM trace_events",
    ] {
        ctx.sql(statement).await?.collect().await?;
    }
    let plan = ctx
        .sql("SELECT g, count(DISTINCT trace_id) AS n FROM tv GROUP BY g")
        .await?
        .create_physical_plan()
        .await?;
    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    let mut spills = 0;
    plan.transform_down(|node| {
        if node.is::<RepartitionExec>() {
            spills += node
                .metrics()
                .and_then(|metrics| metrics.spill_count())
                .unwrap_or(0);
        }
        Ok(Transformed::no(node))
    })?;
    Ok((
        batches
            .iter()
            .map(arrow::array::RecordBatch::num_rows)
            .sum(),
        spills,
    ))
}

/// spiceai/datafusion#335 (on 2.4, spiceai/datafusion#336), a backport of
/// apache/datafusion#26434. Pushing a
/// `SortPreservingMergeExec`'s fetch into an ordered Parquet scan cleared the
/// scan's `preserve_order`, which let limit pruning skip a row group that only
/// partly matches the filter. Here that row group holds the smallest matching
/// ids, so the query returned `4, 5, 6`. Spice reads Parquet with
/// `pushdown_filters` on, which limit pruning needs.
#[tokio::test(flavor = "multi_thread")]
async fn an_ordered_parquet_scan_does_not_prune_row_groups_by_its_limit() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 2;
    });
    // Row group 0 of `a.parquet` (ids 1 to 3) partly matches `passes = 1`, since
    // id 1 does not; row group 1 (ids 4 to 6) fully matches.
    run_statements(
        &ctx,
        &[
            &format!(
                "COPY (SELECT value AS id, CASE WHEN value = 1 THEN 0 ELSE 1 END AS passes \
                 FROM generate_series(1, 6)) TO '{}' STORED AS PARQUET \
                 OPTIONS ('format.max_row_group_size' '3')",
                dir.path().join("a.parquet").display()
            ),
            &format!(
                "COPY (SELECT value AS id, 1 AS passes FROM generate_series(101, 103)) \
                 TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' '3')",
                dir.path().join("b.parquet").display()
            ),
            &format!(
                "CREATE EXTERNAL TABLE ordered_prune STORED AS PARQUET LOCATION '{}/' \
                 WITH ORDER (id ASC)",
                dir.path().display()
            ),
        ],
    )
    .await;
    let sql = "SELECT id FROM ordered_prune WHERE passes = 1 ORDER BY id LIMIT 3";

    // The plan the bug needs: the merge's fetch pushed into an ordered scan.
    let plan = answer(&ctx, &format!("EXPLAIN {sql}"))
        .await
        .expect("the query plans")
        .join("\n");
    assert!(
        plan.contains("SortPreservingMergeExec")
            && plan.contains("limit=3")
            && plan.contains("output_ordering=[id@0 ASC NULLS LAST]"),
        "the merge's fetch is pushed into a scan that advertises `id ASC`:\n{plan}"
    );
    assert_eq!(
        answer(&ctx, sql).await,
        Ok(owned(&["2", "3", "4"])),
        "the three smallest ids with `passes = 1`, in order"
    );
}

/// spiceai/datafusion#283. A grouped `TopK` aggregation sizes its hash table and
/// heap to the groups it sees, not to its `LIMIT`, so a `LIMIT` far above the
/// row count still answers. Unpatched, a `LIMIT` this large fails at once on a
/// capacity overflow, before anything is allocated.
#[tokio::test(flavor = "multi_thread")]
async fn topk_aggregation_with_a_limit_far_above_its_groups_answers() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE topk_large_limit(s VARCHAR, y BIGINT) AS VALUES ('a', 1), ('b', 3), ('b', 4), ('c', 2)"],
    )
    .await;
    let limit = i64::MAX;
    for (sql, expected) in [
        (
            format!("SELECT DISTINCT s FROM topk_large_limit ORDER BY s DESC LIMIT {limit}"),
            owned(&["c", "b", "a"]),
        ),
        (
            format!(
                "SELECT s, max(y) FROM topk_large_limit GROUP BY s ORDER BY max(y) DESC NULLS LAST LIMIT {limit}"
            ),
            owned(&["b,4", "c,2", "a,1"]),
        ),
    ] {
        let plan = answer(&ctx, &format!("EXPLAIN {sql}"))
            .await
            .expect("plan")
            .join("\n");
        assert!(
            plan.contains(&format!("lim=[{limit}]")),
            "the query must plan a TopK aggregation:\n{plan}"
        );
        assert_eq!(answer(&ctx, &sql).await, Ok(expected), "{sql}");
    }
}

/// spiceai/datafusion#327, a backport of apache/datafusion#24891. A spilling
/// `RepartitionExec` whose spill pool holds two open files read only the
/// oldest one, so it waited forever, with no error, for a batch that sat in
/// the newer one. In Spice that stops a Cayenne compaction pass, and the
/// refreshes queued behind it, once the compaction pool keeps headroom for
/// the scan and the repartition spills instead of failing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_spilling_repartition_finishes_when_two_inputs_spill_at_once() {
    const ATTEMPTS: usize = 12;
    let mut attempts_that_spilled = 0;
    for attempt in 0..ATTEMPTS {
        match tokio::time::timeout(
            std::time::Duration::from_secs(20),
            grouped_count_distinct_through_a_spilling_repartition(),
        )
        .await
        {
            Err(elapsed) => panic!(
                "attempt {attempt}: the grouped COUNT(DISTINCT) never finished ({elapsed}); \
                 the RepartitionExec spill pool deadlocked"
            ),
            Ok(Ok((rows, spills))) => {
                assert_eq!(rows, 13, "attempt {attempt}: wrong row count");
                if spills > 0 {
                    attempts_that_spilled += 1;
                }
            }
            // The pool is far too small for the query, so a greedy pool can
            // refuse an aggregate's allocation while the repartition holds it.
            // That is the limit working, not the hang this guards.
            Ok(Err(error))
                if matches!(
                    error.find_root(),
                    datafusion::error::DataFusionError::ResourcesExhausted(_)
                ) => {}
            Ok(Err(error)) => panic!("attempt {attempt}: the query failed: {error}"),
        }
    }
    assert!(
        attempts_that_spilled > 0,
        "no attempt in {ATTEMPTS} spilled from its RepartitionExec, so this no longer \
         reaches the code it guards"
    );
}

/// spiceai/datafusion#339, a backport of apache/datafusion#26455. A sort key
/// that is constant within each `UNION ALL` arm but differs between arms was
/// dropped from the key of the partitioned `TopK` under the merge. All of that
/// `TopK`'s partitions share one threshold, so the threshold the `c0 = 5` arm
/// published on `c1` alone discarded rows the `c0 = 1` arm needed.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_topk_keeps_a_sort_key_that_is_constant_in_each_union_arm() {
    for target_partitions in [1, 4] {
        let ctx = spice_session(|config| {
            config.options_mut().execution.target_partitions = target_partitions;
        });
        run_statements(
            &ctx,
            &[
                "CREATE TABLE t(id BIGINT, g BIGINT) AS VALUES (0, 0), (1, 0), (2, 1), (3, 1), (4, 1)",
                "CREATE TABLE subjects(subject VARCHAR) AS VALUES ('math'), ('art'), ('bio'), ('math'), ('art'), ('bio'), ('art')",
            ],
        )
        .await;
        assert_eq!(
            answer(
                &ctx,
                "SELECT 5 AS c0, id AS c1 FROM t \
                 UNION ALL SELECT 1 AS c0, id AS c1 FROM t WHERE g = 0 \
                 ORDER BY c0, c1 LIMIT 2",
            )
            .await,
            Ok(owned(&["1,0", "1,1"])),
            "two arms, target_partitions = {target_partitions}"
        );
        assert_eq!(
            answer(
                &ctx,
                "SELECT 5 AS c0, id AS c1 FROM t \
                 UNION ALL SELECT 3 AS c0, id AS c1 FROM t \
                 UNION ALL SELECT 1 AS c0, id AS c1 FROM t WHERE g = 0 \
                 ORDER BY c0, c1 LIMIT 2",
            )
            .await,
            Ok(owned(&["1,0", "1,1"])),
            "three arms, target_partitions = {target_partitions}"
        );
        // The query the `sample_distinct_columns` tool runs: every distinct
        // value first, then the column's other rows.
        assert_eq!(
            answer(
                &ctx,
                "SELECT subject, priority FROM ( \
                   SELECT subject, 1 AS priority FROM (SELECT DISTINCT subject FROM subjects) \
                   UNION ALL SELECT subject, 2 AS priority FROM subjects \
                 ) combined ORDER BY priority, subject LIMIT 4",
            )
            .await,
            Ok(owned(&["art,1", "bio,1", "math,1", "art,2"])),
            "distinct values first, target_partitions = {target_partitions}"
        );
    }
}

/// spiceai/datafusion#368, a backport of apache/datafusion#27207. Without it, a
/// window in a plan that is sent to another process loses its `FILTER`, its
/// `IGNORE NULLS` and that the planner reversed it, so an async query on a
/// cluster returns other values than the same query on one node.
#[tokio::test]
async fn a_window_keeps_its_modifiers_in_a_serialized_plan() {
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    run_statements(
        &ctx,
        &["CREATE TABLE t(id BIGINT) AS SELECT value FROM generate_series(1, 40)"],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT id, count(*) FILTER (WHERE id > 38) OVER (ORDER BY id) FROM t \
             ORDER BY id DESC LIMIT 1",
            "40,2",
        ),
        (
            "SELECT id, lag(CASE WHEN id = 4 THEN id END) IGNORE NULLS OVER (ORDER BY id) FROM t \
             ORDER BY id DESC LIMIT 1",
            "40,4",
        ),
        (
            "SELECT id, lead(m) OVER (ORDER BY id DESC) \
             FROM (SELECT id, max(id) OVER (ORDER BY id) AS m FROM t) \
             ORDER BY id LIMIT 1 OFFSET 1",
            "2,1",
        ),
    ] {
        let plan = ctx
            .sql(sql)
            .await
            .expect("query plans")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let bytes = physical_plan_to_bytes(plan).expect("plan serializes");
        let plan = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).expect("plan deserializes");
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("query runs");
        assert_eq!(render(&batches), Ok(owned(&[expected])), "{sql}");
    }
}

/// The fixes of spiceai/datafusion#351 to #354, #358 and #365 on 2.4: a `LIMIT`
/// takes no rows away that a window, a `GROUP BY` or a `DISTINCT` below it needs,
/// and the `min`, `max` and `DISTINCT` of floats follow the total order. Every case
/// names the fork PR without which it fails.
#[tokio::test(flavor = "multi_thread")]
async fn limits_windows_and_floats_answer_with_the_right_rows() {
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 4;
    });
    run_statements(
        &ctx,
        &[
            "CREATE TABLE t AS SELECT value AS id, value % 50 AS grp FROM generate_series(0, 39999)",
            "CREATE TABLE few AS SELECT value AS id, value % 8 AS x FROM generate_series(1, 40)",
            "CREATE TABLE floats AS SELECT id, x, CASE x \
               WHEN 1 THEN CAST('NaN' AS DOUBLE) WHEN 2 THEN CAST('Infinity' AS DOUBLE) \
               WHEN 3 THEN CAST('-Infinity' AS DOUBLE) ELSE CAST(x AS DOUBLE) / 2 END AS v FROM few",
        ],
    )
    .await;

    let mut failures = Vec::new();
    for (patch, sql, expected) in [
        (
            "#352, a window that reads all its input",
            "SELECT count(*) OVER () AS n, row_number() OVER (PARTITION BY length('x') ORDER BY id) AS r \
             FROM (SELECT id FROM t UNION ALL SELECT id + 40000 AS id FROM t) \
             ORDER BY r LIMIT 2 OFFSET 1",
            &["80000,2", "80000,3"][..],
        ),
        (
            "#353, the order below grouping sets",
            "SELECT id, x, rn FROM ( \
               SELECT x, id, row_number() OVER (ORDER BY x NULLS FIRST, id DESC \
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rn \
               FROM (SELECT x, id FROM (SELECT * FROM few WHERE x = 3 AND id < 20) \
                 GROUP BY GROUPING SETS ((x, id), (id))) \
             ) ORDER BY rn",
            &[
                "19,NULL,1",
                "11,NULL,2",
                "3,NULL,3",
                "19,3,4",
                "11,3,5",
                "3,3,6",
            ],
        ),
        (
            "#354, a window over groups",
            "SELECT grp, count(*) OVER () AS n FROM t GROUP BY grp ORDER BY grp LIMIT 2",
            &["0,50", "1,50"],
        ),
        (
            "#354, DISTINCT over the min of each group",
            "SELECT DISTINCT m FROM (SELECT id, min(x) AS m FROM few GROUP BY id) ORDER BY m LIMIT 5",
            &["0", "1", "2", "3", "4"],
        ),
        (
            "#354, a computed column named like the group key",
            "SELECT -id AS id FROM (SELECT DISTINCT id FROM few) ORDER BY id DESC LIMIT 3",
            &["-1", "-2", "-3"],
        ),
        (
            "#358, the grouped min and max of floats",
            "SELECT x, min(v), max(v) FROM floats GROUP BY x ORDER BY x LIMIT 4",
            &["0,0.0,0.0", "1,NaN,NaN", "2,inf,inf", "3,-inf,-inf"],
        ),
        (
            "#358, float keys of a TopK aggregation",
            "SELECT DISTINCT v FROM floats ORDER BY v DESC NULLS LAST LIMIT 3",
            &["NaN", "inf", "3.5"],
        ),
        (
            "#358, float values of a TopK aggregation",
            "SELECT id, min(CASE id WHEN 40 THEN CAST('NaN' AS DOUBLE) ELSE CAST(id AS DOUBLE) END) AS m \
             FROM few GROUP BY id ORDER BY m LIMIT 1",
            &["1,1.0"],
        ),
        (
            "#365, a window over a window",
            "SELECT id, max(m) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS r \
             FROM (SELECT id, max(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS m \
               FROM few) \
             ORDER BY id LIMIT 1",
            &["1,3"],
        ),
        (
            "#365, a reversed LAG over a window",
            "SELECT id, lag(m, 2) OVER (ORDER BY id DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS r \
             FROM (SELECT id, max(id) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS m \
               FROM few) \
             ORDER BY id LIMIT 1",
            &["1,4"],
        ),
    ] {
        let rows = answer(&ctx, sql).await;
        if rows != Ok(owned(expected)) {
            failures.push(format!("{patch}: {rows:?} instead of {expected:?}"));
        }
    }

    // Which rows these two lose depends on timing. Their plans do not.
    for (patch, sql, has, lacks) in [
        (
            "#351, a limit above a partitioned window",
            "SELECT id, row_number() OVER (PARTITION BY grp ORDER BY id ROWS UNBOUNDED PRECEDING) AS rn \
             FROM (SELECT * FROM t WHERE id < 30000 UNION ALL SELECT * FROM t WHERE id >= 30000) LIMIT 1000",
            "SortExec: expr=[grp@1 ASC NULLS LAST, id@0 ASC NULLS LAST]",
            "TopK(",
        ),
        (
            "#353, the constant of a UNION ALL arm",
            "SELECT tag, id, x, row_number() OVER (ORDER BY tag, id DESC \
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rn \
             FROM (SELECT tag, id, id + 1 AS x FROM ( \
               SELECT 'b' AS tag, id FROM t WHERE id >= 20000 \
               UNION ALL SELECT 'a' AS tag, id FROM t WHERE id < 20000)) LIMIT 3",
            "TopK(fetch=3), expr=[tag@0 ASC NULLS LAST, id@1 DESC",
            "TopK(fetch=3), expr=[id@",
        ),
    ] {
        let plan = answer(&ctx, &format!("EXPLAIN FORMAT INDENT {sql}"))
            .await
            .expect("the query plans")
            .join("\n");
        if !plan.contains(has) || plan.contains(lacks) {
            failures.push(format!(
                "{patch}: the plan needs `{has}`, without `{lacks}`:\n{plan}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// spiceai/datafusion#372, a backport of apache/datafusion#27118. Without it, the
/// filter that a `TopK` pushes into a scan reads other columns when one sort key
/// contains another, and the scan drops rows of the answer. One row per row group
/// lets the `TopK` tighten the filter while the file is read.
#[tokio::test]
async fn a_top_k_whose_sort_key_contains_another_reads_the_right_columns() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    let file = dir.path().join("t.parquet");
    run_statements(
        &ctx,
        &[
            &format!(
                "COPY (SELECT CASE WHEN value < 19 THEN 100 ELSE 200 END AS g, 19 - value AS n, \
                 value AS id, value % 2 AS k FROM generate_series(0, 19)) TO '{}' \
                 STORED AS PARQUET OPTIONS ('format.max_row_group_size' '1')",
                file.display()
            ),
            &format!(
                "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '{}'",
                file.display()
            ),
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT id, x FROM (SELECT n + k AS x, id FROM t) t ORDER BY x + id % 7, id LIMIT 3",
            ["14,5", "16,3", "18,1"],
        ),
        (
            "SELECT n, g FROM t ORDER BY g, n + g LIMIT 3",
            ["1,100", "2,100", "3,100"],
        ),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&expected)), "{sql}");
    }
}

/// spiceai/datafusion#375, backports of apache/datafusion#27222 and
/// apache/datafusion#27066. Without the first, an `=` above a join on
/// `IS NOT DISTINCT FROM` matches NULL with NULL. Without the second, inner joins
/// of three tables lose an equality over two cross-joined tables, or stop matching
/// NULL with NULL.
#[tokio::test]
async fn rebuilt_inner_joins_keep_each_condition_and_its_null_semantics() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE l(id INT, a INT, x INT) AS VALUES (1, NULL, NULL), (2, 1, 1), (3, 1, NULL)",
            "CREATE TABLE r(k INT, b INT) AS VALUES (NULL, NULL), (1, 1), (NULL, 1)",
            "CREATE TABLE t1(a INT, b INT) AS VALUES (NULL, 1), (5, 2)",
            "CREATE TABLE t2(a INT) AS VALUES (NULL), (5)",
            "CREATE TABLE t3(b INT) AS VALUES (1), (2)",
            "CREATE TABLE wide(t INT, x INT, y INT) AS VALUES (1, 17, 18)",
            "CREATE TABLE pick(k INT) AS VALUES (0), (1)",
            "CREATE TABLE many(t INT, id INT) AS VALUES (1, 16), (1, 17), (1, 18), (1, 19)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT l.id, r.k FROM l JOIN r ON l.a IS NOT DISTINCT FROM r.b WHERE l.x = r.k",
            &["2,1"][..],
        ),
        (
            "SELECT id, k FROM (SELECT l.id, l.x, r.k FROM l JOIN r ON l.a IS NOT DISTINCT FROM r.b) t \
             WHERE x = k",
            &["2,1"],
        ),
        (
            "SELECT t1.a, t1.b, t2.a, t3.b FROM t1 JOIN t2 ON t1.a IS NOT DISTINCT FROM t2.a \
             JOIN t3 ON t1.b = t3.b ORDER BY t1.b",
            &["NULL,1,NULL,1", "5,2,5,2"],
        ),
        (
            "SELECT pick.k, many.id FROM wide CROSS JOIN pick JOIN many ON many.t = wide.t \
             AND many.id = CASE pick.k WHEN 0 THEN wide.x ELSE wide.y END ORDER BY pick.k",
            &["0,17", "1,18"],
        ),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(expected)), "{sql}");
    }
}

/// spiceai/datafusion#377: the groups of an aggregate that spills come out in the
/// order that the plan declares, which has no sort for the `ORDER BY` here.
#[tokio::test]
async fn a_spilling_aggregate_keeps_the_declared_order_of_its_groups() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("ordered.csv");
    let path = path.display();
    let ctx = spice_session(|config| config.options_mut().execution.target_partitions = 1);
    run_statements(
        &ctx,
        &[
            &format!(
                "COPY (SELECT 2 - v / 10000 AS a, 9999 - v % 10000 AS k \
                 FROM generate_series(0, 19999) AS t(v) ORDER BY v) \
                 TO '{path}' STORED AS CSV OPTIONS ('format.has_header' 'true')"
            ),
            &format!(
                "CREATE EXTERNAL TABLE ordered (a INT, k BIGINT) STORED AS CSV \
                 WITH ORDER (a DESC) LOCATION '{path}' OPTIONS ('format.has_header' 'true')"
            ),
            "SET datafusion.execution.batch_size = 128",
            "SET datafusion.runtime.memory_limit = '600K'",
        ],
    )
    .await;

    let sql = "SELECT a, count(*) FROM ordered GROUP BY k, a ORDER BY a DESC LIMIT 3";
    let plan = answer(&ctx, &format!("EXPLAIN ANALYZE {sql}"))
        .await
        .expect("explain runs")
        .join("\n");
    assert!(
        plan.contains("spill_count=") && !plan.contains("spill_count=0,"),
        "the aggregate has to spill to reach the code this guards: {plan}"
    );
    assert_eq!(answer(&ctx, sql).await, Ok(owned(&["2,1", "2,1", "2,1"])));
}

/// apache/datafusion#27597: a key that is unique in a subquery is not taken for the
/// first column of the query around it, whose `ORDER BY` would lose its other columns.
#[tokio::test]
async fn an_outer_order_by_over_a_grouped_limit_keeps_all_its_columns() {
    let ctx = spice_session(|config| config.options_mut().execution.target_partitions = 1);
    run_statements(
        &ctx,
        &["CREATE TABLE s(k INT) AS VALUES (3), (1), (4), (2), (3)"],
    )
    .await;
    let sql = "SELECT c, k FROM (SELECT k, count(*) AS c FROM s GROUP BY k ORDER BY c LIMIT 10) \
               ORDER BY c, k";
    assert_eq!(
        answer(&ctx, sql).await,
        Ok(owned(&["1,1", "1,2", "1,4", "2,3"])),
        "{sql}"
    );
}

/// spiceai/datafusion#385: the results cache is keyed by the plan, so two calls of a
/// table function with different arguments must not have equal plans.
#[tokio::test]
async fn calls_of_a_table_function_with_different_arguments_have_different_plans() {
    let ctx = spice_session(|_| {});
    for (one, other) in [
        (
            "SELECT value FROM LATERAL generate_series(1, 2) AS g",
            "SELECT value FROM LATERAL generate_series(1, 3) AS g",
        ),
        (
            "SELECT value FROM generate_series(1, 5 - (2 - 1)) AS g",
            "SELECT value FROM generate_series(1, (5 - 2) - 1) AS g",
        ),
    ] {
        let mut plans = Vec::new();
        for sql in [one, other, one] {
            let plan = ctx.sql(sql).await.expect("query plans");
            plans.push(plan.into_unoptimized_plan());
        }
        assert_ne!(plans[0], plans[1], "{one} and {other}");
        assert_eq!(plans[0], plans[2], "{one} twice");
    }
}
