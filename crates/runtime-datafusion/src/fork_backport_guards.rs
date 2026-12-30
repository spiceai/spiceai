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

//! Guards for `DataFusion` wrong-results fixes that the `spiceai/datafusion` fork
//! carries, as backports or as its own patches (see `docs/dev/fork_patches.md`).
//! Each test runs the fix's regression query in a session built from the
//! configuration every Spice session starts from, and fails if the fix is lost when the
//! fork is re-cut.
//!
//! It also guards fork patches whose loss changes no answer, only what a query
//! costs, and fails if one of those is lost.

use std::path::Path;

use arrow::array::RecordBatch;
use arrow::util::display::array_value_to_string;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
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

/// [`answer`], and how often the operators of the plan spilled.
async fn answer_and_spills(
    ctx: &SessionContext,
    sql: &str,
) -> (Result<Vec<String>, String>, usize) {
    fn spills(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> usize {
        let own = plan.metrics().and_then(|metrics| metrics.spill_count());
        let inputs = plan.children().into_iter();
        own.unwrap_or(0) + inputs.map(|input| spills(input.as_ref())).sum::<usize>()
    }

    let query = ctx.sql(sql).await.expect("plan the query");
    let plan = query.create_physical_plan().await.expect("plan the query");
    let answer = datafusion::physical_plan::collect(std::sync::Arc::clone(&plan), ctx.task_ctx())
        .await
        .map_err(|error| error.to_string())
        .and_then(|batches| render(&batches));
    (answer, spills(plan.as_ref()))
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

/// spiceai/datafusion#262, for the class apache/datafusion#23095 tracks.
/// `unwrap_cast` rewrote `CAST(price AS BIGINT) = 173665` over a `DECIMAL(15, 2)`
/// column into `price = 173665.00`, as if a cast that truncates two fractional
/// digits kept every value apart; the filter then kept only a row equal to the
/// literal instead of the four whose truncated value is 173665 (#14969). A cast
/// to a decimal of smaller scale rounds the same way. The cast to a larger scale
/// is the control: it is injective, so that filter is still folded onto the
/// column.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_on_a_decimal_cast_that_drops_digits_keeps_the_cast() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE decimal_narrow(k INT, price DECIMAL(15, 2)) AS VALUES \
          (1, 173664.94), (2, 173665.29), (3, 173665.47), (4, 173665.73), \
          (5, 173665.91), (6, 173666.04), (7, 205623.50), (8, 193846.25)",
        ],
    )
    .await;
    let cases: [(&str, &[&str]); 8] = [
        (
            "SELECT k FROM decimal_narrow WHERE CAST(price AS BIGINT) = 173665 ORDER BY k",
            &["2", "3", "4", "5"],
        ),
        (
            "SELECT k FROM decimal_narrow WHERE CAST(price AS BIGINT) > 173664 \
             AND CAST(price AS BIGINT) < 173666 ORDER BY k",
            &["2", "3", "4", "5"],
        ),
        (
            "SELECT k FROM decimal_narrow WHERE CAST(price AS BIGINT) <= 173665 ORDER BY k",
            &["1", "2", "3", "4", "5"],
        ),
        (
            "SELECT k FROM decimal_narrow WHERE CAST(price AS BIGINT) <> 173665 ORDER BY k",
            &["1", "6", "7", "8"],
        ),
        // Two members, because the simplifier folds a one-member list into `=`
        // before the IN-list guard is consulted.
        (
            "SELECT k FROM decimal_narrow WHERE CAST(price AS INT) IN (173665, 173666) ORDER BY k",
            &["2", "3", "4", "5", "6"],
        ),
        (
            "SELECT k FROM decimal_narrow WHERE CAST(price AS DECIMAL(15, 0)) = 173665 ORDER BY k",
            &["1", "2", "3"],
        ),
        (
            "SELECT k FROM decimal_narrow WHERE CAST(price AS DECIMAL(15, 1)) = CAST(173665.5 AS DECIMAL(15, 1)) ORDER BY k",
            &["3"],
        ),
        (
            "SELECT k FROM decimal_narrow WHERE CAST(price AS DECIMAL(20, 4)) = CAST(173665.29 AS DECIMAL(20, 4)) ORDER BY k",
            &["2"],
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(expected)), "{sql}");
    }
    let plan = answer(
        &ctx,
        "EXPLAIN SELECT k FROM decimal_narrow WHERE CAST(price AS DECIMAL(20, 4)) = CAST(173665.29 AS DECIMAL(20, 4))",
    )
    .await
    .expect("explain runs")
    .join("\n");
    let filter = plan
        .lines()
        .find(|line| line.contains("Filter: "))
        .expect("the logical plan keeps a Filter");
    assert!(
        filter.contains("decimal_narrow.price = ") && !filter.contains("CAST("),
        "the widening cast still folds onto the column:\n{plan}"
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

/// Creates an external table over the Parquet file or directory at `path`. `table` is its name,
/// with any columns and order.
async fn create_parquet_table(ctx: &SessionContext, table: &str, path: &Path) {
    run_statements(
        ctx,
        &[&format!(
            "CREATE EXTERNAL TABLE {table} STORED AS PARQUET LOCATION '{}'",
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
        #[expect(
            deprecated,
            reason = "the guard sets the filter a pushdown would have set, without planning one"
        )]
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

/// spiceai/datafusion#266. A grouped aggregate emits all of its groups as one
/// batch and hands them on as `batch_size` slices of it, and each slice shares
/// the whole batch's buffers. `ExternalSorter` must charge a slice for its own
/// rows: charging every slice for the whole batch reserves memory quadratic in
/// the group count, so `GROUP BY … ORDER BY` over many groups fails with
/// `ResourcesExhausted` long before its rows fill the pool.
///
/// Spilling is disabled, so the sort has to fit in the pool or fail: the groups
/// occupy about 4 MiB, which the pool holds several times over, while charging
/// each of the 32 slices for the whole batch asks for about 128 MiB.
#[tokio::test(flavor = "multi_thread")]
async fn a_sort_over_aggregate_output_slices_charges_each_slice_for_its_own_rows() {
    use datafusion::common::config::ConfigNonZeroUsize;
    use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    const GROUPS: usize = 32 * 8192;
    const POOL_BYTES: usize = 48 * 1024 * 1024;

    let mut config = get_df_default_config();
    config.options_mut().execution.target_partitions = 1;
    config.options_mut().execution.batch_size =
        ConfigNonZeroUsize::try_new(8192).expect("non-zero batch size");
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
        &[&format!(
            "CREATE TABLE sort_slices AS SELECT value AS k, value AS v FROM generate_series(1, {GROUPS})"
        )],
    )
    .await;

    let rows = answer(
        &ctx,
        "SELECT k, SUM(v) AS s FROM sort_slices GROUP BY k ORDER BY s DESC",
    )
    .await
    .expect("the sort fits in the pool without spilling");
    let expected: Vec<String> = (1..=GROUPS).rev().map(|k| format!("{k},{k}")).collect();
    assert_eq!(rows.len(), GROUPS, "one row per group");
    if let Some((index, (got, want))) = rows
        .iter()
        .zip(&expected)
        .enumerate()
        .find(|(_, (got, want))| got != want)
    {
        panic!("row {index} is {got}, expected {want}: groups must sort by their sum, descending");
    }
}

/// An aggregate UDF computing `SUM(v)` over `Int64` that records every `EmitTo`
/// it is asked for, so a guard can see how an aggregate drains its groups.
mod emit_probe {
    use std::sync::{Arc, Mutex};

    use arrow::array::{ArrayRef, BooleanArray, Int64Array};
    use arrow::datatypes::DataType;
    use datafusion::common::{Result, not_impl_err};
    use datafusion::logical_expr::function::AccumulatorArgs;
    use datafusion::logical_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature,
        Volatility,
    };

    pub(super) type Emits = Arc<Mutex<Vec<EmitTo>>>;

    #[derive(Debug)]
    struct EmitProbe {
        signature: Signature,
        emits: Emits,
    }
    impl PartialEq for EmitProbe {
        fn eq(&self, other: &Self) -> bool {
            self.signature == other.signature
        }
    }
    impl Eq for EmitProbe {}
    impl std::hash::Hash for EmitProbe {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.signature.hash(state);
        }
    }
    impl AggregateUDFImpl for EmitProbe {
        fn name(&self) -> &'static str {
            "emit_probe"
        }
        fn signature(&self) -> &Signature {
            &self.signature
        }
        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }
        fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            not_impl_err!("emit_probe runs only as a groups accumulator")
        }
        fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
            true
        }
        fn create_groups_accumulator(
            &self,
            _args: AccumulatorArgs,
        ) -> Result<Box<dyn GroupsAccumulator>> {
            Ok(Box::new(EmitProbeGroups {
                sums: Vec::new(),
                emits: Arc::clone(&self.emits),
            }))
        }
    }

    struct EmitProbeGroups {
        sums: Vec<i64>,
        emits: Emits,
    }
    impl EmitProbeGroups {
        fn take(&mut self, emit_to: EmitTo) -> ArrayRef {
            self.emits
                .lock()
                .expect("emit log lock is not poisoned")
                .push(emit_to);
            Arc::new(Int64Array::from(emit_to.take_needed(&mut self.sums)))
        }
        fn add(&mut self, values: &ArrayRef, group_indices: &[usize], total_num_groups: usize) {
            self.sums.resize(total_num_groups, 0);
            let values = values
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("emit_probe takes an Int64 argument");
            for (&group, value) in group_indices.iter().zip(values.values()) {
                self.sums[group] += value;
            }
        }
    }
    impl GroupsAccumulator for EmitProbeGroups {
        fn update_batch(
            &mut self,
            values: &[ArrayRef],
            group_indices: &[usize],
            _opt_filter: Option<&BooleanArray>,
            total_num_groups: usize,
        ) -> Result<()> {
            self.add(&values[0], group_indices, total_num_groups);
            Ok(())
        }
        fn merge_batch(
            &mut self,
            values: &[ArrayRef],
            group_indices: &[usize],
            total_num_groups: usize,
        ) -> Result<()> {
            self.add(&values[0], group_indices, total_num_groups);
            Ok(())
        }
        fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
            Ok(self.take(emit_to))
        }
        fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
            Ok(vec![self.take(emit_to)])
        }
        fn convert_to_state(
            &self,
            _values: &[ArrayRef],
            _opt_filter: Option<&BooleanArray>,
        ) -> Result<Vec<ArrayRef>> {
            not_impl_err!("emit_probe does not skip partial aggregation")
        }
        fn size(&self) -> usize {
            self.sums.capacity() * size_of::<i64>()
        }
    }

    /// A probe UDF and the log its accumulators append to.
    pub(super) fn probe() -> (Arc<AggregateUDF>, Emits) {
        let emits = Emits::default();
        let udf = Arc::new(AggregateUDF::from(EmitProbe {
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            emits: Arc::clone(&emits),
        }));
        (udf, emits)
    }
}

/// `(k, g, probe)` rows of `batches`, sorted.
fn emitted_groups(batches: &[arrow::array::RecordBatch]) -> Vec<(i32, i32, i64)> {
    use arrow::array::{Int32Array, Int64Array};
    let mut got: Vec<(i32, i32, i64)> = batches
        .iter()
        .flat_map(|batch| {
            let column = |index: usize| batch.column(index).as_any();
            let k = column(0).downcast_ref::<Int32Array>().expect("k is Int32");
            let g = column(1).downcast_ref::<Int32Array>().expect("g is Int32");
            let probe = column(2)
                .downcast_ref::<Int64Array>()
                .expect("probe is Int64");
            (0..batch.num_rows())
                .map(|row| (k.value(row), g.value(row), probe.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    got.sort_unstable();
    got
}

const ORDERED_AGGREGATE_BATCH_SIZE: usize = 8;
const ORDERED_AGGREGATE_GROUPS: usize = 10 * ORDERED_AGGREGATE_BATCH_SIZE;

/// Rows `(k = 2000, g, v = g)` for every group `g`, declared sorted on `k`, and
/// their schema. The leading group key is a constant, as TPC-DS Q78's `d_year`
/// is under `d_year = 2000`, so every group is still open at end of input.
fn ordered_aggregate_input() -> (
    arrow::datatypes::SchemaRef,
    std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) {
    use std::sync::Arc;

    use arrow::array::{Int32Array, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("g", DataType::Int32, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let groups = i32::try_from(ORDERED_AGGREGATE_GROUPS).expect("group count fits in i32");
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![2000; ORDERED_AGGREGATE_GROUPS])),
            Arc::new(Int32Array::from_iter_values(0..groups)),
            Arc::new(Int64Array::from_iter_values((0..groups).map(i64::from))),
        ],
    )
    .expect("batch matches its schema");
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(
        col("k", &schema).expect("k exists"),
    )])
    .expect("ordering is not empty");
    let input = MemorySourceConfig::try_new(&[vec![batch]], Arc::clone(&schema), None)
        .expect("memory source builds")
        .try_with_sort_information(vec![ordering])
        .expect("input is sorted on k");
    (schema, DataSourceExec::from_data_source(input))
}

/// spiceai/datafusion#277, the ordered partial path (upstream from `DataFusion`
/// 55.3.0 as apache/datafusion#25312). An ordered aggregate must emit the
/// groups left at end of input with one `EmitTo::All`. Emitting them as
/// repeated `EmitTo::First(batch_size)` renumbers every group still held, so
/// the drain costs time quadratic in the group count.
#[tokio::test]
async fn an_ordered_aggregate_emits_its_remaining_groups_once() {
    use std::sync::Arc;

    use arrow::array::RecordBatch;
    use datafusion::execution::TaskContext;
    use datafusion::logical_expr::EmitTo;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::{
        AggregateExec, AggregateMode, GroupClusteringMode, PhysicalGroupBy,
    };
    use datafusion::physical_plan::{ExecutionPlan, collect};

    let (schema, input) = ordered_aggregate_input();
    let (probe, emits) = emit_probe::probe();
    let aggregate = AggregateExec::try_new(
        AggregateMode::Partial,
        PhysicalGroupBy::new_single(vec![
            (col("k", &schema).expect("k exists"), "k".to_string()),
            (col("g", &schema).expect("g exists"), "g".to_string()),
        ]),
        vec![Arc::new(
            AggregateExprBuilder::new(probe, vec![col("v", &schema).expect("v exists")])
                .schema(Arc::clone(&schema))
                .alias("probe")
                .build()
                .expect("aggregate builds"),
        )],
        vec![None],
        input,
        Arc::clone(&schema),
    )
    .expect("aggregate plans");
    assert!(
        matches!(
            aggregate.group_clustering_mode(),
            GroupClusteringMode::Partial(_)
        ),
        "the guard needs the ordered aggregate path, got {:?}",
        aggregate.group_clustering_mode()
    );

    let config = get_df_default_config().with_batch_size(ORDERED_AGGREGATE_BATCH_SIZE);
    let task = Arc::new(TaskContext::default().with_session_config(config));
    let output = collect(Arc::new(aggregate) as Arc<dyn ExecutionPlan>, task)
        .await
        .expect("aggregate runs");

    let rows: Vec<usize> = output.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(
        rows,
        vec![ORDERED_AGGREGATE_BATCH_SIZE; ORDERED_AGGREGATE_GROUPS / ORDERED_AGGREGATE_BATCH_SIZE]
    );
    let groups = i32::try_from(ORDERED_AGGREGATE_GROUPS).expect("group count fits in i32");
    let expected: Vec<(i32, i32, i64)> = (0..groups).map(|g| (2000, g, i64::from(g))).collect();
    assert_eq!(
        emitted_groups(&output),
        expected,
        "every group must be emitted once with its sum"
    );
    let emits = emits.lock().expect("emit log lock is not poisoned").clone();
    assert_eq!(
        emits,
        vec![EmitTo::All],
        "the groups left at end of input must be emitted once"
    );
}

/// An ordered final aggregate over sorted partial states, holding more groups
/// than `batch_size` at end of input, returns every group exactly once with its
/// merged state, in `batch_size` batches. The fork drains this path through
/// spiceai/datafusion#277's single `EmitTo::All`, so the test checks that the
/// drain neither drops, repeats nor mis-slices a group.
#[tokio::test]
async fn an_ordered_final_aggregate_returns_every_group_once() {
    use std::sync::Arc;

    use arrow::array::RecordBatch;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::aggregates::{
        AggregateExec, AggregateMode, GroupClusteringMode, PhysicalGroupBy,
    };
    use datafusion::physical_plan::{ExecutionPlan, collect};

    let (schema, input) = ordered_aggregate_input();
    let group_by = PhysicalGroupBy::new_single(vec![
        (col("k", &schema).expect("k exists"), "k".to_string()),
        (col("g", &schema).expect("g exists"), "g".to_string()),
    ]);
    let aggregate_expr = |probe| {
        vec![Arc::new(
            AggregateExprBuilder::new(probe, vec![col("v", &schema).expect("v exists")])
                .schema(Arc::clone(&schema))
                .alias("probe")
                .build()
                .expect("aggregate builds"),
        )]
    };
    let config = get_df_default_config().with_batch_size(ORDERED_AGGREGATE_BATCH_SIZE);
    let task = Arc::new(TaskContext::default().with_session_config(config));

    // The partial states, as a sorted input to the final aggregate.
    let (partial_probe, _) = emit_probe::probe();
    let partial = AggregateExec::try_new(
        AggregateMode::Partial,
        group_by.clone(),
        aggregate_expr(partial_probe),
        vec![None],
        input,
        Arc::clone(&schema),
    )
    .expect("partial aggregate plans");
    let partial_schema = partial.schema();
    let states = collect(
        Arc::new(partial) as Arc<dyn ExecutionPlan>,
        Arc::clone(&task),
    )
    .await
    .expect("partial aggregate runs");
    let ordering = LexOrdering::new([PhysicalSortExpr::new_default(
        col("k", &partial_schema).expect("k exists"),
    )])
    .expect("ordering is not empty");
    let states = MemorySourceConfig::try_new(&[states], Arc::clone(&partial_schema), None)
        .expect("memory source builds")
        .try_with_sort_information(vec![ordering])
        .expect("states are sorted on k");

    let (final_probe, _) = emit_probe::probe();
    let aggregate = AggregateExec::try_new(
        AggregateMode::Final,
        group_by.as_final(),
        aggregate_expr(final_probe),
        vec![None],
        DataSourceExec::from_data_source(states),
        Arc::clone(&schema),
    )
    .expect("final aggregate plans");
    assert!(
        matches!(
            aggregate.group_clustering_mode(),
            GroupClusteringMode::Partial(_)
        ),
        "the guard needs the ordered aggregate path, got {:?}",
        aggregate.group_clustering_mode()
    );
    let output = collect(Arc::new(aggregate) as Arc<dyn ExecutionPlan>, task)
        .await
        .expect("final aggregate runs");

    let rows: Vec<usize> = output.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(
        rows,
        vec![ORDERED_AGGREGATE_BATCH_SIZE; ORDERED_AGGREGATE_GROUPS / ORDERED_AGGREGATE_BATCH_SIZE]
    );
    let groups = i32::try_from(ORDERED_AGGREGATE_GROUPS).expect("group count fits in i32");
    let expected: Vec<(i32, i32, i64)> = (0..groups).map(|g| (2000, g, i64::from(g))).collect();
    assert_eq!(
        emitted_groups(&output),
        expected,
        "every group must be emitted once with its sum"
    );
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
    // The parser's own recursion limit, lower than 64, would refuse the type first.
    let ctx = spice_session(|config| {
        let parser = &mut config.options_mut().sql_parser;
        parser.dialect = datafusion::common::config::Dialect::Generic;
        parser.recursion_limit =
            datafusion::common::config::ConfigNonZeroUsize::try_new(200).expect("not zero");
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

/// spiceai/datafusion#300. `levenshtein` refuses a batch whose rows have more
/// than 1,000,000,000 character pairs in total (`chars(str1) * chars(str2)`
/// summed) before it computes any distance, since the distances take that many
/// steps with no cancellation point, and still answers within the limit. Each
/// string type is checked with one long row of literal arguments, which the
/// planner folds, and with many shorter rows of column arguments.
#[tokio::test(flavor = "multi_thread")]
async fn levenshtein_refuses_a_batch_past_its_size_limit() {
    let ctx = spice_session(|_| {});
    for string_type in ["Utf8", "LargeUtf8", "Utf8View"] {
        assert_eq!(
            sorted_answer(
                &ctx,
                &format!(
                    "SELECT levenshtein(arrow_cast(s, '{string_type}'), arrow_cast(t, '{string_type}')) \
                     FROM (VALUES ('kitten', 'sitting'), ('naïve', 'naive'), ('', 'abc')) v(s, t)"
                )
            )
            .await,
            Ok(sorted(&["3", "1", "3"])),
            "{string_type}"
        );
        for sql in [
            // One row of 40,001 x 25,000 characters.
            format!(
                "SELECT levenshtein(arrow_cast(repeat('a', 40001), '{string_type}'), \
                 arrow_cast(repeat('b', 25000), '{string_type}'))"
            ),
            // One batch of 1,001 rows of 1,000 x 1,000 characters.
            format!(
                "SELECT levenshtein(arrow_cast(repeat('a', 1000 + v - v), '{string_type}'), \
                 arrow_cast(repeat('b', 1000), '{string_type}')) \
                 FROM (SELECT value AS v FROM generate_series(1, 1001)) t"
            ),
        ] {
            let error = answer(&ctx, &sql)
                .await
                .expect_err("the batch exceeds the limit");
            assert!(
                error.contains(
                    "levenshtein input is too long: the strings in one batch have more than \
                     1000000000 character pairs"
                ),
                "{sql}: {error}"
            );
        }
    }
}

/// spiceai/datafusion#301: `DefaultDialect::identifier_quote_style` compiles its
/// identifier pattern once. The unparser calls it for every identifier it writes,
/// so a pattern compiled on each call costs every federated query one regex
/// compilation per identifier. The guard measures against that cost directly,
/// so it holds on any machine and in a debug build: quoting a set of
/// identifiers must take well under the time of compiling the pattern once per
/// identifier, which is a floor for the unpatched function.
#[test]
fn the_unparser_compiles_its_identifier_pattern_once() {
    use std::hint::black_box;
    use std::time::{Duration, Instant};

    use datafusion::sql::unparser::dialect::{DefaultDialect, Dialect};

    const IDENTIFIERS: usize = 200;
    const ROUNDS: usize = 5;

    fn fastest(round: &dyn Fn()) -> Duration {
        (0..ROUNDS)
            .map(|_| {
                let start = Instant::now();
                round();
                start.elapsed()
            })
            .min()
            .expect("at least one round")
    }

    let dialect = DefaultDialect {};
    let names: Vec<String> = (0..IDENTIFIERS).map(|i| format!("column_{i}")).collect();
    assert_eq!(
        dialect.identifier_quote_style("column_0"),
        None,
        "a lowercase identifier is written unquoted"
    );
    let quoting = fastest(&|| {
        for name in &names {
            black_box(dialect.identifier_quote_style(black_box(name)));
        }
    });
    let compiling = fastest(&|| {
        for _ in &names {
            black_box(regex::Regex::new(black_box(r"^[a-zA-Z_][a-zA-Z0-9_]*$")).expect("valid"));
        }
    });
    assert!(
        quoting * 4 < compiling,
        "quoting {IDENTIFIERS} identifiers took {quoting:?}, against {compiling:?} to compile \
         the identifier pattern {IDENTIFIERS} times: identifier_quote_style is compiling its \
         pattern on every call again (spiceai/datafusion#301)"
    );
}

/// spiceai/datafusion#303. A bzip2, xz or zstd CSV file made of two
/// concatenated members, as `cat a.csv.zst b.csv.zst` makes, returns every row
/// when it is read from an object store, as it does from a local file.
/// Unpatched, the object-store read stops after the first member and returns
/// only its rows, with no error.
#[tokio::test(flavor = "multi_thread")]
async fn a_compressed_file_of_concatenated_members_is_read_in_full_from_an_object_store() {
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt};
    use std::sync::Arc;
    use url::Url;

    let ctx = spice_session(|_| {});
    let store = Arc::new(InMemory::new());
    ctx.register_object_store(
        &Url::parse("memory://").expect("memory URL"),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    );
    let dir = tempfile::tempdir().expect("temporary directory");
    let mut answers = Vec::new();
    for (codec, extension) in [("bzip2", "bz2"), ("xz", "xz"), ("zstd", "zst")] {
        let mut file = Vec::new();
        for (member, first, last, header) in [(0, 0, 9_999, true), (1, 10_000, 19_999, false)] {
            let name = format!("member{member}.csv.{extension}");
            run_statements(
                &ctx,
                &[&format!(
                    "COPY (SELECT value AS a FROM generate_series({first}, {last})) \
                     TO 'memory:///{name}' STORED AS CSV \
                     OPTIONS ('format.compression' '{codec}', 'format.has_header' '{header}')"
                )],
            )
            .await;
            let bytes = store
                .get(&ObjectPath::from(name))
                .await
                .expect("member written")
                .bytes()
                .await
                .expect("member read");
            file.extend_from_slice(&bytes);
        }
        let name = format!("members.csv.{extension}");
        let local = dir.path().join(&name);
        std::fs::write(&local, &file).expect("concatenated file written to a local file");
        store
            .put(&ObjectPath::from(name.as_str()), file.into())
            .await
            .expect("concatenated file written to the object store");

        for (source, location) in [
            ("object_store", format!("memory:///{name}")),
            ("local_file", local.display().to_string()),
        ] {
            let table = format!("members_{codec}_{source}");
            run_statements(
                &ctx,
                &[&format!(
                    "CREATE EXTERNAL TABLE {table} (a BIGINT) STORED AS CSV LOCATION '{location}' \
                     OPTIONS ('format.compression' '{codec}', 'format.has_header' 'true')"
                )],
            )
            .await;
            let rows = answer(&ctx, &format!("SELECT count(a), sum(a) FROM {table}")).await;
            answers.push((table, rows));
        }
    }
    // Both members' rows: 20,000 values, 0 to 19,999, summing to 19,999 * 20,000 / 2.
    let expected = Ok(owned(&["20000,199990000"]));
    let wrong: Vec<_> = answers
        .iter()
        .filter(|(_, rows)| *rows != expected)
        .collect();
    assert!(
        wrong.is_empty(),
        "expected {expected:?} from every table, got {wrong:#?}"
    );
}

/// spiceai/datafusion#308. The simplifier rewrote a regex that matches a
/// backslash to `LIKE`, where `\` is the escape character, so the rewritten
/// filter selected other rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_regex_that_matches_a_backslash_is_not_rewritten_to_like() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[r"CREATE TABLE backslash_strings(s VARCHAR) AS VALUES ('a\b'), ('a%'), ('plain')"],
    )
    .await;
    for sql in [
        r"SELECT s FROM backslash_strings WHERE s ~ '\\'",
        r"SELECT s FROM backslash_strings WHERE regexp_like(s, '^a\\')",
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(owned(&[r"a\b"])),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#309. The unparser wrote the qualifier of a wildcard
/// inside an expression bare, so `coalesce(("a b".*))` reached the source as
/// SQL it rejects.
#[test]
fn the_unparser_quotes_the_qualifier_of_a_wildcard() {
    use datafusion::common::TableReference;
    use datafusion::logical_expr::{Expr, expr::WildcardOptions};
    use datafusion::sql::unparser::Unparser;

    #[expect(deprecated)]
    let wildcard = |qualifier: &str| Expr::Wildcard {
        qualifier: Some(TableReference::bare(qualifier)),
        options: Box::new(WildcardOptions::default()),
    };
    let unparser = Unparser::default();
    for (qualifier, expected) in [("a b", r#""a b".*"#), ("q", "q.*")] {
        assert_eq!(
            unparser
                .expr_to_sql(&wildcard(qualifier))
                .expect("a wildcard unparses")
                .to_string(),
            expected
        );
    }
}

/// spiceai/datafusion#310. `RewriteSetComparison` gave the column of an
/// `ANY`/`ALL` subquery the outer column's name, so a subquery over the outer
/// query's own table compared each row with itself.
#[tokio::test(flavor = "multi_thread")]
async fn an_any_or_all_subquery_over_the_outer_table_reads_its_own_rows() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE set_cmp_self(id INT, age INT) AS VALUES (1, 10), (2, 20), (3, 30)"],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT id FROM set_cmp_self WHERE age = ANY (SELECT age FROM set_cmp_self WHERE id < 3)",
            &["1", "2"][..],
        ),
        (
            "SELECT id FROM set_cmp_self WHERE age > ANY (SELECT age FROM set_cmp_self WHERE id < 3)",
            &["2", "3"][..],
        ),
        (
            "SELECT id FROM set_cmp_self WHERE age <> ALL (SELECT age FROM set_cmp_self WHERE id < 3)",
            &["3"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#357. `x = ANY (array)` answered false, and not NULL, for a value
/// that is not found beside a NULL, so its negation kept rows it must drop.
/// `array_has` keeps answering false.
#[tokio::test(flavor = "multi_thread")]
async fn eq_any_over_an_array_with_a_null_is_null_when_the_value_is_not_found() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE eq_any(id INT, a INT[], x INT) AS VALUES \
           (1, [1, 2], 2), (2, [1, 2], 3), (3, [1, NULL], 1), (4, [1, NULL], 3), \
           (5, NULL, 1), (6, [1, 2], NULL)"],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT id, x = ANY (a) FROM eq_any",
            &["1,true", "2,false", "3,true", "4,NULL", "5,NULL", "6,NULL"][..],
        ),
        ("SELECT id FROM eq_any WHERE NOT (x = ANY (a))", &["2"][..]),
        (
            "SELECT id FROM eq_any WHERE NOT array_has(a, x) AND x IS NOT NULL",
            &["2", "4"][..],
        ),
        (
            "SELECT count(x = ANY (a)), count(array_has(a, x)) FROM eq_any WHERE x IS NOT NULL",
            &["3,4"][..],
        ),
        (
            "SELECT -0.0::DOUBLE = ANY ([0.0::DOUBLE, NULL])",
            &["true"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#357. `DISTINCT ON` computes each selected value on its own, so a
/// volatile sort chose a different row for each, and the result mixed values of several
/// rows.
#[tokio::test(flavor = "multi_thread")]
async fn distinct_on_with_a_volatile_sort_is_refused() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE distinct_on_volatile(k INT, i INT, j INT) AS VALUES (1, 1, 1), (1, 2, 2)"],
    )
    .await;

    for values in ["k, i", "k, i, j"] {
        let sql = format!(
            "SELECT DISTINCT ON (k) {values} FROM distinct_on_volatile ORDER BY k, random()"
        );
        let error = answer(&ctx, &sql)
            .await
            .expect_err("a volatile sort under DISTINCT ON must be refused");
        assert!(error.contains("DISTINCT ON"), "{sql}: {error}");
    }
    assert_eq!(
        answer(
            &ctx,
            "SELECT DISTINCT ON (k) k, i, j FROM distinct_on_volatile ORDER BY k, i DESC",
        )
        .await,
        Ok(vec!["1,2,2".to_string()])
    );
}

/// spiceai/datafusion#311 (apache/datafusion#25391, #26544 and #26677).
/// Decorrelating an aggregate without `GROUP BY` dropped the outer rows with no
/// inner row, although `count(*)` still returns a row for them.
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_count_without_group_by_keeps_the_rows_with_no_match() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE count_bug_outer(id INT) AS VALUES (11), (22), (33), (44)",
            "CREATE TABLE count_bug_inner(id INT) AS VALUES (11), (22), (44)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT id FROM count_bug_outer o WHERE EXISTS (SELECT count(*) FROM count_bug_inner i WHERE i.id = o.id)",
            &["11", "22", "33", "44"][..],
        ),
        (
            "SELECT id FROM count_bug_outer o WHERE EXISTS (SELECT count(*) FROM count_bug_inner i WHERE i.id = o.id HAVING count(*) = 0)",
            &["33"][..],
        ),
        (
            "SELECT id FROM count_bug_outer o WHERE 0 = ANY (SELECT count(*) FROM count_bug_inner i WHERE i.id = o.id)",
            &["33"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#312. `ANY`/`ALL` over an aggregate without `GROUP BY`
/// compares with its one row, which an outer row with no inner row still has
/// (`max` NULL, `count` 0).
#[tokio::test(flavor = "multi_thread")]
async fn any_all_over_an_aggregate_without_group_by_compares_with_its_row() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE set_cmp_agg_outer(k INT, v INT) AS VALUES (1, 10), (2, 20), (3, 40)",
            "CREATE TABLE set_cmp_agg_inner(k INT, v INT) AS VALUES (1, 5), (1, 10), (2, 30)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT k FROM set_cmp_agg_outer o WHERE o.v > ALL (SELECT max(i.v) FROM set_cmp_agg_inner i WHERE i.k = o.k)",
            &[][..],
        ),
        (
            "SELECT k FROM set_cmp_agg_outer o WHERE NOT (o.v < ANY (SELECT max(i.v) FROM set_cmp_agg_inner i WHERE i.k = o.k))",
            &["1"][..],
        ),
        (
            "SELECT k FROM set_cmp_agg_outer o WHERE o.v - 40 = ANY (SELECT count(*) FROM set_cmp_agg_inner i WHERE i.k = o.k)",
            &["3"][..],
        ),
        (
            "SELECT k, o.v >= ALL (SELECT max(i.v) FROM set_cmp_agg_inner i WHERE i.k = o.k) FROM set_cmp_agg_outer o",
            &["1,true", "2,false", "3,NULL"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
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

/// spiceai/datafusion#313. With a `HAVING` over an aggregate without `GROUP BY`,
/// an outer row with no inner row keeps the aggregate's row when the `HAVING`
/// holds for it.
#[tokio::test(flavor = "multi_thread")]
async fn any_all_over_an_aggregate_with_a_having_compares_with_its_row() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE set_cmp_having_outer(k INT, v INT) AS VALUES (1, 10), (2, 20), (3, 40)",
            "CREATE TABLE set_cmp_having_inner(k INT, v INT) AS VALUES (1, 5), (1, 10), (2, 30)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT k FROM set_cmp_having_outer o WHERE o.v >= ALL (SELECT max(i.v) FROM set_cmp_having_inner i WHERE i.k = o.k HAVING count(*) = 0)",
            &["1", "2"][..],
        ),
        (
            "SELECT k FROM set_cmp_having_outer o WHERE NOT (o.v < ANY (SELECT max(i.v) FROM set_cmp_having_inner i WHERE i.k = o.k HAVING count(*) < 2))",
            &["1"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#316. Decorrelation lifts the `HAVING` of a correlated scalar
/// subquery over an aggregate without `GROUP BY` out of the subquery. Every value
/// of the subquery is answered under that `HAVING`, also a constant, a value that
/// is NULL over no rows, and an outer row with no inner row; a group whose
/// `HAVING` is NULL is dropped; two such subqueries plan in one query; and a `HAVING` that reads an outer column over `count` is
/// refused rather than answered 0 for a group it rejects.
#[tokio::test(flavor = "multi_thread")]
async fn a_scalar_subquery_applies_its_having_to_every_value() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE scalar_having_outer(k INT, v INT) AS VALUES (1, 10), (2, 20), (3, 40)",
            "CREATE TABLE scalar_having_inner(k INT, v INT) AS VALUES (1, 5), (1, 10), (2, 30)",
            "CREATE TABLE scalar_having_inner_nulls(k INT, v INT) AS VALUES (1, NULL), (2, 10)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT o.k, (SELECT max(i.v) FROM scalar_having_inner i WHERE i.k = o.k HAVING count(*) < 2) FROM scalar_having_outer o",
            &["1,NULL", "2,30", "3,NULL"][..],
        ),
        (
            "SELECT o.k, (SELECT true FROM scalar_having_inner i WHERE i.k = o.k HAVING count(*) = 0) FROM scalar_having_outer o",
            &["1,NULL", "2,NULL", "3,true"][..],
        ),
        (
            "SELECT o.k, (SELECT count(*) FROM scalar_having_inner_nulls i WHERE i.k = o.k HAVING count(*) = 0 OR max(i.v) > 5) FROM scalar_having_outer o",
            &["1,NULL", "2,1", "3,0"][..],
        ),
        (
            "SELECT o.k, (SELECT count(*) FROM scalar_having_inner i WHERE i.k = o.k HAVING count(*) < 2) AS a, \
             (SELECT count(*) FROM scalar_having_inner i WHERE i.k = o.k HAVING count(*) < 3) AS b FROM scalar_having_outer o",
            &["1,NULL,2", "2,1,1", "3,0,0"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }

    let error = answer(
        &ctx,
        "SELECT o.k, (SELECT count(*) FROM scalar_having_inner i WHERE i.k = o.k HAVING count(*) < o.k) FROM scalar_having_outer o",
    )
    .await
    .expect_err("a HAVING that reads an outer column over count must be refused");
    assert!(
        error.contains("a HAVING or filter above a count-like aggregate reads outer columns"),
        "{error}"
    );
}

/// spiceai/datafusion#317. `count(DISTINCT t.*)` was planned as
/// `count(DISTINCT 1)` and returned 1 for any non-empty input. It is refused, in
/// an aggregate and in a window, and the form the message names counts the
/// distinct rows.
#[tokio::test(flavor = "multi_thread")]
async fn count_distinct_of_a_wildcard_is_refused() {
    let ctx = spice_session(|_| {});
    for sql in [
        "SELECT count(DISTINCT t.*) FROM (VALUES (1, 'a'), (1, 'a'), (2, 'b')) AS t(a, b)",
        "SELECT count(DISTINCT t.*) OVER () FROM (VALUES (1, 'a'), (1, 'a'), (2, 'b')) AS t(a, b)",
    ] {
        let error = answer(&ctx, sql)
            .await
            .expect_err("count(DISTINCT t.*) must be refused, not answered as count(DISTINCT 1)");
        assert!(
            error.contains("count(DISTINCT t.*) is not supported"),
            "{sql}: {error}"
        );
    }
    assert_eq!(
        answer(
            &ctx,
            "SELECT count(DISTINCT (t.a, t.b)) FROM (VALUES (1, 'a'), (1, 'a'), (2, 'b'), (2, NULL), (NULL, NULL)) AS t(a, b)"
        )
        .await,
        Ok(owned(&["4"]))
    );
}

/// spiceai/datafusion#322. `count(t.*)` is planned as `count(1)`, so on the
/// nullable side of an outer join it also counted the rows the join fills with
/// NULLs: an `a` row with no `b` row counted 1 where it counts 0. It is refused
/// there, also in a window and on the function side of `LEFT JOIN LATERAL`; on
/// the preserved side and in an inner join it counts every row.
#[tokio::test(flavor = "multi_thread")]
async fn count_of_a_wildcard_on_the_nullable_side_of_an_outer_join_is_refused() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE count_wildcard_a(id INT) AS VALUES (1), (2), (3)",
            "CREATE TABLE count_wildcard_b(aid INT, x INT) AS VALUES (1, 10), (1, 10), (2, NULL)",
        ],
    )
    .await;
    for sql in [
        "SELECT a.id, count(b.*) FROM count_wildcard_a AS a LEFT JOIN count_wildcard_b AS b ON b.aid = a.id GROUP BY a.id",
        "SELECT count(a.*) FROM count_wildcard_a AS a RIGHT JOIN count_wildcard_b AS b ON b.aid = a.id",
        "SELECT count(a.*) FROM count_wildcard_a AS a FULL JOIN count_wildcard_b AS b ON b.aid = a.id",
        "SELECT a.id, count(b.*) OVER (PARTITION BY a.id) FROM count_wildcard_a AS a LEFT JOIN count_wildcard_b AS b ON b.aid = a.id",
        "SELECT a.id, count(s.*) FROM count_wildcard_a AS a LEFT JOIN LATERAL generate_series(1, a.id - 1) AS s ON true GROUP BY a.id",
    ] {
        let error = answer(&ctx, sql)
            .await
            .expect_err("count(t.*) on the nullable side of an outer join must be refused");
        assert!(
            error.contains("is on the nullable side of an outer join"),
            "{sql}: {error}"
        );
    }
    for (sql, expected) in [
        (
            "SELECT count(a.*), count(*), count(b.aid) FROM count_wildcard_a AS a LEFT JOIN count_wildcard_b AS b ON b.aid = a.id",
            "4,4,3",
        ),
        (
            "SELECT count(b.*) FROM count_wildcard_a AS a JOIN count_wildcard_b AS b ON b.aid = a.id",
            "3",
        ),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&[expected])), "{sql}");
    }
}

/// spiceai/datafusion#323. A NATURAL join whose sides share no column name was
/// planned as a CROSS JOIN whatever its join type, so a NATURAL outer join with
/// an empty side returned no rows. It keeps its preserved rows, with NULLs, as
/// `ON true` does; the inner join is still a cross join.
#[tokio::test(flavor = "multi_thread")]
async fn a_natural_outer_join_with_no_common_column_keeps_its_preserved_rows() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE natural_no_common_a(x INT) AS VALUES (1), (2)",
            "CREATE TABLE natural_no_common_b(y INT) AS VALUES (10)",
            "CREATE TABLE natural_no_common_empty(y INT)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT * FROM natural_no_common_a NATURAL LEFT JOIN natural_no_common_empty",
            &["1,NULL", "2,NULL"][..],
        ),
        (
            "SELECT * FROM natural_no_common_empty NATURAL RIGHT JOIN natural_no_common_a",
            &["NULL,1", "NULL,2"][..],
        ),
        (
            "SELECT * FROM natural_no_common_a NATURAL FULL JOIN natural_no_common_empty",
            &["1,NULL", "2,NULL"][..],
        ),
        (
            "SELECT * FROM natural_no_common_a NATURAL JOIN natural_no_common_b",
            &["1,10", "2,10"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#324, a backport of apache/datafusion#27583. A nested loop
/// join whose build side does not fit in the memory limit fails with
/// `ResourcesExhausted`. The memory-limited fallback it ran instead on
/// `DataFusion` 55 can run the build side twice, emit wrong unmatched rows and
/// overrun the limit. Spice always sets a memory limit and allows temporary
/// files, so without the patch every nested loop join can take that fallback.
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_loop_join_over_the_memory_limit_fails_instead_of_spilling() {
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    run_statements(&ctx, &["SET datafusion.runtime.memory_limit = '150K'"]).await;
    for join in ["INNER", "LEFT", "RIGHT"] {
        let sql = format!(
            "SELECT count(*) FROM generate_series(1, 100000) AS t1(v1) {join} JOIN \
             generate_series(1, 1) AS t2(v2) ON (t1.v1 + t2.v2) > 0"
        );
        let error = answer(&ctx, &sql)
            .await
            .expect_err("a nested loop join over the memory limit must fail, not spill");
        assert!(error.contains("Resources exhausted"), "{sql}: {error}");
    }
}

/// Runs upstream's reproducer for apache/datafusion#24891 once: a grouped
/// `COUNT(DISTINCT …)` whose hash `RepartitionExec` has two inputs and a memory
/// pool small enough that both spill to the same output partition. Returns the
/// rows it answers and the spills its `RepartitionExec`s made.
async fn grouped_count_distinct_through_a_spilling_repartition()
-> datafusion::error::Result<(usize, usize)> {
    use std::sync::Arc;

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
    Ok((
        batches
            .iter()
            .map(arrow::array::RecordBatch::num_rows)
            .sum(),
        spills_of::<RepartitionExec>(&plan)?,
    ))
}

/// The spills that the operators of type `T` in an executed plan made.
fn spills_of<T: ExecutionPlan>(
    plan: &std::sync::Arc<dyn ExecutionPlan>,
) -> datafusion::error::Result<usize> {
    let mut spills = 0;
    plan.apply(|node| {
        if node.is::<T>() {
            spills += node
                .metrics()
                .and_then(|metrics| metrics.spill_count())
                .unwrap_or(0);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(spills)
}

/// spiceai/datafusion#335, a backport of apache/datafusion#26434. Pushing a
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

/// spiceai/datafusion#355. `TRY_CAST` returns NULL for the year 2500, which
/// nanoseconds cannot hold, and the filter drops that row. Limit pruning counted
/// it as a match, read only the first row group and returned one row.
#[tokio::test(flavor = "multi_thread")]
async fn a_try_cast_that_gives_null_does_not_count_for_a_limit() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("t.parquet");
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            &format!(
                "COPY (SELECT arrow_cast(arrow_cast(s, 'Timestamp(Second, None)'), \
                 'Timestamp(Microsecond, None)') AS ts FROM (VALUES (1, 946684800), \
                 (2, 16725225600), (3, 978307200), (4, 978393600)) v(i, s) ORDER BY i) \
                 TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' '2')",
                file.display()
            ),
            &format!(
                "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '{}'",
                file.display()
            ),
        ],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT count(TRY_CAST(ts AS TIMESTAMP(9))) FROM (SELECT ts FROM t WHERE \
             TRY_CAST(ts AS TIMESTAMP(9)) <> TIMESTAMP '1970-01-01 00:00:00.0000001' LIMIT 2)"
        )
        .await,
        Ok(owned(&["2"]))
    );
}

/// spiceai/datafusion#361, a backport of apache/datafusion#26280. Files were
/// ordered by their smallest and largest values without NULL, so the NULL of one
/// file came before the values of the next.
#[tokio::test(flavor = "multi_thread")]
async fn sorted_parquet_files_with_null_stay_in_order() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    for (file, rows) in [("0", "(1), (2), (NULL)"), ("1", "(3), (4)")] {
        let path = dir.path().join(format!("{file}.parquet"));
        write_parquet(
            &ctx,
            &format!("SELECT * FROM (VALUES {rows}) AS t(b)"),
            &path,
        )
        .await;
    }
    run_statements(
        &ctx,
        &[&format!(
            "CREATE EXTERNAL TABLE sorted_nulls (b BIGINT) STORED AS PARQUET \
             WITH ORDER (b ASC NULLS LAST) LOCATION '{}/'",
            dir.path().display()
        )],
    )
    .await;
    assert_eq!(
        answer(&ctx, "SELECT b FROM sorted_nulls ORDER BY b LIMIT 4").await,
        Ok(owned(&["1", "2", "3", "4"]))
    );
}

/// spiceai/datafusion#361. Files that are grouped by partition were regrouped by
/// their bounds, so the files of one partition were read in two groups and
/// `GROUP BY` returned the partition twice.
#[tokio::test(flavor = "multi_thread")]
async fn files_grouped_by_partition_are_not_regrouped_by_statistics() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|config| {
        let options = config.options_mut();
        options.execution.target_partitions = 2;
        options.execution.split_file_groups_by_statistics = true;
        options.optimizer.preserve_file_partitions = 1;
    });
    for (partition, file, value) in [(1, "0", 1), (1, "1", 2), (2, "0", 3), (2, "1", 4)] {
        let partition = dir.path().join(format!("d={partition}"));
        std::fs::create_dir_all(&partition).expect("partition directory");
        write_parquet(
            &ctx,
            &format!("SELECT CAST({value} AS BIGINT) AS b"),
            &partition.join(format!("{file}.parquet")),
        )
        .await;
    }
    run_statements(
        &ctx,
        &[&format!(
            "CREATE EXTERNAL TABLE regrouped (b BIGINT, d INT) STORED AS PARQUET \
             PARTITIONED BY (d) WITH ORDER (b ASC) LOCATION '{}/'",
            dir.path().display()
        )],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT d, count(*) FROM regrouped GROUP BY d ORDER BY d"
        )
        .await,
        Ok(owned(&["1,2", "2,2"]))
    );
}

/// apache/datafusion#25228. A file has no known minimum and maximum if one of its row groups
/// has none. The smallest and largest rows are in that group.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_group_without_bounds_leaves_the_bounds_of_the_file_unknown() {
    use datafusion::parquet::file::statistics::Statistics;

    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("t.parquet");
    let ctx = spice_session(|_| {});
    let copy = format!(
        "COPY (SELECT b FROM (VALUES (1, 10), (2, 20), (3, 5), (4, 200)) v(i, b) ORDER BY i) \
         TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' '2')",
        path.display()
    );
    run_statements(&ctx, &[&copy]).await;
    assert_eq!(rows_by_row_group(&path), [["10", "20"], ["5", "200"]]);
    let bounds = |min, max| Statistics::int64(min, max, None, Some(0), false);
    replace_statistics(&path, &[bounds(Some(10), Some(20)), bounds(None, None)]);
    create_parquet_table(&ctx, "no_bounds", &path).await;
    for (sql, expected) in [
        ("SELECT min(b) FROM no_bounds", "5"),
        ("SELECT max(b) FROM no_bounds", "200"),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&[expected])), "{sql}");
    }
}

/// spiceai/datafusion#360 and spiceai/datafusion#361. The bounds of a file that
/// stores a column as another type than the table were compared without a cast,
/// or left out. They go through the cast of the scan, so a footer answers `max`.
#[tokio::test(flavor = "multi_thread")]
async fn the_bounds_of_a_file_of_another_type_are_cast() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|_| {});
    for (file, rows, r#type) in [("0", "(10), (20)", "BIGINT"), ("1", "(5), (200)", "INT")] {
        write_parquet(
            &ctx,
            &format!("SELECT CAST(b AS {type}) AS b FROM (VALUES {rows}) AS t(b)"),
            &dir.path().join(format!("{file}.parquet")),
        )
        .await;
    }
    run_statements(
        &ctx,
        &[&format!(
            "CREATE EXTERNAL TABLE other_type (b BIGINT) STORED AS PARQUET LOCATION '{}/'",
            dir.path().display()
        )],
    )
    .await;
    let sql = "SELECT min(b), max(b) FROM other_type";
    assert_eq!(answer(&ctx, sql).await, Ok(owned(&["5,200"])));
    let plan = answer(&ctx, &format!("EXPLAIN {sql}"))
        .await
        .expect("explain runs")
        .join("\n");
    assert!(
        !plan.contains("DataSourceExec"),
        "the footers answer the query:\n{plan}"
    );
}

/// spiceai/datafusion#326, a backport of apache/datafusion#24891. A spilling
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

/// spiceai/datafusion#325, the fork's fix for apache/datafusion#25233. When
/// `GroupValuesColumn` emitted its first groups, compacting the hash table's
/// collision lists could overwrite a list it had not visited yet, so two keys
/// claimed one group and later rows were aggregated into the wrong group. This
/// interns random three-column keys with frequent hash collisions, emits a
/// random prefix of the groups now and then, and checks every key keeps its
/// own group and every emitted row is the key that group was given.
#[test]
fn group_values_column_keeps_every_group_after_emitting_its_first_groups() {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::EmitTo;
    use datafusion::physical_plan::aggregates::group_values::GroupValues;
    use datafusion::physical_plan::aggregates::group_values::multi_group_by::GroupValuesColumn;

    /// A xorshift generator, so every seed replays the same keys.
    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("c", DataType::Int64, true),
    ]));
    for seed in 1..=50_u64 {
        let mut rng = Rng(seed);
        let mut group_values =
            GroupValuesColumn::<false>::try_new(Arc::clone(&schema)).expect("group values build");
        // The key each live group was given, by group index.
        let mut groups: Vec<Vec<ScalarValue>> = vec![];
        for step in 0..30 {
            let rows = usize::try_from(rng.below(200)).expect("fits");
            let columns: Vec<ArrayRef> = (0..3)
                .map(|_| {
                    Arc::new(Int64Array::from_iter((0..rows).map(
                        |_| match rng.below(3) {
                            0 => None,
                            value => Some(i64::try_from(value).expect("fits")),
                        },
                    ))) as ArrayRef
                })
                .collect();
            let mut ids = vec![];
            group_values
                .intern(&columns, &mut ids)
                .expect("interning succeeds");
            let known = groups.len();
            let mut new_groups: HashMap<usize, Vec<ScalarValue>> = HashMap::new();
            for (row, &id) in ids.iter().enumerate() {
                let key: Vec<ScalarValue> = columns
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, row).expect("in range"))
                    .collect();
                if let Some(existing) = groups.iter().position(|group| *group == key) {
                    assert_eq!(
                        id, existing,
                        "seed {seed} step {step}: live group {key:?} got another index"
                    );
                } else {
                    assert!(
                        id >= known,
                        "seed {seed} step {step}: new key {key:?} reused a live group"
                    );
                    assert_eq!(
                        new_groups.entry(id).or_insert_with(|| key.clone()),
                        &key,
                        "seed {seed} step {step}: two new keys share group {id}"
                    );
                }
            }
            for id in known..known + new_groups.len() {
                groups.push(new_groups.remove(&id).expect("new group indexes are dense"));
            }
            assert_eq!(group_values.len(), groups.len(), "seed {seed} step {step}");
            if !groups.is_empty() && rng.below(4) == 0 {
                let first = 1 + usize::try_from(rng.below(groups.len() as u64)).expect("fits");
                let emitted = group_values
                    .emit(EmitTo::First(first))
                    .expect("emitting succeeds");
                for (row, key) in groups.drain(..first).enumerate() {
                    let got: Vec<ScalarValue> = emitted
                        .iter()
                        .map(|column| ScalarValue::try_from_array(column, row).expect("in range"))
                        .collect();
                    assert_eq!(got, key, "seed {seed} step {step}: emitted group {row}");
                }
            }
        }
    }
}

/// spiceai/datafusion#338, a backport of apache/datafusion#26455. A sort key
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
        // Every distinct value first, then the column's other rows, each arm
        // tagged with its own priority.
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
        if target_partitions > 1 {
            // The key the bug dropped: the partitioned TopK sorts on the arm's
            // constant before the column.
            let plan = answer(
                &ctx,
                "EXPLAIN SELECT 5 AS c0, id AS c1 FROM t \
                 UNION ALL SELECT 1 AS c0, id AS c1 FROM t WHERE g = 0 \
                 ORDER BY c0, c1 LIMIT 2",
            )
            .await
            .expect("the query plans")
            .join("\n");
            assert!(
                plan.contains(
                    "TopK(fetch=2), expr=[c0@0 ASC NULLS LAST, c1@1 ASC NULLS LAST], preserve_partitioning=[true]"
                ),
                "the partitioned TopK keeps the per-arm constant in its key:\n{plan}"
            );
        }
    }
}

/// The vendored `futures-util` (see `crates/vendor/futures-util/README.md`). The probe
/// partitions of a collect-left hash join await one shared build of the hash table.
/// A partition that starts waiting while another one polls that build, and just
/// after the build's input was woken, must still be woken when the other one is
/// dropped.
#[tokio::test]
async fn a_dropped_join_partition_does_not_strand_the_build_it_shares() {
    use arrow::array::{Int32Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use futures::StreamExt;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Wake, Waker};

    struct Woken(AtomicBool);
    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// A build input that is woken during its first poll, and has `other` polled
    /// between that wake-up and the end of the poll.
    struct BuildInput {
        batch: RecordBatch,
        schema: SchemaRef,
        other: Arc<Mutex<Option<SendableRecordBatchStream>>>,
        other_waker: Waker,
    }
    impl std::fmt::Debug for BuildInput {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("BuildInput")
        }
    }
    impl PartitionStream for BuildInput {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }
        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            let (other, other_waker) = (Arc::clone(&self.other), self.other_waker.clone());
            let mut batch = Some(self.batch.clone());
            let mut first_poll = true;
            let input = futures::stream::poll_fn(move |cx| {
                if !std::mem::take(&mut first_poll) {
                    return Poll::Ready(batch.take().map(Ok));
                }
                cx.waker().wake_by_ref();
                let mut other = other.lock().expect("lock is not poisoned");
                let other = other.as_mut().expect("the other partition is running");
                assert!(
                    other
                        .poll_next_unpin(&mut Context::from_waker(&other_waker))
                        .is_pending(),
                    "the other partition waits for the build"
                );
                Poll::Pending
            });
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                input,
            ))
        }
    }

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from_iter_values(0..10))],
    )
    .expect("batch matches its schema");
    let waiting = Arc::new(Mutex::new(None));
    let woken = Arc::new(Woken(AtomicBool::new(false)));
    let build = StreamingTableExec::try_new(
        Arc::clone(&schema),
        vec![Arc::new(BuildInput {
            batch: batch.clone(),
            schema: Arc::clone(&schema),
            other: Arc::clone(&waiting),
            other_waker: Waker::from(Arc::clone(&woken)),
        })],
        None,
        None,
        false,
        None,
    )
    .expect("build side builds");
    let probe = MemorySourceConfig::try_new_exec(&[vec![batch.clone()], vec![batch]], schema, None)
        .expect("probe side builds");
    let join = HashJoinExec::try_new(
        Arc::new(build),
        probe,
        vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
        None,
        &JoinType::Inner,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )
    .expect("join builds");

    let ctx = spice_session(|_| {}).task_ctx();
    let mut polling = join
        .execute(0, Arc::clone(&ctx))
        .expect("first partition runs");
    let second = join.execute(1, ctx).expect("second partition runs");
    *waiting.lock().expect("lock is not poisoned") = Some(second);
    assert!(
        futures::poll!(polling.next()).is_pending(),
        "the build is not finished after one poll"
    );
    drop(polling);

    assert!(
        woken.0.load(Ordering::SeqCst),
        "nothing wakes the second partition, so its query waits forever"
    );
    let second = waiting.lock().expect("lock is not poisoned").take();
    let batches = datafusion::physical_plan::common::collect(second.expect("it is still running"))
        .await
        .expect("second partition finishes");
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
}

/// Regression test for #17939. The cast to a time zone moved from the column to the
/// literal without the UTC offset, so the filter compared the local time with the instant.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_on_a_timestamp_cast_to_a_time_zone_counts_the_offset() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE local_times(id INT, b TIMESTAMP) AS VALUES \
           (1, TIMESTAMP '2025-01-01T10:00:00'), (2, TIMESTAMP '2025-01-01T12:00:00')"],
    )
    .await;
    for (filter, expected) in [
        ("> '2025-01-01T11:00:00+02:00'", "2"),
        ("< '2025-01-01T11:00:00+02:00'", "1"),
        ("= '2025-01-01T10:00:00+02:00'", "1"),
    ] {
        let sql = format!("SELECT id FROM local_times WHERE b AT TIME ZONE '+02:00' {filter}");
        assert_eq!(
            sorted_answer(&ctx, &sql).await,
            Ok(owned(&[expected])),
            "{sql}"
        );
    }

    // `AT TIME ZONE` is a function call, so the cast needs a case of its own. A cast to UTC
    // adds nothing, and the column is compared as it is stored, which lets a scan skip data.
    for (zone, bound, keeps_the_cast) in [
        ("UTC", "2025-01-01T11:00:00Z", false),
        ("+00:00", "2025-01-01T11:00:00Z", false),
        ("+02:00", "2025-01-01T09:00:00Z", true),
    ] {
        let sql = format!(
            "SELECT id FROM local_times \
             WHERE arrow_cast(b, 'Timestamp(Nanosecond, Some(\"{zone}\"))') > '{bound}'"
        );
        assert_eq!(answer(&ctx, &sql).await, Ok(owned(&["2"])), "{sql}");
        let plan = ctx
            .sql(&sql)
            .await
            .expect("plan the query")
            .into_optimized_plan()
            .expect("optimize the query")
            .display_indent()
            .to_string();
        assert_eq!(
            plan.contains("CAST(local_times.b"),
            keeps_the_cast,
            "{plan}"
        );
    }
}

/// Regression test for #17939. The bounds of a file that stores local times were compared
/// with the instants of the table's time zone, so the filter left out rows of the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_on_parquet_local_times_read_in_a_time_zone_counts_the_offset() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|config| {
        config.options_mut().execution.time_zone = Some("+02:00".parse().expect("time zone"));
    });
    write_parquet(
        &ctx,
        "SELECT * FROM (VALUES (1, TIMESTAMP '2025-01-01T10:00:00'), \
         (2, TIMESTAMP '2025-01-01T12:00:00')) AS t(id, b)",
        &dir.path().join("0.parquet"),
    )
    .await;
    create_parquet_table(&ctx, "zoned_times(id BIGINT, b TIMESTAMPTZ)", dir.path()).await;
    for (filter, expected) in [
        ("> '2025-01-01T11:00:00+02:00'", "2"),
        ("< '2025-01-01T11:00:00+02:00'", "1"),
        ("= '2025-01-01T10:00:00+02:00'", "1"),
    ] {
        let sql = format!("SELECT id FROM zoned_times WHERE b {filter}");
        assert_eq!(
            sorted_answer(&ctx, &sql).await,
            Ok(owned(&[expected])),
            "{sql}"
        );
    }
}

/// Regression test for #17929. The bounds of a file that stores a column as another type
/// than the table were left out, so `max` came from the other files alone. `max` is asked
/// for by itself, because only then do the statistics answer it.
#[tokio::test(flavor = "multi_thread")]
async fn max_reads_a_parquet_file_that_stores_the_column_as_another_type() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|_| {});
    for (file, values, stored) in [
        ("old", "(5), (200)", "INT"),
        ("new", "(10), (20)", "BIGINT"),
    ] {
        write_parquet(
            &ctx,
            &format!("SELECT CAST(b AS {stored}) AS b FROM (VALUES {values}) AS t(b)"),
            &dir.path().join(format!("{file}.parquet")),
        )
        .await;
    }
    create_parquet_table(&ctx, "mixed_types(b BIGINT)", dir.path()).await;
    assert_eq!(
        answer(&ctx, "SELECT max(b) FROM mixed_types").await,
        Ok(owned(&["200"]))
    );
}

/// spiceai/datafusion#360. The bounds of a file are cast to the type of the table only if the
/// cast keeps their order. As text, 9 is after 10.
#[tokio::test(flavor = "multi_thread")]
async fn max_of_text_that_a_parquet_file_stores_as_numbers_is_the_last_text() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|_| {});
    write_parquet(
        &ctx,
        "SELECT CAST(b AS INT) AS b FROM (VALUES (9), (10)) AS t(b)",
        &dir.path().join("numbers.parquet"),
    )
    .await;
    create_parquet_table(&ctx, "stored_numbers(b VARCHAR)", dir.path()).await;
    assert_eq!(
        answer(&ctx, "SELECT max(b) FROM stored_numbers").await,
        Ok(owned(&["9"]))
    );
}

/// spiceai/datafusion#357. A comparison through a `TRY_CAST` was rewritten onto the column,
/// which kept the rows whose cast is NULL. 1000 does not fit `DECIMAL(3, 1)`.
#[tokio::test(flavor = "multi_thread")]
async fn a_comparison_through_a_try_cast_drops_the_values_it_cannot_convert() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE try_cast_int(x INT) AS VALUES (1), (5), (1000)"],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT x FROM try_cast_int WHERE TRY_CAST(x AS DECIMAL(3, 1)) <> 5",
            &["1"][..],
        ),
        (
            "SELECT x FROM try_cast_int WHERE TRY_CAST(x AS DECIMAL(3, 1)) > 2",
            &["5"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#357. An aggregate without `GROUP BY` has a row for an outer row with
/// no match, and the join that replaces the subquery does not. A subquery whose value for
/// that outer row is not known is refused, and so is one whose correlation goes through a
/// cast that gives two keys one value (`'1'` and `'01'`), which returned an outer row twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_aggregate_keeps_or_refuses_the_outer_rows_with_no_match() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE corr_outer(k INT, v INT) AS VALUES (1, 10), (2, 20), (3, 40)",
            "CREATE TABLE corr_inner(k INT, v INT) AS VALUES (1, 5), (1, 10), (2, 30)",
            "CREATE TABLE corr_text(k VARCHAR, v INT) AS VALUES ('1', 10), ('01', 20), ('2', 30)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT o.k, s.c FROM corr_outer o CROSS JOIN LATERAL (SELECT count(*) AS c FROM corr_inner i WHERE i.k = o.k HAVING count(*) > 0) s",
            &["1,2", "2,1"][..],
        ),
        (
            "SELECT o.k, s.c FROM corr_outer o LEFT JOIN LATERAL (SELECT count(*) AS c FROM corr_inner i WHERE i.k = o.k HAVING count(*) > 0) s ON true",
            &["1,2", "2,1", "3,NULL"][..],
        ),
        (
            "SELECT o.k, (SELECT x FROM (SELECT (SELECT 7) AS x, count(*) AS c FROM corr_inner i WHERE i.k = o.k) a) FROM corr_outer o",
            &["1,7", "2,7", "3,7"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
    for (sql, refusal) in [
        (
            "SELECT o.k FROM corr_outer o WHERE EXISTS (SELECT count(*) FROM corr_inner i WHERE i.k = o.k HAVING count(*) < o.k)",
            "Unsupported correlated EXISTS subquery",
        ),
        (
            "SELECT o.k, (SELECT c FROM (SELECT count(*) AS c FROM corr_inner i WHERE i.k = o.k HAVING count(*) < 2) a WHERE c > 0) FROM corr_outer o",
            "a filter above the subquery's HAVING",
        ),
        (
            "SELECT o.k FROM corr_outer o WHERE EXISTS (SELECT a.c FROM (SELECT count(*) AS c FROM corr_inner i WHERE i.k = o.k) a JOIN corr_outer p ON a.c = p.k - 1)",
            "Physical plan does not support logical expression Exists",
        ),
        (
            "SELECT o.k, (SELECT count(*) FROM corr_text i WHERE CAST(i.k AS INT) = o.k) FROM corr_outer o",
            "Physical plan does not support logical expression ScalarSubquery",
        ),
    ] {
        let error = answer(&ctx, sql)
            .await
            .expect_err("the subquery's value is not known, so it must be refused");
        assert!(error.contains(refusal), "{sql}: {error}");
    }
}

/// spiceai/datafusion#357. An outer row with no inner row compares with the row that the
/// aggregate has over no input when the `HAVING` that reads an outer column keeps it.
/// A volatile function on either side of `ANY` and `ALL` is refused, because the plan can
/// evaluate it more than once. So is one in an `IN` that cannot use a hash join.
#[tokio::test(flavor = "multi_thread")]
async fn any_all_and_in_read_one_value_of_each_side() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE one_value_outer(k INT, v INT) AS VALUES (1, 10), (2, 20), (3, 40)",
            "CREATE TABLE one_value_inner(k INT, v INT) AS VALUES (1, 5), (1, 10), (2, 30)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT o.k, o.v < ALL (SELECT count(*) FROM one_value_inner i WHERE i.k = o.k HAVING count(*) < o.k) FROM one_value_outer o",
            &["1,true", "2,false", "3,false"][..],
        ),
        (
            "SELECT o.k, o.v >= ALL (SELECT max(i.v) FROM one_value_inner i WHERE i.k = o.k HAVING count(*) < o.k) FROM one_value_outer o",
            &["1,true", "2,false", "3,NULL"][..],
        ),
        (
            "SELECT o.k, o.v < ALL (SELECT 40 FROM one_value_inner i WHERE i.k = o.k HAVING count(*) = 0) FROM one_value_outer o",
            &["1,true", "2,true", "3,false"][..],
        ),
        (
            "SELECT o.k, o.v > ANY (SELECT count(*) FROM one_value_inner i WHERE i.k = o.k HAVING count(*) < o.k) FROM one_value_outer o",
            &["1,false", "2,true", "3,true"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
    let any_all = "ANY or ALL over a subquery with a volatile function or table function";
    for (sql, refusal) in [
        (
            "SELECT k FROM one_value_outer WHERE random() = ANY (SELECT v FROM one_value_inner)",
            any_all,
        ),
        (
            "SELECT k FROM one_value_outer WHERE v > ALL (SELECT random() FROM one_value_inner)",
            any_all,
        ),
        (
            r#"SELECT k FROM one_value_outer o
               WHERE arrow_cast(v, 'RunEndEncoded("run_ends": non-null Int32, "values": Int32)') NOT IN (
                 SELECT arrow_cast(v, 'RunEndEncoded("run_ends": non-null Int32, "values": Int32)')
                 FROM one_value_inner i WHERE i.k = o.k AND random() >= 0)"#,
            "cannot use a hash join",
        ),
    ] {
        let error = answer(&ctx, sql)
            .await
            .expect_err("a volatile value that the plan can read twice must be refused");
        assert!(error.contains(refusal), "{sql}: {error}");
        assert!(error.contains("MATERIALIZED"), "{sql}: {error}");
    }
}

/// `IN` and `NOT IN` over a subquery with a volatile function are one
/// join, which reads the subquery once. `random()` is in `[0, 1)`, so each volatile condition
/// below has one possible value, and the rows follow from SQL's rules for `IN` and NULL.
#[tokio::test(flavor = "multi_thread")]
async fn in_and_not_in_over_a_volatile_subquery_are_answered() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE volatile_in_outer(k INT, v INT) AS VALUES (1, 10), (2, 20), (3, NULL)",
            "CREATE TABLE volatile_in_inner(k INT, v INT) AS VALUES (1, 10), (2, 30), (2, NULL)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT k FROM volatile_in_outer WHERE v IN (SELECT v FROM volatile_in_inner WHERE random() >= 0)",
            &["1"][..],
        ),
        (
            "SELECT k FROM volatile_in_outer WHERE v IN (SELECT v FROM volatile_in_inner WHERE random() < 0)",
            &[][..],
        ),
        // The NULL in the subquery leaves no row that is known not to be in it.
        (
            "SELECT k FROM volatile_in_outer WHERE v NOT IN (SELECT v FROM volatile_in_inner WHERE random() >= 0)",
            &[][..],
        ),
        (
            "SELECT k FROM volatile_in_outer WHERE v NOT IN (SELECT v FROM volatile_in_inner WHERE v IS NOT NULL AND random() >= 0)",
            &["2"][..],
        ),
        // Nothing is in an empty subquery, a NULL included.
        (
            "SELECT k FROM volatile_in_outer WHERE v NOT IN (SELECT v FROM volatile_in_inner WHERE random() < 0)",
            &["1", "2", "3"][..],
        ),
        (
            "SELECT k FROM volatile_in_outer WHERE -1.0 NOT IN (SELECT random() FROM volatile_in_inner)",
            &["1", "2", "3"][..],
        ),
        (
            "SELECT k FROM volatile_in_outer o WHERE v NOT IN (SELECT v FROM volatile_in_inner i WHERE i.k = o.k AND random() >= 0)",
            &["3"][..],
        ),
        (
            "SELECT k, v IN (SELECT v FROM volatile_in_inner WHERE random() >= 0) FROM volatile_in_outer",
            &["1,true", "2,NULL", "3,NULL"][..],
        ),
        (
            "SELECT k, v NOT IN (SELECT v FROM volatile_in_inner i WHERE i.k = o.k AND random() >= 0) FROM volatile_in_outer o",
            &["1,false", "2,NULL", "3,true"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// `random()` is in `[0, 1)` and no subquery value is, so the rows
/// do not depend on chance.
#[tokio::test(flavor = "multi_thread")]
async fn in_and_not_in_take_a_volatile_left_side() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE volatile_left_outer(k INT) AS VALUES (1), (2), (3)",
            "CREATE TABLE volatile_left_inner(v INT) AS VALUES (10), (30)",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT k FROM volatile_left_outer WHERE random() IN (SELECT v FROM volatile_left_inner)",
            &[][..],
        ),
        (
            "SELECT k FROM volatile_left_outer WHERE random() NOT IN (SELECT v FROM volatile_left_inner)",
            &["1", "2", "3"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// The filter of a correlated `NOT IN` gets each pair of rows once,
/// also where both keys are NULL: a second call of a volatile filter could drop a row that
/// the first one kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_volatile_filter_of_not_in_is_tested_once_for_each_pair() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::datatypes::DataType;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};

    let ctx = spice_session(|_| {});
    let pairs = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&pairs);
    ctx.register_udf(create_udf(
        "counted",
        vec![DataType::Boolean],
        DataType::Boolean,
        Volatility::Volatile,
        Arc::new(move |args: &[ColumnarValue]| {
            let rows = match &args[0] {
                ColumnarValue::Array(array) => array.len(),
                ColumnarValue::Scalar(_) => 1,
            };
            counter.fetch_add(rows, Ordering::SeqCst);
            Ok(args[0].clone())
        }),
    ));
    run_statements(
        &ctx,
        &[
            "CREATE TABLE pair_outer(k INT, v INT) AS VALUES (1, NULL)",
            "CREATE TABLE pair_inner(k INT, v INT) AS VALUES (1, NULL)",
        ],
    )
    .await;
    // The filter is false for the one pair, so the subquery is empty and the row stays.
    let sql = "SELECT k FROM pair_outer o WHERE v NOT IN (SELECT v FROM pair_inner i WHERE counted(i.k > o.k))";
    assert_eq!(answer(&ctx, sql).await, Ok(owned(&["1"])));
    assert_eq!(pairs.load(Ordering::SeqCst), 1);
}

/// Two calls of a volatile function are two values, so a condition
/// on one call says nothing about the compared one: not that it is not NULL, and not that
/// the comparison is true.
#[tokio::test(flavor = "multi_thread")]
async fn not_in_keeps_the_null_of_a_volatile_value() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::Int32Array;
    use arrow::datatypes::DataType;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};

    let ctx = spice_session(|_| {});
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    // NULL for the first row it gets, which is the compared value, and 1 after it.
    ctx.register_udf(create_udf(
        "null_first",
        vec![DataType::Int32],
        DataType::Int32,
        Volatility::Volatile,
        Arc::new(move |args: &[ColumnarValue]| {
            let rows = ColumnarValue::values_to_arrays(args)?[0].len();
            let values: Int32Array = (0..rows)
                .map(|_| (counter.fetch_add(1, Ordering::SeqCst) > 0).then_some(1))
                .collect();
            Ok(ColumnarValue::Array(Arc::new(values)))
        }),
    ));
    run_statements(
        &ctx,
        &[
            "CREATE TABLE null_first_outer(k INT) AS VALUES (7)",
            "CREATE TABLE null_first_inner(v INT NOT NULL, y INT) AS VALUES (1, 0), (1, -1)",
        ],
    )
    .await;
    for (sql, expected) in [
        // The subquery has rows, so NULL is not known to be outside it.
        (
            "SELECT k FROM null_first_outer o WHERE null_first(k) NOT IN (SELECT v FROM null_first_inner WHERE null_first(o.k) > y)",
            &[][..],
        ),
        // The subquery is empty, so even NULL is not in it.
        (
            "SELECT k FROM null_first_outer o WHERE null_first(k) NOT IN (SELECT y FROM null_first_inner WHERE null_first(o.k) = y)",
            &["7"][..],
        ),
    ] {
        calls.store(0, Ordering::SeqCst);
        assert_eq!(answer(&ctx, sql).await, Ok(owned(expected)), "{sql}");
    }
}

/// spiceai/datafusion#357. The key and the selected value of a `DISTINCT ON` are separate
/// calls of a volatile function, so the result repeated a key. `EXECUTE` copied its argument
/// to each use of the parameter, so `$1 = $1` was false.
#[tokio::test(flavor = "multi_thread")]
async fn a_volatile_function_that_would_be_copied_is_refused() {
    let ctx = spice_session(|_| {});
    let error = answer(
        &ctx,
        "SELECT DISTINCT ON (b) random() < 0.5 AS b FROM generate_series(1, 100)",
    )
    .await
    .expect_err("a volatile key that is also selected must be refused");
    assert!(
        error.contains("DISTINCT ON with the same volatile function"),
        "{error}"
    );

    run_statements(&ctx, &["PREPARE same(DOUBLE) AS SELECT $1 = $1"]).await;
    let error = answer(&ctx, "EXECUTE same(random())")
        .await
        .expect_err("a volatile argument must be refused");
    assert!(error.contains("calls a volatile function"), "{error}");
    assert_eq!(
        answer(&ctx, "EXECUTE same(0.5)").await,
        Ok(owned(&["true"]))
    );
}

/// spiceai/datafusion#357. A filter that reads no column went below an aggregate, where it
/// removes input rows instead of the aggregate's rows: `count(*)` was 0 in place of no row,
/// and a volatile filter gave groups with some of their rows missing.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_without_columns_stays_above_an_aggregate() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE filtered_groups AS SELECT value % 100 AS k FROM generate_series(1, 10000)"],
    )
    .await;
    for sql in [
        "SELECT * FROM (SELECT count(*) FROM filtered_groups) WHERE random() < 0",
        "SELECT * FROM (SELECT k, count(*) FROM filtered_groups GROUP BY ROLLUP (k)) WHERE random() < 0",
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(Vec::new()), "{sql}");
    }

    // Each of the 100 groups has 100 rows, whichever groups the filter keeps.
    let counts = answer(
        &ctx,
        "SELECT c FROM (SELECT k, count(*) AS c FROM filtered_groups GROUP BY k) WHERE random() < 0.5",
    )
    .await
    .expect("the query runs");
    assert!(!counts.is_empty(), "about half of the groups are kept");
    assert!(counts.iter().all(|count| count == "100"), "{counts:?}");
}

/// spiceai/datafusion#357. A named-argument call that skips a parameter passed the next
/// argument in the place of the skipped one.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_argument_call_that_skips_a_parameter_is_refused() {
    use arrow::array::{ArrayRef, AsArray, Int64Array};
    use arrow::datatypes::{DataType, Int64Type};
    use datafusion::common::Result;
    use datafusion::logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
        Volatility,
    };

    /// `digits(a, b, c)` is `a`, `b` and `c` as the digits of one number.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Digits(Signature);

    impl ScalarUDFImpl for Digits {
        fn name(&self) -> &'static str {
            "digits"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let columns = ColumnarValue::values_to_arrays(&args.args)?;
            let digits: Int64Array = (0..columns[0].len())
                .map(|row| {
                    columns.iter().try_fold(0, |number, column| {
                        let column = column.as_primitive::<Int64Type>();
                        column.iter().nth(row)?.map(|digit| number * 10 + digit)
                    })
                })
                .collect();
            Ok(ColumnarValue::Array(std::sync::Arc::new(digits) as ArrayRef))
        }
    }

    let signature = Signature::one_of(
        vec![
            TypeSignature::Exact(vec![DataType::Int64; 2]),
            TypeSignature::Exact(vec![DataType::Int64; 3]),
        ],
        Volatility::Immutable,
    )
    .with_parameter_names(["a", "b", "c"].map(String::from).to_vec())
    .expect("parameter names");
    let ctx = spice_session(|_| {});
    ctx.register_udf(ScalarUDF::from(Digits(signature)));

    for (sql, expected) in [
        ("SELECT digits(a => 1, b => 2)", "12"),
        ("SELECT digits(c => 3, a => 1, b => 2)", "123"),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&[expected])), "{sql}");
    }
    let error = answer(&ctx, "SELECT digits(a => 1, c => 3)")
        .await
        .expect_err("the call skips `b`");
    assert!(error.contains("Missing required parameter 'b'"), "{error}");
}

/// spiceai/datafusion#357. Eager aggregation rebuilt the join of a `NOT IN` without the
/// number of its value keys, and the plan failed.
#[tokio::test(flavor = "multi_thread")]
async fn eager_aggregation_over_a_not_in_join_answers() {
    let ctx = spice_session(|config| {
        config.options_mut().optimizer.enable_eager_aggregation = true;
    });
    run_statements(
        &ctx,
        &[
            "CREATE TABLE eager_fact AS SELECT CAST(value % 3 AS INT) AS a, \
             CAST(value % 4 AS INT) AS b FROM generate_series(1, 20000)",
            "CREATE TABLE eager_dim(x INT, y INT) AS VALUES (1, 1), (NULL, 2)",
        ],
    )
    .await;
    for not_in in [
        "a NOT IN (SELECT x FROM eager_dim WHERE y = eager_fact.b)",
        "(a, b) NOT IN (SELECT x, y FROM eager_dim)",
    ] {
        let sql = format!(
            "SELECT count(*) FROM eager_fact WHERE a IN (0, 1, 2) AND b IN (0, 1, 2, 3) AND {not_in}"
        );
        // Only a pushed partial aggregate rebuilds the join.
        let plan = answer(&ctx, &format!("EXPLAIN {sql}"))
            .await
            .expect("the query plans")
            .join("\n");
        let join = plan.find("HashJoinExec").expect("the plan has a hash join");
        assert!(
            plan[join..].contains("AggregateExec"),
            "an aggregate is pushed below the join:\n{plan}"
        );
        assert_eq!(answer(&ctx, &sql).await, Ok(owned(&["13333"])), "{sql}");
    }
}

/// apache/datafusion#27066. Join reordering dropped a predicate over two cross-joined
/// inputs, and gave the keys of one join the NULL rule of another.
#[tokio::test(flavor = "multi_thread")]
async fn join_reordering_keeps_every_predicate_and_its_null_rule() {
    let ctx = spice_session(|_| {});
    for (sql, expected) in [
        (
            "SELECT k.k, b.id FROM (VALUES (1, 17, 18)) AS a(t, x, y) \
             CROSS JOIN (VALUES (0), (1)) AS k(k) \
             JOIN (VALUES (1, 17), (1, 18), (1, 19)) AS b(t, id) \
             ON a.t = b.t AND b.id = CASE k.k WHEN 0 THEN a.x ELSE a.y END",
            &["0,17", "1,18"][..],
        ),
        (
            "SELECT a.id FROM (VALUES (1, CAST(NULL AS INT)), (2, 5)) AS a(id, x) \
             JOIN (VALUES (CAST(NULL AS INT)), (5)) AS k(x) ON a.x IS NOT DISTINCT FROM k.x \
             JOIN (VALUES (1), (2)) AS b(id) ON a.id = b.id",
            &["1", "2"][..],
        ),
        (
            "SELECT a.x FROM (VALUES (CAST(NULL AS INT)), (1)) AS a(x) \
             JOIN (VALUES (CAST(NULL AS INT)), (1)) AS b(x) ON a.x IS NOT DISTINCT FROM b.x \
             WHERE a.x = b.x",
            &["1"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// apache/datafusion#27646. The `random()` of the select list was taken for the `random()`
/// that the subquery is sorted by, so the outer sort was dropped as already done.
#[tokio::test(flavor = "multi_thread")]
async fn a_sort_by_a_volatile_column_is_not_taken_for_an_earlier_one() {
    let ctx = spice_session(|_| {});
    let rows: Vec<f64> = answer(
        &ctx,
        "SELECT r FROM (SELECT random() AS r, v FROM (SELECT value AS v \
         FROM generate_series(1, 1000) ORDER BY random() LIMIT 500)) ORDER BY r",
    )
    .await
    .expect("the query runs")
    .iter()
    .map(|row| row.parse().expect("a number"))
    .collect();
    assert_eq!(rows.len(), 500);
    assert!(rows.is_sorted(), "{rows:?}");
}

/// apache/datafusion#27067. The bytes of a nested field that the table declares as text
/// became a string without a check that they are UTF-8.
#[tokio::test(flavor = "multi_thread")]
async fn nested_parquet_bytes_read_as_text_are_checked() {
    let dir = tempfile::tempdir().expect("temporary directory");
    // Spice's own dialect, `PostgreSQL`, has no type for a struct.
    let ctx = spice_session(|config| {
        config.options_mut().sql_parser.dialect = datafusion::config::Dialect::Generic;
    });
    for (table, bytes) in [("valid", "6F6E65"), ("invalid", "FF")] {
        let file = dir.path().join(format!("{table}.parquet"));
        write_parquet(
            &ctx,
            &format!("SELECT [X'{bytes}'] AS l, named_struct('value', X'{bytes}') AS s"),
            &file,
        )
        .await;
        create_parquet_table(
            &ctx,
            &format!("{table}_text(l VARCHAR[], s STRUCT<value VARCHAR>)"),
            &file,
        )
        .await;
    }
    assert_eq!(
        answer(&ctx, "SELECT l, s FROM valid_text").await,
        Ok(owned(&["[one],{value: one}"]))
    );
    for column in ["l", "s"] {
        let error = answer(&ctx, &format!("SELECT {column} FROM invalid_text"))
            .await
            .expect_err("0xFF is not UTF-8");
        assert!(error.contains("non UTF-8 data"), "{column}: {error}");
    }
}

/// spiceai/datafusion#365. The outer window is reversed to reuse the order of the inner
/// one, and its `lag` then looks ahead. The sort below kept too few rows for that, so
/// the answer was 3.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_below_a_reversed_window_keeps_the_rows_it_reads() {
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    run_statements(
        &ctx,
        &["CREATE TABLE stacked_windows(a INT) AS VALUES (3), (1), (4), (2), (5)"],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT a, lag(m, 2) OVER (ORDER BY a DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             FROM (SELECT a, max(a) OVER (ORDER BY a ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) \
             AS m FROM stacked_windows) ORDER BY a LIMIT 1"
        )
        .await,
        Ok(owned(&["1,4"]))
    );
}

/// spiceai/datafusion#363. A file declares that it is sorted by `a`, but only the rows of
/// each row group are. The order of the row groups has to come from their bounds, and the
/// bounds of a float column cannot show it, because they leave out NaN.
#[tokio::test(flavor = "multi_thread")]
async fn a_parquet_file_with_unordered_row_groups_is_sorted() {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::metadata::SortingColumn;
    use datafusion::parquet::file::properties::WriterProperties;

    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|_| {});
    let integers = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let floats = |values: Vec<f64>| Arc::new(Float64Array::from(values)) as ArrayRef;
    for (table, row_groups, expected) in [
        (
            "sorted_integers",
            [integers(vec![1, 4]), integers(vec![2, 3])],
            &["1", "2", "3", "4"],
        ),
        (
            "sorted_floats",
            [floats(vec![1.0, f64::NAN]), floats(vec![2.0, 3.0])],
            &["1.0", "2.0", "3.0", "NaN"],
        ),
    ] {
        let path = dir.path().join(format!("{table}.parquet"));
        let row_groups = row_groups
            .map(|column| RecordBatch::try_from_iter([("a", column)]).expect("build a row group"));
        let properties = WriterProperties::builder()
            .set_sorting_columns(Some(vec![SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false,
            }]))
            .build();
        let file = std::fs::File::create(&path).expect("create the file");
        let mut writer = ArrowWriter::try_new(file, row_groups[0].schema(), Some(properties))
            .expect("open the writer");
        for row_group in &row_groups {
            writer.write(row_group).expect("write a row group");
            writer.flush().expect("end the row group");
        }
        writer.close().expect("close the file");
        create_parquet_table(&ctx, table, &path).await;
        assert_eq!(
            answer(&ctx, &format!("SELECT a FROM {table} ORDER BY a")).await,
            Ok(owned(expected)),
            "{table}"
        );
    }
}

/// apache/datafusion#27079. The inner `LIMIT` picks its rows in the order of the subquery. A
/// sort or a filter that was pushed below it, into the scan, changed which rows those are.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_in_a_subquery_picks_its_rows_before_an_outer_sort_or_filter() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|_| {});
    let sorted_file = dir.path().join("sorted.parquet");
    run_statements(
        &ctx,
        &[
            &format!(
                "COPY (SELECT value AS s, value * 10 AS x FROM generate_series(1, 12) ORDER BY s) \
                 TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' '3')",
                sorted_file.display()
            ),
            "CREATE TABLE outside_the_limit(k BIGINT) AS VALUES (7), (8)",
            // Keeps the limited scan on the probe side, which gets the join's filter.
            "SET datafusion.optimizer.join_reordering = false",
        ],
    )
    .await;
    create_parquet_table(&ctx, "sorted_file", &sorted_file).await;
    for (sql, expected) in [
        (
            "SELECT s FROM (SELECT * FROM sorted_file ORDER BY s LIMIT 3) ORDER BY s DESC",
            &["3", "2", "1"][..],
        ),
        (
            "SELECT s FROM (SELECT * FROM sorted_file ORDER BY s LIMIT 3) ORDER BY x DESC LIMIT 1",
            &["3"][..],
        ),
        (
            "SELECT i.s FROM outside_the_limit JOIN (SELECT s FROM sorted_file ORDER BY s LIMIT 3) i \
             ON outside_the_limit.k = i.s",
            &[][..],
        ),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(expected)), "{sql}");
    }
}

/// A source whose rows are sorted by `v` in each partition, which it says only when it is
/// asked for that order. It leaves a limit to the plan above it.
mod sorted_leaf {
    use std::sync::Arc;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{Result, Statistics, stats::Precision};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
    use datafusion::physical_plan::execution_plan::LimitBehavior;
    use datafusion::physical_plan::statistics::StatisticsArgs;
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SortOrderPushdownResult,
    };

    #[derive(Debug)]
    pub(super) struct SortedLeaf {
        rows: Arc<dyn ExecutionPlan>,
        properties: Arc<PlanProperties>,
        only_counts_rows: bool,
    }

    pub(super) fn order() -> LexOrdering {
        LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(Column::new("v", 0)))])
    }

    /// `partitions` partitions of four rows each.
    pub(super) fn sorted_leaf(partitions: i64) -> Arc<dyn ExecutionPlan> {
        Arc::new(leaf(partitions, false))
    }

    /// One partition of four rows, with statistics that have no entry for the column.
    pub(super) fn leaf_without_column_statistics() -> Arc<dyn ExecutionPlan> {
        Arc::new(leaf(1, true))
    }

    fn leaf(partitions: i64, only_counts_rows: bool) -> SortedLeaf {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batches: Vec<Vec<RecordBatch>> = (0..partitions)
            .map(|partition| {
                let values = Int64Array::from_iter_values((0..4).map(|row| row * 10 + partition));
                vec![
                    RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)])
                        .expect("build a partition"),
                ]
            })
            .collect();
        let rows =
            MemorySourceConfig::try_new_exec(&batches, schema, None).expect("build the source");
        let properties = Arc::clone(rows.properties());
        SortedLeaf {
            rows,
            properties,
            only_counts_rows,
        }
    }

    impl DisplayAs for SortedLeaf {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "SortedLeaf")
        }
    }

    impl ExecutionPlan for SortedLeaf {
        fn name(&self) -> &'static str {
            "SortedLeaf"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn statistics_from_inputs(
            &self,
            _: &[Arc<Statistics>],
            _: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            let mut statistics = Statistics::new_unknown(&self.schema());
            if self.only_counts_rows {
                statistics.num_rows = Precision::Inexact(4);
                statistics.column_statistics.clear();
            }
            Ok(Arc::new(statistics))
        }

        fn limit_behavior(&self) -> LimitBehavior {
            LimitBehavior::MoveToInput
        }

        fn try_pushdown_sort(
            &self,
            requested: &[PhysicalSortExpr],
        ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
            if requested != order().as_ref() {
                return Ok(SortOrderPushdownResult::Unsupported);
            }
            let mut properties = self.properties.as_ref().clone();
            properties.eq_properties.add_ordering(order());
            Ok(SortOrderPushdownResult::Exact {
                inner: Arc::new(Self {
                    rows: Arc::clone(&self.rows),
                    properties: Arc::new(properties),
                    only_counts_rows: self.only_counts_rows,
                }),
            })
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.rows.execute(partition, context)
        }
    }
}

/// spiceai/datafusion#121. A source can report statistics for fewer columns than it has. The
/// others count as unknown in a filter, a join and the bounds of a grouped column.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_without_column_statistics_can_be_filtered_joined_and_grouped() {
    use std::sync::Arc;

    use datafusion::common::{ColumnStatistics, JoinType, NullEquality, Result};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::physical_plan::{ExecutionPlan, collect};

    let leaf = sorted_leaf::leaf_without_column_statistics;
    let v = || Arc::new(Column::new("v", 0)) as Arc<dyn PhysicalExpr>;
    let with_v = |op, value: i64| Arc::new(BinaryExpr::new(v(), op, lit(value)));
    let filter = || -> Result<Arc<dyn ExecutionPlan>> {
        let filter = FilterExec::try_new(with_v(Operator::Eq, 10), leaf())?;
        Ok(Arc::new(filter))
    };
    let join = || -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(HashJoinExec::try_new(
            leaf(),
            leaf(),
            vec![(v(), v())],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    };
    // `v` is not the first key, because the estimate of the number of groups stops at a
    // computed key and otherwise reads the missing entry too, which the patch does not cover.
    let group = || -> Result<Arc<dyn ExecutionPlan>> {
        let keys = vec![
            (with_v(Operator::Plus, 1) as _, "next".to_string()),
            (v(), "v".to_string()),
        ];
        let keys = PhysicalGroupBy::new_single(keys);
        let (input, schema) = (leaf(), leaf().schema());
        let mode = AggregateMode::Single;
        let group = AggregateExec::try_new(mode, keys, vec![], vec![], input, schema)?;
        Ok(Arc::new(group))
    };
    // The source has the rows 0, 10, 20 and 30. Only the aggregate has to describe its columns.
    for (plan, expected, described) in [(filter(), 1, 0), (join(), 4, 0), (group(), 4, 2)] {
        let plan = plan.expect("build the plan");
        let statistics = StatisticsContext::new()
            .compute(plan.as_ref(), &StatisticsArgs::new())
            .expect("estimate the plan");
        let columns = &statistics.column_statistics;
        assert!(columns.len() >= described, "{}", plan.name());
        for column in columns {
            assert_eq!(*column, ColumnStatistics::new_unknown(), "{}", plan.name());
        }
        let batches = collect(plan, SessionContext::new().task_ctx())
            .await
            .expect("the plan runs");
        let rows: usize = batches
            .iter()
            .map(arrow::array::RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, expected);
    }
}

/// apache/datafusion#27892. A limit above a leaf that says it passes limits to its input was
/// dropped, because a leaf has no input.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_above_a_leaf_is_kept() {
    use std::sync::Arc;

    use datafusion::config::ConfigOptions;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
    use datafusion::physical_plan::{collect, limit::GlobalLimitExec};

    let limited = Arc::new(GlobalLimitExec::new(
        sorted_leaf::sorted_leaf(1),
        0,
        Some(3),
    ));
    let plan = LimitPushdown::new()
        .optimize(limited, &ConfigOptions::new())
        .expect("the rule runs");
    let rows: usize = collect(plan, SessionContext::new().task_ctx())
        .await
        .expect("the plan runs")
        .iter()
        .map(arrow::array::RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 3);
}

/// apache/datafusion#26736. A sort with a limit on each partition became a limit on the
/// whole input, which reads the first partition only, when the source took over the sort.
#[tokio::test(flavor = "multi_thread")]
async fn a_sort_that_the_source_takes_over_keeps_its_limit_on_each_partition() {
    use std::sync::Arc;

    use datafusion::config::ConfigOptions;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::pushdown_sort::PushdownSort;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::{ExecutionPlanProperties, collect_partitioned, displayable};

    let sort = SortExec::new(sorted_leaf::order(), sorted_leaf::sorted_leaf(4))
        .with_preserve_partitioning(true)
        .with_fetch(Some(3));
    let mut config = ConfigOptions::new();
    config.optimizer.enable_sort_pushdown = true;
    let plan = PushdownSort::new()
        .optimize(Arc::new(sort), &config)
        .expect("the rule runs");
    let text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(!text.contains("SortExec"), "the source sorts:\n{text}");
    assert_eq!(plan.output_partitioning().partition_count(), 4, "{text}");
    let rows: Vec<usize> = collect_partitioned(plan, SessionContext::new().task_ctx())
        .await
        .expect("the plan runs")
        .iter()
        .map(|batches| {
            batches
                .iter()
                .map(arrow::array::RecordBatch::num_rows)
                .sum()
        })
        .collect();
    assert_eq!(rows, [3, 3, 3, 3], "{text}");
}

/// Sends a physical plan through the encoding that a cluster uses between its processes.
fn sent_to_another_process(
    ctx: &SessionContext,
    plan: std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan> {
    let bytes = physical_plan_to_bytes(plan).expect("encode the plan");
    physical_plan_from_bytes(&bytes, &ctx.task_ctx()).expect("decode the plan")
}

/// apache/datafusion#27207. An encoded window lost its `FILTER`, its `IGNORE NULLS` and that
/// the planner had reversed it, so another process computed other values.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_sent_to_another_process_returns_the_same_values() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("w.parquet");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    write_parquet(
        &ctx,
        "SELECT * FROM (VALUES (1, 10), (2, CAST(NULL AS INT)), (3, 30), (4, 40)) AS t(id, v)",
        &file,
    )
    .await;
    create_parquet_table(&ctx, "sent_window", &file).await;
    for (sql, expected) in [
        (
            "SELECT id, count(v) FILTER (WHERE id > 2) OVER (ORDER BY id), \
             sum(v) FILTER (WHERE id <> 3) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
             lag(v) IGNORE NULLS OVER (ORDER BY id) FROM sent_window ORDER BY id",
            ["1,0,10,NULL", "2,0,10,10", "3,1,NULL,10", "4,2,40,30"],
        ),
        // The `lag` is reversed to reuse the order of the other windows.
        (
            "SELECT id, sum(n) OVER (ORDER BY id), lag(id) OVER (ORDER BY id DESC) \
             FROM (SELECT id, lead(id) OVER (ORDER BY id) AS n FROM sent_window) ORDER BY id",
            ["1,2,2", "2,5,3", "3,9,4", "4,9,NULL"],
        ),
    ] {
        let plan = ctx
            .sql(sql)
            .await
            .expect("the query plans")
            .create_physical_plan()
            .await
            .expect("the physical plan");
        let sent = sent_to_another_process(&ctx, plan);
        let batches = datafusion::physical_plan::collect(sent, ctx.task_ctx())
            .await
            .expect("the decoded plan runs");
        assert_eq!(render(&batches), Ok(owned(&expected)), "{sql}");
    }
}

/// spiceai/datafusion#357. An encoded scan lost the version pin of its files, so another
/// process read the object that had replaced the listed one.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_sent_to_another_process_reads_the_listed_version_of_its_file() {
    use std::sync::Arc;

    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::object_store::ObjectStoreUrl;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::async_reader::ObjectVersionType;
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};

    let batch = |value: i64| {
        arrow::array::record_batch!(("v", Int64, [value])).expect("build the file's batch")
    };
    let file = |value: i64| {
        let batch = batch(value);
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), None).expect("open the writer");
        writer.write(&batch).expect("write the batch");
        writer.close().expect("close the file");
        bytes
    };
    let path = Path::from("t.parquet");
    let url = ObjectStoreUrl::parse("memory://pins").expect("a store URL");
    for pin in [None, Some(ObjectVersionType::ETag)] {
        let store = Arc::new(InMemory::new());
        let ctx = spice_session(|_| {});
        ctx.register_object_store(url.as_ref(), Arc::clone(&store) as _);
        store
            .put(&path, file(1).into())
            .await
            .expect("write the listed version");
        let listed = store.head(&path).await.expect("list the file");
        let scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                url.clone(),
                Arc::new(ParquetSource::new(batch(1).schema())),
            )
            .with_file_group(FileGroup::new(vec![PartitionedFile::new_from_meta(listed)]))
            .with_object_versioning_type(pin.clone())
            .build(),
        );
        let sent = sent_to_another_process(&ctx, scan);
        store
            .put(&path, file(2).into())
            .await
            .expect("replace the file");
        let read = datafusion::physical_plan::collect(sent, ctx.task_ctx()).await;
        if pin.is_some() {
            let error = read.expect_err("the listed version is gone").to_string();
            assert!(error.contains("precondition"), "{error}");
        } else {
            let read = read.expect("a scan without a pin reads the current object");
            assert_eq!(render(&read), Ok(owned(&["2"])));
        }
    }
}

/// spiceai/datafusion#357. The version that a listing gives a file, and the pin on it, reach
/// the process that reads the file.
#[test]
fn a_scan_sent_to_another_process_keeps_the_version_id_of_its_file() {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::object_store::ObjectStoreUrl;
    use datafusion::datasource::physical_plan::{
        FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource,
    };
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::parquet::arrow::async_reader::ObjectVersionType;

    let mut listed = PartitionedFile::new("t.parquet", 1);
    listed.object_meta.version = Some("v7".to_string());
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let scan = DataSourceExec::from_data_source(
        FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_file_group(FileGroup::new(vec![listed]))
        .with_object_versioning_type(Some(ObjectVersionType::Version))
        .build(),
    );
    let sent = sent_to_another_process(&spice_session(|_| {}), scan);
    let sent = sent
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
        .expect("a file scan");
    let file = &sent.file_groups[0].files()[0];
    assert_eq!(file.object_meta.version.as_deref(), Some("v7"));
    assert_eq!(
        sent.object_versioning_type,
        Some(ObjectVersionType::Version)
    );
}

/// spiceai/datafusion#361. The bounds of a file that stores a column as another type than
/// the table show the order of the files. The names here are in the reverse order of the
/// rows, so without them `ORDER BY` returned the rows in the order of the names.
#[tokio::test(flavor = "multi_thread")]
async fn sorted_parquet_files_that_store_another_type_are_read_in_order() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    for (file, values) in [("0", "(3), (4)"), ("1", "(1), (2)")] {
        write_parquet(
            &ctx,
            &format!("SELECT CAST(b AS INT) AS b FROM (VALUES {values}) AS t(b)"),
            &dir.path().join(format!("{file}.parquet")),
        )
        .await;
    }
    create_parquet_table(
        &ctx,
        "sorted_files(b BIGINT) WITH ORDER (b ASC)",
        dir.path(),
    )
    .await;
    assert_eq!(
        answer(&ctx, "SELECT b FROM sorted_files ORDER BY b").await,
        Ok(owned(&["1", "2", "3", "4"]))
    );
    assert_eq!(
        answer(&ctx, "SELECT b FROM sorted_files ORDER BY b LIMIT 1").await,
        Ok(owned(&["1"]))
    );
}

/// The rows of each row group of a Parquet file.
fn rows_by_row_group(path: &Path) -> Vec<Vec<String>> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let reader = || {
        let file = std::fs::File::open(path).expect("open the file");
        ParquetRecordBatchReaderBuilder::try_new(file).expect("read the footer")
    };
    (0..reader().metadata().num_row_groups())
        .map(|row_group| {
            let batches = reader()
                .with_row_groups(vec![row_group])
                .build()
                .expect("open the row group")
                .collect::<Result<Vec<_>, _>>()
                .expect("read the row group");
            render(&batches).expect("render the rows")
        })
        .collect()
}

/// Writes the footer of a Parquet file again, with `statistics` for the first column of each
/// row group.
fn replace_statistics(
    path: &Path,
    statistics: &[datafusion::parquet::file::statistics::Statistics],
) {
    use datafusion::parquet::file::metadata::{ParquetMetaDataReader, ParquetMetaDataWriter};

    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&std::fs::File::open(path).expect("open the file"))
        .expect("read the footer");
    assert_eq!(metadata.num_row_groups(), statistics.len());
    let row_groups = metadata
        .row_groups()
        .iter()
        .zip(statistics)
        .map(|(row_group, statistics)| {
            let column = row_group.column(0).clone().into_builder();
            let column = column.set_statistics(statistics.clone()).build()?;
            let row_group = row_group.clone().into_builder();
            row_group.set_column_metadata(vec![column]).build()
        })
        .collect::<Result<Vec<_>, _>>()
        .expect("replace the statistics");
    let metadata = metadata.into_builder().set_row_groups(row_groups).build();
    // The file ends with the footer, its length in four bytes, and `PAR1`.
    let mut file = std::fs::read(path).expect("read the file");
    let (_, end) = file.split_at(file.len() - 8);
    let length = u32::from_le_bytes(end[..4].try_into().expect("four bytes"));
    file.truncate(file.len() - 8 - usize::try_from(length).expect("a footer length"));
    ParquetMetaDataWriter::new(&mut file, &metadata)
        .finish()
        .expect("write the footer");
    std::fs::write(path, &file).expect("write the file");
}

/// apache/datafusion#27546. A row group whose footer has no null count was read as one
/// without NULLs, so `IS NULL` skipped it. Only a parquet-rs writer before 53.1.0 leaves
/// out a count of zero.
#[tokio::test(flavor = "multi_thread")]
async fn a_parquet_file_without_null_counts_keeps_its_nulls() {
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
    use datafusion::parquet::file::statistics::Statistics;

    let row_groups = [
        (vec![Some(0), Some(1), Some(2)], (0, 2)),
        (vec![None, Some(100), Some(101)], (100, 101)),
    ];
    let properties = WriterProperties::builder()
        .set_created_by("a writer without null counts".to_string())
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(true)
        .build();
    let batches = row_groups.clone().map(|(values, _)| {
        arrow::array::RecordBatch::try_from_iter_with_nullable([(
            "v",
            std::sync::Arc::new(arrow::array::Int64Array::from(values)) as arrow::array::ArrayRef,
            true,
        )])
        .expect("build a row group")
    });
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("no_counts.parquet");
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).expect("create the file"),
        batches[0].schema(),
        Some(properties),
    )
    .expect("open the writer");
    for batch in &batches {
        writer.write(batch).expect("write a row group");
        writer.flush().expect("end the row group");
    }
    writer.close().expect("close the file");

    let without_counts = row_groups
        .map(|(_, (min, max))| Statistics::int64(Some(min), Some(max), None, None, false));
    replace_statistics(&path, &without_counts);
    let ctx = spice_session(|_| {});
    create_parquet_table(&ctx, "no_counts", &path).await;
    for (sql, expected) in [
        ("SELECT v FROM no_counts WHERE v IS NULL", "NULL"),
        ("SELECT count(v) FROM no_counts", "5"),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&[expected])), "{sql}");
    }
}

/// spiceai/datafusion#357. A nested loop join refused the batches of a source that sends
/// another nullability, metadata or column name than it declares. It still refuses a NULL
/// in a column that is declared without one, also when a dictionary holds it, because the
/// planner answers `IS NULL` from the declaration.
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_loop_join_reads_what_a_remote_source_sends() {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, DictionaryArray, Int32Array, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
    use datafusion::catalog::streaming::StreamingTable;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::PartitionStream;

    #[derive(Debug)]
    struct Remote {
        declared: SchemaRef,
        sent: RecordBatch,
    }

    impl PartitionStream for Remote {
        fn schema(&self) -> &SchemaRef {
            &self.declared
        }
        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.declared),
                futures::stream::iter([Ok(self.sent.clone())]),
            ))
        }
    }

    let ctx = spice_session(|_| {});
    let register = |table: &str, declared: Field, sent: Field, ids: ArrayRef| {
        let declared = Arc::new(Schema::new(vec![declared]));
        let sent = RecordBatch::try_new(Arc::new(Schema::new(vec![sent])), vec![ids])
            .expect("build the remote batch");
        let remote = Arc::new(Remote {
            declared: Arc::clone(&declared),
            sent,
        });
        let table_provider =
            StreamingTable::try_new(declared, vec![remote]).expect("build the remote table");
        ctx.register_table(table, Arc::new(table_provider))
            .expect("register the remote table");
    };
    register(
        "remote_ids",
        Field::new("id", DataType::Int64, true),
        Field::new("ID", DataType::Int64, false)
            .with_metadata(HashMap::from([("note".to_string(), "remote".to_string())])),
        Arc::new(Int64Array::from(vec![1, 2, 3])),
    );
    for (sql, expected) in [
        (
            "SELECT count(*) FROM remote_ids WHERE EXISTS (SELECT 1 FROM remote_ids WHERE id > 2)",
            "3",
        ),
        (
            "SELECT count(*) FROM remote_ids WHERE id > ALL (SELECT id FROM remote_ids WHERE id < 3)",
            "1",
        ),
        (
            "SELECT count(*) FROM remote_ids a JOIN remote_ids b ON a.id < b.id",
            "3",
        ),
    ] {
        let plan = answer(&ctx, &format!("EXPLAIN {sql}"))
            .await
            .expect("the query plans")
            .join("\n");
        assert!(plan.contains("NestedLoopJoinExec"), "{sql}:\n{plan}");
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&[expected])), "{sql}");
    }

    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64));
    let null_in_dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![0, 1]),
        Arc::new(Int64Array::from(vec![Some(1), None])),
    )
    .expect("build the dictionary");
    register(
        "remote_nulls",
        Field::new("id", dictionary.clone(), false),
        Field::new("id", dictionary, true),
        Arc::new(null_in_dictionary),
    );
    let error = answer(
        &ctx,
        "SELECT count(*) FROM remote_nulls a JOIN remote_nulls b ON a.id < b.id",
    )
    .await
    .expect_err("the column is declared without NULLs");
    assert!(error.contains("non-nullable"), "{error}");
}

/// apache/datafusion#28049. `s['inner']` read every leaf of `s`, `pad` included.
#[tokio::test(flavor = "multi_thread")]
async fn a_struct_field_of_a_parquet_struct_reads_only_its_leaves() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("struct.parquet");
    let ctx = spice_session(|_| {});
    write_parquet(
        &ctx,
        "SELECT named_struct('inner', named_struct('a', id, 'b', 'b' || id), \
         'pad', repeat('p', 100) || id) AS s FROM (VALUES (1), (2), (3)) AS t(id)",
        &file,
    )
    .await;
    create_parquet_table(&ctx, "nested", &file).await;
    assert_eq!(
        sorted_answer(&ctx, "SELECT s['inner'] FROM nested").await,
        Ok(owned(&["{a: 1, b: b1}", "{a: 2, b: b2}", "{a: 3, b: b3}"]))
    );
    let bytes_read = async |column: &str| -> usize {
        let plan = ctx
            .sql(&format!("SELECT {column} FROM nested"))
            .await
            .expect("the query plans")
            .create_physical_plan()
            .await
            .expect("the physical plan");
        datafusion::physical_plan::collect(std::sync::Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("the query runs");
        let mut scan = &plan;
        while let Some(input) = scan.children().first() {
            scan = input;
        }
        scan.metrics()
            .and_then(|metrics| metrics.sum_by_name("bytes_scanned"))
            .expect("the scan counts its bytes")
            .as_usize()
    };
    let (whole, inner) = (bytes_read("s").await, bytes_read("s['inner']").await);
    assert!(
        0 < inner && inner < whole,
        "`s['inner']` read {inner} bytes and `s` {whole}"
    );
}

/// apache/datafusion#28231. The slices of one list array share its values, and the build side
/// of a hash join reserved all of them for each slice. The lists here hold 0.5 MiB; counted
/// once for each of the 64 slices they are 32 MiB, more than the limit.
#[tokio::test(flavor = "multi_thread")]
async fn a_hash_join_reserves_the_values_of_a_sliced_list_once() {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, ListArray, RecordBatch};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field};
    use datafusion::datasource::MemTable;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    let (slices, rows_per_slice, values_per_row) = (64_usize, 128_usize, 8_usize);
    let rows = slices * rows_per_slice;
    let numbers = |count: usize| {
        Int64Array::from_iter_values(0..i64::try_from(count).expect("the count fits"))
    };
    let lists = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int64, false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(values_per_row, rows)),
        Arc::new(numbers(rows * values_per_row)),
        None,
    );
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(numbers(rows)) as ArrayRef),
        ("l", Arc::new(lists) as ArrayRef),
    ])
    .expect("build the lists");
    let pieces = (0..slices)
        .map(|slice| batch.slice(slice * rows_per_slice, rows_per_slice))
        .collect();
    let table = MemTable::try_new(batch.schema(), vec![pieces]).expect("build the table");

    let mut config = get_df_default_config();
    config.options_mut().execution.target_partitions = 1;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(8 * 1024 * 1024, 1.0)
        .build_arc()
        .expect("build the runtime");
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    ctx.register_table("lists", Arc::new(table))
        .expect("register the lists");
    run_statements(
        &ctx,
        &["CREATE TABLE probe AS SELECT value AS id FROM generate_series(0, 99999)"],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT count(*), sum(array_length(l)) FROM probe JOIN lists ON probe.id = lists.id"
        )
        .await,
        Ok(owned(&["8192,65536"]))
    );
}

/// spiceai/datafusion#315. `avg` over `Decimal256` near its 76 digits is right or
/// an error. The running sum has no wider type to grow into, and one that wraps
/// silently gives twelve copies of a 76-digit value an average below one. The
/// averages here are worked out by hand, and none depends on the order of the rows.
#[tokio::test(flavor = "multi_thread")]
async fn avg_of_wide_decimals_is_exact_or_an_error() {
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    let max = "9".repeat(76);

    // 12 * d is 2^256 + 8, so a sum that wraps is left with 8.
    let d = "9649340769776349618630915417390658987772498722136713669954798667326094136662";
    for sql in [
        format!("SELECT avg(CAST('{d}' AS DECIMAL(76, 0))) FROM generate_series(1, 12)"),
        format!(
            "SELECT avg(CAST('{d}' AS DECIMAL(76, 0))) FROM generate_series(1, 12) AS s(v) \
             GROUP BY v > 0"
        ),
    ] {
        let error = answer(&ctx, &sql)
            .await
            .expect_err("the sum does not fit the widest decimal");
        assert!(
            error.contains("overflow in avg"),
            "another error than the overflow: {error}"
        );
    }

    // Six maximums carry the sum past the type and five negated ones bring it
    // back, so the average is one maximum over eleven rows: (10^76 - 1) / 11.
    let one_eleventh = "90".repeat(37) + "9";
    assert_eq!(
        answer(
            &ctx,
            &format!(
                "SELECT avg(CASE WHEN v <= 6 THEN CAST('{max}' AS DECIMAL(76, 0)) \
                 ELSE CAST('-{max}' AS DECIMAL(76, 0)) END) FROM generate_series(1, 11) AS s(v)"
            )
        )
        .await,
        Ok(vec![one_eleventh])
    );

    // The sum of six fits, but not once it is scaled up by the four digits an
    // average adds, so the division has to come first.
    let max = "9".repeat(72);
    assert_eq!(
        answer(
            &ctx,
            &format!("SELECT avg(CAST('{max}' AS DECIMAL(72, 0))) FROM generate_series(1, 6)")
        )
        .await,
        Ok(vec![format!("{max}.0000")])
    );

    // The scale stays at 10: four more digits would leave too few for the integer part.
    assert_eq!(
        answer(
            &ctx,
            "SELECT avg(d) FROM (VALUES \
             (CAST('1234567890123456789012345678901234567890123456789012345678901234.5678901234' \
              AS DECIMAL(76, 10))), (CAST('2.25' AS DECIMAL(76, 10)))) AS s(d)"
        )
        .await,
        Ok(owned(&[
            "617283945061728394506172839450617283945061728394506172839450618.4089450617"
        ]))
    );
}

/// spiceai/datafusion#315. `avg(DISTINCT …)` adds up its values in code of its own,
/// and a sliding window also takes out the values that leave its frame.
#[tokio::test(flavor = "multi_thread")]
async fn distinct_and_sliding_avg_of_wide_decimals_are_exact_or_an_error() {
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });

    // The twelve values d - 1 to d - 12 add up to 2^256 - 70, so a sum that wraps
    // is left with -70. The second aggregate keeps the distinct sum from being
    // planned as a GROUP BY.
    let d = "9649340769776349618630915417390658987772498722136713669954798667326094136662";
    let distinct = answer(
        &ctx,
        &format!(
            "SELECT avg(DISTINCT CAST('{d}' AS DECIMAL(76, 0)) - v), count(DISTINCT v % 4) \
             FROM generate_series(1, 12) AS s(v)"
        ),
    )
    .await;
    let error = distinct.expect_err("the sum does not fit the widest decimal");
    assert!(
        error.contains("overflow in avg"),
        "another error than the overflow: {error}"
    );

    // Five maximums fit the type and six do not. The frame holds at most five, but
    // the row that enters it is added before the one that leaves is taken out.
    let max = "9".repeat(76);
    assert_eq!(
        answer(
            &ctx,
            &format!(
                "SELECT avg(CAST('{max}' AS DECIMAL(76, 0))) OVER \
                 (ORDER BY v ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) \
                 FROM generate_series(1, 7) AS s(v)"
            )
        )
        .await,
        Ok(vec![max; 7])
    );
}

/// spiceai/datafusion#162. A file overwritten by one of the same size keeps its
/// modification time when both writes fall in the store's timestamp granularity,
/// and only its version or `ETag` says that it changed. Unpatched, the second file
/// is read with the first one's footer and statistics, so `min` and `max` are the
/// old file's and the filter prunes every row. A local file's `ETag` holds its
/// inode, on Unix only.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_overwritten_with_the_same_size_and_time_is_read_with_its_own_statistics() {
    use std::fs::File;
    use std::time::{Duration, SystemTime};

    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|_| {});
    let modified = SystemTime::UNIX_EPOCH + Duration::from_hours(500_000);
    let mut sizes = Vec::new();
    for (name, first) in [("old", 1), ("new", 1_000_001)] {
        let path = dir.path().join(name).with_extension("parquet");
        run_statements(
            &ctx,
            &[&format!(
                "COPY (SELECT value AS a FROM generate_series({first}, {})) TO '{}' \
                 STORED AS PARQUET OPTIONS ('format.compression' 'uncompressed')",
                first + 999,
                path.display()
            )],
        )
        .await;
        let file = File::options()
            .write(true)
            .open(&path)
            .expect("the written file opens");
        file.set_modified(modified)
            .expect("the modification time is set");
        sizes.push(file.metadata().expect("file metadata").len());
    }
    assert_eq!(sizes[0], sizes[1], "the guard needs two files of one size");

    let path = dir.path().join("old.parquet");
    run_statements(
        &ctx,
        &[&format!(
            "CREATE EXTERNAL TABLE overwritten STORED AS PARQUET LOCATION '{}'",
            path.display()
        )],
    )
    .await;
    let bounds = "SELECT min(a), max(a) FROM overwritten";
    let filtered = "SELECT count(*) FROM overwritten WHERE a > 1000500";
    assert_eq!(answer(&ctx, bounds).await, Ok(owned(&["1,1000"])));
    assert_eq!(answer(&ctx, filtered).await, Ok(owned(&["0"])));

    // The file moved into place is another inode, which its `ETag` holds.
    std::fs::rename(dir.path().join("new.parquet"), &path).expect("the file is replaced");
    assert_eq!(
        (answer(&ctx, bounds).await, answer(&ctx, filtered).await),
        (Ok(owned(&["1000001,1001000"])), Ok(owned(&["500"]))),
        "the values 1000001 to 1001000 that the file holds now"
    );
}

/// spiceai/datafusion#162. Where the store gives an object a version, the version
/// decides whether a cached footer still describes it, whatever the `ETag` says.
#[test]
fn a_cached_footer_is_dropped_when_the_objects_version_changes() {
    use datafusion::common::HashMap;
    use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadata};
    use object_store::ObjectMeta;
    use std::any::Any;
    use std::sync::Arc;

    struct Footer;
    impl FileMetadata for Footer {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn memory_size(&self) -> usize {
            0
        }
        fn extra_info(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    let object = |version: &str, e_tag: &str| ObjectMeta {
        location: "t.parquet".into(),
        last_modified: chrono::DateTime::UNIX_EPOCH,
        size: 1,
        e_tag: Some(e_tag.to_string()),
        version: Some(version.to_string()),
    };
    let cached = CachedFileMetadataEntry::new(object("v1", "e1"), Arc::new(Footer));
    assert!(cached.is_valid_for(&object("v1", "e1")), "the same object");
    assert!(cached.is_valid_for(&object("v1", "e2")), "the same version");
    assert!(!cached.is_valid_for(&object("v2", "e1")), "another version");
}

/// spiceai/datafusion#160. A sort is pushed through a projection only when its key
/// has both the name and the position of an output. A key with the position its
/// column had before the projection names one output and points at another, and
/// unpatched the scan is asked for the order of that other column.
#[tokio::test(flavor = "multi_thread")]
async fn a_sort_key_with_a_stale_position_is_not_pushed_through_a_projection() {
    use datafusion::common::config::ConfigOptions;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_expr::expressions::{Column, col};
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::pushdown_sort::PushdownSort;
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use std::sync::Arc;

    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("t.parquet");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    write_parquet(
        &ctx,
        "SELECT value AS a, 10 - value AS b FROM generate_series(1, 9)",
        &path,
    )
    .await;
    run_statements(
        &ctx,
        &[&format!(
            "CREATE EXTERNAL TABLE sorted_scan STORED AS PARQUET LOCATION '{}'",
            path.display()
        )],
    )
    .await;
    let scan = ctx
        .sql("SELECT a, b FROM sorted_scan")
        .await
        .expect("the scan plans")
        .create_physical_plan()
        .await
        .expect("the scan has a physical plan");
    assert!(
        scan.downcast_ref::<DataSourceExec>().is_some(),
        "the guard needs a bare scan: {}",
        displayable(scan.as_ref()).one_line()
    );

    // `b, a` over a scan of `a, b`: `a` moves from position 0 to position 1.
    let schema = scan.schema();
    let swapped = ["b", "a"].map(|name| {
        let column = col(name, &schema).expect("the scan has the column");
        (column, name.to_string())
    });
    let projection =
        Arc::new(ProjectionExec::try_new(swapped, scan).expect("the projection builds"));
    // The plan of a descending sort on `a` at `position`, before and after the rule.
    let push_down = |position: usize| {
        let key = PhysicalSortExpr::new_default(Arc::new(Column::new("a", position))).desc();
        let ordering = LexOrdering::new(vec![key]).expect("one sort key");
        let sort: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ordering, Arc::clone(&projection) as _));
        let pushed = PushdownSort::new()
            .optimize(Arc::clone(&sort), &ConfigOptions::new())
            .expect("the rule runs");
        [sort, pushed].map(|plan| displayable(plan.as_ref()).indent(true).to_string())
    };

    let [before, after] = push_down(1);
    assert!(
        !before.contains("sort_order_for_reorder=[a@0 DESC")
            && after.contains("sort_order_for_reorder=[a@0 DESC"),
        "a key at its column's position asks the scan for the order of `a`:\n{after}"
    );
    let [before, after] = push_down(0);
    assert_eq!(after, before, "a stale key leaves the plan as it is");
}

/// `fact` has 100 rows of 1.25 for each `fk` from 0 to 99 and `dim` one name for
/// each. The filter tells the cost gate of eager aggregation that two groups are
/// left, so it sums below the join.
async fn eager_aggregation_session() -> SessionContext {
    let ctx = spice_session(|config| {
        let options = config.options_mut();
        options.execution.target_partitions = 4;
        options.optimizer.enable_eager_aggregation = true;
    });
    run_statements(
        &ctx,
        &[
            "CREATE TABLE fact AS SELECT CAST(value % 100 AS INT) AS fk, \
             CAST(1.25 AS DECIMAL(6, 2)) AS amount FROM generate_series(1, 10000)",
            "CREATE TABLE dim AS SELECT CAST(value AS INT) AS dk, concat('n', value) AS name \
             FROM generate_series(0, 99)",
        ],
    )
    .await;
    let plan = answer(&ctx, &format!("EXPLAIN {}", eager_sum("d.name")))
        .await
        .expect("the query plans")
        .join("\n");
    assert!(
        plan.contains("aggr=[__eager_p0_0]"),
        "the guard needs a sum that is pushed below the join:\n{plan}"
    );
    ctx
}

fn eager_sum(group_by: &str) -> String {
    format!(
        "SELECT d.name, sum(f.amount) FROM fact f JOIN dim d ON f.fk = d.dk \
         WHERE f.fk IN (1, 2) GROUP BY {group_by}"
    )
}

/// Eager aggregation leaves an aggregate with grouping sets alone. The aggregate it
/// writes above the join has one plain grouping, so the subtotals and the grouping
/// id are gone, and the query fails or answers without them.
#[tokio::test(flavor = "multi_thread")]
async fn eager_aggregation_keeps_the_subtotals_of_grouping_sets() {
    let ctx = eager_aggregation_session().await;
    let (groups, total) = (["n1,125.00", "n2,125.00"], "NULL,250.00");
    let answers = [
        "ROLLUP (d.name)",
        "CUBE (d.name)",
        "GROUPING SETS ((d.name), ())",
    ];
    for group_by in answers {
        assert_eq!(
            sorted_answer(&ctx, &eager_sum(group_by)).await,
            Ok(sorted(&[groups[0], groups[1], total])),
            "each name's sum and the total, for GROUP BY {group_by}"
        );
    }
}

/// spiceai/datafusion#185. The sum of a `DECIMAL(6, 2)` is a `DECIMAL(16, 2)`: ten
/// more digits. Eager aggregation sums partial sums, and unpatched that adds the
/// ten digits twice, so the rows have another type than the query's schema.
#[tokio::test(flavor = "multi_thread")]
async fn eager_aggregation_keeps_the_type_of_a_decimal_sum() {
    use arrow::datatypes::DataType;

    let ctx = eager_aggregation_session().await;
    let batches = ctx
        .sql(&eager_sum("d.name"))
        .await
        .expect("the query plans")
        .collect()
        .await
        .expect("the query runs");
    let types: Vec<_> = batches
        .iter()
        .filter(|batch| batch.num_rows() > 0)
        .map(|batch| batch.column(1).data_type().clone())
        .collect();
    assert!(!types.is_empty(), "the query returns rows");
    for data_type in types {
        assert_eq!(data_type, DataType::Decimal128(16, 2));
    }
    assert_eq!(
        sorted_answer(&ctx, &eager_sum("d.name")).await,
        Ok(owned(&["n1,125.00", "n2,125.00"]))
    );
}

/// spiceai/datafusion#365. A single grouping set over an endless input that is sorted by the
/// set was refused, because an aggregate with grouping sets ignored the order of its input.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_grouping_set_over_an_endless_sorted_input_is_planned() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("endless.csv");
    std::fs::write(&file, "a,b\n1,1\n1,1\n1,2\n2,1\n").expect("write the file");
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[&format!(
            "CREATE UNBOUNDED EXTERNAL TABLE endless(a INT, b INT) STORED AS CSV \
             WITH ORDER (a ASC, b ASC) LOCATION '{}' OPTIONS ('format.has_header' 'true')",
            file.display()
        )],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT a, b, count(*) FROM endless GROUP BY GROUPING SETS ((a, b)) ORDER BY a, b"
        )
        .await,
        Ok(owned(&["1,1,2", "1,2,1", "2,1,1"]))
    );
}

/// spiceai/datafusion#357. `array_position` finds a NULL among lists, structs and maps.
/// `DuckDB` returns the same positions.
#[tokio::test(flavor = "multi_thread")]
async fn array_position_finds_a_null_among_lists_structs_and_maps() {
    let ctx = spice_session(|_| {});
    for (sql, expected) in [
        (
            "SELECT array_position([[1], NULL], arrow_cast(NULL, 'List(Int64)'))",
            "2",
        ),
        (
            "SELECT array_position([[1]], arrow_cast(NULL, 'List(Int64)'))",
            "NULL",
        ),
        (
            "SELECT array_position([named_struct('a', 1), NULL], \
             arrow_cast(NULL, 'Struct(\"a\": Int64)'))",
            "2",
        ),
        (
            "SELECT array_position([map(['a'], [1]), NULL], m) \
             FROM (VALUES (map(['a'], [1])), (NULL)) AS t(m) WHERE m IS NULL",
            "2",
        ),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&[expected])), "{sql}");
    }
}

/// spiceai/datafusion#357. A clause that reads the alias of a volatile function got its own
/// copy of the function, so it grouped by, or tested, another value than the row shows.
#[tokio::test(flavor = "multi_thread")]
async fn a_clause_that_would_copy_a_volatile_alias_is_refused() {
    let ctx = spice_session(|_| {});
    run_statements(&ctx, &["CREATE TABLE copied(k INT) AS VALUES (1), (2)"]).await;
    for (sql, refusal) in [
        (
            "SELECT random() AS r FROM copied GROUP BY r, r + 1",
            "GROUP BY an expression that reads the alias of a volatile function",
        ),
        (
            "SELECT (SELECT random()) AS r FROM copied GROUP BY r, r + 1",
            "GROUP BY an expression that reads the alias of a subquery with a volatile function",
        ),
        (
            "SELECT k, (SELECT random()) AS r FROM copied GROUP BY k HAVING r < 0.5",
            "HAVING that reads the alias of a subquery with a volatile function",
        ),
        (
            "SELECT k, row_number() OVER () AS n, (SELECT random()) AS r FROM copied \
             QUALIFY r < 0.5 AND n = 1",
            "QUALIFY that reads the alias of a subquery with a volatile function",
        ),
    ] {
        let error = answer(&ctx, sql)
            .await
            .expect_err("the clause would read another value");
        assert!(error.contains(refusal), "{sql}: {error}");
    }
}

/// spiceai/datafusion#357. The bounds of a float column leave out NaN, which comes first in
/// `DESC NULLS LAST`. A limit skipped the row group or the file that holds the NaN once it
/// had seen the largest number.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_keeps_a_nan_that_the_parquet_bounds_leave_out() {
    use datafusion::prelude::ParquetReadOptions;

    for files in [
        &["(1, 3), (2, 3), (3, CAST('NaN' AS DOUBLE)), (4, 3), (5, 2), (6, 1)"][..],
        &[
            "(1, 3), (2, 3), (3, 2), (4, 1)",
            "(1, CAST('NaN' AS DOUBLE)), (2, 3), (3, 2), (4, 1)",
        ][..],
    ] {
        let dir = tempfile::tempdir().expect("temporary directory");
        let ctx = spice_session(|config| {
            let execution = &mut config.options_mut().execution;
            execution.target_partitions = 1;
            execution.batch_size =
                datafusion::config::ConfigNonZeroUsize::try_new(1).expect("not zero");
        });
        for (index, values) in files.iter().enumerate() {
            run_statements(
                &ctx,
                &[&format!(
                    "COPY (SELECT CAST(a AS DOUBLE) AS a FROM (VALUES {values}) AS t(i, a) ORDER BY i) \
                     TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' '2')",
                    dir.path().join(format!("{index}.parquet")).display()
                )],
            )
            .await;
        }
        ctx.register_parquet(
            "with_nan",
            dir.path().to_str().expect("a UTF-8 path"),
            ParquetReadOptions::default(),
        )
        .await
        .expect("register the files");
        assert_eq!(
            answer(
                &ctx,
                "SELECT a FROM with_nan ORDER BY a DESC NULLS LAST LIMIT 2"
            )
            .await,
            Ok(owned(&["NaN", "3.0"])),
            "{files:?}"
        );
    }

    // A writer that does not count NaN values leaves it unknown whether the bounds omit one.
    // Pages are skipped by the numbers of the files read before, so that case has two files.
    // One partition reads them in the order of their names, which the first query checks.
    let first = "(1, 3), (2, 3)";
    let second = "(3, CAST('NaN' AS DOUBLE)), (4, 2), (5, 1)";
    let both = format!("{first}, {second}");
    for (statistics, files) in [
        (
            "chunk",
            vec![(
                both.as_str(),
                vec![(3.0, "3.0,3.0"), (2.0, "NaN,2.0"), (1.0, "1.0")],
            )],
        ),
        (
            "page",
            vec![
                (first, vec![(3.0, "3.0,3.0")]),
                (second, vec![(2.0, "NaN,2.0"), (1.0, "1.0")]),
            ],
        ),
    ] {
        let dir = tempfile::tempdir().expect("temporary directory");
        let ctx = spice_session(|config| {
            let execution = &mut config.options_mut().execution;
            execution.target_partitions = 1;
            execution.batch_size =
                datafusion::config::ConfigNonZeroUsize::try_new(1).expect("not zero");
        });
        for (index, (values, row_groups)) in files.into_iter().enumerate() {
            let path = dir.path().join(format!("{index}.parquet"));
            let copy = format!(
                "COPY (SELECT CAST(a AS DOUBLE) AS a FROM (VALUES {values}) AS t(i, a) ORDER BY i) \
                 TO '{}' STORED AS PARQUET OPTIONS \
                 ('format.max_row_group_size' '2', 'format.statistics_enabled' '{statistics}')",
                path.display()
            );
            run_statements(&ctx, &[&copy]).await;
            let rows: Vec<&str> = row_groups.iter().map(|(_, rows)| *rows).collect();
            let written = rows_by_row_group(&path);
            assert_eq!(
                written
                    .iter()
                    .map(|rows| rows.join(","))
                    .collect::<Vec<_>>(),
                rows
            );
            let bounds = row_groups.into_iter().map(|(bound, _)| {
                let (min, max) = (Some(bound), Some(bound));
                datafusion::parquet::file::statistics::Statistics::double(
                    min,
                    max,
                    None,
                    Some(0),
                    false,
                )
            });
            replace_statistics(&path, &bounds.collect::<Vec<_>>());
        }
        create_parquet_table(&ctx, "uncounted_nan", dir.path()).await;
        assert_eq!(
            answer(&ctx, "SELECT a FROM uncounted_nan").await,
            Ok(owned(&["3.0", "3.0", "NaN", "2.0", "1.0"])),
            "{statistics}"
        );
        assert_eq!(
            answer(
                &ctx,
                "SELECT a FROM uncounted_nan ORDER BY a DESC NULLS LAST LIMIT 2"
            )
            .await,
            Ok(owned(&["NaN", "3.0"])),
            "{statistics}"
        );
    }
}

/// apache/datafusion#27118. The filter that `ORDER BY … LIMIT` passes to a scan was rewritten
/// to the scan's columns from the inside out, so a sort key that contains another one kept
/// old column numbers, and the scan dropped rows of the answer. Each row is a row group of
/// its own, which lets the filter tighten before the rows of the answer are read.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_over_a_sort_key_inside_another_keeps_its_rows() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("nested_key.parquet");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    run_statements(
        &ctx,
        &[&format!(
            "COPY (SELECT CASE WHEN value < 19 THEN 100 ELSE 200 END AS g, 19 - value AS n, \
             value AS id, value % 2 AS k FROM generate_series(0, 19) ORDER BY value) \
             TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' '1')",
            file.display()
        )],
    )
    .await;
    create_parquet_table(&ctx, "nested_key", &file).await;
    for (sql, expected) in [
        // x + id % 7 is 5 for the ids 14, 16 and 18, and at least 6 for the others.
        (
            "SELECT id, x FROM (SELECT n + k AS x, id FROM nested_key) t \
             ORDER BY x + id % 7, id LIMIT 3",
            ["14,5", "16,3", "18,1"],
        ),
        (
            "SELECT n, g FROM nested_key ORDER BY g, n + g LIMIT 3",
            ["1,100", "2,100", "3,100"],
        ),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&expected)), "{sql}");
    }
}

/// apache/datafusion#27222. An `=` beside `IS NOT DISTINCT FROM` became a key of the same
/// join, which has one NULL rule for all its keys, so it matched NULL with NULL.
#[tokio::test(flavor = "multi_thread")]
async fn an_equality_beside_is_not_distinct_from_does_not_match_nulls() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE null_safe_l(id INT, a INT, x INT) AS VALUES \
             (1, NULL, NULL), (2, 1, 1), (3, 1, NULL), (4, NULL, 1)",
            "CREATE TABLE null_safe_r(k INT, b INT) AS VALUES \
             (NULL, NULL), (1, 1), (NULL, 1), (1, NULL)",
        ],
    )
    .await;
    for sql in [
        "SELECT l.id, r.k, r.b FROM null_safe_l l JOIN null_safe_r r \
         ON l.a IS NOT DISTINCT FROM r.b WHERE l.x = r.k",
        "SELECT l.id, r.k, r.b FROM null_safe_l l JOIN null_safe_r r \
         ON l.x = r.k WHERE l.a IS NOT DISTINCT FROM r.b",
        "SELECT id, k, b FROM (SELECT l.id, l.x, r.k, r.b FROM null_safe_l l \
         JOIN null_safe_r r ON l.a IS NOT DISTINCT FROM r.b) WHERE x = k",
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(owned(&["2,1,1", "4,1,NULL"])),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#357. A filter that reads no column of the aggregate's output still
/// removes the row that an aggregate without `GROUP BY`, or a total, has over no input.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_on_an_unrelated_subquery_stays_above_an_aggregate() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE filtered_total(k INT) AS VALUES (1), (2)"],
    )
    .await;
    for (aggregate, rows) in [
        ("SELECT count(*) FROM filtered_total", &["2"][..]),
        (
            "SELECT k, count(*) FROM filtered_total GROUP BY ROLLUP (k)",
            &["1,1", "2,1", "NULL,2"][..],
        ),
    ] {
        for (filter, expected) in [("< 0", &[][..]), ("> 0", rows)] {
            let sql = format!(
                "SELECT * FROM ({aggregate}) WHERE (SELECT max(k) FROM filtered_total) {filter}"
            );
            assert_eq!(
                sorted_answer(&ctx, &sql).await,
                Ok(owned(expected)),
                "{sql}"
            );
        }
    }
}

/// spiceai/datafusion#357. `x <> ALL (array)` read an array that holds only an empty array
/// as empty itself, and a value that is not found beside a NULL as different from all.
#[tokio::test(flavor = "multi_thread")]
async fn not_equal_to_all_of_an_array_is_the_negation_of_equal_to_any() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &["CREATE TABLE ne_all(id INT, a INT[], x INT) AS VALUES \
           (1, [1, 2], 2), (2, [1, 2], 3), (3, [1, NULL], 1), (4, [1, NULL], 3), (5, NULL, 1)"],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT id, x <> ALL (a) FROM ne_all",
            &["1,false", "2,true", "3,false", "4,NULL", "5,NULL"][..],
        ),
        ("SELECT [] <> ALL ([[]])", &["false"][..]),
    ] {
        assert_eq!(
            sorted_answer(&ctx, sql).await,
            Ok(sorted(expected)),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#128. A named argument of a table function that is not a literal has its
/// name on an alias around it, where Spice's table functions read it.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_function_reads_the_name_of_an_argument_that_is_not_a_literal() {
    use std::sync::Arc;

    use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
    use datafusion::common::{Result, plan_err};
    use datafusion::logical_expr::Expr;
    use parking_lot::Mutex;

    #[derive(Debug, Default)]
    struct Names(Arc<Mutex<Vec<Option<String>>>>);

    impl TableFunctionImpl for Names {
        fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
            let name = |arg: &Expr| {
                let metadata = match arg {
                    Expr::Alias(alias) => alias.metadata.as_ref(),
                    Expr::Literal(_, metadata) => metadata.as_ref(),
                    _ => None,
                }?;
                metadata.inner().get("spice.parameter_name").cloned()
            };
            *self.0.lock() = args.exprs().iter().map(name).collect();
            plan_err!("the names are read")
        }
    }

    let names = Arc::new(Mutex::new(Vec::new()));
    let ctx = spice_session(|_| {});
    ctx.register_udtf("read_names", Arc::new(Names(Arc::clone(&names))));
    let error = answer(
        &ctx,
        "SELECT * FROM read_names(some_table, labels => make_array('a', 'b'), top => 3)",
    )
    .await
    .expect_err("the function returns no table");
    assert!(error.contains("the names are read"), "{error}");
    assert_eq!(
        *names.lock(),
        [None, Some("labels".to_string()), Some("top".to_string())]
    );
}

/// spiceai/datafusion#128. The name of a literal argument did not reach a scalar function, and
/// a call that leaves out an argument in the middle was refused, although the function has a
/// `UserDefined` signature and so checks its own arguments.
#[tokio::test(flavor = "multi_thread")]
async fn a_scalar_function_reads_the_names_of_its_arguments() {
    use arrow::datatypes::DataType;
    use datafusion::common::Result;
    use datafusion::logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    };
    use datafusion::scalar::ScalarValue;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Names(Signature);

    impl ScalarUDFImpl for Names {
        fn name(&self) -> &'static str {
            "argument_names"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
            Ok(types.to_vec())
        }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> {
            Ok(DataType::Utf8)
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let name = |field: &arrow::datatypes::FieldRef| {
                let name = field.metadata().get("spice.parameter_name");
                name.map_or("-", String::as_str).to_string()
            };
            let names: Vec<String> = args.arg_fields.iter().map(name).collect();
            Ok(ColumnarValue::Scalar(ScalarValue::from(names.join(" "))))
        }
    }

    let signature = Signature::user_defined(Volatility::Immutable)
        .with_parameter_names(["a", "b", "c"].map(String::from).to_vec())
        .expect("parameter names");
    let ctx = spice_session(|_| {});
    ctx.register_udf(ScalarUDF::from(Names(signature)));
    for (sql, expected) in [
        ("SELECT argument_names(1, c => 3, b => 2)", "- b c"),
        ("SELECT argument_names(1, c => 3)", "- c"),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&[expected])), "{sql}");
    }
}

/// spiceai/datafusion#357. `ANY` over a table function that does not say whether two calls
/// return the same rows is refused, because the rewritten comparison can read it twice.
/// `IN` reads it once, so it is answered.
#[tokio::test(flavor = "multi_thread")]
async fn any_over_a_table_function_of_unknown_volatility_is_refused() {
    use std::sync::Arc;

    use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
    use datafusion::common::Result;
    use datafusion::datasource::MemTable;
    use datafusion::logical_expr::Volatility;

    #[derive(Debug)]
    struct One(Option<Volatility>);

    impl TableFunctionImpl for One {
        fn volatility(&self) -> Volatility {
            self.0.unwrap_or_else(|| Unstated.volatility())
        }
        fn call_with_args(&self, _: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
            let batch = arrow::array::record_batch!(("v", Int64, [1]))?;
            Ok(Arc::new(MemTable::try_new(
                batch.schema(),
                vec![vec![batch]],
            )?))
        }
    }

    /// Has the volatility that a table function has when it does not state one.
    #[derive(Debug)]
    struct Unstated;

    impl TableFunctionImpl for Unstated {}

    let ctx = spice_session(|_| {});
    ctx.register_udtf("stable_one", Arc::new(One(Some(Volatility::Stable))));
    ctx.register_udtf("unknown_one", Arc::new(One(None)));
    for sql in [
        "SELECT 1 = ANY (SELECT v FROM stable_one())",
        "SELECT 1 IN (SELECT v FROM stable_one())",
        "SELECT 1 IN (SELECT v FROM unknown_one())",
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&["true"])), "{sql}");
    }
    let error = answer(&ctx, "SELECT 1 = ANY (SELECT v FROM unknown_one())")
        .await
        .expect_err("two calls may return other rows");
    assert!(
        error.contains("ANY or ALL over a subquery with a volatile function or table function"),
        "{error}"
    );
}

/// spiceai/datafusion#363. The deprecated bounds of a string column compare its bytes as
/// signed numbers, and those of an unsigned column its values, so they are not used: not to
/// skip a row group, and not to show that the file is sorted.
#[tokio::test(flavor = "multi_thread")]
async fn deprecated_parquet_bounds_of_strings_and_unsigned_integers_are_not_used() {
    use arrow::array::record_batch;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::metadata::SortingColumn;
    use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
    use datafusion::parquet::file::statistics::Statistics;
    use datafusion::prelude::ParquetReadOptions;

    let text = |min: &str, max: &str| {
        Statistics::byte_array(Some(min.into()), Some(max.into()), None, Some(0), true)
    };
    let integers = |min, max| Statistics::int32(Some(min), Some(max), None, Some(0), true);
    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    for (table, row_groups, bounds, first, expected) in [
        (
            "old_text",
            [
                record_batch!(("a", Utf8, ["a", "\u{e9}"])),
                record_batch!(("a", Utf8, ["b", "c"])),
            ],
            [text("\u{e9}", "a"), text("b", "c")],
            "'a'",
            ["a", "b", "c", "\u{e9}"],
        ),
        (
            "old_unsigned",
            [
                record_batch!(("a", UInt32, [1, u32::MAX])),
                record_batch!(("a", UInt32, [2, 3])),
            ],
            // `u32::MAX` is -1 as a signed number.
            [integers(-1, 1), integers(2, 3)],
            "4294967295",
            ["1", "2", "3", "4294967295"],
        ),
    ] {
        let row_groups = row_groups.map(|batch| batch.expect("build a row group"));
        let properties = WriterProperties::builder()
            .set_sorting_columns(Some(vec![SortingColumn {
                column_idx: 0,
                descending: false,
                nulls_first: false,
            }]))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
            .build();
        let path = dir.path().join(format!("{table}.parquet"));
        let file = std::fs::File::create(&path).expect("create the file");
        let mut writer = ArrowWriter::try_new(file, row_groups[0].schema(), Some(properties))
            .expect("open the writer");
        for row_group in &row_groups {
            writer.write(row_group).expect("write a row group");
            writer.flush().expect("end the row group");
        }
        writer.close().expect("close the file");
        replace_statistics(&path, &bounds);
        let path = path.to_str().expect("a UTF-8 path");
        ctx.register_parquet(table, path, ParquetReadOptions::default())
            .await
            .expect("register the file");
        assert_eq!(
            answer(&ctx, &format!("SELECT a FROM {table} ORDER BY a")).await,
            Ok(owned(&expected)),
            "{table}"
        );
        assert_eq!(
            answer(
                &ctx,
                &format!("SELECT count(*) FROM {table} WHERE a = {first}")
            )
            .await,
            Ok(owned(&["1"])),
            "{table}"
        );
    }
}

/// spiceai/datafusion#360. A bound with more digits than the file declares was cast to the
/// table's type without a check, and wrapped around or panicked.
#[tokio::test(flavor = "multi_thread")]
async fn a_decimal_bound_longer_than_its_type_does_not_answer_max() {
    use datafusion::parquet::file::statistics::Statistics;

    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("long_bound.parquet");
    let ctx = spice_session(|_| {});
    write_parquet(
        &ctx,
        "SELECT CAST(b AS DECIMAL(16, 2)) AS b FROM (VALUES (1), (5)) AS t(b)",
        &path,
    )
    .await;
    // 19 digits, where the file declares 16.
    let long = Statistics::int64(Some(100), Some(i64::MAX), None, Some(0), false);
    replace_statistics(&path, &[long]);
    create_parquet_table(&ctx, "long_bound(b DECIMAL(38, 24))", &path).await;
    assert_eq!(
        answer(&ctx, "SELECT CAST(max(b) AS INT) FROM long_bound").await,
        Ok(owned(&["5"]))
    );
}

/// spiceai/datafusion#208. A join took a metadata key that its inputs disagree on from its
/// left input, so swapping the inputs changed the schema of the plan and failed the query.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_of_tables_with_other_metadata_can_swap_its_inputs() {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::joins::HashJoinExec;

    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    for (table, rows) in [("large", 10_000), ("small", 3)] {
        let metadata = HashMap::from([("description".to_string(), format!("the {table} table"))]);
        let schema =
            Schema::new(vec![Field::new("id", DataType::Int64, false)]).with_metadata(metadata);
        let ids = Arc::new(Int64Array::from_iter_values(0..rows));
        let batch = RecordBatch::try_new(Arc::new(schema), vec![ids]).expect("build the rows");
        ctx.register_batch(table, batch)
            .expect("register the table");
    }
    for join in ["JOIN", "FULL JOIN"] {
        let sql =
            format!("SELECT count(l.id), count(s.id) FROM large l {join} small s ON l.id = s.id");
        let expected = if join == "JOIN" { "3,3" } else { "10000,3" };
        assert_eq!(answer(&ctx, &sql).await, Ok(owned(&[expected])), "{sql}");
        let query = ctx.sql(&sql).await.expect("plan the query");
        let mut plan = query.create_physical_plan().await.expect("plan the query");
        while plan.downcast_ref::<HashJoinExec>().is_none() {
            let input = Arc::clone(plan.children().first().expect("the plan has a hash join"));
            plan = input;
        }
        let build_side = plan.children()[0].schema();
        assert_eq!(
            build_side.metadata().get("description").map(String::as_str),
            Some("the small table"),
            "the inputs are swapped: {sql}"
        );
        assert!(
            !plan.schema().metadata().contains_key("description"),
            "neither input's value is kept: {sql}"
        );
    }
}

/// spiceai/datafusion#128. A chain of `OR` was evaluated with one call inside another for each
/// term, and a list of predicates became such a chain, so a long filter overflowed the stack
/// of its thread and stopped the process. The thread here has the 2 MiB of a Tokio worker.
#[test]
fn a_long_chain_of_predicates_does_not_overflow_the_stack() {
    use std::sync::Arc;

    use arrow::array::AsArray;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_expr::{PhysicalExpr, conjunction};

    const TERMS: i64 = 4_000;

    fn depth(expr: &Arc<dyn PhysicalExpr>) -> usize {
        let deepest = expr.children().into_iter().map(depth).max();
        1 + deepest.unwrap_or_default()
    }

    let term = |operator, value| {
        let a = Arc::new(Column::new("a", 0));
        Arc::new(BinaryExpr::new(a, operator, lit(value))) as Arc<dyn PhysicalExpr>
    };
    // Two levels for the comparison itself.
    let both = conjunction((0..TERMS).map(|value| term(Operator::NotEq, value)));
    assert_eq!(depth(&both), 2 + 12, "2^12 is the first power above 4,000");

    let evaluated = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let any = (1..TERMS).fold(term(Operator::Eq, 0), |left, value| {
                Arc::new(BinaryExpr::new(
                    left,
                    Operator::Or,
                    term(Operator::Eq, value),
                ))
            });
            let batch = arrow::array::record_batch!(("a", Int64, [0, TERMS - 1, TERMS]))
                .expect("build the rows");
            let answer = any
                .evaluate(&batch)
                .and_then(|answer| answer.into_array(batch.num_rows()))
                .expect("evaluate the chain");
            answer.as_boolean().iter().collect::<Vec<_>>()
        })
        .expect("start the thread")
        .join()
        .expect("the thread returns");
    assert_eq!(evaluated, [Some(true), Some(true), Some(false)]);
}

/// spiceai/datafusion#199. A query whose tasks are cancelled, as when their runtime shuts
/// down, returns an error.
#[test]
fn a_query_whose_runtime_shuts_down_returns_an_error() {
    use datafusion::physical_plan::collect_partitioned;
    use futures::FutureExt;

    // This runtime runs a task only while it is driven, and it never is.
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("start a runtime")
    };
    let query_runtime = runtime();
    let source = sorted_leaf::sorted_leaf(2);
    let mut query = Box::pin(collect_partitioned(
        source,
        SessionContext::new().task_ctx(),
    ));
    {
        let _entered = query_runtime.enter();
        assert!(
            query.as_mut().now_or_never().is_none(),
            "the query waits for its tasks"
        );
    }
    drop(query_runtime);
    let error = runtime()
        .block_on(query)
        .expect_err("the tasks are cancelled");
    assert!(error.to_string().contains("cancelled"), "{error}");
}

/// A memory pool that another operator shares. When the pool first refuses a request, that
/// operator takes what is left of it, and then every byte that is freed.
mod contended_pool {
    use datafusion::common::{Result, resources_err};
    use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
    use parking_lot::Mutex;

    #[derive(Debug)]
    pub(super) struct ContendedPool(Mutex<State>);

    #[derive(Debug)]
    struct State {
        used: usize,
        limit: usize,
        was_full: bool,
    }

    impl ContendedPool {
        pub(super) fn new(limit: usize) -> Self {
            Self(Mutex::new(State {
                used: 0,
                limit,
                was_full: false,
            }))
        }

        pub(super) fn was_full(&self) -> bool {
            self.0.lock().was_full
        }
    }

    impl std::fmt::Display for ContendedPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ContendedPool")
        }
    }

    impl MemoryPool for ContendedPool {
        fn name(&self) -> &'static str {
            "ContendedPool"
        }

        fn grow(&self, _: &MemoryReservation, bytes: usize) {
            self.0.lock().used += bytes;
        }

        fn shrink(&self, _: &MemoryReservation, bytes: usize) {
            let mut state = self.0.lock();
            state.used -= bytes;
            if state.was_full {
                state.limit = state.limit.saturating_sub(bytes);
            }
        }

        fn try_grow(&self, _: &MemoryReservation, bytes: usize) -> Result<()> {
            let mut state = self.0.lock();
            if state.used + bytes > state.limit {
                state.was_full = true;
                state.limit = state.used;
                return resources_err!("the pool is full");
            }
            state.used += bytes;
            Ok(())
        }

        fn transfer(&self, _: &MemoryReservation, _: &MemoryReservation, _: usize) {
            // The total stays the same, and nothing is freed.
        }

        fn reserved(&self) -> usize {
            self.0.lock().used
        }
    }
}

/// spiceai/datafusion#366. A sort that spills hands over the memory of its sorted runs
/// without freeing it, because another operator could take it in between.
#[tokio::test(flavor = "multi_thread")]
async fn a_sort_spills_although_another_operator_takes_the_memory_it_frees() {
    use std::sync::Arc;

    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    let pool = Arc::new(contended_pool::ContendedPool::new(4 << 20));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as _)
        .build_arc()
        .expect("build the runtime");
    let mut config = get_df_default_config();
    config.options_mut().execution.target_partitions = 1;
    config.options_mut().execution.batch_size =
        datafusion::config::ConfigNonZeroUsize::try_new(1024).expect("not zero");
    config.options_mut().execution.sort_spill_reservation_bytes = 1 << 20;
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    // 7919 and 65537 have no common factor, so the keys are 0 to 65536 in another order.
    let sql = "SELECT k FROM (SELECT value * 7919 % 65537 AS k, \
               repeat(CAST(value % 10 AS VARCHAR), 100) AS pad \
               FROM generate_series(0, 65536)) ORDER BY k, pad";
    let keys: Vec<String> = (0..65537).map(|key| key.to_string()).collect();
    let (sorted, spills) = answer_and_spills(&ctx, sql).await;
    assert_eq!(sorted, Ok(keys));
    assert!(pool.was_full(), "the sort fills the pool");
    assert!(spills > 0, "the sort spills");
}

/// spiceai/datafusion#384. A correlated aggregate subquery can have its join key inside a
/// `CASE`. The key becomes a join key, and the `CASE` still decides which rows are cast.
/// The rows are those of `DuckDB`.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_subquery_with_its_join_key_inside_a_case_answers() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE case_o(k INT) AS VALUES (1), (2), (3), (NULL)",
            "CREATE TABLE case_i(k INT, v INT, s VARCHAR) AS VALUES \
             (1, 10, '10'), (1, NULL, 'x'), (1, 5, '7'), (2, NULL, 'x'), (2, -1, 'y'), \
             (3, -4, '4'), (3, 8, '8'), (NULL, 20, '20')",
        ],
    )
    .await;
    for (subquery, expected) in [
        (
            "SELECT count(*) FROM case_i i WHERE CASE WHEN i.v > 0 THEN i.k = o.k ELSE false END",
            ["1,2", "2,0", "3,1", "NULL,0"],
        ),
        (
            "SELECT sum(i.v) FROM case_i i WHERE CASE WHEN i.v <= 0 THEN false ELSE i.k = o.k END",
            ["1,15", "2,NULL", "3,8", "NULL,NULL"],
        ),
        (
            "SELECT count(*) FROM case_i i WHERE CASE WHEN i.v > 0 AND i.s <> 'x' \
             THEN i.k = o.k AND CAST(i.s AS INT) > 7 ELSE false END",
            ["1,1", "2,0", "3,1", "NULL,0"],
        ),
    ] {
        let sql = format!("SELECT k, ({subquery}) FROM case_o o");
        assert_eq!(
            sorted_answer(&ctx, &sql).await,
            Ok(owned(&expected)),
            "{sql}"
        );
    }
}

/// apache/datafusion#26634. A cast, or a division, that a `CASE` protects stays in the filter
/// of a nested loop join. Below the join it would run for every row and fail. The rows are
/// those of `DuckDB`.
#[tokio::test(flavor = "multi_thread")]
async fn a_case_in_a_nested_loop_join_protects_its_branches() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE guard_o(k INT) AS VALUES (1), (2), (3), (NULL)",
            "CREATE TABLE guard_i(n INT, s VARCHAR) AS VALUES \
             (2, '1'), (0, 'x'), (5, '3'), (0, 'y'), (NULL, NULL)",
        ],
    )
    .await;
    let cast = "CASE WHEN i.s = 'x' OR i.s = 'y' THEN false ELSE CAST(i.s AS INT) = o.k END";
    for (sql, expected) in [
        (
            format!("SELECT o.k, i.s FROM guard_o o LEFT JOIN guard_i i ON {cast}"),
            &["1,1", "2,NULL", "3,3", "NULL,NULL"][..],
        ),
        (
            format!(
                "SELECT o.k FROM guard_o o WHERE EXISTS (SELECT 1 FROM guard_i i WHERE {cast})"
            ),
            &["1", "3"][..],
        ),
        (
            "SELECT o.k, i.s FROM guard_o o JOIN guard_i i \
             ON CASE WHEN i.n = 0 THEN false ELSE 10 / i.n > o.k END"
                .to_string(),
            &["1,1", "1,3", "2,1", "3,1"][..],
        ),
    ] {
        assert_eq!(
            sorted_answer(&ctx, &sql).await,
            Ok(owned(expected)),
            "{sql}"
        );
    }
}

/// spiceai/datafusion#389. A subquery inside a boolean `CASE` is answered, and a join key
/// inside one makes a hash join. A `CASE` that guards a division stays. The rows are those of
/// the fork's `case_boolean.slt`, which takes them from `DuckDB` and `PostgreSQL`.
#[tokio::test(flavor = "multi_thread")]
async fn a_boolean_case_answers_its_subqueries_and_guards_its_divisions() {
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[
            "CREATE TABLE guarded(n INT) AS VALUES (2), (10), (0), (NULL)",
            "CREATE TABLE case_outer(k INT) AS VALUES (1), (2), (3), (NULL)",
            "CREATE TABLE case_inner(k INT, v INT) AS VALUES \
             (1, 10), (1, NULL), (2, NULL), (NULL, 20)",
            "CREATE TABLE guarded_l(id INT, ok BOOLEAN, s VARCHAR) AS VALUES \
             (1, true, '1'), (2, false, 'abc'), (3, NULL, 'abc'), (4, true, NULL), \
             (5, true, '2'), (6, false, '1')",
            "CREATE TABLE guarded_r(k INT) AS VALUES (1), (2), (3), (NULL)",
        ],
    )
    .await;
    let guarded = |part: &str| {
        format!("SELECT n FROM guarded WHERE CASE WHEN n <> 0 THEN {part} ELSE false END")
    };
    let join = "SELECT id, k FROM guarded_l JOIN guarded_r \
                ON CASE WHEN ok THEN CAST(s AS INT) = k ELSE false END";
    let mut answers = Vec::new();
    let mut expected = Vec::new();
    for (sql, rows) in [
        (
            "SELECT k FROM case_outer o WHERE CASE WHEN k > 0 \
             THEN k IN (SELECT max(i.k) AS m FROM case_inner i WHERE i.k = o.k) ELSE false END"
                .to_string(),
            &["1", "2"][..],
        ),
        (guarded("10 / n IN (SELECT v / 2 FROM case_inner)"), &["2"]),
        (guarded("10 / n > ANY (SELECT k FROM case_inner)"), &["2"]),
        (
            guarded("10 / n > ALL (SELECT k FROM case_inner WHERE k > 0)"),
            &["2"],
        ),
        (
            guarded("10 / n NOT IN (SELECT k FROM case_inner WHERE k > 0)"),
            &["2"],
        ),
        (guarded("10 / n = 5"), &["2"]),
        (join.to_string(), &["1,1", "5,2"]),
    ] {
        answers.push((sql.clone(), sorted_answer(&ctx, &sql).await));
        expected.push((sql, Ok(owned(rows))));
    }
    let plan = ctx.sql(join).await.expect("plan the join");
    let plan = plan.create_physical_plan().await.expect("plan the join");
    let text = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert_eq!(
        (answers, text.contains("HashJoinExec")),
        (expected, true),
        "{text}"
    );
}

/// apache/datafusion#27597. The unique key of a grouped subquery stays on its own column in
/// the outer query. `ORDER BY` drops the sort keys after a unique column, but `c` is not one.
#[tokio::test(flavor = "multi_thread")]
async fn a_unique_key_stays_on_its_column_when_the_columns_change_places() {
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    run_statements(
        &ctx,
        &["CREATE TABLE moved_key(k INT) AS VALUES \
           (7), (3), (5), (1), (3), (5), (1), (7), (2), (2), (2)"],
    )
    .await;
    assert_eq!(
        answer(
            &ctx,
            "SELECT c, k FROM (SELECT k, count(*) AS c FROM moved_key GROUP BY k \
             ORDER BY c LIMIT 10) ORDER BY c, k"
        )
        .await,
        Ok(owned(&["2,1", "2,3", "2,5", "2,7", "3,2"]))
    );
}

/// apache/datafusion#27620. Rows with a NULL in a column of a `UNIQUE` constraint can be equal
/// in all its columns, so the sort keys after them count.
#[tokio::test(flavor = "multi_thread")]
async fn a_nullable_unique_constraint_does_not_end_the_sort_keys() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("unique.csv");
    std::fs::write(&file, "1,,0,2\n1,,0,1\n").expect("write the file");
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[&format!(
            "CREATE EXTERNAL TABLE nullable_unique \
             (a INT NOT NULL, b INT, c INT NOT NULL, v INT NOT NULL, UNIQUE (a, b)) \
             STORED AS CSV WITH ORDER (a ASC, b ASC, c ASC) LOCATION '{}' \
             OPTIONS ('format.has_header' 'false')",
            file.display()
        )],
    )
    .await;
    for sql in [
        "SELECT v FROM nullable_unique ORDER BY a, b, c, v",
        "SELECT v FROM (SELECT v, row_number() OVER (ORDER BY a, b, c, v) AS n \
         FROM nullable_unique) ORDER BY n",
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&["1", "2"])), "{sql}");
    }
}

/// spiceai/datafusion#382. Two `LATERAL` calls of a table function with other arguments have
/// other plans. The results cache is keyed by the plan, so with equal plans it would answer
/// one call with the rows of the other.
#[tokio::test(flavor = "multi_thread")]
async fn lateral_calls_with_other_arguments_have_other_plans() {
    let ctx = spice_session(|_| {});
    let plan = async |end: &str| {
        let sql = format!("SELECT g.value FROM LATERAL generate_series(1, {end}) AS g");
        let state = ctx.state();
        state
            .create_logical_plan(&sql)
            .await
            .expect("plan the call")
    };
    assert_eq!(plan("2").await, plan("2").await);
    assert_ne!(plan("2").await, plan("3").await);
    // A plan shows both of these ends without the parentheses.
    assert_ne!(plan("5 - (2 - 1)").await, plan("5 - 2 - 1").await);
}

/// spiceai/datafusion#376. An aggregate over input that is sorted by some of its keys declares
/// that order for its groups, also when it spills. The plan has no sort, so in another order
/// the `LIMIT` takes the wrong groups. `a` is equal to `b`, and its order is known.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_that_spills_keeps_the_order_of_its_groups() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("ordered.csv");
    // `a` and `b` go down from 2 to 1, and `k` goes from 9999 to 0 within each `a`.
    let rows: Vec<String> = (0..20_000)
        .map(|row| (2 - row / 10_000, 9_999 - row % 10_000))
        .map(|(a, k)| format!("{a},{a},{k}\n"))
        .collect();
    std::fs::write(&file, rows.concat()).expect("write the file");
    let ctx = spice_session(|config| {
        let execution = &mut config.options_mut().execution;
        execution.target_partitions = 1;
        execution.batch_size =
            datafusion::config::ConfigNonZeroUsize::try_new(128).expect("not zero");
    });
    run_statements(
        &ctx,
        &[
            &format!(
                "CREATE EXTERNAL TABLE ordered_groups(a INT, b INT, k BIGINT) STORED AS CSV \
                 WITH ORDER (a DESC) LOCATION '{}' OPTIONS ('format.has_header' 'false')",
                file.display()
            ),
            "SET datafusion.runtime.memory_limit = '500K'",
        ],
    )
    .await;
    let sql = "SELECT a, count(*) FROM ordered_groups WHERE a = b GROUP BY k, a, b \
               ORDER BY a DESC LIMIT 3";
    let (groups, spills) = answer_and_spills(&ctx, sql).await;
    assert_eq!(groups, Ok(owned(&["2,1", "2,1", "2,1"])));
    assert!(spills > 0, "the aggregate spills");
}

/// A source that reports the statistics it is given, whatever its rows are.
mod stated_leaf {
    use std::sync::Arc;

    use arrow::array::RecordBatch;
    use arrow::datatypes::SchemaRef;
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{ColumnStatistics, Result, Statistics, stats::Precision};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::{Expr, TableType};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_plan::statistics::StatisticsArgs;
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, projection::ProjectionExec,
    };

    #[derive(Debug, Clone)]
    pub(super) struct StatedLeaf {
        rows: Arc<dyn ExecutionPlan>,
        statistics: Arc<Statistics>,
    }

    impl StatedLeaf {
        pub(super) fn new(rows: &[RecordBatch], statistics: Statistics) -> Self {
            let partitions = [rows.to_vec()];
            Self {
                rows: MemorySourceConfig::try_new_exec(&partitions, rows[0].schema(), None)
                    .expect("build the source"),
                statistics: Arc::new(statistics),
            }
        }
    }

    /// The statistics of `rows` rows whose columns have these numbers of distinct values.
    pub(super) fn distinct(rows: usize, columns: &[usize]) -> Statistics {
        let columns = columns.iter().map(|count| {
            ColumnStatistics::new_unknown().with_distinct_count(Precision::Inexact(*count))
        });
        Statistics {
            num_rows: Precision::Inexact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: columns.collect(),
        }
    }

    impl DisplayAs for StatedLeaf {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "StatedLeaf")
        }
    }

    impl ExecutionPlan for StatedLeaf {
        fn name(&self) -> &'static str {
            "StatedLeaf"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            self.rows.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn statistics_from_inputs(
            &self,
            _: &[Arc<Statistics>],
            _: &StatisticsArgs,
        ) -> Result<Arc<Statistics>> {
            Ok(Arc::clone(&self.statistics))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.rows.execute(partition, context)
        }
    }

    #[async_trait::async_trait]
    impl TableProvider for StatedLeaf {
        fn schema(&self) -> SchemaRef {
            self.rows.schema()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _: &dyn Session,
            projection: Option<&[usize]>,
            _: &[Expr],
            _: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let leaf = Arc::new(self.clone());
            let schema = self.rows.schema();
            let Some(projection) = projection.filter(|kept| kept.len() < schema.fields().len())
            else {
                return Ok(leaf);
            };
            let columns = projection.iter().map(|&index| {
                let name = schema.field(index).name();
                let column = datafusion::physical_expr::expressions::Column::new(name, index);
                (Arc::new(column) as Arc<dyn PhysicalExpr>, name.clone())
            });
            Ok(Arc::new(ProjectionExec::try_new(columns, leaf)?))
        }
    }
}

/// The estimated statistics of `plan`.
fn statistics_of(
    plan: &dyn datafusion::physical_plan::ExecutionPlan,
) -> std::sync::Arc<datafusion::common::Statistics> {
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

    StatisticsContext::new()
        .compute(plan, &StatisticsArgs::new())
        .expect("estimate the plan")
}

/// A join returns about |L| * |R| / D rows, where D is the number of distinct values of all its
/// keys together. For a computed key D comes from the side whose key is a column.
#[test]
fn a_join_estimate_uses_every_key_and_the_known_side_of_a_computed_key() {
    use std::sync::Arc;

    use datafusion::common::{JoinType, NullEquality};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

    let rows =
        arrow::array::record_batch!(("a", Int64, [1]), ("b", Int64, [1])).expect("build the rows");
    let leaf = |count, columns: &[usize]| {
        Arc::new(stated_leaf::StatedLeaf::new(
            std::slice::from_ref(&rows),
            stated_leaf::distinct(count, columns),
        ))
    };
    let column = |name, index| Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>;
    let both_keys = || {
        vec![
            (column("a", 0), column("a", 0)),
            (column("b", 1), column("b", 1)),
        ]
    };
    let a_mod_10 = Arc::new(BinaryExpr::new(
        column("a", 0),
        Operator::Modulo,
        lit(10_i64),
    )) as Arc<dyn PhysicalExpr>;
    for (left, right, on, expected) in [
        // 1,000 * 1,000 / (10 * 20), with the larger count of each key
        (
            leaf(1_000, &[10, 4]),
            leaf(1_000, &[5, 20]),
            both_keys(),
            5_000,
        ),
        // 1,000 * 500 / 1,000, as 1,000 rows cannot have 50 * 40 different keys
        (
            leaf(1_000, &[50, 40]),
            leaf(500, &[50, 40]),
            both_keys(),
            500,
        ),
        // 1,000 * 50 / 10, from the side whose key is a column
        (
            leaf(1_000, &[1_000, 1_000]),
            leaf(50, &[10, 10]),
            vec![(a_mod_10, column("a", 0))],
            5_000,
        ),
    ] {
        let join = HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .expect("build the join");
        assert_eq!(
            statistics_of(&join).num_rows.get_value(),
            Some(&expected),
            "{:?}",
            join.on()
        );
    }
}

/// The size of a projection is that of the columns it keeps, also when one of them is a string.
#[test]
fn a_projection_is_as_large_as_the_columns_it_keeps() {
    use std::sync::Arc;

    use datafusion::common::{ColumnStatistics, Statistics, stats::Precision};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::projection::ProjectionExec;

    let rows = arrow::array::record_batch!(
        ("id", Int64, [1]),
        ("wide", Utf8, ["b"]),
        ("s", Utf8, ["a"])
    )
    .expect("build the rows");
    let sized = |bytes| ColumnStatistics::new_unknown().with_byte_size(Precision::Inexact(bytes));
    let leaf = stated_leaf::StatedLeaf::new(
        &[rows],
        Statistics {
            num_rows: Precision::Inexact(100),
            total_byte_size: Precision::Inexact(1_000_000),
            column_statistics: vec![sized(800), sized(998_000), sized(1_200)],
        },
    );
    let kept = [("id", 0), ("s", 2)].map(|(name, index)| {
        let column = Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>;
        (column, name.to_string())
    });
    let projection = ProjectionExec::try_new(kept, Arc::new(leaf)).expect("build the projection");
    assert_eq!(
        statistics_of(&projection).total_byte_size,
        Precision::Inexact(2_000)
    );
}

/// A cast that only packs a column into a dictionary keeps its values, so it keeps their counts
/// and bounds.
#[test]
fn a_cast_into_a_dictionary_keeps_the_statistics_of_the_column() {
    use std::sync::Arc;

    use arrow::datatypes::DataType;
    use datafusion::common::{ColumnStatistics, ScalarValue, Statistics, stats::Precision};
    use datafusion::physical_expr::expressions::{CastExpr, Column};
    use datafusion::physical_plan::projection::ProjectionExec;

    let rows = arrow::array::record_batch!(("s", Utf8, ["a"])).expect("build the rows");
    let text = |value: &str| ScalarValue::Utf8(Some(value.to_string()));
    let leaf = stated_leaf::StatedLeaf::new(
        &[rows],
        Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics::new_unknown()
                    .with_null_count(Precision::Exact(4))
                    .with_distinct_count(Precision::Exact(3))
                    .with_min_value(Precision::Exact(text("a")))
                    .with_max_value(Precision::Exact(text("c")))
                    .with_byte_size(Precision::Exact(500)),
            ],
        },
    );
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let cast = CastExpr::new(Arc::new(Column::new("s", 0)), dictionary, None);
    let projection =
        ProjectionExec::try_new([(Arc::new(cast) as _, "s".to_string())], Arc::new(leaf))
            .expect("build the projection");
    let statistics = statistics_of(&projection);
    let column = &statistics.column_statistics[0];
    let packed = |value| {
        Precision::Exact(ScalarValue::Dictionary(
            Box::new(DataType::Int32),
            Box::new(text(value)),
        ))
    };
    assert_eq!(column.null_count, Precision::Exact(4));
    assert_eq!(column.distinct_count, Precision::Exact(3));
    assert_eq!(column.min_value, packed("a"));
    assert_eq!(column.max_value, packed("c"));
    // The dictionary has another size in memory, so the size of the column is an estimate.
    assert_eq!(column.byte_size, Precision::Inexact(500));
}

/// A sum moves below a join also when a projection renames its columns, but not when the join
/// keeps few groups: 100,000 rows of `dim` keep at most a fifth of the 500,000 groups of `fact`.
#[tokio::test(flavor = "multi_thread")]
async fn eager_aggregation_is_used_through_a_renaming_and_not_below_a_selective_join() {
    use std::sync::Arc;

    let fact = arrow::array::record_batch!(("fk", Int64, [1, 1, 2]), ("amount", Int64, [1, 2, 4]))
        .expect("build the rows");
    let dim = arrow::array::record_batch!(("dk", Int64, [1, 2]), ("name", Utf8, ["a", "b"]))
        .expect("build the rows");
    for (groups, dim_rows, is_pushed) in [(100, 100, true), (500_000, 100_000, false)] {
        let ctx = spice_session(|config| {
            let options = config.options_mut();
            options.execution.target_partitions = 4;
            options.optimizer.enable_eager_aggregation = true;
        });
        let table = |rows: &arrow::array::RecordBatch, statistics| {
            Arc::new(stated_leaf::StatedLeaf::new(
                std::slice::from_ref(rows),
                statistics,
            ))
        };
        let statistics = stated_leaf::distinct(10_000_000, &[groups, 1_000]);
        ctx.register_table("fact", table(&fact, statistics))
            .expect("register the table");
        let statistics = stated_leaf::distinct(dim_rows, &[dim_rows, dim_rows]);
        ctx.register_table("dim", table(&dim, statistics))
            .expect("register the table");
        let sql = "SELECT label, sum(value) FROM (SELECT d.name AS label, f.amount AS value \
                   FROM fact f JOIN dim d ON f.fk = d.dk) GROUP BY label";
        let plan = answer(&ctx, &format!("EXPLAIN {sql}"))
            .await
            .expect("the query plans")
            .join("\n");
        assert_eq!(plan.contains("__eager_p0_0"), is_pushed, "{plan}");
        assert_eq!(sorted_answer(&ctx, sql).await, Ok(owned(&["a,3", "b,4"])));
    }
}

/// A filter that a scan refuses twice, from the `FilterExec` above it and from further up, is
/// evaluated once for a row. A condition with a volatile function keeps each evaluation.
#[test]
fn a_filter_that_a_scan_refuses_twice_is_applied_once() {
    use std::sync::Arc;

    use datafusion::config::ConfigOptions;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
    use datafusion::physical_plan::{ExecutionPlan, displayable, filter::FilterExec};

    let rows = arrow::array::record_batch!(("a", Int64, [1])).expect("build the rows");
    let leaf = stated_leaf::StatedLeaf::new(&[rows], stated_leaf::distinct(1, &[1]));
    let is_one = || {
        let a = Arc::new(Column::new("a", 0));
        Arc::new(BinaryExpr::new(a, Operator::Eq, lit(1_i64)))
    };
    let inner = FilterExec::try_new(is_one(), Arc::new(leaf.clone())).expect("build the filter");
    let outer = FilterExec::try_new(is_one(), Arc::new(inner)).expect("build the filter");
    let plan = FilterPushdown::new()
        .optimize(Arc::new(outer), &ConfigOptions::new())
        .expect("the rule runs");
    assert_eq!(
        displayable(plan.as_ref()).indent(true).to_string(),
        "FilterExec: a@0 = 1\n  StatedLeaf\n"
    );

    let random = || {
        let config = Arc::new(ConfigOptions::new());
        let random = datafusion::functions::math::random();
        let random = ScalarFunctionExpr::try_new(random, vec![], &leaf.schema(), config);
        let random = Arc::new(random.expect("build the call"));
        Arc::new(BinaryExpr::new(random, Operator::Lt, lit(0.5_f64))) as Arc<dyn PhysicalExpr>
    };
    let twice = Arc::new(BinaryExpr::new(random(), Operator::And, random()));
    let filter = FilterExec::try_new(twice, Arc::new(leaf.clone())).expect("build the filter");
    let plan = FilterPushdown::new()
        .optimize(Arc::new(filter), &ConfigOptions::new())
        .expect("the rule runs");
    assert_eq!(
        displayable(plan.as_ref()).indent(true).to_string(),
        "FilterExec: random() < 0.5 AND random() < 0.5\n  StatedLeaf\n"
    );
}

/// A row limit that reaches a projection goes on to its input.
#[test]
fn a_projection_passes_a_row_limit_to_its_input() {
    use std::sync::Arc;

    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::{
        ExecutionPlan, projection::ProjectionExec, sorts::sort::SortExec,
    };

    let sort = SortExec::new(sorted_leaf::order(), sorted_leaf::sorted_leaf(1));
    let projection = ProjectionExec::try_new(
        [(Arc::new(Column::new("v", 0)) as _, "renamed".to_string())],
        Arc::new(sort),
    )
    .expect("build the projection");
    assert_eq!(projection.fetch(), None);
    let limited = projection
        .with_fetch(Some(3))
        .expect("the projection takes the limit");
    assert_eq!(limited.fetch(), Some(3));
    assert_eq!(limited.children()[0].fetch(), Some(3));
    assert_eq!(limited.schema(), projection.schema());
}

/// A Parquet scan asks the bloom filter of a row group also for a `DECIMAL` of more than 38
/// digits. The bounds of the one row group here hold both values.
#[tokio::test(flavor = "multi_thread")]
async fn a_wide_decimal_is_looked_up_in_the_bloom_filter() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("wide.parquet");
    let ctx = spice_session(|_| {});
    run_statements(
        &ctx,
        &[&format!(
            "COPY (SELECT CAST(d AS DECIMAL(50, 2)) AS d FROM (VALUES (1), (3)) AS t(d)) \
             TO '{}' STORED AS PARQUET OPTIONS ('format.bloom_filter_on_write' 'true')",
            file.display()
        )],
    )
    .await;
    create_parquet_table(&ctx, "wide_decimals", &file).await;
    for (value, count, matched) in [(2, "0", 0), (3, "1", 1)] {
        let sql =
            format!("SELECT count(*) FROM wide_decimals WHERE d = CAST({value} AS DECIMAL(50, 2))");
        assert_eq!(answer(&ctx, &sql).await, Ok(owned(&[count])), "{sql}");
        let plan = answer(&ctx, &format!("EXPLAIN ANALYZE {sql}"))
            .await
            .expect("the query runs")
            .join("\n");
        let metric = format!("row_groups_pruned_bloom_filter=1 total → {matched} matched");
        assert!(plan.contains(&metric), "{sql}: no `{metric}` in\n{plan}");
    }
}

/// Async functions get batches of the smallest size that one of them states, or of the batch size
/// of the session, so a `LIMIT` above them stops early. Each row can cost a call to a model.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_stops_an_async_function_after_its_ideal_batch() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::BooleanArray;
    use arrow::datatypes::DataType;
    use datafusion::common::{Result, not_impl_err};
    use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion::logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
    };

    static ROWS: AtomicUsize = AtomicUsize::new(0);

    /// Is true for each row, and counts the rows it gets. Has a name and an ideal batch size.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Accept(&'static str, Option<usize>, Signature);

    impl ScalarUDFImpl for Accept {
        fn name(&self) -> &'static str {
            self.0
        }
        fn signature(&self) -> &Signature {
            &self.2
        }
        fn return_type(&self, _: &[DataType]) -> Result<DataType> {
            Ok(DataType::Boolean)
        }
        fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
            not_impl_err!("`accept` is async")
        }
    }

    #[async_trait::async_trait]
    impl AsyncScalarUDFImpl for Accept {
        fn ideal_batch_size(&self) -> Option<usize> {
            self.1
        }
        async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            ROWS.fetch_add(args.number_rows, Ordering::Relaxed);
            let accepted = BooleanArray::from(vec![true; args.number_rows]);
            Ok(ColumnarValue::Array(Arc::new(accepted)))
        }
    }

    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    for (name, size) in [("tens", Some(10)), ("hundreds", Some(100)), ("any", None)] {
        let signature = Signature::exact(vec![DataType::Int64], Volatility::Volatile);
        let function = Accept(name, size, signature);
        ctx.register_udf(AsyncScalarUDF::new(Arc::new(function)).into_scalar_udf());
    }
    // The table has batches of 50 rows.
    run_statements(
        &ctx,
        &[
            "SET datafusion.execution.batch_size = 50",
            "CREATE TABLE prompts AS SELECT value AS id FROM generate_series(1, 1000)",
            "SET datafusion.execution.batch_size = 200",
        ],
    )
    .await;
    for (condition, expected) in [
        ("tens(id)", 10),
        // Each of the two functions gets 10 rows.
        ("tens(id) AND hundreds(id)", 20),
        ("hundreds(id) AND tens(id)", 20),
        ("any(id)", 200),
    ] {
        let sql = format!("SELECT id FROM prompts WHERE {condition} LIMIT 3");
        let rows = answer(&ctx, &sql).await.expect("the query runs");
        assert_eq!(rows.len(), 3, "{sql}");
        assert_eq!(ROWS.swap(0, Ordering::Relaxed), expected, "{sql}");
    }
}

/// Work spawned through `JoinSet` or `SpawnedTask` runs with what the `IoWaitHook` carries from
/// the spawning task. The hook needs that to tell which query waits on I/O.
#[tokio::test(flavor = "multi_thread")]
async fn spawned_work_is_carried_by_the_io_wait_hook() {
    use std::any::Any;

    use datafusion::common::runtime::{IoWaitHook, JoinSet, SpawnedTask, set_io_wait_hook};
    use futures::future::{BoxFuture, LocalBoxFuture};

    tokio::task_local! {
        static QUERY: u32;
    }

    fn query() -> Option<u32> {
        QUERY.try_with(|query| *query).ok()
    }

    /// Carries `QUERY`, and leaves work that has none as it is.
    struct Carry;

    impl IoWaitHook for Carry {
        fn before_wait(&self) {}
        fn after_wait(&self) {}
        fn carry_future(
            &self,
            future: BoxFuture<'static, Box<dyn Any + Send>>,
        ) -> BoxFuture<'static, Box<dyn Any + Send>> {
            match query() {
                Some(query) => Box::pin(QUERY.scope(query, future)),
                None => future,
            }
        }
        fn carry_local_future(
            &self,
            future: LocalBoxFuture<'static, Box<dyn Any>>,
        ) -> LocalBoxFuture<'static, Box<dyn Any>> {
            match query() {
                Some(query) => Box::pin(QUERY.scope(query, future)),
                None => future,
            }
        }
        fn carry_block(
            &self,
            block: Box<dyn FnOnce() -> Box<dyn Any + Send> + Send>,
        ) -> Box<dyn FnOnce() -> Box<dyn Any + Send> + Send> {
            match query() {
                Some(query) => Box::new(move || QUERY.sync_scope(query, block)),
                None => block,
            }
        }
    }

    set_io_wait_hook(&Carry).expect("no other test sets the hook");
    QUERY
        .scope(7, async {
            let mut tasks = JoinSet::new();
            tasks.spawn(async { query() });
            tasks.spawn_blocking(query);
            let runtime = tokio::runtime::Handle::current();
            tasks.spawn_on(async { query() }, &runtime);
            tasks.spawn_blocking_on(query, &runtime);
            while let Some(carried) = tasks.join_next().await {
                assert_eq!(carried.expect("the task runs"), Some(7));
            }
            let task = SpawnedTask::spawn(async { query() });
            assert_eq!(task.join().await.expect("the task runs"), Some(7));
            let task = SpawnedTask::spawn_blocking(query);
            assert_eq!(task.join().await.expect("the task runs"), Some(7));
        })
        .await;
    // The local set runs its tasks outside the scope of the query.
    let local = tokio::task::LocalSet::new();
    let mut tasks = JoinSet::new();
    QUERY.sync_scope(7, || tasks.spawn_local_on(async { query() }, &local));
    let carried = local.run_until(async {
        QUERY.sync_scope(7, || tasks.spawn_local(async { query() }));
        tasks.join_all().await
    });
    assert_eq!(carried.await, [Some(7), Some(7)]);
}

/// parquet-rs before 53.1.0, and so `DataFusion` before 42.1.0, leaves a null count of zero out of a
/// file, so there a missing count is zero. After any other writer it is not known.
#[tokio::test(flavor = "multi_thread")]
async fn a_null_count_that_an_old_parquet_rs_left_out_is_zero() {
    use datafusion::common::stats::Precision;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::parquet::file::statistics::Statistics;

    let ctx = spice_session(|_| {});
    let dir = tempfile::tempdir().expect("temporary directory");
    let rows = arrow::array::record_batch!(("v", Int64, [1, 2])).expect("build the rows");
    for (table, created_by, expected) in [
        ("old", "parquet-rs version 52.2.0", Precision::Exact(0)),
        ("new", "parquet-rs version 53.1.0", Precision::Absent),
        ("old_df", "datafusion version 42.0.0", Precision::Exact(0)),
        ("new_df", "datafusion version 42.1.0", Precision::Absent),
        ("other", "a writer version 1.0.0", Precision::Absent),
    ] {
        let path = dir.path().join(format!("{table}.parquet"));
        let properties = WriterProperties::builder()
            .set_created_by(created_by.to_string())
            .build();
        let file = std::fs::File::create(&path).expect("create the file");
        let mut writer =
            ArrowWriter::try_new(file, rows.schema(), Some(properties)).expect("open the writer");
        writer.write(&rows).expect("write the rows");
        writer.close().expect("close the file");
        replace_statistics(
            &path,
            &[Statistics::int64(Some(1), Some(2), None, None, false)],
        );
        create_parquet_table(&ctx, table, &path).await;
        let plan = ctx
            .sql(&format!("SELECT v FROM {table}"))
            .await
            .expect("plan the query")
            .create_physical_plan()
            .await
            .expect("plan the scan");
        assert_eq!(
            statistics_of(plan.as_ref()).column_statistics[0].null_count,
            expected,
            "{created_by}"
        );
    }
}

/// The results cache finds a plan by its hash. Two calls that take a column and differ in a
/// constant argument have other rows, so their plans have other hashes.
#[tokio::test(flavor = "multi_thread")]
async fn correlated_calls_with_other_constant_arguments_have_other_plan_hashes() {
    use std::hash::{DefaultHasher, Hash, Hasher};
    use std::sync::Arc;

    use runtime_datafusion_udfs::flatten_json::FlattenJsonTableFunc;

    let ctx = spice_session(|_| {});
    ctx.register_udtf("flatten_json", Arc::new(FlattenJsonTableFunc::new()));
    run_statements(
        &ctx,
        &[r#"CREATE TABLE docs(body VARCHAR) AS VALUES ('{"a":{"b":1}}')"#],
    )
    .await;
    let call = |depth: u32| {
        format!(
            "SELECT f.path FROM docs d CROSS JOIN LATERAL \
             flatten_json(d.body, max_depth => {depth}) AS f"
        )
    };
    let hash = async |depth: u32| {
        let plan = ctx.state().create_logical_plan(&call(depth)).await;
        let mut hasher = DefaultHasher::new();
        plan.expect("plan the call").hash(&mut hasher);
        hasher.finish()
    };
    assert_ne!(
        sorted_answer(&ctx, &call(0)).await.expect("the call runs"),
        sorted_answer(&ctx, &call(5)).await.expect("the call runs")
    );
    assert_eq!(hash(5).await, hash(5).await);
    assert_ne!(hash(0).await, hash(5).await);
}

/// A plan with a scan in a format that this build cannot read is refused with an error.
#[test]
fn a_scan_in_a_format_that_is_not_compiled_in_is_refused() {
    use datafusion_proto::logical_plan::{AsLogicalPlan, DefaultLogicalExtensionCodec};
    use datafusion_proto::protobuf::{
        AvroFormat, ListingTableScanNode, LogicalPlanNode, Schema, VortexFormat,
        listing_table_scan_node::FileFormatType, logical_plan_node::LogicalPlanType,
    };

    let ctx = spice_session(|_| {});
    for (format, expected) in [
        (
            FileFormatType::Vortex(VortexFormat::default()),
            "Unable to decode a Vortex file scan since the `vortex` feature is not enabled",
        ),
        (
            FileFormatType::Avro(AvroFormat::default()),
            "Unable to decode an Avro file scan since the `avro` feature is not enabled",
        ),
    ] {
        let node = LogicalPlanNode {
            logical_plan_type: Some(LogicalPlanType::ListingScan(ListingTableScanNode {
                schema: Some(Schema::default()),
                file_format_type: Some(format),
                ..Default::default()
            })),
        };
        let error = node
            .try_into_logical_plan(&ctx.task_ctx(), &DefaultLogicalExtensionCodec {})
            .expect_err("the format is not compiled in");
        assert_eq!(
            error.strip_backtrace(),
            format!("This feature is not implemented: {expected}")
        );
    }
}

/// A source that gives one batch and then waits.
#[derive(Debug)]
struct OneBatchThenWait(arrow::array::RecordBatch);

impl datafusion::physical_plan::streaming::PartitionStream for OneBatchThenWait {
    fn schema(&self) -> &arrow::datatypes::SchemaRef {
        self.0.schema_ref()
    }

    fn execute(
        &self,
        _: std::sync::Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::execution::SendableRecordBatchStream {
        use futures::StreamExt;

        let rows = futures::stream::iter([Ok(self.0.clone())]).chain(futures::stream::pending());
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.0.schema(), rows),
        )
    }
}

/// A write of files whose tasks are cancelled, as when their runtime shuts down, returns an
/// error.
#[test]
fn a_file_write_whose_runtime_shuts_down_returns_an_error() {
    use std::sync::Arc;

    use datafusion::catalog::streaming::StreamingTable;
    use datafusion::common::DataFusionError;
    use datafusion::physical_plan::collect;
    use futures::{FutureExt, TryFutureExt};

    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("start a runtime")
    };
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    let rows = arrow::array::record_batch!(("v", Int64, [1, 2])).expect("build the rows");
    let source = StreamingTable::try_new(rows.schema(), vec![Arc::new(OneBatchThenWait(rows))]);
    ctx.register_table("waits", Arc::new(source.expect("build the table")))
        .expect("register the table");
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = |name: &str| dir.path().join(name).display().to_string();
    let plan = |sql: &str| {
        let query = runtime().block_on(ctx.sql(sql)).expect("plan the query");
        runtime()
            .block_on(query.create_physical_plan())
            .expect("plan the query")
    };
    let copy = |format: &str| {
        let sql = format!("COPY waits TO '{}' STORED AS {format}", path(format));
        collect(plan(&sql), ctx.task_ctx()).map_ok(|_| ()).boxed()
    };
    let scan = || plan("SELECT v FROM waits");
    // A `COPY` has a task that reads the rows, and starts the one that writes the file later.
    for (name, tasks, mut write) in [
        ("COPY to Arrow", 2, copy("ARROW")),
        ("COPY to Parquet", 2, copy("PARQUET")),
        ("CSV", 1, ctx.write_csv(scan(), path("csv")).boxed()),
        ("JSON", 1, ctx.write_json(scan(), path("json")).boxed()),
        (
            "Parquet",
            1,
            ctx.write_parquet(scan(), path("parquet"), None).boxed(),
        ),
    ] {
        let write_runtime = runtime();
        write_runtime.block_on(async {
            let started = || write_runtime.metrics().num_alive_tasks() >= tasks;
            for _ in 0..1_000 {
                if started() {
                    break;
                }
                assert!(write.as_mut().now_or_never().is_none(), "{name} waits");
                tokio::task::yield_now().await;
            }
            assert!(started(), "{name} starts its tasks");
        });
        drop(write_runtime);
        let error = runtime()
            .block_on(write)
            .expect_err("the tasks are cancelled");
        assert!(
            matches!(error.find_root(), DataFusionError::ExecutionJoin(e) if e.is_cancelled()),
            "{name}: {error}"
        );
    }
}

/// The final merge of a spilled sort leaves memory for the partitions of the sort that still
/// read their input. Without that, each of these limits is too low for the second partition.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_can_sort_while_another_one_merges_its_spilled_runs() {
    use std::sync::Arc;

    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, expressions::Column};
    use datafusion::physical_plan::{ExecutionPlan, sorts::sort::SortExec};
    use futures::TryStreamExt;

    // 7919 and 65537 have no common factor, so no key comes twice.
    let keys =
        |partition: i64| (0..16_384).map(move |row| (partition * 16_384 + row) * 7919 % 65537);
    let partitions: Vec<Vec<RecordBatch>> = (0..2)
        .map(|partition| {
            let pad =
                StringArray::from_iter_values(keys(partition).map(|key| format!("{key:0500}")));
            let keys = Int64Array::from_iter_values(keys(partition));
            let rows = RecordBatch::try_from_iter([
                ("k", Arc::new(keys) as _),
                ("pad", Arc::new(pad) as _),
            ])
            .expect("build a partition");
            (0..64).map(|batch| rows.slice(batch * 256, 256)).collect()
        })
        .collect();
    let sorted_keys = |batches: &[RecordBatch]| -> Vec<i64> {
        let columns = batches.iter().map(|batch| {
            let keys = batch.column(0).as_any().downcast_ref::<Int64Array>();
            keys.expect("the keys are integers").values().to_vec()
        });
        columns.collect::<Vec<_>>().concat()
    };
    let expected = |partition: i64| {
        let mut all: Vec<i64> = keys(partition).collect();
        all.sort_unstable();
        all
    };
    for limit_kib in [1_700, 1_800, 3_200, 3_300] {
        let source = MemorySourceConfig::try_new_exec(&partitions, partitions[0][0].schema(), None)
            .expect("build the source");
        let order =
            LexOrdering::from([PhysicalSortExpr::new_default(Arc::new(Column::new("k", 0)))]);
        let sort = SortExec::new(order, source).with_preserve_partitioning(true);
        let mut config = get_df_default_config();
        let execution = &mut config.options_mut().execution;
        execution.batch_size =
            datafusion::config::ConfigNonZeroUsize::try_new(256).expect("not zero");
        execution.sort_spill_reservation_bytes = 128 << 10;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(limit_kib << 10)))
            .build_arc()
            .expect("build the runtime");
        let task = SessionContext::new_with_config_rt(config, runtime).task_ctx();

        let mut merging = sort.execute(0, Arc::clone(&task)).expect("start the sort");
        let first = merging.try_next().await.expect("merge the first rows");
        let mut merged = vec![first.expect("the sort has rows")];
        let spills = sort.metrics().and_then(|metrics| metrics.spill_count());
        assert!(spills > Some(2), "{limit_kib} KiB: {spills:?} runs");
        let other = sort.execute(1, task).expect("start the other partition");
        let other: Result<Vec<RecordBatch>, _> = other.try_collect().await;
        let other = other.unwrap_or_else(|error| panic!("{limit_kib} KiB: {error}"));
        assert_eq!(sorted_keys(&other), expected(1));
        merged.extend(
            merging
                .try_collect::<Vec<_>>()
                .await
                .expect("merge the rest"),
        );
        assert_eq!(sorted_keys(&merged), expected(0));
    }
}

/// A spill keeps an order by group columns only. The input here is also sorted by an expression
/// over them, and the first groups by that expression are still the right ones after a spill.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_that_spills_is_sorted_again_by_an_expression() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("ordered.csv");
    // `c - 10000 * a` goes up from -20000 to -1, and `c, a` is another order.
    let rows: Vec<String> = (0..20_000)
        .map(|row| format!("0,{},{}\n", 2 - row / 10_000, row % 10_000))
        .collect();
    std::fs::write(&file, rows.concat()).expect("write the file");
    let ctx = spice_session(|config| {
        let execution = &mut config.options_mut().execution;
        execution.target_partitions = 1;
        execution.batch_size =
            datafusion::config::ConfigNonZeroUsize::try_new(128).expect("not zero");
    });
    run_statements(
        &ctx,
        &[
            &format!(
                "CREATE EXTERNAL TABLE ordered_by_expression(g BIGINT, a BIGINT, c BIGINT) \
                 STORED AS CSV WITH ORDER (g, c - 10000 * a) LOCATION '{}' \
                 OPTIONS ('format.has_header' 'false')",
                file.display()
            ),
            "SET datafusion.runtime.memory_limit = '500K'",
        ],
    )
    .await;
    let sql = "SELECT c - 10000 * a, count(*) FROM ordered_by_expression GROUP BY c, a, g \
               ORDER BY g, c - 10000 * a LIMIT 3";
    let (groups, spills) = answer_and_spills(&ctx, sql).await;
    assert_eq!(groups, Ok(owned(&["-20000,1", "-19999,1", "-19998,1"])));
    assert!(spills > 0, "the aggregate spills");
}

/// A sort copies the rows of a batch that is a slice of a large one, also when its strings are
/// views. Otherwise it reserves the bytes of the large batch for each slice, and spills.
#[tokio::test(flavor = "multi_thread")]
async fn a_sort_over_slices_of_one_batch_of_string_views_does_not_spill() {
    use std::sync::Arc;

    use arrow::array::{RecordBatch, StringViewArray};
    use datafusion::datasource::MemTable;

    // 7919 and 8192 have no common factor, so the keys are 0 to 8191 in another order.
    let text = |key: usize| format!("{key:0100}");
    let views = StringViewArray::from_iter_values((0..8192).map(|row| text(row * 7919 % 8192)));
    let slices: Vec<RecordBatch> = (0..64)
        .map(|slice| {
            RecordBatch::try_from_iter([("s", Arc::new(views.slice(slice * 128, 128)) as _)])
                .expect("build a slice")
        })
        .collect();
    let ctx = spice_session(|config| {
        let execution = &mut config.options_mut().execution;
        execution.target_partitions = 1;
        execution.sort_spill_reservation_bytes = 1 << 20;
    });
    let table = MemTable::try_new(slices[0].schema(), vec![slices]).expect("build the table");
    ctx.register_table("sliced", Arc::new(table))
        .expect("register the table");
    // The rows take about 1 MB, and the sort twice as much.
    run_statements(&ctx, &["SET datafusion.runtime.memory_limit = '8M'"]).await;
    let (sorted, spills) = answer_and_spills(&ctx, "SELECT s FROM sliced ORDER BY s").await;
    assert_eq!(sorted, Ok((0..8192).map(text).collect()));
    assert_eq!(spills, 0);
}

/// The error for a selected column that is not grouped names the column, and no wildcard,
/// which the query does not have.
#[tokio::test(flavor = "multi_thread")]
async fn the_error_for_an_ungrouped_column_names_only_the_column() {
    let ctx = spice_session(|_| {});
    run_statements(&ctx, &["CREATE TABLE ungrouped(a INT, b INT)"]).await;
    let error = answer(&ctx, "SELECT a, b FROM ungrouped GROUP BY a")
        .await
        .expect_err("`b` is not grouped");
    assert!(
        error.contains(r#"column "ungrouped.b" must appear in the GROUP BY clause"#),
        "{error}"
    );
    assert!(!error.contains("wildcard"), "{error}");
}

/// A new name for an expression that has an alias takes the place of that alias, with its
/// qualifier, in each of the four methods that give a name.
#[test]
fn renaming_an_aliased_expression_replaces_its_alias() {
    use datafusion::common::TableReference;
    use datafusion::common::metadata::FieldMetadata;
    use datafusion::logical_expr::{Expr, col};
    use std::collections::HashMap;

    let named = || col("a").alias_qualified(Some("t"), "first");
    let metadata = Some(FieldMetadata::from(HashMap::from([(
        "key".to_string(),
        "value".to_string(),
    )])));
    let cases = [
        ("alias", named().alias("second"), None, None),
        (
            "alias_with_metadata",
            named().alias_with_metadata("second", metadata.clone()),
            None,
            metadata.clone(),
        ),
        (
            "alias_qualified",
            named().alias_qualified(Some("u"), "second"),
            Some("u"),
            None,
        ),
        (
            "alias_qualified_with_metadata",
            named().alias_qualified_with_metadata(Some("u"), "second", metadata.clone()),
            Some("u"),
            metadata,
        ),
    ];
    for (method, renamed, relation, metadata) in cases {
        let Expr::Alias(alias) = renamed else {
            panic!("{method}: a renamed expression is an alias");
        };
        assert_eq!(*alias.expr, col("a"), "{method}");
        assert_eq!(alias.name, "second", "{method}");
        assert_eq!(
            alias.relation,
            relation.map(TableReference::bare),
            "{method}"
        );
        assert_eq!(alias.metadata, metadata, "{method}");
    }
}

/// spiceai/datafusion#365. Without it, a `LIMIT` above nested windows keeps too few
/// rows below them: only as many as one of the frames reaches ahead, not both, and
/// too few for a `LAG` or `LEAD` that the planner reverses.
#[tokio::test]
async fn a_limit_over_nested_windows_keeps_the_rows_that_all_frames_reach() {
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 4;
    });
    run_statements(
        &ctx,
        &["CREATE TABLE few(id BIGINT) AS SELECT value FROM generate_series(1, 40)"],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT id, max(m) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS r \
             FROM (SELECT id, max(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS m \
               FROM few) \
             ORDER BY id LIMIT 1",
            "1,3",
        ),
        (
            "SELECT id, lag(m, 2) OVER (ORDER BY id DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS r \
             FROM (SELECT id, max(id) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS m \
               FROM few) \
             ORDER BY id LIMIT 1",
            "1,4",
        ),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(&[expected])), "{sql}");
    }
}

/// spiceai/datafusion#369, a backport of apache/datafusion#27207. Without it, a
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

/// spiceai/datafusion#373, a backport of apache/datafusion#27118. Without it, the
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

/// spiceai/datafusion#374, backports of apache/datafusion#27222 and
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

/// spiceai/datafusion#376. Without it, a `GROUP BY` that spills returns its groups
/// in the order of its keys, not in the order that the plan declares and that the
/// `LIMIT` above relies on. It cannot keep an order by an expression, so over a
/// bounded input the plan has a sort there.
#[tokio::test]
async fn groups_that_spill_keep_the_order_that_the_plan_declares() {
    use std::sync::Arc;

    use datafusion::physical_plan::{aggregates::AggregateExec, collect};

    let dir = tempfile::tempdir().expect("temporary directory");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    let file = dir.path().join("ordered.csv");
    let table = |name: &str, order: &str| {
        format!(
            "CREATE EXTERNAL TABLE {name}(a BIGINT, c BIGINT, k BIGINT) STORED AS CSV \
             WITH ORDER ({order}) LOCATION '{}' OPTIONS ('format.has_header' 'true')",
            file.display()
        )
    };
    run_statements(
        &ctx,
        &[
            &format!(
                "COPY (SELECT 2 - value / 10000 AS a, value % 10000 AS c, 9999 - value % 10000 AS k \
                 FROM generate_series(0, 19999) ORDER BY value) TO '{}' \
                 STORED AS CSV OPTIONS ('format.has_header' 'true')",
                file.display()
            ),
            &table("by_columns", "a DESC, c"),
            &table("by_expression", "c - 10000 * a"),
            // Small batches let an aggregate spill and still fit into the limit.
            "SET datafusion.execution.batch_size = 1024",
            "SET datafusion.runtime.memory_limit = '600K'",
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT a, count(*) FROM by_columns GROUP BY k, a ORDER BY a DESC LIMIT 3",
            ["2,1", "2,1", "2,1"],
        ),
        (
            "SELECT c - 10000 * a AS s, count(*) FROM by_expression GROUP BY c, a \
             ORDER BY c - 10000 * a LIMIT 3",
            ["-20000,1", "-19999,1", "-19998,1"],
        ),
    ] {
        let frame = ctx.sql(sql).await.expect("query plans");
        let plan = frame.create_physical_plan().await.expect("query plans");
        let batches = collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("query runs");
        assert_eq!(render(&batches), Ok(owned(&expected)), "{sql}");
        let spills = spills_of::<AggregateExec>(&plan).expect("plan is walked");
        assert!(spills > 0, "the aggregate has to spill: {sql}");
    }
}

/// Backports of apache/datafusion#27597 and apache/datafusion#27620. Without the
/// first, the planner takes another column for the unique one after a projection
/// and drops the sort keys behind it. Without the second, it does the same behind
/// the columns of a `UNIQUE` constraint in which several rows have a NULL.
#[tokio::test]
async fn sort_keys_behind_a_column_that_is_not_unique_are_kept() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let file = dir.path().join("o.csv");
    std::fs::write(&file, "a,b,c,v\n1,1,0,3\n1,,0,2\n1,,0,1\n").expect("file is written");
    let ctx = spice_session(|config| {
        config.options_mut().execution.target_partitions = 1;
    });
    run_statements(
        &ctx,
        &[
            "CREATE TABLE s(k INT NOT NULL) AS VALUES (7), (3), (5), (1), (3), (5), (1), (7), (2), (2), (2)",
            &format!(
                "CREATE EXTERNAL TABLE o(a INT NOT NULL, b INT, c INT NOT NULL, v INT NOT NULL, UNIQUE (a, b)) \
                 STORED AS CSV WITH ORDER (a, b, c) LOCATION '{}' OPTIONS ('format.has_header' 'true')",
                file.display()
            ),
        ],
    )
    .await;
    for (sql, expected) in [
        (
            "SELECT c, k FROM (SELECT k, count(*) AS c FROM s GROUP BY k ORDER BY c LIMIT 10) \
             ORDER BY c, k",
            &["2,1", "2,3", "2,5", "2,7", "3,2"][..],
        ),
        (
            "SELECT v, row_number() OVER (ORDER BY a, b, c, v) AS n FROM o ORDER BY n",
            &["3,1", "1,2", "2,3"],
        ),
    ] {
        assert_eq!(answer(&ctx, sql).await, Ok(owned(expected)), "{sql}");
    }
}

/// spiceai/datafusion#382. The results cache makes its key from the logical plan.
/// Without the change, the plan of a `LATERAL` call that uses no column of another
/// table has only the name of the function, and nested arguments lose their
/// parentheses, so a call is answered with the rows of another one. A call that uses
/// such a column has other plans without the change too, but the same hash, which
/// `results-cache-table-functions.yaml` covers.
#[tokio::test]
async fn calls_of_a_table_function_with_other_arguments_have_other_plans() {
    let state = spice_session(|_| {}).state();
    let plan = async |call: &str| {
        state
            .create_logical_plan(&format!(
                "SELECT g.value FROM (VALUES (1)) AS a(i) CROSS JOIN {call} AS g"
            ))
            .await
            .expect("query plans")
    };
    for (call, other) in [
        (
            "LATERAL generate_series(1, 2)",
            "LATERAL generate_series(1, 3)",
        ),
        (
            "generate_series(1, (5 - 2) - 1)",
            "generate_series(1, 5 - (2 - 1))",
        ),
    ] {
        assert_eq!(plan(call).await, plan(call).await, "{call}");
        assert_ne!(plan(call).await, plan(other).await, "{call} and {other}");
    }
}
