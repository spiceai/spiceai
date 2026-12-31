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

//! A `LIMIT` and an `ORDER BY` must survive `CayenneAntiJoinSortMergeRewriter`.
//!
//! `LimitPushdown` folds a `LIMIT` above a hash join into the join's `fetch`
//! and drops the limit node when nothing above the join merges partitions, so
//! on a single-partition join output the join's `fetch` is the only limit in
//! the plan. `SortMergeJoinExec` has no `fetch`; a rewrite that does not carry
//! it over returns every joined row of a `LIMIT n` query.
//!
//! Every query runs in a session with the rewriter and in one without it. One
//! partition makes the join output a single partition, and the memory gate is
//! set low enough that every build side here counts as oversized.

use crate::common;

use std::sync::Arc;

use arrow::array::{Float64Array, Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::optimizer_rules::{CayenneAntiJoinSortMergeRewriter, CayenneOptimizerConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use common::TestFixture;
use datafusion::datasource::TableProvider;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionConfig, SessionContext};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

const CUSTOMERS: i32 = 300;
const ORDERS: i32 = 3_000;

/// Each query, the same query without its `LIMIT`/`OFFSET` (whose rows the
/// limited answer must be drawn from), and the number of rows the limited
/// query returns.
const CASES: &[(&str, &str, usize)] = &[
    (
        "SELECT c_name, o_id FROM customer JOIN orders ON c_id = o_c_id LIMIT 7",
        "SELECT c_name, o_id FROM customer JOIN orders ON c_id = o_c_id",
        7,
    ),
    (
        "SELECT c_name, o_id FROM customer JOIN orders ON c_id = o_c_id LIMIT 5 OFFSET 2",
        "SELECT c_name, o_id FROM customer JOIN orders ON c_id = o_c_id",
        5,
    ),
    // An aggregated build side of a full outer join is rewritten whatever its
    // size, and through the coalescing path.
    (
        "SELECT x.k, o_id FROM \
           (SELECT c_nation AS k, count(*) AS n FROM customer GROUP BY c_nation) x \
         FULL JOIN orders ON x.k = o_id LIMIT 3",
        "SELECT x.k, o_id FROM \
           (SELECT c_nation AS k, count(*) AS n FROM customer GROUP BY c_nation) x \
         FULL JOIN orders ON x.k = o_id",
        3,
    ),
    (
        "SELECT o_id FROM orders WHERE o_c_id IN (SELECT c_id FROM customer) LIMIT 4",
        "SELECT o_id FROM orders WHERE o_c_id IN (SELECT c_id FROM customer)",
        4,
    ),
];

async fn file_backed_table(
    fixture: &TestFixture,
    name: &str,
    batch: RecordBatch,
) -> TestResult<Arc<CayenneTableProvider>> {
    let schema: SchemaRef = batch.schema();
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let options = CreateTableOptions {
        table_name: name.to_string(),
        schema,
        primary_key: Vec::new(),
        on_conflict: None,
        base_path: fixture.data_store.base_path(name),
        partition_column: None,
        vortex_config: VortexConfig {
            inline_max_rows: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    };
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create(catalog, ctx.runtime_env(), options)
            .await?,
    );
    common::insert_batch(table.as_ref(), batch).await?;
    Ok(table)
}

fn customer_batch() -> TestResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("c_id", DataType::Int32, false),
        Field::new("c_nation", DataType::Int32, false),
        Field::new("c_name", DataType::Utf8, false),
    ]));
    let ids: Vec<i32> = (1..=CUSTOMERS).collect();
    let nations: Vec<i32> = ids.iter().map(|id| id % 25).collect();
    let names: Vec<String> = ids.iter().map(|id| format!("customer-{id}")).collect();
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(nations)),
            Arc::new(StringArray::from(names)),
        ],
    )?)
}

/// Some orders have no customer: their `o_c_id` is `NULL` or matches none.
fn orders_batch() -> TestResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("o_id", DataType::Int32, false),
        Field::new("o_c_id", DataType::Int32, true),
        Field::new("o_total", DataType::Float64, true),
    ]));
    let ids: Vec<i32> = (1..=ORDERS).collect();
    let customers: Vec<Option<i32>> = ids
        .iter()
        .map(|id| (id % 50 != 0).then_some(id % (CUSTOMERS + 20) + 1))
        .collect();
    let totals: Vec<Option<f64>> = ids
        .iter()
        .map(|id| (id % 7 != 0).then_some(f64::from(id % 1_000) / 8.0))
        .collect();
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(customers)),
            Arc::new(Float64Array::from(totals)),
        ],
    )?)
}

/// `partitions` partitions and a memory gate every build side here exceeds, with
/// or without the rewriter.
fn session(with_rewriter: bool, partitions: usize) -> SessionContext {
    let mut cayenne = CayenneOptimizerConfig::default();
    cayenne.sort_merge_memory_pool_bytes = Some(1_024);
    let mut config = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_option_extension(cayenne);
    if partitions > 1 {
        // The rewriter leaves joins that broadcast their small build side alone.
        let optimizer = &mut config.options_mut().optimizer;
        optimizer.hash_join_single_partition_threshold = 0;
        optimizer.hash_join_single_partition_threshold_rows = 0;
    }
    let mut builder = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features();
    if with_rewriter {
        builder =
            builder.with_physical_optimizer_rule(Arc::new(CayenneAntiJoinSortMergeRewriter::new()));
    }
    SessionContext::new_with_state(builder.build())
}

async fn rows(ctx: &SessionContext, sql: &str) -> TestResult<Vec<String>> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let mut rendered = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                rendered.push(array_value_to_string(column, row)?);
            }
            rows.push(rendered.join(","));
        }
    }
    Ok(rows)
}

async fn plan_of(ctx: &SessionContext, sql: &str) -> TestResult<String> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    Ok(displayable(plan.as_ref()).indent(true).to_string())
}

async fn a_limit_survives_the_sort_merge_rewrite_impl(fixture: TestFixture) -> TestResult<()> {
    let customer = file_backed_table(&fixture, "customer", customer_batch()?).await?;
    let orders = file_backed_table(&fixture, "orders", orders_batch()?).await?;

    for partitions in [1, 4] {
        let with_rewriter = session(true, partitions);
        let reference = session(false, partitions);
        for ctx in [&with_rewriter, &reference] {
            ctx.register_table("customer", Arc::clone(&customer) as Arc<dyn TableProvider>)?;
            ctx.register_table("orders", Arc::clone(&orders) as Arc<dyn TableProvider>)?;
        }

        for &(sql, unlimited_sql, expected) in CASES {
            // The rewrite must be in play for the comparison to mean anything.
            let plan = plan_of(&with_rewriter, sql).await?;
            assert!(
                plan.contains("SortMergeJoin"),
                "precondition: the rewriter must turn this join into a sort-merge join: {sql}\n{plan}"
            );

            let mut all_rows = rows(&reference, unlimited_sql).await?;
            assert!(
                all_rows.len() > expected,
                "precondition: {unlimited_sql} must return more rows than the limit, got {}",
                all_rows.len()
            );
            assert_eq!(
                rows(&reference, sql).await?.len(),
                expected,
                "precondition: without the rewriter {sql} returns {expected} rows"
            );

            let got = rows(&with_rewriter, sql).await?;
            assert_eq!(
                got.len(),
                expected,
                "the sort-merge rewrite changed how many rows {sql} returns:\n{plan}"
            );
            for row in &got {
                let Some(position) = all_rows.iter().position(|candidate| candidate == row) else {
                    panic!(
                        "{sql} returned {row} more often than the query without its LIMIT:\n{plan}"
                    );
                };
                all_rows.swap_remove(position);
            }
        }
    }
    Ok(())
}

test_on_data_store!(a_limit_survives_the_sort_merge_rewrite_impl);

/// Queries with one possible answer order. `DataFusion` pushes their `ORDER BY`
/// into the join's probe side, so the join itself has to keep it.
const ORDERED: &[&str] = &[
    "SELECT c_id FROM customer WHERE NOT EXISTS \
     (SELECT 1 FROM orders WHERE o_c_id = c_id AND o_c_id % 3 <> 0) ORDER BY c_id DESC",
    "SELECT c_id FROM customer WHERE EXISTS \
     (SELECT 1 FROM orders WHERE o_c_id = c_id AND o_c_id % 3 <> 0) ORDER BY c_id DESC",
    "SELECT o_id, o_total FROM orders WHERE EXISTS \
     (SELECT 1 FROM customer WHERE c_id = o_c_id) ORDER BY o_total DESC, o_id",
    "SELECT o_id, o_c_id FROM orders WHERE EXISTS \
     (SELECT 1 FROM customer WHERE c_id = o_c_id) ORDER BY o_c_id, o_id DESC LIMIT 25",
    "SELECT o_id, o_total FROM orders WHERE EXISTS \
     (SELECT 1 FROM customer WHERE c_id = o_c_id) ORDER BY o_total NULLS FIRST, o_id LIMIT 25",
    "SELECT o_id, o_total FROM orders WHERE NOT EXISTS \
     (SELECT 1 FROM customer WHERE c_id = o_c_id) ORDER BY o_total DESC NULLS LAST, o_id",
    "SELECT o_id, c_name FROM customer JOIN orders ON c_id = o_c_id ORDER BY o_id DESC",
    // `DataFusion` pushes this limit into the build side, which still has to exceed
    // the memory gate.
    "SELECT o_id, c_name FROM customer RIGHT JOIN orders ON c_id = o_c_id \
     ORDER BY o_id DESC LIMIT 1000",
    // The sort below the join picks the rows, so the join-key sort cannot replace it.
    "SELECT o_id, c_name FROM (SELECT o_id, o_c_id FROM orders ORDER BY o_id DESC LIMIT 1000) \
     LEFT JOIN customer ON c_id = o_c_id ORDER BY o_id DESC",
];

async fn an_order_survives_the_sort_merge_rewrite_impl(fixture: TestFixture) -> TestResult<()> {
    let customer = file_backed_table(&fixture, "customer", customer_batch()?).await?;
    let orders = file_backed_table(&fixture, "orders", orders_batch()?).await?;

    for partitions in [1, 4] {
        let with_rewriter = session(true, partitions);
        let reference = session(false, partitions);
        for ctx in [&with_rewriter, &reference] {
            ctx.register_table("customer", Arc::clone(&customer) as Arc<dyn TableProvider>)?;
            ctx.register_table("orders", Arc::clone(&orders) as Arc<dyn TableProvider>)?;
        }

        for &sql in ORDERED {
            let plan = plan_of(&with_rewriter, sql).await?;
            assert!(
                plan.contains("SortMergeJoin"),
                "precondition: the rewriter must turn this join into a sort-merge join: {sql}\n{plan}"
            );
            let limit = sql
                .rsplit(' ')
                .next()
                .and_then(|word| word.parse::<usize>().ok());
            if let Some(limit) = limit {
                let above_join = plan.split("SortMergeJoin").next().unwrap_or_default();
                assert!(
                    above_join.contains(&format!("TopK(fetch={limit})")),
                    "the restored order must stop at the limit: {sql}\n{plan}"
                );
            }
            let expected = rows(&reference, sql).await?;
            assert!(expected.len() >= 25, "precondition: {sql} returns rows");
            assert_eq!(
                rows(&with_rewriter, sql).await?,
                expected,
                "the sort-merge rewrite changed the rows or their order: {sql}\n{plan}"
            );
        }
    }
    Ok(())
}

test_on_data_store!(an_order_survives_the_sort_merge_rewrite_impl);

/// Types of a semi or anti join key that `cayenne` hands to a sort-merge join.
const KEY_TYPES: &[&str] = &[
    "Int64",
    "Utf8",
    "Float64",
    "Date32",
    "Timestamp(Microsecond, None)",
    "Timestamp(Microsecond, Some(\"UTC\"))",
    "Dictionary(Int32, Utf8)",
    "Decimal128(20, 2)",
    "Decimal256(40, 2)",
    "Time32(Second)",
    "Duration(Second)",
];

/// The `z` key of `customer` and of `orders`, and whether a sort-merge join takes
/// it. A sort-merge join passes over matches when `-0.0` and `0.0` come before the
/// rest of the key.
const COMPOUND_KEYS: &[(bool, &str, &str)] = &[
    (
        true,
        "make_array(CASE WHEN c_id % 2 = 0 THEN c_id END, c_id)",
        "make_array(CASE WHEN o_id % 3 = 0 THEN o_c_id END, o_c_id)",
    ),
    (
        true,
        "named_struct('a', c_id, 'b', CASE WHEN c_id % 2 = 0 THEN 1 END)",
        "named_struct('a', o_c_id, 'b', CASE WHEN o_id % 3 = 0 THEN 1 END)",
    ),
    (
        false,
        "0.0 * CASE WHEN c_id % 2 = 0 THEN -1.0 ELSE 1.0 END",
        "0.0 * CASE WHEN o_id % 3 = 0 THEN -1.0 ELSE 1.0 END",
    ),
    (
        false,
        "make_array(0.0 * CASE WHEN c_id % 2 = 0 THEN -1.0 ELSE 1.0 END, c_id)",
        "make_array(0.0 * CASE WHEN o_id % 3 = 0 THEN -1.0 ELSE 1.0 END, o_c_id)",
    ),
];

/// Small batches, so runs of equal keys cross them.
async fn join_keys_answer_as_in_a_hash_join_impl(fixture: TestFixture) -> TestResult<()> {
    let customer = file_backed_table(&fixture, "customer", customer_batch()?).await?;
    let orders = file_backed_table(&fixture, "orders", orders_batch()?).await?;
    let (with_rewriter, reference) = (session(true, 1), session(false, 1));
    for ctx in [&with_rewriter, &reference] {
        ctx.register_table("customer", Arc::clone(&customer) as Arc<dyn TableProvider>)?;
        ctx.register_table("orders", Arc::clone(&orders) as Arc<dyn TableProvider>)?;
        ctx.sql("SET datafusion.execution.batch_size = 4").await?;
    }

    let mut queries = Vec::new();
    for key_type in KEY_TYPES {
        let key = |column| format!("arrow_cast({column}, '{key_type}')");
        let same = format!("{} = {}", key("c_id"), key("o_c_id"));
        for exists in ["EXISTS", "NOT EXISTS"] {
            queries.push((
                true,
                format!(
                    "SELECT c_id FROM customer WHERE {exists} \
                     (SELECT 1 FROM orders WHERE {same} AND o_id > 2000 AND o_c_id > 50) ORDER BY c_id"
                ),
            ));
            queries.push((
                true,
                format!(
                    "SELECT o_id FROM orders WHERE {exists} \
                     (SELECT 1 FROM customer WHERE {same}) ORDER BY o_id"
                ),
            ));
        }
    }
    for (spills, customer_key, order_key) in COMPOUND_KEYS {
        let customers = format!("(SELECT c_id, {customer_key} AS z FROM customer) c");
        let orders = format!("(SELECT o_id, o_c_id, {order_key} AS z FROM orders) o");
        let same = "c.z = o.z AND c_id = o_c_id";
        for exists in ["EXISTS", "NOT EXISTS"] {
            queries.push((
                *spills,
                format!(
                    "SELECT o_id FROM {orders} WHERE {exists} \
                     (SELECT 1 FROM {customers} WHERE {same}) ORDER BY o_id"
                ),
            ));
        }
        queries.push((
            *spills,
            format!("SELECT o_id FROM {orders} JOIN {customers} ON {same} ORDER BY o_id"),
        ));
    }

    for (spills, sql) in &queries {
        let plan = plan_of(&with_rewriter, sql).await?;
        assert_eq!(plan.contains("SortMergeJoin"), *spills, "{sql}\n{plan}");
        let expected = rows(&reference, sql).await?;
        assert!(!expected.is_empty(), "precondition: {sql} returns rows");
        assert_eq!(rows(&with_rewriter, sql).await?, expected, "{sql}\n{plan}");
    }
    Ok(())
}

test_on_data_store!(join_keys_answer_as_in_a_hash_join_impl);
