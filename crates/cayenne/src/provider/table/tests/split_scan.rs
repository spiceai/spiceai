/*
Copyright 2026 The Spice.ai OSS Authors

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

//! A partial aggregate split over the servers that share a table: together the
//! servers read every row once, whether it is in a data file or still in
//! memory, and a plan whose rows depend on more than the named files is not
//! split. The servers here are plans in one process; expected answers come from
//! a `MemTable` of the rows the test wrote.

use super::inline_json_keys;
use super::staged_files::Fixture;
use super::*;
use crate::metastore::object_native::NativeCatalogConfig;
use crate::optimizer_rules::{CayenneFileAggregateCacheRewriter, CayenneTopKFileOrder};
use crate::provider::split_scan::{CayenneFilesScanExec, SplitOver, run_part, split_scan};
use arrow::array::{Int64Array, StringArray};
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::displayable;
use datafusion::physical_plan::union::UnionExec;
use datafusion::prelude::{col, lit};
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use object_store::memory::InMemory;
use std::cell::RefCell;

const SERVERS: usize = 3;
const FILES: i64 = 12;

/// A table of 12 data files of 5 rows and 3 rows in memory, and those rows.
async fn table(name: &'static str, ctx: &SessionContext) -> (Fixture, Vec<i64>) {
    let fixture = Fixture::keeping_rows_inline(
        name,
        ctx,
        Arc::new(InMemory::new()),
        NativeCatalogConfig::default(),
    )
    .await;
    let mut written = Vec::new();
    for file in 0..FILES {
        let ids: Vec<i64> = (file * 100..file * 100 + 5).collect();
        let batch = fixture.stage(&ids).await;
        fixture.commit(batch).await;
        written.extend(ids);
    }
    let in_memory = [5_001, 5_002, 5_003];
    insert_batch(
        &fixture.provider,
        id_value_batch(
            fixture.provider.schema(),
            &in_memory,
            &in_memory.map(|id| id * 10),
        ),
    )
    .await;
    written.extend(in_memory);
    ctx.register_table(name, Arc::new(fixture.provider.clone_for_write()))
        .expect("register the table");
    (fixture, written)
}

fn session() -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_physical_optimizer_rule(Arc::new(CayenneTopKFileOrder::new()));
    SessionContext::new_with_state(state.build())
}

struct Split {
    plan: Arc<dyn ExecutionPlan>,
    /// For each file scan of the plan, what each server reads.
    shares: Vec<Vec<Arc<dyn ExecutionPlan>>>,
}

fn split(plan: &Arc<dyn ExecutionPlan>) -> Option<Split> {
    let scans = RefCell::new(Vec::new());
    let split = split_scan(
        plan,
        &SplitOver {
            servers: SERVERS,
            home: &|file| file.bytes().map(usize::from).sum::<usize>() % SERVERS,
            worth: &|_| true,
            shares: &|whole, shares| {
                scans.borrow_mut().push((Arc::clone(&whole), shares));
                Ok(whole)
            },
            collect: &|plan| {
                let on_server = |server: usize| {
                    Arc::clone(&plan)
                        .transform_up(|node| {
                            Ok(
                                match scans.borrow().iter().find(|(w, _)| Arc::ptr_eq(w, &node)) {
                                    Some((_, shares)) => {
                                        Transformed::yes(Arc::clone(&shares[server]))
                                    }
                                    None => Transformed::no(node),
                                },
                            )
                        })
                        .data()
                        .and_then(run_part)
                };
                UnionExec::try_new(
                    (0..SERVERS)
                        .map(on_server)
                        .collect::<datafusion_common::Result<_>>()?,
                )
            },
        },
    )
    .expect("the plan can be rebuilt")?;
    Some(Split {
        plan: split,
        shares: scans
            .into_inner()
            .into_iter()
            .map(|(_, shares)| shares)
            .collect(),
    })
}

async fn plan(ctx: &SessionContext, query: &str) -> Arc<dyn ExecutionPlan> {
    ctx.sql(query)
        .await
        .expect("the query is valid")
        .create_physical_plan()
        .await
        .expect("plan the query")
}

async fn rows(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> String {
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("run the plan");
    arrow::util::pretty::pretty_format_batches(&batches)
        .expect("print the rows")
        .to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn split_aggregates_read_every_row_once() {
    let ctx = session();
    let (fixture, written) = table("split_every_row", &ctx).await;
    let name = fixture.name;
    let expected = session();
    let values: Vec<i64> = written.iter().map(|id| id * 10).collect();
    let batch = id_value_batch(fixture.provider.schema(), &written, &values);
    expected
        .register_table(
            name,
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("MemTable")),
        )
        .expect("register the expected rows");

    for query in [
        format!("SELECT count(*) AS n FROM {name} WHERE value >= 0"),
        format!("SELECT count(*) AS n, sum(id) AS s FROM {name} WHERE value >= 3010"),
        format!(
            "SELECT id % 5 AS k, count(*) AS n, sum(value) AS s FROM {name} GROUP BY 1 ORDER BY 1"
        ),
        format!("SELECT count(DISTINCT id % 7) AS n FROM {name}"),
        format!(
            "SELECT id % 5 AS k, avg(value) AS a FROM {name} WHERE id > 200 GROUP BY 1 HAVING count(*) > 2 ORDER BY 2 LIMIT 3"
        ),
        format!("SELECT id, value FROM {name} ORDER BY id DESC LIMIT 7"),
        format!("SELECT id FROM {name} WHERE id % 100 = 1 ORDER BY value LIMIT 9"),
    ] {
        let plan = plan(&ctx, &query).await;
        let whole = displayable(plan.as_ref()).indent(true).to_string();
        let Some(split) = split(&plan) else {
            panic!("{query} was not split:\n{whole}");
        };
        // A top-K is split after it ran for a while, which must not show in the parts.
        if query.contains("LIMIT 7") || query.contains("LIMIT 9") {
            rows(&ctx, plan).await;
        }
        for shares in &split.shares {
            assert_eq!(shares.len(), SERVERS);
            for share in shares {
                assert!(
                    share.is::<CayenneFilesScanExec>(),
                    "a server reads only files"
                );
            }
        }
        assert_eq!(
            rows(&ctx, split.plan).await,
            rows(&expected, self::plan(&expected, &query).await).await,
            "{query}\n{whole}"
        );
    }
}

/// A server's part takes what it computed of a file before from the cache its
/// own queries use, when the whole plan did, and returns the same rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_answers_files_from_the_servers_cache() {
    let ctx = session();
    let (fixture, _) = table("split_cached_files", &ctx).await;
    let cache = Arc::clone(fixture.provider.context().file_aggregate_cache());
    let query = format!(
        "SELECT count(*) AS n, sum(value) AS s FROM {} WHERE value >= 0",
        fixture.name
    );
    let whole = rows(&ctx, plan(&ctx, &query).await).await;
    let cached = SessionStateBuilder::from(ctx.state())
        .with_physical_optimizer_rule(Arc::new(CayenneFileAggregateCacheRewriter::new()))
        .build();
    let cached = SessionContext::new_with_state(cached);
    let files = FILES.unsigned_abs();
    for (planned, hits) in [(&ctx, 0), (&ctx, 0), (&cached, 0), (&cached, files)] {
        let split = split(&plan(planned, &query).await).expect("the query is split");
        assert_eq!(rows(&ctx, split.plan).await, whole);
        assert_eq!(cache.counters().hits, hits);
    }
}

/// The names of files say nothing about deleted rows, so another server would
/// return them.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_deleted_rows_is_not_split() {
    let ctx = session();
    let (fixture, written) = table("split_deleted_rows", &ctx).await;
    let query = format!(
        "SELECT count(*) AS n FROM {} WHERE value >= 0",
        fixture.name
    );
    assert!(split(&plan(&ctx, &query).await).is_some(), "precondition");

    let delete = fixture
        .provider
        .delete_from(&ctx.state(), vec![col("id").eq(lit(301_i64))])
        .await
        .expect("plan the delete");
    rows(&ctx, delete).await;

    let plan = plan(&ctx, &query).await;
    assert!(split(&plan).is_none());
    assert!(
        rows(&ctx, plan)
            .await
            .contains(&format!("| {} |", written.len() - 1))
    );
}

/// A limit below the aggregate is over all rows, not over each server's.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_over_a_limit_is_not_split() {
    let ctx = session();
    let (fixture, _) = table("split_limit", &ctx).await;
    let query = format!(
        "SELECT count(*) AS n, sum(id) AS s FROM (SELECT id FROM {} LIMIT 7)",
        fixture.name
    );
    assert!(split(&plan(&ctx, &query).await).is_none());
}

/// A scan in the order of the aggregate gives it the first row first, and a
/// server's part may not.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_of_rows_in_an_order_is_not_split() {
    let ctx = session();
    let (fixture, _) = table("split_ordered_rows", &ctx).await;
    for ordered in ["first_value", "last_value", "array_agg"] {
        let query = format!(
            "SELECT {ordered}(value ORDER BY id) AS v FROM {}",
            fixture.name
        );
        assert!(split(&plan(&ctx, &query).await).is_none(), "{query}");
    }
}

/// The adapter that reads the keys of a JSON column also returns a string column
/// as a dictionary, which needs no adapter.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_of_dictionaries_is_split_and_one_of_json_keys_is_not() {
    let files_only = VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        ..VortexConfig::default()
    };
    let provider = inline_json_keys::table("split_dictionaries", false, files_only).await;
    for file in 0..FILES {
        // Files that store the column as a dictionary, files that do not, a value
        // only one file has, and NULL.
        let documents: Vec<Option<String>> = (0..600)
            .map(|row| match row {
                0 => None,
                1 => Some(format!("{{\"url.path\": \"/only/{file}\"}}")),
                _ if file % 2 == 0 => Some(format!("{{\"url.path\": \"/{}\"}}", row % 3)),
                _ => Some(format!("{{\"url.path\": \"/{row}\"}}")),
            })
            .collect();
        let batch = RecordBatch::try_new(
            provider.schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(file * 600..(file + 1) * 600)),
                Arc::new(StringArray::from(documents)),
            ],
        )
        .expect("rows");
        insert_batch(&provider, batch).await;
    }
    let ctx = inline_json_keys::session(&provider, true);
    let query = "SELECT attributes, count(*) AS n FROM t GROUP BY 1 ORDER BY 1";
    let whole = plan(&ctx, query).await;
    let mut groups_on_dictionary = false;
    whole
        .apply(|node| {
            groups_on_dictionary |= node.is::<AggregateExec>()
                && matches!(node.schema().field(0).data_type(), DataType::Dictionary(..));
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("a walk");
    assert!(groups_on_dictionary, "precondition");
    let split = split(&whole).expect("the query is split");
    assert_eq!(rows(&ctx, split.plan).await, rows(&ctx, whole).await);

    let query = "SELECT json_get_str(attributes, 'url.path') AS p, count(*) AS n FROM t GROUP BY 1";
    assert!(self::split(&plan(&ctx, query).await).is_none());
}
