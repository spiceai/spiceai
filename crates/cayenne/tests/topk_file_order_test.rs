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

//! A top-K (`ORDER BY ... LIMIT`) reads its table's files best first, so its
//! dynamic filter skips the files whose statistics cannot beat the rows it holds,
//! and a small one keeps one heap for all partitions, so few matches fill it.
//! Neither changes the rows, nor what each scan reads.

use std::sync::Arc;

use arrow::array::TimestampNanosecondArray;
use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow::compute::{SortOptions, cast, concat_batches};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::optimizer_rules::CayenneTopKFileOrder;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::common::ScalarValue;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::TableProvider;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, collect, displayable};
use datafusion::prelude::{SessionContext, col, lit};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::source::DataSourceExec;
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use runtime_datafusion::session_config::get_df_default_config;

use crate::common;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

/// A `WHERE` clause and the ids it keeps.
type Filter = (&'static str, fn(i64) -> bool);

const TABLE: &str = "topk";
const PARTITIONS: usize = 4;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        Field::new("name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
        Field::new("float", DataType::Float64, false),
    ]))
}

fn batch(rows: impl IntoIterator<Item = (Option<i64>, Option<String>, i64)>) -> RecordBatch {
    let (mut times, mut names, mut ids) = (Vec::new(), Vec::new(), Vec::new());
    for (time, name, id) in rows {
        times.push(time);
        names.push(name);
        ids.push(id);
    }
    let ids: ArrayRef = Arc::new(Int64Array::from(ids));
    let floats = cast(&ids, &DataType::Float64).expect("float");
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampNanosecondArray::from(times)),
        Arc::new(StringArray::from(names)),
        ids,
        floats,
    ];
    RecordBatch::try_new(schema(), columns).expect("batch")
}

fn session(ordered: bool) -> SessionContext {
    let mut config = get_df_default_config();
    config.options_mut().execution.target_partitions = PARTITIONS;
    let mut state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config);
    if ordered {
        state = state.with_physical_optimizer_rule(Arc::new(CayenneTopKFileOrder::new()));
    }
    SessionContext::new_with_state(state.build())
}

/// A table that keeps a write of up to `inline_max_rows` rows in memory and writes
/// any other to a file of its own, and never compacts them.
async fn create_table(
    fixture: &common::TestFixture,
    ctx: &SessionContext,
    sort_columns: Vec<String>,
    inline_max_rows: usize,
) -> TestResult<Arc<CayenneTableProvider>> {
    let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&fixture.catalog) as _;
    let options = CreateTableOptions {
        table_name: TABLE.to_string(),
        schema: schema(),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path(TABLE),
        partition_column: None,
        vortex_config: VortexConfig {
            sort_columns,
            inline_max_rows,
            compaction_background_interval_ms: 0,
            compaction_trigger_files: usize::MAX,
            compaction_trigger_protected_snapshots: usize::MAX,
            ..VortexConfig::default()
        },
    };
    let table = fixture
        .data_store
        .create(catalog, ctx.runtime_env(), options)
        .await?;
    let table = Arc::new(table);
    ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    Ok(table)
}

fn file_scans(plan: &Arc<dyn ExecutionPlan>) -> Vec<&FileScanConfig> {
    let own = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>());
    own.into_iter()
        .chain(plan.children().into_iter().flat_map(file_scans))
        .collect()
}

/// The partitions of the coalesces in `plan`.
fn coalesced_partitions(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let own = plan
        .downcast_ref::<CoalescePartitionsExec>()
        .map_or(0, |exec| {
            exec.input().output_partitioning().partition_count()
        });
    own + plan
        .children()
        .into_iter()
        .map(coalesced_partitions)
        .sum::<usize>()
}

test_on_data_store!(a_top_k_opens_only_the_files_that_can_hold_its_rows);
/// Forty files hold ten consecutive times each, so one file answers either end of
/// `ORDER BY ts LIMIT 5`. The scan reads ahead of the heap that sets its filter, and
/// opens no file after that: also when a file has no bounds, and beside rows still in
/// memory, which put a union between the sort and the files.
///
/// What it reads ahead is a batch in each scan partition, one in each slot of the
/// coalesce's channel (a slot for each partition it reads), and the one the heap has
/// received. A file without bounds sets no filter, so it adds one more.
async fn a_top_k_opens_only_the_files_that_can_hold_its_rows(
    fixture: common::TestFixture,
) -> TestResult<()> {
    const FILES: i64 = 40;
    const ROWS: i64 = 10;
    let file = |file: i64, bounded: bool| {
        batch((file * ROWS..(file + 1) * ROWS).map(|id| (bounded.then_some(id), None, id)))
    };
    let ctx = session(true);
    let table = create_table(&fixture, &ctx, vec![], 1).await?;
    let footers = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    // From the middle out, so each file beats those written before it at one end
    // of the times, and the files that hold the two ends are written last.
    for n in 0..FILES {
        let middle = FILES / 2;
        let place = if n % 2 == 0 {
            middle + n / 2
        } else {
            middle - 1 - n / 2
        };
        common::insert_batch(&table, file(place, true)).await?;
    }
    let mut unbounded = 0;
    let mut opened = Vec::new();
    for step in ["files", "a file without bounds", "rows in memory"] {
        match step {
            "a file without bounds" => {
                common::insert_batch(&table, file(FILES, false)).await?;
                unbounded += 1;
            }
            "rows in memory" => {
                common::insert_batch(&table, batch([(Some(-1), None, -1)])).await?;
            }
            _ => {}
        }
        for (direction, expected) in [("DESC", 399..=399), ("ASC", -1..=0)] {
            let sql =
                format!("SELECT ts, id FROM {TABLE} ORDER BY ts {direction} NULLS LAST LIMIT 5");
            let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
            let coalesced = coalesced_partitions(&plan);
            assert!(coalesced >= PARTITIONS, "{step}: one heap reads a coalesce");
            footers.clear();
            let rows = collect(plan, ctx.task_ctx()).await?;
            let files = footers.list_entries().len();
            opened.push((
                step,
                direction,
                files,
                PARTITIONS + coalesced + 1 + unbounded,
            ));
            let first = rows[0].column(1).as_any().downcast_ref::<Int64Array>();
            let first = first.expect("id").value(0);
            assert!(
                expected.contains(&first),
                "{step}, {direction}: first id {first}"
            );
        }
    }
    assert!(
        opened.iter().all(|(_, _, files, most)| files <= most),
        "files opened of {FILES}, and the most expected: {opened:?}"
    );
    Ok(())
}

/// The top-K sorts in `plan`: whether each keeps a heap for every partition.
fn heaps(plan: &Arc<dyn ExecutionPlan>) -> Vec<bool> {
    let own = plan
        .downcast_ref::<SortExec>()
        .map(SortExec::preserve_partitioning);
    own.into_iter()
        .chain(plan.children().into_iter().flat_map(heaps))
        .collect()
}

test_on_data_store!(a_top_k_leaves_the_scans_as_they_were);
/// The rule changes only the order files are opened in and the number of heaps: the
/// file groups, their partitions and the ordering each scan declares stay the same,
/// for a table that declares one and for a table that declares none.
async fn a_top_k_leaves_the_scans_as_they_were(fixture: common::TestFixture) -> TestResult<()> {
    let ctx = session(false);
    let sort_columns = vec!["name".to_string(), "ts".to_string()];
    let table = create_table(&fixture, &ctx, sort_columns, 0).await?;
    for n in 0..6_i64 {
        let rows = (0..10).map(|row| (Some(n * 5 + row), Some(format!("n{row}")), n * 10 + row));
        common::insert_batch(&table, batch(rows)).await?;
    }
    let ordered = session(true);
    ordered.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    for order in ["ts DESC", "name, ts", "name, ts DESC", "name DESC"] {
        let sql = format!("SELECT * FROM {TABLE} ORDER BY {order} LIMIT 3");
        let mut shown = Vec::new();
        for ctx in [&ctx, &ordered] {
            let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
            let orderings: Vec<_> = file_scans(&plan)
                .iter()
                .map(|scan| format!("{:?}", scan.output_ordering))
                .collect();
            assert_eq!(orderings.len(), 1, "one file scan");
            let plan = displayable(plan.as_ref()).indent(true).to_string();
            let scans: Vec<_> = plan
                .lines()
                .filter(|line| line.contains("DataSourceExec"))
                .map(|line| line.trim().to_string())
                .collect();
            shown.push((scans, orderings));
        }
        assert_eq!(shown[0], shown[1], "ORDER BY {order}");
    }
    Ok(())
}

test_on_data_store!(only_a_small_top_k_under_a_merge_keeps_one_heap);
/// One heap stands in for a heap in each partition only below the merge that keeps
/// the same number of rows. On its own, a top-K returns that many for each partition.
async fn only_a_small_top_k_under_a_merge_keeps_one_heap(
    fixture: common::TestFixture,
) -> TestResult<()> {
    let ctx = session(false);
    let table = create_table(&fixture, &ctx, vec![], 0).await?;
    for n in 0..6_i64 {
        let rows = (0..10).map(|row| (Some(n * 5 + row), None, n * 10 + row));
        common::insert_batch(&table, batch(rows)).await?;
    }
    let rule = CayenneTopKFileOrder::new();
    let options = ConfigOptions::default();
    for (limit, one_heap) in [(1, true), (1024, true), (1025, false)] {
        let sql = format!("SELECT * FROM {TABLE} ORDER BY ts DESC LIMIT {limit}");
        let merge = ctx.sql(&sql).await?.create_physical_plan().await?;
        assert_eq!(heaps(&merge), [true], "LIMIT {limit}, before the rule");
        let ordered = rule.optimize(Arc::clone(&merge), &options)?;
        assert_eq!(heaps(&ordered), [!one_heap], "LIMIT {limit}");
        assert_eq!(ordered.output_partitioning().partition_count(), 1);
        assert!(!Arc::ptr_eq(&merge, &ordered), "LIMIT {limit}: file order");

        assert!(merge.is::<SortPreservingMergeExec>(), "LIMIT {limit}");
        let alone = Arc::clone(merge.children()[0]);
        let partitions = alone.output_partitioning().partition_count();
        assert!(partitions > 1, "LIMIT {limit}");
        assert_unchanged(&alone)?;
    }
    Ok(())
}

fn assert_unchanged(plan: &Arc<dyn ExecutionPlan>) -> TestResult<()> {
    let after =
        CayenneTopKFileOrder::new().optimize(Arc::clone(plan), &ConfigOptions::default())?;
    let shown = displayable(after.as_ref()).indent(true);
    assert!(Arc::ptr_eq(plan, &after), "{shown}");
    Ok(())
}

/// `plan` with a projection that keeps every column between its merge and its top-K.
fn with_projection_below_the_merge(
    plan: Arc<dyn ExecutionPlan>,
) -> TestResult<Arc<dyn ExecutionPlan>> {
    let plan = plan.transform_up(|node| {
        let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>() else {
            return Ok(Transformed::no(node));
        };
        let schema = merge.input().schema();
        let columns = schema.fields().iter().enumerate().map(|(index, field)| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
            (column, field.name().clone())
        });
        let projection = ProjectionExec::try_new(columns, Arc::clone(merge.input()))?;
        let above = SortPreservingMergeExec::new(merge.expr().clone(), Arc::new(projection));
        Ok(Transformed::yes(
            Arc::new(above.with_fetch(merge.fetch())) as _
        ))
    })?;
    assert!(plan.transformed, "no merge");
    Ok(plan.data)
}

test_on_data_store!(a_top_k_whose_filter_compares_unlike_its_sort_keeps_its_plan);
/// The filter takes -0.0 and 0.0 for equal, orders a null inside a list its own way, and
/// may round the value it compares a cast column with. The rows it drops would then
/// depend on the order they arrive in.
async fn a_top_k_whose_filter_compares_unlike_its_sort_keeps_its_plan(
    fixture: common::TestFixture,
) -> TestResult<()> {
    let ctx = session(false);
    let table = create_table(&fixture, &ctx, vec![], 0).await?;
    for n in 0..6_i64 {
        common::insert_batch(&table, batch([(Some(n), None, n)])).await?;
    }
    let by = |order: &str| format!("SELECT id FROM {TABLE} ORDER BY {order} LIMIT 2");
    for sql in [
        by("float, id"),
        by("ts DESC, float, id"),
        by("ts DESC, arrow_cast(float, 'Dictionary(Int32, Float64)'), id"),
        by("ts DESC, make_array(id), id"),
        by("ts DESC, arrow_cast(id, 'Int32')"),
        // One branch casts the column that the other sorts by as it is.
        format!(
            "SELECT id FROM (SELECT arrow_cast(id, 'Int32') AS n, id FROM {TABLE} \
             UNION ALL SELECT id AS n, id FROM {TABLE}) ORDER BY n, id LIMIT 2"
        ),
    ] {
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        assert_eq!(heaps(&plan), [true], "{sql}, before the rule");
        assert_unchanged(&plan)?;
    }
    // The projection between the merge and the sort changes nothing.
    let plan = ctx.sql(&by("ts DESC, name, id")).await?;
    let plan = plan.create_physical_plan().await?;
    let optimize = |plan| CayenneTopKFileOrder::new().optimize(plan, &ConfigOptions::default());
    assert_eq!(heaps(&optimize(Arc::clone(&plan))?), [false], "same types");
    // A table that stores its times in another unit than it shows.
    let shown = Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]);
    let shown = Arc::new(shown);
    let plan = plan.transform_up(|node| {
        Ok(if node.is::<DataSourceExec>() {
            Transformed::yes(Arc::new(SchemaCastScanExec::new(node, Arc::clone(&shown))) as _)
        } else {
            Transformed::no(node)
        })
    })?;
    assert!(plan.transformed, "no scan");
    assert_unchanged(&plan.data)?;
    Ok(())
}

test_on_data_store!(a_merge_that_also_sorts_by_the_branch_keeps_its_plan);
/// Each branch of a union holds one value of `tag`, so the top-K in each partition
/// sorts by `ts` alone and leaves `tag` to the merge. One heap would mix the branches
/// before the merge could tell them apart, and one file order would favor the branch
/// with the newest rows over the one that comes first.
async fn a_merge_that_also_sorts_by_the_branch_keeps_its_plan(
    fixture: common::TestFixture,
) -> TestResult<()> {
    let ctx = session(true);
    let table = create_table(&fixture, &ctx, vec![], 0).await?;
    for file in 0..12_i64 {
        let rows = (0..5).map(|row| (Some(file * 100 + row), None, file * 5 + row));
        common::insert_batch(&table, batch(rows)).await?;
    }
    let sql = |limit: usize| {
        format!(
            "SELECT x, ROW_NUMBER() OVER (ORDER BY tag, ts DESC \
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS place \
             FROM (SELECT tag, ts, id + 1 AS x FROM ( \
                 SELECT 'a' AS tag, ts, id FROM {TABLE} WHERE id < 30 \
                 UNION ALL SELECT 'b' AS tag, ts, id FROM {TABLE} WHERE id >= 30)) \
             LIMIT {limit}"
        )
    };
    let without = session(false);
    without.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    for limit in [2, 50, 1025] {
        let plan = without.sql(&sql(limit)).await?;
        let plan = plan.create_physical_plan().await?;
        assert_eq!(heaps(&plan), [true], "LIMIT {limit}, before the rule");
        assert_unchanged(&plan)?;
        assert_unchanged(&with_projection_below_the_merge(plan)?)?;
    }
    let plan = ctx.sql(&sql(50)).await?.create_physical_plan().await?;
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    let rows = collect(plan, ctx.task_ctx()).await?;
    let ids: Vec<i64> = rows
        .iter()
        .flat_map(|rows| {
            let ids = rows.column(0).as_any().downcast_ref::<Int64Array>();
            ids.expect("x").values().to_vec()
        })
        .collect();
    let expected: Vec<i64> = (1..=30).rev().chain((41..=60).rev()).collect();
    assert_eq!(ids, expected, "{shown}");
    Ok(())
}

test_on_data_store!(a_rare_match_is_found_without_opening_every_file);
/// Every file holds one row that matches, so no partition reads enough of them to
/// fill a heap of its own before most files are open. The one heap is full after the
/// files that hold its rows. Without enough matches, every one is returned.
async fn a_rare_match_is_found_without_opening_every_file(
    fixture: common::TestFixture,
) -> TestResult<()> {
    const FILES: i64 = 100;
    const ROWS: i64 = 10;
    const LIMIT: i64 = 12;
    let ctx = session(true);
    let table = create_table(&fixture, &ctx, vec![], 0).await?;
    let footers = ctx.runtime_env().cache_manager.get_file_metadata_cache();
    for file in 0..FILES {
        let rows = (0..ROWS).map(|row| {
            let name = if row == 4 { "rare" } else { "common" };
            let id = file * ROWS + row;
            (Some(id), Some(name.to_string()), id)
        });
        common::insert_batch(&table, batch(rows)).await?;
    }
    let top = async |name: &str, limit: i64| -> TestResult<(Vec<i64>, usize)> {
        let sql = format!(
            "SELECT id FROM {TABLE} WHERE name = '{name}' ORDER BY ts DESC NULLS LAST LIMIT {limit}"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        assert_eq!(heaps(&plan), [false], "one heap: {sql}");
        footers.clear();
        let rows = collect(plan, ctx.task_ctx()).await?;
        let files = footers.list_entries().len();
        let ids = rows.iter().flat_map(|rows| {
            let ids = rows.column(0).as_any().downcast_ref::<Int64Array>();
            ids.expect("id").values().to_vec()
        });
        Ok((ids.collect(), files))
    };
    let newest = |count: i64| -> Vec<i64> {
        let files = (0..FILES)
            .rev()
            .take(usize::try_from(count).expect("count"));
        files.map(|file| file * ROWS + 4).collect()
    };
    let (ids, files) = top("rare", LIMIT).await?;
    assert_eq!(ids, newest(LIMIT));
    assert!(
        files < 40,
        "{files} of {FILES} files opened for {LIMIT} rows"
    );
    assert_eq!(top("rare", FILES + 20).await?.0, newest(FILES));
    assert_eq!(top("none", LIMIT).await?.0, Vec::<i64>::new());
    Ok(())
}

test_on_data_store!(a_file_one_nanosecond_better_is_read);
/// The best file fills the heap with one tied time, and every other file is better by
/// a nanosecond in one row. The answer needs most of them, each read only while its
/// bound beats the row the heap would drop.
async fn a_file_one_nanosecond_better_is_read(fixture: common::TestFixture) -> TestResult<()> {
    const LIMIT: i64 = 40;
    const TIE: i64 = 1_797_945_937_695_034_651;
    let ctx = session(true);
    let table = create_table(&fixture, &ctx, vec![], 0).await?;
    // The newest times and the oldest, each far from the other end.
    let ends = [("DESC", 1), ("ASC", -1)];
    for (_, sign) in ends {
        let best = std::iter::once((Some(sign * (TIE + 1_000)), None, 0));
        let tied = (1..=LIMIT).map(|id| (Some(sign * TIE), None, id));
        common::insert_batch(&table, batch(best.chain(tied))).await?;
        for file in 1..=60 {
            let rows = (0..10).map(|row| {
                let time = if row == 5 { TIE + 1 } else { TIE - 1 - row };
                (Some(sign * time), None, file * 100 + row)
            });
            common::insert_batch(&table, batch(rows)).await?;
        }
    }
    for (direction, sign) in ends {
        let sql = format!("SELECT ts, id FROM {TABLE} ORDER BY ts {direction} LIMIT {LIMIT}");
        let rows = ctx.sql(&sql).await?.collect().await?;
        let times: Vec<i64> = rows
            .iter()
            .flat_map(|rows| {
                let times = rows.column(0).as_any();
                let times = times.downcast_ref::<TimestampNanosecondArray>();
                times.expect("ts").values().to_vec()
            })
            .collect();
        let mut expected = vec![sign * (TIE + 1_000)];
        expected.resize(usize::try_from(LIMIT)?, sign * (TIE + 1));
        assert_eq!(times, expected, "{direction}");
    }
    Ok(())
}

test_on_data_store!(every_file_is_bounded_by_the_times_it_holds);
/// A top-K skips a file for its bounds alone, so they must enclose every time in the
/// file, to the nanosecond: in files just written, in compacted ones, and beside
/// deleted rows.
async fn every_file_is_bounded_by_the_times_it_holds(
    fixture: common::TestFixture,
) -> TestResult<()> {
    let mut seed: u64 = 0x1f83_d9ab_fb41_bd6b;
    let mut next = move |bound: i64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        i64::try_from(seed >> 33).expect("31 bits") % bound
    };
    let ctx = session(true);
    let table = create_table(&fixture, &ctx, vec![], 0).await?;
    let mut id = 0;
    let mut write = |start: i64| {
        batch((0..50).map(|_| {
            id += 1;
            (
                (next(8) != 0).then(|| start + next(2_000_000_000)),
                None,
                id,
            )
        }))
    };
    let mut checked = Vec::new();
    for step in ["written", "compacted", "deleted"] {
        match step {
            "compacted" => assert!(table.force_full_compaction().await?, "compacts"),
            "deleted" => {
                let deleted = (col("id") % lit(3_i64)).eq(lit(0_i64));
                let delete = table.delete_from(&ctx.state(), vec![deleted]).await?;
                collect(delete, ctx.task_ctx()).await?;
            }
            _ => {}
        }
        // Before the epoch, across it, and at a time of today with odd nanoseconds.
        for start in [-3_000_000_007, -1_000_000_003, 1_797_945_937_695_034_651] {
            common::insert_batch(&table, write(start)).await?;
        }
        let plan = ctx.table(TABLE).await?.create_physical_plan().await?;
        for scan in file_scans(&plan) {
            for file in scan.file_groups.iter().flat_map(FileGroup::iter) {
                let mut alone = scan.clone();
                alone.file_groups = vec![FileGroup::new(vec![file.clone()])];
                let rows = collect(DataSourceExec::from_data_source(alone), ctx.task_ctx()).await?;
                let times: Vec<i64> = rows
                    .iter()
                    .flat_map(|rows| {
                        let times = rows.column(0).as_any();
                        let times = times.downcast_ref::<TimestampNanosecondArray>();
                        times.expect("ts").iter().flatten().collect::<Vec<_>>()
                    })
                    .collect();
                let statistics = file.statistics.as_ref().expect("statistics");
                let bound = |bound: &Precision<ScalarValue>| match bound.get_value() {
                    Some(ScalarValue::TimestampNanosecond(Some(time), _)) => *time,
                    other => panic!("{step}: a bound in nanoseconds, not {other:?}"),
                };
                let column = &statistics.column_statistics[0];
                let (low, high) = (bound(&column.min_value), bound(&column.max_value));
                assert!(
                    times.iter().all(|time| (low..=high).contains(time)),
                    "{step}: {low}..={high} encloses {times:?}"
                );
                checked.push((step, times.len()));
            }
        }
    }
    for step in ["written", "compacted", "deleted"] {
        let rows: usize = checked
            .iter()
            .filter(|(s, _)| *s == step)
            .map(|(_, n)| n)
            .sum();
        assert!(rows > 100, "{step}: times checked: {checked:?}");
    }
    Ok(())
}

test_on_data_store!(a_top_k_returns_the_rows_a_full_sort_would);
/// Every top-K over files with missing and inexact bounds, overlapping ranges, NULLs,
/// tied values and deleted rows, beside rows in memory, returns the values a sort of
/// all the rows starts with, from rows that exist: also when fewer rows match than
/// the limit, or none.
async fn a_top_k_returns_the_rows_a_full_sort_would(
    fixture: common::TestFixture,
) -> TestResult<()> {
    let mut seed: u64 = 0x7f4a_7c15_9e37_79b9;
    let mut next = move |bound: i64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        i64::try_from(seed >> 33).expect("31 bits") % bound
    };
    let ctx = session(true);
    let table = create_table(&fixture, &ctx, vec![], 3).await?;
    // Longer than a footer keeps of a string bound, so these bounds are inexact.
    let long = "x".repeat(200);
    let mut written = Vec::new();
    let mut id = 0;
    for n in 0..30_i64 {
        let start = next(150);
        let rows = if n == 29 { 3 } else { 20 };
        let rows = batch((0..rows).map(|_| {
            id += 1;
            // A few files hold no time, or no name, so have no bounds for it.
            let time = (n % 7 != 3 && next(10) != 0).then(|| start + next(25));
            let name = (n % 9 != 4 && next(10) != 0).then(|| format!("{long}{:03}", next(90)));
            (time, name, id)
        }));
        common::insert_batch(&table, rows.clone()).await?;
        written.push(rows);
    }
    let deleted = (col("id") % lit(5_i64)).eq(lit(0_i64));
    let delete = table.delete_from(&ctx.state(), vec![deleted]).await?;
    collect(delete, ctx.task_ctx()).await?;

    let written = concat_batches(&schema(), &written)?;
    let ids = written.column(2).as_any().downcast_ref::<Int64Array>();
    let live = arrow::array::BooleanArray::from_unary(ids.expect("id"), |id| id % 5 != 0);
    let live = arrow::compute::filter_record_batch(&written, &live)?;
    let plan = ctx.table(TABLE).await?.create_physical_plan().await?;
    let mut bounds = [0; 3];
    for file in file_scans(&plan)
        .iter()
        .flat_map(|scan| scan.file_groups.iter())
    {
        for file in file.iter() {
            let statistics = file
                .statistics
                .as_ref()
                .expect("the scan collects statistics");
            for column in &statistics.column_statistics[..2] {
                bounds[match column.max_value {
                    Precision::Exact(_) => 0,
                    Precision::Inexact(_) => 1,
                    Precision::Absent => 2,
                }] += 1;
            }
        }
    }
    assert!(
        bounds[1] > 0 && bounds[2] > 0,
        "inexact and missing bounds: {bounds:?}"
    );

    let ids = live.column(2).as_any().downcast_ref::<Int64Array>();
    let ids = ids.expect("id");
    let filters: [Filter; 4] = [
        ("true", |_| true),
        ("id % 12 = 1", |id| id % 12 == 1),
        ("id IN (7, 251, 402, 581, 583)", |id| {
            [7, 251, 402, 581, 583].contains(&id)
        }),
        ("id < 0", |id| id < 0),
    ];
    for (filter, keeps) in filters {
        let kept = arrow::array::BooleanArray::from_unary(ids, keeps);
        let kept = arrow::compute::filter_record_batch(&live, &kept)?;
        for (index, key) in ["ts", "name"].into_iter().enumerate() {
            for (descending, nulls_first) in
                [(true, true), (true, false), (false, true), (false, false)]
            {
                let options = SortOptions {
                    descending,
                    nulls_first,
                };
                let sorted = arrow::compute::sort(kept.column(index), Some(options))?;
                for limit in [1, 7, 100] {
                    let sql = format!(
                        "SELECT {key}, id FROM {TABLE} WHERE {filter} ORDER BY {key} {} NULLS {} LIMIT {limit}",
                        if descending { "DESC" } else { "ASC" },
                        if nulls_first { "FIRST" } else { "LAST" },
                    );
                    let frame = ctx.sql(&sql).await?;
                    let columns = Arc::new(frame.schema().as_arrow().clone());
                    let rows = concat_batches(&columns, &frame.collect().await?)?;
                    let keys = cast(rows.column(0), sorted.data_type())?;
                    let expected = sorted.slice(0, limit.min(sorted.len()));
                    assert_eq!(&keys, &expected, "{sql}");
                    // Which of the tied rows fill the limit is open, but each is a
                    // live row that matches and holds its key, returned once.
                    let ids = rows.column(1).as_any().downcast_ref::<Int64Array>();
                    let mut returned = std::collections::HashSet::new();
                    for (row, id) in ids.expect("id").values().iter().enumerate() {
                        assert!(
                            id % 5 != 0 && keeps(*id) && returned.insert(*id),
                            "{sql}: id {id}"
                        );
                        let written = written.column(index).slice(usize::try_from(id - 1)?, 1);
                        assert_eq!(
                            keys.slice(row, 1).as_ref(),
                            written.as_ref(),
                            "{sql}: id {id}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
