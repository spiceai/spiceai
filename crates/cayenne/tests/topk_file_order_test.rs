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
//! dynamic filter skips the files whose statistics cannot beat the rows it holds.
//! The order files are read in changes neither the rows nor the plan.

use std::sync::Arc;

use arrow::array::TimestampNanosecondArray;
use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow::compute::{SortOptions, cast, concat_batches};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::optimizer_rules::CayenneTopKFileOrder;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::common::stats::Precision;
use datafusion::datasource::TableProvider;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{SessionContext, col, lit};
use datafusion_datasource::source::DataSourceExec;
use runtime_datafusion::session_config::get_df_default_config;

use crate::common;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

const TABLE: &str = "topk";
const PARTITIONS: usize = 4;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        Field::new("name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]))
}

fn batch(rows: impl IntoIterator<Item = (Option<i64>, Option<String>, i64)>) -> RecordBatch {
    let (mut times, mut names, mut ids) = (Vec::new(), Vec::new(), Vec::new());
    for (time, name, id) in rows {
        times.push(time);
        names.push(name);
        ids.push(id);
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampNanosecondArray::from(times)),
        Arc::new(StringArray::from(names)),
        Arc::new(Int64Array::from(ids)),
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

test_on_data_store!(a_top_k_opens_only_the_files_that_can_hold_its_rows);
/// Forty files hold ten consecutive times each, so one file answers either end of
/// `ORDER BY ts LIMIT 5`. The scan opens a file for each partition before the first
/// one is read, and few after it: also when a file has no bounds, and beside rows
/// still in memory, which put a union between the sort and the files.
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
            footers.clear();
            let rows = collect(plan, ctx.task_ctx()).await?;
            let files = footers.list_entries().len();
            opened.push((step, direction, files, 2 * PARTITIONS + unbounded));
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

test_on_data_store!(reading_files_best_first_leaves_the_plan_as_it_was);
/// The rule changes only the order files are opened in: the file groups, their
/// partitions and the ordering each scan declares stay the same, for a table that
/// declares one and for a table that declares none.
async fn reading_files_best_first_leaves_the_plan_as_it_was(
    fixture: common::TestFixture,
) -> TestResult<()> {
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
            shown.push((
                displayable(plan.as_ref()).indent(true).to_string(),
                orderings,
            ));
        }
        assert_eq!(shown[0], shown[1], "ORDER BY {order}");
    }
    Ok(())
}

test_on_data_store!(a_top_k_returns_the_rows_a_full_sort_would);
/// Every top-K over files with missing and inexact bounds, NULLs, tied values and
/// deleted rows, beside rows in memory, returns the values a sort of all the rows
/// starts with, from rows that exist.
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

    for (index, key) in ["ts", "name"].into_iter().enumerate() {
        for (descending, nulls_first) in
            [(true, true), (true, false), (false, true), (false, false)]
        {
            let options = SortOptions {
                descending,
                nulls_first,
            };
            let sorted = arrow::compute::sort(live.column(index), Some(options))?;
            for limit in [1, 7, 100] {
                let sql = format!(
                    "SELECT {key}, id FROM {TABLE} ORDER BY {key} {} NULLS {} LIMIT {limit}",
                    if descending { "DESC" } else { "ASC" },
                    if nulls_first { "FIRST" } else { "LAST" },
                );
                let rows = ctx.sql(&sql).await?.collect().await?;
                let rows = concat_batches(&rows[0].schema(), &rows)?;
                let keys = cast(rows.column(0), sorted.data_type())?;
                assert_eq!(&keys, &sorted.slice(0, limit), "{sql}");
                // Which of the tied rows fill the limit is open, but each is a
                // live row holding its key, returned once.
                let ids = rows
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id");
                let mut returned = std::collections::HashSet::new();
                for (row, id) in ids.values().iter().enumerate() {
                    assert!(id % 5 != 0 && returned.insert(*id), "{sql}: id {id}");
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
    Ok(())
}
