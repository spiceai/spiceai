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

//! Guard for the `DataFusion` fix the `spiceai-55-release-2.4` fork carries (spiceai/datafusion#336) as a backport of
//! apache/datafusion#26434 (see `docs/dev/fork_patches.md`): a file scan that
//! advertises an output ordering reads each partition's own files in order, even
//! after `LimitPushdown` pushes a `SortPreservingMergeExec`'s fetch into it.
//!
//! Without the fix, pushing the fetch cleared the scan's `preserve_order`, so
//! its partitions took files from one shared queue (file work stealing) while
//! still advertising their order. A partition could then read another
//! partition's sorted run after its own, and the merge above it returned an
//! `ORDER BY ... LIMIT` query's rows out of order (#17530).

use crate::common;

use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use cayenne::metadata::{CreateTableOptions, VortexConfig};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, displayable};
use datafusion::prelude::SessionContext;
use datafusion_datasource::source::DataSourceExec;
use futures::StreamExt;
use runtime_datafusion::session_config::get_df_default_config;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

/// Above any file count the test writes, so compaction never merges the runs.
const NO_AUTOMATIC_COMPACTION: usize = 1_000_000;

/// Above the table's row count, so the pushed fetch never ends a partition
/// before it has read every file it takes, as in #17530.
const LIMIT: usize = 1_000;

/// The sorted runs the table holds, one write (and file) each. The third
/// overlaps the other two, so no partition can read all three in order, and
/// every order of reading all three puts a smaller key after a larger one.
const RUNS: [std::ops::Range<i64>; 3] = [0..10, 10..20, -10..16];

/// The sort column, mixed case so the sort-column configuration and the query
/// must both keep its case.
const KEY: &str = "eventKey";

/// The `SortPreservingMergeExec` in `plan`, searched depth first.
fn find_merge(plan: &Arc<dyn ExecutionPlan>) -> Option<&SortPreservingMergeExec> {
    if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
        return Some(merge);
    }
    plan.children().into_iter().find_map(find_merge)
}

/// The file scan configuration of the `DataSourceExec` in `plan`, searched
/// depth first.
fn find_file_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&FileScanConfig> {
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>())
    {
        return Some(config);
    }
    plan.children().into_iter().find_map(find_file_scan)
}

fn keys(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("the key is an Int64 column")
                .values()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect()
}

test_on_data_store!(an_ordered_scan_keeps_each_partitions_files_under_a_limit);
/// Each partition of an ordered Cayenne scan under `ORDER BY "eventKey" LIMIT n`
/// returns its rows in key order, whichever partition is polled first.
///
/// The test drains partition 0 before it polls any other. With file work
/// stealing, partition 0 then takes every file from the shared queue, its own
/// and the other partitions', and returns the runs one after another, which
/// is out of order. Polling in that order is what a busy runtime does when one
/// partition's task runs before its siblings are scheduled.
async fn an_ordered_scan_keeps_each_partitions_files_under_a_limit(
    fixture: common::TestFixture,
) -> TestResult<()> {
    let mut config = get_df_default_config();
    config.options_mut().execution.target_partitions = 4;
    let ctx = SessionContext::new_with_config(config);

    let schema = Arc::new(Schema::new(vec![Field::new(KEY, DataType::Int64, false)]));
    let name = "ordered_scan_limit";
    let options = CreateTableOptions {
        table_name: name.to_string(),
        schema: Arc::clone(&schema),
        primary_key: Vec::new(),
        on_conflict: None,
        base_path: fixture.data_store.base_path(name),
        partition_column: None,
        vortex_config: VortexConfig {
            sort_columns: vec![KEY.to_string()],
            inline_max_rows: 0,
            compaction_trigger_files: NO_AUTOMATIC_COMPACTION,
            compaction_trigger_protected_snapshots: NO_AUTOMATIC_COMPACTION,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
    };
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let table: Arc<CayenneTableProvider> = Arc::new(
        fixture
            .data_store
            .create(catalog, ctx.runtime_env(), options)
            .await?,
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    for run in RUNS {
        common::insert_batch(
            &table,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from_iter_values(run))],
            )?,
        )
        .await?;
    }
    let sql = format!("SELECT \"{KEY}\" FROM {name} ORDER BY \"{KEY}\" LIMIT {LIMIT}");
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    let merge = find_merge(&plan)
        .unwrap_or_else(|| panic!("the sorted runs are merged, not sorted:\n{shown}"));
    assert_eq!(
        merge.fetch(),
        Some(LIMIT),
        "the merge carries the query's limit:\n{shown}"
    );
    assert!(
        !shown.contains("SortExec:"),
        "the scan advertises the runs' order, so nothing sorts them:\n{shown}"
    );
    let scan = Arc::clone(merge.input());
    let partitions = scan.output_partitioning().partition_count();
    assert!(
        partitions >= 2,
        "the overlapping runs are read by separate partitions:\n{shown}"
    );
    // The conditions the old fork needed to return rows out of order: file
    // work stealing on, and an ordered scan whose `preserve_order` the pushed
    // fetch cleared. With either missing, the test could not fail without the
    // backport. `DataFusion` 56 carries apache/datafusion#26434, whose
    // `LimitPushdown` no longer clears the flag; once the fork is on it, this
    // guard and its `docs/dev/fork_patches.md` row retire with the patch.
    assert!(
        ctx.state()
            .config()
            .options()
            .execution
            .enable_file_stream_work_stealing,
        "Spice sessions share files between scan partitions (work stealing)"
    );
    let file_scan =
        find_file_scan(&scan).unwrap_or_else(|| panic!("the merge reads a file scan:\n{shown}"));
    assert_eq!(
        file_scan.limit,
        Some(LIMIT),
        "the merge's fetch is pushed into the scan:\n{shown}"
    );
    assert!(
        !file_scan.output_ordering.is_empty() && !file_scan.preserve_order,
        "the scan advertises the runs' order, and the pushed fetch cleared its \
         `preserve_order` (preserve_order={}, output orderings={}). If `DataFusion` \
         no longer clears it (apache/datafusion#26434), retire this guard with the \
         fork patch rather than loosening it:\n{shown}",
        file_scan.preserve_order,
        file_scan.output_ordering.len()
    );

    // Open every partition first, as the merge does, then drain partition 0
    // before polling any other.
    let task = ctx.task_ctx();
    let mut streams = (0..partitions)
        .map(|partition| scan.execute(partition, Arc::clone(&task)))
        .collect::<Result<Vec<_>, _>>()?;
    let mut per_partition = Vec::with_capacity(partitions);
    for stream in &mut streams {
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch?);
        }
        per_partition.push(keys(&batches));
    }
    let out_of_order: Vec<_> = per_partition
        .iter()
        .enumerate()
        .filter(|(_, keys)| !keys.is_sorted())
        .collect();
    assert!(
        out_of_order.is_empty(),
        "every partition advertises `{KEY} ASC`, but these returned their rows out of \
         order: {out_of_order:?}\n{shown}"
    );
    let mut every_row: Vec<i64> = per_partition.into_iter().flatten().collect();
    every_row.sort_unstable();
    // The answers, from the inserted rows rather than from the engine.
    let mut inserted: Vec<i64> = RUNS.into_iter().flatten().collect();
    inserted.sort_unstable();
    assert_eq!(
        every_row, inserted,
        "the partitions read every inserted row exactly once"
    );

    // The query itself, with a limit above and below the row count.
    for limit in [LIMIT, 5] {
        let mut expected = inserted.clone();
        expected.truncate(limit);
        let sql = format!("SELECT \"{KEY}\" FROM {name} ORDER BY \"{KEY}\" LIMIT {limit}");
        let answer = keys(&ctx.sql(&sql).await?.collect().await?);
        assert_eq!(
            answer, expected,
            "`LIMIT {limit}` returns the smallest keys in order"
        );
    }
    Ok(())
}
