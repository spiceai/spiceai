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

//! A compaction pass whose subset rewrite fails ends there and leaves the table as
//! it was.

use super::*;

use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};

fn id_value_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Utf8, false),
    ]))
}

fn id_value_rows(schema: &SchemaRef, start: i64, n: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + n).collect();
    let values: Vec<String> = ids.iter().map(|i| format!("v_{i:0400}")).collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(values)),
        ],
    )
    .expect("batch")
}

/// One file per append, compaction from four files, and no background pass.
fn four_file_pick() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        inline_max_buffer_bytes: 0,
        compaction_background_interval_ms: 3_600_000,
        compaction_trigger_files: 4,
        compaction_max_files_per_pick: 4,
        ..VortexConfig::default()
    }
}

/// A table with no primary key holding five small files, which the small-file
/// pass picks together and rewrites as a subset, and a delete of ids below 10, a
/// position delete that names a file of that pick. Its rows are `10..400`.
async fn five_files_and_a_delete(
    name: &str,
) -> (CayenneTableProvider, tempfile::TempDir, SessionContext) {
    let schema = id_value_schema();
    let ctx = SessionContext::new();
    let (provider, temp_dir) = create_cayenne_table_with_config(
        name,
        Arc::clone(&schema),
        four_file_pick(),
        Vec::new(),
        ctx.runtime_env(),
    )
    .await;
    // No write-driven pass: it would race the passes these tests run.
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    for i in 0..4 {
        insert_batch(&provider, id_value_rows(&schema, i * 50, 50)).await;
    }
    insert_batch(&provider, id_value_rows(&schema, 200, 200)).await;
    let delete_plan = provider
        .delete_from(
            &ctx.state(),
            vec![datafusion_expr::col("id").lt(datafusion_expr::lit(10_i64))],
        )
        .await
        .expect("filtered delete plan");
    datafusion::physical_plan::collect(delete_plan, ctx.task_ctx())
        .await
        .expect("filtered delete executed");
    assert!(
        provider.pk_deletion_strategy().is_position_based(),
        "fixture: a table with no primary key uses position deletes"
    );
    settle(&provider).await;
    (provider, temp_dir, ctx)
}

/// Wait out the writes' maintenance: it rebuilds manifests under the compaction
/// lock, and a rebuild that found the lock held retries later. Either would turn
/// away a pass the test runs.
async fn settle(provider: &CayenneTableProvider) {
    provider
        .flush_pending_maintenance()
        .await
        .expect("the writes' maintenance runs");
    let deadline = Instant::now() + Duration::from_secs(30);
    while provider
        .manifest_rebuild_retry_scheduled
        .load(Ordering::Acquire)
    {
        assert!(Instant::now() < deadline, "the manifest rebuild retry ends");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn current_files(provider: &CayenneTableProvider) -> (String, Vec<(String, u64)>) {
    let snapshot_id = provider.get_current_snapshot_id();
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("listed current snapshot files");
    (snapshot_id, files)
}

/// The small-file pass whose subset rewrite fails returns the failure and leaves
/// the snapshot, its files, its rows and its position delete as they were. It does
/// not fall back to a whole-table rewrite, which on a table with no primary key
/// holds writers off while it reads and encodes. Once the rewrite can run, the next
/// pass compacts, and a reopen reads the same rows.
#[tokio::test]
async fn a_failed_small_file_subset_rewrite_ends_the_pass_and_leaves_the_table() {
    const NAME: &str = "failed_small_file_subset";
    let (provider, _temp_dir, _ctx) = five_files_and_a_delete(NAME).await;
    let rows: Vec<i64> = (10..400).collect();
    let before = current_files(&provider).await;
    assert_eq!(before.1.len(), 5, "fixture: one file per append");

    provider
        .test_fail_subset_rewrite
        .store(true, Ordering::Release);
    provider
        .compact_current_snapshot_small_files()
        .await
        .expect_err("the pass returns its subset rewrite's failure");
    assert_eq!(
        (
            current_files(&provider).await,
            provider.last_small_file_compact_path()
        ),
        (before, LastSmallFileCompactPath::None),
        "the failed pass publishes no snapshot and takes no whole-table rewrite"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        rows,
        "rows and delete kept"
    );

    provider
        .test_fail_subset_rewrite
        .store(false, Ordering::Release);
    assert!(
        provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass runs"),
        "the next pass compacts the files the failure left"
    );
    assert_eq!(
        (
            current_files(&provider).await.1.len(),
            provider.last_small_file_compact_path()
        ),
        (1, LastSmallFileCompactPath::Subset),
        "the five picked files merge into one by subset"
    );
    assert_eq!(scan_sorted_ids(&provider).await, rows);
    let ctx = SessionContext::new();
    let reopened =
        CayenneTableProviderBuilder::new(Arc::clone(provider.catalog()), ctx.runtime_env())
            .open(NAME)
            .await
            .expect("reopen the table from its catalog");
    assert_eq!(scan_sorted_ids(&reopened).await, rows, "after a reopen");
}

/// The tiered pass whose subset rewrite fails returns the failure and leaves the
/// table as it was.
#[tokio::test]
async fn a_failed_tiered_subset_rewrite_leaves_the_table() {
    const NAME: &str = "failed_tiered_subset";
    let (provider, _temp_dir, _ctx) = five_files_and_a_delete(NAME).await;
    let before = current_files(&provider).await;

    provider
        .test_fail_subset_rewrite
        .store(true, Ordering::Release);
    provider
        .maybe_compact_small_files()
        .await
        .expect_err("the pass returns its subset rewrite's failure");
    assert_eq!(
        current_files(&provider).await,
        before,
        "the failed pass publishes no snapshot"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (10..400).collect::<Vec<i64>>(),
        "rows and delete kept"
    );
}
