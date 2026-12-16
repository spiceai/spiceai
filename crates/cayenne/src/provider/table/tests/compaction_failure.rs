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

//! A compaction pass whose subset rewrite fails ends there: it leaves the table as
//! it was, and the small-file pass pauses before it runs again.

use super::*;
use crate::provider::compaction::COMPACTION_FAILURE_BACKOFF_MIN;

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

/// A small-file pass that runs out of memory in its own sort pauses: the sort of
/// a pick larger than the memory it may hold, with spilling disabled, fails with
/// `ResourcesExhausted`, and that error reaches the pass through the scan, the
/// sort and the sink as one that pauses it and counts as running out of
/// memory. The table is left as it was.
#[tokio::test]
async fn a_small_file_pass_out_of_memory_in_its_sort_pauses_the_pass() {
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;

    const NAME: &str = "small_file_pass_out_of_memory";
    // Four ~8 MB files make a pick whose sort charges about twice its rows: more
    // than half this pool, the most a sort may hold before it spills.
    const POOL_BYTES: usize = 64 * 1024 * 1024;
    const FILE_ROWS: i64 = 20_000;
    let runtime_env = Arc::new(
        RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(POOL_BYTES)))
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build()
            .expect("finite-pool runtime env"),
    );
    let schema = id_value_schema();
    let (provider, _temp_dir) = create_cayenne_table_with_config(
        NAME,
        Arc::clone(&schema),
        VortexConfig {
            sort_columns: vec!["value".to_string()],
            ..four_file_pick()
        },
        Vec::new(),
        runtime_env,
    )
    .await;
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    for i in 0..5 {
        insert_batch(&provider, id_value_rows(&schema, i * FILE_ROWS, FILE_ROWS)).await;
    }
    settle(&provider).await;
    let before = current_files(&provider).await;
    assert_eq!(before.1.len(), 5, "fixture: one file per append");

    let error = provider
        .compact_current_snapshot_small_files()
        .await
        .expect_err("the pick's sort runs out of memory");
    assert!(
        error.is_resources_exhausted(),
        "the sort's out-of-memory error reaches the pass as one: {error}"
    );
    assert_eq!(
        provider
            .compaction_backoff
            .current_pause()
            .map(|(length, _)| length),
        Some(COMPACTION_FAILURE_BACKOFF_MIN),
        "running out of memory pauses the small-file pass"
    );
    assert_eq!(
        crate::provider::maintenance_metrics::recorded_memory_exhausted::take(NAME),
        vec!["subset"],
        "the pass counts as one that ran out of memory"
    );
    assert_eq!(
        current_files(&provider).await,
        before,
        "the failed pass leaves the table's files"
    );
}

/// The small-file pass whose subset rewrite fails returns the failure and leaves
/// the snapshot, its files, its rows and its position delete as they were, now
/// and after a reopen. The failed pass pauses: a trigger in the pause skips it,
/// the next failure doubles the pause, and once the rewrite can run the first
/// trigger after the pause compacts.
#[tokio::test]
async fn a_failed_small_file_subset_rewrite_leaves_the_table_and_pauses_the_pass() {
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
        current_files(&provider).await,
        before,
        "the failed pass publishes no snapshot"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        rows,
        "rows and delete kept"
    );
    assert_eq!(
        provider.compaction_backoff.last_pause(),
        Some(COMPACTION_FAILURE_BACKOFF_MIN),
        "the failed pass pauses"
    );
    assert!(
        !provider
            .run_compaction_trigger()
            .await
            .expect("a trigger in the pause skips the pass"),
        "a trigger in the pause compacts nothing"
    );
    assert_eq!(
        provider.compaction_backoff.last_pause(),
        Some(COMPACTION_FAILURE_BACKOFF_MIN),
        "a trigger in the pause does not run the pass, which would fail again"
    );
    provider.compaction_backoff.end_pause();
    provider
        .run_compaction_trigger()
        .await
        .expect_err("the trigger returns the pass's failure once the pause ends");
    assert_eq!(
        provider.compaction_backoff.last_pause(),
        Some(COMPACTION_FAILURE_BACKOFF_MIN * 2),
        "a failure in a row doubles the pause"
    );
    assert_eq!(current_files(&provider).await, before);

    provider
        .test_fail_subset_rewrite
        .store(false, Ordering::Release);
    provider.compaction_backoff.end_pause();
    assert!(
        provider
            .run_compaction_trigger()
            .await
            .expect("the pass runs"),
        "the first trigger after the pause compacts the files the failures left"
    );
    assert_eq!(provider.compaction_backoff.last_pause(), None);
    assert_eq!(
        current_files(&provider).await.1.len(),
        1,
        "the five picked files merge into one"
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

/// The retention check evicts rows from a table with no primary key while its
/// small-file pass encodes, as the hourly check does under a steady load. The
/// eviction changes a position delete the pass read, so the pass aborts and leaves
/// the table's files as they were. The next pass picks again: a subset rewrite that
/// takes in the file the eviction names and retires it, never a rewrite of the
/// whole table. The evicted rows stay gone, also after a reopen.
#[tokio::test]
async fn retention_during_a_small_file_pass_leaves_the_next_pass_a_subset_rewrite() {
    use crate::provider::maintenance::RetentionPass;

    const NAME: &str = "retention_during_small_file_pass";
    let (mut provider, _temp_dir, _ctx) = five_files_and_a_delete(NAME).await;
    // The table's retention as a fixed cutoff, which the runtime derives from the
    // retention period: ids below 30 have expired.
    provider.retention_filters = vec![datafusion_expr::col("id").lt(datafusion_expr::lit(30_i64))];
    let before = current_files(&provider).await;
    let retention = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            // A pass that held writers off while it encodes would hold the check off
            // too, and never reach its commit.
            let evicted =
                tokio::time::timeout(Duration::from_secs(30), retention.apply_retention_filters())
                    .await
                    .expect("the retention check does not wait for the pass")
                    .expect("the retention check runs");
            assert_eq!(
                evicted,
                RetentionPass::Deleted(20),
                "the check evicts ids 10 to 29 while the pass encodes"
            );
        })
    }));
    assert!(
        !provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass runs"),
        "the pass aborts: the eviction landed during its encode"
    );
    assert!(
        provider.test_pre_rewrite_commit_hook.lock().is_none(),
        "the check ran inside the pass"
    );
    assert_eq!(
        current_files(&provider).await,
        before,
        "the aborted pass leaves the table's files"
    );
    let rows: Vec<i64> = (30..400).collect();
    assert_eq!(
        scan_sorted_ids(&provider).await,
        rows,
        "the evicted rows are gone"
    );

    assert!(
        provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the next pass runs"),
        "the next pass commits"
    );
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset,
        "the next pass rewrites the files it picks, not the whole table"
    );
    assert!(
        provider
            .pk_deletion_strategy()
            .position_cache()
            .load()
            .is_empty(),
        "it retires the eviction and the earlier delete"
    );
    assert_eq!(
        current_files(&provider).await.1.len(),
        1,
        "the five picked files merge into one"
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

/// A table with no primary key whose deletes land during every encode, as a time-based
/// retention check run after each write does under steady ingest. The first
/// small-file pass loses to its delete. The next defers deletes from before it
/// captures its files, so its delete waits for it to end, and it commits a subset
/// rewrite. An append during either encode does not wait. Every delete and append
/// holds, also after a reopen.
#[tokio::test]
async fn a_delete_during_every_encode_leaves_the_retry_to_commit() {
    use datafusion_expr::{col, lit};

    const NAME: &str = "delete_during_every_encode";
    let (provider, _temp_dir, _ctx) = five_files_and_a_delete(NAME).await;
    let mut committed = Vec::new();
    for (first, end, appended) in [(10_i64, 20_i64, 1000_i64), (20, 30, 1010)] {
        let appender = provider.clone_for_write();
        let deleter = provider.clone_for_write();
        let waiting: Arc<ParkingMutex<Option<tokio::task::JoinHandle<()>>>> = Arc::default();
        let slot = Arc::clone(&waiting);
        *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    insert_batch(&appender, id_value_rows(&id_value_schema(), appended, 10)),
                )
                .await
                .expect("the append does not wait for the pass");
                let mut delete = tokio::spawn(async move {
                    let ctx = SessionContext::new();
                    let plan = deleter
                        .delete_from(
                            &ctx.state(),
                            vec![col("id").gt_eq(lit(first)).and(col("id").lt(lit(end)))],
                        )
                        .await
                        .expect("filtered delete plan");
                    datafusion::physical_plan::collect(plan, ctx.task_ctx())
                        .await
                        .expect("filtered delete executed");
                });
                // The delete lands at once unless the pass defers deletes.
                if tokio::time::timeout(Duration::from_millis(500), &mut delete)
                    .await
                    .is_err()
                {
                    *slot.lock() = Some(delete);
                }
            })
        }));
        committed.push(
            provider
                .compact_current_snapshot_small_files()
                .await
                .expect("the pass runs"),
        );
        let delete = waiting.lock().take();
        if let Some(delete) = delete {
            delete.await.expect("the delete lands once the pass ends");
        }
    }
    assert_eq!(
        committed,
        [false, true],
        "the pass that loses to a delete is followed by one that commits"
    );
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset,
        "the retry rewrites the files it picks, not the whole table"
    );
    let rows: Vec<i64> = (30..400).chain(1000..1020).collect();
    assert_eq!(scan_sorted_ids(&provider).await, rows);
    let ctx = SessionContext::new();
    let reopened =
        CayenneTableProviderBuilder::new(Arc::clone(provider.catalog()), ctx.runtime_env())
            .open(NAME)
            .await
            .expect("reopen the table from its catalog");
    assert_eq!(scan_sorted_ids(&reopened).await, rows, "after a reopen");
}

/// The retention check defers its delete while a small-file pass retries a subset
/// rewrite that lost to a delete, and deletes once that pass ends.
#[tokio::test]
async fn retention_defers_its_delete_while_a_retry_runs() {
    use crate::provider::maintenance::RetentionPass;

    const NAME: &str = "retention_defers_to_a_retry";
    let (mut provider, _temp_dir, _ctx) = five_files_and_a_delete(NAME).await;
    provider.retention_filters = vec![datafusion_expr::col("id").lt(datafusion_expr::lit(30_i64))];
    let deferring = provider.delete_deferral().start(NAME);
    assert_eq!(
        provider
            .apply_retention_filters()
            .await
            .expect("the retention check runs"),
        RetentionPass::DeferredTransient,
        "the check defers while the pass runs"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (10..400).collect::<Vec<i64>>()
    );
    drop(deferring);
    assert_eq!(
        provider
            .apply_retention_filters()
            .await
            .expect("the retention check runs"),
        RetentionPass::Deleted(20),
        "the check deletes once the pass ends"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (30..400).collect::<Vec<i64>>()
    );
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

/// While the small-file pass is paused, a trigger still runs the table's other
/// passes: here the bake, which prunes a tombstone its prefix applied.
#[tokio::test]
async fn a_paused_small_file_pass_leaves_the_bake_running() {
    const SEQS: [i64; 9] = [10, 20, 30, 40, 50, 60, 70, 80, 90];
    let ctx = SessionContext::new();
    let (provider, _tmp, _ids) = build_seq_prefix_fixture_with_config(
        "paused_small_file_pass_bake",
        ctx.runtime_env(),
        &SEQS,
        VortexConfig {
            inline_max_rows: 0,
            deletion_mode: crate::metadata::DeletionMode::Key,
            bake_deletion_index_trigger: 1,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    install_int64_deletes(&provider, &[(0, 15)]);
    provider
        .compaction_backoff
        .record(&Err::<bool, ()>(()), std::time::Instant::now());
    assert!(
        provider.compaction_backoff.current_pause().is_some(),
        "fixture: the small-file pass is paused"
    );

    assert!(
        provider
            .run_compaction_trigger()
            .await
            .expect("the trigger runs"),
        "the bake reports work"
    );
    assert_eq!(
        int64_tombstones(&provider).delete_len(),
        0,
        "the bake pruned the tombstone its prefix applied"
    );
    assert_eq!(
        provider.compaction_backoff.last_pause(),
        Some(COMPACTION_FAILURE_BACKOFF_MIN),
        "the trigger skipped the paused pass"
    );
}

/// While the small-file pass is paused, a trigger still reclaims a deletion index
/// over its trigger: that rewrite is what keeps the index within memory.
#[tokio::test]
async fn a_paused_small_file_pass_leaves_the_reclaim_running() {
    const NAME: &str = "paused_small_file_pass_reclaim";
    let ctx = SessionContext::new();
    let (provider, _catalog, _tmp) = create_cdc_upsert_table_with_vortex_config(
        NAME,
        ctx.runtime_env(),
        VortexConfig {
            inline_max_rows: 0,
            deletion_mode: crate::metadata::DeletionMode::Auto,
            bake_deletion_index_trigger: 2,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    let schema = Arc::clone(&provider.table_metadata.schema);
    insert_batch(
        &provider,
        id_value_batch(Arc::clone(&schema), &[1, 2, 3], &[10, 20, 30]),
    )
    .await;
    provider
        .run_position_capture()
        .await
        .expect("position capture");
    insert_batch(&provider, id_value_batch(schema, &[1, 2, 3], &[11, 21, 31])).await;
    drain_post_write_maintenance(&provider).await;
    assert!(
        provider.deletion_index_reclaim_trigger().is_some(),
        "fixture: the upserts' tombstones are over the trigger of two"
    );
    provider.forget_auto_reclaim_pace();
    provider
        .compaction_backoff
        .record(&Err::<bool, ()>(()), std::time::Instant::now());

    assert!(
        provider
            .run_compaction_trigger()
            .await
            .expect("the trigger runs"),
        "the reclaim runs in the pause"
    );
    assert!(
        provider.deletion_index_reclaim_trigger().is_none(),
        "the reclaim cleared the index"
    );
    assert_eq!(
        provider.compaction_backoff.last_pause(),
        Some(COMPACTION_FAILURE_BACKOFF_MIN),
        "the reclaim's outcome is not the small-file pass's: the pause stands"
    );
    assert_eq!(
        collect_id_value_pairs(&ctx, &provider, NAME).await,
        vec![(1, 11), (2, 21), (3, 31)],
    );
}
