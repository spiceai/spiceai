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

//! Tests for staged append writes.
//!
//! Validates that append writes go through a `_staging/` directory and that
//! partial writes from stream errors are cleaned up without polluting the
//! active snapshot.

#![allow(clippy::expect_used)]

use crate::common;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use cayenne::metadata::CreateTableOptions;
use cayenne::{
    CayenneStagedAppend, CayenneTableProvider, MetadataCatalog, PreparedStagedAppend,
    STAGING_DIR_NAME, STAGING_WAL_FILENAME, STAGING_WAL_TMP_FILENAME,
};

use datafusion::datasource::TableProvider;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::*;
use datafusion_common::DataFusionError;
use datafusion_execution::TaskContext;
use datafusion_expr::dml::InsertOp;
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType, Partitioning};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

// ============================================================================
// Test 1: Basic staged append — data correct, staging empty after write
// ============================================================================

test_on_data_store!(test_staged_append_basic_impl);

async fn test_staged_append_basic_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "staged_basic").await;

    ctx.sql("INSERT INTO staged_basic VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')")
        .await?
        .collect()
        .await?;

    let rows = query_all(&ctx, "staged_basic").await;
    assert_eq!(
        rows,
        vec![
            (1, "Alice".to_string()),
            (2, "Bob".to_string()),
            (3, "Charlie".to_string()),
        ]
    );

    assert_no_staged_files(&fixture, &table).await;

    Ok(())
}

test_on_data_store!(test_cdc_stage_a_does_not_wait_for_prior_finalize_impl);
test_on_data_store!(test_sorted_cdc_stage_a_does_not_wait_for_finalize_impl);

async fn test_cdc_stage_a_does_not_wait_for_prior_finalize_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let vortex_config = cayenne::metadata::VortexConfig {
        inline_max_rows: 0,
        compaction_background_interval_ms: 0,
        ..Default::default()
    };
    let (table, ctx) =
        setup_table_with_vortex_config(&fixture, "cdc_stage_a_overlap", vortex_config).await;
    let task_ctx = ctx.task_ctx();

    let first = table
        .write_cdc_append_stream(batch_stream(make_batch(&[1, 2], &["A", "B"])), &task_ctx)
        .await?;
    assert!(
        first.has_pending_finalize(),
        "first CDC write should return after Stage A with Stage B pending"
    );

    let second = tokio::time::timeout(
        Duration::from_secs(2),
        table.write_cdc_append_stream(batch_stream(make_batch(&[3, 4], &["C", "D"])), &task_ctx),
    )
    .await
    .expect("second Stage A should not wait for first Stage B")?;
    assert!(
        second.has_pending_finalize(),
        "second CDC write should also stage before finalizing"
    );

    first.finish().await?;
    second.finish().await?;

    let rows = query_all(&ctx, "cdc_stage_a_overlap").await;
    assert_eq!(
        rows,
        vec![
            (1, "A".to_string()),
            (2, "B".to_string()),
            (3, "C".to_string()),
            (4, "D".to_string()),
        ]
    );

    Ok(())
}

async fn test_sorted_cdc_stage_a_does_not_wait_for_finalize_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let vortex_config = cayenne::metadata::VortexConfig {
        sort_columns: vec!["id".to_string()],
        inline_max_rows: 0,
        compaction_background_interval_ms: 0,
        ..Default::default()
    };
    let (table, ctx) =
        setup_table_with_vortex_config(&fixture, "sorted_cdc_stage_a", vortex_config).await;
    let task_ctx = ctx.task_ctx();

    let write = table
        .write_cdc_append_stream(batch_stream(make_batch(&[2, 1], &["B", "A"])), &task_ctx)
        .await?;
    assert!(
        write.has_pending_finalize(),
        "sort_columns must not force CDC writes onto the synchronous path"
    );

    write.finish().await?;

    let rows = query_all(&ctx, "sorted_cdc_stage_a").await;
    assert_eq!(rows, vec![(1, "A".to_string()), (2, "B".to_string())]);

    Ok(())
}

test_on_data_store!(test_sort_columns_do_not_rewrite_snapshot_on_write_impl);

async fn test_sort_columns_do_not_rewrite_snapshot_on_write_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let vortex_config = cayenne::metadata::VortexConfig {
        sort_columns: vec!["id".to_string()],
        inline_max_rows: 0,
        compaction_trigger_files: 1000,
        compaction_background_interval_ms: 0,
        ..Default::default()
    };
    let (table, ctx) =
        setup_table_with_vortex_config(&fixture, "sorted_no_write_sort", vortex_config).await;
    let snapshot_before = fixture
        .catalog
        .get_table("sorted_no_write_sort")
        .await?
        .current_snapshot_id;

    ctx.sql("INSERT INTO sorted_no_write_sort VALUES (3, 'C'), (1, 'A'), (2, 'B')")
        .await?
        .collect()
        .await?;

    let snapshot_after = fixture
        .catalog
        .get_table("sorted_no_write_sort")
        .await?
        .current_snapshot_id;
    assert_eq!(
        snapshot_before, snapshot_after,
        "sort_columns must not trigger a global snapshot rewrite after each write"
    );

    let rows = query_all(&ctx, "sorted_no_write_sort").await;
    assert_eq!(
        rows,
        vec![
            (1, "A".to_string()),
            (2, "B".to_string()),
            (3, "C".to_string()),
        ]
    );
    assert_no_staged_files(&fixture, &table).await;

    Ok(())
}

// ============================================================================
// Test 2: Stream error — partial writes cleaned up, no data corruption
// ============================================================================

test_on_data_store!(test_staged_append_stream_error_no_partial_data_impl);

async fn test_staged_append_stream_error_no_partial_data_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "staged_err").await;

    // Insert baseline data
    ctx.sql("INSERT INTO staged_err VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')")
        .await?
        .collect()
        .await?;

    assert_eq!(row_count(&ctx, "staged_err").await, 3);

    // Build a stream that yields 2 batches then errors
    let schema = test_schema();
    let batch1 = make_batch(&[10, 11], &["X", "Y"]);
    let batch2 = make_batch(&[12, 13], &["Z", "W"]);

    let items: Vec<datafusion_common::Result<RecordBatch>> = vec![
        Ok(batch1),
        Ok(batch2),
        Err(DataFusionError::Execution(
            "simulated stream error".to_string(),
        )),
    ];
    let failing_stream = Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(&schema),
        futures::stream::iter(items),
    ));

    let input = Arc::new(FailingStreamExec::new(Arc::clone(&schema), failing_stream));

    let insert_plan = table
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await?;

    let result = collect(insert_plan, ctx.task_ctx()).await;
    assert!(result.is_err(), "Expected stream error to propagate");

    // Verify: only original 3 rows remain — no partial data from failed write
    let rows = query_all(&ctx, "staged_err").await;
    assert_eq!(
        rows,
        vec![
            (1, "Alice".to_string()),
            (2, "Bob".to_string()),
            (3, "Charlie".to_string()),
        ],
        "Partial data from failed stream should not be visible"
    );

    // Verify: staging dir is clean
    assert_no_staged_files(&fixture, &table).await;

    Ok(())
}

// ============================================================================
// Test 3: Self-healing — leftover files in _staging/ cleaned on next append
// ============================================================================

test_with_backends!(test_staged_append_self_healing_leftover_impl);

async fn test_staged_append_self_healing_leftover_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "staged_heal").await;

    // Insert initial data to ensure table dirs exist
    ctx.sql("INSERT INTO staged_heal VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;

    // Manually plant a leftover file in _staging/ (simulates crash)
    let staging = staging_dir(&table);
    std::fs::create_dir_all(&staging)?;
    std::fs::write(staging.join("leftover.vortex"), b"fake leftover data")?;
    assert!(staging.join("leftover.vortex").exists());

    // Next append should clear _staging/ first (self-healing)
    ctx.sql("INSERT INTO staged_heal VALUES (2, 'Bob')")
        .await?
        .collect()
        .await?;

    // Leftover is gone
    assert!(!staging.join("leftover.vortex").exists());
    assert_staging_empty(&staging);

    // Only real data is queryable
    let rows = query_all(&ctx, "staged_heal").await;
    assert_eq!(
        rows,
        vec![(1, "Alice".to_string()), (2, "Bob".to_string()),]
    );

    Ok(())
}

// ============================================================================
// Test 4: Multiple appends accumulate correctly
// ============================================================================

test_on_data_store!(test_staged_append_multi_append_accumulates_impl);

async fn test_staged_append_multi_append_accumulates_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "staged_multi").await;

    // Append 1
    ctx.sql("INSERT INTO staged_multi VALUES (1, 'A'), (2, 'B'), (3, 'C')")
        .await?
        .collect()
        .await?;
    assert_eq!(row_count(&ctx, "staged_multi").await, 3);
    assert_no_staged_files(&fixture, &table).await;

    // Append 2
    ctx.sql("INSERT INTO staged_multi VALUES (4, 'D'), (5, 'E'), (6, 'F')")
        .await?
        .collect()
        .await?;
    assert_eq!(row_count(&ctx, "staged_multi").await, 6);
    assert_no_staged_files(&fixture, &table).await;

    // Append 3
    ctx.sql("INSERT INTO staged_multi VALUES (7, 'G'), (8, 'H'), (9, 'I')")
        .await?
        .collect()
        .await?;
    assert_eq!(row_count(&ctx, "staged_multi").await, 9);
    assert_no_staged_files(&fixture, &table).await;

    // Verify all data
    let rows = query_all(&ctx, "staged_multi").await;
    assert_eq!(rows.len(), 9);
    assert_eq!(rows[0], (1, "A".to_string()));
    assert_eq!(rows[8], (9, "I".to_string()));

    Ok(())
}

// ============================================================================
// Test 5: WAL presence blocks table construction (open)
// ============================================================================

test_with_backends!(test_wal_blocks_table_open_impl);

async fn test_wal_blocks_table_open_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_open").await;

    // Insert data so table dirs exist
    ctx.sql("INSERT INTO wal_open VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;

    // Plant a fake WAL file in an isolated staging dir to simulate interrupted move
    let wal_content = serde_json::json!({
        "table_name": "wal_open",
        "target_snapshot": "fake_snapshot_id",
        "staged_files": ["part-0.vortex", "part-1.vortex"],
        "created_at": "2026-02-28T00:00:00Z"
    });
    let wal_path = write_manual_staging_wal(&table, "manual-open", &wal_content)?;
    assert!(wal_path.exists());

    // Try to re-open the table — should fail with IncompleteWrite
    let meta = table.metadata();
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let open_result = cayenne::CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
        .open(&meta.table_name)
        .await;

    assert!(
        open_result.is_err(),
        "Opening a table with a leftover WAL should fail"
    );

    Ok(())
}

// ============================================================================
// Test 6: WAL presence blocks new writes
// ============================================================================

test_with_backends!(test_wal_blocks_new_writes_impl);

async fn test_wal_blocks_new_writes_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_write").await;

    // Insert initial data
    ctx.sql("INSERT INTO wal_write VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;
    assert_eq!(row_count(&ctx, "wal_write").await, 1);

    // Plant a WAL file in an isolated staging dir
    let wal_content = serde_json::json!({
        "table_name": "wal_write",
        "target_snapshot": "fake_snapshot_id",
        "staged_files": ["part-0.vortex"],
        "created_at": "2026-02-28T00:00:00Z"
    });
    write_manual_staging_wal(&table, "manual-write", &wal_content)?;

    // Attempt another write — should fail
    let result = ctx
        .sql("INSERT INTO wal_write VALUES (2, 'Bob')")
        .await?
        .collect()
        .await;

    assert!(result.is_err(), "Write with a leftover WAL should fail");

    // Original data should still be intact
    assert_eq!(row_count(&ctx, "wal_write").await, 1);

    Ok(())
}

// ============================================================================
// Test 7: Successful append removes WAL file
// ============================================================================

test_with_backends!(test_wal_removed_on_successful_append_impl);

async fn test_wal_removed_on_successful_append_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_lifecycle").await;

    // Perform a successful append
    ctx.sql("INSERT INTO wal_lifecycle VALUES (1, 'Alice'), (2, 'Bob')")
        .await?
        .collect()
        .await?;

    // After successful write, WAL must NOT exist
    let staging = staging_dir(&table);
    assert!(
        staging_wal_paths(&table).is_empty(),
        "WAL file should be removed after successful append"
    );

    // Staging dir should be empty
    assert_staging_empty(&staging);

    Ok(())
}

// ============================================================================
// Test 8: Corrupted snapshot dir causes move failure — WAL persists
// ============================================================================

test_with_backends!(test_wal_persists_on_move_failure_impl);

async fn test_wal_persists_on_move_failure_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_move_fail").await;

    // Step 1: Insert initial data so snapshot directory exists
    ctx.sql("INSERT INTO wal_move_fail VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;
    assert_eq!(row_count(&ctx, "wal_move_fail").await, 1);

    // Step 2: Corrupt the target snapshot directory — replace it with a regular file.
    //
    // This simulates a real filesystem corruption where the target snapshot
    // directory is unusable, causing the move phase to fail while the WAL
    // has already been written.
    let meta = table.metadata();
    let snapshot_dir = PathBuf::from(&meta.path)
        .join(&meta.table_id)
        .join(&meta.current_snapshot_id);
    std::fs::remove_dir_all(&snapshot_dir)?;
    std::fs::write(&snapshot_dir, b"not a directory")?;

    // Step 3: Attempt another insert — should fail during the move phase.
    // Build the batch directly (>1024 rows so the data-inlining fast-path is
    // bypassed and the write goes through the Vortex staging WAL path). Using
    // a RecordBatch instead of a large `INSERT ... VALUES (...)` SQL string
    // avoids SQL parser / statement-size limits that would make the failure
    // assertion less meaningful.
    let ids: Vec<i64> = (2..1030).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("name_{i}")).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let schema = table.schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(name_refs)),
        ],
    )?;
    let result = common::insert_batch(&table, batch).await;

    assert!(
        result.is_err(),
        "Insert should fail when snapshot directory is corrupted"
    );

    // Step 4: Verify WAL persists in an isolated staging dir after the failed move.
    let wal_paths = staging_wal_paths(&table);
    assert_eq!(
        wal_paths.len(),
        1,
        "WAL file should persist after a failed move — indicates incomplete write"
    );

    Ok(())
}

// ============================================================================
// Test 9 (issue #10125): prepare → apply_under_barrier → finish is observably
// equivalent to the legacy commit() path. The legacy commit() is now
// implemented on top of the new lifecycle, so passing this test exercises the
// parity guarantee.
// ============================================================================

test_with_backends!(test_prepared_lifecycle_matches_commit_impl);
test_on_data_store!(test_prepared_apply_under_barrier_waits_for_write_lock_impl);
test_on_data_store!(test_held_barrier_current_snapshot_requires_write_lock_impl);

async fn test_prepared_lifecycle_matches_commit_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "lifecycle_parity").await;

    // Drive the staged-append API directly, then walk the three-phase lifecycle.
    let staged = begin_staged_append_with_rows(&table, &[(1, "Alice"), (2, "Bob")]).await?;
    let staged_rows = staged.row_count();
    let wal_path = staged.staging_wal_path();

    let prepared: PreparedStagedAppend = staged.prepare().await?;

    // After prepare(), the WAL exists and the staged data is NOT yet visible.
    let staging = staging_dir(&table);
    assert!(wal_path.exists(), "prepare() must write the staging WAL");
    assert_eq!(
        row_count(&ctx, "lifecycle_parity").await,
        0,
        "staged data must not be visible before apply_under_barrier"
    );

    prepared.apply_under_barrier().await?;

    // After apply_under_barrier(), files are moved, the WAL is removed, and the
    // listing table is refreshed. Removing the WAL inside apply_under_barrier
    // preserves the invariant that "WAL absent ⇒ files moved successfully"; a
    // crash between WAL removal and listing refresh is self-healing.
    assert!(
        !wal_path.exists(),
        "apply_under_barrier() must remove the staging WAL"
    );
    assert_eq!(
        row_count(&ctx, "lifecycle_parity").await,
        2,
        "staged data must be visible after apply_under_barrier"
    );

    let returned = prepared.finish().await?;
    assert_eq!(returned, staged_rows);

    // Sanity: a follow-up insert via the existing path (which now flows through
    // the same lifecycle internally) lands on top correctly.
    ctx.sql("INSERT INTO lifecycle_parity VALUES (3, 'Charlie')")
        .await?
        .collect()
        .await?;

    let rows = query_all(&ctx, "lifecycle_parity").await;
    assert_eq!(
        rows,
        vec![
            (1, "Alice".to_string()),
            (2, "Bob".to_string()),
            (3, "Charlie".to_string()),
        ]
    );
    assert_staging_empty(&staging);

    Ok(())
}

async fn test_prepared_apply_under_barrier_waits_for_write_lock_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "lifecycle_write_lock").await;

    let staged = begin_staged_append_with_rows(&table, &[(1, "Alice")]).await?;
    let prepared = staged.prepare().await?;

    let lock_holder = begin_staged_append_with_rows(&table, &[(99, "Held")]).await?;

    let result =
        tokio::time::timeout(Duration::from_millis(500), prepared.apply_under_barrier()).await;
    assert!(
        result.is_err(),
        "current-snapshot apply_under_barrier must wait for write_lock before moving files"
    );

    lock_holder.rollback().await?;
    prepared.apply_under_barrier().await?;
    assert_eq!(prepared.finish().await?, 1);

    let rows = query_all(&ctx, "lifecycle_write_lock").await;
    assert_eq!(rows, vec![(1, "Alice".to_string())]);
    assert_no_staged_files(&fixture, &table).await;

    Ok(())
}

async fn test_held_barrier_current_snapshot_requires_write_lock_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "held_barrier_write_lock").await;

    let staged = begin_staged_append_with_rows(&table, &[(1, "Alice")]).await?;
    let prepared = staged.prepare().await?;

    let lock_holder = begin_staged_append_with_rows(&table, &[(99, "Held")]).await?;

    let fence = prepared.lock_listing_fence_write_owned().await;
    let err = prepared
        .apply_under_held_barrier()
        .await
        .expect_err("held-barrier current-snapshot apply must fail while write_lock is held");
    assert!(
        err.to_string().contains("Failed to acquire write_lock"),
        "unexpected error: {err}"
    );
    drop(fence);

    lock_holder.rollback().await?;
    let fence = prepared.lock_listing_fence_write_owned().await;
    prepared.apply_under_held_barrier().await?;
    drop(fence);
    assert_eq!(prepared.finish().await?, 1);

    let rows = query_all(&ctx, "held_barrier_write_lock").await;
    assert_eq!(rows, vec![(1, "Alice".to_string())]);
    assert_no_staged_files(&fixture, &table).await;

    Ok(())
}

// ============================================================================
// Test 10 (issue #10125): rollback() on a PreparedStagedAppend clears the
// staging directory (including the WAL), so subsequent writes are not blocked.
// ============================================================================

test_with_backends!(test_prepared_rollback_clears_staging_impl);

async fn test_prepared_rollback_clears_staging_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "lifecycle_rollback").await;

    let staged = begin_staged_append_with_rows(&table, &[(10, "X"), (11, "Y")]).await?;
    let wal_path = staged.staging_wal_path();
    let prepared = staged.prepare().await?;
    assert!(wal_path.exists());

    prepared.rollback().await?;

    // Staging dir must be empty: no leftover files, no WAL.
    assert_staging_empty(&staging_dir(&table));

    // The table must remain writable — no IncompleteWrite block.
    ctx.sql("INSERT INTO lifecycle_rollback VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;
    let rows = query_all(&ctx, "lifecycle_rollback").await;
    assert_eq!(rows, vec![(1, "Alice".to_string())]);

    Ok(())
}

// ============================================================================
// Test 11: WAL appears atomically at the final path (no `_wal.json.tmp` left
// behind after a successful prepare). Regression: prior to the atomic
// rename + parent-dir fsync fix the WAL was written directly to its final
// path and a torn write would have left a partial `_wal.json`; we now write
// to `_wal.json.tmp` and rename, so the final path is either absent or a
// complete WAL document.
// ============================================================================

test_with_backends!(test_wal_atomic_appearance_impl);

async fn test_wal_atomic_appearance_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, _ctx) = setup_table(&fixture, "wal_atomic").await;

    let staged = begin_staged_append_with_rows(&table, &[(1, "Alice")]).await?;
    let final_path = staged.staging_wal_path();
    let staging = final_path
        .parent()
        .expect("WAL path has parent")
        .to_path_buf();
    let prepared = staged.prepare().await?;

    let tmp_path = staging.join(STAGING_WAL_TMP_FILENAME);

    assert!(
        final_path.exists(),
        "prepare() must publish the WAL at its final path"
    );
    assert!(
        !tmp_path.exists(),
        "prepare() must rename the tmp WAL away; a lingering `_wal.json.tmp` \
         indicates the atomic rename never ran"
    );

    // The published WAL must parse — never observe a partial document.
    let content = std::fs::read_to_string(&final_path).expect("read WAL");
    let parsed: serde_json::Value = serde_json::from_str(&content).expect("WAL must be valid JSON");
    assert_eq!(parsed["table_name"], "wal_atomic");
    assert!(
        parsed["staged_files"].as_array().is_some(),
        "WAL must contain staged_files: {parsed:?}"
    );

    prepared.rollback().await?;
    Ok(())
}

// ============================================================================
// Test 12: A bare `_wal.json.tmp` (no committed `_wal.json`) does NOT block
// new writes. The tmp is bookkeeping; only the renamed final file represents
// committed intent. Without this, a process killed between writing the tmp
// and the rename would leave the table permanently unwritable.
// ============================================================================

test_with_backends!(test_leftover_tmp_does_not_block_writes_impl);

async fn test_leftover_tmp_does_not_block_writes_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_tmp_only").await;

    ctx.sql("INSERT INTO wal_tmp_only VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;

    // Plant ONLY the tmp — never the committed WAL.
    let staging = staging_dir(&table);
    std::fs::create_dir_all(&staging)?;
    std::fs::write(
        staging.join(STAGING_WAL_TMP_FILENAME),
        b"{\"this\": \"is a partial write that crashed mid-fsync\"}",
    )?;
    assert!(staging.join(STAGING_WAL_TMP_FILENAME).exists());
    assert!(!staging.join(STAGING_WAL_FILENAME).exists());

    // The next write must succeed — the tmp was never promoted, so no
    // committed intent exists.
    ctx.sql("INSERT INTO wal_tmp_only VALUES (2, 'Bob')")
        .await?
        .collect()
        .await?;

    let rows = query_all(&ctx, "wal_tmp_only").await;
    assert_eq!(rows, vec![(1, "Alice".to_string()), (2, "Bob".to_string())]);

    Ok(())
}

// ============================================================================
// Test 13: A leftover `_wal.json.tmp` is never promoted into the snapshot.
// Without this guarantee, a crashed prior write could leave a non-vortex
// scratch file that move_files_to_current_snapshot would rename into the
// snapshot directory, corrupting the listing table's view of the snapshot.
// ============================================================================

test_with_backends!(test_leftover_tmp_not_moved_to_snapshot_impl);

async fn test_leftover_tmp_not_moved_to_snapshot_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_tmp_skip").await;

    ctx.sql("INSERT INTO wal_tmp_skip VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;

    // Begin a staged append, then plant a tmp before the commit phase walks
    // the staging dir. The tmp is junk that must be excluded from the move.
    let staged = begin_staged_append_with_rows(&table, &[(2, "Bob")]).await?;
    let staging = staged
        .staging_wal_path()
        .parent()
        .expect("WAL path has parent")
        .to_path_buf();
    std::fs::write(staging.join(STAGING_WAL_TMP_FILENAME), b"prior crashed tmp")?;
    staged.commit().await?;

    // Snapshot dir must NOT contain the tmp.
    let meta = table.metadata();
    let snapshot_dir = PathBuf::from(&meta.path)
        .join(&meta.table_id)
        .join(&meta.current_snapshot_id);
    let snapshot_entries: Vec<String> = std::fs::read_dir(&snapshot_dir)
        .expect("read snapshot dir")
        .filter_map(|e| e.ok().map(|e| e.file_name().to_string_lossy().into_owned()))
        .collect();
    assert!(
        !snapshot_entries.contains(&STAGING_WAL_TMP_FILENAME.to_string()),
        "Leftover `_wal.json.tmp` was promoted into the snapshot dir: {snapshot_entries:?}"
    );

    let rows = query_all(&ctx, "wal_tmp_skip").await;
    assert_eq!(rows, vec![(1, "Alice".to_string()), (2, "Bob".to_string())]);

    Ok(())
}

// ============================================================================
// Test 14: A leftover `_wal.json.tmp` is not listed in the next WAL's
// `staged_files`. Otherwise we would record a non-data file as part of the
// commit intent, and a partial-recovery tool walking `staged_files` would
// trip over a path that doesn't exist (because move skips the tmp).
// ============================================================================

test_with_backends!(test_leftover_tmp_excluded_from_staged_files_impl);

async fn test_leftover_tmp_excluded_from_staged_files_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, _ctx) = setup_table(&fixture, "wal_tmp_excluded").await;

    // Stage some data, then plant a stray tmp before prepare()
    let staged =
        begin_staged_append_with_rows(&table, &[(1, "Alice"), (2, "Bob"), (3, "Carol")]).await?;
    let final_path = staged.staging_wal_path();
    let staging = final_path
        .parent()
        .expect("WAL path has parent")
        .to_path_buf();
    std::fs::write(staging.join(STAGING_WAL_TMP_FILENAME), b"junk")?;

    let prepared = staged.prepare().await?;

    let content = std::fs::read_to_string(&final_path).expect("read final WAL");
    let parsed: serde_json::Value = serde_json::from_str(&content).expect("WAL must parse");
    let files = parsed["staged_files"]
        .as_array()
        .expect("staged_files array");
    for file in files {
        let file_str = file.as_str().expect("string filename");
        assert_ne!(
            file_str, STAGING_WAL_TMP_FILENAME,
            "WAL's staged_files must not include `_wal.json.tmp`: {files:?}"
        );
        assert_ne!(
            file_str, STAGING_WAL_FILENAME,
            "WAL's staged_files must not include the WAL itself"
        );
    }

    prepared.rollback().await?;
    Ok(())
}

// ============================================================================
// Test 15: Repeated `write_staging_wal` calls atomically replace the prior
// WAL — no partial document is ever observable. Ensures the rename pattern
// upholds the "WAL is either absent or fully valid" invariant under repeated
// commit attempts.
// ============================================================================

test_with_backends!(test_repeated_wal_writes_are_atomic_impl);

async fn test_repeated_wal_writes_are_atomic_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_atomic_replace").await;

    // First insert — leaves no WAL behind.
    ctx.sql("INSERT INTO wal_atomic_replace VALUES (1, 'A')")
        .await?
        .collect()
        .await?;

    assert!(
        staging_wal_paths(&table).is_empty(),
        "WAL must not persist after a successful commit"
    );

    // Drive a second insert; after the prepare() the WAL exists and parses.
    let staged = begin_staged_append_with_rows(&table, &[(2, "B")]).await?;
    let first_wal_path = staged.staging_wal_path();
    let prepared = staged.prepare().await?;
    let first_content = std::fs::read_to_string(&first_wal_path).expect("read 1st WAL");
    serde_json::from_str::<serde_json::Value>(&first_content).expect("1st WAL parses");
    prepared.rollback().await?;

    // Drive a third staged append from scratch — the WAL must be a fresh,
    // valid document, not a half-overwritten remnant of the previous one.
    let staged = begin_staged_append_with_rows(&table, &[(3, "C"), (4, "D")]).await?;
    let second_wal_path = staged.staging_wal_path();
    let second_staging = second_wal_path
        .parent()
        .expect("WAL path has parent")
        .to_path_buf();
    let prepared = staged.prepare().await?;
    let second_content = std::fs::read_to_string(&second_wal_path).expect("read 2nd WAL");
    let parsed: serde_json::Value = serde_json::from_str(&second_content).expect("2nd WAL parses");
    assert_eq!(parsed["table_name"], "wal_atomic_replace");
    assert!(
        !second_staging.join(STAGING_WAL_TMP_FILENAME).exists(),
        "Tmp file must be renamed away by prepare()"
    );

    prepared.apply_under_barrier().await?;
    prepared.finish().await?;

    let rows = query_all(&ctx, "wal_atomic_replace").await;
    assert_eq!(
        rows,
        vec![
            (1, "A".to_string()),
            (3, "C".to_string()),
            (4, "D".to_string()),
        ]
    );

    Ok(())
}

// ============================================================================
// Test 16: ensure_no_incomplete_write audits WAL-listed files before
// auto-recovery. A WAL that names files which exist in neither `_staging/`
// nor the current snapshot directory indicates genuine data loss
// (filesystem corruption or external interference); the recovery code MUST
// refuse to swallow the WAL silently, since doing so would allow writes to
// resume against a snapshot state that has lost rows the user once
// committed.
//
// Regression: an earlier iteration of automated recovery would call
// `move_files_to_current_snapshot()` regardless of what the WAL listed,
// treat a no-op move as success, and unlink the WAL — turning genuine
// corruption into a silent loss event. The audit re-establishes the
// "WAL exists ⇒ writes block ⇒ operator investigates" contract for the
// corruption case, while still self-healing the benign "crash between
// rename and WAL removal" case (covered by other tests).
// ============================================================================

test_with_backends!(test_wal_with_missing_files_blocks_recovery_impl);

async fn test_wal_with_missing_files_blocks_recovery_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_corrupt").await;

    // Establish a snapshot directory by performing a clean insert.
    ctx.sql("INSERT INTO wal_corrupt VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;

    // Plant a WAL that references files that exist nowhere on disk —
    // simulates the "filesystem corruption that lost staged files" scenario.
    let wal_content = serde_json::json!({
        "table_name": "wal_corrupt",
        "target_snapshot": "missing_snapshot_id",
        "staged_files": ["part-000.vortex", "part-001.vortex"],
        "created_at": "2026-03-01T12:00:00Z"
    });
    write_manual_staging_wal(&table, "manual-corrupt", &wal_content)?;

    // Attempt a fresh write — the audit must refuse to silently recover
    // the corrupt WAL, so the write fails.
    let result = ctx
        .sql("INSERT INTO wal_corrupt VALUES (2, 'Bob')")
        .await?
        .collect()
        .await;
    assert!(
        result.is_err(),
        "audit must refuse silent recovery when the WAL references files \
         missing from both staging and the current snapshot — otherwise we \
         lose the previously-committed contents of those files"
    );

    // The original row must still be visible — the audit must not have
    // disturbed live data, only blocked the corrupt-WAL recovery.
    let rows = query_all(&ctx, "wal_corrupt").await;
    assert_eq!(rows, vec![(1, "Alice".to_string())]);

    Ok(())
}

// ============================================================================
// Test 17: Auto-recovery proceeds (does not error) when the WAL lists
// files that are all already in the current snapshot — i.e., the prior
// commit's move loop completed but the WAL removal step did not. The
// audit must recognise this benign case and let recovery unlink the WAL.
// ============================================================================

test_with_backends!(test_wal_with_files_in_snapshot_self_heals_impl);

async fn test_wal_with_files_in_snapshot_self_heals_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "wal_benign").await;

    // Force the write through the Vortex-file path (bypassing the inline
    // memtable's <INLINE_MAX_ROWS fast path) by inserting a large batch
    // directly. After this, the current snapshot directory holds real
    // `.vortex` files we can reference in a stale WAL.
    let large_rows: i64 = 2000;
    let ids: Vec<i64> = (1..=large_rows).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("n_{i}")).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let schema = table.schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(name_refs)),
        ],
    )?;
    common::insert_batch(&table, batch).await?;

    let meta = table.metadata();
    let snapshot_dir = PathBuf::from(&meta.path)
        .join(&meta.table_id)
        .join(&meta.current_snapshot_id);
    let vortex_files: Vec<String> = std::fs::read_dir(&snapshot_dir)?
        .filter_map(|e| {
            let e = e.ok()?;
            let name = e.file_name().to_string_lossy().into_owned();
            if name.ends_with(".vortex") {
                Some(name)
            } else {
                None
            }
        })
        .collect();
    assert!(
        !vortex_files.is_empty(),
        "test setup requires at least one Vortex file in the snapshot \
         after the large batch insert; got an inline-only write instead"
    );

    // Plant a WAL referencing those (already-moved) files. Staging is
    // empty — the audit should still recognise the files in the snapshot
    // and let recovery unlink the stale WAL.
    let wal_content = serde_json::json!({
        "table_name": "wal_benign",
        "target_snapshot": &meta.current_snapshot_id,
        "staged_files": &vortex_files,
        "created_at": "2026-03-01T12:00:00Z"
    });
    let wal_path = write_manual_staging_wal(&table, "manual-benign", &wal_content)?;

    // A subsequent staged write must succeed — recovery removes the stale
    // WAL because the audit verifies every WAL-listed file is reachable in
    // the snapshot directory. Use begin_staged_append to drive through the
    // ensure_no_incomplete_write path on the staging side.
    let staged = begin_staged_append_with_rows(&table, &[(9001, "Z")]).await?;
    staged.commit().await?;

    assert!(
        !wal_path.exists(),
        "auto-recovery must unlink the stale WAL once it has verified that \
         all listed files are accounted for in the snapshot"
    );

    let total = row_count(&ctx, "wal_benign").await;
    assert_eq!(
        total,
        usize::try_from(large_rows).expect("row count fits") + 1
    );

    Ok(())
}

// ============================================================================
// Integrity checksums (#11639): a checksum-framed staging WAL that fails its
// integrity check is DETECTED and DISCARDED on recovery (not parsed as garbage
// nor surfaced as a fatal "manual resolution" fault), converging to the last
// committed snapshot. Covers the corrupt/truncated WAL-tail acceptance case.
// ============================================================================

test_with_backends!(test_corrupt_framed_wal_discarded_on_recovery_impl);

async fn test_corrupt_framed_wal_discarded_on_recovery_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let vortex_config = cayenne::metadata::VortexConfig {
        integrity_checksums: true,
        inline_max_rows: 0,
        compaction_background_interval_ms: 0,
        ..Default::default()
    };
    let (table, ctx) = setup_table_with_context(&fixture, "wal_corrupt", vortex_config).await;

    // Baseline committed data — the "last durably-acknowledged state" recovery
    // must converge to.
    common::insert_batch(&table, make_batch(&[1, 2, 3], &["a", "b", "c"])).await?;
    assert_staging_empty(&staging_dir(&table));

    // Plant an un-finalized staged append whose WAL is a checksum-framed record
    // with a corrupted (mismatching) checksum — the on-disk shape of a torn
    // write or bit-rot. A dummy staged file rides along so discarding the record
    // also drops its orphaned staged data.
    let corrupt_dir = staging_child_dir(&table, "manual-corrupt");
    std::fs::create_dir_all(&corrupt_dir)?;
    std::fs::write(
        corrupt_dir.join("orphan-000.vortex"),
        b"not a real vortex file",
    )?;
    let payload = br#"{"table_name":"wal_corrupt","target_snapshot":"snap-x","target_kind":"current_snapshot","staged_files":["orphan-000.vortex"],"created_at":"2026-07-05T00:00:00Z"}"#;
    std::fs::write(
        corrupt_dir.join(STAGING_WAL_FILENAME),
        corrupt_framed_wal_bytes(payload),
    )?;

    // Drive recovery through the staging path. It must NOT error — the corrupt
    // record is discarded, not surfaced as a fatal fault — and the new append
    // must commit cleanly.
    let staged = begin_staged_append_with_rows(&table, &[(4, "d")]).await?;
    staged.commit().await?;

    assert!(
        !corrupt_dir.exists(),
        "recovery must discard the corrupt staging WAL and its orphaned staged files"
    );

    // Converged to the last committed state plus the new append; the corrupt
    // append's data never appears (it was never committed).
    let rows = query_all(&ctx, "wal_corrupt").await;
    assert_eq!(
        rows,
        vec![
            (1, "a".to_string()),
            (2, "b".to_string()),
            (3, "c".to_string()),
            (4, "d".to_string()),
        ]
    );

    Ok(())
}

// ============================================================================
// Integrity checksums (#11639): a corrupted Vortex DATA file is detected on
// read as a fault (error), never returned as silently-wrong rows. The digest
// is computed at flush (here via the overwrite path, which authors the
// manifest) and verified before the file is first scanned. An object-native
// table records no digest; its reads check the file's `ETag`.
// ============================================================================

test_on_data_store!(test_corrupt_data_file_detected_on_read_impl);

#[test]
fn test_corrupt_data_file_detected_by_its_etag_in_the_object_native_location() -> Result<(), String>
{
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_corrupt_data_file_detected_on_read_impl,
    )
}

async fn test_corrupt_data_file_detected_on_read_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let vortex_config = cayenne::metadata::VortexConfig {
        integrity_checksums: true,
        inline_max_rows: 0,
        compaction_background_interval_ms: 0,
        ..Default::default()
    };
    let (table, ctx) = setup_table_with_context(&fixture, "data_corrupt", vortex_config).await;

    // Overwrite writes fresh `.vortex` files AND authors the manifest, which
    // (with integrity on) records what a read checks each file against.
    overwrite_batch(&table, make_batch(&[1, 2, 3, 4], &["a", "b", "c", "d"])).await?;

    // Locate the published data file via the manifest — the same source
    // `verify_data_file_integrity` reads — so this does not depend on the
    // provider's in-memory current-snapshot id (the overwrite advances it on a
    // clone).
    let meta = table.metadata();
    let files = fixture
        .catalog
        .get_all_snapshot_files(&meta.table_id)
        .await?;
    let object_native = cayenne::metastore_layout::is_object_native_data_path(&meta.path);
    let digested = files
        .iter()
        .find(|f| f.digest.is_some() != object_native && f.e_tag.is_some() == object_native)
        .unwrap_or_else(|| {
            panic!(
                "a data file has a digest, or in the object-native location only an ETag: {files:?}"
            )
        });
    if object_native {
        assert_eq!(table.data_file_digest_reads(), 0);
    }
    let stored = fixture
        .data_store
        .snapshot_data_files(
            fixture.catalog.as_ref(),
            &meta.table_id,
            &meta.path,
            std::slice::from_ref(&digested.snapshot_id),
        )
        .await?;
    let vortex_file = stored
        .iter()
        .find(|file| file.name() == digested.file_path)
        .unwrap_or_else(|| {
            panic!(
                "manifest-listed data file {} should be in the store: {stored:?}",
                digested.file_path
            )
        });

    // Corrupt it in place — silent bit-rot of committed data. Do this BEFORE any
    // scan so the (once-per-process) verification runs against the corrupted
    // bytes rather than a cached pass.
    flip_middle_byte(&fixture, &vortex_file.path).await?;

    // The first read of the corrupted file must FAIL as a detected fault, not
    // return silently-wrong rows.
    let df = ctx.sql("SELECT * FROM data_corrupt").await?;
    let result = df.collect().await;
    let Err(err) = result else {
        panic!("expected a detected-fault error reading a corrupted data file, got Ok");
    };
    let msg = err.to_string();
    let expected = if object_native {
        "changed after Spice wrote it"
    } else {
        "integrity check FAILED"
    };
    assert!(msg.contains(expected), "expected '{expected}', got: {msg}");

    Ok(())
}

#[test]
fn test_a_staged_append_is_refused_in_the_object_native_location() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_a_staged_append_is_refused_in_the_object_native_location_impl,
    )
}

/// A table in the object-native location never stages a write. The append that
/// stages its files under `_staging/` for a cross-partition commit, and
/// publishes them by moving them, is refused there before it writes anything:
/// the table's rows are unchanged, no file of the append is stored, and the
/// table takes the next write.
async fn test_a_staged_append_is_refused_in_the_object_native_location_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "staged_refused").await;
    ctx.sql("INSERT INTO staged_refused VALUES (1, 'Alice')")
        .await?
        .collect()
        .await?;

    let refused = table
        .begin_deferred_snapshot_append(batch_stream(make_batch(&[2], &["Bob"])), 1)
        .await;
    let Err(error) = refused else {
        return Err("the staged append was accepted".into());
    };
    assert_eq!(
        error.to_string(),
        "Internal error in table 'staged_refused': A staged append was begun on a table in the object-native location, which never stages, copies or moves data files, so the append was refused and nothing was written"
    );
    assert_no_staged_files(&fixture, &table).await;
    assert_eq!(
        query_all(&ctx, "staged_refused").await,
        vec![(1, "Alice".to_string())],
        "the refused append added no row"
    );

    ctx.sql("INSERT INTO staged_refused VALUES (3, 'Carol')")
        .await?
        .collect()
        .await?;
    assert_eq!(
        query_all(&ctx, "staged_refused").await,
        vec![(1, "Alice".to_string()), (3, "Carol".to_string())],
        "the table takes the next write"
    );
    Ok(())
}

// ============================================================================
// Same-size damage to a local data file, with no integrity opt-in: the digest
// is recorded by default for a local table, and reopening the table compares
// each file's bytes to it, so damaged bytes are a detected fault (a rebuild
// from the source, or a refusal), never silently wrong aggregates.
// ============================================================================

#[test]
fn test_same_size_damage_in_appended_file_detected_on_reopen() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        test_same_size_damage_in_appended_file_detected_on_reopen_impl,
    )
}

#[test]
fn test_same_size_damage_detected_on_reopen_by_default() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        test_same_size_damage_detected_on_reopen_by_default_impl,
    )
}

async fn test_same_size_damage_detected_on_reopen_by_default_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    same_size_damage_is_detected_on_reopen(fixture, "same_size_damage", false).await
}

/// Appended files, written by committed plain appends rather than an overwrite,
/// are digested and checked the same way.
async fn test_same_size_damage_in_appended_file_detected_on_reopen_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    same_size_damage_is_detected_on_reopen(fixture, "same_size_append", true).await
}

async fn same_size_damage_is_detected_on_reopen(
    fixture: common::TestFixture,
    table_name: &str,
    append: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // No `integrity_checksums`: the default a spicepod without
    // `cayenne_integrity_checksums` gets.
    let vortex_config = cayenne::metadata::VortexConfig {
        inline_max_rows: 0,
        compaction_background_interval_ms: 0,
        ..Default::default()
    };
    assert!(!vortex_config.integrity_checksums);
    let (table, ctx) = setup_table_with_context(&fixture, table_name, vortex_config.clone()).await;

    if append {
        for start in [0, 25_000] {
            common::insert_batch(&table, large_batch(start, 25_000)).await?;
        }
    } else {
        overwrite_batch(&table, large_batch(0, 50_000)).await?;
    }
    let sum_ids = |ctx: SessionContext| async move {
        let batches = ctx
            .sql(&format!("SELECT SUM(id) FROM {table_name}"))
            .await?
            .collect()
            .await?;
        let sum = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("SUM(id) is Int64")
            .value(0);
        Ok::<i64, DataFusionError>(sum)
    };
    let truth: i64 = (0..50_000).sum();
    assert_eq!(sum_ids(ctx.clone()).await?, truth);

    // Every data file the write recorded has a digest. An append's files are
    // recorded by the post-write maintenance, so it is drained first.
    table.flush_pending_maintenance().await?;
    let meta = table.metadata();
    let current_snapshot = fixture
        .catalog
        .get_table(table_name)
        .await?
        .current_snapshot_id;
    let files = fixture
        .catalog
        .get_snapshot_files(&meta.table_id, &current_snapshot)
        .await?;
    assert!(!files.is_empty(), "the overwrite records its data files");
    for file in &files {
        let digest = file.digest.as_deref().unwrap_or_else(|| {
            panic!("data file {} was recorded without a digest", file.file_path)
        });
        // The digest of the stored bytes, taken as the write wrote them.
        let stored = fixture
            .data_store
            .snapshot_data_files(
                fixture.catalog.as_ref(),
                &meta.table_id,
                &meta.path,
                std::slice::from_ref(&file.snapshot_id),
            )
            .await?;
        let stored = stored
            .iter()
            .find(|stored| stored.name() == file.file_path)
            .expect("the recorded data file is stored");
        let bytes = fixture.data_store.read(&stored.path).await?;
        assert_eq!(
            digest,
            format!("xxh3-128:{:032x}", hash_index::hash_key_128(&bytes)),
            "{}",
            file.file_path
        );
    }
    assert_eq!(
        table.data_file_digest_reads(),
        0,
        "every digest was taken as its file was written, none by reading the file back"
    );

    // Damage the first data file as the field repro does: XOR 4 KiB a third of
    // the way in, keeping the size.
    let current = &files[0];
    let stored = fixture
        .data_store
        .snapshot_data_files(
            fixture.catalog.as_ref(),
            &meta.table_id,
            &meta.path,
            std::slice::from_ref(&current.snapshot_id),
        )
        .await?;
    let vortex_file = stored
        .iter()
        .find(|file| file.name() == current.file_path)
        .expect("the recorded data file is stored");
    let mut bytes = fixture.data_store.read(&vortex_file.path).await?.to_vec();
    let size = bytes.len();
    let start = size / 3;
    let end = (start + 4096).min(size);
    for byte in &mut bytes[start..end] {
        *byte ^= 0xFF;
    }
    fixture
        .data_store
        .write(&vortex_file.path, bytes.into())
        .await?;
    assert_eq!(
        fixture.data_store.read(&vortex_file.path).await?.len(),
        size,
        "the damage keeps the file's size"
    );
    drop(ctx);
    drop(table);

    // Reopening, as a restart does, detects it for every settings-change rule.
    let reopen = |settings_change| CreateTableOptions {
        table_name: table_name.to_string(),
        schema: test_schema(),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig {
            settings_change,
            ..vortex_config.clone()
        },
    };
    let error = fixture
        .catalog
        .create_table(reopen(cayenne::metadata::SettingsChangeAction::Rebuild))
        .await
        .expect_err("a reloadable table with a damaged data file is rebuilt, not served");
    let cayenne::CatalogError::StoredDataFilesRequireRebuild { damage, .. } = &error else {
        panic!("expected StoredDataFilesRequireRebuild, got {error:?}");
    };
    assert!(
        damage.contains("do not match the content digest recorded when they were written")
            && damage.ends_with(current.file_path.as_str()),
        "{damage}"
    );
    for settings_change in [
        cayenne::metadata::SettingsChangeAction::HoldUntilSourceReadable,
        cayenne::metadata::SettingsChangeAction::KeepStored,
    ] {
        let error = fixture
            .catalog
            .create_table(reopen(settings_change))
            .await
            .expect_err("a table with a damaged data file is not served");
        assert!(
            matches!(error, cayenne::CatalogError::StoredDataFilesDamaged { .. }),
            "{settings_change:?}: {error:?}"
        );
    }

    Ok(())
}

#[test]
fn test_same_size_damage_in_inline_flushed_file_detected_on_reopen() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::Sqlite,
        test_same_size_damage_in_inline_flushed_file_detected_on_reopen_impl,
    )
}

/// Same-size damage to the file an inline flush publishes into a table without
/// a primary key is found when the table reopens. Post-write maintenance is held
/// here and never runs, as after a crash right after the flush, so the flush
/// itself must have named the file with its digest before it returned.
async fn test_same_size_damage_in_inline_flushed_file_detected_on_reopen_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    const TABLE: &str = "same_size_inline_flush";
    // No `integrity_checksums`: the default a spicepod without
    // `cayenne_integrity_checksums` gets. Inlining is on, at its defaults.
    let vortex_config = cayenne::metadata::VortexConfig {
        compaction_background_interval_ms: 0,
        ..Default::default()
    };
    assert!(!vortex_config.integrity_checksums);
    let (table, ctx) = setup_table_with_context(&fixture, TABLE, vortex_config.clone()).await;
    table.flush_pending_maintenance().await?;
    let hold = table
        .hold_post_write_maintenance()
        .expect("no maintenance pass is scheduled after the drain");

    let rows = 500;
    common::insert_batch(&table, large_batch(0, rows)).await?;
    let meta = table.metadata();
    assert_eq!(
        fixture
            .catalog
            .get_inlined_data_count(&meta.table_id)
            .await?,
        rows,
        "precondition: the append's rows are inlined"
    );
    table.checkpoint_inlined_data().await?;
    assert_eq!(
        fixture
            .catalog
            .get_inlined_data_count(&meta.table_id)
            .await?,
        0,
        "precondition: the flush moved the inline rows to a file"
    );
    let truth: i64 = (0..rows).sum();
    let batches = ctx
        .sql(&format!("SELECT SUM(id) FROM {TABLE}"))
        .await?
        .collect()
        .await?;
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("SUM(id) is Int64")
            .value(0),
        truth,
        "the flushed rows are read from the file"
    );

    // The flushed file, found in the store, not in the metastore.
    let current_snapshot = fixture.catalog.get_table(TABLE).await?.current_snapshot_id;
    let stored = fixture
        .data_store
        .snapshot_data_files(
            fixture.catalog.as_ref(),
            &meta.table_id,
            &meta.path,
            std::slice::from_ref(&current_snapshot),
        )
        .await?;
    let [flushed] = stored.as_slice() else {
        panic!("precondition: the flush stored one file: {stored:?}");
    };
    let flushed_name = flushed.name().to_string();
    let named = fixture
        .catalog
        .get_snapshot_files(&meta.table_id, &current_snapshot)
        .await?;
    assert_eq!(
        table.data_file_digest_reads(),
        0,
        "the flushed file's digest was taken as it was written, not by reading it back"
    );
    // The digest named for the healthy file is the digest of its stored bytes,
    // so the reopen below refuses the damage, not a digest wrong from the start.
    let mut bytes = fixture.data_store.read(&flushed.path).await?.to_vec();
    let healthy = format!("xxh3-128:{:032x}", hash_index::hash_key_128(&bytes));
    let named_digest = named
        .iter()
        .find(|file| file.file_path == flushed_name)
        .and_then(|file| file.digest.as_deref());
    assert_eq!(
        named_digest,
        Some(healthy.as_str()),
        "the flush names {flushed_name} with the digest of its stored bytes; named: {named:?}"
    );

    // Damage the file without changing its size: XOR 4 KiB a third of the way
    // in.
    let size = bytes.len();
    let start = size / 3;
    let end = (start + 4096).min(size);
    for byte in &mut bytes[start..end] {
        *byte ^= 0xFF;
    }
    fixture
        .data_store
        .write(&flushed.path, bytes.into())
        .await?;
    drop(ctx);
    drop(table);
    drop(hold);

    let reopened = fixture
        .catalog
        .create_table(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: test_schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: fixture.data_store.base_path(TABLE),
            partition_column: None,
            vortex_config: cayenne::metadata::VortexConfig {
                settings_change: cayenne::metadata::SettingsChangeAction::Rebuild,
                ..vortex_config
            },
        })
        .await;
    let Err(error) = reopened else {
        panic!(
            "the table reopened and serves the damaged file {flushed_name}; the metastore named: {named:?}"
        );
    };
    let cayenne::CatalogError::StoredDataFilesRequireRebuild { damage, .. } = &error else {
        panic!("expected StoredDataFilesRequireRebuild, got {error:?}");
    };
    assert!(
        damage.contains("do not match the content digest recorded when they were written")
            && damage.ends_with(flushed_name.as_str()),
        "{damage}"
    );
    Ok(())
}

// ============================================================================
// Test 18: Writer with pending staging WAL while inline compaction runs.
// This exercises the mutation writer + compaction interaction under the
// new pre-recovery audit. A writer that has written its WAL but not yet
// moved the files must not lose data when compaction commits a new snapshot
// and potentially triggers old snapshot cleanup.
// ============================================================================

test_on_data_store!(test_writer_wal_survives_inline_compaction_impl);
test_on_data_store!(test_compaction_skips_pending_current_snapshot_finalize_impl);

async fn test_writer_wal_survives_inline_compaction_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    // Use aggressive compaction config so a moderate write triggers compaction.
    let (table, ctx) = setup_table_with_compaction(&fixture, "writer_compact").await;

    // Large write that goes through staging + WAL (bypasses inline memtable).
    let large_rows: i64 = 5000;
    let ids: Vec<i64> = (1..=large_rows).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("n_{i}")).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let schema = table.schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(name_refs)),
        ],
    )?;

    // Begin staged append (writes the WAL) but do not commit yet.
    let staged = begin_staged_append_with_batch(&table, batch).await?;

    // While the WAL is pending, explicitly trigger compaction.
    // This may create a new snapshot and schedule old snapshot cleanup.
    let _compacted = table.maybe_compact_small_files().await?;

    // Now let the writer finish (move files + remove WAL).
    // The move should target the *current* live snapshot (whatever compaction left),
    // and the pre-recovery audit (if the WAL is seen as stale) must not
    // refuse a benign pending writer.
    staged.commit().await?;

    // Data must be present after the writer completes.
    let total = row_count(&ctx, "writer_compact").await;
    assert_eq!(total, usize::try_from(large_rows).expect("row count fits"));

    // No leftover WAL.
    assert!(
        stored_staging_wals(&fixture, &table).await.is_empty(),
        "writer's WAL must be removed after successful commit across compaction boundary"
    );
    assert_no_staged_files(&fixture, &table).await;

    Ok(())
}

async fn test_compaction_skips_pending_current_snapshot_finalize_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) =
        setup_table_with_aggressive_compaction(&fixture, "pending_current_compact").await;

    // The writes start passes of their own. None runs until the append is pending, so
    // the four files are still there to merge.
    let hold = table.hold_compaction().await;
    let batch_rows = 1500_i64;
    for batch_idx in 0..4_i64 {
        let start = 1 + batch_idx * batch_rows;
        begin_staged_append_with_batch(&table, large_batch(start, batch_rows))
            .await?
            .commit()
            .await?;
    }

    let pending = begin_staged_append_with_batch(&table, large_batch(10_001, batch_rows)).await?;
    let prepared = pending.prepare().await?;
    drop(hold);

    // A pass that did not skip would wait 30 s for the append before it gave up.
    let compacted =
        tokio::time::timeout(Duration::from_secs(15), table.maybe_compact_small_files())
            .await
            .expect("compaction must not wait for a staged append that is pending finalize")?;
    assert!(
        !compacted,
        "compaction must skip while a current-snapshot staged append is pending finalize"
    );

    assert_eq!(
        table.last_small_file_compact_path(),
        cayenne::LastSmallFileCompactPath::None,
        "no pass merged a file while the append was pending"
    );

    prepared.apply_under_barrier().await?;
    assert_eq!(prepared.finish().await?, u64::try_from(batch_rows)?);

    let total = row_count(&ctx, "pending_current_compact").await;
    assert_eq!(total, usize::try_from(batch_rows * 5)?);

    // The pass that the finalize started may have merged the files first.
    let _ = table.maybe_compact_small_files().await?;
    assert_ne!(
        table.last_small_file_compact_path(),
        cayenne::LastSmallFileCompactPath::None,
        "compaction should run after the pending finalize completes"
    );
    assert_eq!(row_count(&ctx, "pending_current_compact").await, total);

    Ok(())
}

// ============================================================================
// Test 19: Writer with pending staging WAL while compaction is triggered.
// Verifies that a writer that has written its WAL can still successfully
// commit after compaction has run (the move targets the live snapshot and
// the pre-recovery audit does not incorrectly refuse a benign pending WAL).
// ============================================================================

test_on_data_store!(test_pending_writer_wal_survives_compaction_trigger_impl);

async fn test_pending_writer_wal_survives_compaction_trigger_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx) = setup_table(&fixture, "writer_compact_race").await;

    // Perform a staged append (writes a WAL). Use enough rows to ensure
    // the write goes through the staging path.
    let staged = begin_staged_append_with_rows(&table, &[(1, "A"), (2, "B"), (3, "C")]).await?;

    // Explicitly trigger compaction while the writer's WAL is pending.
    // This exercises the writer + compaction interaction and ensures the
    // pre-recovery audit / move logic does not break a benign pending writer
    // when the snapshot pointer moves.
    let _ = table.maybe_compact_small_files().await?;

    // The writer must still be able to commit successfully.
    staged.commit().await?;

    let total = row_count(&ctx, "writer_compact_race").await;
    assert_eq!(total, 3);

    Ok(())
}

// ============================================================================
// Test 20: A plain append whose request is cancelled after its staging WAL is
// written must not wedge the table once compaction moves the current snapshot.
// An OTLP export that times out drops its request future mid-publish; the
// table must stay writable and every row must appear exactly once.
// ============================================================================

test_with_backends!(test_cancelled_plain_append_does_not_wedge_after_compaction_impl);

async fn test_cancelled_plain_append_does_not_wedge_after_compaction_impl(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    const ROWS: i64 = 1500;
    let name = "cancelled_plain_append";
    let (table, ctx) = setup_table_with_aggressive_compaction(&fixture, name).await;

    // Committed appends that give compaction small files to merge. Holding the
    // compaction lock makes their post-write passes decline without spending
    // the trigger, so the explicit pass below is the one that moves the snapshot.
    let compaction_hold = table.hold_compaction().await;
    for batch_idx in 0..4_i64 {
        append_batch(&table, large_batch(1 + batch_idx * ROWS, ROWS)).await?;
    }
    assert_eq!(row_count(&ctx, name).await, usize::try_from(4 * ROWS)?);

    // Park the next append's publish: it writes its staging WAL, then waits on
    // the listing fence held here. Dropping its future there is what a client
    // timeout does to an in-progress OTLP export.
    let cancelled_start = 10_001;
    let fence = table.lock_listing_fence_write_owned().await;
    let writer = {
        let table = Arc::clone(&table);
        tokio::spawn(async move {
            append_batch(&table, large_batch(cancelled_start, ROWS))
                .await
                .map_err(|e| e.to_string())
        })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while staging_wal_paths(&table).is_empty() {
        assert!(
            !writer.is_finished(),
            "append finished before writing its staging WAL: {:?}",
            writer.await
        );
        assert!(
            std::time::Instant::now() < deadline,
            "append never wrote its staging WAL"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    writer.abort();
    assert!(
        writer.await.expect_err("aborted writer").is_cancelled(),
        "writer must be cancelled while parked on the listing fence"
    );
    drop(fence);

    // The cancelled append had already staged its rows and written its WAL, so
    // it commits: its publish finishes even though its caller is gone.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut cancelled_rows = row_count(&ctx, name).await;
    while cancelled_rows != usize::try_from(5 * ROWS)? && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancelled_rows = row_count(&ctx, name).await;
    }

    // Move the current snapshot.
    drop(compaction_hold);
    assert!(
        table.maybe_compact_small_files().await?,
        "compaction must run so the current snapshot moves"
    );

    // The table must still accept writes.
    let next_start = 20_001;
    append_batch(&table, large_batch(next_start, ROWS)).await?;

    assert_eq!(
        cancelled_rows,
        usize::try_from(5 * ROWS)?,
        "the cancelled append's publish must complete"
    );
    let mut expected: Vec<i64> = (1..=4 * ROWS).collect();
    expected.extend(cancelled_start..cancelled_start + ROWS);
    expected.extend(next_start..next_start + ROWS);
    let ids: Vec<i64> = query_all(&ctx, name)
        .await
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(
        ids, expected,
        "rows after a cancelled append and compaction"
    );
    assert_eq!(
        count_star(&ctx, name).await,
        expected.len(),
        "COUNT(*) must match the rows a scan returns"
    );
    assert!(
        staging_wal_paths(&table).is_empty(),
        "no staging WAL may remain"
    );

    // And it must reopen with the same rows.
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let reopened_ctx = SessionContext::new();
    let reopened = cayenne::CayenneTableProviderBuilder::new(catalog, reopened_ctx.runtime_env())
        .open(name)
        .await?;
    reopened_ctx.register_table(name, Arc::new(reopened) as Arc<dyn TableProvider>)?;
    let ids: Vec<i64> = query_all(&reopened_ctx, name)
        .await
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(ids, expected, "rows after reopening");
    assert_eq!(
        count_star(&reopened_ctx, name).await,
        expected.len(),
        "COUNT(*) after reopening"
    );

    Ok(())
}

async fn count_star(ctx: &SessionContext, table_name: &str) -> usize {
    let batches = ctx
        .sql(&format!("SELECT COUNT(*) FROM {table_name}"))
        .await
        .expect("count query")
        .collect()
        .await
        .expect("collect count");
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("COUNT(*) is Int64")
        .value(0);
    usize::try_from(count).expect("non-negative count")
}

async fn append_batch(
    provider: &CayenneTableProvider,
    batch: RecordBatch,
) -> datafusion_common::Result<()> {
    let ctx = SessionContext::new();
    let schema = Arc::clone(batch.schema_ref());
    let exec = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        schema,
        None,
    )?;
    let plan = provider
        .insert_into(&ctx.state(), exec, InsertOp::Append)
        .await?;
    collect(plan, ctx.task_ctx()).await?;
    Ok(())
}

// ============================================================================
// S3-specific regression test for pre-recovery audit with partial upload
// ============================================================================

// Test that the S3 pre-recovery audit (list-based) correctly refuses
// automated recovery when a WAL references a file that is "missing"
// (simulating a partial multipart upload that was never completed).
//
// This is the key S3 edge case for the new pre-recovery audit + automated
// recovery feature. The test uses an `InMemory` object store to simulate S3.
// The S3 pre-recovery audit path is symmetric to the local-FS path tested
// directly in `test_wal_with_missing_files_blocks_recovery_impl` (Test 16).
// A full S3 mocked recovery test would require wiring an in-memory object
// store through the CayenneTableProvider builder; that is left as a
// follow-up. The S3 audit code is exercised at runtime via integration
// tests that use a real or in-memory store and call
// `ensure_no_incomplete_write` after a partial commit.

// ---------------------------------------------------------------------------
// Minimal ExecutionPlan that wraps a SendableRecordBatchStream — used to
// inject a failing stream into `insert_into` without depending on cayenne's
// `pub(crate)` StreamingExec.
// ---------------------------------------------------------------------------

struct FailingStreamExec {
    schema: SchemaRef,
    stream: std::sync::Mutex<Option<SendableRecordBatchStream>>,
    properties: Arc<PlanProperties>,
}

impl FailingStreamExec {
    fn new(schema: SchemaRef, stream: SendableRecordBatchStream) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Unbounded {
                requires_infinite_memory: false,
            },
        ));
        Self {
            schema,
            stream: std::sync::Mutex::new(Some(stream)),
            properties,
        }
    }
}

impl std::fmt::Debug for FailingStreamExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailingStreamExec").finish()
    }
}

impl DisplayAs for FailingStreamExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "FailingStreamExec")
    }
}

impl ExecutionPlan for FailingStreamExec {
    fn name(&self) -> &'static str {
        "FailingStreamExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let stream = self
            .stream
            .lock()
            .map_err(|e| DataFusionError::Execution(format!("Stream lock poisoned: {e}")))?
            .take()
            .ok_or_else(|| DataFusionError::Execution("Stream already consumed".to_string()))?;
        Ok(stream)
    }
}

fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]))
}

fn make_batch(ids: &[i64], names: &[&str]) -> RecordBatch {
    RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .expect("valid batch")
}

fn large_batch(start_id: i64, rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (start_id..start_id + rows).collect();
    let names: Vec<String> = ids.iter().map(|id| value_payload("n", *id)).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    make_batch(&ids, &name_refs)
}

fn value_payload(prefix: &str, row_id: i64) -> String {
    let row_id = u64::try_from(row_id).expect("test id should be non-negative");
    format!(
        "{prefix}_{row_id:020}_{:016x}_{:016x}_{:016x}",
        row_id.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        row_id.wrapping_mul(0xC2B2_AE3D_27D4_EB4F),
        row_id.wrapping_mul(0x1656_67B1_9E37_79F9),
    )
}

/// Build the `_staging/` directory path for a table.
fn staging_dir(table: &CayenneTableProvider) -> PathBuf {
    let meta = table.metadata();
    PathBuf::from(&meta.path)
        .join(&meta.table_id)
        .join(STAGING_DIR_NAME)
}

fn staging_child_dir(table: &CayenneTableProvider, child: &str) -> PathBuf {
    staging_dir(table).join(child)
}

fn write_manual_staging_wal(
    table: &CayenneTableProvider,
    child: &str,
    wal_content: &serde_json::Value,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let staging = staging_child_dir(table, child);
    std::fs::create_dir_all(&staging)?;
    let wal_path = staging.join(STAGING_WAL_FILENAME);
    std::fs::write(&wal_path, serde_json::to_string_pretty(wal_content)?)?;
    Ok(wal_path)
}

/// Build a checksum-framed staging-WAL record that DETERMINISTICALLY fails
/// integrity verification: it declares a payload length longer than the bytes
/// actually present, so `wal_checksum::verify` reports `Truncated` regardless of
/// the checksum value (avoiding any reliance on a particular XXH3 output). This
/// models a torn write / bit-rotted length field. Mirrors the
/// `cayenne::provider::wal_checksum` wire format; the leading bytes MUST equal
/// `wal_checksum::MAGIC` for the record to be recognized as framed (an unframed
/// blob is instead treated as a legacy pre-feature pure-JSON record).
fn corrupt_framed_wal_bytes(payload: &[u8]) -> Vec<u8> {
    let declared_len = payload.len() as u64 + 64; // claims more bytes than follow
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"CAYWALv1"); // wal_checksum::MAGIC
    bytes.push(1); // wal_checksum::FORMAT_VERSION
    bytes.extend_from_slice(&declared_len.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes()); // checksum (irrelevant: length check fails first)
    bytes.extend_from_slice(payload);
    bytes
}

/// Flip a byte in the middle of a stored file to simulate silent bit-rot.
async fn flip_middle_byte(
    fixture: &common::TestFixture,
    path: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut bytes = fixture.data_store.read(path).await?.to_vec();
    assert!(
        !bytes.is_empty(),
        "data file to corrupt should not be empty"
    );
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xFF;
    fixture.data_store.write(path, bytes.into()).await?;
    Ok(())
}

/// Insert a batch in OVERWRITE mode via the public `insert_into` API. Unlike a
/// plain append, the overwrite path authors the snapshot manifest, which is
/// where per-file integrity digests are computed and stored.
async fn overwrite_batch(
    provider: &CayenneTableProvider,
    batch: RecordBatch,
) -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let schema = Arc::clone(batch.schema_ref());
    let exec = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        schema,
        None,
    )?;
    let plan = provider
        .insert_into(&ctx.state(), exec, InsertOp::Overwrite)
        .await?;
    collect(plan, ctx.task_ctx()).await?;
    Ok(())
}

fn staging_wal_paths(table: &CayenneTableProvider) -> Vec<PathBuf> {
    let root = staging_dir(table);
    if !root.exists() {
        return Vec::new();
    }

    std::fs::read_dir(root)
        .expect("read staging dir")
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let file_type = entry.file_type().ok()?;
            if !file_type.is_dir() {
                return None;
            }
            let wal_path = entry.path().join(STAGING_WAL_FILENAME);
            wal_path.exists().then_some(wal_path)
        })
        .collect()
}

/// Assert that `_staging/` is empty (no files).
fn assert_staging_empty(staging: &std::path::Path) {
    if !staging.exists() {
        return; // non-existent is fine — means nothing was left behind
    }
    let entries: Vec<_> = std::fs::read_dir(staging)
        .expect("read staging dir")
        .collect();
    assert!(
        entries.is_empty(),
        "Expected _staging/ to be empty but found {} entries",
        entries.len()
    );
}

/// Assert that the table has nothing staged: on a local table, that `_staging/`
/// is empty. A table in an object store stages nothing: a write puts its files
/// at their final keys and deletes them if it does not commit. So there, once
/// the data-file retention of retired files has ended, every data file the
/// store holds under the table must be one a snapshot of the table names.
async fn assert_no_staged_files(fixture: &common::TestFixture, table: &CayenneTableProvider) {
    if fixture.data_store.config.is_none() {
        assert_staging_empty(&staging_dir(table));
        return;
    }
    table
        .drain_in_flight_maintenance()
        .await
        .expect("drain post-write maintenance");
    common::reclaim_delayed_deletes(fixture, table).await;
    let data_path = table.metadata().path.clone();
    // Listed before the catalog is read, so a file a commit adds in between is
    // missing from the listing rather than reported as unnamed.
    let stored = fixture
        .data_store
        .list_files(&data_path)
        .await
        .expect("list the table's data path");
    let metadata = fixture
        .catalog
        .get_table(&table.metadata().table_name)
        .await
        .expect("read the table from the catalog");
    let mut snapshot_ids: std::collections::BTreeSet<String> = fixture
        .catalog
        .get_all_snapshot_sequences(&metadata.table_id)
        .await
        .expect("read the table's snapshots")
        .into_keys()
        .collect();
    snapshot_ids.insert(metadata.current_snapshot_id.clone());
    let snapshot_ids: Vec<String> = snapshot_ids.into_iter().collect();
    let named: std::collections::BTreeSet<String> = fixture
        .data_store
        .snapshot_data_files(
            fixture.catalog.as_ref(),
            &metadata.table_id,
            &data_path,
            &snapshot_ids,
        )
        .await
        .expect("list the files the table's snapshots name")
        .into_iter()
        .map(|file| file.relative)
        .collect();
    let table_dir = format!("{}/", metadata.table_id);
    let unnamed: Vec<String> = stored
        .into_iter()
        .filter(|file| {
            file.is_staged()
                || (file.is_data_file()
                    && file.relative.starts_with(&table_dir)
                    && !named.contains(&file.relative))
        })
        .map(|file| file.relative)
        .collect();
    assert!(
        unnamed.is_empty(),
        "Expected every stored data file to be named by a snapshot, but found {unnamed:?}"
    );
}

/// The staging WALs the table's data store holds.
async fn stored_staging_wals(
    fixture: &common::TestFixture,
    table: &CayenneTableProvider,
) -> Vec<String> {
    if fixture.data_store.config.is_none() {
        return staging_wal_paths(table)
            .into_iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect();
    }
    fixture
        .data_store
        .list_files(&table.metadata().path)
        .await
        .expect("list the table's data path")
        .into_iter()
        .filter(|file| file.is_staged() && file.name() == STAGING_WAL_FILENAME)
        .map(|file| file.relative)
        .collect()
}

/// Query total row count from a registered table.
async fn row_count(ctx: &SessionContext, table_name: &str) -> usize {
    let df = ctx
        .sql(&format!("SELECT * FROM {table_name}"))
        .await
        .expect("query");
    let results = df.collect().await.expect("collect");
    results.iter().map(RecordBatch::num_rows).sum()
}

/// Query all (id, name) pairs ordered by id.
async fn query_all(ctx: &SessionContext, table_name: &str) -> Vec<(i64, String)> {
    let df = ctx
        .sql(&format!("SELECT id, name FROM {table_name} ORDER BY id"))
        .await
        .expect("query");
    let batches = df.collect().await.expect("collect");
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column");
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name column");
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), names.value(i).to_string()));
        }
    }
    rows
}

/// Create a table and register it with a `SessionContext`.
async fn setup_table(
    fixture: &common::TestFixture,
    table_name: &str,
) -> (Arc<CayenneTableProvider>, SessionContext) {
    setup_table_with_vortex_config(
        fixture,
        table_name,
        cayenne::metadata::VortexConfig::default(),
    )
    .await
}

async fn setup_table_with_compaction(
    fixture: &common::TestFixture,
    table_name: &str,
) -> (Arc<CayenneTableProvider>, SessionContext) {
    let vortex_config = cayenne::metadata::VortexConfig {
        compaction_trigger_files: 2,
        compaction_max_levels: 1,
        compaction_max_files_per_pick: 2,
        compaction_background_interval_ms: 0,
        ..Default::default()
    };
    setup_table_with_vortex_config(fixture, table_name, vortex_config).await
}

async fn setup_table_with_aggressive_compaction(
    fixture: &common::TestFixture,
    table_name: &str,
) -> (Arc<CayenneTableProvider>, SessionContext) {
    let vortex_config = cayenne::metadata::VortexConfig {
        target_vortex_file_size_mb: 1,
        compaction_trigger_files: 4,
        compaction_max_levels: 1,
        compaction_max_files_per_pick: 4,
        compaction_background_interval_ms: 0,
        inline_max_rows: 0,
        ..Default::default()
    };
    setup_table_with_vortex_config(fixture, table_name, vortex_config).await
}

async fn setup_table_with_vortex_config(
    fixture: &common::TestFixture,
    table_name: &str,
    vortex_config: cayenne::metadata::VortexConfig,
) -> (Arc<CayenneTableProvider>, SessionContext) {
    let table_options = CreateTableOptions {
        table_name: table_name.to_string(),
        schema: test_schema(),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config,
    };

    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table = fixture
        .data_store
        .create(catalog, ctx.runtime_env(), table_options)
        .await
        .expect("create table");
    let table = Arc::new(table);

    ctx.register_table(table_name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");

    (table, ctx)
}

/// Like [`setup_table_with_vortex_config`] but injects a `CayenneContext` built
/// from the config, mirroring how the accelerator factory constructs a provider
/// (`with_context`). Required for `#[serde(skip)]` runtime-only config fields
/// (e.g. `integrity_checksums`, `force_view_read_schema`) to reach the provider:
/// the bare `create_table` path rebuilds the context from the metastore-reloaded
/// config, which drops those non-persisted fields.
async fn setup_table_with_context(
    fixture: &common::TestFixture,
    table_name: &str,
    vortex_config: cayenne::metadata::VortexConfig,
) -> (Arc<CayenneTableProvider>, SessionContext) {
    let table_options = CreateTableOptions {
        table_name: table_name.to_string(),
        schema: test_schema(),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config: vortex_config.clone(),
    };
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let context = cayenne::CayenneContext::new(&vortex_config, ctx.runtime_env(), table_name);
    let table = fixture
        .data_store
        .create_with(catalog, ctx.runtime_env(), table_options, |builder| {
            builder.with_context(context)
        })
        .await
        .expect("create table with injected context");
    let table = Arc::new(table);
    ctx.register_table(table_name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    (table, ctx)
}

async fn begin_staged_append_with_batch(
    table: &CayenneTableProvider,
    batch: RecordBatch,
) -> Result<CayenneStagedAppend, Box<dyn std::error::Error>> {
    let stream = batch_stream(batch);
    Ok(table.begin_staged_append(stream, 1).await?)
}

fn batch_stream(batch: RecordBatch) -> SendableRecordBatchStream {
    let schema = batch.schema();
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter(vec![Ok::<_, DataFusionError>(batch)]),
    ))
}

/// Drive `CayenneTableProvider::begin_staged_append` with a fixed-shape batch
/// of `(id, name)` rows, returning the `CayenneStagedAppend` handle so the
/// caller can walk the three-phase lifecycle directly.
async fn begin_staged_append_with_rows(
    table: &CayenneTableProvider,
    rows: &[(i64, &str)],
) -> Result<CayenneStagedAppend, Box<dyn std::error::Error>> {
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let names: Vec<&str> = rows.iter().map(|(_, name)| *name).collect();
    let batch = make_batch(&ids, &names);
    let stream = batch_stream(batch);
    Ok(table.begin_staged_append(stream, 1).await?)
}
