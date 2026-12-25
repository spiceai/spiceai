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

//! Integration tests for file-based retention deletion.
//!
//! When a Cayenne table uses **position-based deletion** (no primary key) with
//! **time-based retention**, the scheduled retention pass's `delete_from`
//! prefers whole-file deletion over per-row deletion vectors. A statement with
//! the same filter deletes rows.
//!
//! These tests verify that:
//! 1. Files whose `max(retention_col) < threshold` are physically deleted.
//! 2. Files with live data are preserved.
//! 3. Queries after deletion return correct results.
//! 4. The listing table is refreshed and subsequent scans see the updated state.

#![allow(clippy::expect_used)]

use crate::common;

use arrow::array::{Int64Array, RecordBatch, TimestampMicrosecondArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use cayenne::metadata::CreateTableOptions;
use cayenne::provider::InlineDeletionVectors;
use cayenne::{CayenneTableProvider, MetadataCatalog, TimeRetentionFilterBuilder};
use common::TestFixture;
use datafusion::datasource::TableProvider;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::*;
use datafusion_common::ScalarValue;
use datafusion_execution::cache::{TableScopedPath, cache_manager::CachedFileList};
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use object_store::ObjectMeta;
use std::sync::Arc;

type TestResult = Result<(), Box<dyn std::error::Error>>;

test_with_backends!(test_file_based_retention_deletes_expired_files_impl);
test_with_backends!(test_file_based_retention_no_eligible_files_impl);
test_with_backends!(test_file_based_retention_deletes_all_files_impl);
test_with_backends!(test_file_based_retention_mixed_file_not_deleted_impl);
test_on_data_store!(test_statement_with_the_retention_comparison_deletes_rows_impl);
test_on_data_store!(test_statement_delete_counts_the_rows_a_scan_shows_impl);
test_on_data_store!(test_keyed_statement_delete_counts_the_rows_a_scan_shows_impl);
test_on_data_store!(test_statement_delete_counts_the_inline_rows_a_scan_shows_impl);
test_on_data_store!(test_statement_delete_in_a_commit_scope_counts_the_rows_a_scan_shows_impl);
test_on_data_store!(test_statement_delete_of_a_key_written_twice_counts_the_row_a_scan_shows_impl);
test_on_data_store!(test_statement_delete_counts_a_row_written_before_the_time_column_impl);
test_on_data_store!(test_keyed_statement_delete_counts_a_row_written_before_the_time_column_impl);

// PK-based file retention tests
test_with_backends!(test_pk_file_based_retention_main_table_only_impl);
test_with_backends!(test_orphaned_key_dv_cleaned_after_retention_impl);
test_with_backends!(test_needed_key_dv_retained_after_retention_impl);
test_with_backends!(test_all_snapshots_emptied_cleans_all_orphaned_dvs_impl);
test_with_backends!(test_orphaned_dv_cleanup_below_threshold_retained_impl);
test_with_backends!(test_loader_self_heals_orphaned_missing_dv_impl);
test_on_data_store!(test_loader_errors_on_missing_needed_dv_impl);

// List-files cache maintenance tests. They stay on SQLite: a table in the
// object-native location scans the files its commits name and never lists them,
// so it has no list-files cache entry to maintain.
test_with_backends!(test_cache_delta_applied_after_append_impl);
test_with_backends!(test_file_based_retention_targeted_cache_invalidation_impl);

/// Test: File-based retention physically deletes files that are fully expired.
///
/// Setup (5-second retention, position-based / no PK):
///   - file 1: `event_time` = now           → fresh (kept)
///   - file 2: `event_time` = now - 2s      → within retention (kept)
///   - file 3: `event_time` = now - 10s     → expired (deleted)
///
/// Steps:
/// 1. Insert 3 batches (separate Vortex files).
/// 2. Verify 3 `.vortex` files exist on disk.
/// 3. Call `delete_from` with `event_time < cutoff` (cutoff = now - 5s).
/// 4. Verify only 2 `.vortex` files remain.
/// 5. Verify count(*) = 2 and ids = [1, 2].
async fn test_file_based_retention_deletes_expired_files_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 5;
    let table_name = "file_ret_delete";
    let ctx = SessionContext::new();
    let table =
        create_retention_table(&fixture, table_name, retention_seconds, ctx.runtime_env()).await?;

    // Insert each row as a separate batch → separate Vortex file.
    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us).await?; // fresh
    insert_row(&table, 2, now_us - 2_000_000).await?; // 2s ago — within retention (3s margin)
    insert_row(&table, 3, now_us - 10_000_000).await?; // 10s ago — expired

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        3,
        "Expected 3 Vortex files after 3 inserts"
    );

    // Execute file-based delete — should remove only the expired file
    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 1, "Should delete 1 row (the expired file)");

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        2,
        "Expected 2 Vortex files after deletion"
    );

    // Verify count(*) and individual rows
    assert_table_contents(
        &ctx,
        &table,
        table_name,
        &[1, 2],
        "After deleting expired file",
    )
    .await?;

    Ok(())
}

/// Test: a `DELETE` statement whose filter is the comparison retention uses
/// deletes every row it matches and no other.
///
/// Setup (one-hour retention, position-based / no PK; every row is inside the
/// period, so reads hide none):
///   - file 1: id 1 at now - 20s, id 2 at now
///   - file 2: id 3 at now - 20s
///
/// The statement `event_time < now - 10s` matches ids 1 and 3. Id 1 shares its
/// file with a row the filter does not match, so removing whole files cannot
/// delete it.
async fn test_statement_with_the_retention_comparison_deletes_rows_impl(
    fixture: TestFixture,
) -> TestResult {
    let table_name = "statement_ret_comparison";
    let ctx = SessionContext::new();
    let table = create_retention_table(&fixture, table_name, 3600, ctx.runtime_env()).await?;

    let now_us = chrono::Utc::now().timestamp_micros();
    insert_rows(&table, &[(1, now_us - 20_000_000), (2, now_us)]).await?;
    insert_rows(&table, &[(3, now_us - 20_000_000)]).await?;
    assert_table_contents(&ctx, &table, table_name, &[1, 2, 3], "Before the statement").await?;

    let filter = col("event_time").lt(lit(ScalarValue::TimestampMicrosecond(
        Some(now_us - 10_000_000),
        Some("UTC".into()),
    )));
    let deleted = execute_statement_delete(&table, filter).await?;
    assert_eq!(deleted, 2, "The statement matches ids 1 and 3");
    assert_table_contents(&ctx, &table, table_name, &[2], "After the statement").await?;

    Ok(())
}

/// Test: a `DELETE` statement reports the rows it removed that a scan shows. It
/// removes the rows its predicate matches that the retention period hides too,
/// and a delete that is not a statement reports every row it removed.
///
/// Setup (1-hour retention, no primary key; "old" is two hours ago, which every
/// scan hides):
///   - file 1: id 1 old, id 2 now
///   - file 2: id 3 old, id 4 old
///   - file 3: id 5 old, id 6 now
///
/// What is stored is read through the table opened with no retention period.
async fn test_statement_delete_counts_the_rows_a_scan_shows_impl(
    fixture: TestFixture,
) -> TestResult {
    let table_name = "statement_count_position";
    let ctx = SessionContext::new();
    let table = create_retention_table(&fixture, table_name, 3600, ctx.runtime_env()).await?;

    let now_us = chrono::Utc::now().timestamp_micros();
    let old_us = now_us - 7_200_000_000;
    insert_rows(&table, &[(1, old_us), (2, now_us)]).await?;
    insert_rows(&table, &[(3, old_us), (4, old_us)]).await?;
    insert_rows(&table, &[(5, old_us), (6, now_us)]).await?;
    assert_table_contents(
        &ctx,
        &table,
        table_name,
        &[2, 6],
        "A scan shows the live rows",
    )
    .await?;
    assert_stored(&fixture, &ctx, table_name, "before", &[1, 2, 3, 4, 5, 6]).await?;

    // A row no scan shows, by another column: the statement affects no row, and
    // the row is removed.
    assert_eq!(
        execute_statement_delete(&table, col("id").eq(lit(3_i64))).await?,
        0
    );
    assert_stored(&fixture, &ctx, table_name, "hidden_by_id", &[1, 2, 4, 5, 6]).await?;

    // A delete that is not a statement reports the hidden row it removes.
    assert_eq!(
        execute_unmarked_delete(&table, col("id").eq(lit(4_i64))).await?,
        1
    );
    assert_stored(&fixture, &ctx, table_name, "unmarked", &[1, 2, 5, 6]).await?;

    // One hidden row and one a scan shows, in one file.
    assert_eq!(
        execute_statement_delete(&table, col("id").lt_eq(lit(2_i64))).await?,
        1,
        "A scan shows id 2 and not id 1"
    );
    assert_table_contents(&ctx, &table, table_name, &[6], "After the statement").await?;
    // Row 5 is hidden and no delete matched it: it is still stored.
    assert_stored(&fixture, &ctx, table_name, "mixed", &[5, 6]).await?;

    // The comparison a retention check deletes by, matching both rows left.
    let filter = col("event_time").lt(lit(ScalarValue::TimestampMicrosecond(
        Some(now_us + 3_600_000_000),
        Some("UTC".into()),
    )));
    assert_eq!(execute_statement_delete(&table, filter).await?, 1);
    assert_table_contents(&ctx, &table, table_name, &[], "After the last statement").await?;
    assert_stored(&fixture, &ctx, table_name, "last", &[]).await?;

    Ok(())
}

/// Test: on a table that deletes by key and upserts, a `DELETE` statement by a
/// list of keys, by one key and with no predicate reports the rows it removed
/// that a scan shows, and removes the hidden rows it matches.
///
/// Setup (1-hour retention, `id` primary key, upsert; "old" is two hours ago):
///   - file 1: id 1 old, id 2 now
///   - file 2: id 3 old, id 4 now
async fn test_keyed_statement_delete_counts_the_rows_a_scan_shows_impl(
    fixture: TestFixture,
) -> TestResult {
    let table_name = "statement_count_keyed";
    let ctx = SessionContext::new();
    let table =
        create_pk_retention_table(&fixture, table_name, 3600, true, ctx.runtime_env()).await?;

    let now_us = chrono::Utc::now().timestamp_micros();
    let old_us = now_us - 7_200_000_000;
    insert_rows(&table, &[(1, old_us), (2, now_us)]).await?;
    insert_rows(&table, &[(3, old_us), (4, now_us)]).await?;
    assert_table_contents(
        &ctx,
        &table,
        table_name,
        &[2, 4],
        "A scan shows the live rows",
    )
    .await?;
    assert_stored(&fixture, &ctx, table_name, "before", &[1, 2, 3, 4]).await?;

    // A key list that names a hidden row and a row a scan shows.
    let keys = col("id").in_list(vec![lit(1_i64), lit(2_i64)], false);
    assert_eq!(execute_statement_delete(&table, keys).await?, 1);
    assert_table_contents(&ctx, &table, table_name, &[4], "After the key list").await?;
    assert_stored(&fixture, &ctx, table_name, "key_list", &[3, 4]).await?;

    // The key of a hidden row.
    assert_eq!(
        execute_statement_delete(&table, col("id").eq(lit(3_i64))).await?,
        0
    );
    assert_stored(&fixture, &ctx, table_name, "hidden_key", &[4]).await?;

    // A change stream's delete is no statement. It removes the hidden row and
    // the row a scan shows, and reports what it reports on a table whose
    // period hides neither.
    let twin_name = "statement_count_keyed_twin";
    let twin = create_pk_retention_table(&fixture, twin_name, 315_360_000, true, ctx.runtime_env())
        .await?;
    insert_rows(&twin, &[(4, now_us)]).await?;
    insert_rows(&twin, &[(7, old_us), (8, now_us)]).await?;
    insert_rows(&table, &[(7, old_us), (8, now_us)]).await?;
    assert_table_contents(&ctx, &table, table_name, &[4, 8], "Before the change").await?;
    assert_table_contents(
        &ctx,
        &twin,
        twin_name,
        &[4, 7, 8],
        "The twin shows every row",
    )
    .await?;
    let change = [col("id").in_list(vec![lit(7_i64), lit(8_i64)], false)];
    let counted = table.delete_from_cdc_fast(&change).await?;
    assert!(
        counted.is_some(),
        "The change stream's delete handles a keyed table"
    );
    assert_eq!(counted, twin.delete_from_cdc_fast(&change).await?);
    assert_stored(&fixture, &ctx, table_name, "change", &[4]).await?;
    assert_stored(&fixture, &ctx, twin_name, "change", &[4]).await?;

    // Every row: one hidden, two a scan shows.
    insert_rows(&table, &[(5, old_us), (6, now_us)]).await?;
    assert_stored(&fixture, &ctx, table_name, "refilled", &[4, 5, 6]).await?;
    assert_eq!(execute_statement_delete(&table, lit(true)).await?, 2);
    assert_table_contents(&ctx, &table, table_name, &[], "After deleting every row").await?;
    assert_stored(&fixture, &ctx, table_name, "every_row", &[]).await?;

    Ok(())
}

/// Test: the same count for rows held inline in the log and not in a data file.
///
/// Setup (1-hour retention, no primary key, rows kept inline; "old" is two hours
/// ago): id 1 old, id 2 now, id 3 old.
async fn test_statement_delete_counts_the_inline_rows_a_scan_shows_impl(
    fixture: TestFixture,
) -> TestResult {
    let table_name = "statement_count_inline";
    let ctx = SessionContext::new();
    let table = create_retention_table_with(
        &fixture,
        table_name,
        3600,
        ctx.runtime_env(),
        cayenne::metadata::VortexConfig::default(),
    )
    .await?;

    let now_us = chrono::Utc::now().timestamp_micros();
    let old_us = now_us - 7_200_000_000;
    insert_rows(&table, &[(1, old_us), (2, now_us), (3, old_us)]).await?;
    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        0,
        "The rows are inline, in no data file"
    );
    assert_table_contents(&ctx, &table, table_name, &[2], "A scan shows the live row").await?;

    assert_eq!(
        execute_statement_delete(&table, col("id").lt_eq(lit(2_i64))).await?,
        1,
        "A scan shows id 2 and not id 1"
    );
    assert_table_contents(&ctx, &table, table_name, &[], "After the statement").await?;
    assert_stored(&fixture, &ctx, table_name, "inline", &[3]).await?;

    Ok(())
}

/// Test: a statement whose caller commits its changes later.
///
/// The statement is one delete, so it counts the rows a scan shows and
/// removes every row it matches wherever its changes are committed: by the
/// caller in one record of its own, or by the caller at its next commit.
///
/// Setup (1-hour retention, no primary key; "old" is two hours ago):
///   - file 1: id 1 old, id 2 now
///   - file 2: id 3 old, id 4 old
///   - then, for the second statement, file 3: id 5 old, id 6 now,
///     and file 4: id 7 old, id 8 old
async fn test_statement_delete_in_a_commit_scope_counts_the_rows_a_scan_shows_impl(
    fixture: TestFixture,
) -> TestResult {
    let table_name = "statement_count_scope";
    let ctx = SessionContext::new();
    let table = create_retention_table(&fixture, table_name, 3600, ctx.runtime_env()).await?;

    let now_us = chrono::Utc::now().timestamp_micros();
    let old_us = now_us - 7_200_000_000;
    insert_rows(&table, &[(1, old_us), (2, now_us)]).await?;
    insert_rows(&table, &[(3, old_us), (4, old_us)]).await?;

    let (count, after_commit) = cayenne::catalog::with_same_record_commits(
        execute_statement_delete(&table, col("id").lt_eq(lit(3_i64))),
    )
    .await;
    assert_eq!(count?, 1, "A scan shows id 2, and not id 1 or id 3");
    after_commit
        .commit_pending_for(table.catalog().as_ref(), table.table_id())
        .await?;
    after_commit.run().await;
    assert_table_contents(
        &ctx,
        &table,
        table_name,
        &[],
        "After the statement in one record",
    )
    .await?;
    assert_stored(&fixture, &ctx, table_name, "same_record", &[4]).await?;

    insert_rows(&table, &[(5, old_us), (6, now_us)]).await?;
    insert_rows(&table, &[(7, old_us), (8, old_us)]).await?;
    let count = cayenne::catalog::with_deferred_commits(execute_statement_delete(
        &table,
        col("id").between(lit(5_i64), lit(7_i64)),
    ))
    .await?;
    table.catalog().commit_pending().await?;
    assert_eq!(count, 1, "A scan shows id 6, and not id 5 or id 7");
    assert_table_contents(&ctx, &table, table_name, &[], "After the statement").await?;
    assert_stored(&fixture, &ctx, table_name, "deferred", &[4, 8]).await?;

    Ok(())
}

/// Test: a statement on a table that was given two rows for one key.
///
/// A table with a primary key holds one row for a key: the first one written
/// when it keeps the row it holds, the last one when a write replaces it. That
/// row is the one a scan may show, so it is the one a statement counts, whether
/// the rows are in data files or inline and whether both came in one write or
/// in two. A statement that matches only the row the table no longer holds
/// removes nothing.
///
/// Setup (1-hour retention; "old" is two hours ago): key 1 written old and now,
/// in either order, and key 2 now. Each case runs one of two statements on a
/// table of its own: `id = 1 AND event_time < an hour ago`, and `id = 1`.
async fn test_statement_delete_of_a_key_written_twice_counts_the_row_a_scan_shows_impl(
    fixture: TestFixture,
) -> TestResult {
    let ctx = SessionContext::new();
    let now_us = chrono::Utc::now().timestamp_micros();
    let old_us = now_us - 7_200_000_000;
    let batch_of = |rows: &[(i64, i64)]| {
        let (ids, timestamps): (Vec<_>, Vec<_>) = rows.iter().copied().unzip();
        RecordBatch::try_new(
            retention_schema(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(TimestampMicrosecondArray::from(timestamps).with_timezone("UTC")),
            ],
        )
    };
    let mut case = 0;
    for upsert in [false, true] {
        for inline in [false, true] {
            for one_write in [false, true] {
                for old_first in [true, false] {
                    for only_old in [true, false] {
                        case += 1;
                        let name = format!("key_twice_{case}");
                        let what = format!(
                            "upsert={upsert} inline={inline} one_write={one_write} old_first={old_first} only_old={only_old}"
                        );
                        let schema = retention_schema();
                        let table_options = CreateTableOptions {
                            table_name: name.clone(),
                            schema: Arc::clone(&schema),
                            primary_key: vec!["id".to_string()],
                            on_conflict: upsert.then(|| {
                                OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))
                            }),
                            base_path: fixture.data_store.base_path(&name),
                            partition_column: None,
                            vortex_config: if inline {
                                cayenne::metadata::VortexConfig::default()
                            } else {
                                cayenne::metadata::VortexConfig {
                                    inline_max_rows: 0,
                                    ..cayenne::metadata::VortexConfig::default()
                                }
                            },
                        };
                        let retention_builder =
                            TimeRetentionFilterBuilder::try_new("event_time", 3600, &schema)
                                .expect("to create retention builder");
                        let table = Arc::new(
                            fixture
                                .data_store
                                .create_with(
                                    Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                                    ctx.runtime_env(),
                                    table_options,
                                    |builder| {
                                        builder
                                            .with_time_retention_filter_builder(retention_builder)
                                    },
                                )
                                .await?,
                        );
                        let (first, second) = if old_first {
                            (old_us, now_us)
                        } else {
                            (now_us, old_us)
                        };
                        if one_write {
                            common::insert_batch(
                                &table,
                                batch_of(&[(1, first), (1, second), (2, now_us)])?,
                            )
                            .await?;
                        } else {
                            common::insert_batch(&table, batch_of(&[(1, first), (2, now_us)])?)
                                .await?;
                            common::insert_batch(&table, batch_of(&[(1, second)])?).await?;
                        }
                        assert_eq!(
                            count_vortex_files(&fixture, &table).await == 0,
                            inline,
                            "{what}: where the rows are kept"
                        );

                        // The row the table holds for key 1.
                        let held = if upsert { second } else { first };
                        let shown: &[i64] = if held == now_us { &[1, 2] } else { &[2] };
                        assert_table_contents(&ctx, &table, &name, shown, &what).await?;
                        assert_stored(&fixture, &ctx, &name, "before", &[1, 2]).await?;

                        let key = col("id").eq(lit(1_i64));
                        let filter = if only_old {
                            key.and(col("event_time").lt(lit(ScalarValue::TimestampMicrosecond(
                                Some(now_us - 3_600_000_000),
                                Some("UTC".into()),
                            ))))
                        } else {
                            key
                        };
                        // The statement matches the held row unless it asks
                        // for an old row and the held one is not.
                        let removed = !only_old || held == old_us;
                        let counted = u64::from(removed && held == now_us);
                        assert_eq!(
                            execute_statement_delete(&table, filter).await?,
                            counted,
                            "{what}: the count"
                        );
                        let (shown_after, stored_after): (&[i64], &[i64]) = if removed {
                            (&[2], &[2])
                        } else {
                            (shown, &[1, 2])
                        };
                        assert_table_contents(
                            &ctx,
                            &table,
                            &format!("{name}_after"),
                            shown_after,
                            &what,
                        )
                        .await?;
                        assert_stored(&fixture, &ctx, &name, "after", stored_after).await?;
                    }
                }
            }
        }
    }
    Ok(())
}

/// Test: a statement on a table without a primary key whose time column was
/// added after rows were written
/// ([`statement_delete_counts_a_row_written_before_the_time_column`]).
async fn test_statement_delete_counts_a_row_written_before_the_time_column_impl(
    fixture: TestFixture,
) -> TestResult {
    statement_delete_counts_a_row_written_before_the_time_column(fixture, false).await
}

/// Test: a statement on a table with a primary key whose time column was added
/// after rows were written
/// ([`statement_delete_counts_a_row_written_before_the_time_column`]).
async fn test_keyed_statement_delete_counts_a_row_written_before_the_time_column_impl(
    fixture: TestFixture,
) -> TestResult {
    statement_delete_counts_a_row_written_before_the_time_column(fixture, true).await
}

/// A row written before the time column existed has no time, so a scan shows
/// it and a statement counts it.
///
/// Setup (1-hour retention on `event_time`, a column added after the first
/// file; "old" is two hours ago):
///   - file 1, written with `id` alone: ids 1, 2 and 3
///   - file 2: id 4 old, id 5 now
async fn statement_delete_counts_a_row_written_before_the_time_column(
    fixture: TestFixture,
    keyed: bool,
) -> TestResult {
    let ctx = SessionContext::new();
    let now_us = chrono::Utc::now().timestamp_micros();
    let old_us = now_us - 7_200_000_000;
    let narrow = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let wide = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]));
    {
        let name = format!("statement_added_time_{keyed}");
        let what = format!("keyed={keyed}");
        let primary_key = if keyed {
            vec!["id".to_string()]
        } else {
            vec![]
        };
        let table_options = CreateTableOptions {
            table_name: name.clone(),
            schema: Arc::clone(&narrow),
            primary_key: primary_key.clone(),
            on_conflict: keyed
                .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
            base_path: fixture.data_store.base_path(&name),
            partition_column: None,
            vortex_config: cayenne::metadata::VortexConfig {
                inline_max_rows: 0,
                ..cayenne::metadata::VortexConfig::default()
            },
        };
        let catalog: Arc<dyn MetadataCatalog> =
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
        let narrow_table = fixture
            .data_store
            .create_with(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                table_options,
                |builder| builder,
            )
            .await?;
        common::insert_batch(
            &narrow_table,
            RecordBatch::try_new(
                Arc::clone(&narrow),
                vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
            )?,
        )
        .await?;
        let plan = match arrow_tools::schema_evolution::classify(
            &narrow,
            &wide,
            &arrow_tools::schema_evolution::EvolutionContext {
                constraint_columns: &primary_key,
            },
        ) {
            arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) => plan,
            other => panic!("expected a widening classification, got {other:?}"),
        };
        narrow_table.evolve_schema_live(&plan).await?;
        drop(narrow_table);

        let retention_builder = TimeRetentionFilterBuilder::try_new("event_time", 3600, &wide)
            .expect("to create retention builder");
        let table = Arc::new(
            fixture
                .data_store
                .open_with(catalog, ctx.runtime_env(), &name, |builder| {
                    builder.with_time_retention_filter_builder(retention_builder)
                })
                .await?,
        );
        common::insert_batch(
            &table,
            RecordBatch::try_new(
                Arc::clone(&wide),
                vec![
                    Arc::new(Int64Array::from(vec![4, 5])),
                    Arc::new(
                        TimestampMicrosecondArray::from(vec![old_us, now_us]).with_timezone("UTC"),
                    ),
                ],
            )?,
        )
        .await?;
        assert_table_contents(&ctx, &table, &name, &[1, 2, 3, 5], &what).await?;

        assert_eq!(
            execute_statement_delete(&table, col("id").lt_eq(lit(4_i64))).await?,
            3,
            "{what}: a scan shows ids 1, 2 and 3, and not id 4"
        );
        assert_table_contents(&ctx, &table, &format!("{name}_after"), &[5], &what).await?;
        assert_stored(&fixture, &ctx, &name, "after", &[5]).await?;
    }
    Ok(())
}

/// Test: No files are deleted when all data is within retention.
///
/// Setup (60-second retention, position-based / no PK):
///   - file 1: `event_time` = now           → fresh
///   - file 2: `event_time` = now - 5s      → within retention
///
/// Verify: `delete_from` returns 0 deleted rows, files are untouched,
/// and count(*) = 2 with ids [1, 2].
async fn test_file_based_retention_no_eligible_files_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 60;
    let table_name = "file_ret_no_delete";
    let ctx = SessionContext::new();
    let table =
        create_retention_table(&fixture, table_name, retention_seconds, ctx.runtime_env()).await?;

    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us).await?;
    insert_row(&table, 2, now_us - 5_000_000).await?;

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        2,
        "Expected 2 Vortex files"
    );

    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 0, "No files should be deleted");

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        2,
        "All Vortex files should still exist"
    );

    assert_table_contents(
        &ctx,
        &table,
        table_name,
        &[1, 2],
        "No rows should be removed",
    )
    .await?;

    Ok(())
}

/// Test: All files are deleted when everything is expired.
///
/// Setup (1-second retention, position-based / no PK):
///   - file 1: `event_time` = now - 10s    → expired
///   - file 2: `event_time` = now - 20s    → expired
///
/// After deletion:
/// - 0 Vortex files remain.
/// - count(*) = 0 and no ids returned.
async fn test_file_based_retention_deletes_all_files_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 1;
    let table_name = "file_ret_all_delete";
    let ctx = SessionContext::new();
    let table =
        create_retention_table(&fixture, table_name, retention_seconds, ctx.runtime_env()).await?;

    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us - 10_000_000).await?; // 10s ago — expired
    insert_row(&table, 2, now_us - 20_000_000).await?; // 20s ago — expired

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        2,
        "Expected 2 Vortex files"
    );

    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 2, "Should delete 2 rows (both files)");

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        0,
        "All Vortex files should be deleted"
    );

    assert_table_contents(&ctx, &table, table_name, &[], "No rows should remain").await?;

    Ok(())
}

/// Test: A file containing both expired and non-expired rows is NOT deleted.
///
/// Setup (3-second retention, position-based / no PK):
///   - file 1: mixed rows — id=1 (now), id=2 (10s ago expired)  → kept (max = now)
///   - file 2: expired only — id=3 (10s ago)                    → deleted
///
/// After deletion:
/// - File 1 is preserved (1 live + 1 expired row remain in the same file).
/// - File 2 is deleted.
/// - At query time, the scan-time retention filter hides the expired row (id=2),
///   so only the fresh row (id=1) is visible.
async fn test_file_based_retention_mixed_file_not_deleted_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 3;
    let table_name = "file_ret_mixed";
    let ctx = SessionContext::new();
    let table =
        create_retention_table(&fixture, table_name, retention_seconds, ctx.runtime_env()).await?;

    let now_us = chrono::Utc::now().timestamp_micros();

    // File 1: mixed — one fresh row, one expired row in the same batch/file.
    insert_rows(
        &table,
        &[
            (1, now_us),              // fresh
            (2, now_us - 10_000_000), // 10s ago — expired
        ],
    )
    .await?;

    // File 2: fully expired.
    insert_row(&table, 3, now_us - 10_000_000).await?; // 10s ago

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        2,
        "Expected 2 Vortex files after 2 inserts"
    );

    // Execute file-based delete
    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 1, "Should delete 1 row (file 2 only)");

    // File 1 must still exist — it has max(event_time) = now, above the cutoff.
    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        1,
        "Mixed file must be preserved; only the fully-expired file is deleted"
    );

    // Scan-time retention filter hides the expired row (id=2) inside the mixed file,
    // so only the fresh row (id=1) is visible.
    assert_table_contents(
        &ctx,
        &table,
        table_name,
        &[1],
        "Only fresh row visible after deletion",
    )
    .await?;

    Ok(())
}

/// The append publish path makes newly committed files visible to the next scan
/// via a **targeted, incremental** update of the list-files cache: it
/// delta-applies the new file's metadata onto the cached snapshot-directory
/// listing rather than evicting it, and leaves unrelated cache entries untouched.
///
/// Steps:
/// 1. Create a table, insert a row, then query to populate the list-files cache.
/// 2. Capture the table's specific cache key and verify it lists exactly 1 file.
/// 3. Add a cache entry for a separate, unrelated table path.
/// 4. Insert another row → the append publish delta-applies the new file onto
///    the table's cached listing (incremental update, not eviction).
/// 5. Assert: the table's cache entry survives and now lists 2 files.
/// 6. Assert: the unrelated table's cache entry is still present (targeted).
/// 7. Query still returns correct data (the freshly added file is visible).
async fn test_cache_delta_applied_after_append_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 60;
    let table_name = "cache_inv_append";
    let ctx = SessionContext::new();
    let runtime_env = ctx.runtime_env();
    let table = create_retention_table(
        &fixture,
        table_name,
        retention_seconds,
        Arc::clone(&runtime_env),
    )
    .await?;

    // 1. Insert first row
    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us).await?;

    // 2. Query to populate the list-files cache (scan → list_with_cache → cache miss → populate)
    assert_table_contents(&ctx, &table, table_name, &[1], "After first insert").await?;

    // 3. Capture the table's specific cache key from the populated cache
    let cache = runtime_env
        .cache_manager
        .get_list_files_cache()
        .expect("list files cache should be enabled");
    let entries = cache.list_entries();
    assert_eq!(
        entries.len(),
        1,
        "Expected exactly one cache entry after first query"
    );
    let table_cache_key = entries
        .keys()
        .next()
        .expect("cache should have one entry")
        .clone();
    let cached_files_before = cache
        .get(&table_cache_key)
        .expect("table's cache entry should exist after query");
    assert_eq!(
        cached_files_before.len(),
        1,
        "Cache should list exactly the 1 file written by the first insert"
    );

    // 4. Add a cache entry for a separate, unrelated table path
    let other_table_key = TableScopedPath {
        table: None,
        path: object_store::path::Path::from("unrelated/table/path"),
    };
    cache.put(&other_table_key, dummy_cache_value());
    assert_eq!(
        cache.len(),
        2,
        "Expected exactly two cache entries after adding unrelated entry"
    );
    assert!(
        cache.contains_key(&other_table_key),
        "Unrelated table entry should be in cache"
    );

    // 5. Insert another row → the append publish delta-applies the new file's
    //    metadata onto the table's cached listing (incremental update).
    insert_row(&table, 2, now_us - 1_000_000).await?;

    // 6. The table's cache entry survives and now lists both files — the new file
    //    was delta-applied onto the existing listing, not evicted.
    let cached_files_after = cache
        .get(&table_cache_key)
        .expect("table's cache entry must survive an append (delta-applied, not evicted)");
    assert_eq!(
        cached_files_after.len(),
        2,
        "Append must delta-apply the new file onto the cached listing (2 files now visible)"
    );

    // 7. Unrelated entry is untouched (targeted update, not a blanket cache.clear())
    assert!(
        cache.contains_key(&other_table_key),
        "Unrelated table entry must survive the targeted cache update"
    );
    assert_eq!(
        cache.len(),
        2,
        "Both the table's (updated) entry and the unrelated entry must remain"
    );

    // 8. Query returns correct data — proves the delta-applied file is visible.
    assert_table_contents(&ctx, &table, table_name, &[1, 2], "After second insert").await?;

    Ok(())
}

/// File-based retention `delete_from` invalidates only snapshot URLs
/// where files were actually deleted, preserving unrelated cache entries.
///
/// Steps:
/// 1. Create a table with retention, insert 3 rows (1 fresh, 1 within retention, 1 expired).
/// 2. Query to populate the cache, capture the table's specific cache key.
/// 3. Add a cache entry for a separate, unrelated table path.
/// 4. Execute file-based retention delete (physically removes the expired file).
/// 5. Assert: the table's cache key is gone (targeted invalidation after delete).
/// 6. Assert: the unrelated table entry survives (not cleared by `cache.clear()`).
/// 7. Query returns correct 2 rows — proves fresh listing was used after invalidation.
/// 8. Verify the query repopulated the table's cache entry (both entries present).
/// 9. Execute a no-op delete (all remaining files within retention, 0 rows deleted).
/// 10. Assert: both cache entries survive — no invalidation when nothing is deleted.
async fn test_file_based_retention_targeted_cache_invalidation_impl(
    fixture: TestFixture,
) -> TestResult {
    let retention_seconds = 5;
    let table_name = "cache_inv_delete";
    let ctx = SessionContext::new();
    let runtime_env = ctx.runtime_env();
    let table = create_retention_table(
        &fixture,
        table_name,
        retention_seconds,
        Arc::clone(&runtime_env),
    )
    .await?;

    // Insert 3 rows as separate files
    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us).await?; // fresh
    insert_row(&table, 2, now_us - 2_000_000).await?; // 2s ago — within retention (3s margin)
    insert_row(&table, 3, now_us - 10_000_000).await?; // 10s ago — expired

    // Query to populate the list-files cache.
    // Retention filter applied at read time → returns only 2 non-expired rows.
    assert_table_contents(&ctx, &table, table_name, &[1, 2], "Before delete").await?;

    // Capture the table's specific cache key
    let cache = runtime_env
        .cache_manager
        .get_list_files_cache()
        .expect("list files cache should be enabled");
    let entries = cache.list_entries();
    assert_eq!(
        entries.len(),
        1,
        "Expected exactly one cache entry after query"
    );
    let table_cache_key = entries
        .keys()
        .next()
        .expect("cache should have one entry")
        .clone();
    assert!(
        cache.contains_key(&table_cache_key),
        "Table's cache entry should exist after query"
    );

    // Add a cache entry for a separate, unrelated table path
    let other_table_key = TableScopedPath {
        table: None,
        path: object_store::path::Path::from("other/table/snapshot"),
    };
    cache.put(&other_table_key, dummy_cache_value());
    assert!(
        cache.contains_key(&other_table_key),
        "Unrelated table entry must be in cache before delete"
    );
    assert_eq!(cache.len(), 2, "Expected 2 cache entries before delete");

    // Verify 3 vortex files on disk (including the expired one)
    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        3,
        "Expected 3 Vortex files before file-based delete"
    );

    // Execute file-based retention delete — physically removes the expired file
    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 1, "Should delete 1 expired row");

    // Verify the expired file was physically removed
    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        2,
        "Expected 2 Vortex files after deletion"
    );

    // Verify targeted invalidation:
    // a) The table's specific cache entry was invalidated by delete_from
    assert!(
        !cache.contains_key(&table_cache_key),
        "Table's cache entry must be invalidated after file-based delete"
    );

    // b) The unrelated table entry must still exist — not cleared by a blanket cache.clear()
    assert!(
        cache.contains_key(&other_table_key),
        "Unrelated table entry must survive targeted cache invalidation after file-based delete"
    );
    assert_eq!(
        cache.len(),
        1,
        "Only the unrelated entry should remain in cache"
    );

    // c) Query returns correct data — fresh listing was used (stale entry was evicted)
    assert_table_contents(
        &ctx,
        &table,
        table_name,
        &[1, 2],
        "After file-based retention delete with cache invalidation",
    )
    .await?;

    // d) The query in (c) repopulated the table's cache entry; verify both entries are back.
    assert!(
        cache.contains_key(&table_cache_key),
        "Table's cache entry should be repopulated after query"
    );

    assert_eq!(
        cache.len(),
        2,
        "Expected 2 cache entries after query repopulated the table's entry"
    );

    // e) No-op delete: all remaining files are within retention, so nothing is removed.
    //    Cache entries must survive because no files were actually deleted.
    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(
        deleted, 0,
        "No rows should be deleted — all files are within retention"
    );
    assert!(
        cache.contains_key(&table_cache_key),
        "Table's cache entry must survive a no-op delete"
    );
    assert!(
        cache.contains_key(&other_table_key),
        "Unrelated table entry must survive a no-op delete"
    );

    Ok(())
}

// =============================================================================
// PK-Based File Retention Tests
// =============================================================================

/// Test: File-based retention works for Int64 PK tables without upserts.
///
/// This is the simplest PK scenario — identical to position-based behavior
/// but using the `Int64Pk` deletion strategy. No protected snapshots exist
/// because no upserts have been performed.
///
/// Setup (5-second retention, Int64 PK, `on_conflict`: None):
///   - file 1: `event_time` = now           → fresh (kept)
///   - file 2: `event_time` = now - 2s      → within retention (kept)
///   - file 3: `event_time` = now - 10s     → expired (deleted)
///
/// After deletion: 2 files remain, count(*) = 2, ids = [1, 2].
async fn test_pk_file_based_retention_main_table_only_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 5;
    let table_name = "pk_file_ret_main";
    let ctx = SessionContext::new();
    let table = create_pk_retention_table(
        &fixture,
        table_name,
        retention_seconds,
        false,
        ctx.runtime_env(),
    )
    .await?;

    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us).await?; // fresh
    insert_row(&table, 2, now_us - 2_000_000).await?; // 2s ago — within retention (3s margin)
    insert_row(&table, 3, now_us - 10_000_000).await?; // 10s ago — expired

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        3,
        "Expected 3 Vortex files after 3 inserts"
    );

    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 1, "Should delete 1 row (the expired file)");

    assert_eq!(
        count_vortex_files(&fixture, &table).await,
        2,
        "Expected 2 Vortex files after deletion"
    );

    assert_table_contents(
        &ctx,
        &table,
        table_name,
        &[1, 2],
        "After deleting expired file",
    )
    .await?;

    Ok(())
}

// =============================================================================
// Helper Functions
// =============================================================================

/// Standard schema used by all tests: `(id: Int64, event_time: Timestamp(us, UTC))`.
fn retention_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]))
}

/// Create a position-based (no PK) table with time-based retention.
async fn create_retention_table(
    fixture: &TestFixture,
    table_name: &str,
    retention_seconds: u64,
    runtime_env: Arc<RuntimeEnv>,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    // Single-row inserts must materialize as physical Vortex files because
    // these tests assert on per-file retention semantics
    // (`count_vortex_files`, file-based delete cache, etc.). Disable
    // write-entry inlining so each `insert_batch` produces a real file.
    let vortex_config = cayenne::metadata::VortexConfig {
        inline_max_rows: 0,
        ..cayenne::metadata::VortexConfig::default()
    };
    create_retention_table_with(
        fixture,
        table_name,
        retention_seconds,
        runtime_env,
        vortex_config,
    )
    .await
}

/// [`create_retention_table`] with `vortex_config`.
async fn create_retention_table_with(
    fixture: &TestFixture,
    table_name: &str,
    retention_seconds: u64,
    runtime_env: Arc<RuntimeEnv>,
    vortex_config: cayenne::metadata::VortexConfig,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    let schema = retention_schema();

    let table_options = CreateTableOptions {
        table_name: table_name.to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec![], // No PK → position-based → file-based deletes preferred
        on_conflict: None,
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config,
    };

    let retention_builder =
        TimeRetentionFilterBuilder::try_new("event_time", retention_seconds, &schema)
            .expect("to create retention builder");

    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    Ok(Arc::new(
        fixture
            .data_store
            .create_with(catalog_arc, runtime_env, table_options, |builder| {
                builder.with_time_retention_filter_builder(retention_builder)
            })
            .await?,
    ))
}

/// Create an Int64 PK table with time-based retention.
///
/// When `with_upsert` is true, configures `on_conflict: Upsert` so that
/// subsequent inserts create protected snapshots.
async fn create_pk_retention_table(
    fixture: &TestFixture,
    table_name: &str,
    retention_seconds: u64,
    with_upsert: bool,
    runtime_env: Arc<RuntimeEnv>,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    create_pk_retention_table_with(
        fixture,
        table_name,
        retention_seconds,
        with_upsert,
        runtime_env,
        InlineDeletionVectors::default(),
    )
    .await
}

/// [`create_pk_retention_table`] whose deletion vectors are written as
/// `deletion_vectors` says.
async fn create_pk_retention_table_with(
    fixture: &TestFixture,
    table_name: &str,
    retention_seconds: u64,
    with_upsert: bool,
    runtime_env: Arc<RuntimeEnv>,
    deletion_vectors: InlineDeletionVectors,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    let schema = retention_schema();

    let on_conflict = if with_upsert {
        Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".to_string(),
        ])))
    } else {
        None
    };

    // Orphaned-DV cleanup is always on (fixed threshold
    // `ORPHANED_DV_CLEANUP_MIN_FILES`). Tests drive the (otherwise background)
    // sweep deterministically via `CayenneTableProvider::drain_orphan_dv_sweep`,
    // passing an explicit threshold so a small, deterministic orphan count fires
    // (or is throttled below) it.
    let vortex_config = cayenne::metadata::VortexConfig {
        inline_max_rows: 0,
        ..cayenne::metadata::VortexConfig::default()
    };

    let table_options = CreateTableOptions {
        table_name: table_name.to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec!["id".to_string()],
        on_conflict,
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config,
    };

    let retention_builder =
        TimeRetentionFilterBuilder::try_new("event_time", retention_seconds, &schema)
            .expect("to create retention builder");

    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    Ok(Arc::new(
        fixture
            .data_store
            .create_with(catalog_arc, runtime_env, table_options, |builder| {
                builder
                    .with_time_retention_filter_builder(retention_builder)
                    .with_inline_deletion_vectors(deletion_vectors)
            })
            .await?,
    ))
}

/// Reopen a table by constructing a fresh provider from the same catalog,
/// simulating a process restart (runs the loader path, including missing-DV
/// reconciliation).
async fn reopen_table(
    fixture: &TestFixture,
    table_name: &str,
    runtime_env: Arc<RuntimeEnv>,
) -> Result<Arc<CayenneTableProvider>, Box<dyn std::error::Error>> {
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    Ok(Arc::new(
        fixture
            .data_store
            .open(catalog, runtime_env, table_name)
            .await?,
    ))
}

/// Insert multiple rows as a single batch → single Vortex file.
async fn insert_rows(
    table: &CayenneTableProvider,
    rows: &[(i64, i64)],
) -> Result<(), Box<dyn std::error::Error>> {
    let (ids, timestamps): (Vec<_>, Vec<_>) = rows.iter().copied().unzip();
    let batch = RecordBatch::try_new(
        retention_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(TimestampMicrosecondArray::from(timestamps).with_timezone("UTC")),
        ],
    )?;
    let expected = u64::try_from(rows.len()).expect("len fits u64");
    let inserted = common::insert_batch(table, batch).await?;
    assert_eq!(inserted, expected, "Should insert {expected} rows");
    Ok(())
}

/// Insert a single row `(id, event_time)` as its own batch → own Vortex file.
async fn insert_row(
    table: &CayenneTableProvider,
    id: i64,
    event_time_us: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let batch = RecordBatch::try_new(
        retention_schema(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(TimestampMicrosecondArray::from(vec![event_time_us]).with_timezone("UTC")),
        ],
    )?;
    let inserted = common::insert_batch(table, batch).await?;
    assert_eq!(inserted, 1, "Should insert 1 row for id={id}");
    Ok(())
}

/// Build a delete filter: `event_time < now() - retention_seconds`.
///
/// This mirrors what the runtime's retention check task produces.
fn retention_delete_filter(retention_seconds: u64) -> Expr {
    let cutoff_us = chrono::Utc::now().timestamp_micros()
        - i64::try_from(retention_seconds).expect("retention seconds fits i64") * 1_000_000;
    col("event_time").lt(lit(ScalarValue::TimestampMicrosecond(
        Some(cutoff_us),
        Some("UTC".into()),
    )))
}

/// Execute `delete_from` on the table as the scheduled time-retention pass does
/// and return the reported deleted-row count.
async fn execute_delete(
    table: &CayenneTableProvider,
    filter: Expr,
) -> Result<u64, Box<dyn std::error::Error>> {
    let ctx = SessionContext::new_with_config(util::session_state::with_time_retention_delete(
        SessionConfig::new(),
    ));
    delete_in(&ctx, table, filter).await
}

/// Execute `delete_from` on the table as a `DELETE` statement does and return the
/// reported deleted-row count.
async fn execute_statement_delete(
    table: &CayenneTableProvider,
    filter: Expr,
) -> Result<u64, Box<dyn std::error::Error>> {
    let ctx = SessionContext::new_with_config(util::session_state::with_statement_delete(
        SessionConfig::new(),
    ));
    delete_in(&ctx, table, filter).await
}

/// Execute `delete_from` on the table as a caller that is neither a statement
/// nor the retention pass does (a change stream, a refresh) and return the
/// reported deleted-row count.
async fn execute_unmarked_delete(
    table: &CayenneTableProvider,
    filter: Expr,
) -> Result<u64, Box<dyn std::error::Error>> {
    delete_in(&SessionContext::new(), table, filter).await
}

/// Asserts the ids `table_name` stores, whatever its retention period hides:
/// the table is opened with no period, as `view`.
async fn assert_stored(
    fixture: &TestFixture,
    ctx: &SessionContext,
    table_name: &str,
    view: &str,
    expected_ids: &[i64],
) -> TestResult {
    let stored = reopen_table(fixture, table_name, ctx.runtime_env()).await?;
    assert_table_contents(
        ctx,
        &stored,
        &format!("{table_name}_{view}"),
        expected_ids,
        &format!("Stored rows ({view})"),
    )
    .await
}

async fn delete_in(
    ctx: &SessionContext,
    table: &CayenneTableProvider,
    filter: Expr,
) -> Result<u64, Box<dyn std::error::Error>> {
    let plan = table.delete_from(&ctx.state(), vec![filter]).await?;
    let results = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    Ok(results
        .first()
        .and_then(|b| b.column(0).as_any().downcast_ref::<UInt64Array>())
        .and_then(|a| a.values().first().copied())
        .unwrap_or(0))
}

/// Query `SELECT count(*) FROM <table>` and return the count.
async fn query_count(
    ctx: &SessionContext,
    table: &Arc<CayenneTableProvider>,
    table_name: &str,
) -> Result<i64, Box<dyn std::error::Error>> {
    let _ = ctx.register_table(table_name, Arc::clone(table) as Arc<dyn TableProvider>);
    let df = ctx
        .sql(&format!("SELECT count(*) AS cnt FROM {table_name}"))
        .await?;
    let batches = df.collect().await?;
    Ok(batches
        .first()
        .and_then(|b| b.column(0).as_any().downcast_ref::<Int64Array>())
        .and_then(|a| a.values().first().copied())
        .unwrap_or(0))
}

/// Query ids and count, assert both match expectations.
async fn assert_table_contents(
    ctx: &SessionContext,
    table: &Arc<CayenneTableProvider>,
    table_name: &str,
    expected_ids: &[i64],
    msg: &str,
) -> TestResult {
    let count = query_count(ctx, table, table_name).await?;
    assert_eq!(
        count,
        i64::try_from(expected_ids.len()).expect("len fits i64"),
        "{msg}: count(*) mismatch"
    );

    let _ = ctx.register_table(table_name, Arc::clone(table) as Arc<dyn TableProvider>);
    let df = ctx
        .sql(&format!("SELECT id FROM {table_name} ORDER BY id"))
        .await?;
    let batches = df.collect().await?;
    let mut ids = Vec::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column");
        for i in 0..col.len() {
            ids.push(col.value(i));
        }
    }
    assert_eq!(ids, expected_ids, "{msg}: id mismatch");
    Ok(())
}

/// The files the data store holds under `table`'s data path, once the files a
/// table in the object-native location keeps for the data-file retention are
/// deleted ([`common::reclaim_delayed_deletes`]).
async fn stored_files(
    fixture: &TestFixture,
    table: &CayenneTableProvider,
) -> Vec<common::StoredFile> {
    common::reclaim_delayed_deletes(fixture, table).await;
    fixture
        .data_store
        .list_files(&table.metadata().path)
        .await
        .expect("list the table's data path")
}

/// Count the table's `.vortex` data files in the store, outside staging.
async fn count_vortex_files(fixture: &TestFixture, table: &CayenneTableProvider) -> usize {
    let table_dir = format!("{}/", table.metadata().table_id);
    stored_files(fixture, table)
        .await
        .iter()
        .filter(|file| file.is_data_file() && file.relative.starts_with(&table_dir))
        .count()
}

/// Creates a dummy non-empty cache value. The cache rejects empty vecs internally.
fn dummy_cache_value() -> CachedFileList {
    CachedFileList::new(vec![ObjectMeta {
        location: object_store::path::Path::from("dummy/file.parquet"),
        last_modified: chrono::Utc::now(),
        size: 42,
        e_tag: None,
        version: None,
    }])
}

/// Count key-based deletion-vector files registered in the catalog for a table.
///
/// Key-based DVs (the kind PK/upsert tables write) carry no
/// `source_data_file_path`; position-based DVs always have one. Note the
/// catalog does not persist `deletion_type`, so it cannot be used to classify a
/// DV — `source_data_file_path.is_none()` is the reliable discriminator.
async fn count_key_based_delete_files(
    fixture: &TestFixture,
    table: &CayenneTableProvider,
) -> usize {
    let table_id = table.metadata().table_id.clone();
    let dfs = fixture
        .catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("get delete files");
    dfs.iter()
        .filter(|df| df.source_data_file_path.is_none())
        .count()
}

/// Physically delete every deletion vector the store holds for the table
/// (simulating the file-first sweep having unlinked the file but crashed before
/// removing the catalog row). Returns the number deleted.
async fn delete_arrow_files(fixture: &TestFixture, table: &CayenneTableProvider) -> usize {
    let mut count = 0;
    for file in stored_files(fixture, table).await {
        if file.is_deletion_vector() {
            fixture
                .data_store
                .delete(&file.path)
                .await
                .expect("remove deletion vector");
            count += 1;
        }
    }
    count
}

/// Count the deletion vectors the store holds for the table.
async fn count_arrow_files(fixture: &TestFixture, table: &CayenneTableProvider) -> usize {
    stored_files(fixture, table)
        .await
        .iter()
        .filter(|file| file.is_deletion_vector())
        .count()
}

/// Test: a key-based deletion vector orphaned by retention is cleaned up.
///
/// Setup (PK table with upsert, 60-second retention):
/// - insert id=1 @ now-100s: old copy lands in protected snapshot M
/// - upsert id=1 @ now: fresh copy lands in protected snapshot N, plus a
///   key-based DV superseding the old copy
///
/// Retention (`event_time < now-60s`) deletes M's expired file, fully emptying
/// M. The DV (which only ever shadowed M's now-deleted row) is orphaned: it
/// lives in the base snapshot's `deletions/` dir, so retention's snapshot
/// cleanup never removes it. This test asserts the orphan is cleaned from both
/// the catalog and disk, while the surviving row is unaffected. Issue #9388.
///
/// The window is 60s (not a few seconds) so the background-checkpoint polls
/// below cannot let the `now` row age past the cutoff before the delete runs.
async fn test_orphaned_key_dv_cleaned_after_retention_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 60;
    let table_name = "orphan_dv_cleanup";
    let ctx = SessionContext::new();
    let table = create_pk_retention_table(
        &fixture,
        table_name,
        retention_seconds,
        true,
        ctx.runtime_env(),
    )
    .await?;
    let table_id = table.metadata().table_id.clone();
    // Deletion-vector `.arrow` files are written under the base table path
    // (`<base>/<snapshot_id>/deletions/`), a sibling of the `table_id` data
    // directory, which is why `stored_files` lists the whole data path.

    let now_us = chrono::Utc::now().timestamp_micros();

    // Old copy of id=1 (will expire under retention).
    insert_row(&table, 1, now_us - 100_000_000).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;

    // Upsert id=1 with a fresh timestamp → new protected snapshot + key DV.
    insert_row(&table, 1, now_us).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;

    assert_eq!(
        count_key_based_delete_files(&fixture, &table).await,
        1,
        "Upsert should have written one key-based deletion vector"
    );
    assert_eq!(
        count_arrow_files(&fixture, &table).await,
        1,
        "The DV .arrow file should exist on disk before retention"
    );

    // Retention deletes the expired old copy, emptying snapshot M.
    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 1, "Retention should delete the 1 expired row");

    // The surviving (re-upserted) row is unaffected.
    assert_table_contents(&ctx, &table, table_name, &[1], "after retention").await?;

    // Drive the (otherwise background, dedicated-runtime) orphaned-DV sweep
    // deterministically before asserting on its effects. A threshold of 1 fires on
    // the single orphan below.
    table.drain_orphan_dv_sweep(1).await;

    // The orphaned DV must be gone from both the catalog and disk.
    assert_eq!(
        count_key_based_delete_files(&fixture, &table).await,
        0,
        "Orphaned key-based deletion vector should be removed from the catalog"
    );
    assert_eq!(
        count_arrow_files(&fixture, &table).await,
        0,
        "Orphaned DV .arrow file should be removed from disk"
    );

    Ok(())
}

/// Test: a still-needed key-based DV is NOT pruned when retention runs.
///
/// A DV that shadows a *surviving* snapshot (threshold below the DV's delete
/// sequence) must be retained even though an unrelated snapshot was emptied by
/// retention. This guards the sequence-floor rule against over-pruning.
///
/// Setup (PK table with upsert, 60-second retention):
/// - insert id=1 @ now-100s: old copy in M (expired → emptied by retention)
/// - insert id=2 @ now: fresh copy in A (survives)
/// - upsert id=2 @ now: fresh copy in B (survives), plus a DV shadowing A's
///   copy of id=2 — still needed after retention
///
/// 60s window so the checkpoint polls can't let the `now` id=2 rows age past
/// the cutoff (which would delete the data the test expects to survive).
async fn test_needed_key_dv_retained_after_retention_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 60;
    let table_name = "needed_dv_retained";
    let ctx = SessionContext::new();
    let table = create_pk_retention_table(
        &fixture,
        table_name,
        retention_seconds,
        true,
        ctx.runtime_env(),
    )
    .await?;
    let table_id = table.metadata().table_id.clone();

    let now_us = chrono::Utc::now().timestamp_micros();

    // id=1 old copy → snapshot M (will be emptied by retention, triggers cleanup).
    insert_row(&table, 1, now_us - 100_000_000).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;

    // id=2 fresh copy → snapshot A (survives retention).
    insert_row(&table, 2, now_us).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;

    // Upsert id=2 fresh → snapshot B + DV shadowing A's copy (still needed).
    insert_row(&table, 2, now_us).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;

    assert_eq!(
        count_key_based_delete_files(&fixture, &table).await,
        1,
        "Upserting id=2 should have written one key-based deletion vector"
    );

    // Retention empties M (id=1 expired); A and B are fresh and survive.
    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(
        deleted, 1,
        "Retention should delete only the expired id=1 row"
    );

    // id=1 is gone; id=2 survives exactly once (the upserted copy).
    assert_table_contents(&ctx, &table, table_name, &[2], "after retention").await?;

    // Run the sweep: it must NOT prune the still-needed DV (its delete sequence is
    // above the surviving floor, so it is not orphan-eligible).
    table.drain_orphan_dv_sweep(1).await;

    // The DV shadowing A's copy of id=2 is still needed → must be retained.
    assert_eq!(
        count_key_based_delete_files(&fixture, &table).await,
        1,
        "A deletion vector that still shadows a surviving snapshot must be retained"
    );

    Ok(())
}

/// Test: when retention empties EVERY protected snapshot, all orphaned key-based
/// DVs are cleaned up (exercises the `floor = i64::MAX` branch).
///
/// Both copies of id=1 carry expired timestamps, so retention empties both the
/// original and the upsert snapshot. With no surviving protected snapshots and
/// an empty current snapshot, the floor is unbounded and the now-orphaned DV is
/// swept.
async fn test_all_snapshots_emptied_cleans_all_orphaned_dvs_impl(
    fixture: TestFixture,
) -> TestResult {
    let retention_seconds = 60;
    let table_name = "all_emptied_dv_cleanup";
    let ctx = SessionContext::new();
    let table = create_pk_retention_table(
        &fixture,
        table_name,
        retention_seconds,
        true,
        ctx.runtime_env(),
    )
    .await?;
    let table_id = table.metadata().table_id.clone();

    let now_us = chrono::Utc::now().timestamp_micros();

    // Two expired copies of id=1: the upsert creates a key DV, and BOTH copies'
    // snapshots are old enough (well past the 60s window) to be emptied by
    // retention.
    insert_row(&table, 1, now_us - 200_000_000).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;
    insert_row(&table, 1, now_us - 100_000_000).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;

    assert_eq!(
        count_key_based_delete_files(&fixture, &table).await,
        1,
        "Upsert should have written one key-based deletion vector"
    );

    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 2, "Retention should delete both expired copies");

    // Drive the orphaned-DV sweep deterministically.
    table.drain_orphan_dv_sweep(1).await;

    // All data is gone, and so is the orphaned DV (catalog + disk).
    assert_table_contents(&ctx, &table, table_name, &[], "after retention").await?;
    assert_eq!(
        count_key_based_delete_files(&fixture, &table).await,
        0,
        "All orphaned key-based deletion vectors should be removed from the catalog"
    );
    assert_eq!(
        count_arrow_files(&fixture, &table).await,
        0,
        "All orphaned DV .arrow files should be removed from disk"
    );

    Ok(())
}

/// Test: when fewer orphan-eligible DVs accumulate than the configured threshold,
/// the sweep does not run, so the orphan is retained until the threshold is met.
async fn test_orphaned_dv_cleanup_below_threshold_retained_impl(
    fixture: TestFixture,
) -> TestResult {
    let retention_seconds = 60;
    let table_name = "orphan_dv_below_threshold";
    let ctx = SessionContext::new();
    let table = create_pk_retention_table(
        &fixture,
        table_name,
        retention_seconds,
        true,
        ctx.runtime_env(),
    )
    .await?;
    let table_id = table.metadata().table_id.clone();

    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us - 100_000_000).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;
    insert_row(&table, 1, now_us).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;

    assert_eq!(count_key_based_delete_files(&fixture, &table).await, 1);

    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 1, "Retention should delete the expired row");

    // Threshold of 2; the single orphan is under it → sweep must not run.
    table.drain_orphan_dv_sweep(2).await;

    assert_eq!(
        count_key_based_delete_files(&fixture, &table).await,
        1,
        "1 orphan-eligible DV is below the threshold of 2 → sweep must not run"
    );
    assert_eq!(
        count_arrow_files(&fixture, &table).await,
        1,
        "Below-threshold orphan DV .arrow file must remain on disk"
    );

    Ok(())
}

/// Test: on reopen, the loader self-heals a provably-orphaned key DV whose `.arrow`
/// file is missing (the file-first sweep crash window: file unlinked, row not yet
/// removed). The dangling catalog row is dropped with an info log and the table
/// opens normally; surviving data is intact.
async fn test_loader_self_heals_orphaned_missing_dv_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 60;
    let table_name = "loader_self_heal_orphan";
    let ctx = SessionContext::new();
    let table = create_pk_retention_table(
        &fixture,
        table_name,
        retention_seconds,
        true,
        ctx.runtime_env(),
    )
    .await?;
    let table_id = table.metadata().table_id.clone();

    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us - 100_000_000).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;
    insert_row(&table, 1, now_us).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;

    // Retention empties M → the DV is orphaned (delete sequence at/below floor).
    let deleted = execute_delete(&table, retention_delete_filter(retention_seconds)).await?;
    assert_eq!(deleted, 1);
    assert_eq!(count_key_based_delete_files(&fixture, &table).await, 1);
    assert_eq!(count_arrow_files(&fixture, &table).await, 1);

    // Simulate the file-first sweep: unlink the file but leave the catalog row.
    assert_eq!(
        delete_arrow_files(&fixture, &table).await,
        1,
        "should remove the orphaned DV .arrow file"
    );
    drop(table);

    // Reopen: the loader self-heals the dangling row (no error).
    let reopened = reopen_table(&fixture, table_name, ctx.runtime_env()).await?;
    assert_eq!(
        count_key_based_delete_files(&fixture, &reopened).await,
        0,
        "Loader should self-heal the orphaned dangling delete-file row on reopen"
    );
    assert_table_contents(&ctx, &reopened, table_name, &[1], "after reopen").await?;

    Ok(())
}

/// Test: on reopen, a missing key DV whose delete sequence is still ABOVE the
/// surviving floor (it could still shadow live data) is genuine data loss — the
/// loader errors rather than silently dropping it. The vector is written as an
/// object so that the test can lose it; a vector carried inline in the
/// metastore record has no object to lose.
async fn test_loader_errors_on_missing_needed_dv_impl(fixture: TestFixture) -> TestResult {
    let retention_seconds = 60;
    let table_name = "loader_needed_missing";
    let ctx = SessionContext::new();
    let table = create_pk_retention_table_with(
        &fixture,
        table_name,
        retention_seconds,
        true,
        ctx.runtime_env(),
        InlineDeletionVectors::Never,
    )
    .await?;
    let table_id = table.metadata().table_id.clone();

    // insert id=1 then upsert id=1 (both fresh, no retention): the DV shadows the
    // surviving original copy, so its delete sequence is above the floor → NEEDED.
    let now_us = chrono::Utc::now().timestamp_micros();
    insert_row(&table, 1, now_us).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;
    insert_row(&table, 1, now_us).await?;
    common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?;
    assert_eq!(count_key_based_delete_files(&fixture, &table).await, 1);
    assert_eq!(count_arrow_files(&fixture, &table).await, 1);

    // Delete the needed DV's file (genuine data loss), leaving the catalog row.
    assert_eq!(delete_arrow_files(&fixture, &table).await, 1);
    drop(table);

    // Reopen must fail: a missing file still within the floor is not a self-healable
    // orphan.
    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let result = fixture
        .data_store
        .open(catalog, ctx.runtime_env(), table_name)
        .await;
    assert!(
        result.is_err(),
        "Reopen must fail when a still-needed deletion-vector file is missing (data loss)"
    );

    Ok(())
}
