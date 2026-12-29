/*
Copyright 2025 The Spice.ai OSS Authors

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

#![allow(clippy::expect_used)]

//! Tests covering retention filter application at write time.

use crate::common;

use arrow::array::{
    Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray, UInt64Array,
};

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

use cayenne::metadata::{CreateTableOptions, InlineDeletesEncoding};

use cayenne::MetadataCatalog;

use common::TestFixture;

use datafusion::datasource::TableProvider;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

use datafusion::prelude::*;
use datafusion_common::{DFSchema, DataFusionError};

use std::sync::Arc;

test_on_data_store!(test_retention_filters_apply_on_insert_impl);
test_on_data_store!(test_retention_filters_skip_when_no_matches_impl);
test_on_data_store!(test_time_retention_filter_scan_expiry_impl);
test_on_data_store!(test_time_retention_with_user_filter_impl);
test_on_data_store!(test_time_retention_cdc_stages_before_finalize_impl);

async fn test_retention_filters_apply_on_insert_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let table_options = CreateTableOptions {
        table_name: "retention_apply".to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path("retention_apply"),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig::default(),
    };

    let retention_expr = col("value").lt(lit(3i64));
    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table_provider = Arc::new(
        fixture
            .data_store
            .create_with(catalog_arc, ctx.runtime_env(), table_options, |builder| {
                builder.with_retention_filters(vec![retention_expr])
            })
            .await?,
    );

    // Insert rows with values 1..=5; retention should mark rows with value < 3 as deleted.
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
        ],
    )?;

    let inserted = common::insert_batch(table_provider.as_ref(), batch).await?;
    assert_eq!(inserted, 5, "Should insert all rows");

    // Retention runs asynchronously via the post-write maintenance scheduler;
    // drain it before asserting on the delete file.
    table_provider.flush_pending_maintenance().await?;

    // Retention should have created a delete file containing row IDs 0 and 1.
    let delete_files = table_provider
        .catalog()
        .get_table_delete_files(&table_provider.metadata().table_id)
        .await?;
    assert_eq!(
        delete_files.len(),
        1,
        "Expected a single deletion file created by retention"
    );

    let delete_file = &delete_files[0];
    assert_eq!(
        delete_file.delete_count, 2,
        "Expected two rows to be marked as deleted"
    );

    // A table placed in the object-native location carries a vector this small
    // in its metastore record; any other keeps it in a file.
    assert_eq!(
        delete_file.is_inline(),
        fixture.data_store.config.is_some(),
        "the retention vector is inline exactly when the table is in the object-native location"
    );
    let deleted_row_ids = if let Some(inline) = &delete_file.inline {
        assert_eq!(
            inline.encoding,
            InlineDeletesEncoding::SortedPositions,
            "a table without a primary key deletes by position"
        );
        sorted_positions(&inline.payload)
    } else {
        let file = fixture.data_store.read(&delete_file.path).await?;
        let reader = arrow::ipc::reader::FileReader::try_new(std::io::Cursor::new(file), None)?;
        let mut ids = Vec::new();
        for batch in reader {
            let batch = batch?;
            let row_id_array = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("row_id column (UInt64)");
            for idx in 0..row_id_array.len() {
                ids.push(row_id_array.value(idx));
            }
        }
        ids
    };
    assert_eq!(
        deleted_row_ids,
        vec![0u64, 1],
        "Retention should delete the first two logical rows"
    );

    // Query via DataFusion to ensure only rows >= 3 remain.
    ctx.register_table(
        "retention_apply",
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
    )?;
    let df = ctx
        .sql("SELECT value FROM retention_apply ORDER BY value")
        .await?;
    let batches = df.collect().await?;
    let mut remaining_values = Vec::new();
    for batch in &batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value column");
        for idx in 0..values.len() {
            remaining_values.push(values.value(idx));
        }
    }
    assert_eq!(remaining_values, vec![3, 4, 5]);

    Ok(())
}

async fn test_retention_filters_skip_when_no_matches_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let table_options = CreateTableOptions {
        table_name: "retention_skip".to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path("retention_skip"),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig::default(),
    };

    let retention_expr = col("value").lt(lit(0i64));
    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table_provider = fixture
        .data_store
        .create_with(catalog_arc, ctx.runtime_env(), table_options, |builder| {
            builder.with_retention_filters(vec![retention_expr])
        })
        .await?;

    // Insert rows that do not match the retention predicate.
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )?;

    common::insert_batch(&table_provider, batch).await?;

    // No delete files should have been created.
    let delete_files = table_provider
        .catalog()
        .get_table_delete_files(&table_provider.metadata().table_id)
        .await?;
    assert!(
        delete_files.is_empty(),
        "Retention should not create delete files when no rows match"
    );

    Ok(())
}

async fn test_time_retention_cdc_stages_before_finalize_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));

    let table_options = CreateTableOptions {
        table_name: "time_retention_cdc".to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path("time_retention_cdc"),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig {
            inline_max_rows: 0,
            compaction_background_interval_ms: 0,
            ..Default::default()
        },
    };

    let retention_builder = cayenne::TimeRetentionFilterBuilder::try_new("event_time", 60, &schema)
        .expect("to create retention builder");

    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table_provider = Arc::new(
        fixture
            .data_store
            .create_with(catalog_arc, ctx.runtime_env(), table_options, |builder| {
                builder.with_time_retention_filter_builder(retention_builder)
            })
            .await?,
    );

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![chrono::Utc::now().timestamp_micros()])
                    .with_timezone("UTC"),
            ),
        ],
    )?;
    let stream = Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(&schema),
        futures::stream::iter(vec![Ok::<_, DataFusionError>(batch)]),
    ));
    let task_ctx = ctx.task_ctx();

    let write = table_provider
        .write_cdc_append_stream(stream, &task_ctx)
        .await?;
    assert!(
        write.has_pending_finalize(),
        "scan-time time retention should not block CDC staged finalization"
    );
    write.finish().await?;

    ctx.register_table(
        "time_retention_cdc",
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
    )?;
    let df = ctx.sql("SELECT id FROM time_retention_cdc").await?;
    let batches = df.collect().await?;
    let visible_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(visible_rows, 1);

    Ok(())
}

/// Test that `time_retention_filter` progressively hides rows as time passes.
///
/// Setup: each row is inserted as a separate batch so it lands in its own
/// Vortex file.  This ensures file-level pruning (via zone-map statistics)
/// is exercised — entire files are skipped when all their rows are expired,
/// not just filtered row-by-row via `FilterExec`.
///
/// - file 1: `event_time` = `now()`        (fresh)
/// - file 2: `event_time` = `now()` - 5s   (within the 10s retention)
/// - file 3: `event_time` = `now()` - 30s  (already expired)
///
/// 1. Immediately: files 1 + 2 visible (file 3 pruned)
/// 2. At `now()` + 6s: file 1 visible (file 2 now expired)
/// 3. At `now()` + 11s: nothing visible (file 1 now expired)
///
/// Each check waits until a deadline measured from the `now()` the rows were
/// stamped with, not for a fixed sleep after the previous check, so time spent
/// inserting and querying on a slow object store cannot push a row across the
/// retention boundary before the check that expects it. Check 1 has 5s from the
/// stamp to complete and check 2 has 4s after its deadline.
async fn test_time_retention_filter_scan_expiry_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));

    let table_options = CreateTableOptions {
        table_name: "time_retention".to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path("time_retention"),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig::default(),
    };

    let retention_builder = cayenne::TimeRetentionFilterBuilder::try_new("event_time", 10, &schema)
        .expect("to create retention builder");

    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table_provider = Arc::new(
        fixture
            .data_store
            .create_with(catalog_arc, ctx.runtime_env(), table_options, |builder| {
                builder.with_time_retention_filter_builder(retention_builder)
            })
            .await?,
    );

    // Insert each row as a separate batch → separate Vortex file.
    let stamped_at = tokio::time::Instant::now();
    let now_us = chrono::Utc::now().timestamp_micros();
    let five_sec_ago_us = now_us - 5_000_000;
    let thirty_sec_ago_us = now_us - 30_000_000;

    for (id, ts) in [(1i64, now_us), (2, five_sec_ago_us), (3, thirty_sec_ago_us)] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(TimestampMicrosecondArray::from(vec![ts]).with_timezone("UTC")),
            ],
        )?;
        let inserted = common::insert_batch(table_provider.as_ref(), batch).await?;
        assert_eq!(inserted, 1, "Should insert 1 row for id={id}");
    }

    // Helper: query visible row IDs
    let runtime_env = ctx.runtime_env();
    let query_ids = |provider: Arc<dyn TableProvider>| {
        let runtime_env = Arc::clone(&runtime_env);
        async move {
            let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime_env);
            ctx.register_table("time_retention", provider)?;
            let df = ctx.sql("SELECT id FROM time_retention ORDER BY id").await?;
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
            Ok::<Vec<i64>, Box<dyn std::error::Error>>(ids)
        }
    };

    // 1. Immediately: id=1 (now) and id=2 (5s ago) are within the 10s
    //    retention, id=3 (30s ago) is expired.
    let ids = query_ids(Arc::clone(&table_provider) as Arc<dyn TableProvider>).await?;
    assert_eq!(
        ids,
        vec![1, 2],
        "Initially, only rows within 10s should be visible"
    );

    // 2. At stamp + 6s: id=2 is ~11s old → expired. Only id=1 (~6s old) remains.
    tokio::time::sleep_until(stamped_at + std::time::Duration::from_secs(6)).await;
    let ids = query_ids(Arc::clone(&table_provider) as Arc<dyn TableProvider>).await?;
    assert_eq!(
        ids,
        vec![1],
        "6s after the rows were stamped, only the freshest row should remain"
    );

    // 3. At stamp + 11s: id=1 is ~11s old → expired. No rows visible.
    tokio::time::sleep_until(stamped_at + std::time::Duration::from_secs(11)).await;
    let ids = query_ids(Arc::clone(&table_provider) as Arc<dyn TableProvider>).await?;
    assert!(
        ids.is_empty(),
        "11s after the rows were stamped, all rows should be expired"
    );

    Ok(())
}

/// Test that a user-supplied `WHERE event_time > X` filter composes correctly
/// with the system retention filter (`event_time >= now() - retention`).
///
/// The tighter (more restrictive) predicate should dominate.
///
/// Setup (`retention_period` = 60s, so no rows expire naturally):
///   - id=1: `event_time` = now - 10s
///   - id=2: `event_time` = now - 30s
///   - id=3: `event_time` = now - 50s
///   - id=4: `event_time` = now - 90s  ← outside retention (expired)
///
/// Test cases (no sleep needed):
///   1. No user filter                          → [1, 2, 3]  (retention prunes id=4)
///   2. WHERE `event_time` > now - 20s            → [1]        (user filter tighter than retention)
///   3. WHERE `event_time` > now - 40s            → [1, 2]     (user filter tighter)
///   4. WHERE `event_time` > now - 120s           → [1, 2, 3]  (retention dominates)
///   5. WHERE `event_time` < now - 20s            → [2, 3]     (upper-bound excludes id=1)
///   6. WHERE `event_time` < now - 55s            → []         (gap: all excluded by one or the other)
///   7. WHERE `event_time` < now - 40s            → [3]        (only id=3 in the window)
///   8. WHERE id > 1                            → [2, 3]     (non-time filter + retention)
///   9. WHERE id > 1 AND `event_time` > now - 40s → [2]        (all three filters intersect)
async fn test_time_retention_with_user_filter_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));

    let table_options = CreateTableOptions {
        table_name: "retention_user_filter".to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path("retention_user_filter"),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig::default(),
    };

    // 60s retention — only id=4 (90s old) is expired
    let retention_builder = cayenne::TimeRetentionFilterBuilder::try_new("event_time", 60, &schema)
        .expect("to create retention builder");

    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table_provider = Arc::new(
        fixture
            .data_store
            .create_with(catalog_arc, ctx.runtime_env(), table_options, |builder| {
                builder.with_time_retention_filter_builder(retention_builder)
            })
            .await?,
    );

    let now_us = chrono::Utc::now().timestamp_micros();
    let offsets = [
        (1i64, 10), // 10s ago
        (2i64, 30), // 30s ago
        (3i64, 50), // 50s ago
        (4i64, 90), // 90s ago — outside 60s retention
    ];

    // Insert each row as a separate batch (separate Vortex file) for file-level pruning.
    for (id, secs_ago) in offsets {
        let ts = now_us - secs_ago * 1_000_000;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(TimestampMicrosecondArray::from(vec![ts]).with_timezone("UTC")),
            ],
        )?;
        let inserted = common::insert_batch(table_provider.as_ref(), batch).await?;
        assert_eq!(inserted, 1, "Should insert 1 row for id={id}");
    }

    // Helper: query with an optional SQL WHERE clause, returns sorted ids.
    let runtime_env = ctx.runtime_env();
    let query_ids = |provider: Arc<dyn TableProvider>, sql: &str| {
        let sql = sql.to_string();
        let runtime_env = Arc::clone(&runtime_env);
        async move {
            let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime_env);
            ctx.register_table("t", provider)?;
            let df = ctx.sql(&sql).await?;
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
            Ok::<Vec<i64>, Box<dyn std::error::Error>>(ids)
        }
    };

    // Case 1: No user filter — retention alone prunes id=4 (90s > 60s retention).
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t ORDER BY id",
    )
    .await?;
    assert_eq!(
        ids,
        vec![1, 2, 3],
        "Retention should prune only id=4 (>60s old)"
    );

    // Case 2: User filter tighter than retention (20s < 60s).
    // Only id=1 (10s ago) passes event_time > now - 20s.
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t WHERE event_time > now() - interval '20 seconds' ORDER BY id",
    )
    .await?;
    assert_eq!(
        ids,
        vec![1],
        "User filter (20s) tighter than retention (60s) — only id=1"
    );

    // Case 3: User filter at 40s — ids 1 and 2 pass.
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t WHERE event_time > now() - interval '40 seconds' ORDER BY id",
    )
    .await?;
    assert_eq!(
        ids,
        vec![1, 2],
        "User filter (40s) tighter than retention (60s) — ids 1,2"
    );

    // Case 4: User filter looser than retention (120s > 60s).
    // Retention (60s) dominates — id=4 still pruned.
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t WHERE event_time > now() - interval '120 seconds' ORDER BY id",
    )
    .await?;
    assert_eq!(
        ids,
        vec![1, 2, 3],
        "User filter (120s) looser than retention (60s) — retention dominates, id=4 still pruned"
    );

    // Case 5: Upper-bound filter `event_time < now - 20s` combined with retention.
    // Retention keeps ids [1, 2, 3]. The < filter excludes id=1 (10s ago).
    // Result: ids [2, 3].
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t WHERE event_time < now() - interval '20 seconds' ORDER BY id",
    )
    .await?;
    assert_eq!(
        ids,
        vec![2, 3],
        "Upper-bound (< 20s ago) + retention (60s) — excludes id=1 (too recent) and id=4 (expired)"
    );

    // Case 6: Upper-bound `event_time < now - 55s`.
    // event_time < (now - 55s) means only rows OLDER than 55s pass.
    // id=1 (10s ago) → no, id=2 (30s ago) → no, id=3 (50s ago) → no (50s < 55s),
    // id=4 (90s ago) → yes but expired by retention.
    // Result: empty.
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t WHERE event_time < now() - interval '55 seconds' ORDER BY id",
    )
    .await?;
    assert!(
        ids.is_empty(),
        "Upper-bound (< 55s ago) excludes ids 1-3, retention excludes id=4 — nothing visible"
    );

    // Case 7: Upper-bound `event_time < now - 40s` with retention.
    // Rows older than 40s: id=3 (50s), id=4 (90s). Retention prunes id=4.
    // Result: [3].
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t WHERE event_time < now() - interval '40 seconds' ORDER BY id",
    )
    .await?;
    assert_eq!(
        ids,
        vec![3],
        "Upper-bound (< 40s ago) + retention (60s) — only id=3 in the window"
    );

    // Case 8: Non-time filter (id) combined with retention.
    // Retention keeps [1, 2, 3]. `id > 1` excludes id=1. Result: [2, 3].
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t WHERE id > 1 ORDER BY id",
    )
    .await?;
    assert_eq!(
        ids,
        vec![2, 3],
        "id > 1 + retention (60s) — id=1 excluded by id filter, id=4 by retention"
    );

    // Case 9: Both id and time filters combined with retention.
    // Retention keeps [1, 2, 3]. `event_time > now()-40s` keeps [1, 2]. `id > 1` keeps [2].
    let ids = query_ids(
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        "SELECT id FROM t WHERE id > 1 AND event_time > now() - interval '40 seconds' ORDER BY id",
    )
    .await?;
    assert_eq!(
        ids,
        vec![2],
        "id > 1 AND event_time > now()-40s + retention — only id=2 passes all three"
    );

    Ok(())
}

/// P1 regression: time retention must NOT hide NULL-timestamp rows. The delete
/// side never removes them (`NULL < cutoff` is NULL; whole-file drop needs
/// `max(col) < threshold`, false when the max is NULL/absent), so the read-side
/// keep filter must retain them. Before the fix, `keep_filter` was `col >= cutoff`
/// and `NULL >= cutoff` is NULL under three-valued logic, so NULL-timestamp rows
/// were permanently invisible yet never reclaimed. The fix makes the keep filter
/// `col >= cutoff OR col IS NULL`.
async fn test_time_retention_keeps_null_timestamps_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    // `event_time` is NULLABLE (true) so a NULL timestamp can be inserted.
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]));

    let table_options = CreateTableOptions {
        table_name: "time_retention_null".to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec![],
        on_conflict: None,
        base_path: fixture.data_store.base_path("time_retention_null"),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig::default(),
    };

    // A 1-hour window keeps the test robust to wall-clock execution time (the
    // cutoff is recomputed at query time): id=1 stays comfortably fresh and id=2
    // stays comfortably expired no matter how long insert+register+query takes.
    let retention_builder =
        cayenne::TimeRetentionFilterBuilder::try_new("event_time", 3600, &schema)
            .expect("to create retention builder");

    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table_provider = Arc::new(
        fixture
            .data_store
            .create_with(catalog_arc, ctx.runtime_env(), table_options, |builder| {
                builder.with_time_retention_filter_builder(retention_builder)
            })
            .await?,
    );

    // id=1 fresh (now → within the 1h window), id=2 two hours old (far past the
    // window → expired), id=3 NULL timestamp. Each row is its own batch → its own
    // Vortex file.
    let now_us = chrono::Utc::now().timestamp_micros();
    let fresh_us = now_us; // within retention regardless of test speed
    let old_us = now_us - 7_200_000_000; // 2h ago → always expired (window is 1h)
    let rows: [(i64, Option<i64>); 3] = [(1, Some(fresh_us)), (2, Some(old_us)), (3, None)];
    for (id, ts) in rows {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(TimestampMicrosecondArray::from(vec![ts]).with_timezone("UTC")),
            ],
        )?;
        let inserted = common::insert_batch(table_provider.as_ref(), batch).await?;
        assert_eq!(inserted, 1, "Should insert 1 row for id={id}");
    }

    let query_ctx = SessionContext::new_with_config_rt(SessionConfig::new(), ctx.runtime_env());
    query_ctx.register_table(
        "time_retention_null",
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
    )?;
    let batches = query_ctx
        .sql("SELECT id FROM time_retention_null ORDER BY id")
        .await?
        .collect()
        .await?;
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

    // id=1 (fresh) visible, id=2 (expired) hidden, id=3 (NULL timestamp) STAYS
    // VISIBLE. Before the fix this returned [1] — id=3 was wrongly hidden.
    assert_eq!(
        ids,
        vec![1, 3],
        "NULL-timestamp rows must remain visible; only the expired non-null row is hidden"
    );

    Ok(())
}

test_on_data_store!(test_time_retention_keeps_null_timestamps_impl);

/// Parse a `retention_sql` predicate containing `now()`, matching the
/// expression stored on the table at open (not folded).
fn parse_now_retention_filter(
    schema: &Schema,
    sql: &str,
) -> Result<Expr, Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let df_schema = DFSchema::try_from(schema.clone())?;
    Ok(ctx.parse_sql_expr(sql, &df_schema)?)
}

/// Collect sorted `id` values from `table_name`.
async fn query_ids(
    runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    provider: Arc<dyn TableProvider>,
    table_name: &str,
) -> Result<Vec<i64>, Box<dyn std::error::Error>> {
    let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime_env);
    ctx.register_table(table_name, provider)?;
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
    Ok(ids)
}

/// Stored `now()` retention filter must evict expired rows on the post-write
/// pass without invoking `NowFunc` (`invoke should not be called on a
/// simplified now() function`).
async fn now_retention_sql_deletes_expired_impl(
    fixture: TestFixture,
    table_name: &str,
    primary_key: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "arrival_time",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));

    let retention_expr =
        parse_now_retention_filter(&schema, "arrival_time < now() - INTERVAL '1 hour'")?;

    let table_options = CreateTableOptions {
        table_name: table_name.to_string(),
        schema: Arc::clone(&schema),
        primary_key,
        on_conflict: None,
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config: cayenne::metadata::VortexConfig {
            inline_max_rows: 0,
            compaction_background_interval_ms: 0,
            ..Default::default()
        },
    };

    let catalog_arc = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table_provider = Arc::new(
        fixture
            .data_store
            .create_with(catalog_arc, ctx.runtime_env(), table_options, |builder| {
                builder.with_retention_filters(vec![retention_expr])
            })
            .await?,
    );

    let now_us = chrono::Utc::now().timestamp_micros();
    let old_us = now_us - 7_200_000_000; // 2h ago — past the 1h cutoff
    for (id, ts) in [(1i64, old_us), (2i64, now_us)] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![id])),
                Arc::new(TimestampMicrosecondArray::from(vec![ts]).with_timezone("UTC")),
            ],
        )?;
        let inserted = common::insert_batch(table_provider.as_ref(), batch).await?;
        assert_eq!(inserted, 1, "Should insert 1 row for id={id}");
    }

    table_provider
        .flush_pending_maintenance()
        .await
        .map_err(|err| {
            format!("flush_pending_maintenance failed applying now() retention filter: {err}")
        })?;

    let ids = query_ids(
        ctx.runtime_env(),
        Arc::clone(&table_provider) as Arc<dyn TableProvider>,
        table_name,
    )
    .await?;
    assert_eq!(
        ids,
        vec![2],
        "now() retention should delete the 2h-old row and keep the fresh row"
    );

    Ok(())
}

/// No-PK (position-based) path: `build_vortex_filter`.
async fn test_now_retention_sql_deletes_expired_no_pk_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    now_retention_sql_deletes_expired_impl(fixture, "now_ret_no_pk", vec![]).await
}

/// Int64 PK path: `build_physical_filters` (CDC / Saffron).
async fn test_now_retention_sql_deletes_expired_pk_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    now_retention_sql_deletes_expired_impl(fixture, "now_ret_pk", vec!["id".to_string()]).await
}

test_on_data_store!(test_now_retention_sql_deletes_expired_no_pk_impl);
test_on_data_store!(test_now_retention_sql_deletes_expired_pk_impl);

/// Expired rows written before the visible ones, so a file's first rows are all
/// expired.
const TEXT_TIME_EXPIRED: usize = 1_000;
const TEXT_TIME_VISIBLE: usize = 10;

/// Rows of one text-time file: ids `0..TEXT_TIME_EXPIRED` are 400 days old and the
/// `TEXT_TIME_VISIBLE` after them one day old, spelled by `time_format`.
fn text_time_rows(
    schema: &Arc<Schema>,
    time_format: &str,
) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let spelled = |days: i64| {
        (chrono::Utc::now() - chrono::Duration::days(days))
            .format(time_format)
            .to_string()
    };
    let (expired, visible) = (spelled(400), spelled(1));
    let rows = TEXT_TIME_EXPIRED + TEXT_TIME_VISIBLE;
    let times: StringArray = (0..rows)
        .map(|row| {
            Some(if row < TEXT_TIME_EXPIRED {
                expired.as_str()
            } else {
                visible.as_str()
            })
        })
        .collect();
    let times = arrow::compute::cast(&times, schema.field(1).data_type())?;
    Ok(RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..i64::try_from(rows)?)),
            times,
        ],
    )?)
}

/// A `retention_period` of 365 days on an ISO 8601 text column hides the expired
/// rows from every query, also one with a `LIMIT`, and the retention delete
/// removes them from storage.
async fn text_time_column_retention(
    fixture: &TestFixture,
    primary_key: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    const RETENTION_SECONDS: u64 = 365 * 24 * 60 * 60;
    let visible: Vec<i64> = (0..i64::try_from(TEXT_TIME_VISIBLE)?)
        .map(|row| row + 1_000)
        .collect();

    // The last value: whether scans return a `Utf8` column as `Utf8View`.
    for (case, (data_type, time_format, reads_views)) in [
        (DataType::Utf8, "%Y-%m-%dT%H:%M:%SZ", false),
        (DataType::LargeUtf8, "%Y-%m-%dT%H:%M:%SZ", false),
        (DataType::Utf8View, "%Y-%m-%dT%H:%M:%SZ", false),
        (DataType::Utf8, "%Y%m%d", false),
        (DataType::LargeUtf8, "%Y%m%dT%H%M%S", false),
        (DataType::Utf8, "%Y-%m-%dT%H:%M:%SZ", true),
        (DataType::LargeUtf8, "%Y-%m-%dT%H:%M:%SZ", true),
        (DataType::Utf8, "%Y%m%d", true),
    ]
    .into_iter()
    .enumerate()
    {
        let table_name = format!("text_time_{}_{case}", primary_key.len());
        let context = format!(
            "{data_type} as {time_format}, views {reads_views}, primary key {primary_key:?}"
        );
        let read_type = match &data_type {
            DataType::Utf8 if reads_views => DataType::Utf8View,
            data_type => data_type.clone(),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("event_time", data_type, true),
        ]));
        let ctx = SessionContext::new();
        let retention =
            cayenne::TimeRetentionFilterBuilder::try_new("event_time", RETENTION_SECONDS, &schema)?;
        let vortex_config = cayenne::metadata::VortexConfig {
            // Every insert goes to a file, where the scan's limit applies.
            inline_max_rows: 0,
            compaction_background_interval_ms: 0,
            force_view_read_schema: reads_views,
            ..Default::default()
        };
        // Scans take `force_view_read_schema` from the context.
        let cayenne_context =
            cayenne::CayenneContext::new(&vortex_config, ctx.runtime_env(), &table_name);
        let options = CreateTableOptions {
            table_name: table_name.clone(),
            schema: Arc::clone(&schema),
            primary_key: primary_key.clone(),
            on_conflict: None,
            base_path: fixture.data_store.base_path(&table_name),
            partition_column: None,
            vortex_config,
        };
        let provider = Arc::new(
            fixture
                .data_store
                .create_with(
                    Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                    ctx.runtime_env(),
                    options,
                    |builder| {
                        builder
                            .with_context(cayenne_context)
                            .with_time_retention_filter_builder(retention)
                    },
                )
                .await?,
        );
        assert_eq!(
            provider.schema().field(1).data_type(),
            &read_type,
            "{context}"
        );
        common::insert_batch(provider.as_ref(), text_time_rows(&schema, time_format)?).await?;
        ctx.register_table(
            table_name.as_str(),
            Arc::clone(&provider) as Arc<dyn TableProvider>,
        )?;
        let limited = async |limit: usize| -> Result<Vec<i64>, Box<dyn std::error::Error>> {
            let sql = format!("SELECT id FROM {table_name} LIMIT {limit}");
            let mut ids = Vec::new();
            for batch in ctx.sql(&sql).await?.collect().await? {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id column");
                ids.extend(column.values().iter().copied());
            }
            Ok(ids)
        };

        for limit in [1, 5, TEXT_TIME_VISIBLE, TEXT_TIME_VISIBLE + 5, 5_000] {
            let ids = limited(limit).await?;
            assert_eq!(
                ids.len(),
                limit.min(TEXT_TIME_VISIBLE),
                "{context}: LIMIT {limit} with {TEXT_TIME_VISIBLE} visible rows"
            );
            assert!(
                ids.iter().all(|id| visible.contains(id)),
                "{context}: LIMIT {limit} returned an expired row: {ids:?}"
            );
        }

        // The retention check's own filter, simplified as the check does.
        let cutoff = (chrono::Utc::now()
            - chrono::Duration::seconds(i64::try_from(RETENTION_SECONDS)?))
        .timestamp_nanos_opt()
        .expect("a cutoff in range");
        let expired = util::expr::simplify_expr(
            util::timestamp_filter::TimestampFilterConvert::new(
                "event_time".to_string(),
                util::timestamp_filter::TimestampFormat::Iso8601(read_type),
                None,
                None,
            )
            .convert(i128::from(cutoff), datafusion::logical_expr::Operator::Lt),
            &provider.schema(),
        )?;
        for (check, expected) in [("first", TEXT_TIME_EXPIRED), ("second", 0)] {
            let plan = provider
                .delete_from(&ctx.state(), vec![expired.clone()])
                .await?;
            let deleted: u64 = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await?
                .iter()
                .map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .expect("count column")
                        .value(0)
                })
                .sum();
            assert_eq!(
                deleted,
                u64::try_from(expected)?,
                "{context}: rows removed by the {check} retention check"
            );
        }
        assert_eq!(
            query_ids(
                ctx.runtime_env(),
                Arc::clone(&provider) as Arc<dyn TableProvider>,
                "after"
            )
            .await?,
            visible,
            "{context}: rows after the retention check"
        );
        assert_eq!(
            limited(5).await?.len(),
            5,
            "{context}: LIMIT 5 after the retention check"
        );
    }
    Ok(())
}

async fn text_time_column_retention_no_pk_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    text_time_column_retention(&fixture, vec![]).await
}

async fn text_time_column_retention_pk_impl(
    fixture: TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    text_time_column_retention(&fixture, vec!["id".to_string()]).await
}

test_on_data_store!(text_time_column_retention_no_pk_impl);
test_on_data_store!(text_time_column_retention_pk_impl);

/// The positions of a `SortedPositions` inline payload, decoded from its
/// documented format rather than through the crate's decoder: each position is
/// an unsigned LEB128 varint of its difference from the one before (the first
/// from 0), and every difference after the first is above 0.
fn sorted_positions(payload: &[u8]) -> Vec<u64> {
    let mut positions: Vec<u64> = Vec::new();
    let mut value = 0_u64;
    let mut shift = 0_u32;
    for &byte in payload {
        let bits = u64::from(byte & 0x7f);
        assert!(
            shift < 64 && (bits << shift) >> shift == bits,
            "a varint overflows 64 bits"
        );
        value |= bits << shift;
        if byte & 0x80 == 0 {
            let position = match positions.last() {
                None => value,
                Some(&previous) => {
                    assert!(value > 0, "positions are not distinct and ascending");
                    previous
                        .checked_add(value)
                        .expect("a position fits in 64 bits")
                }
            };
            positions.push(position);
            value = 0;
            shift = 0;
        } else {
            shift += 7;
        }
    }
    assert_eq!(shift, 0, "the payload ends inside a varint");
    positions
}
