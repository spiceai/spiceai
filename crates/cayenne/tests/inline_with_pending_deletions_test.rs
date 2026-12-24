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

//! Tests that inline writes proceed when pending deletions exist and when
//! upserts conflict with file-backed PKs.

#![allow(clippy::expect_used)]

use crate::common;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use cayenne::metadata::DEFAULT_INLINE_MAX_ROWS;
use cayenne::{CayenneTableProvider, MetadataCatalog, metadata::CreateTableOptions};
use common::TestFixture;
use datafusion::datasource::TableProvider;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::{col, lit};
use datafusion_common::Result as DFResult;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

// =============================================================================
// Helpers
// =============================================================================

fn simple_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn utf8_pk_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("email", DataType::Utf8, false),
        Field::new("items_bought", DataType::Int64, false),
    ]))
}

fn composite_pk_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int64, false),
        Field::new("k2", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn setup_table(
    fixture: &TestFixture,
    table_name: &str,
    schema: Arc<Schema>,
    primary_key: Vec<String>,
) -> TestResult<(Arc<CayenneTableProvider>, SessionContext)> {
    setup_table_with_config(
        fixture,
        table_name,
        schema,
        primary_key,
        cayenne::metadata::VortexConfig::default(),
    )
    .await
}

async fn setup_table_with_config(
    fixture: &TestFixture,
    table_name: &str,
    schema: Arc<Schema>,
    primary_key: Vec<String>,
    vortex_config: cayenne::metadata::VortexConfig,
) -> TestResult<(Arc<CayenneTableProvider>, SessionContext)> {
    let table_options = CreateTableOptions {
        table_name: table_name.to_string(),
        schema: Arc::clone(&schema),
        primary_key: primary_key.clone(),
        on_conflict: Some(OnConflict::Upsert(ColumnReference::new(primary_key))),
        base_path: fixture.data_store.base_path(table_name),
        partition_column: None,
        vortex_config,
    };

    let catalog: Arc<dyn MetadataCatalog> =
        Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create(catalog, ctx.runtime_env(), table_options)
            .await?,
    );
    ctx.register_table(table_name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    Ok((table, ctx))
}

async fn insert_batch(table: &CayenneTableProvider, batch: RecordBatch) -> TestResult<u64> {
    common::insert_batch(table, batch).await.map_err(Into::into)
}

async fn query_value(ctx: &SessionContext, sql: &str) -> TestResult<Vec<i64>> {
    let df = ctx.sql(sql).await?;
    let batches = df.collect().await?;
    let mut values = Vec::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64Array");
        for i in 0..col.len() {
            values.push(col.value(i));
        }
    }
    Ok(values)
}

async fn row_count(ctx: &SessionContext, table_name: &str) -> TestResult<usize> {
    let df = ctx.sql(&format!("SELECT * FROM {table_name}")).await?;
    let batches = df.collect().await?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
}

async fn query_rows(ctx: &SessionContext, table_name: &str) -> TestResult<Vec<(i64, i64)>> {
    let batches = ctx
        .sql(&format!("SELECT id, value FROM {table_name} ORDER BY id"))
        .await?
        .collect()
        .await?;
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column is Int64");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value column is Int64");
        rows.extend((0..batch.num_rows()).map(|row| (ids.value(row), values.value(row))));
    }
    Ok(rows)
}

fn cdc_stream(rows: &[(i64, i64)]) -> datafusion::execution::SendableRecordBatchStream {
    let schema = simple_schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("valid CDC batch");
    Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter([Ok(batch)]),
        ),
    )
}

async fn delete_by_id(table: &CayenneTableProvider, id: i64) -> TestResult<u64> {
    let ctx = SessionContext::new();
    let plan = table
        .delete_from(&ctx.state(), vec![col("id").eq(lit(id))])
        .await?;
    let results = datafusion_physical_plan::collect(plan, ctx.task_ctx()).await?;
    Ok(results
        .first()
        .and_then(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
        })
        .and_then(|a| a.values().first())
        .copied()
        .unwrap_or(0))
}

// =============================================================================
// Test 1: Insert goes inline despite pending deletions
// =============================================================================
//
// Write rows to file → delete one PK → insert a *new* PK.
// The new PK must be inlined (not fall through to a protected snapshot),
// and query results must be correct.

async fn test_insert_inlines_despite_pending_deletions_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    let schema = simple_schema();
    let (table, ctx) = setup_table(
        &fixture,
        "pending_del",
        Arc::clone(&schema),
        vec!["id".into()],
    )
    .await?;

    // Initial insert: enough rows to go to file (exceeds inline limit).
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let ids: Vec<i64> = (0..i64::try_from(n)?).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;

    // Verify initial state.
    assert_eq!(row_count(&ctx, "pending_del").await?, n);

    // Delete PK 0 → creates a pending deletion in the cache.
    delete_by_id(&table, 0).await?;

    // Insert a NEW PK (not conflicting) while pending deletions exist.
    // Previously this fell through to a protected snapshot; now it should inline.
    let new_id = i64::try_from(n)? + 100;
    let new_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![new_id])),
            Arc::new(Int64Array::from(vec![9999])),
        ],
    )?;
    insert_batch(&table, new_batch).await?;

    // Query correctness: total rows = n - 1 (deleted PK 0) + 1 (new PK).
    assert_eq!(row_count(&ctx, "pending_del").await?, n);

    // The new PK is queryable with the correct value.
    let vals = query_value(
        &ctx,
        &format!("SELECT value FROM pending_del WHERE id = {new_id}"),
    )
    .await?;
    assert_eq!(vals, vec![9999]);

    // Deleted PK 0 is gone.
    let vals = query_value(&ctx, "SELECT value FROM pending_del WHERE id = 0").await?;
    assert!(vals.is_empty(), "deleted PK 0 should not be visible");

    Ok(())
}

test_on_data_store!(test_insert_inlines_despite_pending_deletions_impl);

// =============================================================================
// Test 2: Upsert with file-backed conflict inlines + writes deletion vector
// =============================================================================
//
// Write PK to file → upsert same PK with new value.
// The replacement must be inlined, the old file-backed row hidden by a
// deletion vector, and queries return only the new value.

async fn test_upsert_file_conflict_inlines_impl(fixture: TestFixture) -> TestResult<()> {
    let schema = simple_schema();
    let (table, ctx) = setup_table(
        &fixture,
        "file_upsert",
        Arc::clone(&schema),
        vec!["id".into()],
    )
    .await?;

    // Initial insert: exceeds inline limit so data goes to file.
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let ids: Vec<i64> = (0..i64::try_from(n)?).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;
    assert_eq!(row_count(&ctx, "file_upsert").await?, n);

    // Upsert PK 0 with a new value (1 row → fits inline).
    let upsert_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![7777])),
        ],
    )?;
    insert_batch(&table, upsert_batch).await?;

    // Total row count unchanged (upsert replaces, not duplicates).
    assert_eq!(row_count(&ctx, "file_upsert").await?, n);

    // PK 0 returns the updated value.
    let vals = query_value(&ctx, "SELECT value FROM file_upsert WHERE id = 0").await?;
    assert_eq!(vals, vec![7777], "PK 0 should have the upserted value");

    Ok(())
}

test_on_data_store!(test_upsert_file_conflict_inlines_impl);

// =============================================================================
// Test 3: Inlined upsert survives restart
// =============================================================================
//
// Same as test 2 but verifies correctness after dropping the provider and
// reopening from the catalog.  This exercises the pre-reserved deletion
// sequence ordering that keeps `filter_inlined_batch_for_deletions` from
// discarding the inline row.

async fn test_inlined_upsert_survives_restart_impl(fixture: TestFixture) -> TestResult<()> {
    let schema = utf8_pk_schema();
    let (table, ctx) = setup_table(
        &fixture,
        "restart_tbl",
        Arc::clone(&schema),
        vec!["email".into()],
    )
    .await?;

    // Initial insert: large enough to go to file.
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let mut emails: Vec<String> = (0..n).map(|i| format!("user{i}@test.com")).collect();
    emails[0] = "alice@test.com".to_string();
    let mut vals: Vec<i64> = (0..i64::try_from(n)?).collect();
    vals[0] = 100;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(emails)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;

    // Upsert alice with new value → inlined.
    let upsert = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["alice@test.com"])),
            Arc::new(Int64Array::from(vec![999])),
        ],
    )?;
    insert_batch(&table, upsert).await?;

    let connection_string = fixture.connection_string();

    // ---- Restart ----
    // A real restart stops this instance; in-process, its background
    // maintenance would otherwise race the reopened catalog for the head.
    table.drain_in_flight_maintenance().await?;
    drop(table);
    drop(ctx);

    let catalog2 = common::fixture_catalog(connection_string.clone()).await?;
    catalog2.init().await?;
    let catalog_trait2: Arc<dyn MetadataCatalog> =
        Arc::clone(&catalog2) as Arc<dyn MetadataCatalog>;

    let ctx2 = SessionContext::new();
    let provider2 = fixture
        .data_store
        .open(catalog_trait2, ctx2.runtime_env(), "restart_tbl")
        .await?;
    let provider2 = Arc::new(provider2);
    ctx2.register_table(
        "restart_tbl",
        Arc::clone(&provider2) as Arc<dyn TableProvider>,
    )?;

    // Alice must still be visible with the upserted value.
    let vals = query_value(
        &ctx2,
        "SELECT items_bought FROM restart_tbl WHERE email = 'alice@test.com'",
    )
    .await?;
    assert_eq!(
        vals,
        vec![999],
        "alice should have the upserted value after restart"
    );

    // Total row count is preserved.
    assert_eq!(row_count(&ctx2, "restart_tbl").await?, n);

    Ok(())
}

test_on_data_store!(test_inlined_upsert_survives_restart_impl);

// =============================================================================
// Test 4: Interleaved delete + insert + upsert (TPC-C pattern)
// =============================================================================
//
// Simulates TPC-C new_order: delete oldest PK, insert newest PK, upsert an
// existing PK — all while pending deletions exist.

async fn test_interleaved_delete_insert_upsert_impl(fixture: TestFixture) -> TestResult<()> {
    let schema = simple_schema();
    let (table, ctx) =
        setup_table(&fixture, "tpcc", Arc::clone(&schema), vec!["id".into()]).await?;

    // Initial insert to file: ids 1..=N.
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let ids: Vec<i64> = (1..=i64::try_from(n)?).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;
    assert_eq!(row_count(&ctx, "tpcc").await?, n);

    // Round 1: delete id=1, insert new id=N+1, upsert id=2.
    let high = i64::try_from(n)? + 1;
    delete_by_id(&table, 1).await?;

    let insert_batch_1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![high])),
            Arc::new(Int64Array::from(vec![high * 10])),
        ],
    )?;
    insert_batch(&table, insert_batch_1).await?;

    let upsert_batch_1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Int64Array::from(vec![2222])),
        ],
    )?;
    insert_batch(&table, upsert_batch_1).await?;

    // Row count: n - 1 (del id=1) + 1 (new id=N+1) = n. Upsert replaces, no change.
    assert_eq!(row_count(&ctx, "tpcc").await?, n);

    // Verify values.
    let v = query_value(&ctx, "SELECT value FROM tpcc WHERE id = 1").await?;
    assert!(v.is_empty(), "id=1 should be deleted");

    let v = query_value(&ctx, &format!("SELECT value FROM tpcc WHERE id = {high}")).await?;
    assert_eq!(v, vec![high * 10], "newly inserted id should be visible");

    let v = query_value(&ctx, "SELECT value FROM tpcc WHERE id = 2").await?;
    assert_eq!(v, vec![2222], "upserted id=2 should have new value");

    // Round 2: another cycle while prior pending deletions exist.
    let high2 = high + 1;
    delete_by_id(&table, 3).await?;

    let insert_batch_2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![high2])),
            Arc::new(Int64Array::from(vec![high2 * 10])),
        ],
    )?;
    insert_batch(&table, insert_batch_2).await?;

    // n - 1 (del id=3) + 1 (new id=high2) = n.
    assert_eq!(row_count(&ctx, "tpcc").await?, n);

    Ok(())
}

test_on_data_store!(test_interleaved_delete_insert_upsert_impl);

// =============================================================================
// Test 5: Composite PK (RowConverterBased) upsert with file conflict inlines
// =============================================================================
//
// Same as test 2 but with a composite primary key to exercise the
// `RowConverterBased` deletion strategy branch.

async fn test_composite_pk_upsert_file_conflict_inlines_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let (table, ctx) = setup_table(
        &fixture,
        "composite_pk",
        Arc::clone(&schema),
        vec!["region".into(), "id".into()],
    )
    .await?;

    // Initial insert to file.
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let regions: Vec<String> = (0..n)
        .map(|i| if i % 2 == 0 { "east" } else { "west" }.into())
        .collect();
    let ids: Vec<i64> = (0..i64::try_from(n)?).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(regions)),
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;
    assert_eq!(row_count(&ctx, "composite_pk").await?, n);

    // Upsert (east, 0) → inlined.
    let upsert = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["east"])),
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![5555])),
        ],
    )?;
    insert_batch(&table, upsert).await?;

    assert_eq!(row_count(&ctx, "composite_pk").await?, n);

    let v = query_value(
        &ctx,
        "SELECT value FROM composite_pk WHERE region = 'east' AND id = 0",
    )
    .await?;
    assert_eq!(v, vec![5555], "composite PK upsert should return new value");

    Ok(())
}

test_on_data_store!(test_composite_pk_upsert_file_conflict_inlines_impl);

// =============================================================================
// Test 6: Checkpoint after inlined upsert materialises correctly
// =============================================================================
//
// After an inlined upsert with file-backed conflict, trigger a checkpoint and
// verify the data is correct in the flushed state.

async fn test_checkpoint_after_inlined_upsert_impl(fixture: TestFixture) -> TestResult<()> {
    let schema = simple_schema();
    let (table, ctx) =
        setup_table(&fixture, "ckpt", Arc::clone(&schema), vec!["id".into()]).await?;

    // Initial insert to file.
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let ids: Vec<i64> = (0..i64::try_from(n)?).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;

    // Upsert PK 0 → inlined.
    let upsert = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![4242])),
        ],
    )?;
    insert_batch(&table, upsert).await?;

    // Checkpoint: flush inline data to a Vortex file.
    table.checkpoint_inlined_data().await?;

    // Data correctness survives checkpoint.
    assert_eq!(row_count(&ctx, "ckpt").await?, n);
    let v = query_value(&ctx, "SELECT value FROM ckpt WHERE id = 0").await?;
    assert_eq!(v, vec![4242], "upserted value should survive checkpoint");

    Ok(())
}

test_on_data_store!(test_checkpoint_after_inlined_upsert_impl);

// =============================================================================
// Test 7: Two successive inline upserts on same PK
// =============================================================================
//
// Insert to file → upsert PK (inlined) → upsert same PK again (inlined).
// The second upsert must see the first inline row as a conflict source,
// rewrite the inline entry, and only the latest value should be visible.
// Also verifies correctness after restart.

async fn test_double_inline_upsert_same_pk_impl(fixture: TestFixture) -> TestResult<()> {
    let schema = simple_schema();
    let (table, ctx) = setup_table(
        &fixture,
        "dbl_upsert",
        Arc::clone(&schema),
        vec!["id".into()],
    )
    .await?;

    // Initial insert to file.
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let ids: Vec<i64> = (0..i64::try_from(n)?).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;
    assert_eq!(row_count(&ctx, "dbl_upsert").await?, n);

    // First inline upsert: PK 0 → value 1111.
    let upsert1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![1111])),
        ],
    )?;
    insert_batch(&table, upsert1).await?;

    // Second inline upsert: PK 0 → value 2222 (conflict is now the inline row).
    let upsert2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![2222])),
        ],
    )?;
    insert_batch(&table, upsert2).await?;

    // Row count unchanged — no duplicates.
    assert_eq!(row_count(&ctx, "dbl_upsert").await?, n);

    // Only the latest value is visible.
    let v = query_value(&ctx, "SELECT value FROM dbl_upsert WHERE id = 0").await?;
    assert_eq!(v, vec![2222], "second upsert value should win");

    // ---- Restart ----
    let connection_string = fixture.connection_string();
    // A real restart stops this instance; in-process, its background
    // maintenance would otherwise race the reopened catalog for the head.
    table.drain_in_flight_maintenance().await?;
    drop(table);
    drop(ctx);

    let catalog2 = common::fixture_catalog(connection_string.clone()).await?;
    catalog2.init().await?;
    let catalog_trait2: Arc<dyn MetadataCatalog> =
        Arc::clone(&catalog2) as Arc<dyn MetadataCatalog>;

    let ctx2 = SessionContext::new();
    let provider2 = fixture
        .data_store
        .open(catalog_trait2, ctx2.runtime_env(), "dbl_upsert")
        .await?;
    let provider2 = Arc::new(provider2);
    ctx2.register_table(
        "dbl_upsert",
        Arc::clone(&provider2) as Arc<dyn TableProvider>,
    )?;

    assert_eq!(row_count(&ctx2, "dbl_upsert").await?, n);
    let v = query_value(&ctx2, "SELECT value FROM dbl_upsert WHERE id = 0").await?;
    assert_eq!(v, vec![2222], "latest value should survive restart");

    Ok(())
}

test_on_data_store!(test_double_inline_upsert_same_pk_impl);

// =============================================================================
// Test 8: Delete of an inlined PK
// =============================================================================
//
// Insert to file → upsert PK (inlined) → delete that same PK.
// The delete must remove both the file-backed deletion vector AND the inline
// row, resulting in 0 rows for that PK.

async fn test_delete_of_inlined_pk_impl(fixture: TestFixture) -> TestResult<()> {
    let schema = simple_schema();
    let (table, ctx) = setup_table(
        &fixture,
        "del_inline",
        Arc::clone(&schema),
        vec!["id".into()],
    )
    .await?;

    // Initial insert to file.
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let ids: Vec<i64> = (0..i64::try_from(n)?).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;
    assert_eq!(row_count(&ctx, "del_inline").await?, n);

    // Upsert PK 0 → inlined with new value.
    let upsert = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![9999])),
        ],
    )?;
    insert_batch(&table, upsert).await?;

    // Verify upsert worked.
    let v = query_value(&ctx, "SELECT value FROM del_inline WHERE id = 0").await?;
    assert_eq!(v, vec![9999]);

    // Delete PK 0 — must remove the inlined row too.
    delete_by_id(&table, 0).await?;

    // PK 0 is gone entirely.
    let v = query_value(&ctx, "SELECT value FROM del_inline WHERE id = 0").await?;
    assert!(v.is_empty(), "deleted inlined PK should not be visible");

    // Total rows decreased by 1.
    assert_eq!(row_count(&ctx, "del_inline").await?, n - 1);

    Ok(())
}

test_on_data_store!(test_delete_of_inlined_pk_impl);

// =============================================================================
// Test 9: Mixed inline + file conflicts in one upsert batch
// =============================================================================
//
// Insert to file → upsert PK A (inlined) → upsert batch containing both PK A
// (conflict with inline) and PK B (conflict with file).  Both conflict sources
// must be resolved in a single `try_inline_batches_with_inlined_deletions` call.

async fn test_mixed_inline_and_file_conflicts_impl(fixture: TestFixture) -> TestResult<()> {
    let schema = simple_schema();
    let (table, ctx) = setup_table(
        &fixture,
        "mixed_conflict",
        Arc::clone(&schema),
        vec!["id".into()],
    )
    .await?;

    // Initial insert to file: ids 0..n.
    let n = DEFAULT_INLINE_MAX_ROWS + 1;
    let ids: Vec<i64> = (0..i64::try_from(n)?).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )?;
    insert_batch(&table, batch).await?;
    assert_eq!(row_count(&ctx, "mixed_conflict").await?, n);

    // Upsert PK 0 → inlined (conflict with file, now PK 0 lives inline).
    let upsert1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![1000])),
        ],
    )?;
    insert_batch(&table, upsert1).await?;

    // Now upsert both PK 0 (inline conflict) and PK 1 (file conflict) together.
    let upsert_mixed = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![0, 1])),
            Arc::new(Int64Array::from(vec![5555, 6666])),
        ],
    )?;
    insert_batch(&table, upsert_mixed).await?;

    // Row count unchanged — two replacements, no new PKs.
    assert_eq!(row_count(&ctx, "mixed_conflict").await?, n);

    // Both PKs have latest values.
    let v0 = query_value(&ctx, "SELECT value FROM mixed_conflict WHERE id = 0").await?;
    assert_eq!(v0, vec![5555], "PK 0 should have mixed-upsert value");

    let v1 = query_value(&ctx, "SELECT value FROM mixed_conflict WHERE id = 1").await?;
    assert_eq!(v1, vec![6666], "PK 1 should have mixed-upsert value");

    // Other PKs untouched.
    let v2 = query_value(&ctx, "SELECT value FROM mixed_conflict WHERE id = 2").await?;
    assert_eq!(v2, vec![20], "PK 2 should be unchanged");

    Ok(())
}

test_on_data_store!(test_mixed_inline_and_file_conflicts_impl);

// =============================================================================
// Test: Upsert after an inline checkpoint tombstones the flushed prior version
// =============================================================================
//
// Insert a PK small enough to stay inline → checkpoint (flush the memtable to a
// file) → upsert the same PK. The checkpoint rewrites the keyset entry from
// `Inlined` to `FileUnlocated`, so the upsert's supersede delete routes to the
// file delete list and tombstones the now-on-disk row — one live row per key,
// no duplicate PK.

async fn test_inline_checkpoint_then_upsert_no_duplicate_pk_int64_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    let schema = simple_schema();
    let (table, ctx) = setup_table(
        &fixture,
        "inline_ckpt_dup_int64",
        Arc::clone(&schema),
        vec!["id".into()],
    )
    .await?;

    // 1. Insert id=1 → absorbed into the inline memtable; keyset entry = Inlined.
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![10])),
        ],
    )?;
    insert_batch(&table, batch).await?;

    // 2. Checkpoint: flush the inline memtable to a file; the keyset entry for
    //    id=1 is rewritten from Inlined to FileUnlocated.
    table.checkpoint_inlined_data().await?;

    // 3. Upsert id=1 → routed as a file delete and tombstones the flushed row.
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![100])),
        ],
    )?;
    insert_batch(&table, batch).await?;

    assert_eq!(
        row_count(&ctx, "inline_ckpt_dup_int64").await?,
        1,
        "an upsert after an inline checkpoint must tombstone the flushed prior version (no duplicate PK)"
    );
    let vals = query_value(&ctx, "SELECT value FROM inline_ckpt_dup_int64 WHERE id = 1").await?;
    assert_eq!(vals, vec![100], "upsert must keep only the latest value");

    Ok(())
}

test_on_data_store!(test_inline_checkpoint_then_upsert_no_duplicate_pk_int64_impl);

// Composite-PK counterpart (`RowConverterBased` strategy — the shape used by the
// CDC tables exercised in benchmarks). Same guarantee as the int64 variant: the
// checkpoint rewrites the flushed key's entry from `Inlined` to `FileUnlocated`,
// so the next upsert's key-based delete tombstones the now-on-disk row.

async fn test_inline_checkpoint_then_upsert_no_duplicate_pk_composite_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    let schema = composite_pk_schema();
    let (table, ctx) = setup_table(
        &fixture,
        "inline_ckpt_dup_composite",
        Arc::clone(&schema),
        vec!["k1".into(), "k2".into()],
    )
    .await?;

    // 1. Insert composite key (1,1) → inlined; keyset entry = Inlined.
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![10])),
        ],
    )?;
    insert_batch(&table, batch).await?;

    // 2. Checkpoint: flush to a file; keyset entry rewritten Inlined → FileUnlocated.
    table.checkpoint_inlined_data().await?;

    // 3. Upsert (1,1) → key-based file delete tombstones the flushed row.
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![100])),
        ],
    )?;
    insert_batch(&table, batch).await?;

    assert_eq!(
        row_count(&ctx, "inline_ckpt_dup_composite").await?,
        1,
        "a composite-PK upsert after an inline checkpoint must tombstone the flushed prior version (no duplicate PK)"
    );
    let vals = query_value(
        &ctx,
        "SELECT value FROM inline_ckpt_dup_composite WHERE k1 = 1 AND k2 = 1",
    )
    .await?;
    assert_eq!(vals, vec![100], "upsert must keep only the latest value");

    Ok(())
}

test_on_data_store!(test_inline_checkpoint_then_upsert_no_duplicate_pk_composite_impl);

// =============================================================================
// Concurrent upsert/scan stress test
// =============================================================================

/// Helper to run the duplicate-PK detection query once. Returns a pretty-printed sample
/// of any duplicate composite keys, or `None` when every PK is unique.
async fn scan_for_duplicate_pks(
    ctx: &SessionContext,
    table_name: &str,
) -> DFResult<Option<String>> {
    let sql = format!(
        "SELECT k1, k2, COUNT(*) AS dup_count FROM {table_name} \
         GROUP BY k1, k2 HAVING COUNT(*) > 1 ORDER BY dup_count DESC LIMIT 10"
    );
    let batches = ctx.sql(&sql).await?.collect().await?;
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if rows == 0 {
        return Ok(None);
    }
    Ok(Some(
        arrow::util::pretty::pretty_format_batches(&batches)?.to_string(),
    ))
}

/// Spawns a writer that continuously upserts a small hot keyset and several
/// scanners that poll for duplicate PKs. Fails on the first duplicate observed.
async fn assert_no_duplicate_pk_under_concurrent_upserts(
    fixture: TestFixture,
    inline_max_rows: usize,
    table_name: &str,
) -> TestResult<()> {
    const NUM_KEYS: i64 = 256;
    const NUM_WRITERS: i64 = 1;
    const NUM_SCANNERS: usize = 8;
    // A regressed publish surfaces a duplicate within the first second under this
    // contention; 5s keeps a healthy safety margin while bounding CI time. A
    // shorter run can only reduce detection power, never cause a false failure.
    // Scalable via `CAYENNE_PROPTEST_OPS_SCALE` (see `common::env_scale`) for a
    // lighter per-PR pass or a deeper nightly run; floored at 500ms.
    let deadline = Duration::from_secs(5)
        .mul_f64(common::env_scale("CAYENNE_PROPTEST_OPS_SCALE"))
        .max(Duration::from_millis(500));

    let schema = composite_pk_schema();
    let vortex_config = cayenne::metadata::VortexConfig {
        inline_max_rows,
        ..cayenne::metadata::VortexConfig::default()
    };
    let (table, ctx) = setup_table_with_config(
        &fixture,
        table_name,
        Arc::clone(&schema),
        vec!["k1".into(), "k2".into()],
        vortex_config,
    )
    .await?;

    // Seed every key once so the keyset is fully live before concurrency starts.
    for key in 0..NUM_KEYS {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![key])),
                Arc::new(Int64Array::from(vec![0])),
                Arc::new(Int64Array::from(vec![0])),
            ],
        )?;
        insert_batch(&table, batch).await?;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let duplicate_sample = Arc::new(std::sync::Mutex::new(None::<String>));

    // The writer upserts one hot key per commit, cycling through the keyset to
    // maximise the rate of new-snapshot publishes (and protected-snapshot churn)
    // while scanners are mid-plan.
    let mut writers =
        Vec::with_capacity(usize::try_from(NUM_WRITERS).expect("NUM_WRITERS fits in usize"));
    for writer_id in 0..NUM_WRITERS {
        let table = Arc::clone(&table);
        let schema = Arc::clone(&schema);
        let stop = Arc::clone(&stop);
        writers.push(tokio::spawn(async move {
            let start = Instant::now();
            let mut round: i64 = 1;
            while !stop.load(Ordering::Relaxed) && start.elapsed() < deadline {
                let key = (writer_id + round * NUM_WRITERS) % NUM_KEYS;
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(vec![key])),
                        Arc::new(Int64Array::from(vec![0])),
                        Arc::new(Int64Array::from(vec![round])),
                    ],
                )
                .expect("build upsert batch");
                common::insert_batch(&table, batch)
                    .await
                    .expect("upsert hot key");
                round += 1;
            }
            // Signal scanners to wind down once the writers are finished.
            stop.store(true, Ordering::Relaxed);
        }));
    }

    // Scanners: poll for duplicate PKs; record the first hit and stop everyone.
    let mut scanners = Vec::with_capacity(NUM_SCANNERS);
    for _ in 0..NUM_SCANNERS {
        let ctx = ctx.clone();
        let stop = Arc::clone(&stop);
        let duplicate_sample = Arc::clone(&duplicate_sample);
        let table_name = table_name.to_string();
        scanners.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                if let Some(sample) = scan_for_duplicate_pks(&ctx, &table_name)
                    .await
                    .expect("duplicate-detection scan")
                {
                    *duplicate_sample.lock().expect("lock duplicate sample") = Some(sample);
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                tokio::task::yield_now().await;
            }
        }));
    }

    for writer in writers {
        writer.await.expect("writer task");
    }
    for scanner in scanners {
        scanner.await.expect("scanner task");
    }

    let mut detected = duplicate_sample
        .lock()
        .expect("lock duplicate sample")
        .take();

    // Final deterministic check on the resting state: even if every scanner
    // happened to miss a transient duplicate while writers were running, the
    // table must contain no duplicate PKs once all writers have stopped. This
    // makes the assertion hold over the resulting state, not just the sampled
    // windows.
    if detected.is_none() {
        detected = scan_for_duplicate_pks(&ctx, table_name).await?;
    }
    assert!(
        detected.is_none(),
        "concurrent upsert/scan produced a duplicate primary key with inline_max_rows={inline_max_rows}; offending keys:\n{}",
        detected.unwrap_or_default()
    );

    Ok(())
}

#[test_log::test(tokio::test(flavor = "multi_thread", worker_threads = 8))]
async fn test_concurrent_upsert_scan_no_duplicate_pk_no_inline_on_data_store() -> TestResult<()> {
    common::run_with_backend(common::BackendType::for_data_store(), |fixture| {
        assert_no_duplicate_pk_under_concurrent_upserts(
            fixture,
            0,
            "concurrent_upsert_scan_no_inline",
        )
    })
    .await
}

#[test_log::test(tokio::test(flavor = "multi_thread", worker_threads = 8))]
async fn test_concurrent_upsert_scan_no_duplicate_pk_inline_on_data_store() -> TestResult<()> {
    common::run_with_backend(common::BackendType::for_data_store(), |fixture| {
        assert_no_duplicate_pk_under_concurrent_upserts(
            fixture,
            DEFAULT_INLINE_MAX_ROWS,
            "concurrent_upsert_scan_inline",
        )
    })
    .await
}

// =============================================================================
// On the object-native metastore a small upsert that supersedes an inline row is
// staged instead of inlined (rewriting inline rows loads every inline tombstone),
// inside a same-record scope with an unpublished write and outside any scope.
// =============================================================================

async fn test_scope_with_unpublished_change_stages_inline_supersede_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    let name = "scope_stage_supersede";
    let (table, ctx) = setup_table(&fixture, name, simple_schema(), vec!["id".into()]).await?;
    let write = |rows: Vec<(i64, i64)>| {
        let schema = simple_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("valid batch");
        let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter([Ok(batch)]),
            ),
        );
        stream
    };

    // Outside any scope: two inline rows, published at once.
    let first = table
        .write_cdc_append_stream(write(vec![(1, 10), (2, 20)]), &ctx.task_ctx())
        .await?;
    first.finish().await?;

    let (result, after_commit) = cayenne::catalog::with_same_record_commits(async {
        // An unpublished inline write of the scope, then an upsert of inline row 1.
        let a = table
            .write_cdc_append_stream(write(vec![(3, 30)]), &ctx.task_ctx())
            .await?;
        a.finish().await?;
        let b = table
            .write_cdc_append_stream(write(vec![(1, 11)]), &ctx.task_ctx())
            .await?;
        // An inlined write completes at once; a staged one has a finalize left.
        let staged = b.has_pending_finalize();
        b.finish().await?;
        TestResult::Ok(staged)
    })
    .await;
    let superseding_write_staged = result?;
    table.catalog().commit_pending_for(table.table_id()).await?;
    after_commit.run().await;

    let rows: Vec<i64> = {
        let df = ctx
            .sql(&format!("SELECT id, value FROM {name} ORDER BY id"))
            .await?;
        let mut out = Vec::new();
        for b in df.collect().await? {
            let ids = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id");
            let vals = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value");
            out.extend((0..b.num_rows()).flat_map(|i| [ids.value(i), vals.value(i)]));
        }
        out
    };
    assert_eq!(
        rows,
        vec![1, 11, 2, 20, 3, 30],
        "final rows (id, value pairs)"
    );
    assert!(
        superseding_write_staged,
        "the superseding upsert is staged, not inlined"
    );
    Ok(())
}

#[test]
fn test_scope_with_unpublished_change_stages_inline_supersede() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_scope_with_unpublished_change_stages_inline_supersede_impl,
    )
}

async fn test_object_native_stages_inline_supersede_outside_scope_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    let name = "stage_supersede_no_scope";
    let (table, ctx) = setup_table(&fixture, name, simple_schema(), vec!["id".into()]).await?;
    let write = |rows: Vec<(i64, i64)>| {
        let schema = simple_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("valid batch");
        let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter([Ok(batch)]),
            ),
        );
        stream
    };

    let first = table
        .write_cdc_append_stream(write(vec![(1, 10), (2, 20)]), &ctx.task_ctx())
        .await?;
    first.finish().await?;
    let second = table
        .write_cdc_append_stream(write(vec![(1, 11)]), &ctx.task_ctx())
        .await?;
    let superseding_write_staged = second.has_pending_finalize();
    second.finish().await?;

    let df = ctx
        .sql(&format!("SELECT id, value FROM {name} ORDER BY id"))
        .await?;
    let mut rows = Vec::new();
    for b in df.collect().await? {
        let ids = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id");
        let vals = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value");
        rows.extend((0..b.num_rows()).flat_map(|i| [ids.value(i), vals.value(i)]));
    }
    assert_eq!(rows, vec![1, 11, 2, 20], "final rows (id, value pairs)");
    assert!(
        superseding_write_staged,
        "the superseding upsert is staged, not inlined"
    );
    Ok(())
}

#[test]
fn test_object_native_stages_inline_supersede_outside_scope() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_object_native_stages_inline_supersede_outside_scope_impl,
    )
}

// =============================================================================
// Bloom conflict routing writes inline tombstones only for physical inline keys
// =============================================================================

async fn test_bloom_inline_tombstone_membership_survives_checkpoint_and_reopen_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    const TABLE: &str = "bloom_inline_membership";
    const INLINE_KEY: i64 = -2;
    const OTHER_INLINE_KEY: i64 = -1;
    const FILE_UPSERTS: i64 = 128;

    let schema = simple_schema();
    let config = cayenne::metadata::VortexConfig {
        // A zero-byte exact-keyset budget forces the production Bloom fallback.
        pk_keyset_cache_mb: Some(0),
        // What the accelerator sets for tables in the object-native location.
        cdc_durability: cayenne::metadata::CdcDurability::File,
        ..cayenne::metadata::VortexConfig::default()
    };
    let (table, ctx) = setup_table_with_config(
        &fixture,
        TABLE,
        Arc::clone(&schema),
        vec!["id".into()],
        config,
    )
    .await?;

    // Establish a tiny physical inline corpus before the large file write.
    insert_batch(
        &table,
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![INLINE_KEY, OTHER_INLINE_KEY])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )?,
    )
    .await?;

    let file_rows = i64::try_from(DEFAULT_INLINE_MAX_ROWS)? + 1;
    let file_ids: Vec<i64> = (0..file_rows).collect();
    insert_batch(
        &table,
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(file_ids.clone())),
                Arc::new(Int64Array::from(
                    file_ids.iter().map(|id| id * 10).collect::<Vec<_>>(),
                )),
            ],
        )?,
    )
    .await?;

    // Every file key is a Bloom hit and therefore enters both validation lists;
    // only INLINE_KEY is physically present in the inline corpus.
    let mut upsert_ids: Vec<i64> = (0..FILE_UPSERTS).collect();
    upsert_ids.push(INLINE_KEY);
    insert_batch(
        &table,
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(upsert_ids.clone())),
                Arc::new(Int64Array::from(
                    upsert_ids.iter().map(|id| 100_000 + id).collect::<Vec<_>>(),
                )),
            ],
        )?,
    )
    .await?;

    let table_id = table.table_id().to_string();
    let tombstones = fixture.catalog.get_inlined_deletes(&table_id).await?;
    assert_eq!(tombstones.len(), 1, "one upsert writes one tombstone row");
    assert_eq!(
        tombstones[0].delete_count, 1,
        "only the physical inline key is tombstoned"
    );
    let mut expected_payload = vec![0];
    expected_payload.extend_from_slice(&INLINE_KEY.to_be_bytes());
    assert_eq!(
        tombstones[0].delete_ipc, expected_payload,
        "the tombstone contains exactly the inline key"
    );

    let expected_rows = || {
        let mut rows = vec![(INLINE_KEY, 100_000 + INLINE_KEY), (OTHER_INLINE_KEY, 20)];
        rows.extend((0..file_rows).map(|id| {
            let value = if id < FILE_UPSERTS {
                100_000 + id
            } else {
                id * 10
            };
            (id, value)
        }));
        rows
    };
    assert_eq!(query_rows(&ctx, TABLE).await?, expected_rows());

    table.checkpoint_inlined_data().await?;
    assert_eq!(query_rows(&ctx, TABLE).await?, expected_rows());
    assert!(
        fixture
            .catalog
            .get_inlined_deletes(&table_id)
            .await?
            .is_empty(),
        "the checkpoint clears the applied inline tombstone"
    );

    let reopened_ctx = SessionContext::new();
    let reopened = fixture
        .data_store
        .open(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            reopened_ctx.runtime_env(),
            TABLE,
        )
        .await?;
    reopened_ctx.register_table(TABLE, Arc::new(reopened) as Arc<dyn TableProvider>)?;
    assert_eq!(query_rows(&reopened_ctx, TABLE).await?, expected_rows());
    Ok(())
}

#[test]
fn test_bloom_inline_tombstone_membership_survives_checkpoint_and_reopen() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_bloom_inline_tombstone_membership_survives_checkpoint_and_reopen_impl,
    )
}

async fn test_same_scope_unpublished_inline_key_stays_in_tombstone_membership_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    const TABLE: &str = "same_scope_inline_membership";
    let config = cayenne::metadata::VortexConfig {
        pk_keyset_cache_mb: Some(0),
        // What the accelerator sets for tables in the object-native location.
        cdc_durability: cayenne::metadata::CdcDurability::File,
        ..cayenne::metadata::VortexConfig::default()
    };
    let (table, ctx) =
        setup_table_with_config(&fixture, TABLE, simple_schema(), vec!["id".into()], config)
            .await?;

    let (result, after_commit) = cayenne::catalog::with_same_record_commits(async {
        let first = table
            .write_cdc_append_stream(cdc_stream(&[(7, 70)]), &ctx.task_ctx())
            .await?;
        first.finish().await?;

        // The first row is durable in the scope's buffered catalog transaction,
        // but its publish (and published_inlined_seq advance) has not run.
        let replacement = table
            .write_cdc_append_stream(cdc_stream(&[(7, 700)]), &ctx.task_ctx())
            .await?;
        let staged = replacement.has_pending_finalize();
        replacement.finish().await?;
        TestResult::Ok(staged)
    })
    .await;
    assert!(
        result?,
        "the unpublished inline key forces staged supersede"
    );

    table.catalog().commit_pending_for(table.table_id()).await?;
    let tombstones = fixture
        .catalog
        .get_inlined_deletes(table.table_id())
        .await?;
    assert_eq!(tombstones.len(), 1, "one buffered tombstone commits");
    assert_eq!(tombstones[0].delete_count, 1);
    let mut expected_payload = vec![0];
    expected_payload.extend_from_slice(&7_i64.to_be_bytes());
    assert_eq!(tombstones[0].delete_ipc, expected_payload);

    after_commit.run().await;
    assert_eq!(query_rows(&ctx, TABLE).await?, vec![(7, 700)]);
    Ok(())
}

#[test]
fn test_same_scope_unpublished_inline_key_stays_in_tombstone_membership() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_same_scope_unpublished_inline_key_stays_in_tombstone_membership_impl,
    )
}

/// Composite keys are compared as encoded row bytes, not as `i64`.
async fn test_bloom_inline_tombstone_membership_composite_key_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    const TABLE: &str = "bloom_inline_membership_composite";
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let batch = |rows: &[(i64, i64, i64)]| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
    };
    let config = cayenne::metadata::VortexConfig {
        pk_keyset_cache_mb: Some(0),
        // What the accelerator sets for tables in the object-native location.
        cdc_durability: cayenne::metadata::CdcDurability::File,
        ..cayenne::metadata::VortexConfig::default()
    };
    let (table, ctx) = setup_table_with_config(
        &fixture,
        TABLE,
        Arc::clone(&schema),
        vec!["a".into(), "b".into()],
        config,
    )
    .await?;

    insert_batch(&table, batch(&[(-1, 1, 10), (-1, 2, 20)])?).await?;
    let file_rows = i64::try_from(DEFAULT_INLINE_MAX_ROWS)? + 1;
    let rows: Vec<_> = (0..file_rows).map(|i| (i, 1, i)).collect();
    insert_batch(&table, batch(&rows)?).await?;

    let mut upsert: Vec<_> = (0..128).map(|i| (i, 1, 100_000 + i)).collect();
    upsert.push((-1, 2, 200));
    insert_batch(&table, batch(&upsert)?).await?;

    let tombstones = fixture
        .catalog
        .get_inlined_deletes(table.table_id())
        .await?;
    assert_eq!(
        tombstones.iter().map(|t| t.delete_count).sum::<i64>(),
        1,
        "only the inline key is tombstoned"
    );

    let mut expected = vec![10, 200];
    expected.extend((0..file_rows).map(|i| if i < 128 { 100_000 + i } else { i }));
    let sql = format!("SELECT value FROM {TABLE} ORDER BY a, b");
    assert_eq!(query_value(&ctx, &sql).await?, expected);
    table.checkpoint_inlined_data().await?;
    assert_eq!(query_value(&ctx, &sql).await?, expected);
    Ok(())
}

#[test]
fn test_bloom_inline_tombstone_membership_composite_key() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_bloom_inline_tombstone_membership_composite_key_impl,
    )
}

/// A change-stream write of another same-record scope, committed but not yet
/// published, holds an inline copy of a key the view readers see does not
/// show. An upsert of that key outside the scope must still tombstone it
/// inline, or the scope's row stays visible beside the replacement.
async fn test_other_scope_held_publish_keeps_inline_tombstone_keys_impl(
    fixture: TestFixture,
) -> TestResult<()> {
    const TABLE: &str = "other_scope_inline_membership";
    const KEY: i64 = 5;
    let config = cayenne::metadata::VortexConfig {
        // A zero-byte exact-keyset budget forces the production Bloom fallback.
        pk_keyset_cache_mb: Some(0),
        // What the accelerator sets for tables in the object-native location.
        cdc_durability: cayenne::metadata::CdcDurability::File,
        ..cayenne::metadata::VortexConfig::default()
    };
    let (table, ctx) =
        setup_table_with_config(&fixture, TABLE, simple_schema(), vec!["id".into()], config)
            .await?;

    let file_rows = i64::try_from(DEFAULT_INLINE_MAX_ROWS)? + 1;
    let file_ids: Vec<(i64, i64)> = (0..file_rows).map(|id| (id, id * 10)).collect();
    table
        .write_cdc_append_stream(cdc_stream(&file_ids), &ctx.task_ctx())
        .await?
        .finish()
        .await?;

    // The scope upserts the file row KEY: the replacement is stored inline and
    // its publish waits for the scope's owner.
    let (result, after_commit) = cayenne::catalog::with_same_record_commits(async {
        let write = table
            .write_cdc_append_stream(cdc_stream(&[(KEY, 555)]), &ctx.task_ctx())
            .await?;
        let staged = write.has_pending_finalize();
        write.finish().await?;
        TestResult::Ok(staged)
    })
    .await;
    assert!(!result?, "the scope's replacement is stored inline");
    table.catalog().commit_pending_for(table.table_id()).await?;
    let key_sql = format!("SELECT value FROM {TABLE} WHERE id = {KEY}");
    // Readers still see the file row: the scope's replacement is unpublished.
    assert_eq!(query_value(&ctx, &key_sql).await?, vec![50]);

    // Outside the scope, a write too large to inline upserts every file row,
    // KEY included. KEY is a Bloom hit, so it is a candidate inline tombstone
    // key, and the view readers see does not hold the scope's inline copy.
    let upserts: Vec<(i64, i64)> = (0..file_rows).map(|id| (id, 100_000 + id)).collect();
    let outside = tokio::time::timeout(
        Duration::from_secs(60),
        table.write_cdc_append_stream(cdc_stream(&upserts), &ctx.task_ctx()),
    )
    .await
    .expect("the outside write stages without waiting for the scope's publish")?;
    assert!(
        outside.has_pending_finalize(),
        "the outside write is staged"
    );

    after_commit.run().await;
    // This scan caches the scope's row in the inline view. The outside write's
    // file deletes do not reach a cached inline row; only its inline tombstone
    // removes it.
    assert_eq!(
        query_value(&ctx, &key_sql).await?,
        vec![555],
        "the scope's replacement is visible once it publishes"
    );
    tokio::time::timeout(Duration::from_secs(60), outside.finish())
        .await
        .expect("the outside write publishes after the scope's publish")?;

    let expected: Vec<(i64, i64)> = (0..file_rows).map(|id| (id, 100_000 + id)).collect();
    assert_eq!(query_rows(&ctx, TABLE).await?, expected);
    table.checkpoint_inlined_data().await?;
    assert_eq!(query_rows(&ctx, TABLE).await?, expected);
    Ok(())
}

#[test]
fn test_other_scope_held_publish_keeps_inline_tombstone_keys() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_other_scope_held_publish_keeps_inline_tombstone_keys_impl,
    )
}
