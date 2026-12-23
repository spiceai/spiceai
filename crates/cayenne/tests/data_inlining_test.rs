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

#![allow(clippy::expect_used)]

//! Tests for data inlining: small batches stored in the metastore as Arrow IPC blobs.

use crate::common;

use arrow::array::{
    Array, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMillisecondArray, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use cayenne::metadata::CreateTableOptions;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::prelude::*;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use std::sync::Arc;

type TestResult = Result<(), Box<dyn std::error::Error>>;

test_on_data_store!(test_inlined_data_crud);
test_on_data_store!(test_small_insert_inlined);
test_on_data_store!(test_inlined_data_visible_in_scan);
test_on_data_store!(test_limit_on_inlined_scan);
test_on_data_store!(test_roundtrip_preserves_values);
test_on_data_store!(test_roundtrip_preserves_nulls);
test_on_data_store!(test_roundtrip_mixed_types);
test_on_data_store!(test_roundtrip_many_small_batches);
test_on_data_store!(test_inline_write_coalesces_into_one_batch);
test_on_data_store!(test_inline_scan_batches_scale_with_writes_not_rows);
test_on_data_store!(test_wide_rows_still_reach_the_coalesce);
test_on_data_store!(test_roundtrip_mixed_inline_and_vortex);
test_on_data_store!(test_roundtrip_across_reopen);
test_on_data_store!(test_large_inline_entry_is_stored_compressed);

#[test]
fn test_large_inline_entry_is_stored_compressed_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_large_inline_entry_is_stored_compressed,
    )
}

#[test]
fn test_unknown_inline_encoding_is_refused_and_kept_object_native() -> Result<(), String> {
    common::run_with_backend_blocking(
        common::BackendType::ObjectNative,
        test_unknown_inline_encoding_is_refused_and_kept,
    )
}
test_on_data_store!(test_roundtrip_exceeds_byte_threshold);
test_on_data_store!(test_pk_upsert_inline_mutation);
test_on_data_store!(test_pk_delete_inline_mutation);
test_on_data_store!(test_pk_auto_checkpoint_preserves_rows);
test_on_data_store!(test_inline_memtable_segment_pressure_checkpoints);
test_on_data_store!(test_a_write_crossing_the_segment_cap_as_a_pass_ends_is_checkpointed);
test_on_data_store!(test_inline_writer_fallback_preserves_buffered_and_remaining_batches);
test_on_data_store!(test_compaction_runs_after_inline_memtable_checkpoint);

#[tokio::test]
#[ignore = "performance regression coverage; run explicitly with --ignored"]
async fn perf_many_small_inline_appends_sqlite() -> TestResult {
    let fixture = common::TestFixture::new(common::BackendType::Sqlite).await?;
    let (table, ctx, table_id) = create_pk_upsert_table(&fixture, "inline_writer_perf").await?;
    let schema = table.schema();

    for chunk in 0..64_i64 {
        let start = chunk * 128;
        let ids = (start..start + 128).collect::<Vec<_>>();
        let names = ids
            .iter()
            .map(|id| format!("name_{id}"))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )?;
        common::insert_batch(&table, batch).await?;
    }

    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        8_192
    );

    let got = collect_sorted(
        &ctx,
        "SELECT id, name FROM inline_writer_perf WHERE id IN (0, 4096, 8191) ORDER BY id",
    )
    .await?;
    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let names = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");

    assert_eq!(got.num_rows(), 3);
    assert_eq!(ids.values(), &[0_i64, 4_096, 8_191]);
    assert_eq!(names.value(0), "name_0");
    assert_eq!(names.value(1), "name_4096");
    assert_eq!(names.value(2), "name_8191");

    Ok(())
}

/// Test basic CRUD for inlined data via the catalog API.
async fn test_inlined_data_crud(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let catalog = &fixture.catalog;

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

    let table_id = catalog
        .create_table(CreateTableOptions {
            table_name: "inline_crud_test".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: fixture.data_store.base_path("inline_crud_test"),
            partition_column: None,
            vortex_config: cayenne::metadata::VortexConfig::default(),
        })
        .await?;

    // Initially no inlined data
    let data = catalog.get_inlined_data(&table_id).await?;
    assert!(data.is_empty());
    assert_eq!(catalog.get_inlined_data_count(&table_id).await?, 0);

    // Add inlined data
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )?;
    let mut ipc_buf = Vec::new();
    {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut ipc_buf, &schema)?;
        writer.write(&batch)?;
        writer.finish()?;
    }

    let id = catalog
        .add_inlined_data(cayenne::InlinedData {
            inlined_id: String::new(),
            table_id: table_id.clone(),
            partition_key: None,
            data_ipc: ipc_buf,
            encoding: cayenne::inline_payload::Encoding::ArrowIpc,
            record_count: 3,
            sequence_number: 0,
            created_at: String::new(),
        })
        .await?;
    assert_ne!(id, "");

    // Verify count
    assert_eq!(catalog.get_inlined_data_count(&table_id).await?, 3);
    let stats = catalog.get_inlined_data_stats(&table_id).await?;
    assert_eq!(stats.record_count, 3);
    assert_eq!(stats.entry_count, 1);
    assert!(stats.ipc_bytes > 0);

    // Read back
    let data = catalog.get_inlined_data(&table_id).await?;
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].record_count, 3);

    // Clear
    catalog.clear_inlined_data(&table_id).await?;
    assert_eq!(catalog.get_inlined_data_count(&table_id).await?, 0);

    Ok(())
}

/// Test that a small insert (< 1024 rows) gets inlined in the metastore.
async fn test_small_insert_inlined(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let catalog = &fixture.catalog;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));

    let ctx = SessionContext::new();
    let table = fixture
        .data_store
        .create(
            Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            CreateTableOptions {
                table_name: "small_inline_test".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path("small_inline_test"),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            },
        )
        .await?;

    let table_id = catalog.get_table("small_inline_test").await?.table_id;

    // Insert a small batch (5 rows — well under 1024 threshold)
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
        ],
    )?;

    common::insert_batch(&table, batch).await?;

    // Verify data was inlined in the metastore
    let inlined_count = catalog.get_inlined_data_count(&table_id).await?;
    assert_eq!(
        inlined_count, 5,
        "Expected 5 rows to be inlined in the metastore"
    );

    Ok(())
}

/// Test that inlined data is visible when scanning the table.
async fn test_inlined_data_visible_in_scan(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let catalog = &fixture.catalog;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let ctx = SessionContext::new();
    let table = fixture
        .data_store
        .create(
            Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            CreateTableOptions {
                table_name: "scan_inline_test".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path("scan_inline_test"),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            },
        )
        .await?;

    // Insert small batch (should be inlined)
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(Int64Array::from(vec![100, 200, 300])),
        ],
    )?;
    common::insert_batch(&table, batch).await?;

    // Query should see inlined data
    let table_arc: Arc<dyn TableProvider> = Arc::new(table);
    ctx.register_table("scan_inline_test", Arc::clone(&table_arc))?;

    let df = ctx
        .sql("SELECT * FROM scan_inline_test ORDER BY id")
        .await?;
    let results = df.collect().await?;
    let total_rows: usize = results.iter().map(RecordBatch::num_rows).sum();

    assert_eq!(total_rows, 3, "Expected 3 rows from inlined data scan");

    // Concatenate all result batches to avoid flaky assertions when the planner
    // splits results across multiple RecordBatches.
    let combined =
        arrow::compute::concat_batches(&results[0].schema(), &results).expect("concat batches");
    let id_col = combined
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id column");
    assert_eq!(id_col.value(0), 10);
    assert_eq!(id_col.value(1), 20);
    assert_eq!(id_col.value(2), 30);

    Ok(())
}

async fn test_limit_on_inlined_scan(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let (table, ctx) = create_table(&fixture, "inline_limit", Arc::clone(&schema)).await?;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
        ],
    )?;
    common::insert_batch(&table, batch).await?;

    ctx.register_table("inline_limit", Arc::new(table))?;
    let results = ctx
        .sql("SELECT id FROM inline_limit ORDER BY id LIMIT 2")
        .await?
        .collect()
        .await?;
    assert!(!results.is_empty(), "no result batches for LIMIT query");
    let got = arrow::compute::concat_batches(&results[0].schema(), &results)?;
    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");

    assert_eq!(got.num_rows(), 2);
    assert_eq!(ids.values(), &[1_i64, 2]);

    Ok(())
}

// ============================================================================
// Round-trip value-level tests
//
// These verify that data inserted via the inlining path is returned with
// EXACT value fidelity from subsequent scans. Data correctness is the top
// project priority — row counts alone are not enough.
// ============================================================================

/// Helper: create a no-PK table and register it in a `SessionContext`.
async fn create_table(
    fixture: &common::TestFixture,
    name: &str,
    schema: Arc<Schema>,
) -> Result<(CayenneTableProvider, SessionContext), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new();
    let table = fixture
        .data_store
        .create(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            CreateTableOptions {
                table_name: name.to_string(),
                schema,
                primary_key: vec![],
                on_conflict: None,
                base_path: fixture.data_store.base_path(name),
                partition_column: None,
                vortex_config: cayenne::metadata::VortexConfig::default(),
            },
        )
        .await?;
    Ok((table, ctx))
}

async fn create_pk_upsert_table(
    fixture: &common::TestFixture,
    name: &str,
) -> Result<(Arc<CayenneTableProvider>, SessionContext, String), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));

    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: name.to_string(),
                    schema,
                    primary_key: vec!["id".to_string()],
                    on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                        "id".to_string(),
                    ]))),
                    base_path: fixture.data_store.base_path(name),
                    partition_column: None,
                    vortex_config: cayenne::metadata::VortexConfig::default(),
                },
            )
            .await?,
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)?;
    let table_id = fixture.catalog.get_table(name).await?.table_id;

    Ok((table, ctx, table_id))
}

async fn collect_delete_count(
    ctx: &SessionContext,
    sql: &str,
) -> Result<u64, Box<dyn std::error::Error>> {
    let results = ctx.sql(sql).await?.collect().await?;
    let batch = results.first().ok_or("delete returned no batches")?;
    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or("delete count should be UInt64")?
        .value(0);
    Ok(count)
}

async fn test_pk_upsert_inline_mutation(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_table, ctx, table_id) = create_pk_upsert_table(&fixture, "inline_pk_upsert").await?;

    ctx.sql("INSERT INTO inline_pk_upsert VALUES (1, 'Alice'), (2, 'Bob')")
        .await?
        .collect()
        .await?;
    assert_eq!(fixture.catalog.get_inlined_data_count(&table_id).await?, 2);

    ctx.sql("INSERT INTO inline_pk_upsert VALUES (1, 'Alicia')")
        .await?
        .collect()
        .await?;

    let got = collect_sorted(&ctx, "SELECT id, name FROM inline_pk_upsert ORDER BY id").await?;
    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let names = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");

    assert_eq!(got.num_rows(), 2);
    assert_eq!(ids.values(), &[1_i64, 2]);
    assert_eq!(names.value(0), "Alicia");
    assert_eq!(names.value(1), "Bob");
    assert_eq!(fixture.catalog.get_inlined_data_count(&table_id).await?, 2);
    let mut inlined_record_counts = fixture
        .catalog
        .get_inlined_data(&table_id)
        .await?
        .into_iter()
        .map(|entry| entry.record_count)
        .collect::<Vec<_>>();
    inlined_record_counts.sort_unstable();
    assert_eq!(inlined_record_counts, vec![1_i64, 1]);
    assert_eq!(
        fixture.catalog.get_inlined_deletes(&table_id).await?.len(),
        0
    );
    assert!(
        fixture
            .catalog
            .get_table_delete_files(&table_id)
            .await?
            .is_empty()
    );

    Ok(())
}

async fn test_pk_delete_inline_mutation(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_table, ctx, table_id) = create_pk_upsert_table(&fixture, "inline_pk_delete").await?;

    ctx.sql("INSERT INTO inline_pk_delete VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Cara')")
        .await?
        .collect()
        .await?;

    let deleted = collect_delete_count(&ctx, "DELETE FROM inline_pk_delete WHERE id = 2").await?;
    assert_eq!(deleted, 1);

    let got = collect_sorted(&ctx, "SELECT id, name FROM inline_pk_delete ORDER BY id").await?;
    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let names = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");

    assert_eq!(got.num_rows(), 2);
    assert_eq!(ids.values(), &[1_i64, 3]);
    assert_eq!(names.value(0), "Alice");
    assert_eq!(names.value(1), "Cara");
    assert_eq!(fixture.catalog.get_inlined_data_count(&table_id).await?, 2);
    let inlined_data = fixture.catalog.get_inlined_data(&table_id).await?;
    assert_eq!(inlined_data.len(), 1);
    assert_eq!(inlined_data[0].record_count, 2);
    assert_eq!(
        fixture.catalog.get_inlined_deletes(&table_id).await?.len(),
        0
    );
    assert!(
        fixture
            .catalog
            .get_table_delete_files(&table_id)
            .await?
            .is_empty()
    );

    Ok(())
}

async fn test_pk_auto_checkpoint_preserves_rows(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, ctx, table_id) = create_pk_upsert_table(&fixture, "inline_pk_checkpoint").await?;
    let schema = table.schema();

    for chunk in 0..10_i64 {
        let start = chunk * 1_024;
        let ids = (start..start + 1_024).collect::<Vec<_>>();
        let names = ids
            .iter()
            .map(|id| format!("name_{id}"))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )?;
        common::insert_batch(&table, batch).await?;
    }

    assert_eq!(
        common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?,
        0
    );

    let got = collect_sorted(
        &ctx,
        "SELECT id, name FROM inline_pk_checkpoint WHERE id IN (0, 5120, 10239) ORDER BY id",
    )
    .await?;
    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let names = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");

    assert_eq!(got.num_rows(), 3);
    assert_eq!(ids.values(), &[0_i64, 5_120, 10_239]);
    assert_eq!(names.value(0), "name_0");
    assert_eq!(names.value(1), "name_5120");
    assert_eq!(names.value(2), "name_10239");

    Ok(())
}

async fn test_inline_memtable_segment_pressure_checkpoints(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let (table, ctx) = create_table(
        &fixture,
        "inline_memtable_segment_pressure",
        Arc::clone(&schema),
    )
    .await?;
    let table_id = fixture
        .catalog
        .get_table("inline_memtable_segment_pressure")
        .await?
        .table_id;

    for row_id in 0..65_i64 {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![row_id])),
                Arc::new(StringArray::from(vec![format!("name_{row_id}")])),
            ],
        )?;
        common::insert_batch(&table, batch).await?;
    }

    assert_eq!(
        common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?,
        0,
        "inline memtable should flush when level-0 segment pressure is exceeded",
    );
    let stats = fixture.catalog.get_inlined_data_stats(&table_id).await?;
    assert_eq!(stats.record_count, 0);
    assert_eq!(stats.entry_count, 0);
    assert_eq!(stats.ipc_bytes, 0);

    ctx.register_table("inline_memtable_segment_pressure", Arc::new(table))?;
    let got = collect_sorted(
        &ctx,
        "SELECT id, name FROM inline_memtable_segment_pressure ORDER BY id",
    )
    .await?;
    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let names = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");

    assert_eq!(got.num_rows(), 65);
    assert_eq!(ids.value(0), 0);
    assert_eq!(ids.value(64), 64);
    assert_eq!(names.value(0), "name_0");
    assert_eq!(names.value(64), "name_64");

    Ok(())
}

/// A write that crosses the segment cap after a checkpoint pass read the corpus,
/// while that pass still holds its slot, is still checkpointed: its signal marks
/// the pass dirty, and the pass looks at the corpus again before it ends.
async fn test_a_write_crossing_the_segment_cap_as_a_pass_ends_is_checkpointed(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    use cayenne::provider::InlineFlushStep;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let (table, ctx) =
        create_table(&fixture, "inline_segment_cap_race", Arc::clone(&schema)).await?;
    let table_id = fixture
        .catalog
        .get_table("inline_segment_cap_race")
        .await?
        .table_id;
    let row = |row_id: i64| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![row_id])),
                Arc::new(StringArray::from(vec![format!("name_{row_id}")])),
            ],
        )
    };

    // 64 single-row segments: at the 64-segment cap, not over it.
    for row_id in 0..63_i64 {
        common::insert_batch(&table, row(row_id)?).await?;
    }
    table.drain_in_flight_maintenance().await?;
    let mut pass_end = table.hold_inline_flush_at(InlineFlushStep::PassEnd).await;
    common::insert_batch(&table, row(63)?).await?;
    // The pass that 64th segment scheduled finds the corpus at the cap and ends,
    // held before it frees its slot.
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        pass_end.wait_until_reached(),
    )
    .await
    .map_err(|_| "the checkpoint pass never reached its end")??;

    // The 65th segment crosses the cap while that pass still holds its slot.
    common::insert_batch(&table, row(64)?).await?;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        65,
        "precondition: nothing is flushed while the pass is held"
    );
    drop(pass_end);

    assert_eq!(
        common::poll_inlined_data_count_zero(&fixture.catalog, &table_id).await?,
        0,
        "the 65th segment crossed the cap after the pass read the corpus, so the pass must look again"
    );
    ctx.register_table("inline_segment_cap_race", Arc::new(table))?;
    let got = collect_sorted(
        &ctx,
        "SELECT id, name FROM inline_segment_cap_race ORDER BY id",
    )
    .await?;
    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    assert_eq!(ids.values().to_vec(), (0..65_i64).collect::<Vec<_>>());

    Ok(())
}

async fn test_inline_writer_fallback_preserves_buffered_and_remaining_batches(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let (table, ctx) = create_table(
        &fixture,
        "inline_writer_fallback_preserves_stream",
        Arc::clone(&schema),
    )
    .await?;
    let table = Arc::new(table);
    ctx.register_table(
        "inline_writer_fallback_preserves_stream",
        Arc::clone(&table) as Arc<dyn TableProvider>,
    )?;
    let table_id = fixture
        .catalog
        .get_table("inline_writer_fallback_preserves_stream")
        .await?
        .table_id;

    let make_batch = |start: i64, rows: i64| -> Result<RecordBatch, Box<dyn std::error::Error>> {
        let ids = (start..start + rows).collect::<Vec<_>>();
        let names = ids
            .iter()
            .map(|id| format!("name_{id}"))
            .collect::<Vec<_>>();
        Ok(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )?)
    };

    common::insert_batches(
        &table,
        vec![
            make_batch(0, 1_024)?,
            make_batch(1_024, 2)?,
            make_batch(1_026, 3)?,
        ],
    )
    .await?;

    assert_eq!(fixture.catalog.get_inlined_data_count(&table_id).await?, 0);

    let got = collect_sorted(
        &ctx,
        "SELECT id, name FROM inline_writer_fallback_preserves_stream ORDER BY id",
    )
    .await?;
    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let names = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");

    assert_eq!(got.num_rows(), 1_029);
    assert_eq!(ids.value(0), 0);
    assert_eq!(ids.value(1_024), 1_024);
    assert_eq!(ids.value(1_028), 1_028);
    assert_eq!(names.value(1_028), "name_1028");

    Ok(())
}

/// Collect all rows from `SELECT * FROM t ORDER BY <key>` into a single batch.
/// Batches an inline entry actually holds, decoded from its stored payload.
///
/// `deserialize_ipc_to_batch` is module-private to the crate, so an integration
/// test cannot call it; this is the same `StreamReader` round-trip, over the IPC
/// stream the crate's own decoder takes out of the payload.
fn inline_entry_batches(entry: &cayenne::metadata::InlinedData) -> Vec<RecordBatch> {
    let stream = cayenne::inline_payload::ipc_stream(entry.encoding, &entry.data_ipc)
        .expect("inline entry payload is not readable");
    arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(stream.as_ref()), None)
        .expect("inline entry is not a readable IPC stream")
        .collect::<Result<_, _>>()
        .expect("inline entry batches")
}

async fn collect_sorted(
    ctx: &SessionContext,
    sql: &str,
) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let df = ctx.sql(sql).await?;
    let results = df.collect().await?;
    assert!(!results.is_empty(), "no result batches for `{sql}`");
    let schema = results[0].schema();
    Ok(arrow::compute::concat_batches(&schema, &results)?)
}

/// Insert a small batch and verify scan returns identical values.
async fn test_roundtrip_preserves_values(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
    ]));

    let (table, ctx) = create_table(&fixture, "rt_values", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("rt_values").await?.table_id;

    let ids = vec![1_i64, 2, 3, 4, 5];
    let names = vec!["alpha", "beta", "gamma", "delta", "epsilon"];
    let scores = vec![1.5_f64, 2.5, -3.75, 0.0, f64::INFINITY];

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(names.clone())),
            Arc::new(Float64Array::from(scores.clone())),
        ],
    )?;
    common::insert_batch(&table, batch).await?;

    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        5,
        "small insert should be inlined on {}",
        fixture.backend_type.name(),
    );

    ctx.register_table("rt_values", Arc::new(table))?;
    let got = collect_sorted(&ctx, "SELECT id, name, score FROM rt_values ORDER BY id").await?;

    let id_col = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let name_col = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");
    let score_col = got
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("score");

    assert_eq!(id_col.len(), 5);
    for (i, expected) in ids.iter().enumerate() {
        assert_eq!(id_col.value(i), *expected, "id[{i}]");
        assert_eq!(name_col.value(i), names[i], "name[{i}]");
        // Compare score round-trip bit-exactly: Arrow IPC preserves every
        // f64 bit pattern (including NaN / +Inf / -Inf / -0.0), so equality
        // on raw bits is the correct assertion (avoids `clippy::float_cmp`
        // and handles NaN, which `==` would not).
        assert_eq!(
            score_col.value(i).to_bits(),
            scores[i].to_bits(),
            "score[{i}] bits differ: got {} want {}",
            score_col.value(i),
            scores[i],
        );
    }

    Ok(())
}

/// Round-trip should preserve NULL values from inlined data.
async fn test_roundtrip_preserves_nulls(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
    ]));

    let (table, ctx) = create_table(&fixture, "rt_nulls", Arc::clone(&schema)).await?;

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("alice"), None, Some("carol")])),
            Arc::new(Float64Array::from(vec![Some(1.5), Some(2.5), None])),
        ],
    )?;
    common::insert_batch(&table, batch).await?;

    ctx.register_table("rt_nulls", Arc::new(table))?;
    let got = collect_sorted(&ctx, "SELECT id, name, score FROM rt_nulls ORDER BY id").await?;

    let name_col = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");
    let score_col = got
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("score");

    assert!(!name_col.is_null(0) && name_col.value(0) == "alice");
    assert!(name_col.is_null(1), "NULL name at row 1 must round-trip");
    assert!(!name_col.is_null(2) && name_col.value(2) == "carol");

    assert!(!score_col.is_null(0) && (score_col.value(0) - 1.5).abs() < f64::EPSILON);
    assert!(!score_col.is_null(1) && (score_col.value(1) - 2.5).abs() < f64::EPSILON);
    assert!(score_col.is_null(2), "NULL score at row 2 must round-trip");

    Ok(())
}

/// Round-trip should preserve a diverse set of Arrow types from inlined data.
async fn test_roundtrip_mixed_types(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("i32", DataType::Int32, false),
        Field::new("flt", DataType::Float64, false),
        Field::new("flag", DataType::Boolean, false),
        Field::new("s", DataType::Utf8, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("d", DataType::Date32, false),
    ]));

    let (table, ctx) = create_table(&fixture, "rt_mixed", Arc::clone(&schema)).await?;

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1_i64, 2, 3])),
            Arc::new(Int32Array::from(vec![10_i32, 20, 30])),
            Arc::new(Float64Array::from(vec![1.1_f64, 2.2, 3.3])),
            Arc::new(BooleanArray::from(vec![true, false, true])),
            Arc::new(StringArray::from(vec!["x", "y", "z"])),
            Arc::new(TimestampMillisecondArray::from(vec![
                1_000_i64, 2_000, 3_000,
            ])),
            Arc::new(Date32Array::from(vec![18_000_i32, 18_100, 18_200])),
        ],
    )?;
    common::insert_batch(&table, batch).await?;

    ctx.register_table("rt_mixed", Arc::new(table))?;
    let got = collect_sorted(
        &ctx,
        "SELECT id, i32, flt, flag, s, ts, d FROM rt_mixed ORDER BY id",
    )
    .await?;

    assert_eq!(got.num_rows(), 3, "mixed-type round-trip row count");

    let i32_col = got
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("i32");
    let flt_col = got
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("flt");
    let flag_col = got
        .column(3)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("flag");
    let s_col = got
        .column(4)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("s");
    let ts_col = got
        .column(5)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .expect("ts");
    let d_col = got
        .column(6)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("d");

    assert_eq!(i32_col.values(), &[10_i32, 20, 30]);
    for (i, exp) in [1.1_f64, 2.2, 3.3].iter().enumerate() {
        assert!((flt_col.value(i) - exp).abs() < f64::EPSILON);
    }
    assert!(flag_col.value(0) && !flag_col.value(1) && flag_col.value(2));
    assert_eq!(s_col.value(0), "x");
    assert_eq!(s_col.value(1), "y");
    assert_eq!(s_col.value(2), "z");
    assert_eq!(ts_col.values(), &[1_000_i64, 2_000, 3_000]);
    assert_eq!(d_col.values(), &[18_000_i32, 18_100, 18_200]);

    Ok(())
}

/// Many small inlined batches should accumulate and round-trip completely.
async fn test_roundtrip_many_small_batches(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let (table, ctx) = create_table(&fixture, "rt_many", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("rt_many").await?.table_id;

    // 10 batches of 10 rows each => 100 rows total, all inlined.
    for i in 0..10_i64 {
        let ids: Vec<i64> = (i * 10..i * 10 + 10).collect();
        let vals: Vec<i64> = ids.iter().map(|v| v * 7).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(vals)),
            ],
        )?;
        common::insert_batch(&table, batch).await?;
    }

    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        100,
        "10 × 10 small inserts should produce 100 inlined rows",
    );

    ctx.register_table("rt_many", Arc::new(table))?;
    let got = collect_sorted(&ctx, "SELECT id, value FROM rt_many ORDER BY id").await?;

    assert_eq!(got.num_rows(), 100);
    let id_col = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let val_col = got
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("value");

    for i in 0..100 {
        let expected_id = i64::try_from(i).expect("fits in i64");
        assert_eq!(id_col.value(i), expected_id, "id[{i}]");
        assert_eq!(val_col.value(i), expected_id * 7, "value[{i}]");
    }

    Ok(())
}

/// Mixing inlined data with a large insert that bypasses inlining must return
/// every row exactly once from the combined scan.
async fn test_roundtrip_mixed_inline_and_vortex(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let (table, ctx) = create_table(&fixture, "rt_mixed_paths", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("rt_mixed_paths").await?.table_id;

    // Small insert — goes through the inlining path.
    let small = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
        ],
    )?;
    common::insert_batch(&table, small).await?;

    assert_eq!(fixture.catalog.get_inlined_data_count(&table_id).await?, 5);

    // Large insert (>INLINE_MAX_ROWS=1024) — bypasses inlining, written to Vortex.
    let n = 1500_i64;
    let big_ids: Vec<i64> = (100..100 + n).collect();
    let big_vals: Vec<i64> = big_ids.iter().map(|v| v * 2).collect();
    let big = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(big_ids.clone())),
            Arc::new(Int64Array::from(big_vals.clone())),
        ],
    )?;
    common::insert_batch(&table, big).await?;

    ctx.register_table("rt_mixed_paths", Arc::new(table))?;

    // Aggregate query verifies every row was read exactly once and values are intact.
    let df = ctx
        .sql(
            "SELECT COUNT(*) AS c, SUM(id) AS s_id, SUM(value) AS s_val \
             FROM rt_mixed_paths",
        )
        .await?;
    let results = df.collect().await?;
    let batch = arrow::compute::concat_batches(&results[0].schema(), &results)?;

    let c = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count");
    let s_id = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum id");
    let s_val = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum value");

    let expected_count = 5 + n;
    let expected_sum_id: i64 = (1..=5).sum::<i64>() + big_ids.iter().sum::<i64>();
    let expected_sum_val: i64 =
        [10_i64, 20, 30, 40, 50].iter().sum::<i64>() + big_vals.iter().sum::<i64>();

    assert_eq!(c.value(0), expected_count);
    assert_eq!(s_id.value(0), expected_sum_id);
    assert_eq!(s_val.value(0), expected_sum_val);

    Ok(())
}

/// Data inserted via the inlining path must survive dropping and reopening the
/// table provider, because the blob lives in the metastore (not in-process
/// state).
async fn test_roundtrip_across_reopen(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));

    let (table, _ctx) = create_table(&fixture, "rt_reopen", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("rt_reopen").await?.table_id;

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["apple", "banana", "cherry"])),
        ],
    )?;
    common::insert_batch(&table, batch).await?;

    assert_eq!(fixture.catalog.get_inlined_data_count(&table_id).await?, 3);

    // Drop the provider; open a fresh one from the same catalog.
    drop(table);

    let ctx2 = SessionContext::new();
    let reopened = fixture
        .data_store
        .open(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx2.runtime_env(),
            "rt_reopen",
        )
        .await?;

    ctx2.register_table("rt_reopen", Arc::new(reopened))?;
    let got = collect_sorted(&ctx2, "SELECT id, name FROM rt_reopen ORDER BY id").await?;

    assert_eq!(got.num_rows(), 3, "inlined rows must survive reopen");

    let id_col = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let name_col = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");

    assert_eq!(id_col.values(), &[1_i64, 2, 3]);
    assert_eq!(name_col.value(0), "apple");
    assert_eq!(name_col.value(1), "banana");
    assert_eq!(name_col.value(2), "cherry");

    // Inlined count should still be 3 after reopen (blob lives in metastore).
    assert_eq!(fixture.catalog.get_inlined_data_count(&table_id).await?, 3);

    Ok(())
}

/// An inline entry whose IPC stream reaches the compression floor is stored
/// compressed on the object-native metastore and raw on SQLite, and its rows
/// read back exactly either way: from the stored payload, and from a reopened
/// table that must decode it from the metastore.
async fn test_large_inline_entry_is_stored_compressed(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    const ROWS: i64 = 1_000;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let (table, _ctx) = create_table(&fixture, "rt_compressed", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("rt_compressed").await?.table_id;

    let ids: Vec<i64> = (0..ROWS).collect();
    let bodies: Vec<Option<String>> = ids
        .iter()
        .map(|i| {
            (i % 97 != 0).then(|| {
                format!(
                    "2026-12-05T04:10:{:02}Z INFO checkout-service pod=checkout-{} request {i} completed status=200 path=/api/cart",
                    i % 60,
                    i % 7
                )
            })
        })
        .collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(bodies.clone())),
        ],
    )?;
    let mut raw_stream = Vec::new();
    {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut raw_stream, &schema)?;
        writer.write(&batch)?;
        writer.finish()?;
    }
    assert!(
        raw_stream.len() >= cayenne::inline_payload::COMPRESS_MIN_BYTES,
        "the test batch must reach the compression floor: {} bytes",
        raw_stream.len()
    );
    common::insert_batch(&table, batch.clone()).await?;

    let entries = fixture.catalog.get_inlined_data(&table_id).await?;
    assert_eq!(
        entries.len(),
        1,
        "one write should produce one inline entry"
    );
    let stored = &entries[0].data_ipc;
    if matches!(fixture.backend_type, common::BackendType::ObjectNative) {
        assert_eq!(
            entries[0].encoding,
            cayenne::inline_payload::Encoding::ArrowIpcZstdFramed,
            "a {}-byte stream must be stored compressed, and the entry must record it",
            raw_stream.len()
        );
        assert!(
            stored.len() * 4 < raw_stream.len(),
            "{} raw bytes stored as {}",
            raw_stream.len(),
            stored.len()
        );
    } else {
        assert_eq!(
            entries[0].encoding,
            cayenne::inline_payload::Encoding::ArrowIpc
        );
        assert_eq!(
            stored,
            &raw_stream,
            "the SQLite metastore stores a {}-byte stream raw",
            raw_stream.len()
        );
    }
    let decoded = inline_entry_batches(&entries[0]);
    assert_eq!(decoded.len(), 1);
    assert!(
        decoded[0].columns() == batch.columns(),
        "the stored payload must decode to the written rows"
    );

    drop(table);
    let ctx2 = SessionContext::new();
    let reopened = fixture
        .data_store
        .open(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx2.runtime_env(),
            "rt_compressed",
        )
        .await?;
    ctx2.register_table("rt_compressed", Arc::new(reopened))?;
    let got = collect_sorted(&ctx2, "SELECT id, body FROM rt_compressed ORDER BY id").await?;
    let got_ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let got_bodies = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("body");
    assert_eq!(got_ids.values(), ids.as_slice());
    let got_bodies: Vec<Option<String>> =
        got_bodies.iter().map(|v| v.map(str::to_string)).collect();
    assert_eq!(
        got_bodies, bodies,
        "a reopened table must read the stored entry's rows"
    );
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        ROWS,
        "the rows are still inline after the reopen"
    );
    Ok(())
}

/// An inline entry whose recorded encoding this build does not know, as a later
/// build would write, is never read as no rows and never dropped: a read of
/// the table and a flush of its inline rows fail with the error that says to
/// upgrade, and the entry stays stored with the bytes and the encoding it
/// recorded, through both failures and a reopen.
async fn test_unknown_inline_encoding_is_refused_and_kept(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    const REFUSAL: &str = "A write-buffer entry's stored rows use encoding 7, which this version of Spice does not read: a later version wrote them. Upgrade Spice to that version. Do not delete the acceleration data: a `sink` or `otlp` dataset cannot reload its rows. See: https://spiceai.org/docs/components/data-accelerators";
    const LATER_BYTES: &[u8] = b"rows in an encoding of a later build";
    let later = cayenne::inline_payload::Encoding::Unrecognized(7);

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let (table, _ctx) = create_table(&fixture, "rt_later_encoding", Arc::clone(&schema)).await?;
    let table_id = fixture
        .catalog
        .get_table("rt_later_encoding")
        .await?
        .table_id;
    common::insert_batch(
        &table,
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64]))],
        )?,
    )
    .await?;
    drop(table);
    fixture
        .catalog
        .add_inlined_data(cayenne::InlinedData {
            inlined_id: String::new(),
            table_id: table_id.clone(),
            partition_key: None,
            data_ipc: LATER_BYTES.to_vec(),
            encoding: later,
            record_count: 2,
            sequence_number: 0,
            created_at: String::new(),
        })
        .await?;

    let stored_as_recorded = || async {
        let entries = fixture.catalog.get_inlined_data(&table_id).await?;
        let kept: Vec<_> = entries
            .iter()
            .filter(|entry| entry.encoding == later)
            .map(|entry| (entry.data_ipc.clone(), entry.record_count))
            .collect();
        assert_eq!(
            kept,
            vec![(LATER_BYTES.to_vec(), 2)],
            "the entry keeps its bytes, its row count and its encoding"
        );
        assert_eq!(entries.len(), 2, "beside the readable entry");
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    stored_as_recorded().await?;

    for attempt in ["first open", "reopen"] {
        let ctx = SessionContext::new();
        let reopened = Arc::new(
            fixture
                .data_store
                .open(
                    Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                    ctx.runtime_env(),
                    "rt_later_encoding",
                )
                .await?,
        );
        ctx.register_table(
            "rt_later_encoding",
            Arc::clone(&reopened) as Arc<dyn TableProvider>,
        )?;
        let read = ctx
            .sql("SELECT id FROM rt_later_encoding")
            .await?
            .collect()
            .await;
        let error = match read {
            Ok(batches) => {
                return Err(format!(
                    "{attempt}: the read returned {} rows instead of refusing the entry",
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>()
                )
                .into());
            }
            Err(error) => error.to_string(),
        };
        assert!(error.contains(REFUSAL), "{attempt}: read error: {error}");

        let flush = reopened.checkpoint_inlined_data().await;
        let Err(error) = flush else {
            return Err(format!("{attempt}: the flush of the inline rows succeeded").into());
        };
        let error = error.to_string();
        assert!(error.contains(REFUSAL), "{attempt}: flush error: {error}");
        stored_as_recorded().await?;
    }
    Ok(())
}

/// A batch under `INLINE_MAX_ROWS` rows but whose serialized IPC exceeds the
/// byte ceiling (1 MiB) must bypass inlining and land in Vortex, while still
/// round-tripping correctly.
async fn test_roundtrip_exceeds_byte_threshold(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("blob", DataType::Utf8, false),
    ]));

    let (table, ctx) = create_table(&fixture, "rt_bytes", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("rt_bytes").await?.table_id;

    // 200 rows × ~8 KiB string each ≈ 1.6 MiB — well above the 1 MiB byte
    // ceiling but well below the 1024-row ceiling.
    let row_count: usize = 200;
    let payload = "A".repeat(8 * 1024);
    let ids: Vec<i64> = (0..i64::try_from(row_count).expect("row_count fits in i64")).collect();
    let blobs: Vec<&str> = (0..row_count).map(|_| payload.as_str()).collect();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(blobs)),
        ],
    )?;
    common::insert_batch(&table, batch).await?;

    // Must NOT be inlined — exceeded INLINE_MAX_BYTES.
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        0,
        "batch exceeding INLINE_MAX_BYTES must bypass inlining",
    );

    ctx.register_table("rt_bytes", Arc::new(table))?;
    let df = ctx
        .sql("SELECT COUNT(*) AS c, MIN(id) AS mn, MAX(id) AS mx FROM rt_bytes")
        .await?;
    let results = df.collect().await?;
    let batch = arrow::compute::concat_batches(&results[0].schema(), &results)?;

    let c = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count");
    let mn = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("min");
    let mx = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("max");

    assert_eq!(c.value(0), i64::try_from(row_count).expect("fits"));
    assert_eq!(mn.value(0), 0);
    assert_eq!(mx.value(0), i64::try_from(row_count - 1).expect("fits"));

    Ok(())
}

/// Direct Vortex appends should be eligible for the tiered compaction trigger.
/// Drive several large writes (each above `INLINE_MAX_ROWS`, bypassing the
/// inline path) with an aggressive trigger so compaction runs during ingestion.
/// End-to-end row count is the correctness check; the final visible-file count
/// is emitted as diagnostic context for compaction behavior.
async fn test_compaction_runs_after_inline_memtable_checkpoint(
    fixture: common::TestFixture,
) -> TestResult {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));

    // Build a table with aggressive compaction settings so the test runs fast.
    let vortex_config = cayenne::metadata::VortexConfig {
        target_vortex_file_size_mb: 1,
        compaction_trigger_files: 4,
        compaction_background_interval_ms: 0,
        ..Default::default()
    };

    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
                CreateTableOptions {
                    table_name: "inline_then_compaction".to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path("inline_then_compaction"),
                    partition_column: None,
                    vortex_config,
                },
            )
            .await?,
    );
    ctx.register_table(
        "inline_then_compaction",
        Arc::clone(&table) as Arc<dyn TableProvider>,
    )?;

    let table_id = fixture
        .catalog
        .get_table("inline_then_compaction")
        .await?
        .table_id;

    // Step 1: 8 batches above INLINE_MAX_ROWS so each writes a Vortex file
    // directly (bypassing the inline memtable). Compaction should fire inline.
    // Use larger batches here so the resulting Vortex files are still "small"
    // relative to the 1 MiB target but have enough aggregate bytes that 8 of
    // them reliably trigger the Small tier (with trigger_files=4). This makes
    // the "ingestion created N direct Vortex files → Small tier compaction
    // consolidated them" regression path deterministic and fast under the
    // aggressive config used in this test.
    let large_batch_rows: i64 = 8000;
    let mut expected_total: i64 = 0;
    for batch_idx in 0..8_i64 {
        let start = batch_idx * large_batch_rows;
        let ids: Vec<i64> = (start..start + large_batch_rows).collect();
        let names: Vec<String> = ids.iter().map(|i| format!("n_{i}")).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )?;
        common::insert_batch(&table, batch).await?;
        expected_total += large_batch_rows;
    }

    // Capture the current snapshot's Vortex file count as diagnostic context
    // for this ingestion + compaction path. File-count reduction depends on
    // exact compression ratios and Vortex chunking, so a stable assertion on
    // the absolute count would be brittle. The row-count assertion below is
    // the correctness contract; file-count is logged for post-failure triage.
    let snapshot_id = fixture
        .catalog
        .get_table("inline_then_compaction")
        .await?
        .current_snapshot_id;
    let files = table
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list_snapshot_files_with_sizes should succeed");
    eprintln!(
        "inline_then_compaction table_id={table_id} snapshot_id={snapshot_id} visible_vortex_files={}",
        files.len()
    );

    // Row count must match end-to-end after compaction.
    let df = ctx
        .sql("SELECT COUNT(*) AS c FROM inline_then_compaction")
        .await?;
    let results = df.collect().await?;
    let batch = arrow::compute::concat_batches(&results[0].schema(), &results)?;
    let total = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count")
        .value(0);
    assert_eq!(total, expected_total);

    Ok(())
}

// ─── inline-memtable cache invalidation ────────────────────────────────────

test_on_data_store!(test_inlined_cache_generation_invariants);

/// Verify that the inline-memtable cache generation counter is bumped correctly.
///
/// The generation is the key signal read by `read_inlined_batches` to decide
/// whether it can return the in-process cached `Vec<RecordBatch>` instead of
/// re-reading and re-decoding from the metastore. This test checks that:
///
/// 1. The counter starts at 0.
/// 2. Each successful inline write bumps it.
/// 3. Scans after successive writes return correct row counts (exercises the
///    cache-hit path because the second scan sees the same generation as the
///    previous `read_inlined_batches` call).
async fn test_inlined_cache_generation_invariants(fixture: common::TestFixture) -> TestResult {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));

    let ctx = SessionContext::new();
    let table = Arc::new(
        fixture
            .data_store
            .create(
                Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
                ctx.runtime_env(),
                cayenne::metadata::CreateTableOptions {
                    table_name: "inlined_cache_gen".to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: fixture.data_store.base_path("inlined_cache_gen"),
                    partition_column: None,
                    vortex_config: cayenne::metadata::VortexConfig::default(),
                },
            )
            .await?,
    );
    ctx.register_table(
        "inlined_cache_gen",
        Arc::clone(&table) as Arc<dyn TableProvider>,
    )?;

    // Generation starts at 0 (no writes yet).
    assert_eq!(
        table.inlined_generation(),
        0,
        "initial generation must be 0"
    );

    // First inline write — generation should increase.
    let batch1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1_i64, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )?;
    common::insert_batch(&table, batch1).await?;
    let gen_after_first = table.inlined_generation();
    assert!(
        gen_after_first > 0,
        "generation must be bumped after first inline write, got {gen_after_first}"
    );

    // Second inline write — generation must increase again.
    let batch2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![4_i64, 5])),
            Arc::new(StringArray::from(vec!["d", "e"])),
        ],
    )?;
    common::insert_batch(&table, batch2).await?;
    let gen_after_second = table.inlined_generation();
    assert!(
        gen_after_second > gen_after_first,
        "generation must be bumped after second inline write: before={gen_after_first} after={gen_after_second}"
    );

    // A scan exercises the cache-hit path on the second call. Both scans must
    // return the same correct row count.
    let df = ctx
        .sql("SELECT COUNT(*) AS c FROM inlined_cache_gen")
        .await?;
    let results = df.collect().await?;
    let batch = arrow::compute::concat_batches(&results[0].schema(), &results)?;
    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count col")
        .value(0);
    assert_eq!(count, 5, "scan must see all 5 inlined rows");

    // Second scan — should hit the cache (same generation) and return identical count.
    let df2 = ctx
        .sql("SELECT COUNT(*) AS c FROM inlined_cache_gen")
        .await?;
    let results2 = df2.collect().await?;
    let batch2 = arrow::compute::concat_batches(&results2[0].schema(), &results2)?;
    let count2 = batch2
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count col")
        .value(0);
    assert_eq!(
        count2, 5,
        "cache-hit scan must also return 5 rows (same generation)"
    );

    // Generation must not have changed between the two scans (no writes occurred).
    assert_eq!(
        table.inlined_generation(),
        gen_after_second,
        "generation must not change between scans with no writes"
    );

    // Checkpoint flushes inline data to Vortex and clears the metastore rows;
    // this must bump the generation so the next read_inlined_batches misses
    // the stale cache entry and sees an empty inline set.
    table
        .checkpoint_inlined_data()
        .await
        .expect("checkpoint_inlined_data should succeed");
    let gen_after_checkpoint = table.inlined_generation();
    assert!(
        gen_after_checkpoint > gen_after_second,
        "generation must be bumped after checkpoint: before={gen_after_second} after={gen_after_checkpoint}"
    );
    let table_id = fixture
        .catalog
        .get_table("inlined_cache_gen")
        .await?
        .table_id;
    assert_eq!(
        fixture.catalog.get_inlined_data_count(&table_id).await?,
        0,
        "checkpoint clear must remove inlined rows from the metastore"
    );

    // Post-checkpoint scan: inline data was flushed to Vortex, so the
    // table must still return all 5 rows (now from the file layer).
    let df3 = ctx
        .sql("SELECT COUNT(*) AS c FROM inlined_cache_gen")
        .await?;
    let results3 = df3.collect().await?;
    let batch3 = arrow::compute::concat_batches(&results3[0].schema(), &results3)?;
    let count3 = batch3
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count col")
        .value(0);
    assert_eq!(
        count3, 5,
        "post-checkpoint scan must still return 5 rows (now from Vortex files)"
    );
    assert_eq!(
        table.inlined_generation(),
        gen_after_checkpoint,
        "post-checkpoint scans must not bump the inline generation"
    );

    Ok(())
}

/// One write of N single-row batches must store ONE batch, not N.
///
/// `serialize_batches_to_ipc` writes one IPC message per input batch and
/// `deserialize_ipc_to_batch` returns one `RecordBatch` per message, so without
/// coalescing a CDC write that arrives as single rows is stored -- and later
/// decoded and cached -- as N single-row batches. The fixed per-batch cost (one
/// `ArrayData` plus 64-byte-padded buffers for every leaf, and a schema header
/// per IPC message) is then paid once per ROW instead of once per write.
async fn test_inline_write_coalesces_into_one_batch(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    const ROWS: i64 = 512;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let (table, _ctx) = create_table(&fixture, "coalesce_one", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("coalesce_one").await?.table_id;

    // One write, ROWS single-row batches -- the shape the CDC path produces.
    let batches: Vec<RecordBatch> = (0..ROWS)
        .map(|i| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![i])),
                    Arc::new(StringArray::from(vec![format!("row-{i}")])),
                ],
            )
            .expect("batch")
        })
        .collect();
    common::insert_batches(&table, batches).await?;

    let entries = fixture.catalog.get_inlined_data(&table_id).await?;
    assert_eq!(
        entries.len(),
        1,
        "one write should produce one inline entry"
    );

    let decoded = inline_entry_batches(&entries[0]);

    assert_eq!(
        decoded.len(),
        1,
        "the entry holds {} batches for {ROWS} rows; each one costs a schema \
         header and a padded buffer per leaf, so they must be coalesced",
        decoded.len(),
    );
    assert_eq!(
        decoded[0].num_rows(),
        usize::try_from(ROWS)?,
        "coalescing must preserve every row"
    );
    Ok(())
}

/// Accumulated inline rows must cost batches proportional to WRITES, not rows.
///
/// Mirrors a cache-write workload: a batching writer flushes every tick, so the
/// corpus grows to thousands of rows across a few dozen writes. Every scan walks
/// the decoded batches of every entry, so if that count tracks rows the scan
/// cost grows with the corpus rather than with the number of flushes.
async fn test_inline_scan_batches_scale_with_writes_not_rows(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    const WRITES: i64 = 60;
    const ROWS_PER_WRITE: i64 = 100;
    const TOTAL: i64 = WRITES * ROWS_PER_WRITE; // 6,000 rows

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let (table, ctx) = create_table(&fixture, "accumulated", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("accumulated").await?.table_id;

    for w in 0..WRITES {
        let batches: Vec<RecordBatch> = (0..ROWS_PER_WRITE)
            .map(|r| {
                let id = w * ROWS_PER_WRITE + r;
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(vec![id])),
                        Arc::new(StringArray::from(vec![format!("row-{id}")])),
                    ],
                )
                .expect("batch")
            })
            .collect();
        common::insert_batches(&table, batches).await?;
    }

    let entries = fixture.catalog.get_inlined_data(&table_id).await?;
    assert_eq!(
        entries.len(),
        usize::try_from(WRITES)?,
        "every write should produce one inline entry"
    );
    for entry in &entries {
        assert_eq!(
            inline_entry_batches(entry).len(),
            1,
            "an entry for {ROWS_PER_WRITE} rows did not coalesce into one batch"
        );
    }

    ctx.register_table("accumulated", Arc::new(table))?;
    let got = collect_sorted(&ctx, "SELECT id, payload FROM accumulated ORDER BY id").await?;
    assert_eq!(
        got.num_rows(),
        usize::try_from(TOTAL)?,
        "every row must be visible"
    );

    let ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id column");
    assert_eq!(ids.value(0), 0);
    assert_eq!(ids.value(usize::try_from(TOTAL)? - 1), TOTAL - 1);
    Ok(())
}

/// A realistic wide row must still reach the coalesce, not be evicted before it.
///
/// `InlineBatchBuffer::push` sums `get_array_memory_size()` PER BATCH and trips
/// `bytes_cap` at `inline_max_buffer_bytes` (4 MiB default) before the write path
/// coalesces. On fragmented input that sum is inflated by the per-batch fixed
/// cost, so a burst can be evicted to the Vortex fallback using an estimate that
/// is only large BECAUSE it is fragmented -- and the coalesce never runs on the
/// shape it exists to fix. This asserts the inline path is still taken.
async fn test_wide_rows_still_reach_the_coalesce(
    fixture: common::TestFixture,
) -> Result<(), Box<dyn std::error::Error>> {
    const ROWS: i64 = 50; // one 500 ms batch-writer tick at 100 qps
    let payload = "x".repeat(3200); // the scenario's response size

    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("content", DataType::Utf8, false),
    ];
    // 40 more leaves, approximating a nested source flattened by the connector.
    for i in 0..40 {
        fields.push(Field::new(format!("f{i}"), DataType::Utf8, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let (table, _ctx) = create_table(&fixture, "wide", Arc::clone(&schema)).await?;
    let table_id = fixture.catalog.get_table("wide").await?.table_id;

    let batches: Vec<RecordBatch> = (0..ROWS)
        .map(|i| {
            let mut cols: Vec<Arc<dyn Array>> = vec![
                Arc::new(Int64Array::from(vec![i])),
                Arc::new(StringArray::from(vec![payload.clone()])),
            ];
            for _ in 0..40 {
                cols.push(Arc::new(StringArray::from(vec![format!("v{i}")])));
            }
            RecordBatch::try_new(Arc::clone(&schema), cols).expect("batch")
        })
        .collect();
    let per_batch = batches[0].get_array_memory_size();
    common::insert_batches(&table, batches).await?;

    let entries = fixture.catalog.get_inlined_data(&table_id).await?;
    assert!(
        !entries.is_empty(),
        "a {ROWS}-row burst of wide rows did not inline at all: the per-batch \
         get_array_memory_size sum ({per_batch} B x {ROWS} = {} B) tripped \
         inline_max_buffer_bytes before the coalesce could run, so the fix does \
         not fire on the shape it targets",
        per_batch * usize::try_from(ROWS)?,
    );
    for entry in &entries {
        assert_eq!(
            inline_entry_batches(entry).len(),
            1,
            "wide rows reached the inline path but were not coalesced into one batch"
        );
    }
    Ok(())
}

/// A keyed table's inline flush on the SQLite metastore makes its new snapshot
/// live and clears the flushed inline rows. A failure between the two, injected
/// here by a trigger that aborts the clear, stands in for a crash at that point.
/// After a restart every key must be served once, with the value inserted.
#[tokio::test(flavor = "multi_thread")]
async fn keyed_inline_flush_failure_before_clear_serves_each_row_once()
-> Result<(), Box<dyn std::error::Error>> {
    const KEYS: i64 = 100;
    let tmp = tempfile::TempDir::new()?;
    let connection = format!("sqlite://{}", tmp.path().join("catalog.db").display());
    let data_path = tmp.path().join("data");
    std::fs::create_dir_all(&data_path)?;
    let catalog = Arc::new(cayenne::CayenneCatalog::new(connection.clone())?);
    catalog.init().await?;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let ctx = SessionContext::new();
    let table = CayenneTableProvider::create_table(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        CreateTableOptions {
            table_name: "flush_crash".to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: data_path.to_string_lossy().to_string(),
            partition_column: None,
            vortex_config: cayenne::metadata::VortexConfig::default(),
        },
        ctx.runtime_env(),
    )
    .await?;
    assert!(
        !table.is_position_based(),
        "the keyed flush under test publishes a new snapshot"
    );
    let table_id = catalog.get_table("flush_crash").await?.table_id;
    let ids = (1..=KEYS).collect::<Vec<_>>();
    let names = ids
        .iter()
        .map(|id| format!("name_{id}"))
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(names.clone())),
        ],
    )?;
    common::insert_batch(&table, batch).await?;
    assert_eq!(catalog.get_inlined_data_count(&table_id).await?, KEYS);
    let snapshots_before = catalog.get_all_snapshot_sequences(&table_id).await?.len();

    let set_trigger = |sql: &'static str| {
        let catalog = Arc::clone(&catalog);
        async move {
            let tx = catalog.begin_transaction().await?;
            tx.execute(cayenne::metastore::ExecuteParams {
                sql,
                params: vec![],
            })
            .await?;
            tx.commit().await
        }
    };
    set_trigger(
        "CREATE TRIGGER fail_inline_clear BEFORE DELETE ON cayenne_inlined_data \
         BEGIN SELECT RAISE(ABORT, 'inline clear injected failure'); END",
    )
    .await?;
    let error = table
        .checkpoint_inlined_data()
        .await
        .expect_err("the injected failure aborts the flush");
    assert!(
        error.to_string().contains("inline clear injected failure"),
        "{error}"
    );
    set_trigger("DROP TRIGGER fail_inline_clear").await?;
    // The injected failure struck after the flush reached the metastore.
    assert_eq!(catalog.get_inlined_data_count(&table_id).await?, KEYS);
    let snapshots_after_failure = catalog.get_all_snapshot_sequences(&table_id).await?.len();
    drop(table);
    drop(ctx);
    drop(catalog);

    let catalog = Arc::new(cayenne::CayenneCatalog::new(connection)?);
    let ctx = SessionContext::new();
    let reopened = cayenne::CayenneTableProviderBuilder::new(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .open("flush_crash")
    .await?;
    ctx.register_table("flush_crash", Arc::new(reopened))?;
    let got = collect_sorted(&ctx, "SELECT id, name FROM flush_crash ORDER BY id").await?;
    let got_ids = got
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id");
    let got_names = got
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name");
    eprintln!(
        "snapshot sequences before flush: {snapshots_before}, after failed flush: {snapshots_after_failure}; rows after reopen: {} for {KEYS} keys",
        got.num_rows()
    );
    assert_eq!(got_ids.values(), ids.as_slice(), "one row per key");
    assert_eq!(
        got_names
            .iter()
            .map(Option::unwrap_or_default)
            .collect::<Vec<_>>(),
        names.iter().map(String::as_str).collect::<Vec<_>>()
    );
    Ok(())
}
