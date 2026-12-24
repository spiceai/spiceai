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

//! The listing statistics of a table whose metastore keeps no statistics in
//! its file records: each scan persists its per-file statistics as a row.

use super::*;
use crate::provider::deletion_strategy::PositionBitmap;
use crate::provider::vortex_format::file_deletes;
use arrow::array::{Int64Array, TimestampNanosecondArray};
use arrow::datatypes::TimeUnit;
use datafusion_expr::lit;
use tempfile::TempDir;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn ids_batch(ids: std::ops::Range<i64>) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from_iter_values(ids))])
        .expect("ids batch")
}

/// Plans and runs `SELECT COUNT(*)`, which lists the table with its files'
/// statistics, and waits for the rows the scan persists.
async fn scan(provider: &Arc<CayenneTableProvider>, ctx: &SessionContext) {
    ctx.sql("SELECT COUNT(*) FROM t")
        .await
        .expect("count planned")
        .collect()
        .await
        .expect("count ran");
    provider.wait_for_scan_file_statistics_persistence().await;
}

/// The exact row count of each listed file, smallest first.
fn listed_row_counts(provider: &CayenneTableProvider) -> Vec<usize> {
    let listing = provider
        .cached_snapshot_listing
        .load_full()
        .expect("the scan stored its listing");
    let mut rows: Vec<usize> = listing
        .files
        .iter()
        .map(|file| {
            *file
                .statistics
                .as_ref()
                .and_then(|statistics| statistics.num_rows.get_value())
                .expect("an exact row count")
        })
        .collect();
    rows.sort_unstable();
    rows
}

fn config() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        compaction_background_interval_ms: 0,
        compaction_trigger_files: usize::MAX,
        ..VortexConfig::default()
    }
}

/// A table of two files, ids 0..10 and 10..20, with id 5 deleted, reopened
/// after the row of the file the delete reaches was written as builds before
/// statistics were cached before deletes wrote it: with the delete applied. A
/// process takes rows only for files an earlier one wrote, hence the reopen.
async fn reopened_with_an_adjusted_row(name: &str) -> (Arc<CayenneTableProvider>, TempDir) {
    let ctx = SessionContext::new();
    let (provider, dir) =
        create_cayenne_table_with_config(name, schema(), config(), vec![], ctx.runtime_env()).await;
    let provider = Arc::new(provider);
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)
        .expect("register t");
    insert_batch(&provider, ids_batch(0..10)).await;
    insert_batch(&provider, ids_batch(10..20)).await;
    let delete = provider
        .delete_from(&ctx.state(), vec![col("id").eq(lit_i64(5))])
        .await
        .expect("delete plan");
    collect(delete, ctx.task_ctx())
        .await
        .expect("execute the delete");
    provider.clear_scan_file_statistics_cache();
    scan(&provider, &ctx).await;
    assert_eq!(listed_row_counts(&provider), vec![9, 10]);

    let snapshot_id = provider.get_current_snapshot_id();
    let positions = provider.pk_deletion_strategy.position_cache().load_full();
    let mut seeded = 0;
    for file in provider
        .cached_snapshot_listing
        .load_full()
        .expect("the scan stored its listing")
        .files
        .iter()
    {
        let path = file.object_meta.location.to_string();
        if file_deletes(&positions, &path).is_none() {
            continue;
        }
        let mut row = provider
            .catalog
            .get_snapshot_file_statistics(&provider.table_metadata.table_id, &snapshot_id, &path)
            .await
            .expect("read the row")
            .expect("the scan persisted the file's row");
        row.num_rows -= 1;
        provider
            .catalog
            .upsert_snapshot_file_statistics(&row)
            .await
            .expect("seed the row");
        seeded += 1;
    }
    assert_eq!(seeded, 1, "the delete reaches one file");

    let reopened =
        CayenneTableProviderBuilder::new(Arc::clone(&provider.catalog), ctx.runtime_env())
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: config(),
            })
            .await
            .expect("table reopened");
    (Arc::new(reopened), dir)
}

/// A row is not taken for a file a delete reaches: its delete would be applied
/// twice.
#[tokio::test]
async fn a_persisted_row_is_not_taken_for_a_file_a_delete_reaches() {
    let (provider, _dir) = reopened_with_an_adjusted_row("persisted_row_live_delete").await;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)
        .expect("register t");
    let before = provider.scan_file_statistics_counters();
    scan(&provider, &ctx).await;
    let after = provider.scan_file_statistics_counters();
    assert_eq!(
        listed_row_counts(&provider),
        vec![9, 10],
        "the file the delete reaches counts its live rows once"
    );
    assert_eq!(
        (
            after.persisted_hits - before.persisted_hits,
            after.footer_reads - before.footer_reads
        ),
        (1, 1),
        "the file no delete reaches takes its row; the other reads its footer"
    );
}

/// The exact row count of each file a listing built from `captured` lists,
/// smallest first.
async fn captured_row_counts(
    provider: &CayenneTableProvider,
    captured: &CapturedSnapshotFiles,
) -> Vec<usize> {
    let snapshot_id = provider.get_current_snapshot_id();
    let ctx = SessionContext::new();
    let state = ctx.state();
    let table_url = ListingTableUrl::parse(CayenneTableProvider::snapshot_dir_url(
        provider.data_root(),
        &provider.table_metadata.table_id,
        &snapshot_id,
    ))
    .expect("snapshot url");
    let options = CayenneTableProvider::create_listing_options(
        provider.context.file_format(),
        &provider.pk_deletion_strategy,
        state.config(),
    );
    let request = SnapshotScanListingRequest {
        state: &state,
        table_url: &table_url,
        options: &options,
        partition_filters: &[],
        data_filters: &[],
        snapshot_id: &snapshot_id,
        limit: None,
        scan_schema: CayenneTableProvider::snapshot_scan_schema(&provider.table_schema(), &options),
        file_statistics_schema: provider.table_schema(),
        captured_files: Some(captured),
    };
    let (files, _) = provider
        .build_snapshot_files_with_stats(&request, true, captured.dir_generation)
        .await
        .expect("build the captured listing");
    let mut rows: Vec<usize> = files
        .iter()
        .map(|file| {
            *file
                .statistics
                .as_ref()
                .and_then(|statistics| statistics.num_rows.get_value())
                .expect("an exact row count")
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// A rewrite retires a file's deletes from the live map while a scan that
/// captured them still reads the file under them; that scan takes no row for
/// the file either.
#[tokio::test]
async fn a_persisted_row_is_not_taken_for_a_file_a_capture_reads_under_deletes() {
    let (provider, _dir) = reopened_with_an_adjusted_row("persisted_row_captured_delete").await;
    let captured = provider
        .capture_snapshot_files_under_fence(&provider.get_current_snapshot_id())
        .await
        .expect("capture the files");
    provider
        .pk_deletion_strategy
        .position_cache()
        .store(Arc::new(PositionBitmap::new()));
    assert_eq!(
        captured_row_counts(&provider, &captured).await,
        vec![9, 10],
        "the file the captured delete reaches counts its live rows once"
    );
}

/// A scan that captured its files before a delete reads them without it, while
/// a row persisted after the delete counts the rows the delete left; that scan
/// takes no row for the file the live delete reaches either.
#[tokio::test]
async fn a_persisted_row_is_not_taken_for_a_file_a_live_delete_reaches_after_the_capture() {
    let (provider, _dir) =
        reopened_with_an_adjusted_row("persisted_row_capture_before_delete").await;
    let live = provider
        .capture_snapshot_files_under_fence(&provider.get_current_snapshot_id())
        .await
        .expect("capture the files");
    let before_the_delete = CapturedSnapshotFiles::new(
        live.dir_generation,
        live.listing_epoch,
        Arc::clone(&live.files),
        Arc::new(PositionBitmap::new()),
    );
    assert_eq!(
        captured_row_counts(&provider, &before_the_delete).await,
        vec![10, 10],
        "the file the scan reads without the delete counts every row"
    );
}

/// Whole-file retention removes files without changing the statistics of the
/// files it keeps, so the next listing takes theirs from the one it replaces.
#[tokio::test]
async fn a_listing_after_whole_file_retention_collects_no_statistics() {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "event_time",
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        false,
    )]));
    let retention = crate::TimeRetentionFilterBuilder::try_new("event_time", u64::MAX, &schema)
        .expect("retention builder");
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let catalog = Arc::new(
        CayenneCatalog::new(format!(
            "sqlite://{}/cayenne.db",
            temp_dir.path().to_str().expect("UTF-8 path")
        ))
        .expect("catalog"),
    ) as Arc<dyn MetadataCatalog>;
    catalog.init().await.expect("catalog initialized");
    let provider = Arc::new(
        CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
            .with_time_retention_filter_builder(retention)
            .create(CreateTableOptions {
                table_name: "listing_after_file_retention".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: temp_dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: config(),
            })
            .await
            .expect("retention table"),
    );
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)
        .expect("register t");
    for time in [1_i64, 3, 5] {
        insert_batch(
            &provider,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(TimestampNanosecondArray::from(vec![time, time]))],
            )
            .expect("timestamp batch"),
        )
        .await;
    }
    scan(&provider, &ctx).await;
    assert_eq!(listed_row_counts(&provider), vec![2, 2, 2]);

    // The scheduled retention pass: only it removes a file whole.
    let retention = SessionContext::new_with_config_rt(
        util::session_state::with_time_retention_delete(ctx.copied_config()),
        ctx.runtime_env(),
    );
    let delete = provider
        .delete_from(
            &retention.state(),
            vec![col("event_time").lt(lit(ScalarValue::TimestampNanosecond(Some(2), None)))],
        )
        .await
        .expect("retention delete plan");
    collect(delete, retention.task_ctx())
        .await
        .expect("execute the retention delete");

    // Only the expired listing can then supply the kept files' statistics.
    provider.scan_file_statistics.clear();
    let before = provider.scan_file_statistics_counters();
    scan(&provider, &ctx).await;
    let after = provider.scan_file_statistics_counters();
    assert_eq!(
        listed_row_counts(&provider),
        vec![2, 2],
        "the expired file is gone"
    );
    assert_eq!(
        after.persisted_hits + after.footer_reads - before.persisted_hits - before.footer_reads,
        0,
        "the files retention keeps are not collected again"
    );
}
