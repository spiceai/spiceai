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
use crate::provider::vortex_format::file_deletes;
use arrow::array::{Int64Array, TimestampNanosecondArray};
use arrow::datatypes::TimeUnit;
use datafusion_expr::lit;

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

/// Builds before statistics were cached before deletes wrote a file's row with
/// its deletes applied, so a row is not taken for a file a delete reaches: its
/// deletes would be applied twice. A process takes rows only for files an
/// earlier one wrote, so the table is reopened.
#[tokio::test]
async fn a_persisted_row_is_not_taken_for_a_file_a_delete_reaches() {
    const NAME: &str = "persisted_statistics_under_deletes";
    let ctx = SessionContext::new();
    let (provider, dir) =
        create_cayenne_table_with_config(NAME, schema(), config(), vec![], ctx.runtime_env()).await;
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

    // Write the row of the file the delete reaches as an earlier build did:
    // with the delete applied.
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

    let ctx = SessionContext::new();
    let provider = Arc::new(
        CayenneTableProviderBuilder::new(Arc::clone(&provider.catalog), ctx.runtime_env())
            .create(CreateTableOptions {
                table_name: NAME.to_string(),
                schema: schema(),
                primary_key: vec![],
                on_conflict: None,
                base_path: dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: config(),
            })
            .await
            .expect("table reopened"),
    );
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

    let delete = provider
        .delete_from(
            &ctx.state(),
            vec![col("event_time").lt(lit(ScalarValue::TimestampNanosecond(Some(2), None)))],
        )
        .await
        .expect("retention delete plan");
    collect(delete, ctx.task_ctx())
        .await
        .expect("execute the retention delete");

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
