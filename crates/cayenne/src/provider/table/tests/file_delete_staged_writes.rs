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

//! A delete on the time retention column removes whole files, and first moves the
//! inline rows to a file. A staged write that replaces one of those rows holds an
//! unpublished tombstone for its inline copy, which does not reach the copy in the
//! file. These tests run such a delete while a write is staged, and check what it
//! deleted and the rows left, before and after a reopen.

use super::*;
use crate::TimeRetentionFilterBuilder;
use crate::metadata::{CdcDurability, DeletionMode};
use datafusion_table_providers::util::column_reference::ColumnReference;

const TIMEOUT: Duration = Duration::from_secs(10);
/// Times are offsets in microseconds from a table's `now`.
const EXPIRED: i64 = -10_000_000;
const CUTOFF: i64 = -5_000_000;

/// How many rows a delete removed, or its error.
type Outcome = std::result::Result<u64, String>;

async fn catalog_in(dir: &TempDir) -> Arc<dyn MetadataCatalog> {
    let metadata = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata).expect("metadata dir");
    let url = format!("sqlite://{}/cayenne.db", metadata.to_string_lossy());
    let catalog = Arc::new(CayenneCatalog::new(url).expect("catalog")) as Arc<dyn MetadataCatalog>;
    catalog.init().await.expect("initialize the catalog");
    catalog
}

struct Table {
    name: &'static str,
    ctx: SessionContext,
    now: i64,
    catalog: Arc<dyn MetadataCatalog>,
    provider: Arc<CayenneTableProvider>,
}

impl Table {
    /// A table with the expired key 3 in a file, and the current key 1 and the
    /// expired key 4 in the inline tier.
    async fn seeded(name: &'static str, dir: &TempDir, catalog: &Arc<dyn MetadataCatalog>) -> Self {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "event_time",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
        ]));
        let key = vec!["id".to_string()];
        let provider = Self::builder(&ctx, catalog, &schema)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema,
                primary_key: key.clone(),
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(key))),
                base_path: dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: VortexConfig {
                    deletion_mode: DeletionMode::Key,
                    cdc_durability: CdcDurability::File,
                    inline_max_rows: 1,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table");
        let mut table = Self {
            name,
            ctx,
            now: chrono::Utc::now().timestamp_micros(),
            catalog: Arc::clone(catalog),
            provider: Arc::new(provider),
        };
        for rows in [
            &[(3, EXPIRED), (5, EXPIRED)][..],
            &[(1, 0)],
            &[(4, EXPIRED)],
        ] {
            table.write(rows).await;
        }
        table
            .provider
            .drain_in_flight_maintenance()
            .await
            .expect("finish the seed writes' maintenance");
        table.reopen().await;
        assert_eq!(
            table.provider.cached_inlined_row_count(),
            2,
            "premise: keys 1 and 4 are inline"
        );
        table
    }

    fn builder(
        ctx: &SessionContext,
        catalog: &Arc<dyn MetadataCatalog>,
        schema: &SchemaRef,
    ) -> CayenneTableProviderBuilder {
        let year = 365 * 24 * 3600;
        let retention =
            TimeRetentionFilterBuilder::try_new("event_time", year, schema).expect("retention");
        CayenneTableProviderBuilder::new(Arc::clone(catalog), ctx.runtime_env())
            .with_time_retention_filter_builder(retention)
    }

    async fn reopen(&mut self) {
        let schema = self.provider.table_schema();
        let opened = Self::builder(&self.ctx, &self.catalog, &schema)
            .open(self.name)
            .await
            .expect("open the table");
        self.provider = Arc::new(opened);
    }

    async fn stage(&self, rows: &[(i64, i64)]) -> CayenneCdcWrite {
        let (ids, times): (Vec<i64>, Vec<i64>) =
            rows.iter().map(|(id, time)| (*id, self.now + time)).unzip();
        let batch = event_time_batch(self.provider.table_schema(), &ids, &times);
        self.provider
            .write_cdc_append_stream(single_batch_stream(batch), &self.ctx.task_ctx())
            .await
            .expect("stage the write")
    }

    async fn write(&self, rows: &[(i64, i64)]) {
        let staged = self.stage(rows).await;
        staged.finish().await.expect("publish the write");
    }

    /// Stages new versions of the inline key 1 and of the absent key 2.
    async fn stage_replacement(&self) -> CayenneCdcWrite {
        let staged = self.stage(&[(1, 1), (2, 1)]).await;
        assert!(
            self.provider.inline_changes_unpublished(),
            "premise: the write holds an unpublished tombstone of key 1"
        );
        staged
    }

    /// Starts `DELETE … WHERE event_time < CUTOFF`. `scheduled` marks it as the
    /// runtime's retention check does.
    fn start_delete(&self, scheduled: bool) -> tokio::task::JoinHandle<Outcome> {
        let filter = datafusion_expr::col("event_time").lt(datafusion_expr::lit(
            ScalarValue::TimestampMicrosecond(Some(self.now + CUTOFF), Some("UTC".into())),
        ));
        assert!(
            self.provider
                .file_based_deletes_preferred(std::slice::from_ref(&filter)),
            "premise: the delete removes whole files"
        );
        let mut config = datafusion::prelude::SessionConfig::new();
        if scheduled {
            config = config.with_extension(Arc::new(util::session_state::TimeRetentionDelete));
        }
        let ctx = SessionContext::new_with_config_rt(config, self.ctx.runtime_env());
        let provider = Arc::clone(&self.provider);
        tokio::spawn(async move {
            let plan = provider
                .delete_from(&ctx.state(), vec![filter])
                .await
                .map_err(|error| error.to_string())?;
            let batches = collect(plan, ctx.task_ctx())
                .await
                .map_err(|error| error.to_string())?;
            let counts = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("the deleted count");
            Ok(counts.value(0))
        })
    }

    async fn rows(&self) -> Vec<(i64, i64)> {
        use arrow::array::{Int64Array, TimestampMicrosecondArray};

        let ctx = SessionContext::new();
        let plan = self.provider.scan(&ctx.state(), None, &[], None).await;
        let batches = collect(plan.expect("plan the scan"), ctx.task_ctx()).await;
        let mut rows = Vec::new();
        for batch in batches.expect("scan") {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
            let times = batch
                .column(1)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>();
            let (ids, times) = (ids.expect("ids"), times.expect("times"));
            rows.extend((0..batch.num_rows()).map(|i| (ids.value(i), times.value(i) - self.now)));
        }
        rows.sort_unstable();
        rows
    }
}

async fn ended(delete: tokio::task::JoinHandle<Outcome>) -> Outcome {
    tokio::time::timeout(TIMEOUT, delete)
        .await
        .expect("the delete ends")
        .expect("the delete runs")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_file_delete_keeps_one_row_for_a_key_a_staged_write_replaces() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mut table = Table::seeded("file_delete_sql", &dir, &catalog).await;
    let held = table.provider.hold_post_write_maintenance();
    let staged = table.stage_replacement().await;
    let delete = table.start_delete(false);
    let deadline = Instant::now() + TIMEOUT;
    while !(delete.is_finished() || table.provider.append_admission_held_exclusively()) {
        assert!(
            Instant::now() < deadline,
            "the delete neither waits nor ends"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    staged.finish().await.expect("the write publishes");
    let deleted = ended(delete).await;
    assert_eq!(table.rows().await, [(1, 1), (2, 1)]);
    assert_eq!(deleted, Ok(3), "the expired keys 3, 4 and 5");
    drop(held);
    table.reopen().await;
    assert_eq!(table.rows().await, [(1, 1), (2, 1)], "reopened");
}

/// Scheduled retention does not wait: it removes the expired files, and leaves the
/// expired inline key 4 to the next pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduled_retention_leaves_inline_rows_while_a_staged_write_replaces_one() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mut table = Table::seeded("file_delete_scheduled", &dir, &catalog).await;
    let held = table.provider.hold_post_write_maintenance();
    let staged = table.stage_replacement().await;
    assert_eq!(ended(table.start_delete(true)).await, Ok(2), "keys 3 and 5");
    assert_eq!(table.rows().await, [(1, 0), (4, EXPIRED)]);
    staged.finish().await.expect("the write publishes");
    assert_eq!(table.rows().await, [(1, 1), (2, 1), (4, EXPIRED)]);
    assert_eq!(ended(table.start_delete(true)).await, Ok(1), "key 4");
    drop(held);
    table.reopen().await;
    assert_eq!(table.rows().await, [(1, 1), (2, 1)], "reopened");
}

/// A delete with no inline row to protect does not wait for a staged write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_file_delete_does_not_wait_for_a_write_that_replaces_no_inline_row() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mut table = Table::seeded("file_delete_no_wait", &dir, &catalog).await;
    table.write(&[(1, 1), (2, 1)]).await;
    let held = table.provider.hold_post_write_maintenance();
    let staged = table.stage(&[(3, 1), (8, 1)]).await;
    assert!(
        table.provider.has_inflight_staging_appends(),
        "premise: the write is staged and not published"
    );
    assert_eq!(ended(table.start_delete(false)).await, Ok(3));
    assert_eq!(table.rows().await, [(1, 1), (2, 1)]);
    staged.finish().await.expect("the write publishes");
    let rows = [(1, 1), (2, 1), (3, 1), (8, 1)];
    assert_eq!(table.rows().await, rows);
    drop(held);
    table.reopen().await;
    assert_eq!(table.rows().await, rows, "reopened");
}

/// A write that ended after its commit and before its publish leaves its
/// tombstone pending until the table is opened again. A client's delete reports that
/// it was not applied, without waiting. Scheduled retention still removes the expired
/// files, and the change stream goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_file_delete_is_refused_after_a_write_that_ended_unpublished() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mut table = Table::seeded("file_delete_abandoned", &dir, &catalog).await;
    let held = table.provider.hold_post_write_maintenance();
    drop(table.stage_replacement().await);
    let error = ended(table.start_delete(false)).await;
    let error = error.expect_err("the delete is not applied");
    assert!(
        error.contains("'file_delete_abandoned'") && error.contains("did not finish"),
        "{error}"
    );
    assert_eq!(
        table.rows().await,
        [(1, 0), (3, EXPIRED), (4, EXPIRED), (5, EXPIRED)],
        "the refused delete removed nothing"
    );
    assert_eq!(ended(table.start_delete(true)).await, Ok(2), "keys 3 and 5");
    table.write(&[(6, 1), (7, 1)]).await;
    drop(held);
    table.reopen().await;
    assert_eq!(ended(table.start_delete(false)).await, Ok(1), "key 4");
    assert_eq!(table.rows().await, [(1, 1), (2, 1), (6, 1), (7, 1)]);
}

/// Two tables of one catalog: a write staged to one does not delay, or change, a
/// delete from the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_file_delete_does_not_wait_for_a_write_staged_to_another_table() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mut written = Table::seeded("file_delete_written", &dir, &catalog).await;
    let mut other = Table::seeded("file_delete_other", &dir, &catalog).await;
    let held = written.provider.hold_post_write_maintenance();
    let staged = written.stage_replacement().await;
    other.write(&[(1, 2), (2, 2)]).await;
    assert_eq!(ended(other.start_delete(false)).await, Ok(3));
    assert_eq!(other.rows().await, [(1, 2), (2, 2)]);
    staged.finish().await.expect("the write publishes");
    assert_eq!(ended(written.start_delete(false)).await, Ok(3));
    drop(held);
    for (table, rows) in [
        (&mut written, [(1, 1), (2, 1)]),
        (&mut other, [(1, 2), (2, 2)]),
    ] {
        assert_eq!(table.rows().await, rows, "{}", table.name);
        table.reopen().await;
        assert_eq!(table.rows().await, rows, "{}: reopened", table.name);
    }
}

/// The flush itself refuses, for a caller that did not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_flush_for_a_delete_is_refused_while_a_staged_write_replaces_a_row() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let table = Table::seeded("file_delete_flush", &dir, &catalog).await;
    let _held = table.provider.hold_post_write_maintenance();
    let staged = table.stage_replacement().await;
    let writer = table.provider.write_lock().lock().await;
    let flushed = table
        .provider
        .checkpoint_inlined_data_if_present_for_delete()
        .await;
    drop(writer);
    let error = flushed.expect_err("the flush is refused").to_string();
    assert!(error.contains("'file_delete_flush'"), "{error}");
    staged.finish().await.expect("the write publishes");
    assert_eq!(
        table.rows().await,
        [(1, 1), (2, 1), (3, EXPIRED), (4, EXPIRED), (5, EXPIRED)]
    );
}
