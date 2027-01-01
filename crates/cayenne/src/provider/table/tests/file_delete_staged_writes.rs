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
        let mut table = Self::empty(name, dir, catalog, DeletionMode::Key).await;
        table
            .seed(&[&[(3, EXPIRED), (5, EXPIRED)], &[(1, 0)], &[(4, EXPIRED)]])
            .await;
        assert_eq!(
            table.provider.cached_inlined_row_count(),
            2,
            "premise: keys 1 and 4 are inline"
        );
        table
    }

    async fn empty(
        name: &'static str,
        dir: &TempDir,
        catalog: &Arc<dyn MetadataCatalog>,
        deletion_mode: DeletionMode,
    ) -> Self {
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
                    deletion_mode,
                    bake_deletion_index_trigger: 1,
                    compaction_trigger_files: 1,
                    cdc_durability: CdcDurability::File,
                    inline_max_rows: 1,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table");
        Self {
            name,
            ctx,
            now: chrono::Utc::now().timestamp_micros(),
            catalog: Arc::clone(catalog),
            provider: Arc::new(provider),
        }
    }

    /// Writes each batch, and opens the table again. One row goes inline, and more
    /// go to a file.
    async fn seed(&mut self, writes: &[&[(i64, i64)]]) {
        for rows in writes {
            self.write(rows).await;
        }
        self.provider
            .drain_in_flight_maintenance()
            .await
            .expect("finish the seed writes' maintenance");
        self.reopen().await;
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

    fn batch(&self, rows: &[(i64, i64)]) -> RecordBatch {
        let (ids, times): (Vec<i64>, Vec<i64>) =
            rows.iter().map(|(id, time)| (*id, self.now + time)).unzip();
        event_time_batch(self.provider.table_schema(), &ids, &times)
    }

    async fn stage(&self, rows: &[(i64, i64)]) -> CayenneCdcWrite {
        self.provider
            .write_cdc_append_stream(single_batch_stream(self.batch(rows)), &self.ctx.task_ctx())
            .await
            .expect("stage the write")
    }

    /// Replaces the table's rows with `rows`, in the main snapshot.
    async fn overwrite(&self, rows: &[(i64, i64)]) {
        let plan = self
            .provider
            .insert_into(
                &self.ctx.state(),
                datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
                    &[vec![self.batch(rows)]],
                    self.provider.table_schema(),
                    None,
                )
                .expect("input"),
                InsertOp::Overwrite,
            )
            .await
            .expect("plan the overwrite");
        collect(plan, self.ctx.task_ctx()).await.expect("overwrite");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn position_compaction_keeps_one_row_for_an_inline_row_a_staged_write_replaces() {
    compact_during_a_staged_write(1, [(1, 2), (2, 2), (3, 1), (5, 1)]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn position_compaction_keeps_one_row_for_a_file_row_a_staged_write_replaces() {
    compact_during_a_staged_write(3, [(1, 0), (2, 2), (3, 2), (5, 1)]).await;
}

/// A write stages between the check for staged writes that compaction of a table with
/// position deletes makes and its `write_lock`. The write replaces key 1, which is
/// inline, or key 3, which is in a file the pass rewrites.
async fn compact_during_a_staged_write(replaced: i64, rows: [(i64, i64); 4]) {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let table = Table::empty(
        "file_delete_position",
        &dir,
        &catalog,
        DeletionMode::Position,
    )
    .await;
    let held = table.provider.hold_post_write_maintenance();
    for rows in [&[(3, 0), (5, 0)][..], &[(3, 1), (5, 1)], &[(1, 0)]] {
        table.write(rows).await;
    }
    assert_eq!(
        table.provider.cached_inlined_row_count(),
        1,
        "premise: key 1 is inline"
    );
    let writer = table.provider.write_lock_arc().lock_owned().await;
    let table = Arc::new(table);
    let (writing, compacting) = (Arc::clone(&table), Arc::clone(&table));
    // `write_lock` is fair: the write, which asks first, takes it first.
    let stage = tokio::spawn(async move { writing.stage(&[(replaced, 2), (2, 2)]).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let compaction = tokio::spawn(async move {
        compacting
            .provider
            .compact_current_snapshot_small_files()
            .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !compaction.is_finished(),
        "premise: compaction waits for `write_lock`"
    );
    drop(writer);
    let staged = stage.await.expect("the write stages");
    let deadline = Instant::now() + TIMEOUT;
    while !(compaction.is_finished() || table.provider.append_admission_held_exclusively()) {
        assert!(
            Instant::now() < deadline,
            "compaction neither waits nor ends"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    staged.finish().await.expect("the write publishes");
    let compacted = tokio::time::timeout(TIMEOUT, compaction).await;
    let compacted = compacted
        .expect("compaction ends")
        .expect("compaction runs");
    assert_eq!(table.rows().await, rows, "key {replaced}");
    assert!(compacted.expect("compaction"), "key {replaced}: compacted");
    drop(held);
    let mut table = Arc::into_inner(table).expect("the tasks ended");
    table.reopen().await;
    assert_eq!(table.rows().await, rows, "key {replaced}: reopened");
}

/// Position compaction leaves its pass, without waiting, after a write that ended
/// unpublished, and compacts once the table is open again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn position_compaction_declines_after_a_write_that_ended_unpublished() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mode = DeletionMode::Position;
    let mut table = Table::empty("file_delete_position_ended", &dir, &catalog, mode).await;
    let held = table.provider.hold_post_write_maintenance();
    for rows in [&[(3, 0), (5, 0)][..], &[(3, 1), (5, 1)], &[(1, 0)]] {
        table.write(rows).await;
    }
    drop(table.stage_replacement().await);
    let pass = table.provider.rewrite_current_snapshot_for_compaction();
    let pass = tokio::time::timeout(TIMEOUT, pass).await;
    assert!(!pass.expect("the pass ends").expect("the pass runs"));
    assert_eq!(table.rows().await, [(1, 0), (3, 1), (5, 1)]);
    drop(held);
    table.reopen().await;
    let rows = [(1, 1), (2, 1), (3, 1), (5, 1)];
    assert_eq!(table.rows().await, rows, "reopened");
    let pass = table
        .provider
        .rewrite_current_snapshot_for_compaction()
        .await;
    assert!(pass.expect("the pass runs"), "the next pass commits");
    assert_eq!(table.rows().await, rows, "compacted");
}

/// Closing the table's maintenance ends the wait of position compaction for a staged
/// write, so a reload does not wait for that write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_maintenance_ends_the_wait_of_position_compaction() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mode = DeletionMode::Position;
    let table = Table::empty("file_delete_position_closed", &dir, &catalog, mode).await;
    let _held = table.provider.hold_post_write_maintenance();
    for rows in [&[(3, 0), (5, 0)][..], &[(3, 1), (5, 1)], &[(1, 0)]] {
        table.write(rows).await;
    }
    let staged = table.stage_replacement().await;
    let provider = Arc::clone(&table.provider);
    let pass =
        tokio::spawn(async move { provider.rewrite_current_snapshot_for_compaction().await });
    let deadline = Instant::now() + TIMEOUT;
    while !table.provider.append_admission_held_exclusively() {
        assert!(!pass.is_finished() && Instant::now() < deadline, "no wait");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    table.provider.maintenance_close.send_replace(true);
    let pass = tokio::time::timeout(TIMEOUT, pass).await;
    let pass = pass.expect("the wait ends").expect("the pass runs");
    assert!(!pass.expect("the pass declines"));
    staged.finish().await.expect("the write publishes");
    assert_eq!(table.rows().await, [(1, 1), (2, 1), (3, 1), (5, 1)]);
}

/// Key 7 is current in the main snapshot, and an expired version in the only
/// protected snapshot replaces it. Retention that removes the expired version does not
/// bring the replaced one back, with or without a write staged meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduled_retention_does_not_bring_back_a_replaced_row() {
    for staging in [false, true] {
        let dir = tempfile::tempdir().expect("temp dir");
        let catalog = catalog_in(&dir).await;
        let mut table =
            Table::empty("file_delete_replaced", &dir, &catalog, DeletionMode::Key).await;
        let held = table.provider.hold_post_write_maintenance();
        table.overwrite(&[(7, 0), (8, 0)]).await;
        table.write(&[(3, EXPIRED), (7, EXPIRED)]).await;
        let staged = if staging {
            table.write(&[(1, 0)]).await;
            Some(table.stage_replacement().await)
        } else {
            None
        };
        assert_eq!(table.provider.protected_snapshot_ids().len(), 1, "premise");
        assert_eq!(ended(table.start_delete(true)).await, Ok(2), "keys 3 and 7");
        let mut rows = if staging { vec![(1, 0)] } else { vec![] };
        rows.push((8, 0));
        assert_eq!(table.rows().await, rows, "staging: {staging}");
        if let Some(staged) = staged {
            staged.finish().await.expect("the write publishes");
            rows = vec![(1, 1), (2, 1), (8, 0)];
        }
        assert_eq!(ended(table.start_delete(true)).await, Ok(0));
        table.provider.drain_orphan_dv_sweep(1).await;
        assert_eq!(table.rows().await, rows, "staging: {staging}: next pass");
        drop(held);
        table.reopen().await;
        assert_eq!(table.rows().await, rows, "staging: {staging}: reopened");
        table.write(&[(7, 2), (9, 2)]).await;
        rows.insert(rows.len() - 1, (7, 2));
        rows.push((9, 2));
        assert_eq!(table.rows().await, rows, "staging: {staging}: key 7 again");
    }
}

/// Retention removes the expired rows after a full rewrite read them and before it
/// commits. The rewrite does not commit them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_does_not_bring_back_rows_retention_removed_meanwhile() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let table = Table::empty("file_delete_rewrite", &dir, &catalog, DeletionMode::Key).await;
    let held = table.provider.hold_post_write_maintenance();
    table.overwrite(&[(7, 0), (8, 0)]).await;
    table.write(&[(3, EXPIRED), (7, EXPIRED)]).await;
    let mut table = Arc::new(table);
    let retention = Arc::clone(&table);
    let deleted = Arc::new(ParkingMutex::new(None));
    let outcome = Arc::clone(&deleted);
    *table.provider.test_pre_publish_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let ended = ended(retention.start_delete(true)).await;
            *outcome.lock() = Some(ended);
        })
    }));
    let rewrite = table
        .provider
        .rewrite_current_snapshot_for_compaction()
        .await;
    assert_eq!(deleted.lock().take(), Some(Ok(2)), "premise: keys 3 and 7");
    assert_eq!(table.rows().await, [(8, 0)]);
    assert!(
        !rewrite.expect("rewrite"),
        "the pass is left to the next trigger"
    );
    let rewrite = table
        .provider
        .rewrite_current_snapshot_for_compaction()
        .await;
    assert!(rewrite.expect("rewrite"), "the next pass commits");
    assert_eq!(table.rows().await, [(8, 0)]);
    assert!(
        table.provider.protected_snapshot_ids().is_empty(),
        "the rewrite folded the empty snapshot"
    );
    drop(held);
    let table = Arc::get_mut(&mut table).expect("the retention pass ended");
    table.reopen().await;
    assert_eq!(table.rows().await, [(8, 0)], "reopened");
}

/// The empty snapshot goes once the main snapshot holds no file, so a table whose
/// rows all expired holds none, and is not left looking like one with rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_leaves_no_snapshot_in_a_table_without_files() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mut table = Table::empty("file_delete_all", &dir, &catalog, DeletionMode::Key).await;
    let held = table.provider.hold_post_write_maintenance();
    table.overwrite(&[(7, 0), (8, 0)]).await;
    table.write(&[(3, EXPIRED), (7, EXPIRED)]).await;
    assert_eq!(ended(table.start_delete(true)).await, Ok(2), "keys 3 and 7");
    assert_eq!(table.provider.protected_snapshot_ids().len(), 1);
    assert_eq!(table.rows().await, [(8, 0)]);
    // Later, the rows of the main snapshot expire too.
    table.now -= 2 * CUTOFF;
    let deleted = ended(table.start_delete(true)).await;
    assert_eq!(deleted, Ok(2), "the file with keys 7 and 8");
    assert!(table.provider.protected_snapshot_ids().is_empty());
    assert!(!table.provider.holds_rows().await.expect("holds rows"));
    drop(held);
    table.reopen().await;
    assert!(table.provider.protected_snapshot_ids().is_empty());
    assert_eq!(table.rows().await, [] as [(i64, i64); 0]);
}

/// When the empty snapshot cannot be registered, a client's delete removes nothing.
/// Scheduled retention removes the expired files of the main snapshot, which frees
/// space on a full volume, and reports the error once it has nothing else to remove.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_registration_of_the_empty_snapshot_removes_no_protected_file() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let table = Table::empty("file_delete_fails", &dir, &catalog, DeletionMode::Key).await;
    let _held = table.provider.hold_post_write_maintenance();
    // The overwrite gives key 9 a file of its own.
    table.overwrite(&[(7, 0), (8, 0), (9, EXPIRED)]).await;
    table.write(&[(3, EXPIRED), (7, EXPIRED)]).await;
    let rows = [(3, EXPIRED), (7, EXPIRED), (8, 0), (9, EXPIRED)];
    assert_eq!(table.rows().await, rows);
    let metastore = rusqlite::Connection::open(dir.path().join("metadata").join("cayenne.db"))
        .expect("open the metastore");
    metastore
        .execute_batch(
            "CREATE TRIGGER refuse BEFORE INSERT ON cayenne_snapshot_sequence \
             BEGIN SELECT RAISE(ABORT, 'refused here'); END",
        )
        .expect("refuse new snapshots");
    let refused = ended(table.start_delete(false)).await;
    refused.expect_err("the client's delete fails");
    assert_eq!(table.rows().await, rows, "it removed nothing");
    assert_eq!(ended(table.start_delete(true)).await, Ok(1), "key 9");
    let rows = [(3, EXPIRED), (7, EXPIRED), (8, 0)];
    assert_eq!(table.rows().await, rows, "no replaced row came back");
    let refused = ended(table.start_delete(true)).await;
    refused.expect_err("nothing else can be removed");
    assert_eq!(table.rows().await, rows);
    metastore
        .execute_batch("DROP TRIGGER refuse")
        .expect("accept new snapshots");
    assert_eq!(ended(table.start_delete(true)).await, Ok(2), "keys 3 and 7");
    assert_eq!(table.rows().await, [(8, 0)]);
}

/// A protected snapshot that cannot be read does not stop scheduled retention from
/// removing the expired files of the main snapshot. A client's delete removes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_removes_the_main_files_beside_an_unreadable_snapshot() {
    let dir = tempfile::tempdir().expect("temp dir");
    let catalog = catalog_in(&dir).await;
    let mut table = Table::empty("file_delete_unreadable", &dir, &catalog, DeletionMode::Key).await;
    // The overwrite gives key 9 a file of its own.
    table.overwrite(&[(7, 0), (8, 0), (9, EXPIRED)]).await;
    table.write(&[(3, EXPIRED), (7, EXPIRED)]).await;
    table.reopen().await;
    let _held = table.provider.hold_post_write_maintenance();
    let snapshot = table.provider.protected_snapshot_ids();
    let [snapshot] = snapshot.iter().collect::<Vec<_>>()[..] else {
        panic!("premise: one protected snapshot");
    };
    let directory = walk(&dir.path().join("data"))
        .into_iter()
        .find(|path| path.is_dir() && path.ends_with(snapshot))
        .expect("the snapshot's directory");
    let [file] = &walk(&directory)[..] else {
        panic!("premise: one file");
    };
    let content = std::fs::read(file).expect("read the file");
    std::fs::write(file, vec![0; content.len()]).expect("damage the file");
    let refused = ended(table.start_delete(false)).await;
    refused.expect_err("the client's delete fails");
    assert_eq!(ended(table.start_delete(true)).await, Ok(1), "key 9");
    let refused = ended(table.start_delete(true)).await;
    refused.expect_err("nothing else can be removed");
    std::fs::write(file, content).expect("repair the file");
    table.reopen().await;
    assert_eq!(
        table.rows().await,
        [(3, EXPIRED), (7, EXPIRED), (8, 0)],
        "no replaced row came back"
    );
    assert_eq!(ended(table.start_delete(true)).await, Ok(2), "keys 3 and 7");
    assert_eq!(table.rows().await, [(8, 0)]);
}

/// Every file and directory under `directory`.
fn walk(directory: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(directory).expect("list a directory") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            found.extend(walk(&path));
        }
        found.push(path);
    }
    found
}
