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

//! A write releases `write_lock` before it commits and publishes, so its table
//! can follow the dataset head at any point of that. Its rows are served once,
//! and count once as inline.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::Int64Array;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;

const TABLE: &str = "logs";

async fn insert(ctx: &SessionContext, first: i64, last: i64) {
    ctx.sql(&format!(
        "INSERT INTO {TABLE} SELECT value AS id FROM generate_series({first}, {last})"
    ))
    .await
    .expect("plan the insert")
    .collect()
    .await
    .expect("insert");
}

const NOT_COMMITTED: &str = "an earlier write did not commit within 10 seconds";

async fn count(ctx: &SessionContext) -> i64 {
    try_count(ctx).await.expect("query")
}

async fn try_count(ctx: &SessionContext) -> datafusion_common::Result<i64> {
    let query = format!("SELECT count(id + 0) FROM {TABLE}");
    let batches = ctx.sql(&query).await?.collect().await?;
    Ok(batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int64 count")
        .value(0))
}

/// The rows the table counts as inline: those a scan can see, and those the
/// catalog holds.
fn inline_rows(provider: &CayenneTableProvider) -> (i64, i64) {
    (
        provider.cached_inlined_row_count(),
        provider.durable_inlined_row_count.load(Ordering::Acquire),
    )
}

struct Table {
    provider: CayenneTableProvider,
    catalog: Arc<ObjectNativeCatalog>,
    ctx: SessionContext,
}

impl Table {
    /// An empty table whose inserts go inline, and with `keyed` replace the row
    /// of the same id.
    async fn create(keyed: bool) -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Arc::new(
            ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&bucket),
                ObjectStorePath::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
            )
            .await
            .expect("open the object-native catalog"),
        );
        catalog.init().await.expect("init the catalog");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(TABLE)
        );
        let ctx = SessionContext::new();
        let key: Vec<String> = keyed.then(|| "id".to_string()).into_iter().collect();
        let provider = CayenneTableProviderBuilder::new(
            Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: bucket,
        })
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            primary_key: key.clone(),
            on_conflict: keyed.then(|| OnConflict::Upsert(ColumnReference::new(key))),
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 1_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
        ctx.register_table(TABLE, Arc::new(provider.clone_for_write()))
            .expect("register the table");
        Self {
            provider,
            catalog,
            ctx,
        }
    }

    /// Insert `first..=last` up to the point where only the commit and the
    /// publish are left. A `sealed` write needs no lock of the table for them.
    async fn buffer(&self, first: i64, last: i64, sealed: bool) -> crate::catalog::AfterCommit {
        let ((), write) =
            crate::catalog::with_same_record_commits(insert(&self.ctx, first, last)).await;
        if sealed {
            self.provider.seal_unpublished(write.scope());
        }
        write
    }

    async fn commit(&self, write: &crate::catalog::AfterCommit) {
        write
            .commit_pending_for(self.catalog.as_ref(), self.provider.table_id())
            .await
            .expect("commit");
    }

    /// Start a follow of the head, and give it time to end if nothing holds it.
    async fn start_follow(&self) -> tokio::task::JoinHandle<()> {
        let provider = self.provider.clone_for_write();
        let following = tokio::spawn(async move {
            provider
                .follow_committed_revision()
                .await
                .expect("follow the head");
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        following
    }

    /// Every row is served and counted, before and after a flush.
    async fn holds_inline(&self, rows: i64) {
        assert_eq!(count(&self.ctx).await, rows);
        assert_eq!(inline_rows(&self.provider), (rows, rows));
        let flushed = self.provider.checkpoint_inlined_data().await;
        assert_eq!(flushed.expect("flush"), rows.unsigned_abs());
        assert_eq!(inline_rows(&self.provider), (0, 0), "after the flush");
        assert_eq!(count(&self.ctx).await, rows);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_buffered_before_a_follow_is_served_and_counts_once() {
    for sealed in [true, false] {
        let table = Table::create(false).await;
        insert(&table.ctx, 1, 100).await;
        let write = table.buffer(101, 200, sealed).await;
        let following = table.start_follow().await;
        assert_eq!(count(&table.ctx).await, 100, "before the commit");
        table.commit(&write).await;
        write.run().await;
        following.await.expect("the follow");
        table.holds_inline(200).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_committed_before_a_follow_and_published_after_it_counts_once() {
    for sealed in [true, false] {
        let table = Table::create(false).await;
        insert(&table.ctx, 1, 100).await;
        let write = table.buffer(101, 200, sealed).await;
        table.commit(&write).await;
        let following = table.start_follow().await;
        write.run().await;
        following.await.expect("the follow");
        table.holds_inline(200).await;
    }
}

/// The follow waits for the sequence allocator, which a refill of its block
/// holds for as long as the commit of the refill takes.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_published_while_a_follow_waits_for_a_sequence_refill_is_served() {
    for sealed in [true, false] {
        let table = Table::create(false).await;
        let write = table.buffer(1, 100, sealed).await;
        let allocator = Arc::clone(&table.provider.seq_allocator);
        let refill = allocator.lock().await;
        let following = table.start_follow().await;
        table.commit(&write).await;
        write.run().await;
        drop(refill);
        following.await.expect("the follow");
        table.holds_inline(100).await;
    }
}

/// A query between the commit and the publish sees the old rows or the new
/// ones, not both.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_replaced_around_a_follow_is_served_once() {
    for sealed in [true, false] {
        let table = Table::create(true).await;
        insert(&table.ctx, 1, 100).await;
        let write = table.buffer(1, 100, sealed).await;
        let following = table.start_follow().await;
        table.commit(&write).await;
        assert_eq!(count(&table.ctx).await, 100, "before the publish");
        write.run().await;
        following.await.expect("the follow");
        assert_eq!(count(&table.ctx).await, 100, "after the publish");
    }
}

/// The follow has read the deletion vectors when the write that replaces the
/// rows of a data file commits and publishes.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_of_a_file_replaced_during_a_follow_is_served_once() {
    for sealed in [true, false] {
        let table = Table::create(true).await;
        insert(&table.ctx, 1, 100).await;
        let flushed = table.provider.checkpoint_inlined_data().await;
        assert_eq!(flushed.expect("flush"), 100);
        let write = table.buffer(1, 100, sealed).await;
        let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
        TEST_POST_DELETION_ROWS_READ_HOOKS.lock().insert(
            table.provider.table_id().to_string(),
            Box::new(move || {
                Box::pin(async move {
                    let _ = resumed.await;
                })
            }),
        );
        let following = table.start_follow().await;
        table.commit(&write).await;
        write.run().await;
        resume.send(()).expect("the follow or its hook waits");
        following.await.expect("the follow");
        assert_eq!(count(&table.ctx).await, 100);
    }
}

/// While the writer lease is late, a write whose commit does not land fails the
/// queries that wait for it together, as a head read without an answer does. A
/// background follow that gives up on it leaves nothing for a query to fail with.
#[tokio::test(start_paused = true)]
async fn queries_fail_together_when_a_write_does_not_commit() {
    let table = Table::create(false).await;
    let write = table.buffer(1, 100, true).await;
    table.provider.table_writes.hold_until_boot_ns(0);
    let background = table.provider.write_lock_for_follow(None).await;
    background.expect_err("the write has not committed");
    assert!(table.provider.failed_head_confirmation.lock().is_none());
    let asked = tokio::time::Instant::now();
    let failed = tokio::join!(try_count(&table.ctx), try_count(&table.ctx));
    assert!(asked.elapsed() < 2 * crate::metastore_layout::HEAD_CONFIRM_DEADLINE);
    for failed in [failed.0, failed.1] {
        let error = failed.expect_err("the write has not committed").to_string();
        assert!(error.contains(NOT_COMMITTED), "{error}");
    }
    table.commit(&write).await;
    write.run().await;
    assert_eq!(count(&table.ctx).await, 100);
}

/// Queries wait side by side for a change-stream batch, which may still need the
/// write lock: one that gives up fails no other that the batch then serves.
#[tokio::test(start_paused = true)]
async fn a_query_that_gives_up_on_a_batch_fails_no_other() {
    let table = Table::create(false).await;
    let batch = table.buffer(1, 100, false).await;
    table.provider.table_writes.hold_until_boot_ns(0);
    let half = crate::metastore_layout::HEAD_CONFIRM_DEADLINE / 2;
    let query = |ctx: SessionContext| tokio::spawn(async move { try_count(&ctx).await });
    let first = query(table.ctx.clone());
    tokio::time::sleep(half).await;
    let second = query(table.ctx.clone());
    let error = first.await.expect("the query").expect_err("no commit yet");
    assert!(error.to_string().contains(NOT_COMMITTED), "{error}");
    table.commit(&batch).await;
    batch.run().await;
    assert_eq!(second.await.expect("the query").expect("count"), 100);
}

/// The time a query queues for the write lock is no part of its wait for the
/// writes that have released it.
#[tokio::test(start_paused = true)]
async fn a_query_queued_behind_a_long_write_waits_for_the_next_commit() {
    for sealed in [true, false] {
        let table = Table::create(false).await;
        let write = table.buffer(1, 100, sealed).await;
        table.provider.table_writes.hold_until_boot_ns(0);
        let long_write = table.provider.write_lock.lock().await;
        let ctx = table.ctx.clone();
        let query = tokio::spawn(async move { count(&ctx).await });
        tokio::time::sleep(2 * STAGED_WRITE_DRAIN_TIMEOUT).await;
        drop(long_write);
        tokio::time::sleep(Duration::from_millis(50)).await;
        table.commit(&write).await;
        write.run().await;
        assert_eq!(query.await.expect("the query"), 100);
    }
}
