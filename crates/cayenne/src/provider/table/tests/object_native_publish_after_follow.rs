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
//! can stop writing the dataset and follow the head at any point of that. Its
//! rows are served once, and count once as inline.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::Int64Array;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;
use object_store_sim::{
    Op,
    fault::{Fault, FaultStore},
};

const TABLE: &str = "logs";

/// Insert `first..=last`, each row with `first` as its `batch`.
async fn insert(ctx: &SessionContext, first: i64, last: i64) {
    try_insert(ctx, first, last).await.expect("insert");
}

async fn try_insert(ctx: &SessionContext, first: i64, last: i64) -> datafusion_common::Result<()> {
    let insert = format!(
        "INSERT INTO {TABLE} SELECT value AS id, {first} AS batch \
         FROM generate_series({first}, {last})"
    );
    ctx.sql(&insert).await?.collect().await.map(|_| ())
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

async fn open_catalog(bucket: &Arc<dyn ObjectStore>) -> Arc<ObjectNativeCatalog> {
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    Arc::new(catalog)
}

fn builder(
    bucket: &Arc<dyn ObjectStore>,
    catalog: &Arc<ObjectNativeCatalog>,
    data_url: &str,
    ctx: &SessionContext,
) -> CayenneTableProviderBuilder {
    CayenneTableProviderBuilder::new(
        Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(ObjectStoreConfig {
        url: url::Url::parse(data_url).expect("data url"),
        store: Arc::clone(bucket),
    })
}

struct Table {
    faults: Arc<FaultStore>,
    bucket: Arc<dyn ObjectStore>,
    data_url: String,
    provider: CayenneTableProvider,
    catalog: Arc<ObjectNativeCatalog>,
    ctx: SessionContext,
}

impl Table {
    /// An empty table whose inserts go inline, and with `keyed` replace the row
    /// of the same id.
    async fn create(keyed: bool) -> Self {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let bucket: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let catalog = open_catalog(&bucket).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(TABLE)
        );
        let ctx = SessionContext::new();
        let key: Vec<String> = keyed.then(|| "id".to_string()).into_iter().collect();
        let provider = builder(&bucket, &catalog, &data_url, &ctx)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("batch", DataType::Int64, false),
                ])),
                primary_key: key.clone(),
                on_conflict: keyed.then(|| OnConflict::Upsert(ColumnReference::new(key))),
                base_path: data_url.clone(),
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
            faults,
            bucket,
            data_url,
            provider,
            catalog,
            ctx,
        }
    }

    /// A session over the same table as a reload in this instance opens it, or
    /// as `another_instance` that takes the dataset over does.
    async fn reopen(&self, another_instance: bool) -> (Arc<CayenneTableProvider>, SessionContext) {
        let ctx = SessionContext::new();
        let provider = if another_instance {
            let catalog = open_catalog(&self.bucket).await;
            builder(&self.bucket, &catalog, &self.data_url, &ctx)
        } else {
            builder(&self.bucket, &self.catalog, &self.data_url, &ctx)
                .with_snapshot_dir_pins(self.provider.snapshot_dir_pins())
        }
        .open(TABLE)
        .await
        .expect("open the table again");
        let provider = Arc::new(provider);
        ctx.register_table(TABLE, Arc::clone(&provider) as Arc<dyn TableProvider>)
            .expect("register the table");
        (provider, ctx)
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

    /// Stop the table's writes for good, as handing the dataset over does before
    /// it commits what was accepted.
    fn hand_over(&self) {
        self.provider.table_writes.set(false);
    }

    /// Start a follow of the head once the table writes no more, and give it
    /// time to end if nothing holds it.
    async fn start_follow(&self) -> tokio::task::JoinHandle<()> {
        self.hand_over();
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

    /// Every row is served, and counts as inline.
    async fn holds_inline(&self, rows: i64) {
        assert_eq!(count(&self.ctx).await, rows);
        assert_eq!(inline_rows(&self.provider), (rows, rows));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_buffered_before_a_follow_is_served_and_counts_once() {
    for sealed in [true, false] {
        let table = Table::create(false).await;
        insert(&table.ctx, 1, 100).await;
        let write = table.buffer(101, 200, sealed).await;
        let following = table.start_follow().await;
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

/// A query that arrives between the commit and the publish sees the old rows or
/// the new ones, not both.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_replaced_around_a_follow_is_served_once() {
    for sealed in [true, false] {
        let table = Table::create(true).await;
        insert(&table.ctx, 1, 100).await;
        let write = table.buffer(1, 100, sealed).await;
        let following = table.start_follow().await;
        table.commit(&write).await;
        let (served, ()) = tokio::join!(count(&table.ctx), async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            write.run().await;
        });
        assert_eq!(served, 100, "asked before the publish");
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

/// Once the table writes no more, a write whose commit does not land fails the
/// queries that wait for it together, as a head read without an answer does. A
/// background follow that gives up on it leaves nothing for a query to fail with.
#[tokio::test(start_paused = true)]
async fn queries_fail_together_when_a_write_does_not_commit() {
    let table = Table::create(false).await;
    let write = table.buffer(1, 100, true).await;
    table.hand_over();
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
    table.hand_over();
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
        table.hand_over();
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

/// While the renewal of the writer lease is late, queries wait for no write of
/// their own instance: they serve what it published, as before the renewal was
/// late.
#[tokio::test(flavor = "multi_thread")]
async fn queries_answer_beside_an_open_batch_while_a_renewal_is_late() {
    for sealed in [true, false] {
        let table = Table::create(false).await;
        insert(&table.ctx, 1, 100).await;
        let batch = table.buffer(101, 200, sealed).await;
        table.provider.table_writes.hold_until_boot_ns(0);
        assert_eq!(count(&table.ctx).await, 100, "before the commit");
        table.commit(&batch).await;
        assert_eq!(count(&table.ctx).await, 100, "before the publish");
        batch.run().await;
        table.holds_inline(200).await;
    }
}

/// The follow that finds another instance has taken the dataset over waits for
/// a write that committed before that and has not published.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_committed_before_a_takeover_and_published_after_it_counts_once() {
    for sealed in [true, false] {
        let table = Table::create(false).await;
        insert(&table.ctx, 1, 100).await;
        let write = table.buffer(101, 200, sealed).await;
        table.commit(&write).await;
        table.provider.table_writes.hold_until_boot_ns(0);
        let next = open_catalog(&table.bucket).await;
        next.get_table(TABLE).await.expect("take the dataset over");
        let provider = table.provider.clone_for_write();
        let following = tokio::spawn(async move { provider.follow_committed_revision().await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            table.provider.table_writes.after_suspension(),
            crate::catalog::AfterSuspension::Ended,
            "precondition: the follow found the takeover"
        );
        write.run().await;
        following
            .await
            .expect("the follow ends")
            .expect("follow the head");
        table.holds_inline(200).await;
    }
}

/// A table opened before another instance took the dataset over serves that
/// instance's rows, also once its own instance writes again and is late to renew.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_from_before_a_takeover_serves_the_other_instances_rows() {
    let table = Table::create(false).await;
    insert(&table.ctx, 1, 100).await;
    let (_, next) = table.reopen(true).await;
    insert(&next, 101, 200).await;
    let gate = &table.provider.table_writes;
    gate.hold_until_boot_ns(0);
    assert_eq!(count(&table.ctx).await, 200, "after the takeover");
    insert(&next, 201, 300).await;
    gate.set(true);
    assert!(gate.suspend(), "precondition: its instance writes again");
    assert_eq!(count(&table.ctx).await, 300, "at the next late renewal");
}

/// A table a reload replaced serves the rows its replacement wrote, while the
/// renewal of the writer lease is late.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_serves_its_replacements_rows_while_a_renewal_is_late() {
    let table = Table::create(false).await;
    insert(&table.ctx, 1, 100).await;
    let (_, replacement) = table.reopen(false).await;
    insert(&replacement, 101, 200).await;
    table.provider.table_writes.hold_until_boot_ns(0);
    assert_eq!(count(&table.ctx).await, 200);
}

/// A query that meets a takeover after it confirmed the head starts again: this
/// table's own state and the other instance's commits are no one state.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_meets_a_takeover_serves_every_row() {
    for sealed in [true, false] {
        let table = Arc::new(Table::create(true).await);
        insert(&table.ctx, 1, 100).await;
        assert_eq!(count(&table.ctx).await, 100);
        let write = table.buffer(51, 150, sealed).await;
        table.commit(&write).await;
        table.provider.table_writes.hold_until_boot_ns(0);
        let (met, takeover) = tokio::sync::oneshot::channel::<()>();
        let own = Arc::clone(&table);
        *table.provider.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let (next, _) = own.reopen(true).await;
                next.checkpoint_inlined_data().await.expect("flush");
                own.catalog
                    .follow_commits(own.provider.table_id(), 0)
                    .await
                    .expect("stop writing");
                write.run().await;
                met.send(()).expect("the test waits");
            })
        }));
        let rows = try_count(&table.ctx).await;
        takeover
            .await
            .expect("precondition: the query met the takeover");
        assert_eq!(rows.map_err(|error| error.to_string()), Ok(150));
    }
}

/// While a change batch is partly visible, queries read the table from before
/// it. Another instance's commits since are not in that.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_during_a_batch_serves_the_rows_of_a_takeover() {
    let table = Table::create(false).await;
    insert(&table.ctx, 1, 100).await;
    assert_eq!(count(&table.ctx).await, 100);
    let before = table.provider.capture_before_batch().await;
    assert!(before.is_some(), "precondition: the table is captured");
    let batch = table.provider.show_batch_whole(before).await;
    table.provider.table_writes.hold_until_boot_ns(0);
    let (_, next) = table.reopen(true).await;
    insert(&next, 101, 200).await;
    let ctx = table.ctx.clone();
    let query = tokio::spawn(async move { count(&ctx).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(batch);
    assert_eq!(query.await.expect("the query"), 200);
}

/// A commit whose answer was lost is in the head and not yet known to the
/// table. Read back, it is one more commit of the table's own.
#[tokio::test]
async fn a_write_whose_commit_answer_was_lost_is_served_once() {
    let table = Table::create(false).await;
    insert(&table.ctx, 1, 100).await;
    table.faults.arm(Op::Cas, is_head, Fault::DropResponse);
    insert(&table.ctx, 101, 200).await;
    table.provider.table_writes.hold_until_boot_ns(0);
    table.holds_inline(200).await;
}

/// While the head cannot be read back either, queries fail; then the table
/// takes that commit from the head, as it would another instance's.
#[tokio::test(start_paused = true)]
async fn a_write_whose_outcome_stayed_unknown_is_served_once() {
    let table = Table::create(false).await;
    insert(&table.ctx, 1, 100).await;
    table.faults.arm(Op::Cas, is_head, Fault::DropResponse);
    table.faults.fail_while(Op::Get, is_head);
    table.faults.fail_while(Op::GetConditional, is_head);
    let written = try_insert(&table.ctx, 101, 200).await;
    let error = written.expect_err("no answer").to_string();
    assert!(error.contains("is unknown"), "{error}");
    table.provider.table_writes.hold_until_boot_ns(0);
    let error = try_count(&table.ctx).await.expect_err("no head read");
    assert!(error.to_string().contains("did not respond"), "{error}");
    table.faults.clear_rules();
    table.holds_inline(200).await;
}

fn is_head(path: &ObjectStorePath) -> bool {
    path.filename() == Some("head")
}

/// The outgoing table is asked to read before the old scope's owner can
/// publish (or learn that the log refused the commit). Only the new head
/// decides whether those rows exist. Releasing the scope cannot change it.
#[rstest::rstest]
#[case::committed(true)]
#[case::refused(false)]
#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_settles_a_deferred_inline_write_before_it_publishes(#[case] committed: bool) {
    let table = Table::create(false).await;
    insert(&table.ctx, 1, 10).await;
    let write = table.buffer(11, 20, true).await;
    if committed {
        table.commit(&write).await;
    }
    table.provider.table_writes.hold_until_boot_ns(0);
    let (_, next) = table.reopen(true).await;
    insert(&next, 21, 30).await;
    let expected: Vec<i64> = (1..=30)
        .filter(|id| committed || !(11..=20).contains(id))
        .collect();
    assert_eq!(served_ids(&table.ctx).await, expected);
    assert!(table.provider.table_writes.ended());
    if committed {
        write.run().await;
    } else {
        write
            .commit_pending_for(table.catalog.as_ref(), table.provider.table_id())
            .await
            .expect_err("the old commit cannot land after the takeover");
        drop(write);
    }
    assert_eq!(served_ids(&table.ctx).await, expected);
    let count = i64::try_from(expected.len()).expect("row count");
    table.holds_inline(count).await;
}

/// The old writer's last scope is dropped unpublished after a takeover, before
/// any query reads the new head. That head decides whether its rows, and the
/// rows they replace in a keyed table, are served, and no query is refused.
#[rstest::rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_write_abandoned_at_a_takeover_refuses_no_query(
    #[values(true, false)] committed: bool,
    #[values(true, false)] keyed: bool,
) {
    let table = Table::create(keyed).await;
    insert(&table.ctx, 1, 10).await;
    let first = if keyed { 6 } else { 11 };
    let write = table.buffer(first, 20, true).await;
    if committed {
        table.commit(&write).await;
    }
    table.provider.table_writes.hold_until_boot_ns(0);
    let (_, next) = table.reopen(true).await;
    insert(&next, 21, 30).await;
    if committed {
        table
            .catalog
            .follow_replica_view(table.provider.table_id(), 0)
            .await
            .expect("the log reads the new head");
    } else {
        write
            .commit_pending_for(table.catalog.as_ref(), table.provider.table_id())
            .await
            .expect_err("the old commit cannot land after the takeover");
    }
    drop(write);
    assert!(!table.provider.refuses_work_until_reload());
    let batch = |id| match id {
        21.. => 21,
        id if committed && id >= first => first,
        _ => 1,
    };
    let expected: Vec<(i64, i64)> = (1..=30)
        .filter(|id| committed || !(11..=20).contains(id))
        .map(|id| (id, batch(id)))
        .collect();
    assert_eq!(served_rows(&table.ctx).await, expected);
    let count = i64::try_from(expected.len()).expect("row count");
    table.holds_inline(count).await;
}

async fn served_ids(ctx: &SessionContext) -> Vec<i64> {
    let rows = served_rows(ctx).await;
    rows.into_iter().map(|(id, _)| id).collect()
}

/// Each row's `id` and `batch`, in the order of `id`.
async fn served_rows(ctx: &SessionContext) -> Vec<(i64, i64)> {
    let batches = ctx
        .sql("SELECT id, batch FROM logs ORDER BY id")
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("read the rows");
    let mut rows = Vec::new();
    for batch in batches {
        let [ids, values] = [0, 1].map(|column| {
            let column = batch.column(column).as_any().downcast_ref::<Int64Array>();
            column.expect("int64 column").values()
        });
        rows.extend(ids.iter().copied().zip(values.iter().copied()));
    }
    rows
}

/// A table is replaced in the same instance. The shared log moves rows
/// into a file after the old provider reads the head and before it
/// captures its scan. Its inline rows and files must use the same view.
#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_flush_during_capture_keeps_the_followed_rows() {
    let table = Table::create(false).await;
    table.provider.set_replica_view_lag(Duration::ZERO);
    insert(&table.ctx, 1, 10).await;
    let (replacement, next) = table.reopen(false).await;
    insert(&next, 11, 20).await;
    let gate = table.provider.table_writes.clone();
    assert!(gate.suspend());
    *table.provider.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            gate.set(true);
            assert_eq!(
                replacement.checkpoint_inlined_data().await.expect("flush"),
                20
            );
        })
    }));
    let expected: Vec<_> = (1..=20).collect();
    assert_eq!(served_ids(&table.ctx).await, expected);
    assert!(
        table
            .provider
            .test_pre_scan_capture_fence_hook
            .lock()
            .is_none()
    );
    insert(&next, 21, 30).await;
    assert_eq!(served_ids(&table.ctx).await, (1..=30).collect::<Vec<_>>());
}

/// After a takeover a deferred publish that has not begun never runs, so a
/// reload waits only for the one that has, not for a scope that has not sealed.
#[tokio::test(start_paused = true)]
async fn a_fenced_unsealed_change_does_not_delay_the_last_publication() {
    let table = Table::create(false).await;
    let provider = &table.provider;
    let running = provider.hold_unpublished(1, UnpublishedKind::Publish);
    assert!(running.start_publish());
    let unsealed = provider.hold_unpublished(2, UnpublishedKind::Publish);
    provider
        .held_publishes
        .send_modify(|scopes| scopes.fenced = true);
    let wait = provider.commits_published();
    tokio::pin!(wait);
    assert!(
        futures::poll!(&mut wait).is_pending(),
        "a publish that has begun is waited for"
    );
    drop(running);
    assert_eq!(
        futures::poll!(&mut wait),
        std::task::Poll::Ready(true),
        "a deferred publish can no longer start"
    );
    assert!(!unsealed.start_publish());
}
