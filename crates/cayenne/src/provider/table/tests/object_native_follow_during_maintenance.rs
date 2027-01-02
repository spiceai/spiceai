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

//! Maintenance and staged batches commit and publish without `write_lock`, so
//! they can end while their table follows the dataset head: during a late lease
//! renewal, or once another instance has taken the dataset over.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::maintenance_metrics::{
    CompactionKind, CompactionOutcome, recorded_compactions,
};
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;
use object_store_sim::{
    Op,
    fault::{Fault, FaultStore},
};

const TABLE: &str = "logs";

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
    indexed: bool,
) -> CayenneTableProviderBuilder {
    let lookups = if indexed {
        vec![vec!["v".to_string()]]
    } else {
        vec![]
    };
    CayenneTableProviderBuilder::new(
        Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(ObjectStoreConfig {
        url: url::Url::parse(data_url).expect("data url"),
        store: Arc::clone(bucket),
    })
    .with_secondary_indexes(lookups)
    .with_index_persistence(crate::lookup_index::IndexPersistence::Enabled)
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

struct Table {
    bucket: Arc<dyn ObjectStore>,
    data_url: String,
    provider: CayenneTableProvider,
    catalog: Arc<ObjectNativeCatalog>,
    ctx: SessionContext,
    indexed: bool,
}

impl Table {
    /// An empty table whose inserts go to files, with a persisted lookup index:
    /// a reload of it uses the state its head read returned throughout.
    async fn create(keyed: bool) -> Self {
        Self::create_with(keyed, keyed, true).await
    }

    /// As [`Self::create`]. Without `upsert`, the inserts of a keyed table go
    /// into its current snapshot. With `indexed`, a reload also follows
    /// the persisted lookup index.
    async fn create_with(keyed: bool, upsert: bool, indexed: bool) -> Self {
        Self::create_with_durability(
            keyed,
            upsert,
            indexed,
            crate::metadata::CdcDurability::default(),
        )
        .await
    }

    async fn create_with_durability(
        keyed: bool,
        upsert: bool,
        indexed: bool,
        cdc_durability: crate::metadata::CdcDurability,
    ) -> Self {
        Self::create_in(
            Arc::new(InMemory::new()),
            keyed,
            upsert,
            indexed,
            cdc_durability,
        )
        .await
    }

    async fn create_in(
        bucket: Arc<dyn ObjectStore>,
        keyed: bool,
        upsert: bool,
        indexed: bool,
        cdc_durability: crate::metadata::CdcDurability,
    ) -> Self {
        let catalog = open_catalog(&bucket).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(TABLE)
        );
        let ctx = SessionContext::new();
        let key: Vec<String> = keyed.then(|| "id".to_string()).into_iter().collect();
        let provider = builder(&bucket, &catalog, &data_url, &ctx, indexed)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: key.clone(),
                on_conflict: upsert.then(|| OnConflict::Upsert(ColumnReference::new(key))),
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    cdc_durability,
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    deletion_mode: crate::metadata::DeletionMode::Key,
                    compaction_trigger_protected_snapshots: 2,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table");
        ctx.register_table(TABLE, Arc::new(provider.clone_for_write()))
            .expect("register the table");
        Self {
            bucket,
            data_url,
            provider,
            catalog,
            ctx,
            indexed,
        }
    }

    /// The table in another instance, which takes the dataset over.
    async fn take_over(&self) -> Self {
        let catalog = open_catalog(&self.bucket).await;
        let ctx = SessionContext::new();
        let provider = builder(&self.bucket, &catalog, &self.data_url, &ctx, self.indexed)
            .open(TABLE)
            .await
            .expect("open the table in another instance");
        ctx.register_table(TABLE, Arc::new(provider.clone_for_write()))
            .expect("register the table");
        Self {
            bucket: Arc::clone(&self.bucket),
            data_url: self.data_url.clone(),
            provider,
            catalog,
            ctx,
            indexed: self.indexed,
        }
    }

    /// Follow the head once the lease has ended, and give the follow time to
    /// end if nothing holds it.
    async fn start_follow(&self) -> tokio::task::JoinHandle<()> {
        self.provider.table_writes.hold_until_boot_ns(0);
        let provider = self.provider.clone_for_write();
        let following = tokio::spawn(async move {
            provider
                .follow_committed_revision()
                .await
                .expect("follow the head");
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        following
    }

    /// Between a commit of this table and its publish, another instance takes
    /// the dataset over, adds the rows 301 to 400 and merges, and this table
    /// follows the head.
    async fn taken_over_and_merged(&self) -> tokio::task::JoinHandle<()> {
        let _next = self.take_over_and_merge().await;
        self.start_follow().await
    }

    async fn take_over_and_merge(&self) -> Self {
        let next = self.take_over().await;
        next.insert(&[(301, 400)]).await;
        let merged = next
            .provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await;
        assert!(merged.expect("merge"), "precondition: the merge commits");
        next
    }

    /// Run [`Self::taken_over_and_merged`] in the hook of a merge or a bake.
    fn when_maintenance_has_committed(
        self: &Arc<Self>,
    ) -> tokio::sync::oneshot::Receiver<tokio::task::JoinHandle<()>> {
        let (started, following) = tokio::sync::oneshot::channel();
        let table = Arc::clone(self);
        *self.provider.test_pre_publish_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let _ = started.send(table.taken_over_and_merged().await);
            })
        }));
        following
    }

    /// Insert each range as a write of its own, and keep the maintenance the
    /// writes schedule from merging them.
    async fn insert(&self, ranges: &[(i64, i64)]) {
        let _held = self.provider.compaction_lock.write().await;
        for (first, last) in ranges {
            self.ctx
                .sql(&format!(
                    "INSERT INTO {TABLE} SELECT value AS id, value * 10 AS v \
                     FROM generate_series({first}, {last})"
                ))
                .await
                .expect("plan the insert")
                .collect()
                .await
                .expect("insert");
        }
        self.provider
            .flush_pending_maintenance()
            .await
            .expect("drain the maintenance the inserts scheduled");
    }

    /// Stage a change-stream batch, up to the commit and the publish.
    async fn stage(&self, first: i64, last: i64) -> CayenneCdcWrite {
        self.stage_with_offset(first, last, 0).await
    }

    async fn stage_with_offset(&self, first: i64, last: i64, offset: i64) -> CayenneCdcWrite {
        let (ids, values): (Vec<i64>, Vec<i64>) =
            (first..=last).map(|id| (id, id * 10 + offset)).unzip();
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(arrow::array::Int64Array::from(ids)),
                Arc::new(arrow::array::Int64Array::from(values)),
            ],
        )
        .expect("batch");
        let batches = futures::stream::iter([Ok(batch)]);
        let stream =
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema(), batches);
        self.provider
            .write_cdc_append_stream(Box::pin(stream), &self.ctx.task_ctx())
            .await
            .expect("stage the batch")
    }

    /// Follow the head while the writer lease is late, and run `maintenance`,
    /// with the lease renewed: between what the follow reads first and what it
    /// stores, if it reloads the table, and after it otherwise.
    async fn follow_around(&self, maintenance: impl Future<Output = ()>) {
        self.provider.table_writes.hold_until_boot_ns(0);
        let follow = self.start_paused_follow().await;
        self.provider.table_writes.hold_until_boot_ns(u64::MAX);
        maintenance.await;
        follow.finish().await.expect("follow the head");
    }

    /// Start to follow the head, and return once the follow has read what a
    /// reload reads first, or has ended without a reload.
    async fn start_paused_follow(&self) -> PausedReload<Result<u64>> {
        let provider = self.provider.clone_for_write();
        self.start_paused_reload(async move { provider.follow_committed_revision().await })
            .await
    }

    /// As [`Self::start_paused_follow`], for a query that counts the rows: it
    /// reads the state its own reload stored.
    async fn start_paused_count(self: &Arc<Self>) -> PausedReload<i64> {
        let table = Arc::clone(self);
        self.start_paused_reload(async move { table.count("count(id + 0)").await })
            .await
    }

    async fn start_paused_reload<T: Send + 'static>(
        &self,
        reads: impl Future<Output = T> + Send + 'static,
    ) -> PausedReload<T> {
        let (reach, mut reached) = tokio::sync::oneshot::channel::<()>();
        let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
        TEST_POST_DELETION_ROWS_READ_HOOKS.lock().insert(
            self.provider.table_id().to_string(),
            Box::new(move || {
                Box::pin(async move {
                    let _ = reach.send(());
                    let _ = resumed.await;
                })
            }),
        );
        let reading = tokio::spawn(reads);
        while !reading.is_finished() && reached.try_recv().is_err() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        TEST_POST_DELETION_ROWS_READ_HOOKS
            .lock()
            .remove(self.provider.table_id());
        PausedReload { reading, resume }
    }

    async fn count(&self, expression: &str) -> i64 {
        self.try_count(expression).await.expect("query")
    }

    async fn try_count(&self, expression: &str) -> datafusion_common::Result<i64> {
        let query = format!("SELECT {expression} FROM {TABLE}");
        let batches = self.ctx.sql(&query).await?.collect().await?;
        Ok(batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("int64 count")
            .value(0))
    }

    async fn committed_snapshots(&self) -> HashMap<String, i64> {
        self.catalog
            .get_all_snapshot_sequences(self.provider.table_id())
            .await
            .expect("the committed snapshots")
    }

    /// The protected snapshots scans read are the ones the catalog holds.
    async fn assert_serves_the_catalogs_snapshots(&self) {
        let committed = self.committed_snapshots().await;
        assert_eq!(**self.provider.protected_snapshots.load(), committed);
    }

    async fn assert_serves_the_catalogs_current_snapshot(&self) {
        let committed = self.catalog.get_table(TABLE).await.expect("the table");
        assert_eq!(
            self.provider.get_current_snapshot_id(),
            committed.current_snapshot_id
        );
    }

    /// The row count the optimizer reads.
    fn rows_in_statistics(&self) -> Option<usize> {
        let statistics = self.provider.table_statistics.read();
        let rows = statistics.optimizer.as_ref()?.num_rows;
        rows.get_value().copied()
    }
}

struct PausedReload<T> {
    reading: tokio::task::JoinHandle<T>,
    resume: tokio::sync::oneshot::Sender<()>,
}

impl<T> PausedReload<T> {
    async fn finish(self) -> T {
        let _ = self.resume.send(());
        self.reading.await.expect("the reload ends")
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_that_ends_during_a_follow_stays_published() {
    let table = Table::create(true).await;
    table.insert(&[(1, 100), (101, 200), (201, 300)]).await;
    table
        .follow_around(async {
            let merged = table
                .provider
                .compact_protected_snapshots_subset(usize::MAX)
                .await;
            assert!(merged.expect("merge"), "precondition: the merge commits");
        })
        .await;
    assert_eq!(table.count("count(id + 0)").await, 300, "before the sweep");
    table.provider.reclaim_retired_snapshots_now().await;
    let rows = table.try_count("count(id + 0)").await;
    assert_eq!(
        rows.map_err(|error| error.to_string()),
        Ok(300),
        "after the merged files are deleted"
    );
    table.assert_serves_the_catalogs_snapshots().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bake_that_ends_during_a_follow_keeps_replaced_rows_out() {
    let table = Table::create(true).await;
    table
        .insert(&[(1, 100), (101, 200), (1, 10), (301, 400), (401, 500)])
        .await;
    assert_eq!(table.count("count(id + 0)").await, 400, "before the bake");
    table
        .follow_around(async {
            let baked = table.provider.bake_seq_prefix_protected_snapshots().await;
            assert!(baked.expect("bake"), "precondition: the bake commits");
        })
        .await;
    assert_eq!(table.count("count(id + 0)").await, 400, "after the bake");
    table.assert_serves_the_catalogs_snapshots().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn statistics_recorded_during_a_follow_stay_published() {
    let table = Table::create(false).await;
    table.insert(&[(1, 100)]).await;
    assert_eq!(table.count("count(*)").await, 100);
    let held = table.provider.compaction_lock.write().await;
    table
        .ctx
        .sql(&format!(
            "INSERT INTO {TABLE} SELECT value AS id, value * 10 AS v FROM generate_series(101, 200)"
        ))
        .await
        .expect("plan the insert")
        .collect()
        .await
        .expect("insert");
    table
        .follow_around(async {
            table
                .provider
                .flush_pending_maintenance()
                .await
                .expect("record the statistics");
        })
        .await;
    drop(held);
    assert_eq!(table.count("count(id + 0)").await, 200);
    assert_eq!(table.count("count(*)").await, 200);
    assert_eq!(table.rows_in_statistics(), Some(200));
}

/// A keyed table of the ids 1 to 200, whose first merge committed without its
/// reply: the table learns that it landed, but its revision has moved.
async fn table_with_a_lost_merge_reply() -> (Arc<Table>, Arc<FaultStore>) {
    let store = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let table = Arc::new(
        Table::create_in(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            true,
            true,
            false,
            crate::metadata::CdcDurability::File,
        )
        .await,
    );
    table.insert(&[(1, 100), (101, 200)]).await;
    let provider = &table.provider;
    let is_head = |path: &ObjectStorePath| path.filename() == Some("head");
    let before = store.log().len();
    store.arm(Op::Cas, is_head, Fault::DropResponse);
    assert!(
        provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("first merge")
    );
    assert!(
        store.log()[before..]
            .iter()
            .any(|entry| matches!(entry.op, Op::Cas)
                && is_head(&entry.path)
                && entry.result.is_ok())
    );
    (table, store)
}

/// Asserts that another instance reads the ids 1 to 200 once each, 1 to 100
/// with their replaced values.
async fn assert_replaced_rows_reopen(table: &Table) {
    let reopened = table.take_over().await;
    assert_eq!(
        reopened.count("count(id + 0)").await,
        200,
        "after merge and reopen"
    );
    let exact = "count(DISTINCT id) FILTER (WHERE id BETWEEN 1 AND 200 \
                 AND v = id * 10 + CASE WHEN id <= 100 THEN 1 ELSE 0 END)";
    assert_eq!(reopened.count(exact).await, 200);
}

/// The merge advances the catalog revision. If the following query reloads,
/// stop it after it reads the list of deletes and publish the replacement
/// batch. An older list must not let the next merge keep both versions.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_merge_reply_does_not_undo_a_keyed_batch_during_follow() {
    let (table, _) = table_with_a_lost_merge_reply().await;
    let provider = &table.provider;
    let held = provider.compaction_lock.write().await;
    let write = table.stage_with_offset(1, 100, 1).await;
    provider.table_writes.hold_until_boot_ns(0);
    let query = table.start_paused_count().await;
    provider.table_writes.hold_until_boot_ns(u64::MAX);
    let (finished, record) = crate::catalog::with_same_record_commits(write.finish()).await;
    finished.expect("finish the batch");
    record
        .commit_pending_for(table.catalog.as_ref(), provider.table_id())
        .await
        .expect("commit");
    record.run().await;
    let during = query.finish().await;
    provider.flush_pending_maintenance().await.expect("drain");
    drop(held);
    assert!(
        provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("second merge")
    );
    assert_replaced_rows_reopen(&table).await;
    assert_eq!(during, 200, "during renewal");
}

/// A query cancelled while it reloads the table leaves the reload incomplete, and
/// the lease renews. The next query reads the list of deletes, and a batch that
/// replaces rows commits and publishes before that query has read the rest. The
/// query starts over, and no merge runs on what it had read: a merge without the
/// batch's deletes would lose the replaced rows for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_reload_does_not_let_a_merge_undo_a_keyed_batch() {
    let (table, _) = table_with_a_lost_merge_reply().await;
    let provider = &table.provider;
    cancel_a_reload(&table).await;

    // The batch would start a compaction pass, which finishes the reload first.
    assert!(
        coalesced_task_try_claim(&provider.post_write_compaction_state),
        "precondition: no pass runs"
    );
    let write = table.stage_with_offset(1, 100, 1).await;
    let reader = Arc::clone(&table);
    // One attempt, so that the merge below can start before the next.
    let attempt = table
        .start_paused_reload(async move {
            let provider = &reader.provider;
            let _guard = provider.write_lock_for_follow(None).await.expect("lock");
            let _build = provider.scan_view_cache.build_lock.lock().await;
            provider.confirm_head(None).await.expect("confirm")
        })
        .await;
    assert!(
        !attempt.reading.is_finished(),
        "precondition: the batch overlaps the reload"
    );
    let (finished, record) = crate::catalog::with_same_record_commits(write.finish()).await;
    finished.expect("finish the batch");
    record
        .commit_pending_for(table.catalog.as_ref(), provider.table_id())
        .await
        .expect("commit");
    record.run().await;
    assert!(
        matches!(attempt.finish().await, HeadConfirmation::Retry),
        "the reload starts over"
    );

    let merge = || provider.compact_protected_snapshots_subset(usize::MAX);
    assert!(
        !merge().await.expect("decline"),
        "no merge before the table has read its latest state"
    );
    assert_eq!(table.count("count(id + 0)").await, 200, "after the reload");
    assert!(merge().await.expect("merge"), "the merge runs then");
    assert_eq!(table.count("count(id + 0)").await, 200, "after the merge");
    assert_replaced_rows_reopen(&table).await;
}

/// Merges decline while a cancelled reload is incomplete. A table that nobody
/// queries reads its latest state for its next compaction pass, so its
/// snapshots are still merged.
#[tokio::test(flavor = "multi_thread")]
async fn a_compaction_pass_finishes_a_cancelled_reload() {
    let (table, _) = table_with_a_lost_merge_reply().await;
    let provider = &table.provider;
    cancel_a_reload(&table).await;
    crate::provider::compaction::CompactionRunner::run_compaction_trigger(provider)
        .await
        .expect("the pass runs");
    assert!(
        !provider.reload_incomplete(),
        "the pass finished the reload"
    );
}

/// A merge or a bake declines on a table whose reload was cut short, and discards
/// its output when that happens before its commit. Each counts once, by its reason.
#[rstest::rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_or_bake_that_meets_a_cancelled_reload_is_counted(
    #[values(CompactionKind::ProtectedSubset, CompactionKind::Bake)] kind: CompactionKind,
    #[values(false, true)] during: bool,
) {
    let table = Arc::new(Table::create(true).await);
    table
        .insert(&[(1, 100), (101, 200), (1, 10), (301, 400), (401, 500)])
        .await;
    let provider = &table.provider;
    assert!(
        coalesced_task_try_claim(&provider.post_write_compaction_state),
        "precondition: no other pass runs"
    );
    if during {
        let reloading = Arc::clone(&table);
        *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move { cancel_a_reload(&reloading).await })
        }));
    } else {
        cancel_a_reload(&table).await;
    }
    recorded_compactions::take(TABLE);
    let committed = if kind == CompactionKind::Bake {
        provider.bake_seq_prefix_protected_snapshots().await
    } else {
        provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
    };
    assert!(!committed.expect("the pass ends"), "nothing is committed");
    assert!(
        provider.reload_incomplete(),
        "precondition: the pass met the cancelled reload"
    );
    let outcome = if during {
        CompactionOutcome::AbortedConcurrentChange
    } else {
        CompactionOutcome::DeclinedStagingInflight
    };
    assert_eq!(recorded_compactions::take(TABLE), vec![(kind, outcome)]);
}

/// A full rewrite folds in every protected snapshot and clears their deletes. It
/// does not start on a table whose reload was cut short. One that has read the
/// table by then commits: the table's caches still hold all it committed.
#[rstest::rstest]
#[case::before_the_rewrite(false)]
#[case::during_the_rewrite(true)]
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_and_a_cancelled_reload_keep_a_keyed_batch(#[case] during: bool) {
    let (table, _) = table_with_a_lost_merge_reply().await;
    let provider = &table.provider;
    assert!(
        coalesced_task_try_claim(&provider.post_write_compaction_state),
        "precondition: no pass runs, which would finish the reload"
    );
    let cancel_and_replace = {
        let table = Arc::clone(&table);
        async move {
            cancel_a_reload(&table).await;
            let write = table.stage_with_offset(1, 100, 1).await;
            let (finished, record) = crate::catalog::with_same_record_commits(write.finish()).await;
            finished.expect("finish the batch");
            record
                .commit_pending_for(table.catalog.as_ref(), table.provider.table_id())
                .await
                .expect("commit");
            record.run().await;
        }
    };
    if during {
        *provider.test_pre_rewrite_commit_hook.lock() =
            Some(Box::new(move || Box::pin(cancel_and_replace)));
    } else {
        cancel_and_replace.await;
    }
    let rewritten = provider.force_full_compaction().await;
    assert!(
        provider.reload_incomplete(),
        "precondition: no reload completed"
    );
    if during {
        assert!(rewritten.expect("rewrite"), "the rewrite commits");
    } else {
        assert!(
            rewritten.is_err(),
            "the rewrite gets no view: {rewritten:?}"
        );
    }
    assert_replaced_rows_reopen(&table).await;
    assert_eq!(table.count("count(id + 0)").await, 200);
}

/// A reload begun during a late renewal still reads when the lease is renewed.
/// A query then reads the table's own caches beside it, without waiting. They
/// hold every write the table acknowledged, also one whose reply was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_beside_a_reload_serves_every_acknowledged_write() {
    let (table, store) = table_with_a_lost_merge_reply().await;
    let provider = &table.provider;
    assert!(
        coalesced_task_try_claim(&provider.post_write_compaction_state),
        "precondition: no merge replaces the snapshots"
    );
    let is_head = |path: &ObjectStorePath| path.filename() == Some("head");
    let before = store.log().len();
    store.arm(Op::Cas, is_head, Fault::DropResponse);
    table
        .ctx
        .sql(&format!(
            "INSERT INTO {TABLE} SELECT value AS id, value * 10 + 1 AS v \
             FROM generate_series(1, 100)"
        ))
        .await
        .expect("plan the upsert")
        .collect()
        .await
        .expect("the upsert is acknowledged once it is read back");
    assert!(
        store.log()[before..]
            .iter()
            .any(|entry| matches!(entry.op, Op::Cas)
                && is_head(&entry.path)
                && entry.result.is_ok())
    );
    let exact = "count(DISTINCT id) FILTER (WHERE id BETWEEN 1 AND 200 \
                 AND v = id * 10 + CASE WHEN id <= 100 THEN 1 ELSE 0 END)";
    assert_eq!(table.count(exact).await, 200, "before the reload");

    provider.table_writes.hold_until_boot_ns(0);
    let reload = table.start_paused_follow().await;
    assert!(
        !reload.reading.is_finished(),
        "precondition: the reload is under way"
    );
    provider.table_writes.hold_until_boot_ns(u64::MAX);
    for expression in ["count(id + 0)", exact] {
        let served = tokio::time::timeout(Duration::from_secs(10), table.count(expression))
            .await
            .expect("a query of a renewed table does not wait for the reload");
        assert_eq!(served, 200, "beside the reload: {expression}");
    }
    reload.finish().await.expect("follow");
    assert_eq!(table.count("count(id + 0)").await, 200, "after the reload");
    assert_eq!(table.count(exact).await, 200, "after the reload");
    assert_replaced_rows_reopen(&table).await;
}

/// What becomes of a late writer lease beside a reload.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lease {
    Renewed,
    EndsDuringTheReload,
    EndedBeforeTheReload,
}

/// An append to the current snapshot is buffered in a record that commits while
/// a query's reload has read the state before it, or waits for the append. The
/// queries after the commit count the append, also those that may reuse the
/// view of the query before them.
#[rstest::rstest]
#[case::lease_renewed(Lease::Renewed)]
#[case::lease_ends_during_the_reload(Lease::EndsDuringTheReload)]
#[case::lease_ended_before_the_reload(Lease::EndedBeforeTheReload)]
#[tokio::test(flavor = "multi_thread")]
async fn an_append_that_commits_during_a_reload_stays_counted(#[case] lease: Lease) {
    let table = Arc::new(Table::create(false).await);
    table.insert(&[(1, 100), (101, 200)]).await;
    let provider = &table.provider;
    provider.set_replica_view_lag(Duration::from_secs(60));
    let _held = provider.compaction_lock.write().await;
    let write = table.stage(201, 300).await;
    let (finished, record) = crate::catalog::with_same_record_commits(write.finish()).await;
    finished.expect("finish the append");
    if lease == Lease::EndedBeforeTheReload {
        provider.table_writes.set(false);
    } else {
        provider.table_writes.hold_until_boot_ns(0);
    }
    let query = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.start_paused_count().await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    record
        .commit_pending_for(table.catalog.as_ref(), provider.table_id())
        .await
        .expect("commit");
    record.run().await;
    match lease {
        Lease::Renewed => provider.table_writes.hold_until_boot_ns(u64::MAX),
        Lease::EndsDuringTheReload => provider.table_writes.set(false),
        Lease::EndedBeforeTheReload => {}
    }
    query.await.expect("start the query").finish().await;
    let counts = (
        table.count("count(*)").await,
        table.count("count(id + 0)").await,
        table.count("count(DISTINCT id)").await,
    );
    assert_eq!(counts, (300, 300, 300));
    let reopened = table.take_over().await;
    assert_eq!(reopened.count("count(id + 0)").await, 300, "after a reopen");
}

/// Runs the small-file pass over the files of the current snapshot, which it
/// merges in place.
async fn merge_in_place(table: &Table) {
    let provider = &table.provider;
    let source = provider.get_current_snapshot_id();
    let sizes = provider
        .list_snapshot_files_with_sizes(&source)
        .await
        .expect("list the current snapshot");
    let bytes: u64 = sizes.iter().map(|(_, size)| *size).sum();
    let target = provider.context.target_file_size_bytes();
    provider
        .context
        .set_compaction_picker(2, i64::try_from(bytes * 4).expect("fits"));
    let merged = provider.compact_current_snapshot_small_files().await;
    provider
        .context
        .set_compaction_picker(1_000, i64::try_from(target).expect("fits"));
    assert!(merged.expect("the pass runs"), "precondition: it commits");
    assert_eq!(
        provider.get_current_snapshot_id(),
        source,
        "precondition: it commits in place"
    );
}

/// The files the current snapshot serves, by name.
async fn current_files(table: &Table) -> Vec<String> {
    let provider = &table.provider;
    let mut files: Vec<String> = provider
        .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
        .await
        .expect("list the current snapshot")
        .into_iter()
        .map(|(path, _)| path)
        .collect();
    files.sort_unstable();
    files
}

/// Requires that the catalog of `table` holds each of `files` as retired.
async fn assert_retired(table: &Table, files: &[String]) {
    let (retired, _) = table
        .catalog
        .retired_files_to_release(table.provider.table_id())
        .await
        .expect("read the retired files")
        .expect("a committed state");
    for file in files {
        assert!(
            retired.iter().any(|key| key.ends_with(file.as_str())),
            "{file} is retired: {retired:?}"
        );
    }
}

/// A compaction in place commits without the write lock, so a query's reload
/// that read the state before it can end between its commit and its publish, or
/// after both. Each row is served once then, also after the merged files are
/// deleted.
#[rstest::rstest]
#[case::lease_renewed(Lease::Renewed)]
#[case::lease_ends_during_the_reload(Lease::EndsDuringTheReload)]
#[case::lease_ended_before_the_reload(Lease::EndedBeforeTheReload)]
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_in_place_that_commits_during_a_reload_stays_published(
    #[case] lease: Lease,
    #[values(false, true)] ends_before_the_publish: bool,
) {
    let table = Arc::new(Table::create_with(true, false, true).await);
    table.insert(&[(1, 100), (101, 200), (201, 300)]).await;
    let provider = &table.provider;
    provider.set_replica_view_lag(Duration::from_secs(60));
    let (started, query) = tokio::sync::oneshot::channel();
    let before_commit = Arc::clone(&table);
    *provider.test_in_place_before_buffer_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let writes = &before_commit.provider.table_writes;
            if lease == Lease::EndedBeforeTheReload {
                writes.set(false);
            } else {
                writes.hold_until_boot_ns(0);
            }
            let query = tokio::spawn({
                let table = Arc::clone(&before_commit);
                async move { table.start_paused_count().await }
            });
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _ = started.send(query);
        })
    }));
    let (ended, first) = tokio::sync::oneshot::channel();
    let table_writes = provider.table_writes.clone();
    let end_lease = move || match lease {
        Lease::Renewed => table_writes.hold_until_boot_ns(u64::MAX),
        Lease::EndsDuringTheReload => table_writes.set(false),
        Lease::EndedBeforeTheReload => {}
    };
    *provider.test_in_place_committed_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let query = query.await.expect("the hook before the commit ran");
            let first =
                tokio::spawn(async move { query.await.expect("start the query").finish().await });
            if ends_before_the_publish {
                end_lease();
                tokio::time::sleep(Duration::from_millis(500)).await;
                assert!(!first.is_finished(), "the reload waits for the publish");
                let _ = ended.send((first, None));
            } else {
                let _ = ended.send((first, Some(end_lease)));
            }
        })
    }));
    merge_in_place(&table).await;
    let (first, end_lease) = first.await.expect("the hook after the commit ran");
    if let Some(end_lease) = end_lease {
        end_lease();
    }
    assert_eq!(first.await.expect("the query beside the merge"), 300);
    assert_eq!(table.count("count(id + 0)").await, 300, "the next query");
    assert_eq!(table.count("count(DISTINCT id)").await, 300);
    provider.set_replica_view_lag(Duration::ZERO);
    let reopened = table.take_over().await;
    reopened.provider.reclaim_retired_snapshots_now().await;
    assert_eq!(table.count("count(id + 0)").await, 300, "without the lag");
    assert_eq!(current_files(&table).await, current_files(&reopened).await);
    assert_eq!(current_files(&table).await.len(), 1);
    assert_eq!(reopened.count("count(id + 0)").await, 300, "after a reopen");
}

/// A merge in place that meets a cancelled reload commits nothing. Its retry
/// finishes the reload and merges the files, with no further query or write. The
/// table has no key: a reload clears the count of new files a keyed table goes by.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_in_place_that_meets_a_cancelled_reload_is_retried() {
    let table = Arc::new(Table::create(false).await);
    table.insert(&[(1, 100), (101, 200), (201, 300)]).await;
    let provider = &table.provider;
    let sizes = provider
        .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
        .await
        .expect("list the current snapshot");
    assert_eq!(sizes.len(), 3, "precondition: one file for each insert");
    let bytes: u64 = sizes.iter().map(|(_, size)| *size).sum();
    provider
        .context
        .set_compaction_picker(2, i64::try_from(bytes * 4).expect("fits"));
    let reloading = Arc::clone(&table);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move { cancel_a_reload(&reloading).await })
    }));
    let merged = provider.compact_current_snapshot_small_files().await;
    assert!(!merged.expect("the pass runs"), "the merge does not commit");
    let deadline = Instant::now() + Duration::from_secs(10);
    while current_files(&table).await.len() > 1 {
        assert!(Instant::now() < deadline, "no pass followed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!provider.reload_incomplete(), "the reload is finished");
    assert_eq!(table.count("count(id + 0)").await, 300);
    assert_eq!(table.count("count(DISTINCT id)").await, 300);
}

/// Another instance merges the files of the current snapshot in place, which
/// changes the files and not the snapshot's id. A table that follows it reads
/// the files the merge wrote, with the deletes the merge applied gone, and
/// knows the merged files as retired.
#[rstest::rstest]
#[case::keyed(true)]
#[case::keyless(false)]
#[tokio::test(flavor = "multi_thread")]
async fn a_follower_reads_the_files_a_merge_in_place_wrote(#[case] keyed: bool) {
    let table = Table::create_with(keyed, false, true).await;
    let writer = table.take_over().await;
    table.provider.table_writes.set(false);
    // The writer inserts: a keyed table's passes count only its own writes.
    writer.insert(&[(1, 100), (101, 200), (201, 300)]).await;
    let expected = if keyed {
        300
    } else {
        let delete = writer
            .provider
            .delete_from(
                &writer.ctx.state(),
                vec![col("id").eq(datafusion::prelude::lit(150_i64))],
            )
            .await
            .expect("plan the delete");
        datafusion::physical_plan::collect(delete, writer.ctx.task_ctx())
            .await
            .expect("delete a row");
        299
    };
    assert_eq!(table.count("count(id + 0)").await, expected, "before");
    let before = current_files(&table).await;
    assert_eq!(before.len(), 3, "precondition: one file for each insert");
    merge_in_place(&writer).await;
    assert_eq!(table.count("count(id + 0)").await, expected, "after");
    let after = current_files(&table).await;
    assert_eq!(after, current_files(&writer).await);
    assert!(after.iter().all(|file| !before.contains(file)));
    assert_retired(&table, &before).await;
    writer.provider.reclaim_retired_snapshots_now().await;
    assert_eq!(
        table
            .try_count("count(id + 0)")
            .await
            .map_err(|error| error.to_string()),
        Ok(expected),
        "after the merged files are deleted"
    );
}

/// Starts a reload while the writer lease is late, cancels it after it has read
/// the list of deletes, and renews the lease.
async fn cancel_a_reload(table: &Table) {
    let provider = &table.provider;
    provider.table_writes.hold_until_boot_ns(0);
    let interrupted = table.start_paused_follow().await;
    interrupted.reading.abort();
    assert!(
        interrupted
            .reading
            .await
            .expect_err("the reload is cancelled")
            .is_cancelled()
    );
    assert!(
        provider.reload_incomplete(),
        "precondition: a reload was cut short"
    );
    provider.table_writes.hold_until_boot_ns(u64::MAX);
}

/// Once a retry has confirmed the head, a later one gets the whole time again,
/// however long the query waited in between.
#[tokio::test(start_paused = true)]
async fn a_confirmed_head_ends_the_retry_deadline() {
    let limit = crate::metastore_layout::HEAD_CONFIRM_DEADLINE;
    let table = Table::create(false).await;
    let provider = &table.provider;
    let _guard = provider.write_lock.lock().await;
    let _build = provider.scan_view_cache.build_lock.lock().await;
    let mut retry_by = Some(tokio::time::Instant::now() + limit);
    for attempt in ["the retry", "the read after the wait"] {
        assert!(
            matches!(
                provider
                    .confirm_or_retry(None, &mut retry_by)
                    .await
                    .expect(attempt),
                HeadConfirmation::Current
            ),
            "{attempt}"
        );
        tokio::time::advance(limit).await;
    }
}

/// The log of a table whose writes have ended still accepts a commit until the
/// dataset is handed over, so a staged batch can commit beside a reload.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_that_commits_during_a_reload_stays_published() {
    let table = Arc::new(Table::create_with(true, true, false).await);
    table.insert(&[(1, 100), (101, 200)]).await;
    let _held = table.provider.compaction_lock.write().await;
    let write = table.stage(1, 100).await;
    table.provider.table_writes.set(false);
    let query = table.start_paused_count().await;
    let (finished, record) = crate::catalog::with_same_record_commits(write.finish()).await;
    finished.expect("finish the batch");
    record
        .commit_pending_for(table.catalog.as_ref(), table.provider.table_id())
        .await
        .expect("commit");
    record.run().await;
    assert_eq!(query.finish().await, 200);
    assert_eq!(table.count("count(id + 0)").await, 200, "the next query");
    table.assert_serves_the_catalogs_snapshots().await;
}

/// A query that arrived while the table wrote the dataset meets a reload that
/// has to start over: it does not read what that reload left.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_does_not_read_a_reload_that_starts_over() {
    let table = Arc::new(Table::create(true).await);
    table.insert(&[(1, 100), (101, 200)]).await;
    let _held = table.provider.compaction_lock.write().await;
    let write = table.stage(1, 100).await;
    let (started, following) = tokio::sync::oneshot::channel();
    let reloading = Arc::clone(&table);
    *table.provider.test_pre_scan_view_admission_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let provider = &reloading.provider;
            provider.table_writes.set(false);
            let follow = reloading.start_paused_follow().await;
            write.finish().await.expect("finish the batch");
            let next_commit = provider.hold_until_published();
            let following = tokio::spawn(follow.finish());
            drop(provider.scan_view_cache.build_lock.lock().await);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                drop(next_commit);
            });
            let _ = started.send(following);
        })
    }));
    assert_eq!(table.count("count(id + 0)").await, 200);
    let following = following.await.expect("the query met the reload");
    let followed = following.await.expect("the follow ends");
    followed.expect("follow the head");
    assert_eq!(table.count("count(id + 0)").await, 200, "the next query");
}

/// A rewrite reads the table under `write_lock`, which completing a reload
/// takes: it ends, rather than wait for itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_that_meets_an_unfinished_reload_ends() {
    let table = Table::create(true).await;
    table.insert(&[(1, 100)]).await;
    let provider = &table.provider;
    provider
        .replica_catalog_reload_incomplete
        .store(true, Ordering::Release);
    let _writing = provider.write_lock.lock().await;
    let read = provider.scan_view_at_current_input(ScanViewReuse::WithinLag(Duration::ZERO));
    let read = tokio::time::timeout(Duration::from_secs(5), read).await;
    let error = read.expect("the read ends").err().expect("no view");
    assert!(error.to_string().contains("not reloaded"), "{error}");
}

/// A commit that the catalog refuses still counts as one that ran beside the
/// reload. A query whose reload met one starts over, however long the reload
/// took. When every reload meets one, it fails rather than never end.
#[tokio::test(start_paused = true)]
async fn a_query_whose_reload_keeps_starting_over_ends() {
    let table = Arc::new(Table::create(false).await);
    table.insert(&[(1, 100)]).await;
    let next = table.take_over().await;
    next.insert(&[(101, 200)]).await;
    table.provider.table_writes.hold_until_boot_ns(0);
    record_statistics_in_reloads(&table, 1, Duration::from_secs(15));
    assert_eq!(table.count("count(id + 0)").await, 200, "one restart");

    next.insert(&[(201, 300)]).await;
    record_statistics_in_reloads(&table, usize::MAX, Duration::from_secs(1));
    let query = table.try_count("count(id + 0)");
    let read = tokio::time::timeout(Duration::from_secs(60), query).await;
    let error = read.expect("the query ends").expect_err("no whole reload");
    let expected = crate::dataset_storage::state_kept_changing_message(
        TABLE,
        crate::metastore_layout::HEAD_CONFIRM_DEADLINE,
    );
    assert!(error.to_string().contains(&expected), "{error}");
    TEST_POST_DELETION_ROWS_READ_HOOKS
        .lock()
        .remove(table.provider.table_id());
    assert_eq!(table.count("count(id + 0)").await, 300, "the next query");
}

/// Make each of the next `reloads` reloads of `table` last for `each`, and meet
/// a statistics record that the catalog refuses.
fn record_statistics_in_reloads(table: &Arc<Table>, reloads: usize, each: Duration) {
    let Some(reloads) = reloads.checked_sub(1) else {
        return;
    };
    let table = Arc::clone(table);
    TEST_POST_DELETION_ROWS_READ_HOOKS.lock().insert(
        table.provider.table_id().to_string(),
        Box::new(move || {
            Box::pin(async move {
                let provider = &table.provider;
                let recorded = provider.load_persisted_table_statistics().await;
                let recorded = provider
                    .commit_table_statistics(recorded.expect("a statistics record"))
                    .await;
                recorded.expect_err("another instance writes the dataset");
                tokio::time::sleep(each).await;
                record_statistics_in_reloads(&table, reloads, each);
            })
        }),
    );
}

/// Each follow below finds that another instance took the dataset over and
/// merged what this table had committed and not yet published.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_published_after_a_takeover_serves_each_row_once() {
    let table = Arc::new(Table::create(true).await);
    table.insert(&[(1, 100), (101, 200), (201, 300)]).await;
    let following = table.when_maintenance_has_committed();
    let merged = table
        .provider
        .compact_protected_snapshots_subset(usize::MAX)
        .await;
    assert!(merged.expect("merge"), "precondition: the merge commits");
    following
        .await
        .expect("the merge met the takeover")
        .await
        .expect("the follow");
    assert_eq!(table.count("count(id + 0)").await, 400);
    table.assert_serves_the_catalogs_snapshots().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_published_after_a_takeover_serves_each_row_once() {
    for whole_snapshot in [false, true] {
        let table = Arc::new(Table::create_with(true, false, true).await);
        table.insert(&[(1, 100), (101, 200), (201, 300)]).await;
        let provider = &table.provider;
        let (started, following) = tokio::sync::oneshot::channel();
        let replaced = Arc::clone(&table);
        let hook: TestPrePublishHook = Box::new(move || {
            Box::pin(async move {
                let next = replaced.take_over().await;
                next.insert(&[(301, 400)]).await;
                let rewritten = next.provider.force_full_compaction().await;
                assert!(rewritten.expect("rewrite"), "precondition: it commits");
                let _ = started.send(replaced.start_follow().await);
            })
        });
        let rewritten = if whole_snapshot {
            *provider.test_post_catalog_commit_hook.lock() = Some(hook);
            provider.force_full_compaction().await
        } else {
            *provider.test_in_place_committed_hook.lock() = Some(hook);
            let credits = provider
                .new_files_since_last_compaction
                .load(Ordering::Acquire);
            let source = provider.get_current_snapshot_id();
            let generation = provider.current_dir_generation.load(Ordering::Relaxed);
            let files = provider
                .list_snapshot_files_with_sizes(&source)
                .await
                .expect("list the files");
            assert_eq!(files.len(), 3, "precondition: one file per insert");
            let two_files = CompactionCandidate {
                tier: crate::provider::compaction::Tier::Small,
                paths: files[..2].iter().map(|(path, _)| path.as_str()).collect(),
                total_bytes: files[..2].iter().map(|(_, size)| *size).sum(),
            };
            provider
                .rewrite_current_snapshot_small_file_subset(
                    &two_files, &files, &source, generation, credits,
                )
                .await
        };
        assert!(rewritten.expect("rewrite"), "precondition: it commits");
        following.await.expect("the follow").await.expect("follow");
        table.assert_serves_the_catalogs_current_snapshot().await;
        assert_eq!(table.count("count(id + 0)").await, 400);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bake_published_after_a_takeover_serves_each_row_once() {
    let table = Arc::new(Table::create(true).await);
    table
        .insert(&[(1, 100), (101, 200), (1, 10), (201, 250), (251, 300)])
        .await;
    let following = table.when_maintenance_has_committed();
    let baked = table.provider.bake_seq_prefix_protected_snapshots().await;
    assert!(baked.expect("bake"), "precondition: the bake commits");
    following
        .await
        .expect("the bake met the takeover")
        .await
        .expect("the follow");
    assert_eq!(table.count("count(id + 0)").await, 400);
    table.assert_serves_the_catalogs_snapshots().await;
}

#[rstest::rstest]
#[case::indexed(true)]
#[case::files_without_index(false)]
#[tokio::test(flavor = "multi_thread")]
async fn a_staged_batch_published_after_a_takeover_is_served_once(#[case] indexed: bool) {
    let table = if indexed {
        Table::create(true).await
    } else {
        // A state location uses file durability. Hold publication of the
        // batch itself, since there is no in-memory tier to checkpoint.
        Table::create_with_durability(true, true, false, crate::metadata::CdcDurability::File).await
    };
    if indexed {
        table.insert(&[(1, 100), (101, 200)]).await;
    }
    let held = table.provider.compaction_lock.write().await;
    let write = table.stage(if indexed { 201 } else { 1 }, 300).await;
    assert!(write.in_memory_epoch().is_none());
    let before = table.committed_snapshots().await;
    let publishes = table.provider.visibility_lock_arc().lock_owned().await;
    let finishing = tokio::spawn(write.finish());
    while table.committed_snapshots().await == before {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let next = table.take_over_and_merge().await;
    let following = table.start_follow().await;
    drop(publishes);
    finishing
        .await
        .expect("the write ends")
        .expect("finish the batch");
    following.await.expect("the follow");
    drop(held);
    for (who, reader) in [("former writer", &table), ("new writer", &next)] {
        assert_eq!(reader.count("count(id + 0)").await, 400, "{who}");
        assert_eq!(
            reader
                .count("count(DISTINCT id) FILTER (WHERE id BETWEEN 1 AND 400 AND v = id * 10)")
                .await,
            400,
            "{who}"
        );
        reader.assert_serves_the_catalogs_snapshots().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn statistics_published_after_a_takeover_do_not_replace_the_other_instances() {
    let table = Arc::new(Table::create(false).await);
    table.insert(&[(1, 100), (101, 200)]).await;
    let (started, following) = tokio::sync::oneshot::channel();
    let taken_over = Arc::clone(&table);
    *table.provider.test_statistics_committed_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let next = taken_over.take_over().await;
            next.insert(&[(201, 400)]).await;
            let _ = started.send(taken_over.start_follow().await);
        })
    }));
    table.insert(&[(501, 600)]).await;
    following
        .await
        .expect("the statistics met the takeover")
        .await
        .expect("the follow");
    assert_eq!(table.count("count(id + 0)").await, 500);
    assert_eq!(table.count("count(*)").await, 500);
    assert_eq!(table.rows_in_statistics(), Some(500));
}
