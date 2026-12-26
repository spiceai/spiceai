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

//! A full compaction commits its output files, the removal of its inputs and
//! the table's statistics in one record, so a stop after the commit leaves the
//! new snapshot with the statistics of its own rows (regression tests for
//! #17492). Expected bounds and counts are those of the rows written, as the
//! test states them.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::ObjectNativeCatalog;
use object_store::memory::InMemory;
use object_store_sim::fault::{Fault, FaultStore};
use object_store_sim::latency::Op;

fn is_head(path: &ObjectStorePath) -> bool {
    path.filename() == Some("head")
}

/// How many blobs were uploaded to `store`.
fn blob_uploads(store: &FaultStore) -> usize {
    store
        .log()
        .iter()
        .filter(|applied| {
            matches!(applied.op, Op::Create | Op::Put) && applied.path.as_ref().contains("/blobs/")
        })
        .count()
}

/// The records the dataset's log committed so far: the conditional writes of
/// its head that `store` applied.
fn records(store: &FaultStore) -> usize {
    store
        .log()
        .iter()
        .filter(|applied| applied.op == Op::Cas && is_head(&applied.path) && applied.result.is_ok())
        .count()
}

/// What a statistics record says of the `value` column and the row count.
#[derive(Debug, PartialEq)]
struct Recorded {
    min: Option<i64>,
    max: Option<i64>,
    rows: i64,
    exact: bool,
}

/// The store as a stop left it: a copy taken at one moment.
type Stopped = Arc<ParkingMutex<Option<InMemory>>>;

/// A table in the object-native location of a store that logs its requests and
/// can fail them.
struct Placed {
    name: &'static str,
    ctx: SessionContext,
    bucket: Arc<InMemory>,
    store: Arc<FaultStore>,
    provider: CayenneTableProvider,
    catalog: Arc<dyn MetadataCatalog>,
    location: ObjectStoreConfig,
}

impl Placed {
    /// A table holding `(0, 10), (1, 500), (2, 20)`, whose statistics record
    /// also holds the value 0 that a delete or an upsert has since removed.
    /// `upsert` gives it a primary key, so each write is a protected snapshot;
    /// without one, writes append to the current snapshot.
    async fn seeded(name: &'static str, upsert: bool) -> Self {
        Self::seeded_with(name, upsert, None).await
    }

    /// As [`Self::seeded`], with a write, and so a full rewrite, making at
    /// most `write_concurrency` files.
    async fn seeded_with(
        name: &'static str,
        upsert: bool,
        write_concurrency: Option<usize>,
    ) -> Self {
        let ctx = SessionContext::new();
        let bucket = Arc::new(InMemory::new());
        let store = Arc::new(FaultStore::new(Arc::clone(&bucket) as Arc<dyn ObjectStore>));
        let (provider, catalog, location) = create_object_native_test_table_on_store(
            name,
            &ctx,
            VortexConfig {
                deletion_mode: if upsert {
                    crate::metadata::DeletionMode::Key
                } else {
                    VortexConfig::default().deletion_mode
                },
                inline_max_rows: 0,
                compaction_background_interval_ms: 3_600_000,
                // No pass runs unprompted.
                compaction_trigger_files: 1_000,
                write_concurrency,
                ..VortexConfig::default()
            },
            ["id", "value"],
            upsert.then_some("id"),
            Vec::new(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        )
        .await;
        let table = Self {
            name,
            ctx,
            bucket,
            store,
            provider,
            catalog,
            location,
        };
        for (id, value) in [(0, 10), (1, 0), (2, 20)] {
            table.insert(id, value).await;
        }
        if upsert {
            table.insert(1, 500).await;
        } else {
            use datafusion::logical_expr::{col, lit};
            let state = table.ctx.state();
            let plan = table
                .provider
                .delete_from(&state, vec![col("value").eq(lit(0_i64))])
                .await
                .expect("plan the delete");
            datafusion::physical_plan::collect(plan, table.ctx.task_ctx())
                .await
                .expect("delete the value 0");
            table.insert(1, 500).await;
        }
        table.settle().await;
        assert_eq!(
            table.recorded().await.min,
            Some(0),
            "precondition: the record still holds the removed value 0"
        );
        table
    }

    async fn insert(&self, id: i64, value: i64) {
        insert_batch(
            &self.provider,
            id_value_batch(self.provider.table_schema(), &[id], &[value]),
        )
        .await;
    }

    /// Record every write's statistics.
    async fn settle(&self) {
        self.provider
            .flush_pending_maintenance()
            .await
            .expect("record the writes' statistics");
    }

    async fn recorded(&self) -> Recorded {
        recorded_in(&self.catalog, &self.provider).await
    }

    /// Copy the store once the rewrite's commit has landed and before anything
    /// follows it, as a stop at that point leaves it.
    fn stop_after_the_commit(&self) -> Stopped {
        let stopped = Stopped::default();
        let bucket = Arc::clone(&self.bucket);
        let copy = Arc::clone(&stopped);
        *self.provider.test_post_catalog_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move { *copy.lock() = Some(bucket.fork()) })
        }));
        stopped
    }

    async fn full_rewrite(&self) {
        assert!(
            self.provider
                .force_full_compaction()
                .await
                .expect("the full compaction runs"),
            "the full compaction commits"
        );
    }

    /// Open `store` as a new process does.
    async fn reopen(
        &self,
        store: InMemory,
    ) -> (
        SessionContext,
        Arc<dyn MetadataCatalog>,
        CayenneTableProvider,
    ) {
        let store = Arc::new(store) as Arc<dyn ObjectStore>;
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(
            ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&store),
                ObjectStorePath::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
            )
            .await
            .expect("open the catalog again"),
        );
        // A runtime of its own: the bucket's URL names another store in it.
        let ctx = SessionContext::new();
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_object_store(ObjectStoreConfig {
                url: self.location.url.clone(),
                store,
            })
            .open(self.name)
            .await
            .expect("reopen the table");
        (ctx, catalog, provider)
    }

    /// The statistics record of the table a new process opens from `store`, and
    /// the `(id, value)` of every live row.
    async fn reopened_from(&self, store: InMemory) -> (Recorded, Vec<(i64, i64)>) {
        let (ctx, catalog, provider) = self.reopen(store).await;
        let recorded = recorded_in(&catalog, &provider).await;
        let mut rows = collect_id_value_pairs(&ctx, &provider, self.name).await;
        rows.sort_unstable();
        (recorded, rows)
    }
}

fn taken(stopped: &Stopped) -> InMemory {
    stopped
        .lock()
        .take()
        .expect("the rewrite's commit landed and the store was copied")
}

/// The statistics of the seeded table's live rows.
fn kept_rows_recorded() -> Recorded {
    Recorded {
        min: Some(10),
        max: Some(500),
        rows: 3,
        exact: true,
    }
}

/// The statistics record `catalog` holds for `provider`'s table.
async fn recorded_in(
    catalog: &Arc<dyn MetadataCatalog>,
    provider: &CayenneTableProvider,
) -> Recorded {
    let record = catalog
        .get_table_statistics(&provider.table_metadata.table_id)
        .await
        .expect("read the statistics record")
        .expect("the table has a statistics record");
    let schema = provider.table_schema();
    let decoded = crate::stats::deserialize_file_statistics(&record.statistics_blob, &schema)
        .expect("the column statistics decode");
    let served = crate::stats::file_statistics_to_df(&decoded, &schema, record.num_rows);
    let bound = |value: &DFPrecision<ScalarValue>| match value.get_value() {
        Some(ScalarValue::Int64(value)) => *value,
        other => panic!("an Int64 bound, got {other:?}"),
    };
    let value = &served.column_statistics[1];
    Recorded {
        min: bound(&value.min_value),
        max: bound(&value.max_value),
        rows: record.num_rows,
        exact: record.num_rows_exact,
    }
}

/// A full compaction that no write overtakes is one record of the dataset's
/// log, and that record holds the statistics of the rows it kept.
#[tokio::test]
async fn a_full_rewrite_is_one_record_with_its_statistics() {
    let table = Placed::seeded("full_rewrite_one_record", false).await;
    let before = records(&table.store);
    table.full_rewrite().await;
    let committed = records(&table.store) - before;

    assert_eq!(table.recorded().await, kept_rows_recorded());
    assert_eq!(
        table
            .catalog
            .unsketched_files(&table.provider.table_metadata.table_id)
            .await
            .expect("read the unsketched files"),
        Vec::<String>::new(),
        "the record's sketches name the rewrite's files"
    );
    assert_eq!(committed, 1, "one conditional write of the head");
}

/// A process that stops right after a full compaction's commit leaves the new
/// snapshot with the statistics of its rows, not those of the rows it
/// replaced.
#[tokio::test]
async fn a_stop_after_a_full_rewrites_commit_keeps_its_statistics() {
    let table = Placed::seeded("full_rewrite_stop", false).await;
    let stopped = table.stop_after_the_commit();
    table.full_rewrite().await;

    assert_eq!(
        table.reopened_from(taken(&stopped)).await,
        (kept_rows_recorded(), vec![(0, 10), (1, 500), (2, 20)])
    );
}

/// The commit's answer is lost after the store applied it: the rewrite reads
/// back that it landed, and serves the statistics that landed with it.
#[tokio::test]
async fn a_full_rewrite_whose_commit_answer_is_lost_keeps_its_statistics() {
    let table = Placed::seeded("full_rewrite_lost_answer", false).await;
    let dropped = Arc::new(AtomicBool::new(false));
    {
        let store = Arc::clone(&table.store);
        let dropped = Arc::clone(&dropped);
        *table.provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                store.arm(
                    Op::Cas,
                    move |path| {
                        let head = is_head(path);
                        dropped.fetch_or(head, Ordering::SeqCst);
                        head
                    },
                    Fault::DropResponse,
                );
            })
        }));
    }
    table.full_rewrite().await;
    assert!(
        dropped.load(Ordering::SeqCst),
        "precondition: the commit's answer was dropped"
    );

    assert_eq!(
        table.reopened_from(table.bucket.fork()).await,
        (kept_rows_recorded(), vec![(0, 10), (1, 500), (2, 20)])
    );
    let (min, max) = served_value_bounds(&table.provider);
    assert_eq!(
        (min.get_value(), max.get_value()),
        (
            Some(&ScalarValue::Int64(Some(10))),
            Some(&ScalarValue::Int64(Some(500)))
        ),
        "the table serves the bounds its commit recorded"
    );
}

/// A rewrite that keeps a write with files merges its sketches onto the published
/// ones, with those of earlier writes that were too few to publish. It still
/// uploads them before the listing fence, so scans and appends do not wait.
#[tokio::test]
async fn a_full_rewrite_beside_a_write_during_its_encode_uploads_before_the_fence() {
    let table = Placed::seeded("full_rewrite_encode_write", true).await;
    insert_batch(
        &table.provider,
        id_value_batch_for_range(table.provider.table_schema(), 1_000, 2_000),
    )
    .await;
    table.settle().await;
    table.provider.publish_carried_ndv().await;
    table.insert(5_000, 30_000).await;
    table.settle().await;
    assert!(
        table.provider.table_statistics.read().carried_ndv.is_some(),
        "precondition: a write's sketches are not published"
    );
    {
        let provider = table.provider.clone_for_write();
        *table.provider.test_rewrite_post_capture_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let batch = id_value_batch(provider.table_schema(), &[99], &[99_999]);
                insert_batch(&provider, batch).await;
                provider
                    .flush_pending_maintenance()
                    .await
                    .expect("record the late write's statistics");
            })
        }));
    }
    let counts = Arc::new(ParkingMutex::new(Vec::new()));
    let count = || -> TestPostCaptureHook {
        let store = Arc::clone(&table.store);
        let counts = Arc::clone(&counts);
        Box::new(move || Box::pin(async move { counts.lock().push(blob_uploads(&store)) }))
    };
    *table.provider.test_pre_publish_hook.lock() = Some(count());
    *table.provider.test_post_rewrite_outcome_check_hook.lock() = Some(count());
    *table.provider.test_post_catalog_commit_hook.lock() = Some(count());
    let before = blob_uploads(&table.store);
    table.full_rewrite().await;
    let counts = counts.lock().clone();
    assert_eq!(
        counts,
        [before + 2; 3],
        "the sketches and the key index's checkpoint are uploaded before the listing fence"
    );
    let recorded = table.recorded().await;
    assert_eq!((recorded.min, recorded.max), (Some(10), Some(99_999)));
    assert!(!recorded.exact, "the rewrite did not count the late row");
}

/// A write that lands beside the rewrite, here just before its commit, has files
/// the rewrite reads only once it has committed. The commit then merges
/// the rewritten rows onto the existing statistics, and the rewrite's own
/// replace them in a second record. A stop between the two leaves bounds that
/// are wide, never short.
#[tokio::test]
async fn a_write_just_before_a_full_rewrites_commit_is_never_left_out_of_its_statistics() {
    let table = Placed::seeded("full_rewrite_late_write", true).await;
    let at_commit = Arc::new(AtomicUsize::new(0));
    {
        let provider = table.provider.clone_for_write();
        let store = Arc::clone(&table.store);
        let at_commit = Arc::clone(&at_commit);
        *table.provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let batch = id_value_batch(provider.table_schema(), &[99], &[990]);
                insert_batch(&provider, batch).await;
                provider
                    .flush_pending_maintenance()
                    .await
                    .expect("record the late write's statistics");
                at_commit.store(records(&store), Ordering::SeqCst);
            })
        }));
    }
    let stopped = table.stop_after_the_commit();
    table.full_rewrite().await;
    assert_eq!(
        records(&table.store) - at_commit.load(Ordering::SeqCst),
        2,
        "the commit, then the statistics"
    );

    let live = vec![(0, 10), (1, 500), (2, 20), (99, 990)];
    let (recorded, rows) = table.reopened_from(taken(&stopped)).await;
    assert_eq!((recorded.min, recorded.max), (Some(0), Some(990)));
    assert_eq!(rows, live, "after a stop between the two records");

    let (recorded, rows) = table.reopened_from(table.bucket.fork()).await;
    assert_eq!((recorded.min, recorded.max), (Some(10), Some(990)));
    assert!(!recorded.exact, "the rewrite did not count the late row");
    assert_eq!(rows, live, "after both records");
}

/// A write the rewrite folded whose statistics are still queued is in no
/// statistics record. When a later write sends the rewrite's own statistics
/// after its commit, the commit's record still holds the folded write's value:
/// a stop between the two leaves bounds that hold it as soon as the table opens,
/// without reading the rewritten files again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_after_the_commit_keeps_the_bounds_of_a_write_with_queued_statistics() {
    let table = Placed::seeded("full_rewrite_queued_write", true).await;
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    {
        let release = Arc::clone(&release);
        *table.provider.test_pre_maintenance_statistics_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                drop(
                    release
                        .acquire()
                        .await
                        .expect("the test releases the drain"),
                );
            })
        }));
    }
    table.insert(3, 2_000).await;
    {
        let provider = table.provider.clone_for_write();
        *table.provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let batch = id_value_batch(provider.table_schema(), &[99], &[990]);
                insert_batch(&provider, batch).await;
            })
        }));
    }
    let stopped = table.stop_after_the_commit();
    assert_eq!(
        table.recorded().await.max,
        Some(500),
        "precondition: the write's statistics are still queued"
    );
    table.full_rewrite().await;
    release.add_permits(1);

    let (_, catalog, provider) = table.reopen(taken(&stopped)).await;
    let recorded = recorded_in(&catalog, &provider).await;
    assert_eq!(
        (recorded.min, recorded.max, recorded.exact),
        (Some(0), Some(2_000), false),
        "after a stop between the two records"
    );

    table.settle().await;
    let recorded = table.recorded().await;
    assert_eq!(
        (recorded.min, recorded.max, recorded.exact),
        (Some(10), Some(2_000), false),
        "after both records"
    );
}

/// A mem-tier checkpoint commits its snapshot with its statistics, then
/// publishes the snapshot in memory. A full rewrite that captured its input
/// before the checkpoint and commits between the two keeps the snapshot, so its
/// statistics must hold the snapshot's rows and must not claim that its own
/// count is the table's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_before_a_checkpoint_publishes_counts_the_checkpoint() {
    const NAME: &str = "full_rewrite_checkpoint_gap";
    let ctx = SessionContext::new();
    let (provider, catalog, _tmp) =
        create_sharded_cdc_upsert_table_with_cap(NAME, ctx.runtime_env(), 1, 0).await;
    let schema = provider.table_schema();
    apply_upsert_burst(&ctx, &provider, Arc::clone(&schema), &[(7, 10), (8, 20)]).await;
    provider
        .checkpoint_mem_tier()
        .await
        .expect("checkpoint the first rows");

    let (committed, checkpoint_committed) = tokio::sync::oneshot::channel::<()>();
    let (publish, may_publish) = tokio::sync::oneshot::channel::<()>();
    *provider.test_pre_checkpoint_deletion_publish_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            committed
                .send(())
                .expect("the rewrite waits for the commit");
            may_publish.await.expect("the test lets it publish");
        })
    }));
    let checkpoint = Arc::new(ParkingMutex::new(None));
    {
        let writer = provider.clone_for_write();
        let checkpoint = Arc::clone(&checkpoint);
        *provider.test_rewrite_post_capture_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                *checkpoint.lock() = Some(tokio::spawn(async move {
                    let ctx = SessionContext::new();
                    apply_upsert_burst(&ctx, &writer, writer.table_schema(), &[(9, 990)]).await;
                    writer.checkpoint_mem_tier().await
                }));
                checkpoint_committed
                    .await
                    .expect("the checkpoint commits during the encode");
            })
        }));
    }
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            provider.force_full_compaction()
        )
        .await
        .expect("the full compaction does not wait for the checkpoint")
        .expect("the full compaction runs"),
        "precondition: the rewrite committed before the checkpoint published"
    );
    publish.send(()).expect("the checkpoint waits to publish");
    let checkpoint = checkpoint.lock().take().expect("the checkpoint started");
    checkpoint
        .await
        .expect("the checkpoint task ends")
        .expect("checkpoint the last row");

    assert_eq!(
        collect_id_value_pairs(&ctx, &provider, NAME).await,
        [(7, 10), (8, 20), (9, 990)]
    );
    let recorded = recorded_in(&catalog, &provider).await;
    assert_eq!((recorded.min, recorded.max), (Some(10), Some(990)));
    assert!(
        !recorded.exact || recorded.rows == 3,
        "an exact count is the table's: {recorded:?}"
    );
}

/// Wait for the maintenance pass that is running to end.
async fn maintenance_ends(provider: &CayenneTableProvider) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while provider
            .post_write_maintenance
            .scheduled
            .load(Ordering::Acquire)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the maintenance pass ends");
}

/// An insert whose statistics a maintenance pass has taken and not recorded.
/// Returns the sender that lets the pass go on.
async fn insert_with_held_statistics(
    provider: &CayenneTableProvider,
    batch: RecordBatch,
) -> tokio::sync::oneshot::Sender<()> {
    let (hook, taken, release) = parking_hook();
    *provider.test_pre_maintenance_statistics_hook.lock() = Some(hook);
    insert_batch(provider, batch).await;
    tokio::time::timeout(Duration::from_secs(30), taken)
        .await
        .expect("maintenance takes the insert's statistics")
        .expect("maintenance reports the take");
    release
}

/// Run a full rewrite and cancel it once its commit has landed, before it
/// publishes in memory.
async fn cancel_full_rewrite_after_its_commit(provider: &CayenneTableProvider) {
    let (hook, landed, _never_released) = parking_hook();
    *provider.test_post_catalog_commit_hook.lock() = Some(hook);
    let rewrite = {
        let provider = provider.clone_for_write();
        tokio::spawn(async move { provider.force_full_compaction().await })
    };
    tokio::time::timeout(Duration::from_secs(30), landed)
        .await
        .expect("the rewrite commits")
        .expect("the rewrite reports its commit");
    rewrite.abort();
    assert!(
        rewrite
            .await
            .expect_err("the rewrite was cancelled")
            .is_cancelled()
    );
}

/// A full rewrite cancelled once its commit landed never drops the queued
/// statistics its count holds. A maintenance pass that had already taken them
/// adds them again, so the count it records must not claim to be exact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_recorded_after_a_cancelled_full_rewrite_are_not_an_exact_count() {
    const NAME: &str = "full_rewrite_cancelled";
    let ctx = SessionContext::new();
    let (seeded, catalog, _tmp) = create_append_only_table(NAME, ctx.runtime_env()).await;
    let schema = seeded.table_schema();
    insert_batch(&seeded, id_value_batch_for_range(Arc::clone(&schema), 0, 4)).await;
    seeded
        .drain_in_flight_maintenance()
        .await
        .expect("record the first insert's statistics");
    drop(seeded);
    // Opened again, the table has not read its statistics record yet, so the
    // pass below merges onto the one the rewrite commits.
    let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
        .open(NAME)
        .await
        .expect("reopen the table");
    let release =
        insert_with_held_statistics(&provider, id_value_batch_for_range(schema, 4, 3)).await;
    cancel_full_rewrite_after_its_commit(&provider).await;
    let committed = recorded_in(&catalog, &provider).await;
    assert_eq!(
        (committed.rows, committed.exact),
        (7, true),
        "precondition: the commit counted every row"
    );

    release.send(()).expect("release maintenance");
    maintenance_ends(&provider).await;
    let recorded = recorded_in(&catalog, &provider).await;
    assert!(
        !recorded.exact,
        "a count that may hold rows twice is not exact: {recorded:?}"
    );
}

/// Closing a table whose full rewrite was cancelled after its commit publishes
/// the distinct-count sketches the table carries. It must not put back the
/// record it cached before that commit, which lacks a live row's value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_after_a_cancelled_full_rewrite_keeps_its_statistics() {
    let table = Placed::seeded("full_rewrite_cancelled_quiesce", false).await;
    let schema = table.provider.table_schema();
    insert_batch(
        &table.provider,
        id_value_batch_for_range(Arc::clone(&schema), 1_000, 2_000),
    )
    .await;
    table.settle().await;
    table.provider.publish_carried_ndv().await;
    table.insert(5_000, 30_000).await;
    table.settle().await;
    assert!(
        table.provider.table_statistics.read().carried_ndv.is_some(),
        "precondition: the last write's sketches are carried"
    );
    let release =
        insert_with_held_statistics(&table.provider, id_value_batch(schema, &[5_001], &[99_999]))
            .await;
    cancel_full_rewrite_after_its_commit(&table.provider).await;
    assert_eq!(
        table.recorded().await.max,
        Some(99_999),
        "precondition: the commit recorded every row's value"
    );

    release.send(()).expect("release maintenance");
    maintenance_ends(&table.provider).await;
    table.provider.quiesce().await;
    assert_eq!(table.recorded().await.max, Some(99_999));
}

/// Statistics an inline flush adds after a cancelled full rewrite extend the
/// record that rewrite committed, not the one cached before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_after_a_cancelled_full_rewrite_keeps_its_statistics() {
    let table = Placed::seeded("full_rewrite_cancelled_flush", false).await;
    assert!(
        table.provider.table_statistics.read().raw.is_some(),
        "precondition: a record is cached"
    );
    cancel_full_rewrite_after_its_commit(&table.provider).await;
    assert_eq!(table.recorded().await, kept_rows_recorded());

    let schema = table.provider.table_schema();
    let flushed = ColumnStatsAccumulator::new(&schema).expect("accumulator");
    flushed.update(&id_value_batch(schema, &[1], &[600]));
    let queued = QueuedStatistics {
        flushed: Some(Arc::new(flushed)),
        ..QueuedStatistics::default()
    };
    let (_, persisted) = table
        .provider
        .persist_queued_table_stats(BTreeMap::from([(u64::MAX, queued)]), true)
        .await;
    assert!(persisted, "precondition: the flush writes a record");
    let recorded = table.recorded().await;
    assert_eq!(
        (recorded.min, recorded.max, recorded.rows, recorded.exact),
        (Some(10), Some(600), 3, false)
    );
}

/// A delete after a cancelled full rewrite withdraws the exact count that
/// rewrite committed, though the record cached before it is already inexact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_full_rewrites_exact_count_can_be_withdrawn() {
    let table = Placed::seeded("full_rewrite_cancelled_taint", false).await;
    table
        .provider
        .write_rebaselined_row_count(
            None,
            RowCountUpdate::Delta {
                delta: 0,
                exact: false,
            },
        )
        .await;
    assert!(!table.recorded().await.exact, "precondition: inexact");
    cancel_full_rewrite_after_its_commit(&table.provider).await;
    assert!(table.recorded().await.exact, "precondition: exact again");

    table.provider.taint_persisted_row_count_exactness().await;
    assert!(!table.recorded().await.exact);
}

/// A commit of unknown outcome does not lose the statistics of the rows
/// committed before it: they are recorded, without claiming an exact count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_outcome_keeps_the_statistics_of_earlier_writes() {
    const NAME: &str = "unknown_outcome_statistics";
    let ctx = SessionContext::new();
    let (provider, catalog, _tmp) = create_append_only_table(NAME, ctx.runtime_env()).await;
    let schema = provider.table_schema();
    insert_batch(
        &provider,
        id_value_batch_for_range(Arc::clone(&schema), 0, 4),
    )
    .await;
    provider
        .drain_in_flight_maintenance()
        .await
        .expect("record the first insert's statistics");
    let release =
        insert_with_held_statistics(&provider, id_value_batch_for_range(schema, 4, 3)).await;
    provider.mark_publication_outcome_unknown();
    release.send(()).expect("release maintenance");
    maintenance_ends(&provider).await;
    let recorded = recorded_in(&catalog, &provider).await;
    assert_eq!((recorded.rows, recorded.exact), (7, false));
}

/// A full rewrite uploads its distinct-count sketches before it takes the
/// listing fence, so scans and appends do not wait for the upload.
#[tokio::test]
async fn a_full_rewrite_uploads_its_sketches_before_the_listing_fence() {
    let table = Placed::seeded("full_rewrite_upload", false).await;
    let before = blob_uploads(&table.store);
    let at_fence = Arc::new(AtomicUsize::new(usize::MAX));
    {
        let store = Arc::clone(&table.store);
        let at_fence = Arc::clone(&at_fence);
        *table.provider.test_post_rewrite_outcome_check_hook.lock() = Some(Box::new(move || {
            Box::pin(async move { at_fence.store(blob_uploads(&store), Ordering::SeqCst) })
        }));
    }
    table.full_rewrite().await;
    assert_eq!(
        (at_fence.load(Ordering::SeqCst), blob_uploads(&table.store)),
        (before + 1, before + 1),
        "the one upload is made before the fence"
    );
    assert_eq!(table.recorded().await, kept_rows_recorded());
}

/// The record that merges a full rewrite's rows names the rewrite's files, even
/// when the distinct counts move too little to publish otherwise, so a stop
/// after it does not make the next open read the whole table again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merged_full_rewrite_record_names_the_rewritten_files() {
    let table = Placed::seeded("full_rewrite_merge_names", true).await;
    let schema = table.provider.table_schema();
    insert_batch(
        &table.provider,
        id_value_batch_for_range(Arc::clone(&schema), 1_000, 2_000),
    )
    .await;
    table.settle().await;
    table.provider.publish_carried_ndv().await;
    let release =
        insert_with_held_statistics(&table.provider, id_value_batch(schema, &[5_000], &[30_000]))
            .await;
    {
        let provider = table.provider.clone_for_write();
        *table.provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let batch = id_value_batch(provider.table_schema(), &[99], &[990]);
                insert_batch(&provider, batch).await;
            })
        }));
    }
    let stopped = table.stop_after_the_commit();
    table.full_rewrite().await;
    release.send(()).expect("release maintenance");
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::new(taken(&stopped)) as Arc<dyn ObjectStore>,
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the catalog again");
    let late_files = table
        .provider
        .list_snapshot_files_with_sizes(
            &table
                .provider
                .protected_snapshot_ids()
                .into_iter()
                .next()
                .expect("the late write's snapshot"),
        )
        .await
        .expect("list the late write's files")
        .into_iter()
        .map(|(key, _)| key)
        .collect::<HashSet<_>>();
    assert!(
        !late_files.is_empty(),
        "precondition: the late write has files"
    );
    assert_eq!(
        catalog
            .unsketched_files(&table.provider.table_metadata.table_id)
            .await
            .expect("read the unsketched files")
            .into_iter()
            .collect::<HashSet<_>>(),
        late_files,
        "only the late write's files are unsketched"
    );
}

/// The `SQLite` metastore commits a full compaction's statistics in the
/// transaction that makes its snapshot current: the table that holds them is
/// gone by the time the commit returns, so a later write could not record them.
#[tokio::test]
async fn a_full_rewrite_on_sqlite_records_its_statistics_in_its_transaction() {
    const NAME: &str = "full_rewrite_sqlite";
    let ctx = SessionContext::new();
    let (provider, catalog, tmp) = create_cdc_upsert_table_with_vortex_config(
        NAME,
        ctx.runtime_env(),
        VortexConfig {
            deletion_mode: crate::metadata::DeletionMode::Key,
            inline_max_rows: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    for (id, value) in [(0, 10), (1, 0), (2, 20), (1, 500)] {
        insert_batch(
            &provider,
            id_value_batch(provider.table_schema(), &[id], &[value]),
        )
        .await;
    }
    provider
        .flush_pending_maintenance()
        .await
        .expect("record the writes' statistics");
    assert_eq!(
        recorded_in(&catalog, &provider).await.min,
        Some(0),
        "precondition: the record still holds the replaced value 0"
    );

    let dir = tmp.path().to_path_buf();
    *provider.test_post_catalog_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move { hide_table_statistics_table(&dir) })
    }));
    assert!(
        provider
            .force_full_compaction()
            .await
            .expect("the full compaction runs"),
        "the full compaction commits"
    );
    restore_table_statistics_table(tmp.path());

    assert_eq!(recorded_in(&catalog, &provider).await, kept_rows_recorded());
}

/// A full rewrite whose statistics cannot be built, and which then commits
/// nothing, leaves the table's exact count as it was.
#[tokio::test]
async fn a_full_rewrite_that_commits_nothing_keeps_the_exact_count() {
    let table = Placed::seeded("full_rewrite_staging_fails", false).await;
    table.full_rewrite().await;
    assert!(
        table.provider.table_statistics.read().count_exact,
        "precondition: the count is exact"
    );
    let other = Arc::new(Schema::new(vec![Field::new(
        "other",
        DataType::Int64,
        true,
    )]));
    let accumulator = ColumnStatsAccumulator::new(&other).expect("accumulator");
    accumulator.update(
        &RecordBatch::try_new(other, vec![Arc::new(Int64Array::from(vec![1]))]).expect("batch"),
    );
    let epoch = table.provider.post_write_maintenance.counted_below_epoch();
    let staged = table
        .provider
        .stage_rewrite_statistics(epoch, &HashSet::new(), false, &accumulator)
        .await;
    assert!(staged.is_none(), "precondition: the record cannot be built");
    assert!(table.provider.table_statistics.read().count_exact);

    // The commit is refused, so its statistics are dropped.
    let guard = table
        .provider
        .table_statistics_persistence_lock
        .lock()
        .await;
    let begun = table
        .provider
        .begin_rewrite_statistics(guard, epoch, &HashSet::new(), false, &accumulator)
        .await;
    assert!(
        begun.record.is_err(),
        "precondition: the record cannot be built"
    );
    drop(begun);
    assert!(table.provider.table_statistics.read().count_exact);
}

/// A rewrite cancelled once its second statistics record landed, before it heard
/// so, leaves the record cached before it stale. The next statistics extend the
/// stored record, which holds the late write's value and names its file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_after_a_cancelled_second_record_extend_the_stored_one() {
    let table = Placed::seeded("full_rewrite_second_cancelled", true).await;
    {
        let provider = table.provider.clone_for_write();
        *table.provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let batch = id_value_batch(provider.table_schema(), &[99], &[99_999]);
                insert_batch(&provider, batch).await;
            })
        }));
    }
    let (hook, taken, release) = parking_hook();
    *table.provider.test_pre_maintenance_statistics_hook.lock() = Some(hook);
    {
        let store = Arc::clone(&table.store);
        *table.provider.test_post_catalog_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move { store.arm(Op::Cas, is_head, Fault::Hold) })
        }));
    }
    let rewrite = {
        let provider = table.provider.clone_for_write();
        tokio::spawn(async move { provider.force_full_compaction().await })
    };
    let held = tokio::time::timeout(Duration::from_secs(30), table.store.wait_held(None))
        .await
        .expect("the second record is sent");
    table.store.deliver(held).await.expect("it lands");
    rewrite.abort();
    assert!(
        rewrite
            .await
            .expect_err("the rewrite was cancelled")
            .is_cancelled()
    );
    let _ = table.store.respond(held);
    tokio::time::timeout(Duration::from_secs(30), taken)
        .await
        .expect("maintenance takes the late write's statistics")
        .expect("maintenance reports the take");
    let schema = table.provider.table_schema();
    let other = ColumnStatsAccumulator::new(&schema).expect("accumulator");
    other.update(&id_value_batch(schema, &[1], &[600]));
    assert!(
        table
            .provider
            .persist_table_stats(&other, RowCountUpdate::AlreadyCounted)
            .await,
        "precondition: later statistics are recorded"
    );
    assert_eq!(table.recorded().await.max, Some(99_999));
    drop(release);
}

/// A delete skips data files by the statistics recorded with each file, never
/// by the table's statistics record. Between a full rewrite's commit and the
/// record that replaces the table's statistics, that record still holds a
/// value the rewrite removed. A delete issued then, by a new process, and one
/// issued after both records each read the one file their filter can match,
/// remove the rows they match and count them.
///
/// The rewritten file holds the values 10, 500 and 20, and the file of the
/// write that landed beside the rewrite holds 990.
#[tokio::test]
async fn a_delete_between_a_full_rewrites_records_skips_files_by_their_own_statistics() {
    let name = "full_rewrite_delete_keyed";
    let table = Placed::seeded_with(name, true, Some(1)).await;
    {
        let provider = table.provider.clone_for_write();
        *table.provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let batch = id_value_batch(provider.table_schema(), &[99], &[990]);
                insert_batch(&provider, batch).await;
                provider
                    .flush_pending_maintenance()
                    .await
                    .expect("record the late write's statistics");
            })
        }));
    }
    let stopped = table.stop_after_the_commit();
    tokio::time::timeout(Duration::from_secs(60), table.full_rewrite())
        .await
        .expect("the rewrite ends");

    let (ctx, catalog, provider) = table.reopen(taken(&stopped)).await;
    let recorded = recorded_in(&catalog, &provider).await;
    assert_eq!(
        (recorded.min, recorded.max),
        (Some(0), Some(990)),
        "between the two records, the table's record holds the removed value 0"
    );
    delete_by_ranges(&ctx, &provider, name, "between the two records").await;

    let recorded = table.recorded().await;
    assert_eq!(
        (recorded.min, recorded.max),
        (Some(10), Some(990)),
        "after both records, the table's record holds the live values"
    );
    delete_by_ranges(&table.ctx, &table.provider, name, "after both records").await;
}

/// The same on a table with no primary key, whose full rewrite is one record:
/// a new process opens the table as a stop after that record left it, a write
/// adds a second file to the rewritten one, and each delete reads the one file
/// its filter can match.
#[tokio::test]
async fn a_delete_after_a_full_rewrite_skips_files_by_their_own_statistics() {
    let name = "full_rewrite_delete";
    let table = Placed::seeded_with(name, false, Some(1)).await;
    let stopped = table.stop_after_the_commit();
    tokio::time::timeout(Duration::from_secs(60), table.full_rewrite())
        .await
        .expect("the rewrite ends");

    let (ctx, catalog, provider) = table.reopen(taken(&stopped)).await;
    assert_eq!(recorded_in(&catalog, &provider).await, kept_rows_recorded());
    insert_batch(
        &provider,
        id_value_batch(provider.table_schema(), &[99], &[990]),
    )
    .await;
    delete_by_ranges(&ctx, &provider, name, "after a stop").await;

    table.insert(99, 990).await;
    delete_by_ranges(
        &table.ctx,
        &table.provider,
        name,
        "in the process that rewrote",
    )
    .await;
}

/// Deletes the rows of value 20 or less, then those of 900 or more, from a
/// table of `(0, 10), (1, 500), (2, 20)` in one file and `(99, 990)` in
/// another. Each delete reads the file that holds its rows and skips the other.
async fn delete_by_ranges(
    ctx: &SessionContext,
    provider: &CayenneTableProvider,
    name: &str,
    when: &str,
) {
    use datafusion::logical_expr::{col, lit};

    assert_eq!(
        collect_id_value_pairs(ctx, provider, name).await,
        vec![(0, 10), (1, 500), (2, 20), (99, 990)],
        "{name}, {when}: the live rows"
    );
    for (filter, count, left) in [
        (
            col("value").lt_eq(lit(20_i64)),
            2,
            vec![(1, 500), (99, 990)],
        ),
        (col("value").gt_eq(lit(900_i64)), 1, vec![(1, 500)]),
    ] {
        provider.take_delete_scan_files();
        let plan = provider
            .delete_from(&ctx.state(), vec![filter.clone()])
            .await
            .expect("plan the delete");
        let deleted = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("delete");
        assert_eq!(
            update_count(&deleted),
            count,
            "{name}, {when}: `{filter}` counts the rows it removes"
        );
        assert_eq!(
            provider.take_delete_scan_files(),
            (1, 1),
            "{name}, {when}: `{filter}` reads the file that can hold its rows and skips the other"
        );
        assert_eq!(
            collect_id_value_pairs(ctx, provider, name).await,
            left,
            "{name}, {when}: `{filter}` removes the rows it matches and no other"
        );
    }
}

/// The clock the tables' retention period of an hour reads, fixed: an hour
/// after 2020-01-01T00:00:00Z. A scan shows a time at or after
/// [`SHOWN_FROM_MICROS`], and a full rewrite keeps the rows a scan shows.
const NOW_NANOS: i64 = (1_577_836_800 + 3_600) * 1_000_000_000;
const SHOWN_FROM_MICROS: i64 = 1_577_836_800_000_000;
/// The cutoff of the retention pass the tests run, as a pass an hour later
/// has it.
const PASS_CUTOFF_MICROS: i64 = SHOWN_FROM_MICROS + 3_600_000_000;
/// A time a scan shows and that pass removes, and a time it keeps.
const OLD_MICROS: i64 = SHOWN_FROM_MICROS + 60_000_000;
const NEW_MICROS: i64 = SHOWN_FROM_MICROS + 86_400_000_000;

/// A table in the object-native location of a store, with a retention period
/// of an hour over its time column `t`, read at [`NOW_NANOS`].
struct Timed {
    name: &'static str,
    ctx: SessionContext,
    bucket: Arc<InMemory>,
    provider: CayenneTableProvider,
    catalog: Arc<dyn MetadataCatalog>,
    location: ObjectStoreConfig,
}

impl Timed {
    fn schema() -> SchemaRef {
        use arrow::datatypes::TimeUnit;
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "t",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]))
    }

    fn period() -> crate::TimeRetentionFilterBuilder {
        crate::TimeRetentionFilterBuilder::try_new("t", 3600, &Self::schema())
            .expect("retention builder")
            .at(NOW_NANOS)
    }

    /// `keyed` gives the table a primary key, so each write is a protected
    /// snapshot and its deletes are by key; without one, writes append to the
    /// current snapshot and its deletes are by position. A write, and so a
    /// full rewrite, makes one file.
    async fn create(name: &'static str, keyed: bool) -> Self {
        use crate::metastore::object_native::new_dataset_folder;
        use datafusion_table_providers::util::column_reference::ColumnReference;

        let ctx = SessionContext::new();
        let bucket = Arc::new(InMemory::new());
        let store = Arc::clone(&bucket) as Arc<dyn ObjectStore>;
        let catalog = ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            ObjectStorePath::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("open the catalog");
        catalog.init().await.expect("init the catalog");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        ctx.runtime_env().register_object_store(
            &url::Url::parse("s3://bucket").expect("bucket url"),
            Arc::clone(&store),
        );
        let location = ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store,
        };
        let catalog = Arc::new(catalog) as Arc<dyn MetadataCatalog>;
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_object_store(location.clone())
            .with_time_retention_filter_builder(Self::period())
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: Self::schema(),
                primary_key: keyed.then(|| "id".to_owned()).into_iter().collect(),
                on_conflict: keyed
                    .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_owned()]))),
                base_path: data_url,
                partition_column: None,
                vortex_config: VortexConfig {
                    deletion_mode: if keyed {
                        crate::metadata::DeletionMode::Key
                    } else {
                        VortexConfig::default().deletion_mode
                    },
                    inline_max_rows: 0,
                    compaction_background_interval_ms: 3_600_000,
                    // No pass runs unprompted.
                    compaction_trigger_files: 1_000,
                    write_concurrency: Some(1),
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table");
        assert!(provider.data_in_object_native_location());
        Self {
            name,
            ctx,
            bucket,
            provider,
            catalog,
            location,
        }
    }

    /// Open `store` as a new process does, with the table's period.
    async fn reopen(
        &self,
        store: InMemory,
    ) -> (
        SessionContext,
        Arc<dyn MetadataCatalog>,
        CayenneTableProvider,
    ) {
        let store = Arc::new(store) as Arc<dyn ObjectStore>;
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(
            ObjectNativeCatalog::open_or_create_at(
                Arc::clone(&store),
                ObjectStorePath::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
            )
            .await
            .expect("open the catalog again"),
        );
        // A runtime of its own: the bucket's URL names another store in it.
        let ctx = SessionContext::new();
        let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
            .with_object_store(ObjectStoreConfig {
                url: self.location.url.clone(),
                store,
            })
            .with_time_retention_filter_builder(Self::period())
            .open(self.name)
            .await
            .expect("reopen the table");
        (ctx, catalog, provider)
    }
}

/// One data file of `(id, time in microseconds)` rows.
fn timed_rows(rows: &[(i64, Option<i64>)]) -> RecordBatch {
    use arrow::array::{Int64Array, TimestampMicrosecondArray};
    RecordBatch::try_new(
        Timed::schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|(id, _)| *id))),
            Arc::new(
                TimestampMicrosecondArray::from_iter(rows.iter().map(|(_, time)| *time))
                    .with_timezone("UTC"),
            ),
        ],
    )
    .expect("rows")
}

/// The least and the greatest time of the statistics record `catalog` holds
/// for `provider`'s table, in microseconds.
async fn recorded_times(
    catalog: &Arc<dyn MetadataCatalog>,
    provider: &CayenneTableProvider,
) -> (Option<i64>, Option<i64>) {
    let record = catalog
        .get_table_statistics(&provider.table_metadata.table_id)
        .await
        .expect("read the statistics record")
        .expect("the table has a statistics record");
    let schema = provider.table_schema();
    let decoded = crate::stats::deserialize_file_statistics(&record.statistics_blob, &schema)
        .expect("the column statistics decode");
    let served = crate::stats::file_statistics_to_df(&decoded, &schema, record.num_rows);
    let bound = |value: &DFPrecision<ScalarValue>| match value.get_value() {
        Some(ScalarValue::TimestampMicrosecond(value, _)) => *value,
        other => panic!("a time, got {other:?}"),
    };
    let time = &served.column_statistics[1];
    (bound(&time.min_value), bound(&time.max_value))
}

/// What one retention pass did: the rows it removed, the files it read and
/// skipped (a file it takes out whole is neither), and the footers it asked.
#[derive(Debug, PartialEq)]
struct Pass {
    removed: u64,
    files_read: u64,
    files_skipped: u64,
    footers: crate::provider::delete::FooterLookups,
}

/// Runs the retention pass on `provider` for every time before
/// [`PASS_CUTOFF_MICROS`], in `ctx`'s runtime.
async fn retention_pass(ctx: &SessionContext, provider: &CayenneTableProvider) -> Pass {
    use datafusion::logical_expr::{col, lit};
    use datafusion::prelude::SessionConfig;
    use util::session_state::with_time_retention_delete;

    let pass = SessionContext::new_with_config_rt(
        with_time_retention_delete(SessionConfig::new()),
        ctx.runtime_env(),
    );
    let cutoff = lit(ScalarValue::TimestampMicrosecond(
        Some(PASS_CUTOFF_MICROS),
        Some("UTC".into()),
    ));
    let plan = provider
        .delete_from(&pass.state(), vec![col("t").lt(cutoff)])
        .await
        .expect("plan the pass");
    provider.take_delete_scan_files();
    provider.take_retention_footer_lookups();
    let removed = update_count(
        &datafusion::physical_plan::collect(plan, pass.task_ctx())
            .await
            .expect("the pass"),
    );
    let (files_read, files_skipped) = provider.take_delete_scan_files();
    Pass {
        removed,
        files_read,
        files_skipped,
        footers: provider.take_retention_footer_lookups(),
    }
}

/// The ids of the rows a scan of `provider` shows, in `ctx`'s runtime.
async fn shown_ids(ctx: &SessionContext, provider: &CayenneTableProvider) -> Vec<i64> {
    use arrow::array::Int64Array;

    let plan = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("scan plan");
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("scan");
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column is Int64")
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// Removes every row `provider` stores, shown or hidden by its period, and
/// returns how many there were.
async fn stored_rows(ctx: &SessionContext, provider: &CayenneTableProvider) -> u64 {
    let plan = provider
        .delete_from(
            &ctx.state(),
            vec![datafusion::logical_expr::col("id").is_not_null()],
        )
        .await
        .expect("delete plan");
    update_count(
        &datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("delete every row"),
    )
}

/// The time of id 9, the latest of all, which a delete removes before the
/// rewrite.
const REMOVED_MICROS: i64 = NEW_MICROS + 86_400_000_000;

/// Ids 20, of a time the pass keeps, and 21, with no time: the file written
/// beside or after the rewrite. The pass removes neither row.
fn late_write() -> RecordBatch {
    timed_rows(&[(20, Some(NEW_MICROS + 20)), (21, None)])
}

/// Ids 0 to 4, of times the pass removes, in two files, with id 9, which a
/// delete then removes: the table's statistics record still holds its time.
/// `no_time` gives id 2 no time.
async fn seed_old_rows(table: &Timed, no_time: bool) {
    use datafusion::logical_expr::{col, lit};

    insert_batch(
        &table.provider,
        timed_rows(&[
            (0, Some(OLD_MICROS)),
            (1, Some(OLD_MICROS - 1)),
            (2, (!no_time).then_some(OLD_MICROS - 2)),
        ]),
    )
    .await;
    insert_batch(
        &table.provider,
        timed_rows(&[
            (3, Some(OLD_MICROS - 3)),
            (4, Some(OLD_MICROS - 4)),
            (9, Some(REMOVED_MICROS)),
        ]),
    )
    .await;
    let plan = table
        .provider
        .delete_from(&table.ctx.state(), vec![col("id").eq(lit(9_i64))])
        .await
        .expect("plan the delete");
    let deleted = datafusion::physical_plan::collect(plan, table.ctx.task_ctx())
        .await
        .expect("delete id 9");
    assert_eq!(update_count(&deleted), 1, "{}: id 9 is removed", table.name);
    table
        .provider
        .flush_pending_maintenance()
        .await
        .expect("record the writes' statistics");
    assert_eq!(
        recorded_times(&table.catalog, &table.provider).await.1,
        Some(REMOVED_MICROS),
        "{}: precondition: the record still holds the removed row's time",
        table.name
    );
}

/// Copies the store when the rewrite's commit lands, then rewrites the table
/// in full. Returns the copy.
async fn rewrite_and_copy_at_the_commit(table: &Timed) -> InMemory {
    let stopped = Stopped::default();
    {
        let bucket = Arc::clone(&table.bucket);
        let copy = Arc::clone(&stopped);
        *table.provider.test_post_catalog_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move { *copy.lock() = Some(bucket.fork()) })
        }));
    }
    let rewritten = tokio::time::timeout(
        Duration::from_secs(60),
        table.provider.force_full_compaction(),
    )
    .await
    .expect("the rewrite ends")
    .expect("the full compaction runs");
    assert!(rewritten, "{}: the full compaction commits", table.name);
    taken(&stopped)
}

/// Between a full rewrite's commit and the record that replaces the table's
/// statistics, and after both, the retention pass removes every row of a time
/// before its cutoff and no other. The table's record holds the time of a row that is gone, and
/// the pass asks each file's own statistics: it reads the rewritten file and
/// skips the file a write added during the rewrite, which holds no time
/// before the cutoff.
///
/// The table has a primary key. `no_time` gives one rewritten row no time:
/// the pass keeps that row.
async fn the_retention_pass_between_a_full_rewrites_records(name: &'static str, no_time: bool) {
    use crate::provider::delete::FooterLookups;

    let table = Timed::create(name, true).await;
    seed_old_rows(&table, no_time).await;
    {
        let provider = table.provider.clone_for_write();
        *table.provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                insert_batch(&provider, late_write()).await;
                provider
                    .flush_pending_maintenance()
                    .await
                    .expect("record the late write's statistics");
            })
        }));
    }
    let at_the_commit = rewrite_and_copy_at_the_commit(&table).await;

    let shown: Vec<i64> = if no_time {
        vec![2, 20, 21]
    } else {
        vec![20, 21]
    };
    let pass = Pass {
        removed: if no_time { 4 } else { 5 },
        files_read: 1,
        files_skipped: 1,
        footers: FooterLookups::default(),
    };

    let (ctx, catalog, provider) = table.reopen(at_the_commit).await;
    assert_eq!(
        recorded_times(&catalog, &provider).await.1,
        Some(REMOVED_MICROS),
        "{name}: between the two records, the table's record holds the removed row's time"
    );
    assert_eq!(
        retention_pass(&ctx, &provider).await,
        pass,
        "{name}: between the two records"
    );
    assert_eq!(
        shown_ids(&ctx, &provider).await,
        shown,
        "{name}: between the two records"
    );
    assert_eq!(
        stored_rows(&ctx, &provider).await,
        shown.len() as u64,
        "{name}: between the two records, the rows left stored"
    );

    table
        .provider
        .flush_pending_maintenance()
        .await
        .expect("record the statistics");
    assert_eq!(
        recorded_times(&table.catalog, &table.provider).await,
        (Some(OLD_MICROS - 4), Some(NEW_MICROS + 20)),
        "{name}: after both records, the table's record holds the rows the table holds"
    );
    assert_eq!(
        retention_pass(&table.ctx, &table.provider).await,
        pass,
        "{name}: after both records"
    );
    assert_eq!(
        shown_ids(&table.ctx, &table.provider).await,
        shown,
        "{name}: after both records"
    );
    assert_eq!(
        stored_rows(&table.ctx, &table.provider).await,
        shown.len() as u64,
        "{name}: after both records, the rows left stored"
    );
}

#[tokio::test]
async fn the_retention_pass_between_a_full_rewrites_records_removes_the_old_rows_alone() {
    the_retention_pass_between_a_full_rewrites_records("retention_rewrite_keyed", false).await;
    the_retention_pass_between_a_full_rewrites_records("retention_rewrite_keyed_no_time", true)
        .await;
}

/// The retention pass on `provider`, a table with no primary key whose full
/// rewrite is one record, after a write whose statistics the table's record
/// does not hold yet. The record then says that every time of the table is
/// before the pass's cutoff. The pass takes the rewritten file out whole by that
/// file's own statistics, or reads it when a row of it has no time, and
/// skips the written file by its own.
async fn the_retention_pass_before_a_writes_statistics_are_recorded(
    ctx: &SessionContext,
    catalog: &Arc<dyn MetadataCatalog>,
    provider: &CayenneTableProvider,
    no_time: bool,
    case: &str,
) {
    use crate::provider::delete::FooterLookups;

    let rewritten_rows = (Some(OLD_MICROS - 4), Some(OLD_MICROS));
    assert_eq!(
        recorded_times(catalog, provider).await,
        rewritten_rows,
        "{case}: after the rewrite, the table's record holds the rewritten rows alone"
    );
    let release = insert_with_held_statistics(provider, late_write()).await;
    assert_eq!(
        recorded_times(catalog, provider).await,
        rewritten_rows,
        "{case}: precondition: the write's statistics are not recorded"
    );

    let shown: Vec<i64> = if no_time {
        vec![2, 20, 21]
    } else {
        vec![20, 21]
    };
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(60), retention_pass(ctx, provider))
            .await
            .expect("the pass ends"),
        Pass {
            removed: if no_time { 4 } else { 5 },
            files_read: u64::from(no_time),
            files_skipped: 1,
            footers: FooterLookups::default(),
        },
        "{case}"
    );
    assert_eq!(shown_ids(ctx, provider).await, shown, "{case}");
    release.send(()).expect("the maintenance pass waits");
    maintenance_ends(provider).await;
    assert_eq!(
        stored_rows(ctx, provider).await,
        shown.len() as u64,
        "{case}: the rows left stored"
    );
}

async fn the_retention_pass_after_a_full_rewrite(name: &'static str, no_time: bool) {
    let table = Timed::create(name, false).await;
    seed_old_rows(&table, no_time).await;
    let at_the_commit = rewrite_and_copy_at_the_commit(&table).await;

    let (ctx, catalog, provider) = table.reopen(at_the_commit).await;
    the_retention_pass_before_a_writes_statistics_are_recorded(
        &ctx,
        &catalog,
        &provider,
        no_time,
        &format!("{name}: a new process"),
    )
    .await;
    the_retention_pass_before_a_writes_statistics_are_recorded(
        &table.ctx,
        &table.catalog,
        &table.provider,
        no_time,
        &format!("{name}: the process that rewrote"),
    )
    .await;
}

/// After a full rewrite the retention pass decides each file by the
/// statistics recorded with that file, never by the table's statistics
/// record, which lacks a write whose statistics are still queued: it removes
/// every row of a time before its cutoff and keeps the rows of that write, in a new process
/// opened as a stop after the rewrite's commit left the store and in the
/// process that rewrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_retention_pass_after_a_full_rewrite_keeps_a_write_the_tables_record_lacks() {
    the_retention_pass_after_a_full_rewrite("retention_rewrite", false).await;
    the_retention_pass_after_a_full_rewrite("retention_rewrite_no_time", true).await;
}
