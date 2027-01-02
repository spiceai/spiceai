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

//! The tables of one log share its state, and a follow outlives the query that
//! started it. Such a follow can move the state on while a replica's scan
//! captures the state before it.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use arrow::array::Int64Array;
use object_store::memory::InMemory;
use object_store_sim::Op;
use object_store_sim::fault::FaultStore;
use std::sync::atomic::AtomicUsize;

const TABLE: &str = "logs";
const IDS: &str = "SELECT id FROM logs ORDER BY id";
const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";

async fn open_catalog(bucket: &Arc<dyn ObjectStore>, access: Access) -> Arc<ObjectNativeCatalog> {
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
        NativeCatalogConfig {
            access,
            ..NativeCatalogConfig::default()
        },
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    Arc::new(catalog)
}

fn builder(
    bucket: &Arc<dyn ObjectStore>,
    data_url: &str,
    catalog: &Arc<ObjectNativeCatalog>,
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

fn register(ctx: &SessionContext, table: &Arc<CayenneTableProvider>) {
    ctx.register_table(TABLE, Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("register the table");
}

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

async fn delete(ctx: &SessionContext, id: i64) {
    ctx.sql(&format!("DELETE FROM {TABLE} WHERE id = {id}"))
        .await
        .expect("plan the delete")
        .collect()
        .await
        .expect("delete");
}

async fn int64s(ctx: &SessionContext, query: &str) -> Vec<i64> {
    ctx.sql(query)
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("query")
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 values")
                .values()
                .to_vec()
        })
        .collect()
}

async fn ids(ctx: &SessionContext) -> Vec<i64> {
    int64s(ctx, IDS).await
}

/// Asserts that `served` holds each id from 1 to `last` once.
fn assert_each_once(served: &[i64], last: i64, when: &str) {
    let twice: Vec<i64> = served
        .windows(2)
        .filter(|pair| pair[0] == pair[1])
        .map(|pair| pair[0])
        .collect();
    let missing: Vec<i64> = (1..=last)
        .filter(|id| served.binary_search(id).is_err())
        .collect();
    assert!(
        served.iter().copied().eq(1..=last),
        "{when}: {} ids for {last}, served twice {twice:?}, missing {missing:?}",
        served.len()
    );
}

fn assert_hook_ran(table: &CayenneTableProvider) {
    assert!(
        table.test_pre_scan_capture_fence_hook.lock().is_none(),
        "the scan captured"
    );
}

/// A writer's table and a strict replica of it whose head reads the test can
/// hold. Rows 1 to 30 wait in three entries, which the replica has served.
struct Pair {
    writer: SessionContext,
    written: Arc<CayenneTableProvider>,
    successor: Successor,
    writer_requests: Arc<FaultStore>,
    replica: SessionContext,
    replica_catalog: Arc<ObjectNativeCatalog>,
    followed: Arc<CayenneTableProvider>,
    requests: Arc<FaultStore>,
}

/// Opens the table that writes after `written`.
struct Successor {
    store: Arc<dyn ObjectStore>,
    data_url: String,
    catalog: Arc<ObjectNativeCatalog>,
}

impl Successor {
    async fn open(&self) -> CayenneTableProvider {
        self.open_with(&self.catalog).await
    }

    /// Opens it on another instance, which takes the lease over.
    async fn open_elsewhere(&self) -> CayenneTableProvider {
        self.open_with(&open_catalog(&self.store, Access::Writer).await)
            .await
    }

    async fn open_with(&self, catalog: &Arc<ObjectNativeCatalog>) -> CayenneTableProvider {
        builder(&self.store, &self.data_url, catalog, &SessionContext::new())
            .open(TABLE)
            .await
            .expect("open the table that writes next")
    }
}

async fn writer_and_replica() -> Pair {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer_requests = Arc::new(FaultStore::new(Arc::clone(&bucket)));
    let writer_store: Arc<dyn ObjectStore> = Arc::clone(&writer_requests) as _;
    let writer_catalog = open_catalog(&writer_store, Access::Writer).await;
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        writer_catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let writer = SessionContext::new();
    let written = Arc::new(
        builder(&writer_store, &data_url, &writer_catalog, &writer)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the writer's table"),
    );
    register(&writer, &written);
    insert(&writer, 1, 10).await;

    let requests = Arc::new(FaultStore::new(Arc::clone(&bucket)));
    let followed_store: Arc<dyn ObjectStore> = Arc::clone(&requests) as _;
    let replica = SessionContext::new();
    let replica_catalog = open_catalog(&followed_store, Access::Replica).await;
    let followed = Arc::new(
        builder(&followed_store, &data_url, &replica_catalog, &replica)
            .open(TABLE)
            .await
            .expect("open the replica's table"),
    );
    followed.set_replica_view_lag(Duration::ZERO);
    register(&replica, &followed);
    for first in [11, 21] {
        insert(&writer, first, first + 9).await;
        assert_each_once(&ids(&replica).await, first + 9, "before");
    }
    Pair {
        writer,
        written,
        successor: Successor {
            store: writer_store,
            data_url,
            catalog: writer_catalog,
        },
        writer_requests,
        replica,
        replica_catalog,
        followed,
        requests,
    }
}

/// The writer flushes, and another follow of the log reaches the flush while the
/// replica captures the append before it: every row is served once.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_followed_while_a_replica_captures_an_append_serves_every_row_once() {
    let Pair {
        writer,
        written,
        replica,
        replica_catalog,
        followed,
        ..
    } = writer_and_replica().await;
    insert(&writer, 31, 40).await;
    let table_id = written.table_id().to_string();
    *followed.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            assert_eq!(written.checkpoint_inlined_data().await.expect("flush"), 40);
            replica_catalog
                .follow_commits(&table_id, 0)
                .await
                .expect("another follow reaches the flush");
        })
    }));
    assert_each_once(&ids(&replica).await, 40, "during the flush");
    assert_hook_ran(&followed);
    assert_each_once(&ids(&replica).await, 40, "after the flush");
}

/// A writer whose lease renewal was late serves queries as a replica does. When
/// it writes on while a scan captures, the scan reads its files as of that write.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_resumes_while_a_scan_captures_serves_every_row_once() {
    let Pair {
        writer, written, ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    assert!(written.table_writes.suspend(), "the gate was open");
    assert_each_once(&ids(&writer).await, 30, "while the renewal is late");
    let (resumed, table) = (writer.clone(), Arc::clone(&written));
    *written.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            table.table_writes.set(true);
            insert(&resumed, 31, 40).await;
            assert_eq!(table.checkpoint_inlined_data().await.expect("flush"), 40);
        })
    }));
    assert_each_once(&ids(&writer).await, 40, "as the writes resume");
    assert_hook_ran(&written);
    assert_each_once(&ids(&writer).await, 40, "afterwards");
}

/// A table opened before a change of writer never writes again. A scan of it
/// keeps to one state also while the instance, the writer again, waits for its
/// lease renewal, and then flushes from the table that replaced it.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_serves_every_row_once_as_its_successor_resumes_and_flushes() {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    written.table_writes.set(false);
    written.table_writes.set(true);
    let successor = successor.open().await;
    assert!(written.table_writes.suspend(), "the gate was open");
    *written.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            successor.table_writes.set(true);
            assert_eq!(
                successor.checkpoint_inlined_data().await.expect("flush"),
                30
            );
        })
    }));
    assert_each_once(&ids(&writer).await, 30, "during the flush");
    assert_hook_ran(&written);
}

/// A writer that waits for its lease renewal loads the current commit, and no
/// scan follows before it loses the lease. The first scan after that keeps to
/// one state while the instance, the writer again, flushes from another table.
async fn loses_its_lease_after_loading_the_commit(during_head_read: bool) {
    let Pair {
        writer,
        written,
        successor,
        writer_requests,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    assert!(written.table_writes.suspend(), "the gate was open");
    written
        .follow_committed_revision()
        .await
        .expect("load the current commit");
    let table = Arc::clone(&written);
    *written.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            table.table_writes.set(true);
            let successor = successor.open().await;
            assert_eq!(
                successor.checkpoint_inlined_data().await.expect("flush"),
                30
            );
        })
    }));
    let served = if during_head_read {
        let head = |path: &ObjectStorePath| path.filename() == Some("head");
        writer_requests.gate_polls(head);
        let query = tokio::spawn(async move { ids(&writer).await });
        writer_requests.wait_gated(1).await;
        written.table_writes.set(false);
        writer_requests.open_reads();
        query.await.expect("the query")
    } else {
        written.table_writes.set(false);
        ids(&writer).await
    };
    assert_each_once(&served, 30, "during the flush");
    assert_hook_ran(&written);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_lost_its_lease_before_a_scan_serves_every_row_once() {
    loses_its_lease_after_loading_the_commit(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_loses_its_lease_during_a_head_read_serves_every_row_once() {
    loses_its_lease_after_loading_the_commit(true).await;
}

/// Lets another instance take the lease over and flush, and another query find
/// that out, while each capture of `table` runs.
fn take_over_at_each_capture(
    table: &Arc<CayenneTableProvider>,
    successor: Arc<Successor>,
    captures: Arc<AtomicUsize>,
) {
    let next = Arc::clone(table);
    *table.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let earlier = captures.fetch_add(1, Ordering::AcqRel);
            let _ = next.table_writes.suspend();
            let writer = successor.open_elsewhere().await;
            let flushed = writer.checkpoint_inlined_data().await.expect("flush");
            assert_eq!(flushed == 0, earlier > 0, "the first takeover flushes");
            successor
                .catalog
                .follow_commits(next.table_id(), 0)
                .await
                .expect("another query's follow finds the takeover");
            take_over_at_each_capture(&next, successor, captures);
        })
    }));
}

/// Another instance takes a writer's lease over and flushes, which another
/// query finds out while a scan of `query` captures. The scan was planned
/// while the writer waited for its renewal, or `as_writer`, while it still
/// wrote. Returns its answer, and how often it captured, however many takeovers
/// followed.
async fn captured_as_a_takeover_is_found(query: &str, as_writer: bool) -> (Vec<i64>, usize) {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    assert!(written.table_writes.allows(), "the gate is open");
    if !as_writer {
        assert!(written.table_writes.suspend(), "the gate was open");
        written
            .follow_committed_revision()
            .await
            .expect("load the current commit");
    }
    let captures = Arc::new(AtomicUsize::new(0));
    take_over_at_each_capture(&written, Arc::new(successor), Arc::clone(&captures));
    let served = tokio::time::timeout(Duration::from_secs(30), int64s(&writer, query))
        .await
        .expect("the scan ends while takeovers go on");
    written.test_pre_scan_capture_fence_hook.lock().take();
    assert!(written.table_writes.ended(), "the instance lost its lease");
    (served, captures.load(Ordering::Acquire))
}

/// The scan of a writer that waits for its renewal serves every row once.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_that_captures_as_a_takeover_is_found_captures_once_more() {
    let (served, captures) = captured_as_a_takeover_is_found(IDS, false).await;
    assert_each_once(&served, 30, "as the takeover is found");
    assert_eq!(captures, 2);
}

/// So does the scan of a writer that loses its lease as the scan captures.
#[tokio::test(flavor = "multi_thread")]
async fn a_writers_scan_that_captures_as_it_loses_its_lease_captures_once_more() {
    let (served, captures) = captured_as_a_takeover_is_found(IDS, true).await;
    assert_each_once(&served, 30, "as the lease is lost");
    assert_eq!(captures, 2);
}

/// A count can be answered from the scan's statistics, without running it.
#[tokio::test(flavor = "multi_thread")]
async fn a_writers_count_that_captures_as_it_loses_its_lease_counts_every_row_once() {
    let (served, captures) =
        captured_as_a_takeover_is_found("SELECT COUNT(*) FROM logs", true).await;
    assert_eq!(served, vec![30]);
    assert_eq!(captures, 2);
}

/// A writer's scan waits while its lease is lost, another query's follow adopts
/// the state after the takeover, and the shared state moves on to a flush. The
/// scan leaves no rows of that state behind for a query that reads the adopted
/// one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writers_scan_after_its_lease_is_lost_leaves_the_adopted_state_whole() {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    let (start, may_start) = tokio::sync::oneshot::channel::<()>();
    let (started, waiting) = tokio::sync::oneshot::channel();
    let (table, ctx) = (Arc::clone(&written), writer.clone());
    *written.test_pre_scan_view_admission_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            assert!(table.table_writes.suspend(), "the gate was open");
            let next = successor.open_elsewhere().await;
            let follow = || async {
                successor
                    .catalog
                    .follow_commits(table.table_id(), 0)
                    .await
                    .expect("follow the log");
            };
            follow().await;
            let (arrived, has_arrived) = tokio::sync::oneshot::channel();
            *table.test_pre_scan_view_admission_hook.lock() = Some(Box::new(move || {
                Box::pin(async move {
                    arrived.send(()).expect("the first scan waits for it");
                    may_start.await.expect("the first scan lets it go on");
                })
            }));
            let query = tokio::spawn(async move { ids(&ctx).await });
            has_arrived.await.expect("the second query arrives");
            table
                .follow_committed_revision()
                .await
                .expect("adopt the state after the takeover");
            assert_eq!(next.checkpoint_inlined_data().await.expect("flush"), 30);
            follow().await;
            assert!(started.send(query).is_ok(), "the test waits for it");
        })
    }));
    let table = Arc::clone(&written);
    *written.test_post_scan_input_capture_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            start.send(()).expect("the second query waits");
            while table.write_lock.try_lock().is_ok() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    }));
    assert_each_once(&ids(&writer).await, 30, "the scan that waited");
    let query = waiting.await.expect("the second query started");
    let served = query.await.expect("the second query ends");
    assert_each_once(&served, 30, "the query behind it");
}

/// How far a former writer's checkpoint was when the takeover came.
#[derive(Clone, Copy, PartialEq)]
enum Checkpoint {
    Queued,
    Encoding,
    /// Part of another write, such as a delete.
    OfAWrite,
}

/// Every row is served once if a checkpoint of the former writer ends after the
/// query's table has adopted the state after a takeover, and the shared state
/// has moved on to a flush. It ends without an error, except as part of a write.
async fn serves_every_row_once_past(checkpoint: Checkpoint) {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    let running = if checkpoint == Checkpoint::Encoding {
        let mut hold = written.hold_inline_flush_encode().await;
        let table = Arc::clone(&written);
        let flush = tokio::spawn(async move {
            let guard = table.write_lock_arc().lock_owned().await;
            table
                .flush_inline_corpus(InlineFlushLocking::Owned(guard))
                .await
        });
        hold.wait_until_reached().await.expect("the flush encodes");
        Some((hold, flush))
    } else {
        None
    };
    let table = Arc::clone(&written);
    let (ended, end) = tokio::sync::oneshot::channel();
    *written.test_pre_scan_view_admission_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let follow = || async {
                successor
                    .catalog
                    .follow_commits(table.table_id(), 0)
                    .await
                    .expect("follow the log");
            };
            let next = successor.open_elsewhere().await;
            follow().await;
            table
                .follow_committed_revision()
                .await
                .expect("adopt the state after the takeover");
            assert_eq!(next.checkpoint_inlined_data().await.expect("flush"), 30);
            follow().await;
            let guard = table.write_lock_arc();
            let result = if let Some((hold, flush)) = running {
                drop(hold);
                flush.await.expect("the flush ends").map(|_| ())
            } else if checkpoint == Checkpoint::Queued {
                table
                    .checkpoint_inlined_data_if_memtable_pressure_exceeded(guard.lock_owned().await)
                    .await
                    .map(|_| ())
            } else {
                let _guard = guard.lock().await;
                table.checkpoint_inlined_data().await.map(|_| ())
            };
            let _ = ended.send(result.is_ok());
        })
    }));
    assert!(written.table_writes.suspend(), "the gate was open");
    assert_each_once(&ids(&writer).await, 30, "after the checkpoint");
    let ended_well = end.await.expect("the takeover ran");
    assert_eq!(ended_well, checkpoint != Checkpoint::OfAWrite);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_former_writers_queued_checkpoint_leaves_the_adopted_state_whole() {
    serves_every_row_once_past(Checkpoint::Queued).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_former_writers_running_flush_leaves_the_adopted_state_whole() {
    serves_every_row_once_past(Checkpoint::Encoding).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_former_writers_write_leaves_the_adopted_state_whole() {
    serves_every_row_once_past(Checkpoint::OfAWrite).await;
}

/// A delete the former writer committed is published only while its table takes
/// over the next writer's delete. The table then serves neither deleted row.
#[tokio::test(flavor = "multi_thread")]
async fn a_former_writers_late_publish_leaves_no_deleted_row() {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    let ((), after_commit) = crate::catalog::with_same_record_commits(delete(&writer, 1)).await;
    after_commit
        .commit_pending_for(successor.catalog.as_ref(), written.table_id())
        .await
        .expect("commit the delete");

    let next = Arc::new(successor.open_elsewhere().await);
    let next_writer = SessionContext::new();
    register(&next_writer, &next);
    insert(&next_writer, 31, 40).await;
    assert!(written.table_writes.suspend(), "the gate was open");
    assert_eq!(ids(&writer).await.last(), Some(&40), "a view to go on from");
    assert!(written.table_writes.ended(), "the instance lost its lease");

    delete(&next_writer, 11).await;
    *written.test_followed_inline_entries_hook.lock() =
        Some(Box::new(move || Box::pin(after_commit.run())));
    let expected: Vec<i64> = (2..=40).filter(|id| *id != 11).collect();
    assert_eq!(ids(&writer).await, expected, "as the delete is published");
    assert!(
        written.test_followed_inline_entries_hook.lock().is_none(),
        "the delete was published meanwhile"
    );
    assert_eq!(ids(&writer).await, expected, "the next query");
}

/// The table as a change batch keeps it for the queries that must not read
/// part of the batch is not one captured as the lease was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_captured_before_a_batch_as_it_loses_its_lease_is_not_kept() {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    assert_each_once(&ids(&writer).await, 30, "a view to go on from");
    insert(&writer, 31, 40).await;
    let captures = Arc::new(AtomicUsize::new(0));
    take_over_at_each_capture(&written, Arc::new(successor), Arc::clone(&captures));
    assert!(written.capture_before_batch().await.is_none());
    let captures = captures.load(Ordering::Acquire);
    assert_ne!(captures, 0, "the table was captured");
    written.test_pre_scan_capture_fence_hook.lock().take();
    assert!(written.table_writes.ended(), "the instance lost its lease");
}

/// Two queries are cancelled while a head read is slow, and the third query's
/// follow overtakes the second one's: that one reaches a flush while the third
/// query captures the state before it. Every row is served once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_querys_late_follow_leaves_the_next_query_one_state() {
    let Pair {
        writer,
        written,
        replica,
        followed,
        requests,
        ..
    } = writer_and_replica().await;
    let pause = Duration::from_millis(20);
    let polls = |requests: &FaultStore| {
        requests
            .log()
            .iter()
            .filter(|request| {
                request.op == Op::GetConditional && request.path.filename() == Some("head")
            })
            .count()
    };
    let (mut last, mut overtaken) = (30, 0);
    for round in 0..10 {
        // Head reads wait here, and each token lets one of them go on.
        let tokens = Arc::new(AtomicUsize::new(0));
        let held = {
            let tokens = Arc::clone(&tokens);
            move |path: &ObjectStorePath| {
                path.filename() == Some("head")
                    && tokens
                        .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                            left.checked_sub(1)
                        })
                        .is_err()
            }
        };
        requests.gate_polls(held.clone());
        let release_one = {
            let requests = Arc::clone(&requests);
            move || {
                tokens.fetch_add(1, Ordering::AcqRel);
                requests.gate_reads(held.clone());
            }
        };
        let query = || {
            let replica = replica.clone();
            tokio::spawn(async move { ids(&replica).await })
        };
        for _ in 0..2 {
            let cancelled = query();
            requests.wait_gated(1).await;
            tokio::time::sleep(pause).await;
            cancelled.abort();
            let _ = cancelled.await;
        }
        insert(&writer, last + 1, last + 10).await;
        last += 10;
        let (reached, late_follow_reached) = tokio::sync::oneshot::channel();
        {
            let (written, requests, release_one) = (
                Arc::clone(&written),
                Arc::clone(&requests),
                release_one.clone(),
            );
            *followed.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
                Box::pin(async move {
                    written.checkpoint_inlined_data().await.expect("flush");
                    let before = polls(&requests);
                    release_one();
                    for _ in 0..50 {
                        if polls(&requests) > before {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    tokio::time::sleep(pause).await;
                    let _ = reached.send(polls(&requests) > before);
                })
            }));
        }
        let served = query();
        tokio::time::sleep(pause).await;
        // The first follow, then whichever of the two waiting ones is next.
        for _ in 0..2 {
            let before = polls(&requests);
            release_one();
            while polls(&requests) == before {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tokio::time::sleep(pause).await;
        }
        // The third query waits for its own head read unless it overtook the
        // second one.
        if tokio::time::timeout(Duration::from_millis(500), late_follow_reached).await
            == Ok(Ok(true))
        {
            overtaken += 1;
        }
        followed.test_pre_scan_capture_fence_hook.lock().take();
        requests.open_reads();
        let served = served.await.expect("the third query");
        assert_each_once(&served, last, &format!("round {round}"));
        assert_each_once(&ids(&replica).await, last, &format!("after round {round}"));
    }
    assert!(
        overtaken > 0,
        "the third query's follow never overtook the second's"
    );
}

/// The instance writes the dataset again through a new table. A query of the
/// table it replaced reads the log between a write's buffering and its commit;
/// the next one serves the write.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_serves_a_write_that_commits_after_a_scan_found_it_buffered() {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    written.table_writes.set(false);
    written.table_writes.set(true);
    let next = SessionContext::new();
    let current = Arc::new(successor.open().await);
    register(&next, &current);
    // Reserves the sequence numbers the buffered write takes one of.
    insert(&next, 31, 40).await;
    assert_each_once(&ids(&writer).await, 40, "before the write");

    let ((), commit) = crate::catalog::with_same_record_commits(insert(&next, 41, 50)).await;
    assert_each_once(&ids(&writer).await, 40, "before the write commits");
    commit
        .commit_pending_for(successor.catalog.as_ref(), current.table_id())
        .await
        .expect("commit");
    commit.publish().await;
    commit.run().await;
    assert_each_once(&ids(&next).await, 50, "of the table that writes");
    assert_each_once(&ids(&writer).await, 50, "after the write commits");
}

/// Queries wait this long for a gated index run.
const LOAD_LIMIT: Duration = Duration::from_secs(30);

/// A strict table with a secondary index, which has saved a run for rows 1 to 10.
struct IndexedTable {
    bucket: Arc<dyn ObjectStore>,
    requests: Arc<FaultStore>,
    data_url: String,
    catalog: Arc<ObjectNativeCatalog>,
    queries: SessionContext,
    table: Arc<CayenneTableProvider>,
    saved: crate::metadata::IndexRunRecord,
}

impl IndexedTable {
    async fn create() -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let requests = Arc::new(FaultStore::new(Arc::clone(&bucket)));
        let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as _;
        let catalog = open_catalog(&store, Access::Writer).await;
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(TABLE)
        );
        let queries = SessionContext::new();
        let table = Arc::new(
            Self::builder(&requests, &data_url, &catalog, &queries)
                .create(CreateTableOptions {
                    table_name: TABLE.to_string(),
                    schema: Arc::new(Schema::new(vec![
                        Field::new("id", DataType::Int64, false),
                        Field::new("version", DataType::Int64, false),
                    ])),
                    primary_key: vec!["id".to_string()],
                    on_conflict: Some(OnConflict::Upsert(
                        datafusion_table_providers::util::column_reference::ColumnReference::new(
                            vec!["id".to_string()],
                        ),
                    )),
                    base_path: data_url.clone(),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        compaction_background_interval_ms: 0,
                        ..VortexConfig::default()
                    },
                })
                .await
                .expect("create the table"),
        );
        table.set_replica_view_lag(Duration::ZERO);
        register(&queries, &table);
        insert_versions(&queries, 1, 10).await;
        table.checkpoint_inlined_data().await.expect("flush");
        let saved = tokio::time::timeout(LOAD_LIMIT, async {
            loop {
                let runs = catalog.list_index_runs(table.table_id()).await;
                if let Some(run) = runs.expect("runs").into_iter().next() {
                    break run;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the table saves an index run");
        Self {
            bucket,
            requests,
            data_url,
            catalog,
            queries,
            table,
            saved,
        }
    }

    fn builder(
        requests: &Arc<FaultStore>,
        data_url: &str,
        catalog: &Arc<ObjectNativeCatalog>,
        ctx: &SessionContext,
    ) -> CayenneTableProviderBuilder {
        let store: Arc<dyn ObjectStore> = Arc::clone(requests) as _;
        builder(&store, data_url, catalog, ctx)
            .with_secondary_indexes(vec![vec!["version".to_string()]])
    }

    async fn open_successor(&self, ctx: &SessionContext) -> Arc<CayenneTableProvider> {
        let successor = Self::builder(&self.requests, &self.data_url, &self.catalog, ctx)
            .open(TABLE)
            .await
            .expect("open the table");
        Arc::new(successor)
    }

    /// Save another run, whose reads wait until [`FaultStore::open_reads`].
    async fn save_gated_run(&self) {
        let run_name = format!("{}-copy", self.saved.run_name);
        let saved_at = self
            .bucket
            .list(None)
            .map_ok(|object| object.location)
            .try_filter(|path| std::future::ready(path.as_ref().ends_with(&self.saved.run_name)))
            .try_next()
            .await
            .expect("list the bucket")
            .expect("the saved run's file");
        let copy =
            ObjectStorePath::from(saved_at.as_ref().replace(&self.saved.run_name, &run_name));
        self.bucket
            .copy(&saved_at, &copy)
            .await
            .expect("copy the run");
        self.requests.gate_reads(move |path| *path == copy);
        self.catalog
            .register_index_run(&crate::metadata::IndexRunRecord {
                run_name,
                ..self.saved.clone()
            })
            .await
            .expect("save another run");
    }
}

async fn insert_versions(ctx: &SessionContext, first: i64, last: i64) {
    ctx.sql(&format!(
        "INSERT INTO {TABLE} SELECT value AS id, value AS version \
         FROM generate_series({first}, {last})"
    ))
    .await
    .expect("plan the insert")
    .collect()
    .await
    .expect("insert");
}

/// As above, and the query that found the write buffered started loading a saved
/// index run, which ends after the commit.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_whose_index_loads_across_a_commit_serves_the_committed_write() {
    let indexed = IndexedTable::create().await;
    let earlier = &indexed.table;
    earlier.table_writes.set(false);
    earlier.table_writes.set(true);
    let writes = SessionContext::new();
    let current = indexed.open_successor(&writes).await;
    register(&writes, &current);
    // Reserves the sequence numbers the buffered write takes one of.
    insert_versions(&writes, 11, 20).await;
    assert_each_once(&ids(&indexed.queries).await, 20, "before the write");

    indexed.save_gated_run().await;
    let ((), commit) =
        crate::catalog::with_same_record_commits(insert_versions(&writes, 21, 30)).await;
    let session = indexed.queries.clone();
    let query = tokio::spawn(async move { ids(&session).await });
    tokio::time::timeout(LOAD_LIMIT, indexed.requests.wait_gated(1))
        .await
        .expect("the query starts loading the run");
    query.abort();
    assert!(
        query.await.is_err_and(|error| error.is_cancelled()),
        "the query waits for the load"
    );
    commit
        .commit_pending_for(indexed.catalog.as_ref(), earlier.table_id())
        .await
        .expect("commit");
    commit.publish().await;
    commit.run().await;
    let mut load = earlier
        .replica_index_load
        .lock()
        .as_ref()
        .expect("the load is pending")
        .completion
        .clone();
    indexed.requests.open_reads();
    tokio::time::timeout(LOAD_LIMIT, load.wait_for(|done| *done))
        .await
        .expect("the load ends in time")
        .expect("the load ran");
    assert_each_once(&ids(&indexed.queries).await, 30, "after the write commits");
}

/// A table follows a saved index run as a writer, which loads no run. A follow
/// during a late lease renewal then finds no state to compare, and the renewal
/// lands and the table writes before the run could load. The write stays served.
/// A query could reuse the view the write captured, and not finish the load.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_after_a_late_renewal_outlives_a_follow_that_found_an_index_run() {
    let indexed = IndexedTable::create().await;
    let table = &indexed.table;
    indexed.save_gated_run().await;
    table.follow_committed_revision().await.expect("follow");
    assert!(table.table_writes.suspend(), "the gate was open");
    let follower = Arc::clone(table);
    let follow = tokio::spawn(async move { follower.follow_committed_revision().await });
    tokio::time::timeout(LOAD_LIMIT, async {
        while !follow.is_finished() && table.replica_index_load.lock().is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the follow ends or loads the run");
    table.table_writes.set(true);
    insert_versions(&indexed.queries, 11, 20).await;
    indexed.requests.open_reads();
    tokio::time::timeout(LOAD_LIMIT, follow)
        .await
        .expect("the follow ends in time")
        .expect("join")
        .expect("follow");
    assert_each_once(&ids(&indexed.queries).await, 20, "after the write");
}

/// Two tables of one instance write a dataset. The first query of one during a
/// late lease renewal loads the state while the other's write is only buffered,
/// and the write commits before the next one.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_renewal_serves_another_tables_write_that_commits_after_it_was_buffered() {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    let other = Arc::new(successor.open().await);
    let session = SessionContext::new();
    register(&session, &other);
    // Reserves the sequence numbers the buffered write takes one of.
    insert(&session, 31, 40).await;
    let ((), commit) = crate::catalog::with_same_record_commits(insert(&session, 41, 50)).await;
    assert!(written.table_writes.suspend(), "the gate was open");
    assert_each_once(&ids(&writer).await, 40, "before the write commits");
    written.table_writes.set(true);
    commit
        .commit_pending_for(successor.catalog.as_ref(), other.table_id())
        .await
        .expect("commit");
    commit.publish().await;
    commit.run().await;
    assert!(written.table_writes.suspend(), "the gate was open");
    assert_each_once(&ids(&writer).await, 50, "after the write commits");
}

/// As above, but the table loaded the state, and answered a query from it, while
/// it could still write, so that follow gave it no state to compare.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_renewal_serves_a_write_buffered_when_the_table_followed_as_a_writer() {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    let other = Arc::new(successor.open().await);
    let session = SessionContext::new();
    register(&session, &other);
    // Reserves the sequence numbers the buffered write takes one of.
    insert(&session, 31, 40).await;
    let ((), commit) = crate::catalog::with_same_record_commits(insert(&session, 41, 50)).await;
    written.follow_committed_revision().await.expect("follow");
    assert_each_once(&ids(&writer).await, 40, "before the write commits");
    commit
        .commit_pending_for(successor.catalog.as_ref(), other.table_id())
        .await
        .expect("commit");
    commit.publish().await;
    commit.run().await;
    assert!(written.table_writes.suspend(), "the gate was open");
    assert_each_once(&ids(&writer).await, 50, "after the write commits");
}

/// A query of a late lease renewal finds the table's own delete buffered, and the
/// next one arrives after the delete commits and before it publishes. The rows the
/// delete left stay served, during the late renewal and after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_renewal_that_found_its_own_delete_buffered_serves_the_rows_it_left() {
    let Pair {
        writer,
        written,
        successor,
        ..
    } = writer_and_replica().await;
    written.set_replica_view_lag(Duration::ZERO);
    let delete = async {
        writer
            .sql(&format!("DELETE FROM {TABLE} WHERE id > 15"))
            .await
            .expect("plan the delete")
            .collect()
            .await
            .expect("delete");
    };
    let ((), commit) = crate::catalog::with_same_record_commits(delete).await;
    assert!(written.has_held_publishes(), "the delete waits to publish");
    assert!(written.table_writes.suspend(), "the gate was open");
    assert_each_once(&ids(&writer).await, 30, "before the delete commits");
    commit
        .commit_pending_for(successor.catalog.as_ref(), written.table_id())
        .await
        .expect("commit");
    // Not acknowledged yet, so it need not be served.
    assert_each_once(&ids(&writer).await, 30, "before the delete publishes");
    commit.publish().await;
    commit.run().await;
    assert_each_once(&ids(&writer).await, 15, "after the delete publishes");
    written.table_writes.set(true);
    assert_each_once(&ids(&writer).await, 15, "after the renewal lands");
}

/// As [`a_write_after_a_late_renewal_outlives_a_follow_that_found_an_index_run`],
/// for a table whose first head read comes while its lease is late, so that the
/// revision it finds is new to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_after_a_late_renewal_outlives_a_first_follow() {
    let indexed = IndexedTable::create().await;
    let table = &indexed.table;
    indexed.save_gated_run().await;
    assert!(table.table_writes.suspend(), "the gate was open");
    let follower = Arc::clone(table);
    let follow = tokio::spawn(async move { follower.follow_committed_revision().await });
    tokio::time::timeout(LOAD_LIMIT, async {
        while !follow.is_finished() && table.replica_index_load.lock().is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the follow ends or loads the run");
    table.table_writes.set(true);
    insert_versions(&indexed.queries, 11, 20).await;
    indexed.requests.open_reads();
    tokio::time::timeout(LOAD_LIMIT, follow)
        .await
        .expect("the follow ends in time")
        .expect("join")
        .expect("follow");
    assert_each_once(&ids(&indexed.queries).await, 20, "after the write");
}
