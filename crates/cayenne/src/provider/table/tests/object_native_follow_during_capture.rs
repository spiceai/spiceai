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

#[derive(Clone, Copy, Debug)]
enum Publication {
    Merge,
    Bake,
    Upsert,
}

/// A successor merges a committed run with another run before the first
/// writer publishes the committed run in memory.
async fn former_writer_publication(pass: Publication, adopt_first: bool) {
    const QUERY: &str = r#"SELECT "OrderId" FROM logs ORDER BY "OrderId""#;
    const EXPECTED: [i64; 6] = [1, 2, 3, 4, 5, 6];
    let ctx = SessionContext::new();
    let (table, catalog, store) = create_object_native_test_table(
        TABLE,
        &ctx,
        VortexConfig {
            inline_max_rows: 0,
            deletion_mode: crate::metadata::DeletionMode::Key,
            compaction_trigger_protected_snapshots: 2,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
        ["OrderId", "Value"],
        Some("OrderId"),
        vec![],
    )
    .await;
    let table = Arc::new(table);
    table.set_replica_view_lag(Duration::ZERO);
    register(&ctx, &table);
    if !matches!(pass, Publication::Upsert) {
        let quiet = table.compaction_lock.write().await;
        for first in [1, 3] {
            insert_batch(
                &table,
                id_value_batch_for_range(table.table_schema(), first, 2),
            )
            .await;
        }
        release_compaction_quiet(&table, quiet).await;
        assert_eq!(table.protected_snapshot_ids().len(), 2);
        assert_eq!(int64s(&ctx, QUERY).await, EXPECTED[..4]);
    }

    let former = Arc::clone(&table);
    *table.test_pre_publish_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            assert!(former.table_writes.suspend(), "late lease renewal");
            let next_ctx = SessionContext::new();
            let next_catalog = open_catalog(&store.store, Access::Writer).await;
            let next = Arc::new(
                builder(&store.store, store.url.as_str(), &next_catalog, &next_ctx)
                    .open(TABLE)
                    .await
                    .expect("the next writer takes over"),
            );
            register(&next_ctx, &next);
            assert_eq!(next.protected_snapshot_ids().len(), 1);
            let quiet = next.compaction_lock.write().await;
            insert_batch(&next, id_value_batch_for_range(next.table_schema(), 5, 2)).await;
            release_compaction_quiet(&next, quiet).await;
            assert_eq!(next.protected_snapshot_ids().len(), 2);
            assert!(
                next.compact_protected_snapshots_subset(usize::MAX)
                    .await
                    .expect("successor merge")
            );
            assert_eq!(next.protected_snapshot_ids().len(), 1);
            assert_eq!(
                next.get_current_snapshot_id(),
                former.get_current_snapshot_id()
            );
            assert_eq!(int64s(&next_ctx, QUERY).await, EXPECTED, "successor");
            catalog
                .follow_commits(former.table_id(), 0)
                .await
                .expect("follow the new writer");
            assert!(
                former.table_writes.ended(),
                "the former writer lost the lease"
            );
            if adopt_first {
                former
                    .follow_committed_revision()
                    .await
                    .expect("adopt before publication");
                assert_eq!(
                    former.protected_snapshot_ids(),
                    next.protected_snapshot_ids()
                );
            }
        })
    }));
    match pass {
        Publication::Merge => assert!(
            table
                .compact_protected_snapshots_subset(usize::MAX)
                .await
                .expect("merge")
        ),
        Publication::Bake => assert!(
            table
                .bake_seq_prefix_protected_snapshots()
                .await
                .expect("bake")
        ),
        Publication::Upsert => {
            let batch = id_value_batch_for_range(table.table_schema(), 1, 4);
            let staged = table
                .write_cdc_append_stream(single_batch_stream(batch), &ctx.task_ctx())
                .await
                .expect("stage an upsert");
            assert!(staged.has_pending_finalize());
            assert_eq!(staged.finish().await.expect("publish the upsert"), 4);
        }
    }
    assert!(table.test_pre_publish_hook.lock().is_none());
    if !adopt_first {
        table
            .follow_committed_revision()
            .await
            .expect("adopt after publication");
    }
    assert_eq!(
        int64s(&ctx, QUERY).await,
        EXPECTED,
        "former writer after {pass:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn former_writer_merge_before_adoption() {
    former_writer_publication(Publication::Merge, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn former_writer_bake_before_adoption() {
    former_writer_publication(Publication::Bake, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn former_writer_merge_after_adoption() {
    former_writer_publication(Publication::Merge, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn former_writer_bake_after_adoption() {
    former_writer_publication(Publication::Bake, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn former_writer_upsert_before_adoption() {
    former_writer_publication(Publication::Upsert, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn former_writer_upsert_after_adoption() {
    former_writer_publication(Publication::Upsert, true).await;
}
