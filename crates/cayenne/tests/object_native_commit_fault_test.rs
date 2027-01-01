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

//! The object-native catalog's commit under injected store faults: an uncertain
//! head CAS is resolved and lands exactly once, and a fenced writer stops.

use std::sync::Arc;

use cayenne::metastore::object_native::ObjectNativeCatalog;
use object_store::{ObjectStore, memory::InMemory, path::Path};
use object_store_occ::headlog::Reader;
use object_store_sim::{
    Op,
    fault::{Fault, FaultStore},
};

/// The catalog's log, beside the `v1/datasets/` folder its datasets are in,
/// where a data path names a dataset folder's data (`v1/datasets/<folder>/data`).
const CATALOG: &str = "v1/catalog";

fn is_head(path: &Path) -> bool {
    path.as_ref() == format!("{CATALOG}/head")
}

/// Head CAS requests that reached storage and succeeded.
fn landed_head_writes(store: &FaultStore) -> usize {
    store
        .log()
        .iter()
        .filter(|applied| applied.op == Op::Cas && is_head(&applied.path) && applied.result.is_ok())
        .count()
}

async fn head_commit(store: &Arc<dyn ObjectStore>) -> u64 {
    let (reader, _) = Reader::open(Arc::clone(store), Path::from(CATALOG))
        .await
        .expect("open the head log");
    reader.state().head.commit
}

/// The writer generation the head records: it rises each time a writer takes
/// the log over, including a writer that reopens it.
async fn head_lease(store: &Arc<dyn ObjectStore>) -> u64 {
    let (reader, _) = Reader::open(Arc::clone(store), Path::from(CATALOG))
        .await
        .expect("open the head log");
    reader.state().head.lease
}

async fn setup() -> (Arc<FaultStore>, Arc<dyn ObjectStore>, ObjectNativeCatalog) {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = ObjectNativeCatalog::create(Arc::clone(&store), Path::from(CATALOG))
        .await
        .expect("create the catalog");
    catalog
        .set_sidecar_value("position", Some(b"1".to_vec()))
        .await
        .expect("first commit");
    (faults, store, catalog)
}

/// The CAS lands but its response is lost, and the read that would resolve it
/// fails too: the head log returns an error, not an outcome. The catalog must
/// resolve the same attempt from the head, find it accepted, and not send it
/// again.
#[tokio::test]
async fn a_lost_response_resolves_to_one_accepted_commit() {
    let (faults, store, catalog) = setup().await;
    let before = head_commit(&store).await;
    let writes = landed_head_writes(&faults);

    faults.arm(Op::Cas, is_head, Fault::DropResponse);
    faults.arm(Op::Get, is_head, Fault::Fail);
    catalog
        .set_sidecar_value("position", Some(b"2".to_vec()))
        .await
        .expect("the uncertain commit resolves as accepted");

    assert_eq!(landed_head_writes(&faults) - writes, 1);
    assert_eq!(head_commit(&store).await, before + 1);
    assert_eq!(
        catalog.sidecar_value("position").await.expect("read"),
        Some(b"2".to_vec())
    );
    drop(catalog);
    let reopened = ObjectNativeCatalog::open(Arc::clone(&store), Path::from(CATALOG))
        .await
        .expect("reopen");
    assert_eq!(
        reopened.sidecar_value("position").await.expect("read"),
        Some(b"2".to_vec())
    );
}

/// The CAS fails before reaching storage, and the read that would resolve it
/// fails: the catalog must find the base unchanged and send the same bytes
/// under the same condition, once.
#[tokio::test]
async fn a_failed_send_is_retried_with_the_same_attempt() {
    let (faults, store, catalog) = setup().await;
    let before = head_commit(&store).await;
    let writes = landed_head_writes(&faults);

    faults.arm(Op::Cas, is_head, Fault::Fail);
    faults.arm(Op::Get, is_head, Fault::Fail);
    catalog
        .set_sidecar_value("position", Some(b"2".to_vec()))
        .await
        .expect("the failed commit is retried and accepted");

    assert_eq!(landed_head_writes(&faults) - writes, 1);
    let blocked: Vec<_> = faults
        .blocked()
        .into_iter()
        .filter(|(path, _, _)| is_head(path))
        .collect();
    assert_eq!(blocked.len(), 1);
    let sent = faults
        .log()
        .into_iter()
        .rfind(|applied| applied.op == Op::Cas && is_head(&applied.path))
        .and_then(|applied| applied.payload)
        .expect("the retried CAS");
    assert_eq!(
        sent.as_ref().concat(),
        blocked[0].1.as_ref().concat(),
        "the retry sends the bytes of the failed attempt"
    );
    assert_eq!(head_commit(&store).await, before + 1);
}

/// A commit outlasts an outage in which the store answers no head write,
/// whether or not it answers head reads, for as long as the store's client
/// waits: the log neither stops nor reopens, reads answer the state before the
/// commit meanwhile, and the commit lands once when the store answers again.
#[tokio::test(start_paused = true)]
async fn a_commit_waits_out_a_store_that_does_not_answer() {
    for reads_answered in [false, true] {
        let (faults, store, catalog) = setup().await;
        let catalog = Arc::new(catalog);
        let before = head_commit(&store).await;
        let lease = head_lease(&store).await;

        faults.arm(Op::Cas, is_head, Fault::Stall);
        if !reads_answered {
            faults.gate_reads(is_head);
        }
        let commit = tokio::spawn({
            let catalog = Arc::clone(&catalog);
            async move {
                catalog
                    .set_sidecar_value("position", Some(b"2".to_vec()))
                    .await
            }
        });
        let stalled = faults.wait_held(None).await;
        tokio::time::sleep(std::time::Duration::from_mins(30)).await;
        assert!(
            !commit.is_finished(),
            "reads answered {reads_answered}: the commit gave up: {:?}",
            commit.await
        );
        assert_eq!(
            catalog
                .sidecar_value("position")
                .await
                .expect("a read during the outage"),
            Some(b"1".to_vec())
        );

        faults
            .deliver(stalled)
            .await
            .expect("the first write lands late");
        faults.open_reads();
        faults.respond(stalled).expect("answer the first write");
        tokio::time::timeout(std::time::Duration::from_mins(5), commit)
            .await
            .expect("the commit ends once the store answers")
            .expect("the commit task")
            .expect("the commit is confirmed once the store answers");
        assert_eq!(head_commit(&store).await, before + 1);
        catalog
            .set_sidecar_value("position", Some(b"3".to_vec()))
            .await
            .expect("the log accepts the next change");
        assert_eq!(
            head_lease(&store).await,
            lease,
            "the log was not taken over again"
        );
    }
}

/// A read during a commit whose head write is held answers the state before
/// the commit without waiting for it. When the write lands but its outcome
/// cannot be confirmed, a read neither answers the unconfirmed change nor the
/// state from before it, and does not fail: it waits for the log to read its
/// state back, then answers the change that landed. A log whose unconfirmed
/// commit landed resumes from one read of the head, without taking itself over
/// again.
#[tokio::test]
async fn reads_never_see_a_commit_before_it_returns() {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = Arc::new(
        ObjectNativeCatalog::create_with_config(
            Arc::clone(&store),
            Path::from(CATALOG),
            cayenne::metastore::object_native::NativeCatalogConfig {
                publish_attempts: 2,
                retry_delay: std::time::Duration::from_millis(10),
                ..cayenne::metastore::object_native::NativeCatalogConfig::default()
            },
        )
        .await
        .expect("create the catalog"),
    );
    catalog
        .set_sidecar_value("position", Some(b"1".to_vec()))
        .await
        .expect("first commit");
    let lease = head_lease(&store).await;

    faults.arm(Op::Cas, is_head, Fault::Stall);
    let commit = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        async move {
            catalog
                .set_sidecar_value("position", Some(b"2".to_vec()))
                .await
        }
    });
    let held = faults.wait_held(None).await;
    let during = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        catalog.sidecar_value("position"),
    )
    .await
    .expect("a read does not wait for the held head write")
    .expect("read during the commit");
    assert_eq!(during, Some(b"1".to_vec()));

    // The write lands, its response is lost, and every head read fails: the
    // commit's outcome stays unknown and the log stops.
    faults.fail_while(Op::Get, is_head);
    faults
        .deliver(held)
        .await
        .expect("the held head write lands");
    faults.drop_response(held).expect("lose its response");
    let outcome = commit.await.expect("the commit task");
    assert!(
        outcome
            .as_ref()
            .is_err_and(|error| error.to_string().contains(
                "The outcome of this change to the Cayenne object-native metastore is unknown"
            )),
        "the commit's outcome is unknown: {outcome:?}"
    );
    let waiting = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        async move { catalog.sidecar_value("position").await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        !waiting.is_finished(),
        "a read while the outcome is unknown waits for the log to read its state back: {:?}",
        waiting.await
    );

    faults.clear_rules();
    let read = tokio::time::timeout(std::time::Duration::from_secs(30), waiting)
        .await
        .expect("the waiting read returns once the log reads its state back")
        .expect("the read task")
        .expect("the waiting read");
    assert_eq!(
        read,
        Some(b"2".to_vec()),
        "the waiting read answers the change that landed"
    );
    assert_eq!(
        head_lease(&store).await,
        lease,
        "a log whose unconfirmed commit landed resumes without taking itself over again"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let reopened = loop {
        if let Ok(value) = catalog.sidecar_value("position").await
            && value == Some(b"2".to_vec())
        {
            break value;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the log was not reopened with the landed change; last read: {:?}",
            catalog.sidecar_value("position").await
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(reopened, Some(b"2".to_vec()));
}

/// A catalog whose commit landed with its response lost, over a store whose
/// head reads fail, beside the inner store it writes, which another instance
/// reaches directly.
async fn landed_unconfirmed() -> (Arc<FaultStore>, Arc<InMemory>, Arc<ObjectNativeCatalog>) {
    let inner = Arc::new(InMemory::new());
    let faults = Arc::new(FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = Arc::new(
        ObjectNativeCatalog::create_with_config(
            store,
            Path::from(CATALOG),
            cayenne::metastore::object_native::NativeCatalogConfig {
                publish_attempts: 2,
                retry_delay: std::time::Duration::from_millis(10),
                read_back_wait: std::time::Duration::from_millis(300),
                ..cayenne::metastore::object_native::NativeCatalogConfig::default()
            },
        )
        .await
        .expect("create the catalog"),
    );
    catalog
        .set_sidecar_value("position", Some(b"1".to_vec()))
        .await
        .expect("first commit");
    faults.arm(Op::Cas, is_head, Fault::DropResponse);
    faults.fail_while(Op::Get, is_head);
    let unknown = catalog
        .set_sidecar_value("position", Some(b"2".to_vec()))
        .await
        .expect_err("a commit whose response was lost is not acknowledged");
    assert!(
        !matches!(&unknown, cayenne::CatalogError::StateRecoveryPending { .. }),
        "an ambiguous write must not authorize replaying the write: {unknown}"
    );
    assert!(
        unknown.to_string().contains(
            "The outcome of this change to the Cayenne object-native metastore is unknown"
        ),
        "the commit's outcome is unknown: {unknown}"
    );
    (faults, inner, catalog)
}

/// A commit lands with its response lost, then another instance takes the log
/// over and commits. The first instance's recovery finds its commit landed,
/// and must not resume as the writer of a state that lacks the successor's
/// commit: it reads what the successor committed.
#[tokio::test]
async fn a_landed_unconfirmed_commit_recovers_the_commits_of_a_writer_that_took_over() {
    let (faults, inner, catalog) = landed_unconfirmed().await;
    let successor = ObjectNativeCatalog::open(
        Arc::clone(&inner) as Arc<dyn ObjectStore>,
        Path::from(CATALOG),
    )
    .await
    .expect("another instance takes the log over");
    successor
        .set_sidecar_value("other", Some(b"successor".to_vec()))
        .await
        .expect("the successor commits");

    faults.clear_rules();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let read = catalog.sidecar_value("other").await;
        if matches!(&read, Ok(Some(value)) if value == b"successor") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the recovered catalog does not read the successor's commit: {read:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        catalog.sidecar_value("position").await.expect("read"),
        Some(b"2".to_vec()),
        "and it reads its own commit that landed"
    );
    // The recovery did not take the log back: the successor still writes it.
    successor
        .set_sidecar_value("after", Some(b"successor".to_vec()))
        .await
        .expect("the successor still writes the log");
}

/// As above, with the first reopen after the recovery found its commit
/// landed failing on a storage error: the retry must still take the log over
/// only at a generation this instance held, never the successor's it read.
#[tokio::test]
async fn a_landed_unconfirmed_commit_whose_reopen_fails_once_leaves_the_successor_writing() {
    let (faults, inner, catalog) = landed_unconfirmed().await;
    let successor = ObjectNativeCatalog::open(
        Arc::clone(&inner) as Arc<dyn ObjectStore>,
        Path::from(CATALOG),
    )
    .await
    .expect("another instance takes the log over");
    successor
        .set_sidecar_value("other", Some(b"successor".to_vec()))
        .await
        .expect("the successor commits");

    faults.clear_rules();
    // The recovery's head read answers, and finds the successor's head; the
    // reopen's read of the head fails once.
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failed_flag = Arc::clone(&failed);
    let head_reads = std::sync::atomic::AtomicUsize::new(0);
    faults.arm(
        Op::Get,
        move |path: &Path| {
            let hit =
                is_head(path) && head_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1;
            if hit {
                failed_flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            hit
        },
        Fault::Fail,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let read = catalog.sidecar_value("other").await;
        if matches!(&read, Ok(Some(value)) if value == b"successor") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the recovered catalog does not read the successor's commit: {read:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        failed.load(std::sync::atomic::Ordering::SeqCst),
        "the reopen's read failed once"
    );
    successor
        .set_sidecar_value("after", Some(b"successor".to_vec()))
        .await
        .expect("the successor still writes the log");
}

/// A read of a log whose recovery holds its state while a storage request
/// hangs answers within the read-back wait, with the stopped log's error,
/// rather than wait for the request; once the request returns, reads answer.
#[tokio::test]
async fn a_read_during_a_hung_recovery_is_bounded_by_the_read_back_wait() {
    let (faults, _inner, catalog) = landed_unconfirmed().await;
    // The recovery's next head read hangs, holding the log's state.
    faults.gate_reads(is_head);
    faults.clear_rules();
    tokio::time::timeout(std::time::Duration::from_secs(10), faults.wait_gated(1))
        .await
        .expect("the recovery reads the head");

    let mut initialization = Box::pin(catalog.contains_table_for_initialization("missing"));
    assert!(
        matches!(
            futures::poll!(initialization.as_mut()),
            std::task::Poll::Ready(Err(cayenne::CatalogError::StateRecoveryPending { .. }))
        ),
        "initialization returns pending recovery immediately, without waiting for the read deadline"
    );

    let started = std::time::Instant::now();
    let read = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        catalog.sidecar_value("position"),
    )
    .await
    .expect("a read returns within the read-back wait, not when the hung request does");
    let error = read.expect_err("the log is still reading its state back");
    assert!(
        matches!(&error, cayenne::CatalogError::StateRecoveryPending { .. }),
        "only the blocked read is safe to retry: {error}"
    );
    assert!(
        error.to_string().contains("is reading its state back"),
        "the stopped log's error: {error}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "answered after {:?}",
        started.elapsed()
    );

    faults.open_reads();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while catalog.sidecar_value("position").await.ok().flatten() != Some(b"2".to_vec()) {
        assert!(
            std::time::Instant::now() < deadline,
            "reads answer once it returns"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        !catalog
            .contains_table_for_initialization("missing")
            .await
            .expect("initialization reads membership after recovery"),
        "recovery restores the exact membership, without creating a table"
    );
    create(&catalog, "present").await;
    assert!(
        catalog
            .contains_table_for_initialization("present")
            .await
            .expect("read the table's own log"),
        "initialization finds a table on its dataset log"
    );
}

/// What a replica opened fresh on `store` reads for `key`: what the log holds.
async fn committed_value(store: &Arc<dyn ObjectStore>, key: &str) -> Option<Vec<u8>> {
    ObjectNativeCatalog::open_with_config(
        Arc::clone(store),
        Path::from(CATALOG),
        cayenne::metastore::object_native::NativeCatalogConfig {
            access: cayenne::metastore::object_native::Access::Replica,
            ..cayenne::metastore::object_native::NativeCatalogConfig::default()
        },
    )
    .await
    .expect("a replica opens the log")
    .sidecar_value(key)
    .await
    .expect("the replica reads the key")
}

/// A dataset's change buffered behind its group commit whose outcome stays
/// unknown is not acknowledged. Once the log learns the commit landed and
/// accepts changes again, the buffered change must be in the log or gone for
/// good: the catalog reads what the log holds, and a later commit does not
/// carry it.
#[tokio::test]
async fn a_change_buffered_behind_an_unknown_outcome_is_not_committed_after_recovery() {
    use cayenne::MetadataCatalog;
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = Arc::new(
        ObjectNativeCatalog::create_with_config(
            Arc::clone(&store),
            Path::from(CATALOG),
            cayenne::metastore::object_native::NativeCatalogConfig {
                publish_attempts: 2,
                retry_delay: std::time::Duration::from_millis(10),
                ..cayenne::metastore::object_native::NativeCatalogConfig::default()
            },
        )
        .await
        .expect("create the catalog"),
    );
    let orders = create(&catalog, "orders").await;
    catalog
        .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"1".to_vec()))
        .await
        .expect("first commit");
    let log = catalog.dataset_log("orders").expect("orders has a log");
    let orders_head_path = log.clone().join("head");
    let is_orders_head = move |path: &Path| path == &orders_head_path;
    let lease = head_lease_at(&store, log.clone()).await;

    // A group commit: it lends the head writer to its flight, so other
    // deferred changes keep buffering while it is in flight.
    faults.arm(Op::Cas, is_orders_head.clone(), Fault::Stall);
    let first = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"2".to_vec()))
                    .await?;
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    let held = faults.wait_held(None).await;
    let buffered = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value("spice_sys_checkpoint/orders", Some(b"b".to_vec()))
                    .await
                    .expect("the change buffers while the first commit is in flight");
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        !buffered.is_finished(),
        "the second change waits behind the commit in flight: {:?}",
        buffered.await
    );

    faults.fail_while(Op::Get, is_orders_head.clone());
    faults
        .deliver(held)
        .await
        .expect("the held head write lands");
    faults.drop_response(held).expect("lose its response");
    let first = first.await.expect("the first commit's task");
    assert!(
        first.is_err(),
        "the first commit's outcome is unknown: {first:?}"
    );
    let buffered_error = buffered
        .await
        .expect("the buffered change's task")
        .expect_err("the buffered change is not acknowledged");
    eprintln!("buffered change answered: {buffered_error}");

    faults.clear_rules();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while catalog
        .sidecar_value("spice_sys_applied_lsn/orders")
        .await
        .ok()
        .flatten()
        != Some(b"2".to_vec())
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the log reads back the commit that landed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    eprintln!(
        "orders' writer generation before {lease}, after recovery {}",
        head_lease_at(&store, log.clone()).await
    );

    let here = catalog
        .sidecar_value("spice_sys_checkpoint/orders")
        .await
        .expect("read the buffered key");
    let committed = committed_value(&store, "spice_sys_checkpoint/orders").await;
    eprintln!("after recovery: catalog reads {here:?}, the log holds {committed:?}");
    assert_eq!(
        here, committed,
        "after recovery the catalog reads a change the log does not hold"
    );

    catalog
        .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"3".to_vec()))
        .await
        .expect("a later change commits");
    let committed = committed_value(&store, "spice_sys_checkpoint/orders").await;
    eprintln!("after the next commit: the log holds {committed:?}");
    assert_eq!(
        committed, None,
        "a change answered as not acknowledged was committed by a later commit"
    );
}

/// A write waiting behind a group commit whose outcome stays unknown, which
/// checks for its change only after the log reopened and committed other
/// writes, is not acknowledged: its change was dropped by the reopen.
#[tokio::test]
async fn a_write_that_waited_across_a_reopen_is_not_acknowledged_by_later_commits() {
    use cayenne::MetadataCatalog;
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = Arc::new(
        ObjectNativeCatalog::create_with_config(
            Arc::clone(&store),
            Path::from(CATALOG),
            cayenne::metastore::object_native::NativeCatalogConfig {
                publish_attempts: 2,
                retry_delay: std::time::Duration::from_millis(10),
                ..cayenne::metastore::object_native::NativeCatalogConfig::default()
            },
        )
        .await
        .expect("create the catalog"),
    );
    let orders = create(&catalog, "orders").await;
    catalog
        .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"1".to_vec()))
        .await
        .expect("first commit");
    let log = catalog.dataset_log("orders").expect("orders has a log");
    let orders_head_path = log.clone().join("head");
    let is_orders_head = move |path: &Path| path == &orders_head_path;

    faults.arm(Op::Cas, is_orders_head.clone(), Fault::Stall);
    let first = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"2".to_vec()))
                    .await?;
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    let held = faults.wait_held(None).await;

    // The waiting write: polled until it buffers its change and waits for
    // the commit in flight, then left unpolled, as a task the scheduler does
    // not reach for a while.
    let mut waiting = Box::pin({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value("spice_sys_checkpoint/orders", Some(b"b".to_vec()))
                    .await?;
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    tokio::select! {
        early = &mut waiting => panic!("the write waits behind the commit in flight: {early:?}"),
        () = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
    }

    // The commit in flight lands, its response is lost, and the log cannot
    // read its head: the outcome stays unknown.
    faults.fail_while(Op::Get, is_orders_head.clone());
    faults
        .deliver(held)
        .await
        .expect("the held head write lands");
    faults.drop_response(held).expect("lose its response");
    let first = first.await.expect("the first commit's task");
    assert!(
        first.is_err(),
        "the first commit's outcome is unknown: {first:?}"
    );

    // The log reopens from what committed, dropping the waiting write's change.
    faults.clear_rules();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while catalog
        .sidecar_value("spice_sys_applied_lsn/orders")
        .await
        .ok()
        .flatten()
        != Some(b"2".to_vec())
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the log reads back the commit that landed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // Other writes commit after the reopen.
    cayenne::catalog::with_deferred_commits(async {
        for lsn in 3..40_u32 {
            catalog
                .set_sidecar_value(
                    "spice_sys_applied_lsn/orders",
                    Some(lsn.to_string().into_bytes()),
                )
                .await?;
        }
        catalog.commit_pending_for(&orders).await
    })
    .await
    .expect("later writes commit");

    let answered = tokio::time::timeout(std::time::Duration::from_secs(20), waiting)
        .await
        .expect("the waiting write is answered");
    let committed = committed_value(&store, "spice_sys_checkpoint/orders").await;
    eprintln!("waiting write answered {answered:?}; the log holds {committed:?}");
    assert_eq!(
        committed, None,
        "the reopen dropped the waiting write's change"
    );
    assert!(
        answered.is_err(),
        "a write whose change the log does not hold was acknowledged"
    );
}

/// A scope that buffered a change behind a group commit whose outcome stays
/// unknown, and starts its flush only after the log reopened and dropped that
/// change, is not acknowledged: nothing of the scope is left to wait for, but
/// its change was never saved.
#[tokio::test]
async fn a_scope_that_flushes_only_after_a_reopen_dropped_its_change_is_not_acknowledged() {
    use cayenne::MetadataCatalog;
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = Arc::new(
        ObjectNativeCatalog::create_with_config(
            Arc::clone(&store),
            Path::from(CATALOG),
            cayenne::metastore::object_native::NativeCatalogConfig {
                publish_attempts: 2,
                retry_delay: std::time::Duration::from_millis(10),
                ..cayenne::metastore::object_native::NativeCatalogConfig::default()
            },
        )
        .await
        .expect("create the catalog"),
    );
    let orders = create(&catalog, "orders").await;
    catalog
        .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"1".to_vec()))
        .await
        .expect("first commit");
    let log = catalog.dataset_log("orders").expect("orders has a log");
    let orders_head_path = log.clone().join("head");
    let is_orders_head = move |path: &Path| path == &orders_head_path;

    faults.arm(Op::Cas, is_orders_head.clone(), Fault::Stall);
    let first = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"2".to_vec()))
                    .await?;
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    let held = faults.wait_held(None).await;

    // The scope buffers its change, then waits before it flushes.
    let (buffered_tx, buffered_rx) = tokio::sync::oneshot::channel();
    let (flush_tx, flush_rx) = tokio::sync::oneshot::channel::<()>();
    let scope = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value("spice_sys_checkpoint/orders", Some(b"b".to_vec()))
                    .await?;
                buffered_tx.send(()).expect("report the change buffered");
                flush_rx.await.expect("told to flush");
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    buffered_rx.await.expect("the scope buffered its change");

    faults.fail_while(Op::Get, is_orders_head.clone());
    faults
        .deliver(held)
        .await
        .expect("the held head write lands");
    faults.drop_response(held).expect("lose its response");
    let first = first.await.expect("the first commit's task");
    assert!(
        first.is_err(),
        "the first commit's outcome is unknown: {first:?}"
    );

    faults.clear_rules();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while catalog
        .sidecar_value("spice_sys_applied_lsn/orders")
        .await
        .ok()
        .flatten()
        != Some(b"2".to_vec())
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the log reads back the commit that landed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    flush_tx.send(()).expect("let the scope flush");
    let answered = tokio::time::timeout(std::time::Duration::from_secs(20), scope)
        .await
        .expect("the scope's flush is answered")
        .expect("the scope's task");
    let committed = committed_value(&store, "spice_sys_checkpoint/orders").await;
    eprintln!("scope answered {answered:?}; the log holds {committed:?}");
    assert_eq!(committed, None, "the reopen dropped the scope's change");
    assert!(
        answered.is_err(),
        "a scope whose change the log does not hold was acknowledged"
    );
}

/// The owner of a same-record scope commits after the scope returns. When a
/// reopen dropped the scope's change in between, the owner's commit through
/// the scope's [`cayenne::catalog::AfterCommit`] is not acknowledged.
#[tokio::test]
async fn a_same_record_owner_that_commits_after_a_reopen_dropped_its_change_is_not_acknowledged() {
    use cayenne::MetadataCatalog;
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = Arc::new(
        ObjectNativeCatalog::create_with_config(
            Arc::clone(&store),
            Path::from(CATALOG),
            cayenne::metastore::object_native::NativeCatalogConfig {
                publish_attempts: 2,
                retry_delay: std::time::Duration::from_millis(10),
                ..cayenne::metastore::object_native::NativeCatalogConfig::default()
            },
        )
        .await
        .expect("create the catalog"),
    );
    let orders = create(&catalog, "orders").await;
    catalog
        .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"1".to_vec()))
        .await
        .expect("first commit");
    let log = catalog.dataset_log("orders").expect("orders has a log");
    let orders_head_path = log.clone().join("head");
    let is_orders_head = move |path: &Path| path == &orders_head_path;

    faults.arm(Op::Cas, is_orders_head.clone(), Fault::Stall);
    let first = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"2".to_vec()))
                    .await?;
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    let held = faults.wait_held(None).await;

    // The scope buffers its change and returns; its owner commits later.
    let (written, after_commit) = cayenne::catalog::with_same_record_commits(
        catalog.set_sidecar_value("spice_sys_checkpoint/orders", Some(b"b".to_vec())),
    )
    .await;
    written.expect("the change buffers");

    faults.fail_while(Op::Get, is_orders_head.clone());
    faults
        .deliver(held)
        .await
        .expect("the held head write lands");
    faults.drop_response(held).expect("lose its response");
    let first = first.await.expect("the first commit's task");
    assert!(
        first.is_err(),
        "the first commit's outcome is unknown: {first:?}"
    );

    faults.clear_rules();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while catalog
        .sidecar_value("spice_sys_applied_lsn/orders")
        .await
        .ok()
        .flatten()
        != Some(b"2".to_vec())
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the log reads back the commit that landed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        after_commit.commit_pending_for(catalog.as_ref(), &orders),
    )
    .await
    .expect("the owner's commit is answered");
    let committed = committed_value(&store, "spice_sys_checkpoint/orders").await;
    eprintln!("owner answered {answered:?}; the log holds {committed:?}");
    assert_eq!(committed, None, "the reopen dropped the scope's change");
    assert!(
        answered.is_err(),
        "an owner whose scope's change the log does not hold was acknowledged"
    );
}

/// One group commit of more changes than any fixed number of outcomes kept
/// is acknowledged: the outcomes its own flush waits on are never dropped.
#[tokio::test]
async fn a_group_commit_of_many_changes_is_acknowledged() {
    use cayenne::MetadataCatalog;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::create(Arc::clone(&store), Path::from(CATALOG))
        .await
        .expect("create the catalog");
    let orders = create(&catalog, "orders").await;
    let changes: u64 = 70_000;
    cayenne::catalog::with_deferred_commits(async {
        for n in 1..=changes {
            catalog
                .set_sidecar_value(
                    "spice_sys_checkpoint/orders",
                    Some(n.to_be_bytes().to_vec()),
                )
                .await?;
        }
        catalog.commit_pending_for(&orders).await
    })
    .await
    .expect("a large group commit is acknowledged");
    assert_eq!(
        committed_value(&store, "spice_sys_checkpoint/orders").await,
        Some(changes.to_be_bytes().to_vec())
    );
}

/// A group commit whose caller stops waiting while the commit uploads its
/// spilled record. The commit goes on without its caller, so the change it
/// took lands: the catalog reads what the log holds, then and after the next
/// commit.
#[tokio::test]
async fn a_group_commit_whose_caller_stops_during_its_spill_keeps_reads_on_the_log() {
    caller_stops_during_the_spill(true).await;
}

/// A commit made at once whose caller stops waiting while the commit uploads
/// its spilled record. It stops before the head was written, so its change is
/// gone: the catalog reads what the log holds, then and after the next commit.
#[tokio::test]
async fn a_commit_made_at_once_whose_caller_stops_during_its_spill_keeps_reads_on_the_log() {
    caller_stops_during_the_spill(false).await;
}

async fn caller_stops_during_the_spill(grouped: bool) {
    let log = Spilling::object_first().await;
    log.faults.arm(Op::Create, log.is_record(), Fault::Hold);
    let value = vec![b'x'; 1024];
    let write = tokio::spawn(log.set(CHECKPOINT, &value, grouped));
    let held = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        log.faults.wait_held(None),
    )
    .await
    .expect("the commit uploads its spilled record");
    write.abort();
    assert!(
        write.await.is_err_and(|error| error.is_cancelled()),
        "the caller stopped"
    );
    log.faults.clear_rules();
    log.faults
        .deliver(held)
        .await
        .expect("the held upload lands");
    log.faults
        .respond(held)
        .expect("release the upload's response");

    // A read may answer the state from before a commit still in flight, and
    // never a change the log does not hold.
    if let Ok(here) = log.catalog.sidecar_value(CHECKPOINT).await
        && (here.is_some() || !grouped)
    {
        assert_eq!(
            here,
            committed_value(&log.store, CHECKPOINT).await,
            "the catalog reads a change the log does not hold"
        );
    }
    // Waits for a commit still in flight, or for the log to be read back.
    let later = log.set(APPLIED, b"3", false).await;
    let here = log
        .catalog
        .sidecar_value(CHECKPOINT)
        .await
        .expect("the catalog reads once the log accepts changes again");
    let committed = committed_value(&log.store, CHECKPOINT).await;
    later.expect("the log accepts changes again");
    assert_eq!(here, committed, "the catalog reads what the log holds");
    assert_eq!(
        committed_value(&log.store, APPLIED).await,
        Some(b"3".to_vec())
    );
    assert_eq!(committed, grouped.then_some(value));
}

/// A catalog with a dataset `orders`, whose log puts the payload of a record of
/// more than 256 bytes in an object of its own.
struct Spilling {
    faults: Arc<FaultStore>,
    /// The store under the faults, which another instance reaches directly.
    store: Arc<dyn ObjectStore>,
    catalog: Arc<ObjectNativeCatalog>,
    orders: String,
    log: Path,
}

const CHECKPOINT: &str = "spice_sys_checkpoint/orders";
const APPLIED: &str = "spice_sys_applied_lsn/orders";

impl Spilling {
    /// The log as a dataset has it: the head that commits a record holds the
    /// record's payload, and the payload's object is written beside that head.
    async fn new() -> Self {
        Self::with_newest_payload_bound(
            object_store_occ::headlog::HeadLogConfig::default().newest_payload_max_bytes,
        )
        .await
    }

    /// A log that writes a payload's object before the head that names it, as
    /// every log does for a payload above the bound of what a head holds.
    async fn object_first() -> Self {
        Self::with_newest_payload_bound(0).await
    }

    async fn with_newest_payload_bound(newest_payload_max_bytes: usize) -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let faults = Arc::new(FaultStore::new(Arc::clone(&store)));
        let catalog = Arc::new(
            ObjectNativeCatalog::create_with_config(
                Arc::clone(&faults) as Arc<dyn ObjectStore>,
                Path::from(CATALOG),
                cayenne::metastore::object_native::NativeCatalogConfig {
                    log: object_store_occ::headlog::HeadLogConfig {
                        spill_above_bytes: 256,
                        newest_payload_max_bytes,
                        ..object_store_occ::headlog::HeadLogConfig::default()
                    },
                    publish_attempts: 2,
                    retry_delay: std::time::Duration::from_millis(10),
                    ..cayenne::metastore::object_native::NativeCatalogConfig::default()
                },
            )
            .await
            .expect("create the catalog"),
        );
        let orders = create(&catalog, "orders").await;
        let log = catalog.dataset_log("orders").expect("orders has a log");
        Self {
            faults,
            store,
            catalog,
            orders,
            log,
        }
    }

    /// Whether `path` is the object of a record of orders' log.
    fn is_record(&self) -> impl Fn(&Path) -> bool + Send + Sync + 'static {
        let records = format!("{}/records/", self.log);
        move |path: &Path| path.as_ref().starts_with(&records)
    }

    /// The payload objects of orders' log in the store, in name order.
    async fn record_objects(&self) -> Vec<Path> {
        use futures::TryStreamExt;
        let mut objects: Vec<Path> = self
            .store
            .list(Some(&self.log.clone().join("records")))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .expect("list the payload objects");
        objects.sort();
        objects
    }

    /// The bytes of `object` in the store.
    async fn object(&self, object: &Path) -> Vec<u8> {
        use object_store::ObjectStoreExt;
        self.store
            .get(object)
            .await
            .expect("the payload's object")
            .bytes()
            .await
            .expect("its bytes")
            .to_vec()
    }

    /// Wait until orders' log has `count` payload objects in the store.
    async fn wait_record_objects(&self, count: usize) {
        let started = std::time::Instant::now();
        loop {
            let objects = self.record_objects().await;
            if objects.len() >= count {
                return;
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "the store holds {} payload objects, not {count}: {objects:?}",
                objects.len()
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// Wait until the faults have refused `count` records of orders' log.
    async fn wait_refused_records(&self, count: usize) {
        let started = std::time::Instant::now();
        while self.refused_records() < count {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "the faults refused {} records, not {count}",
                self.refused_records()
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// The records of orders' log the faults refused.
    fn refused_records(&self) -> usize {
        let is_record = self.is_record();
        self.faults
            .blocked()
            .iter()
            .filter(|(path, _, _)| is_record(path))
            .count()
    }

    /// Set `key` and commit it: in a group commit, or at once outside a
    /// deferred scope.
    fn set(
        &self,
        key: &'static str,
        value: &[u8],
        grouped: bool,
    ) -> impl Future<Output = cayenne::catalog::CatalogResult<()>> + Send + 'static {
        use cayenne::MetadataCatalog;
        let catalog = Arc::clone(&self.catalog);
        let orders = self.orders.clone();
        let value = value.to_vec();
        async move {
            if !grouped {
                return catalog.set_sidecar_value(key, Some(value)).await;
            }
            cayenne::catalog::with_deferred_commits(async {
                catalog.set_sidecar_value(key, Some(value)).await?;
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    }

    /// What the catalog reads for `key`, which never waits for a commit.
    async fn read(&self, key: &str) -> Option<Vec<u8>> {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.catalog.sidecar_value(key),
        )
        .await
        .expect("a read does not wait for a commit")
        .expect("read")
    }

    async fn head(&self) -> object_store_occ::headlog::Head {
        let (reader, _) = Reader::open(Arc::clone(&self.store), self.log.clone())
            .await
            .expect("open the head log");
        reader.state().head.clone()
    }
}

/// The upload of a record's object fails before the head is written, so
/// nothing that could land was sent: the upload is sent again, and the change
/// commits once.
#[tokio::test]
async fn a_change_whose_record_upload_fails_is_uploaded_again_and_commits_once() {
    for grouped in [true, false] {
        let log = Spilling::object_first().await;
        let before = log.head().await;
        for _ in 0..2 {
            log.faults.arm(Op::Create, log.is_record(), Fault::Fail);
        }
        let value = vec![b'x'; 1024];
        log.set(CHECKPOINT, &value, grouped)
            .await
            .expect("the failed upload is sent again");
        assert_eq!(
            log.refused_records(),
            2,
            "grouped {grouped}: both faults hit"
        );
        let after = log.head().await;
        assert_eq!(
            (after.commit, after.lease),
            (before.commit + 1, before.lease),
            "grouped {grouped}: one commit, by the same writer"
        );
        assert_eq!(log.read(CHECKPOINT).await.as_ref(), Some(&value));
        assert_eq!(
            committed_value(&log.store, CHECKPOINT).await,
            Some(value),
            "grouped {grouped}: the log holds the change"
        );
    }
}

/// A record whose upload fails until its retries end was never named by a head
/// this writer sent, so its change is known not to be saved. The writer is told
/// that, not that the outcome is unknown, and the log keeps serving what
/// committed and accepts the next change, without reading its state back.
#[tokio::test]
async fn a_change_whose_record_never_uploads_is_not_saved_and_the_log_goes_on() {
    for grouped in [true, false] {
        let log = Spilling::object_first().await;
        log.set(CHECKPOINT, b"1", grouped)
            .await
            .expect("the first change commits");
        let before = log.head().await;
        log.faults.fail_while(Op::Create, log.is_record());

        let failed = log
            .set(CHECKPOINT, &[b'x'; 1024], grouped)
            .await
            .expect_err("the record was never uploaded")
            .to_string();
        assert!(
            failed.contains("Dataset 'orders' (cayenne) did not save this change")
                && !failed.contains("unknown"),
            "grouped {grouped}: {failed}"
        );
        assert_eq!(
            log.refused_records(),
            3,
            "grouped {grouped}: the upload was sent once and retried twice"
        );
        assert_eq!(
            log.read(CHECKPOINT).await,
            Some(b"1".to_vec()),
            "grouped {grouped}: the catalog reads what committed"
        );

        // Small enough for the head, so it needs no upload.
        log.set(APPLIED, b"2", grouped)
            .await
            .expect("the log accepts the next change while uploads still fail");
        log.faults.clear_rules();
        let later = vec![b'y'; 1024];
        log.set(CHECKPOINT, &later, grouped)
            .await
            .expect("a later change commits once uploads succeed");

        let after = log.head().await;
        assert_eq!(
            (after.commit, after.lease),
            (before.commit + 2, before.lease),
            "grouped {grouped}: the two later changes committed, by the same writer"
        );
        for (key, value) in [(CHECKPOINT, later), (APPLIED, b"2".to_vec())] {
            assert_eq!(log.read(key).await.as_ref(), Some(&value));
            assert_eq!(
                committed_value(&log.store, key).await,
                Some(value),
                "grouped {grouped}: the log holds {key}"
            );
        }
    }
}

/// While a group commit uploads its record, other writes buffer their changes
/// and reads answer what committed. Once the upload lands, the next commit
/// carries what they buffered.
#[tokio::test]
async fn changes_buffer_while_a_group_commit_uploads_its_record() {
    use cayenne::MetadataCatalog;
    let log = Spilling::object_first().await;
    let before = log.head().await.commit;
    log.faults.arm(Op::Create, log.is_record(), Fault::Hold);
    let value = vec![b'x'; 1024];
    let first = tokio::spawn(log.set(CHECKPOINT, &value, true));
    let held = log.faults.wait_held(None).await;

    let (buffered, is_buffered) = tokio::sync::oneshot::channel();
    let second = tokio::spawn({
        let catalog = Arc::clone(&log.catalog);
        let orders = log.orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value(APPLIED, Some(b"2".to_vec()))
                    .await?;
                let _ = buffered.send(());
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), is_buffered)
        .await
        .expect("a write buffers its change while the record of another uploads")
        .expect("the change was buffered");
    assert_eq!(log.read(CHECKPOINT).await, None);
    assert_eq!(log.read(APPLIED).await, None);

    log.faults.deliver(held).await.expect("the upload lands");
    log.faults.respond(held).expect("answer the upload");
    first
        .await
        .expect("the first write")
        .expect("the first change commits");
    second
        .await
        .expect("the second write")
        .expect("the buffered change commits");
    assert_eq!(log.head().await.commit, before + 2);
    assert_eq!(
        committed_value(&log.store, CHECKPOINT).await,
        Some(value),
        "the log holds the first change"
    );
    assert_eq!(
        committed_value(&log.store, APPLIED).await,
        Some(b"2".to_vec()),
        "the log holds the buffered change"
    );
}

/// A change buffered behind a commit whose record never uploads was applied on
/// top of that commit's changes, so it is dropped with them: its writer is told
/// it was not saved, and no later commit carries either.
#[tokio::test]
async fn a_change_buffered_behind_a_record_that_never_uploads_is_not_committed_later() {
    use cayenne::MetadataCatalog;
    let log = Spilling::object_first().await;
    log.faults.arm(Op::Create, log.is_record(), Fault::Hold);
    let first = tokio::spawn(log.set(CHECKPOINT, &[b'x'; 1024], true));
    let held = log.faults.wait_held(None).await;
    let (buffered, is_buffered) = tokio::sync::oneshot::channel();
    let second = tokio::spawn({
        let catalog = Arc::clone(&log.catalog);
        let orders = log.orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value(APPLIED, Some(b"2".to_vec()))
                    .await?;
                let _ = buffered.send(());
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), is_buffered)
        .await
        .expect("a write buffers its change while the record of another uploads")
        .expect("the change was buffered");
    log.faults.fail_while(Op::Create, log.is_record());
    log.faults.drop_response(held).expect("the upload fails");
    for (write, name) in [(first, "first"), (second, "second")] {
        let failed = write
            .await
            .expect("the write")
            .expect_err("neither change was saved")
            .to_string();
        assert!(
            failed.contains("Dataset 'orders' (cayenne) did not save this change"),
            "{name}: {failed}"
        );
    }
    log.faults.clear_rules();
    log.set("spice_sys_other/orders", b"3", true)
        .await
        .expect("a later change commits");
    for key in [CHECKPOINT, APPLIED] {
        assert_eq!(log.read(key).await, None, "the catalog reads {key}");
        assert_eq!(
            committed_value(&log.store, key).await,
            None,
            "the log holds {key}, whose writer was told it was not saved"
        );
    }
}

/// Another instance takes the log over while the upload of a record fails: the
/// writer it replaced learns so before it sends the record again, and serves
/// what the new writer committed.
#[tokio::test]
async fn a_writer_replaced_while_its_record_upload_fails_stops_and_follows() {
    let log = Spilling::object_first().await;
    log.faults.arm(Op::Create, log.is_record(), Fault::Hold);
    let write = tokio::spawn(log.set(CHECKPOINT, &[b'x'; 1024], true));
    let held = log.faults.wait_held(None).await;
    let successor = ObjectNativeCatalog::open(Arc::clone(&log.store), Path::from(CATALOG))
        .await
        .expect("another instance takes the log over");
    successor
        .set_sidecar_value(APPLIED, Some(b"successor".to_vec()))
        .await
        .expect("the new writer commits");

    log.faults.fail_while(Op::Create, log.is_record());
    log.faults.drop_response(held).expect("the upload fails");
    let replaced = write
        .await
        .expect("the write")
        .expect_err("the replaced writer commits nothing")
        .to_string();
    assert!(
        replaced.contains("Dataset 'orders' (cayenne) is now written by another instance")
            && replaced.contains("The change was not saved"),
        "{replaced}"
    );
    assert_eq!(log.refused_records(), 0, "it uploads nothing more");
    assert_eq!(
        log.read(APPLIED).await,
        Some(b"successor".to_vec()),
        "it serves what the new writer committed"
    );
    assert_eq!(log.read(CHECKPOINT).await, None);
}

/// The object of a record's payload cannot be written beside the head that
/// commits the record. That head holds the payload, so the change is saved and
/// every instance reads it; the next change writes the object before its own
/// head, which holds the payload no longer.
#[tokio::test]
async fn a_change_whose_payload_object_fails_beside_its_head_is_saved_and_written_by_the_next_change()
 {
    for grouped in [true, false] {
        let log = Spilling::new().await;
        log.set(APPLIED, b"1", grouped)
            .await
            .expect("the first change commits");
        let before = log.head().await;
        assert_eq!(
            before.newest_payload, None,
            "premise: the head holds no payload before the change"
        );
        let objects_before = log.record_objects().await;
        log.faults.arm(Op::Create, log.is_record(), Fault::Fail);

        let value = vec![b'x'; 1024];
        log.set(CHECKPOINT, &value, grouped)
            .await
            .expect("the head holds the payload, so the change is saved");
        log.wait_refused_records(1).await;
        let saved = log.head().await;
        assert_eq!(
            (saved.commit, saved.lease),
            (before.commit + 1, before.lease),
            "grouped {grouped}: one commit, by the same writer"
        );
        let held = saved
            .newest_payload
            .clone()
            .expect("the head that commits the record holds its payload");
        assert_eq!(
            log.record_objects().await,
            objects_before,
            "grouped {grouped}: premise: the payload's object was not written"
        );
        assert_eq!(log.read(CHECKPOINT).await.as_ref(), Some(&value));
        assert_eq!(
            committed_value(&log.store, CHECKPOINT).await.as_ref(),
            Some(&value),
            "grouped {grouped}: another instance reads the payload from the head"
        );

        log.set(APPLIED, b"2", grouped)
            .await
            .expect("the next change commits");
        assert_eq!(
            log.refused_records(),
            1,
            "grouped {grouped}: no other write of the object was refused"
        );
        let after = log.head().await;
        assert_eq!(
            (after.commit, after.lease),
            (before.commit + 2, before.lease),
            "grouped {grouped}: the next change is one more commit"
        );
        assert_eq!(
            after.newest_payload, None,
            "grouped {grouped}: the next head holds the payload no longer"
        );
        let written: Vec<Path> = log
            .record_objects()
            .await
            .into_iter()
            .filter(|object| !objects_before.contains(object))
            .collect();
        assert_eq!(written.len(), 1, "grouped {grouped}: {written:?}");
        let object = log.object(&written[0]).await;
        assert_eq!(
            object,
            held.to_vec(),
            "grouped {grouped}: the object holds what the head held"
        );
        for (key, value) in [(CHECKPOINT, value), (APPLIED, b"2".to_vec())] {
            assert_eq!(log.read(key).await.as_ref(), Some(&value));
            assert_eq!(
                committed_value(&log.store, key).await,
                Some(value),
                "grouped {grouped}: the log holds {key}"
            );
        }
    }
}

/// While the object of a saved change's payload cannot be written, that change
/// stays saved and read, and a later change is refused and known not to be
/// saved: its head would drop the payload with no object to read it from. Once
/// the object can be written, the log accepts changes again.
#[tokio::test]
async fn a_later_change_is_not_saved_until_the_payload_object_before_it_is_written() {
    for grouped in [true, false] {
        let log = Spilling::new().await;
        log.set(APPLIED, b"1", grouped)
            .await
            .expect("the first change commits");
        let before = log.head().await;
        log.faults.fail_while(Op::Create, log.is_record());

        let value = vec![b'x'; 1024];
        log.set(CHECKPOINT, &value, grouped)
            .await
            .expect("the head holds the payload, so the change is saved");
        let failed = log
            .set(APPLIED, b"2", grouped)
            .await
            .expect_err("the payload's object cannot be written")
            .to_string();
        assert!(
            failed.contains("Dataset 'orders' (cayenne) did not save this change")
                && !failed.contains("unknown"),
            "grouped {grouped}: {failed}"
        );
        assert_eq!(
            log.refused_records(),
            4,
            "grouped {grouped}: one write beside the head, then one and two retries before the next"
        );
        let held = log.head().await;
        assert_eq!(
            (held.commit, held.lease),
            (before.commit + 1, before.lease),
            "grouped {grouped}: the refused change wrote no head"
        );
        assert_eq!(log.read(CHECKPOINT).await.as_ref(), Some(&value));
        assert_eq!(log.read(APPLIED).await, Some(b"1".to_vec()));
        assert_eq!(
            committed_value(&log.store, CHECKPOINT).await.as_ref(),
            Some(&value),
            "grouped {grouped}: the saved change is still read from the head"
        );

        log.faults.clear_rules();
        log.set(APPLIED, b"3", grouped)
            .await
            .expect("a later change commits once the object can be written");
        let after = log.head().await;
        assert_eq!(
            (after.commit, after.lease),
            (before.commit + 2, before.lease),
            "grouped {grouped}: one more commit, by the same writer"
        );
        for (key, value) in [(CHECKPOINT, value), (APPLIED, b"3".to_vec())] {
            assert_eq!(log.read(key).await.as_ref(), Some(&value));
            assert_eq!(
                committed_value(&log.store, key).await,
                Some(value),
                "grouped {grouped}: the log holds {key}"
            );
        }
    }
}

/// Another instance takes the log over while the write of the newest payload's
/// object is still in flight. It writes the object from the head's copy before
/// its own head and reads the change; the write of the instance it replaced
/// then finds the object there, and that instance saves nothing more.
#[tokio::test]
async fn an_instance_that_takes_over_writes_the_payload_object_the_head_still_holds() {
    let log = Spilling::new().await;
    log.set(APPLIED, b"1", true)
        .await
        .expect("the first change commits");
    let objects_before = log.record_objects().await;
    log.faults.arm(Op::Create, log.is_record(), Fault::Hold);

    let value = vec![b'x'; 1024];
    log.set(CHECKPOINT, &value, true)
        .await
        .expect("the change is saved while the write of its object is in flight");
    let in_flight = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        log.faults.wait_held(None),
    )
    .await
    .expect("the object is written beside the head");
    let saved = log.head().await;
    let held = saved
        .newest_payload
        .clone()
        .expect("the head that commits the record holds its payload");
    assert_eq!(
        log.record_objects().await,
        objects_before,
        "premise: the payload's object is not in the store yet"
    );

    let successor = ObjectNativeCatalog::open(Arc::clone(&log.store), Path::from(CATALOG))
        .await
        .expect("another instance takes the log over");
    successor
        .set_sidecar_value(APPLIED, Some(b"successor".to_vec()))
        .await
        .expect("the new writer commits");
    let taken = log.head().await;
    assert!(
        taken.lease > saved.lease && taken.commit == saved.commit + 1,
        "the new writer took the log over and committed: {taken:?}"
    );
    assert_eq!(taken.newest_payload, None);
    let written: Vec<Path> = log
        .record_objects()
        .await
        .into_iter()
        .filter(|object| !objects_before.contains(object))
        .collect();
    assert_eq!(written.len(), 1, "{written:?}");
    let object = log.object(&written[0]).await;
    assert_eq!(
        object,
        held.to_vec(),
        "the new writer wrote what the head held"
    );
    assert_eq!(
        successor
            .sidecar_value(CHECKPOINT)
            .await
            .expect("the new writer reads"),
        Some(value.clone())
    );

    assert!(
        matches!(
            log.faults.deliver(in_flight).await,
            Err(object_store::Error::AlreadyExists { .. })
        ),
        "the replaced writer's write finds the object already there"
    );
    log.faults
        .answer(in_flight)
        .expect("release the write's answer");
    let replaced = log
        .set(APPLIED, b"stale", true)
        .await
        .expect_err("the replaced writer saves nothing more")
        .to_string();
    assert!(
        replaced.contains("Dataset 'orders' (cayenne) is now written by another instance"),
        "{replaced}"
    );
    assert_eq!(
        log.record_objects().await.len(),
        objects_before.len() + 1,
        "the payload has one object"
    );
    assert_eq!(
        committed_value(&log.store, CHECKPOINT).await,
        Some(value),
        "the log holds the change"
    );
    assert_eq!(
        committed_value(&log.store, APPLIED).await,
        Some(b"successor".to_vec())
    );
}

/// One writer committing records whose payloads are objects: each object is
/// created once, by the write beside its head and with no later commit to ask
/// for it, and the writer neither creates it again nor reads it back before
/// the next head.
#[tokio::test]
async fn a_writer_creates_each_payload_object_once_and_does_not_read_it_back() {
    const CHANGES: u8 = 5;
    for grouped in [true, false] {
        let log = Spilling::new().await;
        log.set(APPLIED, b"0", grouped)
            .await
            .expect("the first change commits");
        let before = log.head().await.commit;
        let from = log.faults.log().len();
        let objects_before = log.record_objects().await.len();
        for change in 0..CHANGES {
            log.set(CHECKPOINT, &[change; 1024], grouped)
                .await
                .expect("a change with a payload object commits");
            // Written beside the head: no later commit has asked for it.
            log.wait_record_objects(objects_before + usize::from(change) + 1)
                .await;
        }
        log.set(APPLIED, b"1", grouped)
            .await
            .expect("the last payload's object is written before the next head");

        let is_record = log.is_record();
        let requests: Vec<_> = log
            .faults
            .log()
            .into_iter()
            .skip(from)
            .filter(|applied| is_record(&applied.path))
            .collect();
        let created: Vec<String> = requests
            .iter()
            .filter(|applied| applied.op == Op::Create && applied.result.is_ok())
            .filter_map(|applied| {
                let (commit, _) = applied.path.filename()?.split_once('-')?;
                Some(commit.to_string())
            })
            .collect();
        let expected: Vec<String> = (1..=u64::from(CHANGES))
            .map(|change| format!("{:020}", before + change))
            .collect();
        assert_eq!(
            created, expected,
            "grouped {grouped}: one object for each commit, in order"
        );
        assert_eq!(
            requests.len(),
            created.len(),
            "grouped {grouped}: the writer sent nothing else for a payload object: {requests:?}"
        );
        assert_eq!(log.head().await.commit, before + u64::from(CHANGES) + 1);
    }
}

async fn head_lease_at(store: &Arc<dyn ObjectStore>, log: Path) -> u64 {
    let (reader, _) = Reader::open(Arc::clone(store), log)
        .await
        .expect("open the head log");
    reader.state().head.lease
}

/// Another writer took the log over: the old catalog's commit is fenced, it
/// refuses further work, and its change is not in the log.
#[tokio::test]
async fn a_fenced_catalog_stops_and_its_change_is_absent() {
    let (_faults, store, catalog) = setup().await;
    let successor = ObjectNativeCatalog::open(Arc::clone(&store), Path::from(CATALOG))
        .await
        .expect("take over");
    let before = head_commit(&store).await;

    let fenced = catalog
        .set_sidecar_value("position", Some(b"stale".to_vec()))
        .await
        .expect_err("a fenced commit is refused");
    assert!(
        fenced.to_string().contains("Fenced"),
        "unexpected error: {fenced}"
    );
    let refused = catalog
        .set_sidecar_value("position", Some(b"later".to_vec()))
        .await
        .expect_err("a fenced catalog refuses later work");
    assert_eq!(
        refused.to_string(),
        "Invalid operation: The Cayenne object-native metastore is written by another Spice instance; this instance serves its queries from the saved state and accepts no change."
    );

    assert_eq!(head_commit(&store).await, before);
    assert_eq!(
        successor.sidecar_value("position").await.expect("read"),
        Some(b"1".to_vec())
    );
    assert_eq!(
        catalog
            .sidecar_value("position")
            .await
            .expect("a fenced catalog still reads"),
        Some(b"1".to_vec()),
        "the fenced catalog reads the committed value, not its refused change"
    );
}

/// The catalog actions of one record of a head's window.
fn record_actions(encoded: &[u8]) -> Vec<cayenne_metastore_actions::Action> {
    use prost::Message;
    let record = object_store_occ::headlog::Record::decode(encoded).expect("log record");
    object_store_occ::headlog::Group::decode(record.payload)
        .expect("group")
        .payloads
        .into_iter()
        .flat_map(|payload| {
            cayenne_metastore_actions::Record::decode(payload)
                .expect("catalog record")
                .actions
        })
        .collect()
}

/// The source positions each record committed to `dataset`'s log holds, oldest
/// first, from the head's window (these tests commit too few records to seal a
/// batch).
async fn committed_positions(store: &Arc<dyn ObjectStore>, dataset: &str) -> Vec<Vec<String>> {
    let log = cayenne::metastore::object_native::dataset_log_at(
        Arc::clone(store),
        &Path::from(CATALOG),
        dataset,
    )
    .await
    .expect("read the registry")
    .expect("the dataset has a log");
    let (reader, _) = Reader::open(Arc::clone(store), log)
        .await
        .expect("open the head log");
    reader
        .state()
        .head
        .window
        .iter()
        .map(|entry| {
            record_actions(&entry.encoded)
                .into_iter()
                .filter_map(|action| match action.kind {
                    Some(cayenne_metastore_actions::Kind::AdvanceSourcePosition(position)) => {
                        Some(position.source)
                    }
                    _ => None,
                })
                .collect()
        })
        .collect()
}

/// Create table `name` with its data in its own dataset folder of the catalog's
/// location, so its blobs are named under its directory, `<data>/<id>/blobs/`,
/// and retire as its data files do.
async fn create(catalog: &ObjectNativeCatalog, name: &str) -> String {
    use cayenne::MetadataCatalog;
    use cayenne::metadata::{CreateTableOptions, VortexConfig};
    use cayenne::metastore::object_native::new_dataset_folder;
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
    ]));
    catalog
        .create_table(CreateTableOptions {
            table_name: name.to_string(),
            schema,
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: format!(
                "s3://bucket/{}/{}/data",
                catalog.datasets_prefix(),
                new_dataset_folder(name)
            ),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create table")
}

/// A dataset's buffered changes commit at its own acknowledgement point, in
/// one record with its source position: another dataset's commit publishes only
/// its own changes.
#[tokio::test]
async fn another_datasets_commit_leaves_a_datasets_buffered_changes_pending() {
    use cayenne::MetadataCatalog;
    let (_faults, store, catalog) = setup().await;
    let orders = create(&catalog, "orders").await;
    create(&catalog, "audit").await;
    // orders stages its change and position for its acknowledgement point.
    cayenne::catalog::with_deferred_commits(async {
        catalog
            .set_sidecar_value("spice_sys_checkpoint/orders", Some(b"data".to_vec()))
            .await
            .expect("stage orders' change");
        catalog
            .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"10".to_vec()))
            .await
            .expect("stage orders' position");
    })
    .await;
    // audit commits on its own meanwhile.
    catalog
        .set_sidecar_value("spice_sys_applied_lsn/audit", Some(b"7".to_vec()))
        .await
        .expect("audit commits");
    let records = committed_positions(&store, "audit").await;
    assert_eq!(
        records.last(),
        Some(&vec!["spice_sys_applied_lsn/audit".to_string()]),
        "audit's commit did not commit its position: {records:?}"
    );
    let records = committed_positions(&store, "orders").await;
    assert!(
        records.iter().all(Vec::is_empty),
        "audit's commit published orders' buffered changes: {records:?}"
    );
    catalog
        .commit_pending_for(&orders)
        .await
        .expect("orders' acknowledgement point");
    let records = committed_positions(&store, "orders").await;
    assert_eq!(
        records.last(),
        Some(&vec![
            "spice_sys_checkpoint/orders".to_string(),
            "spice_sys_applied_lsn/orders".to_string()
        ]),
        "orders' change and position did not commit as one record: {records:?}"
    );
}

/// A table dropped in a deferred scope and created again under its name outside
/// it: the log must replay, and hold only the new table under that name.
#[tokio::test]
async fn a_name_dropped_in_a_deferred_scope_can_be_created_again() {
    use cayenne::MetadataCatalog;
    let (_faults, store, catalog) = setup().await;
    let first = create(&catalog, "orders").await;
    cayenne::catalog::with_deferred_commits(async {
        catalog.drop_table("orders").await.expect("drop orders");
    })
    .await;
    let second = create(&catalog, "orders").await;
    assert_ne!(first, second);
    drop(catalog);
    let reopened = ObjectNativeCatalog::open(Arc::clone(&store), Path::from(CATALOG))
        .await
        .expect("the log replays");
    assert_eq!(
        reopened.get_table("orders").await.expect("orders").table_id,
        second
    );
}

/// Datasets commit independently: with one dataset's head CAS held in flight,
/// another dataset's commit completes.
#[tokio::test]
async fn a_dataset_commits_while_another_datasets_commit_is_in_flight() {
    let (faults, _store, catalog) = setup().await;
    create(&catalog, "orders").await;
    create(&catalog, "audit").await;
    let catalog = Arc::new(catalog);
    let orders_head = catalog
        .dataset_log("orders")
        .expect("orders has a log")
        .join("head");
    faults.arm(
        Op::Cas,
        move |path: &Path| path == &orders_head,
        Fault::Stall,
    );
    let orders = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        async move {
            catalog
                .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"1".to_vec()))
                .await
        }
    });
    let held = faults.wait_held(None).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        catalog.set_sidecar_value("spice_sys_applied_lsn/audit", Some(b"2".to_vec())),
    )
    .await
    .expect("audit's commit waited for orders' head CAS")
    .expect("audit commits");
    assert!(!orders.is_finished(), "orders' commit is still held");
    faults.clear_rules();
    faults.deliver(held).await.expect("deliver orders' CAS");
    faults.respond(held).expect("release orders' response");
    orders
        .await
        .expect("orders' task")
        .expect("orders commits once its CAS is delivered");
    assert_eq!(
        catalog
            .sidecar_value("spice_sys_applied_lsn/orders")
            .await
            .expect("read orders"),
        Some(b"1".to_vec())
    );
}

// ---------------------------------------------------------------------------
// Commit outcomes of a dataset whose data files are in the location.
// ---------------------------------------------------------------------------

mod data_path {
    use super::*;
    use arrow::array::Int64Array;
    use cayenne::MetadataCatalog;
    use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
    use cayenne::metastore::object_native::{
        Access, LeaseSettings, NativeCatalogConfig, new_dataset_folder,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::TableProvider;
    use datafusion::prelude::SessionContext;

    const CATALOG: &str = "state/cayenne/v1/catalog";
    const LOCATION: &str = "s3://bucket/state/cayenne/v1";

    /// Few, short retries, so an unresolved commit reaches the background reopen quickly.
    fn fast() -> NativeCatalogConfig {
        NativeCatalogConfig {
            publish_attempts: 2,
            retry_delay: std::time::Duration::from_millis(10),
            read_back_wait: std::time::Duration::from_millis(500),
            ..NativeCatalogConfig::default()
        }
    }

    async fn catalog(store: &Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(store),
            Path::from(CATALOG),
            LOCATION,
            fast(),
        )
        .await
        .expect("open the catalog");
        catalog.init().await.expect("init");
        catalog
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]))
    }

    struct Placed {
        data_url: String,
        ctx: SessionContext,
        table: Arc<cayenne::CayenneTableProvider>,
    }

    async fn place(
        store: &Arc<dyn ObjectStore>,
        catalog: &Arc<dyn MetadataCatalog>,
        name: &str,
        create: bool,
        data_url: Option<String>,
    ) -> Placed {
        place_with_key(store, catalog, name, create, data_url, false).await
    }

    async fn place_with_key(
        store: &Arc<dyn ObjectStore>,
        catalog: &Arc<dyn MetadataCatalog>,
        name: &str,
        create: bool,
        data_url: Option<String>,
        keyed: bool,
    ) -> Placed {
        place_with_config(
            store,
            catalog,
            name,
            create,
            data_url,
            keyed,
            VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                ..VortexConfig::default()
            },
        )
        .await
    }

    /// Small files and a pick of 3, so an explicit compaction pass runs.
    fn compactable() -> VortexConfig {
        VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            compaction_trigger_files: 3,
            target_vortex_file_size_mb: 1,
            compaction_max_levels: 3,
            compaction_max_files_per_pick: 3,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        }
    }

    async fn place_with_config(
        store: &Arc<dyn ObjectStore>,
        catalog: &Arc<dyn MetadataCatalog>,
        name: &str,
        create: bool,
        data_url: Option<String>,
        keyed: bool,
        vortex_config: VortexConfig,
    ) -> Placed {
        let data_url = data_url.unwrap_or_else(|| {
            format!(
                "s3://bucket/state/cayenne/v1/datasets/{}/data",
                new_dataset_folder(name)
            )
        });
        let ctx = SessionContext::new();
        let builder = crate::common::table_builder_on_store(
            Arc::clone(catalog),
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&data_url).expect("data url"),
                store: Arc::clone(store),
            },
        );
        let table = if create {
            builder
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    primary_key: if keyed { vec!["id".to_string()] } else { vec![] },
                    on_conflict: keyed.then(|| {
                        datafusion_table_providers::util::on_conflict::OnConflict::Upsert(
                            datafusion_table_providers::util::column_reference::ColumnReference::new(
                                vec!["id".to_string()],
                            ),
                        )
                    }),
                    base_path: data_url.clone(),
                    partition_column: None,
                    vortex_config,
                })
                .await
                .expect("create the table")
        } else {
            builder.open(name).await.expect("open the table")
        };
        let table = Arc::new(table);
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        Placed {
            data_url: table.table_path_str().to_string(),
            ctx,
            table,
        }
    }

    /// Upsert ids `first..=last` into each of `tables` in one transaction.
    async fn commit_across(
        tables: &[Arc<cayenne::CayenneTableProvider>],
        first: i64,
        last: i64,
    ) -> Result<cayenne::TransactionCommit, cayenne::provider::Error> {
        let txn = cayenne::CayenneTransaction::new();
        for table in tables {
            let token = table.transaction_write_token().await;
            txn.register(
                table.table_id().to_string(),
                token.clone(),
                table.clone_for_write_operations(),
            );
            let ids: Vec<i64> = (first..=last).collect();
            let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
            let batch = arrow::array::RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(values)),
                ],
            )
            .expect("batch");
            let staged = table
                .begin_staged_upsert_occ(token, crate::common::single_batch_stream(batch), 1)
                .await?;
            txn.set_staged(table.table_id(), staged);
        }
        txn.commit().await
    }

    fn is_decision(path: &Path) -> bool {
        path.as_ref().ends_with("/decision")
    }

    /// Two keyed datasets in the location, each with ids `1..=100`, over `store`.
    async fn two_datasets(
        store: &Arc<dyn ObjectStore>,
    ) -> (Arc<dyn MetadataCatalog>, Placed, Placed) {
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog(store).await);
        let accounts = place_with_key(store, &catalog, "accounts", true, None, true).await;
        let ledger = place_with_key(store, &catalog, "ledger", true, None, true).await;
        commit_across(
            &[Arc::clone(&accounts.table), Arc::clone(&ledger.table)],
            1,
            100,
        )
        .await
        .expect("the first transaction commits");
        (catalog, accounts, ledger)
    }

    /// Both datasets' row counts, read by a restart from the store alone.
    async fn counts_after_restart(
        store: &Arc<dyn ObjectStore>,
        accounts: &Placed,
        ledger: &Placed,
    ) -> (i64, i64) {
        let reopened: Arc<dyn MetadataCatalog> = Arc::new(catalog(store).await);
        let a = place(
            store,
            &reopened,
            "accounts",
            false,
            Some(accounts.data_url.clone()),
        )
        .await;
        let l = place(
            store,
            &reopened,
            "ledger",
            false,
            Some(ledger.data_url.clone()),
        )
        .await;
        (
            count(&a.ctx, "accounts").await.expect("count"),
            count(&l.ctx, "ledger").await.expect("count"),
        )
    }

    /// The rows of `name` are exactly ids `1..=last`, each once, with
    /// `v = id * 10`: `last` rows, `last` distinct ids from 1 to `last`, and
    /// no row whose `v` is not `id * 10`.
    async fn holds_exactly(ctx: &SessionContext, name: &str, last: i64) -> bool {
        scalars(
            ctx,
            &format!(
                "SELECT count(*), count(DISTINCT id), min(id), max(id), \
                 sum(CASE WHEN v = id * 10 THEN 0 ELSE 1 END) FROM {name}"
            ),
        )
        .await
        .is_ok_and(|totals| totals == [last, last, 1, last, 0])
    }

    /// A transaction across datasets whose decision write is lost, landed or
    /// not, while its decision cannot be read: COMMIT cannot learn the
    /// outcome and says so, naming both datasets and that they reload on their
    /// own. Both tables refuse queries and ask to be reloaded. Once the
    /// location answers, both datasets hold exactly the transaction's rows or
    /// neither does, after the reload and after a restart.
    async fn decision_outcome_unknown(landed: bool) {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let (catalog, accounts, ledger) = two_datasets(&store).await;
        let native = catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("an object-native catalog");
        let mut reopens = ["accounts", "ledger"].map(|name| {
            native
                .reopen_watch(name)
                .expect("the dataset's log follows reopen requests")
        });
        if landed {
            faults.arm(Op::Create, is_decision, Fault::DropResponse);
        } else {
            faults.fail_while(Op::Create, is_decision);
        }
        faults.fail_while(Op::Get, is_decision);
        let tables = [Arc::clone(&accounts.table), Arc::clone(&ledger.table)];
        let error = commit_across(&tables, 101, 150)
            .await
            .expect_err("a transaction whose outcome is unknown is not reported committed")
            .to_string();
        assert!(
            error.starts_with(
                "Failed to confirm the transaction across datasets 'accounts' and 'ledger' (cayenne): Spice could not learn whether it committed, so it committed on both datasets or on neither. Until Spice learns which, both datasets refuse writes and queries, and Spice reloads them on its own once the state location answers. Check whether the transaction's changes are visible before retrying it. Cause: "
            ) && !error.contains("Restart"),
            "landed={landed}: {error}"
        );
        for (placed, name) in [(&accounts, "accounts"), (&ledger, "ledger")] {
            let refused = count(&placed.ctx, name)
                .await
                .expect_err("the table refuses queries until it is reloaded")
                .to_string();
            assert!(
                refused.contains("writes and queries are refused until the dataset reloads"),
                "landed={landed}: {refused}"
            );
        }
        faults.clear_rules();
        for reopen in &mut reopens {
            tokio::time::timeout(std::time::Duration::from_secs(30), reopen.changed())
                .await
                .expect("each table asks to be reloaded once its log serves reads")
                .expect("the log is open");
        }
        // The reload the runtime makes: new providers over the same catalog.
        let last = if landed { 150 } else { 100 };
        let accounts = place_with_key(
            &store,
            &catalog,
            "accounts",
            false,
            Some(accounts.data_url.clone()),
            true,
        )
        .await;
        let ledger = place_with_key(
            &store,
            &catalog,
            "ledger",
            false,
            Some(ledger.data_url.clone()),
            true,
        )
        .await;
        eventually("both datasets hold the transaction's outcome", || async {
            holds_exactly(&accounts.ctx, "accounts", last).await
                && holds_exactly(&ledger.ctx, "ledger", last).await
        })
        .await;
        let restarted: Arc<dyn MetadataCatalog> = Arc::new(super::data_path::catalog(&store).await);
        for (placed, name) in [(&accounts, "accounts"), (&ledger, "ledger")] {
            let reopened = place_with_key(
                &store,
                &restarted,
                name,
                false,
                Some(placed.data_url.clone()),
                true,
            )
            .await;
            assert!(
                holds_exactly(&reopened.ctx, name, last).await,
                "landed={landed}: a restart serves the same outcome on '{name}'"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_transaction_whose_outcome_is_unknown_commits_on_both_datasets_or_neither() {
        tokio::join!(
            decision_outcome_unknown(true),
            decision_outcome_unknown(false)
        );
    }

    /// A cross-dataset transaction whose decision lands with its response lost:
    /// the coordinator reads the decision back and reports the commit, and both
    /// datasets have its rows, before and after a restart.
    #[tokio::test]
    async fn a_transaction_with_data_files_whose_decision_response_is_lost_commits_on_both() {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let (_catalog, accounts, ledger) = two_datasets(&store).await;
        faults.arm(Op::Create, is_decision, Fault::DropResponse);
        commit_across(
            &[Arc::clone(&accounts.table), Arc::clone(&ledger.table)],
            101,
            150,
        )
        .await
        .expect("the commit is read back and reported");
        assert_eq!(count(&accounts.ctx, "accounts").await.expect("count"), 150);
        assert_eq!(count(&ledger.ctx, "ledger").await.expect("count"), 150);
        assert_eq!(
            counts_after_restart(&store, &accounts, &ledger).await,
            (150, 150)
        );
    }

    /// The coordinator is cancelled while its decision is in flight. When the
    /// decision lands the restart commits the transaction on both datasets;
    /// when it never lands the restart aborts it on both.
    #[tokio::test]
    async fn a_cancelled_transaction_with_data_files_commits_on_both_or_neither() {
        for delivered in [true, false] {
            let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
            let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
            let (catalog, accounts, ledger) = two_datasets(&store).await;
            faults.arm(Op::Create, is_decision, Fault::Hold);
            let tables = [Arc::clone(&accounts.table), Arc::clone(&ledger.table)];
            let coordinator =
                tokio::spawn(async move { commit_across(&tables, 101, 150).await.map(|_| ()) });
            let held = faults.wait_held(None).await;
            coordinator.abort();
            assert!(coordinator.await.is_err(), "the coordinator was cancelled");
            if delivered {
                faults.deliver(held).await.expect("the decision lands");
            }
            drop(catalog);
            let expected = if delivered { (150, 150) } else { (100, 100) };
            assert_eq!(
                counts_after_restart(&store, &accounts, &ledger).await,
                expected,
                "decision delivered: {delivered}"
            );
        }
    }

    async fn insert(
        ctx: &SessionContext,
        name: &str,
        first: i64,
        last: i64,
    ) -> datafusion::error::Result<()> {
        ctx.sql(&format!(
            "INSERT INTO {name} SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"
        ))
        .await?
        .collect()
        .await
        .map(|_| ())
    }

    async fn count(ctx: &SessionContext, name: &str) -> datafusion::error::Result<i64> {
        let batches = ctx
            .sql(&format!("SELECT count(*) FROM {name}"))
            .await?
            .collect()
            .await?;
        Ok(batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count")
            .value(0))
    }

    fn dataset_head(catalog: &ObjectNativeCatalog, dataset: &str) -> Path {
        catalog
            .dataset_log(dataset)
            .expect("a dataset log")
            .join("head")
    }

    /// Polls `condition` every 20 ms for up to 15 s.
    async fn eventually<F, Fut>(what: &str, mut condition: F)
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while std::time::Instant::now() < deadline {
            if condition().await {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("{what} within 15 s");
    }

    async fn rows(ctx: &SessionContext) -> Vec<(i64, i64)> {
        ctx.sql("SELECT id, v FROM orders ORDER BY id")
            .await
            .expect("query rows")
            .collect()
            .await
            .expect("read rows")
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("ids");
                let values = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("values");
                (0..batch.num_rows())
                    .map(|row| (ids.value(row), values.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    async fn overwrite_with_lost_response(landed: bool, inline: bool, resolve: bool, last: i64) {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = Arc::new(catalog(&store).await);
        let shared: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let mut placed = place_with_config(
            &store,
            &shared,
            "orders",
            true,
            None,
            false,
            VortexConfig {
                inline_max_rows: if inline { 1000 } else { 0 },
                inline_max_bytes: if inline { 1_000_000 } else { 0 },
                ..VortexConfig::default()
            },
        )
        .await;
        placed
            .ctx
            .sql("INSERT OVERWRITE orders SELECT value AS id, value * 10 AS v FROM generate_series(1, 10)")
            .await
            .expect("plan original overwrite")
            .collect()
            .await
            .expect("original rows");
        assert_eq!(
            count(&placed.ctx, "orders").await.expect("warm the view"),
            10
        );
        let input = placed
            .ctx
            .sql(&format!(
                "SELECT value AS id, value * 10 AS v FROM generate_series(101, {last})"
            ))
            .await
            .expect("replacement rows")
            .execute_stream()
            .await
            .expect("replacement stream");
        let prepared = placed
            .table
            .begin_overwrite(input, 1)
            .await
            .expect("prepare overwrite");
        let replacement = prepared.new_snapshot_id().to_string();
        let mut reopens = native.reopen_watch("orders").expect("reopen requests");
        let head = dataset_head(&native, "orders");
        let cas_head = head.clone();
        faults.arm(Op::Cas, move |path: &Path| path == &cas_head, Fault::Stall);
        let write = tokio::spawn(async move {
            prepared.apply_owned_txn().await?;
            Ok::<_, cayenne::catalog::CatalogError>(prepared)
        });
        let request =
            tokio::time::timeout(std::time::Duration::from_secs(15), faults.wait_held(None))
                .await
                .expect("the overwrite attempts a head CAS");
        let get_head = head.clone();
        faults.fail_while(Op::Get, move |path: &Path| path == &get_head);
        if landed {
            faults.deliver(request).await.expect("the overwrite lands");
        } else {
            let retry_head = head.clone();
            faults.fail_while(Op::Cas, move |path: &Path| path == &retry_head);
        }
        faults.drop_response(request).expect("the response is lost");
        eventually("the log reads its state back", || async {
            native.is_reading_back("orders")
        })
        .await;
        if resolve {
            faults.clear_rules();
        }
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(70), write)
            .await
            .expect("the overwrite resolves")
            .expect("the write task");
        let reported_success = match outcome {
            Ok(prepared) => {
                assert!(
                    resolve && landed,
                    "only an overwrite known to have landed may publish"
                );
                prepared.finish().await.expect("publish the overwrite");
                true
            }
            Err(error) => {
                eprintln!(
                    "RESULT overwrite landed={landed}, inline={inline}, resolve={resolve}: {error}"
                );
                false
            }
        };
        if !resolve {
            let refused = count(&placed.ctx, "orders")
                .await
                .expect_err("an unresolved overwrite refuses queries")
                .to_string();
            assert!(
                refused.contains("writes and queries are refused until the dataset reloads"),
                "{refused}"
            );
            let refused = insert(&placed.ctx, "orders", 201, 201)
                .await
                .expect_err("an unresolved overwrite refuses writes")
                .to_string();
            assert!(
                refused.contains("writes and queries are refused until the dataset reloads"),
                "{refused}"
            );
            faults.clear_rules();
            tokio::time::timeout(std::time::Duration::from_secs(30), reopens.changed())
                .await
                .expect("the dataset asks to reload once its log serves reads")
                .expect("the log is open");
            placed = place(&store, &shared, "orders", false, Some(placed.data_url)).await;
        }
        let current = shared
            .get_table("orders")
            .await
            .expect("committed metadata");
        assert_eq!(current.current_snapshot_id == replacement, landed);
        let row_count = if landed { (last - 100).max(0) } else { 10 };
        let inline_rows: i64 = shared
            .get_inlined_data(placed.table.table_id())
            .await
            .expect("inline storage")
            .iter()
            .map(|data| data.record_count)
            .sum();
        let file_rows: i64 = shared
            .get_snapshot_files(placed.table.table_id(), &current.current_snapshot_id)
            .await
            .expect("file storage")
            .iter()
            .map(|file| file.row_count)
            .sum();
        assert_eq!(
            inline_rows,
            if inline { row_count } else { 0 },
            "exercise the intended inline path"
        );
        assert_eq!(
            file_rows,
            if inline { 0 } else { row_count },
            "exercise the intended file path"
        );
        let expected: Vec<(i64, i64)> = if landed { 101..=last } else { 1..=10 }
            .map(|id| (id, id * 10))
            .collect();
        let served = rows(&placed.ctx).await;
        eprintln!(
            "RESULT overwrite landed={landed}, inline={inline}, resolve={resolve} serves {served:?}"
        );
        assert_eq!(
            served, expected,
            "landed={landed}, inline={inline}: recovered rows"
        );
        assert_eq!(
            count(&placed.ctx, "orders")
                .await
                .expect("optimizer row count"),
            row_count
        );
        assert_eq!(
            reported_success,
            resolve && landed,
            "only a known committed overwrite succeeds"
        );
        let reopened: Arc<dyn MetadataCatalog> = Arc::new(catalog(&store).await);
        let restarted = place(&store, &reopened, "orders", false, Some(placed.data_url)).await;
        assert_eq!(
            rows(&restarted.ctx).await,
            expected,
            "a restart serves the same rows"
        );
    }

    #[tokio::test]
    async fn an_overwrite_whose_commit_response_is_lost_serves_its_durable_outcome() {
        for inline in [false, true] {
            for landed in [true, false] {
                overwrite_with_lost_response(landed, inline, true, 105).await;
            }
            overwrite_with_lost_response(true, inline, true, 100).await;
        }
    }

    /// A delete that empties one file and keeps five rows of another, so its
    /// commit takes the first file out and writes a vector for the second,
    /// whose commit lands, or does not, with its response lost while the head
    /// cannot be read. The delete is not acknowledged, and the table refuses
    /// queries until it reloads, then serves what the store holds.
    async fn file_removing_delete_with_lost_response(landed: bool) {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = Arc::new(catalog(&store).await);
        let shared: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let placed = place_with_config(
            &store,
            &shared,
            "orders",
            true,
            None,
            false,
            VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                // Each insert stays its own file.
                compaction_trigger_files: 1_000,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        )
        .await;
        insert(&placed.ctx, "orders", 1, 10)
            .await
            .expect("first file");
        insert(&placed.ctx, "orders", 11, 20)
            .await
            .expect("second file");
        let before: Vec<(i64, i64)> = (1..=20).map(|id| (id, id * 10)).collect();
        assert_eq!(rows(&placed.ctx).await, before);
        let mut reopens = native.reopen_watch("orders").expect("reopen requests");
        let head = dataset_head(&native, "orders");
        let cas_head = head.clone();
        faults.arm(Op::Cas, move |path: &Path| path == &cas_head, Fault::Stall);
        let ctx = placed.ctx.clone();
        let delete = tokio::spawn(async move {
            ctx.sql("DELETE FROM orders WHERE id <= 15")
                .await?
                .collect()
                .await
        });
        let request =
            tokio::time::timeout(std::time::Duration::from_secs(15), faults.wait_held(None))
                .await
                .expect("the delete attempts a head CAS");
        let get_head = head.clone();
        faults.fail_while(Op::Get, move |path: &Path| path == &get_head);
        if landed {
            faults.deliver(request).await.expect("the delete lands");
        } else {
            let retry_head = head.clone();
            faults.fail_while(Op::Cas, move |path: &Path| path == &retry_head);
        }
        faults.drop_response(request).expect("the response is lost");
        let deleted = tokio::time::timeout(std::time::Duration::from_secs(70), delete)
            .await
            .expect("the delete resolves")
            .expect("the delete task");
        deleted.expect_err("a delete whose outcome is unknown is not acknowledged");
        let refused = count(&placed.ctx, "orders")
            .await
            .expect_err("a delete whose outcome is unknown refuses queries")
            .to_string();
        assert!(
            refused.contains("writes and queries are refused until the dataset reloads"),
            "{refused}"
        );
        faults.clear_rules();
        tokio::time::timeout(std::time::Duration::from_secs(30), reopens.changed())
            .await
            .expect("the dataset asks to reload once its log serves reads")
            .expect("the log is open");
        let placed = place(&store, &shared, "orders", false, Some(placed.data_url)).await;
        let after: Vec<(i64, i64)> = (16..=20).map(|id| (id, id * 10)).collect();
        let expected = if landed { after } else { before };
        assert_eq!(rows(&placed.ctx).await, expected, "landed: {landed}");
    }

    #[tokio::test]
    async fn a_file_removing_delete_whose_outcome_is_unknown_refuses_queries_until_reload() {
        tokio::join!(
            file_removing_delete_with_lost_response(true),
            file_removing_delete_with_lost_response(false),
        );
    }

    #[tokio::test]
    async fn an_overwrite_whose_commit_response_is_lost_and_unreadable_refuses_work_until_reload() {
        tokio::join!(
            overwrite_with_lost_response(true, false, false, 105),
            overwrite_with_lost_response(true, true, false, 105),
            overwrite_with_lost_response(false, false, false, 105),
            overwrite_with_lost_response(false, true, false, 105),
        );
    }

    /// A commit whose outcome stays unknown after its retries, because its
    /// head CAS landed with the response lost and every read of the head fails:
    /// the write is not acknowledged, the dataset accepts nothing meanwhile, and
    /// once the head is readable again it reopens its log in the background,
    /// finds the commit landed, and resumes with all of the write's rows.
    #[tokio::test]
    async fn an_unknown_outcome_reopens_in_the_background_and_resumes() {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = catalog(&store).await;
        let catalog_handle = Arc::new(native);
        let shared: Arc<dyn MetadataCatalog> =
            Arc::clone(&catalog_handle) as Arc<dyn MetadataCatalog>;
        let placed = place(&store, &shared, "orders", true, None).await;
        insert(&placed.ctx, "orders", 1, 1000)
            .await
            .expect("first write");
        assert_eq!(count(&placed.ctx, "orders").await.expect("count"), 1000);

        let head = dataset_head(&catalog_handle, "orders");
        let cas_head = head.clone();
        faults.arm(
            Op::Cas,
            move |path: &Path| path == &cas_head,
            Fault::DropResponse,
        );
        let get_head = head.clone();
        faults.fail_while(Op::Get, move |path: &Path| path == &get_head);
        // The write waits to learn its outcome until the dataset has read its
        // state back; the dataset accepts no change meanwhile.
        let mut write = Box::pin(insert(&placed.ctx, "orders", 1001, 3000));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !catalog_handle.is_reading_back("orders") {
            assert!(
                std::time::Instant::now() < deadline,
                "the dataset reads its state back within 15 s"
            );
            tokio::select! {
                outcome = &mut write => panic!("the write returned before its outcome was known: {outcome:?}"),
                () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
            }
        }
        // A table that asks to be reopened meanwhile is not, until the log
        // has read its state back: the reopened table must see the outcome.
        let table_id = placed.table.table_id().to_string();
        let reopens = catalog_handle
            .reopen_watch("orders")
            .expect("the dataset's log follows reopen requests");
        assert!(
            catalog_handle
                .reopen_table_once_readable(&table_id)
                .await
                .is_err(),
            "no reopen while the log cannot read its state back"
        );
        assert!(
            !reopens.has_changed().expect("the log is open"),
            "nothing is asked while the log reads its state back"
        );

        faults.clear_rules();
        // Whole or absent, as checked below: the lost response may be any of
        // the write's commits.
        let _outcome = tokio::time::timeout(std::time::Duration::from_secs(70), write)
            .await
            .expect("the write learns its outcome");
        catalog_handle
            .reopen_table_once_readable(&table_id)
            .await
            .expect("the reopen is asked for once the log serves reads");
        assert!(
            reopens.has_changed().expect("the log is open"),
            "the reopen is asked for once the log serves reads"
        );
        eventually("the dataset accepts writes again", || async {
            insert(&placed.ctx, "orders", 3001, 3100).await.is_ok()
        })
        .await;
        // The write was not acknowledged: after the resume its rows are all
        // there (its commit landed) or none are (it did not), never part, and
        // a staged write that never committed is not rolled forward.
        let resumed = keyed_totals(&placed.ctx, "orders").await;
        assert!(
            resumed == vec![3100, 3100, sum_v(1, 3100, 0)]
                || resumed == vec![1100, 1100, sum_v(1, 1000, 0) + sum_v(3001, 3100, 0)],
            "the write whose outcome was unknown is whole or absent after the resume: {resumed:?}"
        );

        // A restart from the store alone sees the same rows.
        let data_url = placed.data_url.clone();
        drop((placed, shared, catalog_handle));
        let reopened: Arc<dyn MetadataCatalog> = Arc::new(catalog(&store).await);
        let placed = place(&store, &reopened, "orders", false, Some(data_url)).await;
        assert_eq!(keyed_totals(&placed.ctx, "orders").await, resumed);
        eprintln!("RESULT unknown-outcome append after the resume: {resumed:?}");
    }

    /// A change the dataset's state refuses (a bug in the catalog's own checks)
    /// stops that dataset until restart with an error that names it and the
    /// fix; another dataset keeps working.
    #[tokio::test]
    async fn a_refused_change_stops_only_that_dataset() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let native = Arc::new(catalog(&store).await);
        let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let orders = place(&store, &catalog, "orders", true, None).await;
        let audit = place(&store, &catalog, "audit", true, None).await;
        insert(&orders.ctx, "orders", 1, 100).await.expect("orders");
        insert(&audit.ctx, "audit", 1, 100).await.expect("audit");

        let refused = native
            .commit_change_the_state_refuses("orders")
            .await
            .expect_err("the state refuses the change");
        let text = "Dataset 'orders' (cayenne) stopped accepting changes until Spice restarts, because its state refused a change, which is a bug; queries return an error until then. Restart Spice to reload the dataset from its saved state, and report the issue at https://github.com/spiceai/spiceai/issues. Cause: ";
        assert!(
            refused.to_string().contains(text),
            "unexpected error: {refused}"
        );
        let later = insert(&orders.ctx, "orders", 101, 200)
            .await
            .expect_err("the stopped dataset accepts no change");
        assert!(
            later.to_string().contains(
                "Dataset 'orders' (cayenne) stopped accepting changes until Spice restarts"
            ),
            "unexpected error: {later}"
        );
        insert(&audit.ctx, "audit", 101, 200)
            .await
            .expect("another dataset keeps accepting changes");
        assert_eq!(count(&audit.ctx, "audit").await.expect("count"), 200);
    }

    /// Another instance took the dataset's log over: this instance's next
    /// commit is fenced, its writes stop with the fenced text, and its reads
    /// keep returning the committed rows, without its refused change.
    #[tokio::test]
    async fn a_fenced_dataset_stops_writing_and_keeps_reading() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let first: Arc<dyn MetadataCatalog> = Arc::new(catalog(&store).await);
        let placed = place(&store, &first, "orders", true, None).await;
        insert(&placed.ctx, "orders", 1, 1000)
            .await
            .expect("first write");

        // A second instance opens the same location and takes every log over.
        let second: Arc<dyn MetadataCatalog> = Arc::new(catalog(&store).await);
        let successor = place(
            &store,
            &second,
            "orders",
            false,
            Some(placed.data_url.clone()),
        )
        .await;

        let fenced = insert(&placed.ctx, "orders", 1001, 2000)
            .await
            .expect_err("the fenced instance's write is not saved");
        assert!(
            fenced.to_string().contains(
                "Dataset 'orders' (cayenne) is now written by another instance. This instance keeps serving queries, and takes over again if that instance stops. The change was not saved"
            ),
            "unexpected error: {fenced}"
        );
        assert_eq!(
            count(&placed.ctx, "orders")
                .await
                .expect("the fenced instance still reads"),
            1000,
            "the fenced instance reads the committed rows, not its refused write"
        );
        insert(&successor.ctx, "orders", 1001, 1500)
            .await
            .expect("the new writer writes");
        assert_eq!(count(&successor.ctx, "orders").await.expect("count"), 1500);
        assert_eq!(
            count(&placed.ctx, "orders")
                .await
                .expect("the fenced instance reads"),
            1500,
            "the fenced instance follows the new writer's commits"
        );
    }

    /// Arms the dataset's head so the next commit lands with its response lost
    /// and every read of the head fails, leaving the outcome unknown.
    fn lose_the_next_commit_response(faults: &FaultStore, head: &Path) {
        let cas_head = head.clone();
        faults.arm(
            Op::Cas,
            move |path: &Path| path == &cas_head,
            Fault::DropResponse,
        );
        let get_head = head.clone();
        faults.fail_while(Op::Get, move |path: &Path| path == &get_head);
    }

    /// Whether the dataset `name` is reading its state back after a commit whose
    /// outcome is unknown, during which its reads wait. Asked of the catalog,
    /// not through the table, whose write in flight holds its scans.
    fn reading_back(catalog: &dyn MetadataCatalog, name: &str) -> bool {
        catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("an object-native catalog")
            .is_reading_back(name)
    }

    async fn scalars(ctx: &SessionContext, sql: &str) -> datafusion::error::Result<Vec<i64>> {
        let batches = ctx.sql(sql).await?.collect().await?;
        let batch = &batches[0];
        Ok((0..batch.num_columns())
            .map(|column| {
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("an Int64 column")
                    .value(0)
            })
            .collect())
    }

    async fn upsert(
        ctx: &SessionContext,
        name: &str,
        first: i64,
        last: i64,
        offset: i64,
    ) -> datafusion::error::Result<()> {
        ctx.sql(&format!(
            "INSERT INTO {name} SELECT value AS id, value * 10 + {offset} AS v FROM generate_series({first}, {last})"
        ))
        .await?
        .collect()
        .await
        .map(|_| ())
    }

    /// `SELECT count(*), count(DISTINCT id), sum(v)` once the dataset reads.
    async fn keyed_totals(ctx: &SessionContext, name: &str) -> Vec<i64> {
        let sql = format!("SELECT count(*), count(DISTINCT id), sum(v) FROM {name}");
        let mut last = None;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while std::time::Instant::now() < deadline {
            match scalars(ctx, &sql).await {
                Ok(values) => return values,
                Err(error) => last = Some(error.to_string()),
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("the dataset reads within 15 s: {last:?}");
    }

    fn sum_v(first: i64, last: i64, offset: i64) -> i64 {
        (first..=last).map(|id| id * 10 + offset).sum()
    }

    /// The writer whose commit response is lost is told the outcome is unknown
    /// and to check before retrying, not that the change failed.
    #[tokio::test]
    async fn a_write_whose_commit_outcome_is_unknown_says_so() {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = Arc::new(catalog(&store).await);
        let shared: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let placed = place(&store, &shared, "orders", true, None).await;
        insert(&placed.ctx, "orders", 1, 100)
            .await
            .expect("first write");
        lose_the_next_commit_response(&faults, &dataset_head(&native, "orders"));
        let failed = insert(&placed.ctx, "orders", 101, 200)
            .await
            .expect_err("the write is not acknowledged")
            .to_string();
        assert!(
            failed.contains(
                "The outcome of this change to dataset 'orders' (cayenne) is unknown: Spice could not confirm whether it was saved, so check whether its rows are visible before retrying it. The dataset accepts no change until it has read its state back, which it retries in the background."
            ),
            "unexpected error: {failed}"
        );
        faults.clear_rules();
    }

    /// A refresh that appends after the largest `id` it holds: an append whose
    /// commit landed with its response lost is not appended again after the
    /// resume, because the cursor is read back from the committed rows.
    #[tokio::test]
    async fn a_refresh_append_whose_commit_response_is_lost_does_not_duplicate_rows_after_the_resume()
     {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = Arc::new(catalog(&store).await);
        let shared: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let placed = place(&store, &shared, "events", true, None).await;
        insert(&placed.ctx, "events", 1, 1000)
            .await
            .expect("first refresh");
        lose_the_next_commit_response(&faults, &dataset_head(&native, "events"));
        // The second refresh waits to learn its outcome until the dataset has
        // read its state back.
        let mut write = Box::pin(insert(&placed.ctx, "events", 1001, 2000));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !native.is_reading_back("events") {
            assert!(
                std::time::Instant::now() < deadline,
                "the dataset reads its state back within 15 s"
            );
            tokio::select! {
                outcome = &mut write => panic!("the write returned before its outcome was known: {outcome:?}"),
                () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
            }
        }
        faults.clear_rules();
        let _outcome = tokio::time::timeout(std::time::Duration::from_secs(70), write)
            .await
            .expect("the second refresh learns its outcome");
        // The next refresh: its cursor is the committed state's largest id.
        let cursor = keyed_totals_max(&placed.ctx, "events").await;
        assert_eq!(cursor, 2000, "the append whose response was lost committed");
        eventually("the refresh appends after the cursor", || async {
            insert(&placed.ctx, "events", cursor + 1, 3000)
                .await
                .is_ok()
        })
        .await;
        assert_eq!(
            keyed_totals(&placed.ctx, "events").await,
            vec![3000, 3000, sum_v(1, 3000, 0)],
            "every source row once"
        );
    }

    /// An append writes each data file once, at its final key, and commits it
    /// by naming it, whatever happens to its commit (the `nth` commit of the
    /// write lost after landing, or failed before): it is whole or absent once
    /// the dataset reads its state back, the caller's retry of what is missing
    /// writes new keys, no key is written twice, nothing is staged or copied, and
    /// the orphan sweep then leaves no data file that no commit names. Returns
    /// whether the fault fired.
    async fn append_with_a_lost_commit_writes_each_key_once(nth: usize, landed: bool) -> bool {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = Arc::new(catalog(&store).await);
        let shared: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let placed = place(&store, &shared, "events", true, None).await;
        insert(&placed.ctx, "events", 1, 1000)
            .await
            .expect("first append");
        let armed = lose_the_nth_commit(&faults, &dataset_head(&native, "events"), nth, landed);
        let writer = {
            let ctx = placed.ctx.clone();
            tokio::spawn(async move { insert(&ctx, "events", 1001, 2000).await })
        };
        let fired = Arc::clone(&armed);
        eventually("the fault fires or the append returns", || async {
            fired.load(std::sync::atomic::Ordering::SeqCst) || writer.is_finished()
        })
        .await;
        if fired.load(std::sync::atomic::Ordering::SeqCst) {
            eventually("the dataset reads its state back", || async {
                reading_back(native.as_ref(), "events") || writer.is_finished()
            })
            .await;
        }
        faults.clear_rules();
        let outcome = writer.await.expect("join the append");
        let fired = armed.load(std::sync::atomic::Ordering::SeqCst);

        // The caller retries what it cannot see committed.
        let committed = keyed_totals_max(&placed.ctx, "events").await;
        assert!(
            committed == 1000 || committed == 2000,
            "nth={nth} landed={landed}: the append is whole or absent: max id {committed}"
        );
        if outcome.is_ok() {
            assert_eq!(
                committed, 2000,
                "nth={nth} landed={landed}: an acknowledged append is visible"
            );
        }
        eventually("the dataset accepts the retry", || async {
            insert(&placed.ctx, "events", committed + 1, 3000)
                .await
                .is_ok()
        })
        .await;
        assert_eq!(
            keyed_totals(&placed.ctx, "events").await,
            vec![3000, 3000, sum_v(1, 3000, 0)],
            "nth={nth} landed={landed}: every row once"
        );

        let log = faults.log();
        let copies = log.iter().filter(|applied| applied.op == Op::Copy).count();
        assert_eq!(
            copies, 0,
            "nth={nth} landed={landed}: data files were copied"
        );
        let staged: Vec<String> = log
            .iter()
            .filter(|applied| applied.path.as_ref().contains("/_staging/"))
            .map(|applied| format!("{:?} {}", applied.op, applied.path))
            .collect();
        assert!(
            staged.is_empty(),
            "nth={nth} landed={landed}: requests into a staging directory: {staged:?}"
        );
        let mut written: std::collections::BTreeMap<String, usize> =
            std::collections::BTreeMap::new();
        for applied in log.iter().filter(|applied| {
            applied.result.is_ok()
                && matches!(applied.op, Op::Put | Op::Create | Op::MultipartComplete)
                && applied.path.as_ref().ends_with(".vortex")
        }) {
            *written.entry(applied.path.to_string()).or_default() += 1;
        }
        let twice: Vec<&String> = written
            .iter()
            .filter(|(_, writes)| **writes > 1)
            .map(|(key, _)| key)
            .collect();
        assert!(
            twice.is_empty(),
            "nth={nth} landed={landed}: data keys written more than once: {twice:?}"
        );
        assert!(
            written.len() >= 3,
            "nth={nth} landed={landed}: each append wrote its files: {written:?}"
        );

        // The orphan sweep takes what the lost append left if it never
        // committed, and nothing a commit names.
        placed.table.set_orphan_age_floor(std::time::Duration::ZERO);
        let mut swept = None;
        for _ in 0..100 {
            let report = placed
                .table
                .sweep_orphan_files_now()
                .await
                .expect("the orphan sweep");
            if report.skipped.is_none() {
                swept = Some(report);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let swept = swept.expect("the orphan sweep runs once the outcome is resolved");
        // What it retired, the retirement sweep deletes.
        placed.table.reclaim_retired_snapshots_now().await;
        let table_id = placed.table.table_id().to_string();
        let data_prefix = placed
            .data_url
            .strip_prefix("s3://bucket/")
            .expect("a data url in the bucket")
            .to_string();
        let named: std::collections::BTreeSet<String> = shared
            .get_all_snapshot_files(&table_id)
            .await
            .expect("the manifest")
            .into_iter()
            .map(|file| {
                // A placed table's rows name their files relative to its flat
                // directory.
                format!("{data_prefix}/{table_id}/{}", file.file_path)
            })
            .collect();
        let stored: std::collections::BTreeSet<String> =
            futures::TryStreamExt::try_collect::<Vec<_>>(
                store.list(Some(&Path::from(data_prefix.as_str()))),
            )
            .await
            .expect("list the dataset")
            .into_iter()
            .map(|meta| meta.location.to_string())
            .filter(|key| key.ends_with(".vortex"))
            .collect();
        assert_eq!(
            stored, named,
            "nth={nth} landed={landed}: after the orphan sweep the stored data files are the named ones (it retired {:?})",
            swept.retired
        );
        assert_eq!(
            keyed_totals(&placed.ctx, "events").await,
            vec![3000, 3000, sum_v(1, 3000, 0)],
            "nth={nth} landed={landed}: the orphan sweep changed no row"
        );
        fired
    }

    #[tokio::test]
    async fn an_append_whose_commit_is_lost_and_retried_writes_each_key_once() {
        let mut fired = 0;
        for nth in 1..=3 {
            for landed in [true, false] {
                fired +=
                    usize::from(append_with_a_lost_commit_writes_each_key_once(nth, landed).await);
            }
        }
        assert!(fired > 0, "at least one commit of the append was lost");
    }

    async fn keyed_totals_max(ctx: &SessionContext, name: &str) -> i64 {
        let sql = format!("SELECT max(id) FROM {name}");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            if let Ok(values) = scalars(ctx, &sql).await {
                return values[0];
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the dataset reads within 15 s"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Arms the `nth` commit on `head` from now (1-based) to land with its
    /// response lost (`landed`) or to fail before it lands, with every read of
    /// the head failing meanwhile; returns whether it fired.
    fn lose_the_nth_commit(
        faults: &FaultStore,
        head: &Path,
        nth: usize,
        landed: bool,
    ) -> Arc<std::sync::atomic::AtomicBool> {
        let seen = std::sync::atomic::AtomicUsize::new(0);
        lose_a_commit(faults, head, landed, move |_| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == nth
        })
    }

    /// Arms the first commit on `head` that `select` picks (asked of each one
    /// in turn) to land with its response lost (`landed`) or to fail before it
    /// lands, with every read of the head failing meanwhile; returns whether it
    /// fired.
    fn lose_a_commit(
        faults: &FaultStore,
        head: &Path,
        landed: bool,
        select: impl Fn(&object_store::PutPayload) -> bool + Send + Sync + 'static,
    ) -> Arc<std::sync::atomic::AtomicBool> {
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cas_head = head.clone();
        let get_head = head.clone();
        let fired_flag = Arc::clone(&fired);
        faults.arm_put(
            Op::Cas,
            move |path: &Path, payload: &object_store::PutPayload| {
                let matches = path == &cas_head && select(payload);
                if matches {
                    fired_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                matches
            },
            if landed {
                Fault::DropResponse
            } else {
                Fault::Fail
            },
        );
        let gate = Arc::clone(&fired);
        faults.fail_while(Op::Get, move |path: &Path| {
            path == &get_head && gate.load(std::sync::atomic::Ordering::SeqCst)
        });
        fired
    }

    /// A keyed upsert one of whose commits has an unknown outcome (the `nth`
    /// commit of the write, landed or not): once the dataset reads its state back
    /// in the background it serves one row per key, with the upsert's values
    /// for every key or for none, keeps upserting and compacting, and serves
    /// exactly what a restart from the store serves. Returns whether the fault
    /// fired.
    async fn keyed_upsert_after_a_background_reopen(nth: usize, landed: bool) -> bool {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = Arc::new(catalog(&store).await);
        let shared: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let placed = place_with_key(&store, &shared, "accounts", true, None, true).await;
        upsert(&placed.ctx, "accounts", 1, 100, 0)
            .await
            .expect("first upsert");
        let armed = lose_the_nth_commit(&faults, &dataset_head(&native, "accounts"), nth, landed);
        // The upsert may wait for the dataset to read its state back, which it
        // can do once the store answers again: restore the store as soon as the
        // fault has fired, or the upsert has returned without it.
        let writer = {
            let ctx = placed.ctx.clone();
            tokio::spawn(async move { upsert(&ctx, "accounts", 1, 100, 1).await })
        };
        let fired = Arc::clone(&armed);
        eventually("the fault fires or the upsert returns", || async {
            fired.load(std::sync::atomic::Ordering::SeqCst) || writer.is_finished()
        })
        .await;
        // Keep the store failing until the dataset has given up on the commit
        // and reads its state back in the background.
        if fired.load(std::sync::atomic::Ordering::SeqCst) {
            eventually("the dataset reads its state back", || async {
                reading_back(native.as_ref(), "accounts") || writer.is_finished()
            })
            .await;
        }
        faults.clear_rules();
        let outcome = writer.await.expect("join the upsert");
        let fired = armed.load(std::sync::atomic::Ordering::SeqCst);
        eventually("the dataset accepts upserts again", || async {
            upsert(&placed.ctx, "accounts", 101, 101, 0).await.is_ok()
        })
        .await;
        let totals = keyed_totals(&placed.ctx, "accounts").await;
        let (old, new) = (sum_v(1, 100, 0) + 1010, sum_v(1, 100, 1) + 1010);
        assert!(
            totals == vec![101, 101, old] || totals == vec![101, 101, new],
            "nth={nth} landed={landed}: one row per key, all of the upsert or none of it: {totals:?}"
        );
        if outcome.is_ok() {
            assert_eq!(
                totals,
                vec![101, 101, new],
                "nth={nth} landed={landed}: an acknowledged upsert is visible"
            );
        }

        upsert(&placed.ctx, "accounts", 1, 50, 2)
            .await
            .expect("an upsert after the resume");
        let after = keyed_totals(&placed.ctx, "accounts").await;
        let _ = placed
            .table
            .compact_current_snapshot_small_files()
            .await
            .expect("compaction");
        placed
            .table
            .drain_in_flight_maintenance()
            .await
            .expect("drain");
        assert_eq!(
            keyed_totals(&placed.ctx, "accounts").await,
            after,
            "nth={nth} landed={landed}: after compaction"
        );
        let data_url = placed.data_url.clone();
        drop((placed, shared, native));
        let reopened: Arc<dyn MetadataCatalog> = Arc::new(catalog(&store).await);
        let placed = place(&store, &reopened, "accounts", false, Some(data_url)).await;
        assert_eq!(
            keyed_totals(&placed.ctx, "accounts").await,
            after,
            "nth={nth} landed={landed}: a restart from the store serves what the resumed instance served"
        );
        fired
    }

    #[tokio::test]
    async fn a_keyed_upsert_whose_commit_landed_unconfirmed_serves_what_the_store_holds_after_a_background_reopen()
     {
        // The upsert commits once: its scans of the table commit nothing.
        assert!(
            keyed_upsert_after_a_background_reopen(1, true).await,
            "the upsert's commit lost its response"
        );
    }

    #[tokio::test]
    async fn a_keyed_upsert_whose_commit_did_not_land_serves_what_the_store_holds_after_a_background_reopen()
     {
        // The upsert commits once: its scans of the table commit nothing.
        assert!(
            keyed_upsert_after_a_background_reopen(1, false).await,
            "the upsert's commit failed unconfirmed"
        );
    }

    /// Runs a rewrite of `facts` (5000 rows in five files), of the whole table
    /// (`whole`) or of its small files, with the fault `arm` sets on the
    /// dataset's head, restores the store once the fault has fired and the
    /// dataset reads its state back (or the rewrite returned without it), then
    /// appends 2000 more rows in four acknowledged appends, which a compaction
    /// rewrites when `compacts` and nothing rewrites otherwise. Every
    /// row is there once, and a restart from the store serves the same rows.
    /// Returns whether the fault fired.
    async fn appends_after_a_rewrite_with_an_unknown_outcome(
        inner: Arc<dyn ObjectStore>,
        whole: bool,
        arm: impl FnOnce(&FaultStore, &Path) -> Arc<std::sync::atomic::AtomicBool>,
        compacts: bool,
        what: &str,
    ) -> bool {
        let faults = Arc::new(FaultStore::new(inner));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = Arc::new(catalog(&store).await);
        let shared: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let placed =
            place_with_config(&store, &shared, "facts", true, None, false, compactable()).await;
        // Held, so the five files stay small and the rewrite below is the first.
        let held = placed.table.hold_compaction().await;
        for i in 0..5 {
            insert(&placed.ctx, "facts", i * 1000 + 1, (i + 1) * 1000)
                .await
                .expect("append");
        }
        drop(held);
        let armed = arm(&faults, &dataset_head(&native, "facts"));
        // A small-file pass declines while the appends' maintenance is still in
        // flight, so it is retried until it rewrites or the fault fires.
        let rewrite = {
            let table = Arc::clone(&placed.table);
            let fired = Arc::clone(&armed);
            tokio::spawn(async move {
                let mut attempts = 0;
                loop {
                    let rewritten = if whole {
                        table.force_full_compaction().await
                    } else {
                        table.compact_current_snapshot_small_files().await
                    };
                    attempts += 1;
                    if !matches!(rewritten, Ok(false))
                        || fired.load(std::sync::atomic::Ordering::SeqCst)
                        || attempts == 50
                    {
                        return rewritten;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            })
        };
        eventually("the fault fires or the rewrite returns", || async {
            armed.load(std::sync::atomic::Ordering::SeqCst) || rewrite.is_finished()
        })
        .await;
        // The rewrite may wait for the dataset to read its state back, which it
        // can do once the store answers again.
        if armed.load(std::sync::atomic::Ordering::SeqCst) {
            eventually("the dataset reads its state back", || async {
                reading_back(native.as_ref(), "facts") || rewrite.is_finished()
            })
            .await;
        }
        faults.clear_rules();
        let _ = rewrite.await.expect("join the rewrite");
        let held = if compacts {
            None
        } else {
            Some(placed.table.hold_compaction().await)
        };
        // The current snapshot and the files it names. A compaction replaces
        // the snapshot, or, committed in place on this table with no primary
        // key, keeps it and takes files out of it; an append only adds files.
        let current = || async {
            let snapshot = shared
                .get_table("facts")
                .await
                .expect("the dataset reads")
                .current_snapshot_id;
            let files: std::collections::BTreeSet<String> = shared
                .get_snapshot_files(placed.table.table_id(), &snapshot)
                .await
                .expect("the snapshot's files")
                .into_iter()
                .map(|file| file.file_path)
                .collect();
            (snapshot, files)
        };
        eventually("the dataset accepts appends again", || async {
            insert(&placed.ctx, "facts", 5001, 5500).await.is_ok()
        })
        .await;
        let (before_appends, mut seen) = current().await;
        for first in [5501, 6001, 6501] {
            insert(&placed.ctx, "facts", first, first + 499)
                .await
                .expect("an acknowledged append");
            seen.extend(current().await.1);
        }
        let expected = vec![7000, 7000, sum_v(1, 7000, 0)];
        assert_eq!(
            keyed_totals(&placed.ctx, "facts").await,
            expected,
            "{what}: after the resume"
        );
        if let Some(held) = held {
            // Closed to maintenance before the hold is released, so nothing
            // rewrites the appends before the restart.
            let mut quiesce = std::pin::pin!(placed.table.quiesce());
            let _ = futures::poll!(quiesce.as_mut());
            drop(held);
            quiesce.await;
        } else {
            placed
                .table
                .drain_in_flight_maintenance()
                .await
                .expect("drain");
            placed.table.quiesce().await;
        }
        assert_eq!(
            keyed_totals(&placed.ctx, "facts").await,
            expected,
            "{what}: after maintenance"
        );
        let (after, files) = current().await;
        let compacted = after != before_appends || !seen.is_subset(&files);
        let data_url = placed.data_url.clone();
        drop((placed, shared, native));
        let reopened: Arc<dyn MetadataCatalog> = Arc::new(catalog(&store).await);
        let placed = place(&store, &reopened, "facts", false, Some(data_url)).await;
        assert_eq!(
            keyed_totals(&placed.ctx, "facts").await,
            expected,
            "{what}: after a restart"
        );
        assert_eq!(
            compacted, compacts,
            "{what}: a compaction rewrote the appends"
        );
        armed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// A whole-table rewrite one of whose commits has an unknown outcome (the
    /// `nth` of the pass, landed or not) keeps every row.
    #[tokio::test]
    async fn appends_after_a_compaction_with_an_unknown_outcome_keep_every_row() {
        let mut fired = 0;
        for landed in [true, false] {
            for nth in 1..=3 {
                fired += usize::from(
                    appends_after_a_rewrite_with_an_unknown_outcome(
                        Arc::new(InMemory::new()),
                        true,
                        |faults, head| lose_the_nth_commit(faults, head, nth, landed),
                        true,
                        &format!("nth={nth} landed={landed}"),
                    )
                    .await,
                );
            }
        }
        assert!(
            fired >= 2,
            "the compaction's commits lost their outcome ({fired} fired)"
        );
    }

    /// Whether a head write's newest record sets a table's current snapshot,
    /// as a whole-table rewrite's own commit does.
    fn sets_the_current_snapshot(payload: &object_store::PutPayload) -> bool {
        newest_record_has(payload, |kind| {
            matches!(kind, cayenne_metastore_actions::Kind::SetCurrentSnapshot(_))
        })
    }

    /// Whether a head write's newest record commits a small-file rewrite: it
    /// sets the current snapshot, or replaces files in place, as a pass over
    /// a table with no primary key in this location does.
    fn commits_a_small_file_rewrite(payload: &object_store::PutPayload) -> bool {
        newest_record_has(payload, |kind| {
            matches!(
                kind,
                cayenne_metastore_actions::Kind::SetCurrentSnapshot(_)
                    | cayenne_metastore_actions::Kind::ReplaceFiles(_)
            )
        })
    }

    /// Whether a head write's newest record holds an action `wanted` accepts.
    fn newest_record_has(
        payload: &object_store::PutPayload,
        wanted: impl Fn(&cayenne_metastore_actions::Kind) -> bool,
    ) -> bool {
        use prost::Message;
        let head = object_store_occ::headlog::Head::decode(payload.as_ref().concat().as_slice())
            .expect("a head");
        head.window.last().is_some_and(|newest| {
            record_actions(&newest.encoded)
                .iter()
                .any(|action| action.kind.as_ref().is_some_and(&wanted))
        })
    }

    /// A rewrite, of the whole table or of its small files, whose own commit,
    /// the one that makes its output current (in place, for a small-file pass
    /// over this table with no primary key), has an unknown outcome (landed or
    /// not) keeps every row, with and without a compaction of the appends that
    /// follow it, in memory and in a local directory.
    #[rstest::rstest]
    #[tokio::test]
    async fn appends_after_a_rewrite_whose_own_commit_has_an_unknown_outcome_keep_every_row(
        #[values(false, true)] local: bool,
        #[values(true, false)] whole: bool,
        #[values(true, false)] landed: bool,
        #[values(true, false)] compacts: bool,
    ) {
        let directory = tempfile::tempdir().expect("a directory");
        let inner: Arc<dyn ObjectStore> = if local {
            Arc::new(
                object_store_occ::LocalConditionalPut::new_durable(directory.path())
                    .expect("a local store"),
            )
        } else {
            Arc::new(InMemory::new())
        };
        let what = format!("local={local} whole={whole} landed={landed} compacts={compacts}");
        assert!(
            appends_after_a_rewrite_with_an_unknown_outcome(
                inner,
                whole,
                |faults, head| {
                    if whole {
                        lose_a_commit(faults, head, landed, sets_the_current_snapshot)
                    } else {
                        lose_a_commit(faults, head, landed, commits_a_small_file_rewrite)
                    }
                },
                compacts,
                &what,
            )
            .await,
            "{what}: the rewrite's commit lost its outcome"
        );
    }

    /// A transaction across datasets whose `Resolve` on one dataset fails with
    /// its outcome unknown: the dataset reopens its log in the background and
    /// resolves the transaction there from its decision, as an open does, so it
    /// shows the transaction's rows and accepts upserts again.
    #[tokio::test]
    async fn a_transaction_left_prepared_in_a_log_reopened_in_the_background_is_resolved() {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let (catalog, accounts, ledger) = two_datasets(&store).await;
        let native = catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("an object-native catalog");
        let accounts_head = dataset_head(native, "accounts");
        faults.arm(Op::Create, is_decision, Fault::Hold);
        let tables = [Arc::clone(&accounts.table), Arc::clone(&ledger.table)];
        let coordinator =
            tokio::spawn(async move { commit_across(&tables, 101, 150).await.map(|_| ()) });
        let held = faults.wait_held(None).await;
        // Both are prepared; the decision is about to land. The `Resolve` on
        // `accounts` then fails before it lands, and its outcome stays unknown.
        let fired = lose_the_nth_commit(&faults, &accounts_head, 1, false);
        faults.deliver(held).await.expect("the decision lands");
        faults.respond(held).expect("the coordinator hears it");
        eventually("the `Resolve` on accounts fails unconfirmed", || async {
            fired.load(std::sync::atomic::Ordering::SeqCst)
        })
        .await;
        eventually("accounts reads its state back", || async {
            reading_back(native, "accounts")
        })
        .await;
        faults.clear_rules();
        let _ = coordinator.await.expect("the coordinator finishes");
        eventually("accounts accepts upserts again", || async {
            upsert(&accounts.ctx, "accounts", 1000, 1000, 0)
                .await
                .is_ok()
        })
        .await;
        assert_eq!(count(&accounts.ctx, "accounts").await.expect("count"), 151);
        assert_eq!(count(&ledger.ctx, "ledger").await.expect("count"), 150);
    }

    /// A transaction across datasets whose `Prepare` on one dataset lands with
    /// its response lost: the coordinator cannot learn the vote and aborts.
    /// The dataset's log finds its `Prepare` landed when it reads its state
    /// back, and must still resolve the transaction from its decision, or its
    /// reservation refuses every later write.
    #[tokio::test]
    async fn a_prepare_that_landed_unconfirmed_is_resolved_from_the_decision() {
        prepare_landed_unconfirmed_is_resolved(false).await;
    }

    /// As above, with the recovery's first read of the decision failing: the
    /// recovery retries until it resolves the transaction.
    #[tokio::test]
    async fn a_prepare_that_landed_unconfirmed_is_resolved_after_a_failed_decision_read() {
        prepare_landed_unconfirmed_is_resolved(true).await;
    }

    /// As above, with every read of the decision failing for a while: one
    /// recovery retries, with its growing wait, rather than a new one starting
    /// at each failure. A single recovery makes about ten attempts in 2 s
    /// (waits of 10 ms doubling to 640 ms); recoveries that multiply make far
    /// more.
    #[tokio::test]
    async fn failed_decision_reads_are_retried_by_one_recovery() {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let (catalog, accounts, ledger) = two_datasets(&store).await;
        let native = catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("an object-native catalog");
        let accounts_head = dataset_head(native, "accounts");
        let fired = lose_the_nth_commit(&faults, &accounts_head, 1, true);
        let tables = [Arc::clone(&accounts.table), Arc::clone(&ledger.table)];
        let outcome = commit_across(&tables, 101, 150).await;
        assert!(
            fired.load(std::sync::atomic::Ordering::SeqCst) && outcome.is_err(),
            "the `Prepare` on accounts landed unconfirmed"
        );
        faults.clear_rules();
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&reads);
        faults.fail_while(Op::Get, move |path: &Path| {
            let hit = is_decision(path);
            if hit {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            hit
        });
        let failed_decision_reads = || reads.load(std::sync::atomic::Ordering::SeqCst);
        eventually("the recovery reads the decision", || async {
            failed_decision_reads() > 0
        })
        .await;
        let first = failed_decision_reads();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let attempts = failed_decision_reads() - first;
        assert!(
            (1..=15).contains(&attempts),
            "{attempts} decision reads in 2 s: the recovery retries alone, with its growing wait"
        );
        faults.clear_rules();
        eventually("accounts reads its state back", || async {
            !reading_back(native, "accounts")
        })
        .await;
    }

    async fn prepare_landed_unconfirmed_is_resolved(fail_one_decision_read: bool) {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let (catalog, accounts, ledger) = two_datasets(&store).await;
        let native = catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("an object-native catalog");
        let accounts_head = dataset_head(native, "accounts");
        let fired = lose_the_nth_commit(&faults, &accounts_head, 1, true);
        let tables = [Arc::clone(&accounts.table), Arc::clone(&ledger.table)];
        let outcome = commit_across(&tables, 101, 150).await;
        assert!(
            fired.load(std::sync::atomic::Ordering::SeqCst),
            "the `Prepare` on accounts landed unconfirmed"
        );
        assert!(
            outcome.is_err(),
            "a transaction whose vote is unknown is not reported committed"
        );
        faults.clear_rules();
        let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        if fail_one_decision_read {
            let failed_flag = Arc::clone(&failed);
            faults.arm(
                Op::Get,
                move |path: &Path| {
                    let hit = is_decision(path);
                    if hit {
                        failed_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    hit
                },
                Fault::Fail,
            );
        }
        eventually("accounts reads its state back", || async {
            !reading_back(native, "accounts")
        })
        .await;
        // Both tables asked to be reopened, as the runtime does once the log
        // serves reads: a new provider over the same catalog.
        let reopened = place_with_key(
            &store,
            &catalog,
            "accounts",
            false,
            Some(accounts.data_url.clone()),
            true,
        )
        .await;
        let ledger = place_with_key(
            &store,
            &catalog,
            "ledger",
            false,
            Some(ledger.data_url.clone()),
            true,
        )
        .await;
        eventually("accounts accepts upserts again", || async {
            upsert(&reopened.ctx, "accounts", 1000, 1000, 0)
                .await
                .is_ok()
        })
        .await;
        assert_eq!(count(&reopened.ctx, "accounts").await.expect("count"), 101);
        assert_eq!(count(&ledger.ctx, "ledger").await.expect("count"), 100);
        assert_eq!(
            counts_after_restart(&store, &reopened, &ledger).await,
            (101, 100),
            "a restart serves what the running instance does"
        );
        assert_eq!(
            failed.load(std::sync::atomic::Ordering::SeqCst),
            fail_one_decision_read,
            "a decision read failed exactly when the test asked"
        );
    }
    /// An append whose commit lands with its response lost reads its outcome
    /// back once the log has read its state back, and publishes its rows: the
    /// write succeeds and the table serves them. A refresh that reads its
    /// cursor from the table then appends the next batch, not that one again,
    /// and a restart reads every id once. The refresh's cursor query before
    /// the write leaves the table a cached view of its rows, which is what the
    /// write must bring up to date.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_append_whose_commit_landed_unconfirmed_is_published_and_not_appended_again() {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let native = Arc::new(catalog(&store).await);
        let shared: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let placed = place(&store, &shared, "orders", true, None).await;
        let head = dataset_head(&native, "orders");
        insert(&placed.ctx, "orders", 1, 10).await.expect("batch 0");
        // A refresh reads its cursor before each write.
        assert_eq!(count(&placed.ctx, "orders").await.expect("cursor"), 10);

        let data_head = head.clone();
        faults.arm_put(
            Op::Cas,
            move |path: &Path, payload: &object_store::PutPayload| {
                path == &data_head
                    && payload
                        .iter()
                        .flat_map(|bytes| bytes.windows(b".vortex".len()))
                        .any(|window| window == b".vortex")
            },
            Fault::Stall,
        );
        let ctx = placed.ctx.clone();
        let write = tokio::spawn(async move { insert(&ctx, "orders", 11, 20).await });
        let request = faults.wait_held(None).await;
        let get_head = head.clone();
        faults.fail_while(Op::Get, move |path: &Path| path == &get_head);
        faults.deliver(request).await.expect("the commit lands");
        faults.drop_response(request).expect("its response is lost");
        eventually("the log reads its state back", || async {
            native.is_reading_back("orders")
        })
        .await;

        faults.clear_rules();
        tokio::time::timeout(std::time::Duration::from_secs(70), write)
            .await
            .expect("the write learns its outcome")
            .expect("the write task")
            .expect("a write whose commit landed succeeds once its outcome is read back");
        assert_eq!(
            count(&placed.ctx, "orders").await.expect("count"),
            20,
            "the table serves the rows whose commit landed"
        );
        // The refresh resumes from the rows it reads.
        let cursor = count(&placed.ctx, "orders").await.expect("cursor") / 10;
        assert_eq!(cursor, 2, "the refresh plans the next batch");
        insert(&placed.ctx, "orders", cursor * 10 + 1, cursor * 10 + 10)
            .await
            .expect("the next batch");

        let reopened: Arc<dyn MetadataCatalog> = Arc::new(catalog(&store).await);
        let restarted = place(
            &store,
            &reopened,
            "orders",
            false,
            Some(placed.data_url.clone()),
        )
        .await;
        let batches = restarted
            .ctx
            .sql("SELECT count(*) AS n, count(DISTINCT id) AS d FROM orders")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("scan");
        let value = |column: usize| {
            batches[0]
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("a count")
                .value(0)
        };
        assert_eq!(
            (value(0), value(1)),
            (30, 30),
            "a restart reads every id once"
        );
    }

    /// The `unknown-outcome` model family's traces (`cayenne-metastore-model`,
    /// `unknown_outcome.rs`) replayed through a real table on an object-native
    /// location. A refresh plans each batch from a query of the table and
    /// appends it; a commit's response is lost after it landed, or before, with
    /// the request held to land later or never; the log recovers once the head
    /// is readable again.
    ///
    /// The driver steps the design (`wait` mode) beside the real calls and
    /// checks after every action: while the model reads its state back, a
    /// query of the table waits rather than answer; otherwise the table holds
    /// exactly the model's committed batches, each as often as the model
    /// committed it. A control's FAIL witness is stepped through the control
    /// too, which must break its property, while the real table, which is the
    /// design, keeps every guarantee: where the control takes a step the design
    /// does not allow (a query answering during the read-back), the real query
    /// must wait, and the replay ends there.
    mod unknown_outcome_replay {
        use super::*;
        use cayenne_metastore_model::{
            UnknownOutcomeAction as Action, UnknownOutcomeProtocol as Protocol,
            UnknownOutcomeState as State,
        };

        const ROWS_PER_BATCH: i64 = 10;
        const BATCHES: usize = 2;

        #[derive(serde::Deserialize)]
        struct Trace {
            kind: String,
            run: String,
            actions: Vec<String>,
            #[serde(default)]
            status: String,
            #[serde(default)]
            property: String,
        }

        fn traces(text: &str) -> Vec<Trace> {
            text.lines()
                .filter(|line| !line.trim().is_empty())
                .map(|line| serde_json::from_str(line).expect("driver JSON"))
                .collect()
        }

        fn action(name: &str) -> Action {
            match name {
                "Plan" => Action::Plan,
                "Commit" => Action::Commit,
                "CommitLostLanded" => Action::CommitLostLanded,
                "CommitLostInFlight" => Action::CommitLostInFlight,
                "Deliver" => Action::Deliver,
                "Drop" => Action::Drop,
                "Recover" => Action::Recover,
                "Learn" => Action::Learn,
                "ReadBack" => Action::ReadBack,
                "TakeOver" => Action::TakeOver,
                "Reload" => Action::Reload,
                other => panic!("an action the replay does not map: {other}"),
            }
        }

        fn step(model: &Protocol, state: &State, action: &Action) -> Option<State> {
            model.step(state, action)
        }

        /// The ids the table holds after `batches`.
        fn expected_ids(batches: &[u8]) -> Vec<i64> {
            let mut ids: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    let first = i64::from(*batch) * ROWS_PER_BATCH + 1;
                    first..first + ROWS_PER_BATCH
                })
                .collect();
            ids.sort_unstable();
            ids
        }

        async fn ids(ctx: &SessionContext) -> datafusion::error::Result<Vec<i64>> {
            let batches = ctx
                .sql("SELECT id FROM orders ORDER BY id")
                .await?
                .collect()
                .await?;
            Ok(batches
                .iter()
                .flat_map(|batch| {
                    let column = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("id is Int64");
                    (0..batch.num_rows())
                        .map(|i| column.value(i))
                        .collect::<Vec<_>>()
                })
                .collect())
        }

        /// The names of the data files `bytes` names.
        fn data_files(bytes: &[u8]) -> std::collections::BTreeSet<Vec<u8>> {
            const EXTENSION: &[u8] = b".vortex";
            bytes
                .windows(EXTENSION.len())
                .enumerate()
                .filter(|(_, window)| *window == EXTENSION)
                .map(|(end, _)| {
                    let stem = bytes[..end]
                        .iter()
                        .rev()
                        .take_while(|byte| byte.is_ascii_alphanumeric() || **byte == b'_')
                        .count();
                    bytes[end - stem..end].to_vec()
                })
                .collect()
        }

        /// The head write that carries the next data commit: it names a data
        /// file no head named before. The head repeats its recent records, and
        /// a table opened again commits a change of its own before its first
        /// data commit, so naming a file is not enough.
        fn carries_new_data(
            head: &Path,
            known: std::collections::BTreeSet<Vec<u8>>,
        ) -> impl Fn(&Path, &object_store::PutPayload) -> bool + Send + Sync + 'static {
            let head = head.clone();
            move |path, payload| {
                path == &head && !data_files(&bytes::Bytes::from(payload.clone())).is_subset(&known)
            }
        }

        /// Longer than a trace takes, so the only renewal after the first is
        /// the one an unknown outcome asks for.
        const LEASE: std::time::Duration = std::time::Duration::from_mins(2);

        fn is_lease(path: &Path) -> bool {
            path.as_ref().contains("/leases/")
        }

        struct Real {
            faults: Arc<FaultStore>,
            native: Arc<ObjectNativeCatalog>,
            placed: Placed,
            /// Whether the dataset is written under a writer lease, whose
            /// takeover follows the read-back.
            leased: bool,
            head: Path,
            held: Option<u64>,
            /// The last request held, so the next hold waits for a newer one.
            last_held: Option<u64>,
            /// The write whose commit's outcome is unknown: it waits to learn
            /// it, and returns once the log has read its state back.
            pending: Option<tokio::task::JoinHandle<datafusion::error::Result<()>>>,
        }

        impl Real {
            async fn new(leased: bool) -> Self {
                let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
                let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
                let mut config = fast();
                if leased {
                    config.access = Access::Leased(LeaseSettings {
                        duration: LEASE,
                        identity: Some("a"),
                        process: Some("a-1"),
                    });
                    // A query waits at most 2 s in a check; a write waits for
                    // the takeover however long the trace holds it back.
                    config.read_back_wait = std::time::Duration::from_secs(20);
                }
                let native = ObjectNativeCatalog::open_or_create_at_with_config(
                    Arc::clone(&store),
                    Path::from(CATALOG),
                    LOCATION,
                    config,
                )
                .await
                .expect("open the catalog");
                native.init().await.expect("init");
                let native = Arc::new(native);
                let shared: Arc<dyn MetadataCatalog> =
                    Arc::clone(&native) as Arc<dyn MetadataCatalog>;
                let placed = place(&store, &shared, "orders", true, None).await;
                let head = dataset_head(&native, "orders");
                Self {
                    leased,
                    faults,
                    native,
                    placed,
                    head,
                    held: None,
                    last_held: None,
                    pending: None,
                }
            }

            async fn insert_batch(&self, batch: u8) -> datafusion::error::Result<()> {
                let first = i64::from(batch) * ROWS_PER_BATCH + 1;
                insert(
                    &self.placed.ctx,
                    "orders",
                    first,
                    first + ROWS_PER_BATCH - 1,
                )
                .await
            }

            /// Start writing `batch` and hold its data commit's head write,
            /// then fail every read of the head, so the commit's outcome cannot
            /// be learned. Returns the held request.
            async fn hold_commit(&mut self, batch: u8) -> u64 {
                if self.leased {
                    // The takeover waits for `TakeOver`.
                    self.faults.gate_reads(is_lease);
                }
                let known = self
                    .faults
                    .log()
                    .into_iter()
                    .filter(|request| request.path == self.head)
                    .filter_map(|request| request.payload)
                    .flat_map(|payload| data_files(&bytes::Bytes::from(payload)))
                    .collect();
                self.faults
                    .arm_put(Op::Cas, carries_new_data(&self.head, known), Fault::Stall);
                let ctx = self.placed.ctx.clone();
                let first = i64::from(batch) * ROWS_PER_BATCH + 1;
                self.pending = Some(tokio::spawn(async move {
                    insert(&ctx, "orders", first, first + ROWS_PER_BATCH - 1).await
                }));
                let held = self.faults.wait_held(self.last_held).await;
                self.last_held = Some(held);
                self.fail_head_reads();
                held
            }

            /// Wait until the log is reading its state back.
            async fn until_reading_back(&self) -> Result<(), String> {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
                while !self.native.is_reading_back("orders") {
                    if self
                        .pending
                        .as_ref()
                        .is_some_and(tokio::task::JoinHandle::is_finished)
                    {
                        return Err("the write returned before its outcome was known".into());
                    }
                    if std::time::Instant::now() > deadline {
                        return Err("the log did not stop within 15 s".into());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                Ok(())
            }

            async fn head_generation(&self) -> u64 {
                let log = self.native.dataset_log("orders").expect("a dataset log");
                object_store_occ::headlog::head_generation(self.faults.as_ref(), &log)
                    .await
                    .expect("read the head")
                    .expect("a head")
            }

            fn fail_head_reads(&self) {
                let head = self.head.clone();
                self.faults
                    .fail_while(Op::Get, move |path: &Path| path == &head);
            }

            /// Drive `action`, with `planned` the batch the model planned,
            /// `lands` whether the model has a delivered copy land, and
            /// `landed` whether a write that learns its outcome committed.
            async fn drive(
                &mut self,
                action: &Action,
                planned: Option<u8>,
                lands: bool,
                landed: bool,
            ) -> Result<(), String> {
                match action {
                    Action::Plan => {
                        let ids = ids(&self.placed.ctx)
                            .await
                            .map_err(|error| format!("the cursor query failed: {error}"))?;
                        let cursor = u8::try_from(
                            ids.len() / usize::try_from(ROWS_PER_BATCH).expect("a small batch"),
                        )
                        .expect("a small cursor");
                        if Some(cursor) != planned {
                            return Err(format!(
                                "the refresh would plan batch {cursor}, the model {planned:?}"
                            ));
                        }
                    }
                    Action::Commit => {
                        let batch = planned.expect("a planned batch");
                        self.insert_batch(batch)
                            .await
                            .map_err(|error| format!("the commit failed: {error}"))?;
                    }
                    Action::CommitLostLanded => {
                        let held = self.hold_commit(planned.expect("a planned batch")).await;
                        self.faults
                            .deliver(held)
                            .await
                            .map_err(|error| format!("land the commit: {error}"))?;
                        self.faults
                            .drop_response(held)
                            .map_err(|error| format!("drop the response: {error}"))?;
                        self.until_reading_back().await?;
                    }
                    Action::CommitLostInFlight => {
                        let held = self.hold_commit(planned.expect("a planned batch")).await;
                        self.faults
                            .drop_response(held)
                            .map_err(|error| format!("drop the response: {error}"))?;
                        self.until_reading_back().await?;
                        self.held = Some(held);
                    }
                    Action::Deliver => {
                        let held = self.held.take().expect("a held request");
                        // It lands, or fails its condition, as the model says.
                        let outcome = self.faults.deliver(held).await;
                        if outcome.is_ok() != lands {
                            return Err(format!(
                                "the late copy {} where the model has it {}: {outcome:?}",
                                if outcome.is_ok() {
                                    "landed"
                                } else {
                                    "was refused"
                                },
                                if lands { "land" } else { "refused" },
                            ));
                        }
                    }
                    Action::Drop => {
                        self.held = None;
                    }
                    Action::Recover => {
                        self.faults.clear_rules();
                        let deadline =
                            std::time::Instant::now() + std::time::Duration::from_secs(15);
                        while self.native.is_reading_back("orders") {
                            if std::time::Instant::now() > deadline {
                                return Err(
                                    "the log did not read its state back within 15 s".into()
                                );
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        }
                    }
                    Action::Learn => {
                        // The write learns its outcome once the log has read its
                        // state back: it publishes a commit that landed and
                        // discards one that did not. The rows checked next say
                        // which it took.
                        let pending = self.pending.take().expect("a pending write");
                        let outcome =
                            tokio::time::timeout(std::time::Duration::from_secs(30), pending)
                                .await
                                .map_err(|_| "the write did not learn its outcome within 30 s")?
                                .expect("the write task");
                        // An acknowledged write is stored. One that is not
                        // says its outcome is unknown, whether or not it is.
                        let honest = match &outcome {
                            Ok(()) => landed,
                            Err(error) => error.to_string().contains("is unknown"),
                        };
                        if !honest {
                            return Err(format!(
                                "the write reports {outcome:?}, and the model has its commit {}",
                                if landed { "landed" } else { "absent" }
                            ));
                        }
                    }
                    Action::ReadBack => {
                        self.faults.clear_rules();
                        // The log asks its lease to renew once it has read the
                        // head, and the renewal is held at the lease.
                        tokio::time::timeout(
                            std::time::Duration::from_secs(15),
                            self.faults.wait_gated(1),
                        )
                        .await
                        .map_err(|_| "no renewal was asked for within 15 s")?;
                    }
                    Action::TakeOver => {
                        let before = self.head_generation().await;
                        self.faults.open_reads();
                        let deadline =
                            std::time::Instant::now() + std::time::Duration::from_secs(15);
                        while self.native.is_reading_back("orders")
                            || self.head_generation().await == before
                        {
                            if std::time::Instant::now() > deadline {
                                return Err("the lease did not take the log over in 15 s".into());
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        }
                    }
                    Action::Reload => {
                        let store: Arc<dyn ObjectStore> =
                            Arc::clone(&self.faults) as Arc<dyn ObjectStore>;
                        let shared: Arc<dyn MetadataCatalog> =
                            Arc::clone(&self.native) as Arc<dyn MetadataCatalog>;
                        let data_url = self.placed.data_url.clone();
                        self.placed = place(&store, &shared, "orders", false, Some(data_url)).await;
                    }
                }
                Ok(())
            }

            /// The real table against the design's `state`: a query answers
            /// exactly what the model's table published, and never the rows of
            /// a commit whose outcome is unknown. A write that is waiting to
            /// learn its outcome may learn it, and publish, as soon as the log
            /// has read its state back, so then the table may also hold what
            /// the design publishes once it learns. During the read-back a
            /// query may also wait, for what it reads from the catalog.
            async fn check(&self, design: &Protocol, state: &State) -> Result<(), String> {
                let mut allowed = vec![expected_ids(state.published())];
                if let Some(learned) = design.step(state, &Action::Learn) {
                    allowed.push(expected_ids(learned.published()));
                }
                let answer =
                    tokio::time::timeout(std::time::Duration::from_secs(2), ids(&self.placed.ctx))
                        .await;
                match answer {
                    Err(_) if state.reading_back() || state.awaits_takeover() => Ok(()),
                    Err(_) => Err("a query waited with no read-back in progress".into()),
                    Ok(Err(error)) => Err(format!("the query failed: {error}")),
                    Ok(Ok(ids)) if allowed.contains(&ids) => Ok(()),
                    Ok(Ok(ids)) => Err(format!(
                        "the table holds {} rows ({:?}), the model published batches {:?}",
                        ids.len(),
                        ids.chunks(usize::try_from(ROWS_PER_BATCH).expect("a small batch"))
                            .map(|chunk| chunk[0] / ROWS_PER_BATCH)
                            .collect::<Vec<_>>(),
                        state.published()
                    )),
                }
            }
        }

        /// Replay `trace` through a real table and the design, and through
        /// `control` when it is a control's witness.
        async fn replay(trace: &Trace, control: Option<&Protocol>) -> Result<(), String> {
            let leased = trace.run.starts_with("unknown-outcome-lease");
            let design = Protocol::new(if leased { "lease" } else { "wait" }, BATCHES);
            let mut state = design.init();
            let mut controlled = control.map(Protocol::init);
            let mut real = Real::new(leased).await;
            for (i, name) in trace.actions.iter().enumerate() {
                let action = action(name);
                if let (Some(model), Some(at)) = (control, controlled.as_ref()) {
                    controlled = Some(step(model, at, &action).ok_or_else(|| {
                        format!("step {i} {name}: the control does not enable it")
                    })?);
                }
                let Some(next) = step(&design, &state, &action) else {
                    // A step only the control takes: the write learning its
                    // outcome from the catalog during the read-back. The real
                    // write is still waiting, which is the guarantee the
                    // control drops.
                    if control.is_none() {
                        return Err(format!("step {i} {name}: the design does not enable it"));
                    }
                    if !(matches!(action, Action::Learn)
                        && (state.reading_back() || state.awaits_takeover()))
                    {
                        return Err(format!(
                            "step {i} {name}: a control step the replay cannot drive"
                        ));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    if real
                        .pending
                        .as_ref()
                        .is_none_or(tokio::task::JoinHandle::is_finished)
                    {
                        return Err(format!(
                            "step {i}: the write returned while the log read its state back"
                        ));
                    }
                    return Ok(());
                };
                let lands = next.log().len() > state.log().len();
                let landed = next.published().len() > state.published().len();
                real.drive(&action, next.planned().or(state.planned()), lands, landed)
                    .await
                    .map_err(|error| format!("step {i} {name}: {error}"))?;
                state = next;
                real.check(&design, &state)
                    .await
                    .map_err(|error| format!("step {i} {name}: {error}"))?;
            }
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn the_design_traces_replay_through_a_real_table() {
            for (run, text) in [
                (
                    "unknown-outcome-wait-2-exhaust",
                    include_str!("traces/unknown-outcome.jsonl"),
                ),
                (
                    "unknown-outcome-lease-2-exhaust",
                    include_str!("traces/unknown-outcome-lease.jsonl"),
                ),
            ] {
                let traces = traces(text);
                assert!(!traces.is_empty(), "the trace file holds traces");
                for trace in &traces {
                    assert_eq!(trace.run, run);
                    if let Err(error) = replay(trace, None).await {
                        panic!("{} {:?}: {error}", trace.kind, trace.actions);
                    }
                }
            }
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn each_control_breaks_its_property_and_the_real_table_does_not() {
            for (mode, text) in [
                (
                    "stale-read",
                    include_str!("traces/unknown-outcome-stale-read.jsonl"),
                ),
                (
                    "no-fence",
                    include_str!("traces/unknown-outcome-no-fence.jsonl"),
                ),
                (
                    "lease-early-read",
                    include_str!("traces/unknown-outcome-lease-early-read.jsonl"),
                ),
                (
                    "lease-no-bump",
                    include_str!("traces/unknown-outcome-lease-no-bump.jsonl"),
                ),
                (
                    "lease-stale-takeover",
                    include_str!("traces/unknown-outcome-lease-stale-takeover.jsonl"),
                ),
            ] {
                let control = Protocol::new(mode, BATCHES);
                let witnesses: Vec<Trace> = traces(text)
                    .into_iter()
                    .filter(|trace| trace.status == "FAIL")
                    .collect();
                assert!(!witnesses.is_empty(), "{mode}: a FAIL witness");
                for trace in &witnesses {
                    // The control breaks the property at the witness's end.
                    let mut state = control.init();
                    for name in &trace.actions {
                        state = step(&control, &state, &action(name))
                            .unwrap_or_else(|| panic!("{mode}: {name} is not enabled"));
                    }
                    assert_eq!(
                        control.keeps(&state, &trace.property),
                        Some(false),
                        "{mode}: the witness breaks '{}'",
                        trace.property
                    );
                    if let Err(error) = replay(trace, Some(&control)).await {
                        panic!("{mode} {:?}: {error}", trace.actions);
                    }
                }
            }
        }
    }
}

/// Publish snapshot `snapshot` of `table_id` as a protected snapshot at `sequence`.
fn protected_snapshot<'a>(
    table_id: &'a str,
    snapshot: &'a str,
    sequence: i64,
) -> cayenne::catalog::CatalogPublication<'a> {
    cayenne::catalog::CatalogPublication {
        table_id,
        snapshot_id: snapshot,
        snapshot_sequence: sequence,
        insert_sequence: None,
        delete_files: &[],
        insert_pk_bytes: &[],
        inline_tombstone: None,
        pending_durable_flips: &[],
        dirty_pk_bytes: std::borrow::Cow::Borrowed(&[]),
        files: &[],
        joins_current_snapshot: false,
        full_text_runs: &[],
        lookup_runs: &[],
    }
}

use crate::common::one_file;

/// `keys` without the table's blobs (`blobs/<id>`), and how many blobs there
/// were.
fn split_blob_keys(
    keys: std::collections::BTreeSet<String>,
) -> (std::collections::BTreeSet<String>, usize) {
    let (blobs, files): (std::collections::BTreeSet<String>, _) =
        keys.into_iter().partition(|key| key.starts_with("blobs/"));
    (files, blobs.len())
}

/// A retirement licenses deleting files only once it is committed. While the
/// change that takes a protected snapshot's file out of the live set is
/// buffered, the retired set is not answered; once committed it is, from
/// storage alone after a reopen too; forgetting it is one commit; and a dataset
/// log a successor fenced answers nothing once a commit to it was refused.
#[tokio::test]
async fn retired_files_are_answered_from_committed_state_only() {
    use cayenne::MetadataCatalog;
    let (_faults, store, catalog) = setup().await;
    let orders = create(&catalog, "orders").await;
    let first = uuid::Uuid::now_v7().to_string();
    let merged = uuid::Uuid::now_v7().to_string();
    let first_files = one_file(&orders, &first);
    let first_key = "part-0.vortex".to_string();
    catalog
        .commit_publications(&[cayenne::catalog::CatalogPublication {
            files: &first_files,
            ..protected_snapshot(&orders, &first, 5)
        }])
        .await
        .expect("publish a protected snapshot");
    assert_eq!(
        catalog.retired_files(&orders).await.expect("read"),
        Some(vec![])
    );

    assert_eq!(
        catalog
            .committed_file_keys(&orders)
            .await
            .expect("read committed keys")
            .map(split_blob_keys),
        Some((std::collections::BTreeSet::from([first_key.clone()]), 1)),
        "the authoritative key read includes live files, and the table's schema blob"
    );

    cayenne::catalog::with_deferred_commits(async {
        assert!(
            catalog
                .swap_protected_snapshots(&orders, std::slice::from_ref(&first), &merged, 6, None)
                .await
                .expect("merge"),
            "the merge replaces the protected snapshot"
        );
        assert_eq!(
            catalog
                .committed_file_keys(&orders)
                .await
                .expect("read committed keys"),
            None
        );
        assert_eq!(
            catalog.retired_files(&orders).await.expect("read"),
            None,
            "a buffered retirement licenses no delete"
        );
    })
    .await;
    assert_eq!(
        catalog.retired_files(&orders).await.expect("read"),
        None,
        "a retirement still buffered after its scope licenses no delete"
    );
    catalog
        .commit_pending_for(&orders)
        .await
        .expect("the acknowledgement point commits the merge");
    assert_eq!(
        catalog.retired_files(&orders).await.expect("read"),
        Some(vec![first_key.clone()])
    );

    assert_eq!(
        catalog
            .committed_file_keys(&orders)
            .await
            .expect("read committed keys")
            .map(split_blob_keys),
        Some((std::collections::BTreeSet::from([first_key.clone()]), 1)),
        "the authoritative key read includes retired files, and the table's schema blob"
    );

    // A successor reads the record from storage alone, and fences this catalog.
    let successor = ObjectNativeCatalog::open(Arc::clone(&store), Path::from(CATALOG))
        .await
        .expect("take over");
    assert_eq!(
        successor.retired_files(&orders).await.expect("read"),
        Some(vec![first_key.clone()]),
        "the retirement record survives a restart"
    );
    catalog
        .commit_publications(&[protected_snapshot(
            &orders,
            &uuid::Uuid::now_v7().to_string(),
            7,
        )])
        .await
        .expect_err("a fenced commit to the dataset's log is refused");
    assert_eq!(
        catalog.retired_files(&orders).await.expect("read"),
        None,
        "a fenced catalog licenses no delete"
    );

    assert!(
        successor
            .forget_retired_files(&orders, std::slice::from_ref(&first_key))
            .await
            .expect("forget")
    );
    assert_eq!(
        successor.retired_files(&orders).await.expect("read"),
        Some(vec![])
    );
    let reopened = ObjectNativeCatalog::open(Arc::clone(&store), Path::from(CATALOG))
        .await
        .expect("reopen");
    assert_eq!(
        reopened.retired_files(&orders).await.expect("read"),
        Some(vec![]),
        "the forget is committed"
    );
}

/// The commit number of the head of `dataset`'s log.
async fn dataset_head_commit(store: &Arc<dyn ObjectStore>, dataset: &str) -> u64 {
    let log = cayenne::metastore::object_native::dataset_log_at(
        Arc::clone(store),
        &Path::from(CATALOG),
        dataset,
    )
    .await
    .expect("read the registry")
    .expect("the dataset has a log");
    head_commit_at(store, log).await
}

async fn head_commit_at(store: &Arc<dyn ObjectStore>, log: Path) -> u64 {
    let (reader, _) = Reader::open(Arc::clone(store), log)
        .await
        .expect("open the head log");
    reader.state().head.commit
}

/// A statistics update uploads its blobs before taking the log's state, so
/// another change to the same table commits while the statistics blob's upload
/// is held, and the update then commits a record that names the uploaded blob.
#[tokio::test]
async fn a_commit_does_not_wait_for_a_statistics_blob_upload() {
    use cayenne::MetadataCatalog;
    use cayenne::metadata::TableStatistics;
    let (faults, store, catalog) = setup().await;
    let catalog = Arc::new(catalog);
    let orders = create(&catalog, "orders").await;
    let before = dataset_head_commit(&store, "orders").await;

    // Column statistics too large to carry in the record (8 KiB at most), so
    // they upload.
    let statistics_blob = vec![b's'; 64 * 1024];
    let ndv_sketches = b"ndv sketches uploaded alongside".to_vec();
    // Hold both blob uploads, so a commit waiting on either one shows. A rule
    // holds one request, so each blob gets its own. Each is created once under
    // the table's `blobs/`.
    let table_blobs = format!("/{orders}/blobs/");
    for _ in 0..2 {
        let table_blobs = table_blobs.clone();
        faults.arm(
            Op::Create,
            move |path| path.as_ref().contains(&table_blobs),
            Fault::Hold,
        );
    }
    let blob_keys = |keys: Option<std::collections::BTreeSet<String>>| {
        keys.expect("settled state")
            .into_iter()
            .filter(|key| key.starts_with("blobs/"))
            .collect::<std::collections::BTreeSet<_>>()
    };
    let schema_only = blob_keys(
        catalog
            .committed_file_keys(&orders)
            .await
            .expect("read committed keys"),
    );
    assert_eq!(schema_only.len(), 1, "the table's schema blob");
    let update = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let stats = TableStatistics {
            table_id: orders.clone(),
            statistics_blob: statistics_blob.clone(),
            num_rows: 7,
            num_rows_exact: true,
            ndv_sketches: Some(ndv_sketches.clone()),
            sketched_files: Vec::new(),
        };
        async move { catalog.upsert_table_statistics(&stats).await }
    });
    // `wait_held(after)` returns the lowest held id above `after`, so pass the last one.
    let mut held = Vec::new();
    for _ in 0..2 {
        held.push(
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                faults.wait_held(held.last().copied()),
            )
            .await
            .expect("both blob uploads start together, before the commit slot"),
        );
    }

    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        catalog.clear_table_statistics(&orders),
    )
    .await
    .expect("a commit does not wait for another writer's statistics blob upload")
    .expect("clear the statistics");
    assert_eq!(dataset_head_commit(&store, "orders").await, before + 1);
    let mut still_held = faults.held_ids();
    still_held.sort_unstable();
    assert_eq!(still_held, held, "both uploads are still held");
    // An upload no commit names yet counts as named, so the orphan sweep
    // never retires it, whatever its age.
    let while_held = blob_keys(
        catalog
            .committed_file_keys(&orders)
            .await
            .expect("read committed keys"),
    );
    assert_eq!(
        (while_held.len(), while_held.is_superset(&schema_only)),
        (3, true),
        "the schema blob and both held uploads: {while_held:?}"
    );
    assert!(
        catalog
            .get_table_statistics(&orders)
            .await
            .expect("read the statistics")
            .is_none(),
        "the cleared record is committed"
    );

    for id in held {
        faults.deliver(id).await.expect("the held blob lands");
        faults.respond(id).expect("release its response");
    }
    update
        .await
        .expect("the update task")
        .expect("the statistics update commits");

    assert_eq!(dataset_head_commit(&store, "orders").await, before + 2);
    let stored = catalog
        .get_table_statistics(&orders)
        .await
        .expect("read the statistics")
        .expect("the update's record");
    assert_eq!(stored.table_id, orders);
    assert_eq!(stored.statistics_blob, statistics_blob);
    assert_eq!(stored.ndv_sketches, Some(ndv_sketches));
    assert_eq!(stored.num_rows, 7);
    assert!(stored.num_rows_exact);
    // Once committed, the uploads are named by the state, not held.
    assert_eq!(
        blob_keys(
            catalog
                .committed_file_keys(&orders)
                .await
                .expect("read committed keys")
        ),
        while_held,
        "the schema, statistics and NDV blobs, live"
    );
}
