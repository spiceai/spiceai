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

//! A transaction across two datasets of the object-native catalog commits by
//! two-phase commit over their logs: both or neither, including when the
//! process stops before or after the decision. What no log needs afterwards is
//! removed, and nothing else: a finished transaction's records by whoever
//! finishes it, and the log of a dropped dataset or of a create that stopped
//! before the dataset was named once older than `reclaim_after`.

use std::sync::Arc;

use cayenne::{
    MetadataCatalog,
    catalog::CatalogPublication,
    metastore::object_native::{NativeCatalogConfig, ObjectNativeCatalog, dataset_log_at},
};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use object_store_occ::headlog::Reader;
use object_store_sim::{
    Op,
    fault::{Fault, FaultStore},
};

type Setup = (
    Arc<FaultStore>,
    Arc<dyn ObjectStore>,
    Arc<ObjectNativeCatalog>,
    String,
    String,
);

async fn setup() -> Setup {
    setup_with(NativeCatalogConfig::default()).await
}

/// A catalog whose transactions across datasets give up on a commit after
/// `deadline`.
async fn setup_with_deadline(deadline: std::time::Duration) -> Setup {
    setup_with(NativeCatalogConfig {
        transaction_deadline: deadline,
        ..NativeCatalogConfig::default()
    })
    .await
}

async fn setup_with(config: NativeCatalogConfig) -> Setup {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog =
        ObjectNativeCatalog::create_with_config(Arc::clone(&store), Path::from("catalog"), config)
            .await
            .expect("create the catalog");
    let orders = create(&catalog, "orders").await;
    let audit = create(&catalog, "audit").await;
    (faults, store, Arc::new(catalog), orders, audit)
}

async fn create(catalog: &ObjectNativeCatalog, name: &str) -> String {
    use cayenne::metadata::{CreateTableOptions, VortexConfig};
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
    ]));
    catalog
        .create_table(CreateTableOptions {
            table_name: name.to_string(),
            schema,
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: format!("s3://bucket/v1/datasets/{name}/data"),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect("create table")
}

/// The real catalog refuses an unplaced path before publishing a table.
#[tokio::test]
async fn an_object_native_table_refuses_an_unplaced_data_path() {
    use cayenne::metadata::{CreateTableOptions, VortexConfig};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::create(Arc::clone(&store), Path::from("catalog"))
        .await
        .expect("catalog");
    let error = catalog
        .create_table(CreateTableOptions {
            table_name: "orders".to_string(),
            schema: Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
            ])),
            primary_key: vec![],
            on_conflict: None,
            base_path: "/tmp/unplaced".to_string(),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .expect_err("unplaced data must be refused");
    assert_eq!(
        error.to_string(),
        "Invalid operation: Failed to load dataset 'orders' (cayenne): With `runtime.params.cayenne_vnext` enabled, its data must be in `runtime.state.location`. Remove `cayenne_file_path`, `cayenne_s3_zone_ids`, and `cayenne_datalake_location`, use a supported refresh mode (full, append, or changes), and set `runtime.state.location` to an S3 or local file location. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    );
    assert_eq!(
        catalog.list_table_names().await.expect("tables"),
        [] as [String; 0]
    );
}

/// Publish snapshot `snapshot` at `sequence` on `table_id`.
fn publication<'a>(table_id: &'a str, snapshot: &'a str, sequence: i64) -> CatalogPublication<'a> {
    CatalogPublication {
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

fn across<'a>(orders: &'a str, audit: &'a str) -> Vec<CatalogPublication<'a>> {
    vec![
        publication(orders, "orders-txn", 5),
        publication(audit, "audit-txn", 6),
    ]
}

use crate::common::one_file;

/// Each table's sequence for its transaction snapshot.
async fn published(catalog: &ObjectNativeCatalog, orders: &str, audit: &str) -> [Option<i64>; 2] {
    [
        catalog
            .get_snapshot_sequence(orders, "orders-txn")
            .await
            .expect("read orders"),
        catalog
            .get_snapshot_sequence(audit, "audit-txn")
            .await
            .expect("read audit"),
    ]
}

fn is_decision(path: &Path) -> bool {
    path.as_ref().ends_with("/decision")
}

/// Wait until no transaction's records remain, or fail after `timeout` with
/// what is left.
async fn records_removed(store: &Arc<dyn ObjectStore>, timeout: std::time::Duration) {
    let started = std::time::Instant::now();
    loop {
        let left = objects_under(store, "transactions").await;
        if left.is_empty() {
            return;
        }
        assert!(
            started.elapsed() < timeout,
            "the transaction's records are still there: {left:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// The error text of a transaction across `orders` and `audit`.
async fn failed_across(catalog: &ObjectNativeCatalog, orders: &str, audit: &str) -> String {
    catalog
        .commit_publications(&across(orders, audit))
        .await
        .expect_err("the transaction does not report a commit")
        .to_string()
}

/// Every object under `prefix`.
async fn objects_under(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<String> {
    use futures::TryStreamExt;
    let listed: Vec<_> = store
        .list(Some(&Path::from(prefix)))
        .try_collect()
        .await
        .expect("list objects");
    listed
        .into_iter()
        .map(|meta| meta.location.to_string())
        .collect()
}

/// Open the catalog, removing anything no log needs however recent it is.
async fn open_reclaiming(store: &Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
    ObjectNativeCatalog::open_with_config(
        Arc::clone(store),
        Path::from("catalog"),
        NativeCatalogConfig {
            reclaim_after: std::time::Duration::ZERO,
            ..NativeCatalogConfig::default()
        },
    )
    .await
    .expect("open the catalog")
}

/// The action names committed to `dataset`'s log, oldest first.
async fn actions(store: &Arc<dyn ObjectStore>, dataset: &str) -> Vec<&'static str> {
    use prost::Message;
    let log = dataset_log_at(Arc::clone(store), &Path::from("catalog"), dataset)
        .await
        .expect("read the registry")
        .expect("the dataset has a log");
    let (_, opened) = Reader::open(Arc::clone(store), log)
        .await
        .expect("open the log");
    let mut names = Vec::new();
    for entry in opened.records {
        for payload in object_store_occ::headlog::Group::decode(entry.record.payload)
            .expect("group")
            .payloads
        {
            names.extend(
                cayenne_metastore_actions::Record::decode(payload)
                    .expect("record")
                    .actions
                    .iter()
                    .map(cayenne_metastore_actions::Action::name),
            );
        }
    }
    names
}

#[tokio::test]
async fn a_transaction_across_two_datasets_commits_on_both_logs() {
    let (_faults, store, catalog, orders, audit) = setup().await;
    catalog
        .commit_publications(&across(&orders, &audit))
        .await
        .expect("commit across both datasets");
    assert_eq!(
        published(&catalog, &orders, &audit).await,
        [Some(5), Some(6)]
    );
    for dataset in ["orders", "audit"] {
        let names = actions(&store, dataset).await;
        assert_eq!(
            names[names.len() - 2..],
            ["Prepare", "Resolve"],
            "{dataset}'s log: {names:?}"
        );
    }
    // Both participants resolved it, so the coordinator removed its records.
    assert_eq!(
        objects_under(&store, "transactions").await,
        Vec::<String>::new()
    );
    drop(catalog);
    let reopened = ObjectNativeCatalog::open(Arc::clone(&store), Path::from("catalog"))
        .await
        .expect("reopen");
    assert_eq!(
        published(&reopened, &orders, &audit).await,
        [Some(5), Some(6)]
    );
}

/// The coordinator stops before recording its decision: the process that opens
/// the logs next has fenced it on both, so it aborts the transaction without
/// waiting for the deadline and removes its records. Neither dataset shows it,
/// and both accept changes again.
#[tokio::test]
async fn a_transaction_stopped_before_its_decision_aborts_when_the_catalog_reopens() {
    let (faults, store, catalog, orders, audit) = setup().await;
    faults.arm(Op::Create, is_decision, Fault::Hold);
    let coordinator = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let (orders, audit) = (orders.clone(), audit.clone());
        async move { catalog.commit_publications(&across(&orders, &audit)).await }
    });
    faults.wait_held(None).await;
    coordinator.abort();
    assert!(coordinator.await.is_err_and(|error| error.is_cancelled()));
    drop(catalog);
    faults.clear_rules();
    let reopened = ObjectNativeCatalog::open(Arc::clone(&store), Path::from("catalog"))
        .await
        .expect("reopen resolves the prepared transaction");
    assert_eq!(published(&reopened, &orders, &audit).await, [None, None]);
    assert_eq!(
        objects_under(&store, "transactions").await,
        Vec::<String>::new()
    );
    reopened
        .commit_publications(&[publication(&orders, "orders-later", 7)])
        .await
        .expect("orders accepts changes after the abort");
    reopened
        .commit_publications(&[publication(&audit, "audit-later", 8)])
        .await
        .expect("audit accepts changes after the abort");
}

/// The decision to commit lands, then the coordinator stops before resolving:
/// the next open finishes the commit on both datasets and removes the
/// transaction's records.
#[tokio::test]
async fn a_transaction_stopped_after_its_commit_decision_commits_when_the_catalog_reopens() {
    let (faults, store, catalog, orders, audit) = setup().await;
    faults.arm(Op::Create, is_decision, Fault::Hold);
    let coordinator = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let (orders, audit) = (orders.clone(), audit.clone());
        async move { catalog.commit_publications(&across(&orders, &audit)).await }
    });
    let held = faults.wait_held(None).await;
    faults.deliver(held).await.expect("the decision lands");
    coordinator.abort();
    assert!(coordinator.await.is_err_and(|error| error.is_cancelled()));
    drop(catalog);
    faults.clear_rules();
    let reopened = ObjectNativeCatalog::open(Arc::clone(&store), Path::from("catalog"))
        .await
        .expect("reopen resolves the prepared transaction");
    assert_eq!(
        published(&reopened, &orders, &audit).await,
        [Some(5), Some(6)]
    );
    assert_eq!(
        objects_under(&store, "transactions").await,
        Vec::<String>::new()
    );
}

/// Between a transaction's `Prepare` and `Resolve`, another change to one of its
/// datasets waits rather than being refused by the reservation, and commits
/// after the transaction.
#[tokio::test]
async fn a_change_to_a_reserved_dataset_waits_for_the_transaction() {
    let (faults, _store, catalog, orders, audit) = setup().await;
    faults.arm(Op::Create, is_decision, Fault::Hold);
    let coordinator = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let (orders, audit) = (orders.clone(), audit.clone());
        async move { catalog.commit_publications(&across(&orders, &audit)).await }
    });
    let held = faults.wait_held(None).await;
    let change = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            catalog
                .commit_publications(&[publication(&orders, "orders-later", 7)])
                .await
        }
    });
    // A bounded wait for something that must not happen: the change is blocked
    // for as long as the decision is held.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !change.is_finished(),
        "the change did not wait for the transaction"
    );
    faults.clear_rules();
    faults.deliver(held).await.expect("the decision lands");
    faults
        .respond(held)
        .expect("release the decision's response");
    coordinator
        .await
        .expect("coordinator task")
        .expect("the transaction commits");
    change
        .await
        .expect("change task")
        .expect("the change commits after the transaction");
    assert_eq!(
        published(&catalog, &orders, &audit).await,
        [Some(5), Some(6)]
    );
    assert_eq!(
        catalog
            .get_snapshot_sequence(&orders, "orders-later")
            .await
            .expect("read orders"),
        Some(7)
    );
}

/// While a transaction across datasets holds a dataset prepared, a sweep can
/// neither read which of the dataset's snapshots are retired nor forget them: it
/// waits for the transaction, so it never deletes on the strength of a state a
/// pending outcome may change and never commits on a reserved table (a refused
/// record would stop the dataset's log). It answers once the transaction is
/// resolved, and the log keeps accepting changes.
#[tokio::test]
async fn a_sweep_waits_for_a_transaction_that_reserves_the_dataset() {
    let (faults, _store, catalog, orders, audit) = setup().await;
    let first = uuid::Uuid::now_v7().to_string();
    let merged = uuid::Uuid::now_v7().to_string();
    let first_files = one_file(&orders, &first);
    let first_key = "part-0.vortex".to_string();
    catalog
        .commit_publications(&[CatalogPublication {
            files: &first_files,
            ..publication(&orders, &first, 3)
        }])
        .await
        .expect("publish a protected snapshot");
    assert!(
        catalog
            .swap_protected_snapshots(&orders, std::slice::from_ref(&first), &merged, 4, None)
            .await
            .expect("merge")
    );
    assert_eq!(
        catalog.retired_files(&orders).await.expect("read"),
        Some(vec![first_key.clone()])
    );

    faults.arm(Op::Create, is_decision, Fault::Hold);
    let coordinator = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let (orders, audit) = (orders.clone(), audit.clone());
        async move { catalog.commit_publications(&across(&orders, &audit)).await }
    });
    let held = faults.wait_held(None).await;
    let read = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move { catalog.retired_files(&orders).await }
    });
    let forget = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let (orders, first_key) = (orders.clone(), first_key.clone());
        async move {
            catalog
                .forget_retired_files(&orders, std::slice::from_ref(&first_key))
                .await
        }
    });
    // A bounded wait for something that must not happen.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !read.is_finished() && !forget.is_finished(),
        "the sweep did not wait for the transaction"
    );
    faults.clear_rules();
    faults.deliver(held).await.expect("the decision lands");
    faults
        .respond(held)
        .expect("release the decision's response");
    coordinator
        .await
        .expect("coordinator task")
        .expect("the transaction commits");
    let read = read.await.expect("read task").expect("read");
    assert!(
        read == Some(vec![first_key.clone()]) || read == Some(vec![]),
        "the retired set after the transaction: {read:?}"
    );
    assert!(forget.await.expect("forget task").expect("forget"));
    assert_eq!(
        catalog.retired_files(&orders).await.expect("read"),
        Some(vec![])
    );
    assert_eq!(
        published(&catalog, &orders, &audit).await,
        [Some(5), Some(6)]
    );
    catalog
        .commit_publications(&[publication(&orders, "orders-later", 7)])
        .await
        .expect("the log accepts changes after the sweep");
}

/// A dropped dataset's log, and the log of a create that stopped before the
/// registry named the dataset, are removed once older than `reclaim_after`; the
/// logs of datasets that exist are kept with their state.
#[tokio::test]
async fn an_open_removes_the_logs_no_dataset_uses_and_keeps_the_others() {
    let (faults, store, catalog, orders, audit) = setup().await;
    catalog
        .commit_publications(&across(&orders, &audit))
        .await
        .expect("commit across both datasets");
    let dropped_log = catalog.dataset_log("audit").expect("audit has a log");
    assert!(catalog.drop_table("audit").await.expect("drop audit"));
    // A create whose registry commit fails leaves a log nothing names.
    faults.fail_while(Op::Cas, |path| path.as_ref() == "catalog/head");
    create_fails(&catalog, "unnamed").await;
    faults.clear_rules();
    let kept = objects_under(&store, "datasets").await;
    assert!(
        kept.iter()
            .any(|path| path.starts_with("datasets/unnamed-")),
        "the stopped create wrote its log: {kept:?}"
    );
    drop(catalog);
    // Recent: kept.
    drop(
        ObjectNativeCatalog::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("reopen"),
    );
    assert_eq!(objects_under(&store, "datasets").await, kept);
    let orders_log = format!(
        "{}/",
        dataset_log_at(Arc::clone(&store), &Path::from("catalog"), "orders")
            .await
            .expect("read the registry")
            .expect("orders has a log")
    );
    let orders_objects: Vec<_> = kept
        .iter()
        .filter(|path| path.starts_with(&orders_log))
        .cloned()
        .collect();
    assert!(
        !orders_objects.is_empty(),
        "orders' log has objects: {kept:?}"
    );
    drop(open_reclaiming(&store).await);
    // Exactly orders' log is left, every object of it, and the dropped one is gone.
    assert_eq!(objects_under(&store, "datasets").await, orders_objects);
    assert!(
        !orders_objects
            .iter()
            .any(|path| path.starts_with(&format!("{dropped_log}/")))
    );
    // Read back from storage alone.
    let reopened = ObjectNativeCatalog::open(Arc::clone(&store), Path::from("catalog"))
        .await
        .expect("reopen");
    assert_eq!(
        reopened
            .get_snapshot_sequence(&orders, "orders-txn")
            .await
            .expect("read orders"),
        Some(5)
    );
    // A dataset created again under the dropped name gets a new log.
    let audit_again = create(&reopened, "audit").await;
    reopened
        .commit_publications(&[publication(&audit_again, "audit-again", 1)])
        .await
        .expect("the new audit commits");
}

/// A log no dataset uses is aged on the store's clock alone: the time the
/// store stamped on its `dropped` marker, or on its newest object when a create
/// stopped before naming it, against the time it stamped on the registry's head
/// when the open took it over. With the store's clock two hours behind the
/// process's, an open keeps a log dropped moments ago, and removes it once two
/// hours have passed on the store's clock.
#[tokio::test]
async fn an_open_ages_the_logs_no_dataset_uses_on_the_store_clock() {
    let (faults, store, catalog, _orders, _audit) = setup().await;
    faults.set_clock_back(std::time::Duration::from_hours(2));
    let dropped_log = catalog.dataset_log("audit").expect("audit has a log");
    assert!(catalog.drop_table("audit").await.expect("drop audit"));
    faults.fail_while(Op::Cas, |path| path.as_ref() == "catalog/head");
    create_fails(&catalog, "unnamed").await;
    faults.clear_rules();
    drop(catalog);
    let unused_logs = async || -> Vec<String> {
        objects_under(&store, "datasets")
            .await
            .into_iter()
            .filter(|path| {
                path.starts_with(&format!("{dropped_log}/"))
                    || path.starts_with("datasets/unnamed-")
            })
            .collect()
    };
    let unused = unused_logs().await;
    assert!(
        unused.contains(&format!("{dropped_log}/dropped"))
            && unused
                .iter()
                .any(|path| path.starts_with("datasets/unnamed-")),
        "the drop wrote its marker and the stopped create its log: {unused:?}"
    );

    drop(
        ObjectNativeCatalog::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("reopen"),
    );
    assert_eq!(
        unused_logs().await,
        unused,
        "logs that stopped being used moments ago on the store's clock are kept"
    );

    faults.advance_clock(std::time::Duration::from_hours(2));
    drop(
        ObjectNativeCatalog::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("reopen"),
    );
    assert_eq!(
        unused_logs().await,
        Vec::<String>::new(),
        "removed once older than `reclaim_after` on the store's clock"
    );
    assert!(
        dataset_log_at(Arc::clone(&store), &Path::from("catalog"), "orders")
            .await
            .expect("read the registry")
            .is_some(),
        "the log of a dataset that exists is kept"
    );
}

async fn create_fails(catalog: &ObjectNativeCatalog, name: &str) {
    use cayenne::metadata::{CreateTableOptions, VortexConfig};
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
    ]));
    let created = catalog
        .create_table(CreateTableOptions {
            table_name: name.to_string(),
            schema,
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: format!("s3://bucket/v1/datasets/{name}/data"),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await;
    assert!(
        created.is_err(),
        "the create succeeded although the registry could not commit"
    );
}

/// The decision's create lands but its response is lost: the coordinator's
/// next create finds the decision and reads it back while the intent exists,
/// so it reports the commit it recorded.
#[tokio::test]
async fn a_commit_whose_response_is_lost_is_reported_committed() {
    let (faults, store, catalog, orders, audit) = setup().await;
    faults.arm(Op::Create, is_decision, Fault::DropResponse);
    catalog
        .commit_publications(&across(&orders, &audit))
        .await
        .expect("the coordinator reads back the commit it recorded");
    assert_eq!(
        published(&catalog, &orders, &audit).await,
        [Some(5), Some(6)]
    );
    assert_eq!(
        objects_under(&store, "transactions").await,
        Vec::<String>::new()
    );
}

/// Storage refuses every decision until the deadline and after it, so the
/// coordinator reports the outcome as unknown and returns. The process keeps
/// running: a later change to one of the datasets waits rather than being
/// refused, and once storage answers, the process records the abort, resolves
/// both datasets, removes the records and lets the change commit.
#[tokio::test]
async fn a_decision_storage_refuses_is_reported_unknown_and_finished_once_storage_answers() {
    let (faults, store, catalog, orders, audit) =
        setup_with_deadline(std::time::Duration::from_millis(300)).await;
    faults.fail_while(Op::Create, is_decision);
    let error = failed_across(&catalog, &orders, &audit).await;
    assert!(
        error.contains("is unknown") && error.contains("check whether its changes are visible"),
        "{error}"
    );
    let change = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            catalog
                .commit_publications(&[publication(&orders, "orders-later", 7)])
                .await
        }
    });
    // A bounded wait for something that must not happen: the change waits for
    // as long as storage refuses the decision.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !change.is_finished(),
        "the change did not wait for the transaction"
    );
    faults.clear_rules();
    change
        .await
        .expect("change task")
        .expect("the change commits once the transaction is finished");
    assert_eq!(published(&catalog, &orders, &audit).await, [None, None]);
    assert_eq!(
        catalog
            .get_snapshot_sequence(&orders, "orders-later")
            .await
            .expect("read orders"),
        Some(7)
    );
    records_removed(&store, std::time::Duration::from_secs(10)).await;
}

/// The commit lands but its response is lost, and the decision cannot be read
/// back before the deadline: the coordinator cannot tell whether the commit
/// landed, so it reports the outcome as unknown, not aborted. Once storage
/// answers, the process finds the commit and applies it on both datasets.
#[tokio::test]
async fn a_commit_that_cannot_be_read_back_is_reported_unknown_and_applied() {
    let (faults, store, catalog, orders, audit) =
        setup_with_deadline(std::time::Duration::from_millis(300)).await;
    faults.arm(Op::Create, is_decision, Fault::DropResponse);
    faults.fail_while(Op::Get, is_decision);
    let error = failed_across(&catalog, &orders, &audit).await;
    assert!(error.contains("is unknown"), "{error}");
    faults.clear_rules();
    records_removed(&store, std::time::Duration::from_secs(10)).await;
    assert_eq!(
        published(&catalog, &orders, &audit).await,
        [Some(5), Some(6)]
    );
}

/// The commit's create is still in flight at the deadline: the coordinator
/// records an abort instead, applies it, removes the records and reports the
/// abort. The commit's create lands only afterwards, as a decision with no
/// intent, which nothing applies: neither dataset shows the transaction, and
/// the next open removes it.
#[tokio::test]
async fn a_commit_still_in_flight_at_the_deadline_is_aborted() {
    let (faults, store, catalog, orders, audit) =
        setup_with_deadline(std::time::Duration::from_millis(300)).await;
    faults.arm(Op::Create, is_decision, Fault::Hold);
    let error = failed_across(&catalog, &orders, &audit).await;
    assert!(error.contains("was aborted"), "{error}");
    assert_eq!(
        objects_under(&store, "transactions").await,
        Vec::<String>::new()
    );
    let held = faults.held_ids();
    assert_eq!(held.len(), 1, "the commit's create is held");
    faults
        .deliver(held[0])
        .await
        .expect("the late commit lands after the records were removed");
    let left = objects_under(&store, "transactions").await;
    assert!(
        left.len() == 1 && left[0].ends_with("/decision"),
        "{left:?}"
    );
    assert_eq!(published(&catalog, &orders, &audit).await, [None, None]);
    drop(catalog);
    let reopened = ObjectNativeCatalog::open(Arc::clone(&store), Path::from("catalog"))
        .await
        .expect("reopen");
    assert_eq!(published(&reopened, &orders, &audit).await, [None, None]);
    assert_eq!(
        objects_under(&store, "transactions").await,
        Vec::<String>::new()
    );
}

/// A transaction across datasets started in a deferred scope while one of its
/// datasets has a group commit in flight: once the commit's head write
/// returns, both the commit and the transaction finish.
#[tokio::test]
async fn a_transaction_in_a_deferred_scope_waits_out_a_group_commit_in_flight() {
    let (faults, _store, catalog, orders, audit) = setup().await;
    let orders_head_path = catalog
        .dataset_log("orders")
        .expect("orders has a log")
        .join("head");
    faults.arm(
        Op::Cas,
        move |path: &Path| path == &orders_head_path,
        Fault::Stall,
    );
    let flight = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog
                    .set_sidecar_value("spice_sys_applied_lsn/orders", Some(b"1".to_vec()))
                    .await?;
                catalog.commit_pending_for(&orders).await
            })
            .await
        }
    });
    let held = tokio::time::timeout(std::time::Duration::from_secs(10), faults.wait_held(None))
        .await
        .expect("the group commit sends its head write");
    let transaction = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let orders = orders.clone();
        let audit = audit.clone();
        async move {
            cayenne::catalog::with_deferred_commits(async {
                catalog.commit_publications(&across(&orders, &audit)).await
            })
            .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    faults.clear_rules();
    faults
        .deliver(held)
        .await
        .expect("the held head write lands");
    faults.respond(held).expect("release its response");
    let flight = tokio::time::timeout(std::time::Duration::from_secs(20), flight)
        .await
        .expect("the group commit finishes once its head write returns")
        .expect("the group commit's task");
    flight.expect("the group commit commits");
    let transaction = tokio::time::timeout(std::time::Duration::from_secs(20), transaction)
        .await
        .expect("the transaction finishes once the group commit does")
        .expect("the transaction's task");
    transaction.expect("the transaction commits");
    assert_eq!(
        published(&catalog, &orders, &audit).await,
        [Some(5), Some(6)]
    );
}

/// The commit of a transaction across datasets is recorded, and the record
/// that applies it on one of them cannot be uploaded before the head that
/// names it. That change is known not to have committed, but the dataset must
/// not go on without it: its part of the transaction would stay unapplied,
/// with its table reserved, until a restart. Its log reads its state back
/// instead, which applies the recorded commit.
#[tokio::test]
async fn a_recorded_commit_whose_record_cannot_be_uploaded_is_still_applied() {
    // The upload and both of its retries are refused.
    recorded_commit_is_applied_while_records_cannot_be_uploaded(0, 3).await;
}

/// The same with the payload of the record that applies the commit held by
/// the head that commits it: the object beside that head cannot be written,
/// and the recorded commit applies to both datasets all the same.
#[tokio::test]
async fn a_recorded_commit_whose_payload_object_cannot_be_written_is_still_applied() {
    recorded_commit_is_applied_while_records_cannot_be_uploaded(
        object_store_occ::headlog::HeadLogConfig::default().newest_payload_max_bytes,
        1,
    )
    .await;
}

async fn recorded_commit_is_applied_while_records_cannot_be_uploaded(
    newest_payload_max_bytes: usize,
    refusals: usize,
) {
    let (faults, _store, catalog, orders, audit) = setup_with(NativeCatalogConfig {
        // Every record's payload is an object of its own.
        log: object_store_occ::headlog::HeadLogConfig {
            spill_above_bytes: 32,
            newest_payload_max_bytes,
            ..object_store_occ::headlog::HeadLogConfig::default()
        },
        publish_attempts: 2,
        retry_delay: std::time::Duration::from_millis(10),
        ..NativeCatalogConfig::default()
    })
    .await;
    let records = catalog
        .dataset_log("orders")
        .expect("orders has a log")
        .join("records");
    let is_record = move |path: &Path| path.prefix_matches(&records);

    faults.arm(Op::Create, is_decision, Fault::Hold);
    let transaction = tokio::spawn({
        let catalog = Arc::clone(&catalog);
        let (orders, audit) = (orders.clone(), audit.clone());
        async move { catalog.commit_publications(&across(&orders, &audit)).await }
    });
    let decision = tokio::time::timeout(std::time::Duration::from_secs(20), faults.wait_held(None))
        .await
        .expect("the transaction records its decision");
    let refused = |faults: &FaultStore| {
        faults
            .blocked()
            .iter()
            .filter(|(path, _, _)| is_record(path))
            .count()
    };
    assert_eq!(refused(&faults), 0, "both datasets prepared");
    faults.fail_while(Op::Create, is_record.clone());
    faults.deliver(decision).await.expect("the decision lands");
    faults.respond(decision).expect("release its response");
    // Reported either way: what matters is that the recorded commit applies.
    let _reported = tokio::time::timeout(std::time::Duration::from_secs(20), transaction)
        .await
        .expect("the transaction answers")
        .expect("the transaction's task");
    assert!(
        refused(&faults) >= refusals,
        "premise: at least {refusals} uploads of a record of orders were refused: {}",
        refused(&faults)
    );
    faults.clear_rules();

    let started = std::time::Instant::now();
    while published(&catalog, &orders, &audit).await != [Some(5), Some(6)] {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "the recorded commit must apply to both datasets: {:?}",
            published(&catalog, &orders, &audit).await
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    catalog
        .commit_publications(&[publication(&orders, "orders-later", 7)])
        .await
        .expect("the dataset's table is no longer reserved");
}

/// Another instance opening the catalog does not finish the transaction of an
/// instance that took its datasets over after opening them as replicas.
#[tokio::test(flavor = "multi_thread")]
async fn a_promoted_instances_transaction_survives_another_instance_opening() {
    use cayenne::metastore::object_native::{Access, LeaseSettings};
    use std::time::Duration;

    let leased = |identity: &'static str| NativeCatalogConfig {
        access: Access::Leased(LeaseSettings {
            duration: Duration::from_secs(6),
            identity: Some(identity),
            process: None,
        }),
        transaction_deadline: Duration::from_secs(5),
        ..NativeCatalogConfig::default()
    };
    for promoted in [false, true] {
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let first = Arc::new(
            ObjectNativeCatalog::create_with_config(
                Arc::clone(&store),
                Path::from("catalog"),
                leased("w"),
            )
            .await
            .expect("create"),
        );
        let orders = create(&first, "orders").await;
        let audit = create(&first, "audit").await;
        let writes = |catalog: &ObjectNativeCatalog| {
            catalog.data_write_gate(&orders).allows() && catalog.data_write_gate(&audit).allows()
        };
        let coordinator = if promoted {
            let second = ObjectNativeCatalog::open_with_config(
                Arc::clone(&store),
                Path::from("catalog"),
                leased("r"),
            )
            .await
            .expect("open a replica");
            assert!(!writes(&second), "premise: a replica");
            first.release_writer_leases().await;
            Arc::new(second)
        } else {
            Arc::clone(&first)
        };
        let started = std::time::Instant::now();
        while !writes(&coordinator) {
            assert!(started.elapsed() < Duration::from_secs(30), "never writes");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        faults.arm(Op::Create, |p| p.as_ref().ends_with("/intent"), Fault::Hold);
        let committing = tokio::spawn({
            let coordinator = Arc::clone(&coordinator);
            let (orders, audit) = (orders.clone(), audit.clone());
            async move {
                coordinator
                    .commit_publications(&across(&orders, &audit))
                    .await
            }
        });
        let intent = faults.wait_held(None).await;
        faults.deliver(intent).await.expect("the intent lands");
        let third = ObjectNativeCatalog::open_with_config(
            Arc::clone(&store),
            Path::from("catalog"),
            leased("x"),
        )
        .await
        .expect("a third instance opens");
        faults.answer(intent).expect("the intent is answered");
        let committed = committing.await.expect("join").map_err(|e| e.to_string());
        let after = published(&coordinator, &orders, &audit).await;
        let next = tokio::time::timeout(
            Duration::from_secs(10),
            coordinator.commit_publications(&[publication(&orders, "orders-later", 7)]),
        )
        .await
        .map(|r| r.map_err(|e| e.to_string()));
        assert_eq!(committed, Ok(()), "promoted={promoted}");
        assert_eq!(after, [Some(5), Some(6)], "promoted={promoted}");
        assert_eq!(next, Ok(Ok(())), "promoted={promoted}");
        drop(third);
    }
}

/// An instance that takes datasets over applies a decided transaction they hold
/// prepared before it writes them, also when reading the decision fails once.
#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_that_cannot_read_a_decision_applies_it_before_writing() {
    use cayenne::metastore::object_native::{Access, LeaseSettings};
    use std::time::{Duration, Instant};

    let leased = |identity: &'static str| NativeCatalogConfig {
        access: Access::Leased(LeaseSettings {
            duration: Duration::from_secs(3),
            identity: Some(identity),
            process: None,
        }),
        ..NativeCatalogConfig::default()
    };
    for unreadable in [false, true] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let first_faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
        let second_faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
        let first = Arc::new(
            ObjectNativeCatalog::create_with_config(
                Arc::clone(&first_faults) as Arc<dyn ObjectStore>,
                Path::from("catalog"),
                leased("w"),
            )
            .await
            .expect("create"),
        );
        let orders = create(&first, "orders").await;
        let audit = create(&first, "audit").await;
        let writes = |catalog: &ObjectNativeCatalog| {
            catalog.data_write_gate(&orders).allows() && catalog.data_write_gate(&audit).allows()
        };
        let started = Instant::now();
        while !writes(&first) {
            assert!(started.elapsed() < Duration::from_secs(30), "never writes");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let second = ObjectNativeCatalog::open_with_config(
            Arc::clone(&second_faults) as Arc<dyn ObjectStore>,
            Path::from("catalog"),
            leased("r"),
        )
        .await
        .expect("open a replica");
        first_faults.arm(Op::Create, is_decision, Fault::Hold);
        let coordinator = tokio::spawn({
            let first = Arc::clone(&first);
            let (orders, audit) = (orders.clone(), audit.clone());
            async move { first.commit_publications(&across(&orders, &audit)).await }
        });
        let decision = first_faults.wait_held(None).await;
        first_faults
            .deliver(decision)
            .await
            .expect("the decision lands");
        coordinator.abort();
        let _ = coordinator.await;
        if unreadable {
            for _ in 0..2 {
                second_faults.arm(Op::Get, is_decision, Fault::Fail);
            }
        }
        first.release_writer_leases().await;
        let started = Instant::now();
        while !writes(&second) {
            assert!(started.elapsed() < Duration::from_secs(30), "never writes");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let opened = published(&second, &orders, &audit).await;
        assert_eq!(opened, [Some(5), Some(6)], "unreadable={unreadable}");
    }
}

/// A transaction decided only after another instance took its datasets over is
/// applied by that instance: the coordinator, fenced, reports the commit but
/// cannot apply it.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_decided_after_a_takeover_is_applied_by_the_new_writer() {
    use cayenne::metastore::object_native::{Access, LeaseSettings};
    use std::time::{Duration, Instant};

    let leased = |identity: &'static str| NativeCatalogConfig {
        access: Access::Leased(LeaseSettings {
            duration: Duration::from_secs(3),
            identity: Some(identity),
            process: None,
        }),
        ..NativeCatalogConfig::default()
    };
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
    let first = Arc::new(
        ObjectNativeCatalog::create_with_config(
            Arc::clone(&faults) as Arc<dyn ObjectStore>,
            Path::from("catalog"),
            leased("w"),
        )
        .await
        .expect("create"),
    );
    let orders = create(&first, "orders").await;
    let audit = create(&first, "audit").await;
    let writes = |catalog: &ObjectNativeCatalog| {
        catalog.data_write_gate(&orders).allows() && catalog.data_write_gate(&audit).allows()
    };
    let started = Instant::now();
    while !writes(&first) {
        assert!(started.elapsed() < Duration::from_secs(30), "never writes");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let second = ObjectNativeCatalog::open_with_config(
        Arc::clone(&objects),
        Path::from("catalog"),
        leased("r"),
    )
    .await
    .expect("open a replica");
    faults.arm(Op::Create, is_decision, Fault::Hold);
    let coordinator = tokio::spawn({
        let first = Arc::clone(&first);
        let (orders, audit) = (orders.clone(), audit.clone());
        async move { first.commit_publications(&across(&orders, &audit)).await }
    });
    let decision = faults.wait_held(None).await;
    // The coordinator's leases lapse while its decision is on the way.
    faults.fail_while(Op::Cas, |path| path.as_ref().contains("/leases/"));
    let started = Instant::now();
    while !writes(&second) {
        assert!(started.elapsed() < Duration::from_secs(30), "never writes");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        published(&second, &orders, &audit).await,
        [None, None],
        "premise: taken over undecided"
    );
    let table = second.data_write_gate(&orders).for_table();
    assert!(table.allows(), "premise: a table opened since writes");
    faults.deliver(decision).await.expect("the decision lands");
    faults.answer(decision).expect("the decision is answered");
    coordinator
        .await
        .expect("join")
        .expect("the coordinator reports the recorded commit");
    let started = Instant::now();
    loop {
        let applied = published(&second, &orders, &audit).await;
        if applied == [Some(5), Some(6)] {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(9),
            "three leases after the commit was reported: {applied:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !table.allows(),
        "a table opened before the transaction was applied reads its state again"
    );
    while !writes(&second) {
        assert!(started.elapsed() < Duration::from_secs(30), "never writes");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    second
        .commit_publications(&[publication(&orders, "orders-later", 7)])
        .await
        .expect("the dataset accepts changes again");
}

/// A transaction whose coordinator stopped before deciding it is aborted at its
/// deadline by the instance that took its datasets over, which can then change
/// them again without reopening the catalog.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_never_decided_is_aborted_by_the_new_writer_at_its_deadline() {
    use cayenne::metastore::object_native::{Access, LeaseSettings};
    use std::time::{Duration, Instant};

    let leased = |identity: &'static str| NativeCatalogConfig {
        access: Access::Leased(LeaseSettings {
            duration: Duration::from_secs(3),
            identity: Some(identity),
            process: None,
        }),
        transaction_deadline: Duration::from_secs(4),
        ..NativeCatalogConfig::default()
    };
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
    let first = Arc::new(
        ObjectNativeCatalog::create_with_config(
            Arc::clone(&faults) as Arc<dyn ObjectStore>,
            Path::from("catalog"),
            leased("w"),
        )
        .await
        .expect("create"),
    );
    let orders = create(&first, "orders").await;
    let audit = create(&first, "audit").await;
    let writes = |catalog: &ObjectNativeCatalog| {
        catalog.data_write_gate(&orders).allows() && catalog.data_write_gate(&audit).allows()
    };
    let started = Instant::now();
    while !writes(&first) {
        assert!(started.elapsed() < Duration::from_secs(30), "never writes");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let second = ObjectNativeCatalog::open_with_config(
        Arc::clone(&objects),
        Path::from("catalog"),
        leased("r"),
    )
    .await
    .expect("open a replica");
    faults.arm(Op::Create, is_decision, Fault::Hold);
    let coordinator = tokio::spawn({
        let first = Arc::clone(&first);
        let (orders, audit) = (orders.clone(), audit.clone());
        async move { first.commit_publications(&across(&orders, &audit)).await }
    });
    faults.wait_held(None).await;
    coordinator.abort();
    let _ = coordinator.await;
    first.release_writer_leases().await;
    let started = Instant::now();
    loop {
        // Refused while the transaction holds the datasets, and each refusal
        // stops the log until its lease takes it over again.
        let mut accepted = 0;
        for (table, snapshot) in [(&orders, "orders-later"), (&audit, "audit-later")] {
            accepted += usize::from(
                second
                    .commit_publications(&[publication(table, snapshot, 7)])
                    .await
                    .is_ok(),
            );
        }
        if accepted == 2 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "the dataset still refuses changes past the deadline"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(published(&second, &orders, &audit).await, [None, None]);
}
