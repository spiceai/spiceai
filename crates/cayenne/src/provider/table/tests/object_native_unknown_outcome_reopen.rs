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

//! A table in the object-native location whose write could not learn whether
//! it committed refuses writes and queries, and asks for its dataset to be
//! reopened from what committed, which the runtime does: no restart.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";

async fn placed(name: &str) -> (Arc<ObjectNativeCatalog>, CayenneTableProvider) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&bucket),
            ObjectStorePath::from(CATALOG_PREFIX),
            LOCATION,
        )
        .await
        .expect("open the object-native catalog"),
    );
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(name)
    );
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(ObjectStoreConfig {
        url: url::Url::parse(&data_url).expect("data url"),
        store: bucket,
    })
    .create(CreateTableOptions {
        table_name: name.to_string(),
        schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        primary_key: vec![],
        on_conflict: None,
        base_path: data_url,
        partition_column: None,
        vortex_config: VortexConfig {
            cdc_durability: CdcDurability::File,
            deletion_mode: DeletionMode::Key,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
    })
    .await
    .expect("create the placed table");
    assert!(
        provider.data_in_object_native_location(),
        "precondition: the table's data is in the object-native location"
    );
    (catalog, provider)
}

/// Once a write could not learn whether it committed, the table refuses work
/// with an error that says it reloads on its own, and asks once for its dataset
/// to be reopened however often the refusal is recorded.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_outcome_asks_for_the_dataset_to_be_reopened_once() {
    let (catalog, provider) = placed("orders").await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");

    provider.mark_publication_outcome_unknown();
    provider.mark_publication_outcome_unknown();
    tokio::time::timeout(std::time::Duration::from_secs(10), reopens.changed())
        .await
        .expect("the table asks for a reopen once its log serves reads")
        .expect("the log is open");
    assert_eq!(*reopens.borrow_and_update(), 1, "one request");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(300), reopens.changed())
            .await
            .is_err(),
        "a second refusal asks for nothing more"
    );

    let error = provider
        .ensure_publication_outcome_known()
        .expect_err("the table refuses work after an unknown outcome");
    assert!(
        error.to_string().contains(
            "writes and queries are refused until the dataset reloads from its state location, which Spice does on its own once the location answers"
        ),
        "{error}"
    );
    provider.quiesce().await;
}

/// An unknown outcome recorded on a thread outside the runtime, as a write
/// dropped there would record it, refuses work without panicking for want of a
/// runtime, and the next refused call, which runs in one, asks for the reopen.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_outcome_recorded_outside_the_runtime_asks_for_the_reopen_when_refused() {
    let (catalog, provider) = placed("orders").await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    let marker = provider.clone_for_write();
    std::thread::spawn(move || marker.mark_publication_outcome_unknown())
        .join()
        .expect("recording the outcome outside the runtime does not panic");
    let error = provider
        .ensure_publication_outcome_known()
        .expect_err("the table refuses work after an unknown outcome");
    assert!(
        error.to_string().contains("writes and queries are refused"),
        "{error}"
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), reopens.changed())
        .await
        .expect("the refused call asks for a reopen")
        .expect("the log is open");
    assert_eq!(*reopens.borrow_and_update(), 1, "one request");
    provider.quiesce().await;
}

/// A change the table could not store, unlike an unknown outcome, asks for
/// its dataset to be reopened from what committed while the table keeps
/// serving: nothing it had not committed is in its view. A second request
/// before the reopen asks for nothing more.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_change_asks_for_a_reopen_and_keeps_serving() {
    let (catalog, provider) = placed("orders").await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");

    assert!(
        provider.reload_after_failed_change(),
        "a table in the object-native location asks for a reopen"
    );
    assert!(
        provider.reload_after_failed_change(),
        "it still reports the reopen it asked for"
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), reopens.changed())
        .await
        .expect("the table asks for a reopen once its log serves reads")
        .expect("the log is open");
    assert_eq!(*reopens.borrow_and_update(), 1, "one request");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(300), reopens.changed())
            .await
            .is_err(),
        "a second failed change asks for nothing more"
    );
    assert!(
        !provider.refuses_work_until_reload(),
        "the table keeps serving until the reopen replaces it"
    );
    provider
        .ensure_publication_outcome_known()
        .expect("the table keeps taking queries");
    provider.quiesce().await;
}

/// While this instance's writes are suspended for a late lease renewal, a
/// failed change's reopen waits: a table reopened then would have its first
/// write refused and ask again. Once the renewal resumes writes, it asks once.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_change_reopens_only_once_writes_resume() {
    let (catalog, provider) = placed("orders").await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    assert!(
        provider.table_writes.suspend(),
        "precondition: the table's writes were open, and are now suspended"
    );

    assert!(
        provider.reload_after_failed_change(),
        "a reopen is asked for"
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), reopens.changed())
            .await
            .is_err(),
        "no reopen while writes are suspended"
    );

    provider.table_writes.set(true);
    tokio::time::timeout(std::time::Duration::from_secs(10), reopens.changed())
        .await
        .expect("the reopen is asked for once writes resume")
        .expect("the log is open");
    assert_eq!(*reopens.borrow_and_update(), 1, "one request");
    provider.quiesce().await;
}

/// A failed change's reopen, waiting while writes are suspended, ends without
/// asking when another instance takes the dataset over meanwhile: the change
/// of writer reloads the dataset, and this table no longer writes it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_change_asks_for_no_reopen_once_another_instance_writes() {
    let (catalog, provider) = placed("orders").await;
    let reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    assert!(
        provider.table_writes.suspend(),
        "precondition: the table's writes were open, and are now suspended"
    );
    assert!(
        provider.reload_after_failed_change(),
        "a reopen is asked for"
    );

    // What the lease does when it learns another instance holds it.
    provider.table_writes.set(false);
    assert_eq!(
        provider.table_writes.after_suspension(),
        crate::catalog::AfterSuspension::Ended,
        "the table's writes ended"
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        provider.test_wait_for_reopen_request(),
    )
    .await
    .expect("the waiting request ends once the table's writes end");
    assert!(
        !reopens.has_changed().expect("the log is open"),
        "no reopen is asked for a table that no longer writes"
    );
    provider.quiesce().await;
}

/// A failed change's reopen, waiting while writes are suspended, ends without
/// asking once the table closes: replaced, removed, or at shutdown.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_change_asks_for_no_reopen_once_the_table_closes() {
    let (catalog, provider) = placed("orders").await;
    let reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    assert!(
        provider.table_writes.suspend(),
        "precondition: the table's writes were open, and are now suspended"
    );
    assert!(
        provider.reload_after_failed_change(),
        "a reopen is asked for"
    );

    provider.quiesce().await;
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        provider.test_wait_for_reopen_request(),
    )
    .await
    .expect("the waiting request ends once the table closes");
    assert!(
        !reopens.has_changed().expect("the log is open"),
        "no reopen is asked for a closed table"
    );
    assert!(
        provider.table_writes.is_suspended(),
        "premise: writes are still suspended, so only the close ended the wait"
    );
}
