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
    placed_with_data_path(name, Arc::clone(&bucket), bucket).await
}

/// The failure of a change that no location had a part in.
fn its_own_failure() -> DataFusionError {
    DataFusionError::Execution("the change cannot be converted".to_string())
}

/// [`placed`] in `bucket`, with the table's data files read and written through
/// `data_path`.
async fn placed_with_data_path(
    name: &str,
    bucket: Arc<dyn ObjectStore>,
    data_path: Arc<dyn ObjectStore>,
) -> (Arc<ObjectNativeCatalog>, CayenneTableProvider) {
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
        store: data_path,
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

/// A change the table could not store while its lease could not be
/// confirmed, unlike an unknown outcome, asks for its dataset to be reopened
/// from what committed while the table keeps serving: nothing it had not
/// committed is in its view. A second request before the reopen asks for
/// nothing more.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_change_asks_for_a_reopen_and_keeps_serving() {
    let (catalog, provider) = placed("orders").await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    // The change failed during a suspension that a renewal has since ended.
    assert!(
        provider.table_writes.suspend(),
        "precondition: the table's writes were open, and are now suspended"
    );
    provider.table_writes.set(true);

    assert!(
        provider.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
        "a table in the object-native location asks for a reopen"
    );
    assert!(
        provider.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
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

/// A change that failed while this instance's lease stayed confirmed failed
/// for a reason of its own: a reopened table would replay it and fail the same
/// way, so no reopen is asked for, and the dataset stays stopped with the
/// change's error.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_that_fails_while_the_lease_is_confirmed_asks_for_no_reopen() {
    let (catalog, provider) = placed("orders").await;
    let reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    assert_eq!(
        provider.table_writes.after_suspension(),
        crate::catalog::AfterSuspension::Resumed,
        "precondition: the table's writes are open"
    );

    assert!(
        !provider.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
        "no reopen is asked for a change that failed on its own"
    );
    assert!(
        !provider.settle_before_replacement(&its_own_failure()).await,
        "nor is its failed close forgiven"
    );
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !reopens.has_changed().expect("the log is open"),
        "no reopen was asked for"
    );
    provider.quiesce().await;
}

/// A change whose data file the location did not take, in an outage shorter than
/// the writer lease, failed because of the location and not because of the
/// change: a reopened table stores it once the location answers. The table asks
/// for the reopen, and its failed close is forgiven.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_the_location_did_not_take_asks_for_a_reopen_while_the_lease_is_confirmed() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data_path = Arc::new(CutStore {
        inner: Arc::clone(&bucket),
        cut: std::sync::atomic::AtomicBool::new(false),
        cut_writes: std::sync::atomic::AtomicBool::new(false),
    });
    let (catalog, provider) = placed_with_data_path(
        "orders",
        bucket,
        Arc::clone(&data_path) as Arc<dyn ObjectStore>,
    )
    .await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    let ctx = SessionContext::new();
    // More rows than one change record holds inline, so they need a data file.
    let change = || -> SendableRecordBatchStream {
        let schema = provider.table_schema();
        let rows = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..2_000))],
        )
        .expect("rows of the change");
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter([Ok(rows)]),
            ),
        )
    };

    data_path
        .cut
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let stored = match provider
        .write_cdc_append_stream(change(), &ctx.task_ctx())
        .await
    {
        Ok(write) => write.finish().await,
        Err(error) => Err(error),
    };
    let error =
        DataFusionError::from(stored.expect_err("the change cannot be stored during the outage"));
    assert!(
        error.to_string().contains("connection refused"),
        "premise: the change failed because the location did not answer: {error}"
    );
    data_path
        .cut
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        provider.table_writes.after_suspension(),
        crate::catalog::AfterSuspension::Resumed,
        "premise: the lease stayed confirmed"
    );
    assert!(
        !provider.refuses_work_until_reload(),
        "premise: nothing of the change was committed or in doubt"
    );

    assert!(
        provider.reload_after_failed_change(&error, std::time::Duration::ZERO),
        "a change the location did not take asks for a reopen"
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), reopens.changed())
        .await
        .expect("the table asks for a reopen once the location answers")
        .expect("the log is open");
    assert_eq!(*reopens.borrow_and_update(), 1, "one request");
    assert!(
        provider.settle_before_replacement(&error).await,
        "its failed close is forgiven, so a reopened table can replace it"
    );
    provider.quiesce().await;
}

/// A delete whose deletion file the location did not take fails because of the
/// location too.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_the_location_did_not_take_asks_for_a_reopen() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data_path = Arc::new(CutStore {
        inner: Arc::clone(&bucket),
        cut: std::sync::atomic::AtomicBool::new(false),
        cut_writes: std::sync::atomic::AtomicBool::new(false),
    });
    let (_catalog, provider) = placed_with_data_path(
        "orders",
        bucket,
        Arc::clone(&data_path) as Arc<dyn ObjectStore>,
    )
    .await;
    let ctx = SessionContext::new();
    let schema = provider.table_schema();
    let rows = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from_iter_values(0..100_000))],
    )
    .expect("rows");
    provider
        .write_cdc_append_stream(
            Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    schema,
                    futures::stream::iter([Ok(rows)]),
                ),
            ),
            &ctx.task_ctx(),
        )
        .await
        .expect("write the rows")
        .finish()
        .await
        .expect("store the rows");

    data_path
        .cut_writes
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let deleted = async {
        let plan = provider
            .delete_from(
                &ctx.state(),
                vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(90_000_i64))],
            )
            .await?;
        datafusion::physical_plan::collect(plan, ctx.task_ctx()).await
    }
    .await;
    data_path
        .cut_writes
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let error = deleted.expect_err("the deletion file cannot be stored during the outage");
    assert!(
        error.to_string().contains("connection refused"),
        "premise: the delete failed because the location did not answer: {error}"
    );

    assert!(
        provider.reload_after_failed_change(&error, std::time::Duration::ZERO),
        "a delete the location did not take asks for a reopen"
    );
    provider.quiesce().await;
}

/// A location that answers and refuses the credentials is not out of reach: a
/// reopened table would be refused too.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_the_location_refused_asks_for_no_reopen() {
    let (_catalog, provider) = placed("orders").await;
    let error = DataFusionError::External(Box::new(object_store::Error::PermissionDenied {
        path: "data/1.vortex".to_string(),
        source: "403 Forbidden".into(),
    }));
    assert!(!provider.reload_after_failed_change(&error, std::time::Duration::ZERO));
    assert!(!provider.settle_before_replacement(&error).await);
    provider.quiesce().await;
}

/// A reopen is asked for no sooner than the pause it was requested with, and the
/// pause ends with the table.
#[tokio::test(flavor = "multi_thread")]
async fn a_reopen_waits_for_its_pause() {
    let unreachable = DataFusionError::External(Box::new(object_store::Error::Generic {
        store: "test",
        source: "connection refused".into(),
    }));
    let pause = std::time::Duration::from_millis(1_500);
    let (catalog, provider) = placed("orders").await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    let asked = std::time::Instant::now();
    assert!(provider.reload_after_failed_change(&unreachable, pause));
    tokio::time::timeout(std::time::Duration::from_secs(20), reopens.changed())
        .await
        .expect("the table asks for a reopen after the pause")
        .expect("the log is open");
    assert!(
        asked.elapsed() >= pause,
        "asked after {:?}",
        asked.elapsed()
    );
    provider.quiesce().await;

    let (catalog, provider) = placed("lines").await;
    let reopens = catalog
        .reopen_watch("lines")
        .expect("the dataset's log follows reopen requests");
    let pause = std::time::Duration::from_secs(20);
    assert!(provider.reload_after_failed_change(&unreachable, pause));
    provider.quiesce().await;
    // The task that would ask ends with the table, long before its pause.
    let task = provider.test_reopen_task.lock().take();
    tokio::time::timeout(pause / 2, task.expect("the pause is waited out in a task"))
        .await
        .expect("the wait ends with the table")
        .expect("the task ends");
    assert!(
        !reopens.has_changed().expect("the log is open"),
        "a table that closed asks for nothing"
    );
}

/// A table whose writes were suspended settles its changes before it is
/// replaced only once its state is readable. When a commit's outcome is
/// unknown and the catalog stays unreachable, it gives up after about a writer
/// lease's duration, and its failed close stays unforgiven: nothing can show
/// what committed.
#[tokio::test(flavor = "current_thread")]
async fn settling_gives_up_once_the_state_stays_unreadable_for_a_lease() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog_path = Arc::new(CutStore {
        inner: Arc::clone(&bucket),
        cut: std::sync::atomic::AtomicBool::new(false),
        cut_writes: std::sync::atomic::AtomicBool::new(false),
    });
    let catalog = Arc::new(
        ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&catalog_path) as Arc<dyn ObjectStore>,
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
        new_dataset_folder("orders")
    );
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(ObjectStoreConfig {
        url: url::Url::parse(&data_url).expect("data url"),
        store: Arc::clone(&bucket),
    })
    .create(CreateTableOptions {
        table_name: "orders".to_string(),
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

    // The data upload lands; the commit that would publish it cannot learn
    // whether it did.
    catalog_path
        .cut
        .store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::pause();
    ctx.register_table("orders", Arc::new(provider.clone_for_write()))
        .expect("register");
    let insert = match ctx.sql("INSERT INTO orders VALUES (1)").await {
        Ok(frame) => frame.collect().await.map(|_| ()),
        Err(error) => Err(error),
    };
    assert!(insert.is_err(), "the insert cannot commit: {insert:?}");
    assert!(
        provider.refuses_work_until_reload(),
        "premise: the commit's outcome is unknown"
    );
    assert!(
        provider.table_writes.suspend(),
        "precondition: the table's writes were open, and are now suspended"
    );

    let started = tokio::time::Instant::now();
    let lease = crate::metastore::object_native::writer_lease_duration();
    let settled = tokio::time::timeout(
        lease * 10,
        provider.settle_before_replacement(&its_own_failure()),
    )
    .await
    .expect("settling ends while the state stays unreadable");
    assert!(
        !settled,
        "a close is not forgiven while nothing shows what committed"
    );
    let waited = started.elapsed();
    // Tokio rounds a timer up to its next millisecond tick.
    let resolution = std::time::Duration::from_millis(10);
    assert!(
        waited + UNKNOWN_OUTCOME_REOPEN_RETRY >= lease && waited <= lease + resolution,
        "settling tried for a writer lease's duration ({lease:?}), not {waited:?}"
    );
}

/// A write whose outcome is unknown asks for a reopen that does not wait for
/// suspended writes to resume, even after a failed change's request began
/// waiting: the table refuses work until the reopen, so it must not wait on
/// a renewal.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_outcome_ends_a_failed_changes_wait() {
    let (catalog, provider) = placed("orders").await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    assert!(
        provider.table_writes.suspend(),
        "precondition: the table's writes were open, and are now suspended"
    );
    assert!(
        provider.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
        "a reopen is asked for"
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(300), reopens.changed())
            .await
            .is_err(),
        "precondition: the request waits while writes are suspended"
    );

    provider.mark_publication_outcome_unknown();
    tokio::time::timeout(std::time::Duration::from_secs(10), reopens.changed())
        .await
        .expect("the reopen is asked for while writes are still suspended")
        .expect("the log is open");
    assert_eq!(*reopens.borrow_and_update(), 1, "one request");
    assert!(
        provider.table_writes.is_suspended(),
        "premise: writes are still suspended, so the unknown outcome ended the wait"
    );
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
        provider.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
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
        provider.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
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
        provider.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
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

/// A failed change's waiting reopen that ended because the table's writes
/// ended leaves the table free to ask again: a commit whose outcome it then
/// cannot learn refuses all work, and asks for the reopen that ends that.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_outcome_after_a_failed_changes_wait_ended_asks_for_the_reopen() {
    let (catalog, provider) = placed("orders").await;
    let mut reopens = catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");
    assert!(
        provider.table_writes.suspend(),
        "precondition: the table's writes were open, and are now suspended"
    );
    assert!(
        provider.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
        "a reopen is asked for"
    );
    provider.table_writes.set(false);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        provider.test_wait_for_reopen_request(),
    )
    .await
    .expect("the waiting request ends once the table's writes end");
    assert!(
        !reopens.has_changed().expect("the log is open"),
        "precondition: the ended wait asked for nothing"
    );

    provider.mark_publication_outcome_unknown();
    tokio::time::timeout(std::time::Duration::from_secs(10), reopens.changed())
        .await
        .expect("the unknown outcome asks for the reopen")
        .expect("the log is open");
    assert_eq!(*reopens.borrow_and_update(), 1, "one request");
    provider.quiesce().await;
}

/// A store that, while cut, refuses every request at once: one instance's
/// path to a shared state location that stops accepting connections, while
/// another instance still reaches it.
#[derive(Debug)]
struct CutStore {
    inner: Arc<dyn ObjectStore>,
    cut: std::sync::atomic::AtomicBool,
    /// Refuses only writes.
    cut_writes: std::sync::atomic::AtomicBool,
}

impl CutStore {
    fn refuse(&self) -> object_store::Result<()> {
        if self.cut.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "CutStore",
                source: "connection refused".into(),
            });
        }
        Ok(())
    }

    fn refuse_write(&self) -> object_store::Result<()> {
        if self.cut_writes.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "CutStore",
                source: "connection refused".into(),
            });
        }
        self.refuse()
    }
}

impl std::fmt::Display for CutStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CutStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CutStore {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.refuse_write()?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.refuse_write()?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.refuse()?;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>> {
        if let Err(error) = self.refuse() {
            return Box::pin(futures::stream::once(async move { Err(error) }));
        }
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        if let Err(error) = self.refuse() {
            return Box::pin(futures::stream::once(async move { Err(error) }));
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.refuse()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.refuse()?;
        self.inner.copy_opts(from, to, options).await
    }
}

/// Polls `done` every 20 ms until it holds, failing after `within`.
async fn eventually(within: std::time::Duration, what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(within, async {
        while !done() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

/// Two instances share one location under a short writer lease. The writer
/// loses the location, so its lease lapses and its writes are suspended; a
/// change it could not store asks for a reopen, which waits. Meanwhile the
/// other instance takes the lease over. Once the first reaches the location
/// again, its renewal finds the other holder and ends its writes: the waiting
/// request ends without reopening a table it no longer writes.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_change_asks_for_no_reopen_once_another_instance_takes_the_lease() {
    const LEASE: std::time::Duration = std::time::Duration::from_millis(1_000);
    const WITHIN: std::time::Duration = std::time::Duration::from_secs(20);
    let leased = |identity: &'static str| crate::metastore::object_native::NativeCatalogConfig {
        access: crate::metastore::object_native::Access::Leased(
            crate::metastore::object_native::LeaseSettings {
                duration: LEASE,
                identity: Some(identity),
                process: None,
            },
        ),
        ..crate::metastore::object_native::NativeCatalogConfig::default()
    };
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a_path = Arc::new(CutStore {
        inner: Arc::clone(&bucket),
        cut: std::sync::atomic::AtomicBool::new(false),
        cut_writes: std::sync::atomic::AtomicBool::new(false),
    });
    let open = |store: Arc<dyn ObjectStore>, identity: &'static str| async move {
        let catalog = Arc::new(
            ObjectNativeCatalog::open_or_create_at_with_config(
                store,
                ObjectStorePath::from(CATALOG_PREFIX),
                LOCATION,
                leased(identity),
            )
            .await
            .expect("open the object-native catalog"),
        );
        catalog.init().await.expect("init the catalog");
        catalog
    };
    let builder = |catalog: &Arc<ObjectNativeCatalog>,
                   store: Arc<dyn ObjectStore>,
                   data_url: &str,
                   ctx: &SessionContext| {
        CayenneTableProviderBuilder::new(
            Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
        )
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(data_url).expect("data url"),
            store,
        })
    };

    let a_catalog = open(Arc::clone(&a_path) as Arc<dyn ObjectStore>, "a").await;
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        a_catalog.datasets_prefix(),
        new_dataset_folder("orders")
    );
    let a_ctx = SessionContext::new();
    let a = builder(
        &a_catalog,
        Arc::clone(&a_path) as Arc<dyn ObjectStore>,
        &data_url,
        &a_ctx,
    )
    .create(CreateTableOptions {
        table_name: "orders".to_string(),
        schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        primary_key: vec![],
        on_conflict: None,
        base_path: data_url.clone(),
        partition_column: None,
        vortex_config: VortexConfig {
            cdc_durability: CdcDurability::File,
            deletion_mode: DeletionMode::Key,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
    })
    .await
    .expect("create the table on the first instance");
    eventually(WITHIN, "the first instance writes the table", || {
        a.table_writes.allows()
    })
    .await;
    let reopens = a_catalog
        .reopen_watch("orders")
        .expect("the dataset's log follows reopen requests");

    let b_catalog = open(Arc::clone(&bucket), "b").await;
    let b_ctx = SessionContext::new();
    let b = builder(&b_catalog, Arc::clone(&bucket), &data_url, &b_ctx)
        .open("orders")
        .await
        .expect("open the table on the second instance");
    let b_writes = b_catalog
        .writer_watch("orders")
        .expect("the second instance follows the dataset's writer role");
    assert!(
        !*b_writes.borrow(),
        "precondition: the second instance follows while the first holds the lease"
    );

    // The first instance loses the location: its lease lapses, and its
    // writes are suspended rather than ended.
    a_path.cut.store(true, std::sync::atomic::Ordering::SeqCst);
    eventually(WITHIN, "the first instance's writes are suspended", || {
        a.table_writes.is_suspended()
    })
    .await;
    assert!(
        a.reload_after_failed_change(&its_own_failure(), std::time::Duration::ZERO),
        "a reopen is asked for"
    );

    // The second instance takes the lease over while the first waits.
    eventually(WITHIN, "the second instance writes the dataset", || {
        *b_writes.borrow()
    })
    .await;
    assert_eq!(
        a.table_writes.after_suspension(),
        crate::catalog::AfterSuspension::Suspended,
        "precondition: the first instance does not know yet, so its request waits"
    );
    assert!(
        !reopens.has_changed().expect("the log is open"),
        "no reopen while the first instance's writes are suspended"
    );

    // The first instance reaches the location again: its renewal finds the
    // other holder, which ends its writes, and so the waiting request.
    a_path.cut.store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(WITHIN, a.test_wait_for_reopen_request())
        .await
        .expect("the waiting request ends once another instance holds the lease");
    assert_eq!(
        a.table_writes.after_suspension(),
        crate::catalog::AfterSuspension::Ended,
        "the first instance's writes ended"
    );
    assert!(
        !a.table_writes.is_suspended(),
        "the first instance's writes are no longer suspended"
    );
    assert!(
        !reopens.has_changed().expect("the log is open"),
        "no reopen is asked for a table that no longer writes"
    );
    assert!(
        *b_writes.borrow(),
        "the second instance still writes the dataset"
    );
    b.quiesce().await;
    a.quiesce().await;
}
