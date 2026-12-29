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

//! A table that another table of its instance replaced, and that something still
//! queries, serves what its replacement commits: also after a late renewal of the
//! writer lease, and after a reload that was dropped or failed part way.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{
    NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use arrow::array::Int64Array;
use object_store::memory::InMemory;
use object_store_sim::Op;
use object_store_sim::fault::FaultStore;

const TABLE: &str = "orders";
const IN_TIME: Duration = Duration::from_secs(30);

/// A table and the one that replaced it, as a reload of the dataset opens it.
struct Tables {
    session: SessionContext,
    table: Arc<CayenneTableProvider>,
    other_session: SessionContext,
    other: Arc<CayenneTableProvider>,
    requests: Arc<FaultStore>,
}

fn builder(
    bucket: &Arc<dyn ObjectStore>,
    catalog: &Arc<ObjectNativeCatalog>,
    data_url: &str,
) -> CayenneTableProviderBuilder {
    CayenneTableProviderBuilder::new(
        Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
        SessionContext::new().runtime_env(),
    )
    .with_object_store(ObjectStoreConfig {
        url: url::Url::parse(data_url).expect("data url"),
        store: Arc::clone(bucket),
    })
}

fn options(data_url: &str) -> CreateTableOptions {
    CreateTableOptions {
        table_name: TABLE.to_string(),
        schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        primary_key: vec!["id".to_string()],
        on_conflict: Some(OnConflict::Upsert(
            datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
                "id".to_string(),
            ]),
        )),
        base_path: data_url.to_string(),
        partition_column: None,
        vortex_config: VortexConfig {
            cdc_durability: crate::metadata::CdcDurability::File,
            deletion_mode: crate::metadata::DeletionMode::Key,
            compaction_background_interval_ms: 0,
            ..VortexConfig::default()
        },
    }
}

fn session_of(table: &Arc<CayenneTableProvider>) -> SessionContext {
    let session = SessionContext::new();
    session
        .register_table(TABLE, Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("register the table");
    session
}

async fn in_time<F: std::future::Future>(what: &str, work: F) -> F::Output {
    tokio::time::timeout(IN_TIME, work)
        .await
        .unwrap_or_else(|_| panic!("{what} did not end in time"))
}

async fn query(ctx: &SessionContext) -> datafusion_common::Result<Vec<RecordBatch>> {
    in_time("the query", async {
        ctx.sql(&format!("SELECT id FROM {TABLE} ORDER BY id"))
            .await?
            .collect()
            .await
    })
    .await
}

async fn ids(ctx: &SessionContext) -> Vec<i64> {
    ids_in(&query(ctx).await.expect("query"))
}

fn ids_in(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 ids")
                .values()
                .to_vec()
        })
        .collect()
}

async fn count(ctx: &SessionContext) -> i64 {
    let batches = in_time("the count", async {
        ctx.sql(&format!("SELECT COUNT(*) FROM {TABLE}"))
            .await
            .expect("plan the count")
            .collect()
            .await
            .expect("count")
    })
    .await;
    ids_in(&batches)[0]
}

async fn insert(ctx: &SessionContext, values: &str) {
    in_time("the insert", async {
        ctx.sql(&format!("INSERT INTO {TABLE} VALUES {values}"))
            .await
            .expect("plan the insert")
            .collect()
            .await
            .expect("insert")
    })
    .await;
}

async fn flush(table: &CayenneTableProvider) -> u64 {
    in_time("the flush", table.checkpoint_inlined_data())
        .await
        .expect("flush")
}

/// A table that writes its dataset, before a reload.
struct Original {
    bucket: Arc<dyn ObjectStore>,
    catalog: Arc<ObjectNativeCatalog>,
    data_url: String,
    session: SessionContext,
    table: Arc<CayenneTableProvider>,
    requests: Arc<FaultStore>,
}

impl Original {
    fn replacement(&self) -> CayenneTableProviderBuilder {
        builder(&self.bucket, &self.catalog, &self.data_url)
            .with_snapshot_dir_pins(self.table.snapshot_dir_pins())
    }

    /// As a reload of the dataset does: it creates the table again.
    async fn open_replacement(&self) -> CatalogResult<CayenneTableProvider> {
        in_time(
            "opening the replacement",
            self.replacement().create(options(&self.data_url)),
        )
        .await
    }

    async fn replaced(self) -> Tables {
        let other = Arc::new(self.open_replacement().await.expect("open the replacement"));
        assert!(self.table.is_handed_over());
        let other_session = session_of(&other);
        assert_eq!(ids(&other_session).await, [1, 2, 3, 4, 5], "of the other");
        Tables {
            session: self.session,
            table: self.table,
            other_session,
            other,
            requests: self.requests,
        }
    }
}

/// Both tables have served ids 1 to 5, which wait inline.
async fn tables() -> Tables {
    original().await.replaced().await
}

fn new_data_url(catalog: &ObjectNativeCatalog) -> String {
    format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    )
}

/// It has served ids 1 to 5, which wait inline.
async fn original() -> Original {
    let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let bucket: Arc<dyn ObjectStore> = Arc::clone(&requests) as _;
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(&bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
        NativeCatalogConfig::default(),
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let catalog = Arc::new(catalog);
    let data_url = new_data_url(&catalog);
    let table = builder(&bucket, &catalog, &data_url)
        .create(options(&data_url))
        .await
        .expect("create the table");
    table.set_replica_view_lag(Duration::ZERO);
    let table = Arc::new(table);
    let session = session_of(&table);
    insert(&session, "(1), (2), (3), (4), (5)").await;
    assert_eq!(ids(&session).await, [1, 2, 3, 4, 5], "of the table");
    Original {
        bucket,
        catalog,
        data_url,
        session,
        table,
        requests,
    }
}

/// Who follows the head while the renewal is late.
#[derive(Clone, Copy)]
enum Follower {
    Query,
    Index,
}

/// How its reload ends, before it changes the table.
#[derive(Clone, Copy, PartialEq)]
enum End {
    FollowerDropped,
    Fails,
}

/// The replacement moves the inline rows to a file. While the renewal is late, the
/// replaced table reloads. Then the renewal lands.
async fn resumed_after_a_late_reload(follower: Follower, end: End) -> Tables {
    let t = tables().await;
    assert_eq!(flush(&t.other).await, 5);
    assert!(t.table.table_writes.suspend(), "the gate was open");
    let (reached, at_inline) = tokio::sync::oneshot::channel();
    let (go_on, held) = tokio::sync::oneshot::channel::<()>();
    *t.table.test_followed_inline_entries_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = reached.send(());
            let _ = held.await;
            assert!(end != End::Fails, "the reload fails here");
        })
    }));
    let (session, table) = (t.session.clone(), Arc::clone(&t.table));
    let following = tokio::spawn(async move {
        match follower {
            Follower::Query => assert_eq!(ids(&session).await, [1, 2, 3, 4, 5], "while late"),
            Follower::Index => {
                table.follow_committed_revision().await.expect("follow");
            }
        }
    });
    tokio::time::timeout(IN_TIME, at_inline)
        .await
        .expect("the reload reaches the inline rows in time")
        .expect("the reload reaches the inline rows");
    if end == End::FollowerDropped {
        following.abort();
        assert!(
            in_time("the follower", following)
                .await
                .is_err_and(|error| error.is_cancelled())
        );
        assert!(unfinished(&t.table), "the reload was dropped part way");
        t.table.table_writes.set(true);
        // Nothing waits for this if dropping the follower dropped its reload.
        let _ = go_on.send(());
    } else {
        go_on.send(()).expect("the reload waits");
        assert!(
            in_time("the follower", following)
                .await
                .is_err_and(|error| error.is_panic())
        );
        assert!(unfinished(&t.table), "the reload failed part way");
        t.table.table_writes.set(true);
    }
    assert!(t.table.writes_dataset(), "the renewal landed");
    t
}

fn unfinished(table: &CayenneTableProvider) -> bool {
    table
        .replica_catalog_reload_incomplete
        .load(Ordering::Acquire)
}

async fn serves_each_row_once_after_the_renewal(follower: Follower, end: End) {
    let t = resumed_after_a_late_reload(follower, end).await;
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5]);
    assert!(!unfinished(&t.table), "the reload finished");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reload_whose_query_was_dropped_serves_each_row_once() {
    serves_each_row_once_after_the_renewal(Follower::Query, End::FollowerDropped).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reload_whose_index_follower_was_dropped_serves_each_row_once() {
    serves_each_row_once_after_the_renewal(Follower::Index, End::FollowerDropped).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reload_that_failed_part_way_serves_each_row_once() {
    serves_each_row_once_after_the_renewal(Follower::Query, End::Fails).await;
}

/// The store fails the reload's read of the schema.
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_whose_read_the_store_failed_serves_each_row_once() {
    let t = tables().await;
    assert_eq!(flush(&t.other).await, 5);
    assert!(t.table.table_writes.suspend(), "the gate was open");
    t.requests
        .fail_while(Op::Get, |path| path.as_ref().contains("/blobs/"));
    let error = query(&t.session)
        .await
        .expect_err("the store fails the read");
    assert!(error.to_string().contains("failed before I/O"), "{error}");
    t.requests.clear_rules();
    assert!(unfinished(&t.table), "the reload is part way");
    t.table.table_writes.set(true);
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5]);
    assert!(!unfinished(&t.table), "the reload finished");
}

/// The renewal lands while the table reloads, and the replacement moves an inline
/// row to a file after the reload read the files.
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_that_the_replacements_flush_overtakes_serves_each_row_once() {
    let t = tables().await;
    assert_eq!(flush(&t.other).await, 5);
    insert(&t.other_session, "(6)").await;
    assert!(t.table.table_writes.suspend(), "the gate was open");
    let (table, other) = (Arc::clone(&t.table), Arc::clone(&t.other));
    let (flushed, taken) = tokio::sync::oneshot::channel();
    *t.table.test_followed_inline_entries_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            table.table_writes.set(true);
            let _ = flushed.send(flush(&other).await);
        })
    }));
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "meanwhile");
    assert_eq!(taken.await.expect("the flush ran"), 1);
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "afterwards");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_serves_what_its_replacement_commits() {
    let t = tables().await;
    insert(&t.other_session, "(6)").await;
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "inline");
    assert_eq!(flush(&t.other).await, 6);
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "in a file");
    insert(&t.other_session, "(5), (7)").await;
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6, 7], "in both");
}

/// The refresh already waits for the table to stop writing when it is replaced. On
/// one thread, a refresh that watches for that has reached its wait.
#[tokio::test]
async fn a_replaced_table_follows_its_replacement_between_queries() {
    let original = original().await;
    let refresh = tokio::spawn(CayenneTableProvider::run_replica_view_refresh(
        Arc::downgrade(&original.table),
    ));
    in_time("starting the refresh", async {
        while original.table.write_admission.replaced_watchers() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let t = original.replaced().await;
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5]);
    insert(&t.other_session, "(6)").await;
    let table_id = t.other.table_id();
    let committed = t
        .other
        .metadata_catalog()
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog")
        .current_state(table_id)
        .await
        .expect("the committed state");
    let entries = |state: &DatasetStateReader| -> HashSet<String> {
        let entries = state.get_inlined_data(table_id);
        entries.into_iter().map(|entry| entry.inlined_id).collect()
    };
    let inserted = entries(&committed);
    assert_eq!(inserted.len(), 2, "one inline entry for each insert");
    // The insert's statistics commit later, so the state it follows can be a newer one.
    let followed = tokio::time::timeout(IN_TIME / 2, async {
        while !t
            .table
            .replica_catalog_view
            .load()
            .as_ref()
            .is_some_and(|view| inserted.is_subset(&entries(&view.reader)))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    refresh.abort();
    assert!(
        followed.is_ok(),
        "no query ran, and the table stayed behind"
    );
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6]);
}

/// A query reads the replaced table between the buffering and the commit of the
/// replacement's write. The next one serves the write.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_serves_a_write_it_first_found_buffered() {
    let t = tables().await;
    // Reserves the sequence numbers the buffered write takes one of.
    insert(&t.other_session, "(6)").await;
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "before");
    let ((), commit) =
        crate::catalog::with_same_record_commits(insert(&t.other_session, "(7)")).await;
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "while buffered");
    in_time("the commit", async {
        commit
            .commit_pending_for(t.other.metadata_catalog().as_ref(), t.other.table_id())
            .await
            .expect("commit");
        commit.publish().await;
        commit.run().await;
    })
    .await;
    let all = [1, 2, 3, 4, 5, 6, 7];
    assert_eq!(ids(&t.other_session).await, all, "of the replacement");
    assert_eq!(ids(&t.session).await, all, "of the replaced table");
}

/// The table last captured its view longer ago than a query of another instance's
/// files may read them. A reload replaces it once a query has chosen that view.
#[tokio::test]
async fn a_query_that_a_replacement_overtakes_is_not_stopped() {
    let retention = Duration::from_secs(5);
    let _restore = crate::metastore_layout::test_retention::set(retention);
    let original = Arc::new(original().await);
    tokio::time::sleep(retention + Duration::from_millis(100)).await;
    let (reloading, replacement) = (Arc::clone(&original), Arc::new(ParkingMutex::new(None)));
    let opened = Arc::clone(&replacement);
    *original.table.test_post_scan_view_selection_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            *opened.lock() = Some(reloading.open_replacement().await);
        })
    }));
    assert_eq!(ids(&original.session).await, [1, 2, 3, 4, 5]);
    replacement
        .lock()
        .take()
        .expect("the reload ran")
        .expect("open the replacement");
}

/// Its instance writes the dataset, so it is no replica of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_reports_no_replica_lag() {
    let t = tables().await;
    insert(&t.other_session, "(6)").await;
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6]);
    assert_eq!(t.table.replica_lag(), None);
    assert!(t.table.table_writes.suspend(), "the gate was open");
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "while late");
    assert!(t.table.replica_lag().is_some(), "while late");
}

/// The store fails the open of the replacement, which has changed nothing.
async fn failed_to_open(original: &Original) {
    original
        .requests
        .fail_while(Op::Get, |path| path.as_ref().contains("/blobs/"));
    let error = original
        .open_replacement()
        .await
        .expect_err("the store fails the open");
    assert!(error.to_string().contains("failed before I/O"), "{error}");
    let error = in_time(
        "opening the replacement",
        original.replacement().open(TABLE),
    )
    .await
    .expect_err("the store fails the open");
    assert!(error.to_string().contains("failed before I/O"), "{error}");
    assert!(original.table.is_handed_over());
}

/// The table has handed its dataset over, and nothing replaces it. It serves the
/// rows it holds while the store fails, and those of the replacement that opens.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_whose_replacement_failed_to_open_serves_on() {
    let original = original().await;
    failed_to_open(&original).await;
    assert_eq!(ids(&original.session).await, [1, 2, 3, 4, 5], "meanwhile");
    original.requests.clear_rules();
    assert_eq!(ids(&original.session).await, [1, 2, 3, 4, 5], "afterwards");
    let t = original.replaced().await;
    insert(&t.other_session, "(6)").await;
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "inline");
    assert_eq!(flush(&t.other).await, 6);
    assert_eq!(ids(&t.session).await, [1, 2, 3, 4, 5, 6], "in a file");
}

/// What the table wrote before its renewal was late.
#[derive(Clone, Copy, Debug)]
enum Wrote {
    Inline,
    File,
    Both,
}

/// Nothing replaced the table. While its renewal is late, a query's reload is
/// dropped or fails part way. Then the renewal lands.
async fn writer_resumed_after_a_late_reload(wrote: Wrote, end: End) -> (Original, Vec<i64>) {
    let original = original().await;
    let mut rows = vec![1, 2, 3, 4, 5];
    if matches!(wrote, Wrote::File | Wrote::Both) {
        assert_eq!(flush(&original.table).await, 5);
    }
    if matches!(wrote, Wrote::Both) {
        insert(&original.session, "(5), (6)").await;
        rows.push(6);
    }
    assert!(original.table.table_writes.suspend(), "the gate was open");
    let (reached, at_inline) = tokio::sync::oneshot::channel();
    *original.table.test_followed_inline_entries_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = reached.send(());
            assert!(end != End::Fails, "the reload fails here");
            std::future::pending::<()>().await;
        })
    }));
    let session = original.session.clone();
    let following = tokio::spawn(async move { query(&session).await });
    in_time("reaching the inline rows", at_inline)
        .await
        .expect("the reload reaches the inline rows");
    if end == End::FollowerDropped {
        following.abort();
    }
    in_time("the follower", following)
        .await
        .expect_err("the reload does not finish");
    assert!(unfinished(&original.table), "the reload is part way");
    original.table.table_writes.set(true);
    assert!(original.table.writes_dataset(), "the renewal landed");
    (original, rows)
}

/// The table holds each row once, and goes on writing.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_whose_late_reload_ended_part_way_serves_each_row_once() {
    for wrote in [Wrote::Inline, Wrote::File, Wrote::Both] {
        for end in [End::FollowerDropped, End::Fails] {
            let (original, mut rows) = writer_resumed_after_a_late_reload(wrote, end).await;
            assert_eq!(ids(&original.session).await, rows, "{wrote:?}");
            insert(&original.session, "(1), (7)").await;
            rows.push(7);
            assert_eq!(ids(&original.session).await, rows, "{wrote:?}: inline");
            flush(&original.table).await;
            assert_eq!(ids(&original.session).await, rows, "{wrote:?}: in a file");
        }
    }
}

/// The same table, once a replacement of it failed to open. The last view still
/// answers when nothing was written since. Any other query needs the reload, and
/// fails while the store does.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_reload_that_ended_part_way_serves_each_row_once_after_a_failed_open() {
    for wrote in [Wrote::Inline, Wrote::File, Wrote::Both] {
        let (original, rows) =
            writer_resumed_after_a_late_reload(wrote, End::FollowerDropped).await;
        failed_to_open(&original).await;
        if matches!(wrote, Wrote::Inline) {
            assert_eq!(ids(&original.session).await, rows, "{wrote:?}: meanwhile");
        } else {
            let meanwhile = query(&original.session).await;
            let error = meanwhile.expect_err("the reload cannot finish");
            assert!(error.to_string().contains("failed before I/O"), "{error}");
        }
        original.requests.clear_rules();
        assert_eq!(ids(&original.session).await, rows, "{wrote:?}: afterwards");
        if !matches!(wrote, Wrote::Inline) {
            assert!(
                !unfinished(&original.table),
                "{wrote:?}: the reload finished"
            );
        }
    }
}

/// The replacement has stored new settings and a wider schema when the store fails
/// its open. The table serves its rows, also those it reads from the catalog again.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_whose_replacement_failed_after_it_widened_the_schema_serves_on() {
    let original = original().await;
    assert_eq!(flush(&original.table).await, 5);
    insert(&original.session, "(5), (6)").await;
    let mut wider = options(&original.data_url);
    wider.schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("added", DataType::Int64, true),
    ]));
    wider.vortex_config.schema_evolution = crate::metadata::SchemaEvolutionMode::Widen;
    wider.vortex_config.sort_columns = vec!["id".to_string()];
    original
        .catalog
        .create_table(wider.clone())
        .await
        .expect("store the settings and the schema");
    let stored = original.catalog.get_table(TABLE).await.expect("the table");
    assert_eq!(stored.schema.fields().len(), 2);
    assert_eq!(stored.vortex_config.sort_columns, ["id"]);
    failed_to_open(&original).await;
    for from in ["its caches", "the catalog"] {
        assert_eq!(ids(&original.session).await, [1, 2, 3, 4, 5, 6], "{from}");
        assert_eq!(count(&original.session).await, 6, "{from}");
        original.table.rebuild_scan_inputs_on_next_read();
    }
    original.requests.clear_rules();
    let other = in_time(
        "opening the replacement",
        original.replacement().create(wider),
    )
    .await
    .expect("open the replacement");
    assert_eq!(ids(&session_of(&Arc::new(other))).await, [1, 2, 3, 4, 5, 6]);
    assert_eq!(
        ids(&original.session).await,
        [1, 2, 3, 4, 5, 6],
        "afterwards"
    );
    assert_eq!(count(&original.session).await, 6, "afterwards");
}

/// The dataset was dropped, so the replacement creates another table, and the
/// table it takes over from no longer answers from the state it loaded.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_whose_dataset_was_dropped_is_replaced_before_the_next_is_created() {
    let original = original().await;
    let stored = original.catalog.get_table(TABLE).await.expect("the table");
    assert!(original.catalog.drop_table(TABLE).await.expect("drop"));
    let data_url = new_data_url(&original.catalog);
    // The catalog creates each dataset in a new folder of its own (#18343).
    let folders = format!("{}/{TABLE}-", original.catalog.datasets_prefix());
    let dropped = stored
        .path
        .strip_prefix("s3://bucket/")
        .and_then(|url| url.strip_suffix("data"))
        .expect("the folder of the dropped dataset")
        .to_string();
    assert!(dropped.starts_with(&folders), "{dropped}");
    for op in [Op::Create, Op::Cas, Op::Put] {
        let (folders, dropped) = (folders.clone(), dropped.clone());
        original.requests.fail_while(op, move |path| {
            path.as_ref().starts_with(&folders) && !path.as_ref().starts_with(&dropped)
        });
    }
    assert!(!original.table.write_admission.is_replaced(), "before");
    let error = in_time(
        "the create",
        builder(&original.bucket, &original.catalog, &data_url)
            .with_snapshot_dir_pins(original.table.snapshot_dir_pins())
            .create(options(&data_url)),
    )
    .await
    .expect_err("the store fails the create");
    assert!(error.to_string().contains("failed before I/O"), "{error}");
    assert!(original.table.write_admission.is_replaced());
}
