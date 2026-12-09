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

//! A replica's scan reads the files a view names until the data-file
//! retention after the view was last confirmed current, counted on a clock
//! that runs through host suspend, as the writer's reclaim does.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use object_store::memory::InMemory;

const TABLE: &str = "orders";
const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const ROWS: usize = 100;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

async fn open_catalog(bucket: &Arc<dyn ObjectStore>, access: Access) -> ObjectNativeCatalog {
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
    catalog
}

fn builder(
    bucket: &Arc<dyn ObjectStore>,
    data_url: &str,
    catalog: ObjectNativeCatalog,
    ctx: &SessionContext,
) -> CayenneTableProviderBuilder {
    CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env()).with_object_store(
        ObjectStoreConfig {
            url: url::Url::parse(data_url).expect("data url"),
            store: Arc::clone(bucket),
        },
    )
}

/// A writer's session with rows `1..=100` in files, and a replica's session
/// and table over the same location.
async fn writer_and_replica() -> (SessionContext, SessionContext, Arc<CayenneTableProvider>) {
    let (bucket, data_url, writer, _table) = writer().await;

    let replica = SessionContext::new();
    let replica_catalog = open_catalog(&bucket, Access::Replica).await;
    let table = Arc::new(
        builder(&bucket, &data_url, replica_catalog, &replica)
            .open(TABLE)
            .await
            .expect("open the replica's table"),
    );
    assert!(
        table.serves_from_writer(),
        "precondition: the replica serves the writer's commits"
    );
    // These tests exercise the head confirmation itself, so every query makes
    // one unless a test sets a lag.
    table.set_replica_view_lag(Duration::ZERO);
    replica
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the replica's table");
    (writer, replica, table)
}

/// A writer's table with rows `1..=100` in files, its session, and the
/// location's store and data path.
async fn writer() -> (
    Arc<dyn ObjectStore>,
    String,
    SessionContext,
    Arc<CayenneTableProvider>,
) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer_catalog = open_catalog(&bucket, Access::Writer).await;
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        writer_catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let writer = SessionContext::new();
    let table = builder(&bucket, &data_url, writer_catalog, &writer)
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                compaction_background_interval_ms: 0,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the writer's table");
    let table = Arc::new(table);
    writer
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the writer's table");
    writer
        .sql(&format!(
            "INSERT INTO {TABLE} SELECT value AS id, value * 10 AS v FROM generate_series(1, {ROWS})"
        ))
        .await
        .expect("plan the insert")
        .collect()
        .await
        .expect("insert");
    // Commit nothing more, so the replica's head stays put.
    table.quiesce().await;
    (bucket, data_url, writer, table)
}

/// The replica's scan of every row, planned now: planning confirms the head
/// unless the replica reuses a view within its lag.
async fn plan_scan(replica: &SessionContext) -> Arc<dyn ExecutionPlan> {
    replica
        .sql(&format!("SELECT id, v FROM {TABLE}"))
        .await
        .expect("plan the query")
        .create_physical_plan()
        .await
        .expect("plan the scan")
}

/// Execute `plan`, planned for this one execution.
async fn run(
    replica: &SessionContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> datafusion_common::Result<usize> {
    datafusion::physical_plan::collect(Arc::clone(plan), replica.task_ctx())
        .await
        .map(|batches| batches.iter().map(RecordBatch::num_rows).sum())
}

/// Require `result` to be the query-outlived-its-files error.
fn assert_outlived(result: datafusion_common::Result<usize>, retention: Duration, what: &str) {
    let error = result.expect_err(what);
    let expected = crate::dataset_storage::query_outlived_files_message(TABLE, retention);
    assert!(
        error.to_string().contains(&expected),
        "{what}: expected '{expected}', got: {error}"
    );
}

/// The view the replica's cache serves now.
fn cached_view(table: &CayenneTableProvider) -> Arc<ScanView> {
    Arc::clone(
        &table
            .scan_view_cache
            .latest_complete
            .load_full()
            .expect("a cached view")
            .view,
    )
}

/// A host suspend moves the writer's reclaim clock but not `Instant`: a scan
/// still running when the suspend has outlasted the retention since its
/// confirmation stops, instead of reading files the writer may have deleted.
#[tokio::test]
async fn a_replica_scan_stops_once_a_suspend_outlasts_the_retention() {
    let (_writer, replica, _table) = writer_and_replica().await;
    let retention = crate::metastore_layout::data_file_retention();
    let before = plan_scan(&replica).await;
    let after = plan_scan(&replica).await;
    assert_eq!(
        run(&replica, &before)
            .await
            .expect("read before the suspend"),
        ROWS
    );

    let _suspended =
        crate::boot_clock::test_clock::suspend_for(retention + Duration::from_secs(60));
    assert_outlived(
        run(&replica, &after).await,
        retention,
        "a scan past the retention on the suspend-counting clock",
    );
}

/// When the suspend-counting clock cannot be read, a replica's scan cannot
/// tell whether its files are still kept, and stops rather than risk reading
/// a reclaimed one, as the writer's gate refuses writes.
#[tokio::test]
async fn a_replica_scan_stops_when_the_boot_clock_cannot_be_read() {
    let (_writer, replica, _table) = writer_and_replica().await;
    let retention = crate::metastore_layout::data_file_retention();
    let _unreadable = crate::boot_clock::test_clock::unreadable();
    let plan = plan_scan(&replica).await;
    assert_outlived(
        run(&replica, &plan).await,
        retention,
        "a scan without a readable boot clock",
    );
}

/// A quiet replica keeps serving one cached view while each query confirms
/// the head again. Each confirmation proves the view's files were still
/// current then, so they stay for the retention from that confirmation: a
/// scan reads until the latest one's deadline, not the first one's.
#[tokio::test]
async fn a_reused_view_reads_until_its_latest_confirmation_ends() {
    let (_writer, replica, table) = writer_and_replica().await;
    let retention = Duration::from_secs(2);
    let _retention = crate::metastore_layout::test_retention::set(retention);

    let first_planned_after = Instant::now();
    let first = plan_scan(&replica).await;
    let first_planned = Instant::now();
    let view = cached_view(&table);

    tokio::time::sleep_until((first_planned_after + retention / 2).into()).await;
    let second_planned_after = Instant::now();
    let second = plan_scan(&replica).await;
    let third = plan_scan(&replica).await;
    let third_planned = Instant::now();
    assert!(
        Arc::ptr_eq(&view, &cached_view(&table)),
        "precondition: the later queries confirmed the head and reused the first view"
    );

    // Past the first confirmation's deadline, before the second's.
    tokio::time::sleep_until((first_planned + retention + Duration::from_millis(100)).into()).await;
    assert!(
        Instant::now() + Duration::from_millis(300) < second_planned_after + retention,
        "precondition: the test reached the window between the two deadlines in time"
    );
    assert_eq!(
        run(&replica, &second).await.expect(
            "a scan planned from the second confirmation reads past the first one's deadline"
        ),
        ROWS
    );
    assert_eq!(
        run(&replica, &first)
            .await
            .expect("the first scan reads the same files, which the later confirmations keep"),
        ROWS
    );

    tokio::time::sleep_until((third_planned + retention + Duration::from_millis(100)).into()).await;
    assert_outlived(
        run(&replica, &third).await,
        retention,
        "a scan past the latest confirmation's deadline",
    );
}

/// A query that reuses a view within the replica's lag reads no head, so it
/// confirms nothing and leaves the view's deadline where the last
/// confirmation put it.
#[tokio::test]
async fn a_reuse_without_a_head_read_keeps_the_deadline() {
    let (_writer, replica, table) = writer_and_replica().await;
    table.set_replica_view_lag(Duration::from_hours(1));
    let retention = Duration::from_secs(2);
    let _retention = crate::metastore_layout::test_retention::set(retention);

    let first_planned_after = Instant::now();
    let _first = plan_scan(&replica).await;
    let first_planned = Instant::now();
    let view = cached_view(&table);

    tokio::time::sleep_until((first_planned_after + retention / 2).into()).await;
    let reused = plan_scan(&replica).await;
    assert!(
        Arc::ptr_eq(&view, &cached_view(&table)),
        "precondition: the second query reused the first view within the lag"
    );

    tokio::time::sleep_until((first_planned + retention + Duration::from_millis(100)).into()).await;
    assert_outlived(
        run(&replica, &reused).await,
        retention,
        "a scan of a reused view past its only confirmation's deadline",
    );
}

/// Whether a scan is limited is decided when it is planned. A writer whose
/// gate lapses serves from the head for a while, and its scans of the cached
/// view are limited then; once a renewal reopens the gate, scans it plans of
/// that same view are its own again and read however long they run, while
/// the scan planned during the lapse keeps its deadline.
#[tokio::test]
async fn a_writer_scan_of_a_view_limited_during_a_lapse_is_not_limited() {
    let (_bucket, _data_url, writer, table) = writer().await;
    let retention = crate::metastore_layout::data_file_retention();
    let _writing = plan_scan(&writer).await;

    // The gate's deadline passes before a renewal extends it.
    table.table_writes.hold_until_boot_ns(0);
    assert!(
        table.serves_from_writer(),
        "precondition: with its gate lapsed, the table serves from the head"
    );
    let lapsed = plan_scan(&writer).await;
    let view = cached_view(&table);
    assert!(
        table.serves_from_writer(),
        "precondition: the gate stayed lapsed while the scan was planned"
    );

    // A continuous renewal reopens the gate.
    table.table_writes.hold_until_boot_ns(u64::MAX);
    assert!(
        !table.serves_from_writer(),
        "precondition: the reopened gate makes the table the writer again"
    );
    let reopened = plan_scan(&writer).await;
    assert!(
        Arc::ptr_eq(&view, &cached_view(&table)),
        "precondition: the writer planned its scan from the view cached during the lapse"
    );

    let _suspended =
        crate::boot_clock::test_clock::suspend_for(retention + Duration::from_secs(60));
    assert_eq!(
        run(&writer, &reopened)
            .await
            .expect("a scan planned while writing reads past the lapse's deadline"),
        ROWS
    );
    assert_outlived(
        run(&writer, &lapsed).await,
        retention,
        "a scan planned during the lapse, past its deadline",
    );
}

/// A replica's view serves queries for its lag, measured on a clock that runs
/// through host suspend: after a suspend longer than the lag, the next query
/// confirms the head and serves the commit made before the suspend, rather
/// than reuse a view `Instant` says is fresh.
#[tokio::test]
async fn a_replica_suspended_past_its_lag_confirms_the_head_again() {
    let (writer, replica, table) = writer_and_replica().await;
    // Shorter than the data-file retention, so a reused view's scan would
    // still read its files after the suspend, and answer with old rows.
    let lag = Duration::from_mins(10);
    assert!(lag * 2 < crate::metastore_layout::data_file_retention());
    table.set_replica_view_lag(lag);
    assert_eq!(
        plan_and_run(&replica)
            .await
            .expect("the replica's first query"),
        ROWS
    );
    writer
        .sql(&format!("DELETE FROM {TABLE} WHERE id <= {}", ROWS / 2))
        .await
        .expect("plan the writer's delete")
        .collect()
        .await
        .expect("the writer's delete");
    assert_eq!(
        plan_and_run(&replica)
            .await
            .expect("a query within the lag"),
        ROWS,
        "precondition: within its lag the replica serves its view"
    );

    let _suspended = crate::boot_clock::test_clock::suspend_for(lag * 2);
    assert_eq!(
        plan_and_run(&replica)
            .await
            .expect("a query after the suspend"),
        ROWS / 2,
        "after a suspend longer than its lag, the replica served a view older than the lag"
    );
}

/// [`a_lapsed_writer_taken_over_serves_the_new_writers_commit`] at the
/// default view lag: every query the lapsed writer starts at least the lag
/// after the new writer's commit returns it, and an earlier one returns
/// either the rows before it or after it, never anything else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lapsed_writer_taken_over_serves_the_new_writers_commit_within_the_default_lag() {
    let (bucket, data_url, lapsed, table) = writer().await;
    table.table_writes.hold_until_boot_ns(0);
    assert!(
        table.serves_from_writer(),
        "precondition: with its gate lapsed, the table serves from the head"
    );
    assert_eq!(
        plan_and_run(&lapsed)
            .await
            .expect("the lapsed writer reads its rows before a takeover"),
        ROWS
    );

    let next = SessionContext::new();
    let next_catalog = open_catalog(&bucket, Access::Writer).await;
    let next_table = Arc::new(
        builder(&bucket, &data_url, next_catalog, &next)
            .open(TABLE)
            .await
            .expect("open the new writer's table"),
    );
    next.register_table(TABLE, Arc::clone(&next_table) as Arc<dyn TableProvider>)
        .expect("register the new writer's table");
    next.sql(&format!("DELETE FROM {TABLE} WHERE id <= {}", ROWS / 2))
        .await
        .expect("plan the new writer's delete")
        .collect()
        .await
        .expect("the new writer's delete");
    let acknowledged = Instant::now();

    let lag = CayenneTableProvider::DEFAULT_REPLICA_VIEW_LAG;
    loop {
        let started = Instant::now();
        let rows = plan_and_run(&lapsed)
            .await
            .expect("the lapsed writer reads");
        if started >= acknowledged + lag {
            assert_eq!(
                rows,
                ROWS / 2,
                "a query started {:?} after the takeover's commit returned",
                started - acknowledged
            );
            break;
        }
        assert!(
            rows == ROWS || rows == ROWS / 2,
            "within the lag, the lapsed writer serves the rows before or after the commit, not {rows}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A writer whose gate lapses before a renewal may already have been taken
/// over: another instance takes the lease and commits a delete. The lapsed writer's
/// next query confirms the head against the location rather than its own
/// state, so it answers with the new writer's commit, never its own older
/// revision as if it were current.
#[tokio::test]
async fn a_lapsed_writer_taken_over_serves_the_new_writers_commit() {
    let (bucket, data_url, lapsed, table) = writer().await;
    // Each query during the lapse confirms the head rather than reuse a view.
    table.set_replica_view_lag(Duration::ZERO);
    assert_eq!(
        run(&lapsed, &plan_scan(&lapsed).await)
            .await
            .expect("the writer reads its own rows"),
        ROWS
    );

    // The gate's deadline passes before a renewal extends it.
    table.table_writes.hold_until_boot_ns(0);
    assert!(
        table.serves_from_writer(),
        "precondition: with its gate lapsed, the table serves from the head"
    );
    // A query during the lapse confirms the head while no other instance
    // has taken over yet.
    assert_eq!(
        run(&lapsed, &plan_scan(&lapsed).await)
            .await
            .expect("the lapsed writer reads its rows before a takeover"),
        ROWS
    );

    // Another instance takes the dataset over and commits more rows.
    let next = SessionContext::new();
    let next_catalog = open_catalog(&bucket, Access::Writer).await;
    let next_table = Arc::new(
        builder(&bucket, &data_url, next_catalog, &next)
            .open(TABLE)
            .await
            .expect("open the new writer's table"),
    );
    next.register_table(TABLE, Arc::clone(&next_table) as Arc<dyn TableProvider>)
        .expect("register the new writer's table");
    next.sql(&format!("DELETE FROM {TABLE} WHERE id <= {}", ROWS / 2))
        .await
        .expect("plan the new writer's delete")
        .collect()
        .await
        .expect("the new writer's delete");
    next_table.quiesce().await;
    assert_eq!(
        run(&next, &plan_scan(&next).await)
            .await
            .expect("the new writer reads its commit"),
        ROWS / 2,
        "precondition: the new writer committed the delete"
    );

    let read = async { run(&lapsed, &plan_scan(&lapsed).await).await };
    assert_eq!(
        read.await
            .expect("the lapsed writer reads the location's current state"),
        ROWS / 2,
        "the lapsed writer served its own older revision as current after a takeover"
    );
}

/// A store that, while armed, answers no request until it is disarmed: a
/// shared state location that stopped responding, then recovers.
#[derive(Debug)]
struct UnresponsiveStore {
    inner: Arc<dyn ObjectStore>,
    armed: tokio::sync::watch::Sender<bool>,
}

impl UnresponsiveStore {
    fn arm(&self, armed: bool) {
        self.armed.send_replace(armed);
    }

    async fn hang_if_armed(&self) {
        let mut armed = self.armed.subscribe();
        // The sender lives as long as the store, so the wait ends only when
        // the store is disarmed.
        let _ = armed.wait_for(|armed| !*armed).await;
    }
}

impl std::fmt::Display for UnresponsiveStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UnresponsiveStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for UnresponsiveStore {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.hang_if_armed().await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.hang_if_armed().await;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.hang_if_armed().await;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        let mut armed = self.armed.subscribe();
        let listing = self.inner.list(prefix);
        Box::pin(
            futures::stream::once(async move {
                let _ = armed.wait_for(|armed| !*armed).await;
                listing
            })
            .flatten(),
        )
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.hang_if_armed().await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.hang_if_armed().await;
        self.inner.copy_opts(from, to, options).await
    }
}

/// Queries that arrive together while the shared state location does not
/// answer all fail with *Location unreachable* once the confirmation they
/// waited behind times out, rather than each making its own attempt in turn.
#[tokio::test]
async fn queries_queued_behind_an_unanswered_confirmation_share_its_failure() {
    const QUERIES: usize = 3;
    let (bucket, data_url, _writer, _table) = writer().await;
    let unresponsive = Arc::new(UnresponsiveStore {
        inner: Arc::clone(&bucket),
        armed: tokio::sync::watch::Sender::new(false),
    });
    let replica = SessionContext::new();
    let replica_catalog = open_catalog(
        &(Arc::clone(&unresponsive) as Arc<dyn ObjectStore>),
        Access::Replica,
    )
    .await;
    let table = Arc::new(
        builder(&bucket, &data_url, replica_catalog, &replica)
            .open(TABLE)
            .await
            .expect("open the replica's table"),
    );
    // Every query confirms the head, so the queries below each need a read.
    table.set_replica_view_lag(Duration::ZERO);
    replica
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the replica's table");
    assert_eq!(
        run(&replica, &plan_scan(&replica).await)
            .await
            .expect("the replica reads while the location answers"),
        ROWS,
        "precondition: the replica serves the writer's rows"
    );

    // The location stops answering. Virtual time, so each unanswered head
    // read times out as soon as nothing else can run.
    unresponsive.arm(true);
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let query = || async {
        let result = replica
            .sql(&format!("SELECT id, v FROM {TABLE}"))
            .await
            .expect("plan the query")
            .create_physical_plan()
            .await;
        (result.map(|_| ()), started.elapsed())
    };
    let outcomes = futures::future::join_all((0..QUERIES).map(|_| query())).await;

    let deadline = crate::metastore_layout::HEAD_CONFIRM_DEADLINE;
    // With no lag, a query serves only state confirmed after it arrived.
    let expected_cause = format!(
        "did not respond, so the query fails rather than return results that may miss acknowledged writes. Retry once the location responds. Cause: no answer within {}",
        crate::metastore_layout::describe_duration(deadline)
    );
    let elapsed: Vec<Duration> = outcomes.iter().map(|(_, elapsed)| *elapsed).collect();
    for (result, _) in outcomes {
        let error = result.expect_err("a query while the location does not answer");
        assert!(
            error.to_string().contains(&expected_cause),
            "expected Location unreachable ('{expected_cause}'), got: {error}"
        );
    }
    assert!(
        elapsed.iter().all(|elapsed| *elapsed < deadline * 2),
        "every query should fail within one confirmation of arriving, not one after another; failed after {elapsed:?} (deadline {deadline:?})"
    );
    eprintln!("queries failed after {elapsed:?} (deadline {deadline:?})");

    // A query that arrives after those failures confirms the head again, so
    // once the location answers it is served rather than handed the old
    // failure.
    unresponsive.arm(false);
    assert_eq!(
        run(&replica, &plan_scan(&replica).await)
            .await
            .expect("the replica reads once the location answers again"),
        ROWS
    );
}

/// An UPDATE holds its table's `write_lock` while it rereads the rows it
/// changes. On a table that serves another instance's commits, that read
/// confirms the head, which takes the same lock: it refuses the write instead
/// of waiting for the lock its own statement holds, with the refusal of a
/// write already running. A read under another table's lock still confirms
/// the head and answers.
#[tokio::test]
async fn a_replica_read_under_its_own_write_lock_refuses_instead_of_waiting() {
    let (_writer, replica, table) = writer_and_replica().await;

    let own = Arc::new(table.write_lock_arc().lock_owned().await);
    let refused = tokio::time::timeout(
        Duration::from_secs(30),
        crate::provider::write_lock_held::scope(own, plan_and_run(&replica)),
    )
    .await
    .expect("the read returns rather than wait for the lock its task holds")
    .expect_err("the read under the table's own write lock is refused");
    let expected = runtime_status::write_stopped_off_writer_message(TABLE, None);
    assert!(
        refused.to_string().contains(&expected),
        "expected '{expected}', got: {refused}"
    );

    let other = Arc::new(Arc::new(tokio::sync::Mutex::new(())).lock_owned().await);
    let rows = tokio::time::timeout(
        Duration::from_secs(30),
        crate::provider::write_lock_held::scope(other, plan_and_run(&replica)),
    )
    .await
    .expect("the read under another lock answers")
    .expect("the read under another lock succeeds");
    assert_eq!(rows, ROWS);
}

/// A head confirmation that serves no lagged view (a search index's rebuild
/// follows every commit) fails with the strict text while the location does
/// not answer, whatever view lag the table's queries allow; a query names
/// the lag it allowed.
#[tokio::test]
async fn an_unanswered_confirmation_names_the_lag_its_caller_allowed() {
    let (bucket, data_url, _writer, _table) = writer().await;
    let unresponsive = Arc::new(UnresponsiveStore {
        inner: Arc::clone(&bucket),
        armed: tokio::sync::watch::Sender::new(false),
    });
    let replica = SessionContext::new();
    let replica_catalog = open_catalog(
        &(Arc::clone(&unresponsive) as Arc<dyn ObjectStore>),
        Access::Replica,
    )
    .await;
    let table = Arc::new(
        builder(&bucket, &data_url, replica_catalog, &replica)
            .open(TABLE)
            .await
            .expect("open the replica's table"),
    );
    table.set_replica_view_lag(Duration::from_millis(1_500));
    replica
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the replica's table");

    unresponsive.arm(true);
    tokio::time::pause();
    let strict = table
        .follow_committed_revision()
        .await
        .expect_err("a confirmation while the location does not answer");
    assert!(
        strict
            .to_string()
            .contains("rather than return results that may miss acknowledged writes."),
        "the strict caller's error: {strict}"
    );
    let query = plan_and_run(&replica)
        .await
        .expect_err("a query while the location does not answer");
    assert!(
        query.to_string().contains(
            "rather than return results that may miss writes acknowledged more than 1500 ms before the query."
        ),
        "the query's error: {query}"
    );
}

/// A writer whose gate lapses serves from the head and reuses views within
/// its lag, but never one captured before its own acknowledged commit: the
/// commit changed what a scan reads, whatever the view's age.
#[tokio::test]
async fn a_writer_whose_gate_lapses_never_serves_a_view_from_before_its_own_commit() {
    let (_bucket, _data_url, writer, table) = writer().await;
    table.set_replica_view_lag(Duration::from_hours(1));
    assert_eq!(
        plan_and_run(&writer)
            .await
            .expect("the writer reads its rows"),
        ROWS
    );
    writer
        .sql(&format!("DELETE FROM {TABLE} WHERE id <= {}", ROWS / 2))
        .await
        .expect("plan the writer's delete")
        .collect()
        .await
        .expect("the writer's delete");

    table.table_writes.hold_until_boot_ns(0);
    assert!(
        table.serves_from_writer(),
        "precondition: with its gate lapsed, the table serves from the head"
    );
    assert_eq!(
        plan_and_run(&writer)
            .await
            .expect("the lapsed writer reads"),
        ROWS / 2,
        "the lapsed writer served a view from before its own acknowledged delete"
    );
}

/// A read under the table's own `write_lock` is refused even when a view
/// within the lag could serve it: the statement holding the lock writes on
/// what it reads, and a view up to the lag old could lose an update.
#[tokio::test]
async fn a_replica_read_under_its_own_write_lock_refuses_a_view_within_the_lag() {
    let (_writer, replica, table) = writer_and_replica().await;
    table.set_replica_view_lag(Duration::from_hours(1));
    assert_eq!(
        plan_and_run(&replica)
            .await
            .expect("the replica's first query"),
        ROWS
    );

    let own = Arc::new(table.write_lock_arc().lock_owned().await);
    let refused = tokio::time::timeout(
        Duration::from_secs(30),
        crate::provider::write_lock_held::scope(own, plan_and_run(&replica)),
    )
    .await
    .expect("the read returns rather than wait for the lock its task holds")
    .expect_err("the read under the table's own write lock is refused");
    let expected = runtime_status::write_stopped_off_writer_message(TABLE, None);
    assert!(
        refused.to_string().contains(&expected),
        "expected '{expected}', got: {refused}"
    );
}

/// Plan the replica's scan of every row and run it.
async fn plan_and_run(replica: &SessionContext) -> datafusion_common::Result<usize> {
    let plan = replica
        .sql(&format!("SELECT id, v FROM {TABLE}"))
        .await?
        .create_physical_plan()
        .await?;
    run(replica, &plan).await
}
