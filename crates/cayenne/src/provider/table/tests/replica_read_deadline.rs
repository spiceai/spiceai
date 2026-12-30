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
    writer_with_offset(0, VortexConfig::default()).await
}

async fn writer_with_offset(
    offset: i64,
    config: VortexConfig,
) -> (
    Arc<dyn ObjectStore>,
    String,
    SessionContext,
    Arc<CayenneTableProvider>,
) {
    writer_reusing_views(offset, config, ScanViewReuse::default()).await
}

/// [`writer_with_offset`], with how the writer's scans reuse a cached view.
async fn writer_reusing_views(
    offset: i64,
    config: VortexConfig,
    reuse: ScanViewReuse,
) -> (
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
    let config = VortexConfig {
        compaction_background_interval_ms: 0,
        inline_max_rows: 0,
        inline_max_bytes: 0,
        ..config
    };
    let table = builder(&bucket, &data_url, writer_catalog, &writer)
        .with_scan_view_reuse(reuse)
        .with_context(CayenneContext::new(&config, writer.runtime_env(), TABLE))
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: config,
        })
        .await
        .expect("create the writer's table");
    let table = Arc::new(table);
    writer
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the writer's table");
    writer
        .sql(&format!(
            "INSERT INTO {TABLE} SELECT value AS id, value * 10 + {offset} AS v FROM generate_series(1, {ROWS})"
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

/// The lag a table reports to the caches is the lag its scans reuse a view
/// within whenever it may write. A writer whose gate lapses reuses a view only
/// at its current input for a while, and its own lag again once a renewal
/// reopens the gate: it serves the view it cached before the lapse. A change
/// recorded during the lapse is read through that lag afterwards, so the lag
/// reported then is still the writer's. A replica, which never writes, reports
/// none.
#[tokio::test]
async fn a_writer_whose_gate_lapsed_reports_the_read_lag_it_applies_once_it_reopens() {
    let lag = Duration::from_secs(5);
    let (bucket, data_url, writer, table) =
        writer_reusing_views(0, VortexConfig::default(), ScanViewReuse::WithinLag(lag)).await;
    assert_eq!(table.read_lag(), lag, "a writer reports its own lag");
    let _warm = plan_scan(&writer).await;
    let warmed = cached_view(&table);

    // The gate's deadline passes before a renewal extends it.
    table.table_writes.hold_until_boot_ns(0);
    assert!(
        table.serves_from_writer() && !table.only_follows(),
        "precondition: with its gate lapsed, the table serves from the head and may write again"
    );
    assert_eq!(
        table.read_lag(),
        lag,
        "a change recorded while the gate is lapsed is read through the writer's lag once it reopens"
    );

    // A continuous renewal reopens the gate: the view cached before the lapse is
    // served again, within the writer's lag.
    table.table_writes.hold_until_boot_ns(u64::MAX);
    let _reopened = plan_scan(&writer).await;
    assert!(
        Arc::ptr_eq(&warmed, &cached_view(&table)),
        "precondition: the reopened writer reuses the view it cached before the lapse"
    );
    assert_eq!(table.read_lag(), lag);

    let replica = SessionContext::new();
    let replica_catalog = open_catalog(&bucket, Access::Replica).await;
    let follower = builder(&bucket, &data_url, replica_catalog, &replica)
        .with_scan_view_reuse(ScanViewReuse::WithinLag(lag))
        .open(TABLE)
        .await
        .expect("open the replica's table");
    assert!(
        follower.only_follows(),
        "precondition: a replica's table never writes"
    );
    assert_eq!(
        follower.read_lag(),
        Duration::ZERO,
        "a table that only follows reuses a view only at its current input"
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

/// A writer whose gate lapses before a renewal may already have been taken
/// over: another instance takes the lease and commits a delete. The lapsed writer's
/// next query confirms the head against the location rather than its own
/// state, so it answers with the new writer's commit, never its own older
/// revision as if it were current.
#[tokio::test]
async fn a_lapsed_writer_taken_over_serves_the_new_writers_commit() {
    let (bucket, data_url, lapsed, table) = writer().await;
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

/// A scan on a session marked `CurrentScanView` (the runtime marks a write
/// statement's) confirms the head even when the replica holds a view within
/// its lag, so a write reads every commit acknowledged before it started;
/// a query on an unmarked session still serves the view.
#[tokio::test]
async fn a_write_statements_read_of_a_replica_confirms_the_head_within_the_lag() {
    let (writer, replica, table) = writer_and_replica().await;
    table.set_replica_view_lag(Duration::from_hours(1));
    let write_statement = SessionContext::new_with_config(
        util::session_state::session_config()
            .with_extension(Arc::new(util::session_state::CurrentScanView)),
    );
    write_statement
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the replica's table on the write statement's session");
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
        "precondition: within its lag a query serves the view from before the delete"
    );
    assert_eq!(
        plan_and_run(&write_statement)
            .await
            .expect("the write statement's read"),
        ROWS / 2,
        "a write statement's read served a view from before an acknowledged delete"
    );
}

/// The replica's view build publishes its view for other queries whether or
/// not the query that started it is still there. A query that reuses that view
/// within the lag reads it: the head was confirmed before the build, so its
/// files are kept for the retention from then.
#[test]
fn a_view_whose_first_query_went_away_still_serves_the_next() {
    // One blocking thread, so occupying it holds the view build back.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .expect("a runtime with one blocking thread")
        .block_on(async {
            let (_writer, replica, table) = writer_and_replica().await;
            table.set_replica_view_lag(Duration::from_hours(1));
            // Views build in the background, as on a served table.
            table
                .weak_self
                .set(Arc::downgrade(&table))
                .expect("the table has no self-reference yet");

            let (release, held) = std::sync::mpsc::channel::<()>();
            *table.test_post_scan_input_validation_hook.lock() = Some(Box::new(move || {
                Box::pin(async move {
                    task::spawn_blocking(move || held.recv());
                })
            }));
            let mut first = Box::pin(plan_scan(&replica));
            tokio::time::timeout(Duration::from_secs(30), async {
                while table.scan_view_cache.in_flight.lock().is_empty() {
                    assert!(
                        futures::poll!(first.as_mut()).is_pending(),
                        "precondition: the first query waits for its view"
                    );
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the first query starts a view build");
            drop(first);
            assert!(
                table.scan_view_cache.latest_complete.load().is_none(),
                "precondition: the first query went away before its view was built"
            );
            release.send(()).expect("release the view build");
            tokio::time::timeout(Duration::from_secs(30), async {
                while table.scan_view_cache.latest_complete.load().is_none() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the build publishes its view without the first query");
            assert_ne!(
                cached_view(&table).raw.scan_guard.current_at_boot_ns(),
                0,
                "the view was published without when its files were known current"
            );
            let rows = tokio::time::timeout(Duration::from_secs(30), plan_and_run(&replica))
                .await
                .expect("the second query finishes")
                .expect("a query of the published view");
            assert_eq!(rows, ROWS);
        });
}

/// A capture without a head read, as one under way when the table lost its
/// write lease is, can hold the rows and the files of different commits. It is
/// refused, and a replica's query confirms the head and answers.
#[tokio::test]
async fn a_replica_refuses_a_capture_without_a_head_read() {
    let (_writer, replica, table) = writer_and_replica().await;
    table.set_replica_view_lag(Duration::from_hours(1));
    let Err(refused) = table
        .scan_view_at_current_input(ScanViewReuse::WithinLag(Duration::ZERO))
        .await
    else {
        panic!("a capture without a head read is kept");
    };
    assert!(refused.to_string().contains(TABLE), "{refused}");
    assert_eq!(
        plan_and_run(&replica)
            .await
            .expect("a query after a refused capture"),
        ROWS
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

async fn mirror_copy_objects(source: &Arc<dyn ObjectStore>, copy: &Arc<dyn ObjectStore>) {
    let keys: Vec<_> = source
        .list(None)
        .map_ok(|meta| meta.location)
        .try_collect()
        .await
        .expect("list writer objects");
    for key in keys {
        let bytes = source
            .get(&key)
            .await
            .expect("read writer object")
            .bytes()
            .await
            .expect("read writer bytes");
        copy.put(&key, bytes.into())
            .await
            .expect("replicate object");
    }
}

async fn open_copy(
    copy_store: &Arc<dyn ObjectStore>,
) -> (SessionContext, Arc<CayenneTableProvider>) {
    use crate::metastore::object_native::ReplicatedLocation;

    let replica = SessionContext::new();
    let catalog = ObjectNativeCatalog::open_read_replica_at(
        Arc::clone(copy_store),
        ObjectStorePath::from(CATALOG_PREFIX),
        ReplicatedLocation {
            recorded_address: Arc::from("s3://bucket/state"),
            configured_address: Arc::from("s3://copy/state"),
        },
        NativeCatalogConfig::default(),
    )
    .await
    .expect("open the copy's catalog");
    let data_url = catalog.get_table(TABLE).await.expect("copy metadata").path;
    let table = Arc::new(
        builder(copy_store, &data_url, catalog, &replica)
            .open(TABLE)
            .await
            .expect("open the copy's table"),
    );
    assert!(table.follows_late_arrival());
    assert!(table.replica_catalog_view.load().is_none());
    replica
        .register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the copy's table");
    (replica, table)
}

async fn data_file(store: &Arc<dyn ObjectStore>) -> (ObjectStorePath, bytes::Bytes) {
    let files: Vec<_> = store
        .list(None)
        .try_filter(|meta| futures::future::ready(meta.location.as_ref().ends_with(".vortex")))
        .try_collect()
        .await
        .expect("list data files");
    let [file] = files.as_slice() else {
        panic!("expected one data file, got {files:?}")
    };
    let bytes = store
        .get(&file.location)
        .await
        .expect("read file")
        .bytes()
        .await
        .expect("read bytes");
    (file.location.clone(), bytes)
}

async fn values(ctx: &SessionContext) -> datafusion_common::Result<Vec<i64>> {
    let batches = ctx
        .sql("SELECT v FROM orders ORDER BY id")
        .await?
        .collect()
        .await?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("integer values")
                .values()
                .iter()
                .copied()
        })
        .collect())
}

async fn replace_data_file(store: &Arc<dyn ObjectStore>) -> (ObjectStorePath, String) {
    let config = VortexConfig {
        data_file_digests: false,
        ..VortexConfig::default()
    };
    let (other, _, _other_writer, other_table) = writer_with_offset(1, config).await;
    assert!(!other_table.check_file_etags);
    let (path, original) = data_file(store).await;
    let (other_path, replacement) = data_file(&other).await;
    let recorded = other_table
        .snapshot_rows_by_name(&other_table.get_current_snapshot_id())
        .await
        .expect("unchecked writer's manifest");
    let tag = other
        .head(&other_path)
        .await
        .expect("other file")
        .e_tag
        .expect("other ETag");
    assert_eq!(
        recorded[other_path.filename().expect("other name")]
            .e_tag
            .as_ref(),
        Some(&tag)
    );
    assert_eq!(original.len(), replacement.len());
    assert_ne!(original, replacement);
    let written = store
        .head(&path)
        .await
        .expect("original file")
        .e_tag
        .expect("writer ETag");
    let replaced = store
        .put(&path, replacement.into())
        .await
        .expect("replace the file outside Spice");
    assert_ne!(replaced.e_tag.as_deref(), Some(written.as_str()));
    (path, written)
}

async fn manifest(table: &CayenneTableProvider) -> cayenne_metastore_actions::proto::Action {
    let id = &table.table_metadata.table_id;
    let snapshot = table.get_current_snapshot_id();
    let files = table
        .catalog
        .get_snapshot_files(id, &snapshot)
        .await
        .expect("manifest");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].row_count, 100);
    assert!(
        table
            .catalog
            .get_table_delete_files(id)
            .await
            .expect("deletes")
            .is_empty()
    );
    crate::metastore::actions::add_files(id, &snapshot, &files, false)
}

async fn refuse_delete(predicate: &str) {
    let (store, _, ctx, table) = writer().await;
    let before = manifest(&table).await;
    let (path, _) = replace_data_file(&store).await;
    let result = ctx
        .sql(&format!("DELETE FROM orders WHERE {predicate}"))
        .await
        .expect("plan delete")
        .collect()
        .await;
    let error = result
        .expect_err("refuse delete on changed data")
        .to_string();
    assert!(error.contains("changed after Spice wrote it"), "{error}");
    assert!(
        error.contains(path.filename().expect("file name")),
        "{error}"
    );
    assert_eq!(manifest(&table).await, before);
}

#[tokio::test]
async fn changed_data_file_delete_all_matches() {
    refuse_delete("v % 10 = 1").await;
}

#[tokio::test]
async fn changed_data_file_delete_some_matches() {
    refuse_delete("v % 20 = 1").await;
}

#[tokio::test]
async fn changed_data_file_compaction_publishes_nothing() {
    let (store, _, _ctx, table) = writer().await;
    let before = manifest(&table).await;
    replace_data_file(&store).await;
    let error = table
        .force_full_compaction()
        .await
        .expect_err("refuse compaction");
    assert!(
        error.to_string().contains("changed after Spice wrote it"),
        "{error}"
    );
    assert_eq!(manifest(&table).await, before);
}

#[tokio::test]
async fn changed_data_file_lookup_build_publishes_nothing() {
    let (store, url, ctx, _table) = writer().await;
    let (path, _) = replace_data_file(&store).await;
    let catalog = open_catalog(&store, Access::Replica).await;
    let indexed = builder(&store, &url, catalog, &ctx)
        .with_secondary_indexes(vec![vec!["v".to_string()]])
        .open(TABLE)
        .await
        .expect("open with an empty index");
    indexed.catch_up_lookup_index().await;
    let counts = indexed.lookup_index_counters().expect("lookup index");
    assert_eq!(counts.builds_started, 1);
    assert_eq!(counts.builds_published, 0);
    assert_eq!(counts.builds_unpublished, 1);
    assert_eq!(counts.index_bytes, 0);
    assert!(
        !indexed
            .lookup_index
            .as_ref()
            .expect("index")
            .published()
            .covers(path.as_ref())
    );
}

#[tokio::test]
async fn changed_data_file_is_refused_except_on_a_copy_or_with_checks_disabled() {
    let (store, data_url, writer, _table) = writer().await;
    let (path, written) = replace_data_file(&store).await;
    let config = VortexConfig {
        data_file_digests: false,
        ..VortexConfig::default()
    };
    let changed = (1..=100).map(|id| id * 10 + 1).collect::<Vec<_>>();
    let result = values(&writer).await;

    let unchecked = SessionContext::new();
    let catalog = open_catalog(&store, Access::Replica).await;
    let table = builder(&store, &data_url, catalog, &unchecked)
        .with_context(CayenneContext::new(&config, unchecked.runtime_env(), TABLE))
        .open(TABLE)
        .await
        .expect("open with checks disabled");
    unchecked
        .register_table(TABLE, Arc::new(table))
        .expect("register unchecked table");
    assert_eq!(values(&unchecked).await.expect("unchecked scan"), changed);

    // Re-enable checks with the same runtime caches the unchecked scan just filled.
    let checked = SessionContext::new_with_config_rt(
        datafusion::prelude::SessionConfig::new(),
        unchecked.runtime_env(),
    );
    let catalog = open_catalog(&store, Access::Replica).await;
    let table = builder(&store, &data_url, catalog, &checked)
        .open(TABLE)
        .await
        .expect("reopen with checks enabled");
    checked
        .register_table(TABLE, Arc::new(table))
        .expect("register checked table");
    let error = values(&checked)
        .await
        .expect_err("a checked scan must refuse the replacement");
    assert!(
        error.to_string().contains("changed after Spice wrote it"),
        "{error}"
    );

    let copy: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    mirror_copy_objects(&store, &copy).await;
    let copied = copy
        .get(&path)
        .await
        .expect("copied file")
        .bytes()
        .await
        .expect("copied bytes");
    let version = copy
        .put(&path, copied.into())
        .await
        .expect("assign the copy its own ETag");
    assert_ne!(version.e_tag.as_deref(), Some(written.as_str()));
    let (replica, _table) = open_copy(&copy).await;
    assert_eq!(values(&replica).await.expect("read-only copy"), changed);

    let error = result
        .expect_err("the writer must refuse the changed data file")
        .to_string();
    for part in [
        "dataset 'orders'",
        path.filename().expect("file name"),
        "changed after Spice wrote it",
        "acceleration.mode: file_create",
        "cayenne_integrity_checksums: false",
        "rows held only in the acceleration",
    ] {
        assert!(error.contains(part), "expected {part} in {error}");
    }
}

#[tokio::test]
async fn a_copy_confirms_the_published_revision_after_a_query_arrives() {
    let (writer_store, _, writer, _) = writer().await;
    let copy_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    mirror_copy_objects(&writer_store, &copy_store).await;
    let (replica, table) = open_copy(&copy_store).await;
    table.set_replica_view_lag(Duration::ZERO);
    assert_eq!(
        run(&replica, &plan_scan(&replica).await)
            .await
            .expect("read the first published version"),
        ROWS
    );
    let first = table.loaded_revision.load(Ordering::Acquire);
    let arrival = Instant::now();
    {
        let _write = table.write_lock.lock().await;
        let _build = table.scan_view_cache.build_lock.lock().await;
        let _publication = table
            .read_late_arrival_publication()
            .await
            .expect("lock the copy's publication");
        assert!(matches!(
            table.confirm_head(Some(Instant::now())).await,
            Ok(HeadConfirmation::Current)
        ));
    }

    writer
        .sql(&format!("INSERT INTO {TABLE} VALUES (101, 1010)"))
        .await
        .expect("plan the second write")
        .collect()
        .await
        .expect("commit the second write");
    let table_id = &table.table_metadata.table_id;
    // The copy advances its own revision once when it publishes the new version.
    let expected = first + 1;
    mirror_copy_objects(&writer_store, &copy_store).await;

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let published = table
                .catalog
                .follow_commits(table_id, first)
                .await
                .expect("read the copy's published revision")
                .revision;
            if published == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the follower publishes the second revision");

    let catalog = table
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("the copy uses the object-native catalog");
    {
        let _write = table.write_lock.lock().await;
        let _build = table.scan_view_cache.build_lock.lock().await;
        let _publication = table
            .read_late_arrival_publication()
            .await
            .expect("lock the copy's publication");
        let published = catalog
            .published_late_arrival_commits(table_id, first)
            .await
            .revision;
        assert_eq!(published, expected);
        assert_eq!(table.loaded_revision.load(Ordering::Acquire), first);
        assert!(matches!(
            table.confirm_head(Some(arrival)).await,
            Ok(HeadConfirmation::Current)
        ));
        assert_eq!(
            table.loaded_revision.load(Ordering::Acquire),
            published,
            "the query's caches must match the follower's published revision"
        );
    }
}
