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

//! The orphan sweep of a dataset in the object-native location
//! (`cayenne::provider::orphan_sweep`), on fault-injecting stores: an
//! unreferenced object is retired only once the store dates it older than the
//! floor and no write in flight holds it, and the retirement sweep deletes it; an object whose commit outcome is unknown,
//! a reader's snapshot and a committed file the listing misses are kept. A table
//! that is never written again is swept when it opens, the sweep deletes in
//! batched requests, and it counts what it reclaimed.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::{self, Display, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::Int64Array;
use async_trait::async_trait;
use bytes::Bytes;
use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{
    NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use object_store_sim::Op;
use object_store_sim::fault::{Fault, FaultStore};
use parking_lot::Mutex;

const CATALOG: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
/// The floor the tests sweep with: long enough that a file the test just wrote
/// is young, short enough to wait out.
const FLOOR: Duration = Duration::from_millis(400);

/// An in-memory store that can hide keys from listings, lists some keys as last
/// modified earlier than they were, and records the keys of every delete call.
#[derive(Debug, Default)]
struct TrackingStore {
    inner: InMemory,
    hidden: Mutex<HashSet<String>>,
    /// Keys listed as last modified this long before the store stamped them.
    aged: Mutex<BTreeMap<String, Duration>>,
    /// The keys of each `delete_stream` call, in order.
    deletes: Arc<Mutex<Vec<Vec<String>>>>,
    /// The key of each `put_opts` call, in order.
    puts: Mutex<Vec<String>>,
}

impl TrackingStore {
    /// `meta` as the listings report it: hidden keys dropped, aged keys backdated.
    fn listed(
        hidden: &HashSet<String>,
        aged: &BTreeMap<String, Duration>,
        mut meta: ObjectMeta,
    ) -> Option<ObjectMeta> {
        if hidden.contains(meta.location.as_ref()) {
            return None;
        }
        if let Some(age) = aged.get(meta.location.as_ref()) {
            meta.last_modified -= chrono::Duration::from_std(*age).expect("an age");
        }
        Some(meta)
    }

    /// The `DeleteObjects` requests an S3 store sends for the recorded delete
    /// calls that touch a key under `prefix`: each call's keys in requests of
    /// up to 1000 keys.
    fn delete_requests_under(&self, prefix: &str) -> Vec<usize> {
        self.deletes
            .lock()
            .iter()
            .filter(|keys| keys.iter().any(|key| key.starts_with(prefix)))
            .flat_map(|keys| keys.chunks(1000).map(<[String]>::len))
            .collect()
    }
}

impl Display for TrackingStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "TrackingStore")
    }
}

#[async_trait]
impl ObjectStore for TrackingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.puts.lock().push(location.to_string());
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let deletes = Arc::clone(&self.deletes);
        let call = {
            let mut calls = deletes.lock();
            calls.push(Vec::new());
            calls.len() - 1
        };
        self.inner.delete_stream(
            locations
                .inspect(move |path| {
                    if let Ok(path) = path {
                        deletes.lock()[call].push(path.to_string());
                    }
                })
                .boxed(),
        )
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let hidden = self.hidden.lock().clone();
        let aged = self.aged.lock().clone();
        self.inner
            .list(prefix)
            .try_filter_map(move |meta| {
                futures::future::ready(Ok(Self::listed(&hidden, &aged, meta)))
            })
            .boxed()
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let hidden = self.hidden.lock().clone();
        let aged = self.aged.lock().clone();
        self.inner
            .list_with_offset(prefix, offset)
            .try_filter_map(move |meta| {
                futures::future::ready(Ok(Self::listed(&hidden, &aged, meta)))
            })
            .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let mut result = self.inner.list_with_delimiter(prefix).await?;
        let hidden = self.hidden.lock().clone();
        let aged = self.aged.lock().clone();
        result.objects = std::mem::take(&mut result.objects)
            .into_iter()
            .filter_map(|meta| Self::listed(&hidden, &aged, meta))
            .collect();
        Ok(result)
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

struct Rig {
    tracking: Arc<TrackingStore>,
    faults: Arc<FaultStore>,
    store: Arc<dyn ObjectStore>,
}

struct Placed {
    native: Arc<ObjectNativeCatalog>,
    data_url: String,
    data_prefix: String,
    table: Arc<CayenneTableProvider>,
    ctx: SessionContext,
}

impl Rig {
    fn new() -> Self {
        let tracking = Arc::new(TrackingStore::default());
        let faults = Arc::new(FaultStore::new(
            Arc::clone(&tracking) as Arc<dyn ObjectStore>
        ));
        let store = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        Self {
            tracking,
            faults,
            store,
        }
    }

    /// A rig whose tables use the tracking store directly: the fault layer
    /// sends each key of a delete call on its own, so the tracking store sees
    /// the calls the table makes only without it.
    fn without_faults() -> Self {
        let tracking = Arc::new(TrackingStore::default());
        let faults = Arc::new(FaultStore::new(
            Arc::clone(&tracking) as Arc<dyn ObjectStore>
        ));
        let store = Arc::clone(&tracking) as Arc<dyn ObjectStore>;
        Self {
            tracking,
            faults,
            store,
        }
    }

    async fn catalog(&self) -> Arc<ObjectNativeCatalog> {
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&self.store),
            Path::from(CATALOG),
            LOCATION,
            NativeCatalogConfig {
                publish_attempts: 2,
                retry_delay: Duration::from_millis(10),
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open the catalog");
        catalog.init().await.expect("init");
        Arc::new(catalog)
    }

    /// `name` in the location, created (`data_url` `None`) or reopened, with a
    /// compaction trigger of 3 files.
    async fn place(
        &self,
        native: Arc<ObjectNativeCatalog>,
        name: &str,
        data_url: Option<String>,
    ) -> Placed {
        let data_url = data_url.unwrap_or_else(|| {
            format!(
                "s3://bucket/state/cayenne/v1/datasets/{}/data",
                new_dataset_folder(name)
            )
        });
        let ctx = SessionContext::new();
        let catalog: Arc<dyn MetadataCatalog> = Arc::clone(&native) as Arc<dyn MetadataCatalog>;
        let builder = crate::common::table_builder_on_store(
            catalog,
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&data_url).expect("data url"),
                store: Arc::clone(&self.store),
            },
        );
        let table = if native.get_table(name).await.is_ok() {
            builder.open(name).await.expect("open the table")
        } else {
            builder
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: data_url.clone(),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 0,
                        inline_max_bytes: 0,
                        compaction_trigger_files: 3,
                        target_vortex_file_size_mb: 1,
                        compaction_max_levels: 3,
                        compaction_max_files_per_pick: 3,
                        compaction_background_interval_ms: 0,
                        ..VortexConfig::default()
                    },
                })
                .await
                .expect("create the table")
        };
        let table = Arc::new(table);
        let data_url = table.table_path_str().to_string();
        let data_prefix = crate::common::data_prefix_in("s3://bucket", &table);
        table.set_orphan_age_floor(FLOOR);
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        Placed {
            native,
            data_url,
            data_prefix,
            table,
            ctx,
        }
    }

    /// Keys under `prefix` in the bottom store that match `filter`.
    async fn data_files(&self, prefix: &str, filter: impl Fn(&str) -> bool) -> Vec<String> {
        let mut keys: Vec<String> = self
            .tracking
            .inner
            .list(Some(&Path::from(prefix)))
            .map_ok(|meta| meta.location.to_string())
            .try_collect::<Vec<_>>()
            .await
            .expect("list")
            .into_iter()
            .filter(|key| filter(key))
            .collect();
        keys.sort();
        keys
    }
}

impl Placed {
    async fn insert(&self, first: i64, last: i64) -> datafusion::error::Result<()> {
        self.ctx
            .sql(&format!(
                "INSERT INTO {} SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})",
                self.table.table_name()
            ))
            .await?
            .collect()
            .await
            .map(|_| ())
    }

    async fn count(&self) -> datafusion::error::Result<(i64, i64)> {
        let batches = self
            .ctx
            .sql(&format!(
                "SELECT count(*), count(DISTINCT id) FROM {}",
                self.table.table_name()
            ))
            .await?
            .collect()
            .await?;
        let column = |i: usize| {
            batches[0]
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64")
                .value(0)
        };
        Ok((column(0), column(1)))
    }

    /// Every file the table's state names, as full keys: a row's path is
    /// relative to the table's flat directory.
    async fn named_keys(&self) -> HashSet<String> {
        let stored = self
            .native
            .get_table(self.table.table_name())
            .await
            .expect("table");
        self.native
            .get_all_snapshot_files(&stored.table_id)
            .await
            .expect("manifest")
            .into_iter()
            .map(|file| {
                format!(
                    "{}/{}/{}",
                    self.data_prefix, stored.table_id, file.file_path
                )
            })
            .collect()
    }
}

fn head_of(native: &ObjectNativeCatalog, dataset: &str) -> Path {
    native
        .dataset_log(dataset)
        .expect("a dataset log")
        .join("head")
}

/// The orphan sweep, then the retirement sweep with the retention elapsed, as
/// the table runs them an hour apart. Returns the orphan sweep's report; what
/// it retired is deleted by the time this returns.
async fn sweep_and_reclaim(
    table: &CayenneTableProvider,
) -> cayenne::provider::orphan_sweep::OrphanSweep {
    let swept = table.sweep_orphan_files_now().await.expect("sweep");
    table.reclaim_retired_snapshots_now().await;
    swept
}

async fn eventually<F, Fut>(what: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while std::time::Instant::now() < deadline {
        if condition().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{what} within 15 s");
}

/// An instance whose log another instance took over writes data files its
/// commit can never name. The new writer keeps them while the store dates them
/// younger than the floor, then deletes them, and never adopts them: its rows
/// are only its own, and every file it names is still there.
#[tokio::test]
async fn an_orphan_of_a_fenced_writer_is_reclaimed_after_the_floor_and_never_adopted() {
    let rig = Rig::new();
    let first = rig.place(rig.catalog().await, "orders", None).await;
    first.insert(1, 1000).await.expect("first write");
    first
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");

    // A second instance takes the dataset over; the first one's next write uploads
    // its files, then its commit is fenced.
    let second = rig
        .place(rig.catalog().await, "orders", Some(first.data_url.clone()))
        .await;
    first
        .insert(1001, 2000)
        .await
        .expect_err("the fenced instance's write is not saved");
    let named = second.named_keys().await;
    // Its staged originals sit beside a staging WAL, which staging recovery
    // owns; the copies in the live snapshot directory are this sweep's.
    let orphans: Vec<String> = rig
        .data_files(&second.data_prefix, |key| key.ends_with(".vortex"))
        .await
        .into_iter()
        .filter(|key| !named.contains(key) && !key.contains("/_staging/"))
        .collect();
    assert!(
        !orphans.is_empty(),
        "the fenced write left files no commit names"
    );

    let young = sweep_and_reclaim(&second.table).await;
    assert!(
        young.retired.is_empty(),
        "nothing is retired inside the floor: {young:?}"
    );
    assert!(
        young.kept_young >= orphans.len(),
        "the orphans are kept as young: {young:?}"
    );

    // The floor is time under test: wait it out on the store's clock, which
    // the sweep reads from the dataset's head, so the new writer commits.
    tokio::time::sleep(FLOOR + Duration::from_millis(200)).await;
    second
        .insert(2001, 2500)
        .await
        .expect("the new writer writes");
    let swept = sweep_and_reclaim(&second.table).await;
    let remaining = rig
        .data_files(&second.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    for orphan in &orphans {
        assert!(
            !remaining.contains(orphan),
            "orphan {orphan} was not reclaimed: {swept:?}"
        );
    }
    for key in second.named_keys().await {
        assert!(
            remaining.contains(&key),
            "the sweep deleted committed file {key}"
        );
    }
    assert_eq!(
        second.count().await.expect("count"),
        (1500, 1500),
        "never adopted"
    );
    // A restart from the store serves the same rows.
    let data_url = second.data_url.clone();
    drop((first, second));
    let third = rig
        .place(rig.catalog().await, "orders", Some(data_url))
        .await;
    assert_eq!(
        third.count().await.expect("count"),
        (1500, 1500),
        "a restart adopts nothing"
    );
}

/// While a commit's outcome is unknown the dataset's state cannot be read, so
/// the sweep deletes nothing; once it reads its state back, the write learns
/// that its commit landed, and the commit's files are named and kept.
#[tokio::test]
async fn an_upload_whose_commit_outcome_is_unknown_is_not_reclaimed() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("first write");
    placed.table.set_orphan_age_floor(Duration::ZERO);
    let head = head_of(&placed.native, "orders");
    let cas_head = head.clone();
    rig.faults.arm(
        Op::Cas,
        move |path: &Path| path == &cas_head,
        Fault::DropResponse,
    );
    let get_head = head.clone();
    rig.faults
        .fail_while(Op::Get, move |path: &Path| path == &get_head);
    // The write waits to learn its outcome until the dataset has read its
    // state back.
    let mut write = Box::pin(placed.insert(1001, 2000));
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !placed.native.is_reading_back("orders") {
        assert!(
            std::time::Instant::now() < deadline,
            "the dataset reads its state back within 15 s"
        );
        tokio::select! {
            outcome = &mut write => panic!("the write returned before its outcome was known: {outcome:?}"),
            () = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
    }
    let before = rig
        .data_files(&placed.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    let refused = placed.table.sweep_orphan_files_now().await;
    placed.table.reclaim_retired_snapshots_now().await;
    assert!(
        refused
            .as_ref()
            .map_or(true, |sweep| sweep.retired.is_empty()),
        "the sweep retired while the outcome was unknown: {refused:?}"
    );
    assert_eq!(
        rig.data_files(&placed.data_prefix, |key| key.ends_with(".vortex"))
            .await,
        before
    );

    rig.faults.clear_rules();
    tokio::time::timeout(Duration::from_secs(70), write)
        .await
        .expect("the write learns its outcome")
        .expect("a write whose commit landed succeeds once it reads that back");
    eventually("the dataset accepts writes again", || async {
        placed.insert(2001, 2100).await.is_ok()
    })
    .await;
    let swept = sweep_and_reclaim(&placed.table).await;
    let remaining = rig
        .data_files(&placed.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    for key in placed.named_keys().await {
        assert!(
            remaining.contains(&key),
            "the sweep deleted committed file {key}: {swept:?}"
        );
    }
    assert_eq!(placed.count().await.expect("count"), (2100, 2100));
}

/// A write in flight whose data files are uploaded at their final keys and
/// whose commit has not landed yet: a sweep with no floor at all that runs
/// meanwhile deletes none of its files (it reads the dataset's state only once
/// the commit is out of the way, and the write's own record holds the files
/// until then), and the write then commits all of them.
#[tokio::test]
async fn a_write_in_flight_keeps_its_uploaded_files_whatever_their_age() {
    let rig = Rig::new();
    let placed = Arc::new(rig.place(rig.catalog().await, "orders", None).await);
    placed.insert(1, 1000).await.expect("first write");
    placed.table.set_orphan_age_floor(Duration::ZERO);
    // Hold the write's commit: its data files are uploaded by then, and no
    // commit names them yet.
    let dataset_head = head_of(&placed.native, "orders");
    rig.faults.arm(
        Op::Cas,
        move |path: &Path| path == &dataset_head,
        Fault::Stall,
    );
    let writer = {
        let placed = Arc::clone(&placed);
        tokio::spawn(async move { placed.insert(1001, 2000).await })
    };
    let held = rig.faults.wait_held(None).await;
    let uploaded = rig
        .data_files(&placed.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    let sweeper = {
        let placed = Arc::clone(&placed);
        tokio::spawn(async move { placed.table.sweep_orphan_files_now().await })
    };
    rig.faults.deliver(held).await.expect("the commit lands");
    rig.faults.respond(held).expect("the writer hears it");
    writer.await.expect("join").expect("the write commits");
    let swept = sweeper.await.expect("join the sweep").expect("sweep");
    placed.table.reclaim_retired_snapshots_now().await;
    assert!(
        swept.retired.is_empty(),
        "the sweep retired a write's files in flight: {swept:?}"
    );
    let remaining = rig
        .data_files(&placed.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    for key in &uploaded {
        assert!(
            remaining.contains(key),
            "the sweep deleted {key}, uploaded before the commit: {swept:?}"
        );
    }
    assert_eq!(placed.count().await.expect("count"), (2000, 2000));
}

/// A query that started before a compaction retired its snapshot and before
/// the sweeps ran, with no floor, still returns every row.
#[tokio::test]
async fn a_reader_that_opened_before_a_sweep_finishes_with_its_rows() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    for i in 0..5 {
        placed
            .insert(i * 1000 + 1, (i + 1) * 1000)
            .await
            .expect("append");
    }
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    placed.table.set_orphan_age_floor(Duration::ZERO);
    let mut stream = placed
        .ctx
        .sql("SELECT id FROM orders")
        .await
        .expect("plan")
        .execute_stream()
        .await
        .expect("execute");
    let mut rows = 0;
    if let Some(batch) = stream.next().await {
        rows += batch.expect("first batch").num_rows();
    }
    // The snapshot the reader reads and its files. A compaction retires them:
    // it replaces the snapshot or, on this table with no primary key,
    // commits in place, keeping the snapshot and taking files out of it.
    let current = || async {
        let table = placed.native.get_table("orders").await.expect("table");
        let files: BTreeSet<String> = placed
            .native
            .get_snapshot_files(&table.table_id, &table.current_snapshot_id)
            .await
            .expect("the snapshot's files")
            .into_iter()
            .map(|file| file.file_path)
            .collect();
        (table.current_snapshot_id, files)
    };
    let (before, read) = current().await;
    let retired = |(snapshot, files): &(String, BTreeSet<String>)| {
        *snapshot != before || !read.is_subset(files)
    };
    // The background pass may have compacted already; more appends give the
    // explicit pass small files to replace the reader's files with.
    for i in 5..8 {
        placed
            .insert(i * 1000 + 1, (i + 1) * 1000)
            .await
            .expect("append");
    }
    for _ in 0..40 {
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
        if retired(&current().await) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let after = current().await;
    assert!(
        retired(&after),
        "a compaction retired the snapshot or files the reader reads (reader: {before} {read:?}; \
         now: {after:?})"
    );
    placed.table.sweep_retired_snapshot_dirs_now().await;
    let swept = sweep_and_reclaim(&placed.table).await;
    while let Some(batch) = stream.next().await {
        rows += batch.expect("a later batch").num_rows();
    }
    assert_eq!(rows, 5000, "the reader finished with every row: {swept:?}");
    assert_eq!(placed.count().await.expect("count"), (8000, 8000));
}

/// A committed file that the store's listings do not return is still read,
/// compacted and carried, is never deleted by the sweep, and stays in the
/// manifest across a reopen.
#[tokio::test]
async fn a_committed_file_the_listing_misses_is_not_dropped() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("append");
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let hidden = rig
        .data_files(&placed.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    assert_eq!(hidden.len(), 1, "one committed file: {hidden:?}");
    rig.tracking.hidden.lock().extend(hidden.iter().cloned());
    for i in 1..5 {
        placed
            .insert(i * 1000 + 1, (i + 1) * 1000)
            .await
            .expect("append");
    }
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    for _ in 0..40 {
        if placed
            .table
            .compact_current_snapshot_small_files()
            .await
            .expect("compaction")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    placed.table.set_orphan_age_floor(Duration::ZERO);
    let swept = sweep_and_reclaim(&placed.table).await;
    assert_eq!(
        placed.count().await.expect("count"),
        (5000, 5000),
        "{swept:?}"
    );
    let remaining = rig
        .data_files(&placed.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    for key in placed.named_keys().await {
        assert!(
            remaining.contains(&key),
            "committed file {key} was deleted: {swept:?}"
        );
    }
    let data_url = placed.data_url.clone();
    drop(placed);
    let reopened = rig
        .place(rig.catalog().await, "orders", Some(data_url))
        .await;
    assert_eq!(reopened.count().await.expect("count"), (5000, 5000));
}

/// Objects no commit names directly under `placed`'s table directory, as a
/// crashed write leaves its data files, one of `size` bytes per entry of
/// `sizes`, listed as written a second before the dataset's head; returns
/// their common key prefix and the planted keys.
async fn plant_orphans(rig: &Rig, placed: &Placed, sizes: &[usize]) -> (String, Vec<String>) {
    let stored = placed.native.get_table("orders").await.expect("table");
    let dir = format!(
        "{}/{}/orphan-{}",
        placed.data_prefix,
        stored.table_id,
        uuid::Uuid::now_v7().simple()
    );
    let mut keys = Vec::with_capacity(sizes.len());
    for (i, size) in sizes.iter().enumerate() {
        let key = format!("{dir}_{i:05}.vortex");
        rig.store
            .put(
                &Path::from(key.as_str()),
                PutPayload::from(vec![0_u8; *size]),
            )
            .await
            .expect("plant an orphan");
        // Dated before the head's last write, which the drain before this can
        // place up to the table's maintenance debounce (1 s in the state
        // location) ago: an object stamped after the head is young.
        rig.tracking
            .aged
            .lock()
            .insert(key.clone(), Duration::from_secs(60));
        keys.push(key);
    }
    (dir, keys)
}

/// A crashed write left objects no commit names, and the dataset is never
/// written again. Its next open sweeps them on the one-hour floor: the object
/// the store dates two hours old is retired, and goes once the retention has
/// passed; the one it dates half an hour old stays, and every committed file
/// and row is kept.
#[tokio::test]
async fn an_orphan_of_a_table_that_is_not_written_again_is_reclaimed_at_open() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("write");
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let stored = placed.native.get_table("orders").await.expect("table");
    let dir = format!("{}/{}", placed.data_prefix, stored.table_id);
    let old = format!("{dir}/crashed-old.vortex");
    let young = format!("{dir}/crashed-young.vortex");
    for key in [&old, &young] {
        rig.store
            .put(
                &Path::from(key.as_str()),
                PutPayload::from_static(b"orphan"),
            )
            .await
            .expect("plant an orphan");
    }
    rig.tracking.aged.lock().extend([
        (old.clone(), Duration::from_hours(2)),
        (young.clone(), Duration::from_mins(30)),
    ]);
    let named = placed.named_keys().await;
    let before = rig
        .data_files(&placed.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    assert!(
        before.contains(&old)
            && before.contains(&young)
            && named.iter().all(|key| before.contains(key)),
        "the orphans and the committed files are stored: {before:?}"
    );
    let data_url = placed.data_url.clone();
    drop(placed);

    // A restart: a new catalog and table over the same store, and no write.
    let reopened = rig
        .place(rig.catalog().await, "orders", Some(data_url))
        .await;
    reopened.table.wait_for_orphan_sweep().await;
    eventually("the orphan older than the floor is reclaimed", || async {
        reopened.table.reclaim_retired_snapshots_now().await;
        !rig.data_files(&reopened.data_prefix, |key| key.ends_with(".vortex"))
            .await
            .contains(&old)
    })
    .await;
    let remaining = rig
        .data_files(&reopened.data_prefix, |key| key.ends_with(".vortex"))
        .await;
    let mut lost: Vec<&String> = named
        .iter()
        .filter(|key| !remaining.contains(key))
        .collect();
    lost.sort();
    assert_eq!(
        (
            remaining.contains(&young),
            lost,
            reopened.count().await.expect("count")
        ),
        (true, Vec::<&String>::new(), (1000, 1000)),
        "the orphan younger than the floor is kept, no committed file is lost, rows"
    );
}

/// What the orphan sweep retires is deleted in batched requests: 1001 orphans
/// go in `DELETE_BATCH`-sized `DeleteObjects` requests, not one request each.
#[tokio::test]
async fn the_orphan_sweep_deletes_in_batched_requests() {
    const ORPHANS: usize = 1001;
    let rig = Rig::without_faults();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("write");
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let (dir, keys) = plant_orphans(&rig, &placed, &[8; ORPHANS]).await;
    assert_eq!(
        rig.data_files(
            dir.rsplit_once('/').map_or("", |(folder, _)| folder),
            |key| key.ends_with(".vortex") && key.starts_with(&dir)
        )
        .await,
        keys,
        "the orphans are stored"
    );
    placed.table.set_orphan_age_floor(Duration::ZERO);
    let swept = sweep_and_reclaim(&placed.table).await;
    assert_eq!(
        (
            swept.retired.len(),
            rig.tracking.delete_requests_under(&dir).len(),
            rig.data_files(
                dir.rsplit_once('/').map_or("", |(folder, _)| folder),
                |key| key.ends_with(".vortex") && key.starts_with(&dir)
            )
            .await
            .len(),
            placed.count().await.expect("count"),
        ),
        (
            ORPHANS,
            ORPHANS.div_ceil(cayenne::dataset_storage::DELETE_BATCH),
            0,
            (1000, 1000)
        ),
        "orphans retired, delete requests, orphans left, rows"
    );
}

/// The files and bytes of what the orphan sweep retired count in
/// `cayenne_maintenance_reclaimed_{files,bytes}_total` under its own `op` when
/// the retirement sweep deletes them.
#[tokio::test]
async fn the_orphan_sweep_counts_what_it_reclaims() {
    crate::common::require_process_per_test("it installs the process-wide meter provider");
    let reader = telemetry::metrics_reader::MetricsReader::new_cumulative();
    opentelemetry::global::set_meter_provider(
        opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(reader.clone())
            .build(),
    );
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("write");
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let sizes = [100, 200, 300];
    let (_dir, keys) = plant_orphans(&rig, &placed, &sizes).await;
    placed.table.set_orphan_age_floor(Duration::ZERO);
    let swept = sweep_and_reclaim(&placed.table).await;
    let mut retired = swept.retired.clone();
    retired.sort();
    let stored = placed.native.get_table("orders").await.expect("table");
    let table_prefix = format!("{}/{}/", placed.data_prefix, stored.table_id);
    let planted: Vec<String> = keys
        .iter()
        .map(|key| key.trim_start_matches(&table_prefix).to_string())
        .collect();
    assert_eq!(
        (
            retired,
            reclaimed(&reader, "cayenne_maintenance_reclaimed_files_total"),
            reclaimed(&reader, "cayenne_maintenance_reclaimed_bytes_total"),
        ),
        (planted, 3, 600),
        "objects the sweep retired, and the files and bytes counted as reclaimed"
    );
}

/// The cumulative value of the counter `name` for the `orders` table and the
/// orphan sweep's `op`.
fn reclaimed(reader: &telemetry::metrics_reader::MetricsReader, name: &str) -> u64 {
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::reader::MetricReader as _;
    let mut resource_metrics = ResourceMetrics::default();
    reader
        .collect(&mut resource_metrics)
        .expect("collect metrics");
    let mut total = 0;
    for metric in resource_metrics
        .scope_metrics()
        .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
    {
        if metric.name() != name {
            continue;
        }
        if let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() {
            for point in sum.data_points() {
                let label = |key: &str| {
                    point
                        .attributes()
                        .find(|attribute| attribute.key.as_str() == key)
                        .map_or_default(|attribute| attribute.value.as_str().to_string())
                };
                if label("table") == "orders" && label("op") == "orphan_file_sweep" {
                    total += point.value();
                }
            }
        }
    }
    total
}

/// `placed`'s table directory, `<data path>/<table id>`.
async fn table_dir(placed: &Placed) -> String {
    let stored = placed.native.get_table("orders").await.expect("table");
    format!("{}/{}", placed.data_prefix, stored.table_id)
}

/// Put `key` in the store with a few bytes.
async fn plant(rig: &Rig, key: &str) {
    rig.store
        .put(&Path::from(key), PutPayload::from_static(b"orphan"))
        .await
        .expect("plant an object");
}

/// A flat data file no commit names, directly under the table's directory, is
/// kept while the store dates it younger than the floor, and retired and
/// deleted after it.
/// The live files and the files a compaction retired, also flat keys in that
/// directory, are never deleted, and the rows are unchanged.
#[tokio::test]
async fn a_flat_orphan_is_reclaimed_after_the_floor_and_live_and_retired_keys_are_kept() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    for i in 0..3 {
        placed
            .insert(i * 1000 + 1, (i + 1) * 1000)
            .await
            .expect("append");
    }
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    for _ in 0..40 {
        if placed
            .table
            .compact_current_snapshot_small_files()
            .await
            .expect("compaction")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let dir = table_dir(&placed).await;
    let stored = placed.native.get_table("orders").await.expect("table");
    let retired: Vec<String> = placed
        .native
        .retired_files(&stored.table_id)
        .await
        .expect("retired files")
        .expect("settled")
        .into_iter()
        .filter(|key| !key.contains('/'))
        .map(|key| format!("{dir}/{key}"))
        .collect();
    assert!(
        retired.len() >= 2,
        "the compaction retired its inputs: {retired:?}"
    );
    let live = placed.named_keys().await;
    assert!(
        live.iter().all(|key| !key[dir.len() + 1..].contains('/')),
        "the live files are flat keys: {live:?}"
    );

    let orphan = format!("{dir}/{}_00000.vortex", uuid::Uuid::now_v7().simple());
    plant(&rig, &orphan).await;
    // A commit after the orphan, so the store's clock is past it.
    placed.insert(3001, 3100).await.expect("append");
    let young = placed.table.sweep_orphan_files_now().await.expect("sweep");
    assert!(
        young.retired.is_empty() && young.kept_young >= 1,
        "the orphan is younger than the floor: {young:?}"
    );
    assert!(
        rig.data_files(&dir, |key| key.ends_with(".vortex"))
            .await
            .contains(&orphan)
    );

    tokio::time::sleep(FLOOR + Duration::from_millis(200)).await;
    placed.insert(3101, 3200).await.expect("append");
    let swept = placed.table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(
        swept.retired,
        vec![orphan[dir.len() + 1..].to_string()],
        "the flat orphan, and only it, is retired after the floor"
    );
    // The orphan sweep itself deletes nothing: live and retired keys are kept.
    let remaining = rig.data_files(&dir, |key| key.ends_with(".vortex")).await;
    let mut lost: Vec<&String> = live
        .iter()
        .chain(&retired)
        .filter(|key| !remaining.contains(key))
        .collect();
    lost.sort();
    assert_eq!(
        lost,
        Vec::<&String>::new(),
        "live and retired keys are kept"
    );
    // The retirement sweep deletes the orphan with the compaction's inputs,
    // and keeps every live file.
    placed.table.reclaim_retired_snapshots_now().await;
    let remaining = rig.data_files(&dir, |key| key.ends_with(".vortex")).await;
    assert!(!remaining.contains(&orphan));
    let mut lost: Vec<&String> = live
        .iter()
        .filter(|key| !retired.contains(key) && !remaining.contains(key))
        .collect();
    lost.sort();
    assert_eq!(lost, Vec::<&String>::new(), "live keys are kept");
    assert_eq!(placed.count().await.expect("count"), (3200, 3200));
}

/// An orphan sweep run now waits for a deletion in progress, such as a
/// retired-file sweep still deleting, and then runs, instead of skipping its
/// pass the way a scheduled sweep does.
#[tokio::test]
async fn an_orphan_sweep_run_now_waits_for_a_deletion_in_progress() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("append");
    let dir = table_dir(&placed).await;
    let orphan = format!("{dir}/{}_00000.vortex", uuid::Uuid::now_v7().simple());
    plant(&rig, &orphan).await;
    tokio::time::sleep(FLOOR + Duration::from_millis(200)).await;
    // A commit after the floor, so the store's clock dates the orphan older.
    placed.insert(1001, 1100).await.expect("append");

    let hold = placed.table.hold_file_deletions().await;
    let mut sweep = std::pin::pin!(placed.table.sweep_orphan_files_now());
    let while_held = tokio::time::timeout(Duration::from_secs(1), &mut sweep).await;
    assert!(
        while_held.is_err(),
        "the sweep waits while deletions are held: {while_held:?}"
    );
    drop(hold);
    let swept = tokio::time::timeout(Duration::from_secs(15), sweep)
        .await
        .expect("the sweep runs once the deletions are released")
        .expect("sweep");
    assert_eq!(
        (swept.skipped, swept.retired),
        (None, vec![orphan[dir.len() + 1..].to_string()]),
        "the sweep runs once the deletions are released, and retires the orphan"
    );
}

/// The sweep reads the store's clock from the dataset's head and writes
/// nothing: no `_store_clock` object is put, and none is stored.
#[tokio::test]
async fn the_orphan_sweep_writes_no_clock_object() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("write");
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    placed.table.wait_for_orphan_sweep().await;
    let puts_before = rig.tracking.puts.lock().len();
    let swept = placed.table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(swept.skipped, None, "the sweep ran: {swept:?}");
    let puts: Vec<String> = rig.tracking.puts.lock()[puts_before..].to_vec();
    assert_eq!(puts, Vec::<String>::new(), "the sweep puts nothing");
    let clocks: Vec<String> = rig
        .tracking
        .puts
        .lock()
        .iter()
        .filter(|key| key.ends_with("_store_clock"))
        .cloned()
        .collect();
    assert_eq!(clocks, Vec::<String>::new(), "no clock object is ever put");
    let dir = table_dir(&placed).await;
    assert!(
        rig.data_files(&dir, |_| true)
            .await
            .iter()
            .all(|key| !key.ends_with("_store_clock")),
        "no clock object is stored"
    );
}

/// An object the store dates after the dataset's head is young, however old
/// the floor would make it: it is kept with no floor at all until a commit
/// moves the head past it, and retired then.
#[tokio::test]
async fn an_object_newer_than_the_head_is_kept() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("write");
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    placed.table.set_orphan_age_floor(Duration::ZERO);
    let dir = table_dir(&placed).await;
    let orphan = format!("{dir}/{}_00000.vortex", uuid::Uuid::now_v7().simple());
    // Stamped after the head: the last commit was before it.
    tokio::time::sleep(Duration::from_millis(20)).await;
    plant(&rig, &orphan).await;
    let kept = placed.table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(
        (kept.retired.clone(), kept.kept_young),
        (Vec::<String>::new(), 1),
        "the object newer than the head is kept: {kept:?}"
    );
    assert!(
        rig.data_files(&dir, |key| key.ends_with(".vortex"))
            .await
            .contains(&orphan)
    );

    tokio::time::sleep(Duration::from_millis(20)).await;
    placed.insert(1001, 1100).await.expect("a later write");
    let swept = sweep_and_reclaim(&placed.table).await;
    assert_eq!(
        swept.retired,
        vec![orphan[dir.len() + 1..].to_string()],
        "retired once the head is past it"
    );
    assert!(
        !rig.data_files(&dir, |key| key.ends_with(".vortex"))
            .await
            .contains(&orphan),
        "and deleted after the retention"
    );
    assert_eq!(placed.count().await.expect("count"), (1100, 1100));
}

/// The lookup index keeps its runs under `_lookup_index/` in the table's
/// directory; the orphan sweep never deletes one, whatever its age.
#[tokio::test]
async fn the_orphan_sweep_leaves_the_lookup_index_alone() {
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    placed.insert(1, 1000).await.expect("write");
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let dir = table_dir(&placed).await;
    let runs = [
        format!("{dir}/_lookup_index/key/run-0001.arrow"),
        format!("{dir}/_lookup_index/run-0002.vortex"),
    ];
    for run in &runs {
        plant(&rig, run).await;
        rig.tracking
            .aged
            .lock()
            .insert(run.clone(), Duration::from_hours(2));
    }
    // A flat orphan beside them, dated the same, shows the sweep ran.
    let orphan = format!("{dir}/{}_00000.vortex", uuid::Uuid::now_v7().simple());
    plant(&rig, &orphan).await;
    rig.tracking
        .aged
        .lock()
        .insert(orphan.clone(), Duration::from_hours(2));
    placed.table.set_orphan_age_floor(Duration::ZERO);
    let swept = sweep_and_reclaim(&placed.table).await;
    assert_eq!(
        swept.retired,
        vec![orphan[dir.len() + 1..].to_string()],
        "only the flat orphan is retired"
    );
    let index = rig
        .data_files(&format!("{dir}/_lookup_index"), |_| true)
        .await;
    assert_eq!(index, runs.to_vec(), "the lookup index is untouched");
}

/// A retired file is deleted once its retention has passed, even when a later
/// retirement scheduled the table's follow-up sweep for a later time: a sweep
/// asked for sooner moves the follow-up earlier instead of being dropped.
///
/// A restart adopts the files a compaction retired, which wait out their
/// retention with no sweep scheduled. Partway through it, the orphan sweep
/// retires an orphan and schedules the follow-up sweep a full retention later.
/// Another compaction's cleanup then sweeps, and asks for a sweep when the
/// first inputs' retention ends, which is sooner. Those inputs go when their
/// own retention ends, and the orphan and the second inputs stay until theirs
/// do.
///
/// The retention runs on the real clock, shortened for this process, because
/// when the follow-up sweep runs is what the test checks.
#[test]
fn a_retired_file_is_deleted_at_its_retention_when_a_later_retirement_scheduled_the_sweep() {
    crate::common::require_process_per_test("it shortens the process-wide data file retention");
    // SAFETY: the process runs this test alone (checked above), and the
    // runtime that starts the other threads is built after the variable is set.
    unsafe { std::env::set_var("SPICE_TEST_CAYENNE_DATA_FILE_RETENTION_SECS", "36") };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(retired_file_is_deleted_at_its_retention());
}

async fn retired_file_is_deleted_at_its_retention() {
    let reclaim_after = cayenne::metastore_layout::data_file_reclaim_after();
    assert_eq!(
        reclaim_after,
        Duration::from_secs(39),
        "the shortened retention is in effect: 36 s, plus a twelfth"
    );
    let rig = Rig::new();
    let placed = rig.place(rig.catalog().await, "orders", None).await;
    for i in 0..3 {
        placed
            .insert(i * 1000 + 1, (i + 1) * 1000)
            .await
            .expect("append");
    }
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    for _ in 0..40 {
        if placed
            .table
            .compact_current_snapshot_small_files()
            .await
            .expect("compaction")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let dir = table_dir(&placed).await;
    let table_id = placed
        .native
        .get_table("orders")
        .await
        .expect("table")
        .table_id;
    let retired: Vec<String> = placed
        .native
        .retired_files(&table_id)
        .await
        .expect("retired files")
        .expect("settled");
    assert!(
        retired
            .iter()
            .filter(|key| key.ends_with(".vortex"))
            .count()
            >= 2,
        "the compaction retired its input data files: {retired:?}"
    );
    let inputs: Vec<String> = retired.iter().map(|key| format!("{dir}/{key}")).collect();
    // The instance stops before the restart, so no sweep of its own runs.
    placed.table.quiesce().await;
    let data_url = placed.data_url.clone();
    drop(placed);

    // The restart adopts the retired inputs as the table opens.
    let reopened = rig
        .place(rig.catalog().await, "orders", Some(data_url))
        .await;
    let opened = std::time::Instant::now();
    reopened.table.wait_for_orphan_sweep().await;

    // Halfway through the inputs' retention, the orphan sweep retires an
    // orphan, and with it schedules the follow-up sweep a retention from now.
    let orphan = format!("{dir}/{}_00000.vortex", uuid::Uuid::now_v7().simple());
    plant(&rig, &orphan).await;
    rig.tracking
        .aged
        .lock()
        .insert(orphan.clone(), Duration::from_hours(2));
    tokio::time::sleep(reclaim_after / 2).await;
    let swept = reopened
        .table
        .sweep_orphan_files_now()
        .await
        .expect("sweep");
    assert_eq!(
        swept.retired,
        vec![orphan[dir.len() + 1..].to_string()],
        "the orphan sweep retires the orphan"
    );
    // More writes, and a compaction of them, whose cleanup sweeps the retired
    // files and asks for a sweep when the first inputs' retention ends.
    for i in 3..6 {
        reopened
            .insert(i * 1000 + 1, (i + 1) * 1000)
            .await
            .expect("append");
    }
    reopened
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    for _ in 0..40 {
        if reopened
            .table
            .compact_current_snapshot_small_files()
            .await
            .expect("compaction")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    reopened
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let orphan_key = orphan[dir.len() + 1..].to_string();
    let later: BTreeSet<String> = reopened
        .native
        .retired_files(&table_id)
        .await
        .expect("retired files")
        .expect("settled")
        .into_iter()
        .filter(|key| !retired.contains(key) && *key != orphan_key)
        .collect();
    assert!(
        later.iter().filter(|key| key.ends_with(".vortex")).count() >= 2,
        "the second compaction retired its input data files: {later:?}"
    );
    let stored = rig.data_files(&dir, |_| true).await;
    assert!(
        inputs.iter().all(|key| stored.contains(key)),
        "the first inputs are kept inside their retention: {inputs:?} in {stored:?}"
    );

    // The first inputs go once their own retention has passed, and leave the
    // retirement record: well before the orphan's retention, which the
    // follow-up sweep was first scheduled for.
    let deadline = opened + reclaim_after + reclaim_after / 4;
    let recorded = loop {
        let stored = rig.data_files(&dir, |_| true).await;
        let recorded = reopened
            .native
            .retired_files(&table_id)
            .await
            .expect("retired files");
        let deleted = inputs.iter().all(|key| !stored.contains(key));
        let forgotten = recorded
            .as_ref()
            .is_some_and(|keys| retired.iter().all(|key| !keys.contains(key)));
        if deleted && forgotten {
            break recorded;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the retired inputs are deleted and forgotten within {:?} of the restart, their retention of {reclaim_after:?} and a margin; still stored: {:?}, still retired: {recorded:?}",
            deadline - opened,
            inputs
                .iter()
                .filter(|key| stored.contains(key))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let mut kept = later;
    kept.insert(orphan_key);
    // The retired keys include the table's statistics blobs the compactions'
    // records replaced, which are kept as data files are: list every object.
    let stored_objects = rig.data_files(&dir, |_| true).await;
    assert!(
        inputs.iter().all(|key| !stored_objects.contains(key)),
        "the first inputs stay deleted"
    );
    assert_eq!(
        (
            kept.iter()
                .all(|key| stored_objects.contains(&format!("{dir}/{key}"))),
            recorded.map(|keys| keys.into_iter().collect::<BTreeSet<String>>()),
            reopened.count().await.expect("count")
        ),
        (true, Some(kept), (6000, 6000)),
        "the orphan and the second inputs are kept inside their own retention and are the only files still retired, and every row is kept"
    );
}
