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

//! The node disk cache under tables whose data is in an object-native
//! location: what a table's reconciliation evicts, and what the cache serves
//! after a restart, from a replica, and while the store is down.
//!
//! Each node stacks its data store as the runtime does: a store that counts the
//! data-file reads reaching the location, wrapped by the node's cache, under the
//! table. Every node's cache has a fixed, roomy volume, so no test depends on
//! the free space of the machine it runs on.

use std::fmt::{self, Display, Formatter};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{Int64Array, RecordBatch};
use async_trait::async_trait;
use bytes::Bytes;
use cayenne::disk_cache::DiskCacheBinding;
use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{Access, NativeCatalogConfig, ObjectNativeCatalog};
use cayenne::provider::partition_key::PartitionKeyField;
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::{SessionContext, col, lit};
use datafusion_expr::dml::InsertOp;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use object_store_cache::{NodeCache, NodeCacheConfig, Space, VolumeSpace};
use tempfile::TempDir;

const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const NAMESPACE: &str = "test-location";

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// The partitioned tables' key: `id % 3`, so a write of three or more
/// consecutive ids writes a file under each of the three keys.
fn slot_key() -> Vec<PartitionKeyField> {
    vec![PartitionKeyField {
        name: "slot".to_string(),
        expression: "id % 3".to_string(),
        expr: col("id") % lit(3_i64),
    }]
}

/// Every write a data file, and no automatic compaction.
fn vortex_config() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        compaction_trigger_files: 1_000_000,
        compaction_trigger_protected_snapshots: 1_000_000,
        compaction_trigger_snapshot_age_ms: 0,
        compaction_background_interval_ms: 0,
        ..VortexConfig::default()
    }
}

/// A volume with plenty of room, so a cache's budget alone sets its capacity.
#[derive(Debug)]
struct RoomyVolume;

impl VolumeSpace for RoomyVolume {
    fn space(&self, _dir: &std::path::Path) -> std::io::Result<Space> {
        Ok(Space {
            total: 1 << 40,
            available: 1 << 40,
        })
    }
}

/// A file whose residency in the cache the store records as it receives
/// each delete of it: its path, its size, and the residency probe.
type DeleteWatch = (Path, u64, Arc<dyn ObjectStore>);

/// The location's store as one node reaches it: counts the reads of data files
/// and deletion vectors that reach the location, and can be taken down or made
/// to fail deletes.
#[derive(Debug)]
struct NodeStore {
    inner: Arc<dyn ObjectStore>,
    data_reads: AtomicUsize,
    delete_requests: AtomicUsize,
    offline: AtomicBool,
    fail_deletes: AtomicBool,
    delete_watch: Mutex<Option<DeleteWatch>>,
    /// Whether the watched file was resident at each delete of it received.
    cached_at_delete: Arc<Mutex<Vec<bool>>>,
}

impl NodeStore {
    fn new(inner: &Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            data_reads: AtomicUsize::new(0),
            delete_requests: AtomicUsize::new(0),
            offline: AtomicBool::new(false),
            fail_deletes: AtomicBool::new(false),
            delete_watch: Mutex::new(None),
            cached_at_delete: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// Record, as each delete of `path` arrives, whether `probe` finds its
    /// `size` bytes resident.
    fn watch_deletes(&self, path: &Path, size: u64, probe: &Arc<dyn ObjectStore>) {
        *self.delete_watch.lock().expect("delete watch") =
            Some((path.clone(), size, Arc::clone(probe)));
    }

    fn cached_at_delete(&self) -> Vec<bool> {
        self.cached_at_delete
            .lock()
            .expect("cached at delete")
            .clone()
    }

    fn take_data_reads(&self) -> usize {
        self.data_reads.swap(0, Ordering::SeqCst)
    }

    fn check_online(&self, location: &Path) -> object_store::Result<()> {
        if self.offline.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "NodeStore",
                source: format!("the location is down: {location}").into(),
            });
        }
        Ok(())
    }

    fn note_read(&self, location: &Path) {
        if cayenne::dataset_storage::DataFileKind::of(location.as_ref()).is_some() {
            self.data_reads.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl Display for NodeStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "NodeStore")
    }
}

#[async_trait]
impl ObjectStore for NodeStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.check_online(location)?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.check_online(location)?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.check_online(location)?;
        if !options.head {
            self.note_read(location);
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.check_online(location)?;
        self.note_read(location);
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.delete_requests.fetch_add(1, Ordering::SeqCst);
        let watch = self.delete_watch.lock().expect("delete watch").clone();
        let locations = match watch {
            Some((watched, size, probe)) => {
                let seen = Arc::clone(&self.cached_at_delete);
                locations
                    .then(move |location| {
                        let (watched, probe, seen) =
                            (watched.clone(), Arc::clone(&probe), Arc::clone(&seen));
                        async move {
                            if location.as_ref().is_ok_and(|location| *location == watched) {
                                let cached = probe.get_range(&watched, 0..size).await.is_ok();
                                seen.lock().expect("cached at delete").push(cached);
                            }
                            location
                        }
                    })
                    .boxed()
            }
            None => locations,
        };
        if self.fail_deletes.load(Ordering::SeqCst) || self.offline.load(Ordering::SeqCst) {
            return locations
                .map(|location| {
                    location.and_then(|location| {
                        Err(object_store::Error::Generic {
                            store: "NodeStore",
                            source: format!("delete refused: {location}").into(),
                        })
                    })
                })
                .boxed();
        }
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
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

/// A node's disk cache in `dir`, of `budget` bytes on a roomy volume. A cache
/// dropped in this process releases the directory once its last entry write
/// has finished, so `Locked` is retried for a bounded time.
async fn open_cache(dir: &TempDir, budget: u64) -> Arc<NodeCache> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match NodeCache::open(NodeCacheConfig {
            dir: dir.path().to_path_buf(),
            budget_bytes: budget,
            volume: Arc::new(RoomyVolume),
            in_container: false,
            file_bytes: None,
        })
        .await
        {
            Ok(cache) => return cache,
            Err(object_store_cache::Error::Locked { .. })
                if tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            Err(error) => panic!("open the disk cache: {error}"),
        }
    }
}

/// One instance on the shared location: its catalog, a session, and its data
/// store stacked as the runtime stacks it (the counting store, then the cache).
struct Node {
    catalog: Arc<ObjectNativeCatalog>,
    ctx: SessionContext,
    requests: Arc<NodeStore>,
    data_store: Arc<dyn ObjectStore>,
    /// The cache over a location that is always offline, for probing
    /// residency: a range not fully resident fails instead of being fetched,
    /// so a probe never fills the cache.
    probe: Arc<dyn ObjectStore>,
    binding: Option<DiskCacheBinding>,
}

impl Node {
    async fn open(
        objects: &Arc<dyn ObjectStore>,
        access: Access,
        cache: Option<&Arc<NodeCache>>,
    ) -> Self {
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(objects),
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                access,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init");
        let requests = NodeStore::new(objects);
        let counted: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
        let binding = cache.map(|cache| {
            DiskCacheBinding::new(
                Arc::clone(cache),
                NAMESPACE,
                catalog.datasets_prefix().clone(),
            )
        });
        let offline = NodeStore::new(objects);
        offline.offline.store(true, Ordering::SeqCst);
        let offline: Arc<dyn ObjectStore> = offline;
        let (probe, data_store) = match &binding {
            Some(binding) => {
                let probe = binding
                    .cache()
                    .wrap(NAMESPACE, offline, binding.cacheable());
                (probe, binding.wrap(Arc::clone(&counted)))
            }
            None => (offline, Arc::clone(&counted)),
        };
        Self {
            catalog: Arc::new(catalog),
            ctx: SessionContext::new(),
            requests,
            data_store,
            probe,
            binding,
        }
    }

    fn data_url(&self, table: &str) -> String {
        crate::common::location_data_url(&self.catalog, table)
    }

    fn builder(&self, data_url: &str) -> cayenne::CayenneTableProviderBuilder {
        let catalog: Arc<dyn MetadataCatalog> =
            Arc::clone(&self.catalog) as Arc<dyn MetadataCatalog>;
        let builder = crate::common::table_builder_on_store(
            catalog,
            self.ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(data_url).expect("data url"),
                store: Arc::clone(&self.data_store),
            },
        );
        match &self.binding {
            Some(binding) => builder.with_disk_cache(binding.clone()),
            None => builder,
        }
    }

    async fn create(&self, table: &str, data_url: &str) -> Arc<CayenneTableProvider> {
        let provider = self
            .builder(data_url)
            .create(create_options(table, data_url))
            .await
            .expect("create the table");
        self.register(table, provider)
    }

    /// [`Self::create`] for a table whose deletion vectors are always
    /// objects, never inline in the record.
    async fn create_with_deletion_vector_objects(
        &self,
        table: &str,
        data_url: &str,
    ) -> Arc<CayenneTableProvider> {
        let provider = self
            .builder(data_url)
            .with_inline_deletion_vectors(cayenne::provider::InlineDeletionVectors::Never)
            .create(create_options(table, data_url))
            .await
            .expect("create the table");
        self.register(table, provider)
    }

    /// Creates `table` partitioned by [`slot_key`].
    async fn create_keyed(&self, table: &str, data_url: &str) -> Arc<CayenneTableProvider> {
        let provider = self
            .builder(data_url)
            .with_partition_key(slot_key())
            .create(create_options(table, data_url))
            .await
            .expect("create the partitioned table");
        self.register(table, provider)
    }

    /// Opens `table`, partitioned by [`slot_key`].
    async fn open_keyed(&self, table: &str, data_url: &str) -> Arc<CayenneTableProvider> {
        let provider = self
            .builder(data_url)
            .with_partition_key(slot_key())
            .open(table)
            .await
            .expect("open the partitioned table");
        self.register(table, provider)
    }

    async fn open_table(&self, table: &str, data_url: &str) -> Arc<CayenneTableProvider> {
        let provider = self
            .builder(data_url)
            .open(table)
            .await
            .expect("open the table");
        self.register(table, provider)
    }

    fn register(&self, table: &str, provider: CayenneTableProvider) -> Arc<CayenneTableProvider> {
        let provider = Arc::new(provider);
        provider.init_scan_view_cache();
        self.ctx
            .register_table(
                table,
                Arc::clone(&provider) as Arc<dyn datafusion::datasource::TableProvider>,
            )
            .expect("register");
        provider
    }

    async fn sum(&self, table: &str) -> (i64, i64) {
        // `v + 0` keeps the sum from being answered by the per-file statistics
        // writers record, so the query reads the data files.
        let batches = self
            .ctx
            .sql(&format!(
                "SELECT count(*), coalesce(sum(v + 0), 0) FROM {table}"
            ))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute");
        let value = |column: usize| {
            batches[0]
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64")
                .value(0)
        };
        (value(0), value(1))
    }

    /// The data files of `table` in the location, by object path.
    async fn data_files(&self, table: &CayenneTableProvider) -> Vec<(Path, u64)> {
        let prefix = cayenne::dataset_storage::object_key_of_url(
            &url::Url::parse(table.table_path_str()).expect("data url"),
        )
        .expect("data prefix")
        .join(table.table_id());
        let files = self
            .catalog
            .cacheable_files(table.table_id())
            .await
            .expect("read the table's files")
            .expect("the table's files are settled");
        let mut data: Vec<_> = files.data;
        // Oldest first, as the reconciler orders them: by sequence, then by
        // name, which starts with a time-ordered id.
        data.sort_by(|a, b| a.seq.cmp(&b.seq).then_with(|| a.key.cmp(&b.key)));
        data.into_iter()
            .map(|file| (prefix.clone().join(file.key.as_str()), file.size))
            .collect()
    }
}

fn create_options(table: &str, data_url: &str) -> CreateTableOptions {
    CreateTableOptions {
        table_name: table.to_string(),
        schema: schema(),
        primary_key: Vec::new(),
        on_conflict: None,
        base_path: data_url.to_string(),
        partition_column: None,
        vortex_config: vortex_config(),
    }
}

/// A batch of rows `first..=last` with `v = id * 10`.
fn rows(first: i64, last: i64) -> RecordBatch {
    let ids: Vec<i64> = (first..=last).collect();
    let vs: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vs)),
        ],
    )
    .expect("batch")
}

/// `(count, sum(v))` of rows `first..=last`.
fn expected(first: i64, last: i64) -> (i64, i64) {
    (last - first + 1, (first..=last).map(|id| id * 10).sum())
}

async fn write(table: &CayenneTableProvider, batch: RecordBatch, op: InsertOp) {
    crate::common::write_batches(table, vec![batch], op)
        .await
        .expect("write");
}

/// Copies the cache directory `from`, with its slab files, into `to`.
fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(from).expect("list the cache dir") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            std::fs::create_dir_all(&target).expect("create dir");
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

/// Reads each of `files` whole through `node`'s cache, and waits for the
/// fills to land.
async fn read_through(node: &Node, cache: &NodeCache, files: &[(Path, u64)]) {
    for (path, size) in files {
        node.data_store
            .get_range(path, 0..*size)
            .await
            .expect("read through the cache");
    }
    cache.wait_idle().await;
}

/// Whether `path`'s bytes `range` are all resident in `node`'s cache. The
/// probe's location is offline, so a range the cache cannot serve fails and
/// nothing is filled.
async fn resident(node: &Node, path: &Path, range: Range<u64>) -> bool {
    node.probe.get_range(path, range).await.is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconcile_fetches_new_files_only_when_enabled() {
    // The switch is read once per process. Exercise each startup without
    // changing the environment of any concurrent test.
    const SWITCH: &str = "SPICED_TEST_FETCH_NEW_FILES";
    const ARM: &str = "CAYENNE_FETCH_TEST_ARM";
    let Ok(arm) = std::env::var(ARM) else {
        for arm in ["off", "on"] {
            let mut child =
                std::process::Command::new(std::env::current_exe().expect("test binary"));
            child
                .args([
                    "--exact",
                    "disk_cache_test::reconcile_fetches_new_files_only_when_enabled",
                ])
                .env(ARM, arm)
                .env_remove(SWITCH);
            if arm == "on" {
                child.env(SWITCH, "1");
            }
            let output = tokio::task::spawn_blocking(move || child.output())
                .await
                .expect("join startup arm")
                .expect("run startup arm");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{arm}: {stdout}{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    };
    let enabled = arm == "on";
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer_dir = TempDir::new().expect("writer cache dir");
    let writer_cache = open_cache(&writer_dir, 64 << 20).await;
    let writer = Node::open(&objects, Access::Writer, Some(&writer_cache)).await;
    let url = writer.data_url("orders");
    let written = writer.create("orders", &url).await;
    let dir = TempDir::new().expect("cache dir");
    let cache = open_cache(&dir, 64 << 20).await;
    let replica = Node::open(&objects, Access::Replica, Some(&cache)).await;
    // Open without starting background rounds so the read counts bracket
    // exactly one adoption and one reconciliation.
    let table = replica
        .builder(&url)
        .open("orders")
        .await
        .expect("open replica");
    write(&written, rows(1, 100), InsertOp::Append).await;
    table
        .follow_committed_revision()
        .await
        .expect("follow writer");
    let files = replica.data_files(&table).await;
    assert_eq!(files.len(), 1);
    let (path, size) = &files[0];
    let expected = objects
        .get_range(path, 0..*size)
        .await
        .expect("writer's bytes");
    assert_eq!(replica.requests.take_data_reads(), 0);
    table.reconcile_disk_cache_now().await;
    cache.wait_idle().await;
    assert_eq!(
        replica.requests.take_data_reads(),
        usize::from(enabled),
        "round reads"
    );
    assert_eq!(
        cache.stats().resident_bytes,
        if enabled { *size } else { 0 }
    );
    let actual = replica
        .data_store
        .get_range(path, 0..*size)
        .await
        .expect("read on replica");
    assert_eq!(actual, expected);
    assert_eq!(
        replica.requests.take_data_reads(),
        usize::from(!enabled),
        "first read"
    );

    // The writer can also publish a file another node staged. Its background
    // reconciler must notice that commit without a catalog reload.
    if enabled {
        use cayenne::provider::{StagedBatchId, StagedCommit};
        use datafusion_physical_plan::stream::RecordBatchStreamAdapter;

        writer_cache.wait_idle().await;
        writer_cache
            .evict_unreferenced(NAMESPACE, &Path::default(), |_| false)
            .await;
        assert_eq!(writer_cache.stats().resident_bytes, 0);
        writer.requests.take_data_reads();
        let input = RecordBatchStreamAdapter::new(
            schema(),
            futures::stream::once(async { Ok(rows(101, 200)) }),
        );
        let batch = table
            .stage_append_files(
                Box::pin(input),
                StagedBatchId {
                    slice: "remote".into(),
                    number: 1,
                },
            )
            .await
            .expect("stage on replica");
        let staged_size = batch.files[0].size;
        assert_eq!(
            written.commit_staged_files(batch).await.expect("publish"),
            StagedCommit::Committed { rows: 100 }
        );
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while writer_cache.stats().resident_bytes < staged_size {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("writer's background round");
        written.reconcile_disk_cache_now().await;
        assert_eq!(
            writer.requests.take_data_reads(),
            1,
            "fetch only the remote file"
        );
        assert!(!resident(&writer, path, 0..*size).await);
        assert_eq!(writer.sum("orders").await, (200, 201_000));
    }
}

/// A writer that restarts on the same cache directory serves the files it
/// read through the cache before the restart from the cache: a query then
/// reads no data file from the location.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_serves_from_disk_cache_on_data_store() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().expect("cache dir");
    let data_url;
    {
        let cache = open_cache(&dir, 64 << 20).await;
        let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
        data_url = node.data_url("orders");
        let table = node.create("orders", &data_url).await;
        // No query here: the process's in-memory footer and segment caches
        // would serve the query after the restart, which runs in this process.
        for (first, last) in [(1, 100), (101, 200), (201, 300)] {
            write(&table, rows(first, last), InsertOp::Append).await;
        }
        let files = node.data_files(&table).await;
        assert_eq!(files.len(), 3, "one data file a write: {files:?}");
        read_through(&node, &cache, &files).await;
        cache.close().await.expect("close the cache");
    }

    let cache = open_cache(&dir, 64 << 20).await;
    let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
    let table = node.open_table("orders", &data_url).await;
    table.reconcile_disk_cache_now().await;
    node.requests.take_data_reads();
    assert_eq!(node.sum("orders").await, expected(1, 300));
    assert_eq!(
        node.requests.take_data_reads(),
        0,
        "a query after the restart reads no data file from the location"
    );
    let stats = cache.stats();
    assert!(
        stats.accesses > 0 && stats.hits == stats.accesses,
        "the query read through the cache and found every block: {stats:?}"
    );
}

/// A file removed while the cache was off for a run (a run without it) is
/// evicted by the reconciliation the table starts when it opens with the
/// cache again, with no call naming the file: a removal made while the cache
/// is off is not lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_removed_while_the_cache_was_off_is_evicted_at_the_next_open() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().expect("cache dir");
    let data_url;
    let (old_path, old_size);
    {
        let cache = open_cache(&dir, 64 << 20).await;
        let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
        data_url = node.data_url("orders");
        let table = node.create("orders", &data_url).await;
        write(&table, rows(1, 100), InsertOp::Append).await;
        let files = node.data_files(&table).await;
        assert_eq!(files.len(), 1, "{files:?}");
        (old_path, old_size) = files[0].clone();
        read_through(&node, &cache, &files).await;
        cache.close().await.expect("close the cache");
    }
    {
        // The cache is off for this run: the file is retired and reclaimed.
        let node = Node::open(&objects, Access::Writer, None).await;
        let table = node.open_table("orders", &data_url).await;
        write(&table, rows(1_000, 1_049), InsertOp::Overwrite).await;
        table.reclaim_retired_snapshots_now().await;
        assert!(
            matches!(
                objects.head(&old_path).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "the file was deleted from the location"
        );
    }

    let cache = open_cache(&dir, 64 << 20).await;
    let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
    assert!(
        cache.stats().resident_bytes >= old_size,
        "the file's blocks are still on disk at open: {:?}",
        cache.stats()
    );
    let _table = node.open_table("orders", &data_url).await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while cache.stats().evicted_bytes_unreferenced < old_size {
        assert!(
            tokio::time::Instant::now() < deadline,
            "not evicted after the open: {:?}",
            cache.stats()
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let stats = cache.stats();
    assert_eq!(stats.evicted_bytes_unreferenced, old_size, "{stats:?}");
    assert_eq!(stats.entries, 0, "{stats:?}");
    assert!(!resident(&node, &old_path, 0..old_size).await);
}

/// A full replacement's retired file leaves the cache at the next
/// reconciliation round, while its retention still keeps it in the location;
/// the live file stays, and a read of the retired file then gets the
/// location's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retired_file_evicted_at_next_reconcile() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Node::open(&objects, Access::Writer, None).await;
    let data_url = writer.data_url("orders");
    let written = writer.create("orders", &data_url).await;
    write(&written, rows(1, 100), InsertOp::Append).await;
    let old = writer.data_files(&written).await;
    assert_eq!(old.len(), 1);
    let (old_path, old_size) = old[0].clone();
    let old_bytes = objects
        .get(&old_path)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");

    let dir = TempDir::new().expect("cache dir");
    let cache = open_cache(&dir, 64 << 20).await;
    let replica = Node::open(&objects, Access::Replica, Some(&cache)).await;
    let table = replica.open_table("orders", &data_url).await;
    // Stops the background rounds: a round that evicts the retired file while
    // the read below is in flight sends that read to the location a second
    // time, so only the explicit round runs.
    table.quiesce().await;
    read_through(&replica, &cache, &old).await;
    assert!(resident(&replica, &old_path, 0..old_size).await);
    let evicted_before = cache.stats().evicted_bytes_unreferenced;

    write(&written, rows(1_000, 1_049), InsertOp::Overwrite).await;
    assert_eq!(replica.sum("orders").await, expected(1_000, 1_049));
    let new = writer.data_files(&written).await;
    assert_eq!(new.len(), 1);
    let (new_path, new_size) = new[0].clone();
    read_through(&replica, &cache, &new).await;

    table.reconcile_disk_cache_now().await;
    let stats = cache.stats();
    assert_eq!(
        stats.evicted_bytes_unreferenced - evicted_before,
        old_size,
        "the rounds evicted exactly the retired file: {stats:?}"
    );
    assert_eq!(
        stats.resident_bytes, new_size,
        "only the live file stays resident: {stats:?}"
    );
    assert!(
        !resident(&replica, &old_path, 0..old_size).await,
        "the retired file is evicted at the first round after it retires"
    );
    assert!(
        resident(&replica, &new_path, 0..new_size).await,
        "the live file stays"
    );

    assert!(
        objects.head(&old_path).await.is_ok(),
        "the retention keeps the retired file in the location"
    );
    replica.requests.take_data_reads();
    let read = replica
        .data_store
        .get_range(&old_path, 0..old_size)
        .await
        .expect("read the retired file");
    assert_eq!(read, old_bytes);
    assert_eq!(
        replica.requests.take_data_reads(),
        1,
        "the evicted file is read from the location"
    );
}

/// A partitioned table is one table whose files record their partition key,
/// all in the table's own folder, so its reconciliation keeps every live file
/// whatever its key, and a full replacement's retired files, one per key, leave
/// the cache at the next round while the files that replace them stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_table_keeps_live_files_and_evicts_retired_ones() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Node::open(&objects, Access::Writer, None).await;
    let data_url = writer.data_url("orders");
    let written = writer.create_keyed("orders", &data_url).await;
    write(&written, rows(1, 99), InsertOp::Append).await;
    let old = writer.data_files(&written).await;
    assert_eq!(old.len(), 3, "a data file under each key: {old:?}");

    let dir = TempDir::new().expect("cache dir");
    let cache = open_cache(&dir, 64 << 20).await;
    let replica = Node::open(&objects, Access::Replica, Some(&cache)).await;
    let table = replica.open_keyed("orders", &data_url).await;
    // Only the explicit rounds below run, as in
    // `retired_file_evicted_at_next_reconcile`.
    table.quiesce().await;
    assert_eq!(replica.sum("orders").await, expected(1, 99));
    read_through(&replica, &cache, &old).await;
    let evicted_before = cache.stats().evicted_bytes_unreferenced;
    table.reconcile_disk_cache_now().await;
    assert_eq!(
        cache.stats().evicted_bytes_unreferenced,
        evicted_before,
        "a round evicts none of the live files"
    );
    for (path, size) in &old {
        assert!(
            resident(&replica, path, 0..*size).await,
            "the live file {path} stays cached"
        );
    }

    write(&written, rows(1_000, 1_049), InsertOp::Overwrite).await;
    assert_eq!(replica.sum("orders").await, expected(1_000, 1_049));
    let new = writer.data_files(&written).await;
    assert_eq!(new.len(), 3, "a data file under each key: {new:?}");
    read_through(&replica, &cache, &new).await;

    table.reconcile_disk_cache_now().await;
    let stats = cache.stats();
    let old_bytes: u64 = old.iter().map(|(_, size)| size).sum();
    let new_bytes: u64 = new.iter().map(|(_, size)| size).sum();
    assert_eq!(
        stats.evicted_bytes_unreferenced - evicted_before,
        old_bytes,
        "the round evicted exactly the retired files: {stats:?}"
    );
    assert_eq!(
        stats.resident_bytes, new_bytes,
        "only the live files stay resident: {stats:?}"
    );
    for (path, size) in &old {
        assert!(
            !resident(&replica, path, 0..*size).await,
            "the retired file {path} is evicted"
        );
    }
    for (path, size) in &new {
        assert!(
            resident(&replica, path, 0..*size).await,
            "the live file {path} stays"
        );
    }
}

/// A delete of a data file evicts it from the cache before the delete reaches
/// the location: a delete that fails there leaves the file in the location
/// but not in the cache, across a restart too, and a read then gets the
/// location's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_evicts_before_store_delete() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().expect("cache dir");
    let cache = open_cache(&dir, 64 << 20).await;
    let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
    let data_url = node.data_url("orders");
    let table = node.create("orders", &data_url).await;
    write(&table, rows(1, 100), InsertOp::Append).await;
    let (old_path, old_size) = node.data_files(&table).await[0].clone();
    let old_bytes = objects
        .get(&old_path)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    // Cache the whole file, then retire it. The probe answers from landed
    // entries: one served while still being written needs the location for
    // the file's modification time, which an upload does not report.
    node.data_store
        .get_range(&old_path, 0..old_size)
        .await
        .expect("read");
    cache.wait_idle().await;
    assert!(resident(&node, &old_path, 0..old_size).await);
    write(&table, rows(1_000, 1_049), InsertOp::Overwrite).await;

    // The first sweep observes the retirement; a sweep after the retention
    // sends the delete, which the location refuses.
    node.requests.fail_deletes.store(true, Ordering::SeqCst);
    node.requests
        .watch_deletes(&old_path, old_size, &node.probe);
    table.sweep_retired_files_now().await;
    // No reconciliation round has run since the overwrite (a writer's round
    // comes at open and every 5 minutes), so only the delete can evict it.
    assert!(
        resident(&node, &old_path, 0..old_size).await,
        "the retired file is still cached before the delete"
    );
    assert_eq!(node.requests.delete_requests.load(Ordering::SeqCst), 0);
    // Ending the retention also wakes the table's follow-up sweep, so either
    // sweep may send the delete: the store checks the cache as it arrives.
    table.elapse_data_file_retention();
    table.sweep_retired_files_now().await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while node.requests.cached_at_delete().is_empty() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let cached_at_delete = node.requests.cached_at_delete();
    assert!(
        !cached_at_delete.is_empty() && cached_at_delete.iter().all(|cached| !cached),
        "evicted before each delete was sent: {cached_at_delete:?}"
    );
    assert!(
        objects.head(&old_path).await.is_ok(),
        "the location refused the delete"
    );
    assert!(!resident(&node, &old_path, 0..old_size).await);

    let live = node.data_files(&table).await;
    assert_eq!(live.len(), 1);
    node.data_store
        .get_range(&live[0].0, 0..live[0].1)
        .await
        .expect("read the live file");
    // Closing skips entry writes still queued, so the fill must land first.
    cache.wait_idle().await;
    assert!(resident(&node, &live[0].0, 0..live[0].1).await);

    // A restart finds the eviction recorded: the cache does not serve the file
    // it evicted, and a read gets the location's bytes.
    // Background tasks of the old table can keep the closed cache, and so its
    // directory lock, alive; the new process opens a copy of the directory.
    cache.close().await.expect("close");
    drop((node, table, cache));
    let restarted = TempDir::new().expect("cache dir");
    copy_dir(dir.path(), restarted.path());
    let cache = open_cache(&restarted, 64 << 20).await;
    assert!(
        cache.stats().entries > 0,
        "the copy carries the resident live file: {:?}",
        cache.stats()
    );
    // No table is opened: its first reconciliation round would evict the
    // retired file too, so only the recorded eviction keeps the cache from
    // serving it here.
    let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
    node.requests.take_data_reads();
    let read = node
        .data_store
        .get_range(&old_path, 0..old_size)
        .await
        .expect("read");
    assert_eq!(
        node.requests.take_data_reads(),
        1,
        "the evicted file is read from the location"
    );
    assert_eq!(read, old_bytes);
}

/// A table's reconciliation evicts only within its own dataset folder: a file
/// under it that its committed state does not name goes, and another
/// dataset's files, named or not, stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconcile_leaves_other_datasets_alone() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().expect("cache dir");
    let cache = open_cache(&dir, 64 << 20).await;
    let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
    let orders_url = node.data_url("orders");
    let orders = node.create("orders", &orders_url).await;
    let lines_url = node.data_url("lines");
    let lines = node.create("lines", &lines_url).await;
    write(&orders, rows(1, 100), InsertOp::Append).await;
    write(&lines, rows(1, 100), InsertOp::Append).await;

    // A data file in each folder that no commit names, cached by a read.
    let stray = |table: &CayenneTableProvider| {
        cayenne::dataset_storage::object_key_of_url(
            &url::Url::parse(table.table_path_str()).expect("url"),
        )
        .expect("prefix")
        .join(table.table_id())
        .join("stray.vortex")
    };
    let orders_stray = stray(&orders);
    let lines_stray = stray(&lines);
    let mut cached = Vec::new();
    for path in [&orders_stray, &lines_stray] {
        objects
            .put(path, Bytes::from(vec![7_u8; 1000]).into())
            .await
            .expect("put");
        cached.push((path.clone(), 1000));
    }
    cached.extend(node.data_files(&orders).await);
    cached.extend(node.data_files(&lines).await);
    for (path, size) in &cached {
        node.data_store
            .get_range(path, 0..*size)
            .await
            .expect("read");
    }
    // The strays are resident before the round, not still being written.
    cache.wait_idle().await;

    orders.reconcile_disk_cache_now().await;
    assert_eq!(
        cache.stats().evicted_bytes_unreferenced,
        1000,
        "{:?}",
        cache.stats()
    );
    for (path, size) in &cached {
        assert_eq!(
            resident(&node, path, 0..*size).await,
            path != &orders_stray,
            "{path}"
        );
    }
}

/// While the location is down, a writer serves what it has cached: after a
/// restart, every query of the working set it read before succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outage_serves_resident_working_set() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().expect("cache dir");
    let data_url;
    {
        let cache = open_cache(&dir, 64 << 20).await;
        let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
        data_url = node.data_url("orders");
        let table = node.create("orders", &data_url).await;
        for (first, last) in [(1, 100), (101, 200)] {
            write(&table, rows(first, last), InsertOp::Append).await;
        }
        let files = node.data_files(&table).await;
        read_through(&node, &cache, &files).await;
        cache.close().await.expect("close");
    }
    let cache = open_cache(&dir, 64 << 20).await;
    let node = Node::open(&objects, Access::Writer, Some(&cache)).await;
    let table = node.open_table("orders", &data_url).await;
    table.reconcile_disk_cache_now().await;

    node.requests.offline.store(true, Ordering::SeqCst);
    for _ in 0..3 {
        assert_eq!(node.sum("orders").await, expected(1, 200));
    }
    assert_eq!(node.requests.take_data_reads(), 0);
    let stats = cache.stats();
    assert!(
        stats.accesses > 0 && stats.hits == stats.accesses,
        "{stats:?}"
    );
}

/// A cache installed after the process's cache was closed (by a runtime's
/// shutdown) replaces it; one installed while it is open does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn install_replaces_a_closed_disk_cache() {
    crate::common::require_process_per_test("it installs the process's disk cache");
    let (first_dir, second_dir) = (TempDir::new().expect("dir"), TempDir::new().expect("dir"));
    let first = open_cache(&first_dir, 8 << 20).await;
    let second = open_cache(&second_dir, 8 << 20).await;
    assert!(cayenne::disk_cache::install(
        Arc::clone(&first),
        first_dir.path().to_path_buf()
    ));
    assert!(!cayenne::disk_cache::install(
        Arc::clone(&second),
        second_dir.path().to_path_buf()
    ));
    cayenne::disk_cache::close_process_disk_cache(std::time::Duration::from_secs(5)).await;
    assert!(cayenne::disk_cache::process_disk_cache().is_none());
    assert!(
        cayenne::disk_cache::install(Arc::clone(&second), second_dir.path().to_path_buf()),
        "a closed cache is replaced"
    );
    let installed = cayenne::disk_cache::process_disk_cache().expect("installed");
    assert!(Arc::ptr_eq(&installed, &second));
}

/// A shutdown with no time left still closes the cache cleanly: the slab
/// being written gets its index, so the next start reads indexes only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_with_no_time_left_still_seals_the_cache() {
    crate::common::require_process_per_test("it installs the process's disk cache");
    let dir = TempDir::new().expect("dir");
    let cache = open_cache(&dir, 8 << 20).await;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("t/a.vortex");
    objects
        .put(&path, Bytes::from(vec![7_u8; 1000]).into())
        .await
        .expect("put");
    let cached = cache.wrap(NAMESPACE, Arc::clone(&objects), Arc::new(|_: &Path| true));
    cached.get_range(&path, 0..1000).await.expect("read");
    cache.wait_idle().await;
    let idx = |dir: &TempDir| {
        std::fs::read_dir(dir.path().join("blocks").join("slabs"))
            .expect("list")
            .filter(|e| {
                e.as_ref()
                    .expect("entry")
                    .path()
                    .extension()
                    .is_some_and(|x| x == "idx")
            })
            .count()
    };
    assert_eq!(idx(&dir), 0, "the slab being written has no index yet");
    assert!(cayenne::disk_cache::install(
        Arc::clone(&cache),
        dir.path().to_path_buf()
    ));
    cayenne::disk_cache::close_process_disk_cache(std::time::Duration::ZERO).await;
    assert_eq!(idx(&dir), 1, "the close sealed the slab");
}

/// A deletion vector of an object-native table is keyed under the table's
/// folder at the object that key names: once a replica reads it through the
/// cache, its rounds neither evict it nor fetch it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deletion_vector_stays_cached_across_rounds() {
    use datafusion::datasource::TableProvider;
    use datafusion::prelude::{col, lit};
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = Node::open(&objects, Access::Writer, None).await;
    let data_url = writer.data_url("orders");
    let written = writer
        .create_with_deletion_vector_objects("orders", &data_url)
        .await;
    write(&written, rows(1, 100), InsertOp::Append).await;
    let plan = written
        .delete_from(&writer.ctx.state(), vec![col("id").lt(lit(10_i64))])
        .await
        .expect("plan the delete");
    datafusion::physical_plan::collect(plan, writer.ctx.task_ctx())
        .await
        .expect("delete");
    let files = writer
        .catalog
        .cacheable_files(written.table_id())
        .await
        .expect("files")
        .expect("settled");
    let data_prefix = cayenne::dataset_storage::object_key_of_url(
        &url::Url::parse(written.table_path_str()).expect("url"),
    )
    .expect("prefix");
    assert_eq!(files.deletions.len(), 1, "one deletion vector");
    let dv_key = files.deletions[0].key.clone();
    let dv_path = Path::parse(format!("{data_prefix}/{dv_key}")).expect("deletion vector path");
    assert!(
        objects.head(&dv_path).await.is_ok(),
        "the deletion vector is at {dv_path}"
    );
    let dv_size = files.deletions[0].size;

    let dir = TempDir::new().expect("cache dir");
    let cache = open_cache(&dir, 64 << 20).await;
    let replica = Node::open(&objects, Access::Replica, Some(&cache)).await;
    let table = replica.open_table("orders", &data_url).await;
    read_through(&replica, &cache, &[(dv_path.clone(), dv_size)]).await;
    table.reconcile_disk_cache_now().await;
    cache.wait_idle().await;
    let first = cache.stats();
    let resident_first = resident(&replica, &dv_path, 0..dv_size).await;
    for _ in 0..3 {
        table.reconcile_disk_cache_now().await;
        cache.wait_idle().await;
    }
    let later = cache.stats();
    let resident_later = resident(&replica, &dv_path, 0..dv_size).await;
    assert!(resident_first && resident_later);
    assert_eq!(later.evicted_bytes_unreferenced, 0);
    assert_eq!(later.fetched_bytes_query, first.fetched_bytes_query);
}
