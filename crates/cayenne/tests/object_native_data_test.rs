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

//! A table whose data files are in the object-native location: they are written
//! under its dataset folder, named in its commits, and read from the committed
//! state, so a scan lists nothing and a reopen from the store alone serves every
//! acknowledged row.

use std::fmt::{self, Display, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use async_trait::async_trait;
use bytes::Bytes;
use cayenne::metadata::{
    CdcDurability, CreateTableOptions, DeleteFile, DeletionMode, ObjectStoreConfig, VortexConfig,
};
use cayenne::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use cayenne::optimizer_rules::CayenneFileAggregateCacheRewriter;
use cayenne::provider::InlineDeletionVectors;
use cayenne::{CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::datasource::TableProvider;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions,
};
use object_store_sim::Op;
use object_store_sim::fault::{Fault, FaultStore};
use object_store_sim::latency::{Delay, LatencyProfile, LatencyStore};

const CATALOG: &str = "state/cayenne/v1/catalog";

/// An in-memory store that counts LIST requests under one prefix.
#[derive(Debug)]
struct CountingStore {
    inner: InMemory,
    watched: parking_lot::RwLock<Vec<String>>,
    lists: AtomicUsize,
    /// The prefix of every counted LIST, in order.
    listed: parking_lot::Mutex<Vec<String>>,
    /// Requests of any kind under this prefix are counted in `forbidden_hits`.
    forbidden: parking_lot::RwLock<String>,
    forbidden_hits: AtomicUsize,
    /// COPY and RENAME requests, of any key.
    copies: AtomicUsize,
    /// A GET of this object waits until this many of its bytes are asked for at
    /// once, for [`HELD_GET`] at most.
    held: parking_lot::RwLock<(String, u64)>,
    held_bytes: AtomicU64,
    most_held_bytes: AtomicU64,
}

const HELD_GET: Duration = Duration::from_secs(2);

impl CountingStore {
    fn new() -> Self {
        Self {
            inner: InMemory::new(),
            watched: parking_lot::RwLock::new(Vec::new()),
            lists: AtomicUsize::new(0),
            listed: parking_lot::Mutex::new(Vec::new()),
            forbidden: parking_lot::RwLock::new(String::new()),
            forbidden_hits: AtomicUsize::new(0),
            copies: AtomicUsize::new(0),
            held: parking_lot::RwLock::new((String::new(), 0)),
            held_bytes: AtomicU64::new(0),
            most_held_bytes: AtomicU64::new(0),
        }
    }

    /// Holds each ranged GET of `key` from now on until `bytes` of it are asked
    /// for at once, except those too small to read rows.
    fn hold(&self, key: &str, bytes: u64) {
        *self.held.write() = (key.to_string(), bytes);
        self.most_held_bytes.store(0, Ordering::SeqCst);
    }

    /// The most bytes of the held object asked for at once.
    fn most_held_bytes(&self) -> u64 {
        self.most_held_bytes.load(Ordering::SeqCst)
    }

    async fn wait_if_held(&self, location: &Path, bytes: u64) {
        let wanted = {
            let held = self.held.read();
            if held.0 != location.as_ref() || bytes < 1 << 18 {
                return;
            }
            held.1
        };
        let in_flight = self.held_bytes.fetch_add(bytes, Ordering::SeqCst) + bytes;
        self.most_held_bytes.fetch_max(in_flight, Ordering::SeqCst);
        let deadline = Instant::now() + HELD_GET;
        while self.most_held_bytes() < wanted && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        self.held_bytes.fetch_sub(bytes, Ordering::SeqCst);
    }

    /// Count every request under `prefix` from now on.
    fn forbid(&self, prefix: &str) {
        *self.forbidden.write() = prefix.to_string();
        self.forbidden_hits.store(0, Ordering::SeqCst);
    }

    fn forbidden_hits(&self) -> usize {
        self.forbidden_hits.load(Ordering::SeqCst)
    }

    fn note(&self, location: Option<&Path>) {
        let forbidden = self.forbidden.read();
        let location = location.map_or("", Path::as_ref);
        if !forbidden.is_empty()
            && (location.starts_with(forbidden.as_str()) || forbidden.starts_with(location))
        {
            if std::env::var("C3_DEBUG").is_ok() {
                eprintln!("DEBUG forbidden request: '{location}'");
            }
            self.forbidden_hits.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Count LIST requests under `prefix` (or above it) from now on, and only those.
    fn watch(&self, prefix: &str) {
        *self.watched.write() = vec![prefix.to_string()];
        self.lists.store(0, Ordering::SeqCst);
        self.listed.lock().clear();
    }

    /// Also count LIST requests under `prefix`, keeping the counts so far.
    fn watch_also(&self, prefix: &str) {
        self.watched.write().push(prefix.to_string());
    }

    fn lists(&self) -> usize {
        self.lists.load(Ordering::SeqCst)
    }

    /// The prefixes of the LIST requests counted since the last [`Self::watch`].
    fn listed(&self) -> Vec<String> {
        self.listed.lock().clone()
    }

    fn note_list(&self, prefix: Option<&Path>) {
        let watched = self.watched.read();
        let prefix = prefix.map_or("", Path::as_ref);
        if watched.iter().any(|watched| {
            !watched.is_empty()
                && (prefix.starts_with(watched.as_str()) || watched.starts_with(prefix))
        }) {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.listed.lock().push(prefix.to_string());
        }
    }
}

impl Display for CountingStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.note(Some(location));
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.note(Some(location));
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.note(Some(location));
        if let Some(GetRange::Bounded(range)) = &options.range {
            self.wait_if_held(location, range.end - range.start).await;
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.note(Some(location));
        let bytes = ranges.iter().map(|range| range.end - range.start).sum();
        self.wait_if_held(location, bytes).await;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.note(prefix);
        self.note_list(prefix);
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.note(prefix);
        self.note_list(prefix);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.note(prefix);
        self.note_list(prefix);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.note(Some(from));
        self.note(Some(to));
        self.copies.fetch_add(1, Ordering::SeqCst);
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.copies.fetch_add(1, Ordering::SeqCst);
        self.inner.rename_opts(from, to, options).await
    }
}

struct Setup {
    /// The bottom store, which counts LIST requests.
    counting: Arc<CountingStore>,
    /// The store the catalog and the table use: `counting`, under faults when armed.
    store: Arc<dyn ObjectStore>,
    faults: Arc<FaultStore>,
    data_url: String,
    data_prefix: String,
    /// Whether the tables this setup builds carry small deletion vectors
    /// inline in the record or always as objects.
    deletion_vectors: InlineDeletionVectors,
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn vortex_config() -> VortexConfig {
    // Every write becomes data files, not rows inlined into the metastore.
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        ..VortexConfig::default()
    }
}

async fn open_catalog(store: &Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
    open_catalog_at(store, "s3://bucket/state/cayenne/v1").await
}

/// [`open_catalog`] at `location`, the state location's URL.
async fn open_catalog_at(store: &Arc<dyn ObjectStore>, location: &str) -> ObjectNativeCatalog {
    let catalog =
        ObjectNativeCatalog::open_or_create_at(Arc::clone(store), Path::from(CATALOG), location)
            .await
            .expect("open the object-native catalog");
    catalog.init().await.expect("init");
    catalog
}

fn builder(
    setup: &Setup,
    catalog: Arc<dyn MetadataCatalog>,
    ctx: &SessionContext,
) -> CayenneTableProviderBuilder {
    let url = url::Url::parse(&setup.data_url).expect("data url");
    crate::common::table_builder_on_store(
        catalog,
        ctx.runtime_env(),
        ObjectStoreConfig {
            url,
            store: Arc::clone(&setup.store),
        },
    )
    .with_inline_deletion_vectors(setup.deletion_vectors)
}

async fn create(
    name: &str,
) -> (
    Setup,
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    create_with_config(name, vortex_config()).await
}

/// [`create`] with its table settings.
async fn create_with_config(
    name: &str,
    vortex_config: VortexConfig,
) -> (
    Setup,
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    create_keyed_with_config(name, &[], None, vortex_config).await
}

/// [`create_with_config`] with a primary key and an `on_conflict`.
async fn create_keyed_with_config(
    name: &str,
    primary_key: &[&str],
    on_conflict: Option<OnConflict>,
    vortex_config: VortexConfig,
) -> (
    Setup,
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    create_in(name, primary_key, on_conflict, vortex_config, "s3://bucket").await
}

/// [`create`] whose deletion vectors are always objects, never inline in the
/// record, for a test of deletion-vector objects.
async fn create_with_deletion_vector_objects(
    name: &str,
) -> (
    Setup,
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    create_in_with_deletion_vectors(
        name,
        &[],
        None,
        vortex_config(),
        "s3://bucket",
        InlineDeletionVectors::Never,
    )
    .await
}

/// [`create_keyed_with_config`] in the state location under `root`
/// (`s3://bucket`, or `file://` for a local directory).
async fn create_in(
    name: &str,
    primary_key: &[&str],
    on_conflict: Option<OnConflict>,
    vortex_config: VortexConfig,
    root: &str,
) -> (
    Setup,
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    create_in_with_deletion_vectors(
        name,
        primary_key,
        on_conflict,
        vortex_config,
        root,
        InlineDeletionVectors::default(),
    )
    .await
}

/// [`create_in`] with how its tables carry deletion vectors.
async fn create_in_with_deletion_vectors(
    name: &str,
    primary_key: &[&str],
    on_conflict: Option<OnConflict>,
    vortex_config: VortexConfig,
    root: &str,
    deletion_vectors: InlineDeletionVectors,
) -> (
    Setup,
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    create_with_schema(
        name,
        schema(),
        primary_key,
        on_conflict,
        vortex_config,
        root,
        deletion_vectors,
    )
    .await
}

/// [`create_in_with_deletion_vectors`] for a table of `schema`.
async fn create_with_schema(
    name: &str,
    schema: Arc<Schema>,
    primary_key: &[&str],
    on_conflict: Option<OnConflict>,
    vortex_config: VortexConfig,
    root: &str,
    deletion_vectors: InlineDeletionVectors,
) -> (
    Setup,
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    let counting = Arc::new(CountingStore::new());
    let faults = Arc::new(FaultStore::new(
        Arc::clone(&counting) as Arc<dyn ObjectStore>
    ));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = open_catalog_at(&store, &format!("{root}/state/cayenne/v1")).await;
    let folder = new_dataset_folder(name);
    let data_prefix = format!("{}/{folder}/data", catalog.datasets_prefix());
    let mut setup = Setup {
        counting,
        store,
        faults,
        data_url: format!("{root}/{data_prefix}"),
        data_prefix,
        deletion_vectors,
    };
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let ctx = SessionContext::new();
    let table = Arc::new(
        builder(&setup, Arc::clone(&catalog), &ctx)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema,
                primary_key: primary_key.iter().map(ToString::to_string).collect(),
                on_conflict,
                base_path: setup.data_url.clone(),
                partition_column: None,
                vortex_config,
            })
            .await
            .expect("create the table"),
    );
    setup.data_url = table.table_path_str().to_string();
    setup.data_prefix = crate::common::data_prefix_in(root, &table);
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    (setup, catalog, table, ctx)
}

async fn count_and_sum(ctx: &SessionContext, name: &str) -> (i64, i64) {
    let batches = ctx
        .sql(&format!("SELECT count(*), coalesce(sum(v), 0) FROM {name}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
    let batch = &batches[0];
    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count")
        .value(0);
    let sum = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum")
        .value(0);
    (count, sum)
}

async fn run(ctx: &SessionContext, sql: &str) {
    ctx.sql(sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
}

/// Sum of `v = id * 10` for `id` in `first..=last`.
fn expected_sum(first: i64, last: i64) -> i64 {
    (first..=last).map(|id| id * 10).sum()
}

async fn data_objects(setup: &Setup) -> Vec<String> {
    setup
        .counting
        .inner
        .list(Some(&Path::from(setup.data_prefix.as_str())))
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .expect("list data objects")
}

/// The `.vortex` and `.arrow` objects under `prefix` in the bottom store.
async fn objects_under(setup: &Setup, prefix: &str, extension: &str) -> Vec<String> {
    setup
        .counting
        .inner
        .list(Some(&Path::from(prefix)))
        .map_ok(|meta| meta.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .expect("list objects")
        .into_iter()
        .filter(|key| key.ends_with(extension))
        .collect()
}

/// A new dataset `name` placed in `setup`'s location through `catalog`, with
/// `primary_key`; returns its data prefix, its table and its session.
async fn add_dataset(
    setup: &Setup,
    catalog: &Arc<dyn MetadataCatalog>,
    name: &str,
    primary_key: &[&str],
) -> (String, String, Arc<CayenneTableProvider>, SessionContext) {
    let config = if primary_key.is_empty() {
        vortex_config()
    } else {
        VortexConfig {
            deletion_mode: cayenne::metadata::DeletionMode::Key,
            compaction_trigger_files: 1_000_000,
            compaction_trigger_protected_snapshots: 1_000_000,
            compaction_trigger_snapshot_age_ms: 0,
            compaction_background_interval_ms: 0,
            ..vortex_config()
        }
    };
    add_dataset_with_config(setup, catalog, name, primary_key, config).await
}

/// [`add_dataset`] with its table settings.
async fn add_dataset_with_config(
    setup: &Setup,
    catalog: &Arc<dyn MetadataCatalog>,
    name: &str,
    primary_key: &[&str],
    config: VortexConfig,
) -> (String, String, Arc<CayenneTableProvider>, SessionContext) {
    add_dataset_with_retention(setup, catalog, name, primary_key, config, Vec::new()).await
}

/// [`add_dataset_with_config`] with the retention predicates its maintenance
/// deletes by.
async fn add_dataset_with_retention(
    setup: &Setup,
    catalog: &Arc<dyn MetadataCatalog>,
    name: &str,
    primary_key: &[&str],
    config: VortexConfig,
    retention: Vec<datafusion::logical_expr::Expr>,
) -> (String, String, Arc<CayenneTableProvider>, SessionContext) {
    let datasets = catalog_datasets_prefix(&setup.data_prefix);
    let data_prefix = format!("{datasets}/{}/data", new_dataset_folder(name));
    let data_url = format!("s3://bucket/{data_prefix}");
    let ctx = SessionContext::new();
    let keys: Vec<String> = primary_key.iter().map(ToString::to_string).collect();
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(catalog),
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&data_url).expect("data url"),
                store: Arc::clone(&setup.store),
            },
        )
        .with_retention_filters(retention)
        .with_inline_deletion_vectors(setup.deletion_vectors)
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: keys.clone(),
            on_conflict: (!keys.is_empty()).then(|| {
                datafusion_table_providers::util::on_conflict::OnConflict::Upsert(
                    datafusion_table_providers::util::column_reference::ColumnReference::new(
                        keys.clone(),
                    ),
                )
            }),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: config,
        })
        .await
        .expect("create the table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    (
        table.table_path_str().to_string(),
        crate::common::data_prefix_in("s3://bucket", &table),
        table,
        ctx,
    )
}

/// `<location>/cayenne/v1/datasets` from a dataset's data prefix.
fn catalog_datasets_prefix(data_prefix: &str) -> String {
    let (datasets, _) = data_prefix
        .rsplit_once('/')
        .and_then(|(rest, _)| rest.rsplit_once('/'))
        .expect("a dataset data prefix");
    datasets.to_string()
}

/// A catalog and a table over `store`'s objects, as a restart opens them.
async fn reopen_in(
    store: &Arc<dyn ObjectStore>,
    data_url: &str,
    name: &str,
) -> (
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(store).await);
    let (table, ctx) = open_on(&catalog, store, data_url, name).await;
    (catalog, table, ctx)
}

/// A table over `store`'s objects opened on `catalog`, as the runtime reopens
/// a dataset whose table asked for it.
async fn open_on(
    catalog: &Arc<dyn MetadataCatalog>,
    store: &Arc<dyn ObjectStore>,
    data_url: &str,
    name: &str,
) -> (Arc<CayenneTableProvider>, SessionContext) {
    let ctx = SessionContext::new();
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(catalog),
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(data_url).expect("data url"),
                store: Arc::clone(store),
            },
        )
        .open(name)
        .await
        .expect("reopen the table"),
    );
    // The orphan sweep an open runs lists the data path; wait for it, so the
    // caller counts only its own requests.
    table.wait_for_orphan_sweep().await;
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    (table, ctx)
}

/// The exact text of a query over a committed file the store lost.
fn missing_text(
    dataset: &str,
    kind: &str,
    object: &str,
    location: &str,
    consequence: &str,
) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): {kind} '{object}' is missing from '{location}', so {consequence}. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

const PARTIAL: &str = "the query fails rather than return partial results";

/// Appends and a full refresh: after each acknowledged write a scan returns the
/// exact rows without listing the data prefix, every data file is under the
/// dataset folder, and a reopen from the store alone serves the same rows.
#[tokio::test]
async fn writes_scan_their_committed_files_and_reopen_from_the_store() {
    let (setup, catalog, _table, ctx) = create("orders").await;
    assert_eq!(
        catalog
            .get_table("orders")
            .await
            .expect("stored table")
            .path,
        setup.data_url,
        "the table path the metastore records is the placement"
    );

    let mut last = 0;
    for batch in 0..3 {
        let first = last + 1;
        last = first + 999;
        run(
            &ctx,
            &format!("INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"),
        )
        .await;
        setup.counting.watch(&setup.data_prefix);
        assert_eq!(
            count_and_sum(&ctx, "orders").await,
            (last, expected_sum(1, last)),
            "rows after append {batch}"
        );
        assert_eq!(
            setup.counting.lists(),
            0,
            "a scan after append {batch} listed the data prefix"
        );
    }

    run(
        &ctx,
        "INSERT OVERWRITE orders SELECT value AS id, value * 10 AS v FROM generate_series(1, 500)",
    )
    .await;
    setup.counting.watch(&setup.data_prefix);
    assert_eq!(
        count_and_sum(&ctx, "orders").await,
        (500, expected_sum(1, 500))
    );
    assert_eq!(
        setup.counting.lists(),
        0,
        "a scan after the full refresh listed the data prefix"
    );

    let objects = data_objects(&setup).await;
    assert!(
        objects.iter().any(|key| key.ends_with(".vortex")),
        "data files are under the dataset folder: {objects:?}"
    );
    let all: Vec<String> = setup
        .counting
        .inner
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .expect("list everything");
    let outside: Vec<&String> = all
        .iter()
        .filter(|key| key.ends_with(".vortex") && !key.starts_with(&setup.data_prefix))
        .collect();
    assert!(
        outside.is_empty(),
        "data files outside the dataset folder: {outside:?}"
    );

    // Reopen from the store alone: a new catalog and a new table over the same objects.
    drop(ctx);
    drop(catalog);
    let reopened: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&setup.store).await);
    let ctx = SessionContext::new();
    let table = Arc::new(
        builder(&setup, reopened, &ctx)
            .open("orders")
            .await
            .expect("reopen the table"),
    );
    // The orphan sweep the open runs lists the data path; wait for it, so only
    // the scan is counted.
    table.wait_for_orphan_sweep().await;
    ctx.register_table("orders", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    setup.counting.watch(&setup.data_prefix);
    assert_eq!(
        count_and_sum(&ctx, "orders").await,
        (500, expected_sum(1, 500))
    );
    assert_eq!(
        setup.counting.lists(),
        0,
        "a scan after reopening listed the data prefix"
    );
}

/// A data file the committed state names but the store lost is an error, never
/// fewer rows.
#[tokio::test]
async fn a_missing_data_file_is_an_error_not_fewer_rows() {
    let (setup, catalog, table, ctx) = create("events").await;
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 2000)",
    )
    .await;
    let victim = data_objects(&setup)
        .await
        .into_iter()
        .find(|key| key.ends_with(".vortex"))
        .expect("a data file");
    setup
        .counting
        .inner
        .delete(&Path::from(victim.as_str()))
        .await
        .expect("delete one data file");

    // Reopen from the store, so nothing this process cached from the write hides
    // the loss, and read every row.
    drop((table, ctx, catalog));
    let reopened: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&setup.store).await);
    let ctx = SessionContext::new();
    let table = Arc::new(
        builder(&setup, reopened, &ctx)
            .open("events")
            .await
            .expect("reopen the table"),
    );
    ctx.register_table("events", table as Arc<dyn TableProvider>)
        .expect("register");
    let result = ctx
        .sql("SELECT id, v FROM events")
        .await
        .expect("plan")
        .collect()
        .await;
    let error = match result {
        Ok(batches) => panic!(
            "a scan over a lost data file returned {} rows instead of failing",
            batches
                .iter()
                .map(arrow::array::RecordBatch::num_rows)
                .sum::<usize>()
        ),
        Err(error) => error,
    };
    let message = error.to_string();
    let object = victim
        .strip_prefix(&format!("{}/", setup.data_prefix))
        .expect("the file is under the data prefix");
    let expected = missing_text("events", "data file", object, &setup.data_url, PARTIAL);
    assert!(
        message.contains(&expected),
        "the error is the missing-data-file text\n expected: {expected}\n got: {message}"
    );
}

/// A data file the committed state names that is shorter than its commit
/// recorded is an error that says it is unreadable, never fewer rows.
#[tokio::test]
async fn a_truncated_data_file_is_an_error_not_fewer_rows() {
    let (setup, catalog, table, ctx) = create("truncated").await;
    run(
        &ctx,
        "INSERT INTO truncated SELECT value AS id, value * 10 AS v FROM generate_series(1, 2000)",
    )
    .await;
    let victim = data_objects(&setup)
        .await
        .into_iter()
        .find(|key| key.ends_with(".vortex"))
        .expect("a data file");
    let location = Path::from(victim.as_str());
    let bytes = setup
        .counting
        .inner
        .get(&location)
        .await
        .expect("read the data file")
        .bytes()
        .await
        .expect("bytes");
    let kept = bytes.len() / 2;
    setup
        .counting
        .inner
        .put(&location, bytes.slice(..kept).into())
        .await
        .expect("truncate the data file");

    drop((table, ctx, catalog));
    let (reopened, reopened_table, ctx) =
        reopen_in(&setup.store, &setup.data_url, "truncated").await;
    setup.counting.forbid(&victim);
    let result = ctx
        .sql("SELECT id, v FROM truncated")
        .await
        .expect("plan")
        .collect()
        .await;
    let error = match result {
        Ok(batches) => panic!(
            "a scan over a truncated data file returned {} rows instead of failing",
            batches
                .iter()
                .map(arrow::array::RecordBatch::num_rows)
                .sum::<usize>()
        ),
        Err(error) => error,
    };
    let message = error.to_string();
    let object = victim
        .strip_prefix(&format!("{}/", setup.data_prefix))
        .expect("the file is under the data prefix");
    let expected = format!(
        "Failed to query dataset 'truncated' (cayenne): data file '{object}' in '{}' is unreadable (it changed after Spice wrote it), so {PARTIAL}. Reload with `acceleration.mode: file_create`. A reload loses rows held only in the acceleration. If you restored in place and verified the files, use `cayenne_integrity_checksums: false` to skip this check. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        setup.data_url
    );
    assert!(
        message.contains(&expected),
        "expected {expected}, got {message}"
    );

    assert_eq!(
        setup.counting.forbidden_hits(),
        1,
        "a 412 must not be retried"
    );

    // Without If-Match the range check must still catch the short read.
    drop((ctx, reopened_table, reopened));
    let ctx = SessionContext::new();
    let config = VortexConfig {
        data_file_digests: false,
        ..vortex_config()
    };
    let table = builder(&setup, Arc::new(open_catalog(&setup.store).await), &ctx)
        .with_context(cayenne::CayenneContext::new(
            &config,
            ctx.runtime_env(),
            "truncated",
        ))
        .open("truncated")
        .await
        .expect("reopen without version checks");
    ctx.register_table("truncated", Arc::new(table))
        .expect("register");
    let message = ctx
        .sql("SELECT id, v FROM truncated")
        .await
        .expect("plan")
        .collect()
        .await
        .expect_err("a short read must still fail")
        .to_string();
    let head = format!(
        "Failed to query dataset 'truncated' (cayenne): data file '{object}' in '{}' is unreadable (it has {kept} bytes, fewer than the ",
        setup.data_url
    );
    let tail = format!(
        " the read needs, so it was truncated), so {PARTIAL}. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    );
    let at = message.find(&head).unwrap_or_else(|| {
        panic!(
            "the error is the unreadable-data-file text\n expected: {head}…{tail}\n got: {message}"
        )
    });
    let rest = &message[at + head.len()..];
    let needed_end = rest.find(&tail).unwrap_or_else(|| {
        panic!(
            "the error is the unreadable-data-file text\n expected: {head}…{tail}\n got: {message}"
        )
    });
    let needed: u64 = rest[..needed_end]
        .parse()
        .unwrap_or_else(|_| panic!("a byte count between the two parts: {message}"));
    assert!(
        needed > u64::try_from(kept).expect("size"),
        "the read needed more than the {kept} bytes left: {message}"
    );
}

/// A deletion vector a dataset in the location still names, missing from the
/// store, fails the dataset's load with the deletion-file text: reading on
/// without it would bring back the rows it deletes.
#[tokio::test]
async fn a_missing_deletion_vector_of_a_placed_dataset_is_an_error() {
    let (setup, catalog, _table, _ctx) = create_with_deletion_vector_objects("unused").await;
    let (data_url, data_prefix, table, ctx) = add_dataset(&setup, &catalog, "keyed", &["id"]).await;
    run(&ctx, "INSERT INTO keyed VALUES (1, 10), (2, 20)").await;
    run(&ctx, "INSERT INTO keyed VALUES (1, 11)").await;
    if std::env::var("C3_DEBUG").is_ok() {
        let stored = catalog.get_table("keyed").await.expect("t");
        eprintln!(
            "DEBUG current={} manifest={:?}",
            stored.current_snapshot_id,
            catalog
                .get_all_snapshot_files(&stored.table_id)
                .await
                .expect("m")
                .iter()
                .map(|f| format!("{}/{}", f.snapshot_id, f.file_path))
                .collect::<Vec<_>>()
        );
        eprintln!(
            "DEBUG protected={:?}",
            catalog
                .get_all_snapshot_sequences(&stored.table_id)
                .await
                .expect("s")
        );
        eprintln!(
            "DEBUG objects={:?}",
            objects_under(&setup, &data_prefix, "").await
        );
        eprintln!(
            "DEBUG inline={:?}",
            catalog.get_inlined_data_count(&stored.table_id).await
        );
    }
    assert_eq!(count_and_sum(&ctx, "keyed").await, (2, 31));
    let vectors = objects_under(&setup, &data_prefix, ".arrow").await;
    let victim = vectors
        .first()
        .expect("the upsert wrote a deletion vector")
        .clone();
    setup
        .counting
        .inner
        .delete(&Path::from(victim.as_str()))
        .await
        .expect("delete the deletion vector");

    drop((table, ctx, catalog));
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&setup.store).await);
    let ctx = SessionContext::new();
    let opened = crate::common::table_builder_on_store(
        Arc::clone(&catalog),
        ctx.runtime_env(),
        ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&setup.store),
        },
    )
    .open("keyed")
    .await;
    let message = match opened {
        Err(error) => error.to_string(),
        Ok(table) => {
            ctx.register_table("keyed", Arc::new(table) as Arc<dyn TableProvider>)
                .expect("register");
            match ctx
                .sql("SELECT id, v FROM keyed")
                .await
                .expect("plan")
                .collect()
                .await
            {
                Ok(batches) => panic!(
                    "a dataset that lost a deletion vector served {} rows",
                    batches
                        .iter()
                        .map(arrow::array::RecordBatch::num_rows)
                        .sum::<usize>()
                ),
                Err(error) => error.to_string(),
            }
        }
    };
    let object = victim
        .strip_prefix(&format!("{data_prefix}/"))
        .expect("the vector is under the data prefix");
    let expected = missing_text(
        "keyed",
        "deletion file",
        object,
        &data_url,
        "the query fails rather than return rows the dataset deleted",
    );
    assert!(
        message.contains(&expected),
        "the error is the missing-deletion-file text\n expected: {expected}\n got: {message}"
    );
}

/// A copy of the location's objects at another prefix, opened there, serves the
/// same rows from its own objects and sends no request to the old prefix: the
/// dataset's table path is recorded relative to the location.
#[tokio::test]
async fn a_copied_location_serves_the_same_rows_from_its_own_objects() {
    let (setup, catalog, table, ctx) = create("orders").await;
    for (first, last) in [(1, 3000), (3001, 5000)] {
        run(
            &ctx,
            &format!("INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"),
        )
        .await;
    }
    let expected = count_and_sum(&ctx, "orders").await;
    assert_eq!(expected, (5000, expected_sum(1, 5000)));
    // The first instance stops before the copy, as a copied location's would.
    table
        .flush_pending_maintenance()
        .await
        .expect("maintenance");
    table.drain_in_flight_maintenance().await.expect("drain");
    drop((table, ctx, catalog));

    let objects: Vec<ObjectMeta> = setup
        .counting
        .inner
        .list(Some(&Path::from("state")))
        .try_collect()
        .await
        .expect("list the location");
    assert_ne!(objects, [] as [ObjectMeta; 0]);
    for meta in &objects {
        let rest = meta
            .location
            .as_ref()
            .strip_prefix("state/")
            .expect("under the location");
        setup
            .counting
            .inner
            .copy(&meta.location, &Path::from(format!("moved/{rest}")))
            .await
            .expect("copy an object");
    }
    setup.counting.forbid("state/");

    let moved = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&setup.store),
        Path::from("moved/cayenne/v1/catalog"),
        "s3://bucket/moved/cayenne/v1",
    )
    .await
    .expect("open the copied catalog");
    moved.init().await.expect("init");
    let moved_url = setup.data_url.replacen("/state/", "/moved/", 1);
    assert_eq!(
        moved.get_table("orders").await.expect("stored table").path,
        moved_url,
        "the table path resolves against the location it was opened at"
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(moved);
    let ctx = SessionContext::new();
    let table = Arc::new(
        crate::common::table_builder_on_store(
            catalog,
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&moved_url).expect("data url"),
                store: Arc::clone(&setup.store),
            },
        )
        .open("orders")
        .await
        .expect("open the copied table"),
    );
    ctx.register_table("orders", table as Arc<dyn TableProvider>)
        .expect("register");
    assert_eq!(count_and_sum(&ctx, "orders").await, expected);
    run(
        &ctx,
        "INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series(5001, 6000)",
    )
    .await;
    assert_eq!(
        count_and_sum(&ctx, "orders").await,
        (6000, expected_sum(1, 6000))
    );
    assert_eq!(
        setup.counting.forbidden_hits(),
        0,
        "the copied location sent requests to the old one"
    );
}

/// A file planted in a placed dataset's live snapshot directory, named by no
/// commit, is never read: an empty committed file set scans as empty, and
/// neither the post-write manifest rebuild nor a reopen adopts the file.
#[tokio::test]
async fn a_planted_file_is_never_adopted_by_a_placed_dataset() {
    const ORPHAN_FIRST: i64 = 1_000_001;
    let (setup, catalog, table, ctx) = create("victim").await;
    let (_, donor_prefix, _donor, donor_ctx) = add_dataset(&setup, &catalog, "donor", &[]).await;
    run(
        &donor_ctx,
        &format!("INSERT INTO donor SELECT value AS id, value * 10 AS v FROM generate_series({ORPHAN_FIRST}, {})", ORPHAN_FIRST + 999),
    )
    .await;
    let donor_file = objects_under(&setup, &donor_prefix, ".vortex").await;
    let donor_file = donor_file.first().expect("the donor wrote a data file");
    let bytes = setup
        .counting
        .inner
        .get(&Path::from(donor_file.as_str()))
        .await
        .expect("read the donor file")
        .bytes()
        .await
        .expect("bytes");
    let stored = catalog.get_table("victim").await.expect("stored table");
    let orphan = format!("orphan-{}.vortex", uuid::Uuid::now_v7().simple());
    setup
        .counting
        .inner
        .put(
            &Path::from(format!(
                "{}/{}/{}/{orphan}",
                setup.data_prefix, stored.table_id, stored.current_snapshot_id
            )),
            bytes.into(),
        )
        .await
        .expect("plant a file");
    let orphan_rows = |ctx: SessionContext| async move {
        let batches = ctx
            .sql(&format!(
                "SELECT count(*) FROM victim WHERE id >= {ORPHAN_FIRST}"
            ))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute");
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count")
            .value(0)
    };
    let manifest_names = |catalog: Arc<dyn MetadataCatalog>, table_id: String| async move {
        catalog
            .get_all_snapshot_files(&table_id)
            .await
            .expect("manifest")
            .into_iter()
            .map(|file| file.file_path)
            .collect::<Vec<_>>()
    };

    // An empty committed file set scans as empty, without listing.
    setup.counting.watch(&setup.data_prefix);
    assert_eq!(
        count_and_sum(&ctx, "victim").await,
        (0, 0),
        "empty committed file set"
    );
    assert_eq!(
        setup.counting.lists(),
        0,
        "the scan of an empty committed file set listed"
    );

    // A write, then its post-write maintenance: the manifest names only the write's files.
    run(
        &ctx,
        "INSERT INTO victim SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    table
        .flush_pending_maintenance()
        .await
        .expect("maintenance");
    table.drain_in_flight_maintenance().await.expect("drain");
    assert_eq!(
        count_and_sum(&ctx, "victim").await,
        (1000, expected_sum(1, 1000))
    );
    assert_eq!(orphan_rows(ctx.clone()).await, 0, "after a write");
    assert!(
        !manifest_names(Arc::clone(&catalog), stored.table_id.clone())
            .await
            .contains(&orphan),
        "the post-write maintenance adopted the planted file"
    );

    // A reopen, then the committed file set emptied: the open adopts nothing, and
    // the empty set scans as empty rather than falling back to the directory.
    drop((table, ctx, catalog));
    let (catalog, table, ctx) = reopen_in(&setup.store, &setup.data_url, "victim").await;
    assert_eq!(
        count_and_sum(&ctx, "victim").await,
        (1000, expected_sum(1, 1000))
    );
    assert!(
        !manifest_names(Arc::clone(&catalog), stored.table_id.clone())
            .await
            .contains(&orphan)
    );
    catalog
        .clear_snapshot_files_except(&stored.table_id, "no-such-snapshot")
        .await
        .expect("empty the committed file set");
    drop((table, ctx, catalog));
    let (catalog, _table, ctx) = reopen_in(&setup.store, &setup.data_url, "victim").await;
    setup.counting.watch(&setup.data_prefix);
    assert_eq!(
        count_and_sum(&ctx, "victim").await,
        (0, 0),
        "an empty committed file set after a reopen scans as empty"
    );
    assert_eq!(setup.counting.lists(), 0, "the scan listed the data prefix");
    assert!(
        manifest_names(catalog, stored.table_id.clone())
            .await
            .is_empty(),
        "the reopen backfilled the manifest from a listing"
    );
}

/// A write whose files fail to reach their snapshot is not visible, and after a
/// reopen it is all there or not there at all, never part of it. Its files are
/// written once at their final keys, so the failure is the upload's.
#[tokio::test]
async fn a_failed_upload_is_invisible_and_resolves_all_or_nothing() {
    let (setup, catalog, table, ctx) = create("ledger").await;
    run(
        &ctx,
        "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    assert_eq!(
        count_and_sum(&ctx, "ledger").await,
        (1000, expected_sum(1, 1000))
    );

    // The next write's data file uploads fail before I/O.
    for op in [Op::Put, Op::MultipartComplete] {
        let data_prefix = setup.data_prefix.clone();
        setup.faults.arm(
            op,
            move |path: &Path| {
                path.as_ref().starts_with(&data_prefix) && path.as_ref().ends_with(".vortex")
            },
            Fault::Fail,
        );
    }
    let failed = ctx
        .sql("INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1001, 3000)")
        .await
        .expect("plan")
        .collect()
        .await;
    assert!(
        failed.is_err(),
        "the write whose upload failed reports an error"
    );
    let refused: Vec<String> = setup
        .faults
        .blocked()
        .into_iter()
        .map(|(path, _, _)| path.to_string())
        .collect();
    assert!(
        refused.iter().any(|path| path.ends_with(".vortex")),
        "the refused request is a data file's single PUT: {refused:?}"
    );
    assert_eq!(
        count_and_sum(&ctx, "ledger").await,
        (1000, expected_sum(1, 1000)),
        "none of the failed write's rows are visible"
    );

    drop((table, ctx, catalog));
    let reopened: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&setup.store).await);
    let ctx = SessionContext::new();
    let table = Arc::new(
        builder(&setup, reopened, &ctx)
            .open("ledger")
            .await
            .expect("reopen the table"),
    );
    ctx.register_table("ledger", table as Arc<dyn TableProvider>)
        .expect("register");
    let after = count_and_sum(&ctx, "ledger").await;
    assert!(
        after == (1000, expected_sum(1, 1000)) || after == (3000, expected_sum(1, 3000)),
        "after a reopen the failed write is all there or not at all: {after:?}"
    );
    eprintln!("a_failed_upload: after reopen {after:?}");
}

/// A small write to a remote store sends each data file as one PUT and no
/// multipart request, and every data file stored is one of those PUTs.
#[tokio::test]
async fn a_small_write_uploads_each_data_file_in_one_put() {
    let (setup, _catalog, _table, ctx) = create("puts").await;
    let before = setup.faults.log().len();
    run(
        &ctx,
        "INSERT INTO puts SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    assert_eq!(
        count_and_sum(&ctx, "puts").await,
        (1000, expected_sum(1, 1000))
    );

    // Listed before the log is read, so every stored file's upload is in the log.
    let stored = objects_under(&setup, &setup.data_prefix, ".vortex").await;
    assert_ne!(stored, Vec::<String>::new(), "the write stored data files");
    let log = setup.faults.log();
    let data_writes: Vec<(Op, String)> = log[before..]
        .iter()
        .filter(|request| {
            request.path.as_ref().starts_with(&setup.data_prefix)
                && request.path.as_ref().ends_with(".vortex")
                && matches!(
                    request.op,
                    Op::Put
                        | Op::Create
                        | Op::Cas
                        | Op::MultipartBegin
                        | Op::MultipartPart
                        | Op::MultipartComplete
                )
        })
        .map(|request| (request.op, request.path.to_string()))
        .collect();
    assert_ne!(data_writes, Vec::new(), "the write uploaded data files");
    assert!(
        data_writes.iter().all(|(op, _)| *op == Op::Put),
        "each data file is one PUT: {data_writes:?}"
    );
    let mut put_paths: Vec<&String> = data_writes.iter().map(|(_, path)| path).collect();
    put_paths.sort();
    let unique = put_paths.len();
    put_paths.dedup();
    assert_eq!(
        unique,
        put_paths.len(),
        "no data file is PUT twice: {put_paths:?}"
    );
    let not_put: Vec<&String> = stored
        .iter()
        .filter(|path| !put_paths.contains(path))
        .collect();
    assert_eq!(
        not_put,
        Vec::<&String>::new(),
        "every stored data file is one of the PUTs: {put_paths:?}"
    );
}

/// A dataset in a local (`file://`) state location keeps multipart uploads:
/// the single PUT saves a network round trip, which a local directory doesn't pay.
#[tokio::test]
async fn a_small_write_in_a_local_location_uploads_data_files_in_multipart() {
    let (setup, _catalog, _table, ctx) =
        create_in("local_puts", &[], None, vortex_config(), "file://").await;
    let before = setup.faults.log().len();
    run(
        &ctx,
        "INSERT INTO local_puts SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    assert_eq!(
        count_and_sum(&ctx, "local_puts").await,
        (1000, expected_sum(1, 1000))
    );

    let stored = objects_under(&setup, &setup.data_prefix, ".vortex").await;
    assert_ne!(stored, Vec::<String>::new(), "the write stored data files");
    let log = setup.faults.log();
    let mut completed: Vec<String> = Vec::new();
    for request in &log[before..] {
        let path = request.path.as_ref();
        if !(path.starts_with(&setup.data_prefix) && path.ends_with(".vortex")) {
            continue;
        }
        assert_ne!(
            request.op,
            Op::Put,
            "a local data file is not one PUT: {path}"
        );
        if request.op == Op::MultipartComplete {
            completed.push(path.to_string());
        }
    }
    completed.sort();
    let mut stored = stored;
    stored.sort();
    assert_eq!(
        completed, stored,
        "every stored data file completed a multipart upload"
    );
}

/// Whether `key` is a deletion vector (`….arrow`).
fn is_deletion_vector(key: &str) -> bool {
    std::path::Path::new(key)
        .extension()
        .is_some_and(|extension| extension == "arrow")
}

/// What a reclaim of orphaned deletion vectors leaves when every object delete
/// fails: the deletion-vector rows the catalog still names, and the `.arrow`
/// objects in storage, before and after.
struct SweepOutcome {
    rows_before: usize,
    rows_after: usize,
    objects_before: usize,
    objects_after: usize,
}

/// 26 upserts of one key on a key-delete table (25 deletion vectors), a
/// merge of its protected snapshots that leaves the vectors orphaned, then the
/// orphaned-deletion-vector reclaim with every `.arrow` delete failing.
async fn sweep_with_failing_deletes(
    catalog: Arc<dyn MetadataCatalog>,
    faults: &Arc<FaultStore>,
    store: Arc<dyn ObjectStore>,
    base_path: &str,
    name: &str,
) -> SweepOutcome {
    use cayenne::CayenneContext;
    let parked = VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        deletion_mode: cayenne::metadata::DeletionMode::Key,
        compaction_trigger_files: 1_000_000,
        compaction_trigger_protected_snapshots: 1_000_000,
        compaction_trigger_snapshot_age_ms: 0,
        compaction_background_interval_ms: 0,
        ..VortexConfig::default()
    };
    let config = ObjectStoreConfig {
        url: url::Url::parse(base_path).expect("data url"),
        store: Arc::clone(&store),
    };
    let ctx = SessionContext::new();
    let table = crate::common::table_builder_on_store(
        Arc::clone(&catalog),
        ctx.runtime_env(),
        config.clone(),
    )
    .with_inline_deletion_vectors(InlineDeletionVectors::Never)
    .create(CreateTableOptions {
        table_name: name.to_string(),
        schema: schema(),
        primary_key: vec!["id".to_string()],
        on_conflict: Some(
            datafusion_table_providers::util::on_conflict::OnConflict::Upsert(
                datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
                    "id".to_string(),
                ]),
            ),
        ),
        base_path: base_path.to_string(),
        partition_column: None,
        vortex_config: parked.clone(),
    })
    .await
    .expect("create the table");
    let table = Arc::new(table);
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    for value in 0..26 {
        run(&ctx, &format!("INSERT INTO {name} VALUES (1, {value})")).await;
    }
    table
        .flush_pending_maintenance()
        .await
        .expect("maintenance");
    table.drain_in_flight_maintenance().await.expect("drain");
    let table_id = table.table_id().to_string();
    drop((table, ctx));

    let merging = VortexConfig {
        compaction_trigger_protected_snapshots: VortexConfig::default()
            .compaction_trigger_protected_snapshots,
        ..parked
    };
    let ctx = SessionContext::new();
    let table = Arc::new(
        crate::common::table_builder_on_store(Arc::clone(&catalog), ctx.runtime_env(), config)
            .with_context(CayenneContext::new(&merging, ctx.runtime_env(), name))
            .with_inline_deletion_vectors(InlineDeletionVectors::Never)
            .open(name)
            .await
            .expect("reopen the table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    table.drain_in_flight_maintenance().await.expect("drain");
    let arrow_objects = |store: Arc<dyn ObjectStore>| async move {
        store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list")
            .into_iter()
            .filter(|meta| is_deletion_vector(meta.location.as_ref()))
            .count()
    };
    let rows_before = catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("deletion vectors")
        .len();
    let objects_before = arrow_objects(Arc::clone(&store)).await;

    faults.fail_while(Op::Delete, |path: &Path| is_deletion_vector(path.as_ref()));
    assert!(
        table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge"),
        "the protected-snapshot merge commits"
    );
    table.drain_orphan_dv_sweep(1).await;
    table.drain_in_flight_maintenance().await.expect("drain");
    let rows_after = catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("deletion vectors")
        .len();
    let objects_after = arrow_objects(Arc::clone(&store)).await;
    faults.clear_rules();
    assert_eq!(
        count_and_sum(&ctx, name).await,
        (1, 25),
        "rows after the reclaim"
    );
    SweepOutcome {
        rows_before,
        rows_after,
        objects_before,
        objects_after,
    }
}

/// A dataset in the location removes an orphaned deletion vector's row before
/// its object: when the object delete fails the row is gone and the object is
/// left for later reclamation, and a reopen does not miss it.
#[tokio::test]
async fn a_placed_dataset_reclaims_orphaned_deletion_vectors_rows_first() {
    let (setup, catalog, _table, _ctx) = create("unused").await;
    let datasets = catalog_datasets_prefix(&setup.data_prefix);
    let data_url = format!(
        "s3://bucket/{datasets}/{}/data",
        new_dataset_folder("swept")
    );
    let outcome = sweep_with_failing_deletes(
        Arc::clone(&catalog),
        &setup.faults,
        Arc::clone(&setup.store),
        &data_url,
        "swept",
    )
    .await;
    assert!(
        outcome.rows_before >= 25,
        "the upserts wrote deletion vectors: {}",
        outcome.rows_before
    );
    assert_eq!(outcome.objects_before, outcome.rows_before);
    assert_eq!(
        outcome.rows_after, 0,
        "the reclaim removed every orphaned row although no object delete succeeded"
    );
    assert_eq!(
        outcome.objects_after, outcome.objects_before,
        "no object was deleted, so all are left"
    );
    drop(catalog);
    let (_catalog, _table, ctx) = reopen_in(&setup.store, &data_url, "swept").await;
    assert_eq!(
        count_and_sum(&ctx, "swept").await,
        (1, 25),
        "rows after a reopen"
    );
}

/// A placed dataset that holds its rows inline in the metastore flushes them to
/// a data file it records in its committed file set, so the rows stay visible,
/// with or without a primary key, and after a restart.
#[tokio::test]
async fn an_inline_flush_of_a_placed_dataset_keeps_its_rows() {
    for keyed in [false, true] {
        let (setup, catalog, _table, _ctx) = create("anchor").await;
        let name = if keyed {
            "inline_keyed"
        } else {
            "inline_plain"
        };
        let datasets = catalog_datasets_prefix(&setup.data_prefix);
        let data_url = format!("s3://bucket/{datasets}/{}/data", new_dataset_folder(name));
        let ctx = SessionContext::new();
        let keys: Vec<String> = if keyed {
            vec!["id".to_string()]
        } else {
            Vec::new()
        };
        let table = Arc::new(
            crate::common::table_builder_on_store(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                ObjectStoreConfig {
                    url: url::Url::parse(&data_url).expect("data url"),
                    store: Arc::clone(&setup.store),
                },
            )
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: keys.clone(),
                on_conflict: keyed.then(|| {
                    datafusion_table_providers::util::on_conflict::OnConflict::Upsert(
                        datafusion_table_providers::util::column_reference::ColumnReference::new(
                            keys.clone(),
                        ),
                    )
                }),
                base_path: data_url.clone(),
                partition_column: None,
                // Small writes stay inline in the metastore until a flush.
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("create the table"),
        );
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        run(
            &ctx,
            &format!("INSERT INTO {name} SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)"),
        )
        .await;
        assert_eq!(
            count_and_sum(&ctx, name).await,
            (100, expected_sum(1, 100)),
            "keyed={keyed}: before the flush"
        );
        let flushed = table
            .checkpoint_inlined_data()
            .await
            .expect("flush the inline rows");
        assert_eq!(
            flushed, 100,
            "keyed={keyed}: the flush wrote every inline row to a file"
        );
        assert_eq!(
            count_and_sum(&ctx, name).await,
            (100, expected_sum(1, 100)),
            "keyed={keyed}: the flushed rows are visible"
        );
        table.drain_in_flight_maintenance().await.expect("drain");
        drop((table, ctx, catalog));
        let (_catalog, _table, ctx) = reopen_in(&setup.store, &data_url, name).await;
        assert_eq!(
            count_and_sum(&ctx, name).await,
            (100, expected_sum(1, 100)),
            "keyed={keyed}: the flushed rows are visible after a restart"
        );
    }
}
// ---------------------------------------------------------------------------
// Keyed tables, change streams and store latency
// ---------------------------------------------------------------------------

/// A slot advancer that acknowledges nothing: what the runtime installs once a
/// replayable change stream feeds a `cdc_durability: memory` table, so applies are
/// absorbed by the RAM tier and made durable by seals and checkpoints.
struct NoopSlotAdvancer;

#[async_trait]
impl cayenne::SlotAdvancer for NoopSlotAdvancer {
    async fn on_checkpoint_durable(&self, _durable_epoch: u64) {}
}

/// A store of its own, a catalog in it and a data folder for one keyed table.
struct KeyedSetup {
    /// The bottom store: an in-memory bucket.
    bucket: Arc<InMemory>,
    data_url: String,
    data_prefix: String,
    /// Whether the table carries small deletion vectors inline in the record
    /// or always as objects.
    deletion_vectors: InlineDeletionVectors,
}

impl KeyedSetup {
    async fn new(name: &str) -> (Self, ObjectNativeCatalog) {
        Self::new_with_deletion_vectors(name, InlineDeletionVectors::default()).await
    }

    /// [`Self::new`] for a table whose deletion vectors are always objects.
    async fn new_with_deletion_vector_objects(name: &str) -> (Self, ObjectNativeCatalog) {
        Self::new_with_deletion_vectors(name, InlineDeletionVectors::Never).await
    }

    async fn new_with_deletion_vectors(
        name: &str,
        deletion_vectors: InlineDeletionVectors,
    ) -> (Self, ObjectNativeCatalog) {
        let bucket = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::clone(&bucket) as Arc<dyn ObjectStore>;
        let catalog = open_catalog(&store).await;
        let folder = new_dataset_folder(name);
        let data_prefix = format!("{}/{folder}/data", catalog.datasets_prefix());
        (
            Self {
                bucket,
                data_url: format!("s3://bucket/{data_prefix}"),
                data_prefix,
                deletion_vectors,
            },
            catalog,
        )
    }

    /// Reads the data path `table` was created at.
    fn created(&mut self, table: &CayenneTableProvider) {
        self.data_url = table.table_path_str().to_string();
        self.data_prefix = crate::common::data_prefix_in("s3://bucket", table);
    }

    /// The bucket, or the bucket behind `latency` for every request.
    fn store(&self, latency: Option<Duration>) -> Arc<dyn ObjectStore> {
        let bucket: Arc<dyn ObjectStore> = Arc::clone(&self.bucket) as Arc<dyn ObjectStore>;
        match latency {
            None => bucket,
            Some(delay) => Arc::new(LatencyStore::new(
                bucket,
                LatencyProfile::uniform(Delay::new(delay, delay)),
                0x16132,
            )),
        }
    }

    fn builder(
        &self,
        store: &Arc<dyn ObjectStore>,
        catalog: Arc<dyn MetadataCatalog>,
        ctx: &SessionContext,
    ) -> CayenneTableProviderBuilder {
        crate::common::table_builder_on_store(
            catalog,
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&self.data_url).expect("data url"),
                store: Arc::clone(store),
            },
        )
        .with_inline_deletion_vectors(self.deletion_vectors)
    }

    async fn create(
        &mut self,
        name: &str,
        store: &Arc<dyn ObjectStore>,
        catalog: Arc<dyn MetadataCatalog>,
        vortex_config: VortexConfig,
    ) -> (Arc<CayenneTableProvider>, SessionContext) {
        let ctx = SessionContext::new();
        let table = Arc::new(
            self.builder(store, catalog, &ctx)
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    primary_key: vec!["id".to_string()],
                    on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                        "id".to_string(),
                    ]))),
                    base_path: self.data_url.clone(),
                    partition_column: None,
                    vortex_config,
                })
                .await
                .expect("create the keyed table"),
        );
        self.created(&table);
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        (table, ctx)
    }

    /// A new catalog and table over the store alone, as after losing the disk.
    async fn reopen(
        &self,
        name: &str,
        store: &Arc<dyn ObjectStore>,
    ) -> (Arc<CayenneTableProvider>, SessionContext, Duration) {
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(store).await);
        let ctx = SessionContext::new();
        let started = Instant::now();
        let table = Arc::new(
            self.builder(store, catalog, &ctx)
                .open(name)
                .await
                .expect("reopen the keyed table"),
        );
        let elapsed = started.elapsed();
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        (table, ctx, elapsed)
    }

    async fn objects_ending_with(&self, suffix: &str) -> Vec<String> {
        self.bucket
            .list(Some(&Path::from(self.data_prefix.as_str())))
            .map_ok(|meta| meta.location.to_string())
            .try_filter(|key| futures::future::ready(key.ends_with(suffix)))
            .try_collect()
            .await
            .expect("list data objects")
    }
}

/// Whether `key` ends in one of `extensions`.
fn has_extension(key: &str, extensions: &[&str]) -> bool {
    std::path::Path::new(key)
        .extension()
        .is_some_and(|extension| {
            extensions
                .iter()
                .any(|wanted| extension.eq_ignore_ascii_case(wanted))
        })
}

/// Change-stream settings with every automatic seal, checkpoint and compaction
/// off, so a test drives each one.
fn cdc_config(durability: CdcDurability) -> VortexConfig {
    VortexConfig {
        cdc_durability: durability,
        deletion_mode: DeletionMode::Key,
        cdc_mem_tier_shards: 1,
        cdc_mem_tier_max_age_ms: 0,
        cdc_mem_tier_checkpoint_interval_ms: 0,
        cdc_mem_tier_seal_age_ms: 0,
        cdc_mem_tier_max_bytes: 0,
        compaction_background_interval_ms: 0,
        inline_max_rows: 0,
        inline_max_bytes: 0,
        ..VortexConfig::default()
    }
}

fn rows_batch(rows: &[(i64, i64)]) -> arrow::array::RecordBatch {
    arrow::array::RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("rows batch")
}

/// Apply one source transaction's upserts the way the change sink does.
async fn cdc_upsert(table: &Arc<CayenneTableProvider>, rows: &[(i64, i64)]) {
    let batch = rows_batch(rows);
    let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter([Ok(batch)]),
        ),
    );
    let ctx = SessionContext::new();
    let write = table
        .write_cdc_append_stream(stream, &ctx.task_ctx())
        .await
        .expect("apply upserts");
    write.finish().await.expect("finish upserts");
}

/// Apply one source transaction's deletes the way the change sink does: into the
/// RAM tier when it takes them, else as a key delete.
async fn cdc_delete(table: &Arc<CayenneTableProvider>, ids: &[i64]) {
    if table.has_slot_advancer() && table.supports_in_memory_cdc_deletes() {
        let keys = rows_batch(&ids.iter().map(|id| (*id, 0)).collect::<Vec<_>>());
        if table
            .write_cdc_delete_keys_in_memory(&keys)
            .await
            .expect("absorb deletes")
            .is_some()
        {
            return;
        }
    }
    let filter = ids
        .iter()
        .map(|id| col("id").eq(lit(*id)))
        .reduce(datafusion::logical_expr::Expr::or)
        .expect("at least one id");
    assert!(
        table
            .delete_from_cdc_fast(std::slice::from_ref(&filter))
            .await
            .expect("key delete")
            .is_some(),
        "the key delete path handles a keyed table"
    );
}

async fn sorted_rows(ctx: &SessionContext, name: &str) -> Vec<(i64, i64)> {
    let batches = ctx
        .sql(&format!("SELECT id, v FROM {name} ORDER BY id"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("v");
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), values.value(row)));
        }
    }
    rows
}

/// A change stream into a dataset whose data is in the location: upserts, deletes,
/// and a delete then re-insert of the same key across sequences, seals and
/// checkpoints. Every object is under the dataset folder, and a new catalog and
/// table over the store alone (the working directory lost) serve exactly the
/// acknowledged rows, with no reload.
async fn change_stream_reopens_from_the_store_alone(durability: CdcDurability) {
    let name = "cdc_orders";
    let (mut setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let (table, ctx) = setup
        .create(name, &store, catalog, cdc_config(durability))
        .await;
    if durability == CdcDurability::Memory {
        table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    }
    let mut model: std::collections::BTreeMap<i64, i64> = std::collections::BTreeMap::new();

    // Seed a durable corpus, so later tombstones hide rows in data files.
    let seed: Vec<(i64, i64)> = (1..=200).map(|id| (id, id * 10)).collect();
    cdc_upsert(&table, &seed).await;
    model.extend(seed.iter().copied());
    if durability == CdcDurability::Memory {
        table
            .checkpoint_mem_tier()
            .await
            .expect("checkpoint the seed");
    }

    for round in 0..3_i64 {
        for step in 0..10_i64 {
            let id = 1 + round * 40 + step * 3;
            cdc_upsert(
                &table,
                &[(id, id * 10 + round + 1), (1000 + round * 10 + step, step)],
            )
            .await;
            model.insert(id, id * 10 + round + 1);
            model.insert(1000 + round * 10 + step, step);
            cdc_delete(&table, &[id + 1]).await;
            model.remove(&(id + 1));
        }
        // The same key deleted, then re-inserted in a later transaction, then
        // deleted and re-inserted again across this round's seal or checkpoint.
        cdc_delete(&table, &[150]).await;
        model.remove(&150);
        cdc_upsert(&table, &[(150, 1_500 + round)]).await;
        model.insert(150, 1_500 + round);
        if durability == CdcDurability::Memory {
            if round % 2 == 0 {
                table.seal_mem_tier_durable().await.expect("seal");
            } else {
                table.checkpoint_mem_tier().await.expect("checkpoint");
            }
        }
        assert_eq!(
            sorted_rows(&ctx, name).await,
            model.iter().map(|(k, v)| (*k, *v)).collect::<Vec<_>>(),
            "rows after round {round}"
        );
    }
    if durability == CdcDurability::Memory {
        table.seal_mem_tier_durable().await.expect("final seal");
    }

    let outside: Vec<String> = setup
        .bucket
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_filter(|key| {
            futures::future::ready(
                has_extension(key, &["vortex", "arrow"]) && !key.starts_with(&setup.data_prefix),
            )
        })
        .try_collect()
        .await
        .expect("list the bucket");
    assert!(
        outside.is_empty(),
        "data or deletion objects outside the dataset folder: {outside:?}"
    );
    assert!(
        !setup.objects_ending_with(".vortex").await.is_empty(),
        "the rows are data files in the dataset folder"
    );
    if durability == CdcDurability::Memory {
        // Seals and checkpoints write the tier's tombstones as deletion vectors
        // (a durable apply's may already be folded by compaction on write).
        assert!(
            !setup.objects_ending_with(".arrow").await.is_empty(),
            "the deletes are deletion vectors in the dataset folder"
        );
    }

    table.quiesce().await;
    drop((table, ctx));
    let (_table, ctx, _) = setup.reopen(name, &store).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        model.iter().map(|(k, v)| (*k, *v)).collect::<Vec<_>>(),
        "rows after a reopen from the store alone"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_memory_tier_change_stream_reopens_from_the_store_alone() {
    change_stream_reopens_from_the_store_alone(CdcDurability::Memory).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_durability_change_stream_reopens_from_the_store_alone() {
    change_stream_reopens_from_the_store_alone(CdcDurability::File).await;
}

/// The rows held inline, summed over the catalog's inline entries.
async fn inline_row_count(catalog: &Arc<dyn MetadataCatalog>, table_id: &str) -> i64 {
    catalog
        .get_inlined_data(table_id)
        .await
        .expect("read the inline entries")
        .iter()
        .map(|entry| entry.record_count)
        .sum()
}

/// Delete `ids` the way the change sink does for a single-column key: one
/// `IN` list, whose keys the delete names in its key vectors.
async fn cdc_delete_key_list(table: &Arc<CayenneTableProvider>, ids: &[i64]) {
    let filter = col("id").in_list(ids.iter().map(|id| lit(*id)).collect(), false);
    assert!(
        table
            .delete_from_cdc_fast(std::slice::from_ref(&filter))
            .await
            .expect("key delete")
            .is_some(),
        "the key delete path handles a keyed table"
    );
}

/// A change stream's key-list delete leaves the inline entries as they were: its
/// key vectors hide the deleted keys' inline rows (#17073). The rows stay hidden
/// in the cached inline view that scans read, after a later append extends that
/// view, after the orphaned-vector sweep runs with a data file newer than the
/// vectors, through a reopen from the store alone, and once a flush writes the
/// inline rows into a data file. Expected rows come from a model of the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_list_delete_hides_inline_rows_without_rewriting_them() {
    let name = "cdc_inline_key_deletes";
    let (mut setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let config = VortexConfig {
        inline_max_rows: 100,
        inline_max_bytes: 1 << 20,
        inline_flush_max_rows: i64::MAX,
        inline_flush_max_segments: i64::MAX,
        inline_flush_max_bytes: i64::MAX,
        ..cdc_config(CdcDurability::File)
    };
    let (table, ctx) = setup
        .create(name, &store, Arc::clone(&catalog), config)
        .await;
    let table_id = table.table_id().to_string();
    let mut model: std::collections::BTreeMap<i64, i64> = std::collections::BTreeMap::new();
    let expected = |model: &std::collections::BTreeMap<i64, i64>| {
        model.iter().map(|(k, v)| (*k, *v)).collect::<Vec<_>>()
    };

    // Four source transactions, each an inline entry.
    for entry in 0..4_i64 {
        let rows: Vec<(i64, i64)> = (1..=25).map(|i| (entry * 25 + i, i)).collect();
        cdc_upsert(&table, &rows).await;
        model.extend(rows);
    }
    assert_eq!(
        inline_row_count(&catalog, &table_id).await,
        100,
        "the rows are inline"
    );
    // Read once, so the delete must take its rows out of a cached inline view.
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "seeded rows"
    );

    // Keys from three of the entries, and one no row holds.
    let deleted = [3, 30, 31, 77, 100, 5_000];
    cdc_delete_key_list(&table, &deleted).await;
    for id in deleted {
        model.remove(&id);
    }
    assert_eq!(
        inline_row_count(&catalog, &table_id).await,
        100,
        "the delete left the inline entries as they were"
    );
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after the delete"
    );

    // An append extends the cached view: deleted rows stay hidden, and a deleted
    // key written again is visible.
    cdc_upsert(&table, &[(30, -30), (200, 2)]).await;
    model.insert(30, -30);
    model.insert(200, 2);
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after an append"
    );

    // A write too large to inline is a data file newer than the delete's
    // vectors, so only the inline rows they hide keep them from the sweep.
    let vortex_before = setup.objects_ending_with(".vortex").await.len();
    let large: Vec<(i64, i64)> = (10_000..10_500).map(|id| (id, id)).collect();
    cdc_upsert(&table, &large).await;
    model.extend(large);
    assert!(
        setup.objects_ending_with(".vortex").await.len() > vortex_before,
        "the large write is a data file"
    );
    table.drain_orphan_dv_sweep(0).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after the sweep"
    );

    table.quiesce().await;
    drop((table, ctx));
    let (table, ctx, _) = setup.reopen(name, &store).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after a reopen from the store alone"
    );

    table
        .checkpoint_inlined_data()
        .await
        .expect("flush the inline rows");
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after the flush"
    );
    table.quiesce().await;
    drop((table, ctx));
    let (_table, ctx, _) = setup.reopen(name, &store).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after the flush and a reopen"
    );
}

/// A seq-prefix bake after a change stream's key-list delete keeps the deleted
/// keys' inline rows hidden: it prunes no tombstone at or above the oldest
/// inline row, since the inline entries still hold the rows those tombstones
/// hide (#17073). Expected rows come from a model of the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_keeps_the_key_deletes_that_hide_inline_rows() {
    let name = "cdc_inline_key_deletes_bake";
    let (mut setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let config = VortexConfig {
        inline_max_rows: 100,
        inline_max_bytes: 1 << 20,
        inline_flush_max_rows: i64::MAX,
        inline_flush_max_segments: i64::MAX,
        inline_flush_max_bytes: i64::MAX,
        ..cdc_config(CdcDurability::File)
    };
    let (table, ctx) = setup
        .create(name, &store, Arc::clone(&catalog), config)
        .await;
    let table_id = table.table_id().to_string();
    let mut model: std::collections::BTreeMap<i64, i64> = std::collections::BTreeMap::new();
    let expected = |model: &std::collections::BTreeMap<i64, i64>| {
        model.iter().map(|(k, v)| (*k, *v)).collect::<Vec<_>>()
    };

    for entry in 0..2_i64 {
        let rows: Vec<(i64, i64)> = (1..=25).map(|i| (entry * 25 + i, i)).collect();
        cdc_upsert(&table, &rows).await;
        model.extend(rows);
    }
    let deleted = [3, 30, 31];
    cdc_delete_key_list(&table, &deleted).await;
    for id in deleted {
        model.remove(&id);
    }
    assert_eq!(
        inline_row_count(&catalog, &table_id).await,
        50,
        "the delete left the inline entries as they were"
    );

    // Writes too large to inline, each a data file in its own protected
    // snapshot newer than the delete, so the bake's cutoff passes the delete.
    for batch in 0..8_i64 {
        let rows: Vec<(i64, i64)> = (0..500)
            .map(|i| (10_000 + batch * 1_000 + i, batch))
            .collect();
        cdc_upsert(&table, &rows).await;
        model.extend(rows);
    }

    // The first read is after the bake, so the inline view is built against
    // the deletion index the bake pruned.
    assert!(
        table
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("bake"),
        "the bake commits with this many protected snapshots"
    );
    assert_eq!(
        inline_row_count(&catalog, &table_id).await,
        50,
        "the bake leaves the inline rows inline"
    );
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after the bake"
    );
    table.drain_orphan_dv_sweep(0).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after the bake and the sweep"
    );

    table.quiesce().await;
    drop((table, ctx));
    let (_table, ctx, _) = setup.reopen(name, &store).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected(&model),
        "rows after a reopen from the store alone"
    );
}

/// The rows a `DELETE FROM {name} WHERE id = {id}` statement reports deleting.
async fn sql_delete_count(ctx: &SessionContext, name: &str, id: i64) -> u64 {
    let batches = ctx
        .sql(&format!("DELETE FROM {name} WHERE id = {id}"))
        .await
        .expect("plan the delete")
        .collect()
        .await
        .expect("execute the delete");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .expect("count")
        .value(0)
}

/// In one change-stream burst's same-record scope, a key-list delete that left
/// the inline entries as they were is seen as applied by the scope's later
/// writes: a later `DELETE` of a key it removed deletes nothing, while one of a
/// live key deletes it (#17073). The expected counts are the serial order of the
/// statements.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scope_reads_its_key_list_delete_of_inline_rows_as_applied() {
    let name = "cdc_inline_scope_deletes";
    let (mut setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let config = VortexConfig {
        inline_max_rows: 100,
        inline_max_bytes: 1 << 20,
        inline_flush_max_rows: i64::MAX,
        inline_flush_max_segments: i64::MAX,
        inline_flush_max_bytes: i64::MAX,
        ..cdc_config(CdcDurability::File)
    };
    let (table, ctx) = setup
        .create(name, &store, Arc::clone(&catalog), config)
        .await;
    let table_id = table.table_id().to_string();
    cdc_upsert(&table, &[(1, 10), (2, 20), (3, 30)]).await;

    let (counts, after_commit) = cayenne::catalog::with_same_record_commits(async {
        cdc_delete_key_list(&table, &[1]).await;
        assert_eq!(
            inline_row_count(&catalog, &table_id).await,
            3,
            "the delete left the inline entry as it was"
        );
        (
            sql_delete_count(&ctx, name, 1).await,
            sql_delete_count(&ctx, name, 2).await,
        )
    })
    .await;
    catalog
        .commit_pending_for(&table_id)
        .await
        .expect("commit the scope");
    after_commit.run().await;

    assert_eq!(
        counts,
        (0, 1),
        "rows a later delete of the scope removes: the deleted key, then a live one"
    );
    assert_eq!(
        sorted_rows(&ctx, name).await,
        vec![(3, 30)],
        "rows after the scope"
    );
    table.quiesce().await;
    drop((table, ctx));
    let (_table, ctx, _) = setup.reopen(name, &store).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        vec![(3, 30)],
        "rows after a reopen from the store alone"
    );
}

/// A change-stream table without a primary key, holding `seed`.
async fn append_only_stream(
    name: &str,
    seed: &[(i64, i64)],
) -> (
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
) {
    let (setup, catalog) = KeyedSetup::new(name).await;
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let ctx = SessionContext::new();
    let table = Arc::new(
        setup
            .builder(&setup.store(None), Arc::clone(&catalog), &ctx)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: setup.data_url.clone(),
                partition_column: None,
                vortex_config: cdc_config(CdcDurability::File),
            })
            .await
            .expect("create the table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    cdc_upsert(&table, seed).await;
    table.drain_in_flight_maintenance().await.expect("drain");
    (catalog, table, ctx)
}

/// The row count the table reports as exact, if it does.
fn exact_count(table: &CayenneTableProvider) -> Option<usize> {
    match table.optimizer_table_statistics()?.num_rows {
        datafusion::common::stats::Precision::Exact(rows) => Some(rows),
        _ => None,
    }
}

/// A row count reported as exact answers `COUNT(*)` without a scan, so at every
/// step of a burst's append it is the count a scan returns: while the append is
/// only buffered, once its record commits but before the burst publishes it, and
/// after. Each step reads a table of its own, whose listing nothing has cached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exact_count_matches_a_scan_at_every_step_of_a_bursts_append() {
    let mut seen = Vec::new();
    for (step, name) in [
        "count_while_buffered",
        "count_once_committed",
        "count_once_published",
    ]
    .into_iter()
    .enumerate()
    {
        let (catalog, table, ctx) = append_only_stream(name, &prefix_rows(50)).await;
        assert_eq!(exact_count(&table), Some(50), "precondition: {name}");
        let ((), after_commit) = cayenne::catalog::with_same_record_commits(async {
            cdc_upsert(&table, &prefix_rows(100)[50..]).await;
        })
        .await;
        let mut after_commit = Some(after_commit);
        if step >= 1 {
            catalog
                .commit_pending_for(table.table_id())
                .await
                .expect("commit the scope");
        }
        if step >= 2 {
            after_commit.take().expect("not run yet").run().await;
        }
        table.drain_in_flight_maintenance().await.expect("drain");
        let exact = exact_count(&table);
        seen.push((name, exact, sorted_rows(&ctx, name).await.len()));
    }
    for (name, exact, scanned) in &seen {
        assert!(
            exact.is_none_or(|exact| exact == *scanned),
            "{name}: an exact count of {exact:?} over {scanned} scanned rows, of {seen:?}"
        );
    }
    assert_eq!(
        seen[2],
        ("count_once_published", Some(100), 100),
        "a published append is counted exactly"
    );
}

/// A full rewrite that runs between the commit of a burst's record and its
/// publish reads the burst's rows and counts them, so the publish does not count
/// them again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_between_a_bursts_commit_and_its_publish_counts_its_rows_once() {
    let name = "rewrite_before_publish";
    let (catalog, table, ctx) = append_only_stream(name, &prefix_rows(50)).await;
    let ((), after_commit) = cayenne::catalog::with_same_record_commits(async {
        cdc_upsert(&table, &prefix_rows(100)[50..]).await;
    })
    .await;
    catalog
        .commit_pending_for(table.table_id())
        .await
        .expect("commit the scope");
    assert!(
        table.force_full_compaction().await.expect("rewrite"),
        "precondition: the rewrite commits"
    );
    after_commit.run().await;
    table.drain_in_flight_maintenance().await.expect("drain");
    assert_eq!(
        (exact_count(&table), sorted_rows(&ctx, name).await),
        (Some(100), prefix_rows(100)),
        "the exact count and the rows"
    );
}

/// A checkpoint of a RAM tier that holds the deletes of many source transactions
/// writes one deletion-vector object for its pure deletes and one for its
/// re-inserted keys, not one per transaction, and the rows stay exact through a
/// reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_writes_one_deletion_vector_object_per_commit() {
    const TRANSACTIONS: i64 = 40;
    let name = "dv_per_checkpoint";
    let (mut setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let (table, ctx) = setup
        .create(name, &store, catalog, cdc_config(CdcDurability::Memory))
        .await;
    table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    let seed: Vec<(i64, i64)> = (1..=1_000).map(|id| (id, id)).collect();
    cdc_upsert(&table, &seed).await;
    table
        .checkpoint_mem_tier()
        .await
        .expect("checkpoint the seed");
    let mut model: std::collections::BTreeMap<i64, i64> = seed.into_iter().collect();
    let before = setup.objects_ending_with(".arrow").await.len();

    // Each transaction updates one durable row (a re-inserted key) and deletes
    // another (a pure delete), each at its own sequence.
    for transaction in 0..TRANSACTIONS {
        let updated = 1 + transaction * 2;
        let deleted = 2 + transaction * 2;
        cdc_upsert(&table, &[(updated, -updated)]).await;
        model.insert(updated, -updated);
        cdc_delete(&table, &[deleted]).await;
        model.remove(&deleted);
    }
    table
        .checkpoint_mem_tier()
        .await
        .expect("checkpoint the transactions");
    let written = setup.objects_ending_with(".arrow").await.len() - before;
    eprintln!(
        "a checkpoint of {TRANSACTIONS} transactions wrote {written} deletion-vector objects"
    );
    assert!(
        written <= 2,
        "a checkpoint of {TRANSACTIONS} transactions wrote {written} deletion-vector objects; \
         at most one per commit (pure deletes, re-inserted keys) is expected"
    );

    let expected: Vec<(i64, i64)> = model.iter().map(|(k, v)| (*k, *v)).collect();
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected,
        "rows after the checkpoint"
    );
    table.quiesce().await;
    drop((table, ctx));
    let (_table, ctx, _) = setup.reopen(name, &store).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected,
        "rows after a reopen"
    );
}

/// Opening a keyed table with many deletion vectors on a store whose every request
/// takes 20 ms reads the vectors concurrently: one at a time, the open alone would
/// take at least `vectors × 20 ms`. The reopened table serves the exact rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deletion_vectors_are_read_concurrently_at_open() {
    const UPSERTS: i64 = 200;
    const DELAY: Duration = Duration::from_millis(20);
    let name = "dv_open";
    let (mut setup, catalog) = KeyedSetup::new_with_deletion_vector_objects(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    // No compaction, so every vector the upserts write is still there at open.
    let config = VortexConfig {
        compaction_trigger_files: usize::MAX,
        compaction_trigger_protected_snapshots: usize::MAX,
        compaction_trigger_snapshot_age_ms: 0,
        bake_deletion_index_trigger: usize::MAX,
        ..cdc_config(CdcDurability::File)
    };
    let (table, ctx) = setup.create(name, &store, catalog, config).await;
    let seed: Vec<(i64, i64)> = (1..=UPSERTS).map(|id| (id, id)).collect();
    cdc_upsert(&table, &seed).await;
    // One upsert per statement: each writes a key deletion vector.
    for id in 1..=UPSERTS {
        run(
            &ctx,
            &format!("INSERT INTO {name} VALUES ({id}, {})", id * 7),
        )
        .await;
    }
    let vectors = setup.objects_ending_with(".arrow").await.len();
    assert!(
        vectors >= usize::try_from(UPSERTS).expect("small"),
        "precondition: {UPSERTS} upserts left {vectors} deletion vectors"
    );
    let expected: Vec<(i64, i64)> = (1..=UPSERTS).map(|id| (id, id * 7)).collect();
    assert_eq!(sorted_rows(&ctx, name).await, expected);
    table.quiesce().await;
    drop((table, ctx));

    let slow = setup.store(Some(DELAY));
    let (_table, ctx, open) = setup.reopen(name, &slow).await;
    let sequential_floor = DELAY * u32::try_from(vectors).expect("small");
    eprintln!(
        "opened a table with {vectors} deletion vectors over {}ms requests in {}ms (one at a time: at least {}ms)",
        DELAY.as_millis(),
        open.as_millis(),
        sequential_floor.as_millis()
    );
    assert!(
        open < sequential_floor / 4,
        "opening a table with {vectors} deletion vectors took {}ms over {}ms requests; \
         reading them one at a time takes at least {}ms, and a concurrent read under a quarter of that",
        open.as_millis(),
        DELAY.as_millis(),
        sequential_floor.as_millis()
    );
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected,
        "rows after the slow reopen"
    );
}

/// A deletion vector whose GET fails while the table opens fails the open; it
/// never opens with fewer deletes (and so more rows) than were committed. Once
/// the store answers again, the table opens with the exact rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_deletion_vector_read_at_open_is_an_error_not_more_rows() {
    const UPSERTS: i64 = 20;
    let name = "dv_fault";
    let (mut setup, catalog) = KeyedSetup::new_with_deletion_vector_objects(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let (table, ctx) = setup
        .create(name, &store, catalog, cdc_config(CdcDurability::File))
        .await;
    let seed: Vec<(i64, i64)> = (1..=UPSERTS).map(|id| (id, id)).collect();
    cdc_upsert(&table, &seed).await;
    for id in 1..=UPSERTS {
        run(
            &ctx,
            &format!("INSERT INTO {name} VALUES ({id}, {})", id * 7),
        )
        .await;
    }
    // No compaction from here to the listing: one could fold the vectors the
    // DELETE writes before they are listed, leaving the reopen below nothing to
    // read. (A scan racing a protected merge's publish has its own test,
    // `a_scan_between_a_protected_merge_commit_and_its_publish_reads_every_row`.)
    let compaction = table.hold_compaction().await;
    run(&ctx, &format!("DELETE FROM {name} WHERE id <= 5")).await;
    let expected: Vec<(i64, i64)> = (6..=UPSERTS).map(|id| (id, id * 7)).collect();
    assert_eq!(sorted_rows(&ctx, name).await, expected);
    assert!(
        !setup.objects_ending_with(".arrow").await.is_empty(),
        "precondition: the table has deletion vectors"
    );
    drop(compaction);
    table.quiesce().await;
    drop((table, ctx));

    let fault_store = Arc::new(FaultStore::new(Arc::clone(&store)));
    fault_store.arm(
        Op::Get,
        |path: &Path| has_extension(path.as_ref(), &["arrow"]),
        Fault::Fail,
    );
    let failing: Arc<dyn ObjectStore> = Arc::clone(&fault_store) as Arc<dyn ObjectStore>;
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&failing).await);
    let ctx = SessionContext::new();
    match setup.builder(&failing, catalog, &ctx).open(name).await {
        Err(error) => eprintln!("open with a failed deletion-vector read: {error}"),
        Ok(table) => {
            ctx.register_table(name, Arc::new(table) as Arc<dyn TableProvider>)
                .expect("register");
            assert_eq!(
                sorted_rows(&ctx, name).await,
                expected,
                "a table that opened despite a failed deletion-vector read must serve the exact rows"
            );
        }
    }

    let (_table, ctx, _) = setup.reopen(name, &store).await;
    assert_eq!(
        sorted_rows(&ctx, name).await,
        expected,
        "rows once the store answers"
    );
}

/// Every query session reads the table's data files, whatever sessions came
/// before it. A session dropped after a query frees its `RuntimeEnv`, and the
/// next session's `RuntimeEnv` can be allocated at the same address; the
/// dataset's store must be registered in that new one too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_new_query_session_reads_the_datasets_files() {
    const SESSIONS: usize = 200;
    let name = "sessions";
    let (mut setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let (table, ctx) = setup
        .create(name, &store, catalog, cdc_config(CdcDurability::File))
        .await;
    let rows: Vec<(i64, i64)> = (1..=20).map(|id| (id, id * 10)).collect();
    cdc_upsert(&table, &rows).await;
    table.quiesce().await;
    drop(ctx);

    let mut addresses = std::collections::HashSet::new();
    let mut reused = 0_usize;
    let mut failures = Vec::new();
    for _ in 0..SESSIONS {
        let ctx = SessionContext::new();
        if !addresses.insert(Arc::as_ptr(&ctx.runtime_env()) as usize) {
            reused += 1;
        }
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        let answer = async {
            ctx.sql(&format!("SELECT id, v FROM {name} ORDER BY id"))
                .await?
                .collect()
                .await
        }
        .await;
        match answer {
            Ok(batches) => {
                let read: usize = batches
                    .iter()
                    .map(arrow::array::RecordBatch::num_rows)
                    .sum();
                if read != rows.len() {
                    failures.push(format!("read {read} rows, expected {}", rows.len()));
                }
            }
            Err(error) => failures.push(error.to_string()),
        }
    }
    // No precondition on `reused`: whether an address comes back is the
    // allocator's choice, and a table that holds its registrations weakly keeps
    // every address it registered from being reused.
    assert!(
        failures.is_empty(),
        "{} of {SESSIONS} sessions failed ({reused} reused a dropped runtime's address); first: {}",
        failures.len(),
        failures[0]
    );
}

/// How [`scans_under_store_latency_are_stable`] runs the change stream.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ChangeStream {
    /// Every apply is durable on its own (`cdc_durability: file`).
    Durable,
    /// Applies go into the RAM tier; the test seals and checkpoints it.
    MemoryTier,
    /// The settings a read-only `refresh_mode: changes` dataset runs with: the
    /// RAM tier with its background seal and checkpoint, inline small writes,
    /// background compaction, and scan views reused within a second.
    RuntimeDefaults,
}

/// Readers never fail, and never see a torn state, while a change stream inserts
/// and re-upserts rows on a store whose every request takes 20 ms: each answer is
/// a whole prefix of the keys acknowledged writes left, with every row once.
async fn scans_under_store_latency_are_stable(stream: ChangeStream) {
    const DELAY: Duration = Duration::from_millis(20);
    let name = "latency_cdc";
    let (setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(Some(DELAY));
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let ctx = SessionContext::new();
    let mut builder = setup.builder(&store, catalog, &ctx);
    if stream == ChangeStream::RuntimeDefaults {
        builder =
            builder.with_scan_view_reuse(cayenne::ScanViewReuse::WithinLag(Duration::from_secs(1)));
    }
    let table = Arc::new(
        builder
            .create(change_stream_table(name, setup.data_url.clone(), stream))
            .await
            .expect("create the keyed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    read_during_change_stream(&table, &ctx, name, stream).await;
}

/// The keyed table [`read_during_change_stream`] writes, configured for `stream`.
fn change_stream_table(name: &str, base_path: String, stream: ChangeStream) -> CreateTableOptions {
    let vortex_config = match stream {
        ChangeStream::Durable => cdc_config(CdcDurability::File),
        ChangeStream::MemoryTier => cdc_config(CdcDurability::Memory),
        ChangeStream::RuntimeDefaults => VortexConfig {
            cdc_durability: CdcDurability::Memory,
            deletion_mode: DeletionMode::Key,
            compaction_background_interval_ms: 1_000,
            ..VortexConfig::default()
        },
    };
    CreateTableOptions {
        table_name: name.to_string(),
        schema: schema(),
        primary_key: vec!["id".to_string()],
        on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".to_string(),
        ]))),
        base_path,
        partition_column: None,
        vortex_config,
    }
}

/// What a reader of [`read_during_change_stream`] asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadPath {
    /// Every `(id, v)` row, compared as a whole against the expected prefix.
    Rows,
    /// `count(*)` and `sum(v)`, which scan the table.
    Aggregate,
    /// `count(*)` alone, answered from statistics where the plan can.
    Statistics,
}

impl ReadPath {
    const ALL: [Self; 3] = [Self::Rows, Self::Aggregate, Self::Statistics];

    fn of_reader(reader: usize) -> Self {
        match reader % 4 {
            0 => Self::Rows,
            2 => Self::Aggregate,
            _ => Self::Statistics,
        }
    }

    fn sql(self, name: &str) -> String {
        match self {
            Self::Rows => format!("SELECT id, v FROM {name}"),
            Self::Aggregate => format!("SELECT count(*), coalesce(sum(v), 0) FROM {name}"),
            Self::Statistics => format!("SELECT count(*) FROM {name}"),
        }
    }

    /// The row count an answer holds, if it holds exactly the rows `1..=count`
    /// with `v = id * 10`, each once: `Err` describes the first mismatch.
    fn prefix_count(self, batches: &[arrow::record_batch::RecordBatch]) -> Result<i64, String> {
        let int64 = |batch: &arrow::record_batch::RecordBatch, column: usize| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("an Int64 column")
                .clone()
        };
        match self {
            Self::Rows => {
                let mut rows = Vec::new();
                for batch in batches {
                    let (ids, values) = (int64(batch, 0), int64(batch, 1));
                    rows.extend(
                        ids.values()
                            .iter()
                            .copied()
                            .zip(values.values().iter().copied()),
                    );
                }
                rows.sort_unstable();
                let count = i64::try_from(rows.len()).expect("row count");
                match (1..=count)
                    .zip(&rows)
                    .find(|(id, row)| **row != (*id, id * 10))
                {
                    Some((id, row)) => Err(format!(
                        "{count} rows are not the prefix 1..={count}: sorted row {id} is {row:?}"
                    )),
                    None => Ok(count),
                }
            }
            Self::Aggregate | Self::Statistics => {
                let batch = &batches[0];
                let count = int64(batch, 0).value(0);
                if self == Self::Aggregate {
                    let sum = int64(batch, 1).value(0);
                    let expected = (1..=count).map(|id| id * 10).sum::<i64>();
                    if sum != expected {
                        return Err(format!("count {count} with sum {sum}, not {expected}"));
                    }
                }
                Ok(count)
            }
        }
    }
}

/// How long each read, by path, and each apply of [`read_during_change_stream`]
/// took.
struct ChangeStreamTimings {
    reads: Vec<(ReadPath, Duration)>,
    applies: Vec<Duration>,
}

impl ChangeStreamTimings {
    fn reads_of(&self, path: ReadPath) -> Vec<Duration> {
        self.reads
            .iter()
            .filter(|(read, _)| *read == path)
            .map(|(_, took)| *took)
            .collect()
    }
}

/// Runs `stream` into `table` for 20 s with 8 concurrent readers, and asserts
/// that no read failed and that each answer is a whole prefix of the keys
/// acknowledged writes left, with every row once: two readers compare every
/// row, two check the count and sum of a scan, and four count from statistics.
/// Then, quiesced, that the count answered from statistics equals a forced
/// scan's.
async fn read_during_change_stream(
    table: &Arc<CayenneTableProvider>,
    ctx: &SessionContext,
    name: &'static str,
    stream: ChangeStream,
) -> ChangeStreamTimings {
    const READERS: usize = 8;
    const RUN: Duration = Duration::from_secs(20);
    let memory = stream != ChangeStream::Durable;
    if memory {
        table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    }
    if stream == ChangeStream::RuntimeDefaults {
        assert!(
            table.spawn_background_mem_tier_checkpoint(),
            "background seal and checkpoint"
        );
    }
    let acknowledged = Arc::new(std::sync::atomic::AtomicI64::new(0));
    // When each count was acknowledged: a scan view reused within a lag may serve
    // the rows of a write acknowledged up to that lag before the query.
    let history: Arc<parking_lot::Mutex<Vec<(Instant, i64)>>> = Arc::default();
    let lag = if stream == ChangeStream::RuntimeDefaults {
        Duration::from_secs(1)
    } else {
        Duration::ZERO
    };
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let writer = {
        let table = Arc::clone(table);
        let acknowledged = Arc::clone(&acknowledged);
        let history = Arc::clone(&history);
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut next = 1_i64;
            let mut applies = 0_i64;
            let mut timings = Vec::new();
            // 75 rows every 40 ms: about 1,900 rows a second, the rate the
            // object-store measurements of change streams use.
            let mut tick = tokio::time::interval(Duration::from_millis(40));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            while !stop.load(Ordering::Acquire) {
                tick.tick().await;
                let rows: Vec<(i64, i64)> = (next..next + 50).map(|id| (id, id * 10)).collect();
                let started = Instant::now();
                cdc_upsert(&table, &rows).await;
                timings.push(started.elapsed());
                next += 50;
                history.lock().push((Instant::now(), next - 1));
                acknowledged.store(next - 1, Ordering::Release);
                // Re-upsert earlier rows with the values they have: a capture
                // that sees both the old and the new copy counts them twice.
                let again: Vec<(i64, i64)> = (0..25)
                    .map(|step| {
                        let id = 1 + (applies * 37 + step * 13) % (next - 1);
                        (id, id * 10)
                    })
                    .collect::<std::collections::BTreeMap<_, _>>()
                    .into_iter()
                    .collect();
                let started = Instant::now();
                cdc_upsert(&table, &again).await;
                timings.push(started.elapsed());
                applies += 1;
                if stream != ChangeStream::MemoryTier {
                    continue;
                }
                if applies % 20 == 0 {
                    table.checkpoint_mem_tier().await.expect("checkpoint");
                } else if applies % 5 == 0 {
                    table.seal_mem_tier_durable().await.expect("seal");
                }
            }
            (applies, timings)
        })
    };

    let mut readers = Vec::with_capacity(READERS);
    for reader in 0..READERS {
        let ctx = ctx.clone();
        let acknowledged = Arc::clone(&acknowledged);
        let history = Arc::clone(&history);
        let stop = Arc::clone(&stop);
        readers.push(tokio::spawn(async move {
            let (mut ok, mut failed, mut wrong) = (0_u64, Vec::new(), Vec::new());
            let mut timings = Vec::new();
            while !stop.load(Ordering::Acquire) {
                let floor = {
                    let asked = Instant::now();
                    let history = history.lock();
                    history
                        .iter()
                        .rev()
                        .find(|(at, _)| asked.duration_since(*at) >= lag)
                        .map_or(0, |(_, count)| *count)
                };
                let path = ReadPath::of_reader(reader);
                let sql = path.sql(name);
                let started = Instant::now();
                let result = async { ctx.sql(&sql).await?.collect().await }.await;
                timings.push((path, started.elapsed()));
                let ceiling = acknowledged.load(Ordering::Acquire) + 50;
                match result.map_err(|error| error.to_string()) {
                    Err(error) => failed.push(error),
                    Ok(batches) => match path.prefix_count(&batches) {
                        Err(mismatch) => wrong.push(format!("{sql}: {mismatch}")),
                        Ok(count) if count < floor || count > ceiling || count % 50 != 0 => {
                            wrong.push(format!(
                                "{sql}: count {count} outside [{floor}, {ceiling}] or not a whole apply"
                            ));
                        }
                        Ok(_) => ok += 1,
                    },
                }
            }
            (ok, failed, wrong, timings)
        }));
    }

    tokio::time::sleep(RUN).await;
    stop.store(true, Ordering::Release);
    let (applies, apply_timings) = writer.await.expect("writer");
    let (mut ok, mut failed, mut wrong) = (0_u64, Vec::new(), Vec::new());
    let mut read_timings = Vec::new();
    for reader in readers {
        let (o, f, w, t) = reader.await.expect("reader");
        ok += o;
        failed.extend(f);
        wrong.extend(w);
        read_timings.extend(t);
    }
    let timings = ChangeStreamTimings {
        reads: read_timings,
        applies: apply_timings,
    };
    eprintln!(
        "{applies} applies; {ok} reads exact, {} failed, {} wrong; first failure: {:?}; first wrong: {:?}",
        failed.len(),
        wrong.len(),
        failed.first(),
        wrong.first(),
    );
    for path in ReadPath::ALL {
        let reads = timings.reads_of(path);
        if !reads.is_empty() {
            eprintln!(
                "{path:?} read P99 {:?}, P99.9 {:?} (n = {})",
                crate::common::percentile(&reads, 99.0),
                crate::common::percentile(&reads, 99.9),
                reads.len()
            );
        }
    }
    assert!(ok > 0, "no read completed");
    assert!(
        failed.is_empty(),
        "{} of {} reads failed; first: {}",
        failed.len(),
        ok + failed.len() as u64,
        failed[0]
    );
    assert!(
        wrong.is_empty(),
        "{} reads were wrong; first: {}",
        wrong.len(),
        wrong[0]
    );

    // Quiesced: the count answered from statistics equals a forced scan's. A
    // table that reuses scan views within a lag may answer from a view captured
    // up to that lag before the last apply, so the comparison waits it out.
    if stream == ChangeStream::RuntimeDefaults {
        tokio::time::sleep(Duration::from_millis(1_100)).await;
    }
    let stats_count = count_and_sum(ctx, name).await.0;
    let exact = sorted_rows(ctx, name).await.len();
    assert_eq!(usize::try_from(stats_count).expect("count"), exact);
    timings
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn scans_under_store_latency_are_stable_during_a_memory_tier_change_stream() {
    scans_under_store_latency_are_stable(ChangeStream::MemoryTier).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn scans_under_store_latency_are_stable_during_a_file_durability_change_stream() {
    scans_under_store_latency_are_stable(ChangeStream::Durable).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn scans_under_store_latency_are_stable_with_runtime_change_stream_defaults() {
    scans_under_store_latency_are_stable(ChangeStream::RuntimeDefaults).await;
}

/// A scan reads the catalog's committed state without waiting for the commit in
/// flight: with every conditional head write taking about 200 ms and nothing
/// else delayed, a durable change stream keeps a head write in flight almost all
/// the time and leaves its upserts' snapshots uncompacted, while readers read
/// every row, aggregate a scan, and count from statistics. No read fails or sees
/// a torn state. Then, with one head write held, every kind of read answers the
/// rows from before it while it stays held: how long a read takes depends on the
/// runner, whether it waits for the head write does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn scans_do_not_wait_for_a_slow_head_write() {
    const HEAD_WRITE: Duration = Duration::from_millis(200);
    let name = "slow_head_cdc";
    let mut faults = None;
    let (fixture, _) = crate::common::TestFixture::object_native_through(|store| {
        let delayed: Arc<dyn ObjectStore> = Arc::new(LatencyStore::new(
            store,
            LatencyProfile::default()
                .with(Op::Cas, Delay::new(HEAD_WRITE, Duration::from_millis(250))),
            0x16132,
        ));
        let store = Arc::new(FaultStore::new(delayed));
        faults = Some(Arc::clone(&store));
        store as Arc<dyn ObjectStore>
    })
    .await
    .expect("object-native fixture");
    let faults = faults.expect("the fixture wraps its store");
    let ctx = SessionContext::new();
    let store = fixture
        .data_store
        .config
        .clone()
        .expect("an object-native data store");
    // Every scan captures its view anew, so every read reads the catalog.
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&fixture.catalog),
            ctx.runtime_env(),
            store,
        )
        .with_scan_view_reuse(cayenne::ScanViewReuse::WithinLag(Duration::ZERO))
        .create(change_stream_table(
            name,
            fixture.data_store.base_path(name),
            ChangeStream::Durable,
        ))
        .await
        .expect("create the keyed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    let timings = read_during_change_stream(&table, &ctx, name, ChangeStream::Durable).await;
    // Each durable apply commits once, so it takes at least one delayed head write.
    let fastest_apply = timings.applies.iter().min().copied().expect("applies");
    assert!(
        fastest_apply >= HEAD_WRITE / 2,
        "the fastest apply took {fastest_apply:?}, so head writes were not delayed"
    );
    for path in ReadPath::ALL {
        assert!(
            !timings.reads_of(path).is_empty(),
            "no {path:?} read completed"
        );
    }

    // Maintenance the stream left behind commits first, so the held head write
    // is the apply's.
    table.drain_in_flight_maintenance().await.expect("drain");
    let before = i64::try_from(sorted_rows(&ctx, name).await.len()).expect("row count");
    faults.arm(Op::Cas, is_head, Fault::Stall);
    let rows: Vec<(i64, i64)> = (before + 1..=before + 50).map(|id| (id, id * 10)).collect();
    let apply = tokio::spawn({
        let table = Arc::clone(&table);
        async move { cdc_upsert(&table, &rows).await }
    });
    let held = tokio::time::timeout(Duration::from_secs(30), faults.wait_held(None))
        .await
        .expect("the apply reaches its head write");
    for path in ReadPath::ALL {
        let sql = path.sql(name);
        let answer = tokio::time::timeout(Duration::from_secs(30), async {
            ctx.sql(&sql).await?.collect().await
        })
        .await;
        let Ok(batches) = answer else {
            panic!("a {path:?} read waited for the held head write");
        };
        assert_eq!(
            path.prefix_count(&batches.expect("the read")),
            Ok(before),
            "a {path:?} read during the held head write answers the rows from before it"
        );
    }
    assert!(!apply.is_finished(), "the apply waits for its head write");

    faults.clear_rules();
    faults.deliver(held).await.expect("deliver the head write");
    faults.respond(held).expect("return its response");
    tokio::time::timeout(Duration::from_secs(30), apply)
        .await
        .expect("the apply returns")
        .expect("the apply task");
    assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(before + 50));
}

/// An object-native fixture in the store `CAYENNE_TEST_DATA_STORE` names, with
/// its catalog's and its data's requests going through a [`FaultStore`].
async fn fault_fixture() -> (Arc<FaultStore>, crate::common::TestFixture) {
    let mut faults = None;
    let (fixture, _) = crate::common::TestFixture::object_native_through(|store| {
        let store = Arc::new(FaultStore::new(store));
        faults = Some(Arc::clone(&store));
        store as Arc<dyn ObjectStore>
    })
    .await
    .expect("object-native fixture");
    (faults.expect("the fixture wraps its store"), fixture)
}

/// The table `name` of `fixture`, opened by a fresh provider in a runtime that
/// keeps no footers, so its first scan collects every file's statistics.
async fn open_cold(
    fixture: &crate::common::TestFixture,
    name: &str,
) -> (Arc<CayenneTableProvider>, SessionContext) {
    let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
        .with_metadata_cache_limit(0)
        .build_arc()
        .expect("runtime");
    let ctx =
        SessionContext::new_with_config_rt(datafusion::prelude::SessionConfig::new(), runtime);
    let store = fixture
        .data_store
        .config
        .clone()
        .expect("an object-native data store");
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            store,
        )
        .open(name)
        .await
        .expect("open the table"),
    );
    table.wait_for_orphan_sweep().await;
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    (table, ctx)
}

/// The rows `1..=count` with `v = id * 10`.
fn prefix_rows(count: i64) -> Vec<(i64, i64)> {
    (1..=count).map(|id| (id, id * 10)).collect()
}

/// The head object of a transaction domain: the catalog's or a dataset's.
fn is_head(path: &Path) -> bool {
    path.filename() == Some("head")
}

/// A scan during a durable change-stream apply whose dataset head write is
/// held answers exactly the rows of the applies that returned, and the rows of
/// the held apply once its head write lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_during_a_held_change_stream_commit_answers_the_prior_rows() {
    let name = "held_cdc_commit";
    let (faults, fixture) = fault_fixture().await;
    let ctx = SessionContext::new();
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            fixture
                .data_store
                .config
                .clone()
                .expect("an object-native data store"),
        )
        .with_scan_view_reuse(cayenne::ScanViewReuse::WithinLag(Duration::ZERO))
        .create(change_stream_table(
            name,
            fixture.data_store.base_path(name),
            ChangeStream::Durable,
        ))
        .await
        .expect("create the keyed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    cdc_upsert(&table, &prefix_rows(50)).await;
    table.drain_in_flight_maintenance().await.expect("drain");
    assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(50));

    faults.arm(Op::Cas, is_head, Fault::Stall);
    let apply = tokio::spawn({
        let table = Arc::clone(&table);
        async move { cdc_upsert(&table, &prefix_rows(100).split_off(50)).await }
    });
    let held = tokio::time::timeout(Duration::from_secs(30), faults.wait_held(None))
        .await
        .expect("the apply reaches its head write");
    for _ in 0..3 {
        let during = tokio::time::timeout(Duration::from_secs(10), sorted_rows(&ctx, name))
            .await
            .expect("a scan does not wait for the held head write");
        assert_eq!(
            during,
            prefix_rows(50),
            "a scan answers only the rows of the applies that returned"
        );
    }
    assert!(!apply.is_finished(), "the apply waits for its head write");

    faults.deliver(held).await.expect("deliver the head write");
    faults.respond(held).expect("return its response");
    tokio::time::timeout(Duration::from_secs(30), apply)
        .await
        .expect("the apply returns")
        .expect("the apply task");
    assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(100));
}

/// A scan during an append whose dataset head write is held answers exactly
/// the rows of the appends that returned: the append's files are named only in
/// its buffered record until that head write lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_during_a_held_append_commit_answers_the_prior_rows() {
    let name = "held_append_commit";
    let (faults, fixture) = fault_fixture().await;
    create_append_table(&fixture, name, std::slice::from_ref(&(1..51))).await;
    let ctx = SessionContext::new();
    // Every scan captures its view anew, so every scan reads the catalog.
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            fixture
                .data_store
                .config
                .clone()
                .expect("an object-native data store"),
        )
        .with_scan_view_reuse(cayenne::ScanViewReuse::WithinLag(Duration::ZERO))
        .open(name)
        .await
        .expect("open the table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(50));

    faults.arm(Op::Cas, is_head, Fault::Stall);
    let append = tokio::spawn({
        let ctx = ctx.clone();
        async move { run(&ctx, &append_sql(name, &(51..101))).await }
    });
    let held = tokio::time::timeout(Duration::from_secs(30), faults.wait_held(None))
        .await
        .expect("the append reaches its head write");
    for _ in 0..3 {
        let during = tokio::time::timeout(Duration::from_secs(10), sorted_rows(&ctx, name))
            .await
            .expect("a scan does not wait for the held head write");
        assert_eq!(
            during,
            prefix_rows(50),
            "a scan answers only the rows of the appends that returned"
        );
    }
    assert!(!append.is_finished(), "the append waits for its head write");

    faults.clear_rules();
    faults.deliver(held).await.expect("deliver the head write");
    faults.respond(held).expect("return its response");
    tokio::time::timeout(Duration::from_secs(30), append)
        .await
        .expect("the append returns")
        .expect("the append task");
    table.drain_in_flight_maintenance().await.expect("drain");
    assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(100));
}

/// Creates the key-less table `name` in `fixture` and appends `ids` to it, one
/// data file per range.
async fn create_append_table(fixture: &crate::common::TestFixture, name: &str, ids: &[Range<i64>]) {
    let ctx = SessionContext::new();
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            fixture
                .data_store
                .config
                .clone()
                .expect("an object-native data store"),
        )
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: fixture.data_store.base_path(name),
            partition_column: None,
            vortex_config: vortex_config(),
        })
        .await
        .expect("create the table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    for range in ids {
        run(&ctx, &append_sql(name, range)).await;
    }
    table.drain_in_flight_maintenance().await.expect("drain");
}

/// Appends the rows `(id, id * 10)` for `ids`.
fn append_sql(name: &str, ids: &Range<i64>) -> String {
    format!(
        "INSERT INTO {name} SELECT value AS id, value * 10 AS v FROM generate_series({}, {})",
        ids.start,
        ids.end - 1
    )
}

/// A reopened table's scan takes its files' statistics from the ones their
/// writers recorded without waiting for the table's statistics lock. After an
/// append returns, its maintenance writes the table's statistics under that
/// lock, and while that write's head write is held, a cold scan still plans
/// from the recorded statistics and answers every acknowledged row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scans_read_persisted_statistics_while_a_statistics_write_is_held() {
    let name = "held_statistics";
    let (faults, fixture) = fault_fixture().await;
    create_append_table(&fixture, name, &[1..101, 101..201]).await;

    // A cold provider serves each file from the statistics its writer recorded.
    let files = {
        let (table, ctx) = open_cold(&fixture, name).await;
        assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(200));
        table.wait_for_scan_file_statistics_persistence().await;
        let counters = table.scan_file_statistics_counters();
        assert_eq!(
            (
                counters.footer_reads,
                counters.persisted_hits,
                counters.persisted_upserts
            ),
            (0, 2, 0),
            "each file is served from its recorded statistics: {counters:?}"
        );
        counters.persisted_hits
    };

    // Every head write of the append goes through; the first one after the
    // append returns is its maintenance's statistics write, and is held.
    let (table, ctx) = open_cold(&fixture, name).await;
    faults.arm(Op::Cas, is_head, Fault::Stall);
    let mut append = tokio::spawn({
        let ctx = ctx.clone();
        async move { run(&ctx, &append_sql(name, &(201..251))).await }
    });
    let mut last = None;
    let held = loop {
        let held = tokio::time::timeout(Duration::from_secs(30), faults.wait_held(last))
            .await
            .expect("the append and its maintenance reach a head write");
        if append.is_finished() {
            break held;
        }
        faults.arm(Op::Cas, is_head, Fault::Stall);
        faults
            .deliver(held)
            .await
            .expect("deliver an append head write");
        faults.respond(held).expect("return its response");
        last = Some(held);
        tokio::select! {
            appended = &mut append => appended.expect("the append task"),
            () = async {
                tokio::time::sleep(Duration::from_secs(30)).await;
            } => panic!("the append did not return"),
            _ = faults.wait_held(last) => {}
        }
    };
    let head_writes = || {
        faults
            .log()
            .iter()
            .filter(|request| request.op == Op::Cas && is_head(&request.path))
            .count()
    };
    let before = head_writes();
    let during = tokio::time::timeout(Duration::from_secs(10), sorted_rows(&ctx, name))
        .await
        .expect("a scan does not wait for the held statistics write");
    assert_eq!(during, prefix_rows(250));
    assert_eq!(head_writes(), before, "the statistics write is still held");
    let counters = table.scan_file_statistics_counters();
    assert_eq!(
        counters.persisted_hits,
        files + 1,
        "every file, the append's too, is served from its recorded statistics: {counters:?}"
    );

    faults.clear_rules();
    faults
        .deliver(held)
        .await
        .expect("deliver the statistics write");
    faults.respond(held).expect("return its response");
    tokio::time::timeout(Duration::from_secs(30), table.drain_in_flight_maintenance())
        .await
        .expect("the maintenance returns")
        .expect("the maintenance");
    assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(250));
}

/// Statistics recorded under one schema are not used by a scan of another: a
/// cold scan serves the file from the statistics its writer recorded and adds
/// no blob, and after the table widens the scan reads the file's footer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statistics_row_read_across_a_schema_widening_is_not_used() {
    const ROWS: i64 = 200;
    let name = "widened_during_read";
    let (faults, fixture) = fault_fixture().await;
    create_append_table(&fixture, name, std::slice::from_ref(&(1..ROWS + 1))).await;

    // A cold scan would add a persisted row's blob under the dataset's blobs.
    // A shared bucket holds other tests' datasets, and
    // a local location's store is keyed by absolute paths, so the listing stays
    // under the catalog's dataset folders.
    let datasets = Path::from(
        fixture
            .data_store
            .config
            .as_ref()
            .expect("an object-native data store")
            .url
            .path(),
    );
    let dataset_blobs = format!("/datasets/{name}-");
    let blobs = || async {
        faults
            .list(Some(&datasets))
            .map_ok(|meta| meta.location)
            .try_filter(|path| {
                let path = path.as_ref();
                futures::future::ready(
                    path.contains(&dataset_blobs) && path.contains("/objects/blobs/"),
                )
            })
            .try_collect::<std::collections::BTreeSet<_>>()
            .await
            .expect("list blobs")
    };
    let before = blobs().await;
    {
        let (table, ctx) = open_cold(&fixture, name).await;
        assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(ROWS));
        table.wait_for_scan_file_statistics_persistence().await;
        let counters = table.scan_file_statistics_counters();
        assert_eq!(
            (
                counters.footer_reads,
                counters.persisted_hits,
                counters.persisted_upserts
            ),
            (0, 1, 0),
            "one file, served from its recorded statistics: {counters:?}"
        );
    }
    let added: Vec<Path> = blobs().await.difference(&before).cloned().collect();
    assert!(added.is_empty(), "a scan adds no blob: {added:?}");

    let (table, ctx) = open_cold(&fixture, name).await;
    let widened = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("extra", DataType::Int64, true),
    ]));
    let plan = match arrow_tools::schema_evolution::classify(
        &schema(),
        &widened,
        &arrow_tools::schema_evolution::EvolutionContext {
            constraint_columns: &[],
        },
    ) {
        arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) => plan,
        other => panic!("expected a widening, got {other:?}"),
    };
    table
        .evolve_schema_live(&plan)
        .await
        .expect("widen the schema");
    assert_eq!(sorted_rows(&ctx, name).await, prefix_rows(ROWS));
    let counters = table.scan_file_statistics_counters();
    assert_eq!(
        (counters.persisted_hits, counters.footer_reads),
        (0, 1),
        "the statistics recorded before the widening are not used; the footer is: {counters:?}"
    );
}

/// What one arm of [`sealed_rows_inline_against_data_files`] cost.
struct SealArm {
    log_bytes: u64,
    log_objects: usize,
    data_bytes: u64,
    data_objects: usize,
    commit_max: Duration,
    reopen: Duration,
}

/// Bytes and objects under `prefix` (`inside`) or outside it.
async fn bytes_and_objects(bucket: &InMemory, prefix: &str, inside: bool) -> (u64, usize) {
    let metas: Vec<ObjectMeta> = bucket
        .list(None)
        .try_collect()
        .await
        .expect("list the bucket");
    metas
        .iter()
        .filter(|meta| meta.location.as_ref().starts_with(prefix) == inside)
        .fold((0, 0), |(bytes, objects), meta| {
            (bytes + meta.size, objects + 1)
        })
}

/// One minute of a change stream at 2,000 rows a second, with a fifth of each
/// interval's rows updates of earlier keys, made durable every 2 s either by a seal
/// (today: the RAM tier's visible rows go into the log as an inline record) or by a
/// checkpoint (the same rows as a data file, whose entry alone goes in the log).
async fn run_seal_arm(seal: bool) -> SealArm {
    const INTERVALS: i64 = 30;
    const ROWS_PER_INTERVAL: i64 = 4_000;
    const APPLIES_PER_INTERVAL: i64 = 40;
    const DELAY: Duration = Duration::from_millis(20);
    let name = if seal {
        "sealed_inline"
    } else {
        "sealed_as_files"
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("note", DataType::Utf8, false),
    ]));
    let (mut setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(Some(DELAY));
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let ctx = SessionContext::new();
    let table = Arc::new(
        setup
            .builder(&store, catalog, &ctx)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: setup.data_url.clone(),
                partition_column: None,
                vortex_config: cdc_config(CdcDurability::Memory),
            })
            .await
            .expect("create"),
    );
    setup.created(&table);
    table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    let (log_before, log_objects_before) =
        bytes_and_objects(&setup.bucket, &setup.data_prefix, false).await;
    let (data_before, data_objects_before) =
        bytes_and_objects(&setup.bucket, &setup.data_prefix, true).await;

    let task_ctx = ctx.task_ctx();
    let mut next = 1_i64;
    let mut commits = Vec::with_capacity(usize::try_from(INTERVALS).expect("small"));
    for interval in 0..INTERVALS {
        for apply in 0..APPLIES_PER_INTERVAL {
            let per_apply = ROWS_PER_INTERVAL / APPLIES_PER_INTERVAL;
            let updates = if next > per_apply { per_apply / 5 } else { 0 };
            let mut ids: Vec<i64> = (0..updates)
                .map(|step| 1 + (interval * 7919 + apply * 104_729 + step * 31) % (next - 1))
                .collect();
            ids.extend(next..next + per_apply - updates);
            next += per_apply - updates;
            ids.sort_unstable();
            ids.dedup();
            let batch = arrow::array::RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(Int64Array::from(ids.iter().map(|id| id * 10 + interval).collect::<Vec<_>>())),
                    Arc::new(arrow::array::StringArray::from(
                        ids.iter()
                            .map(|id| format!("order {id:012} shipped to region north-america-west, priority {}", id % 5))
                            .collect::<Vec<_>>(),
                    )),
                ],
            )
            .expect("batch");
            let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    batch.schema(),
                    futures::stream::iter([Ok(batch)]),
                ),
            );
            table
                .write_cdc_append_stream(stream, &task_ctx)
                .await
                .expect("apply")
                .finish()
                .await
                .expect("finish");
        }
        let started = Instant::now();
        if seal {
            table.seal_mem_tier_durable().await.expect("seal");
        } else {
            table.checkpoint_mem_tier().await.expect("checkpoint");
        }
        commits.push(started.elapsed());
    }
    table.quiesce().await;
    let (log_after, log_objects_after) =
        bytes_and_objects(&setup.bucket, &setup.data_prefix, false).await;
    let (data_after, data_objects_after) =
        bytes_and_objects(&setup.bucket, &setup.data_prefix, true).await;
    drop((table, ctx));
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&store).await);
    let ctx = SessionContext::new();
    let started = Instant::now();
    let _table = setup
        .builder(&store, catalog, &ctx)
        .open(name)
        .await
        .expect("reopen");
    let reopen = started.elapsed();
    SealArm {
        log_bytes: log_after - log_before,
        log_objects: log_objects_after - log_objects_before,
        data_bytes: data_after - data_before,
        data_objects: data_objects_after - data_objects_before,
        commit_max: commits.iter().copied().max().unwrap_or_default(),
        reopen,
    }
}

/// Sealed RAM-tier rows in the log (today) against the same rows as small data
/// files whose entries alone go in the log: one minute of a change stream at 2,000
/// rows a second, made durable every 2 s, over a store whose every request takes
/// 20 ms. A measurement: it prints both arms, and bounds today's log growth.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sealed_rows_inline_against_data_files() {
    let inline = run_seal_arm(true).await;
    let files = run_seal_arm(false).await;
    for (arm, cost) in [("sealed inline", &inline), ("as data files", &files)] {
        eprintln!(
            "{arm}: log {} bytes in {} objects per minute; data {} bytes in {} objects per minute; \
             slowest of 30 commits {} ms; reopen {} ms",
            cost.log_bytes,
            cost.log_objects,
            cost.data_bytes,
            cost.data_objects,
            cost.commit_max.as_millis(),
            cost.reopen.as_millis()
        );
    }
    assert!(
        inline.log_bytes > 0 && files.data_bytes > 0,
        "both arms wrote"
    );
}

/// A first keyed load of a dataset in the location whose input repeats keys
/// rewrites the files that hold superseded copies before it commits: the
/// committed snapshot names the rewritten files, never the ones the rewrite
/// deleted, so a scan and a restart read the last arrival of every key.
#[tokio::test]
async fn a_first_keyed_load_with_repeated_keys_names_only_the_files_it_keeps() {
    let (setup, catalog, _table, _ctx) = create("anchor").await;
    let (data_url, data_prefix, table, ctx) =
        add_dataset(&setup, &catalog, "loaded", &["id"]).await;
    // 8 batches of the same 500 keys: each key arrives once per batch, the
    // last batch with the highest `v`, so the survivors are `v` in 3501..=4000.
    let batches: Vec<arrow::array::RecordBatch> = (0..8_i64)
        .map(|batch| {
            arrow::array::RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from_iter_values(0..500)),
                    Arc::new(Int64Array::from_iter_values(
                        (1..=500).map(|row| batch * 500 + row),
                    )),
                ],
            )
            .expect("batch")
        })
        .collect();
    let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[batches],
        schema(),
        None,
    )
    .expect("input");
    let insert = table
        .insert_into(&ctx.state(), input, datafusion_expr::dml::InsertOp::Append)
        .await
        .expect("plan the load");
    datafusion::physical_plan::collect(insert, ctx.task_ctx())
        .await
        .expect("load");
    let survivors = (500, (3501..=4000).sum::<i64>());
    assert_eq!(
        count_and_sum(&ctx, "loaded").await,
        survivors,
        "the load keeps the last arrival of every key"
    );
    table.drain_in_flight_maintenance().await.expect("drain");
    // Every file the committed state names is in the store.
    let stored: std::collections::HashSet<String> = objects_under(&setup, &data_prefix, ".vortex")
        .await
        .into_iter()
        .collect();
    let metadata = catalog.get_table("loaded").await.expect("table");
    let named = catalog
        .get_all_snapshot_files(&metadata.table_id)
        .await
        .expect("manifest");
    assert!(!named.is_empty(), "the load committed data files");
    for file in &named {
        let key = format!("{data_prefix}/{}/{}", metadata.table_id, file.file_path);
        assert!(
            stored.contains(&key),
            "the committed state names '{key}', which the store lacks; stored: {stored:?}"
        );
    }
    drop((table, ctx, catalog));
    let (_catalog, _table, ctx) = reopen_in(&setup.store, &data_url, "loaded").await;
    assert_eq!(
        count_and_sum(&ctx, "loaded").await,
        survivors,
        "a restart reads the same rows"
    );
}

/// Refreshes a dataset that deletes by position twice, from rows `0..4000`, of
/// which `repeated` arrive a second time with a higher `v`, and returns the
/// deletion vectors that hide the first copies. One row per key, the last to
/// arrive, is read after each refresh, after a restart, after a full compaction,
/// and after another restart.
async fn refresh_with_repeated_keys(
    repeated: std::ops::Range<i64>,
    deletion_vectors: InlineDeletionVectors,
) -> Vec<DeleteFile> {
    let (mut setup, catalog, _table, _ctx) = create("anchor").await;
    setup.deletion_vectors = deletion_vectors;
    let config = VortexConfig {
        deletion_mode: DeletionMode::Position,
        compaction_trigger_files: 1_000_000,
        compaction_trigger_protected_snapshots: 1_000_000,
        compaction_trigger_snapshot_age_ms: 0,
        compaction_background_interval_ms: 0,
        ..vortex_config()
    };
    let (data_url, _, table, ctx) =
        add_dataset_with_config(&setup, &catalog, "refreshed", &["id"], config).await;
    let table_id = catalog
        .get_table("refreshed")
        .await
        .expect("table")
        .table_id;
    let rows = |ids: std::ops::Range<i64>, add: i64| {
        rows_batch(&ids.map(|id| (id, id * 10 + add)).collect::<Vec<_>>())
    };
    let mut expected = (0, 0);
    for add in [10_000, 20_000] {
        let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[vec![rows(0..4000, 0), rows(repeated.clone(), add)]],
            schema(),
            None,
        )
        .expect("input");
        let insert = table
            .insert_into(
                &ctx.state(),
                input,
                datafusion_expr::dml::InsertOp::Overwrite,
            )
            .await
            .expect("plan the refresh");
        datafusion::physical_plan::collect(insert, ctx.task_ctx())
            .await
            .expect("refresh");
        expected = (
            4000,
            expected_sum(0, 3999) + add * (repeated.end - repeated.start),
        );
        assert_eq!(
            count_and_sum(&ctx, "refreshed").await,
            expected,
            "refreshed, {add} added"
        );
    }
    let vectors = catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("deletion vectors");
    table.drain_in_flight_maintenance().await.expect("drain");
    drop((table, ctx, catalog));

    let (catalog, table, ctx) = reopen_in(&setup.store, &data_url, "refreshed").await;
    assert_eq!(
        count_and_sum(&ctx, "refreshed").await,
        expected,
        "restarted"
    );
    assert!(
        table.force_full_compaction().await.expect("compact"),
        "it rewrote the files"
    );
    assert_eq!(
        count_and_sum(&ctx, "refreshed").await,
        expected,
        "compacted"
    );
    table.drain_in_flight_maintenance().await.expect("drain");
    drop((table, ctx, catalog));

    let (_catalog, _table, ctx) = reopen_in(&setup.store, &data_url, "refreshed").await;
    assert_eq!(
        count_and_sum(&ctx, "refreshed").await,
        expected,
        "restarted after the compaction"
    );
    vectors
}

/// A refresh that hides repeated keys in one data file records one deletion
/// vector.
#[tokio::test]
async fn a_refresh_with_a_repeated_key_in_one_file_keeps_its_last_row() {
    let vectors = refresh_with_repeated_keys(0..1, InlineDeletionVectors::default()).await;
    assert_eq!(vectors.len(), 1);
}

/// A refresh that hides repeated keys in several data files records a deletion
/// vector for each, all in its one commit.
#[tokio::test]
async fn a_refresh_with_repeated_keys_in_several_files_keeps_their_last_rows() {
    let vectors = refresh_with_repeated_keys(0..4000, InlineDeletionVectors::default()).await;
    assert!(vectors.len() > 1, "the refresh wrote several data files");
    assert!(vectors.iter().all(DeleteFile::is_inline));
}

/// The same with the deletion vectors in objects instead of in the record.
#[tokio::test]
async fn a_refresh_with_repeated_keys_and_vector_objects_keeps_their_last_rows() {
    let vectors = refresh_with_repeated_keys(0..4000, InlineDeletionVectors::Never).await;
    assert!(vectors.len() > 1, "the refresh wrote several data files");
    assert!(!vectors.iter().any(DeleteFile::is_inline));
}

/// A dataset's data path is recorded relative to the location and read back
/// resolved against the URL the catalog was opened at: the catalog recognizes
/// its datasets' data in both forms, and only under that URL, so a drop deletes
/// the folder of a copied location and never takes another bucket's data for
/// its own.
#[tokio::test]
async fn the_catalog_recognizes_its_datasets_data_in_both_recorded_forms() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&store),
        Path::from("moved/cayenne/v1/catalog"),
        "s3://bucket/moved/cayenne/v1",
    )
    .await
    .expect("open the catalog");
    catalog.init().await.expect("init");
    let cases = [
        ("s3://bucket/moved/cayenne/v1/datasets/orders-1/data", true),
        ("s3://bucket/moved/cayenne/v1/datasets/orders-1/data/", true),
        ("datasets/orders-1/data", true),
        ("datasets/orders-1/data/", true),
        ("datasets/orders-1/log", false),
        ("datasets//data", false),
        ("s3://other/moved/cayenne/v1/datasets/orders-1/data", false),
        ("s3://bucket/state/cayenne/v1/datasets/orders-1/data", false),
        ("s3://bucket/moved/cayenne/v1/datasets/orders-1/log", false),
        ("/var/spice/data/orders", false),
    ];
    for (path, expected) in cases {
        assert_eq!(
            catalog.holds_data_at(path),
            expected,
            "holds_data_at({path})"
        );
    }
}

/// A location whose path needs percent-encoding is opened by its configured
/// string, with its keys decoded once (`state dir`, `state-dir`, `state%20dir`):
/// the catalog recognizes its datasets' data by any URL spelling of those keys,
/// only under that location, and never under the keys another decoding gives.
#[tokio::test]
async fn the_catalog_recognizes_its_datasets_data_under_a_percent_encoded_location() {
    let cases = [
        (
            "state dir",
            "s3://bucket/state dir/cayenne/v1",
            vec![
                (
                    "s3://bucket/state%20dir/cayenne/v1/datasets/orders-1/data",
                    true,
                ),
                (
                    "s3://bucket/state dir/cayenne/v1/datasets/orders-1/data",
                    true,
                ),
                ("datasets/orders-1/data", true),
                (
                    "s3://other/state%20dir/cayenne/v1/datasets/orders-1/data",
                    false,
                ),
                (
                    "s3://bucket/state%2520dir/cayenne/v1/datasets/orders-1/data",
                    false,
                ),
            ],
        ),
        (
            "state-dir",
            "s3://bucket/state%2Ddir/cayenne/v1",
            vec![
                (
                    "s3://bucket/state-dir/cayenne/v1/datasets/orders-1/data",
                    true,
                ),
                (
                    "s3://bucket/state%2ddir/cayenne/v1/datasets/orders-1/data",
                    true,
                ),
                (
                    "s3://bucket/%73tate-dir/cayenne/v1/datasets/orders-1/data",
                    true,
                ),
                (
                    "s3://bucket/state%252Ddir/cayenne/v1/datasets/orders-1/data",
                    false,
                ),
            ],
        ),
        (
            "state%20dir",
            "s3://bucket/state%2520dir/cayenne/v1",
            vec![
                (
                    "s3://bucket/state%2520dir/cayenne/v1/datasets/orders-1/data",
                    true,
                ),
                (
                    "s3://bucket/state%20dir/cayenne/v1/datasets/orders-1/data",
                    false,
                ),
            ],
        ),
    ];
    for (folder, location, paths) in cases {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            Path::parse(format!("{folder}/cayenne/v1/catalog")).expect("catalog prefix"),
            location,
        )
        .await
        .expect("open the catalog");
        catalog.init().await.expect("init");
        for (path, expected) in paths {
            assert_eq!(
                catalog.holds_data_at(path),
                expected,
                "opened at {location}: holds_data_at({path})"
            );
        }
    }
}

/// The deletion vectors of a dataset whose data is in the location, as objects.
async fn deletion_vector_objects(bucket: &InMemory, prefix: &str) -> usize {
    let metas: Vec<ObjectMeta> = bucket
        .list(Some(&Path::from(prefix)))
        .try_collect()
        .await
        .expect("list the dataset's data");
    metas
        .iter()
        .filter(|meta| has_extension(meta.location.as_ref(), &["arrow"]))
        .count()
}

/// A steady change stream of updates and deletes at a fixed rate, one commit per
/// cycle, into a keyed table loaded once, with background compaction running as the
/// accelerator runs it: the deletion vectors in the location stay under a bound and
/// do not trend upward, and the table matches the source, live and reopened from the
/// store alone. The loaded rows stay in the current snapshot, below every later
/// deletion vector, and the updates hit the same keys again and again, so the
/// deletion index stays as small as the table and its own triggers never fire; one
/// vector a commit would pile up unless the vectors themselves bring on the rewrite
/// that applies them. That rewrite retires them, and the retirement sweep deletes
/// their objects once the retention has passed; each cycle ends the retention of
/// what is retired so far, so the objects counted are the live vectors and those
/// retired within the cycle.
///
/// The count is a sawtooth: two vectors a cycle until the rewrite's trigger, then
/// back down to what was written while the rewrite ran. Rewrites are paced to a
/// tenth of the time, so how far a tooth climbs past the trigger depends on how
/// long the previous rewrite took, which a busy machine stretches; the peaks are
/// bounded but say nothing about a trend. The floor the count falls back to does:
/// it rises only when rewrites leave vectors behind, and the count stays up once
/// the stream stops only when rewrites no longer run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deletion_vectors_stay_bounded_under_a_steady_change_stream() {
    const KEYS: i64 = 4_000;
    const CYCLES: usize = 300;
    const BOUND: usize = 200;
    // `DELETION_VECTOR_RECLAIM_TRIGGER`: the key deletion vectors at which a rewrite is due.
    const RECLAIM_TRIGGER: usize = 64;
    // Eight cycles of vectors: what one slow rewrite may leave beyond the floor.
    const FLOOR_SLACK: usize = 16;
    let name = "dv_churn";
    let (mut setup, catalog) = KeyedSetup::new(name).await;
    let store = setup.store(None);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let config = VortexConfig {
        compaction_background_interval_ms: 50,
        ..cdc_config(CdcDurability::Memory)
    };
    let (table, ctx) = setup.create(name, &store, catalog, config).await;
    table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    // Background compaction, as the accelerator starts it for every table.
    assert!(
        table.spawn_background_compaction(Arc::new(tokio::sync::Semaphore::new(1))),
        "background compaction"
    );

    // The initial load replaces the table's rows, as a dataset's first refresh does:
    // they go into the current snapshot, below every later change.
    let mut model: std::collections::BTreeMap<i64, i64> = (1..=KEYS).map(|id| (id, id)).collect();
    let seed: Vec<(i64, i64)> = model.iter().map(|(id, v)| (*id, *v)).collect();
    let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[vec![rows_batch(&seed)]],
        schema(),
        None,
    )
    .expect("seed input");
    let plan = table
        .insert_into(
            &ctx.state(),
            input,
            datafusion::logical_expr::dml::InsertOp::Overwrite,
        )
        .await
        .expect("plan the initial load");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("initial load");

    let mut samples = Vec::with_capacity(CYCLES);
    for round in 0..i64::try_from(CYCLES).expect("small") {
        // `UPDATE … WHERE id % 97 = round % 97`, then `DELETE … WHERE id % 991 = round % 991`.
        let updates: Vec<(i64, i64)> = model
            .iter()
            .filter(|(id, _)| *id % 97 == round % 97)
            .map(|(id, v)| (*id, v + 1))
            .collect();
        if !updates.is_empty() {
            cdc_upsert(&table, &updates).await;
            model.extend(updates);
        }
        let deletes: Vec<i64> = model
            .keys()
            .copied()
            .filter(|id| id % 991 == round % 991)
            .collect();
        if !deletes.is_empty() {
            cdc_delete(&table, &deletes).await;
            for id in &deletes {
                model.remove(id);
            }
        }
        table.checkpoint_mem_tier().await.expect("checkpoint");
        tokio::time::sleep(Duration::from_millis(20)).await;
        // The first sweep observes what is retired so far, the second deletes it.
        table.sweep_retired_files_now().await;
        table.elapse_data_file_retention();
        table.sweep_retired_files_now().await;
        samples.push(deletion_vector_objects(&setup.bucket, &setup.data_prefix).await);
    }
    // Once the stream stops, a due rewrite still runs, and the sweep that follows
    // takes the count below its trigger; the pace delays the rewrite by at most
    // nine times the previous one.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut after_stream = deletion_vector_objects(&setup.bucket, &setup.data_prefix).await;
    while after_stream >= RECLAIM_TRIGGER && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
        table.sweep_retired_files_now().await;
        table.elapse_data_file_retention();
        table.sweep_retired_files_now().await;
        after_stream = deletion_vector_objects(&setup.bucket, &setup.data_prefix).await;
    }
    table.drain_in_flight_maintenance().await.expect("drain");
    let expected: Vec<(i64, i64)> = model.into_iter().collect();
    let live = sorted_rows(&ctx, name).await;
    table.quiesce().await;
    drop((table, ctx));
    let (_reopened, reopened_ctx, _) = setup.reopen(name, &store).await;
    let reopened = sorted_rows(&reopened_ctx, name).await;

    let third = samples.len() / 3;
    let peak = samples.iter().copied().max().unwrap_or(0);
    let middle_floor = samples[third..2 * third].iter().copied().min().unwrap_or(0);
    let last_floor = samples[2 * third..].iter().copied().min().unwrap_or(0);
    let every_tenth: Vec<usize> = samples.iter().copied().step_by(10).collect();
    assert!(
        live == expected && reopened == expected,
        "the table matches the source: {} rows live and {} reopened, {} expected",
        live.len(),
        reopened.len(),
        expected.len()
    );
    assert!(
        peak <= BOUND && last_floor <= middle_floor + FLOOR_SLACK && after_stream < RECLAIM_TRIGGER,
        "deletion vectors stay under {BOUND} with no upward trend: peak {peak}, middle-third floor {middle_floor}, last-third floor {last_floor}, {after_stream} once the stream stopped, every tenth cycle {every_tenth:?}"
    );
}

/// The retirement sweep of a dataset whose data is in the location deletes what
/// the committed state names and lists nothing: the snapshot an initial load
/// replaces holds no committed file, so the load retires no file and the sweep
/// has nothing to delete and no reason to list it. Anything an unfinished write
/// left there is the orphan sweep's.
#[tokio::test]
async fn retiring_a_snapshot_with_no_committed_files_lists_nothing() {
    let (setup, catalog, table, ctx) = create("facts").await;
    run(
        &ctx,
        "INSERT OVERWRITE facts SELECT value AS id, value * 10 AS v FROM generate_series(1, 2000)",
    )
    .await;
    run(
        &ctx,
        "INSERT INTO facts SELECT value AS id, value * 10 AS v FROM generate_series(2001, 2500)",
    )
    .await;
    let table_id = table.metadata().table_id.clone();
    let retired_before = catalog
        .retired_files(&table_id)
        .await
        .expect("read the retirement record")
        .unwrap_or_default();

    setup.counting.watch(&setup.data_prefix);
    table.reclaim_retired_snapshots_now().await;
    let lists = setup.counting.lists();
    let retired_after = catalog
        .retired_files(&table_id)
        .await
        .expect("read the retirement record")
        .unwrap_or_default();

    assert_eq!(
        (
            retired_before.len(),
            retired_after.len(),
            lists,
            count_and_sum(&ctx, "facts").await
        ),
        (0, 0, 0, (2500, expected_sum(1, 2500))),
        "the replaced snapshot held no file to retire, and the sweep lists nothing"
    );
}

/// The directories of `name`'s current and protected snapshots under its data
/// prefix `data_prefix`, sorted.
async fn live_snapshot_dirs(
    catalog: &Arc<dyn MetadataCatalog>,
    name: &str,
    data_prefix: &str,
) -> Vec<String> {
    let stored = catalog.get_table(name).await.expect("stored table");
    let mut dirs: Vec<String> = catalog
        .get_all_snapshot_sequences(&stored.table_id)
        .await
        .expect("protected snapshots")
        .into_keys()
        .chain(std::iter::once(stored.current_snapshot_id))
        .map(|id| format!("{data_prefix}/{}/{id}", stored.table_id))
        .collect();
    dirs.sort();
    dirs.dedup();
    dirs
}

/// Wait until neither table has maintenance scheduled or running.
async fn settle(tables: &[&Arc<CayenneTableProvider>]) {
    for table in tables {
        table.drain_in_flight_maintenance().await.expect("drain");
    }
}

/// The LIST requests on the watched prefixes since the last call, as
/// `(phase, count, prefixes)`, and the counter reset.
fn lists_of(setup: &Setup, watched: &[&str], phase: &str) -> (String, usize, Vec<String>) {
    let mut listed = setup.counting.listed();
    listed.sort();
    let seen = (phase.to_string(), setup.counting.lists(), listed);
    setup.counting.watch(watched[0]);
    for prefix in &watched[1..] {
        setup.counting.watch_also(prefix);
    }
    seen
}

/// The writes and the maintenance of a dataset whose data is in the location
/// list nothing: its committed state names every file it keeps and every
/// snapshot it retired, so the cleanup that follows a commit deletes by name,
/// and a filtered `DELETE` finds its rows in the files each live snapshot's
/// committed state names. Covers appends, a full refresh, compaction, a
/// position `DELETE`, change-stream upserts and deletes, memory-tier
/// checkpoints, a key `DELETE` over the current and protected snapshots, and
/// the follow-up passes after the cleanup grace. The orphan sweep, the only
/// listing such a dataset's maintenance makes, never runs in its first interval
/// after the table opened, so every LIST counted here comes from somewhere else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_and_maintenance_of_a_placed_dataset_list_nothing() {
    // Longer than the snapshot cleanup grace (5 s), so a pass a commit deferred
    // for a young or recently listed snapshot comes back inside the test.
    const PAST_THE_GRACE: Duration = Duration::from_secs(7);
    let (setup, catalog, events, ctx) = create_with_config(
        "events",
        // The small-files compaction suite's settings: every write is a small
        // file, and three of them qualify the small tier.
        VortexConfig {
            compaction_trigger_files: 3,
            target_vortex_file_size_mb: 1,
            compaction_max_levels: 3,
            compaction_max_files_per_pick: 3,
            compaction_background_interval_ms: 0,
            ..vortex_config()
        },
    )
    .await;
    let cdc = VortexConfig {
        compaction_trigger_files: 2,
        compaction_trigger_protected_snapshots: 2,
        ..cdc_config(CdcDurability::Memory)
    };
    let events_id = events.metadata().table_id.clone();
    let (_, changes_prefix, changes, changes_ctx) =
        add_dataset_with_config(&setup, &catalog, "changes", &["id"], cdc).await;
    changes.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    let watched = [setup.data_prefix.as_str(), changes_prefix.as_str()];
    let tables = [&events, &changes];
    let mut phases = Vec::new();
    lists_of(&setup, &watched, "start");

    // Appends, each committed and followed by its post-write maintenance.
    for first in (1..=5000).step_by(1000) {
        run(
            &ctx,
            &format!(
                "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series({first}, {})",
                first + 999
            ),
        )
        .await;
        // A restore point taken after the commit, as a dataset with snapshots
        // takes one after each refresh: releasing it runs the cleanup.
        drop(events.hold_file_deletions().await);
        settle(&tables).await;
    }
    phases.push(lists_of(&setup, &watched, "appends"));

    // A full refresh retires the snapshot the appends went into.
    run(
        &ctx,
        "INSERT OVERWRITE events SELECT value AS id, value * 10 AS v FROM generate_series(1, 3000)",
    )
    .await;
    settle(&tables).await;
    let retired_after_refresh = catalog
        .retired_files(&events_id)
        .await
        .expect("read the retirement record")
        .unwrap_or_default()
        .len();
    phases.push(lists_of(&setup, &watched, "full refresh"));

    // More appends into the current snapshot, then compaction of its small files
    // (inline after a write, or the pass below), which rewrites it under a new id.
    let current = || async {
        catalog
            .get_table("events")
            .await
            .expect("stored table")
            .current_snapshot_id
    };
    let retired_count = || async {
        catalog
            .retired_files(&events_id)
            .await
            .expect("read the retirement record")
            .unwrap_or_default()
            .len()
    };
    let before_compaction = current().await;
    let retired_before_compaction = retired_count().await;
    for first in (3001..=6000).step_by(1000) {
        run(
            &ctx,
            &format!(
                "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series({first}, {})",
                first + 999
            ),
        )
        .await;
    }
    settle(&tables).await;
    for _ in 0..40 {
        if current().await != before_compaction
            || events
                .compact_current_snapshot_small_files()
                .await
                .expect("compact")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    settle(&tables).await;
    // A compaction rewrites the snapshot under a new id, or, committed in
    // place, keeps the id and retires the files it merged; appends retire none.
    let compacted =
        current().await != before_compaction || retired_count().await > retired_before_compaction;
    phases.push(lists_of(&setup, &watched, "compaction"));

    // A position delete writes a deletion vector. Its scan reads the files the
    // current snapshot's committed state names, and the maintenance after it
    // lists nothing.
    run(&ctx, "DELETE FROM events WHERE id >= 1001 AND id <= 1500").await;
    settle(&tables).await;
    phases.push(lists_of(&setup, &watched, "delete"));

    // A keyed change stream: a load, upserts and deletes into the memory tier,
    // checkpoints that publish protected snapshots and deletion vectors, and a
    // merge of those snapshots.
    let mut model: std::collections::BTreeMap<i64, i64> =
        (1..=2000).map(|id| (id, id * 10)).collect();
    let seed: Vec<(i64, i64)> = model.iter().map(|(id, v)| (*id, *v)).collect();
    let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[vec![rows_batch(&seed)]],
        schema(),
        None,
    )
    .expect("seed input");
    let plan = changes
        .insert_into(
            &changes_ctx.state(),
            input,
            datafusion::logical_expr::dml::InsertOp::Overwrite,
        )
        .await
        .expect("plan the load");
    datafusion::physical_plan::collect(plan, changes_ctx.task_ctx())
        .await
        .expect("load");
    settle(&tables).await;
    for round in 0..4_i64 {
        let updates: Vec<(i64, i64)> = (1..=2000)
            .filter(|id| id % 5 == round)
            .map(|id| (id, id * 10 + round + 1))
            .collect();
        cdc_upsert(&changes, &updates).await;
        model.extend(updates);
        let deletes: Vec<i64> = (1..=2000).filter(|id| id % 97 == round).collect();
        cdc_delete(&changes, &deletes).await;
        for id in &deletes {
            model.remove(id);
        }
        changes.checkpoint_mem_tier().await.expect("checkpoint");
        settle(&tables).await;
    }
    let merged = changes
        .compact_protected_snapshots_subset(usize::MAX)
        .await
        .expect("merge protected snapshots");
    settle(&tables).await;
    phases.push(lists_of(&setup, &watched, "change stream"));

    // A SQL `DELETE` on the keyed table by a filter that is not a key list scans
    // its current and protected snapshots, each from its committed state.
    let keyed_deleted_in = live_snapshot_dirs(&catalog, "changes", &changes_prefix).await;
    assert!(
        keyed_deleted_in.len() > 1,
        "the key delete scans a protected snapshot besides the current one: {keyed_deleted_in:?}"
    );
    run(
        &changes_ctx,
        "DELETE FROM changes WHERE id >= 100 AND id <= 110",
    )
    .await;
    model.retain(|id, _| !(100..=110).contains(id));
    settle(&tables).await;
    phases.push(lists_of(&setup, &watched, "keyed delete"));

    // The passes a commit defers for a young snapshot come back after the grace.
    tokio::time::sleep(PAST_THE_GRACE).await;
    settle(&tables).await;
    phases.push(lists_of(&setup, &watched, "after the grace"));

    // The retired snapshots' files are deleted by name, and the record forgets them.
    for table in tables {
        table.reclaim_retired_snapshots_now().await;
    }
    settle(&tables).await;
    phases.push(lists_of(&setup, &watched, "retired sweep"));

    let events_expected: Vec<i64> = (1..=6000)
        .filter(|id| !(1001..=1500).contains(id))
        .collect();
    let events_rows = count_and_sum(&ctx, "events").await;
    let changes_rows = sorted_rows(&changes_ctx, "changes").await;
    let retired_at_end = catalog
        .retired_files(&events_id)
        .await
        .expect("read the retirement record")
        .unwrap_or_default()
        .len();
    let named: std::collections::HashSet<String> = catalog
        .get_all_snapshot_files(&events_id)
        .await
        .expect("manifest")
        .into_iter()
        // A placed table is flat: a row's path is relative to the table.
        .map(|file| format!("{}/{events_id}/{}", setup.data_prefix, file.file_path))
        .collect();
    let unnamed: Vec<String> = objects_under(&setup, &setup.data_prefix, ".vortex")
        .await
        .into_iter()
        .filter(|key| !named.contains(key))
        .collect();

    let expected_lists: Vec<(String, usize, Vec<String>)> = phases
        .iter()
        .map(|(phase, _, _)| (phase.clone(), 0, Vec::new()))
        .collect();
    assert_eq!(
        phases, expected_lists,
        "LIST requests on the data prefixes, by phase"
    );
    assert_eq!(
        (
            events_rows,
            changes_rows,
            retired_after_refresh > 0,
            compacted,
            merged,
            retired_at_end,
            unnamed,
        ),
        (
            (
                i64::try_from(events_expected.len()).expect("small"),
                events_expected.iter().map(|id| id * 10).sum::<i64>()
            ),
            model.into_iter().collect::<Vec<_>>(),
            true,
            true,
            true,
            0,
            Vec::<String>::new(),
        ),
        "rows, a retired snapshot after the refresh, compaction and merge committed, every retired snapshot forgotten, no data file left that the manifest does not name"
    );
}

/// The rows a `DELETE` statement reports and removes.
async fn deleted_by(ctx: &SessionContext, sql: &str) -> u64 {
    let batches = ctx
        .sql(sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .expect("count")
        .value(0)
}

/// The keys of the `.vortex` objects directly in `name`'s flat directory, where
/// a placed table's current snapshot writes, that no commit names.
async fn unnamed_current_files(
    setup: &Setup,
    catalog: &Arc<dyn MetadataCatalog>,
    name: &str,
) -> Vec<String> {
    let stored = catalog.get_table(name).await.expect("stored table");
    let named: std::collections::HashSet<String> = catalog
        .get_all_snapshot_files(&stored.table_id)
        .await
        .expect("manifest")
        .into_iter()
        .map(|file| {
            format!(
                "{}/{}/{}",
                setup.data_prefix, stored.table_id, file.file_path
            )
        })
        .collect();
    let current = format!("{}/{}/", setup.data_prefix, stored.table_id);
    objects_under(setup, &current, ".vortex")
        .await
        .into_iter()
        .filter(|key| !key[current.len()..].contains('/') && !named.contains(key))
        .collect()
}

/// The last `/`-separated segment of `path`.
fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// A filtered `DELETE` that runs while an append has uploaded its files into the
/// current snapshot and not committed them acts on the committed rows alone: it
/// reports and removes only those, writes no deletion vector for a file no
/// commit names, and the append then commits every one of its rows (or, when it
/// is abandoned, leaves no row behind). Same outcome as the `DELETE` running
/// first and the append after it, which is the order of their commits.
async fn a_filtered_delete_acts_only_on_committed_rows(append_commits: bool) {
    let (setup, catalog, table, ctx) = create("events").await;
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    table.drain_in_flight_maintenance().await.expect("drain");
    let table_id = table.metadata().table_id.clone();

    // A change-stream append: its files are uploaded into the current snapshot
    // when this returns, and it commits them only in `finish`.
    let appended: Vec<(i64, i64)> = (1001..=2000).map(|id| (id, id * 10)).collect();
    let batch = rows_batch(&appended);
    let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter([Ok(batch)]),
        ),
    );
    let write = table
        .write_cdc_append_stream(stream, &SessionContext::new().task_ctx())
        .await
        .expect("stage the append");
    let uncommitted = unnamed_current_files(&setup, &catalog, "events").await;
    assert!(
        write.has_pending_finalize() && !uncommitted.is_empty(),
        "the append has files in the current snapshot that no commit names: pending {}, files {uncommitted:?}",
        write.has_pending_finalize()
    );

    // Matches ids 501..=1000 committed, and every appended row.
    let deleted = deleted_by(&ctx, "DELETE FROM events WHERE v > 5000").await;
    let vectors_on_uncommitted: Vec<String> = catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("deletion vectors")
        .into_iter()
        .filter_map(|vector| vector.source_data_file_path)
        .filter(|data_file| {
            uncommitted
                .iter()
                .any(|key| file_name(key) == file_name(data_file))
        })
        .collect();

    let expected = if append_commits {
        write.finish().await.expect("the append commits");
        (1500, expected_sum(1, 500) + expected_sum(1001, 2000))
    } else {
        drop(write);
        (500, expected_sum(1, 500))
    };
    table.drain_in_flight_maintenance().await.expect("drain");
    let live = count_and_sum(&ctx, "events").await;
    drop((table, ctx, catalog));
    let (_catalog, _table, reopened_ctx) = reopen_in(&setup.store, &setup.data_url, "events").await;
    let reopened = count_and_sum(&reopened_ctx, "events").await;
    assert_eq!(
        (deleted, vectors_on_uncommitted, live, reopened),
        (500, Vec::<String>::new(), expected, expected),
        "rows the DELETE reported, deletion vectors naming the append's uncommitted files, rows live and after a reopen (append commits: {append_commits})"
    );
}

#[tokio::test]
async fn a_filtered_delete_during_an_append_leaves_the_appended_rows() {
    a_filtered_delete_acts_only_on_committed_rows(true).await;
}

#[tokio::test]
async fn a_filtered_delete_during_an_abandoned_append_names_none_of_its_files() {
    a_filtered_delete_acts_only_on_committed_rows(false).await;
}

/// `(id, v)` rows.
type Rows = Vec<(i64, i64)>;

/// How a key delete reaches a keyed table.
#[derive(Clone, Copy, Debug)]
enum KeyDelete {
    /// A SQL `DELETE` whose filter is a list of keys.
    Sql,
    /// The change sink's key delete.
    ChangeStream,
    /// A SQL `UPDATE` of a list of keys, which deletes their rows by key and
    /// writes their new versions.
    Update,
}

/// Where a keyed table's change-stream append stages its rows.
#[derive(Clone, Copy, Debug)]
enum AppendTarget {
    /// No `on_conflict` and no key deleted yet: the current snapshot. The
    /// append holds new keys only.
    Current,
    /// No `on_conflict`, after key 700 was deleted: a protected snapshot. The
    /// append inserts key 700 again.
    ProtectedAfterDelete,
    /// `on_conflict: upsert`: a protected snapshot. The append supersedes
    /// committed key 700.
    ProtectedUpsert,
}

/// A key delete issued while a change-stream append has uploaded its files and
/// not committed them, live and after a reopen from the store:
///
/// - on a table without `on_conflict`, whose appends hold only keys it does
///   not, the delete acts on the rows committed when it takes the write lock
///   and does not wait for the append, which then commits every one of its
///   rows: the serial order delete, then append;
/// - on an upserting table, whose append can hold a new version of a committed
///   key, the delete waits for the append to commit and then acts on its rows
///   too: no key it names keeps a row, the serial order append, then delete.
///   An `UPDATE` is ordered the same way.
async fn a_key_delete_during_an_append(how: KeyDelete, target: AppendTarget) {
    let config = VortexConfig {
        deletion_mode: DeletionMode::Key,
        compaction_trigger_files: 1_000_000,
        compaction_trigger_protected_snapshots: 1_000_000,
        compaction_trigger_snapshot_age_ms: 0,
        compaction_background_interval_ms: 0,
        ..vortex_config()
    };
    let upserts = matches!(target, AppendTarget::ProtectedUpsert);
    let on_conflict =
        upserts.then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()])));
    let (setup, _catalog, table, ctx) =
        create_keyed_with_config("events", &["id"], on_conflict, config).await;
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    if matches!(target, AppendTarget::ProtectedAfterDelete) {
        run(&ctx, "DELETE FROM events WHERE id IN (700)").await;
    }
    table.drain_in_flight_maintenance().await.expect("drain");

    // A change-stream append of keys 1001..=2000 and, unless the table would
    // then hold key 700 twice, of key 700 again: its files are uploaded when
    // this returns, and it commits them only in `finish`. Key 500 is committed,
    // key 700 is in the append, key 1500 only there.
    let mut appended: Vec<(i64, i64)> = (1001..=2000).map(|id| (id, id * 10)).collect();
    let named: Vec<i64> = if matches!(target, AppendTarget::Current) {
        vec![500, 1500]
    } else {
        appended.push((700, 7001));
        vec![500, 700, 1500]
    };
    let batch = rows_batch(&appended);
    let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter([Ok(batch)]),
        ),
    );
    let write = table
        .write_cdc_append_stream(stream, &SessionContext::new().task_ctx())
        .await
        .expect("stage the append");
    assert!(
        write.has_pending_finalize(),
        "the append is uploaded and not committed"
    );

    let keys = named
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let delete = {
        let (ctx, table, named) = (ctx.clone(), Arc::clone(&table), named.clone());
        tokio::spawn(async move {
            match how {
                KeyDelete::Sql => Some(
                    deleted_by(&ctx, &format!("DELETE FROM events WHERE id IN ({keys})")).await,
                ),
                KeyDelete::ChangeStream => {
                    cdc_delete(&table, &named).await;
                    None
                }
                KeyDelete::Update => Some(
                    deleted_by(
                        &ctx,
                        &format!("UPDATE events SET v = -1 WHERE id IN ({keys})"),
                    )
                    .await,
                ),
            }
        })
    };
    let (waited_for_the_append, reported) = if upserts {
        // What is under test is that the delete does NOT finish while the
        // append is uncommitted, so there is no condition to poll: give it time.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let waited = !delete.is_finished();
        write.finish().await.expect("the append commits");
        let reported = tokio::time::timeout(Duration::from_secs(30), delete)
            .await
            .expect("the delete finishes once the append committed")
            .expect("join the delete");
        (waited, reported)
    } else {
        // The append commits only after the delete finishes, so a delete that
        // waited for it would time out here.
        let reported = tokio::time::timeout(Duration::from_secs(30), delete)
            .await
            .expect("the delete finishes while the append is uncommitted")
            .expect("join the delete");
        write.finish().await.expect("the append commits");
        (false, reported)
    };
    table.drain_in_flight_maintenance().await.expect("drain");

    // Without `on_conflict` the delete acts on the committed key 500 alone;
    // after an upsert in flight it acts on every key it names.
    let acted_on: Vec<i64> = if upserts { named.clone() } else { vec![500] };
    let gone: &[i64] = if matches!(how, KeyDelete::Update) {
        &[]
    } else {
        &acted_on
    };
    let expected: Vec<(i64, i64)> = (1..=2000)
        .filter(|id| !gone.contains(id))
        .map(|id| match id {
            _ if matches!(how, KeyDelete::Update) && acted_on.contains(&id) => (id, -1),
            700 if !matches!(target, AppendTarget::Current) => (id, 7001),
            _ => (id, id * 10),
        })
        .collect();
    // The rows a SQL `DELETE` reports, checked where they are all in the
    // current snapshot. The change stream's count is not exact.
    let expected_reported = match (how, target) {
        (KeyDelete::Sql, AppendTarget::Current) => Some(1),
        _ => None,
    };
    let reported = expected_reported.and(reported);
    let live = sorted_rows(&ctx, "events").await;
    drop((table, ctx));
    let (_catalog, _table, reopened_ctx) = reopen_in(&setup.store, &setup.data_url, "events").await;
    let reopened = sorted_rows(&reopened_ctx, "events").await;
    // (expected rows missing, rows not expected)
    let differs = |rows: &[(i64, i64)]| -> [Rows; 2] {
        [
            expected
                .iter()
                .filter(|row| !rows.contains(row))
                .copied()
                .collect(),
            rows.iter()
                .filter(|row| !expected.contains(row))
                .copied()
                .collect(),
        ]
    };
    assert_eq!(
        (
            waited_for_the_append,
            reported,
            differs(&live),
            live == expected,
            differs(&reopened),
            reopened == expected
        ),
        (
            upserts,
            expected_reported,
            [Vec::new(), Vec::new()],
            true,
            [Vec::new(), Vec::new()],
            true
        ),
        "the delete waited for the append, rows it reported, rows (missing, unexpected) and exact multiset live and after a reopen ({how:?}, append into {target:?})"
    );
}

#[tokio::test]
async fn a_sql_key_delete_during_an_append_leaves_the_appended_rows() {
    a_key_delete_during_an_append(KeyDelete::Sql, AppendTarget::Current).await;
}

#[tokio::test]
async fn a_change_stream_key_delete_during_an_append_leaves_the_appended_rows() {
    a_key_delete_during_an_append(KeyDelete::ChangeStream, AppendTarget::Current).await;
}

#[tokio::test]
async fn a_sql_key_delete_during_an_append_after_a_delete_leaves_the_appended_rows() {
    a_key_delete_during_an_append(KeyDelete::Sql, AppendTarget::ProtectedAfterDelete).await;
}

#[tokio::test]
async fn a_change_stream_key_delete_during_an_append_after_a_delete_leaves_the_appended_rows() {
    a_key_delete_during_an_append(KeyDelete::ChangeStream, AppendTarget::ProtectedAfterDelete)
        .await;
}

#[tokio::test]
async fn a_sql_key_delete_waits_for_an_upsert_in_flight() {
    a_key_delete_during_an_append(KeyDelete::Sql, AppendTarget::ProtectedUpsert).await;
}

#[tokio::test]
async fn a_change_stream_key_delete_waits_for_an_upsert_in_flight() {
    a_key_delete_during_an_append(KeyDelete::ChangeStream, AppendTarget::ProtectedUpsert).await;
}

#[tokio::test]
async fn an_update_waits_for_an_upsert_in_flight() {
    a_key_delete_during_an_append(KeyDelete::Update, AppendTarget::ProtectedUpsert).await;
}

/// A SQL key-list `DELETE` reports every row it deletes, also rows a committed
/// change-stream append put in a protected snapshot: key 500 is in the current
/// snapshot, keys 700 and 1500 only in the protected one.
async fn a_sql_key_delete_counts_rows_in_a_protected_snapshot(upserts: bool, delete_all: bool) {
    let config = VortexConfig {
        deletion_mode: DeletionMode::Key,
        compaction_trigger_files: 1_000_000,
        compaction_trigger_protected_snapshots: 1_000_000,
        compaction_trigger_snapshot_age_ms: 0,
        compaction_background_interval_ms: 0,
        ..vortex_config()
    };
    let on_conflict =
        upserts.then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()])));
    let (setup, _catalog, table, ctx) =
        create_keyed_with_config("events", &["id"], on_conflict, config).await;
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    if !upserts {
        // Without `on_conflict` the append may hold key 700 again only once
        // its committed row is gone.
        run(&ctx, "DELETE FROM events WHERE id IN (700)").await;
    }
    // Key 1 is deleted and not written again: a delete must not count it.
    run(&ctx, "DELETE FROM events WHERE id IN (1)").await;
    table.drain_in_flight_maintenance().await.expect("drain");

    let mut appended: Vec<(i64, i64)> = (1001..=2000).map(|id| (id, id * 10)).collect();
    appended.push((700, 7001));
    let batch = rows_batch(&appended);
    let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter([Ok(batch)]),
        ),
    );
    let write = table
        .write_cdc_append_stream(stream, &SessionContext::new().task_ctx())
        .await
        .expect("stage the append");
    write.finish().await.expect("the append commits");
    table.drain_in_flight_maintenance().await.expect("drain");

    if delete_all {
        // A `DELETE` without a filter reports every live row: 1999, after the
        // append put key 700 back and with key 1 gone.
        let live = sorted_rows(&ctx, "events").await.len();
        let reported = deleted_by(&ctx, "DELETE FROM events").await;
        let after = sorted_rows(&ctx, "events").await.len();
        drop((table, ctx));
        let (_catalog, _table, reopened_ctx) =
            reopen_in(&setup.store, &setup.data_url, "events").await;
        let reopened = sorted_rows(&reopened_ctx, "events").await.len();
        assert_eq!(
            (live, reported, after, reopened),
            (1999, 1999, 0, 0),
            "live rows, rows the DELETE reported, rows after it, rows after a reopen (upserts: {upserts})"
        );
        return;
    }
    let before = sorted_rows(&ctx, "events")
        .await
        .into_iter()
        .filter(|(id, _)| [500, 700, 1500].contains(id))
        .collect::<Vec<_>>();
    let reported = deleted_by(&ctx, "DELETE FROM events WHERE id IN (500, 700, 1500)").await;
    let after = sorted_rows(&ctx, "events")
        .await
        .into_iter()
        .filter(|(id, _)| [500, 700, 1500].contains(id))
        .collect::<Vec<_>>();
    drop((table, ctx));
    let (_catalog, _table, reopened_ctx) = reopen_in(&setup.store, &setup.data_url, "events").await;
    let reopened_rows = sorted_rows(&reopened_ctx, "events").await;
    assert_eq!(
        (before, reported, after, reopened_rows.len()),
        (
            vec![(500, 5000), (700, 7001), (1500, 15000)],
            3,
            Vec::new(),
            1996
        ),
        "rows named before the DELETE, rows it reported, rows named after it, rows after a reopen (upserts: {upserts})"
    );
}

#[tokio::test]
async fn a_sql_key_delete_counts_rows_in_a_protected_snapshot_after_a_delete() {
    a_sql_key_delete_counts_rows_in_a_protected_snapshot(false, false).await;
}

#[tokio::test]
async fn a_sql_key_delete_counts_rows_in_a_protected_snapshot_of_an_upsert() {
    a_sql_key_delete_counts_rows_in_a_protected_snapshot(true, false).await;
}

#[tokio::test]
async fn a_sql_delete_all_counts_rows_in_a_protected_snapshot_after_a_delete() {
    a_sql_key_delete_counts_rows_in_a_protected_snapshot(false, true).await;
}

#[tokio::test]
async fn a_sql_delete_all_counts_rows_in_a_protected_snapshot_of_an_upsert() {
    a_sql_key_delete_counts_rows_in_a_protected_snapshot(true, true).await;
}

const HOUR: i64 = 3_600_000_000_000;

async fn timed_table(
    name: &str,
    key: Vec<cayenne::provider::partition_key::PartitionKeyField>,
    seconds: u64,
) -> (Setup, String, Arc<CayenneTableProvider>, SessionContext) {
    use arrow::datatypes::TimeUnit;
    let (setup, catalog, _anchor, ctx) = create("anchor").await;
    let prefix = format!(
        "{}/{}/data",
        catalog_datasets_prefix(&setup.data_prefix),
        new_dataset_folder(name)
    );
    let url = format!("s3://bucket/{prefix}");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new(
            "EventTime",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
    ]));
    let table = crate::common::table_builder_on_store(
        catalog,
        ctx.runtime_env(),
        ObjectStoreConfig {
            url: url::Url::parse(&url).expect("data URL"),
            store: Arc::clone(&setup.store),
        },
    )
    .with_partition_key(key)
    .with_time_retention_filter_builder(
        cayenne::TimeRetentionFilterBuilder::try_new("EventTime", seconds, &schema)
            .expect("time column"),
    )
    .create(CreateTableOptions {
        table_name: name.to_string(),
        schema: Arc::clone(&schema),
        primary_key: vec![],
        on_conflict: None,
        base_path: url.clone(),
        partition_column: None,
        vortex_config: VortexConfig {
            compaction_background_interval_ms: 0,
            compaction_trigger_files: 1000,
            ..vortex_config()
        },
    })
    .await
    .expect("time table");
    let table = Arc::new(table);
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    table.wait_for_orphan_sweep().await;
    let url = table.table_path_str().to_string();
    (setup, url, table, ctx)
}

fn timed_rows(
    table: &CayenneTableProvider,
    first: i64,
    times: Vec<Option<i64>>,
) -> arrow::array::RecordBatch {
    use arrow::array::{RecordBatch, TimestampNanosecondArray};
    let ids = Int64Array::from_iter_values((first..).take(times.len()));
    RecordBatch::try_new(
        table.schema(),
        vec![
            Arc::new(ids.clone()),
            Arc::new(ids),
            Arc::new(TimestampNanosecondArray::from(times).with_timezone("UTC")),
        ],
    )
    .expect("rows")
}

async fn delete_before(table: &CayenneTableProvider, ctx: &SessionContext, nanos: i64) -> u64 {
    use arrow::array::AsArray;
    use datafusion::{common::ScalarValue, logical_expr::ident};
    let cutoff = ScalarValue::TimestampNanosecond(Some(nanos), Some("UTC".into()));
    let plan = table
        .delete_from(&ctx.state(), vec![ident("EventTime").lt(lit(cutoff))])
        .await
        .expect("plan");
    let output = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("retention");
    output[0]
        .column(0)
        .as_primitive::<arrow::datatypes::UInt64Type>()
        .value(0)
}

/// An entire expired file needs no GET, including when a previous position
/// delete already hid a row. The cutoff row and null times survive a restart.
#[tokio::test]
async fn time_retention_does_not_read_wholly_expired_files() {
    const NAME: &str = "timed";
    let (setup, url, table, ctx) = timed_table(NAME, Vec::new(), u64::MAX).await;
    let prefix = url.strip_prefix("s3://bucket/").expect("data path");
    crate::common::insert_batch(&table, timed_rows(&table, 1, vec![Some(1), Some(HOUR - 1)]))
        .await
        .expect("old file");
    table.flush_pending_maintenance().await.expect("settle");
    let expired = objects_under(&setup, prefix, ".vortex").await;
    assert_eq!(expired.len(), 1);
    run(&ctx, "DELETE FROM timed WHERE id = 1").await;
    crate::common::insert_batch(&table, timed_rows(&table, 3, vec![Some(2), Some(HOUR)]))
        .await
        .expect("mixed file");
    crate::common::insert_batch(&table, timed_rows(&table, 5, vec![Some(HOUR - 1), None]))
        .await
        .expect("the maximum alone cannot expire a nullable file");
    table.flush_pending_maintenance().await.expect("settle");
    setup.counting.forbid(&expired[0]);
    assert_eq!(
        delete_before(&table, &ctx, HOUR).await,
        3,
        "only ids 2, 3 and 5 are newly deleted"
    );
    assert_eq!(
        setup.counting.forbidden_hits(),
        0,
        "retention opened the expired file"
    );
    let expected = [(4, 4), (6, 6)];
    assert_eq!(sorted_rows(&ctx, NAME).await, expected);
    table.quiesce().await;
    let (_, _, reopened) = reopen_in(&setup.store, &url, NAME).await;
    assert_eq!(sorted_rows(&reopened, NAME).await, expected);
}

/// The periodic worker can leave a partial hour stored. The same comparison
/// in SQL must delete rows, and the next closed hour counts only the survivors.
#[tokio::test]
async fn time_retention_defers_only_the_partial_hour_until_it_closes() {
    use arrow::array::AsArray;
    use cayenne::provider::partition_key::PartitionKeyField;
    use datafusion::logical_expr::ident;
    const NAME: &str = "hourly";
    // Place the read cutoff near 01:30 UTC on the first day of the epoch.
    // No row is within 29 minutes of that cutoff.
    let seconds = std::time::UNIX_EPOCH.elapsed().expect("clock").as_secs() - 5400;
    let key = PartitionKeyField {
        name: "hour".to_string(),
        expression: "date_trunc('hour', \"EventTime\")".to_string(),
        expr: datafusion::functions::expr_fn::date_trunc(lit("hour"), ident("EventTime")),
    };
    let (setup, url, table, writer) = timed_table(NAME, vec![key], seconds).await;
    let times = [1, HOUR + 1, 2 * HOUR - 1, 2 * HOUR, HOUR + 2];
    crate::common::insert_batch(&table, timed_rows(&table, 0, times.map(Some).into()))
        .await
        .expect("three hours");
    table.flush_pending_maintenance().await.expect("settle");

    // The first and last ids are both hidden. The coordinator must not
    // substitute either physical bound or the number of stored rows.
    let stats = table.optimizer_table_statistics().expect("statistics");
    assert_eq!(stats.num_rows, Precision::Inexact(5));
    let ids = &stats.column_statistics[0];
    assert!(!matches!(ids.min_value, Precision::Exact(_)));
    assert!(!matches!(ids.max_value, Precision::Exact(_)));
    let worker = SessionContext::new_with_config_rt(
        writer
            .state()
            .config()
            .clone()
            .with_extension(Arc::new(util::session_state::TimeRetentionDelete)),
        writer.runtime_env(),
    );
    setup
        .counting
        .forbid(url.strip_prefix("s3://bucket/").expect("data path"));
    assert_eq!(
        delete_before(&table, &worker, HOUR + HOUR / 2).await,
        1,
        "only the closed hour is retired"
    );
    assert_eq!(delete_before(&table, &worker, HOUR + HOUR / 2).await, 0);
    assert_eq!(
        setup.counting.forbidden_hits(),
        0,
        "retention opened tagged data"
    );
    let batches = writer
        .sql("SELECT count(*), min(id), max(id) FROM hourly")
        .await
        .expect("aggregates")
        .collect()
        .await
        .expect("execute");
    let values = [0, 1, 2].map(|i| {
        batches[0]
            .column(i)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0)
    });
    assert_eq!(values, [2, 2, 3]);
    assert_eq!(sorted_rows(&writer, NAME).await, [(2, 2), (3, 3)]);

    // The two hidden rows in the partial hour still exist. A plain delete
    // takes id 1. At the exact hour end retention takes ids 2 and 4.
    assert_eq!(delete_before(&table, &writer, HOUR + 2).await, 1);
    assert_eq!(delete_before(&table, &worker, 2 * HOUR).await, 2);
    assert_eq!(sorted_rows(&writer, NAME).await, [(3, 3)]);
}

/// Retention of a dataset whose data is in the location lists nothing: it finds
/// the expired rows in the files each live snapshot's committed state names, on
/// a table without a key (position deletes) and on a keyed one (key deletes).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_of_a_placed_dataset_lists_nothing() {
    let (setup, catalog, _anchor, _anchor_ctx) = create("anchor").await;
    let mut seen = Vec::new();
    for (name, primary_key) in [("plain", &[][..]), ("keyed", &["id"][..])] {
        let config = if primary_key.is_empty() {
            vortex_config()
        } else {
            VortexConfig {
                deletion_mode: DeletionMode::Key,
                compaction_trigger_files: 1_000_000,
                compaction_trigger_protected_snapshots: 1_000_000,
                compaction_trigger_snapshot_age_ms: 0,
                compaction_background_interval_ms: 0,
                ..vortex_config()
            }
        };
        let (_data_url, data_prefix, table, ctx) = add_dataset_with_retention(
            &setup,
            &catalog,
            name,
            primary_key,
            config,
            vec![col("v").lt(lit(3000_i64))],
        )
        .await;
        setup.counting.watch(&data_prefix);
        for first in [1, 1001] {
            run(
                &ctx,
                &format!(
                    "INSERT INTO {name} SELECT value AS id, value * 10 AS v FROM generate_series({first}, {})",
                    first + 999
                ),
            )
            .await;
            table.flush_pending_maintenance().await.expect("retention");
        }
        table.drain_in_flight_maintenance().await.expect("drain");
        let lists = setup.counting.listed();
        let table_id = table.metadata().table_id.clone();
        let vectors = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("deletion vectors")
            .len();
        seen.push((name, lists, vectors > 0, count_and_sum(&ctx, name).await));
    }
    let kept = (1701, expected_sum(300, 2000));
    assert_eq!(
        seen,
        vec![
            ("plain", Vec::<String>::new(), true, kept),
            ("keyed", Vec::<String>::new(), true, kept),
        ],
        "per dataset: LIST prefixes during its writes and retention, a deletion vector written, rows"
    );
}

/// A placed table keeps its files flat under its own directory: data files at
/// `data/<table_id>/<write_id>_<n>.vortex` and deletion vectors at
/// `data/<table_id>/deletions/delete_<uuidv7>.arrow`, with no folder per
/// snapshot, and its manifest rows name them by their path relative to the
/// table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placed_table_writes_flat_keys() {
    let (setup, catalog, table, ctx) = create_with_deletion_vector_objects("flat").await;
    for first in [1, 1001] {
        run(
            &ctx,
            &format!(
                "INSERT INTO flat SELECT value AS id, value * 10 AS v FROM generate_series({first}, {})",
                first + 999
            ),
        )
        .await;
    }
    // A position delete writes a deletion vector.
    run(&ctx, "DELETE FROM flat WHERE id >= 100 AND id <= 199").await;
    table.drain_in_flight_maintenance().await.expect("drain");

    let table_id = table.metadata().table_id.clone();
    let table_prefix = format!("{}/{table_id}/", setup.data_prefix);
    let mut data = std::collections::BTreeSet::new();
    let mut deletions = std::collections::BTreeSet::new();
    let mut blobs = std::collections::BTreeSet::new();
    let mut other = Vec::new();
    for key in data_objects(&setup).await {
        match key.strip_prefix(&table_prefix) {
            // The orphan sweep's clock object, not a data file.
            Some("_store_clock") => {}
            Some(name) if !name.contains('/') && name.ends_with(".vortex") => {
                data.insert(name.to_string());
            }
            Some(name)
                if name.starts_with("deletions/delete_")
                    && std::path::Path::new(name)
                        .extension()
                        .is_some_and(|ext| ext == "arrow")
                    && name.matches('/').count() == 1 =>
            {
                deletions.insert(name.to_string());
            }
            Some(name) if name.starts_with("blobs/") && name.matches('/').count() == 1 => {
                blobs.insert(name.to_string());
            }
            _ => other.push(key),
        }
    }
    let stored = catalog.get_table("flat").await.expect("stored table");
    let named: std::collections::BTreeSet<String> = catalog
        .get_snapshot_files(&table_id, &stored.current_snapshot_id)
        .await
        .expect("manifest")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    let named_deletions: std::collections::BTreeSet<String> = catalog
        .get_table_delete_files(&table_id)
        .await
        .expect("deletion vectors")
        .into_iter()
        .map(|dv| {
            dv.path
                .strip_prefix(&format!("{}/{table_id}/", setup.data_url))
                .unwrap_or(&dv.path)
                .to_string()
        })
        .collect();
    // The metastore's blobs (schema, statistics, NDV sketches) are stored
    // under the table too, each named by the state, live or retired.
    let named_blobs: std::collections::BTreeSet<String> = catalog
        .committed_file_keys(&table_id)
        .await
        .expect("committed keys")
        .expect("settled state")
        .into_iter()
        .filter(|key| key.starts_with("blobs/"))
        .collect();
    assert_eq!(
        (
            other,
            data.len() >= 2,
            deletions.len(),
            named == data,
            named_deletions == deletions,
            !blobs.is_empty() && named_blobs == blobs,
            count_and_sum(&ctx, "flat").await,
        ),
        (
            Vec::<String>::new(),
            true,
            1,
            true,
            true,
            true,
            (1900, expected_sum(1, 2000) - expected_sum(100, 199)),
        ),
        "no object outside the table's flat keys; data {data:?} vs manifest {named:?}, deletion vectors {deletions:?} vs committed {named_deletions:?}, blobs {blobs:?} vs committed {named_blobs:?}"
    );
}

/// A placed table's subset compaction copies nothing: it reads its picked files
/// where they are and names the files it does not rewrite under their keys, so
/// the store sees no COPY (or RENAME) request. The rows are exact, and a reader
/// that started before the compaction reads all of its rows after the
/// compaction retired the picked files and the retention passed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_compaction_copies_nothing() {
    let (setup, catalog, table, ctx) = create_with_config(
        "events",
        // Every write is a small file, and four of them qualify the small tier.
        VortexConfig {
            compaction_trigger_files: 4,
            target_vortex_file_size_mb: 1,
            compaction_max_levels: 1,
            compaction_max_files_per_pick: 4,
            compaction_background_interval_ms: 0,
            ..vortex_config()
        },
    )
    .await;
    let table_id = table.metadata().table_id.clone();
    // No pass runs during the appends: the one below is the one measured.
    let held = table.hold_compaction().await;
    // One file of 10,000 rows, too large for the pass to merge beside the files it
    // picks, so the pass carries it under its key, then twelve files of 500 rows.
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 10000)",
    )
    .await;
    for first in (10_001..=16_000).step_by(500) {
        run(
            &ctx,
            &format!(
                "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series({first}, {})",
                first + 499
            ),
        )
        .await;
    }
    // Statistics of a write are stored in the background, and an update retires
    // the statistics object it replaces. Let the queued updates finish here, and
    // leave out below what they retired.
    table
        .flush_pending_maintenance()
        .await
        .expect("finish the queued statistics updates");
    let retired_before: std::collections::BTreeSet<String> = catalog
        .retired_files(&table_id)
        .await
        .expect("read the retirement record")
        .expect("a committed retirement record")
        .into_iter()
        .collect();
    let before = catalog
        .get_table("events")
        .await
        .expect("stored table")
        .current_snapshot_id;
    let source_manifest = catalog
        .get_snapshot_files(&table_id, &before)
        .await
        .expect("source manifest");
    // A pass of a table with no primary key merges, past the files it picks, only
    // files under a sixteenth of the Small tier's bound (256 KiB at a 1 MiB target).
    let large: Vec<i64> = source_manifest
        .iter()
        .map(|file| file.file_size_bytes)
        .filter(|size| *size >= 16 * 1024)
        .collect();
    assert!(
        large.len() == 1 && large[0] < 256 * 1024,
        "precondition: one small file too large to merge past the pick ({large:?})"
    );
    let source_files: std::collections::BTreeSet<String> = source_manifest
        .into_iter()
        .map(|file| file.file_path)
        .collect();

    // A reader that starts before the compaction, one file per partition.
    let reader_ctx = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(256),
    );
    reader_ctx
        .register_table("events", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    let mut reader = reader_ctx
        .sql("SELECT v FROM events")
        .await
        .expect("plan")
        .execute_stream()
        .await
        .expect("start the reader");

    drop(held);
    setup.counting.copies.store(0, Ordering::SeqCst);
    let compacted = table.maybe_compact_small_files().await.expect("compact");
    let copies = setup.counting.copies.load(Ordering::SeqCst);
    let path = table.last_small_file_compact_path();
    let after = catalog
        .get_table("events")
        .await
        .expect("stored table")
        .current_snapshot_id;
    let named: std::collections::BTreeSet<String> = catalog
        .get_snapshot_files(&table_id, &after)
        .await
        .expect("new manifest")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    let retired: std::collections::BTreeSet<String> = catalog
        .retired_files(&table_id)
        .await
        .expect("read the retirement record")
        .unwrap_or_default()
        .into_iter()
        .filter(|key| !retired_before.contains(key))
        .collect();

    // Within T, the earlier reader can still open every input file.
    table.sweep_retired_files_now().await;
    let mut reader_rows = 0_i64;
    let mut reader_sum = 0_i64;
    while let Some(batch) = futures::StreamExt::next(&mut reader).await {
        let batch = batch.expect("the earlier reader reads on");
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("v");
        reader_rows += i64::try_from(values.len()).expect("small");
        reader_sum += values.iter().flatten().sum::<i64>();
    }
    drop(reader);

    assert_eq!(
        (
            compacted,
            path,
            copies,
            // Committed in place: the snapshot keeps its id.
            before == after,
            // The picked files are retired, and the rest are carried under their keys.
            !retired.is_empty(),
            source_files.difference(&retired).count() > 0,
            source_files
                .difference(&retired)
                .all(|key| named.contains(key)),
            retired
                .iter()
                .all(|key| !key.contains('/') && source_files.contains(key)),
            (reader_rows, reader_sum),
            count_and_sum(&ctx, "events").await,
        ),
        (
            true,
            cayenne::LastSmallFileCompactPath::Subset,
            0,
            true,
            true,
            true,
            true,
            true,
            (16_000, expected_sum(1, 16_000)),
            (16_000, expected_sum(1, 16_000)),
        ),
        "compacted by the subset path, copies, the snapshot kept, the picked files retired ({retired:?}) and the others named ({named:?}), the earlier reader's rows, rows"
    );
    // Work that runs in the background can still retire a file. Let it finish and
    // sweep once more: the retention below elapses only for files a sweep has seen.
    table.drain_in_flight_maintenance().await.expect("drain");
    table.sweep_retired_files_now().await;
    table.elapse_data_file_retention();
    table.sweep_retired_files_now().await;
    assert_eq!(
        catalog
            .retired_files(&table_id)
            .await
            .expect("retired files"),
        Some(vec![])
    );
    assert_eq!(
        count_and_sum(&ctx, "events").await,
        (16_000, expected_sum(1, 16_000))
    );
}

/// A query that runs while a subset compaction is encoding reads every file of
/// the current snapshot, not only the files the pass picked to merge: the
/// pass's read of its picked files is not the snapshot's listing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_during_a_subset_compaction_reads_every_file() {
    let (setup, _catalog, table, ctx) = create_with_config(
        "events",
        VortexConfig {
            compaction_trigger_files: 4,
            target_vortex_file_size_mb: 1,
            compaction_max_levels: 1,
            compaction_max_files_per_pick: 4,
            compaction_background_interval_ms: 0,
            ..vortex_config()
        },
    )
    .await;
    let held = table.hold_compaction().await;
    for first in (1..=6000).step_by(500) {
        run(
            &ctx,
            &format!(
                "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series({first}, {})",
                first + 499
            ),
        )
        .await;
    }
    // No query runs before the pass: a scan reuses the files it captured
    // until the snapshot changes, so the query below lists the snapshot afresh.
    let scanned = "SELECT count(*), coalesce(sum(v), 0) FROM events WHERE v > 0";
    drop(held);

    // Hold the pass's output upload: by then it has planned its read of the
    // files it picked, and it has not yet published the new snapshot.
    for op in [Op::Put, Op::MultipartComplete] {
        let data_prefix = setup.data_prefix.clone();
        setup.faults.arm(
            op,
            move |path: &Path| {
                path.as_ref().starts_with(&data_prefix) && path.as_ref().ends_with(".vortex")
            },
            Fault::Hold,
        );
    }
    let compaction = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.maybe_compact_small_files().await }
    });
    let upload = tokio::time::timeout(Duration::from_secs(30), setup.faults.wait_held(None))
        .await
        .expect("the compaction uploads its output");
    let during = tokio::time::timeout(Duration::from_secs(30), async {
        (
            count_and_sum(&ctx, "events").await,
            count_and_sum_of(&ctx, scanned).await,
        )
    })
    .await
    .expect("a query does not wait for the compaction");
    setup.faults.clear_rules();
    setup
        .faults
        .deliver(upload)
        .await
        .expect("deliver the upload");
    setup.faults.respond(upload).expect("release the upload");
    let compacted = compaction.await.expect("compaction task").expect("compact");
    let after = (
        count_and_sum(&ctx, "events").await,
        count_and_sum_of(&ctx, scanned).await,
    );

    let all = (6000, expected_sum(1, 6000));
    assert_eq!(
        (
            during,
            compacted,
            table.last_small_file_compact_path(),
            after
        ),
        (
            (all, all),
            true,
            cayenne::LastSmallFileCompactPath::Subset,
            (all, all),
        ),
        "rows during and after the subset compaction"
    );
}

/// `count(*)` and `sum(v)` of the single row `sql` returns.
async fn count_and_sum_of(ctx: &SessionContext, sql: &str) -> (i64, i64) {
    let batches = ctx
        .sql(sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
    let batch = &batches[0];
    let value = |index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("an Int64 column")
            .value(0)
    };
    (value(0), value(1))
}

/// A write or a maintenance pass of a placed table that the fault test fails
/// at one of its storage requests.
#[derive(Clone, Copy, Debug)]
enum FailedOperation {
    Append,
    Overwrite,
    Compaction,
    KeyedBurst,
}

/// The compaction lock a fixture holds until its operation runs.
type HeldCompaction = Option<tokio::sync::OwnedRwLockWriteGuard<()>>;

/// A fresh placed table set up for `operation`: two appends (twelve before a
/// compaction, with no pass during them; the hold is returned and released
/// when the operation runs), or a keyed change-stream table holding one burst.
async fn failed_operation_fixture(
    operation: FailedOperation,
) -> (
    Setup,
    Arc<dyn MetadataCatalog>,
    Arc<CayenneTableProvider>,
    SessionContext,
    HeldCompaction,
) {
    if matches!(operation, FailedOperation::KeyedBurst) {
        let (setup, catalog, table, ctx) = create_keyed_with_config(
            "changes",
            &["id"],
            Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            cdc_config(CdcDurability::File),
        )
        .await;
        table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
        cdc_upsert(
            &table,
            &(1..=500).map(|id| (id, id * 10)).collect::<Vec<_>>(),
        )
        .await;
        table.drain_in_flight_maintenance().await.expect("drain");
        return (setup, catalog, table, ctx, None);
    }
    let (setup, catalog, table, ctx) = create_with_config(
        "events",
        VortexConfig {
            compaction_trigger_files: 4,
            target_vortex_file_size_mb: 1,
            compaction_max_levels: 1,
            compaction_max_files_per_pick: 4,
            compaction_background_interval_ms: 0,
            ..vortex_config()
        },
    )
    .await;
    let appends = if matches!(operation, FailedOperation::Compaction) {
        12
    } else {
        2
    };
    let held = table.hold_compaction().await;
    for append in 0..appends {
        let first = append * 500 + 1;
        run(
            &ctx,
            &format!(
                "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series({first}, {})",
                first + 499
            ),
        )
        .await;
    }
    (setup, catalog, table, ctx, Some(held))
}

/// Run `operation` once; its outcome is not checked, only the requests it sent.
async fn run_failed_operation(
    operation: FailedOperation,
    table: &Arc<CayenneTableProvider>,
    ctx: &SessionContext,
) {
    let sql = match operation {
        FailedOperation::Append => {
            "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(100001, 100500)"
        }
        FailedOperation::Overwrite => {
            "INSERT OVERWRITE events SELECT value AS id, value * 10 AS v FROM generate_series(1, 800)"
        }
        FailedOperation::Compaction => {
            let _ = table.maybe_compact_small_files().await;
            let _ = table.drain_in_flight_maintenance().await;
            return;
        }
        FailedOperation::KeyedBurst => {
            let rows: Vec<(i64, i64)> = (250..=750).map(|id| (id, id * 100)).collect();
            let batch = rows_batch(&rows);
            let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    batch.schema(),
                    futures::stream::iter([Ok(batch)]),
                ),
            );
            let task = SessionContext::new().task_ctx();
            if let Ok(write) = table.write_cdc_append_stream(stream, &task).await {
                let _ = write.finish().await;
            }
            let _ = table.drain_in_flight_maintenance().await;
            return;
        }
    };
    if let Ok(frame) = ctx.sql(sql).await {
        let _ = frame.collect().await;
    }
    let _ = table.drain_in_flight_maintenance().await;
}

/// The keys under `prefix` in the bottom store.
async fn keys_under(setup: &Setup, prefix: &str) -> std::collections::BTreeSet<String> {
    objects_under(setup, prefix, "").await.into_iter().collect()
}

/// A placed table's append, overwrite, compaction and keyed change-stream burst,
/// each failed at every one of its storage requests in turn, delete only by
/// name: no LIST of the data path (the orphan sweep, which lists it, does not
/// run in a table's first interval), so no prefix is ever deleted, and every
/// key a failed operation deletes is one it uploaded itself or one the
/// committed state retired, never a file that was there before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_request_of_a_placed_write_deletes_only_its_own_uploads() {
    let mut runs = 0_usize;
    let mut deletes = 0_usize;
    let mut violations: Vec<String> = Vec::new();
    for operation in [
        FailedOperation::Append,
        FailedOperation::Overwrite,
        FailedOperation::Compaction,
        FailedOperation::KeyedBurst,
    ] {
        // The clean run's requests, by kind.
        let (setup, _catalog, table, ctx, held) =
            Box::pin(failed_operation_fixture(operation)).await;
        let seen = setup.faults.log().len();
        drop(held);
        Box::pin(run_failed_operation(operation, &table, &ctx)).await;
        let mut kinds: Vec<(Op, usize)> = Vec::new();
        for applied in &setup.faults.log()[seen..] {
            match kinds.iter_mut().find(|(op, _)| *op == applied.op) {
                Some((_, count)) => *count += 1,
                None => kinds.push((applied.op, 1)),
            }
        }
        eprintln!("{operation:?}: clean run's requests {kinds:?}");
        drop((setup, table, ctx));

        for (op, count) in kinds {
            for nth in 0..count {
                let (setup, catalog, table, ctx, held) =
                    Box::pin(failed_operation_fixture(operation)).await;
                let before = keys_under(&setup, &setup.data_prefix).await;
                let seen = setup.faults.log().len();
                drop(held);
                let matched = Arc::new(AtomicUsize::new(0));
                setup.faults.arm(
                    op,
                    move |_| matched.fetch_add(1, Ordering::SeqCst) == nth,
                    Fault::Fail,
                );
                Box::pin(run_failed_operation(operation, &table, &ctx)).await;
                runs += 1;
                let table_id = table.metadata().table_id.clone();
                let retired: std::collections::BTreeSet<String> = catalog
                    .retired_files(&table_id)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default()
                    .into_iter()
                    .flat_map(|key| {
                        [
                            format!("{}/{table_id}/{key}", setup.data_prefix),
                            format!("{}/{key}", setup.data_prefix),
                        ]
                    })
                    .collect();
                for applied in &setup.faults.log()[seen..] {
                    let path = applied.path.as_ref();
                    let in_data =
                        path.starts_with(&setup.data_prefix) || setup.data_prefix.starts_with(path);
                    if !in_data {
                        continue;
                    }
                    if applied.op == Op::Delete {
                        deletes += 1;
                    }
                    match applied.op {
                        Op::List => violations.push(format!(
                            "{operation:?}, {op:?} #{nth} failed: LIST '{path}'"
                        )),
                        Op::Delete if before.contains(path) && !retired.contains(path) => {
                            violations.push(format!(
                                "{operation:?}, {op:?} #{nth} failed: deleted '{path}', which was there before and is not retired"
                            ));
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    eprintln!("{runs} failed runs sent {deletes} deletes to the data path");
    assert_eq!(
        (runs > 20, deletes > 0, violations),
        (true, true, Vec::<String>::new()),
        "{runs} failed runs: a LIST of the data path, or a delete of a key the run did not upload and the state did not retire"
    );
}

/// Rows `SELECT count(*)` answers, and rows a full scan of `id` returns, which
/// no statistics can answer.
async fn count_star_and_scanned(ctx: &SessionContext, name: &str) -> (i64, usize) {
    let batches = ctx
        .sql(&format!("SELECT count(*) FROM {name}"))
        .await
        .expect("plan count")
        .collect()
        .await
        .expect("execute count");
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count")
        .value(0);
    let scanned: usize = ctx
        .sql(&format!("SELECT id FROM {name}"))
        .await
        .expect("plan scan")
        .collect()
        .await
        .expect("execute scan")
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();
    (count, scanned)
}

/// A statistics update for rows an overwrite replaces races the overwrite's
/// commit, and the process stops right after the second of the two commits
/// lands. After a restart the statistics record describes the overwrite's rows
/// (or none), and `COUNT(*)` matches a scan.
///
/// `update_first`: the update's blob upload is held before the overwrite
/// starts, so the update is persisting when the overwrite reaches its commit.
/// Otherwise the update starts while the overwrite's commit is in flight.
async fn statistics_after_overwrite_race_then_restart(update_first: bool, overwrite_rows: i64) {
    const WAIT: Duration = Duration::from_secs(10);
    // How long a commit that the race may or may not produce is waited for.
    const MAYBE: Duration = Duration::from_secs(2);
    let (setup, catalog, table, ctx) = create("orders").await;
    let log = setup
        .data_prefix
        .strip_suffix("/data")
        .expect("data prefix")
        .to_string();
    let head = format!("{log}/head");
    let hold_next_commit = || {
        let head = head.clone();
        setup
            .faults
            .arm(Op::Cas, move |path| path.as_ref() == head, Fault::Stall);
    };

    run(
        &ctx,
        "INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    let table_id = catalog.get_table("orders").await.expect("table").table_id;
    // The table's blobs, each created once under its directory.
    let blobs = format!("{}/{table_id}/blobs/", setup.data_prefix);
    let recorded = catalog
        .get_table_statistics(&table_id)
        .await
        .expect("read statistics")
        .expect("first insert's statistics");
    assert_eq!((recorded.num_rows, recorded.num_rows_exact), (1000, true));

    // The second insert's statistics stay queued until released.
    let hold = table
        .hold_post_write_maintenance()
        .expect("no maintenance pass is running");
    run(
        &ctx,
        "INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series(1001, 1500)",
    )
    .await;

    let overwrite_sql = format!(
        "INSERT OVERWRITE orders SELECT value AS id, value * 10 AS v FROM generate_series(1, {overwrite_rows})"
    );
    let start_overwrite = |ctx: SessionContext, sql: String| {
        tokio::spawn(async move {
            ctx.sql(&sql)
                .await
                .expect("plan overwrite")
                .collect()
                .await
                .map(|_| ())
        })
    };
    let start_update = |table: Arc<CayenneTableProvider>| {
        tokio::spawn(async move { table.flush_pending_maintenance().await })
    };

    // The first of the race's two commits lands and answers; the commit after
    // it lands, but its response never returns, so nothing after it runs.
    let (overwrite, update, first) = if update_first {
        let prefix = blobs.clone();
        setup.faults.arm(
            Op::Create,
            move |path| path.as_ref().starts_with(prefix.as_str()),
            Fault::Hold,
        );
        drop(hold);
        let update = start_update(Arc::clone(&table));
        let blob = tokio::time::timeout(WAIT, setup.faults.wait_held(None))
            .await
            .expect("the statistics update starts its blob upload");
        hold_next_commit();
        let overwrite = start_overwrite(ctx.clone(), overwrite_sql);
        // The overwrite may commit while the update's upload is held, or wait
        // for the update to commit first.
        let early = tokio::time::timeout(MAYBE, setup.faults.wait_held(Some(blob)))
            .await
            .ok();
        setup.faults.deliver(blob).await.expect("the blob lands");
        setup.faults.respond(blob).expect("release its response");
        let first = match early {
            Some(id) => id,
            None => tokio::time::timeout(WAIT, setup.faults.wait_held(Some(blob)))
                .await
                .expect("the statistics update commits"),
        };
        (overwrite, update, first)
    } else {
        hold_next_commit();
        let overwrite = start_overwrite(ctx.clone(), overwrite_sql);
        let commit = tokio::time::timeout(WAIT, setup.faults.wait_held(None))
            .await
            .expect("the overwrite reaches its commit");
        drop(hold);
        let update = start_update(Arc::clone(&table));
        // The update has taken the queued statistics to persist: on this
        // single-threaded runtime it has run to the point where it waits for
        // the overwrite's commit.
        tokio::time::timeout(WAIT, async {
            while table.statistics_queued() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the statistics update takes its queued statistics");
        (overwrite, update, commit)
    };
    hold_next_commit();
    setup
        .faults
        .deliver(first)
        .await
        .expect("the first commit lands");
    setup.faults.respond(first).expect("release its response");
    // With the overwrite's commit first, a commit after it is optional: the
    // update may have nothing left to record.
    let second = tokio::time::timeout(
        if update_first { WAIT } else { MAYBE },
        setup.faults.wait_held(Some(first)),
    )
    .await
    .ok();
    assert!(
        second.is_some() || !update_first,
        "the overwrite commits after the statistics update"
    );
    if let Some(second) = second {
        setup
            .faults
            .deliver(second)
            .await
            .expect("the second commit lands");
    }
    // A hold no commit consumed would catch the restart's.
    setup.faults.clear_rules();

    // Restart: a new catalog and table over the same objects.
    let (reopened_catalog, reopened, reopened_ctx) =
        reopen_in(&setup.store, &setup.data_url, "orders").await;
    let stored = reopened_catalog
        .get_table_statistics(&table_id)
        .await
        .expect("read statistics")
        .map(|s| (s.num_rows, s.num_rows_exact));
    assert!(
        stored.is_none_or(|(rows, exact)| rows == overwrite_rows || !exact),
        "after the restart the statistics record describes the overwrite's {overwrite_rows} rows or claims no exact count: {stored:?}"
    );
    let optimizer_rows = reopened.optimizer_table_statistics().map(|s| s.num_rows);
    let expected_rows = usize::try_from(overwrite_rows).expect("rows");
    assert!(
        !matches!(optimizer_rows, Some(Precision::Exact(rows)) if rows != expected_rows),
        "after the restart the optimizer is given no stale exact row count: {optimizer_rows:?}"
    );
    let (count, scanned) = count_star_and_scanned(&reopened_ctx, "orders").await;
    assert_eq!(
        (count, scanned),
        (overwrite_rows, expected_rows),
        "COUNT(*) after the restart must match the overwrite's rows"
    );
    // A later append builds on the persisted record.
    run(
        &reopened_ctx,
        "INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series(5001, 5005)",
    )
    .await;
    reopened.flush_pending_maintenance().await.expect("flush");
    let stored = reopened_catalog
        .get_table_statistics(&table_id)
        .await
        .expect("read statistics")
        .map(|s| (s.num_rows, s.num_rows_exact));
    assert!(
        stored.is_none_or(|(rows, exact)| rows == overwrite_rows + 5 || !exact),
        "after a later append the statistics record counts its rows or claims no exact count: {stored:?}"
    );
    let (count, scanned) = count_star_and_scanned(&reopened_ctx, "orders").await;
    assert_eq!(
        (count, scanned),
        (overwrite_rows + 5, expected_rows + 5),
        "COUNT(*) after a later append must match a scan"
    );
    drop((overwrite, update, catalog, table, ctx));
}

/// Regression test for #17022.
#[tokio::test]
async fn overwrite_after_a_persisting_statistics_update_keeps_its_count_across_a_restart() {
    statistics_after_overwrite_race_then_restart(true, 10).await;
}

/// Regression test for #17022.
#[tokio::test]
async fn empty_overwrite_after_a_persisting_statistics_update_keeps_no_count_across_a_restart() {
    statistics_after_overwrite_race_then_restart(true, 0).await;
}

/// Regression test for #17022.
#[tokio::test]
async fn statistics_update_during_an_overwrite_commit_keeps_the_overwrite_count_across_a_restart() {
    statistics_after_overwrite_race_then_restart(false, 10).await;
}

/// Regression test for #17022.
#[tokio::test]
async fn statistics_update_during_an_empty_overwrite_commit_keeps_no_count_across_a_restart() {
    statistics_after_overwrite_race_then_restart(false, 0).await;
}

/// A table's column statistics (bounds and null counts), which change with
/// nearly every write, ride in its statistics record instead of as an object
/// each (#16906): writes that widen a bound but move no distinct-value
/// estimate past its publish threshold store no blob, yet the record states
/// every write's statistics, and a reopen reads them back.
#[tokio::test]
async fn column_statistics_ride_in_the_statistics_record() {
    let (setup, catalog, table, ctx) = create("inline_stats").await;
    let table_id = table.metadata().table_id.clone();
    let blobs = format!("{}/{table_id}/blobs/", setup.data_prefix);
    let schema = schema();
    // `(rows, exact, max id, max v)` of the table's statistics record.
    let recorded = async |catalog: &Arc<dyn MetadataCatalog>| {
        let stats = catalog
            .get_table_statistics(&table_id)
            .await
            .expect("read statistics")
            .expect("the table has a statistics record");
        let columns = cayenne::stats::file_statistics_to_df(
            &cayenne::stats::deserialize_file_statistics(&stats.statistics_blob, &schema)
                .expect("the column statistics read"),
            &schema,
            stats.num_rows,
        )
        .column_statistics;
        (
            stats.num_rows,
            stats.num_rows_exact,
            columns[0].max_value.get_value().cloned(),
            columns[1].max_value.get_value().cloned(),
        )
    };
    run(
        &ctx,
        "INSERT INTO inline_stats SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");

    // Each write widens `v`'s maximum, changing the column statistics, and
    // adds one distinct `v` (1%), below the 10% that publishes new sketches.
    let before = setup.faults.log().len();
    for k in 1..=5 {
        run(
            &ctx,
            &format!("INSERT INTO inline_stats VALUES (1, {})", 1_000 + k),
        )
        .await;
        table.flush_pending_maintenance().await.expect("flush");
    }
    let blob_puts: Vec<String> = setup.faults.log()[before..]
        .iter()
        .filter(|request| request.op == Op::Create && request.path.as_ref().starts_with(&blobs))
        .map(|request| request.path.to_string())
        .collect();
    assert_eq!(blob_puts, Vec::<String>::new(), "the writes store no blob");
    let expected = (
        105,
        true,
        Some(datafusion::scalar::ScalarValue::Int64(Some(100))),
        Some(datafusion::scalar::ScalarValue::Int64(Some(1_005))),
    );
    assert_eq!(
        recorded(&catalog).await,
        expected,
        "the record states every write's statistics"
    );

    // The writes' files are unsketched (their sketches were carried), so the
    // reopen stops trusting the count as exact; the statistics stay.
    let (reopened, _table, _ctx) = reopen_in(&setup.store, &setup.data_url, "inline_stats").await;
    assert_eq!(
        recorded(&reopened).await,
        (105, false, expected.2, expected.3),
        "a reopen reads the statistics back from the record"
    );
}

/// An overwrite records its statistics in its own commit: the refresh makes
/// one log head commit, and stores the statistics blobs before it.
#[tokio::test]
async fn an_overwrite_records_its_statistics_in_its_own_commit() {
    let (setup, catalog, table, ctx) = create("refreshed").await;
    let log = setup
        .data_prefix
        .strip_suffix("/data")
        .expect("data prefix")
        .to_string();
    let head = format!("{log}/head");
    let table_id = table.metadata().table_id.clone();
    // The table's blobs, each created once under its directory.
    let blobs = format!("{}/{table_id}/blobs/", setup.data_prefix);
    run(
        &ctx,
        "INSERT INTO refreshed SELECT value AS id, value * 10 AS v FROM generate_series(1, 1000)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");

    let before = setup.faults.log().len();
    run(
        &ctx,
        "INSERT OVERWRITE refreshed SELECT value AS id, value * 10 AS v FROM generate_series(1, 10)",
    )
    .await;
    let requests = setup.faults.log()[before..].to_vec();
    let commits: Vec<usize> = requests
        .iter()
        .enumerate()
        .filter(|(_, request)| request.op == Op::Cas && request.path.as_ref() == head)
        .map(|(position, _)| position)
        .collect();
    let blob_puts: Vec<usize> = requests
        .iter()
        .enumerate()
        .filter(|(_, request)| {
            request.op == Op::Create && request.path.as_ref().starts_with(&blobs)
        })
        .map(|(position, _)| position)
        .collect();
    assert_eq!(
        commits.len(),
        1,
        "the overwrite makes one log head commit; requests at {commits:?}"
    );
    assert!(
        !blob_puts.is_empty() && blob_puts.iter().all(|put| *put < commits[0]),
        "the statistics blobs are stored before the commit: blob PUTs at {blob_puts:?}, commit at {commits:?}"
    );
    let stored = catalog
        .get_table_statistics(&table_id)
        .await
        .expect("read statistics")
        .map(|s| (s.num_rows, s.num_rows_exact));
    assert_eq!(stored, Some((10, true)), "the overwrite's statistics");
    assert_eq!(
        count_and_sum(&ctx, "refreshed").await,
        (10, expected_sum(1, 10))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_publishes_full_text_for_the_rewritten_vortex_files() {
    use cayenne::full_text_index::{FullTextWrite, object_path};
    use cayenne_text_search::{FullTextColumn, Header};

    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let native = open_catalog(&store).await;
    let data_prefix = format!(
        "{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder("docs")
    );
    let data_url = format!("s3://bucket/{data_prefix}");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&data_url).expect("data URL"),
                store: Arc::clone(&store),
            },
        )
        .with_full_text_write(FullTextWrite::new(
            "body".to_string(),
            "test-whitespace-v1".to_string(),
            |text, emit| {
                for (position, term) in text.split_whitespace().enumerate() {
                    emit(term, position as u64)?;
                }
                Ok(())
            },
        ))
        .create(CreateTableOptions {
            table_name: "docs".to_string(),
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("body", DataType::Utf8, false),
            ])),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                compaction_background_interval_ms: 0,
                ..vortex_config()
            },
        })
        .await
        .expect("create indexed table"),
    );
    let data_prefix = crate::common::data_prefix_in("s3://bucket", &table);
    ctx.register_table("docs", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register indexed table");

    run(&ctx, "INSERT INTO docs VALUES (1, 10, 'red red')").await;
    run(&ctx, "INSERT INTO docs VALUES (2, 20, 'blue')").await;
    let table_id = table.table_id();
    let before = catalog
        .get_table("docs")
        .await
        .expect("source snapshot")
        .current_snapshot_id;
    let source_files = catalog
        .get_snapshot_files(table_id, &before)
        .await
        .expect("source manifest");
    let source_paths: std::collections::BTreeSet<_> = source_files
        .iter()
        .map(|file| file.file_path.as_str())
        .collect();
    assert_eq!(source_paths.len(), 2);
    let index_key = FullTextColumn {
        name: "body",
        analyzer: "test-whitespace-v1",
    }
    .index_key();
    let fts_runs = || async {
        let mut runs = catalog.list_index_runs(table_id).await.expect("index runs");
        runs.retain(|run| run.index_key == index_key);
        runs.sort_unstable_by(|left, right| left.run_name.cmp(&right.run_name));
        runs
    };
    let before_runs = fts_runs().await;
    assert_eq!(before_runs.len(), 2);

    faults.fail_while(Op::Create, |path: &Path| {
        path.as_ref().contains("/_fts_index/")
    });
    let error = table
        .force_full_compaction()
        .await
        .expect_err("FTS upload failed");
    assert!(
        error.to_string().contains("write a full-text run"),
        "{error}"
    );
    faults.clear_rules();
    assert_eq!(
        catalog
            .get_table("docs")
            .await
            .expect("snapshot after fault")
            .current_snapshot_id,
        before
    );
    assert_eq!(fts_runs().await, before_runs);
    assert_eq!(count_and_sum(&ctx, "docs").await, (2, 30));

    assert!(
        table
            .force_full_compaction()
            .await
            .expect("retry compaction")
    );
    let after = catalog
        .get_table("docs")
        .await
        .expect("compacted snapshot")
        .current_snapshot_id;
    assert_ne!(before, after);
    let replacement_files = catalog
        .get_snapshot_files(table_id, &after)
        .await
        .expect("replacement manifest");
    // Compaction writes one file per output partition, so the count varies.
    assert!(!replacement_files.is_empty(), "no replacement Vortex files");
    assert!(
        replacement_files
            .iter()
            .all(|file| !source_paths.contains(file.file_path.as_str()))
    );
    let after_runs = fts_runs().await;
    assert_eq!(after_runs.len(), 3);
    assert!(before_runs.iter().all(|run| after_runs.contains(run)));
    let run = after_runs
        .iter()
        .find(|run| !before_runs.contains(run))
        .expect("compacted run");
    assert_eq!(run.row_count, 2);
    let root = Path::from(data_prefix).join(table_id);
    let bytes = store
        .get(&object_path(&root, run))
        .await
        .expect("read compacted run")
        .bytes()
        .await
        .expect("compacted run bytes");
    let header = Header::decode(&bytes, run.size_bytes).expect("decode compacted run");
    let mut run_files: Vec<_> = header
        .files
        .iter()
        .map(|file| (file.name, file.row_count))
        .collect();
    run_files.sort_unstable();
    let mut replacement_rows: Vec<_> = replacement_files
        .iter()
        .map(|file| {
            (
                file.file_path.as_str(),
                u64::try_from(file.row_count).expect("non-negative row count"),
            )
        })
        .collect();
    replacement_rows.sort_unstable();
    assert_eq!(run_files, replacement_rows);
    assert_eq!(run_files.iter().map(|(_, rows)| rows).sum::<u64>(), 2);
    assert_eq!(
        header
            .terms
            .iter()
            .map(|term| term.term.as_str())
            .collect::<Vec<_>>(),
        vec!["blue", "red"]
    );
    assert_eq!(count_and_sum(&ctx, "docs").await, (2, 30));
}

/// The NDV sketches the table's statistics record publishes.
async fn published_ndv(catalog: &Arc<dyn MetadataCatalog>, table_id: &str) -> Vec<u8> {
    catalog
        .get_table_statistics(table_id)
        .await
        .expect("read the statistics")
        .and_then(|stats| stats.ndv_sketches)
        .expect("the record has NDV sketches")
}

/// A full compaction re-sketches every row it rewrites, so its statistics
/// record publishes them and names every file it wrote as sketched: the files
/// a carried write left unsketched, and that the compaction replaced, are not
/// read again at the next open.
#[tokio::test]
async fn a_full_compaction_publishes_and_sketches_every_file_it_writes() {
    let (_setup, catalog, table, ctx) = create("events").await;
    let table_id = table.table_id().to_string();
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 10000)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    let first = published_ndv(&catalog, &table_id).await;
    // 6% more distinct values: below the publish threshold, so carried.
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(10001, 10600)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    assert_eq!(
        published_ndv(&catalog, &table_id).await,
        first,
        "precondition: the second write's sketches are carried, not published"
    );
    assert!(
        !catalog
            .unsketched_files(&table_id)
            .await
            .expect("read")
            .is_empty(),
        "precondition: the second write's files are unsketched"
    );

    assert!(
        table.force_full_compaction().await.expect("compact"),
        "the full compaction commits"
    );
    table.flush_pending_maintenance().await.expect("flush");

    assert_eq!(
        catalog.unsketched_files(&table_id).await.expect("read"),
        Vec::<String>::new(),
        "the compaction's record names every file it wrote"
    );
    assert_eq!(
        cayenne::hll::NdvSketches::deserialize(&published_ndv(&catalog, &table_id).await)
            .expect("the sketches read"),
        id_and_value_sketches(1..=10_600),
        "the published sketches hold every row the compaction rewrote"
    );
    table.quiesce().await;
}

/// A write whose distinct counts moved too little to publish is carried in
/// memory, and its files stay unsketched in the metastore; an instance that
/// stops without publishing them (a crash: no quiesce) loses the carried
/// counts, and the writer that opens the table next sketches those files
/// again and publishes them.
#[tokio::test]
async fn distinct_counts_a_stopped_writer_did_not_publish_are_sketched_again_at_open() {
    let (setup, catalog, table, ctx) = create("events").await;
    let table_id = table.table_id().to_string();
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 10000)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    assert_eq!(
        catalog.unsketched_files(&table_id).await.expect("read"),
        Vec::<String>::new(),
        "the published record named the first write's files"
    );
    let first = published_ndv(&catalog, &table_id).await;

    // 6% more distinct values: below the publish threshold, so carried.
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(10001, 10600)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    assert_eq!(
        published_ndv(&catalog, &table_id).await,
        first,
        "precondition: the second write's sketches are carried, not published"
    );
    let unsketched = catalog.unsketched_files(&table_id).await.expect("read");
    assert!(
        !unsketched.is_empty(),
        "the second write's files are unsketched until a record names them"
    );

    // Stop without quiescing, then open from the store alone.
    drop(ctx);
    drop(table);
    drop(catalog);
    let reopened: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&setup.store).await);
    let ctx = SessionContext::new();
    let table = builder(&setup, Arc::clone(&reopened), &ctx)
        .open("events")
        .await
        .expect("reopen the table");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !reopened
        .unsketched_files(&table_id)
        .await
        .expect("read")
        .is_empty()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the open sketches the unsketched files {unsketched:?} again"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        cayenne::hll::NdvSketches::deserialize(&published_ndv(&reopened, &table_id).await)
            .expect("the sketches read"),
        id_and_value_sketches(1..=10_600),
        "the published sketches hold the rows of both writes"
    );
    table.quiesce().await;
}

/// A writer that stops after its rows commit but before any statistics record
/// leaves the table with no record and its files unsketched. The re-sketch at
/// the next open publishes their distinct counts, but it measured only those
/// files, so the count it records is never claimed exact.
#[tokio::test]
async fn a_re_sketch_with_no_statistics_record_claims_no_exact_count() {
    let (setup, catalog, table, ctx) = create("events").await;
    let table_id = table.table_id().to_string();
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
    )
    .await;
    assert_eq!(
        catalog
            .get_table_statistics(&table_id)
            .await
            .expect("read")
            .map(|s| (s.num_rows, s.num_rows_exact)),
        None,
        "precondition: no statistics record is persisted yet"
    );
    assert!(
        !catalog
            .unsketched_files(&table_id)
            .await
            .expect("read")
            .is_empty(),
        "precondition: the write's files are unsketched"
    );

    // Stop without quiescing, then open from the store alone.
    drop(ctx);
    drop(table);
    drop(catalog);
    let reopened: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&setup.store).await);
    let ctx = SessionContext::new();
    let table = Arc::new(
        builder(&setup, Arc::clone(&reopened), &ctx)
            .open("events")
            .await
            .expect("reopen the table"),
    );
    ctx.register_table("events", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the reopened table");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !reopened
        .unsketched_files(&table_id)
        .await
        .expect("read")
        .is_empty()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the open sketches the unsketched files again"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let stored = reopened
        .get_table_statistics(&table_id)
        .await
        .expect("read")
        .map(|s| (s.num_rows, s.num_rows_exact));
    assert!(
        !matches!(stored, Some((_, true))),
        "the re-sketch measured only the unsketched files, so it claims no exact count; stored {stored:?} with 100 rows live"
    );
    assert_eq!(
        count_and_sum(&ctx, "events").await,
        (100, expected_sum(1, 100))
    );
    table.quiesce().await;
}

/// A writer that stops after an append's rows commit but before its count is
/// recorded leaves the table's exact count short of the live rows. The writer
/// that opens the table next finds the append's files unsketched and never
/// serves or records the short count as exact: `COUNT(*)` counts every live
/// row, before and after the re-sketch.
#[tokio::test]
async fn an_append_whose_count_was_never_recorded_is_not_served_exact_after_a_restart() {
    let (setup, catalog, table, ctx) = create("events").await;
    let table_id = table.table_id().to_string();
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 10000)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    let stored = |catalog: Arc<dyn MetadataCatalog>| {
        let table_id = table_id.clone();
        async move {
            catalog
                .get_table_statistics(&table_id)
                .await
                .expect("read the statistics")
                .map(|stats| (stats.num_rows, stats.num_rows_exact))
        }
    };
    assert_eq!(
        stored(Arc::clone(&catalog)).await,
        Some((10_000, true)),
        "precondition: the first write's count is recorded exact"
    );
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(10001, 10600)",
    )
    .await;
    assert_eq!(
        stored(Arc::clone(&catalog)).await,
        Some((10_000, true)),
        "precondition: the second write's count is not recorded yet"
    );

    // Stop without quiescing, then open from the store alone.
    drop(ctx);
    drop(table);
    drop(catalog);
    let (reopened_catalog, reopened, reopened_ctx) =
        reopen_in(&setup.store, &setup.data_url, "events").await;
    let optimizer_rows = reopened.optimizer_table_statistics().map(|s| s.num_rows);
    assert!(
        !matches!(optimizer_rows, Some(Precision::Exact(rows)) if rows != 10_600),
        "the open serves no short exact count: {optimizer_rows:?}"
    );
    assert_eq!(
        count_star_and_scanned(&reopened_ctx, "events").await,
        (10_600, 10_600),
        "COUNT(*) after the restart counts every live row"
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    while !reopened_catalog
        .unsketched_files(&table_id)
        .await
        .expect("read")
        .is_empty()
    {
        assert!(
            Instant::now() < deadline,
            "the open sketches the unsketched files again"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let after = stored(Arc::clone(&reopened_catalog)).await;
    assert!(
        after.is_none_or(|(rows, exact)| rows == 10_600 || !exact),
        "the record counts the live rows or claims no exact count: {after:?}"
    );
    assert_eq!(
        count_star_and_scanned(&reopened_ctx, "events").await,
        (10_600, 10_600),
        "COUNT(*) after the re-sketch counts every live row"
    );
    reopened.quiesce().await;
}

/// [`an_append_whose_count_was_never_recorded_is_not_served_exact_after_a_restart`]
/// for a replica: it cannot record the distrust, and following the head
/// reloads the record that still claims the short count exact, which must
/// not make it exact again.
#[tokio::test]
async fn a_replica_does_not_serve_a_short_exact_count_after_following_the_head() {
    let (setup, catalog, table, ctx) = create("events").await;
    let table_id = table.table_id().to_string();
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 10000)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(10001, 10600)",
    )
    .await;
    assert_eq!(
        catalog
            .get_table_statistics(&table_id)
            .await
            .expect("read the statistics")
            .map(|stats| (stats.num_rows, stats.num_rows_exact)),
        Some((10_000, true)),
        "precondition: the second write's count is not recorded yet"
    );
    drop(ctx);
    drop(table);
    drop(catalog);

    let replica_catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(&setup.store),
        Path::from(CATALOG),
        "s3://bucket/state/cayenne/v1",
        NativeCatalogConfig {
            access: Access::Replica,
            ..NativeCatalogConfig::default()
        },
    )
    .await
    .expect("open the replica catalog");
    replica_catalog.init().await.expect("init");
    let replica_catalog: Arc<dyn MetadataCatalog> = Arc::new(replica_catalog);
    let replica_ctx = SessionContext::new();
    let replica = Arc::new(
        builder(&setup, Arc::clone(&replica_catalog), &replica_ctx)
            .open("events")
            .await
            .expect("open the replica's table"),
    );
    replica_ctx
        .register_table("events", Arc::clone(&replica) as Arc<dyn TableProvider>)
        .expect("register the replica's table");
    let short_exact = |replica: &CayenneTableProvider| {
        matches!(
            replica.optimizer_table_statistics().map(|s| s.num_rows),
            Some(Precision::Exact(rows)) if rows != 10_600
        )
    };
    assert!(
        !short_exact(&replica),
        "the open serves no short exact count"
    );
    replica
        .follow_committed_revision()
        .await
        .expect("follow the head");
    assert!(
        !short_exact(&replica),
        "following the head serves no short exact count: {:?}",
        replica.optimizer_table_statistics().map(|s| s.num_rows)
    );
    assert_eq!(
        count_star_and_scanned(&replica_ctx, "events").await,
        (10_600, 10_600),
        "COUNT(*) on the replica counts every live row"
    );
}

/// Sketches of `ids` in column 0 and of `id * 10` in column 1, built straight
/// from the values rather than through a write.
fn id_and_value_sketches(ids: std::ops::RangeInclusive<i64>) -> cayenne::hll::NdvSketches {
    let mut sketches = cayenne::hll::NdvSketches::new();
    for id in ids {
        sketches.entry(0).add_i128(i128::from(id));
        sketches.entry(1).add_i128(i128::from(id * 10));
    }
    sketches
}

/// An inline flush moves buffered rows into a data file and adds their
/// distinct-value sketches to the table's statistics record: the record names
/// the file it wrote as sketched, so the next open does not find it
/// unsketched, stop serving the row count as exact, and read it again.
#[tokio::test]
async fn an_inline_flush_names_the_files_it_writes_as_sketched() {
    let (_setup, catalog, table, ctx) = create_with_config(
        "events",
        VortexConfig {
            inline_max_rows: 10_000,
            inline_max_bytes: 64 * 1024 * 1024,
            ..VortexConfig::default()
        },
    )
    .await;
    let table_id = table.table_id().to_string();
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    assert_eq!(
        table
            .checkpoint_inlined_data()
            .await
            .expect("flush the inline rows"),
        100,
        "precondition: the rows were buffered inline and the flush wrote them"
    );
    table.flush_pending_maintenance().await.expect("flush");

    assert_eq!(
        count_and_sum(&ctx, "events").await,
        (100, expected_sum(1, 100))
    );
    assert_eq!(
        catalog
            .unsketched_files(&table_id)
            .await
            .expect("read the unsketched files"),
        Vec::<String>::new(),
        "the flush's statistics record names the file it wrote"
    );
    assert_eq!(
        cayenne::hll::NdvSketches::deserialize(&published_ndv(&catalog, &table_id).await)
            .expect("the sketches read"),
        id_and_value_sketches(1..=100),
        "the published sketches hold the flushed rows"
    );

    // The same rows again: their flush adds nothing to the published
    // sketches, and its record still names the file it wrote.
    let published = published_ndv(&catalog, &table_id).await;
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    assert_eq!(
        table
            .checkpoint_inlined_data()
            .await
            .expect("flush the inline rows"),
        100,
        "precondition: the repeated rows were buffered inline and the flush wrote them"
    );
    table.flush_pending_maintenance().await.expect("flush");
    assert_eq!(
        published_ndv(&catalog, &table_id).await,
        published,
        "precondition: the repeated rows add nothing to the published sketches"
    );
    assert_eq!(
        count_and_sum(&ctx, "events").await,
        (200, 2 * expected_sum(1, 100))
    );
    assert_eq!(
        catalog
            .unsketched_files(&table_id)
            .await
            .expect("read the unsketched files"),
        Vec::<String>::new(),
        "the second flush's record names the file it wrote"
    );
}

/// A staged append (the path a write-through dataset takes) records its rows'
/// statistics once they are visible: the published sketches hold every row,
/// and its files are not left unsketched.
#[tokio::test]
async fn a_staged_append_publishes_its_distinct_counts() {
    let (_setup, catalog, table, ctx) = create("events").await;
    let table_id = table.table_id().to_string();
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 10000)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");

    // 20% more distinct values: past the publish threshold.
    let rows: Vec<(i64, i64)> = (10_001..=12_000).map(|id| (id, id * 10)).collect();
    let batch = rows_batch(&rows);
    let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter([Ok(batch)]),
        ),
    );
    let staged = table
        .begin_staged_append(stream, 1)
        .await
        .expect("stage the append");
    staged.commit().await.expect("commit the append");
    table.flush_pending_maintenance().await.expect("flush");

    assert_eq!(
        count_and_sum(&ctx, "events").await,
        (12_000, expected_sum(1, 12_000))
    );
    assert_eq!(
        cayenne::hll::NdvSketches::deserialize(&published_ndv(&catalog, &table_id).await)
            .expect("the sketches read"),
        id_and_value_sketches(1..=12_000),
        "the published sketches hold the staged rows"
    );
    assert_eq!(
        catalog
            .get_table_statistics(&table_id)
            .await
            .expect("read the statistics")
            .map(|stats| (stats.num_rows, stats.num_rows_exact)),
        Some((12_000, true)),
        "the record counts the staged rows"
    );
    assert_eq!(
        catalog.unsketched_files(&table_id).await.expect("read"),
        Vec::<String>::new(),
        "the published record names the staged append's files"
    );
    table.quiesce().await;
}

/// A staged append into an empty table records the rows it made live as the
/// table's exact count, not the empty table's zero.
#[tokio::test]
async fn a_staged_append_into_an_empty_table_counts_its_rows() {
    let (_setup, catalog, table, ctx) = create("events").await;
    let table_id = table.table_id().to_string();
    let rows: Vec<(i64, i64)> = (1..=2_000).map(|id| (id, id * 10)).collect();
    let batch = rows_batch(&rows);
    let stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            batch.schema(),
            futures::stream::iter([Ok(batch)]),
        ),
    );
    table
        .begin_staged_append(stream, 1)
        .await
        .expect("stage the append")
        .commit()
        .await
        .expect("commit the append");
    table.flush_pending_maintenance().await.expect("flush");

    assert_eq!(
        count_and_sum(&ctx, "events").await,
        (2_000, expected_sum(1, 2_000))
    );
    assert_eq!(
        catalog
            .get_table_statistics(&table_id)
            .await
            .expect("read the statistics")
            .map(|stats| (stats.num_rows, stats.num_rows_exact)),
        Some((2_000, true)),
        "the record counts the staged rows"
    );
    table.quiesce().await;
}

/// One unsketched file the store lost does not keep the open from sketching
/// the others again: they are named, and only the lost one stays unsketched.
#[tokio::test]
async fn an_unreadable_unsketched_file_leaves_only_itself_unsketched() {
    let (setup, catalog, table, ctx) = create("events").await;
    let table_id = table.table_id().to_string();
    run(
        &ctx,
        "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series(1, 10000)",
    )
    .await;
    table.flush_pending_maintenance().await.expect("flush");
    // Two writes of 3% each: carried, so their files stay unsketched.
    for (first, last) in [(10_001, 10_300), (10_301, 10_600)] {
        run(
            &ctx,
            &format!(
                "INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"
            ),
        )
        .await;
        table.flush_pending_maintenance().await.expect("flush");
    }
    let unsketched = catalog.unsketched_files(&table_id).await.expect("read");
    assert!(
        unsketched.len() >= 2,
        "precondition: both writes' files are unsketched: {unsketched:?}"
    );
    let lost = unsketched[0].clone();
    let victim = data_objects(&setup)
        .await
        .into_iter()
        .find(|key| key.ends_with(&lost))
        .expect("the lost file's object");
    setup
        .counting
        .inner
        .delete(&Path::from(victim.as_str()))
        .await
        .expect("delete one unsketched file");

    drop((table, ctx, catalog));
    let reopened: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&setup.store).await);
    let ctx = SessionContext::new();
    let table = builder(&setup, Arc::clone(&reopened), &ctx)
        .open("events")
        .await
        .expect("reopen the table");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let left = reopened.unsketched_files(&table_id).await.expect("read");
        if left == [lost.clone()] {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "only the lost file stays unsketched; still {left:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    table.quiesce().await;
}

/// The conditional writes to `setup`'s dataset that applied since `from`
/// entries of the request log: the dataset's own head writes.
fn dataset_head_writes(setup: &Setup, from: usize) -> Vec<String> {
    let dataset = setup
        .data_prefix
        .strip_suffix("/data")
        .expect("the data prefix ends in /data")
        .to_string();
    setup.faults.log()[from..]
        .iter()
        .filter(|applied| applied.op == Op::Cas && applied.result.is_ok())
        .map(|applied| applied.path.to_string())
        .filter(|path| path.starts_with(&dataset) && path.ends_with("head"))
        .collect()
}

/// The action kinds of each record in `dataset`'s log window, oldest first.
async fn log_action_kinds(store: &Arc<dyn ObjectStore>, dataset: &str) -> Vec<Vec<String>> {
    use prost::Message;
    let log = cayenne::metastore::object_native::dataset_log_at(
        Arc::clone(store),
        &Path::from(CATALOG),
        dataset,
    )
    .await
    .expect("read the registry")
    .expect("the dataset has a log");
    let (reader, _) = object_store_occ::headlog::Reader::open(Arc::clone(store), log)
        .await
        .expect("open the head log");
    reader
        .state()
        .head
        .window
        .iter()
        .map(|entry| {
            let record = object_store_occ::headlog::Record::decode(entry.encoded.as_ref())
                .expect("log record");
            object_store_occ::headlog::Group::decode(record.payload)
                .expect("group")
                .payloads
                .into_iter()
                .flat_map(|payload| {
                    cayenne_metastore_actions::Record::decode(payload)
                        .expect("catalog record")
                        .actions
                })
                .map(|action| {
                    let kind = format!("{:?}", action.kind);
                    kind.split(['(', ' ']).nth(1).unwrap_or(&kind).to_string()
                })
                .collect()
        })
        .collect()
}

/// A keyless UPDATE whose replacement rows cannot be uploaded changes no row:
/// its tombstones and its replacements commit together or not at all. The
/// table may refuse until its dataset reloads, which then serves the rows as
/// they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyless_update_whose_upload_fails_changes_no_row() {
    let (setup, catalog, _table, ctx) = create("ledger").await;
    run(
        &ctx,
        "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
    )
    .await;
    assert_eq!(
        count_and_sum(&ctx, "ledger").await,
        (100, expected_sum(1, 100))
    );
    for op in [Op::Put, Op::MultipartComplete] {
        let data_prefix = setup.data_prefix.clone();
        setup.faults.arm(
            op,
            move |path: &Path| {
                path.as_ref().starts_with(&data_prefix) && path.as_ref().ends_with(".vortex")
            },
            Fault::Fail,
        );
    }
    let from = setup.faults.log().len();
    let failed = ctx
        .sql("UPDATE ledger SET v = v + 1 WHERE id <= 10")
        .await
        .expect("plan")
        .collect()
        .await;
    eprintln!(
        "update: {:?}; head writes {:?}",
        failed.as_ref().map(|_| ()),
        dataset_head_writes(&setup, from)
    );
    assert!(
        failed.is_err(),
        "the UPDATE whose upload failed reports an error"
    );
    setup.faults.clear_rules();
    let before = (100, expected_sum(1, 100));
    let read = try_count_and_sum(&ctx, "ledger").await;
    eprintln!("read after the failed UPDATE: {read:?}");
    match read {
        Ok(read) => assert_eq!(read, before, "a failed UPDATE changes no row"),
        Err(error) => assert!(
            error.contains("could not confirm whether it committed"),
            "the table serves the rows as they were or refuses until a reload: {error}"
        ),
    }
    // The reload the runtime runs for a refusing table.
    let (_reloaded, reloaded_ctx) =
        open_on(&catalog, &setup.store, &setup.data_url, "ledger").await;
    assert_eq!(
        try_count_and_sum(&reloaded_ctx, "ledger").await,
        Ok(before),
        "the reloaded dataset holds the rows as they were"
    );
}

/// A table setup an UPDATE runs over: a label, the key columns, the conflict
/// handling, the storage, the statement, and the expected outcome.
type UpdateCase<'a, Outcome> = (
    &'a str,
    Vec<&'a str>,
    Option<OnConflict>,
    VortexConfig,
    &'a str,
    Outcome,
);

/// A keyless UPDATE publishes the dataset head once, and a reader that runs
/// while that head write is in flight sees the table before the UPDATE.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyless_update_is_one_head_write_and_readers_never_see_it_in_part() {
    let mut failures = Vec::new();
    let upsert = || {
        Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".to_string(),
        ])))
    };
    let set_v = "UPDATE ledger SET v = v + 1 WHERE id <= 10";
    let move_key = "UPDATE ledger SET id = id + 1000, v = v + 1 WHERE id <= 10";
    // Moves ids 1..=10 onto the existing ids 11..=20. The UPDATE is refused
    // and changes nothing, as on trunk ("the new 'id' of 10 rows match a key
    // already stored, so nothing was changed").
    let onto_existing = "UPDATE ledger SET id = id + 10, v = v + 1 WHERE id <= 10";
    let changed = Some((100, expected_sum(1, 100) + 10));
    let onto_existing_after = None;
    let cases: Vec<UpdateCase<'_, _>> = vec![
        (
            "keyless files",
            vec![],
            None,
            vortex_config(),
            set_v,
            changed,
        ),
        // Rows 1..=10 are spread over three files, one per INSERT.
        (
            "keyless files, matched rows in three files",
            vec![],
            None,
            vortex_config(),
            "UPDATE ledger SET v = v + 1 WHERE id % 10 = 0",
            changed,
        ),
        (
            "keyless inline",
            vec![],
            None,
            VortexConfig::default(),
            set_v,
            changed,
        ),
        (
            "keyed keep-first files",
            vec!["id"],
            None,
            vortex_config(),
            set_v,
            changed,
        ),
        (
            "keyed upsert, key assigned, files",
            vec!["id"],
            upsert(),
            vortex_config(),
            move_key,
            changed,
        ),
        (
            "keyed upsert, key assigned onto existing keys, files",
            vec!["id"],
            upsert(),
            vortex_config(),
            onto_existing,
            onto_existing_after,
        ),
        (
            "keyed upsert, key assigned onto existing keys, inline",
            vec!["id"],
            upsert(),
            VortexConfig::default(),
            onto_existing,
            onto_existing_after,
        ),
        (
            "keyed upsert files (one-record path today)",
            vec!["id"],
            upsert(),
            vortex_config(),
            set_v,
            changed,
        ),
    ];
    for (label, key, on_conflict, config, update_sql, after) in cases {
        let (setup, _catalog, _table, ctx) =
            create_keyed_with_config("ledger", &key, on_conflict, config).await;
        if label.contains("three files") {
            for (first, last) in [(1, 33), (34, 66), (67, 100)] {
                run(
                    &ctx,
                    &format!("INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"),
                )
                .await;
            }
        } else {
            run(
                &ctx,
                "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
            )
            .await;
        }
        let before = (100, expected_sum(1, 100));
        assert_eq!(count_and_sum(&ctx, "ledger").await, before);

        let records_before = log_action_kinds(&setup.store, "ledger").await;
        let from = setup.faults.log().len();
        let dataset = setup
            .data_prefix
            .strip_suffix("/data")
            .expect("data prefix")
            .to_string();
        let is_head = move |path: &Path| {
            path.as_ref().starts_with(&dataset) && path.as_ref().ends_with("head")
        };
        setup.faults.arm(Op::Cas, is_head.clone(), Fault::Hold);
        let update = tokio::spawn({
            let ctx = ctx.clone();
            async move { ctx.sql(update_sql).await?.collect().await }
        });
        let wait = std::time::Duration::from_secs(5);
        let mut seen = Vec::new();
        let mut between_reads = Vec::new();
        let mut after_held = None;
        loop {
            let Ok(held) = tokio::time::timeout(wait, setup.faults.wait_held(after_held)).await
            else {
                break;
            };
            // A scan may wait behind the UPDATE's publish fences while its
            // head write is in flight; it then reads once the write lands.
            let mut reader = tokio::spawn({
                let ctx = ctx.clone();
                async move { try_count_and_sum(&ctx, "ledger").await }
            });
            let early = tokio::time::timeout(std::time::Duration::from_secs(1), &mut reader).await;
            setup.faults.arm(Op::Cas, is_head.clone(), Fault::Hold);
            let delivered = tokio::time::timeout(wait, setup.faults.deliver(held)).await;
            let responded = setup.faults.respond(held);
            let read = match early {
                Ok(read) => Some(read),
                Err(_) => tokio::time::timeout(wait, reader).await.ok(),
            };
            eprintln!("{label}: held head write {held}; reader {read:?}");
            seen.push(read.map(|joined| joined.expect("reader task")));
            let between = tokio::time::timeout(
                wait,
                tokio::spawn({
                    let ctx = ctx.clone();
                    async move { try_count_and_sum(&ctx, "ledger").await }
                }),
            )
            .await;
            eprintln!(
                "{label}: delivered {held}: {delivered:?}; responded {responded:?}; reader after it {between:?}"
            );
            between_reads.push(between.ok().map(|joined| joined.expect("reader task")));
            after_held = Some(held);
        }
        setup.faults.clear_rules();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(30), update)
            .await
            .expect("the UPDATE ends")
            .expect("update task");
        eprintln!(
            "{label}: UPDATE {:?}; records since: {:?}",
            outcome.as_ref().map(|_| ()),
            &log_action_kinds(&setup.store, "ledger").await[records_before.len()..]
        );
        let after = match (after, outcome) {
            (Some(after), Err(error)) => {
                failures.push(format!("{label}: the UPDATE failed: {error}"));
                after
            }
            (Some(after), Ok(outcome)) => {
                let reported: u64 = outcome
                    .iter()
                    .filter_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<arrow::array::UInt64Array>()
                            .map(|counts| counts.iter().flatten().sum::<u64>())
                    })
                    .sum();
                // Every changing UPDATE here matches 10 rows (hand arithmetic).
                if reported != 10 {
                    failures.push(format!(
                        "{label}: the UPDATE reported {reported} rows, not 10"
                    ));
                }
                after
            }
            (None, Err(error)) => {
                assert!(
                    error
                        .to_string()
                        .contains("rows match a key already stored, so nothing was changed"),
                    "{label}: {error}"
                );
                before
            }
            (None, Ok(_)) => panic!("{label}: the UPDATE onto stored keys was not refused"),
        };
        let writes = dataset_head_writes(&setup, from);
        let records_after = log_action_kinds(&setup.store, "ledger").await;
        let new_records = records_after[records_before.len()..].to_vec();
        let data_records: Vec<_> = new_records
            .iter()
            // Statistics and sequence reservations change no row.
            .filter(|record| {
                record
                    .iter()
                    .any(|kind| kind != "SetTableStats" && kind != "AdvanceSeq")
            })
            .collect();
        eprintln!("{label}: records the UPDATE and its maintenance added {new_records:?}");
        eprintln!(
            "{label}: reader during held head writes saw {seen:?}; head writes {}",
            writes.len()
        );
        let final_state = try_count_and_sum(&ctx, "ledger").await;
        if final_state != Ok(after) {
            failures.push(format!("{label}: final {final_state:?} != {after:?}"));
        }
        if seen.is_empty() && after != before {
            failures.push(format!(
                "{label}: no head write was held, so no reader ran during one"
            ));
        }
        if !seen
            .iter()
            .all(|seen| *seen == Some(Ok(before)) || *seen == Some(Ok(after)))
        {
            failures.push(format!(
                "{label}: a reader during a held head write saw {seen:?}"
            ));
        }
        eprintln!("{label}: readers after each delivered head write saw {between_reads:?}");
        if between_reads.iter().any(|read| {
            read.as_ref()
                .is_some_and(|read| *read != Ok(before) && *read != Ok(after))
        }) {
            failures.push(format!(
                "{label}: a reader between head writes saw {between_reads:?}"
            ));
        }
        if data_records.len() != usize::from(after != before) {
            failures.push(format!(
                "{label}: the UPDATE's rows and deletes span {} records: {data_records:?}",
                data_records.len()
            ));
        }
        // The one record removes the matched rows and adds their replacements.
        let removes = |kind: &String| {
            [
                "AddDeleteFiles",
                "AddInlineDeleteFiles",
                "RemoveInlinedData",
                "UpdateInlinedData",
            ]
            .contains(&kind.as_str())
        };
        let adds = |kind: &String| ["AddFiles", "AddInlinedData"].contains(&kind.as_str());
        if let [record] = data_records.as_slice()
            && !(record.iter().any(removes) && record.iter().any(adds))
        {
            failures.push(format!(
                "{label}: the UPDATE's record does not both remove and add rows: {record:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Seeded `splitmix64`, so a failing run can be repeated with its seed.
fn next_random(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Keyed UPDATEs give the rows `DuckDB` gives for the same statement on the
/// same seeded rows, on keep-first and upsert tables, inline and in files,
/// with lower- and mixed-case columns. The oracle's table has no key
/// constraint, because `DuckDB` checks a key row by row while an UPDATE runs
/// and would refuse a permutation the statement as a whole leaves valid. A
/// statement is refused, changing nothing, exactly when its result has a NULL
/// or repeated key (#14576); otherwise it reports the rows its predicate
/// matched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keyed_updates_match_duckdb() {
    let seed: u64 = std::env::var("KEYED_UPDATE_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or_else(|| {
            u64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("clock after epoch")
                    .as_nanos()
                    % u128::from(u64::MAX),
            )
            .expect("fits")
        });
    eprintln!("KEYED_UPDATE_SEED={seed}");
    let oracle = duckdb_oracle::Connection::open_in_memory()
        .expect("load the DuckDB oracle (ADBC_DRIVER_PATH from scripts/libduckdb.py)");
    // (SET, WHERE) over `{id}` and `{v}`; 40 rows with keys 1..=40.
    let statements = [
        ("{v} = {v} + 1", "{id} <= 10"),
        ("{id} = 11 - {id}", "{id} <= 10"),
        (
            "{id} = CASE WHEN {id} = 3 THEN 4 ELSE 3 END",
            "{id} IN (3, 4)",
        ),
        ("{id} = {id} + 1", "{id} >= 30"),
        ("{id} = 41 - {id}", "TRUE"),
        ("{id} = {id} + 1000, {v} = {v} + 1", "{id} % 7 = 0"),
        ("{id} = NULL", "{id} = 5"),
        ("{id} = 100", "{id} <= 2"),
        ("{id} = {id} + 10", "{id} <= 10"),
        ("{id} = {id} * 2", "{id} <= 20"),
        ("{v} = NULL", "{id} % 3 = 0"),
        ("{v} = {v} - 1", "TRUE"),
        ("{v} = {v} * 2", "{id} > 1000"),
    ];
    let mut random = seed;
    let mut cases = 0;
    for (id, v) in [("id", "v"), ("Id", "Val")] {
        let quote = |sql: &str| {
            sql.replace("{id}", &format!("\"{id}\""))
                .replace("{v}", &format!("\"{v}\""))
        };
        for keeps in ["keep-first", "upsert"] {
            let on_conflict = (keeps == "upsert")
                .then(|| OnConflict::Upsert(ColumnReference::new(vec![id.to_string()])));
            for (storage, config) in [
                ("inline", VortexConfig::default()),
                ("files", vortex_config()),
            ] {
                for (set, predicate) in statements {
                    cases += 1;
                    let label = format!("{keeps} {storage} \"{id}\": SET {set} WHERE {predicate}");
                    let rows: Vec<(i64, Option<i64>)> = (1..=40)
                        .map(|key| {
                            let value = next_random(&mut random);
                            (
                                key,
                                (!value.is_multiple_of(10))
                                    .then(|| i64::try_from(value % 1000).expect("fits")),
                            )
                        })
                        .collect();
                    let values = rows
                        .iter()
                        .map(|(key, value)| {
                            format!(
                                "({key}, {})",
                                value.map_or("NULL".to_string(), |value| value.to_string())
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    let update = quote(&format!("UPDATE t SET {set} WHERE {predicate}"));
                    let before = sorted_pairs(
                        rows.iter()
                            .map(|(key, value)| (Some(*key), *value))
                            .collect(),
                    );

                    oracle
                        .execute_batch(&quote(&format!(
                            "DROP TABLE IF EXISTS t; CREATE TABLE t ({{id}} BIGINT NOT NULL, {{v}} BIGINT); INSERT INTO t VALUES {values}"
                        )))
                        .expect("load the oracle's rows");
                    let matched = int64_pairs(
                        &oracle
                            .query(&quote(&format!(
                                "SELECT count(*), NULL::BIGINT FROM t WHERE {predicate}"
                            )))
                            .expect("count the oracle's matched rows"),
                    )[0]
                    .0
                    .expect("a count");
                    let expected = if let Err(error) = oracle.execute_batch(&update) {
                        eprintln!("{label}: the oracle refuses: {error}");
                        None
                    } else {
                        let after = sorted_pairs(int64_pairs(
                            &oracle
                                .query(&quote("SELECT {id}, {v} FROM t"))
                                .expect("read the oracle"),
                        ));
                        let mut keys: Vec<_> = after.iter().map(|(key, _)| *key).collect();
                        keys.dedup();
                        (keys.len() == after.len() && keys.iter().all(Option::is_some))
                            .then_some(after)
                    };

                    let schema = Arc::new(Schema::new(vec![
                        Field::new(id, DataType::Int64, false),
                        Field::new(v, DataType::Int64, true),
                    ]));
                    let (setup, _catalog, _table, ctx) = create_with_schema(
                        "t",
                        schema,
                        &[id],
                        on_conflict.clone(),
                        config.clone(),
                        "s3://bucket",
                        InlineDeletionVectors::default(),
                    )
                    .await;
                    run(&ctx, &format!("INSERT INTO t VALUES {values}")).await;
                    let records_before = log_action_kinds(&setup.store, "t").await.len();
                    let result = match ctx.sql(&update).await {
                        Ok(frame) => frame.collect().await,
                        Err(error) => Err(error),
                    };
                    let read = ctx
                        .sql(&quote("SELECT {id}, {v} FROM t"))
                        .await
                        .expect("plan the read")
                        .collect()
                        .await;
                    let served_rows = match read {
                        Ok(batches) => sorted_pairs(int64_pairs(&batches)),
                        Err(error) => panic!(
                            "{label}: the table does not serve reads after the UPDATE ({result:?}): {error} (seed {seed})"
                        ),
                    };
                    // Every row change of the UPDATE is in one record of the
                    // log, and nothing it writes commits outside it.
                    let data_records: Vec<_> = log_action_kinds(&setup.store, "t").await
                        [records_before..]
                        .iter()
                        .filter(|record| {
                            record
                                .iter()
                                .any(|kind| kind != "SetTableStats" && kind != "AdvanceSeq")
                        })
                        .cloned()
                        .collect();
                    let changes = expected.is_some() && matched > 0;
                    assert_eq!(
                        data_records.len(),
                        usize::from(changes),
                        "{label}: the UPDATE's records: {data_records:?} (seed {seed})"
                    );
                    match (&expected, result) {
                        (None, Err(error)) => {
                            eprintln!("{label}: refused: {error}");
                            assert_eq!(
                                served_rows, before,
                                "{label}: a refused UPDATE changes nothing (seed {seed})"
                            );
                        }
                        (Some(after), Ok(batches)) => {
                            let reported = batches
                                .first()
                                .and_then(|batch| {
                                    batch
                                        .column(0)
                                        .as_any()
                                        .downcast_ref::<arrow::array::UInt64Array>()
                                })
                                .map(|counts| counts.value(0));
                            assert_eq!(
                                &served_rows, after,
                                "{label}: the rows DuckDB gives (seed {seed})"
                            );
                            assert_eq!(
                                reported,
                                Some(u64::try_from(matched).expect("a count")),
                                "{label}: the UPDATE reports the rows it matched (seed {seed})"
                            );
                        }
                        (expected, result) => panic!(
                            "{label}: expected {}, got {result:?}; table {served_rows:?} (seed {seed})",
                            if expected.is_some() {
                                "the oracle's rows"
                            } else {
                                "a refusal"
                            }
                        ),
                    }
                }
            }
        }
    }
    eprintln!("{cases} keyed UPDATE cases matched DuckDB (seed {seed})");
}

/// The rows of two-column `Int64` batches.
fn int64_pairs(batches: &[arrow::record_batch::RecordBatch]) -> Vec<(Option<i64>, Option<i64>)> {
    let mut pairs = Vec::new();
    for batch in batches {
        let column = |index: usize| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("an Int64 column")
        };
        let (keys, values) = (column(0), column(1));
        for row in 0..batch.num_rows() {
            pairs.push((
                (!keys.is_null(row)).then(|| keys.value(row)),
                (!values.is_null(row)).then(|| values.value(row)),
            ));
        }
    }
    pairs
}

fn sorted_pairs(mut pairs: Vec<(Option<i64>, Option<i64>)>) -> Vec<(Option<i64>, Option<i64>)> {
    pairs.sort_unstable();
    pairs
}

/// While keyless UPDATEs repeat, some cancelled at a random point (a client
/// that disconnects), readers in other tasks only ever see the table before
/// or after a whole UPDATE: 100 rows, whose sum moves by 10 per UPDATE that
/// committed. An UPDATE's held change served to another task, or half of one
/// committed, shows as 90 or 110 rows. A cancellation may leave the table
/// refusing until its dataset reloads; the test reloads it on the same
/// catalog, as the runtime does, and the dataset reloaded from the store at
/// the end holds what readers last saw.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn readers_never_see_part_of_a_keyless_update_even_when_updates_are_cancelled() {
    const REFUSED: &str = "could not confirm whether it committed";
    let seed = std::env::var("KEYLESS_UPDATE_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or_else(|| {
            u64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("clock after epoch")
                    .as_nanos()
                    % u128::from(u64::MAX),
            )
            .expect("fits")
        });
    eprintln!("KEYLESS_UPDATE_SEED={seed}");
    let iterations: usize = std::env::var("KEYLESS_UPDATE_ITERATIONS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(60);
    let mut random = seed;
    for (label, config) in [
        ("keyless inline", VortexConfig::default()),
        ("keyless files", vortex_config()),
    ] {
        let (setup, catalog, _table, ctx) =
            create_keyed_with_config("ledger", &[], None, config).await;
        run(
            &ctx,
            "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
        )
        .await;
        let base = expected_sum(1, 100);
        // The dataset as the runtime serves it: replaced when it reloads.
        let current = Arc::new(std::sync::Mutex::new(ctx));
        let serving = |current: &Arc<std::sync::Mutex<SessionContext>>| {
            current.lock().expect("serving context").clone()
        };
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let current = Arc::clone(&current);
                let stop = Arc::clone(&stop);
                tokio::spawn(async move {
                    let (mut polls, mut refused) = (0_u64, 0_u64);
                    let mut bad = Vec::new();
                    let mut last = base;
                    while !stop.load(std::sync::atomic::Ordering::Acquire) {
                        let ctx = serving(&current);
                        polls += 1;
                        match try_count_and_sum(&ctx, "ledger").await {
                            Ok((count, sum)) => {
                                if count != 100 || (sum - base) % 10 != 0 || sum < last {
                                    bad.push(format!("({count}, {sum})"));
                                }
                                last = sum;
                            }
                            Err(error) if error.contains(REFUSED) => {
                                refused += 1;
                                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                            }
                            Err(error) => bad.push(error),
                        }
                    }
                    (polls, refused, bad)
                })
            })
            .collect();
        let (mut succeeded, mut cancelled, mut refused_updates, mut reloads) =
            (0_i64, 0_u64, 0_u64, 0_u64);
        let mut failed = Vec::new();
        let mut reload_times = Vec::new();
        for _ in 0..iterations {
            let update = tokio::spawn({
                let ctx = serving(&current);
                async move {
                    ctx.sql("UPDATE ledger SET v = v + 1 WHERE id <= 10")
                        .await?
                        .collect()
                        .await
                }
            });
            let result = if next_random(&mut random).is_multiple_of(3) {
                Some(update.await.expect("update task"))
            } else {
                let delay = next_random(&mut random) % 40;
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                if update.is_finished() {
                    Some(update.await.expect("update task"))
                } else {
                    update.abort();
                    let _ = update.await;
                    cancelled += 1;
                    None
                }
            };
            match result {
                Some(Ok(_)) => succeeded += 1,
                Some(Err(error)) if error.to_string().contains(REFUSED) => refused_updates += 1,
                Some(Err(error)) => failed.push(error.to_string()),
                None => {}
            }
            // The runtime reloads a dataset whose table refuses.
            if try_count_and_sum(&serving(&current), "ledger")
                .await
                .is_err_and(|error| error.contains(REFUSED))
            {
                let refused_at = Instant::now();
                let (_table, reloaded) =
                    open_on(&catalog, &setup.store, &setup.data_url, "ledger").await;
                try_count_and_sum(&reloaded, "ledger")
                    .await
                    .expect("the reloaded dataset serves reads");
                reload_times.push(refused_at.elapsed());
                *current.lock().expect("serving context") = reloaded;
                reloads += 1;
            }
        }
        // A last UPDATE publishes only after every earlier write has, so once
        // it returns no cancelled UPDATE's detached publish is still running.
        // A table that refuses is reloaded first, as the runtime does.
        let mut settled = false;
        for _ in 0..3 {
            let ctx = serving(&current);
            let last = async {
                ctx.sql("UPDATE ledger SET v = v + 1 WHERE id <= 10")
                    .await?
                    .collect()
                    .await
            }
            .await;
            match last {
                Ok(_) => {
                    succeeded += 1;
                    settled = true;
                    break;
                }
                Err(error) if error.to_string().contains(REFUSED) => {
                    let (_table, reloaded) =
                        open_on(&catalog, &setup.store, &setup.data_url, "ledger").await;
                    *current.lock().expect("serving context") = reloaded;
                    reloads += 1;
                }
                Err(error) => panic!("{label}: the last UPDATE fails: {error} (seed {seed})"),
            }
        }
        assert!(settled, "{label}: the last UPDATE applies (seed {seed})");
        stop.store(true, std::sync::atomic::Ordering::Release);
        let (mut polls, mut refused_reads) = (0, 0);
        let mut bad = Vec::new();
        for reader in readers {
            let (reader_polls, reader_refused, reader_bad) = reader.await.expect("reader task");
            polls += reader_polls;
            refused_reads += reader_refused;
            bad.extend(reader_bad);
        }
        reload_times.sort_unstable();
        if let Some(max) = reload_times.last() {
            let p99 = reload_times[(reload_times.len() * 99).div_ceil(100) - 1];
            eprintln!(
                "{label}: {} reloads, refusal to serving again: p99 {p99:?}, max {max:?}",
                reload_times.len()
            );
        }
        let ctx = serving(&current);
        let last_read = try_count_and_sum(&ctx, "ledger").await;
        eprintln!(
            "{label}: seed {seed}, {iterations} UPDATEs: {succeeded} succeeded, {cancelled} cancelled, {refused_updates} refused, {} failed {failed:?}; {reloads} reloads; {polls} reader polls, {refused_reads} refused, {} bad {bad:?}; last read {last_read:?}",
            failed.len(),
            bad.len()
        );
        if !bad.is_empty() || last_read.as_ref().is_ok_and(|(count, _)| *count != 100) {
            // Whether the store holds it too, or only this process's view.
            let (_reopened_catalog, _reopened, reopened_ctx) =
                reopen_in(&setup.store, &setup.data_url, "ledger").await;
            eprintln!(
                "{label}: reopened from the store: {:?}",
                try_count_and_sum(&reopened_ctx, "ledger").await
            );
        }
        assert!(
            bad.is_empty(),
            "{label}: readers saw part of an UPDATE: {bad:?} (seed {seed})"
        );
        assert!(
            failed.is_empty(),
            "{label}: UPDATEs failed: {failed:?} (seed {seed})"
        );
        let (count, sum) = last_read.expect("the reloaded dataset serves reads");
        assert_eq!(count, 100, "{label}: final row count (seed {seed})");
        assert_eq!((sum - base) % 10, 0, "{label}: final sum (seed {seed})");
        let committed = (sum - base) / 10;
        assert!(
            // Every UPDATE of the loop, and the last one.
            committed >= succeeded && committed <= i64::try_from(iterations + 1).expect("fits"),
            "{label}: {committed} committed, {succeeded} succeeded (seed {seed})"
        );
        assert!(
            polls > 0 && cancelled > 0 && succeeded > 0,
            "{label}: the run exercised readers, cancellations and successes (seed {seed})"
        );
        // The log still accepts changes after the cancellations.
        run(&ctx, "UPDATE ledger SET v = v + 1 WHERE id <= 10").await;
        assert_eq!(
            count_and_sum(&ctx, "ledger").await,
            (100, sum + 10),
            "{label}: an UPDATE after the cancellations (seed {seed})"
        );
        // What committed, independent of this process's view.
        let (_reopened_catalog, _reopened, reopened_ctx) =
            reopen_in(&setup.store, &setup.data_url, "ledger").await;
        assert_eq!(
            try_count_and_sum(&reopened_ctx, "ledger").await,
            Ok((100, sum + 10)),
            "{label}: the store holds what readers see (seed {seed})"
        );
    }
}

/// Count and sum, or the error a query returns while the table reloads.
async fn try_count_and_sum(ctx: &SessionContext, name: &str) -> Result<(i64, i64), String> {
    let batches = ctx
        .sql(&format!("SELECT count(*), coalesce(sum(v), 0) FROM {name}"))
        .await
        .map_err(|error| error.to_string())?
        .collect()
        .await
        .map_err(|error| error.to_string())?;
    let batch = &batches[0];
    let value = |column: usize| {
        batch
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 column")
            .value(0)
    };
    Ok((value(0), value(1)))
}

/// A keyless UPDATE cancelled after its record's head write landed, but
/// before it learned so, has an unknown outcome from its own point of view:
/// the table serves the UPDATE's rows or refuses until its dataset reloads,
/// never the state before the committed record or part of it, and the
/// reloaded dataset serves the UPDATE, one record in the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyless_update_cancelled_with_its_landed_head_write_unanswered_is_read_back() {
    for (label, config) in [
        ("keyless files", vortex_config()),
        ("keyless inline", VortexConfig::default()),
    ] {
        let (setup, catalog, _table, ctx) =
            create_keyed_with_config("ledger", &[], None, config).await;
        run(
            &ctx,
            "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
        )
        .await;
        let after = (100, expected_sum(1, 100) + 10);
        let records_before = log_action_kinds(&setup.store, "ledger").await.len();
        let mut reopens = catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .expect("an object-native catalog")
            .reopen_watch("ledger")
            .expect("the dataset's log follows reload requests");
        reopens.borrow_and_update();
        let dataset = setup
            .data_prefix
            .strip_suffix("/data")
            .expect("data prefix")
            .to_string();
        let is_head = move |path: &Path| {
            path.as_ref().starts_with(&dataset) && path.as_ref().ends_with("head")
        };
        setup.faults.arm(Op::Cas, is_head.clone(), Fault::Hold);
        let update = tokio::spawn({
            let ctx = ctx.clone();
            async move {
                ctx.sql("UPDATE ledger SET v = v + 1 WHERE id <= 10")
                    .await?
                    .collect()
                    .await
            }
        });
        let wait = std::time::Duration::from_secs(5);
        let mut after_held = None;
        let mut cancelled_unanswered = false;
        while let Ok(held) = tokio::time::timeout(wait, setup.faults.wait_held(after_held)).await {
            setup.faults.arm(Op::Cas, is_head.clone(), Fault::Hold);
            tokio::time::timeout(wait, setup.faults.deliver(held))
                .await
                .expect("deliver the head write")
                .expect("the head write lands");
            let records = log_action_kinds(&setup.store, "ledger").await;
            let landed_data = records[records_before..].iter().any(|record| {
                record
                    .iter()
                    .any(|kind| kind != "SetTableStats" && kind != "AdvanceSeq")
            });
            if landed_data {
                // Before the abort: the recovery it starts writes the head too,
                // and a rule still armed would hold that write for good.
                setup.faults.clear_rules();
                update.abort();
                cancelled_unanswered = true;
                break;
            }
            setup.faults.respond(held).expect("answer the head write");
            after_held = Some(held);
        }
        assert!(
            cancelled_unanswered,
            "{label}: the UPDATE's record landed while its head write was held"
        );
        let _ = update.await;
        // The table either serves the UPDATE or, as on trunk, refuses reads
        // until its dataset reloads: never the state before a record that
        // committed, never part of it.
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut reads = Vec::new();
        while Instant::now() < deadline {
            reads.push(try_count_and_sum(&ctx, "ledger").await);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        eprintln!(
            "{label}: {} reads after the cancellation; first {:?}, last {:?}",
            reads.len(),
            reads.first(),
            reads.last()
        );
        assert!(
            reads.iter().all(|read| match read {
                Ok(read) => *read == after,
                Err(error) => error.contains("could not confirm whether it committed"),
            }),
            "{label}: every read serves the UPDATE or refuses until a reload: {reads:?}"
        );
        if reads.iter().any(Result::is_err) {
            tokio::time::timeout(Duration::from_secs(10), reopens.changed())
                .await
                .expect("the refusing table asks for its dataset to reload")
                .expect("the dataset's log is open");
        }
        // The reload the runtime runs on that request: the dataset reopened
        // on its catalog from what committed.
        let (_reopened, reopened_ctx) =
            open_on(&catalog, &setup.store, &setup.data_url, "ledger").await;
        assert_eq!(
            try_count_and_sum(&reopened_ctx, "ledger").await,
            Ok(after),
            "{label}: the reloaded dataset serves the landed UPDATE"
        );
        let data_records: Vec<_> = log_action_kinds(&setup.store, "ledger").await[records_before..]
            .iter()
            .filter(|record| {
                record
                    .iter()
                    .any(|kind| kind != "SetTableStats" && kind != "AdvanceSeq")
            })
            .cloned()
            .collect();
        assert_eq!(
            data_records.len(),
            1,
            "{label}: the UPDATE is one record in the log: {data_records:?}"
        );
    }
}

/// The current snapshot's data files of `name`, sorted, and how many deletion
/// vectors the table has live.
async fn live_files_and_vectors(
    catalog: &Arc<dyn MetadataCatalog>,
    name: &str,
) -> (Vec<String>, usize) {
    let stored = catalog.get_table(name).await.expect("stored table");
    let mut files: Vec<String> = catalog
        .get_snapshot_files(&stored.table_id, &stored.current_snapshot_id)
        .await
        .expect("manifest")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    files.sort();
    let vectors = catalog
        .get_table_delete_files(&stored.table_id)
        .await
        .expect("deletion vectors")
        .len();
    (files, vectors)
}

/// The rows of `ledger` after `rounds` rounds of adding 1 to `v` for ids 1 to
/// 50, from `v = id * 10` for ids 1 to 100.
fn ledger_after(rounds: i64) -> Vec<(i64, i64)> {
    (1..=100)
        .map(|id| (id, id * 10 + if id <= 50 { rounds } else { 0 }))
        .collect()
}

/// A keyless UPDATE whose delete leg empties a data file takes the file out of
/// the snapshot in its one record, as a DELETE that commits on its own does,
/// rather than writing a deletion vector that hides every row of it. The
/// reference is the same rows deleted and re-inserted statement by statement:
/// after each round both leave the same number of live files and deletion
/// vectors, and neither grows with the number of rounds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyless_update_that_empties_a_file_takes_it_out_of_the_snapshot() {
    const ROUNDS: i64 = 6;
    let mut arms = Vec::new();
    for arm in ["held update", "delete then insert"] {
        let (_setup, catalog, _table, ctx) = create_with_deletion_vector_objects("ledger").await;
        run(
            &ctx,
            "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
        )
        .await;
        let mut rounds = Vec::new();
        for round in 1..=ROUNDS {
            if arm == "held update" {
                run(&ctx, "UPDATE ledger SET v = v + 1 WHERE id <= 50").await;
            } else {
                run(&ctx, "DELETE FROM ledger WHERE id <= 50").await;
                run(
                    &ctx,
                    &format!(
                        "INSERT INTO ledger SELECT value AS id, value * 10 + {round} AS v FROM generate_series(1, 50)"
                    ),
                )
                .await;
            }
            assert_eq!(
                sorted_rows(&ctx, "ledger").await,
                ledger_after(round),
                "{arm}, round {round}: the rows"
            );
            let (files, vectors) = live_files_and_vectors(&catalog, "ledger").await;
            rounds.push((files.len(), vectors));
        }
        eprintln!("{arm}: (live files, live deletion vectors) per round: {rounds:?}");
        arms.push(rounds);
    }
    assert_eq!(
        arms[0], arms[1],
        "the held UPDATE leaves the live files and deletion vectors the same rows deleted and re-inserted leave"
    );
    assert_eq!(
        arms[0].first(),
        arms[0].last(),
        "the held UPDATE's live files and deletion vectors do not grow with the rounds"
    );
}

/// A keyless UPDATE whose delete leg takes a file out of the snapshot, with
/// the process gone once its record landed and before it learned so or
/// published anything: the removal is in that one record, and a restart serves
/// the UPDATE whole, with no data file or row live twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyless_update_that_removes_a_file_survives_a_crash_after_its_record_lands() {
    let (setup, catalog, table, ctx) = create("ledger").await;
    run(
        &ctx,
        "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
    )
    .await;
    let (base_files, _) = live_files_and_vectors(&catalog, "ledger").await;
    // The first UPDATE writes its replacement rows to a file of their own,
    // which the second one empties.
    run(&ctx, "UPDATE ledger SET v = v + 1 WHERE id <= 50").await;
    let (files_before, _) = live_files_and_vectors(&catalog, "ledger").await;
    let emptied: Vec<&String> = files_before
        .iter()
        .filter(|file| !base_files.contains(file))
        .collect();
    assert_eq!(
        emptied.len(),
        1,
        "precondition: the first UPDATE's replacement rows are in one file: base {base_files:?}, after {files_before:?}"
    );
    let emptied = emptied[0].clone();
    let records_before = log_action_kinds(&setup.store, "ledger").await.len();
    let dataset = setup
        .data_prefix
        .strip_suffix("/data")
        .expect("data prefix")
        .to_string();
    let is_head =
        move |path: &Path| path.as_ref().starts_with(&dataset) && path.as_ref().ends_with("head");
    setup.faults.arm(Op::Cas, is_head.clone(), Fault::Hold);
    let update = tokio::spawn({
        let ctx = ctx.clone();
        async move {
            ctx.sql("UPDATE ledger SET v = v + 1 WHERE id <= 50")
                .await?
                .collect()
                .await
        }
    });
    // Readers on the table the UPDATE runs on, across its commit and its
    // cancellation: each sees the rows before the UPDATE or after it, or is
    // refused until the dataset reloads, never part of it.
    let reading = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let ctx = ctx.clone();
            let reading = Arc::clone(&reading);
            tokio::spawn(async move {
                let mut reads = Vec::new();
                while reading.load(std::sync::atomic::Ordering::Acquire) {
                    reads.push(sorted_rows_or_error(&ctx, "ledger").await);
                    tokio::task::yield_now().await;
                }
                reads
            })
        })
        .collect();
    let wait = Duration::from_secs(5);
    let mut after_held = None;
    let mut landed = None;
    while let Ok(held) = tokio::time::timeout(wait, setup.faults.wait_held(after_held)).await {
        setup.faults.arm(Op::Cas, is_head.clone(), Fault::Hold);
        tokio::time::timeout(wait, setup.faults.deliver(held))
            .await
            .expect("deliver the head write")
            .expect("the head write lands");
        let records = log_action_kinds(&setup.store, "ledger").await;
        if let Some(record) = records[records_before..].iter().find(|record| {
            record
                .iter()
                .any(|kind| kind != "SetTableStats" && kind != "AdvanceSeq")
        }) {
            // The process ends here: nothing after the landed head write runs.
            update.abort();
            landed = Some(record.clone());
            break;
        }
        setup.faults.respond(held).expect("answer the head write");
        after_held = Some(held);
    }
    setup.faults.clear_rules();
    let landed = landed.expect("the UPDATE's record landed while its head write was held");
    assert!(
        landed.iter().any(|kind| kind == "RemoveFiles"),
        "the UPDATE's one record takes the emptied file out of the snapshot: {landed:?}"
    );
    let _ = update.await;
    // Long enough for the readers that waited on the UPDATE's fences to run
    // once they were released.
    tokio::time::sleep(Duration::from_millis(500)).await;
    reading.store(false, std::sync::atomic::Ordering::Release);
    let mut reads = Vec::new();
    for reader in readers {
        reads.extend(reader.await.expect("reader"));
    }
    let (before, after) = (ledger_after(1), ledger_after(2));
    let unexpected: Vec<_> = reads
        .iter()
        .filter(|read| match read {
            Ok(rows) => *rows != before && *rows != after,
            Err(error) => !error.contains("could not confirm whether it committed"),
        })
        .collect();
    eprintln!(
        "{} reads across the UPDATE: {} before it, {} after it, {} refused",
        reads.len(),
        reads
            .iter()
            .filter(|read| read.as_ref().is_ok_and(|rows| *rows == before))
            .count(),
        reads
            .iter()
            .filter(|read| read.as_ref().is_ok_and(|rows| *rows == after))
            .count(),
        reads.iter().filter(|read| read.is_err()).count(),
    );
    assert!(
        unexpected.is_empty(),
        "every read sees the table before or after the UPDATE, or is refused until a reload: {unexpected:?}"
    );
    drop((table, ctx, catalog));

    let (catalog, _table, ctx) = reopen_in(&setup.store, &setup.data_url, "ledger").await;
    assert_eq!(
        sorted_rows(&ctx, "ledger").await,
        after,
        "the restarted dataset serves both UPDATEs whole, each row once"
    );
    let (files_after, _) = live_files_and_vectors(&catalog, "ledger").await;
    let mut unique = files_after.clone();
    unique.dedup();
    assert_eq!(unique, files_after, "no data file is live twice");
    let added = files_after
        .iter()
        .filter(|file| !files_before.contains(file))
        .count();
    let removed: Vec<&String> = files_before
        .iter()
        .filter(|file| !files_after.contains(file))
        .collect();
    assert_eq!(
        (removed, added),
        (vec![&emptied], 1),
        "the UPDATE took out exactly the file it emptied and added one replacement: before {files_before:?}, after {files_after:?}"
    );
    let data_records: Vec<_> = log_action_kinds(&setup.store, "ledger").await[records_before..]
        .iter()
        .filter(|record| {
            record
                .iter()
                .any(|kind| kind != "SetTableStats" && kind != "AdvanceSeq")
        })
        .cloned()
        .collect();
    assert_eq!(
        data_records.len(),
        1,
        "the UPDATE, its removal included, is one record in the log: {data_records:?}"
    );
}

/// A keyless UPDATE cancelled after its replacement rows were uploaded, but
/// before its change was handed to the log, never committed: the table keeps
/// serving the rows as they were without a reload, and the uploaded file is an
/// orphan that the orphan sweep reclaims.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyless_update_cancelled_before_its_record_is_not_reloaded() {
    let (setup, catalog, table, ctx) =
        create_keyed_with_config("ledger", &[], None, vortex_config()).await;
    run(
        &ctx,
        "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
    )
    .await;
    let before = (100, expected_sum(1, 100));
    let records_before = log_action_kinds(&setup.store, "ledger").await.len();
    let mut reopens = catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog")
        .reopen_watch("ledger")
        .expect("the dataset's log follows reload requests");
    reopens.borrow_and_update();
    let data_prefix = setup.data_prefix.clone();
    let is_data_file = move |path: &Path| {
        path.as_ref().starts_with(&data_prefix) && path.as_ref().ends_with(".vortex")
    };
    let from = setup.faults.log().len();
    for op in [Op::Put, Op::MultipartComplete] {
        setup.faults.arm(op, is_data_file.clone(), Fault::Hold);
    }
    let update = tokio::spawn({
        let ctx = ctx.clone();
        async move {
            ctx.sql("UPDATE ledger SET v = v + 1 WHERE id <= 10")
                .await?
                .collect()
                .await
        }
    });
    let held = tokio::time::timeout(Duration::from_secs(10), setup.faults.wait_held(None))
        .await
        .expect("the UPDATE uploads its replacement rows");
    tokio::time::timeout(Duration::from_secs(5), setup.faults.deliver(held))
        .await
        .expect("deliver the upload")
        .expect("the upload lands");
    let mut uploaded: Vec<String> = setup.faults.log()[from..]
        .iter()
        .filter(|applied| {
            matches!(applied.op, Op::Put | Op::MultipartComplete)
                && applied.result.is_ok()
                && is_data_file(&applied.path)
        })
        .map(|applied| applied.path.to_string())
        .collect();
    uploaded.dedup();
    assert_eq!(
        uploaded.len(),
        1,
        "the UPDATE's one replacement file landed: {uploaded:?}"
    );
    // Cancelled while it waits for the upload's answer: the change is still
    // held in memory, and nothing of it reached the log.
    update.abort();
    assert!(
        update
            .await
            .expect_err("the UPDATE was cancelled")
            .is_cancelled(),
        "the UPDATE ended by its cancellation"
    );
    setup.faults.clear_rules();

    assert_eq!(
        try_count_and_sum(&ctx, "ledger").await,
        Ok(before),
        "the cancelled UPDATE changed no row, and the table serves without a reload"
    );
    assert_eq!(
        log_action_kinds(&setup.store, "ledger").await.len(),
        records_before,
        "nothing of the cancelled UPDATE reached the log"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(500), reopens.changed())
            .await
            .is_err(),
        "the table did not ask for its dataset to reload"
    );

    // The uploaded files are in the store and named by no commit, so they are
    // left for the orphan sweep; a later commit dates them older than the head.
    for path in &uploaded {
        assert!(
            setup.store.head(&Path::from(path.as_str())).await.is_ok(),
            "the cancelled UPDATE's file {path} is still in the store"
        );
    }
    run(&ctx, "INSERT INTO ledger VALUES (101, 1010)").await;
    table.set_orphan_age_floor(Duration::ZERO);
    let report = table
        .sweep_orphan_files_now()
        .await
        .expect("the orphan sweep");
    assert_eq!(report.skipped, None, "the orphan sweep ran");
    for path in &uploaded {
        let file = path.rsplit('/').next().expect("a file name");
        assert!(
            report.retired.iter().any(|key| key.ends_with(file)),
            "the orphan sweep retires the cancelled UPDATE's file {file}: {report:?}"
        );
    }
    assert_eq!(
        try_count_and_sum(&ctx, "ledger").await,
        Ok((101, expected_sum(1, 100) + 1010)),
        "the table serves the rows as they were plus the later insert"
    );
}

/// Records the epochs a table reports durable to its change source.
#[derive(Default)]
struct RecordingSlotAdvancer {
    durable: parking_lot::Mutex<Vec<u64>>,
}

#[async_trait]
impl cayenne::SlotAdvancer for RecordingSlotAdvancer {
    async fn on_checkpoint_durable(&self, durable_epoch: u64) {
        self.durable.lock().push(durable_epoch);
    }
}

/// A key-moving UPDATE of a change-stream table whose rows are still only in
/// memory, cancelled at each of its data uploads in turn: the rows are never
/// lost. The UPDATE makes them durable in a record of their own before its
/// change opens, so the table serves, and the store holds after a checkpoint,
/// the rows as they were or as the UPDATE left them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_update_never_loses_rows_a_change_stream_held_in_memory() {
    let seed: Vec<(i64, i64)> = (1..=20).map(|id| (id, id * 10)).collect();
    // `UPDATE ... SET id = id + 1000 WHERE id <= 5` by hand.
    let mut updated: Vec<(i64, i64)> = (6..=20).map(|id| (id, id * 10)).collect();
    updated.extend((1..=5).map(|id| (id + 1000, id * 10)));
    // Upload 1 is the change stream's own record; later ones belong to the
    // UPDATE's held change.
    let mut cancelled_in_held_change = 0;
    let mut completed = 0;
    for abort_at in 1..=4_usize {
        let name = "cdc_orders";
        let (mut setup, catalog) = KeyedSetup::new(name).await;
        let faults = Arc::new(FaultStore::new(setup.store(None)));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
        let (table, ctx) = setup
            .create(name, &store, catalog, cdc_config(CdcDurability::Memory))
            .await;
        let advancer = Arc::new(RecordingSlotAdvancer::default());
        table.install_slot_advancer(Arc::clone(&advancer) as Arc<dyn cayenne::SlotAdvancer>);
        cdc_upsert(&table, &seed).await;
        assert_eq!(
            sorted_rows(&ctx, name).await,
            seed,
            "precondition: the change stream's rows"
        );
        assert!(
            advancer.durable.lock().is_empty(),
            "precondition: nothing acknowledged"
        );
        let data_prefix = setup.data_prefix.clone();
        let is_data = move |path: &Path| {
            path.as_ref().starts_with(&data_prefix) && path.as_ref().ends_with(".vortex")
        };
        let hold = || {
            for op in [Op::Put, Op::MultipartComplete] {
                faults.arm(op, is_data.clone(), Fault::Hold);
            }
        };
        hold();
        let update = tokio::spawn({
            let ctx = ctx.clone();
            async move {
                ctx.sql(&format!("UPDATE {name} SET id = id + 1000 WHERE id <= 5"))
                    .await?
                    .collect()
                    .await
            }
        });
        let mut after = None;
        let mut reached = 0;
        let mut aborted = false;
        while let Ok(held) =
            tokio::time::timeout(Duration::from_secs(3), faults.wait_held(after)).await
        {
            reached += 1;
            tokio::time::timeout(Duration::from_secs(5), faults.deliver(held))
                .await
                .expect("deliver the upload")
                .expect("the upload lands");
            if reached == abort_at {
                update.abort();
                aborted = true;
                break;
            }
            hold();
            faults.respond(held).expect("answer the upload");
            after = Some(held);
        }
        faults.clear_rules();
        let outcome = update.await;
        let either = |rows: &Result<Vec<(i64, i64)>, String>| {
            rows.as_ref()
                .is_ok_and(|rows| *rows == seed || *rows == updated)
        };
        let read = sorted_rows_or_error(&ctx, name).await;
        match &outcome {
            Err(join) if aborted && join.is_cancelled() => {
                if abort_at >= 2 {
                    cancelled_in_held_change += 1;
                }
                assert!(
                    either(&read),
                    "abort at upload {abort_at}: the table serves {read:?}"
                );
            }
            Ok(Ok(_)) if !aborted => {
                completed += 1;
                assert_eq!(
                    read,
                    Ok(updated.clone()),
                    "abort at upload {abort_at} never reached ({reached} uploads): the UPDATE applied"
                );
            }
            other => panic!(
                "abort at upload {abort_at} (aborted {aborted}, {reached} uploads): the UPDATE ended {other:?}; the table serves {read:?}"
            ),
        }
        // A source position acknowledged as durable means its rows survive
        // without another checkpoint: reopen first, checkpoint only if none was.
        let acknowledged = advancer.durable.lock().clone();
        if acknowledged.is_empty() {
            table
                .checkpoint_mem_tier()
                .await
                .expect("checkpoint after the UPDATE");
        }
        let (_reopened, reopened_ctx, _) = setup.reopen(name, &store).await;
        let stored = sorted_rows_or_error(&reopened_ctx, name).await;
        assert_eq!(
            stored, read,
            "abort at upload {abort_at} (acknowledged epochs {acknowledged:?}): the store holds what the table served"
        );
    }
    assert!(
        cancelled_in_held_change > 0 && completed > 0,
        "an UPDATE was cancelled inside its held change ({cancelled_in_held_change}) and one ran to the end ({completed})"
    );
}

async fn sorted_rows_or_error(ctx: &SessionContext, name: &str) -> Result<Vec<(i64, i64)>, String> {
    let batches = ctx
        .sql(&format!("SELECT id, v FROM {name} ORDER BY id"))
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id")
                .clone();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("v")
                .clone();
            (0..batch.num_rows()).map(move |row| (ids.value(row), values.value(row)))
        })
        .collect())
}

/// An UPDATE whose WHERE clause calls a volatile function is refused before it
/// writes anything: the rows it updates are chosen once for their new values
/// and again to remove them, and `random()` would choose different rows each
/// time, losing some and duplicating the keys of others. A volatile function
/// in SET is computed once, so that UPDATE applies with every row and key kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_whose_where_clause_is_volatile_is_refused() {
    let seeded: Vec<(i64, i64)> = (1..=100).map(|id| (id, id * 10)).collect();
    for (label, config) in [
        ("files", vortex_config()),
        ("inline", VortexConfig::default()),
    ] {
        let (_setup, _catalog, _table, ctx) =
            create_keyed_with_config("ledger", &["id"], None, config).await;
        run(
            &ctx,
            "INSERT INTO ledger SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
        )
        .await;
        for round in 0..20 {
            let refused = ctx
                .sql("UPDATE ledger SET v = v + 1 WHERE random() < 0.5")
                .await
                .expect("plan the statement");
            let Err(error) = refused.collect().await else {
                let rows = sorted_rows_or_error(&ctx, "ledger").await;
                let distinct = rows.as_ref().map(|rows| {
                    rows.iter()
                        .map(|(id, _)| *id)
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                });
                panic!(
                    "{label} round {round}: the UPDATE was applied; the table now has {:?} rows and {distinct:?} distinct ids (seeded 100)",
                    rows.as_ref().map(Vec::len)
                );
            };
            let error = error.to_string();
            assert!(
                error.contains("Failed to update dataset 'ledger': its WHERE clause calls random(), which returns a different value on each call, so the rows to update can't be chosen once. Nothing was changed. Use a condition that doesn't call a volatile function."),
                "{label} round {round}: {error}"
            );
            assert_eq!(
                sorted_rows_or_error(&ctx, "ledger").await,
                Ok(seeded.clone()),
                "{label} round {round}: the refused UPDATE changed no row"
            );
        }
        for (statement, refusal) in [
            // DataFusion rewrites this IN subquery into a join and refuses the
            // UPDATE before the table sees its condition.
            (
                "UPDATE ledger SET v = v + 1 WHERE id IN (SELECT id FROM ledger WHERE random() < 0.5)",
                "UPDATE on table 'ledger' with an IN or an EXISTS subquery in its WHERE clause is not supported",
            ),
            (
                "UPDATE ledger SET v = v + 1 WHERE id < (SELECT CAST(random() * 100 AS BIGINT))",
                "Failed to update dataset 'ledger': its WHERE clause calls random(), which returns a different value on each call",
            ),
        ] {
            let outcome = match ctx.sql(statement).await {
                Ok(frame) => frame.collect().await.map(|_| ()),
                Err(error) => Err(error),
            };
            let rows = sorted_rows_or_error(&ctx, "ledger").await;
            eprintln!("{label}: {statement}: {outcome:?}");
            let Err(error) = outcome else {
                panic!(
                    "{label}: {statement} was applied; the table now has {:?} rows",
                    rows.as_ref().map(Vec::len)
                );
            };
            assert!(
                error.to_string().contains(refusal),
                "{label}: {statement} is refused with \"{refusal}\": {error}"
            );
            assert_eq!(
                rows,
                Ok(seeded.clone()),
                "{label}: {statement} changed no row ({error})"
            );
        }
        let batches = ctx
            .sql("UPDATE ledger SET v = CAST(random() * 1000 AS BIGINT) + 100000 WHERE id <= 50")
            .await
            .expect("plan the volatile SET")
            .collect()
            .await
            .expect("a volatile SET applies");
        assert_eq!(
            update_row_count(&batches),
            50,
            "{label}: the volatile SET reports 50 rows"
        );
        let rows = sorted_rows_or_error(&ctx, "ledger").await.expect("read");
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            (1..=100).collect::<Vec<_>>(),
            "{label}: every key once after the volatile SET"
        );
        assert!(
            rows[..50]
                .iter()
                .all(|(_, v)| (100_000..101_000).contains(v)),
            "{label}: the 50 matched rows take new values: {:?}",
            &rows[..50]
        );
        assert_eq!(
            rows[50..],
            seeded[50..],
            "{label}: the other rows are unchanged"
        );

        // A table that keeps the last version of each key supersedes the rows
        // its insert leg writes, choosing them once, so a volatile WHERE
        // clause applies there.
        let (_setup, _catalog, _table, ctx) = create_keyed_with_config(
            "upserted",
            &["id"],
            Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            if label == "files" {
                vortex_config()
            } else {
                VortexConfig::default()
            },
        )
        .await;
        run(
            &ctx,
            "INSERT INTO upserted SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)",
        )
        .await;
        let batches = ctx
            .sql("UPDATE upserted SET v = v + 1 WHERE random() < 0.5")
            .await
            .expect("plan the upsert UPDATE")
            .collect()
            .await
            .expect("a volatile WHERE clause applies on an upsert table");
        let reported = update_row_count(&batches);
        let rows = sorted_rows_or_error(&ctx, "upserted").await.expect("read");
        assert_eq!(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            (1..=100).collect::<Vec<_>>(),
            "{label}: every key once after the upsert UPDATE"
        );
        let updated = rows.iter().filter(|(id, v)| *v == id * 10 + 1).count();
        assert!(
            rows.iter()
                .all(|(id, v)| *v == id * 10 || *v == id * 10 + 1),
            "{label}: each row is unchanged or gained 1: {rows:?}"
        );
        assert_eq!(
            u64::try_from(updated).expect("fits"),
            reported,
            "{label}: the rows that gained 1 are the rows the UPDATE reports"
        );
    }
}

/// The row count an UPDATE reports.
fn update_row_count(batches: &[arrow::record_batch::RecordBatch]) -> u64 {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a UInt64 count")
                .values()
                .to_vec()
        })
        .sum()
}

/// A repeated aggregate over more files than the scan has partitions takes all
/// but the newest file from the per-file aggregate cache. It reads that one
/// file several ranges at a time, not one range after another.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_one_file_an_aggregate_reads_is_read_several_ranges_at_a_time() {
    a_new_file_is_read_several_ranges_at_a_time(1, false).await;
}

/// With as many new files as the scan has partitions, each file's share of the
/// decoding is one range at a time. A filtered aggregate still has several ranges
/// of each in flight, because it waits for the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_of_many_files_an_aggregate_reads_has_several_ranges_in_flight() {
    a_new_file_is_read_several_ranges_at_a_time(8, false).await;
}

/// Files at the edge of a filter's range are not cached: the ordinary scan reads
/// them, with several ranges of each in flight too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_at_the_edge_of_a_range_have_several_ranges_in_flight() {
    a_new_file_is_read_several_ranges_at_a_time(8, true).await;
}

/// Runs a cached aggregate again after `new_files` more files are written. With
/// `edge`, its filter keeps every `id` of a new file but the last.
async fn a_new_file_is_read_several_ranges_at_a_time(new_files: u64, edge: bool) {
    const CACHED_FILES: i64 = 12;
    /// Text that does not compress. The file stores it in ranges of 1 MiB, and a
    /// scan split of 8,192 rows lies in at most two of them.
    const BODY_BYTES: usize = 128;
    const NEW_ROWS: i64 = 32_768;
    /// 2.5 MiB, more than the two ranges of one split.
    const MORE_THAN_ONE_SPLIT: u64 = 5 << 19;

    let (setup, catalog, _, _) = create("other").await;
    let datasets = catalog_datasets_prefix(&setup.data_prefix);
    let data_prefix = format!("{datasets}/{}/data", new_dataset_folder("logs"));
    let data_url = format!("s3://bucket/{data_prefix}");
    let state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(8))
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(CayenneFileAggregateCacheRewriter::new()))
        .build();
    let ctx = SessionContext::new_with_state(state);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
    ]));
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            // Not through `setup.faults`, which serves one GET at a time.
            ObjectStoreConfig {
                url: url::Url::parse(&data_url).expect("data url"),
                store: Arc::clone(&setup.counting) as Arc<dyn ObjectStore>,
            },
        )
        .create(CreateTableOptions {
            table_name: "logs".to_string(),
            schema: Arc::clone(&schema),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                compaction_trigger_files: 1_000_000,
                compaction_trigger_protected_snapshots: 1_000_000,
                compaction_trigger_snapshot_age_ms: 0,
                compaction_background_interval_ms: 0,
                write_concurrency: Some(1),
                ..vortex_config()
            },
        })
        .await
        .expect("create the table"),
    );
    let data_prefix = crate::common::data_prefix_in("s3://bucket", &table);
    ctx.register_table("logs", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");

    let mut random = 0x9E37_79B9_7F4A_7C15_u64;
    let mut body = || {
        let mut text = String::with_capacity(BODY_BYTES);
        while text.len() < BODY_BYTES {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            text.push(char::from(
                b' ' + u8::try_from(random % 95).expect("below 95"),
            ));
        }
        text
    };
    let bound = if edge {
        1_000_000 + NEW_ROWS - 1
    } else {
        i64::MAX
    };
    let edge_filter = if edge {
        format!(" AND id < {bound}")
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT count(*), coalesce(sum(id), 0) FROM logs WHERE body LIKE '%a7%'{edge_filter}"
    );
    let mut expected = (0, 0);
    let mut write = async |ids: Range<i64>| {
        // A row past the filter's bound matches its text, so only the bound keeps it out.
        let bodies: Vec<String> = ids
            .clone()
            .map(|id| if id < bound { body() } else { "a7".to_string() })
            .collect();
        for (id, body) in ids.clone().zip(&bodies) {
            if body.contains("a7") && id < bound {
                expected = (expected.0 + 1, expected.1 + id);
            }
        }
        let rows = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(ids)),
                Arc::new(StringArray::from(bodies)),
            ],
        )
        .expect("rows");
        crate::common::insert_batch(table.as_ref(), rows)
            .await
            .expect("insert a file");
        expected
    };

    let mut answer = (0, 0);
    for file in 0..CACHED_FILES {
        answer = write(file * 100..(file + 1) * 100).await;
    }
    // The second run of a shape keeps its files' states whatever their size.
    for _ in 0..2 {
        assert_eq!(count_and_sum_of(&ctx, &sql).await, answer);
    }
    let before = objects_under(&setup, &data_prefix, ".vortex").await;
    for _ in 0..new_files {
        answer = write(1_000_000..1_000_000 + NEW_ROWS).await;
    }
    let new: Vec<String> = objects_under(&setup, &data_prefix, ".vortex")
        .await
        .into_iter()
        .filter(|key| !before.contains(key))
        .collect();
    assert_eq!(new.len() as u64, new_files, "an insert writes one file");

    setup.counting.hold(&new[0], MORE_THAN_ONE_SPLIT);
    let counters = table.file_aggregate_cache_counters();
    assert_eq!(count_and_sum_of(&ctx, &sql).await, answer);
    let after = table.file_aggregate_cache_counters();
    assert_eq!(
        (after.hits - counters.hits, after.fills - counters.fills),
        (12, if edge { 0 } else { new_files }),
        "every file but the new ones is answered from the cache"
    );
    let most = setup.counting.most_held_bytes();
    assert!(
        most >= MORE_THAN_ONE_SPLIT,
        "the new file was read one split at a time: at most {most} bytes were asked for at once"
    );
}

/// INSERTs that stay inline, UPDATEs and DELETEs of the same rows of a table
/// without a key all run at once, in a store whose head writes take a few
/// milliseconds. An acknowledged INSERT's row that no DELETE names is there
/// once, changed at most once by each UPDATE that ran beside it; every UPDATE
/// of a row that is there throughout counts; and a reopened table holds the
/// same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acknowledged_inserts_beside_updates_and_deletes_keep_their_rows() {
    const ROUNDS: i64 = 20;
    const INSERTS: i64 = 4;
    const UPDATES: i64 = 2;
    let (fixture, _) = crate::common::TestFixture::object_native_through(|store| {
        Arc::new(LatencyStore::new(
            store,
            LatencyProfile::default().with(
                Op::Cas,
                Delay::new(Duration::from_millis(5), Duration::from_millis(15)),
            ),
            1,
        )) as Arc<dyn ObjectStore>
    })
    .await
    .expect("object-native fixture");
    let name = "ledger";
    // As the runtime inserts rows it holds in full: one write per statement.
    let ctx = SessionContext::new_with_config(
        datafusion::prelude::SessionConfig::new()
            .with_extension(Arc::new(datafusion_dml::InsertAsOneWrite)),
    );
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>,
            ctx.runtime_env(),
            fixture
                .data_store
                .config
                .clone()
                .expect("an object-native data store"),
        )
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: fixture.data_store.base_path(name),
            partition_column: None,
            vortex_config: VortexConfig {
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the keyless table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    run(&ctx, "INSERT INTO ledger VALUES (0, 0)").await;
    let catalog = Arc::clone(&fixture.catalog) as Arc<dyn MetadataCatalog>;
    assert_eq!(
        inline_row_count(&catalog, table.table_id()).await,
        1,
        "premise: a single-row INSERT stays inline"
    );

    for round in 0..ROUNDS {
        let first = 1 + round * INSERTS;
        let mut statements = vec![format!("DELETE FROM ledger WHERE id = {first}")];
        for id in first..first + INSERTS {
            statements.push(format!("INSERT INTO ledger VALUES ({id}, {})", id * 10));
        }
        for _ in 0..UPDATES {
            statements.push(format!("UPDATE ledger SET v = v + 1 WHERE id >= {first}"));
            statements.push("UPDATE ledger SET v = v + 1 WHERE id = 0".to_string());
        }
        // Each kind of statement starts at another moment of the others' commits
        // from round to round.
        let mut after = round * 3;
        let mut running = tokio::task::JoinSet::new();
        for sql in statements {
            after = (after + 7) % 20;
            let delay = Duration::from_millis(after.unsigned_abs());
            let ctx = ctx.clone();
            running.spawn(async move {
                tokio::time::sleep(delay).await;
                run(&ctx, &sql).await;
            });
        }
        tokio::time::timeout(Duration::from_secs(60), running.join_all())
            .await
            .expect("every statement ends");
    }

    let rows = sorted_rows(&ctx, name).await;
    let deleted = |id: i64| id > 0 && (id - 1) % INSERTS == 0;
    let kept: Vec<i64> = rows
        .iter()
        .map(|(id, _)| *id)
        .filter(|id| !deleted(*id))
        .collect();
    let expected: Vec<i64> = (0..=ROUNDS * INSERTS).filter(|id| !deleted(*id)).collect();
    assert_eq!(kept, expected, "every row no DELETE names is there, once");
    assert_eq!(rows[0], (0, ROUNDS * UPDATES), "every UPDATE counts");
    for (id, v) in &rows[1..] {
        assert!(
            (0..=UPDATES).contains(&(v - id * 10)),
            "row {id} holds {v}: changed more than once by an UPDATE"
        );
    }
    let (_reopened, reopened_ctx) = open_cold(&fixture, name).await;
    assert_eq!(sorted_rows(&reopened_ctx, name).await, rows, "reopened");
}
