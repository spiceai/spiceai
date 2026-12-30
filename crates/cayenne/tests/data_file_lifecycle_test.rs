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

//! What happens to a data file in the object-native location once a commit
//! stops using it. The commit that takes a snapshot out of the live set is its
//! retirement record; a sweep deletes the snapshot's files only after that
//! commit, in batched requests, only after retention expires and no
//! restore point is being taken, and records the deletion in one commit per
//! batch. A restart in the middle of a sweep leaves the rest to the next
//! instance, and a delete still in flight from a replaced instance removes no
//! file the new instance uses.
//!
//! The stores stack as: [`Instance`] (one per process: a kill switch, a gate
//! for deletes, a log of its requests and of the paths each delete carried) over
//! a [`FaultStore`] over a [`Probe`] (the shared storage) over an `InMemory`. The fault store sends each path of a delete on its own, so delete
//! requests are counted above it, as a process sends them.

#![expect(clippy::expect_used, reason = "test helpers")]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Display, Formatter};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use cayenne::metadata::{
    CdcDurability, CreateTableOptions, DeletionMode, ObjectStoreConfig, VortexConfig,
};
use cayenne::metastore::object_native::{
    NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use cayenne::provider::InlineDeletionVectors;
use cayenne::{CayenneContext, CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog};
use datafusion::datasource::TableProvider;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_expr::dml::InsertOp;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
};
use object_store_sim::Op;
use object_store_sim::fault::FaultStore;

use crate::common;

const CATALOG: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";

/// Upserts of the same keys: each writes a protected snapshot and a key
/// deletion vector.
const UPSERTS: usize = 8;
/// Rows per upsert, and keys of the keyed table.
const KEYS: i64 = 100;
/// No automatic compaction trigger fires, so a test runs each pass itself.
const PARKED: usize = 1_000_000;

// ---------------------------------------------------------------------------
// Stores
// ---------------------------------------------------------------------------

/// The shared storage under every instance.
#[derive(Debug)]
struct Probe {
    inner: Arc<InMemory>,
}

impl Probe {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
        }
    }

    /// Every object under `prefix`, with its size.
    async fn objects(&self, prefix: &str) -> BTreeMap<String, u64> {
        self.inner
            .list(Some(&Path::from(prefix)))
            .map_ok(|meta| (meta.location.to_string(), meta.size))
            .try_collect()
            .await
            .expect("list the bottom store")
    }
}

impl Display for Probe {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "Probe")
    }
}

#[async_trait]
impl ObjectStore for Probe {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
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

/// One process's view of storage: every request it sends goes through here.
/// Once dead (killed, or out of its request budget) it fails every request, as
/// a killed process sends none; deletes can be held at a gate.
#[derive(Debug)]
struct InstanceState {
    /// Requests left before the instance dies; negative once dead.
    budget: AtomicI64,
    dead: AtomicBool,
    /// Every request sent, as `<op> <path>`.
    steps: parking_lot::Mutex<Vec<String>>,
    gate: parking_lot::Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// Delete requests waiting at the gate.
    gated: AtomicUsize,
    timeout_next_delete: AtomicBool,
    /// Every delete request sent, as the paths it carried.
    deletes: parking_lot::Mutex<Vec<Vec<String>>>,
    /// Requests admitted and not yet finished, counted before the death check
    /// so [`Instance::kill`] sees every request that could still land.
    in_flight: AtomicUsize,
    /// Notified when [`Self::in_flight`] drops to zero.
    settled: tokio::sync::Notify,
}

/// One admitted request, from its admission until its call into the store
/// below returns.
struct InFlight(Arc<InstanceState>);

impl Drop for InFlight {
    fn drop(&mut self) {
        if self.0.in_flight.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.settled.notify_waiters();
        }
    }
}

#[derive(Debug)]
struct Instance {
    inner: Arc<dyn ObjectStore>,
    state: Arc<InstanceState>,
}

impl Instance {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            state: Arc::new(InstanceState {
                budget: AtomicI64::new(i64::MAX),
                dead: AtomicBool::new(false),
                steps: parking_lot::Mutex::new(Vec::new()),
                gate: parking_lot::Mutex::new(None),
                gated: AtomicUsize::new(0),
                timeout_next_delete: AtomicBool::new(false),
                deletes: parking_lot::Mutex::new(Vec::new()),
                in_flight: AtomicUsize::new(0),
                settled: tokio::sync::Notify::new(),
            }),
        }
    }

    /// Die after `requests` more requests.
    fn die_after(&self, requests: usize) {
        self.state
            .budget
            .store(i64::try_from(requests).expect("budget"), Ordering::SeqCst);
    }

    /// Die now, and wait until every request admitted before the death has
    /// landed: a request sent before a crash can still reach the store after
    /// it, and the next process's sweeps, run with no orphan age floor, must
    /// see what it left.
    async fn kill(&self) {
        self.state.dead.store(true, Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let settled = self.state.settled.notified();
            tokio::pin!(settled);
            settled.as_mut().enable();
            let in_flight = self.state.in_flight.load(Ordering::SeqCst);
            if in_flight == 0 {
                return;
            }
            assert!(
                tokio::time::timeout_at(deadline, settled).await.is_ok(),
                "{in_flight} requests admitted before the kill did not finish within 30s"
            );
        }
    }

    fn steps(&self) -> Vec<String> {
        self.state.steps.lock().clone()
    }

    fn clear_steps(&self) {
        self.state.steps.lock().clear();
    }

    /// Hold every delete request from now on until [`Self::open_gate`].
    fn close_gate(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *self.state.gate.lock() = Some(Arc::clone(&gate));
        gate
    }

    fn gated(&self) -> usize {
        self.state.gated.load(Ordering::SeqCst)
    }

    /// The delete requests this instance sent since the last call, each as the
    /// paths it carried.
    fn take_deletes(&self) -> Vec<Vec<String>> {
        std::mem::take(&mut *self.state.deletes.lock())
    }

    /// The delete requests since the last call that carried a deletion vector.
    fn take_deletion_vector_deletes(&self) -> Vec<Vec<String>> {
        self.take_deletes()
            .into_iter()
            .filter(|paths| paths.iter().any(|path| has_extension(path, "arrow")))
            .collect()
    }
}

impl InstanceState {
    /// Admit one request, or fail it because this instance is dead. The
    /// request is in flight until the returned guard drops.
    fn admit(self: &Arc<Self>, op: &str, path: &str) -> object_store::Result<InFlight> {
        // Counted before the death check: a kill that does not see this request
        // in flight has already made the check below fail it.
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let in_flight = InFlight(Arc::clone(self));
        if self.dead.load(Ordering::SeqCst) || self.budget.fetch_sub(1, Ordering::SeqCst) <= 0 {
            self.dead.store(true, Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "Instance",
                source: format!("the process is dead: {op} {path} was never sent").into(),
            });
        }
        self.steps.lock().push(format!("{op} {path}"));
        Ok(in_flight)
    }
}

impl Display for Instance {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "Instance")
    }
}

#[derive(Debug)]
struct InstanceUpload {
    inner: Box<dyn MultipartUpload>,
    state: Arc<InstanceState>,
    path: String,
}

#[async_trait]
impl MultipartUpload for InstanceUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let in_flight = match self.state.admit("part", &self.path) {
            Ok(in_flight) => in_flight,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let part = self.inner.put_part(data);
        Box::pin(async move {
            let _in_flight = in_flight;
            part.await
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let _in_flight = self.state.admit("complete", &self.path)?;
        self.inner.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        let _in_flight = self.state.admit("abort", &self.path)?;
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for Instance {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let _in_flight = self.state.admit("put", location.as_ref())?;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let _in_flight = self.state.admit("multipart", location.as_ref())?;
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(InstanceUpload {
            inner,
            state: Arc::clone(&self.state),
            path: location.to_string(),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.state.admit("get", location.as_ref())?;
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.state.admit("get", location.as_ref())?;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let inner = Arc::clone(&self.inner);
        let state = Arc::clone(&self.state);
        let gate = self.state.gate.lock().clone();
        stream::once(async move {
            let paths: Vec<object_store::Result<Path>> = locations.collect().await;
            let first = paths
                .iter()
                .find_map(|path| path.as_ref().ok().map(ToString::to_string))
                .unwrap_or_default();
            state.deletes.lock().push(
                paths
                    .iter()
                    .filter_map(|path| path.as_ref().ok().map(ToString::to_string))
                    .collect(),
            );
            let in_flight = match state.admit("delete", &first) {
                Ok(in_flight) => in_flight,
                Err(error) => {
                    let failed: Vec<object_store::Result<Path>> = paths
                        .into_iter()
                        .map(|_| {
                            Err(object_store::Error::Generic {
                                store: "Instance",
                                source: error.to_string().into(),
                            })
                        })
                        .collect();
                    return stream::iter(failed).boxed();
                }
            };
            if state.timeout_next_delete.swap(false, Ordering::SeqCst) {
                use object_store::client::{HttpError, HttpErrorKind};

                return stream::iter([Err(object_store::Error::Generic {
                    store: "Instance",
                    source: Box::new(HttpError::new(
                        HttpErrorKind::Timeout,
                        std::io::Error::from(std::io::ErrorKind::TimedOut),
                    )),
                })])
                .boxed();
            }
            if let Some(gate) = gate {
                state.gated.fetch_add(1, Ordering::SeqCst);
                let _permit = gate.acquire().await.expect("the gate stays open");
            }
            // In flight until every delete has reached the store.
            let deleted: Vec<object_store::Result<Path>> = inner
                .delete_stream(stream::iter(paths).boxed())
                .collect()
                .await;
            drop(in_flight);
            stream::iter(deleted).boxed()
        })
        .flatten()
        .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Err(error) = self.state.admit("list", prefix.map_or("", Path::as_ref)) {
            return stream::once(async move { Err(error) }).boxed();
        }
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Err(error) = self.state.admit("list", prefix.map_or("", Path::as_ref)) {
            return stream::once(async move { Err(error) }).boxed();
        }
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.state.admit("list", prefix.map_or("", Path::as_ref))?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let _in_flight = self.state.admit("copy", to.as_ref())?;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let _in_flight = self.state.admit("rename", to.as_ref())?;
        self.inner.rename_opts(from, to, options).await
    }
}

// ---------------------------------------------------------------------------
// Tables
// ---------------------------------------------------------------------------

/// Storage shared by every instance, and where one dataset's data lives in it.
struct Location {
    probe: Arc<Probe>,
    data_url: String,
    data_prefix: String,
    /// Whether the table's small deletion vectors are carried inline; tests of
    /// deletion-vector objects write every one as an object.
    deletion_vectors: InlineDeletionVectors,
    /// Whether the table indexes its primary key automatically, as a dataset
    /// that takes transactional writes does.
    primary_key_index: bool,
}

/// One process: its store stack, catalog, table and session.
struct Process {
    instance: Arc<Instance>,
    faults: Arc<FaultStore>,
    catalog: Arc<dyn MetadataCatalog>,
    table: Arc<CayenneTableProvider>,
    ctx: SessionContext,
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// Every write a data file, key deletes, and every automatic trigger parked.
fn parked() -> VortexConfig {
    VortexConfig {
        inline_max_rows: 0,
        inline_max_bytes: 0,
        deletion_mode: DeletionMode::Key,
        compaction_trigger_files: PARKED,
        compaction_trigger_protected_snapshots: PARKED,
        compaction_trigger_snapshot_age_ms: 0,
        compaction_background_interval_ms: 0,
        ..VortexConfig::default()
    }
}

/// [`parked`], with the merge of protected snapshots and of small files armed for
/// a pass a test runs itself.
fn armed() -> VortexConfig {
    VortexConfig {
        compaction_trigger_protected_snapshots: 2,
        // Every test write is a small file (under a quarter of the target).
        target_vortex_file_size_mb: 1,
        compaction_trigger_files: 2,
        compaction_max_levels: 3,
        compaction_max_files_per_pick: 32,
        ..parked()
    }
}

/// One file per partition, so a scan reads the files one after another.
fn session(config: SessionConfig) -> SessionContext {
    SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build(),
    )
}

/// The key a test table is created with.
#[derive(Clone, Copy, Debug)]
enum Keys {
    None,
    /// Keyed on `id`; a write of a key the table holds is refused.
    Unique,
    /// Keyed on `id`; a write of a key the table holds replaces its row.
    Upsert,
}

impl Location {
    async fn new_with_catalog_config(
        name: &str,
        config: NativeCatalogConfig,
    ) -> (Self, ObjectNativeCatalog, Arc<Instance>, Arc<FaultStore>) {
        let probe = Arc::new(Probe::new());
        let (instance, faults, store) = Self::stack(&probe);
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            store,
            Path::from(CATALOG),
            LOCATION,
            config,
        )
        .await
        .expect("create the object-native catalog");
        catalog.init().await.expect("init");
        let folder = new_dataset_folder(name);
        let data_prefix = format!("{}/{folder}/data", catalog.datasets_prefix());
        (
            Self {
                probe,
                data_url: format!("s3://bucket/{data_prefix}"),
                data_prefix,
                deletion_vectors: InlineDeletionVectors::default(),
                primary_key_index: false,
            },
            catalog,
            instance,
            faults,
        )
    }

    fn stack(probe: &Arc<Probe>) -> (Arc<Instance>, Arc<FaultStore>, Arc<dyn ObjectStore>) {
        let faults = Arc::new(FaultStore::new(Arc::clone(probe) as Arc<dyn ObjectStore>));
        let instance = Arc::new(Instance::new(Arc::clone(&faults) as Arc<dyn ObjectStore>));
        let store: Arc<dyn ObjectStore> = Arc::clone(&instance) as Arc<dyn ObjectStore>;
        (instance, faults, store)
    }

    fn builder(
        &self,
        store: Arc<dyn ObjectStore>,
        catalog: Arc<dyn MetadataCatalog>,
        ctx: &SessionContext,
        name: &str,
        config: &VortexConfig,
    ) -> CayenneTableProviderBuilder {
        let builder = crate::common::table_builder_on_store(
            catalog,
            ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&self.data_url).expect("data url"),
                store,
            },
        )
        .with_context(CayenneContext::new(config, ctx.runtime_env(), name))
        .with_inline_deletion_vectors(self.deletion_vectors);
        if self.primary_key_index {
            builder.with_automatic_primary_key_index()
        } else {
            builder
        }
    }

    /// Create `name` in a new location; `keyed` upserts on `id`.
    async fn create(name: &str, keyed: bool, config: SessionConfig) -> (Self, Process) {
        Self::create_with(name, keyed, config, &parked()).await
    }

    /// [`Self::create`] with the table's settings.
    async fn create_with(
        name: &str,
        keyed: bool,
        config: SessionConfig,
        vortex: &VortexConfig,
    ) -> (Self, Process) {
        Self::create_with_catalog_config(
            name,
            keyed,
            config,
            vortex,
            NativeCatalogConfig::default(),
        )
        .await
    }

    async fn create_with_catalog_config(
        name: &str,
        keyed: bool,
        config: SessionConfig,
        vortex: &VortexConfig,
        catalog_config: NativeCatalogConfig,
    ) -> (Self, Process) {
        let keys = if keyed { Keys::Upsert } else { Keys::None };
        Self::create_with_keys(name, keys, config, vortex, catalog_config).await
    }

    async fn create_with_keys(
        name: &str,
        keys: Keys,
        config: SessionConfig,
        vortex: &VortexConfig,
        catalog_config: NativeCatalogConfig,
    ) -> (Self, Process) {
        Self::create_with_deletion_vectors(
            name,
            keys,
            config,
            vortex,
            catalog_config,
            InlineDeletionVectors::default(),
        )
        .await
    }

    /// [`Self::create_with_keys`], with every deletion vector an object when
    /// `deletion_vectors` is [`InlineDeletionVectors::Never`], here and in every
    /// process [`Self::open`] starts.
    async fn create_with_deletion_vectors(
        name: &str,
        keys: Keys,
        config: SessionConfig,
        vortex: &VortexConfig,
        catalog_config: NativeCatalogConfig,
        deletion_vectors: InlineDeletionVectors,
    ) -> (Self, Process) {
        Self::create_indexed(
            name,
            keys,
            config,
            vortex,
            catalog_config,
            deletion_vectors,
            false,
        )
        .await
    }

    /// [`Self::create_with_deletion_vectors`], with the primary key indexed
    /// automatically when `primary_key_index`.
    async fn create_indexed(
        name: &str,
        keys: Keys,
        config: SessionConfig,
        vortex: &VortexConfig,
        catalog_config: NativeCatalogConfig,
        deletion_vectors: InlineDeletionVectors,
        primary_key_index: bool,
    ) -> (Self, Process) {
        let (mut location, catalog, instance, faults) =
            Self::new_with_catalog_config(name, catalog_config).await;
        location.deletion_vectors = deletion_vectors;
        location.primary_key_index = primary_key_index;
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
        let ctx = session(config);
        let table = Arc::new(
            location
                .builder(
                    Arc::clone(&instance) as Arc<dyn ObjectStore>,
                    Arc::clone(&catalog),
                    &ctx,
                    name,
                    vortex,
                )
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    primary_key: if matches!(keys, Keys::None) {
                        vec![]
                    } else {
                        vec!["id".to_string()]
                    },
                    on_conflict: matches!(keys, Keys::Upsert)
                        .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
                    base_path: location.data_url.clone(),
                    partition_column: None,
                    vortex_config: vortex.clone(),
                })
                .await
                .expect("create the table"),
        );
        location.data_url = table.table_path_str().to_string();
        location.data_prefix = crate::common::data_prefix_in("s3://bucket", &table);
        // As the runtime does: a cached scan view pins the snapshots it read
        // until a later scan replaces it or it goes idle.
        table.init_scan_view_cache();
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        (
            location,
            Process {
                instance,
                faults,
                catalog,
                table,
                ctx,
            },
        )
    }

    /// A new process over this location: a catalog that takes every log over,
    /// and `name` opened with `config`.
    async fn open(
        &self,
        name: &str,
        config: &VortexConfig,
        session_config: SessionConfig,
    ) -> Process {
        let (instance, faults, store) = Self::stack(&self.probe);
        let catalog = ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&store),
            Path::from(CATALOG),
            LOCATION,
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init");
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
        let ctx = session(session_config);
        let table = Arc::new(
            self.builder(store, Arc::clone(&catalog), &ctx, name, config)
                .open(name)
                .await
                .expect("open the table"),
        );
        // The orphan sweep an open runs lists the dataset; wait for it, so a
        // test counts only the requests of what it does next.
        table.wait_for_orphan_sweep().await;
        // As the runtime does: a cached scan view pins the snapshots it read
        // until a later scan replaces it or it goes idle.
        table.init_scan_view_cache();
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        Process {
            instance,
            faults,
            catalog,
            table,
            ctx,
        }
    }

    /// Every data file under the dataset, with its size.
    async fn data_files(&self) -> BTreeMap<String, u64> {
        self.probe
            .objects(&self.data_prefix)
            .await
            .into_iter()
            .filter(|(key, _)| has_extension(key, "vortex"))
            .collect()
    }

    /// Every deletion vector stored under the dataset, by object key.
    async fn arrow_objects(&self) -> BTreeSet<String> {
        self.probe
            .objects(&self.data_prefix)
            .await
            .into_keys()
            .filter(|key| has_extension(key, "arrow"))
            .collect()
    }

    /// The stored data files of table `table_id` that `keys` (paths relative to
    /// the table) name, by object key.
    async fn files_of(&self, table_id: &str, keys: &[String]) -> BTreeSet<String> {
        let wanted: BTreeSet<String> = keys
            .iter()
            .map(|key| format!("{}/{table_id}/{key}", self.data_prefix))
            .collect();
        self.data_files()
            .await
            .into_keys()
            .filter(|key| wanted.contains(key))
            .collect()
    }
}

impl Process {
    /// Every file this process's committed state names that a scan reads: the
    /// data files not retired, and every deletion vector.
    async fn named_files(&self, location: &Location) -> BTreeSet<String> {
        let table_id = self.table.table_id().to_string();
        let retired: BTreeSet<String> = self
            .catalog
            .retired_files(&table_id)
            .await
            .expect("read the retired files")
            .unwrap_or_default()
            .into_iter()
            .collect();
        let mut named: BTreeSet<String> = self
            .catalog
            .get_all_snapshot_files(&table_id)
            .await
            .expect("read the manifest")
            .into_iter()
            // A placed table is flat: a data file's key is its path.
            .filter(|file| !retired.contains(&file.file_path))
            .map(|file| format!("{}/{table_id}/{}", location.data_prefix, file.file_path))
            .collect();
        named.extend(self.deletion_vector_keys().await);
        named
    }

    /// The deletion vectors the committed state names, by object key. A vector
    /// carried inline in the record names no object, so it has none.
    async fn deletion_vector_keys(&self) -> BTreeSet<String> {
        self.catalog
            .get_table_delete_files(self.table.table_id())
            .await
            .expect("read the deletion vectors")
            .into_iter()
            .filter(|dv| dv.inline.is_none())
            .map(|dv| dv.path.trim_start_matches("s3://bucket/").to_string())
            .collect()
    }

    /// The manifest rows of snapshots the table does not serve, as
    /// `<snapshot>/<file>`: rows of neither the current snapshot nor a
    /// protected one. A sweep reclaims the files of a snapshot only once a
    /// commit takes it out of the live set, so a snapshot no commit made live
    /// keeps its files for as long as its rows are named.
    async fn rows_outside_live_snapshots(&self) -> Vec<String> {
        let table_id = self.table.table_id().to_string();
        let mut live: BTreeSet<String> = self
            .catalog
            .get_all_snapshot_sequences(&table_id)
            .await
            .expect("read the protected snapshots")
            .into_keys()
            .collect();
        live.insert(self.table.current_snapshot_id());
        self.catalog
            .get_all_snapshot_files(&table_id)
            .await
            .expect("read the manifest")
            .into_iter()
            .filter(|file| !live.contains(&file.snapshot_id))
            .map(|file| format!("{}/{}", file.snapshot_id, file.file_path))
            .collect()
    }

    /// Every file the committed state names is stored.
    async fn assert_named_files_stored(&self, location: &Location, when: &str) {
        let stored = location.probe.objects(&location.data_prefix).await;
        let missing: Vec<String> = self
            .named_files(location)
            .await
            .into_iter()
            .filter(|key| !stored.contains_key(key))
            .collect();
        assert!(
            missing.is_empty(),
            "{when}: files the committed state names were deleted: {missing:?}"
        );
    }

    /// The keys of the retired data files (deletion vectors aside), sorted.
    async fn retired(&self) -> Option<Vec<String>> {
        self.catalog
            .retired_files(self.table.table_id())
            .await
            .expect("read the retired files")
            .map(|keys| {
                keys.iter()
                    .filter(|key| !key.contains("deletions/"))
                    .cloned()
                    .collect::<BTreeSet<String>>()
                    .into_iter()
                    .collect()
            })
    }

    /// The retired deletion vectors, by object key.
    async fn retired_deletion_vectors(&self, location: &Location) -> BTreeSet<String> {
        self.catalog
            .retired_files(self.table.table_id())
            .await
            .expect("read the retired files")
            .expect("the retired files are settled")
            .into_iter()
            // A retired key is `<snapshot>/deletions/<file>`, under the data prefix.
            .filter(|key| key.contains("deletions/"))
            .map(|key| format!("{}/{key}", location.data_prefix))
            .collect()
    }

    async fn rows(&self, name: &str) -> Vec<(i64, i64)> {
        collect_rows(
            self.ctx
                .sql(&format!("SELECT id, v FROM {name} ORDER BY id"))
                .await
                .expect("plan")
                .collect()
                .await
                .expect("scan"),
        )
    }
}

/// Whether the object `key` has the file extension `extension`.
fn has_extension(key: &str, extension: &str) -> bool {
    std::path::Path::new(key)
        .extension()
        .is_some_and(|found| found == extension)
}

fn collect_rows(batches: Vec<RecordBatch>) -> Vec<(i64, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("v is Int64");
        rows.extend((0..batch.num_rows()).map(|i| (ids.value(i), values.value(i))));
    }
    rows
}

fn batch(ids: Range<i64>, value: impl Fn(i64) -> i64) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone().collect::<Vec<_>>())),
            Arc::new(Int64Array::from(ids.map(value).collect::<Vec<_>>())),
        ],
    )
    .expect("batch")
}

/// The keyed table after `upserts` upserts of every key: key `id` holds
/// `id * 1000 + upserts - 1`.
fn upserted(upserts: usize) -> Vec<(i64, i64)> {
    upserted_keys(upserts, KEYS)
}

fn upserted_keys(upserts: usize, keys: i64) -> Vec<(i64, i64)> {
    let last = i64::try_from(upserts).expect("upserts") - 1;
    (0..keys).map(|id| (id, id * 1000 + last)).collect()
}

/// A keyed table holding `upserts` protected snapshots, reopened with its merge
/// armed: a new process over the same location takes no write at open.
async fn keyed_with_protected_snapshots(name: &str, upserts: usize) -> (Location, Process) {
    keyed_table(name, upserts, KEYS, SessionConfig::new()).await
}

/// [`keyed_with_protected_snapshots`] over `keys` keys, scanned with `session`.
async fn keyed_table(
    name: &str,
    upserts: usize,
    keys: i64,
    session: SessionConfig,
) -> (Location, Process) {
    keyed_table_reopened_with(name, upserts, keys, session, &armed()).await
}

/// [`keyed_table`], reopened with `config`.
async fn keyed_table_reopened_with(
    name: &str,
    upserts: usize,
    keys: i64,
    session: SessionConfig,
    config: &VortexConfig,
) -> (Location, Process) {
    keyed_table_with_deletion_vectors(
        name,
        upserts,
        keys,
        session,
        config,
        InlineDeletionVectors::default(),
    )
    .await
}

/// [`keyed_with_protected_snapshots`] whose deletion vectors are all objects:
/// for the tests of what happens to a deletion-vector object.
async fn keyed_with_deletion_vector_objects(name: &str, upserts: usize) -> (Location, Process) {
    keyed_table_with_deletion_vectors(
        name,
        upserts,
        KEYS,
        SessionConfig::new(),
        &armed(),
        InlineDeletionVectors::Never,
    )
    .await
}

/// [`keyed_table_reopened_with`], with the table's deletion vectors as
/// `deletion_vectors` says.
async fn keyed_table_with_deletion_vectors(
    name: &str,
    upserts: usize,
    keys: i64,
    session: SessionConfig,
    config: &VortexConfig,
    deletion_vectors: InlineDeletionVectors,
) -> (Location, Process) {
    let (location, process) = Location::create_with_deletion_vectors(
        name,
        Keys::Upsert,
        session.clone(),
        &parked(),
        NativeCatalogConfig::default(),
        deletion_vectors,
    )
    .await;
    for round in 0..upserts {
        let round = i64::try_from(round).expect("round");
        common::insert_batch(&process.table, batch(0..keys, |id| id * 1000 + round))
            .await
            .expect("upsert");
    }
    process
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    process.table.quiesce().await;
    drop(process);
    let process = location.open(name, config, session).await;
    process
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    assert_eq!(process.rows(name).await, upserted_keys(upserts, keys));
    (location, process)
}

/// Wait until `done` holds, or fail with what it last saw.
async fn eventually<T: fmt::Debug>(
    within: Duration,
    what: &str,
    mut check: impl AsyncFnMut() -> (bool, T),
) {
    let deadline = Instant::now() + within;
    loop {
        let (done, seen) = check().await;
        if done {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what} within {within:?}; last saw {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

// ---------------------------------------------------------------------------
// Retirement, batching, retention
// ---------------------------------------------------------------------------

/// A merge retires its input snapshots in its own commit. Their files are kept
/// while a restore point is being taken, then deleted in one batched request
/// once it is done, and the deletion is recorded: the retired set is empty and
/// the rows are unchanged. The merge's orphaned deletion vectors are retired by
/// their reclaim, kept for the retention, then go out in one batched request
/// too.
#[tokio::test(flavor = "multi_thread")]
async fn retired_files_are_deleted_in_batched_requests_after_the_retiring_commit() {
    let (location, process) = keyed_with_deletion_vector_objects("orders", UPSERTS).await;
    let table_id = process.table.table_id().to_string();
    assert_eq!(process.retired().await, Some(vec![]));

    let hold = process.table.hold_file_deletions().await;
    assert!(
        process
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge"),
        "the merge commits"
    );
    let retired = process.retired().await.expect("the merge committed");
    assert!(
        retired.len() >= 2,
        "the merge retires its inputs: {retired:?}"
    );
    // A scan after the merge replaces the cached view of the merged inputs.
    assert_eq!(process.rows("orders").await, upserted(UPSERTS));
    let retired_files = location.files_of(&table_id, &retired).await;
    assert!(
        retired_files.len() >= 2,
        "the retired snapshots hold data files: {retired_files:?}"
    );

    // A restore point is being taken: nothing is deleted.
    process.instance.take_deletes();
    process.table.reclaim_retired_snapshots_now().await;
    assert_eq!(location.files_of(&table_id, &retired).await, retired_files);
    assert_eq!(process.retired().await, Some(retired.clone()));

    drop(hold);
    process.table.reclaim_retired_snapshots_now().await;
    assert_eq!(
        location.files_of(&table_id, &retired).await,
        BTreeSet::new(),
        "the retired snapshots' files are deleted once the restore point is done"
    );
    assert_eq!(
        process.retired().await,
        Some(vec![]),
        "the deletion is recorded"
    );
    let data_requests: Vec<Vec<String>> = process
        .instance
        .take_deletes()
        .into_iter()
        .filter(|paths| paths.iter().any(|path| retired_files.contains(path)))
        .collect();
    assert_eq!(
        data_requests.len(),
        1,
        "{} retired data files go out in one delete request: {data_requests:?}",
        retired_files.len()
    );
    assert!(
        retired_files
            .iter()
            .all(|file| data_requests[0].contains(file))
    );

    // The merge orphaned one key deletion vector per merged upsert. Their
    // reclaim only commits their removal, which retires them: each stays
    // stored for the retention, like a data file, so a query that loaded them
    // before still finds them.
    let dvs_before = location.arrow_objects().await;
    process.table.drain_orphan_dv_sweep(1).await;
    let removed_dvs = process.retired_deletion_vectors(&location).await;
    assert!(
        removed_dvs.len() >= 2,
        "the orphaned deletion vectors are removed and retired: {removed_dvs:?}"
    );
    assert!(
        removed_dvs.is_subset(&dvs_before),
        "each retired deletion vector is a stored object: {removed_dvs:?} in {dvs_before:?}"
    );
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.arrow_objects().await,
        dvs_before,
        "a removed deletion vector is kept until the retention has passed"
    );
    assert_eq!(
        process.instance.take_deletion_vector_deletes(),
        Vec::<Vec<String>>::new(),
        "nothing deletes a deletion vector inside the retention"
    );

    process.table.elapse_data_file_retention();
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.arrow_objects().await,
        dvs_before
            .difference(&removed_dvs)
            .cloned()
            .collect::<BTreeSet<String>>(),
        "the retired deletion vectors, and only they, are deleted once the retention has passed"
    );
    assert_eq!(
        process.retired_deletion_vectors(&location).await,
        BTreeSet::new(),
        "and forgotten"
    );
    let dv_requests = process.instance.take_deletion_vector_deletes();
    assert_eq!(
        dv_requests.len(),
        1,
        "{} retired deletion vectors go out in one delete request: {dv_requests:?}",
        removed_dvs.len()
    );

    assert_eq!(process.rows("orders").await, upserted(UPSERTS));
    process
        .assert_named_files_stored(&location, "after the sweeps")
        .await;
}

/// A scan polled after a sweep within T still returns every row. Once T has
/// passed, the sweep deletes the retired files.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_that_opened_before_a_sweep_finishes_with_its_rows() {
    const READER_KEYS: i64 = 3_000;
    // One partition, small batches: the scan reads the files one after another.
    let reader_config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(256);
    let (location, process) = keyed_table("events", UPSERTS, READER_KEYS, reader_config).await;
    let table_id = process.table.table_id().to_string();
    let expected = upserted_keys(UPSERTS, READER_KEYS);
    let old_files: BTreeSet<String> = location.data_files().await.into_keys().collect();
    assert!(
        old_files.len() >= 2,
        "the upserts wrote several files: {old_files:?}"
    );

    let mut reader = process
        .ctx
        .sql("SELECT id, v FROM events")
        .await
        .expect("plan")
        .execute_stream()
        .await
        .expect("start the scan");

    // The scan is planned and started; it reads its files as it is polled.
    assert!(
        process
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge"),
        "the merge commits"
    );
    let retired = process.retired().await.expect("the merge committed");
    let retired_files = location.files_of(&table_id, &retired).await;
    assert!(
        retired_files.len() >= 2 && retired_files.is_subset(&old_files),
        "the merge retires files the scan reads: {retired_files:?}"
    );
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.files_of(&table_id, &retired).await,
        retired_files,
        "the sweep keeps the files within T"
    );
    assert_eq!(process.retired().await, Some(retired.clone()));

    let mut read = Vec::new();
    while let Some(next) = reader.next().await {
        read.extend(collect_rows(vec![
            next.expect("the scan reads on after the sweep"),
        ]));
    }
    read.sort_unstable();
    assert_eq!(read, expected, "the scan returns every row");
    drop(reader);

    process.table.elapse_data_file_retention();
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.files_of(&table_id, &retired).await,
        BTreeSet::new(),
        "the files are deleted once T has passed"
    );
    assert_eq!(process.retired().await, Some(vec![]));
    assert_eq!(process.rows("events").await, expected);
    process
        .assert_named_files_stored(&location, "after the sweep")
        .await;
}

async fn thousand_retired_files() -> (Location, Process) {
    let (location, process) = Location::create("events", false, SessionConfig::new()).await;
    let keys: Vec<_> = (0..1_000).map(|i| format!("dead_{i:04}.vortex")).collect();
    for key in &keys {
        let path = Path::from(format!(
            "{}/{}/{key}",
            location.data_prefix,
            process.table.table_id()
        ));
        location
            .probe
            .inner
            .put_opts(
                &path,
                Bytes::from_static(b"retired").into(),
                PutOptions::default(),
            )
            .await
            .expect("store the orphan");
    }
    let catalog = process
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("object-native catalog");
    // Each object holds the seven bytes `b"retired"`.
    let objects: Vec<(String, u64)> = keys.iter().map(|key| (key.clone(), 7)).collect();
    let retired = catalog
        .retire_orphans(process.table.table_id(), &objects)
        .await
        .expect("retire the files");
    assert_eq!(retired.as_ref(), Some(&keys));
    assert_eq!(location.data_files().await.len(), keys.len());
    process.instance.take_deletes();
    (location, process)
}

fn data_deletes(process: &Process) -> Vec<Vec<String>> {
    process
        .instance
        .take_deletes()
        .into_iter()
        .filter(|paths| paths.iter().any(|path| has_extension(path, "vortex")))
        .collect()
}

#[tokio::test]
async fn retired_delete_batches_finish_in_one_pass() {
    let (location, process) = thousand_retired_files().await;
    process.table.reclaim_retired_snapshots_now().await;

    let batches = data_deletes(&process);
    assert_eq!(batches.iter().map(Vec::len).collect::<Vec<_>>(), [250; 4]);
    assert!(location.data_files().await.is_empty());
    assert_eq!(process.retired().await, Some(vec![]));
}

#[tokio::test]
async fn retired_delete_batches_retry_only_the_failed_batch_next_pass() {
    let (location, process) = thousand_retired_files().await;
    process
        .instance
        .state
        .timeout_next_delete
        .store(true, Ordering::SeqCst);
    process.table.reclaim_retired_snapshots_now().await;

    let batches = data_deletes(&process);
    assert_eq!(batches.iter().map(Vec::len).collect::<Vec<_>>(), [250; 4]);
    let failed: BTreeSet<_> = batches[0].iter().cloned().collect();
    assert_eq!(failed.len(), 250);
    let remaining: BTreeSet<_> = location.data_files().await.into_keys().collect();
    assert_eq!(remaining, failed);
    let retired = process.retired().await.expect("read the retirement record");
    assert_eq!(retired.len(), 250);
    assert_eq!(
        location.files_of(process.table.table_id(), &retired).await,
        failed
    );

    process.table.sweep_retired_files_now().await;
    let retry = data_deletes(&process);
    assert_eq!(retry.iter().map(Vec::len).collect::<Vec<_>>(), [250]);
    assert_eq!(retry.into_iter().flatten().collect::<BTreeSet<_>>(), failed);
    assert!(location.data_files().await.is_empty());
    assert_eq!(process.retired().await, Some(vec![]));
}

/// A process stops in the middle of a sweep: some retired files are deleted,
/// the rest are not, and the deletion is never recorded. The next process
/// finishes the sweep on its own, from the committed retirement record, and the
/// rows are unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_in_the_middle_of_a_sweep_finishes_it_from_the_retirement_record() {
    let (location, first) = keyed_with_protected_snapshots("orders", UPSERTS).await;
    let table_id = first.table.table_id().to_string();
    assert!(
        first
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge")
    );
    let retired = first.retired().await.expect("the merge committed");
    // A scan after the merge replaces the cached view of the merged inputs.
    assert_eq!(first.rows("orders").await, upserted(UPSERTS));
    let retired_files: Vec<String> = location
        .files_of(&table_id, &retired)
        .await
        .into_iter()
        .collect();
    assert!(retired_files.len() >= 2, "{retired_files:?}");
    let failing: BTreeSet<String> = retired_files.iter().skip(1).step_by(2).cloned().collect();
    first.faults.fail_while(Op::Delete, {
        let failing = failing.clone();
        move |path: &Path| failing.contains(path.as_ref())
    });
    first.table.reclaim_retired_snapshots_now().await;
    let left = location.files_of(&table_id, &retired).await;
    assert_eq!(
        left, failing,
        "the sweep deleted only what the store let it"
    );
    assert_eq!(
        first.retired().await,
        Some(retired.clone()),
        "a sweep that left files behind records nothing"
    );

    // The process stops.
    first.instance.kill().await;
    drop(first);

    let second = location
        .open("orders", &armed(), SessionConfig::new())
        .await;
    // The next process knows the retired files only from the committed
    // record, and their retention starts again when it first reads it: a pass
    // before the retention has passed deletes nothing.
    second.table.sweep_retired_files_now().await;
    assert_eq!(
        location.files_of(&table_id, &retired).await,
        failing,
        "the reopened process keeps the retired files for the retention"
    );
    assert_eq!(second.retired().await, Some(retired.clone()));
    second.table.elapse_data_file_retention();
    eventually(
        Duration::from_secs(30),
        "the next process finishes the sweep",
        async || {
            second.table.sweep_retired_files_now().await;
            let left = location.files_of(&table_id, &retired).await;
            let recorded = second.retired().await;
            (
                left.is_empty() && recorded == Some(vec![]),
                (left, recorded),
            )
        },
    )
    .await;
    assert_eq!(second.rows("orders").await, upserted(UPSERTS));
    second
        .assert_named_files_stored(&location, "after the next process's sweep")
        .await;
}

/// A replaced process's delete is still in flight when the next process takes
/// the location over and writes on. When it lands, it removes only the retired
/// files it was sent for: every file the new process uses is stored and its
/// rows are whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_that_lands_after_a_takeover_removes_no_live_file() {
    let (location, first) = keyed_with_protected_snapshots("orders", UPSERTS).await;
    let table_id = first.table.table_id().to_string();
    assert!(
        first
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge")
    );
    let retired = first.retired().await.expect("the merge committed");
    // A scan after the merge replaces the cached view of the merged inputs.
    assert_eq!(first.rows("orders").await, upserted(UPSERTS));
    let retired_files = location.files_of(&table_id, &retired).await;
    assert!(!retired_files.is_empty());

    let gate = first.instance.close_gate();
    let sweep = tokio::spawn({
        let table = Arc::clone(&first.table);
        async move { table.reclaim_retired_snapshots_now().await }
    });
    eventually(
        Duration::from_secs(10),
        "the sweep's delete is held",
        async || (first.instance.gated() > 0, first.instance.gated()),
    )
    .await;

    // The next process takes over and writes on while the delete is held.
    let second = location
        .open("orders", &armed(), SessionConfig::new())
        .await;
    for round in 0..3 {
        common::insert_batch(&second.table, batch(0..KEYS, |id| id * 1000 + 100 + round))
            .await
            .expect("upsert after the takeover");
    }
    assert!(
        second
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge after the takeover")
    );
    let expected: Vec<(i64, i64)> = (0..KEYS).map(|id| (id, id * 1000 + 102)).collect();
    assert_eq!(second.rows("orders").await, expected);

    // The held delete lands.
    gate.add_permits(usize::MAX >> 4);
    sweep.await.expect("the replaced process's sweep ends");
    assert_eq!(
        location.files_of(&table_id, &retired).await,
        BTreeSet::new(),
        "the held delete landed"
    );
    second
        .assert_named_files_stored(&location, "after the held delete landed")
        .await;
    assert_eq!(second.rows("orders").await, expected);
    second.table.reclaim_retired_snapshots_now().await;
    assert_eq!(second.rows("orders").await, expected);
    second
        .assert_named_files_stored(&location, "after the new process's sweep")
        .await;
    assert_eq!(second.retired().await, Some(vec![]));
}

/// A file a merge retires stays in storage for the retention, counted from the
/// sweep's first observation of the removal, even with no scan holding it; once
/// the retention has passed, the sweep deletes it and forgets it.
#[tokio::test(flavor = "multi_thread")]
async fn a_retired_file_is_kept_until_the_retention_elapses() {
    let (location, process) = keyed_with_protected_snapshots("orders", UPSERTS).await;
    let table_id = process.table.table_id().to_string();
    assert!(
        process
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge"),
        "the merge commits"
    );
    let retired = process.retired().await.expect("the merge committed");
    assert_eq!(process.rows("orders").await, upserted(UPSERTS));
    let retired_files = location.files_of(&table_id, &retired).await;
    assert!(retired_files.len() >= 2, "{retired_files:?}");

    // No scan holds them, and the sweep keeps them: the retention has not passed.
    process.table.sweep_retired_files_now().await;
    assert_eq!(location.files_of(&table_id, &retired).await, retired_files);
    assert_eq!(process.retired().await, Some(retired.clone()));

    process.table.elapse_data_file_retention();
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.files_of(&table_id, &retired).await,
        BTreeSet::new(),
        "the retired files are deleted once the retention has passed"
    );
    assert_eq!(process.retired().await, Some(vec![]));
    assert_eq!(process.rows("orders").await, upserted(UPSERTS));
    process
        .assert_named_files_stored(&location, "after the sweep")
        .await;
}

/// A full rewrite folds the key deletion vectors into its output and clears
/// their rows in its commit, which retires them. Each stays stored for the
/// retention, like a retired data file, so a query that loaded the head before
/// the rewrite still finds it; once the retention has passed, the sweep deletes
/// them in one batched request and forgets them.
#[tokio::test(flavor = "multi_thread")]
async fn a_cleared_deletion_vector_is_kept_until_the_retention_elapses() {
    let (location, process) = keyed_with_deletion_vector_objects("orders", UPSERTS).await;
    let named_dvs = process.deletion_vector_keys().await;
    let dvs_before = location.arrow_objects().await;
    assert!(
        named_dvs.len() >= 2 && named_dvs == dvs_before,
        "the upserts wrote key deletion vectors, each a stored object: {named_dvs:?} in {dvs_before:?}"
    );

    process.instance.take_deletes();
    assert!(
        process
            .table
            .force_full_compaction()
            .await
            .expect("full rewrite"),
        "the full rewrite commits"
    );
    assert_eq!(process.rows("orders").await, upserted(UPSERTS));
    assert_eq!(
        process.deletion_vector_keys().await,
        BTreeSet::new(),
        "the rewrite cleared every deletion vector row"
    );
    assert_eq!(
        process.retired_deletion_vectors(&location).await,
        named_dvs,
        "the commit that cleared the deletion vectors retired them"
    );

    // Any delete of a cleared vector is fenced like the sweep's: once a hold
    // is granted, no such delete is still running.
    drop(process.table.hold_file_deletions().await);
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.arrow_objects().await,
        dvs_before,
        "a cleared deletion vector is kept until the retention has passed"
    );
    assert_eq!(
        process.instance.take_deletion_vector_deletes(),
        Vec::<Vec<String>>::new(),
        "nothing deletes a deletion vector inside the retention"
    );

    process.table.elapse_data_file_retention();
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.arrow_objects().await,
        BTreeSet::new(),
        "the cleared deletion vectors are deleted once the retention has passed"
    );
    assert_eq!(
        process.retired_deletion_vectors(&location).await,
        BTreeSet::new(),
        "and forgotten"
    );
    let dv_requests = process.instance.take_deletion_vector_deletes();
    assert_eq!(
        dv_requests.len(),
        1,
        "{} cleared deletion vectors go out in one delete request: {dv_requests:?}",
        named_dvs.len()
    );
    assert_eq!(process.rows("orders").await, upserted(UPSERTS));
    process
        .assert_named_files_stored(&location, "after the sweep")
        .await;
}

/// A second position delete in a data file writes one vector holding every
/// deleted position of the file, and its commit drops the earlier vector's row,
/// which retires it. The earlier vector stays stored for the retention, so a
/// query planned before the second delete still reads it, and the sweep deletes
/// it once the retention has passed; the newer vector is live and kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_superseded_deletion_vector_is_kept_until_the_retention_elapses() {
    let position = VortexConfig {
        deletion_mode: DeletionMode::Position,
        ..parked()
    };
    let (location, process) = Location::create_with_deletion_vectors(
        "events",
        Keys::None,
        SessionConfig::new(),
        &position,
        NativeCatalogConfig::default(),
        InlineDeletionVectors::Never,
    )
    .await;
    common::insert_batch(&process.table, batch(0..KEYS, |id| id))
        .await
        .expect("load");
    let delete = async |sql: &str| {
        process
            .ctx
            .sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("delete");
    };

    delete("DELETE FROM events WHERE id < 10").await;
    let first = process.deletion_vector_keys().await;
    assert_eq!(first.len(), 1, "one position vector: {first:?}");
    delete("DELETE FROM events WHERE id < 20").await;
    let second = process.deletion_vector_keys().await;
    assert_eq!(second.len(), 1, "one position vector: {second:?}");
    assert!(
        first.is_disjoint(&second),
        "the second delete replaced the vector"
    );
    assert_eq!(
        process.retired_deletion_vectors(&location).await,
        first,
        "the commit that dropped the earlier vector retired it"
    );
    let expected: Vec<(i64, i64)> = (20..KEYS).map(|id| (id, id)).collect();
    assert_eq!(process.rows("events").await, expected);

    process.instance.take_deletes();
    // Any delete of a dropped vector is fenced like the sweep's: once a hold
    // is granted, no such delete is still running.
    drop(process.table.hold_file_deletions().await);
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.arrow_objects().await,
        first.union(&second).cloned().collect(),
        "a superseded deletion vector is kept until the retention has passed"
    );
    assert_eq!(
        process.instance.take_deletion_vector_deletes(),
        Vec::<Vec<String>>::new(),
        "nothing deletes a deletion vector inside the retention"
    );

    process.table.elapse_data_file_retention();
    process.table.sweep_retired_files_now().await;
    assert_eq!(
        location.arrow_objects().await,
        second,
        "the superseded vector is deleted once the retention has passed, and the live one kept"
    );
    assert_eq!(
        process.retired_deletion_vectors(&location).await,
        BTreeSet::new(),
        "and forgotten"
    );
    assert_eq!(process.rows("events").await, expected);
    process
        .assert_named_files_stored(&location, "after the sweep")
        .await;
}

/// The vector a position delete supersedes is deleted once the retention has
/// passed even when the table takes no further write and no sweep was pending:
/// the delete's own commit starts the retention. The table is reopened before
/// the deletes so no earlier write's sweep is waiting, and nothing runs a sweep
/// by hand; only the retention clock is moved.
#[tokio::test(flavor = "multi_thread")]
async fn a_superseded_deletion_vector_of_an_idle_table_is_deleted_after_the_retention() {
    let position = VortexConfig {
        deletion_mode: DeletionMode::Position,
        // The background maintenance tick runs, as it does in the runtime.
        compaction_background_interval_ms: 100,
        ..parked()
    };
    let (location, process) = Location::create_with_deletion_vectors(
        "events",
        Keys::None,
        SessionConfig::new(),
        &position,
        NativeCatalogConfig::default(),
        InlineDeletionVectors::Never,
    )
    .await;
    common::insert_batch(&process.table, batch(0..KEYS, |id| id))
        .await
        .expect("load");
    process
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    process.table.quiesce().await;
    drop(process);
    let process = location
        .open("events", &position, SessionConfig::new())
        .await;
    // Background maintenance, as the accelerator starts it for every table.
    assert!(
        process
            .table
            .spawn_background_compaction(Arc::new(tokio::sync::Semaphore::new(1))),
        "background compaction"
    );
    let delete = async |sql: &str| {
        process
            .ctx
            .sql(sql)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("delete");
    };

    delete("DELETE FROM events WHERE id < 10").await;
    let first = process.deletion_vector_keys().await;
    assert_eq!(first.len(), 1, "one position vector: {first:?}");
    delete("DELETE FROM events WHERE id < 20").await;
    let second = process.deletion_vector_keys().await;
    assert_eq!(second.len(), 1, "one position vector: {second:?}");
    assert!(
        first.is_disjoint(&second),
        "the second delete replaced the vector"
    );
    assert_eq!(
        process.retired_deletion_vectors(&location).await,
        first,
        "the commit that dropped the earlier vector retired it"
    );

    eventually(
        Duration::from_secs(30),
        "the idle table deletes the superseded vector once the retention has passed",
        async || {
            process.table.elapse_data_file_retention();
            let stored = location.arrow_objects().await;
            (stored == second, stored)
        },
    )
    .await;
    eventually(
        Duration::from_secs(10),
        "the deleted vector leaves the retirement record",
        async || {
            let retired = process.retired_deletion_vectors(&location).await;
            (retired.is_empty(), retired)
        },
    )
    .await;
    let expected: Vec<(i64, i64)> = (20..KEYS).map(|id| (id, id)).collect();
    assert_eq!(process.rows("events").await, expected);
    process
        .assert_named_files_stored(&location, "after the sweep")
        .await;
}

/// A data file a delete leaves no row in is deleted once the retention has
/// passed even when the table takes no further write: the delete's own commit
/// starts the file's retention. As above, the table is reopened before the
/// delete so no earlier write's sweep is waiting, and nothing runs a sweep by
/// hand; only the retention clock is moved.
#[tokio::test(flavor = "multi_thread")]
async fn a_data_file_a_delete_empties_in_an_idle_table_is_deleted_after_the_retention() {
    let config = VortexConfig {
        // The background maintenance tick runs, as it does in the runtime.
        compaction_background_interval_ms: 100,
        ..parked()
    };
    let (location, process) =
        Location::create_with("events", false, SessionConfig::new(), &config).await;
    for ids in [0..KEYS, KEYS..2 * KEYS] {
        common::insert_batch(&process.table, batch(ids, |id| id))
            .await
            .expect("load");
    }
    process
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    process.table.quiesce().await;
    drop(process);
    let process = location.open("events", &config, SessionConfig::new()).await;
    assert!(
        process
            .table
            .spawn_background_compaction(Arc::new(tokio::sync::Semaphore::new(1))),
        "background compaction"
    );
    let before = location.data_files().await;
    assert_eq!(before.len(), 2, "one data file per insert: {before:?}");

    process
        .ctx
        .sql(&format!("DELETE FROM events WHERE id < {KEYS}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("delete");
    assert_eq!(
        location.arrow_objects().await,
        BTreeSet::new(),
        "the delete wrote no deletion vector"
    );

    eventually(
        Duration::from_secs(30),
        "the idle table deletes the emptied file once the retention has passed",
        async || {
            process.table.elapse_data_file_retention();
            let stored = location.data_files().await;
            (stored.len() == 1, stored)
        },
    )
    .await;
    let expected: Vec<(i64, i64)> = (KEYS..2 * KEYS).map(|id| (id, id)).collect();
    assert_eq!(process.rows("events").await, expected);
    process
        .assert_named_files_stored(&location, "after the sweep")
        .await;
}

/// A captured file list has the same retention bound as a remote reader:
/// after T, reading a retired file fails rather than returning other rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_past_retention_gets_the_data_file_missing_error() {
    use cayenne::dataset_storage::DatasetStorage;
    use object_store::ObjectStoreExt;

    let (location, process) = keyed_with_protected_snapshots("orders", UPSERTS).await;
    let table_id = process.table.table_id().to_string();
    // Execution streams can prefetch and cache file bytes. Capture the file list
    // directly and hold the physical plan across the sweep so the test exercises
    // a late file open deterministically, without depending on stream scheduling.
    let plan = process
        .ctx
        .sql("SELECT id, v FROM orders")
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("capture the scan");
    let captured: BTreeSet<String> = location.data_files().await.into_keys().collect();
    let storage = DatasetStorage::new(
        "orders",
        &location.data_url,
        &table_id,
        Arc::clone(&process.instance) as Arc<dyn ObjectStore>,
        cayenne::catalog::DataWriteGate::open(),
    )
    .expect("dataset storage");
    for key in &captured {
        storage
            .store()
            .get(&Path::from(key.as_str()))
            .await
            .expect("captured file exists before retirement");
    }
    assert!(
        process
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge")
    );
    let retired = process.retired().await.expect("the merge committed");
    let retired_files = location.files_of(&table_id, &retired).await;
    assert!(
        retired_files.len() >= 2 && retired_files.is_subset(&captured),
        "{retired_files:?}"
    );
    process.table.sweep_retired_files_now().await;
    assert_eq!(location.files_of(&table_id, &retired).await, retired_files);
    process.table.elapse_data_file_retention();
    process.table.sweep_retired_files_now().await;
    for key in &retired_files {
        let error = storage
            .store()
            .get(&Path::from(key.as_str()))
            .await
            .expect_err("a late read must fail");
        let object_store::Error::NotFound { source, .. } = error else {
            panic!("expected data-file-missing NotFound, got {error}");
        };
        let relative = key
            .strip_prefix(&format!("{}/", location.data_prefix))
            .expect("dataset-relative key");
        assert_eq!(
            source.to_string(),
            format!(
                "Failed to query dataset 'orders' (cayenne): data file '{relative}' is missing from '{}', so the query fails rather than return partial results. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                location.data_url
            )
        );
    }
    assert_eq!(process.retired().await, Some(vec![]));
    assert_eq!(process.rows("orders").await, upserted(UPSERTS));
    drop(plan);
}

/// The retention is kept in memory: a process that observed a removal and then
/// stops leaves the next process to observe it again, and that process keeps the
/// files for a whole retention of its own before it deletes them.
#[tokio::test(flavor = "multi_thread")]
async fn a_reopen_restarts_the_retention() {
    let (location, first) = keyed_with_protected_snapshots("orders", UPSERTS).await;
    let table_id = first.table.table_id().to_string();
    assert!(
        first
            .table
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge")
    );
    let retired = first.retired().await.expect("the merge committed");
    assert_eq!(first.rows("orders").await, upserted(UPSERTS));
    let retired_files = location.files_of(&table_id, &retired).await;
    assert!(retired_files.len() >= 2, "{retired_files:?}");
    first.table.sweep_retired_files_now().await;
    // The process dies with the retention elapsed in its memory. It dies
    // first: ending the retention wakes its sweep, which would delete the
    // files before a later death.
    first.instance.kill().await;
    first.table.elapse_data_file_retention();
    drop(first);

    let second = location
        .open("orders", &parked(), SessionConfig::new())
        .await;
    second.table.sweep_retired_files_now().await;
    assert_eq!(
        location.files_of(&table_id, &retired).await,
        retired_files,
        "the next process keeps the files for a retention of its own"
    );
    assert_eq!(second.retired().await, Some(retired.clone()));
    second.table.elapse_data_file_retention();
    second.table.sweep_retired_files_now().await;
    assert_eq!(
        location.files_of(&table_id, &retired).await,
        BTreeSet::new(),
        "deleted once its own retention has passed"
    );
    assert_eq!(second.retired().await, Some(vec![]));
    assert_eq!(second.rows("orders").await, upserted(UPSERTS));
}

/// An overwrite rolled back before its commit leaves nothing behind in the
/// store: neither the data files of its snapshot nor the deletion vectors it
/// wrote for the copies its input repeated. The rows are the ones before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_rolled_back_overwrite_deletes_its_files_and_deletion_vectors() {
    let position = VortexConfig {
        deletion_mode: DeletionMode::Position,
        ..parked()
    };
    let (location, process) = Location::create_with_deletion_vectors(
        "orders",
        Keys::Upsert,
        SessionConfig::new(),
        &position,
        NativeCatalogConfig::default(),
        InlineDeletionVectors::Never,
    )
    .await;
    common::insert_batch(&process.table, batch(0..KEYS, |id| id))
        .await
        .expect("load");
    process
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let before = location.probe.objects(&location.data_prefix).await;

    // Every key twice, in two batches: the overwrite hides the first copy of
    // each with a position delete.
    let repeated: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema(),
            stream::iter([
                Ok(batch(0..KEYS, |id| -id)),
                Ok(batch(0..KEYS, |id| -2 * id)),
            ]),
        ),
    );
    let prepared = process
        .table
        .begin_overwrite(repeated, 1)
        .await
        .expect("prepare the overwrite");
    let written: Vec<String> = location
        .probe
        .objects(&location.data_prefix)
        .await
        .into_keys()
        .filter(|key| !before.contains_key(key))
        .collect();
    assert!(
        written.iter().any(|key| has_extension(key, "vortex")),
        "the overwrite wrote its snapshot's files: {written:?}"
    );
    assert!(
        written.iter().any(|key| has_extension(key, "arrow")),
        "the overwrite wrote deletion vectors for the repeated copies: {written:?}"
    );

    prepared.rollback().await.expect("roll back");
    let after = location.probe.objects(&location.data_prefix).await;
    let left: Vec<&String> = after
        .keys()
        .filter(|key| !before.contains_key(*key))
        .collect();
    assert!(
        left.is_empty(),
        "the rolled-back overwrite left objects in the store: {left:?}"
    );
    assert_eq!(
        process.rows("orders").await,
        (0..KEYS).map(|id| (id, id)).collect::<Vec<_>>()
    );
}

/// An overwrite whose commit the store refuses leaves its files to the orphan
/// sweep of the same process: no commit names them, and the writer no longer
/// holds them once the commit has failed. An unresolved outcome fences the old
/// provider until the runtime reloads it; the replacement serves the old rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_overwrite_commit_leaves_its_files_to_the_orphan_sweep() {
    let (location, mut process) = Location::create("orders", false, SessionConfig::new()).await;
    common::insert_batch(&process.table, batch(0..KEYS, |id| id))
        .await
        .expect("load");
    process
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let before = location.data_files().await;

    let replacement: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema(),
            stream::iter([Ok(batch(5_000..5_000 + KEYS, |id| -id))]),
        ),
    );
    let prepared = process
        .table
        .begin_overwrite(replacement, 1)
        .await
        .expect("prepare the overwrite");
    let written: BTreeSet<String> = location
        .data_files()
        .await
        .into_keys()
        .filter(|key| !before.contains_key(key))
        .collect();
    assert!(
        !written.is_empty(),
        "the overwrite wrote its snapshot's files"
    );

    let mut reopens = process
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("object-native catalog")
        .reopen_watch("orders")
        .expect("the dataset has a reopen watch");
    // Every commit to a log fails before it reaches storage.
    for op in [Op::Cas, Op::Create] {
        process
            .faults
            .fail_while(op, |path: &Path| path.as_ref().ends_with("/head"));
    }
    let committed = tokio::time::timeout(Duration::from_mins(2), prepared.apply_owned_txn())
        .await
        .expect("the refused commit returns");
    assert!(
        committed.is_err(),
        "the store refused every commit, yet the overwrite committed"
    );
    // As the sink does on a failed commit: the prepared overwrite is dropped.
    drop(prepared);
    let refused = process
        .ctx
        .sql("SELECT id, v FROM orders ORDER BY id")
        .await
        .expect("plan the scan")
        .collect()
        .await
        .expect_err("the unresolved overwrite fences the old provider");
    assert!(
        matches!(
            &refused,
            datafusion::error::DataFusionError::External(source)
                if matches!(source.downcast_ref::<cayenne::provider::Error>(),
                    Some(cayenne::provider::Error::IncompleteWrite { table, .. }) if table == "orders")
        ),
        "the scan must report the dataset's unresolved outcome: {refused}"
    );
    process.faults.clear_rules();
    tokio::time::timeout(Duration::from_secs(30), reopens.changed())
        .await
        .expect("the dataset requests a reload after its log recovers")
        .expect("the reopen watch stays open");

    // As the runtime does, replace only the provider, retaining the catalog,
    // session, store and file holds. Discarding those holds could hide a leak
    // from the failed overwrite and make the orphan sweep pass incorrectly.
    let pins = process.table.snapshot_dir_pins();
    process.table.quiesce().await;
    let table = Arc::new(
        location
            .builder(
                Arc::clone(&process.instance) as Arc<dyn ObjectStore>,
                Arc::clone(&process.catalog),
                &process.ctx,
                "orders",
                &parked(),
            )
            .with_snapshot_dir_pins(pins.clone())
            .open("orders")
            .await
            .expect("reload the provider from its recovered catalog"),
    );
    assert!(table.snapshot_dir_pins().is_shared_with(&pins));
    table.wait_for_orphan_sweep().await;
    table.init_scan_view_cache();
    process
        .ctx
        .deregister_table("orders")
        .expect("remove the fenced provider")
        .expect("the fenced provider is registered");
    process
        .ctx
        .register_table("orders", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the replacement provider");
    process.table = table;

    assert_eq!(
        process.rows("orders").await,
        (0..KEYS).map(|id| (id, id)).collect::<Vec<_>>(),
        "the failed overwrite changed the rows"
    );
    let named = process.named_files(&location).await;
    assert!(
        written.iter().all(|key| !named.contains(key)),
        "a commit names the failed overwrite's files: {written:?}"
    );

    process.table.set_orphan_age_floor(Duration::ZERO);
    let report = process
        .table
        .sweep_orphan_files_now()
        .await
        .expect("the orphan sweep");
    assert_eq!(report.skipped, None, "the orphan sweep ran");
    // It retires them, and the retirement sweep deletes them.
    process.table.reclaim_retired_snapshots_now().await;
    let left: Vec<String> = location
        .data_files()
        .await
        .into_keys()
        .filter(|key| written.contains(key))
        .collect();
    assert!(
        left.is_empty(),
        "the orphan sweep left the failed overwrite's files: {left:?} (it retired {:?})",
        report.retired
    );
    process
        .assert_named_files_stored(&location, "after the orphan sweep")
        .await;
    assert_eq!(
        process.rows("orders").await,
        (0..KEYS).map(|id| (id, id)).collect::<Vec<_>>(),
        "the orphan sweep changed the rows"
    );
}

// ---------------------------------------------------------------------------
// Dropped datasets
// ---------------------------------------------------------------------------

impl Location {
    /// The dataset's folder (its log and its data) in the location.
    fn folder(&self) -> String {
        self.data_prefix
            .strip_suffix("/data")
            .expect("the data path ends in the folder's data")
            .to_string()
    }
}

/// A running scan does not extend retention. Restore-point and export holds
/// keep the exact folder contents until released, then the whole folder goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_dataset_is_deleted_after_grace_despite_a_running_scan() {
    let (location, process) = Location::create_with_catalog_config(
        "orders",
        false,
        SessionConfig::new().with_target_partitions(1),
        &parked(),
        NativeCatalogConfig {
            dropped_grace: Duration::from_millis(100),
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    common::insert_batch(&process.table, batch(0..2_000, |id| id * 7))
        .await
        .expect("load");
    process
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let folder = location.folder();
    let reader = process
        .ctx
        .sql("SELECT id, v FROM orders")
        .await
        .expect("plan")
        .execute_stream()
        .await
        .expect("start scan");
    let hold = process.table.hold_file_deletions().await;
    assert!(process.catalog.drop_table("orders").await.expect("drop"));
    let contents = location.probe.objects(&folder).await;
    assert!(
        contents.keys().any(|key| has_extension(key, "vortex")),
        "{contents:?}"
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        location.probe.objects(&folder).await,
        contents,
        "restore-point/export hold keeps every object past grace"
    );
    drop(hold);
    eventually(
        Duration::from_secs(30),
        "folder deleted with the scan still alive",
        async || {
            let left = location.probe.objects(&folder).await;
            (left.is_empty(), left)
        },
    )
    .await;
    drop(reader);
}

/// With no reader or hold the folder survives the grace, then is deleted.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_dataset_with_no_reader_is_deleted_after_the_grace() {
    let (location, process) = Location::create_with_catalog_config(
        "orders",
        false,
        SessionConfig::new(),
        &parked(),
        NativeCatalogConfig {
            dropped_grace: Duration::from_secs(1),
            ..NativeCatalogConfig::default()
        },
    )
    .await;
    common::insert_batch(&process.table, batch(0..500, |id| id))
        .await
        .expect("load");
    process
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let folder = location.folder();
    assert!(process.catalog.drop_table("orders").await.expect("drop"));
    let before = location.probe.objects(&folder).await;
    assert!(
        before.keys().any(|key| has_extension(key, "vortex")),
        "{before:?}"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        location.probe.objects(&folder).await,
        before,
        "grace keeps every object"
    );
    eventually(
        Duration::from_secs(30),
        "folder deleted after grace",
        async || {
            let left = location.probe.objects(&folder).await;
            (left.is_empty(), left)
        },
    )
    .await;
    assert!(
        !location.probe.objects(CATALOG).await.is_empty(),
        "catalog log stays"
    );
}

// ---------------------------------------------------------------------------
// Kills during compaction and overwrite
// ---------------------------------------------------------------------------

/// What a kill test runs, from the same starting table each time.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// Merge the protected snapshots of a keyed table.
    Merge,
    /// [`Self::Merge`] by the sequence-prefix bake, which also prunes the
    /// deletes the merged snapshot has applied.
    Bake,
    /// Replace an append-only table's rows.
    Overwrite,
    /// Append rows to an append-only table.
    Append,
    /// Upsert every key of a keyed table: a new snapshot and a key deletion vector.
    Upsert,
    /// [`Self::Upsert`] as a change stream applies it, durable on its own: the
    /// write publishes a new protected snapshot when it finishes.
    ChangeStreamUpsert,
    /// [`Self::Upsert`] committed by a transaction.
    TransactionUpsert,
    /// Insert new keys into a keyed table that does not upsert and has deleted
    /// keys: the rows go to a new protected snapshot.
    InsertAfterKeyDelete,
    /// Move a keyed table's inline rows into a new protected snapshot.
    InlineCheckpoint,
}

/// Keys [`Step::InsertAfterKeyDelete`] deletes before it starts.
const DELETED_KEYS: i64 = 10;

impl Step {
    fn keyed(self) -> bool {
        matches!(
            self,
            Self::Merge
                | Self::Bake
                | Self::Upsert
                | Self::ChangeStreamUpsert
                | Self::TransactionUpsert
                | Self::InlineCheckpoint
        )
    }

    /// The settings a process runs the step with: a merge and an overwrite with
    /// the merge armed; an append and an upsert with every automatic trigger
    /// parked, so the step's requests are its own.
    fn config(self) -> VortexConfig {
        match self {
            Self::Merge | Self::Bake | Self::Overwrite => armed(),
            Self::Append | Self::Upsert | Self::TransactionUpsert | Self::InsertAfterKeyDelete => {
                parked()
            }
            Self::InlineCheckpoint => VortexConfig {
                inline_max_rows: 1_000,
                inline_max_bytes: 1 << 20,
                ..parked()
            },
            Self::ChangeStreamUpsert => VortexConfig {
                cdc_durability: CdcDurability::File,
                ..parked()
            },
        }
    }

    async fn start(self) -> (Location, Process) {
        if matches!(self, Self::InlineCheckpoint) {
            // A fifth upsert that the reopened table holds inline.
            let (location, process) =
                keyed_table_reopened_with("orders", 4, KEYS, SessionConfig::new(), &self.config())
                    .await;
            common::insert_batch(&process.table, batch(0..KEYS, |id| id * 1000 + 4))
                .await
                .expect("inline upsert");
            assert_eq!(
                process
                    .catalog
                    .get_inlined_data_count(process.table.table_id())
                    .await
                    .expect("inline rows"),
                KEYS,
                "the upsert is held inline"
            );
            return (location, process);
        }
        if self.keyed() {
            return keyed_table_reopened_with(
                "orders",
                4,
                KEYS,
                SessionConfig::new(),
                &self.config(),
            )
            .await;
        }
        if matches!(self, Self::InsertAfterKeyDelete) {
            let (location, process) = Location::create_with_keys(
                "orders",
                Keys::Unique,
                SessionConfig::new(),
                &self.config(),
                NativeCatalogConfig::default(),
            )
            .await;
            common::insert_batch(&process.table, batch(0..KEYS, |id| id))
                .await
                .expect("insert");
            let deleted: Vec<datafusion::prelude::Expr> =
                (0..DELETED_KEYS).map(datafusion::prelude::lit).collect();
            process
                .table
                .delete_from_cdc_fast(&[datafusion::prelude::col("id").in_list(deleted, false)])
                .await
                .expect("delete")
                .expect("a key delete");
            process
                .table
                .drain_in_flight_maintenance()
                .await
                .expect("drain");
            process.table.quiesce().await;
            drop(process);
            let process = location
                .open("orders", &self.config(), SessionConfig::new())
                .await;
            return (location, process);
        }
        let (location, process) = Location::create("orders", false, SessionConfig::new()).await;
        for append in 0..4 {
            common::insert_batch(
                &process.table,
                batch(append * 500..(append + 1) * 500, |id| id),
            )
            .await
            .expect("append");
        }
        process
            .table
            .drain_in_flight_maintenance()
            .await
            .expect("drain");
        process.table.quiesce().await;
        drop(process);
        let process = location
            .open("orders", &self.config(), SessionConfig::new())
            .await;
        (location, process)
    }

    /// The actions besides `AddFiles` of the record that makes the step's new
    /// files live. An append adds its files to the current snapshot, which is
    /// live already.
    fn live_actions(self) -> &'static [&'static str] {
        match self {
            Self::Overwrite => &["RemoveGroups", "SetCurrentSnapshot"],
            Self::Merge | Self::Bake => &["RemoveGroups", "SetGroup"],
            Self::Upsert
            | Self::ChangeStreamUpsert
            | Self::TransactionUpsert
            | Self::InsertAfterKeyDelete
            | Self::InlineCheckpoint => &["SetGroup"],
            Self::Append => &[],
        }
    }

    fn before(self) -> Vec<(i64, i64)> {
        if matches!(self, Self::InlineCheckpoint) {
            upserted(5)
        } else if matches!(self, Self::InsertAfterKeyDelete) {
            (DELETED_KEYS..KEYS).map(|id| (id, id)).collect()
        } else if self.keyed() {
            upserted(4)
        } else {
            (0..2_000).map(|id| (id, id)).collect()
        }
    }

    fn after(self) -> Vec<(i64, i64)> {
        match self {
            Self::Overwrite => (5_000..5_700).map(|id| (id, -id)).collect(),
            Self::Merge | Self::Bake | Self::InlineCheckpoint => self.before(),
            Self::InsertAfterKeyDelete => {
                let mut rows = self.before();
                rows.extend((5_000..5_000 + KEYS).map(|id| (id, id)));
                rows
            }
            Self::Append => {
                let mut rows = self.before();
                rows.extend((5_000..5_500).map(|id| (id, id)));
                rows
            }
            Self::Upsert | Self::ChangeStreamUpsert | Self::TransactionUpsert => upserted(5),
        }
    }

    /// The step, then the sweep that deletes what it retired: every storage
    /// request of the step and of its reclamation.
    async fn run(self, table: Arc<CayenneTableProvider>) -> Result<bool, String> {
        let committed = match self {
            Self::Merge => table
                .compact_protected_snapshots_subset(usize::MAX)
                .await
                .map_err(|error| error.to_string()),
            Self::Bake => table
                .bake_seq_prefix_protected_snapshots()
                .await
                .map_err(|error| error.to_string()),
            Self::Overwrite => common::write_batches(
                &table,
                vec![batch(5_000..5_700, |id| -id)],
                InsertOp::Overwrite,
            )
            .await
            .map(|_| true)
            .map_err(|error| error.to_string()),
            Self::Append => common::insert_batch(&table, batch(5_000..5_500, |id| id))
                .await
                .map(|_| true)
                .map_err(|error| error.to_string()),
            Self::Upsert => common::insert_batch(&table, batch(0..KEYS, |id| id * 1000 + 4))
                .await
                .map(|_| true)
                .map_err(|error| error.to_string()),
            Self::InsertAfterKeyDelete => {
                common::insert_batch(&table, batch(5_000..5_000 + KEYS, |id| id))
                    .await
                    .map(|_| true)
                    .map_err(|error| error.to_string())
            }
            Self::InlineCheckpoint => table
                .checkpoint_inlined_data()
                .await
                .map(|_| true)
                .map_err(|error| error.to_string()),
            Self::TransactionUpsert => {
                let txn = cayenne::CayenneTransaction::new();
                let token = table.transaction_write_token().await;
                txn.register(
                    table.table_id().to_string(),
                    token.clone(),
                    table.clone_for_write_operations(),
                );
                match table
                    .begin_staged_upsert_occ(
                        token,
                        common::single_batch_stream(batch(0..KEYS, |id| id * 1000 + 4)),
                        1,
                    )
                    .await
                {
                    Ok(staged) => {
                        txn.set_staged(table.table_id(), staged);
                        txn.commit()
                            .await
                            .map(|_| true)
                            .map_err(|error| error.to_string())
                    }
                    Err(error) => Err(error.to_string()),
                }
            }
            Self::ChangeStreamUpsert => {
                let rows = batch(0..KEYS, |id| id * 1000 + 4);
                let input: datafusion::execution::SendableRecordBatchStream = Box::pin(
                    datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                        rows.schema(),
                        stream::iter([Ok(rows)]),
                    ),
                );
                let ctx = SessionContext::new();
                match table.write_cdc_append_stream(input, &ctx.task_ctx()).await {
                    Ok(write) => write
                        .finish()
                        .await
                        .map(|_| true)
                        .map_err(|error| error.to_string()),
                    Err(error) => Err(error.to_string()),
                }
            }
        }?;
        table.reclaim_retired_snapshots_now().await;
        Ok(committed)
    }

    /// Run the step in `process` as a process that is killed once its store
    /// refuses a request: the step stops there, as a killed process does, and
    /// does not retry. `None` when it was killed before it returned.
    async fn run_until_killed(self, process: &Process) -> Option<Result<bool, String>> {
        let task = tokio::spawn(self.run(Arc::clone(&process.table)));
        loop {
            if task.is_finished() {
                return Some(task.await.expect("the step does not panic"));
            }
            if process.instance.state.dead.load(Ordering::SeqCst) {
                task.abort();
                return None;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

/// The head commit of `dataset`'s log.
async fn head_commit(store: &Arc<dyn ObjectStore>, dataset: &str) -> u64 {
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
    reader.state().head.commit
}

/// The action names of each record committed to `dataset`'s log after `after`,
/// oldest first.
async fn log_records_after(
    store: &Arc<dyn ObjectStore>,
    dataset: &str,
    after: u64,
) -> Vec<Vec<String>> {
    use prost::Message;
    let log = cayenne::metastore::object_native::dataset_log_at(
        Arc::clone(store),
        &Path::from(CATALOG),
        dataset,
    )
    .await
    .expect("read the registry")
    .expect("the dataset has a log");
    let (_, opened) = object_store_occ::headlog::Reader::open(Arc::clone(store), log)
        .await
        .expect("open the head log");
    opened
        .records
        .into_iter()
        .filter(|entry| entry.commit > after)
        .map(|entry| {
            object_store_occ::headlog::Group::decode(entry.record.payload)
                .expect("group")
                .payloads
                .into_iter()
                .flat_map(|payload| {
                    cayenne_metastore_actions::Record::decode(payload)
                        .expect("record")
                        .actions
                        .iter()
                        .map(|action| action.name().to_string())
                        .collect::<Vec<_>>()
                })
                .collect()
        })
        .collect()
}

/// Run `step` once to count its storage requests, then once per request with the
/// process killed just before it. After each kill, a new process over the same
/// storage serves either every row from before or every row from after (after
/// only, when the step was acknowledged), stores every file its committed state
/// names, and keeps both true through its own sweeps; its orphan sweep then
/// leaves no data file and no deletion vector that no commit names.
async fn kill_at_every_request(step: Step) {
    let (location, process) = step.start().await;
    let log_store = Arc::clone(&location.probe.inner) as Arc<dyn ObjectStore>;
    let before = head_commit(&log_store, "orders").await;
    process.instance.clear_steps();
    assert_eq!(
        step.run(Arc::clone(&process.table)).await,
        Ok(true),
        "{step:?} commits"
    );
    let steps = process.instance.steps();
    process.table.quiesce().await;
    drop(process);
    assert_ne!(steps, [] as [String; 0]);
    eprintln!("{step:?}: {} storage requests", steps.len());
    if matches!(step, Step::Append | Step::Upsert | Step::ChangeStreamUpsert) {
        // Each data file is written once, at its final key: nothing is staged,
        // copied, or listed on the write path.
        let staged_or_copied: Vec<&String> = steps
            .iter()
            .filter(|step| {
                step.starts_with("copy ")
                    || step.starts_with("list ")
                    || step.contains("/_staging/")
            })
            .collect();
        assert!(
            staged_or_copied.is_empty(),
            "{step:?}: requests that stage, copy or list: {staged_or_copied:?}"
        );
    }
    if matches!(step, Step::ChangeStreamUpsert) {
        // A keyed write into a new protected snapshot commits in one record: its
        // files, its deletes and its sequence. The only other record the step
        // may write is the sequence allocator's block reservation (one per
        // block of sequences, here the first write after the table opened).
        let heads = steps
            .iter()
            .filter(|step| step.starts_with("put ") && step.ends_with("/head"))
            .count();
        let records = log_records_after(&log_store, "orders", before).await;
        let written = &records[..heads.min(records.len())];
        let with_data: Vec<&Vec<String>> = written
            .iter()
            .filter(|record| record.iter().any(|action| action != "AdvanceSeq"))
            .collect();
        assert_eq!(
            with_data.len(),
            1,
            "{step:?}: one record holds the write, the rest only reserve sequences: {written:?}"
        );
        // Its deletes are in either form: vectors carried inline in the record
        // (`AddInlineDeleteFiles`) or objects (`AddDeleteFiles`).
        for kinds in [
            &["AddFiles"][..],
            &["AddDeleteFiles", "AddInlineDeleteFiles"],
            &["SetGroup"],
        ] {
            assert!(
                with_data[0]
                    .iter()
                    .any(|action| kinds.contains(&action.as_str())),
                "{step:?}: the write's record has none of {kinds:?}: {:?}",
                with_data[0]
            );
        }
    }

    // The clean run's records, read before the kill runs replace the location.
    let records = log_records_after(&log_store, "orders", before).await;

    let mut acknowledged = 0;
    let mut killed = 0;
    let mut unnamed_total = 0;
    for kill_before in 0..steps.len() {
        let (location, process) = step.start().await;
        process.instance.clear_steps();
        process.instance.die_after(kill_before);
        let outcome = step.run_until_killed(&process).await;
        process.instance.kill().await;
        let sent = process.instance.steps();
        drop(process);

        let next = location
            .open("orders", &step.config(), SessionConfig::new())
            .await;
        let mut rows = next.rows("orders").await;
        rows.sort_unstable();
        let what = format!(
            "{step:?} killed before request {kill_before} (the clean run's {}), outcome {outcome:?}, last sent {:?}",
            steps
                .get(kill_before)
                .map_or("past the end", String::as_str),
            sent.last()
        );
        match &outcome {
            Some(Ok(true)) => {
                acknowledged += 1;
                assert_eq!(
                    rows,
                    step.after(),
                    "{what}: an acknowledged step is present"
                );
            }
            None => killed += 1,
            Some(_) => {}
        }
        assert!(
            rows == step.before() || rows == step.after(),
            "{what}: the rows are neither all from before nor all from after: {} rows",
            rows.len()
        );
        next.assert_named_files_stored(&location, &what).await;
        next.table.reclaim_retired_snapshots_now().await;
        let mut again = next.rows("orders").await;
        again.sort_unstable();
        assert_eq!(
            again, rows,
            "{what}: the next process's sweep changed the rows"
        );
        next.assert_named_files_stored(
            &location,
            &format!("{what}, after the next process's sweep"),
        )
        .await;
        assert_eq!(
            next.retired().await,
            Some(vec![]),
            "{what}: the next process's sweep deletes and forgets every retired snapshot"
        );
        // Files no commit names: an aborted write's, left for the orphan rules.
        let named = next.named_files(&location).await;
        let unnamed = location
            .data_files()
            .await
            .into_keys()
            .filter(|key| !named.contains(key))
            .count();
        unnamed_total += unnamed;
        // The orphan sweep, with no floor, retires every one of them, data
        // files and deletion vectors alike, and nothing a commit names; the
        // retirement sweep then deletes them.
        next.table.set_orphan_age_floor(Duration::ZERO);
        let report = next
            .table
            .sweep_orphan_files_now()
            .await
            .expect("the orphan sweep");
        assert_eq!(report.skipped, None, "{what}: the orphan sweep ran");
        // It retires them, and the retirement sweep deletes them.
        next.table.reclaim_retired_snapshots_now().await;
        let named = next.named_files(&location).await;
        let left: Vec<String> = location
            .probe
            .objects(&location.data_prefix)
            .await
            .into_keys()
            .filter(|key| has_extension(key, "vortex") || has_extension(key, "arrow"))
            .filter(|key| !named.contains(key))
            .collect();
        assert!(
            left.is_empty(),
            "{what}: files no commit names are left after the orphan sweep: {left:?} (it retired {:?})",
            report.retired
        );
        next.assert_named_files_stored(&location, &format!("{what}, after the orphan sweep"))
            .await;
        let stranded = next.rows_outside_live_snapshots().await;
        assert!(
            stranded.is_empty(),
            "{what}: after every sweep the state still names files of snapshots the table does not serve: {stranded:?}"
        );
        let mut swept = next.rows("orders").await;
        swept.sort_unstable();
        assert_eq!(swept, rows, "{what}: the orphan sweep changed the rows");
        next.table.quiesce().await;
    }
    eprintln!(
        "{step:?}: {} kill points: {killed} killed mid-step, {acknowledged} acknowledged before the kill, {unnamed_total} data files no commit names left in all",
        steps.len()
    );
    // A step names its new files in the record that makes them live, so no
    // crash leaves files named that never became live.
    let with_files: Vec<&Vec<String>> = records
        .iter()
        .filter(|record| record.iter().any(|action| action == "AddFiles"))
        .collect();
    assert_eq!(
        with_files.len(),
        1,
        "{step:?}: one record names the new snapshot's files: {records:?}"
    );
    for kind in step.live_actions() {
        assert!(
            with_files[0].iter().any(|action| action == kind),
            "{step:?}: the record that names the files has no {kind}: {records:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_a_change_stream_upsert_is_all_or_nothing() {
    kill_at_every_request(Step::ChangeStreamUpsert).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_a_protected_merge_loses_nothing() {
    kill_at_every_request(Step::Merge).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_a_sequence_prefix_bake_loses_nothing() {
    kill_at_every_request(Step::Bake).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_an_overwrite_is_all_or_nothing() {
    kill_at_every_request(Step::Overwrite).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_an_append_leaves_only_orphans() {
    kill_at_every_request(Step::Append).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_an_upsert_leaves_only_orphans() {
    kill_at_every_request(Step::Upsert).await;
}

/// A transaction that aborts deletes the files its keyed write staged: the
/// writer holds them from the orphan sweep, so nothing else would before a
/// restart.
#[tokio::test(flavor = "multi_thread")]
async fn an_aborted_transaction_deletes_the_files_it_staged() {
    let (location, process) = Step::TransactionUpsert.start().await;
    let before = location.data_files().await;
    let table = &process.table;
    let txn = cayenne::CayenneTransaction::new();
    let token = table.transaction_write_token().await;
    txn.register(
        table.table_id().to_string(),
        token.clone(),
        table.clone_for_write_operations(),
    );
    let staged = table
        .begin_staged_upsert_occ(
            token,
            common::single_batch_stream(batch(0..KEYS, |id| id * 1000 + 4)),
            1,
        )
        .await
        .expect("stage the upsert");
    let written = location
        .data_files()
        .await
        .into_keys()
        .filter(|key| !before.contains_key(key))
        .count();
    assert_ne!(written, 0, "the upsert staged its files");
    txn.set_staged(table.table_id(), staged);
    txn.abort().await;
    assert_eq!(
        location.data_files().await,
        before,
        "the abort deletes the {written} files the upsert staged"
    );
    let mut rows = process.rows("orders").await;
    rows.sort_unstable();
    assert_eq!(rows, upserted(4), "the abort changes no row");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_a_transaction_upsert_is_all_or_nothing() {
    kill_at_every_request(Step::TransactionUpsert).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_an_insert_after_a_key_delete_is_all_or_nothing() {
    kill_at_every_request(Step::InsertAfterKeyDelete).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kill_at_any_storage_request_of_an_inline_checkpoint_loses_nothing() {
    kill_at_every_request(Step::InlineCheckpoint).await;
}

/// An index-upload failure precedes publication: the overwrite's files are
/// removed at once rather than left to the orphan sweep, the handle refuses to
/// publish, and the table keeps its rows for a later overwrite.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_overwrite_index_upload_removes_its_files() {
    let (location, process) = Location::create_indexed(
        "orders",
        Keys::Upsert,
        SessionConfig::new(),
        &parked(),
        NativeCatalogConfig::default(),
        InlineDeletionVectors::Never,
        true,
    )
    .await;
    common::insert_batch(&process.table, batch(0..KEYS, |id| id))
        .await
        .expect("load");
    drop(process.table.persist_lookup_index_for_snapshot().await);
    let committed = location.data_files().await;
    let overwrite = |sign: i64| -> datafusion::execution::SendableRecordBatchStream {
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema(),
                stream::iter([Ok(batch(0..KEYS, move |id| sign * id))]),
            ),
        )
    };
    let prepared = process
        .table
        .begin_overwrite(overwrite(-1), 1)
        .await
        .expect("prepare");
    assert!(
        location
            .data_files()
            .await
            .keys()
            .any(|path| !committed.contains_key(path)),
        "the prepared overwrite must have written data files"
    );
    process.faults.arm(
        Op::Put,
        |path: &Path| {
            path.as_ref().contains("/_lookup_index/")
                && std::path::Path::new(path.as_ref())
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("run"))
        },
        object_store_sim::fault::Fault::Fail,
    );
    prepared
        .apply_owned_txn()
        .await
        .expect_err("refuse one run upload");
    assert_eq!(
        location.data_files().await,
        committed,
        "the abandoned overwrite's data files must be removed at once"
    );
    prepared
        .apply_owned_txn()
        .await
        .expect_err("an abandoned overwrite must not publish");
    drop(prepared);
    assert_eq!(
        process.rows("orders").await,
        (0..KEYS).map(|id| (id, id)).collect::<Vec<_>>()
    );
    let prepared = process
        .table
        .begin_overwrite(overwrite(-2), 1)
        .await
        .expect("prepare again");
    prepared.apply_owned_txn().await.expect("commit");
    prepared.finish().await.expect("publish");
    assert_eq!(
        process.rows("orders").await,
        (0..KEYS).map(|id| (id, -2 * id)).collect::<Vec<_>>()
    );
}

/// A prepared overwrite publishes once: a second call after its commit is
/// refused, commits nothing, and leaves the first commit to publish.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_overwrite_publishes_once() {
    let (_location, process) = Location::create_indexed(
        "orders",
        Keys::Upsert,
        SessionConfig::new(),
        &parked(),
        NativeCatalogConfig::default(),
        InlineDeletionVectors::Never,
        true,
    )
    .await;
    common::insert_batch(&process.table, batch(0..KEYS, |id| id))
        .await
        .expect("load");
    let prepared = process
        .table
        .begin_overwrite(
            Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    schema(),
                    stream::iter([Ok(batch(0..KEYS, |id| -id))]),
                ),
            ),
            1,
        )
        .await
        .expect("prepare");
    prepared.apply_owned_txn().await.expect("commit");
    let refused = prepared
        .apply_owned_txn()
        .await
        .expect_err("a second publication of one handle must be refused");
    assert!(
        refused.to_string().contains("already started publishing"),
        "unexpected refusal: {refused}"
    );
    prepared.finish().await.expect("publish");
    assert_eq!(
        process.rows("orders").await,
        (0..KEYS).map(|id| (id, -id)).collect::<Vec<_>>()
    );
}

/// A prepared overwrite dropped without publishing, as a cancelled caller
/// does, releases its files to the orphan sweep instead of holding them for
/// the life of the process.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_prepared_overwrite_releases_its_deletion_vectors() {
    let config = VortexConfig {
        deletion_mode: DeletionMode::Position,
        ..parked()
    };
    let (location, process) = Location::create_indexed(
        "orders",
        Keys::Upsert,
        SessionConfig::new(),
        &config,
        NativeCatalogConfig::default(),
        InlineDeletionVectors::Never,
        true,
    )
    .await;
    common::insert_batch(&process.table, batch(0..KEYS, |id| id))
        .await
        .expect("load");
    drop(process.table.persist_lookup_index_for_snapshot().await);
    let before = location.probe.objects(&location.data_prefix).await;
    let input: datafusion::execution::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema(),
            stream::iter([
                Ok(batch(0..KEYS, |id| -id)),
                Ok(batch(0..KEYS, |id| -2 * id)),
            ]),
        ),
    );
    let prepared = process
        .table
        .begin_overwrite(input, 1)
        .await
        .expect("prepare");
    let vectors = location
        .probe
        .objects(&location.data_prefix)
        .await
        .into_keys()
        .filter(|path| !before.contains_key(path) && has_extension(path, "arrow"))
        .collect::<Vec<_>>();
    assert!(
        !vectors.is_empty(),
        "fixture must stage physical deletion vectors"
    );
    drop(prepared);
    process.table.set_orphan_age_floor(Duration::ZERO);
    let before_clock_advance = process
        .table
        .sweep_orphan_files_now()
        .await
        .expect("initial orphan sweep");
    eprintln!("orphan sweep before advancing the store clock: {before_clock_advance:?}");
    // The sweep uses the committed head's store timestamp. A later acknowledged
    // write makes the abandoned files old enough without altering their holds.
    common::insert_batch(&process.table, batch(0..1, |id| id))
        .await
        .expect("advance the durable store clock with an unchanged row");
    let report = process
        .table
        .sweep_orphan_files_now()
        .await
        .expect("orphan sweep");
    assert_eq!(report.skipped, None);
    process.table.reclaim_retired_snapshots_now().await;
    let after = location.probe.objects(&location.data_prefix).await;
    for path in vectors {
        assert!(
            !after.contains_key(&path),
            "discarded overwrite left deletion vector {path}; sweep: {report:?}"
        );
    }
    assert_eq!(
        process.rows("orders").await,
        (0..KEYS).map(|id| (id, id)).collect::<Vec<_>>()
    );
}
