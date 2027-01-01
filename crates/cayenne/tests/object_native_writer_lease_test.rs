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

//! Instances on one object-native location under a writer lease: the holder
//! writes, the others follow as replicas, and writing passes on when the
//! holder restarts, stops, or shuts down.

use std::path::{Path as FsPath, PathBuf};
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::Int64Array;
use cayenne::lookup_index::IndexPersistence;
use cayenne::metadata::{CreateTableOptions, InlinedData, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{
    Access, LeaseSettings, NativeCatalogConfig, ObjectNativeCatalog,
};
use cayenne::{CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::TableProvider;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use object_store_sim::Op;
use object_store_sim::fault::{Applied, Fault, FaultStore};

const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const TABLE: &str = "orders";
/// Short, so a lapse takes well under a second.
const LEASE: Duration = Duration::from_millis(600);

/// Unfinished uploads as a store reports them, shared by the instances of a
/// test: the uploads planted, and every abort an instance sends.
#[derive(Debug, Default)]
struct RecordedUploads {
    /// Listings requested.
    lists: std::sync::atomic::AtomicUsize,
    listed: parking_lot::Mutex<Vec<object_store_occ::UnfinishedUpload>>,
    aborted: parking_lot::Mutex<Vec<(String, String)>>,
}

#[async_trait::async_trait]
impl object_store_occ::UnfinishedUploads for RecordedUploads {
    fn list(
        &self,
        prefix: &Path,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store_occ::UnfinishedUpload>>
    {
        self.lists.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let listed: Vec<_> = self
            .listed
            .lock()
            .iter()
            .filter(|upload| upload.location.prefix_matches(prefix))
            .cloned()
            .map(Ok)
            .collect();
        futures::StreamExt::boxed(futures::stream::iter(listed))
    }

    async fn abort(&self, upload: &object_store_occ::UnfinishedUpload) -> object_store::Result<()> {
        self.listed
            .lock()
            .retain(|listed| listed.upload_id != upload.upload_id);
        self.aborted
            .lock()
            .push((upload.location.to_string(), upload.upload_id.clone()));
        Ok(())
    }
}

/// One OS process: a fresh process id, even when two instances share an identity.
fn unique_process() -> &'static str {
    Box::leak(uuid::Uuid::now_v7().to_string().into_boxed_str())
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// `(count, sum(v))` of the rows `ids` with `v = id * 10`.
fn expected(ids: impl Iterator<Item = i64>) -> (i64, i64) {
    ids.fold((0, 0), |(count, sum), id| (count + 1, sum + id * 10))
}

/// Whether `request` stored a whole data file: a small one is one PUT, a
/// larger one a completed multipart upload.
fn uploaded_data_file(request: &Applied) -> bool {
    matches!(request.op, Op::Put | Op::MultipartComplete)
        && request.path.as_ref().ends_with(".vortex")
        && request.result.is_ok()
}

/// One process of instance `identity` over the shared objects. Its requests go
/// through its own `FaultStore`, whose log shows what it sent.
struct Instance {
    requests: Arc<FaultStore>,
    store: Arc<dyn ObjectStore>,
    catalog: Arc<dyn MetadataCatalog>,
    native: Arc<ObjectNativeCatalog>,
    ctx: SessionContext,
    data_url: String,
}

impl Instance {
    async fn start(
        objects: &Arc<dyn ObjectStore>,
        identity: &'static str,
        lease: Duration,
    ) -> Self {
        Self::start_with_uploads(objects, identity, lease, None).await
    }

    /// As [`Self::start`], listing and aborting unfinished uploads through
    /// `uploads`.
    async fn start_with_uploads(
        objects: &Arc<dyn ObjectStore>,
        identity: &'static str,
        lease: Duration,
        uploads: Option<Arc<RecordedUploads>>,
    ) -> Self {
        Self::start_with_config(
            objects,
            identity,
            lease,
            uploads,
            NativeCatalogConfig::default(),
        )
        .await
    }

    /// As [`Self::start_with_uploads`], with `config` for all but the access.
    async fn start_with_config(
        objects: &Arc<dyn ObjectStore>,
        identity: &'static str,
        lease: Duration,
        uploads: Option<Arc<RecordedUploads>>,
        config: NativeCatalogConfig,
    ) -> Self {
        let requests = Arc::new(FaultStore::new(Arc::clone(objects)));
        let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&store),
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                access: Access::Leased(LeaseSettings {
                    duration: lease,
                    identity: Some(identity),
                    process: Some(unique_process()),
                }),
                ..config
            },
        )
        .await
        .expect("open the object-native catalog");
        let catalog = match uploads {
            Some(uploads) => catalog.with_unfinished_uploads(uploads),
            None => catalog,
        };
        catalog.init().await.expect("init");
        let data_url = crate::common::location_data_url(&catalog, TABLE);
        let native = Arc::new(catalog);
        Self {
            requests,
            store,
            catalog: Arc::clone(&native) as Arc<dyn MetadataCatalog>,
            native,
            ctx: SessionContext::new(),
            data_url,
        }
    }

    /// The writer generation in the dataset log's head, read straight from
    /// `objects`: what every commit's publication is checked against.
    async fn head_generation(&self, objects: &Arc<dyn ObjectStore>) -> u64 {
        let log = self.native.dataset_log(TABLE).expect("a log");
        object_store_occ::headlog::head_generation(objects.as_ref(), &log)
            .await
            .expect("read the head")
            .expect("a head")
    }

    fn builder(&self, data_url: &str) -> CayenneTableProviderBuilder {
        crate::common::table_builder_on_store(
            Arc::clone(&self.catalog),
            self.ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(data_url).expect("data url"),
                store: Arc::clone(&self.store),
            },
        )
    }

    async fn create(&self) -> String {
        self.create_with(VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            ..VortexConfig::default()
        })
        .await
    }

    async fn create_with(&self, vortex_config: VortexConfig) -> String {
        let table = self
            .builder(&self.data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: self.data_url.clone(),
                partition_column: None,
                vortex_config,
            })
            .await
            .expect("create the table");
        self.ctx
            .register_table(TABLE, Arc::new(table))
            .expect("register");
        self.data_url.clone()
    }

    /// Load the dataset as the accelerator does: open it when the catalog
    /// holds it, create it otherwise.
    async fn open_or_create(&self) -> Result<(), String> {
        match self.catalog.get_table(TABLE).await {
            Ok(_) => {
                let table = self
                    .builder(&self.data_url)
                    .open(TABLE)
                    .await
                    .map_err(|error| format!("open: {error}"))?;
                self.ctx
                    .register_table(TABLE, Arc::new(table))
                    .map_err(|error| error.to_string())?;
                Ok(())
            }
            Err(cayenne::CatalogError::TableNotFound { .. }) => {
                let table = self
                    .builder(&self.data_url)
                    .create(CreateTableOptions {
                        table_name: TABLE.to_string(),
                        schema: schema(),
                        primary_key: Vec::new(),
                        on_conflict: None,
                        base_path: self.data_url.clone(),
                        partition_column: None,
                        vortex_config: VortexConfig {
                            inline_max_rows: 0,
                            inline_max_bytes: 0,
                            ..VortexConfig::default()
                        },
                    })
                    .await
                    .map_err(|error| format!("create: {error}"))?;
                self.ctx
                    .register_table(TABLE, Arc::new(table))
                    .map_err(|error| error.to_string())?;
                Ok(())
            }
            Err(error) => Err(format!("get_table: {error}")),
        }
    }

    /// Load the dataset as the accelerator does, defined as `definition`.
    async fn load_defined(
        &self,
        definition: Option<cayenne::DatasetDefinition>,
    ) -> Result<(), String> {
        let table = self
            .builder(&self.data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: self.data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    definition: definition.map(Arc::new),
                    ..VortexConfig::default()
                },
            })
            .await
            .map_err(|error| error.to_string())?;
        let _ = self.ctx.deregister_table(TABLE);
        self.ctx
            .register_table(TABLE, Arc::new(table))
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    /// The writer this instance's status names for the dataset now.
    fn named_writer(&self) -> Option<String> {
        self.catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .and_then(|catalog| catalog.writer_identity(TABLE))
            .and_then(|watch| watch.borrow().as_deref().map(str::to_owned))
    }

    /// Whether this instance writes the dataset now.
    fn writes_dataset(&self) -> bool {
        self.catalog
            .as_any()
            .downcast_ref::<ObjectNativeCatalog>()
            .and_then(|catalog| catalog.writer_watch(TABLE))
            .is_some_and(|watch| *watch.borrow())
    }

    /// Open (or open again) the table, as the runtime does when it loads a
    /// dataset or reloads it after taking it over.
    async fn open_table(&self, data_url: &str) {
        let table = self
            .builder(data_url)
            .open(TABLE)
            .await
            .expect("open the table");
        let _ = self.ctx.deregister_table(TABLE);
        self.ctx
            .register_table(TABLE, Arc::new(table))
            .expect("register");
    }

    /// Open the table again as the accelerator does on a reload: the new table
    /// replaces the registered one.
    async fn reload_table(&self, data_url: &str) {
        let replaced = self.ctx.table_provider(TABLE).await.expect("the table");
        let pins = replaced
            .downcast_ref::<CayenneTableProvider>()
            .expect("a Cayenne table")
            .snapshot_dir_pins();
        let table = self
            .builder(data_url)
            .with_snapshot_dir_pins(pins)
            .open(TABLE)
            .await
            .expect("open the table");
        let _ = self.ctx.deregister_table(TABLE);
        self.ctx
            .register_table(TABLE, Arc::new(table))
            .expect("register");
    }

    /// The data files `bytes` names that the dataset's committed head does not.
    async fn files_not_in_head(&self, objects: &Arc<dyn ObjectStore>, bytes: &[u8]) -> usize {
        let head = self.native.dataset_log(TABLE).expect("a log").join("head");
        let head = objects.get(&head).await.expect("read the head");
        let head = crate::common::data_files(&head.bytes().await.expect("the head's bytes"));
        crate::common::data_files(bytes).difference(&head).count()
    }

    async fn insert(&self, first: i64, last: i64) -> datafusion::error::Result<()> {
        self.ctx
            .sql(&format!(
                "INSERT INTO {TABLE} SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"
            ))
            .await?
            .collect()
            .await
            .map(|_| ())
    }

    /// Add 1 to `v` of ids 1 to 5.
    async fn increment_five(&self) -> datafusion::error::Result<()> {
        self.ctx
            .sql(&format!("UPDATE {TABLE} SET v = v + 1 WHERE id <= 5"))
            .await?
            .collect()
            .await
            .map(|_| ())
    }

    async fn overwrite(&self, first: i64, last: i64) -> datafusion::error::Result<()> {
        self.ctx
            .sql(&format!(
                "INSERT OVERWRITE {TABLE} SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"
            ))
            .await?
            .collect()
            .await
            .map(|_| ())
    }

    async fn count_and_sum(&self) -> (i64, i64) {
        count_and_sum_in(&self.ctx).await
    }

    /// Requests that changed the location: writes and deletes, lease objects
    /// included.
    fn writes(&self) -> Vec<String> {
        self.requests
            .log()
            .into_iter()
            .filter(|request| {
                !matches!(
                    request.op,
                    Op::Get | Op::GetConditional | Op::Head | Op::List
                )
            })
            .map(|request| format!("{:?} {}", request.op, request.path))
            .collect()
    }

    /// Reopen the table and insert, until this instance writes the dataset.
    /// Returns how long that took.
    async fn insert_once_writer(&self, data_url: &str, first: i64, last: i64) -> Duration {
        let started = Instant::now();
        let deadline = started + Duration::from_secs(15);
        loop {
            self.open_table(data_url).await;
            match self.insert(first, last).await {
                Ok(()) => return started.elapsed(),
                Err(error) => {
                    assert!(
                        Instant::now() < deadline,
                        "never became the writer; last refusal: {error}"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }
}

/// Two instances start together on an empty location, as a deployment of two
/// replicas does, and each loads the dataset the way the accelerator does:
/// open it if the location holds it, create it otherwise. Both serve it, and
/// exactly one writes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_instances_starting_together_both_serve_the_dataset() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (a, b) = tokio::join!(
        Instance::start(&objects, "a", LEASE),
        Instance::start(&objects, "b", LEASE)
    );
    let (loaded_a, loaded_b) = tokio::join!(a.open_or_create(), b.open_or_create());
    loaded_a.expect("A loads the dataset");
    loaded_b.expect("B loads the dataset");

    // Whichever writes it takes the rows; both serve them.
    let (written_a, written_b) = tokio::join!(a.insert(1, 100), b.insert(1, 100));
    assert!(
        written_a.is_ok() != written_b.is_ok(),
        "exactly one instance writes: A {written_a:?}, B {written_b:?}"
    );
    assert_eq!(a.count_and_sum().await, expected(1..=100));
    assert_eq!(b.count_and_sum().await, expected(1..=100));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deferred_ingest_log_feature_is_in_the_committed_head_after_reopen() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let first = Instance::start(&objects, "feature-writer", LEASE).await;
    first.create().await;
    let table_id = first
        .catalog
        .get_table(TABLE)
        .await
        .expect("table")
        .table_id;
    let key = format!("spice_sys_head_features/{TABLE}");

    cayenne::catalog::with_deferred_commits(async {
        first
            .native
            .set_head_feature(&key, object_store_occ::headlog::INGEST_LOG, true)
            .await
            .expect("stage the ingest-log head feature");
        first
            .catalog
            .commit_pending_for(&table_id)
            .await
            .expect("commit the deferred feature change");
    })
    .await;
    let listed = vec![object_store_occ::headlog::INGEST_LOG.to_string()];
    assert_eq!(
        first.native.head_features(&key).await.expect("writer head"),
        listed,
        "the writer publishes the recovery marker"
    );

    drop(first);
    let reopened = Instance::start(&objects, "feature-writer", LEASE).await;
    assert_eq!(
        reopened
            .native
            .head_features(&key)
            .await
            .expect("recovered head"),
        listed,
        "a new instance sees the durable recovery marker"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rejected_head_feature_does_not_block_later_commits() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let first = Instance::start(&objects, "feature-rejection", LEASE).await;
    first.create().await;
    let key = format!("spice_sys_head_features/{TABLE}");
    let error = first
        .native
        .set_head_feature(&key, "bogus", true)
        .await
        .expect_err("an unknown head feature is refused");
    assert!(
        error
            .to_string()
            .contains("not a feature the application sets"),
        "the refusal explains the invalid feature: {error}"
    );
    first
        .native
        .set_sidecar_value(&key, Some(b"still-writable".to_vec()))
        .await
        .expect("the next unrelated change commits");
    assert_eq!(
        first
            .native
            .sidecar_value(&key)
            .await
            .expect("read the value"),
        Some(b"still-writable".to_vec())
    );
}

/// regression test: two instances starting together on a location no instance
/// has written both find no metastore. B creates it, but A creates it first;
/// B's create of the registry head is refused, and B opens the metastore A
/// created instead of failing, so B serves the dataset A created.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_instance_whose_metastore_create_loses_the_race_opens_it() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let head = Path::from(crate::common::LOCATION_CATALOG).join("head");
    let b_requests = Arc::new(FaultStore::new(Arc::clone(&objects)));
    b_requests.arm(Op::Create, move |path| path == &head, Fault::Hold);
    let b = tokio::spawn({
        let store = Arc::clone(&b_requests) as Arc<dyn ObjectStore>;
        async move {
            ObjectNativeCatalog::open_or_create_at_with_config(
                store,
                Path::from(crate::common::LOCATION_CATALOG),
                LOCATION,
                NativeCatalogConfig {
                    access: Access::Leased(LeaseSettings {
                        duration: LEASE,
                        identity: Some("b"),
                        process: Some(unique_process()),
                    }),
                    ..NativeCatalogConfig::default()
                },
            )
            .await
        }
    });
    let create = tokio::time::timeout(Duration::from_secs(30), b_requests.wait_held(None))
        .await
        .expect("B creates the metastore's head");
    let a = Instance::start(&objects, "a", LEASE).await;
    a.create().await;
    b_requests.clear_rules();
    let refused = b_requests.deliver(create).await;
    assert!(
        matches!(refused, Err(object_store::Error::AlreadyExists { .. })),
        "B's create is refused: {refused:?}"
    );
    b_requests.respond(create).expect("answer B's create");
    let b = tokio::time::timeout(Duration::from_secs(30), b)
        .await
        .expect("B's open finishes")
        .expect("B's task")
        .expect("B opens the metastore A created");
    b.get_table(TABLE)
        .await
        .expect("B serves the dataset A created");
}

/// The first instance writes; a second follows its commits as a replica,
/// writes nothing to the location, the lease object included, and refuses a
/// write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_instance_writes_and_a_second_follows() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    let data_url = a.create().await;
    a.insert(1, 100).await.expect("A writes");

    let b = Instance::start(&objects, "b", LEASE).await;
    b.open_table(&data_url).await;
    assert_eq!(b.count_and_sum().await, expected(1..=100));

    // Several renewals pass: A keeps writing, B keeps following.
    tokio::time::sleep(LEASE * 2).await;
    a.insert(101, 200).await.expect("A still writes");
    assert_eq!(b.count_and_sum().await, expected(1..=200));
    let refused = b.insert(1_000, 1_000).await.expect_err("B is a replica");
    let refusal = runtime_status::write_refused_off_writer_message(TABLE, Some("a"));
    assert!(refused.to_string().contains(&refusal), "{refused}");
    assert_eq!(b.writes(), Vec::<String>::new(), "a replica writes nothing");
}

/// Two live processes of one identity, as when two instances are given one
/// `SPICE_INSTANCE_ID`: the second takes writing over from the first while the
/// first's lease is live, raising the generation in the head. The lease lasts
/// a minute, so neither a lapse nor a stalled renewal hands the second the
/// lease within `insert_once_writer`'s 15 s deadline, and the first, which
/// does not renew again within the test, still believes it writes: its write
/// is refused by the head's generation, and commits nothing. That the first
/// then stands by rather than take the lease back is checked, renewal by
/// renewal, by the `unit` tests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_live_processes_of_one_identity_never_both_commit() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let lease = Duration::from_secs(60);
    let first = Instance::start(&objects, "a", lease).await;
    let data_url = first.create().await;
    first
        .insert(1, 100)
        .await
        .expect("the first process writes");
    let first_generation = first.head_generation(&objects).await;

    let second = Instance::start(&objects, "a", lease).await;
    second.insert_once_writer(&data_url, 101, 200).await;
    let taken_at = second.head_generation(&objects).await;
    assert!(
        taken_at > first_generation,
        "the takeover raises the head's generation: {taken_at} after {first_generation}"
    );
    first
        .insert(1_000, 1_000)
        .await
        .expect_err("the first process is fenced");
    second
        .insert(201, 300)
        .await
        .expect("the second process still writes");
    assert_eq!(second.count_and_sum().await, expected(1..=300));
    assert_eq!(
        second.head_generation(&objects).await,
        taken_at,
        "the fenced process did not take the head back"
    );
}

/// A restarted instance, with the same identity, takes its previous run's
/// lease over at once, raising the head's generation, and writes on from every
/// committed row (#17298). The lease lasts a minute, so waiting for it to
/// lapse would fail `insert_once_writer`'s 15 s deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_instance_takes_over_at_once_from_the_previous_run() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let lease = Duration::from_secs(60);
    let old = Instance::start(&objects, "a", lease).await;
    let data_url = old.create().await;
    old.insert(1, 100).await.expect("the first run writes");
    let previous_generation = old.head_generation(&objects).await;

    drop(old);
    let new = Instance::start(&objects, "a", lease).await;
    new.insert_once_writer(&data_url, 101, 200).await;
    assert!(new.head_generation(&objects).await > previous_generation);
    assert_eq!(new.count_and_sum().await, expected(1..=200));
}

/// A restarted instance takes over at once when the previous run released the
/// lease; waiting it out would fail this test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_instance_takes_over_at_once_after_a_clean_release() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let lease = Duration::from_secs(60);
    let old = Instance::start(&objects, "a", lease).await;
    let data_url = old.create().await;
    old.insert(1, 100).await.expect("the first run writes");
    old.catalog
        .shutdown()
        .await
        .expect("release the writer lease");

    let new = Instance::start(&objects, "a", lease).await;
    let waited = new.insert_once_writer(&data_url, 101, 200).await;
    assert!(waited < Duration::from_secs(5), "took {waited:?}");
    assert_eq!(new.count_and_sum().await, expected(1..=200));
}

/// A writer that stops renewing (a crash) is replaced once its lease lapses:
/// the replica takes over, its table opened before that refuses writes, and
/// once reopened it writes on from every committed row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_takes_over_when_the_writer_stops() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    let data_url = a.create().await;
    a.insert(1, 100).await.expect("A writes");
    let b = Instance::start(&objects, "b", LEASE).await;
    b.open_table(&data_url).await;
    assert_eq!(b.count_and_sum().await, expected(1..=100));
    // A table B opened as a replica, kept past the takeover.
    let before_takeover = b
        .builder(&data_url)
        .open(TABLE)
        .await
        .expect("open the table");
    b.ctx
        .register_table("before_takeover", Arc::new(before_takeover))
        .expect("register");

    drop(a);
    let waited = b.insert_once_writer(&data_url, 101, 200).await;
    assert!(
        waited >= LEASE / 2,
        "B wrote {waited:?} after A stopped, before A's lease could lapse"
    );
    assert_eq!(b.count_and_sum().await, expected(1..=200));

    // Seeded before B wrote the dataset, it would reuse sequence numbers and
    // miss A's keys: it refuses until it is opened again.
    let refused = b
        .ctx
        .sql("INSERT INTO before_takeover VALUES (1000, 10000)")
        .await
        .expect("plan")
        .collect()
        .await
        .expect_err("a table opened before the takeover does not write");
    assert!(
        refused
            .to_string()
            .contains("accepts no change from this table"),
        "{refused}"
    );
    let before_takeover = b
        .ctx
        .table_provider("before_takeover")
        .await
        .expect("the table opened before the takeover");
    assert!(
        !before_takeover
            .downcast_ref::<CayenneTableProvider>()
            .expect("a Cayenne table")
            .refused_until_renewal(&refused),
        "a table opened before a takeover reloads rather than takes the write again"
    );
    assert_eq!(b.count_and_sum().await, expected(1..=200));
}

/// Writing passes from A to B and back to A, each time to an instance that
/// serves every row the previous writer committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writing_passes_back_and_forth() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    let data_url = a.create().await;
    a.insert(1, 100).await.expect("A writes");

    let b = Instance::start(&objects, "b", LEASE).await;
    drop(a);
    b.insert_once_writer(&data_url, 101, 200).await;
    assert_eq!(b.count_and_sum().await, expected(1..=200));

    let a = Instance::start(&objects, "a", LEASE).await;
    a.open_table(&data_url).await;
    assert_eq!(a.count_and_sum().await, expected(1..=200), "A follows B");
    drop(b);
    a.insert_once_writer(&data_url, 201, 300).await;
    assert_eq!(a.count_and_sum().await, expected(1..=300));
}

/// A graceful shutdown hands the lease back, so a replica takes over well
/// before the lease would have lapsed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graceful_shutdown_hands_over_before_the_lease_lapses() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let lease = Duration::from_secs(6);
    let a = Instance::start(&objects, "a", lease).await;
    let data_url = a.create().await;
    a.insert(1, 100).await.expect("A writes");
    let b = Instance::start(&objects, "b", lease).await;
    b.open_table(&data_url).await;

    a.catalog.shutdown().await.expect("A shuts down");
    drop(a);
    let waited = b.insert_once_writer(&data_url, 101, 200).await;
    assert!(
        waited < lease,
        "B took over {waited:?} after A handed the lease back, no sooner than a lapse"
    );
    assert_eq!(b.count_and_sum().await, expected(1..=200));
}

/// A writer that can no longer renew its lease stops writing data once the
/// lease could have lapsed, before another instance can take over: it deletes
/// nothing its successor commits. Here A still reaches the data and the log
/// but not its lease object, as on a partial network failure; B takes over and
/// commits rows A never read. A's orphan sweep, which deletes what A's own
/// state does not name, must not remove B's files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_that_cannot_renew_its_lease_deletes_nothing_its_successor_commits() {
    // One clock for the location, which both instances' requests reach.
    let clock = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let objects: Arc<dyn ObjectStore> = Arc::clone(&clock) as Arc<dyn ObjectStore>;
    let a = Instance::start(&objects, "a", LEASE).await;
    let a_table = Arc::new(
        a.builder(&a.data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: a.data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table"),
    );
    a.ctx
        .register_table(
            TABLE,
            Arc::clone(&a_table) as Arc<dyn datafusion::datasource::TableProvider>,
        )
        .expect("register");
    let data_url = a.data_url.clone();
    a.insert(1, 100).await.expect("A writes");

    let b = Instance::start(&objects, "b", LEASE).await;
    b.open_table(&data_url).await;
    assert_eq!(b.count_and_sum().await, expected(1..=100));

    // A's lease requests fail from now on; everything else still reaches the store.
    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    b.insert_once_writer(&data_url, 101, 200).await;
    assert_eq!(b.count_and_sum().await, expected(1..=200), "B took over");

    // Two hours pass on the store's clock, and B commits again: B's first
    // files are past the orphan sweep's age floor.
    clock.advance_clock(Duration::from_hours(2));
    b.insert(201, 300).await.expect("B writes again");
    assert_eq!(b.count_and_sum().await, expected(1..=300));
    let swept = a_table.sweep_orphan_files_now().await;
    eprintln!("A's orphan sweep: {swept:?}");

    assert_eq!(
        b.count_and_sum().await,
        expected(1..=300),
        "B still reads every row it committed after A's sweep"
    );
    // Every data file B uploaded is still in the store: B committed each one
    // in an acknowledged insert (none of them was retired since).
    let b_files: Vec<Path> = b
        .requests
        .log()
        .iter()
        .filter(|request| uploaded_data_file(request))
        .map(|request| request.path.clone())
        .collect();
    assert_ne!(b_files, Vec::<Path>::new(), "B uploaded data files");
    for path in b_files {
        assert!(
            objects.head(&path).await.is_ok(),
            "B's committed data file {path} is gone from the store"
        );
    }
    let deletes: Vec<String> = a
        .requests
        .log()
        .into_iter()
        .filter(|request| request.op == Op::Delete && request.path.as_ref().contains("/data/"))
        .map(|request| format!("{:?} {}", request.op, request.path))
        .collect();
    assert_eq!(
        deletes,
        Vec::<String>::new(),
        "A deletes no data once its lease could have lapsed"
    );
}

/// A writer whose lease requests fail stops writing at the lease's deadline,
/// and writes again, from the same table, once a renewal succeeds while no
/// other instance has taken over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_whose_lease_requests_recover_writes_again() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    a.create().await;
    a.insert(1, 100).await.expect("A writes");

    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    tokio::time::sleep(LEASE * 2).await;
    let refused = a
        .insert(101, 200)
        .await
        .expect_err("past its lease's deadline, A sends no write");
    assert!(
        refused.to_string().contains("writer lease is late"),
        "{refused}"
    );

    a.requests.clear_rules();
    let deadline = Instant::now() + LEASE * 10;
    loop {
        match a.insert(101, 200).await {
            Ok(()) => break,
            Err(error) => {
                assert!(Instant::now() < deadline, "A never wrote again: {error}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    assert_eq!(a.count_and_sum().await, expected(1..=200));
}

/// A renewal that lands late, at the generation A already holds, refuses
/// writes only until it lands and never tells the runtime A stopped writing,
/// which would reload the dataset (#17390).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_renewal_at_the_same_generation_is_not_a_change_of_writer() {
    // Longer than `LEASE`, so the stop is published well after the reads
    // resume: a renewal held from its start has a deadline at most 2.75 s
    // later, and the publication comes a lease duration after that.
    let lease = Duration::from_secs(3);
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", lease).await;
    a.create().await;
    a.insert(1, 100).await.expect("A writes");

    let mut writes = a
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .and_then(|catalog| catalog.writer_watch(TABLE))
        .expect("the dataset has a writer watch");
    assert!(*writes.borrow_and_update(), "A writes the dataset");
    let stopped = tokio::spawn(async move {
        while writes.changed().await.is_ok() {
            if !*writes.borrow_and_update() {
                return true;
            }
        }
        false
    });

    // The renewal's read of the lease waits, so the renewal is late, not failed.
    a.requests
        .gate_reads(|path| path.as_ref().ends_with("/leases/writer.json"));
    tokio::time::timeout(lease * 2, a.requests.wait_gated(1))
        .await
        .expect("a renewal reads the lease");
    tokio::time::sleep(lease).await;
    let refused = a
        .insert(101, 200)
        .await
        .expect_err("past its lease's deadline, A sends no write");
    let message = refused.to_string();
    assert!(message.contains("writer lease is late"), "{message}");
    assert!(!message.contains("another Spice instance"), "{message}");
    let table = a.ctx.table_provider(TABLE).await.expect("A's table");
    let table = table
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");
    assert!(
        table.refused_until_renewal(&refused),
        "a write the late renewal refused is sent again"
    );

    a.requests.open_reads();
    let deadline = Instant::now() + lease;
    loop {
        match a.insert(101, 200).await {
            Ok(()) => break,
            Err(error) => {
                assert!(Instant::now() < deadline, "A never wrote again: {error}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    assert_eq!(a.count_and_sum().await, expected(1..=200));
    assert!(
        table.refused_until_renewal(&refused),
        "the refusal is told apart after the renewal lands too"
    );
    stopped.abort();
    assert!(
        !stopped.await.unwrap_or(false),
        "a late renewal at the same generation is not a change of writer"
    );
}

/// A query while a late renewal holds A's writes back reads the dataset head
/// as a replica's would. Once the renewal lands, the rows A inlines are served
/// and flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_writes_after_a_late_renewal_are_served() {
    let lease = Duration::from_secs(3);
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", lease).await;
    a.create_with(VortexConfig::default()).await;
    a.insert(1, 100).await.expect("A writes");
    let provider = a.ctx.table_provider(TABLE).await.expect("A's table");
    let table = provider
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");

    a.requests
        .gate_reads(|path| path.as_ref().ends_with("/leases/writer.json"));
    tokio::time::timeout(lease * 2, a.requests.wait_gated(1))
        .await
        .expect("a renewal reads the lease");
    tokio::time::sleep(lease).await;
    let refused = a
        .insert(101, 200)
        .await
        .expect_err("past its lease's deadline, A sends no write");
    assert!(table.refused_until_renewal(&refused), "{refused}");
    assert_eq!(a.count_and_sum().await, expected(1..=100));

    a.requests.open_reads();
    let deadline = Instant::now() + lease;
    while let Err(error) = table.ensure_writes_allowed() {
        assert!(Instant::now() < deadline, "A never wrote again: {error}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    a.insert(101, 200).await.expect("A writes again");
    assert_eq!(a.count_and_sum().await, expected(1..=200));

    assert_eq!(
        table.checkpoint_inlined_data().await.expect("flush"),
        200,
        "the flush takes every inlined row"
    );
    let inlined = a
        .catalog
        .get_inlined_data_stats(table.table_id())
        .await
        .expect("inline stats");
    assert_eq!(inlined.record_count, 0);
    assert_eq!(a.count_and_sum().await, expected(1..=200));
}

/// A writer table that follows the dataset head reloads what it caches from
/// the catalog. The rows it writes after that are served and flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_after_a_writer_follows_the_head_are_served() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    a.create_with(VortexConfig::default()).await;
    a.insert(1, 100).await.expect("A writes");
    let provider = a.ctx.table_provider(TABLE).await.expect("A's table");
    let table = provider
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");

    table
        .follow_committed_revision()
        .await
        .expect("A follows the head");
    assert_eq!(a.count_and_sum().await, expected(1..=100));
    a.insert(101, 200).await.expect("A writes again");
    assert_eq!(a.count_and_sum().await, expected(1..=200));
    assert_eq!(
        table.checkpoint_inlined_data().await.expect("flush"),
        200,
        "the flush takes every inlined row"
    );
}

/// A writer table can follow the dataset head after a write has buffered its
/// rows and before they commit. They are served once they have.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_committed_after_the_writer_follows_the_head_is_served() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", Duration::from_secs(120)).await;
    a.create_with(VortexConfig {
        inline_max_rows: 1_000,
        ..VortexConfig::default()
    })
    .await;
    a.insert(1, 100).await.expect("A writes inline");
    let provider = a.ctx.table_provider(TABLE).await.expect("A's table");
    let table = provider
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");
    table
        .follow_committed_revision()
        .await
        .expect("A follows the head");
    assert_eq!(a.count_and_sum().await, expected(1..=100));
    // Reserves the sequence numbers the write below takes one of.
    a.insert(101, 5_100).await.expect("A writes files");
    assert_eq!(a.count_and_sum().await, expected(1..=5_100));

    let (buffered, after_commit) =
        cayenne::catalog::with_same_record_commits(a.insert(5_101, 5_200)).await;
    buffered.expect("A buffers rows");
    table
        .follow_committed_revision()
        .await
        .expect("A follows the head");
    after_commit
        .commit_pending_for(a.catalog.as_ref(), table.table_id())
        .await
        .expect("commit");
    after_commit.publish().await;
    after_commit.run().await;
    assert_eq!(a.count_and_sum().await, expected(1..=5_200));
}

/// Every row `instance` serves, in order.
async fn served_rows(instance: &Instance) -> Vec<(Option<i64>, Option<i64>)> {
    replica_lookup_rows(
        instance,
        &format!("SELECT id, v FROM {TABLE} ORDER BY id, v"),
    )
    .await
}

/// A replica decodes the entries a followed commit added or rewrote into the
/// inline view it holds, not every waiting row again, and serves the writer's
/// rows after a flush, a delete, an overwrite, a checkpoint of the log and a
/// change of writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_decodes_only_the_inline_rows_a_followed_append_added() {
    let lease = Duration::from_secs(120);
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", lease).await;
    let data_url = a.create_with(VortexConfig::default()).await;
    a.insert(1, 100).await.expect("A writes");
    let written = a.ctx.table_provider(TABLE).await.expect("A's table");
    let written = written
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");
    let b = Instance::start(&objects, "b", lease).await;
    b.open_table(&data_url).await;
    let followed = b.ctx.table_provider(TABLE).await.expect("B's table");
    let followed = followed
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");
    followed.set_replica_view_lag(Duration::ZERO);

    let mut next = 101;
    // `step` rewrote or added `entries` waiting entries, where that is given,
    // and only those are decoded. Each append adds one.
    let mut appends_after = async |step: &str, entries: Option<u64>, writer: &Instance| {
        let before = followed.inline_entries_decoded();
        assert_eq!(served_rows(&b).await, served_rows(writer).await, "{step}");
        let decoded = followed.inline_entries_decoded() - before;
        assert_eq!(decoded, entries.unwrap_or(decoded), "decoded after {step}");
        for append in 0..4 {
            writer.insert(next, next + 9).await.expect("append");
            next += 10;
            let before = followed.inline_entries_decoded();
            assert_eq!(
                served_rows(&b).await,
                served_rows(writer).await,
                "append {append} after {step}"
            );
            let decoded = followed.inline_entries_decoded() - before;
            assert_eq!(decoded, 1, "decoded for append {append} after {step}");
        }
    };

    appends_after("the open", None, &a).await;
    let flushed = written.checkpoint_inlined_data().await.expect("flush");
    assert!(flushed > 0, "the flush takes the waiting rows");
    appends_after("a flush", Some(0), &a).await;
    for (step, id, entries) in [
        ("a delete of a waiting row", 145, 1),
        ("a delete of a flushed row", 5, 0),
    ] {
        a.ctx
            .sql(&format!("DELETE FROM {TABLE} WHERE id = {id}"))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("delete");
        appends_after(step, Some(entries), &a).await;
    }
    a.overwrite(1, 50).await.expect("overwrite");
    appends_after("an overwrite", None, &a).await;
    for id in 10_000..10_080 {
        a.insert(id, id).await.expect("a commit B does not follow");
    }
    appends_after("a checkpoint of the log past the replica", None, &a).await;

    a.catalog.shutdown().await.expect("A shuts down");
    let c = Instance::start(&objects, "c", lease).await;
    c.insert_once_writer(&data_url, 20_000, 20_009).await;
    appends_after("a change of writer", None, &c).await;
}

/// An entry can be committed after one with a higher sequence number. A replica
/// that extends its inline view serves its rows too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_serves_an_inline_entry_committed_below_the_last_one() {
    let lease = Duration::from_secs(120);
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", lease).await;
    let data_url = a.create_with(VortexConfig::default()).await;
    a.insert(1, 10).await.expect("A writes");
    let b = Instance::start(&objects, "b", lease).await;
    b.open_table(&data_url).await;
    let provider = b.ctx.table_provider(TABLE).await.expect("B's table");
    let followed = provider
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");
    followed.set_replica_view_lag(Duration::ZERO);
    for first in [11, 21] {
        a.insert(first, first + 9).await.expect("A writes");
        assert_eq!(b.count_and_sum().await, expected(1..=first + 9));
    }

    let waiting = a
        .catalog
        .get_inlined_data(followed.table_id())
        .await
        .expect("the waiting entries");
    let first = waiting.first().expect("an entry").clone();
    a.catalog
        .add_inlined_data(InlinedData {
            inlined_id: "late".to_string(),
            ..first
        })
        .await
        .expect("commit an entry below the last one");
    let before = followed.inline_entries_decoded();
    let (rows, sum) = expected(1..=30);
    let (late_rows, late_sum) = expected(1..=10);
    assert_eq!(b.count_and_sum().await, (rows + late_rows, sum + late_sum));
    assert_eq!(followed.inline_entries_decoded() - before, 1);
}

/// Batches sent to a streaming insert, one at a time, as a long-lived client
/// stream (an ADBC bulk ingest) sends them.
#[derive(Debug)]
struct Feed {
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches:
        std::sync::Mutex<Option<tokio::sync::mpsc::Receiver<arrow::record_batch::RecordBatch>>>,
}

impl datafusion::physical_plan::streaming::PartitionStream for Feed {
    fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef {
        &self.schema
    }

    fn execute(
        &self,
        _ctx: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::physical_plan::SendableRecordBatchStream {
        let batches = self
            .batches
            .lock()
            .expect("feed lock")
            .take()
            .expect("the feed is read once");
        let stream = futures::stream::unfold(batches, |mut batches| async move {
            batches.recv().await.map(|batch| (Ok(batch), batches))
        });
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            ),
        )
    }
}

/// Rows `first..=last` with `v = id * 10`.
fn rows(first: i64, last: i64) -> arrow::record_batch::RecordBatch {
    let ids: Vec<i64> = (first..=last).collect();
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    arrow::record_batch::RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("batch")
}

/// A streaming insert on A, publishing in segments, whose first segment
/// (rows 101..=110, after the stored 1..=100) is published while the stream
/// stays open: the instance, the table's location, the sender of further
/// batches, and the running insert.
async fn a_stream_with_one_published_segment(
    objects: &Arc<dyn ObjectStore>,
) -> (
    Instance,
    String,
    tokio::sync::mpsc::Sender<arrow::record_batch::RecordBatch>,
    tokio::task::JoinHandle<datafusion::error::Result<Vec<arrow::record_batch::RecordBatch>>>,
) {
    let a = Instance::start(objects, "a", LEASE).await;
    let a_table = Arc::new(
        a.builder(&a.data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: a.data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    stream_publish_interval_ms: 100,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table"),
    );
    a.ctx
        .register_table(
            TABLE,
            Arc::clone(&a_table) as Arc<dyn datafusion::datasource::TableProvider>,
        )
        .expect("register");
    let data_url = a.data_url.clone();
    // A stored row, so the stream below publishes in segments.
    a.insert(1, 100).await.expect("A writes");

    let (send, batches) = tokio::sync::mpsc::channel(1);
    let feed = Arc::new(Feed {
        schema: schema(),
        batches: std::sync::Mutex::new(Some(batches)),
    });
    let input = Arc::new(
        datafusion::physical_plan::streaming::StreamingTableExec::try_new(
            schema(),
            vec![feed as Arc<dyn datafusion::physical_plan::streaming::PartitionStream>],
            None,
            Vec::new(),
            false,
            None,
        )
        .expect("input"),
    );
    let state = a.ctx.state();
    let insert = datafusion::datasource::TableProvider::insert_into(
        a_table.as_ref(),
        &state,
        input,
        datafusion::logical_expr::dml::InsertOp::Append,
    )
    .await
    .expect("A plans the insert while it writes the dataset");
    let task_ctx = a.ctx.task_ctx();
    let streaming =
        tokio::spawn(async move { datafusion::physical_plan::collect(insert, task_ctx).await });

    send.send(rows(101, 110)).await.expect("send");
    let deadline = Instant::now() + Duration::from_secs(15);
    while a.count_and_sum().await != expected(1..=110) {
        assert!(
            Instant::now() < deadline,
            "the first segment was never published"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (a, data_url, send, streaming)
}

/// A streaming insert publishes its rows in segments. When another instance
/// takes the dataset over after one segment is published, the next segment is
/// refused, and the refusal does not claim that nothing changed: the published
/// segment stays, and the writer serves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streaming_insert_taken_over_after_a_segment_does_not_claim_nothing_changed() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (a, data_url, send, streaming) = a_stream_with_one_published_segment(&objects).await;
    let b = Instance::start(&objects, "b", LEASE).await;
    b.open_table(&data_url).await;
    assert_eq!(b.count_and_sum().await, expected(1..=110));

    // B takes the dataset over while A's lease requests fail, and A then
    // learns that B writes it.
    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    b.insert_once_writer(&data_url, 201, 300).await;
    a.requests.clear_rules();
    let deadline = Instant::now() + LEASE * 10;
    while a.named_writer().as_deref() != Some("b") {
        assert!(Instant::now() < deadline, "A never learned that B writes");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The next segment is refused.
    send.send(rows(111, 120)).await.expect("send");
    drop(send);
    let refused = streaming
        .await
        .expect("join")
        .expect_err("A writes no segment once B writes the dataset")
        .to_string();
    assert!(
        !refused.contains("nothing was changed"),
        "the refusal claims nothing changed, but a segment was published: {refused}"
    );
    assert!(
        refused.contains(&runtime_status::write_stopped_off_writer_message(
            TABLE,
            Some("b")
        )),
        "{refused}"
    );
    assert_eq!(
        b.count_and_sum().await,
        expected((1..=110).chain(201..=300)),
        "the published segment stays, and nothing of the refused one"
    );
}

/// A streaming insert whose writer cannot renew its lease after one segment is
/// published stops at the lease's deadline, while no other instance is named
/// the writer. The refusal says the published segment stays and does not ask
/// for the write to be retried, which would store that segment twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streaming_insert_stopped_at_its_lease_deadline_does_not_ask_for_a_retry() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (a, _data_url, send, streaming) = a_stream_with_one_published_segment(&objects).await;

    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    tokio::time::sleep(LEASE * 2).await;
    assert_eq!(
        a.named_writer().as_deref(),
        Some("a"),
        "no other writer is named"
    );

    send.send(rows(111, 120)).await.expect("send");
    drop(send);
    let refused = streaming
        .await
        .expect("join")
        .expect_err("past its lease's deadline, A writes no segment")
        .to_string();
    a.requests.clear_rules();
    assert!(
        !refused.contains("Retry the change") && !refused.contains("nothing was changed"),
        "the refusal asks for a retry or claims nothing changed, but a segment was published: {refused}"
    );
    assert!(
        refused.contains(&runtime_status::write_stopped_unconfirmed_writer_message(
            TABLE
        )),
        "{refused}"
    );
    assert_eq!(
        a.count_and_sum().await,
        expected(1..=110),
        "the published segment stays, and nothing of the refused one"
    );
}

/// An UPDATE planned while A writes the dataset and run after B takes it over
/// is refused by its reread of the rows under the table's write lock. That
/// refusal comes while the write runs, after a dual-write has changed its
/// source, so it does not claim nothing changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_run_after_a_takeover_does_not_claim_nothing_changed() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    let data_url = a.create().await;
    a.insert(1, 100).await.expect("A writes");
    let b = Instance::start(&objects, "b", LEASE).await;
    b.open_table(&data_url).await;

    let table = a.ctx.table_provider(TABLE).await.expect("A's table");
    let update = table
        .update(
            &a.ctx.state(),
            vec![("v".to_string(), datafusion::prelude::lit(0_i64))],
            vec![datafusion::prelude::col("id").eq(datafusion::prelude::lit(1_i64))],
        )
        .await
        .expect("A plans the update while it writes the dataset");

    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    b.insert_once_writer(&data_url, 201, 300).await;
    a.requests.clear_rules();
    let deadline = Instant::now() + LEASE * 10;
    while a.named_writer().as_deref() != Some("b") {
        assert!(Instant::now() < deadline, "A never learned that B writes");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let refused = datafusion::physical_plan::collect(update, a.ctx.task_ctx())
        .await
        .expect_err("A updates nothing once B writes the dataset")
        .to_string();
    assert!(
        !refused.contains("nothing was changed"),
        "a refusal while the write runs claims nothing changed: {refused}"
    );
    assert!(
        refused.contains(&runtime_status::write_stopped_off_writer_message(
            TABLE,
            Some("b")
        )),
        "{refused}"
    );
    assert_eq!(
        b.count_and_sum().await,
        expected((1..=100).chain(201..=300)),
        "the refused update changed nothing in the acceleration"
    );
}

/// A delete that empties one file and keeps rows of another commits the first
/// file's removal and a deletion vector for the second together. Here its
/// commit is held in the network while B takes the dataset over and deletes
/// `b_deletes` itself; A's commit then reaches a head B moved, so it never
/// lands. A does not acknowledge it, and refuses queries until it reloads from
/// what committed, after which it serves what B serves (`b_serves`).
async fn file_removing_delete_fenced_by_a_takeover(
    b_deletes: &str,
    b_serves: impl Iterator<Item = i64> + Clone,
) {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    let table = a
        .builder(&a.data_url)
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: a.data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                // Each insert stays its own file.
                compaction_trigger_files: 1_000,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    a.ctx
        .register_table(TABLE, Arc::new(table))
        .expect("register");
    let data_url = a.data_url.clone();
    for first in [1, 11, 21] {
        a.insert(first, first + 9).await.expect("A writes a file");
    }
    let b = Instance::start(&objects, "b", LEASE).await;
    b.open_table(&data_url).await;
    assert_eq!(b.count_and_sum().await, expected(1..=30));

    let mut reopens = a.native.reopen_watch(TABLE).expect("reopen requests");
    let head = a.native.dataset_log(TABLE).expect("a log").join("head");
    a.requests
        .arm(Op::Cas, move |path: &Path| path == &head, Fault::Stall);
    let ctx = a.ctx.clone();
    let delete = tokio::spawn(async move {
        ctx.sql(&format!("DELETE FROM {TABLE} WHERE id <= 15"))
            .await?
            .collect()
            .await
    });
    let request = tokio::time::timeout(Duration::from_secs(15), a.requests.wait_held(None))
        .await
        .expect("A's delete attempts a head CAS");

    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        b.open_table(&data_url).await;
        let deleted = match b
            .ctx
            .sql(&format!("DELETE FROM {TABLE} WHERE {b_deletes}"))
            .await
        {
            Ok(frame) => frame.collect().await.map(|_| ()),
            Err(error) => Err(error),
        };
        match deleted {
            Ok(()) => break,
            Err(error) => {
                assert!(
                    Instant::now() < deadline,
                    "B never took over; last refusal: {error}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    assert_eq!(b.count_and_sum().await, expected(b_serves.clone()));

    a.requests
        .deliver(request)
        .await
        .expect_err("A's CAS reaches the head B moved");
    a.requests
        .answer(request)
        .expect("A learns its CAS was refused");
    let deleted = tokio::time::timeout(Duration::from_secs(70), delete)
        .await
        .expect("A's delete resolves")
        .expect("A's delete task");
    deleted.expect_err("A's delete, which never landed, is not acknowledged");
    let refused = a
        .ctx
        .sql(&format!("SELECT count(*) FROM {TABLE}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect_err("A refuses queries until it reloads")
        .to_string();
    assert!(
        refused.contains("writes and queries are refused until the dataset reloads"),
        "{refused}"
    );
    tokio::time::timeout(Duration::from_secs(30), reopens.changed())
        .await
        .expect("A asks to reload")
        .expect("the log is open");
    a.open_table(&data_url).await;
    assert_eq!(a.count_and_sum().await, expected(b_serves.clone()));
    assert_eq!(b.count_and_sum().await, expected(b_serves));
}

/// B removes the file A's delete removes, so the state A's catalog reloads no
/// longer names it either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_removing_delete_fenced_by_a_takeover_that_removed_its_file_is_not_acknowledged() {
    file_removing_delete_fenced_by_a_takeover("id <= 10", 11..=30).await;
}

/// B removes another file, so the state A's catalog reloads differs from what
/// A's table holds in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_removing_delete_fenced_by_a_takeover_that_removed_another_file_is_not_acknowledged()
{
    file_removing_delete_fenced_by_a_takeover("id > 20", 1..=20).await;
}

/// `orders` from one `from`, at the server `host` names.
fn defined_at(app: &str, host: &str) -> cayenne::DatasetDefinition {
    cayenne::DatasetDefinition::new(app)
        .with_setting("from", "postgres:public.orders")
        .with_connection([("pg_connection_string", host, true)])
}

/// The dataset's own writer lease object, not the registry's.
fn dataset_lease(path: &Path) -> bool {
    path.as_ref().contains("/datasets/") && path.as_ref().ends_with("leases/writer.json")
}

/// An instance whose Spicepod defines the dataset differently is refused its
/// copy, and never becomes its writer: not even when the lease request that
/// takes the copy over, once its writer stopped, was in flight while it was
/// refused. It hands that lease back, so the next instance that matches the
/// copy writes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_instance_refused_its_copy_hands_back_a_lease_it_won_meanwhile() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    a.load_defined(Some(defined_at("shop", "db-a")))
        .await
        .expect("A creates the copy");
    let b = Instance::start(&objects, "b", LEASE).await;
    assert!(!b.writes_dataset(), "B opens the copy as a replica");

    // A stops without handing its lease back. Once it lapses, B's request to
    // take the dataset over is held before it reaches the store.
    b.requests.arm(Op::Cas, dataset_lease, Fault::Hold);
    drop(a);
    let held = b.requests.wait_held(None).await;

    let error = b
        .load_defined(Some(defined_at("store", "db-b")))
        .await
        .expect_err("another definition is refused");
    assert!(
        error.contains(
            "was built from a different definition (one of the secret settings `pg_connection_string` changed)"
        ),
        "{error}"
    );
    assert!(
        !error.contains("db-a") && !error.contains("db-b"),
        "{error}"
    );

    // The takeover lands, and B learns it holds the lease.
    b.requests.deliver(held).await.expect("the takeover lands");
    b.requests.respond(held).expect("B reads its answer");
    let deadline = Instant::now() + LEASE * 2;
    while Instant::now() < deadline {
        assert!(
            !b.writes_dataset(),
            "B became the writer of a copy it does not serve"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // An instance with the copy's definition writes it.
    let c = Instance::start(&objects, "c", LEASE).await;
    c.load_defined(Some(defined_at("shop", "db-a")))
        .await
        .expect("C serves the copy");
    c.insert_once_writer(&c.data_url.clone(), 1, 10).await;
    assert_eq!(c.count_and_sum().await, expected(1..=10));
}

/// The writer an instance's status names stops being this instance once it is
/// refused its copy and hands the writer lease back: it no longer writes the
/// dataset, and no later renewal of the declined lease refreshes the name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_instance_refused_its_copy_stops_naming_itself_the_writer() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    a.load_defined(Some(defined_at("shop", "db-a")))
        .await
        .expect("A creates the copy");
    assert!(a.writes_dataset(), "A writes the copy it created");
    assert_eq!(a.named_writer().as_deref(), Some("a"));

    a.load_defined(Some(defined_at("store", "db-b")))
        .await
        .expect_err("another definition is refused");
    assert!(
        !a.writes_dataset(),
        "A no longer writes a copy it does not serve"
    );
    let deadline = Instant::now() + LEASE * 2;
    while Instant::now() < deadline {
        assert_ne!(
            a.named_writer().as_deref(),
            Some("a"),
            "A's status still names it the writer after it handed the lease back"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A copy built with no definition (as by DDL) says nothing about its source,
/// so a dataset a Spicepod defines is refused it rather than serve its rows:
/// both the instance that writes it and a replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_with_no_recorded_definition_is_refused() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    a.load_defined(None)
        .await
        .expect("A creates a copy with no definition");
    let b = Instance::start(&objects, "b", LEASE).await;
    for (instance, name) in [(&b, "the replica"), (&a, "the writer")] {
        let error = instance
            .load_defined(Some(defined_at("store", "db-b")))
            .await
            .expect_err("a copy with no definition is refused");
        assert!(
            error
                .contains("was built from a different definition (the copy records no definition)"),
            "{name}: {error}"
        );
    }
}

/// The same takeover, but A's own clock stood still while B wrote for two
/// hours of store time, as a suspended VM's or a sleeping laptop's monotonic
/// clock does: on A's clock its lease has not lapsed, so its write gate is
/// still open. A's orphan sweep, which judges unnamed from A's view of the
/// table, predates every commit of B; that judgment alone must delete nothing.
/// The sweep retires through A's fenced log, which refuses it, and A's
/// retirement sweep deletes only what a commit retired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_whose_clock_stood_still_deletes_nothing_its_successor_commits() {
    let clock = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let objects: Arc<dyn ObjectStore> = Arc::clone(&clock) as Arc<dyn ObjectStore>;
    let a = Instance::start(&objects, "a", LEASE).await;
    let a_table = Arc::new(
        a.builder(&a.data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: a.data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table"),
    );
    a.ctx
        .register_table(
            TABLE,
            Arc::clone(&a_table) as Arc<dyn datafusion::datasource::TableProvider>,
        )
        .expect("register");
    let data_url = a.data_url.clone();
    a.insert(1, 100).await.expect("A writes");
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;

    let b = Instance::start(&objects, "b", LEASE).await;
    b.open_table(&data_url).await;
    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    b.insert_once_writer(&data_url, 101, 200).await;
    clock.advance_clock(Duration::from_hours(2));
    b.insert(201, 300).await.expect("B writes again");
    assert_eq!(b.count_and_sum().await, expected(1..=300), "B took over");

    // A resumes: on its own clock its lease's deadline is still ahead, and
    // the task that suspends its writes at that deadline has not fired.
    let gate = a.catalog.data_write_gate(&table_id);
    gate.hold_until_boot_ns(u64::MAX);
    gate.set(true);
    assert!(gate.allows(), "A's write gate is open, as its clock says");

    let swept = a_table
        .sweep_orphan_files_now()
        .await
        .expect_err("A's orphan sweep is refused after the takeover");
    assert!(
        swept
            .to_string()
            .contains("is now written by another instance"),
        "{swept}"
    );
    a_table.reclaim_retired_snapshots_now().await;

    let mut missing = Vec::new();
    let mut checked = 0;
    for request in b.requests.log() {
        if uploaded_data_file(&request) {
            checked += 1;
            if objects.head(&request.path).await.is_err() {
                missing.push(request.path.to_string());
            }
        }
    }
    assert_ne!(checked, 0, "B uploaded data files");
    assert_eq!(
        missing,
        Vec::<String>::new(),
        "B's committed data files are all still stored"
    );
    // A third instance, with nothing cached, reads every row B committed.
    let c = Instance::start(&objects, "c", LEASE).await;
    c.open_table(&data_url).await;
    let rows = c
        .ctx
        .sql(&format!(
            "SELECT count(*), coalesce(sum(v), 0) FROM (SELECT id, v FROM {TABLE} WHERE v >= 0)"
        ))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("a fresh instance reads every committed file");
    let value = |column: usize| {
        rows[0]
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64")
            .value(0)
    };
    assert_eq!((value(0), value(1)), expected(1..=300));
}

/// The same stood-still clock, with an upload a stopped write of A's left
/// unfinished. A's write gate is open, as its clock says, but B's takeover has
/// published: A's sweep aborts no upload, since one under the table could be
/// B's write in flight. B, which writes the table, aborts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_writer_aborts_unfinished_uploads_after_a_takeover() {
    let clock = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let objects: Arc<dyn ObjectStore> = Arc::clone(&clock) as Arc<dyn ObjectStore>;
    let uploads = Arc::new(RecordedUploads::default());
    let a = Instance::start_with_uploads(&objects, "a", LEASE, Some(Arc::clone(&uploads))).await;
    let a_table = Arc::new(
        a.builder(&a.data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: a.data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table"),
    );
    a.ctx
        .register_table(
            TABLE,
            Arc::clone(&a_table) as Arc<dyn datafusion::datasource::TableProvider>,
        )
        .expect("register");
    let data_url = a.data_url.clone();
    a.insert(1, 100).await.expect("A writes");
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;

    let committed: Vec<Path> = objects
        .list(None)
        .map_ok(|meta| meta.location)
        .try_filter(|location| std::future::ready(location.as_ref().ends_with(".vortex")))
        .try_collect()
        .await
        .expect("list");
    let directory = committed
        .first()
        .expect("A's data file")
        .as_ref()
        .rsplit_once('/')
        .expect("a directory")
        .0
        .to_string();

    let b = Instance::start_with_uploads(&objects, "b", LEASE, Some(Arc::clone(&uploads))).await;
    b.open_table(&data_url).await;
    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    b.insert_once_writer(&data_url, 101, 200).await;
    clock.advance_clock(Duration::from_hours(2));
    b.insert(201, 300).await.expect("B writes again");

    // Beside A's committed data file: an upload a write of A's began and never
    // finished, dated by the store's latest write, so only a sweep with no age
    // floor aborts it.
    let latest = objects
        .list(None)
        .map_ok(|meta| meta.last_modified)
        .try_fold(chrono::DateTime::UNIX_EPOCH, |latest, at| {
            std::future::ready(Ok(latest.max(at)))
        })
        .await
        .expect("list");
    let left = Path::from(format!("{directory}/left-unfinished.vortex"));
    uploads
        .listed
        .lock()
        .push(object_store_occ::UnfinishedUpload {
            location: left.clone(),
            upload_id: "left".to_string(),
            initiated: latest,
        });

    let gate = a.catalog.data_write_gate(&table_id);
    gate.hold_until_boot_ns(u64::MAX);
    gate.set(true);
    assert!(gate.allows(), "A's write gate is open, as its clock says");
    a_table.set_orphan_age_floor(Duration::ZERO);
    let lists_before = uploads.lists.load(std::sync::atomic::Ordering::SeqCst);
    let swept = a_table.sweep_orphan_files_now().await;
    // A's sweep got as far as listing, so finding nothing to abort was its
    // decision, not an earlier failure.
    assert_eq!(
        uploads.lists.load(std::sync::atomic::Ordering::SeqCst),
        lists_before + 1,
        "A, its gate open, lists the uploads: {swept:?}"
    );
    assert_eq!(
        *uploads.aborted.lock(),
        Vec::<(String, String)>::new(),
        "A aborts nothing after B's takeover: {swept:?}"
    );

    let b_table = b.ctx.table_provider(TABLE).await.expect("B's table");
    let b_table = b_table
        .downcast_ref::<CayenneTableProvider>()
        .expect("a Cayenne table");
    b_table.set_orphan_age_floor(Duration::ZERO);
    let swept = b_table.sweep_orphan_files_now().await.expect("B sweeps");
    assert_eq!(
        *uploads.aborted.lock(),
        vec![(left.to_string(), "left".to_string())],
        "B, the writer, aborts the upload: {swept:?}"
    );
    assert_eq!(swept.aborted_uploads, 1, "{swept:?}");
    assert_eq!(b.count_and_sum().await, expected(1..=300));
}

/// A writer is taken over in the middle of a sweep, with its deletes still in
/// flight: A retired orphans while it held the lease, and its retirement sweep
/// has sent their deletes, which the network holds. A's lease requests then
/// fail, B takes over and commits for two hours of store time, and only then
/// do A's held deletes land. They remove only what A's committed record
/// retired; A's forget record is refused, so A learns it was fenced and a
/// later orphan sweep of A's retires nothing; and every file A or B committed
/// is still stored, so a fresh instance reads every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_taken_over_mid_sweep_with_deletes_in_flight_deletes_nothing_its_successor_commits()
 {
    let clock = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let objects: Arc<dyn ObjectStore> = Arc::clone(&clock) as Arc<dyn ObjectStore>;
    let a = Instance::start(&objects, "a", LEASE).await;
    let a_table = Arc::new(
        a.builder(&a.data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: a.data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table"),
    );
    a.ctx
        .register_table(
            TABLE,
            Arc::clone(&a_table) as Arc<dyn datafusion::datasource::TableProvider>,
        )
        .expect("register");
    let data_url = a.data_url.clone();
    a.insert(1, 100).await.expect("A writes");
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;

    // Objects no commit names beside A's data file, as a crashed write leaves
    // them, then two hours of store time and a commit that dates the head.
    let table_dir = a
        .requests
        .log()
        .into_iter()
        .find(uploaded_data_file)
        .and_then(|request| {
            request
                .path
                .as_ref()
                .rsplit_once('/')
                .map(|(dir, _)| dir.to_string())
        })
        .expect("A's data file");
    let orphans: Vec<Path> = (0..3)
        .map(|i| {
            Path::from(format!(
                "{table_dir}/{}_{i:05}.vortex",
                uuid::Uuid::now_v7().simple()
            ))
        })
        .collect();
    for orphan in &orphans {
        objects
            .put(orphan, PutPayload::from_static(b"orphan"))
            .await
            .expect("plant an orphan");
    }
    clock.advance_clock(Duration::from_hours(2));
    a.insert(101, 200).await.expect("A writes again");
    let retired = a_table
        .sweep_orphan_files_now()
        .await
        .expect("A's orphan sweep");
    assert_eq!(
        retired.retired.len(),
        orphans.len(),
        "A retired the orphans: {retired:?}"
    );

    // A's retirement sweep sends their deletes; the first is held in flight,
    // and the rest of its batch waits behind it.
    let is_orphan = {
        let orphans = orphans.clone();
        move |path: &Path| orphans.contains(path)
    };
    a.requests
        .arm(Op::Delete, is_orphan, object_store_sim::fault::Fault::Hold);
    let sweeping = {
        let a_table = Arc::clone(&a_table);
        tokio::spawn(async move { a_table.reclaim_retired_snapshots_now().await })
    };
    let held = tokio::time::timeout(Duration::from_secs(15), a.requests.wait_held(None))
        .await
        .expect("A's delete is held in flight");
    assert!(
        orphans.iter().all(|orphan| clock
            .log()
            .iter()
            .all(|r| r.path != *orphan || r.op != Op::Delete)),
        "no delete has landed yet"
    );

    // B takes over and writes for two hours of store time.
    let b = Instance::start(&objects, "b", LEASE).await;
    b.open_table(&data_url).await;
    let is_lease = |path: &Path| path.as_ref().contains("/leases/");
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests.fail_while(op, is_lease);
    }
    b.insert_once_writer(&data_url, 201, 300).await;
    clock.advance_clock(Duration::from_hours(2));
    b.insert(301, 400).await.expect("B writes again");
    assert_eq!(b.count_and_sum().await, expected(1..=400), "B took over");

    // A's deletes in flight land now.
    a.requests
        .deliver(held)
        .await
        .expect("the held delete lands");
    a.requests.respond(held).expect("A hears it");
    tokio::time::timeout(Duration::from_secs(15), sweeping)
        .await
        .expect("A's retirement sweep finishes")
        .expect("join");

    // The sweep's `ForgetRetired` record, sent once its deletes returned, is
    // refused: A learns it was fenced, even with its lease's deadline ahead on
    // its own clock, and a later orphan sweep of A's retires nothing.
    let gate = a.catalog.data_write_gate(&table_id);
    gate.hold_until_boot_ns(u64::MAX);
    assert!(!gate.allows(), "A learned it no longer writes the dataset");
    let late = a_table.sweep_orphan_files_now().await;
    assert!(
        late.as_ref().map_or(true, |sweep| sweep.retired.is_empty()),
        "A's late orphan sweep retires nothing: {late:?}"
    );
    let landed: Vec<String> = clock
        .log()
        .into_iter()
        .filter(|request| request.op == Op::Delete && request.result.is_ok())
        .map(|request| request.path.to_string())
        .collect();
    let mut deleted_orphans: Vec<&Path> = orphans
        .iter()
        .filter(|orphan| landed.iter().any(|path| path == orphan.as_ref()))
        .collect();
    deleted_orphans.sort();
    let mut expected_orphans: Vec<&Path> = orphans.iter().collect();
    expected_orphans.sort();
    assert_eq!(
        deleted_orphans, expected_orphans,
        "A's in-flight deletes landed after the takeover, on the orphans A retired"
    );

    let mut missing = Vec::new();
    let mut checked = 0;
    for request in a.requests.log().into_iter().chain(b.requests.log()) {
        if uploaded_data_file(&request) {
            checked += 1;
            if objects.head(&request.path).await.is_err() {
                missing.push(request.path.to_string());
            }
        }
    }
    assert_ne!(checked, 0, "A and B uploaded data files");
    assert_eq!(
        missing,
        Vec::<String>::new(),
        "every data file A and B committed is still stored"
    );
    let c = Instance::start(&objects, "c", LEASE).await;
    c.open_table(&data_url).await;
    let rows = c
        .ctx
        .sql(&format!(
            "SELECT count(*), coalesce(sum(v), 0) FROM (SELECT id, v FROM {TABLE} WHERE v >= 0)"
        ))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("a fresh instance reads every committed file");
    let value = |column: usize| {
        rows[0]
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64")
            .value(0)
    };
    assert_eq!((value(0), value(1)), expected(1..=400));
}

/// A lookup-index run file over `files`, one row each, as an index sync
/// writes one: its name and bytes.
fn run_file(files: &[&str]) -> (String, Vec<u8>) {
    let encoder = key_index::KeyEncoder::new(vec![key_index::KeyField::new(DataType::Int64, true)])
        .expect("an encoder");
    let mut builder = key_index::tiered::RunBuilder::new(encoder);
    for (i, file) in files.iter().enumerate() {
        let keys: arrow::array::ArrayRef = Arc::new(Int64Array::from(vec![
            i64::try_from(i).expect("a small index"),
        ]));
        builder.add_batch(file, 0, &[keys]).expect("index a row");
    }
    let run = builder.finish().expect("a run");
    (run.file_name(), run.to_bytes())
}

/// A reopens the table, and its load of the persisted lookup-index runs is
/// paused on a run read. B takes over and persists a run of its own. A's clock
/// stands still, so its lease's deadline is still ahead, and A's load then
/// removes the run files that the registered set it read before the pause
/// does not name. It must not delete the run B registered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_index_load_deletes_no_run_its_successor_registers() {
    let clock = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let objects: Arc<dyn ObjectStore> = Arc::clone(&clock) as Arc<dyn ObjectStore>;
    let indexed = |builder: CayenneTableProviderBuilder| {
        builder.with_secondary_indexes(vec![vec!["v".to_string()]])
    };
    let a = Instance::start(&objects, "a", LEASE).await;
    let data_url = a.data_url.clone();
    let a_first = indexed(a.builder(&data_url))
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    a.ctx
        .register_table(TABLE, Arc::new(a_first))
        .expect("register");
    a.insert(1, 100).await.expect("A writes");
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;
    let runs = |catalog: Arc<dyn MetadataCatalog>, table_id: String| async move {
        let mut names: Vec<String> = catalog
            .list_index_runs(&table_id)
            .await
            .expect("list runs")
            .into_iter()
            .map(|run| format!("{}/{}", run.index_key, run.run_name))
            .collect();
        names.sort();
        names
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while runs(Arc::clone(&a.catalog), table_id.clone())
        .await
        .is_empty()
    {
        assert!(Instant::now() < deadline, "A persisted no index run");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let a_runs = runs(Arc::clone(&a.catalog), table_id.clone()).await;
    eprintln!("A's registered runs: {a_runs:?}");

    // A reopens the table; its load pauses on the first run read.
    let is_run = |path: &Path| path.as_ref().contains("/_lookup_index/");
    a.requests.gate_reads(is_run);
    let reopening = {
        let builder = indexed(a.builder(&data_url));
        tokio::spawn(async move { builder.open(TABLE).await.map(|_| ()) })
    };
    tokio::time::timeout(Duration::from_secs(15), a.requests.wait_gated(1))
        .await
        .expect("A's load reads a run");

    // B takes over and persists a run of its own, as its index sync does:
    // the run file first, then its registration. (B opens no table here: in
    // this one test process both instances' index loads would share one lock.)
    let b = Instance::start(&objects, "b", LEASE).await;
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        a.requests
            .fail_while(op, |path: &Path| path.as_ref().contains("/leases/"));
    }
    let (key, a_name) = a_runs[0].split_once('/').expect("key/run");
    // A run over a data file A's view of the table does not name, as one over
    // a file B wrote after the takeover is.
    let (b_name, b_bytes) = run_file(&["01b0000000000000000000000000000b_00000.vortex"]);
    let b_name = b_name.as_str();
    let b_path = {
        let stored: Vec<String> = objects
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect::<Vec<_>>()
            .await
            .expect("list");
        let a_path = stored
            .into_iter()
            .find(|path| path.ends_with(&format!("{key}/{a_name}")))
            .expect("A's run file");
        Path::from(a_path.replace(a_name, b_name))
    };
    let record = cayenne::metadata::IndexRunRecord {
        table_id: table_id.clone(),
        index_key: key.to_string(),
        run_name: b_name.to_string(),
        row_count: 1,
        size_bytes: b_bytes.len() as u64,
    };
    objects
        .put(&b_path, PutPayload::from(b_bytes.clone()))
        .await
        .expect("B's run file");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if b.catalog.register_index_run(&record).await.is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "B never became the writer");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let b_runs = runs(Arc::clone(&b.catalog), table_id.clone()).await;
    eprintln!("B's registered runs: {b_runs:?}");

    // A's clock stood still; its load resumes.
    a.catalog
        .data_write_gate(&table_id)
        .hold_until_boot_ns(u64::MAX);
    a.requests.open_reads();
    let reopened = tokio::time::timeout(Duration::from_secs(30), reopening)
        .await
        .expect("A's reopen finishes")
        .expect("join");
    eprintln!("A's reopen: {reopened:?}");
    // A's load tried to retire B's run, which it judged over a gone file from
    // its stale view: the commit was refused, and A learned it was fenced.
    assert!(
        !a.catalog.data_write_gate(&table_id).allows(),
        "A's retire commit was refused, so A no longer writes the dataset"
    );

    let stored: Vec<String> = objects
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .expect("list")
        .into_iter()
        .filter(|path| path.contains("/_lookup_index/"))
        .collect();
    eprintln!("stored run files: {stored:?}");
    let deletes: Vec<String> = a
        .requests
        .log()
        .into_iter()
        .filter(|request| {
            request.op == Op::Delete && request.path.as_ref().contains("/_lookup_index/")
        })
        .map(|request| format!("{} ok={}", request.path, request.result.is_ok()))
        .collect();
    assert!(
        deletes.iter().all(|delete| delete.ends_with("ok=false")),
        "A deletes no run file: {deletes:?}"
    );
    let missing: Vec<&String> = b_runs
        .iter()
        .filter(|run| !stored.iter().any(|path| path.ends_with(run.as_str())))
        .collect();
    assert_eq!(
        missing,
        Vec::<&String>::new(),
        "every run B registered keeps its file"
    );
}

/// One instance with a lookup index on `v`: its catalog, table and the
/// location's store.
async fn indexed_instance() -> (
    Instance,
    Arc<dyn ObjectStore>,
    Arc<CayenneTableProvider>,
    String,
) {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    let data_url = a.data_url.clone();
    let table = Arc::new(
        a.builder(&data_url)
            .with_secondary_indexes(vec![vec!["v".to_string()]])
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table"),
    );
    a.ctx
        .register_table(
            TABLE,
            Arc::clone(&table) as Arc<dyn datafusion::datasource::TableProvider>,
        )
        .expect("register");
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;
    (a, objects, table, table_id)
}

/// Every run file stored under the location's lookup-index directories.
async fn stored_run_files(objects: &Arc<dyn ObjectStore>) -> Vec<String> {
    let mut files: Vec<String> = objects
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .expect("list")
        .into_iter()
        .filter(|path| path.contains("/_lookup_index/"))
        .collect();
    files.sort();
    files
}

/// The registered runs, as `key/name`.
async fn registered_runs(a: &Instance, table_id: &str) -> Vec<String> {
    let mut runs: Vec<String> = a
        .catalog
        .list_index_runs(table_id)
        .await
        .expect("runs")
        .into_iter()
        .map(|run| format!("{}/{}", run.index_key, run.run_name))
        .collect();
    runs.sort();
    runs
}

/// Waits until `condition` holds of the registered runs and the stored run
/// files.
async fn wait_for_runs(
    a: &Instance,
    objects: &Arc<dyn ObjectStore>,
    table_id: &str,
    what: &str,
    condition: impl Fn(&[String], &[String]) -> bool,
) -> (Vec<String>, Vec<String>) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let registered = registered_runs(a, table_id).await;
        let stored = stored_run_files(objects).await;
        if condition(&registered, &stored) {
            return (registered, stored);
        }
        assert!(
            Instant::now() < deadline,
            "{what}: registered {registered:?}, stored {stored:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

const INDEX_WRITER_DIRECTORY: &str = "CAYENNE_TEST_REPLICA_INDEX_WRITER_DIRECTORY";
const INDEX_TEST_LEASE: Duration = Duration::from_secs(120);
// Four merged Int64 runs exceed the 64 KiB header probe.
const INDEX_MERGE_FILE_ROWS: i64 = 2_000;
// One row above DEFER_FINISH_ROWS, where appends that cannot register runs
// in their commit defer sorting.
const LARGE_APPEND_ROWS: i64 = (1 << 20) + 1;
// A unique Int64 key uses 12 bytes per row, so this run exceeds 32 MiB.
const RANGED_RUN_ROWS: i64 = 3_000_000;

/// How long the test waits for the writer process to reach a step while that
/// process is still running. Every wait inside the writer is bounded, so this
/// ceiling only ends a writer that hangs.
const WRITER_STEP_TIMEOUT: Duration = Duration::from_secs(120);

struct IndexTestWriter(Child);

impl IndexTestWriter {
    /// Waits for the writer process to signal `step`.
    ///
    /// A step can take the writer a long time: the large-run check writes and
    /// indexes millions of rows first, and on a loaded machine that alone
    /// outlasts a short fixed budget. So this keeps waiting while the writer
    /// runs, and fails at once, with its exit status, if it exits without
    /// signaling.
    async fn wait_for_step(&mut self, directory: &FsPath, step: &str) {
        let path = directory.join(step);
        crate::common::lookup_index::poll_until(
            WRITER_STEP_TIMEOUT,
            Duration::from_millis(50),
            async || {
                // Read the exit status before the signal: a writer that signals
                // and then exits is seen with its signal, never as a failure.
                let exited = self.0.try_wait().expect("check the writer process");
                if tokio::fs::try_exists(&path)
                    .await
                    .expect("check the writer's signal")
                {
                    return Ok(());
                }
                assert!(
                    exited.is_none(),
                    "the writer process exited ({exited:?}) without signaling {step}"
                );
                Err(())
            },
            |()| format!("the writer process is still running but never signaled {step}"),
        )
        .await;
    }
}

impl Drop for IndexTestWriter {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

async fn signal_index_test_step(directory: &FsPath, step: &str) {
    tokio::fs::write(directory.join(step), [])
        .await
        .expect("signal the other process");
}

async fn wait_for_index_test_step(directory: &FsPath, step: &str) {
    let path = directory.join(step);
    crate::common::lookup_index::poll_until(
        Duration::from_secs(30),
        Duration::from_millis(50),
        async || {
            tokio::fs::try_exists(&path)
                .await
                .expect("check the other process's signal")
                .then_some(())
                .ok_or(())
        },
        |()| format!("the other process never signaled {step}"),
    )
    .await;
}

fn index_test_store(directory: &FsPath) -> Arc<dyn ObjectStore> {
    Arc::new(
        object_store_occ::LocalConditionalPut::new(directory.join("objects"))
            .expect("open the shared object store"),
    )
}

fn index_test_builder(instance: &Instance, data_url: &str) -> CayenneTableProviderBuilder {
    instance
        .builder(data_url)
        .with_secondary_indexes(vec![vec!["OrderId".to_string()]])
}

async fn create_indexed_writer(a: &Instance) -> Arc<CayenneTableProvider> {
    create_indexed_writer_with_key(a, false).await
}

async fn create_indexed_writer_with_key(a: &Instance, keyed: bool) -> Arc<CayenneTableProvider> {
    use datafusion_table_providers::util::{
        column_reference::ColumnReference, on_conflict::OnConflict,
    };

    let key = if keyed {
        vec!["OrderId".to_string()]
    } else {
        Vec::new()
    };
    let writer = Arc::new(
        index_test_builder(a, &a.data_url)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: Arc::new(Schema::new(vec![
                    Field::new("OrderId", DataType::Int64, false),
                    Field::new("v", DataType::Int64, false),
                ])),
                on_conflict: keyed.then(|| OnConflict::Upsert(ColumnReference::new(key.clone()))),
                primary_key: key,
                base_path: a.data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("A creates the indexed table"),
    );
    a.ctx
        .register_table(TABLE, Arc::clone(&writer) as Arc<dyn TableProvider>)
        .expect("register A's table");
    writer
}

fn assert_lookup_runs_share_data_record(
    records: &[object_store_occ::headlog::RecordWithCommit],
    table_id: &str,
    expected_rows: i64,
) {
    use cayenne_metastore_actions::{Kind, Record};
    use object_store_occ::headlog::Group;
    use prost::Message;

    let mut data_and_index_rows = Vec::new();
    let mut standalone_runs = 0;
    let payloads = records.iter().flat_map(|entry| {
        Group::decode(entry.record.payload.clone())
            .expect("decode the durable group")
            .payloads
    });
    for payload in payloads {
        let record = Record::decode(payload).expect("decode the dataset record");
        let mut adds_data = false;
        let mut index_rows = 0;
        for action in record.actions {
            match action.kind {
                Some(Kind::AddFiles(files))
                    if files.table_id == table_id && !files.files.is_empty() =>
                {
                    adds_data = true;
                }
                Some(Kind::AddFilesFrom(files)) if files.table_id == table_id => {
                    adds_data = true;
                }
                Some(Kind::AddIndexRun(run)) if run.table_id == table_id => {
                    index_rows += i64::try_from(run.rows).expect("test row count fits i64");
                }
                _ => {}
            }
        }
        if adds_data {
            data_and_index_rows.push(index_rows);
        } else if index_rows != 0 {
            standalone_runs += 1;
        }
    }
    assert_eq!(
        (data_and_index_rows, standalone_runs),
        (vec![expected_rows], 0),
        "one durable record adds the data files and all their lookup rows"
    );
}

async fn write_saved_indexes(directory: &FsPath, check: ReplicaIndexCheck) {
    use crate::common::lookup_index::poll_until;

    let compact = matches!(check, ReplicaIndexCheck::Compaction);
    let objects = index_test_store(directory);
    let a = Instance::start(&objects, "a", check.lease()).await;
    // Only a load into an empty keyed table takes the first-load path.
    let keyed = matches!(check, ReplicaIndexCheck::FirstLoad);
    let writer = create_indexed_writer_with_key(&a, keyed).await;
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;
    assert!(a.writes_dataset());
    assert_eq!(registered_runs(&a, &table_id).await, Vec::<String>::new());
    if check.starts_with_saved_run() {
        let last = if matches!(
            check,
            ReplicaIndexCheck::UploadFailure | ReplicaIndexCheck::FullRefresh
        ) {
            50
        } else {
            100
        };
        a.insert(1, last).await.expect("write the initial file");
        wait_for_runs(&a, &objects, &table_id, "persist initial run", |r, _| {
            r.len() == 1
        })
        .await;
    }
    signal_index_test_step(directory, "table-created").await;
    wait_for_index_test_step(directory, "replica-open").await;

    if matches!(check, ReplicaIndexCheck::Ranged) {
        a.ctx
            .sql(&format!(
                "INSERT OVERWRITE {TABLE} SELECT value, value * 10 FROM generate_series(1, {RANGED_RUN_ROWS})"
            ))
            .await
            .expect("plan the indexed overwrite")
            .collect()
            .await
            .expect("write the indexed overwrite");
        wait_for_runs(
            &a,
            &objects,
            &table_id,
            "persist the large run",
            |runs, _| runs.len() == 1,
        )
        .await;
        signal_index_test_step(directory, "runs-registered").await;
        wait_for_index_test_step(directory, "replica-checked").await;
        return;
    }

    if matches!(check, ReplicaIndexCheck::Merge) {
        for file in 0..8 {
            a.insert(
                file * INDEX_MERGE_FILE_ROWS + 1,
                (file + 1) * INDEX_MERGE_FILE_ROWS,
            )
            .await
            .expect("write one indexed file");
            wait_for_runs(
                &a,
                &objects,
                &table_id,
                "persist each merge input",
                |r, _| r.len() == usize::try_from(file + 1).expect("positive file count"),
            )
            .await;
        }
        let before = registered_runs(&a, &table_id).await;
        signal_index_test_step(directory, "runs-registered").await;
        wait_for_index_test_step(directory, "replica-followed-inserts").await;
        a.insert(8 * INDEX_MERGE_FILE_ROWS + 1, 9 * INDEX_MERGE_FILE_ROWS + 1)
            .await
            .expect("trigger the lookup merge");
        wait_for_runs(
            &a,
            &objects,
            &table_id,
            "replace four runs with one",
            |runs, _| {
                runs.len() == 6 && before.iter().filter(|run| !runs.contains(run)).count() == 4
            },
        )
        .await;
        signal_index_test_step(directory, "merge-registered").await;
        wait_for_index_test_step(directory, "replica-ready-for-takeover").await;
        {
            let _hold = writer.persist_lookup_index_for_snapshot().await;
            let merged_rows = u64::try_from(4 * INDEX_MERGE_FILE_ROWS).expect("positive row count");
            let merged = a
                .catalog
                .list_index_runs(&table_id)
                .await
                .expect("list runs")
                .into_iter()
                .find(|run| run.row_count == merged_rows)
                .expect("merged run");
            a.catalog
                .remove_index_run(&table_id, &merged.index_key, &merged.run_name)
                .await
                .expect("remove the merged registration");
            signal_index_test_step(directory, "merge-unlisted").await;
            wait_for_index_test_step(directory, "replica-followed-unlisted").await;
            a.catalog
                .register_index_run(&merged)
                .await
                .expect("restore the merged registration");
            signal_index_test_step(directory, "merge-relisted").await;
            wait_for_index_test_step(directory, "replica-followed-relisted").await;
        }
        a.native.release_writer_leases().await;
        wait_for_index_test_step(directory, "replica-checked").await;
        return;
    }

    if matches!(
        check,
        ReplicaIndexCheck::Reuse
            | ReplicaIndexCheck::FirstLoad
            | ReplicaIndexCheck::FullRefresh
            | ReplicaIndexCheck::LargeAppend
            | ReplicaIndexCheck::UploadFailure
    ) {
        // The snapshot hold owns the same lock as background persistence.
        let hold = writer.persist_lookup_index_for_snapshot().await;
        assert!(
            hold.is_held(),
            "the snapshot hold acquired the persistence lock"
        );
        let log = a.native.dataset_log(TABLE).expect("dataset log");
        let (mut log, _) = object_store_occ::headlog::Reader::open(Arc::clone(&objects), log)
            .await
            .expect("read the head before the write");
        let last = if matches!(check, ReplicaIndexCheck::LargeAppend) {
            LARGE_APPEND_ROWS
        } else {
            100
        };
        let first = if matches!(check, ReplicaIndexCheck::UploadFailure) {
            a.requests.fail_while(Op::Put, is_lookup_run);
            51
        } else {
            1
        };
        let result = if matches!(check, ReplicaIndexCheck::FullRefresh) {
            a.overwrite(first, last).await
        } else {
            a.insert(first, last).await
        };
        if matches!(check, ReplicaIndexCheck::UploadFailure) {
            eprintln!("append with a refused lookup-run upload: {result:?}");
            assert!(
                result
                    .expect_err("a refused lookup-run upload fails the append")
                    .to_string()
                    .contains("put failed before I/O")
            );
            assert_replica_rows(&a, 50).await;
        } else {
            result.expect("commit the write while background sync is held");
            let object_store_occ::headlog::Poll::Records(records) = log
                .poll()
                .await
                .expect("read the durable records after the write")
            else {
                panic!("the write did not advance the dataset log");
            };
            assert_lookup_runs_share_data_record(&records, &table_id, last - first + 1);
        }
        signal_index_test_step(directory, "runs-registered").await;
        wait_for_index_test_step(directory, "replica-checked").await;
        return;
    }

    let missing_at_open = if matches!(check, ReplicaIndexCheck::ConcurrentBuild) {
        registered_runs(&a, &table_id).await.into_iter().next()
    } else {
        None
    };
    match check {
        ReplicaIndexCheck::Loading
        | ReplicaIndexCheck::FreshAfterLoad
        | ReplicaIndexCheck::MovingHead
        | ReplicaIndexCheck::PanickedLoad
        | ReplicaIndexCheck::ScratchRefused
        | ReplicaIndexCheck::ConcurrentBuild => {
            a.insert(101, 200)
                .await
                .expect("A appends to the initial file");
        }
        ReplicaIndexCheck::StuckFetch
        | ReplicaIndexCheck::StrictFetch
        | ReplicaIndexCheck::Stalled => {
            a.insert(101, 150).await.expect("A appends a second file");
            wait_for_runs(&a, &objects, &table_id, "persist the second run", |r, _| {
                r.len() == 2
            })
            .await;
            a.insert(151, 200).await.expect("A appends a third file");
        }
        _ => a.insert(1, 100).await.expect("A writes the first file"),
    }
    if compact {
        a.insert(101, 200).await.expect("A writes the second file");
    }
    let files = a
        .requests
        .log()
        .iter()
        .filter(|request| uploaded_data_file(request))
        .count();
    let expected_files = if check.fails_fetch() {
        3
    } else if compact || check.starts_with_saved_run() {
        2
    } else {
        1
    };
    assert_eq!(files, expected_files, "A's uploaded data files");
    let (before, _) = wait_for_runs(
        &a,
        &objects,
        &table_id,
        "A saves and registers its runs",
        |r, f| {
            r.len() == expected_files
                && r.iter().all(|run| {
                    Some(run) == missing_at_open.as_ref()
                        || f.iter().any(|file| file.ends_with(run))
                })
        },
    )
    .await;
    eprintln!("A's registered runs: {before:?}");
    if matches!(check, ReplicaIndexCheck::Stalled) {
        // Drain statistics commits so the stalled-load check follows a single version.
        writer
            .flush_pending_maintenance()
            .await
            .expect("settle post-write maintenance before stalling a run");
    }
    signal_index_test_step(directory, "runs-registered").await;

    if matches!(check, ReplicaIndexCheck::MovingHead) {
        wait_for_index_test_step(directory, "query-waiting").await;
        for end in 201..=203 {
            a.insert(end, end)
                .await
                .expect("commit while the query waits");
            wait_for_runs(&a, &objects, &table_id, "persist a newer run", |runs, _| {
                runs.len() == usize::try_from(end - 198).expect("positive run count")
            })
            .await;
        }
        signal_index_test_step(directory, "head-moved").await;
    }
    if compact {
        wait_for_index_test_step(directory, "replica-followed-inserts").await;
        let hold = writer.persist_lookup_index_for_snapshot().await;
        poll_until(
            Duration::from_secs(20),
            Duration::from_millis(100),
            async || {
                writer
                    .force_full_compaction()
                    .await
                    .expect("compact A's files")
                    .then_some(())
                    .ok_or(())
            },
            |()| "A never committed a full compaction".to_string(),
        )
        .await;
        signal_index_test_step(directory, "compaction-committed").await;
        wait_for_index_test_step(directory, "replica-probed-compaction").await;
        drop(hold);
        let (after, _) = wait_for_runs(
            &a,
            &objects,
            &table_id,
            "retire the replaced runs",
            |r, f| {
                r.len() == 1
                    && !before.contains(&r[0])
                    && f.iter().any(|file| file.ends_with(&r[0]))
            },
        )
        .await;
        eprintln!("A's registered run after compaction: {after:?}");
        wait_for_index_test_step(directory, "replica-checked").await;
        return;
    }
    if matches!(check, ReplicaIndexCheck::Corrupt) {
        for version in 1..=3 {
            wait_for_index_test_step(directory, &format!("corrupt-checked-{}", version - 1)).await;
            a.insert(100 + version, 100 + version)
                .await
                .expect("commit a new version while the original run is registered");
            wait_for_runs(&a, &objects, &table_id, "persist the new run", |runs, _| {
                runs.len() == usize::try_from(version + 1).expect("positive run count")
                    && runs.contains(&before[0])
            })
            .await;
            signal_index_test_step(directory, &format!("new-version-{version}")).await;
        }
    }
    wait_for_index_test_step(directory, "replica-checked").await;
}

#[derive(Clone, Copy)]
enum ReplicaIndexCheck {
    Reuse,
    FirstLoad,
    FullRefresh,
    LargeAppend,
    UploadFailure,
    NoWrites,
    Compaction,
    Loading,
    FreshAfterLoad,
    MovingHead,
    PanickedLoad,
    Stalled,
    ConcurrentBuild,
    StuckFetch,
    StrictFetch,
    RefusedRun,
    ScratchRefused,
    Missing,
    Corrupt,
    Ranged,
    Merge,
}

impl ReplicaIndexCheck {
    fn starts_with_saved_run(self) -> bool {
        matches!(
            self,
            Self::Loading
                | Self::FreshAfterLoad
                | Self::MovingHead
                | Self::PanickedLoad
                | Self::ConcurrentBuild
                | Self::ScratchRefused
                | Self::UploadFailure
                | Self::FullRefresh
        ) || self.fails_fetch()
    }

    fn fails_fetch(self) -> bool {
        matches!(self, Self::StuckFetch | Self::StrictFetch | Self::Stalled)
    }

    fn lease(self) -> Duration {
        match self {
            Self::Merge => Duration::from_secs(3),
            _ => INDEX_TEST_LEASE,
        }
    }
}

async fn check_replica_saved_index(test_name: &str, check: ReplicaIndexCheck) {
    use crate::common::lookup_index::poll_until;

    const POOL_BYTES: usize = 64 * 1024 * 1024;
    let started = Instant::now();
    let compact = matches!(check, ReplicaIndexCheck::Compaction);
    if let Some(directory) = std::env::var_os(INDEX_WRITER_DIRECTORY) {
        write_saved_indexes(&PathBuf::from(directory), check).await;
        return;
    }

    // Persistence ownership is process-local. Run the writer in a separate
    // process so opening the replica leaves the writer's persistence active.
    let directory = tempfile::tempdir().expect("temporary shared location");
    let path = directory.path();
    tokio::fs::create_dir(path.join("objects"))
        .await
        .expect("create the store directory");
    let mut writer = IndexTestWriter(
        Command::new(std::env::current_exe().expect("test binary"))
            .args(["--nocapture", "--exact", test_name])
            .env(INDEX_WRITER_DIRECTORY, path)
            .spawn()
            .expect("start the writer process"),
    );
    writer.wait_for_step(path, "table-created").await;

    let objects = index_test_store(path);
    let initial_runs = if check.starts_with_saved_run() {
        let runs = stored_run_files(&objects).await;
        assert_eq!(runs.len(), 1);
        if matches!(check, ReplicaIndexCheck::ConcurrentBuild) {
            objects
                .delete(&Path::from(runs[0].as_str()))
                .await
                .expect("lose the initial persisted run before opening the replica");
        }
        runs
    } else {
        Vec::new()
    };
    let mut b = Instance::start(&objects, "b", check.lease()).await;
    if matches!(
        check,
        ReplicaIndexCheck::RefusedRun | ReplicaIndexCheck::ScratchRefused
    ) {
        let (runtime, _) = crate::common::lookup_index::runtime_with_pool(POOL_BYTES);
        b.ctx =
            SessionContext::new_with_config_rt(datafusion::prelude::SessionConfig::new(), runtime);
    }
    let data_url = b.catalog.get_table(TABLE).await.expect("A's table").path;
    let replica = Arc::new(
        index_test_builder(&b, &data_url)
            .open(TABLE)
            .await
            .expect("B opens the empty table"),
    );
    b.ctx
        .register_table(TABLE, Arc::clone(&replica) as Arc<dyn TableProvider>)
        .expect("register B's table");
    assert!(!b.writes_dataset());
    assert_eq!(b.named_writer().as_deref(), Some("a"));
    if check.starts_with_saved_run() {
        let last = if matches!(
            check,
            ReplicaIndexCheck::UploadFailure | ReplicaIndexCheck::FullRefresh
        ) {
            50
        } else {
            100
        };
        assert_eq!(b.count_and_sum().await, expected(1..=last));
        replica.set_replica_view_lag(Duration::from_millis(1));
    } else {
        assert_eq!(b.count_and_sum().await, (0, 0));
    }
    if matches!(check, ReplicaIndexCheck::Stalled) {
        let head = b
            .native
            .dataset_log(TABLE)
            .expect("dataset log")
            .join("head");
        // Keep automatic refresh from following a head before the writer drains maintenance.
        b.requests
            .gate_polls(move |path| path == &head || is_lookup_run(path));
    } else if (check.starts_with_saved_run()
        && !matches!(
            check,
            ReplicaIndexCheck::UploadFailure | ReplicaIndexCheck::FullRefresh
        ))
        || matches!(
            check,
            ReplicaIndexCheck::RefusedRun | ReplicaIndexCheck::Missing | ReplicaIndexCheck::Corrupt
        )
    {
        b.requests.gate_reads(is_lookup_run);
    }
    signal_index_test_step(path, "replica-open").await;
    writer.wait_for_step(path, "runs-registered").await;

    let last = if compact { 200 } else { 100 };
    if matches!(
        check,
        ReplicaIndexCheck::NoWrites | ReplicaIndexCheck::Compaction
    ) {
        assert_eq!(b.count_and_sum().await, expected(1..=last));
    }
    match check {
        ReplicaIndexCheck::Reuse => assert_replica_uses_committed_run(&b, &replica, 37).await,
        ReplicaIndexCheck::FirstLoad | ReplicaIndexCheck::FullRefresh => {
            assert_replica_uses_committed_run(&b, &replica, 37).await;
            assert_eq!(b.count_and_sum().await, expected(1..=100));
        }
        ReplicaIndexCheck::LargeAppend => {
            assert_replica_uses_committed_run(&b, &replica, LARGE_APPEND_ROWS).await;
            assert_eq!(b.count_and_sum().await, expected(1..=LARGE_APPEND_ROWS));
        }
        ReplicaIndexCheck::UploadFailure => {
            replica.set_replica_view_lag(Duration::ZERO);
            assert_replica_rows(&b, 50).await;
        }
        ReplicaIndexCheck::NoWrites => {
            assert_replica_index_writes(&b, &replica).await;
            let stored = stored_run_files(&objects).await;
            let (name, bytes) = run_file(&["01b0000000000000000000000000000e_00000.vortex"]);
            let (root, _) = stored[0].rsplit_once('/').expect("run directory");
            let stray = Path::from(format!("{root}/{name}"));
            objects
                .put(&stray, PutPayload::from(bytes))
                .await
                .expect("writer's unregistered upload");
            let reopened = index_test_builder(&b, &data_url)
                .open(TABLE)
                .await
                .expect("reopen replica");
            reopened.reclaim_retired_snapshots_now().await;
            assert!(
                objects.head(&stray).await.is_ok(),
                "the unregistered upload remains"
            );
            assert!(
                !b.requests.log().iter().any(|request| request.path == stray),
                "opening and sweeping a replica should not inspect an unregistered run",
            );
            assert_replica_index_writes(&b, &replica).await;
        }
        ReplicaIndexCheck::Compaction => {
            let original_snapshot = replica.current_snapshot_id();
            signal_index_test_step(path, "replica-followed-inserts").await;
            writer.wait_for_step(path, "compaction-committed").await;
            assert_replica_uses_committed_run(&b, &replica, 137).await;
            assert_eq!(b.count_and_sum().await, expected(1..=last));
            assert_ne!(replica.current_snapshot_id(), original_snapshot);
            signal_index_test_step(path, "replica-probed-compaction").await;
        }
        ReplicaIndexCheck::Loading => {
            let before = replica
                .follow_committed_revision()
                .await
                .expect("start following");
            tokio::time::timeout(Duration::from_secs(3), b.requests.wait_gated(1))
                .await
                .expect("the replica started fetching the new run");
            tokio::time::timeout(Duration::from_secs(2), assert_replica_rows(&b, 100))
                .await
                .expect("the scan did not wait for the blocked run");
            assert!(replica.replica_lag().expect("replica lag") > Duration::ZERO);
            tokio::time::timeout(Duration::from_secs(2), assert_replica_rows(&b, 100))
                .await
                .expect("the previous view is still available past the lag bound");
            replica.set_replica_view_lag(Duration::ZERO);
            let budget = cayenne::metastore_layout::HEAD_CONFIRM_DEADLINE;
            let counts = || crate::common::lookup_index::counters(&replica);
            let before_lookup = counts();
            let started = tokio::time::Instant::now();
            let strict_query = async {
                assert_replica_point_lookup(&b, 137).await;
                assert!(
                    started.elapsed() > budget,
                    "the lookup must cross the old deadline"
                );
            };
            let release_run = async {
                let header_at = allow_lookup_run_header(&b, is_lookup_run).await;
                // Cross the old query deadline while the run is still making progress.
                tokio::time::sleep_until(header_at + budget * 3 / 4).await;
                b.requests.open_reads();
            };
            tokio::time::timeout(budget * 2, async {
                tokio::join!(strict_query, release_run);
            })
            .await
            .expect("the strict point lookup completes after the body is released");
            let after_lookup = counts();
            assert_eq!(after_lookup.full - before_lookup.full, 1);
            assert_eq!(
                after_lookup.candidate_rows - before_lookup.candidate_rows,
                1
            );
            assert_eq!(
                after_lookup.access_plans_attached - before_lookup.access_plans_attached,
                1
            );
            assert_eq!(after_lookup.builds_started, 0);
            assert_ne!(
                replica
                    .follow_committed_revision()
                    .await
                    .expect("follow the new index"),
                before
            );
            assert_replica_rows(&b, 200).await;
            eprintln!(
                "Strict lookup waited past {budget:?} and returned (137, 1370) with one indexed row and no full-file fallback"
            );
            assert_replica_reuses_saved_index(&b, &replica, 137).await;
        }
        ReplicaIndexCheck::FreshAfterLoad => {
            let lag = Duration::from_secs(2);
            // Age the initially confirmed view beyond S before asking for the old rows.
            tokio::time::sleep(lag).await;
            replica.set_replica_view_lag(lag);
            replica
                .follow_committed_revision()
                .await
                .expect("start loading");
            tokio::time::timeout(Duration::from_secs(3), b.requests.wait_gated(1))
                .await
                .expect("the new run is in flight");
            assert_replica_rows(&b, 100).await;
            b.requests.open_reads();
            let started = Instant::now();
            poll_until(
                lag / 2,
                Duration::from_millis(10),
                async || {
                    let result = b.count_and_sum().await;
                    (result == expected(1..=200)).then_some(()).ok_or(result)
                },
                |result| format!("the next scans reused the obsolete view within S: {result:?}"),
            )
            .await;
            assert!(started.elapsed() < lag);
            assert_replica_rows(&b, 200).await;
            assert_replica_reuses_saved_index(&b, &replica, 137).await;
            eprintln!(
                "Bounded scans served rows 1..=100 during the load and 1..=200 after it, within S"
            );
        }
        ReplicaIndexCheck::MovingHead => {
            let loading_run = stored_run_files(&objects)
                .await
                .into_iter()
                .find(|run| !initial_runs.contains(run))
                .expect("the first new run");
            replica.set_replica_view_lag(Duration::ZERO);
            let query = assert_replica_rows(&b, 200);
            let advance_writer = async {
                tokio::time::timeout(Duration::from_secs(3), b.requests.wait_gated(1))
                    .await
                    .expect("the strict query's head was read and the run is in flight");
                signal_index_test_step(path, "query-waiting").await;
                writer.wait_for_step(path, "head-moved").await;
                b.requests
                    .gate_reads(move |path| is_lookup_run(path) && path.as_ref() != loading_run);
            };
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(query, advance_writer);
            })
            .await
            .expect("the strict query serves the head it confirmed even with newer runs pending");
            eprintln!(
                "Strict scan served rows 1..=200 while commits through row 203 awaited their indexes"
            );
            b.requests.open_reads();
            assert_replica_rows(&b, 203).await;
        }
        ReplicaIndexCheck::Stalled => {
            let new_runs: Vec<_> = stored_run_files(&objects)
                .await
                .into_iter()
                .filter(|name| !initial_runs.contains(name))
                .collect();
            assert_eq!(new_runs.len(), 2);
            let stalled = new_runs[0].clone();
            let stalled_run = stalled.clone();
            b.requests
                .gate_reads(move |path| path.as_ref() == stalled_run);
            let before = replica
                .follow_committed_revision()
                .await
                .expect("start loading");
            tokio::time::timeout(Duration::from_secs(3), b.requests.wait_gated(1))
                .await
                .expect("the selected run's header is blocked");
            assert_replica_rows(&b, 100).await;
            replica.set_replica_view_lag(Duration::ZERO);
            let budget = cayenne::metastore_layout::HEAD_CONFIRM_DEADLINE;
            let ((), header_at) = tokio::time::timeout(budget * 2, async {
                tokio::join!(
                    assert_replica_rows(&b, 200),
                    allow_lookup_run_header(&b, move |path| path.as_ref() == stalled)
                )
            })
            .await
            .expect("the strict scan completes when the stalled body is dropped");
            assert!(
                header_at.elapsed() >= budget,
                "the run must reach its idle deadline"
            );
            assert_ne!(
                replica.follow_committed_revision().await.expect("follow"),
                before
            );
            for _ in 0..2 {
                tokio::time::timeout(Duration::from_secs(2), assert_replica_rows(&b, 200))
                    .await
                    .expect("strict queries do not wait on the failed run again");
            }
            let coverage = replica
                .verify_lookup_index_against_read_back()
                .await
                .expect("coverage");
            assert_eq!((coverage.files, coverage.uncovered_files), (2, 1));
            assert!(coverage.agrees());
            // A lookup can start rebuilding the uncovered file, so check the
            // adopted coverage before issuing the lookup.
            let counts = || crate::common::lookup_index::counters(&replica);
            let before_lookup = counts();
            let sql = format!(
                "SELECT \"OrderId\", v FROM {TABLE} WHERE \"OrderId\" IN (37, 137, 175) ORDER BY \"OrderId\""
            );
            let rows = replica_lookup_rows(&b, &sql).await;
            assert_eq!(
                rows,
                [
                    (Some(37), Some(370)),
                    (Some(137), Some(1370)),
                    (Some(175), Some(1750))
                ]
            );
            assert_eq!(
                counts().partial - before_lookup.partial,
                1,
                "the uncovered file was scanned in full"
            );
            eprintln!(
                "Strict scan returned rows 1..=200 after the run stalled. Subsequent strict scans finished within 2s and the lookup returned {rows:?} with one full-file fallback."
            );
        }
        ReplicaIndexCheck::PanickedLoad => {
            replica.set_replica_view_lag(Duration::ZERO);
            let head = b
                .native
                .dataset_log(TABLE)
                .expect("dataset log")
                .join("head");
            let head_reads = || {
                b.requests
                    .log()
                    .iter()
                    .filter(|request| {
                        request.path == head && matches!(request.op, Op::Get | Op::GetConditional)
                    })
                    .count()
            };
            let before = head_reads();
            b.requests.gate_reads(|path| {
                assert!(!is_lookup_run(path), "injected lookup index task panic");
                false
            });
            tokio::time::timeout(Duration::from_secs(3), assert_replica_rows(&b, 200))
                .await
                .expect("a dropped load sender must wake the strict query");
            b.requests.open_reads();
            assert_eq!(
                head_reads() - before,
                2,
                "the query must confirm the head again"
            );
            let coverage = replica
                .verify_lookup_index_against_read_back()
                .await
                .expect("coverage after the load task panicked");
            assert_eq!((coverage.files, coverage.uncovered_files), (1, 1));
            assert!(coverage.agrees());
            eprintln!(
                "Strict scan re-confirmed the head and returned rows 1..=200 with one uncovered file after the task exited"
            );
        }
        ReplicaIndexCheck::ConcurrentBuild => {
            replica
                .follow_committed_revision()
                .await
                .expect("start following");
            tokio::time::timeout(Duration::from_secs(3), b.requests.wait_gated(1))
                .await
                .expect("the follow load captured its index view");
            tokio::time::timeout(Duration::from_secs(10), replica.catch_up_lookup_index())
                .await
                .expect("the read-back build publishes while the load is blocked");
            assert_eq!(
                crate::common::lookup_index::counters(&replica).builds_published,
                1
            );
            assert_replica_rows(&b, 100).await;
            b.requests.open_reads();
            replica.set_replica_view_lag(Duration::ZERO);
            assert_replica_rows(&b, 200).await;
            let coverage = replica
                .verify_lookup_index_against_read_back()
                .await
                .expect("verify the live and loaded runs against the data files");
            assert_eq!((coverage.files, coverage.uncovered_files), (2, 0));
            assert!(coverage.agrees(), "{coverage:?}");
            assert_replica_point_lookup(&b, 37).await;
            assert_replica_point_lookup(&b, 137).await;
            assert_eq!(
                crate::common::lookup_index::counters(&replica).builds_started,
                1
            );
            eprintln!(
                "Replica adopted rows 1..=200 with both files covered and one read-back build"
            );
        }
        ReplicaIndexCheck::StuckFetch | ReplicaIndexCheck::StrictFetch => {
            let table_id = b
                .catalog
                .get_table(TABLE)
                .await
                .expect("writer's table")
                .table_id;
            let expected_revision = b
                .catalog
                .follow_commits(&table_id, 0)
                .await
                .expect("read the committed revision from the writer's head")
                .revision;
            let new_runs: Vec<_> = stored_run_files(&objects)
                .await
                .into_iter()
                .filter(|name| !initial_runs.contains(name))
                .collect();
            assert_eq!(new_runs.len(), 2);
            let failed_run = Path::from(new_runs[0].as_str());
            b.requests
                .fail_while(Op::Get, move |path| *path == failed_run);
            b.requests.open_reads();
            if matches!(check, ReplicaIndexCheck::StrictFetch) {
                replica.set_replica_view_lag(Duration::ZERO);
                assert_eq!(
                    replica
                        .follow_committed_revision()
                        .await
                        .expect("strict follow despite a failed GET"),
                    expected_revision,
                );
            } else {
                poll_until(
                    Duration::from_secs(2),
                    Duration::from_millis(10),
                    async || {
                        let revision = replica
                            .follow_committed_revision()
                            .await
                            .expect("bounded follow despite a failed GET");
                        (revision == expected_revision).then_some(()).ok_or(revision)
                    },
                    |revision| format!("replica serves revision {revision}; writer committed {expected_revision}"),
                ).await;
            }
            assert_replica_rows(&b, 200).await;
            assert_replica_lag_settled(&replica, started).await;
            let coverage = replica
                .verify_lookup_index_against_read_back()
                .await
                .expect("verify the successful run was kept");
            assert_eq!((coverage.files, coverage.uncovered_files), (2, 1));
            eprintln!(
                "Replica adopted revision {expected_revision} with rows 1..=200, two indexed files, one uncovered file and no version waiting"
            );
            assert_replica_index_writes(&b, &replica).await;
        }
        ReplicaIndexCheck::ScratchRefused => {
            use datafusion::execution::memory_pool::MemoryConsumer;
            use key_index::tiered::IndexRun;

            let new_run = stored_run_files(&objects)
                .await
                .into_iter()
                .find(|name| !initial_runs.contains(name))
                .expect("new run");
            let bytes = objects
                .get(&Path::from(new_run.as_str()))
                .await
                .expect("fetch the fixture")
                .bytes()
                .await
                .expect("run bytes");
            let decoded = IndexRun::decode_memory_bound(&bytes).expect("decode bound");
            let headroom = (bytes.len() * 2 + 8192).max(bytes.len() + decoded);
            let existing =
                usize::try_from(crate::common::lookup_index::counters(&replica).index_bytes)
                    .expect("existing index fits usize");
            assert!(
                existing * 8 > headroom,
                "decode needs {headroom} bytes; publishing needs scratch for {existing} resident bytes"
            );

            let runtime = b.ctx.runtime_env();
            let blocker =
                MemoryConsumer::new("test lookup index publication").register(&runtime.memory_pool);
            blocker
                .try_grow(POOL_BYTES - runtime.memory_pool.reserved() - headroom)
                .expect("leave memory for decoding the new run only");
            b.requests.open_reads();
            replica.set_replica_view_lag(Duration::ZERO);
            replica
                .follow_committed_revision()
                .await
                .expect("adopt with full reads on publication refusal");
            drop(blocker);
            assert_replica_rows(&b, 200).await;
            let coverage = replica
                .verify_lookup_index_against_read_back()
                .await
                .expect("coverage");
            eprintln!(
                "Publication scratch check: {} files covered and {} uncovered with {headroom} bytes free",
                coverage.files, coverage.uncovered_files
            );
            assert_eq!((coverage.files, coverage.uncovered_files), (1, 1));
            assert!(coverage.agrees());
        }
        ReplicaIndexCheck::RefusedRun => {
            use datafusion::execution::memory_pool::MemoryConsumer;

            let runtime = b.ctx.runtime_env();
            let blocker =
                MemoryConsumer::new("test lookup index admission").register(&runtime.memory_pool);
            blocker
                .try_grow(POOL_BYTES - runtime.memory_pool.reserved() - 4096)
                .expect("leave less than the run's minimum 8 KiB admission");
            b.requests.open_reads();
            let before = b.requests.log().len();
            let followed = replica.follow_committed_revision().await;
            let full_gets = b
                .requests
                .log()
                .into_iter()
                .skip(before)
                .filter(|request| {
                    request.op == Op::Get
                        && is_lookup_run(&request.path)
                        && request.mode.contains("range: None")
                })
                .count();
            assert_eq!(
                full_gets, 0,
                "memory admission must precede the run download"
            );
            drop(blocker);
            followed.expect("adopt the data when the run cannot fit in memory");
            assert_replica_rows(&b, 100).await;
            let coverage = replica
                .verify_lookup_index_against_read_back()
                .await
                .expect("verify coverage after admission refusal");
            assert_eq!((coverage.files, coverage.uncovered_files), (0, 1));
            assert_replica_lag_settled(&replica, started).await;
            eprintln!(
                "Replica adopted rows 1..=100 with one uncovered file and {full_gets} full run GETs after memory refusal"
            );
        }
        ReplicaIndexCheck::Missing | ReplicaIndexCheck::Corrupt => {
            let follow = tokio::spawn({
                let replica = Arc::clone(&replica);
                async move { replica.follow_committed_revision().await }
            });
            tokio::time::timeout(Duration::from_secs(3), b.requests.wait_gated(1))
                .await
                .expect("the replica listed the run and reached its fetch");
            let files = stored_run_files(&objects).await;
            assert_eq!(files.len(), 1);
            let run_path = Path::from(files[0].as_str());
            let original = if matches!(check, ReplicaIndexCheck::Corrupt) {
                let original = objects
                    .get(&run_path)
                    .await
                    .expect("read the registered run")
                    .bytes()
                    .await
                    .expect("read the registered run body");
                let mut body = original.to_vec();
                *body.last_mut().expect("checksum byte") ^= 1;
                objects
                    .put(&run_path, body.into())
                    .await
                    .expect("corrupt the checksum before GET");
                Some(original)
            } else {
                objects
                    .delete(&run_path)
                    .await
                    .expect("delete the registered file before GET");
                None
            };
            b.requests.open_reads();
            follow
                .await
                .expect("join follow")
                .expect("an unavailable run did not stop adoption");
            assert_replica_rows(&b, 100).await;
            let coverage = replica
                .verify_lookup_index_against_read_back()
                .await
                .expect("compare the uncovered file with Vortex");
            assert_eq!((coverage.files, coverage.uncovered_files), (0, 1));
            if let Some(original) = original {
                use crate::common::lookup_index::counters;

                let full_gets = || {
                    b.requests
                        .log()
                        .iter()
                        .filter(|r| {
                            r.op == Op::Get && r.path == run_path && r.mode.contains("range: None")
                        })
                        .count()
                };
                assert_eq!(full_gets(), 1, "the replica fetched the corrupt run once");
                assert_eq!(counters(&replica).builds_started, 0);
                objects
                    .put(&run_path, original.into())
                    .await
                    .expect("restore the original run before the next version");
                replica.set_replica_view_lag(Duration::ZERO);
                for version in 1..=3 {
                    signal_index_test_step(path, &format!("corrupt-checked-{}", version - 1)).await;
                    writer
                        .wait_for_step(path, &format!("new-version-{version}"))
                        .await;
                    assert_replica_rows(&b, 100 + version).await;
                    assert_eq!(
                        full_gets(),
                        2,
                        "fetch the restored run on the next version and reuse it thereafter (version {version})"
                    );
                    let coverage = replica
                        .verify_lookup_index_against_read_back()
                        .await
                        .expect("compare the loaded runs with Vortex");
                    assert_eq!(
                        (coverage.files, coverage.uncovered_files),
                        (usize::try_from(version + 1).expect("positive run count"), 0)
                    );
                    assert!(coverage.agrees());
                    assert_replica_point_lookup(&b, 37).await;
                    let builds = counters(&replica).builds_started;
                    assert_eq!(builds, 0);
                    eprintln!(
                        "Replica version {version}: exact rows 1..={}, point lookup (37, 370), {} full GETs of the original run, builds_started={builds}",
                        100 + version,
                        full_gets()
                    );
                }
            }
            assert_replica_index_writes(&b, &replica).await;
        }
        ReplicaIndexCheck::Ranged => {
            replica.set_replica_view_lag(Duration::ZERO);
            assert_eq!(
                b.count_and_sum().await,
                (RANGED_RUN_ROWS, RANGED_RUN_ROWS * (RANGED_RUN_ROWS + 1) * 5)
            );
            let table_id = b
                .catalog
                .get_table(TABLE)
                .await
                .expect("A's table")
                .table_id;
            let records = b
                .catalog
                .list_index_runs(&table_id)
                .await
                .expect("saved run");
            assert_eq!(records.len(), 1);
            let run = &records[0];
            assert_eq!(
                run.row_count,
                u64::try_from(RANGED_RUN_ROWS).expect("positive rows")
            );
            let part_size = 8 * 1024 * 1024;
            assert!(run.size_bytes > 4 * part_size);
            let run_reads = |start| {
                b.requests
                    .log()
                    .into_iter()
                    .skip(start)
                    .filter(|request| {
                        request.op == Op::Get && request.path.as_ref().ends_with(&run.run_name)
                    })
                    .map(|request| request.mode)
                    .collect::<Vec<_>>()
            };
            let parts = run.size_bytes.div_ceil(part_size);
            let assert_payload_ranges = |reads: &[String]| {
                for part in 0..parts {
                    let start = part * part_size;
                    let end = (start + part_size).min(run.size_bytes);
                    let range = format!("range: Some(Bounded({start}..{end}))");
                    assert_eq!(reads.iter().filter(|read| read.contains(&range)).count(), 1);
                }
            };
            let reads = run_reads(0);
            eprintln!("B's large run requests: {reads:?}");
            assert_eq!(reads.len() as u64, 1 + parts);
            assert!(
                reads
                    .iter()
                    .any(|read| read.contains("range: Some(Bounded(0..65536))"))
            );
            assert_payload_ranges(&reads);
            assert_replica_point_lookup(&b, 1).await;
            assert_replica_point_lookup(&b, RANGED_RUN_ROWS).await;
            let counts = crate::common::lookup_index::counters(&replica);
            assert_eq!((counts.full, counts.builds_started), (2, 0));

            let before_open = b.requests.log().len();
            let reopened = Arc::new(
                index_test_builder(&b, &data_url)
                    .open(TABLE)
                    .await
                    .expect("open with the large saved run"),
            );
            let reads = run_reads(before_open);
            eprintln!("B's large run requests at open: {reads:?}");
            assert_eq!(reads.len() as u64, parts);
            assert_payload_ranges(&reads);
            b.ctx
                .deregister_table(TABLE)
                .expect("remove the first provider");
            b.ctx
                .register_table(TABLE, Arc::clone(&reopened) as Arc<dyn TableProvider>)
                .expect("register the reopened replica");
            assert_replica_point_lookup(&b, RANGED_RUN_ROWS).await;
            let counts = crate::common::lookup_index::counters(&reopened);
            assert_eq!((counts.full, counts.builds_started), (1, 0));
        }
        ReplicaIndexCheck::Merge => {
            let table_id = b
                .catalog
                .get_table(TABLE)
                .await
                .expect("A's table")
                .table_id;
            assert_eq!(
                b.count_and_sum().await,
                expected(1..=8 * INDEX_MERGE_FILE_ROWS)
            );
            assert_replica_reuses_saved_index(&b, &replica, 37).await;
            let before = registered_runs(&b, &table_id).await;
            assert_eq!(before.len(), 8);
            signal_index_test_step(path, "replica-followed-inserts").await;
            writer.wait_for_step(path, "merge-registered").await;
            assert_eq!(
                b.count_and_sum().await,
                expected(1..=9 * INDEX_MERGE_FILE_ROWS + 1)
            );
            let records = b
                .catalog
                .list_index_runs(&table_id)
                .await
                .expect("merged registry");
            let merge_file_rows = u64::try_from(INDEX_MERGE_FILE_ROWS).expect("positive rows");
            let merged: Vec<_> = records
                .iter()
                .filter(|run| run.row_count == 4 * merge_file_rows)
                .collect();
            assert_eq!(merged.len(), 1);
            assert!(merged[0].size_bytes > 65_536);
            let name = &merged[0].run_name;
            let reads: Vec<_> = b
                .requests
                .log()
                .into_iter()
                .filter(|request| request.op == Op::Get && request.path.as_ref().ends_with(name))
                .collect();
            assert_eq!(reads.len(), 1, "one header read: {reads:?}");
            assert!(
                reads[0].mode.contains("range: Some(Bounded(0..65536))"),
                "the merged run body was fetched: {reads:?}"
            );
            let expected_registry = registered_runs(&b, &table_id).await;
            assert_eq!(
                before
                    .iter()
                    .filter(|run| !expected_registry.contains(run))
                    .count(),
                4
            );
            for file in 0..9 {
                let id = file * INDEX_MERGE_FILE_ROWS + 37;
                assert_replica_point_lookup(&b, id).await;
            }
            assert_eq!(
                crate::common::lookup_index::counters(&replica).builds_started,
                0
            );
            let run_names = poll_until(
                Duration::from_secs(3),
                Duration::from_millis(25),
                async || {
                    let coverage = replica
                        .verify_lookup_index_against_read_back()
                        .await
                        .expect("compare replica coverage to Vortex");
                    assert_eq!((coverage.files, coverage.uncovered_files), (9, 0));
                    assert!(coverage.agrees());
                    let runs = &coverage.runs_per_shape[0];
                    (runs.len() == 6 && runs.contains(name))
                        .then(|| runs.clone())
                        .ok_or_else(|| runs.clone())
                },
                |runs| {
                    format!(
                        "replica has {} runs and should hold six including {name}: {runs:?}",
                        runs.len()
                    )
                },
            )
            .await;
            eprintln!(
                "Replica holds {} runs, including the writer's merged run {name}",
                run_names.len()
            );
            assert_replica_index_writes(&b, &replica).await;
            signal_index_test_step(path, "replica-ready-for-takeover").await;
            writer.wait_for_step(path, "merge-unlisted").await;
            replica.set_replica_view_lag(Duration::ZERO);
            let before = replica
                .follow_committed_revision()
                .await
                .expect("follow without the registration");
            signal_index_test_step(path, "replica-followed-unlisted").await;
            writer.wait_for_step(path, "merge-relisted").await;
            let after = replica
                .follow_committed_revision()
                .await
                .expect("follow restored registration");
            assert!(after > before);
            let reads_after_relisting = b
                .requests
                .log()
                .into_iter()
                .filter(|request| request.op == Op::Get && request.path.as_ref().ends_with(name))
                .count();
            assert_eq!(reads_after_relisting, reads.len());
            eprintln!(
                "Replica followed the restored registration at revision {after} without fetching the locally held merge again"
            );
            signal_index_test_step(path, "replica-followed-relisted").await;
            poll_until(
                Duration::from_secs(20),
                Duration::from_millis(25),
                async || b.writes_dataset().then_some(()).ok_or(()),
                |()| "B did not acquire the writer lease".to_string(),
            )
            .await;
            let before = b.requests.log().len();
            let reopened = Arc::new(
                index_test_builder(&b, &data_url)
                    .open(TABLE)
                    .await
                    .expect("open as writer"),
            );
            {
                let _hold = reopened.persist_lookup_index_for_snapshot().await;
                assert_eq!(registered_runs(&b, &table_id).await, expected_registry);
            }
            reopened
                .sweep_orphan_files_now()
                .await
                .expect("run the writer's orphan sweep");
            let reopened_reads: Vec<_> = b
                .requests
                .log()
                .into_iter()
                .skip(before)
                .filter(|request| {
                    request.op == Op::Get
                        && expected_registry
                            .iter()
                            .any(|run| request.path.as_ref().ends_with(run))
                })
                .collect();
            assert!(
                reopened_reads
                    .iter()
                    .any(|request| request.path.as_ref().ends_with(name)),
                "the new writer loads the merged run from storage: {reopened_reads:?}"
            );
            b.ctx
                .deregister_table(TABLE)
                .expect("remove replica registration");
            b.ctx
                .register_table(TABLE, Arc::clone(&reopened) as Arc<dyn TableProvider>)
                .expect("register writer");
            assert_eq!(
                b.count_and_sum().await,
                expected(1..=9 * INDEX_MERGE_FILE_ROWS + 1)
            );
            for file in 0..9 {
                let id = file * INDEX_MERGE_FILE_ROWS + 37;
                assert_replica_point_lookup(&b, id).await;
            }
            assert_eq!(
                crate::common::lookup_index::counters(&reopened).builds_started,
                0
            );
            let coverage = reopened
                .verify_lookup_index_against_read_back()
                .await
                .expect("compare writer coverage to Vortex");
            assert_eq!((coverage.files, coverage.uncovered_files), (9, 0));
            assert!(coverage.agrees());
        }
    }
    signal_index_test_step(path, "replica-checked").await;
    let status = poll_until(
        Duration::from_secs(10),
        Duration::from_millis(50),
        async || {
            writer
                .0
                .try_wait()
                .expect("check the writer process")
                .ok_or(())
        },
        |()| "the writer process did not finish".to_string(),
    )
    .await;
    assert!(status.success(), "the writer process exited with {status}");
}

async fn allow_lookup_run_header(
    replica: &Instance,
    matches_run: impl Fn(&Path) -> bool + Send + Sync + 'static,
) -> tokio::time::Instant {
    // Progress partway through the strict query's wait gives the body its own idle window.
    tokio::time::sleep(cayenne::metastore_layout::HEAD_CONFIRM_DEADLINE / 2).await;
    let reads = std::sync::atomic::AtomicUsize::new(0);
    let released = tokio::time::Instant::now();
    replica.requests.gate_reads(move |path| {
        matches_run(path) && reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed) > 0
    });
    released
}

async fn assert_replica_point_lookup(replica: &Instance, id: i64) {
    let sql = format!("SELECT \"OrderId\", v FROM {TABLE} WHERE \"OrderId\" = {id}");
    assert_eq!(
        replica_lookup_rows(replica, &sql).await,
        [(Some(id), Some(id * 10))]
    );
}

/// A replica that serves every version it has read reports the commit-to-serve
/// delay of the last one, which stays fixed. One with a version still waiting
/// reports that version's age, which grows.
///
/// `before_commits` was read before the writer made any commit, so it bounds
/// the delay from outside the code under test.
async fn assert_replica_lag_settled(replica: &CayenneTableProvider, before_commits: Instant) {
    let settled = replica.replica_lag().expect("replica lag");
    assert!(
        settled > Duration::ZERO && settled <= before_commits.elapsed(),
        "commit-to-serve delay {settled:?} is not within the time since the test started"
    );
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(
        replica.replica_lag(),
        Some(settled),
        "the replica's lag still grows, so a version is still waiting"
    );
}

async fn assert_replica_rows(replica: &Instance, last: i64) {
    let sql = format!("SELECT \"OrderId\", v FROM {TABLE} ORDER BY \"OrderId\"");
    let expected: Vec<_> = (1..=last).map(|id| (Some(id), Some(id * 10))).collect();
    assert_eq!(replica_lookup_rows(replica, &sql).await, expected);
}

async fn replica_lookup_rows(replica: &Instance, sql: &str) -> Vec<(Option<i64>, Option<i64>)> {
    let batches = replica
        .ctx
        .sql(sql)
        .await
        .expect("plan the replica query")
        .collect()
        .await
        .expect("run the replica query");
    batches
        .iter()
        .flat_map(|batch| {
            let column = |i: usize| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64")
            };
            column(0).iter().zip(column(1).iter())
        })
        .collect()
}

async fn assert_replica_uses_committed_run(
    replica: &Instance,
    table: &Arc<CayenneTableProvider>,
    id: i64,
) {
    use crate::common::lookup_index::counters;

    table.set_replica_view_lag(Duration::ZERO);
    let before = counters(table);
    assert_replica_point_lookup(replica, id).await;
    let after = counters(table);
    eprintln!(
        "B returned ({id}, {}) with lookup counters {after:?}",
        id * 10
    );
    assert_eq!(
        after.builds_started, 0,
        "the replica never rebuilt the writer's run"
    );
    assert_eq!(after.full - before.full, 1);
    assert_eq!(after.candidate_rows - before.candidate_rows, 1);
    let coverage = table
        .verify_lookup_index_against_read_back()
        .await
        .expect("check committed coverage");
    assert_eq!(coverage.uncovered_files, 0);
    assert!(coverage.agrees());
}

async fn assert_replica_reuses_saved_index(
    replica: &Instance,
    table: &Arc<CayenneTableProvider>,
    id: i64,
) {
    use crate::common::lookup_index::counters;

    // Check readiness without a point lookup, which can trigger the very
    // rebuild this test measures while a background load is still in flight.
    let loaded = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let coverage = table
                .verify_lookup_index_against_read_back()
                .await
                .expect("check B's published index coverage");
            if coverage.files > 0 && coverage.uncovered_files == 0 {
                return coverage;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let before = counters(table);
    assert_replica_point_lookup(replica, id).await;
    let after = counters(table);
    eprintln!(
        "B returned ({id}, {}) with lookup counters {after:?}",
        id * 10
    );
    assert_eq!(
        after.builds_started, 0,
        "B's builds_started for the writer's indexed files"
    );
    assert_eq!(after.full - before.full, 1, "B's fully indexed probes");
    assert_eq!(
        after.candidate_rows - before.candidate_rows,
        1,
        "B's indexed candidate rows"
    );
    assert!(
        loaded
            .expect("B loads coverage for the adopted files")
            .agrees()
    );
}

async fn assert_replica_index_writes(b: &Instance, replica: &Arc<CayenneTableProvider>) {
    use crate::common::lookup_index::{counters, poll_until};

    assert_replica_point_lookup(b, 37).await;
    assert_replica_point_lookup(b, 83).await;
    poll_until(
        Duration::from_secs(10),
        Duration::from_millis(50),
        async || {
            let counts = counters(replica);
            if counts.builds_published + counts.builds_unpublished >= counts.builds_started {
                Ok(())
            } else {
                Err(counts)
            }
        },
        |last| format!("B's lookup builds did not settle: {last:?}"),
    )
    .await;
    assert!(!b.writes_dataset());
    let writes: Vec<_> = b
        .writes()
        .into_iter()
        .filter(|request| request.contains("/_lookup_index/"))
        .collect();
    eprintln!("B's lookup-index writes: {writes:?}");
    assert_eq!(writes, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_loads_the_writers_saved_index_for_files_it_adopts() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_loads_the_writers_saved_index_for_files_it_adopts",
        ReplicaIndexCheck::Reuse,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_writes_nothing_under_lookup_index() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_writes_nothing_under_lookup_index",
        ReplicaIndexCheck::NoWrites,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_loads_the_writers_saved_index_after_compaction() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_loads_the_writers_saved_index_after_compaction",
        ReplicaIndexCheck::Compaction,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_loads_the_writers_saved_index_for_a_large_append() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_loads_the_writers_saved_index_for_a_large_append",
        ReplicaIndexCheck::LargeAppend,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_loads_the_writers_saved_index_with_the_first_load() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_loads_the_writers_saved_index_with_the_first_load",
        ReplicaIndexCheck::FirstLoad,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_loads_the_writers_saved_index_with_a_full_refresh() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_loads_the_writers_saved_index_with_a_full_refresh",
        ReplicaIndexCheck::FullRefresh,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_lookup_run_upload_leaves_committed_rows_unchanged() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_refused_lookup_run_upload_leaves_committed_rows_unchanged",
        ReplicaIndexCheck::UploadFailure,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_completes_during_lookup_run_upload() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Arc::new(Instance::start(&objects, "a", LEASE).await);
    let writer = create_indexed_writer(&a).await;
    a.insert(1, 50).await.expect("commit initial rows");
    let _hold = writer.persist_lookup_index_for_snapshot().await;
    a.requests.arm(Op::Put, is_lookup_run, Fault::Hold);
    let append = tokio::spawn({
        let a = Arc::clone(&a);
        async move { a.insert(51, 100).await }
    });
    let upload = tokio::time::timeout(Duration::from_secs(15), a.requests.wait_held(None))
        .await
        .expect("append reaches the lookup-run PUT");
    let query = tokio::time::timeout(Duration::from_secs(3), assert_replica_rows(&a, 50)).await;
    a.requests.deliver(upload).await.expect("deliver the PUT");
    a.requests.answer(upload).expect("release the PUT response");
    tokio::time::timeout(Duration::from_secs(15), append)
        .await
        .expect("append completes after the PUT")
        .expect("append task")
        .expect("append commits");
    query.expect("query completes while the lookup-run PUT is held");
    assert_replica_rows(&a, 100).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lookup_index_retires_merged_inputs_during_ingest() {
    use crate::common::lookup_index::poll_until;

    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Arc::new(Instance::start(&objects, "a", LEASE).await);
    let writer = create_indexed_writer(&a).await;
    let hold = writer.persist_lookup_index_for_snapshot().await;
    assert!(hold.is_held());
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;
    for file in 0..8 {
        a.insert(
            file * INDEX_MERGE_FILE_ROWS + 1,
            (file + 1) * INDEX_MERGE_FILE_ROWS,
        )
        .await
        .expect("write a merge input");
    }
    let before = registered_runs(&a, &table_id).await;
    assert_eq!(before.len(), 8);
    let trigger_end = 9 * INDEX_MERGE_FILE_ROWS + 1;
    a.insert(8 * INDEX_MERGE_FILE_ROWS + 1, trigger_end)
        .await
        .expect("trigger a merge while persistence is held");

    a.requests.arm(Op::Put, is_lookup_run, Fault::Hold);
    let append = tokio::spawn({
        let a = Arc::clone(&a);
        async move { a.insert(trigger_end + 1, trigger_end + 2).await }
    });
    let upload = tokio::time::timeout(Duration::from_secs(15), a.requests.wait_held(None))
        .await
        .expect("next append reaches its run PUT");
    drop(hold);

    let merged_rows = u64::try_from(4 * INDEX_MERGE_FILE_ROWS).expect("positive row count");
    poll_until(
        Duration::from_secs(10),
        Duration::from_millis(25),
        async || {
            let records = a
                .catalog
                .list_index_runs(&table_id)
                .await
                .expect("list runs");
            let merges = records
                .iter()
                .filter(|run| run.row_count == merged_rows)
                .count();
            (merges == 1).then_some(()).ok_or(merges)
        },
        |merges| format!("expected one committed four-file merge during ingest, found {merges}"),
    )
    .await;
    let _sync = writer.persist_lookup_index_for_snapshot().await;
    let during = registered_runs(&a, &table_id).await;
    let retired = before.iter().filter(|run| !during.contains(run)).count();
    a.requests
        .deliver(upload)
        .await
        .expect("deliver the pending PUT");
    a.requests.answer(upload).expect("release the PUT response");
    tokio::time::timeout(Duration::from_secs(15), append)
        .await
        .expect("append completes after the PUT")
        .expect("append task")
        .expect("append commits");
    assert_eq!(
        retired, 4,
        "four merged inputs retire while a later append is pending"
    );
    assert_eq!(
        during.len(),
        6,
        "keep the merged run and the five inputs it did not replace"
    );
    assert_replica_rows(&a, trigger_end + 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lookup_index_large_upload_uses_multipart_and_aborts_a_failed_part() {
    const ROWS: i64 = 1_500_000;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", INDEX_TEST_LEASE).await;
    let writer = create_indexed_writer(&a).await;
    let hold = writer.persist_lookup_index_for_snapshot().await;
    assert!(hold.is_held());
    a.requests
        .arm(Op::MultipartPart, is_lookup_run, Fault::Fail);
    let error = a
        .insert(1, ROWS)
        .await
        .expect_err("a failed lookup-run part must fail the write");
    assert!(
        error
            .to_string()
            .contains("MultipartPart failed before I/O"),
        "{error}"
    );
    let uploads = || {
        a.requests
            .log()
            .into_iter()
            .filter(|request| is_lookup_run(&request.path))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        uploads()
            .iter()
            .filter(|request| request.op == Op::MultipartAbort && request.result.is_ok())
            .count(),
        1
    );
    assert_eq!(
        registered_runs(&a, writer.table_id()).await,
        Vec::<String>::new()
    );
    assert_eq!(stored_run_files(&objects).await, Vec::<String>::new());
    assert_eq!(a.count_and_sum().await, (0, 0));
    a.insert(1, ROWS).await.expect("retry the multipart write");
    assert_eq!(
        uploads()
            .iter()
            .filter(|request| request.op == Op::MultipartComplete && request.result.is_ok())
            .count(),
        1
    );
    assert_eq!(
        uploads()
            .iter()
            .filter(|request| request.op == Op::Put)
            .count(),
        0
    );
    assert_eq!(a.count_and_sum().await, expected(1..=ROWS));
    let reopened = index_test_builder(&a, &a.data_url).open(TABLE);
    drop(hold);
    let replica = reopened.await.expect("load the saved multipart run");
    let coverage = replica
        .verify_lookup_index_against_read_back()
        .await
        .expect("verify saved coverage");
    assert_eq!(coverage.uncovered_files, 0);
    assert_eq!(
        coverage.keys_compared,
        usize::try_from(ROWS).expect("positive row count")
    );
    assert!(coverage.agrees(), "{coverage:?}");
}

#[derive(Debug, Default)]
struct RefuseIndexEncodingPool {
    inner: datafusion::execution::memory_pool::UnboundedMemoryPool,
    builder: std::sync::OnceLock<usize>,
    refused: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Display for RefuseIndexEncodingPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("lookup-run encoding fault pool")
    }
}

impl datafusion::execution::memory_pool::MemoryPool for RefuseIndexEncodingPool {
    fn name(&self) -> &'static str {
        "lookup-run encoding fault pool"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, bytes: usize) {
        self.inner.shrink(reservation, bytes);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::error::Result<()> {
        let consumer = reservation.consumer();
        // Admit the one write observer and the published index. Refuse the
        // separate build reservation taken to serialize that run for upload.
        if consumer.name() == "cayenne_index_build:orders"
            && *self.builder.get_or_init(|| consumer.id()) != consumer.id()
        {
            self.refused
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Err(datafusion::error::DataFusionError::ResourcesExhausted(
                "injected lookup-run encoding refusal".into(),
            ));
        }
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lookup_index_encoding_refusal_keeps_writer_coverage() {
    use crate::common::lookup_index::{counters, poll_until};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut a = Instance::start(&objects, "a", LEASE).await;
    let pool = Arc::new(RefuseIndexEncodingPool::default());
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as _)
        .build_arc()
        .expect("runtime with encoding refusal");
    a.ctx = SessionContext::new_with_config_rt(datafusion::prelude::SessionConfig::new(), runtime);
    let writer = create_indexed_writer(&a).await;
    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;
    let hold = writer.persist_lookup_index_for_snapshot().await;
    a.insert(1, 100).await.expect("commit without a saved run");
    assert_eq!(pool.refused.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(registered_runs(&a, &table_id).await, Vec::<String>::new());
    assert_replica_rows(&a, 100).await;
    assert_replica_point_lookup(&a, 43).await;
    let counts = counters(&writer);
    eprintln!("After the encoding refusal, writer lookup counters: {counts:?}");
    assert_eq!((counts.full, counts.none, counts.builds_started), (1, 0, 0));

    drop(hold);
    poll_until(
        Duration::from_secs(10),
        Duration::from_millis(25),
        async || {
            let records = a
                .catalog
                .list_index_runs(&table_id)
                .await
                .expect("list runs");
            let rows: Vec<_> = records.iter().map(|run| run.row_count).collect();
            (rows == [100]).then_some(()).ok_or(rows)
        },
        |rows| format!("background sync did not register the local run: {rows:?}"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trimmed_lookup_index_matches_replica_scan() {
    use crate::common::lookup_index::counters;
    use arrow::record_batch::RecordBatch;
    use cayenne::metadata::DeletionMode;
    use datafusion_table_providers::util::{
        column_reference::ColumnReference, on_conflict::OnConflict,
    };

    const SEED: u64 = 0x17625;
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("OrderId", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let writer = index_test_builder(&a, &a.data_url)
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: Arc::clone(&schema),
            primary_key: vec!["OrderId".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "OrderId".to_string(),
            ]))),
            base_path: a.data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                deletion_mode: DeletionMode::Key,
                target_vortex_file_size_mb: 512,
                write_concurrency: Some(2),
                compaction_background_interval_ms: 0,
                compaction_trigger_files: usize::MAX,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the indexed primary-key table");

    // Shuffle a non-NULL key domain reproducibly. Only keys from the first
    // batch repeat, so one of the two source files survives the fold.
    let mut random = SEED;
    let mut keys: Vec<i64> = (1..=128).collect();
    for last in (1..keys.len()).rev() {
        random = random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        let pick = usize::try_from((random >> 32) % (last as u64 + 1)).expect("shuffle index");
        keys.swap(last, pick);
    }
    let batch = |keys: &[i64], delta: i64| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(keys.iter().copied())),
                Arc::new(Int64Array::from_iter_values(
                    keys.iter().map(|key| key * 10 + delta),
                )),
            ],
        )
        .expect("seeded input batch")
    };
    let _hold = writer.persist_lookup_index_for_snapshot().await;
    crate::common::insert_batches(
        &writer,
        vec![
            batch(&keys[..64], 0),
            batch(&keys[64..], 0),
            batch(&keys[..16], 1),
        ],
    )
    .await
    .expect("ingest repeated keys under key deletion");
    let uploads = a
        .requests
        .log()
        .iter()
        .filter(|request| uploaded_data_file(request))
        .count();
    assert_eq!(
        uploads, 3,
        "two input files and one folded file (seed {SEED})"
    );

    let table_id = a.catalog.get_table(TABLE).await.expect("table").table_id;
    let records = a
        .catalog
        .list_index_runs(&table_id)
        .await
        .expect("committed runs");
    assert_eq!(
        records.len(),
        2,
        "one trimmed and one folded run (seed {SEED})"
    );
    assert_eq!(records.iter().map(|run| run.row_count).sum::<u64>(), 128);

    let b = Instance::start(&objects, "b", LEASE).await;
    let replica = Arc::new(
        index_test_builder(&b, &a.data_url)
            .open(TABLE)
            .await
            .expect("open replica"),
    );
    b.ctx
        .register_table(TABLE, Arc::clone(&replica) as Arc<dyn TableProvider>)
        .expect("register replica");
    replica.set_replica_view_lag(Duration::ZERO);
    let full_scan = replica_lookup_rows(
        &b,
        &format!("SELECT \"OrderId\", v FROM {TABLE} ORDER BY \"OrderId\""),
    )
    .await;
    let expected: Vec<_> = (1..=128)
        .map(|key| {
            (
                Some(key),
                Some(key * 10 + i64::from(keys[..16].contains(&key))),
            )
        })
        .collect();
    assert_eq!(full_scan, expected, "full scan for seed {SEED}");
    for row in full_scan {
        let key = row.0.expect("non-null key");
        let point = replica_lookup_rows(
            &b,
            &format!("SELECT \"OrderId\", v FROM {TABLE} WHERE \"OrderId\" = {key}"),
        )
        .await;
        assert_eq!(point, [row], "key {key}, seed {SEED}");
    }
    let counts = counters(&replica);
    eprintln!("Trimmed run replica counters for seed {SEED}: {counts:?}");
    assert_eq!((counts.full, counts.builds_started), (128, 0));
}

fn is_lookup_run(path: &Path) -> bool {
    path.as_ref().contains("/_lookup_index/")
        && FsPath::new(path.as_ref())
            .extension()
            .is_some_and(|extension| extension == "run")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_serves_the_previous_version_while_a_saved_run_loads() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_serves_the_previous_version_while_a_saved_run_loads",
        ReplicaIndexCheck::Loading,
    ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_reports_lag_until_its_saved_index_loads() {
    use crate::common::lookup_index::poll_until;
    use crate::object_native_replica_test::{mirror_copy_test_objects, open_read_replica};

    if let Some(directory) = std::env::var_os(INDEX_WRITER_DIRECTORY) {
        write_saved_indexes(&PathBuf::from(directory), ReplicaIndexCheck::Loading).await;
        return;
    }
    let directory = tempfile::tempdir().expect("temporary writer location");
    let path = directory.path();
    tokio::fs::create_dir(path.join("objects"))
        .await
        .expect("create the writer's store directory");
    let mut writer = IndexTestWriter(
        Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--nocapture",
                "--exact",
                "object_native_writer_lease_test::a_copy_reports_lag_until_its_saved_index_loads",
            ])
            .env(INDEX_WRITER_DIRECTORY, path)
            .spawn()
            .expect("start the writer process"),
    );
    wait_for_index_test_step(path, "table-created").await;
    let writer_store = index_test_store(path);
    let copy_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    mirror_copy_test_objects(&writer_store, &copy_store).await;
    let requests = Arc::new(FaultStore::new(Arc::clone(&copy_store)));
    let store = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let native = Arc::new(
        open_read_replica(Arc::clone(&store))
            .await
            .expect("open the replicated catalog"),
    );
    let metadata = native.get_table(TABLE).await.expect("copy metadata");
    let copy = Instance {
        requests,
        store,
        catalog: Arc::clone(&native) as Arc<dyn MetadataCatalog>,
        native,
        ctx: SessionContext::new(),
        data_url: metadata.path,
    };
    let replica = Arc::new(
        index_test_builder(&copy, &copy.data_url)
            .open(TABLE)
            .await
            .expect("open the indexed copy"),
    );
    copy.ctx
        .register_table(TABLE, Arc::clone(&replica) as Arc<dyn TableProvider>)
        .expect("register the copy's table");
    assert_replica_rows(&copy, 100).await;
    let first_revision = replica
        .follow_committed_revision()
        .await
        .expect("select the initial copy revision");
    let initial_runs = registered_runs(&copy, &metadata.table_id).await;
    assert_eq!(initial_runs.len(), 1);
    replica.set_replica_view_lag(Duration::from_millis(1));
    copy.requests.gate_reads(is_lookup_run);
    signal_index_test_step(path, "replica-open").await;
    wait_for_index_test_step(path, "runs-registered").await;
    mirror_copy_test_objects(&writer_store, &copy_store).await;
    poll_until(
        Duration::from_secs(10),
        Duration::from_millis(20),
        async || {
            let runs = registered_runs(&copy, &metadata.table_id).await;
            if runs.len() == 2 && runs.contains(&initial_runs[0]) {
                Ok(())
            } else {
                Err(runs)
            }
        },
        |runs| format!("the follower did not publish the new run: {runs:?}"),
    )
    .await;
    assert_eq!(
        replica
            .follow_committed_revision()
            .await
            .expect("confirm the new version without waiting for the run"),
        first_revision
    );
    tokio::time::timeout(Duration::from_secs(3), copy.requests.wait_gated(1))
        .await
        .expect("the copy started fetching the new run");
    tokio::time::timeout(Duration::from_secs(2), assert_replica_rows(&copy, 100))
        .await
        .expect("the previous rows stay readable during the blocked load");

    let first_start = Instant::now();
    let first_lag = replica.replica_lag().expect("initial blocked lag");
    let first_end = Instant::now();
    // Measure the change in lag while the same GET is held at the gate.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let second_start = Instant::now();
    let second_lag = replica.replica_lag().expect("later blocked lag");
    let second_end = Instant::now();
    copy.requests.open_reads();
    replica.set_replica_view_lag(Duration::ZERO);
    tokio::time::timeout(Duration::from_secs(10), assert_replica_rows(&copy, 200))
        .await
        .expect("the copy serves the new rows after loading the run");
    let settled = replica.replica_lag().expect("settled lag");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let settled_later = replica.replica_lag().expect("later settled lag");
    signal_index_test_step(path, "replica-checked").await;
    assert!(writer.0.wait().expect("wait for writer").success());

    let increment = second_lag.saturating_sub(first_lag);
    let shortest = second_start.duration_since(first_end);
    let longest = second_end.duration_since(first_start);
    let resolution = Duration::from_millis(1);
    assert!(
        (shortest.saturating_sub(resolution)..=longest + resolution).contains(&increment),
        "the lag should grow while the run is blocked: {first_lag:?} -> {second_lag:?} over {shortest:?}"
    );
    assert_eq!(
        settled, settled_later,
        "the lag stops growing after adoption"
    );
    assert!(
        settled >= shortest,
        "settled lag {settled:?} should include at least {shortest:?} of blocked loading"
    );
    assert!(
        settled >= second_lag,
        "settled lag {settled:?} should include the last waiting age {second_lag:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_refreshes_the_scan_view_after_loading() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_refreshes_the_scan_view_after_loading",
        ReplicaIndexCheck::FreshAfterLoad,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_strict_scan_does_not_chase_the_head() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_strict_scan_does_not_chase_the_head",
        ReplicaIndexCheck::MovingHead,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_adopts_after_a_stalled_run_get() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_adopts_after_a_stalled_run_get",
        ReplicaIndexCheck::Stalled,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_reconfirms_the_head_after_a_lookup_index_task_panics() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_reconfirms_the_head_after_a_lookup_index_task_panics",
        ReplicaIndexCheck::PanickedLoad,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_keeps_a_build_published_during_follow() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_keeps_a_build_published_during_follow",
        ReplicaIndexCheck::ConcurrentBuild,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_despite_persistent_run_get_failure() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_follows_despite_persistent_run_get_failure",
        ReplicaIndexCheck::StuckFetch,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_despite_persistent_run_get_failure_in_strict_mode() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_follows_despite_persistent_run_get_failure_in_strict_mode",
        ReplicaIndexCheck::StrictFetch,
    ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_when_run_memory_is_refused() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_follows_when_run_memory_is_refused",
        ReplicaIndexCheck::RefusedRun,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_follows_when_publish_scratch_is_refused() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_follows_when_publish_scratch_is_refused",
        ReplicaIndexCheck::ScratchRefused,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_scans_a_file_when_its_registered_run_disappears() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_scans_a_file_when_its_registered_run_disappears",
        ReplicaIndexCheck::Missing,
    ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_scans_a_file_when_its_registered_run_has_a_bad_checksum() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_scans_a_file_when_its_registered_run_has_a_bad_checksum",
        ReplicaIndexCheck::Corrupt,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_loads_a_large_saved_run_in_bounded_ranges() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_loads_a_large_saved_run_in_bounded_ranges",
        ReplicaIndexCheck::Ranged,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_skips_a_merged_run_whose_files_it_already_indexes() {
    check_replica_saved_index(
        "object_native_writer_lease_test::a_replica_skips_a_merged_run_whose_files_it_already_indexes",
        ReplicaIndexCheck::Merge,
    ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_reopen_rejects_a_merged_run_overlapping_its_inputs() {
    use key_index::tiered::RunBuilder;
    let (a, objects, _table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("write the first file");
    let (_, stored) = wait_for_runs(&a, &objects, &table_id, "persist first run", |r, _| {
        r.len() == 1
    })
    .await;
    let run_file_name = |path: &str| path.rsplit('/').next().expect("object name").to_string();
    let first_run = stored[0].clone();
    a.insert(101, 200).await.expect("write the second file");
    let (registered, stored) =
        wait_for_runs(&a, &objects, &table_id, "persist second run", |r, _| {
            r.len() == 2
        })
        .await;
    let second_run = stored
        .iter()
        .find(|path| **path != first_run)
        .expect("second run");

    let files = async |path: &str| {
        let bytes = objects
            .get(&Path::from(path))
            .await
            .expect("get input run")
            .bytes()
            .await
            .expect("run bytes");
        let run = key_index::tiered::IndexRun::from_bytes(&bytes).expect("decode input run");
        assert_eq!(run.files().len(), 1);
        run.files()[0].to_string()
    };
    let first_file = files(&first_run).await;
    let second_file = files(second_run).await;
    let directory = first_run.rsplit_once('/').expect("run directory").0;
    let key = registered[0].split_once('/').expect("index key").0;
    let encoder =
        key_index::KeyEncoder::new(vec![key_index::KeyField::new(DataType::Int64, false)])
            .expect("encode v");

    // The registry is sorted by name. Choose test run names ordered first
    // input, merge, second input so the merge overlaps when it publishes.
    let make_run = |files: &[(&str, i64)], range: std::ops::Range<u8>| {
        (0..256)
            .find_map(|nonce| {
                let mut builder = RunBuilder::new(encoder.clone());
                for &(file, first) in files {
                    let keys: arrow::array::ArrayRef = Arc::new(Int64Array::from_iter_values(
                        (first..first + 100).map(|id| id * 10),
                    ));
                    builder
                        .add_batch(file, 0, &[keys])
                        .expect("index the real file");
                }
                builder
                    .add_file(&format!("retired-{nonce}.vortex"))
                    .expect("vary the name with a retired file");
                let run = builder.finish().expect("encode the registered run");
                range
                    .contains(&run.file_name().as_bytes()[0])
                    .then_some(run)
            })
            .expect("ordered run fixture")
    };
    let first = make_run(&[(&first_file, 1)], b'0'..b'4');
    let merged = make_run(&[(&first_file, 1), (&second_file, 101)], b'4'..b'8');
    let second = make_run(&[(&second_file, 101)], b'8'..b'g');
    assert_ne!(first.file_name(), run_file_name(&first_run));
    let expected_runs = vec![first.file_name(), second.file_name()];
    // An index sync of the first table unregisters every run that table does not hold,
    // so also the runs registered below. An open without index persistence ends them.
    // Its orphan sweep retires a run file that it lists before the run is registered.
    let unpersisted = a
        .builder(&a.data_url)
        .with_secondary_indexes(vec![vec!["v".to_string()]])
        .with_index_persistence(IndexPersistence::Disabled)
        .open(TABLE)
        .await
        .expect("end the first table's index syncs");
    unpersisted.wait_for_orphan_sweep().await;
    for record in &registered {
        let (key, name) = record.split_once('/').expect("registered run key");
        a.catalog
            .remove_index_run(&table_id, key, name)
            .await
            .expect("replace the fixture registry");
    }
    for run in [first, merged, second] {
        let name = run.file_name();
        let bytes = run.to_bytes();
        let size = bytes.len() as u64;
        objects
            .put(&Path::from(format!("{directory}/{name}")), bytes.into())
            .await
            .expect("write the run fixture");
        a.catalog
            .register_index_run(&cayenne::metadata::IndexRunRecord {
                table_id: table_id.clone(),
                index_key: key.to_string(),
                run_name: name,
                row_count: run.len() as u64,
                size_bytes: size,
            })
            .await
            .expect("register the run fixture");
    }
    let reopened = a
        .builder(&a.data_url)
        .with_secondary_indexes(vec![vec!["v".to_string()]])
        .open(TABLE)
        .await
        .expect("reopen the writer");
    assert!(a.writes_dataset());
    let coverage = reopened
        .verify_lookup_index_against_read_back()
        .await
        .expect("compare to Vortex");
    assert_eq!((coverage.files, coverage.uncovered_files), (2, 0));
    assert!(coverage.agrees(), "{coverage:?}");
    eprintln!(
        "Writer reopen held runs {:?}; original input runs {expected_runs:?}",
        coverage.runs_per_shape
    );
    assert_eq!(coverage.runs_per_shape, [expected_runs]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_reopen_keeps_a_run_after_a_transient_get_failure() {
    let (a, objects, _table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("write a file");
    let (before, stored) = wait_for_runs(&a, &objects, &table_id, "persist one run", |r, f| {
        r.len() == 1 && f.len() == 1
    })
    .await;
    let path = Path::from(stored[0].as_str());
    a.requests.arm(Op::Get, move |p| *p == path, Fault::Fail);
    let builder = || {
        a.builder(&a.data_url)
            .with_secondary_indexes(vec![vec!["v".to_string()]])
    };
    let failed = builder()
        .open(TABLE)
        .await
        .expect("open the writer with the transient GET failure");
    let coverage = failed
        .verify_lookup_index_against_read_back()
        .await
        .expect("compare after the failed GET");
    assert_eq!((coverage.files, coverage.uncovered_files), (0, 1));
    let after = registered_runs(&a, &table_id).await;
    eprintln!("Registered runs after transient GET failure: {after:?}; before: {before:?}");
    assert_eq!(after, before);
    assert_eq!(stored_run_files(&objects).await, stored);
    let retried = builder()
        .open(TABLE)
        .await
        .expect("retry by opening the writer again");
    let coverage = retried
        .verify_lookup_index_against_read_back()
        .await
        .expect("compare the retried loader to Vortex");
    assert_eq!((coverage.files, coverage.uncovered_files), (1, 0));
    assert!(coverage.agrees());
    let retried = Arc::new(retried);
    a.ctx
        .deregister_table(TABLE)
        .expect("remove the first writer");
    a.ctx
        .register_table(TABLE, Arc::clone(&retried) as Arc<dyn TableProvider>)
        .expect("register the reopened writer");
    let sql = format!("SELECT id, v FROM {TABLE} WHERE v = 370");
    assert_eq!(replica_lookup_rows(&a, &sql).await, [(Some(37), Some(370))]);
    let counters = crate::common::lookup_index::counters(&retried);
    assert_eq!((counters.full, counters.builds_started), (1, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_open_keeps_other_runs_after_a_transient_get_failure() {
    let (a, objects, _table, table_id) = indexed_instance().await;
    for (first, last) in [(1, 100), (101, 200)] {
        a.insert(first, last).await.expect("write one indexed file");
        let count = usize::try_from(last / 100).expect("positive file count");
        wait_for_runs(
            &a,
            &objects,
            &table_id,
            "persist a run for each file",
            |r, f| r.len() == count && f.len() == count,
        )
        .await;
    }
    let data_url = a.catalog.get_table(TABLE).await.expect("shared table").path;
    let b = Instance::start(&objects, "b", LEASE).await;
    assert!(!b.writes_dataset());
    let run = Path::from(stored_run_files(&objects).await[0].as_str());
    b.requests.arm(Op::Get, move |p| *p == run, Fault::Fail);
    let opened = Arc::new(
        b.builder(&data_url)
            .with_secondary_indexes(vec![vec!["v".to_string()]])
            .open(TABLE)
            .await
            .expect("open the replica with one failed GET"),
    );
    let coverage = opened
        .verify_lookup_index_against_read_back()
        .await
        .expect("compare the loaded run to Vortex");
    eprintln!(
        "Replica open after one transient GET failure: {} files covered and {} uncovered",
        coverage.files, coverage.uncovered_files
    );
    assert_eq!((coverage.files, coverage.uncovered_files), (1, 1));
    assert!(coverage.agrees());
    b.ctx
        .register_table(TABLE, opened)
        .expect("register replica");
    assert_eq!(b.count_and_sum().await, expected(1..=200));
}

/// A run file no run is registered for, as a sync that stopped before
/// registering it leaves, over a data file that is gone: no run over that
/// file is ever built again, so loading the persisted index retires the
/// file, and the retirement sweep deletes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unregistered_run_over_a_gone_data_file_is_retired_and_deleted() {
    let (a, objects, _table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let (registered, stored) =
        wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
            !r.is_empty() && f.len() == r.len()
        })
        .await;
    let key = registered[0].split_once('/').expect("key/run").0;
    let (stray_name, stray_bytes) = run_file(&["01b0000000000000000000000000000a_00000.vortex"]);
    let stray = stored[0].replace(
        registered[0].split_once('/').expect("key/run").1,
        &stray_name,
    );
    objects
        .put(&Path::from(stray.as_str()), PutPayload::from(stray_bytes))
        .await
        .expect("plant the run file");

    let reopened = Arc::new(
        a.builder(&a.data_url)
            .with_secondary_indexes(vec![vec!["v".to_string()]])
            .open(TABLE)
            .await
            .expect("reopen"),
    );
    let retired = a
        .catalog
        .retired_files(&table_id)
        .await
        .expect("retired files")
        .expect("settled");
    assert!(
        retired.contains(&format!("_lookup_index/{key}/{stray_name}")),
        "the run file is retired: {retired:?}"
    );
    assert!(
        stored_run_files(&objects).await.contains(&stray),
        "and not deleted before the retention"
    );
    reopened.reclaim_retired_snapshots_now().await;
    let files = stored_run_files(&objects).await;
    assert_eq!(
        (files.contains(&stray), files.contains(&stored[0])),
        (false, true),
        "the retirement sweep deletes it and keeps the registered run's file: {files:?}"
    );
}

/// A run file no run is registered for whose data files are all still live
/// is kept when the persisted index loads: the same run, built again, has the
/// same name and registers that file, and deleting it could remove the file
/// that registration names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unregistered_run_over_live_data_files_is_kept() {
    let (a, objects, _table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let (registered, stored) =
        wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
            !r.is_empty() && f.len() == r.len()
        })
        .await;
    // Unregistered with its file left, as a sync that wrote the file and
    // stopped before registering it leaves it.
    let (key, name) = registered[0].split_once('/').expect("key/run");
    a.catalog
        .remove_index_run(&table_id, key, name)
        .await
        .expect("unregister");

    let reopened = Arc::new(
        a.builder(&a.data_url)
            .with_secondary_indexes(vec![vec!["v".to_string()]])
            .open(TABLE)
            .await
            .expect("reopen"),
    );
    let retired = a
        .catalog
        .retired_files(&table_id)
        .await
        .expect("retired files")
        .expect("settled");
    assert!(
        !retired.iter().any(|key| key.starts_with("_lookup_index/")),
        "no run file is retired: {retired:?}"
    );
    reopened.reclaim_retired_snapshots_now().await;
    assert_eq!(
        stored_run_files(&objects).await,
        stored,
        "the run file is kept"
    );
}

/// After a compaction the runs over the files it replaced are no longer
/// wanted, but those files stay readable for the retention: their run files
/// are unregistered and kept. Once the replaced files are deleted and
/// forgotten, the next sync retires those run files, and the retirement
/// sweep deletes them. The new run's file is kept throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_file_is_deleted_only_once_a_data_file_it_covers_is_gone() {
    let (a, objects, table, table_id) = indexed_instance().await;
    for i in 0..3 {
        a.insert(i * 100 + 1, (i + 1) * 100)
            .await
            .expect("A writes");
    }
    let (before, _) = wait_for_runs(&a, &objects, &table_id, "three runs persist", |r, f| {
        r.len() >= 3 && f.len() == r.len()
    })
    .await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !table.force_full_compaction().await.expect("compaction") {
        assert!(Instant::now() < deadline, "the compaction never ran");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    table.drain_in_flight_maintenance().await.expect("drain");
    let old = |name: &String| before.contains(name);
    // The old runs are unregistered and their files kept.
    let (after, stored) = wait_for_runs(
        &a,
        &objects,
        &table_id,
        "the old runs are unregistered",
        |r, _| !r.is_empty() && !r.iter().any(old),
    )
    .await;
    for run in &before {
        assert!(
            stored.iter().any(|path| path.ends_with(run.as_str())),
            "{run}'s file is kept while its data files are retired: {stored:?}"
        );
    }
    // The replaced data files are deleted and forgotten; a later write's sync
    // retires the old run files, and the retirement sweep deletes them.
    table.reclaim_retired_snapshots_now().await;
    a.insert(301, 400).await.expect("A writes again");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let retired = a
            .catalog
            .retired_files(&table_id)
            .await
            .expect("retired files")
            .unwrap_or_default();
        if before
            .iter()
            .all(|run| retired.contains(&format!("_lookup_index/{run}")))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the old run files were not retired: {retired:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    table.reclaim_retired_snapshots_now().await;
    let files = stored_run_files(&objects).await;
    for run in &before {
        assert!(
            !files.iter().any(|path| path.ends_with(run.as_str())),
            "{run}'s file is deleted once its data files are gone: {files:?}"
        );
    }
    for run in &after {
        assert!(
            files.iter().any(|path| path.ends_with(run.as_str())),
            "the new run {run}'s file is kept: {files:?}"
        );
    }
    assert_eq!(a.count_and_sum().await, expected(1..=400));
}

/// A compaction records its new snapshot's manifest, and stops holding the
/// snapshot's files as uncommitted uploads, before the snapshot goes live.
/// A file named only by that manifest is not gone: the snapshot may still go
/// live, and a run over it built again. A run over it is neither retired nor
/// refused registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_over_a_file_of_a_snapshot_not_yet_live_is_not_retired() {
    let (a, _objects, _table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let file = "01b0000000000000000000000000000c_00000.vortex";
    a.catalog
        .replace_snapshot_files(
            &table_id,
            "01b00000-0000-7000-8000-00000000000c",
            &[cayenne::metadata::SnapshotFile {
                table_id: table_id.clone(),
                snapshot_id: "01b00000-0000-7000-8000-00000000000c".to_string(),
                file_path: file.to_string(),
                row_count: 1,
                file_size_bytes: 1,
                min_sequence: 1,
                max_sequence: 1,
                digest: None,
                e_tag: None,
                recorded_statistics: None,
                partition_values: None,
                sketch_pending: false,
                layout: None,
            }],
        )
        .await
        .expect("record the manifest of a snapshot not yet live");
    let native = a
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("the object-native catalog");
    let (name, bytes) = run_file(&[file]);
    let key = "50c8036caa9bfa1774ae2bf50241a307";
    let run_key = format!("_lookup_index/{key}/{name}");
    let none = std::collections::HashSet::new();
    let retired = native
        .retire_index_run(&table_id, key, &name, &[file.to_string()], &run_key, &none)
        .await
        .expect("retire");
    let registered = native
        .register_index_run_covering(
            &cayenne::metadata::IndexRunRecord {
                table_id: table_id.clone(),
                index_key: key.to_string(),
                run_name: name.clone(),
                row_count: 1,
                size_bytes: bytes.len() as u64,
            },
            &[file.to_string()],
            &run_key,
            &none,
        )
        .await
        .expect("register");
    assert_eq!(
        (retired, registered),
        (false, true),
        "a run over a file only a not-yet-live snapshot's manifest names is kept and may register"
    );
}

/// Sweeps the table's orphan files, again while another sweep is deleting the
/// table's files: a sweep that finds one under way deletes nothing and says so,
/// and the retirement sweep runs in the background after a compaction.
async fn sweep_orphans(
    table: &CayenneTableProvider,
) -> cayenne::provider::orphan_sweep::OrphanSweep {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let swept = table.sweep_orphan_files_now().await.expect("sweep");
        if swept.skipped != Some("another sweep is deleting the table's files") {
            return swept;
        }
        assert!(
            Instant::now() < deadline,
            "the sweep that was deleting the table's files never ended: {swept:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Removing a table's last index unregisters its runs; while the data files
/// they cover can still be read, their files are kept, since the same index
/// added back would build the same runs under the same names. No index sync
/// runs any more to reconsider them, so the orphan sweep retires each once a
/// data file it covers is gone, and the retirement sweep deletes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_indexs_run_files_are_reclaimed_once_their_data_files_are_gone() {
    let (a, objects, _table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let (_, stored) = wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
        !r.is_empty() && f.len() == r.len()
    })
    .await;

    // The index is removed: the table opens with none.
    let plain = Arc::new(a.builder(&a.data_url).open(TABLE).await.expect("reopen"));
    let _ = a.ctx.deregister_table(TABLE);
    a.ctx
        .register_table(
            TABLE,
            Arc::clone(&plain) as Arc<dyn datafusion::datasource::TableProvider>,
        )
        .expect("register");
    let (registered, kept) = wait_for_runs(
        &a,
        &objects,
        &table_id,
        "the runs are unregistered",
        |r, _| r.is_empty(),
    )
    .await;
    assert_eq!(
        (registered, kept.clone()),
        (Vec::<String>::new(), stored.clone()),
        "unregistered, and their files kept while their data files are live"
    );
    let swept = sweep_orphans(&plain).await;
    assert_eq!(
        swept.retired_index_runs,
        Vec::<String>::new(),
        "nothing retired while the data files are live"
    );

    // The data file is rewritten, and the old one deleted and forgotten.
    let deadline = Instant::now() + Duration::from_secs(20);
    while !plain.force_full_compaction().await.expect("compaction") {
        assert!(Instant::now() < deadline, "the compaction never ran");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    plain.drain_in_flight_maintenance().await.expect("drain");
    plain.reclaim_retired_snapshots_now().await;
    let swept = sweep_orphans(&plain).await;
    assert_eq!(
        swept.retired_index_runs.len(),
        kept.len(),
        "the orphan sweep retires the kept run files: {swept:?}"
    );
    plain.reclaim_retired_snapshots_now().await;
    assert_eq!(
        stored_run_files(&objects).await,
        Vec::<String>::new(),
        "and the retirement sweep deletes them"
    );
    assert_eq!(a.count_and_sum().await, expected(1..=100));
}

/// A run over a hundred thousand data files, whose file list alone is
/// larger than four MiB, left unregistered after its data files are gone: the
/// orphan sweep reads its whole file list, retires it, and the retirement
/// sweep deletes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unregistered_run_with_a_long_file_list_is_reclaimed() {
    let (a, objects, table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let (registered, stored) =
        wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
            !r.is_empty() && f.len() == r.len()
        })
        .await;
    let names: Vec<String> = (0..100_000)
        .map(|i| format!("01b0000000000000000000000000{i:06}_00000.vortex"))
        .collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let (run_name, run_bytes) = run_file(&refs);
    let list_bytes: usize = names.iter().map(|name| name.len() + 4).sum();
    assert!(
        list_bytes > 4 * 1024 * 1024,
        "the file list alone is {list_bytes} bytes"
    );
    let run_path = stored[0].replace(registered[0].split_once('/').expect("key/run").1, &run_name);
    objects
        .put(&Path::from(run_path.as_str()), PutPayload::from(run_bytes))
        .await
        .expect("plant the run file");

    let swept = table.sweep_orphan_files_now().await.expect("sweep");
    let key = registered[0].split_once('/').expect("key/run").0;
    assert_eq!(
        swept.retired_index_runs,
        vec![format!("_lookup_index/{key}/{run_name}")],
        "the orphan sweep reads the whole file list and retires the run"
    );
    table.reclaim_retired_snapshots_now().await;
    assert!(
        !stored_run_files(&objects).await.contains(&run_path),
        "the retirement sweep deletes it"
    );
}

/// A run file the orphan sweep retires, with no data-file orphan beside it,
/// still starts its retention and is deleted by the retirement sweep once the
/// retention passes, as on an idle table no later write reconsiders.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_file_only_the_orphan_sweep_retires_is_deleted_after_the_retention() {
    let (a, objects, table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let (registered, stored) =
        wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
            !r.is_empty() && f.len() == r.len()
        })
        .await;
    let (run_name, run_bytes) = run_file(&["01b0000000000000000000000000000e_00000.vortex"]);
    let run_path = stored[0].replace(registered[0].split_once('/').expect("key/run").1, &run_name);
    objects
        .put(&Path::from(run_path.as_str()), PutPayload::from(run_bytes))
        .await
        .expect("plant the run file");
    let swept = table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(
        (swept.retired.clone(), swept.retired_index_runs.len()),
        (Vec::<String>::new(), 1),
        "only the run file is retired: {swept:?}"
    );
    // The retention passes on the timers already running, and the retirement
    // sweep runs; nothing observes the retired set afresh first.
    table.elapse_data_file_retention();
    table.sweep_retired_snapshot_dirs_now().await;
    assert!(
        !stored_run_files(&objects).await.contains(&run_path),
        "the retirement sweep deletes the run file"
    );
}

/// A file the orphan sweep could not read as a run, later rewritten under the
/// same name with a valid run over data files that are gone, is read again
/// and retired: what the sweep remembers of a file holds only while the file
/// is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewritten_run_file_is_read_again() {
    let (a, objects, table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let (registered, stored) =
        wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
            !r.is_empty() && f.len() == r.len()
        })
        .await;
    let (run_name, run_bytes) = run_file(&["01b0000000000000000000000000000f_00000.vortex"]);
    let run_path = Path::from(
        stored[0]
            .replace(registered[0].split_once('/').expect("key/run").1, &run_name)
            .as_str(),
    );
    objects
        .put(&run_path, PutPayload::from_static(b"not a run file"))
        .await
        .expect("plant a damaged run file");
    let swept = table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(
        swept.retired_index_runs,
        Vec::<String>::new(),
        "a file that cannot be read as a run is left"
    );
    objects
        .put(&run_path, PutPayload::from(run_bytes))
        .await
        .expect("rewrite it as a valid run");
    let swept = table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(
        swept.retired_index_runs.len(),
        1,
        "the rewritten file is read again and retired: {swept:?}"
    );
}

/// One instance that loads several datasets, for the tests of write units.
struct Node {
    store: Arc<dyn ObjectStore>,
    catalog: Arc<ObjectNativeCatalog>,
    ctx: SessionContext,
}

impl Node {
    async fn start(
        objects: &Arc<dyn ObjectStore>,
        identity: &'static str,
        units: cayenne::metastore::object_native::WriteUnits,
    ) -> Self {
        let store = Arc::clone(objects);
        let catalog = ObjectNativeCatalog::open_or_create_at_with_units(
            Arc::clone(&store),
            Path::from(crate::common::LOCATION_CATALOG),
            LOCATION,
            NativeCatalogConfig {
                access: Access::Leased(LeaseSettings {
                    duration: LEASE,
                    identity: Some(identity),
                    process: None,
                }),
                ..NativeCatalogConfig::default()
            },
            units,
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init");
        Self {
            store,
            catalog: Arc::new(catalog),
            ctx: SessionContext::new(),
        }
    }

    fn builder(&self, name: &str) -> CayenneTableProviderBuilder {
        let url = crate::common::location_data_url(&self.catalog, name);
        crate::common::table_builder_on_store(
            Arc::clone(&self.catalog) as Arc<dyn MetadataCatalog>,
            self.ctx.runtime_env(),
            ObjectStoreConfig {
                url: url::Url::parse(&url).expect("data url"),
                store: Arc::clone(&self.store),
            },
        )
    }

    /// Open dataset `name`, creating it when the location has none.
    async fn load(&self, name: &str) {
        let table = if self.catalog.get_table(name).await.is_ok() {
            self.builder(name).open(name).await.expect("open")
        } else {
            let url = crate::common::location_data_url(&self.catalog, name);
            self.builder(name)
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema: schema(),
                    primary_key: Vec::new(),
                    on_conflict: None,
                    base_path: url,
                    partition_column: None,
                    vortex_config: VortexConfig {
                        inline_max_rows: 0,
                        inline_max_bytes: 0,
                        ..VortexConfig::default()
                    },
                })
                .await
                .expect("create")
        };
        let _ = self.ctx.deregister_table(name);
        self.ctx
            .register_table(name, Arc::new(table))
            .expect("register");
    }

    /// Load dataset `name` as the accelerator does, defined as `definition`:
    /// create it, or open the copy the location has when it matches.
    async fn load_defined(
        &self,
        name: &str,
        definition: cayenne::DatasetDefinition,
    ) -> Result<(), String> {
        let url = crate::common::location_data_url(&self.catalog, name);
        let table = self
            .builder(name)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: url,
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    inline_max_bytes: 0,
                    definition: Some(Arc::new(definition)),
                    ..VortexConfig::default()
                },
            })
            .await
            .map_err(|error| error.to_string())?;
        let _ = self.ctx.deregister_table(name);
        self.ctx
            .register_table(name, Arc::new(table))
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    fn writes(&self, name: &str) -> bool {
        self.catalog
            .writer_watch(name)
            .is_some_and(|watch| *watch.borrow())
    }

    async fn insert(&self, name: &str, first: i64, last: i64) -> datafusion::error::Result<()> {
        self.ctx
            .sql(&format!(
                "INSERT INTO {name} SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"
            ))
            .await?
            .collect()
            .await
            .map(|_| ())
    }

    async fn count(&self, name: &str) -> i64 {
        let batches = self
            .ctx
            .sql(&format!("SELECT count(*) FROM {name}"))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("execute");
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64")
            .value(0)
    }
}

/// Wait up to `limit` for `condition`, then report `what` and the last state.
async fn wait_for(limit: Duration, what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !condition() {
        assert!(Instant::now() < deadline, "{what} within {limit:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The generation in the lease object at `path`, and in the head of the log
/// at `log`, both read straight from storage.
async fn lease_and_head_generation(
    store: &Arc<dyn ObjectStore>,
    lease: &Path,
    log: &Path,
) -> (u64, u64) {
    let bytes = store
        .get(lease)
        .await
        .expect("lease stored")
        .bytes()
        .await
        .expect("read lease");
    let record = object_store_occ::lease::LeaseRecord::parse(&bytes).expect("a lease record");
    let head = object_store_occ::headlog::head_generation(store.as_ref(), log)
        .await
        .expect("read head")
        .expect("a head");
    (record.generation, head)
}

/// The writer lease object of the location's dataset registry.
fn registry_lease() -> Path {
    Path::from(crate::common::LOCATION_CATALOG)
        .join("leases")
        .join("writer.json")
}

/// regression test for #17336: in a rolling update that adds a dataset, the
/// instance that writes the registry still runs the previous Spicepod and never
/// loads the dataset. The new instance takes the registry over and creates the
/// dataset itself, rather than wait for the old instance, which never creates it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_instance_creates_a_dataset_the_registry_writer_does_not_load() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Instance::start(&objects, "a", LEASE).await;
    let b = Instance::start(&objects, "b", LEASE).await;
    tokio::time::timeout(LEASE * 4, b.open_or_create())
        .await
        .expect("B loads the dataset within the wait")
        .expect("B creates the dataset");
    b.insert(1, 100)
        .await
        .expect("B writes the dataset it created");
    assert_eq!(b.count_and_sum().await, expected(1..=100));
    // A, which runs the previous Spicepod, does not load the dataset; an
    // instance started next serves B's copy, which B writes.
    let c = Instance::start(&objects, "c", LEASE).await;
    c.open_table(&b.data_url).await;
    assert_eq!(c.count_and_sum().await, expected(1..=100));
    assert_eq!(c.named_writer().as_deref(), Some("b"));
    drop(a);
}

/// Instances started together with one Spicepod: while the registry's writer
/// keeps registering the Spicepod's datasets, an instance waiting for one of
/// them does not ask for the registry, which would interrupt the writer's
/// creates; it opens the copy the writer creates.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_instance_waits_without_asking_while_the_registry_writer_creates_datasets() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Arc::new(Instance::start(&objects, "a", LEASE).await);
    let b = Arc::new(Instance::start(&objects, "b", LEASE).await);
    // B finds the dataset missing and waits for it, following the registry,
    // before A registers anything.
    let before = registry_reads(&b);
    let b_loads = tokio::spawn({
        let b = Arc::clone(&b);
        async move { b.open_or_create().await }
    });
    wait_for(LEASE / 4, "B follows the registry", || {
        registry_reads(&b) > before
    })
    .await;
    assert!(!b_loads.is_finished(), "B waits for the dataset");
    // A creates other datasets first, one at a time, for longer than B waits
    // before asking when the registry stays the same.
    let a_loads = tokio::spawn({
        let a = Arc::clone(&a);
        async move {
            for n in 0..12 {
                create_other(&a, &format!("filler_{n}"))
                    .await
                    .expect("A creates a dataset");
                tokio::time::sleep(LEASE / 6).await;
            }
            a.open_or_create().await
        }
    });
    tokio::time::timeout(LEASE * 20, b_loads)
        .await
        .expect("B loads the dataset")
        .expect("B's task")
        .expect("B opens the dataset");
    tokio::time::timeout(LEASE * 20, a_loads)
        .await
        .expect("A loads its datasets")
        .expect("A's task")
        .expect("A creates the dataset");
    let request = registry_lease()
        .parts()
        .collect::<Vec<_>>()
        .split_last()
        .map(|(_, folder)| Path::from_iter(folder.iter().cloned()).join("writer-request.json"))
        .expect("the lease has a folder");
    let asked: Vec<String> = b
        .requests
        .log()
        .into_iter()
        .filter(|applied| applied.op == Op::Put && applied.path == request)
        .map(|applied| applied.path.to_string())
        .collect();
    assert_eq!(asked, Vec::<String>::new(), "B never asks for the registry");
    assert_eq!(
        b.native.dataset_log(TABLE),
        a.native.dataset_log(TABLE),
        "B serves the copy A created"
    );
}

/// A create on the registry's writer that is still in flight when the
/// registry moves to another instance, which registers the dataset, and back
/// again, opens the copy the other instance registered: it never replaces that
/// copy's folder in the registry with the one it created.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_create_resumed_after_the_registry_moved_away_and_back_opens_the_registered_copy() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Arc::new(Instance::start(&objects, "a", LEASE).await);
    // A's create stops at the creation of its new dataset log's head.
    let datasets = a.native.datasets_prefix().to_string();
    a.requests.arm(
        Op::Create,
        move |path| path.as_ref().starts_with(&datasets) && path.as_ref().ends_with("/head"),
        Fault::Hold,
    );
    let a_create = tokio::spawn({
        let a = Arc::clone(&a);
        async move { a.open_or_create().await }
    });
    let held = tokio::time::timeout(Duration::from_secs(30), a.requests.wait_held(None))
        .await
        .expect("A's create reaches its log's head");
    a.requests.clear_rules();

    // B asks for the registry, creates the dataset in its own folder, writes
    // it, and hands every lease back.
    let b = Instance::start(&objects, "b", LEASE).await;
    tokio::time::timeout(LEASE * 4, b.open_or_create())
        .await
        .expect("B loads the dataset within the wait")
        .expect("B creates the dataset");
    b.insert(1, 100).await.expect("B writes");
    let b_log = b.native.dataset_log(TABLE).expect("B's log");
    b.native.release_writer_leases().await;

    // A writes the registry again before its create resumes.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let bytes = objects
            .get(&registry_lease())
            .await
            .expect("registry lease")
            .bytes()
            .await
            .expect("read lease");
        let record = object_store_occ::lease::LeaseRecord::parse(&bytes).expect("a lease");
        let registry_generation = object_store_occ::headlog::head_generation(
            objects.as_ref(),
            &Path::from(crate::common::LOCATION_CATALOG),
        )
        .await
        .expect("read the registry head")
        .expect("a registry head");
        if record.holder_identity == "a" && record.generation == registry_generation {
            break;
        }
        assert!(Instant::now() < deadline, "A takes the registry back");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    a.requests
        .deliver(held)
        .await
        .expect("A's log head is created");
    a.requests.respond(held).expect("answer A's request");
    tokio::time::timeout(Duration::from_secs(30), a_create)
        .await
        .expect("A's create finishes")
        .expect("A's task")
        .expect("A loads the dataset");
    assert_eq!(a.native.dataset_log(TABLE), Some(b_log.clone()));
    assert_eq!(a.count_and_sum().await, expected(1..=100));

    // A later instance opens the copy B registered, with B's rows.
    let c = Instance::start(&objects, "c", LEASE).await;
    c.open_table(&b.data_url).await;
    assert_eq!(c.native.dataset_log(TABLE), Some(b_log));
    assert_eq!(c.count_and_sum().await, expected(1..=100));
}

/// How many reads of the registry's log `instance` has sent.
fn registry_reads(instance: &Instance) -> usize {
    instance
        .requests
        .log()
        .into_iter()
        .filter(|applied| {
            matches!(applied.op, Op::Get | Op::GetConditional | Op::Head)
                && applied
                    .path
                    .as_ref()
                    .starts_with(crate::common::LOCATION_CATALOG)
                && !applied.path.as_ref().contains("/leases/")
        })
        .count()
}

/// Create dataset `name`, other than the tests' dataset, on `instance`.
async fn create_other(instance: &Instance, name: &str) -> Result<(), String> {
    let url = crate::common::location_data_url(&instance.native, name);
    instance
        .builder(&url)
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: url.clone(),
            partition_column: None,
            vortex_config: VortexConfig::default(),
        })
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

/// A create on the registry's writer that is still in flight when the
/// registry moves to another instance, which does not load the dataset, starts
/// again: it asks for the registry back and creates the dataset in a new
/// folder, since the log it created first keeps its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_create_fenced_by_a_registry_handoff_starts_again_in_a_new_folder() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Arc::new(Instance::start(&objects, "a", LEASE).await);
    // A's create stops at the creation of its new dataset log's head.
    let datasets = a.native.datasets_prefix().to_string();
    a.requests.arm(
        Op::Create,
        move |path| path.as_ref().starts_with(&datasets) && path.as_ref().ends_with("/head"),
        Fault::Hold,
    );
    let a_create = tokio::spawn({
        let a = Arc::clone(&a);
        async move { a.open_or_create().await }
    });
    let held = tokio::time::timeout(Duration::from_secs(30), a.requests.wait_held(None))
        .await
        .expect("A's create reaches its log's head");
    a.requests.clear_rules();

    // B, which loads another dataset, asks for the registry and creates that
    // dataset; it keeps the registry.
    let b = Instance::start(&objects, "b", LEASE).await;
    tokio::time::timeout(LEASE * 4, create_other(&b, "other"))
        .await
        .expect("B loads its dataset within the wait")
        .expect("B creates its dataset");

    // A's create resumes while B writes the registry.
    a.requests
        .deliver(held)
        .await
        .expect("A's log head is created");
    a.requests.respond(held).expect("answer A's request");
    tokio::time::timeout(LEASE * 10, a_create)
        .await
        .expect("A's create finishes")
        .expect("A's task")
        .expect("A creates the dataset");
    a.insert(1, 100).await.expect("A writes the dataset");
    assert_eq!(a.count_and_sum().await, expected(1..=100));

    // A later instance opens the copy A registered, with A's rows.
    let c = Instance::start(&objects, "c", LEASE).await;
    c.open_or_create().await.expect("C opens the dataset");
    assert_eq!(c.native.dataset_log(TABLE), a.native.dataset_log(TABLE));
    assert_eq!(c.count_and_sum().await, expected(1..=100));
}

/// An instance waiting for a dataset the registry's writer does not load asks
/// for the registry even while that writer keeps registering other datasets,
/// and creates the dataset itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_instance_asks_for_the_registry_while_its_writer_keeps_creating_other_datasets() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = Arc::new(Instance::start(&objects, "a", LEASE).await);
    let b = Instance::start(&objects, "b", LEASE).await;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let started = Instant::now();
    // A creates one dataset after another, and never B's.
    let a_loads = tokio::spawn({
        let a = Arc::clone(&a);
        let stop = Arc::clone(&stop);
        async move {
            let mut created = Vec::new();
            let mut n = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                // A create the handoff interrupts may fail; A goes on.
                if create_other(&a, &format!("filler_{n}")).await.is_ok() {
                    created.push(Instant::now());
                }
                n += 1;
                tokio::time::sleep(LEASE / 30).await;
            }
            created
        }
    });
    let loaded = tokio::time::timeout(LEASE * 16, b.open_or_create()).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let created = a_loads.await.expect("A's task");
    // The registry kept gaining datasets, never pausing as long as B waits
    // before asking, for as long as progress defers B's request.
    let mut last = started;
    for at in created
        .iter()
        .take_while(|at| at.duration_since(started) < LEASE * 4)
    {
        assert!(
            at.duration_since(last) < LEASE / 3,
            "A registers a dataset at least every {:?}: {:?} after the last",
            LEASE / 3,
            at.duration_since(last)
        );
        last = *at;
    }
    assert!(
        last.duration_since(started) > LEASE * 11 / 3,
        "A registers datasets for four lease durations: the last at {:?}",
        last.duration_since(started)
    );
    loaded
        .expect("B loads the dataset")
        .expect("B creates the dataset");
    b.insert(1, 100).await.expect("B writes the dataset");
    assert_eq!(b.count_and_sum().await, expected(1..=100));
}

/// A create that fails to take its new log's own lease, while another dataset
/// on its consumer keeps the consumer refused here, leaves that log unnamed
/// and forgotten: no renewal writes the log's lease after the store recovers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_create_that_cannot_take_its_own_lease_is_forgotten() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faults = Arc::new(FaultStore::new(Arc::clone(&objects)));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let units = || {
        cayenne::metastore::object_native::WriteUnits::default()
            .with_consumer("postgres slot shared", &["orders", "audit"])
    };
    let a = Node::start(&store, "a", units()).await;
    for dataset in ["orders", "audit"] {
        a.load_defined(dataset, defined_at("shop", "db-a"))
            .await
            .expect("A creates the copy");
    }
    wait_for(LEASE * 2, "A writes both datasets", || {
        a.writes("orders") && a.writes("audit")
    })
    .await;
    a.load_defined("audit", defined_at("store", "db-b"))
        .await
        .expect_err("another definition is refused");
    assert!(
        a.catalog
            .drop_table("orders")
            .await
            .expect("the drop of orders is not refused"),
        "orders is dropped"
    );

    // The lease of any log created from now on cannot be read or written.
    let datasets = a.catalog.datasets_prefix().to_string();
    let existing = object_paths(&objects).await;
    let new_lease = {
        let datasets = datasets.clone();
        let existing = existing.clone();
        move |path: &Path| {
            let path = path.as_ref();
            path.starts_with(&datasets)
                && path.ends_with("leases/writer.json")
                && !existing.contains(path)
        }
    };
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put] {
        faults.fail_while(op, new_lease.clone());
    }
    a.load_defined("orders", defined_at("store", "db-b"))
        .await
        .expect_err("the create cannot take its log's lease");
    faults.clear_rules();
    let created: Vec<String> = object_paths(&objects)
        .await
        .difference(&existing)
        .filter(|path| path.starts_with(&datasets) && path.ends_with("/head"))
        .cloned()
        .collect();
    assert_eq!(created.len(), 1, "the create made one new log: {created:?}");
    let abandoned = created[0]
        .strip_prefix(&format!("{datasets}/"))
        .and_then(|rest| rest.split('/').next())
        .map(|folder| format!("{datasets}/{folder}/"))
        .expect("the new log is in a dataset folder");

    // The store recovers, and the refused dataset is replaced by one built
    // from the new definition: the unit is written whole again.
    assert!(
        a.catalog
            .drop_table("audit")
            .await
            .expect("the drop of audit is not refused"),
        "audit is dropped"
    );
    for dataset in ["orders", "audit"] {
        a.load_defined(dataset, defined_at("store", "db-b"))
            .await
            .expect("A creates the copy again");
    }
    wait_for(LEASE * 4, "A writes both datasets again", || {
        a.writes("orders") && a.writes("audit")
    })
    .await;
    // The unit renews its members for two lease periods; none of them is the
    // log the failed create left.
    tokio::time::sleep(LEASE * 2).await;
    for path in object_paths(&objects)
        .await
        .into_iter()
        .filter(|path| path.starts_with(&abandoned) && path.ends_with("leases/writer.json"))
    {
        let bytes = objects
            .get(&Path::from(path.as_str()))
            .await
            .expect("lease stored")
            .bytes()
            .await
            .expect("read lease");
        let record = object_store_occ::lease::LeaseRecord::parse(&bytes).expect("a lease record");
        assert_eq!(record.lease_duration_ms, 0, "{path} is not held");
    }
}

/// Every object path in `objects`.
async fn object_paths(objects: &Arc<dyn ObjectStore>) -> std::collections::BTreeSet<String> {
    objects
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list objects")
        .into_iter()
        .map(|meta| meta.location.to_string())
        .collect()
}

/// Two datasets that share a change source's consumer are one write unit:
/// one instance writes both, and when it stops, another takes both over, at
/// the generation its lease grants, never one of them alone. Loaded together,
/// as the runtime loads a Spicepod's datasets, each opens its table as the
/// writer: the one created first waits for the other, rather than open a
/// table the unit's opening leaves unable to write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn datasets_on_one_consumer_are_written_by_one_instance() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let units = || {
        cayenne::metastore::object_native::WriteUnits::default()
            .with_consumer("postgres slot shared", &["orders", "audit"])
    };
    let a = Node::start(&objects, "a", units()).await;
    tokio::join!(a.load("orders"), a.load("audit"));
    let b = Node::start(&objects, "b", units()).await;
    b.load("orders").await;
    b.load("audit").await;
    wait_for(LEASE, "A writes both datasets", || {
        a.writes("orders") && a.writes("audit")
    })
    .await;
    assert!(
        !b.writes("orders") && !b.writes("audit"),
        "B writes neither"
    );
    a.insert("orders", 1, 10).await.expect("A writes orders");
    a.insert("audit", 1, 20).await.expect("A writes audit");

    // One lease for the pair, beside the registry.
    let leases: Vec<Path> = objects
        .list(Some(&Path::from("state/cayenne/v1/leases")))
        .try_collect::<Vec<_>>()
        .await
        .expect("list leases")
        .into_iter()
        .map(|meta| meta.location)
        .filter(|path| path.extension() == Some("json"))
        .collect();
    assert_eq!(leases.len(), 1, "{leases:?}");
    let lease = leases[0].clone();
    for dataset in ["orders", "audit"] {
        let log = a.catalog.dataset_log(dataset).expect("a log");
        assert_eq!(
            lease_and_head_generation(&objects, &lease, &log).await,
            (1, 1),
            "{dataset}: the head is taken over at the lease's generation"
        );
    }

    // A stops; B takes over both, together, at the next generation.
    drop(a);
    wait_for(LEASE * 4, "B writes both datasets", || {
        b.writes("orders") && b.writes("audit")
    })
    .await;
    for dataset in ["orders", "audit"] {
        let log = b.catalog.dataset_log(dataset).expect("a log");
        let (lease_generation, head) = lease_and_head_generation(&objects, &lease, &log).await;
        assert_eq!(lease_generation, head, "{dataset}");
        assert!(head >= 2, "{dataset}: the takeover fences A");
    }
    b.load("orders").await;
    b.load("audit").await;
    assert_eq!((b.count("orders").await, b.count("audit").await), (10, 20));
    b.insert("orders", 11, 15).await.expect("B writes orders");
    b.insert("audit", 21, 25).await.expect("B writes audit");
}

/// An instance refused the copy of one dataset on a shared consumer writes
/// none of that consumer's datasets, since a consumer is never started for
/// some of them only, and hands back the consumer's lease and every dataset's
/// own lease at once, so an instance whose Spicepod matches takes the whole
/// unit over without waiting for a lease to lapse.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_refused_one_dataset_of_a_consumer_hands_back_the_whole_unit() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let units = || {
        cayenne::metastore::object_native::WriteUnits::default()
            .with_consumer("postgres slot shared", &["orders", "audit"])
    };
    let a = Node::start(&objects, "a", units()).await;
    let b = Node::start(&objects, "b", units()).await;
    for node in [&a, &b] {
        for dataset in ["orders", "audit"] {
            node.load_defined(dataset, defined_at("shop", "db-a"))
                .await
                .expect("the copy matches");
        }
    }
    wait_for(LEASE * 2, "A writes both datasets", || {
        a.writes("orders") && a.writes("audit")
    })
    .await;
    assert!(
        !b.writes("orders") && !b.writes("audit"),
        "B writes neither"
    );

    let error = a
        .load_defined("audit", defined_at("store", "db-b"))
        .await
        .expect_err("another definition is refused");
    assert!(
        error.contains("was built from a different definition"),
        "{error}"
    );
    assert!(
        !a.writes("orders") && !a.writes("audit"),
        "A stops writing every dataset of the unit"
    );

    // The consumer's lease and both datasets' own leases are released.
    let mut released = 0;
    let leases: Vec<Path> = objects
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list objects")
        .into_iter()
        .map(|meta| meta.location)
        .filter(|path| {
            path.extension() == Some("json")
                && (dataset_lease(path) || path.as_ref().starts_with("state/cayenne/v1/leases/"))
        })
        .collect();
    for path in &leases {
        let bytes = objects
            .get(path)
            .await
            .expect("lease stored")
            .bytes()
            .await
            .expect("read lease");
        let Some(record) = object_store_occ::lease::LeaseRecord::parse(&bytes) else {
            continue;
        };
        if record.holder_identity != "a" {
            continue;
        }
        assert_eq!(record.lease_duration_ms, 0, "{path} is handed back");
        released += 1;
    }
    assert_eq!(
        released, 3,
        "the consumer's lease and two datasets' own: {leases:?}"
    );

    wait_for(LEASE * 4, "B takes both datasets over", || {
        b.writes("orders") && b.writes("audit")
    })
    .await;
    let deadline = Instant::now() + LEASE * 2;
    while Instant::now() < deadline {
        assert!(
            !a.writes("orders") && !a.writes("audit"),
            "A writes a dataset of a unit it declined"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// An explicit drop (`mode: file_create`) replaces the copy of the dataset it
/// names whatever it was built from, as for a dataset leased on its own, even
/// while another dataset on the same consumer is refused its copy here: the
/// drop and the rebuild after it take that dataset's own lease, so no other
/// instance writes it meanwhile. The consumer still ingests nowhere on this
/// instance, since the refused dataset keeps the unit from being written whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_replaces_a_dataset_while_its_consumer_is_declined() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let units = || {
        cayenne::metastore::object_native::WriteUnits::default()
            .with_consumer("postgres slot shared", &["orders", "audit"])
    };
    let a = Node::start(&objects, "a", units()).await;
    for dataset in ["orders", "audit"] {
        a.load_defined(dataset, defined_at("shop", "db-a"))
            .await
            .expect("A creates the copy");
    }
    wait_for(LEASE * 2, "A writes both datasets", || {
        a.writes("orders") && a.writes("audit")
    })
    .await;
    a.load_defined("audit", defined_at("store", "db-b"))
        .await
        .expect_err("another definition is refused");

    let dropped = a
        .catalog
        .drop_table("orders")
        .await
        .expect("the drop of orders is not refused");
    assert!(dropped, "orders is dropped");
    a.load_defined("orders", defined_at("store", "db-b"))
        .await
        .expect("orders is rebuilt from its new definition");
    assert!(
        !a.writes("orders") && !a.writes("audit"),
        "the consumer stays unwritten here while audit is refused"
    );

    // The dataset's own lease is handed back after the drop and the rebuild.
    for path in objects
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list objects")
        .into_iter()
        .map(|meta| meta.location)
        .filter(dataset_lease)
    {
        let bytes = objects
            .get(&path)
            .await
            .expect("lease stored")
            .bytes()
            .await
            .expect("read lease");
        let record = object_store_occ::lease::LeaseRecord::parse(&bytes).expect("a lease record");
        assert_eq!(record.lease_duration_ms, 0, "{path} is handed back");
    }
}

/// A drop that writes a dataset alone, while another dataset keeps their
/// consumer declined here, is cancelled with its commit on its way. No renewal
/// takes that dataset over here, so the log settles the commit itself: it
/// serves the dataset again, and the drop can no longer land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_drop_of_a_declined_consumers_dataset_settles_its_commit() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let requests = Arc::new(FaultStore::new(Arc::clone(&objects)));
    let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let units = cayenne::metastore::object_native::WriteUnits::default()
        .with_consumer("postgres slot shared", &["orders", "audit"]);
    let a = Node::start(&store, "a", units).await;
    for dataset in ["orders", "audit"] {
        a.load_defined(dataset, defined_at("shop", "db-a"))
            .await
            .expect("A creates the copy");
    }
    wait_for(LEASE * 2, "A writes both datasets", || {
        a.writes("orders") && a.writes("audit")
    })
    .await;
    a.load_defined("audit", defined_at("store", "db-b"))
        .await
        .expect_err("another definition is refused");

    // The drop takes the log over, and then commits.
    let head = a.catalog.dataset_log("orders").expect("a log").join("head");
    let writes = std::sync::atomic::AtomicUsize::new(0);
    requests.arm(
        Op::Cas,
        move |path: &Path| {
            path == &head && writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1
        },
        Fault::Stall,
    );
    let catalog = Arc::clone(&a.catalog);
    let drop = tokio::spawn(async move { catalog.drop_table("orders").await });
    let late = tokio::time::timeout(Duration::from_secs(15), requests.wait_held(None))
        .await
        .expect("the drop sends its commit");
    drop.abort();
    assert!(
        drop.await
            .expect_err("the drop is cancelled")
            .is_cancelled()
    );

    wait_for(Duration::from_secs(15), "A serves orders again", || {
        !a.catalog.is_reading_back("orders")
    })
    .await;
    requests
        .deliver(late)
        .await
        .expect_err("the drop can no longer land");
    a.catalog
        .get_table("orders")
        .await
        .expect("orders was not dropped");
}

/// A drop of a dataset another instance writes is still refused while its
/// consumer is declined here: that instance holds the dataset's own lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_is_refused_while_another_instance_writes_the_declined_consumer() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let units = || {
        cayenne::metastore::object_native::WriteUnits::default()
            .with_consumer("postgres slot shared", &["orders", "audit"])
    };
    let b = Node::start(&objects, "b", units()).await;
    for dataset in ["orders", "audit"] {
        b.load_defined(dataset, defined_at("shop", "db-a"))
            .await
            .expect("B creates the copy");
    }
    wait_for(LEASE * 2, "B writes both datasets", || {
        b.writes("orders") && b.writes("audit")
    })
    .await;
    let a = Node::start(&objects, "a", units()).await;
    a.load_defined("orders", defined_at("shop", "db-a"))
        .await
        .expect("orders matches");
    a.load_defined("audit", defined_at("store", "db-b"))
        .await
        .expect_err("another definition is refused");
    let error = a
        .catalog
        .drop_table("orders")
        .await
        .expect_err("B writes orders");
    assert!(
        error
            .to_string()
            .contains("is written by another Spice instance"),
        "{error}"
    );
    assert!(b.writes("orders") && b.writes("audit"), "B writes on");
    b.load("orders").await;
    b.insert("orders", 1, 10).await.expect("B writes orders");
    assert_eq!(b.count("orders").await, 10);
}

/// An instance that writes fewer datasets than its share asks the instance
/// writing the most for one, through the location; that instance hands it
/// over at a commit boundary, and the two settle at one each, with every row
/// either committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joining_instance_is_handed_its_share() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let none = cayenne::metastore::object_native::WriteUnits::default;
    let a = Node::start(&objects, "a", none()).await;
    a.load("orders").await;
    a.load("audit").await;
    a.insert("orders", 1, 10).await.expect("A writes orders");
    a.insert("audit", 1, 20).await.expect("A writes audit");
    assert!(a.writes("orders") && a.writes("audit"));

    let b = Node::start(&objects, "b", none()).await;
    b.load("orders").await;
    b.load("audit").await;
    // B asks once a lease duration; A answers at its next renewal.
    wait_for(LEASE * 8, "each instance writes one dataset", || {
        let a_writes = usize::from(a.writes("orders")) + usize::from(a.writes("audit"));
        let b_writes = usize::from(b.writes("orders")) + usize::from(b.writes("audit"));
        a_writes == 1 && b_writes == 1
    })
    .await;
    // Stays there: neither asks again.
    tokio::time::sleep(LEASE * 3).await;
    let moved = if b.writes("orders") {
        "orders"
    } else {
        "audit"
    };
    assert!(b.writes(moved) && !a.writes(moved), "{moved} stayed with B");
    // B serves every row A committed, and writes on.
    b.load(moved).await;
    let before = b.count(moved).await;
    assert_eq!(before, if moved == "orders" { 10 } else { 20 });
    b.insert(moved, 1_000, 1_004)
        .await
        .expect("B writes what it was handed");
    assert_eq!(b.count(moved).await, before + 5);
}

/// A run file of another format version: `run_file`'s bytes with the version
/// in its header replaced, as a release that changed the run layout writes.
fn run_file_of_version(files: &[&str], version: u32) -> (String, Vec<u8>) {
    let (name, mut bytes) = run_file(files);
    bytes[4..8].copy_from_slice(&version.to_le_bytes());
    (name, bytes)
}

/// Run files no run is registered for, over a data file that is gone, that
/// this release cannot load: one of an older and one of a newer format
/// version, each in the key directory of its format as a release with that
/// layout writes it, and one whose first bytes are not a run's. A run file of
/// an earlier version names its covered files the way this one does, so the
/// orphan sweep reads it and retires it; the retirement sweep deletes it. What
/// a later version's file lists is that release's to judge, and the damaged
/// file names no data file, so the run its name stands for could still be
/// built again: both are left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_files_of_an_earlier_format_version_are_reclaimed_once_their_data_files_are_gone() {
    let (a, objects, table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let (registered, stored) =
        wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
            !r.is_empty() && f.len() == r.len()
        })
        .await;
    let (key, registered_name) = registered[0].split_once('/').expect("key/run");
    // The key directory's name is a digest that includes the run format, so a
    // run file of another version sits in a directory of its own.
    let (older_key, newer_key) = (
        "0000000000000000000000000000000a",
        "0000000000000000000000000000000b",
    );
    let plant_in = |dir: &str, name: &str| {
        Path::from(
            stored[0]
                .replace(key, dir)
                .replace(registered_name, name)
                .as_str(),
        )
    };
    let version = key_index::persist::VERSION;
    let (older, older_bytes) = run_file_of_version(
        &["01b0000000000000000000000000001a_00000.vortex"],
        version - 1,
    );
    let (newer, newer_bytes) = run_file_of_version(
        &["01b0000000000000000000000000001b_00000.vortex"],
        version + 1,
    );
    let (damaged, _) = run_file(&["01b0000000000000000000000000001c_00000.vortex"]);
    let (older_path, newer_path, damaged_path) = (
        plant_in(older_key, &older),
        plant_in(newer_key, &newer),
        plant_in(key, &damaged),
    );
    for (path, bytes) in [
        (&older_path, older_bytes),
        (&newer_path, newer_bytes),
        (&damaged_path, b"not a run file".to_vec()),
    ] {
        objects
            .put(path, PutPayload::from(bytes))
            .await
            .expect("plant a run file");
    }

    let swept = table.sweep_orphan_files_now().await.expect("sweep");
    assert_eq!(
        swept.retired_index_runs,
        vec![format!("_lookup_index/{older_key}/{older}")],
        "the sweep retires the earlier version's run file, and leaves the later one's and the damaged one"
    );
    table.reclaim_retired_snapshots_now().await;
    let files = stored_run_files(&objects).await;
    assert_eq!(
        (
            files.contains(&older_path.to_string()),
            files.contains(&newer_path.to_string()),
            files.contains(&damaged_path.to_string()),
            files.contains(&stored[0]),
        ),
        (false, true, true, true),
        "the retirement sweep deletes the earlier version's, and keeps the rest: {files:?}"
    );
}

/// A registered run whose file is of an earlier format version, in the key
/// directory of its format, as an earlier release registered it, cannot be
/// loaded. When the table opens, the run is unregistered, and its file,
/// whose data file is gone, retired; the retirement sweep deletes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registered_run_of_an_earlier_format_version_is_retired_when_the_table_opens() {
    let (a, objects, _table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    let (registered, stored) =
        wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
            !r.is_empty() && f.len() == r.len()
        })
        .await;
    let (current_key, registered_name) = registered[0].split_once('/').expect("key/run");
    let key = "0000000000000000000000000000000d";
    let (name, bytes) = run_file_of_version(
        &["01b0000000000000000000000000001d_00000.vortex"],
        key_index::persist::VERSION - 1,
    );
    let path = Path::from(
        stored[0]
            .replace(current_key, key)
            .replace(registered_name, &name)
            .as_str(),
    );
    let size = bytes.len() as u64;
    objects
        .put(&path, PutPayload::from(bytes))
        .await
        .expect("plant the run file");
    a.catalog
        .register_index_run(&cayenne::metadata::IndexRunRecord {
            table_id: table_id.clone(),
            index_key: key.to_string(),
            run_name: name.clone(),
            row_count: 1,
            size_bytes: size,
        })
        .await
        .expect("register it");

    let reopened = Arc::new(
        a.builder(&a.data_url)
            .with_secondary_indexes(vec![vec!["v".to_string()]])
            .open(TABLE)
            .await
            .expect("reopen"),
    );
    let retired = a
        .catalog
        .retired_files(&table_id)
        .await
        .expect("retired files")
        .expect("settled");
    assert_eq!(
        (
            retired.contains(&format!("_lookup_index/{key}/{name}")),
            registered_runs(&a, &table_id)
                .await
                .contains(&format!("{key}/{name}"))
        ),
        (true, false),
        "the run is unregistered and its file retired: {retired:?}"
    );
    reopened.reclaim_retired_snapshots_now().await;
    assert!(
        !stored_run_files(&objects).await.contains(&path.to_string()),
        "the retirement sweep deletes it"
    );
}

/// Kept run files are retired together: one judgment of which data files are
/// gone, and one commit for every run file it allows, however many are kept.
/// A run over a gone data file is retired (and unregistered, when it is
/// registered); a run whose data files are all live is left as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_run_files_are_retired_together_in_one_commit() {
    let (a, objects, _table, table_id) = indexed_instance().await;
    a.insert(1, 100).await.expect("A writes");
    // The write's own index sync is done, so no other commit lands below.
    wait_for_runs(&a, &objects, &table_id, "A persists a run", |r, f| {
        !r.is_empty() && f.len() == r.len()
    })
    .await;
    let live = a
        .catalog
        .get_all_snapshot_files(&table_id)
        .await
        .expect("files")
        .into_iter()
        .map(|file| {
            file.file_path
                .rsplit('/')
                .next()
                .expect("a name")
                .to_string()
        })
        .next()
        .expect("a live data file");
    let native = a
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("the object-native catalog");
    let key = "50c8036caa9bfa1774ae2bf50241a307";
    let gone = |n: u8| format!("01b000000000000000000000000000{n:02x}_00000.vortex");
    // Registered before the file went, as a registration that raced it left it.
    a.catalog
        .register_index_run(&cayenne::metadata::IndexRunRecord {
            table_id: table_id.clone(),
            index_key: key.to_string(),
            run_name: "0000000000000002.run".to_string(),
            row_count: 2,
            size_bytes: 1,
        })
        .await
        .expect("register");
    let runs = [
        ("0000000000000001.run", vec![gone(1)]),
        ("0000000000000002.run", vec![live.clone(), gone(2)]),
        ("0000000000000003.run", vec![live.clone()]),
        ("0000000000000004.run", vec![gone(4)]),
    ];
    let run_keys: Vec<String> = runs
        .iter()
        .map(|(name, _)| format!("_lookup_index/{key}/{name}"))
        .collect();
    let none = std::collections::HashSet::new();
    // The requests that change the dataset's log, not its lease's renewals.
    let commits = || {
        a.writes()
            .into_iter()
            .filter(|write| !write.contains("/leases/"))
            .count()
    };

    // A single retirement first, to count the requests one commit sends.
    let before_single = commits();
    assert!(
        native
            .retire_index_run(&table_id, key, runs[3].0, &runs[3].1, &run_keys[3], &none)
            .await
            .expect("retire one")
    );
    let one_commit = commits() - before_single;

    let files: Vec<cayenne::metastore::object_native::IndexRunFile<'_>> = runs[..3]
        .iter()
        .zip(&run_keys)
        .map(
            |((name, files), run_key)| cayenne::metastore::object_native::IndexRunFile {
                index_key: key,
                run_name: name,
                files,
                run_key,
                size: 0,
            },
        )
        .collect();
    let before = commits();
    let retired = native
        .retire_index_runs(&table_id, &files, &none)
        .await
        .expect("retire");
    let sent = commits() - before;
    let retired_files = a
        .catalog
        .retired_files(&table_id)
        .await
        .expect("retired files")
        .expect("settled");
    assert_eq!(
        (
            retired,
            run_keys
                .iter()
                .map(|key| retired_files.contains(key))
                .collect::<Vec<_>>(),
            registered_runs(&a, &table_id)
                .await
                .contains(&format!("{key}/0000000000000002.run")),
            sent,
        ),
        (
            vec![true, true, false],
            vec![true, true, false, true],
            false,
            one_commit,
        ),
        "the two runs over a gone file are retired, the registered one unregistered, in one commit"
    );
}

/// A log writer that keeps what the subscriber formats.
#[derive(Clone, Default)]
struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

impl Captured {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().expect("log buffer")).into_owned()
    }
}

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Two live processes of one identity on a `file://` state location: the one
/// that watches the other renew logs exactly one error, and it names the
/// configured `runtime.state.location`, not the catalog's object key.
#[tokio::test]
async fn two_live_processes_of_one_identity_log_one_error_naming_the_state_location() {
    const STATE_LOCATION: &str = "file:///var/lib/spice/state";
    let logs = Captured::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    // tracing-core's single-dispatcher callsite cache consults the registering
    // thread's default subscriber. Another test can register the
    // duplicate-identity event without this subscriber; a second dispatcher
    // makes its interest depend on all registered subscribers instead.
    let _callsite_dispatch = tracing::Dispatch::new(tracing_subscriber::fmt().finish());
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let open = |process: &'static str| {
        let objects = Arc::clone(&objects);
        async move {
            ObjectNativeCatalog::open_or_create_at_with_units(
                objects,
                Path::from(crate::common::LOCATION_CATALOG),
                &format!("{STATE_LOCATION}/cayenne/v1"),
                NativeCatalogConfig {
                    access: Access::Leased(LeaseSettings {
                        duration: LEASE,
                        identity: Some("a"),
                        process: Some(process),
                    }),
                    ..NativeCatalogConfig::default()
                },
                cayenne::metastore::object_native::WriteUnits::default(),
            )
            .await
            .expect("open the object-native catalog")
        }
    };
    let duplicates = || {
        logs.text()
            .lines()
            .filter(|line| line.contains("Another running instance uses SPICE_INSTANCE_ID"))
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    let first = open(unique_process()).await;
    let second = open(unique_process()).await;
    let deadline = Instant::now() + LEASE * 20;
    while duplicates().is_empty() {
        assert!(
            Instant::now() < deadline,
            "the second process never logged a duplicate identity: {}",
            logs.text()
        );
        tokio::time::sleep(LEASE / 6).await;
    }
    // More renewals by both: still the one error.
    tokio::time::sleep(LEASE * 5).await;
    let errors = duplicates();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].contains(&format!("state location '{STATE_LOCATION}'")),
        "{}",
        errors[0]
    );
    assert!(
        !errors[0].contains(crate::common::LOCATION_CATALOG),
        "{}",
        errors[0]
    );
    drop((first, second));
}

/// `config` with few, short retries, so a commit whose outcome is unknown
/// reaches its recovery quickly, and a write that waits for the recovery
/// however long a test holds it back.
fn quick_retries() -> NativeCatalogConfig {
    NativeCatalogConfig {
        publish_attempts: 2,
        retry_delay: Duration::from_millis(10),
        ..NativeCatalogConfig::default()
    }
}

/// `instance` writes ids 11 to 20 to its table of ids 1 to 10, and the answer
/// to its commit is lost ([`lose_the_commit_of`]).
async fn lose_a_commit_in_flight(
    instance: &Arc<Instance>,
    head: &Path,
    head_down: &Arc<std::sync::atomic::AtomicBool>,
) -> (tokio::task::JoinHandle<datafusion::error::Result<()>>, u64) {
    let writer = Arc::clone(instance);
    let write = async move { writer.insert(11, 20).await };
    lose_the_commit_of(write, instance, head, head_down).await
}

/// The rows `table` answers with a second given, `None` when it does not.
async fn rows_answered(table: Arc<dyn TableProvider>) -> Option<usize> {
    let count = async { SessionContext::new().read_table(table)?.count().await };
    tokio::time::timeout(Duration::from_secs(1), count)
        .await
        .ok()?
        .ok()
}

/// The count of the table's rows in `ctx` and the sum of `v`.
async fn count_and_sum_in(ctx: &SessionContext) -> (i64, i64) {
    let batches = ctx
        .sql(&format!(
            "SELECT count(*), coalesce(sum(v), 0) FROM {TABLE}"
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

/// The count of `table`'s rows and the sum of `v`.
async fn count_and_sum_of(table: &Arc<dyn TableProvider>) -> (i64, i64) {
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::clone(table))
        .expect("register");
    count_and_sum_in(&ctx).await
}

/// Wait until `table` answers `rows` rows.
async fn wait_for_rows(table: &Arc<dyn TableProvider>, rows: usize) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while rows_answered(Arc::clone(table)).await != Some(rows) {
        assert!(Instant::now() < deadline, "the table answers {rows} rows");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Run `write` on `instance`, and lose the answer to its commit while the
/// commit is still on its way, with the head unreadable while `head_down`.
/// Returns the write and the held commit, once the dataset reads its state back.
async fn lose_the_commit_of(
    write: impl Future<Output = datafusion::error::Result<()>> + Send + 'static,
    instance: &Arc<Instance>,
    head: &Path,
    head_down: &Arc<std::sync::atomic::AtomicBool>,
) -> (tokio::task::JoinHandle<datafusion::error::Result<()>>, u64) {
    let of_head = head.clone();
    instance
        .requests
        .arm(Op::Cas, move |path: &Path| path == &of_head, Fault::Stall);
    let write = tokio::spawn(write);
    let late = instance.requests.wait_held(None).await;
    head_down.store(true, std::sync::atomic::Ordering::SeqCst);
    let (of_head, down) = (head.clone(), Arc::clone(head_down));
    instance.requests.fail_while(Op::Get, move |path: &Path| {
        path == &of_head && down.load(std::sync::atomic::Ordering::SeqCst)
    });
    instance
        .requests
        .drop_response(late)
        .expect("lose the answer");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !instance.native.is_reading_back(TABLE) {
        assert!(Instant::now() < deadline, "the commit's outcome is unknown");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    (write, late)
}

/// A loses the answer to a commit and then its lease. B holds the lease but
/// has not moved the head yet, so the commit can still land: A must not answer
/// that it is absent. It then lands, and both instances serve its rows once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_demoted_writer_waits_to_learn_an_unknown_commit_until_its_successor_fences_it() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a =
        Arc::new(Instance::start_with_config(&objects, "a", LEASE, None, quick_retries()).await);
    let data_url = a.create().await;
    a.insert(1, 5).await.expect("A writes");
    // The table a reload replaced, as a query planned before it reads it.
    let earlier = a.ctx.table_provider(TABLE).await.expect("A's table");
    a.reload_table(&data_url).await;
    // A reloaded table commits a change of its own before its first data
    // commit, so this write comes before the one that loses its commit.
    a.insert(6, 10).await.expect("A writes");
    assert_eq!(rows_answered(Arc::clone(&earlier)).await, Some(10));
    let b = Instance::start_with_config(&objects, "b", LEASE, None, quick_retries()).await;
    b.open_table(&data_url).await;
    let head = a.native.dataset_log(TABLE).expect("a log").join("head");

    let of_head = head.clone();
    b.requests
        .arm(Op::Cas, move |path: &Path| path == &of_head, Fault::Hold);
    let head_down = Arc::default();
    let (write, late) = lose_a_commit_in_flight(&a, &head, &head_down).await;
    let commit = a.requests.held_bytes(late).expect("the held commit");
    assert_eq!(a.files_not_in_head(&objects, &commit).await, 1);
    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put, Op::Cas] {
        a.requests
            .fail_while(op, |path: &Path| path.as_ref().contains("/leases/"));
    }
    // B's first write to the head is its takeover, once A's lease lapsed.
    let takeover = b.requests.wait_held(None).await;
    a.requests.clear_rules();
    let deadline = Instant::now() + Duration::from_secs(15);
    while a.named_writer().as_deref() != Some("b") {
        assert!(Instant::now() < deadline, "A never saw B hold the lease");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Several renewals and read-back retries, each of which reads the head.
    tokio::time::sleep(LEASE).await;
    assert!(
        !write.is_finished(),
        "A's write learned an outcome while its commit could still land: {:?}",
        write.await
    );
    assert_eq!(
        rows_answered(Arc::clone(&earlier)).await,
        None,
        "A answers a query without rows that can still land"
    );
    assert!(a.native.is_reading_back(TABLE));

    a.requests.deliver(late).await.expect("the commit lands");
    // The head moved, so this takeover fails and B's next one replays it.
    b.requests
        .deliver(takeover)
        .await
        .expect_err("B's takeover expects the head before the commit");
    b.requests.respond(takeover).expect("answer B's takeover");
    let outcome = tokio::time::timeout(Duration::from_secs(15), write)
        .await
        .expect("the write returns")
        .expect("the write's task");
    // A no longer writes the dataset, so it cannot acknowledge the write, and
    // must not refuse it as if its rows had not been saved.
    let error = outcome.expect_err("A cannot acknowledge the write");
    assert!(error.to_string().contains("is unknown"), "{error}");
    wait_for_rows(&earlier, 20).await;
    b.insert_once_writer(&data_url, 21, 30).await;
    assert_eq!(b.count_and_sum().await, expected(1..=30));
    a.open_table(&data_url).await;
    assert_eq!(a.count_and_sum().await, expected(1..=30));
}

/// The commit that stops listing a head feature loses its answer. Until it can
/// no longer land, a request to list the feature is refused: the head this
/// instance last read still lists it, but the commit can still remove it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_head_feature_is_not_reported_listed_while_its_removal_can_still_land() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let lease = Duration::from_mins(2);
    let a =
        Arc::new(Instance::start_with_config(&objects, "a", lease, None, quick_retries()).await);
    a.create().await;
    let key = format!("spice_sys_head_features/{TABLE}");
    let feature = object_store_occ::headlog::INGEST_LOG;
    a.native
        .set_head_feature(&key, feature, true)
        .await
        .expect("list the feature");
    let head = a.native.dataset_log(TABLE).expect("a log").join("head");
    a.requests
        .gate_reads(|path: &Path| path.as_ref().contains("/leases/"));
    let head_down = Arc::default();
    let removal = {
        let (a, key) = (Arc::clone(&a), key.clone());
        async move {
            a.native
                .set_head_feature(&key, feature, false)
                .await
                .map_err(|error| datafusion::error::DataFusionError::External(Box::new(error)))
        }
    };
    let (removal, late) = lose_the_commit_of(removal, &a, &head, &head_down).await;
    let listed = tokio::time::timeout(
        Duration::from_secs(5),
        a.native.set_head_feature(&key, feature, true),
    )
    .await;
    assert!(
        !matches!(listed, Ok(Ok(()))),
        "the feature is reported listed while its removal can still land"
    );
    a.requests.deliver(late).await.expect("the removal lands");
    head_down.store(false, std::sync::atomic::Ordering::SeqCst);
    a.requests.open_reads();
    let _removed = removal.await.expect("the removal's task");
    let deadline = Instant::now() + Duration::from_secs(15);
    while let Err(error) = a.native.set_head_feature(&key, feature, true).await {
        assert!(Instant::now() < deadline, "A lists the feature: {error}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(a);
    let reopened = Instance::start(&objects, "a", LEASE).await;
    assert_eq!(
        reopened.native.head_features(&key).await.expect("the head"),
        vec![feature.to_string()]
    );
}

/// A writer that shuts down with a commit whose outcome is unknown, and whose
/// lease could not take the log over again, settles the commit before it goes:
/// it can no longer land afterwards, when no other instance may be there to
/// refuse it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shutdown_leaves_no_unknown_commit_that_can_still_land() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Renewed at 20 s at the earliest, but for the renewal the unknown outcome
    // asks for.
    let lease = Duration::from_mins(1);
    let a =
        Arc::new(Instance::start_with_config(&objects, "a", lease, None, quick_retries()).await);
    a.create().await;
    a.insert(1, 10).await.expect("A writes");
    let head = a.native.dataset_log(TABLE).expect("a log").join("head");
    let before = a.head_generation(&objects).await;

    for op in [Op::Get, Op::GetConditional, Op::Head, Op::Put, Op::Cas] {
        a.requests
            .fail_while(op, |path: &Path| path.as_ref().contains("/leases/"));
    }
    let head_down: Arc<std::sync::atomic::AtomicBool> = Arc::default();
    let (write, late) = lose_a_commit_in_flight(&a, &head, &head_down).await;
    head_down.store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(a.native.is_reading_back(TABLE), "nothing took the log over");
    assert_eq!(a.head_generation(&objects).await, before);

    a.catalog.shutdown().await.expect("A shuts down");
    a.requests
        .deliver(late)
        .await
        .expect_err("the commit can no longer land");
    let outcome = tokio::time::timeout(Duration::from_secs(15), write)
        .await
        .expect("the write returns")
        .expect("the write's task")
        .expect_err("the write did not commit");
    assert!(outcome.to_string().contains("is unknown"), "{outcome}");
}

/// A log handed over while its location does not answer, with a commit whose
/// outcome is unknown and no other instance to take it over, settles the commit
/// once the location answers: it does not refuse queries for good, and the
/// commit can no longer land after its write learned the outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_handed_over_while_unreachable_settles_its_unknown_commit() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let lease = Duration::from_mins(1);
    let a =
        Arc::new(Instance::start_with_config(&objects, "a", lease, None, quick_retries()).await);
    a.create().await;
    a.insert(1, 10).await.expect("A writes");
    let head = a.native.dataset_log(TABLE).expect("a log").join("head");
    let before = a.head_generation(&objects).await;

    let head_down = Arc::default();
    let (write, late) = lose_a_commit_in_flight(&a, &head, &head_down).await;
    a.native.release_writer_leases().await;
    assert!(!write.is_finished(), "the commit can still land");
    assert_eq!(a.head_generation(&objects).await, before);

    head_down.store(false, std::sync::atomic::Ordering::SeqCst);
    let error = tokio::time::timeout(Duration::from_secs(15), write)
        .await
        .expect("the write learns its outcome once the location answers")
        .expect("the write's task")
        .expect_err("the write did not commit");
    assert!(error.to_string().contains("is unknown"), "{error}");
    a.requests
        .deliver(late)
        .await
        .expect_err("the commit can no longer land");
    assert!(!a.native.is_reading_back(TABLE), "A serves the log again");
    assert_eq!(a.head_generation(&objects).await, before + 1);
}

/// An UPDATE of a table without a primary key, which commits its removal and
/// its new rows in one record, loses the answer to that commit. Until the
/// writer lease takes the log over, the dataset serves nothing, since the
/// commit can still land: an UPDATE run again on the rows from before it would
/// be applied twice. Afterwards the table holds the UPDATE exactly when its
/// commit landed, and a copy that arrives later is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_of_unknown_outcome_serves_nothing_until_it_can_no_longer_land() {
    for lands in [false, true] {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        // Renewed at 40 s at the earliest, but for the renewal the unknown
        // outcome asks for.
        let lease = Duration::from_mins(2);
        let a = Arc::new(
            Instance::start_with_config(&objects, "a", lease, None, quick_retries()).await,
        );
        let data_url = a.create().await;
        a.insert(1, 5).await.expect("A writes");
        // As in
        // `a_demoted_writer_waits_to_learn_an_unknown_commit_until_its_successor_fences_it`.
        let earlier = a.ctx.table_provider(TABLE).await.expect("A's table");
        a.reload_table(&data_url).await;
        a.insert(6, 10).await.expect("A writes");
        assert_eq!(rows_answered(Arc::clone(&earlier)).await, Some(10));
        let head = a.native.dataset_log(TABLE).expect("a log").join("head");
        let before = a.head_generation(&objects).await;
        let (count, sum) = expected(1..=10);

        a.requests
            .gate_reads(|path: &Path| path.as_ref().contains("/leases/"));
        let head_down: Arc<std::sync::atomic::AtomicBool> = Arc::default();
        let update = {
            let a = Arc::clone(&a);
            async move { a.increment_five().await }
        };
        let (update, late) = lose_the_commit_of(update, &a, &head, &head_down).await;
        let commit = a.requests.held_bytes(late).expect("the held commit");
        assert_eq!(a.files_not_in_head(&objects, &commit).await, 1);
        head_down.store(false, std::sync::atomic::Ordering::SeqCst);
        // The log read the head, and the takeover it asked for waits at the gate.
        tokio::time::timeout(Duration::from_secs(15), a.requests.wait_gated(1))
            .await
            .expect("the log asks for its takeover");
        assert!(
            a.native.is_reading_back(TABLE),
            "lands={lands}: the dataset serves a state the UPDATE can still change"
        );
        assert_eq!(
            rows_answered(Arc::clone(&earlier)).await,
            None,
            "lands={lands}: a query answers rows the UPDATE can still change"
        );
        assert_eq!(a.head_generation(&objects).await, before, "lands={lands}");

        if lands {
            a.requests.deliver(late).await.expect("the commit lands");
        }
        a.requests.open_reads();
        let error = tokio::time::timeout(Duration::from_secs(30), update)
            .await
            .expect("the UPDATE returns")
            .expect("the UPDATE's task")
            .expect_err("nobody confirmed the commit")
            .to_string();
        assert!(error.contains("is unknown"), "lands={lands}: {error}");
        let deadline = Instant::now() + Duration::from_secs(15);
        while a.native.is_reading_back(TABLE) || a.head_generation(&objects).await == before {
            assert!(Instant::now() < deadline, "lands={lands}: no takeover");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if !lands {
            a.requests
                .deliver(late)
                .await
                .expect_err("the commit can no longer land");
        }
        wait_for_rows(&earlier, 10).await;
        let applied = if lands { 5 } else { 0 };
        assert_eq!(
            count_and_sum_of(&earlier).await,
            (count, sum + applied),
            "lands={lands}: the replaced table"
        );
        a.open_table(&data_url).await;
        assert_eq!(
            a.count_and_sum().await,
            (count, sum + applied),
            "lands={lands}"
        );
        a.insert_once_writer(&data_url, 11, 20).await;
        a.increment_five().await.expect("A updates again");
        let (count, sum) = expected(1..=20);
        assert_eq!(
            a.count_and_sum().await,
            (count, sum + applied + 5),
            "lands={lands}"
        );
    }
}
