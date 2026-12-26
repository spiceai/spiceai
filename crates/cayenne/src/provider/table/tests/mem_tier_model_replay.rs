// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Replay model actions at completed engine boundaries. Capture hooks run after
//! shard locks and the capture write lock drop and visible corpus is computed.
//! `CkPrecompute` follows insert-record and statistics preparation (the empty arm
//! has neither). `CkStage` follows the
//! single metadata call, before any RAM publication. `CkPublish` follows the fenced
//! snapshot/deletion/tier swap, before `fire_slot_advancer`. `SealStage` follows the
//! shadow/vector call, before marking segments sealed and acknowledging. Rewrite
//! capture follows the coherent `ScanView`/cutoff/folded-set capture, off `write_lock`.
//! End actions release the task to completion. No hook splits a held scan fence.
//!
//! Recovery probes copy all store objects (or the `SQLite` DB and WAL) and the
//! local data directory. Since persisted paths are absolute, with every operation
//! parked, the original directory is renamed aside and the copy occupies its path
//! for the probe; the original is restored before releasing any task. The probe
//! performs only memory applies, never checkpoints. A `Drop` guard restores paths
//! even if a comparison fails. Catalog copies are opened independently. A read
//! hold on the original provider's file-deletion fence spans copying and restoring
//! data; background reclamation cannot touch the probe. Probe maintenance is
//! quiesced before source redelivery; every scan also drains detached footer-
//! statistics persistence before copying durable state or restoring data paths.
//! Crash quiesces detached maintenance after aborting the parked operation,
//! without checkpointing its RAM tier.
//!
//! Bake uses the existing threshold 2 (zero kept-recent inputs) and the model
//! requires two eligible inputs. No engine candidate gate is bypassed.
//! Durable comparison reads the modeled data-content projection, normalizing
//! allocator gaps. Exactly one coherent durable or durable-plus-all-pending view
//! and its recovery result must match; an observed early flush is carried into
//! subsequent model prefixes. `SQLite` uses immediate catalog-call publication.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode};
use crate::metastore::object_native::{NativeCatalogConfig, ObjectNativeCatalog};
use crate::provider::mem_tier::SlotAdvancer;
use arrow::array::BinaryArray;
use cayenne_metastore_model::MemTierCatalogView;
use datafusion_table_providers::util::column_reference::ColumnReference;
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path as ObjectPath};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tokio::sync::{Semaphore, mpsc};

type Rows = Vec<(usize, usize)>;
struct Probe {
    rows: Rows,
    catalog: MemTierCatalogView,
}

#[derive(Default)]
struct Ack {
    epochs: ParkingMutex<BTreeMap<u64, usize>>,
    position: AtomicUsize,
}
impl Ack {
    fn position(&self) -> usize {
        self.position.load(Ordering::SeqCst)
    }
}
#[async_trait::async_trait]
impl SlotAdvancer for Ack {
    async fn on_checkpoint_durable(&self, epoch: u64) {
        let position = self
            .epochs
            .lock()
            .range(..=epoch)
            .map(|(_, p)| *p)
            .max()
            .unwrap_or(0);
        self.position.fetch_max(position, Ordering::SeqCst);
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}
fn batch(rows: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
        ],
    )
    .expect("batch")
}
async fn apply(table: &CayenneTableProvider, key: usize, value: Option<usize>) -> u64 {
    let key = i64::try_from(key).expect("key");
    if let Some(value) = value {
        let write = table
            .write_cdc_append_stream(
                single_batch_stream(batch(&[(key, i64::try_from(value).expect("value"))])),
                &SessionContext::new().task_ctx(),
            )
            .await
            .expect("upsert");
        let epoch = write.in_memory_epoch().expect("upsert must land in memory");
        if write.has_pending_finalize() {
            write.finish().await.expect("finalize");
        }
        epoch
    } else {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![key]))],
        )
        .expect("delete batch");
        table
            .write_cdc_delete_keys_in_memory(&batch)
            .await
            .expect("delete")
            .expect("absorbed delete")
    }
}
async fn rows(table: &Arc<CayenneTableProvider>) -> Rows {
    let ctx = SessionContext::new();
    ctx.register_table("replay", Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("register");
    let batches = ctx
        .sql("SELECT id, value FROM replay ORDER BY id, value")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    // Footer-statistics persistence runs in detached tasks outside the caller's
    // deferred scope. Settle them before copying durable state or restoring paths.
    // A timeout reports an unmapped observation boundary rather than skipping it.
    tokio::time::timeout(
        Duration::from_secs(30),
        table.wait_for_scan_file_statistics_persistence(),
    )
    .await
    .expect(
        "unmapped observation boundary: scan statistics cannot drain while an operation is parked",
    );
    batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids");
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("values");
            (0..batch.num_rows())
                .map(|i| {
                    (
                        usize::try_from(ids.value(i)).expect("id"),
                        usize::try_from(values.value(i)).expect("value"),
                    )
                })
                .collect::<Rows>()
        })
        .collect()
}

fn decode_key(bytes: &[u8]) -> usize {
    usize::try_from(i64::from_be_bytes(
        bytes.try_into().expect("Int64 key bytes"),
    ))
    .expect("model key")
}
fn batch_rows(batches: &[RecordBatch]) -> Rows {
    let mut out = Vec::new();
    for batch in batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value");
        for row in 0..batch.num_rows() {
            out.push((
                usize::try_from(keys.value(row)).expect("key"),
                usize::try_from(values.value(row)).expect("value"),
            ));
        }
    }
    out.sort_unstable();
    out
}
async fn physical_rows(table: &CayenneTableProvider, snapshot: &str) -> Rows {
    let ctx = SessionContext::new();
    // A table whose data is in the object-native location reads it through its
    // own store, which this session must know.
    if let Some(storage) = table.dataset_storage() {
        storage.register(&ctx.runtime_env());
    }
    let plan = table
        .create_snapshot_scan_plan(&ctx.state(), snapshot, None, &[], None)
        .await
        .expect("raw snapshot plan");
    let batches = datafusion_physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("raw snapshot rows");
    table.wait_for_scan_file_statistics_persistence().await;
    batch_rows(&batches)
}

#[derive(Clone, Copy, Debug)]
enum Backend {
    Object,
    Sqlite,
}
struct Disk {
    root: TempDir,
    /// The table's data directory: the dataset's `data` folder in the local
    /// object-native location (`file://…`) for the object-native metastore, a
    /// plain directory for SQLite.
    data: PathBuf,
    /// The catalog's key prefix in `store`, beside the dataset folders of the
    /// location `data` is in.
    prefix: String,
    db: PathBuf,
    store: Arc<dyn ObjectStore>,
    backend: Backend,
}
fn config() -> NativeCatalogConfig {
    NativeCatalogConfig {
        checkpoint_after_batches: usize::MAX,
        ..NativeCatalogConfig::default()
    }
}
impl Disk {
    fn new(backend: Backend) -> Self {
        let root =
            tempfile::tempdir_in(std::env::current_dir().expect("cwd")).expect("workspace tempdir");
        let location = root.path().join("state").join("cayenne").join("v1");
        let data = match backend {
            Backend::Object => location
                .join("datasets")
                .join(crate::metastore::object_native::new_dataset_folder(
                    "replay",
                ))
                .join("data"),
            Backend::Sqlite => root.path().join("data"),
        };
        Self {
            data,
            prefix: format!("{}/catalog", location.to_string_lossy().trim_matches('/')),
            db: root.path().join("catalog.db"),
            root,
            store: Arc::new(InMemory::new()),
            backend,
        }
    }
    async fn catalog(&self, create: bool) -> Arc<dyn MetadataCatalog> {
        match self.backend {
            Backend::Object => Arc::new(if create {
                ObjectNativeCatalog::create_with_config(
                    Arc::clone(&self.store),
                    ObjectPath::from(self.prefix.as_str()),
                    config(),
                )
                .await
                .expect("create catalog")
            } else {
                ObjectNativeCatalog::open_with_config(
                    Arc::clone(&self.store),
                    ObjectPath::from(self.prefix.as_str()),
                    config(),
                )
                .await
                .expect("open catalog")
            }),
            Backend::Sqlite => {
                let catalog =
                    CayenneCatalog::new(format!("sqlite://{}", self.db.display())).expect("sqlite");
                catalog.init().await.expect("init");
                Arc::new(catalog)
            }
        }
    }
    async fn probe(
        &self,
        source: &[(usize, Option<usize>)],
        acknowledged: usize,
        sequences: &BTreeMap<i64, usize>,
    ) -> Probe {
        let mut clone = Self::new(self.backend);
        // The copied objects keep their keys, so the clone's catalog is at the
        // same prefix; the table reads the data directory restored below.
        clone.prefix.clone_from(&self.prefix);
        let objects = self
            .store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list");
        for object in objects {
            let bytes = self
                .store
                .get(&object.location)
                .await
                .expect("get")
                .bytes()
                .await
                .expect("bytes");
            clone
                .store
                .put(&object.location, bytes.into())
                .await
                .expect("copy object");
        }
        for suffix in ["", "-wal", "-shm"] {
            let from = PathBuf::from(format!("{}{suffix}", self.db.display()));
            if from.exists() {
                std::fs::copy(from, format!("{}{suffix}", clone.db.display()))
                    .expect("copy sqlite");
            }
        }
        let saved = self.root.path().join("saved-data");
        std::fs::rename(&self.data, &saved).expect("park original data");
        let restore = Restore {
            live: self.data.clone(),
            saved,
        };
        copy_dir(&restore.saved, &restore.live);
        let catalog = clone.catalog(false).await;
        let metadata = catalog.get_table("replay").await.expect("durable table");
        let table_id = metadata.table_id;
        let records = catalog
            .get_insert_records(&table_id)
            .await
            .expect("durable inserts");
        let snapshots = catalog
            .get_all_snapshot_sequences(&table_id)
            .await
            .expect("durable snapshots");
        let inline = catalog
            .get_inlined_data(&table_id)
            .await
            .expect("durable inline");
        let deletes = catalog
            .get_table_delete_files(&table_id)
            .await
            .expect("durable vectors");
        let normalize = |seq: i64| {
            *sequences
                .get(&seq)
                .unwrap_or_else(|| panic!("unmapped sequence {seq}, map={sequences:?}"))
        };
        let mut insert_records = [0; 2];
        for (key, seq) in records {
            insert_records[decode_key(&key)] = normalize(seq);
        }
        let mut inline_rows = Vec::new();
        for data in inline {
            for (key, value) in
                batch_rows(&deserialize_ipc_to_batch(&data.data_ipc).expect("inline IPC"))
            {
                inline_rows.push((key, value, normalize(data.sequence_number)));
            }
        }
        inline_rows.sort_unstable();
        let mut delete_entries = Vec::new();
        for file in deletes {
            // A vector carried inline in the record holds its keys there, each
            // at the vector's sequence.
            if let Some(deletes) = &file.inline {
                assert_eq!(
                    deletes.encoding,
                    crate::metadata::InlineDeletesEncoding::SortedKeys,
                    "a key vector"
                );
                crate::provider::delete::inline_deletes::decode_sorted_keys(
                    &deletes.payload,
                    file.delete_count,
                    |key| {
                        delete_entries.push((
                            decode_key(key),
                            normalize(file.sequence_number),
                            normalize(file.reinsert_sequence.unwrap_or(0)),
                        ));
                    },
                )
                .expect("inline vector keys");
                continue;
            }
            let reader = arrow_ipc::reader::FileReader::try_new(
                // A data path in a local location is a `file://` URL.
                std::fs::File::open(
                    url::Url::parse(&file.path)
                        .ok()
                        .and_then(|url| url.to_file_path().ok())
                        .unwrap_or_else(|| PathBuf::from(&file.path)),
                )
                .expect("vector file"),
                None,
            )
            .expect("vector IPC");
            for batch in reader {
                let batch = batch.expect("vector batch");
                let keys = batch
                    .column_by_name("row_key")
                    .expect("row_key")
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .expect("binary keys");
                // A file holding several delete sequences gives each key its
                // own, as the deletion index reads it; the file's sequence is
                // the highest of them.
                let key_sequences = batch
                    .column_by_name(crate::provider::delete::vector_io::KEY_DELETE_SEQUENCE_COLUMN)
                    .map(|column| {
                        column
                            .as_any()
                            .downcast_ref::<arrow::array::Int64Array>()
                            .expect("Int64 delete sequences")
                            .clone()
                    });
                for row in 0..batch.num_rows() {
                    let sequence = key_sequences
                        .as_ref()
                        .map_or(file.sequence_number, |sequences| sequences.value(row));
                    delete_entries.push((
                        decode_key(keys.value(row)),
                        normalize(sequence),
                        normalize(file.reinsert_sequence.unwrap_or(0)),
                    ));
                }
            }
        }
        delete_entries.sort_unstable();
        // Copying a file changes its `ETag`, as restoring one in place does.
        let config = VortexConfig {
            data_file_digests: matches!(self.backend, Backend::Sqlite),
            ..metadata.vortex_config
        };
        let table = open_with(self, catalog, Some(config)).await;
        table.quiesce().await;
        let current_rows = physical_rows(&table, &table.get_current_snapshot_id()).await;
        let mut protected_rows = Vec::new();
        for (id, sequence) in snapshots {
            protected_rows.push((normalize(sequence), physical_rows(&table, &id).await));
        }
        protected_rows.sort_unstable();
        let durable = MemTierCatalogView {
            current_rows,
            protected_rows,
            inline_rows,
            delete_entries,
            insert_records,
        };
        for &(key, value) in &source[acknowledged..] {
            apply(&table, key, value).await;
        }
        let result = rows(&table).await;
        drop(table);
        drop(restore);
        Probe {
            rows: result,
            catalog: durable,
        }
    }
}
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("mkdir");
    for entry in std::fs::read_dir(from).expect("read dir") {
        let entry = entry.expect("entry");
        if entry.file_type().expect("type").is_dir() {
            copy_dir(&entry.path(), &to.join(entry.file_name()));
        } else {
            std::fs::copy(entry.path(), to.join(entry.file_name())).expect("copy file");
        }
    }
}
struct Restore {
    live: PathBuf,
    saved: PathBuf,
}
impl Drop for Restore {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.live).expect("remove probe data");
        std::fs::rename(&self.saved, &self.live).expect("restore original data");
    }
}
/// The builder for the table on `disk`: with its data in the object-native
/// location, the store a `file://` location's data is read through.
fn builder(disk: &Disk, catalog: Arc<dyn MetadataCatalog>) -> CayenneTableProviderBuilder {
    let builder = CayenneTableProviderBuilder::new(catalog, SessionContext::new().runtime_env());
    match disk.backend {
        Backend::Object => builder.with_object_store(crate::metadata::ObjectStoreConfig {
            url: url::Url::from_directory_path(&disk.data).expect("data url"),
            store: crate::dataset_storage::local_directory_store(),
        }),
        Backend::Sqlite => builder,
    }
}
fn base_path(disk: &Disk) -> String {
    match disk.backend {
        Backend::Object => url::Url::from_file_path(&disk.data)
            .expect("data url")
            .to_string(),
        Backend::Sqlite => disk.data.to_string_lossy().into_owned(),
    }
}
async fn open(disk: &Disk, catalog: Arc<dyn MetadataCatalog>) -> Arc<CayenneTableProvider> {
    open_with(disk, catalog, None).await
}
async fn open_with(
    disk: &Disk,
    catalog: Arc<dyn MetadataCatalog>,
    config: Option<VortexConfig>,
) -> Arc<CayenneTableProvider> {
    let mut builder = builder(disk, catalog);
    if let Some(config) = config {
        let runtime = SessionContext::new().runtime_env();
        builder = builder.with_context(CayenneContext::new(&config, runtime, "replay"));
    }
    let table = builder.open("replay").await.expect("reopen");
    table.install_slot_advancer(Arc::new(Ack::default()));
    Arc::new(table)
}
async fn initial(disk: &mut Disk, catalog: Arc<dyn MetadataCatalog>) -> Arc<CayenneTableProvider> {
    let table = builder(disk, Arc::clone(&catalog))
        .create(CreateTableOptions {
            table_name: "replay".into(),
            schema: schema(),
            primary_key: vec!["id".into()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()]))),
            base_path: base_path(disk),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::Memory,
                deletion_mode: DeletionMode::Key,
                inline_max_rows: 0,
                cdc_mem_tier_min_flush_bytes: 0,
                cdc_mem_tier_seal_age_ms: 0,
                cdc_mem_tier_max_age_ms: 0,
                cdc_mem_tier_max_bytes: 0,
                // K=min(3, trigger-2)=0; the real bake still needs two inputs.
                compaction_trigger_protected_snapshots: 2,
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create table");
    // The object-native catalog picks the folder a new dataset is created in.
    disk.data = match disk.backend {
        Backend::Object => url::Url::parse(table.table_path_str())
            .expect("table url")
            .to_file_path()
            .expect("table directory"),
        Backend::Sqlite => PathBuf::from(table.table_path_str()),
    };
    // Seed the model's genesis through the real file writer, at exactly S=1.
    let sequence = table
        .reserve_sequences_local(1)
        .await
        .expect("genesis sequence");
    assert_eq!(sequence, 1);
    table
        .seed_protected_snapshot_at_sequence(
            single_batch_stream(batch(&[(0, 1), (1, 2)])),
            sequence,
            1,
            None,
        )
        .await
        .expect("genesis snapshot");
    catalog
        .commit_pending_for(table.table_id())
        .await
        .expect("genesis flush");
    assert_eq!(
        catalog
            .get_all_snapshot_sequences(table.table_id())
            .await
            .expect("snapshots")
            .len(),
        1
    );
    let table = Arc::new(table);
    assert_eq!(rows(&table).await, vec![(0, 1), (1, 2)]);
    table
}

struct Operation {
    task: tokio::task::JoinHandle<()>,
    arrived: mpsc::UnboundedReceiver<&'static str>,
    release: Arc<Semaphore>,
    /// Whether a full rewrite committed, once it has ended.
    rewrote: Arc<parking_lot::Mutex<Option<bool>>>,
}
impl Drop for Operation {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Operation {
    fn start(table: Arc<CayenneTableProvider>, action: &str) -> Self {
        let (send, arrived) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let gate = Arc::clone(&release);
        *table.test_mem_tier_step_hook.lock() = Some(Arc::new(move |step| {
            let send = send.clone();
            let gate = Arc::clone(&gate);
            Box::pin(async move {
                send.send(step).expect("driver alive");
                gate.acquire().await.expect("release").forget();
            })
        }));
        let action = action.to_string();
        let rewrote = Arc::new(parking_lot::Mutex::new(None));
        let ended = Arc::clone(&rewrote);
        let task = tokio::spawn(async move {
            match action.as_str() {
                "SealCapture" => {
                    table.seal_mem_tier_durable().await.expect("seal");
                }
                "CkCapture" => {
                    table.checkpoint_mem_tier().await.expect("checkpoint");
                }
                "FullRewriteCapture" => {
                    let committed = table
                        .rewrite_current_snapshot_holding_bounded(None, true)
                        .await
                        .expect("full rewrite");
                    *ended.lock() = Some(committed);
                }
                _ => panic!("unknown operation {action}"),
            }
        });
        Self {
            task,
            arrived,
            release,
            rewrote,
        }
    }
    async fn at(&mut self, action: &str) {
        let arrived = tokio::time::timeout(Duration::from_secs(30), self.arrived.recv())
            .await
            .expect("operation boundary timed out");
        assert_eq!(arrived, Some(action), "wrong operation boundary");
    }
    async fn cancel(mut self) {
        self.task.abort();
        let result = (&mut self.task).await;
        assert!(
            result.is_err_and(|e| e.is_cancelled()),
            "cancel parked task"
        );
    }
    /// Wait for the operation to end without releasing another step.
    async fn join(mut self) {
        tokio::time::timeout(Duration::from_secs(30), &mut self.task)
            .await
            .expect("operation end timed out")
            .expect("operation task");
    }
    async fn finish(mut self) {
        self.release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(30), &mut self.task)
            .await
            .expect("operation end timed out")
            .expect("operation task");
    }
}

#[derive(Default, Debug)]
struct Counts {
    actions: BTreeMap<String, usize>,
    live: usize,
    recovery: usize,
    acknowledgements: usize,
    durable_state_checks: usize,
    matched_durable: usize,
    matched_durable_plus_pending: usize,
    bake_pruned_entries: usize,
    bakes_committed: usize,
    bakes_declined: usize,
}
/// Where a `Cancel` that directly follows a `FullRewrite` lands in the
/// engine's rewrite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LateCancel {
    /// Each step runs to its end before the next starts.
    None,
    /// The cancel lands after the rewrite found every outcome known and
    /// before its catalog commit; the rewrite then commits.
    AfterOutcomeCheck,
    /// As [`Self::AfterOutcomeCheck`], and the replacement table is opened
    /// on the catalog while the old rewrite is still paused there.
    AfterOutcomeCheckReplacementWhilePaused,
}
async fn replay(
    backend: Backend,
    run: &str,
    actions: &[String],
    counts: &mut Counts,
) -> Vec<String> {
    replay_with(backend, run, actions, counts, LateCancel::None).await
}
async fn replay_with(
    backend: Backend,
    run: &str,
    actions: &[String],
    counts: &mut Counts,
    late_cancel: LateCancel,
) -> Vec<String> {
    let mut failures = Vec::new();
    let mut model_actions = Vec::new();
    let mut sequences = BTreeMap::from([(0, 0), (1, 1)]);
    let mut model_high = 1;
    let mut disk = Disk::new(backend);
    let mut catalog = Some(disk.catalog(true).await);
    let mut table = Some(initial(&mut disk, Arc::clone(catalog.as_ref().expect("catalog"))).await);
    let ack = Arc::new(Ack::default());
    table
        .as_ref()
        .expect("table")
        .install_slot_advancer(Arc::clone(&ack) as Arc<dyn SlotAdvancer>);
    let mut operation: Option<Operation> = None;
    let mut rewrite: Option<Operation> = None;
    let mut source = vec![];
    let mut redelivery = None;
    // The cancel already ran within the rewrite before it, and the
    // replacement it opened while the rewrite was paused, if any.
    let mut cancelled_early = false;
    let mut replacement: Option<Arc<CayenneTableProvider>> = None;
    for (index, action) in actions.iter().enumerate() {
        model_actions.push(action.clone());
        let expected = cayenne_metastore_model::mem_tier_steps(run, &model_actions)
            .unwrap_or_else(|| panic!("disabled model prefix {run} {model_actions:?}"))
            .pop()
            .expect("step");
        let label = format!(
            "{backend:?} {run} step {index} {action}; trace={:?}",
            &actions[..=index]
        );
        *counts
            .actions
            .entry(action.split('(').next().expect("kind").into())
            .or_default() += 1;
        let numeric = action.split_once('(').map(|(_, rest)| {
            rest.trim_end_matches(')')
                .split(',')
                .map(|v| v.trim().parse::<usize>().expect("numeric action"))
                .collect::<Vec<_>>()
        });
        match action.as_str() {
            _ if action.starts_with("Upsert(") || action.starts_with("Delete(") => {
                let args = numeric.expect("arguments");
                let key = args[0];
                let value = args.get(1).copied();
                let position = if let Some(cursor) = redelivery {
                    assert_eq!(source[cursor], (key, value), "redelivery");
                    cursor + 1
                } else {
                    source.push((key, value));
                    source.len()
                };
                redelivery = (position < source.len()).then_some(position);
                let epoch = apply(table.as_ref().expect("table"), key, value).await;
                ack.epochs.lock().insert(epoch, position);
            }
            "SealCapture" | "CkCapture" | "FullRewriteCapture" => {
                let mut task = Operation::start(Arc::clone(table.as_ref().expect("table")), action);
                task.at(action).await;
                if action == "FullRewriteCapture" {
                    assert!(rewrite.replace(task).is_none());
                } else {
                    assert!(operation.replace(task).is_none());
                }
            }
            "SealStage" | "CkPrecompute" | "CkStage" | "CkPublish" => {
                let task = operation.as_mut().expect("operation");
                task.release.add_permits(1);
                task.at(action).await;
            }
            "SealEnd" | "CkEnd" => {
                operation.take().expect("operation").finish().await;
            }
            "FullRewrite"
                if late_cancel != LateCancel::None
                    && actions.get(index + 1).map(String::as_str) == Some("Cancel") =>
            {
                // The model's `FullRewrite` then `Cancel`, as the engine can
                // interleave them: the cancel lands between the rewrite's
                // outcome check and its catalog commit.
                let task = rewrite.take().expect("rewrite");
                let old = Arc::clone(table.as_ref().expect("table"));
                let (checked, at_check) = tokio::sync::oneshot::channel::<()>();
                let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
                *old.test_post_rewrite_outcome_check_hook.lock() = Some(Box::new(move || {
                    Box::pin(async move {
                        checked.send(()).expect("driver alive");
                        resumed.await.expect("driver resumes the rewrite");
                    })
                }));
                task.release.add_permits(1);
                tokio::time::timeout(Duration::from_secs(30), at_check)
                    .await
                    .expect("the rewrite reaches its outcome check")
                    .expect("the rewrite passed its outcome check");
                operation
                    .take()
                    .expect("a seal or checkpoint in progress")
                    .cancel()
                    .await;
                assert!(
                    old.refuses_work_until_reload(),
                    "{label}: the cancel left the old table's outcome known"
                );
                cancelled_early = true;
                if late_cancel == LateCancel::AfterOutcomeCheckReplacementWhilePaused {
                    let opened = open(&disk, Arc::clone(catalog.as_ref().expect("catalog"))).await;
                    replacement = Some(opened);
                }
                resume.send(()).expect("rewrite alive");
                let committed = Arc::clone(&task.rewrote);
                task.join().await;
                assert_eq!(
                    *committed.lock(),
                    Some(true),
                    "{label}: a rewrite past its outcome check commits"
                );
                if let Some(opened) = &replacement {
                    // The replacement loaded the snapshot the rewrite replaced.
                    assert_ne!(
                        opened.get_current_snapshot_id(),
                        old.get_current_snapshot_id(),
                        "{label}: the replacement opened after the old rewrite committed"
                    );
                }
            }
            "FullRewrite" => {
                let task = rewrite.take().expect("rewrite");
                let committed = Arc::clone(&task.rewrote);
                task.finish().await;
                assert_eq!(
                    *committed.lock(),
                    Some(true),
                    "{label}: model FullRewrite must commit"
                );
            }
            "Flush" => {
                let t = table.as_ref().expect("table");
                catalog
                    .as_ref()
                    .expect("catalog")
                    .commit_pending_for(t.table_id())
                    .await
                    .expect("flush");
            }
            "Bake" => {
                let table = table.as_ref().expect("table");
                let before = table.pk_deletion_snapshot().delete_len();
                let inputs = table.protected_snapshots.load().len();
                let keep = table.bake_keep_recent_snapshots();
                let committed = table
                    .bake_seq_prefix_protected_snapshots()
                    .await
                    .expect("bake");
                let after = table.pk_deletion_snapshot().delete_len();
                eprintln!(
                    "BAKE {label} inputs={inputs} keep_recent={keep} committed={committed} deletes_before={before} deletes_after={after}"
                );
                if committed {
                    counts.bakes_committed += 1;
                    counts.bake_pruned_entries += before.saturating_sub(after);
                } else {
                    counts.bakes_declined += 1;
                }
            }
            "Crash" => {
                // A crash stops every task at once: the reopen a cancelled
                // operation would ask for, which commits what the table
                // buffered, never runs.
                table.as_ref().expect("table").test_hold_reopen_requests();
                if let Some(task) = operation.take() {
                    task.cancel().await;
                }
                if let Some(task) = rewrite.take() {
                    task.cancel().await;
                }
                table.as_ref().expect("table").quiesce().await;
                table.take();
                catalog.take();
                ack.epochs.lock().clear();
            }
            "Cancel" => {
                // The seal or checkpoint stops while the process runs on. Its
                // outcome is unknown, so the table asks to be reopened, which
                // commits what it buffered; the runtime then reloads the
                // dataset on the same catalog, and the source replays from its
                // last acknowledged position.
                if cancelled_early {
                    cancelled_early = false;
                } else {
                    operation
                        .take()
                        .expect("a seal or checkpoint in progress")
                        .cancel()
                        .await;
                }
                let old = table.take().expect("table");
                tokio::time::timeout(Duration::from_secs(30), old.test_wait_for_reopen_request())
                    .await
                    .expect("the reopen request ends");
                assert!(
                    old.refuses_work_until_reload(),
                    "{label}: the cancelled operation left the table's outcome known, so it asks for no reload"
                );
                // A full rewrite in flight on the old table ends without
                // committing: the cancel left the old table's outcome unknown.
                if let Some(task) = rewrite.take() {
                    let committed = Arc::clone(&task.rewrote);
                    task.finish().await;
                    assert_eq!(
                        *committed.lock(),
                        Some(false),
                        "{label}: the old table's full rewrite committed after the cancel"
                    );
                }
                old.quiesce().await;
                drop(old);
                ack.epochs.lock().clear();
                let reopened = match replacement.take() {
                    Some(opened) => opened,
                    None => open(&disk, Arc::clone(catalog.as_ref().expect("catalog"))).await,
                };
                reopened.install_slot_advancer(Arc::clone(&ack) as Arc<dyn SlotAdvancer>);
                table = Some(reopened);
                redelivery = (ack.position() < source.len()).then_some(ack.position());
            }
            "Recover" => {
                catalog = Some(disk.catalog(false).await);
                let reopened = open(&disk, Arc::clone(catalog.as_ref().expect("catalog"))).await;
                reopened.install_slot_advancer(Arc::clone(&ack) as Arc<dyn SlotAdvancer>);
                table = Some(reopened);
                redelivery = (ack.position() < source.len()).then_some(ack.position());
            }
            _ => panic!("unmapped/control-only action: {label}"),
        }
        if action.starts_with("Upsert(")
            || action.starts_with("Delete(")
            || matches!(action.as_str(), "CkCapture" | "SealCapture")
        {
            let count = expected
                .sequence_high_water
                .checked_sub(model_high)
                .expect("monotone reservation");
            let actual_high = table.as_ref().expect("table").sequence_high_water().await;
            for offset in 0..count {
                sequences.insert(
                    actual_high - i64::try_from(offset).expect("offset"),
                    expected.sequence_high_water - offset,
                );
            }
        }
        model_high = expected.sequence_high_water;
        // available also excludes incomplete source redelivery; live_rows is still
        // defined there, so check every prefix except an outstanding Crash.
        if cancelled_early {
            // The cancel already landed: the old table refuses queries until
            // it reloads, and the next step reads its replacement.
        } else if let Some(table) = &table {
            counts.live += 1;
            compare(
                &mut failures,
                "live",
                &label,
                &rows(table).await,
                &expected.live_rows,
            );
        }
        counts.acknowledgements += 1;
        compare(
            &mut failures,
            "ack",
            &label,
            &ack.position(),
            &expected.acknowledged_position,
        );
        counts.recovery += 1;
        let _files = if let Some(table) = &table {
            Some(Arc::clone(&table.file_deletion_fence).read_owned().await)
        } else {
            None
        };
        let probe = disk.probe(&source, ack.position(), &sequences).await;
        counts.durable_state_checks += 1;
        let durable = probe.catalog == expected.durable && probe.rows == expected.recovered_rows;
        let early = matches!(backend, Backend::Object)
            && probe.catalog == expected.durable_plus_pending
            && probe.rows == expected.recovered_rows_plus_pending;
        if durable {
            counts.matched_durable += 1;
        } else if early {
            counts.matched_durable_plus_pending += 1;
            // Carry this exact observed publication into subsequent model prefixes,
            // including Crash/Recover. An explicit later Flush remains a no-op.
            assert_ne!(
                expected.pending_changes.len(),
                0,
                "{:?}",
                expected.pending_changes
            );
            model_actions.push("Flush".into());
        } else {
            let error = format!(
                "durable state: {label}\nengine={:?} recovered={:?}\nmodel durable={:?} recovered={:?}\nmodel durable+pending={:?} recovered={:?} pending={:?}",
                probe.catalog,
                probe.rows,
                expected.durable,
                expected.recovered_rows,
                expected.durable_plus_pending,
                expected.recovered_rows_plus_pending,
                expected.pending_changes
            );
            eprintln!("{error}");
            failures.push(error);
        }
    }
    if let Some(task) = operation.take() {
        task.cancel().await;
    }
    if let Some(task) = rewrite.take() {
        task.cancel().await;
    }
    if let Some(table) = table {
        table.quiesce().await;
    }
    failures
}
fn compare<T: std::fmt::Debug + PartialEq>(
    failures: &mut Vec<String>,
    check: &str,
    label: &str,
    actual: &T,
    expected: &T,
) {
    if actual != expected {
        let error = format!("{check}: {label}\nengine={actual:?} model={expected:?}");
        eprintln!("{error}");
        failures.push(error);
    }
}
async fn suite(backend: Backend) {
    let mut counts = Counts::default();
    let mut failures = Vec::new();
    let native = include_str!("../../../../tests/traces/mem-tier-seal-delete-only.jsonl");
    let native_compatible = native.lines().all(|line| {
        let value: serde_json::Value = serde_json::from_str(line).expect("trace");
        let actions = value["actions"]
            .as_array()
            .expect("actions")
            .iter()
            .map(|a| a.as_str().expect("action").to_string())
            .collect::<Vec<_>>();
        cayenne_metastore_model::mem_tier_steps("mem-tier-seal-delete-only-sqlite", &actions)
            .is_some()
    });
    eprintln!("{backend:?} object-native traces enabled in SQLite model: {native_compatible}");
    let traces = if matches!(backend, Backend::Sqlite) && !native_compatible {
        include_str!("../../../../tests/traces/mem-tier-seal-delete-only-sqlite.jsonl")
    } else {
        native
    };
    for line in traces.lines() {
        let value: serde_json::Value = serde_json::from_str(line).expect("trace JSON");
        let actions = value["actions"]
            .as_array()
            .expect("actions")
            .iter()
            .map(|a| a.as_str().expect("action").to_string())
            .collect::<Vec<_>>();
        failures.extend(
            replay(
                backend,
                match backend {
                    Backend::Object => "mem-tier-seal-delete-only",
                    Backend::Sqlite => "mem-tier-seal-delete-only-sqlite",
                },
                &actions,
                &mut counts,
            )
            .await,
        );
    }
    eprintln!("{backend:?} {counts:?}");
    assert_eq!(counts.bakes_declined, 0, "enabled model bakes must commit");
    assert!(
        counts.bakes_committed > 0 && counts.bake_pruned_entries > 0,
        "exercise real bake and prune"
    );
    assert!(
        failures.is_empty(),
        "{} divergences (traces printed above)",
        failures.len()
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_object() {
    suite(Backend::Object).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_sqlite() {
    suite(Backend::Sqlite).await;
}

/// The known-defect witnesses must satisfy the candidate model on the guarded
/// engine. Temporarily removing a safeguard makes these ordinary comparisons
/// fail; the oracle is never switched to accepting the defective model's rows.
async fn control_witness(text: &str) {
    let trace: serde_json::Value = text
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("JSON"))
        .find(|value| {
            value["status"] == "FAIL" && value["property"] == "recovered reads match the source"
        })
        .expect("FAIL witness");
    // The split model has extra phase actions. On the one-call engine these
    // boundaries do not exist; the mutation inserts its second call between
    // CkStage and CkPublish, with the partial commit exposed at CkStage. The
    // engine reserves the seal's sequence inside its capture, so the late
    // reservation the unreserved model makes in `SealReserve` has no boundary
    // either: an apply replayed after `SealCapture` lands after that reservation.
    let actions = trace["actions"]
        .as_array()
        .expect("actions")
        .iter()
        .map(|a| a.as_str().expect("action"))
        .filter(|a| !matches!(*a, "CkStageRest" | "SealStageRest" | "SealReserve"))
        .map(str::to_string)
        .collect::<Vec<_>>();
    let mut counts = Counts::default();
    let failures = replay(
        Backend::Object,
        "mem-tier-seal-delete-only",
        &actions,
        &mut counts,
    )
    .await;
    eprintln!("control witness {counts:?}");
    assert!(
        failures.is_empty(),
        "{} control divergences (traces printed above)",
        failures.len()
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_control_seal() {
    control_witness(include_str!(
        "../../../../tests/traces/mem-tier-current-3-exhaust.jsonl"
    ))
    .await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_control_one_call() {
    control_witness(include_str!(
        "../../../../tests/traces/mem-tier-no-one-call.jsonl"
    ))
    .await;
}
/// A second seal acknowledges an apply that landed while the first seal was
/// encoding its shadow rows. The shadow's sequence must be below that apply's
/// delete, or the superseded shadow row is visible beside its replacement after
/// a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_control_capture_reservation() {
    control_witness(include_str!(
        "../../../../tests/traces/mem-tier-no-capture-reservation.jsonl"
    ))
    .await;
}

/// A seal or checkpoint is cancelled after it staged its changes, and the table
/// reloads. Unless the reload first commits what the table buffered, a later
/// commit carries the cancelled changes into a catalog the reloaded table did
/// not read, and the source is acknowledged past rows a restart cannot
/// recover.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_control_cancel_flush() {
    control_witness(include_str!(
        "../../../../tests/traces/mem-tier-cancel-no-flush.jsonl"
    ))
    .await;
}

/// A bake prunes a key's delete from the in-memory index while its delete vector
/// stays in the catalog; the key is upserted again with no delete of its own, and
/// a second bake folds that row. The second bake's tag must stay at or above the
/// pruned delete, or a restart reloads the vector and hides the row (#16706).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_control_pruned_floor() {
    control_witness(include_str!(
        "../../../../tests/traces/mem-tier-no-pruned-floor.jsonl"
    ))
    .await;
}

/// After two seals and a restart, a bake must leave the key with one visible
/// row: the second seal's tombstone hides the first seal's inline shadow, and
/// that tombstone is above every snapshot the bake folds, so the bake must not
/// prune it. The engine and the model must agree on this trace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_bake_after_two_seals() {
    let actions: Vec<String> = [
        "Upsert(0, 10)",
        "CkCapture",
        "CkPrecompute",
        "CkStage",
        "CkPublish",
        "Upsert(0, 11)",
        "CkEnd",
        "SealCapture",
        "SealStage",
        "SealEnd",
        "Upsert(0, 12)",
        "SealCapture",
        "SealStage",
        "SealEnd",
        "Crash",
        "Recover",
        "Bake",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let model = cayenne_metastore_model::mem_tier_steps("mem-tier-seal-delete-only", &actions)
        .expect("enabled model trace");
    let last = model.last().expect("step");
    assert_eq!(
        last.live_rows,
        vec![(0, 12), (1, 2)],
        "the model keeps one row"
    );
    for (backend, run) in [
        (Backend::Object, "mem-tier-seal-delete-only"),
        (Backend::Sqlite, "mem-tier-seal-delete-only-sqlite"),
    ] {
        let mut counts = Counts::default();
        let failures = replay(backend, run, &actions, &mut counts).await;
        eprintln!("bake after two seals {backend:?} {counts:?}");
        assert_eq!(
            counts.bakes_committed, 1,
            "{backend:?}: the bake must commit"
        );
        // The only delete is key 0's, from the second seal, above every snapshot
        // the bake folds: pruning it would leave the first seal's shadow
        // unhidden.
        assert_eq!(
            counts.bake_pruned_entries, 0,
            "{backend:?}: the bake must keep the delete above the snapshots it folds"
        );
        assert!(
            failures.is_empty(),
            "{backend:?}: {} divergences (traces printed above)",
            failures.len()
        );
    }
}

/// A checkpoint cancelled at its stage step while a full rewrite of the same
/// table is between its capture and its commit: the table reloads, and the
/// old table's rewrite ends without committing, so it cannot fold away what
/// the reloaded table and the replayed source wrote. The engine and the
/// model must agree on every read along the trace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_cancel_during_full_rewrite() {
    let actions: Vec<String> = [
        "FullRewriteCapture",
        "Upsert(0, 10)",
        "Upsert(1, 11)",
        "CkCapture",
        "CkPrecompute",
        "CkStage",
        "Cancel",
        "Upsert(0, 10)",
        "Upsert(1, 11)",
        "Flush",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let model = cayenne_metastore_model::mem_tier_steps("mem-tier-seal-delete-only", &actions)
        .expect("enabled model trace");
    let last = model.last().expect("step");
    assert_eq!(
        last.live_rows,
        vec![(0, 10), (1, 11)],
        "the model reads the source's rows"
    );
    let mut counts = Counts::default();
    let failures = replay(
        Backend::Object,
        "mem-tier-seal-delete-only",
        &actions,
        &mut counts,
    )
    .await;
    eprintln!("cancel during a full rewrite {counts:?}");
    assert_eq!(counts.live, actions.len(), "every step read the live table");
    assert!(
        failures.is_empty(),
        "{} divergences (traces printed above)",
        failures.len()
    );
}

/// A checkpoint cancelled at its stage step after a full rewrite of the same
/// table found every outcome known and before the rewrite's catalog commit:
/// the rewrite commits, which is the model's `FullRewrite` then `Cancel`.
/// Also with the replacement table opened while the old rewrite is paused
/// there. The engine and the model must agree on every live read and on the
/// recovered rows and catalog along the trace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mem_tier_model_replay_cancel_after_the_rewrites_outcome_check() {
    let actions: Vec<String> = [
        "FullRewriteCapture",
        "Upsert(0, 10)",
        "Upsert(1, 11)",
        "CkCapture",
        "CkPrecompute",
        "CkStage",
        "FullRewrite",
        "Cancel",
        "Upsert(0, 10)",
        "Upsert(1, 11)",
        "Flush",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let model = cayenne_metastore_model::mem_tier_steps("mem-tier-seal-delete-only", &actions)
        .expect("enabled model trace");
    assert_eq!(
        model.last().expect("step").live_rows,
        vec![(0, 10), (1, 11)],
        "the model reads the source's rows"
    );
    for late_cancel in [
        LateCancel::None,
        LateCancel::AfterOutcomeCheck,
        LateCancel::AfterOutcomeCheckReplacementWhilePaused,
    ] {
        let mut counts = Counts::default();
        let failures = replay_with(
            Backend::Object,
            "mem-tier-seal-delete-only",
            &actions,
            &mut counts,
            late_cancel,
        )
        .await;
        eprintln!("cancel after the rewrite's outcome check {late_cancel:?} {counts:?}");
        // Under a late cancel the old table refuses the read between the
        // rewrite and the cancel.
        let refused = usize::from(late_cancel != LateCancel::None);
        assert_eq!(
            counts.live,
            actions.len() - refused,
            "{late_cancel:?}: every other step read the live table"
        );
        assert!(
            failures.is_empty(),
            "{late_cancel:?}: {} divergences (traces printed above)",
            failures.len()
        );
    }
}
