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

//! The object-native metastore publishes each mem-tier seal and checkpoint of a
//! `cdc_durability: memory` table as one record, so no crash and no concurrent
//! commit exposes part of one (#16147, #16167).
//!
//! One scenario drives the real provider through a data-bearing checkpoint, a
//! seal with an upsert and a delete, a checkpoint that clears the seal's
//! shadow, a tombstones-only checkpoint, a re-insert of a key deleted by an
//! earlier checkpoint, and a final seal. An in-memory model of the rows,
//! independent of Cayenne, gives the version each seal or checkpoint makes
//! durable.
//!
//! - Every seal and checkpoint stages its changes in one call: with each staged
//!   change committed as its own record, it adds exactly one record to the
//!   dataset's log. Staged in more than one call, a concurrent commit of the
//!   table's pending changes, as a CDC apply's acknowledgement point makes,
//!   could publish one part alone.
//! - The process crashes at every metastore write of the scenario in turn
//!   ([`CrashStore`]), then the catalog and table reopen from what reached the
//!   store. The table must serve one of the versions the model says could be
//!   durable at that point: every key once, with its value from that version,
//!   and `COUNT(*)` equal to the rows served. It runs again while another task
//!   commits the table's pending changes in a loop.

#![expect(
    clippy::expect_used,
    reason = "test setup and exact scenario assertions"
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use cayenne::metadata::{CdcDurability, CreateTableOptions, DeletionMode, VortexConfig};
use cayenne::metastore::object_native::{NativeCatalogConfig, ObjectNativeCatalog, dataset_log_at};
use cayenne::{CayenneTableProvider, CayenneTableProviderBuilder, MetadataCatalog, SlotAdvancer};
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use object_store_occ::headlog::{Group, Reader};
use object_store_sim::crash::CrashStore;
use prost::Message;

use crate::common;

const PREFIX: &str = crate::common::LOCATION_CATALOG;
const TABLE: &str = "orders";

/// One step of the scenario.
#[derive(Clone, Copy, Debug)]
enum Step {
    Upsert(&'static [(i64, i64)]),
    Delete(&'static [i64]),
    /// A seal: the version it makes durable is every row applied so far.
    Seal,
    /// A checkpoint, likewise.
    Checkpoint,
}

impl Step {
    fn is_durable(self) -> bool {
        matches!(self, Step::Seal | Step::Checkpoint)
    }
}

const SCENARIO: &[Step] = &[
    Step::Upsert(&[(1, 10), (2, 10), (3, 10), (4, 10), (5, 10), (6, 10)]),
    // Data-bearing checkpoint into a file.
    Step::Checkpoint,
    // A supersede of a file row, a new key and a delete of a file row: the seal
    // writes shadow rows, a reinsert vector and a delete-only vector.
    Step::Upsert(&[(2, 20), (7, 20)]),
    Step::Delete(&[3]),
    Step::Seal,
    // Data-bearing checkpoint that also clears the seal's shadow.
    Step::Upsert(&[(4, 30)]),
    Step::Delete(&[5]),
    Step::Checkpoint,
    // Tombstones-only checkpoint.
    Step::Delete(&[1, 6]),
    Step::Checkpoint,
    // A re-insert of key 3, whose delete-only vector an earlier checkpoint made
    // durable.
    Step::Upsert(&[(3, 40)]),
    Step::Checkpoint,
    Step::Upsert(&[(8, 50)]),
    Step::Seal,
];

type Rows = BTreeMap<i64, i64>;

/// The versions a reopen may find, oldest first: the empty table, then the rows
/// each seal or checkpoint makes durable. Rows applied after the last durable
/// step are lost by a crash, as `cdc_durability: memory` allows: the source
/// replays them.
fn durable_versions() -> Vec<Rows> {
    let mut rows = Rows::new();
    let mut versions = vec![rows.clone()];
    for step in SCENARIO {
        match step {
            Step::Upsert(pairs) => rows.extend(pairs.iter().copied()),
            Step::Delete(keys) => {
                for key in *keys {
                    rows.remove(key);
                }
            }
            Step::Seal | Step::Checkpoint => versions.push(rows.clone()),
        }
    }
    versions
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// Where a table's data files go.
#[derive(Clone)]
enum Data {
    /// A local directory, for the SQLite metastore.
    Local(std::path::PathBuf),
    /// The object-native location of a catalog, on a store of its own, so a
    /// crash point counts only the metastore's writes.
    Location {
        url: String,
        store: Arc<dyn ObjectStore>,
    },
}

impl Data {
    fn location(catalog: &ObjectNativeCatalog) -> Self {
        Self::Location {
            url: crate::common::location_data_url(catalog, TABLE),
            store: Arc::new(InMemory::new()),
        }
    }

    fn base_path(&self) -> String {
        match self {
            Self::Local(path) => path.to_string_lossy().into_owned(),
            Self::Location { url, .. } => url.clone(),
        }
    }

    fn builder(
        &self,
        catalog: Arc<dyn MetadataCatalog>,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) -> CayenneTableProviderBuilder {
        match self {
            Self::Local(_) => CayenneTableProviderBuilder::new(catalog, runtime_env),
            Self::Location { url, store } => crate::common::table_builder_on_store(
                catalog,
                runtime_env,
                cayenne::metadata::ObjectStoreConfig {
                    url: url::Url::parse(url).expect("data url"),
                    store: Arc::clone(store),
                },
            ),
        }
    }
}

fn options(data: &Data, shards: usize) -> CreateTableOptions {
    CreateTableOptions {
        table_name: TABLE.to_string(),
        schema: schema(),
        primary_key: vec!["id".to_string()],
        on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".to_string(),
        ]))),
        base_path: data.base_path(),
        partition_column: None,
        vortex_config: VortexConfig {
            cdc_durability: CdcDurability::Memory,
            deletion_mode: DeletionMode::Key,
            // The scenario seals and checkpoints explicitly.
            cdc_mem_tier_min_flush_bytes: 0,
            cdc_mem_tier_shards: shards,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    }
}

/// Every record stays in the head log's replay, so the test can read them all.
fn config() -> NativeCatalogConfig {
    NativeCatalogConfig {
        checkpoint_after_batches: usize::MAX,
        ..NativeCatalogConfig::default()
    }
}

struct NoopSlotAdvancer;
#[async_trait::async_trait]
impl SlotAdvancer for NoopSlotAdvancer {
    async fn on_checkpoint_durable(&self, _durable_epoch: u64) {}
}

async fn open_table(
    catalog: Arc<dyn MetadataCatalog>,
    data: &Data,
    shards: usize,
    create: bool,
) -> Arc<CayenneTableProvider> {
    let runtime_env = SessionContext::new().runtime_env();
    let table = if create {
        data.builder(catalog, runtime_env)
            .create(options(data, shards))
            .await
            .expect("create the table")
    } else {
        data.builder(catalog, runtime_env)
            .open(TABLE)
            .await
            .expect("reopen the table")
    };
    assert!(
        table.is_cdc_memory_mode(),
        "the in-memory CDC tier is armed"
    );
    table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    Arc::new(table)
}

async fn run_step(table: &CayenneTableProvider, step: Step) {
    match step {
        Step::Upsert(pairs) => {
            let ids: Vec<i64> = pairs.iter().map(|(id, _)| *id).collect();
            let values: Vec<i64> = pairs.iter().map(|(_, value)| *value).collect();
            let batch = RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(values)),
                ],
            )
            .expect("upsert batch");
            let ctx = SessionContext::new();
            let write = table
                .write_cdc_append_stream(common::single_batch_stream(batch), &ctx.task_ctx())
                .await
                .expect("CDC upsert");
            assert!(
                write.in_memory_epoch().is_some(),
                "the upsert lands in the mem tier"
            );
            if write.has_pending_finalize() {
                write.finish().await.expect("finish the upsert");
            }
        }
        Step::Delete(keys) => {
            let ids = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let batch = RecordBatch::try_new(ids, vec![Arc::new(Int64Array::from(keys.to_vec()))])
                .expect("delete batch");
            table
                .write_cdc_delete_keys_in_memory(&batch)
                .await
                .expect("CDC delete")
                .expect("the delete is absorbed into the mem tier");
        }
        Step::Seal => {
            table.seal_mem_tier_durable().await.expect("seal");
        }
        Step::Checkpoint => {
            table.checkpoint_mem_tier().await.expect("checkpoint");
        }
    }
}

/// `COUNT(*)` as `table` answers it, which may come from its statistics
/// rather than a scan.
async fn counted(table: &Arc<CayenneTableProvider>) -> i64 {
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("register");
    let batches = ctx
        .sql(&format!("SELECT COUNT(*) FROM {TABLE}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("count");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 count")
        .value(0)
}

/// The rows `table` serves.
async fn served(table: &Arc<CayenneTableProvider>) -> Vec<(i64, i64)> {
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("register");
    let batches = ctx
        .sql(&format!("SELECT id, value FROM {TABLE} ORDER BY id"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    let column = |batch: &RecordBatch, index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 column")
            .clone()
    };
    batches
        .iter()
        .flat_map(|batch| {
            let (ids, values) = (column(batch, 0), column(batch, 1));
            (0..ids.len())
                .map(|row| (ids.value(row), values.value(row)))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The dataset log's records with their commit numbers, each as the names of
/// its actions.
async fn records(store: &Arc<dyn ObjectStore>) -> Vec<(u64, Vec<&'static str>)> {
    let log = dataset_log_at(Arc::clone(store), &Path::from(PREFIX), TABLE)
        .await
        .expect("read the registry")
        .expect("the dataset has a log");
    let (_, opened) = Reader::open(Arc::clone(store), log)
        .await
        .expect("open the dataset log");
    assert_eq!(opened.floor, 0, "the log was never checkpointed");
    opened
        .records
        .into_iter()
        .map(|entry| {
            let actions = Group::decode(entry.record.payload)
                .expect("group")
                .payloads
                .into_iter()
                .flat_map(|payload| {
                    cayenne_metastore_actions::Record::decode(payload)
                        .expect("catalog record")
                        .actions
                })
                .map(|action| action.name())
                .collect();
            (entry.commit, actions)
        })
        .collect()
}

/// Each seal and checkpoint stages all of its changes in one call: with every
/// staged change committed as its own record, each adds exactly one record to
/// the dataset's log. A seal or checkpoint staged in two calls would add two,
/// and a concurrent acknowledgement point could publish the first alone, which
/// a crash then exposes (#16147).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_seal_and_checkpoint_stages_its_changes_in_one_call() {
    one_record_per_step(true).await;
}

/// With the deferred commits production uses, each seal and checkpoint
/// commits its own changes at its end, as one record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_seal_and_checkpoint_publishes_one_record() {
    one_record_per_step(false).await;
}

async fn one_record_per_step(commit_each_change: bool) {
    let mut per_step = Vec::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = ObjectNativeCatalog::create_with_config(
        Arc::clone(&store),
        Path::from(PREFIX),
        NativeCatalogConfig {
            commit_each_change,
            ..config()
        },
    )
    .await
    .expect("create the catalog");
    let data = Data::location(&native);
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let table = open_table(catalog, &data, 1, true).await;
    for (index, &step) in SCENARIO.iter().enumerate() {
        let before = records(&store).await.len();
        run_step(&table, step).await;
        let added = records(&store).await.split_off(before);
        if step.is_durable() {
            per_step.push((index, format!("{step:?}"), added));
        }
    }
    assert_eq!(
        served(&table).await,
        durable_versions()
            .last()
            .expect("the final version")
            .iter()
            .map(|(id, value)| (*id, *value))
            .collect::<Vec<_>>(),
        "the live table serves the model's rows"
    );
    let split: Vec<_> = per_step
        .iter()
        .filter(|(_, _, added)| added.len() != 1)
        .collect();
    assert!(
        split.is_empty(),
        "every seal and checkpoint adds exactly one record; these did not \
         (step index, step, records added as (commit, actions)): {split:#?}"
    );
}

/// What a crash at one write left behind.
#[derive(Debug, PartialEq)]
struct Outcome {
    crash_write: usize,
    /// The step the crash interrupted.
    step: usize,
    rows: Vec<(i64, i64)>,
    /// `COUNT(*)`, which must equal the number of rows.
    count: i64,
}

/// Run the scenario on a fresh store, crashing at write `crash_write` of it
/// (or not at all when the scenario writes fewer), then reopen from the store.
/// Returns `None` when the scenario finished before the crash point.
async fn crash_at(
    crash_write: usize,
    shards: usize,
    concurrent_flushes: bool,
) -> Option<(Outcome, Vec<Rows>)> {
    let storage: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let crash = Arc::new(CrashStore::new(Arc::clone(&storage)));
    let store: Arc<dyn ObjectStore> = Arc::clone(&crash) as Arc<dyn ObjectStore>;
    let catalog = Arc::new(
        ObjectNativeCatalog::create_with_config(Arc::clone(&store), Path::from(PREFIX), config())
            .await
            .expect("create the catalog"),
    );
    let data = Data::location(&catalog);
    let table = open_table(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        &data,
        shards,
        true,
    )
    .await;

    crash.crash_after(crash_write);
    // As a CDC apply's acknowledgement point does, commit the table's pending
    // changes whenever it can. After the crash it waits forever, like the rest
    // of the process.
    let flusher = concurrent_flushes.then(|| {
        let table_id = table.table_id().to_string();
        tokio::spawn(async move {
            loop {
                if catalog.commit_pending_for(&table_id).await.is_err() {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
    });
    let progress = Arc::new(AtomicUsize::new(0));
    let scenario = {
        let progress = Arc::clone(&progress);
        tokio::spawn(async move {
            for (index, &step) in SCENARIO.iter().enumerate() {
                progress.store(index, Ordering::Release);
                run_step(&table, step).await;
            }
            progress.store(SCENARIO.len(), Ordering::Release);
        })
    };
    let mut scenario = scenario;
    tokio::select! {
        finished = &mut scenario => {
            finished.expect("the scenario runs without a crash");
            if !crash.has_crashed() {
                if let Some(flusher) = flusher {
                    flusher.abort();
                }
                return None;
            }
        }
        () = crash.crashed() => {
            // Stop the scenario before the flusher, so it never sees the state
            // an aborted flusher hands back.
            scenario.abort();
            assert!(
                scenario.await.is_err_and(|error| error.is_cancelled()),
                "the scenario stops at the crash"
            );
        }
    }
    if let Some(flusher) = flusher {
        flusher.abort();
    }
    let step = progress.load(Ordering::Acquire);

    // Restart: a new process opens the catalog and the table from what reached
    // the store.
    let reopened: Arc<dyn MetadataCatalog> = Arc::new(
        ObjectNativeCatalog::open_with_config(Arc::clone(&storage), Path::from(PREFIX), config())
            .await
            .expect("reopen the catalog after the crash"),
    );
    let table = open_table(reopened, &data, shards, false).await;
    let rows = served(&table).await;
    let count = counted(&table).await;

    // The durable steps completed before the interrupted one, and the
    // interrupted one if it is durable: its record may or may not have landed.
    let versions = durable_versions();
    let done = SCENARIO[..step.min(SCENARIO.len())]
        .iter()
        .filter(|step| step.is_durable())
        .count();
    let in_flight = SCENARIO.get(step).is_some_and(|step| step.is_durable());
    let allowed = versions[done..=done + usize::from(in_flight)].to_vec();
    Some((
        Outcome {
            crash_write,
            step,
            rows,
            count,
        },
        allowed,
    ))
}

async fn crash_at_every_write(shards: usize, concurrent_flushes: bool) {
    let mut wrong = Vec::new();
    let mut crash_points = 0;
    let mut interrupted = std::collections::BTreeSet::new();
    for crash_write in 0.. {
        let Some((outcome, allowed)) = crash_at(crash_write, shards, concurrent_flushes).await
        else {
            break;
        };
        crash_points += 1;
        interrupted.insert(outcome.step);
        let matches = usize::try_from(outcome.count).ok() == Some(outcome.rows.len())
            && allowed.iter().any(|version| {
                outcome.rows
                    == version
                        .iter()
                        .map(|(id, value)| (*id, *value))
                        .collect::<Vec<_>>()
            });
        eprintln!(
            "crash at write {crash_write}: step {} {:?}, rows {:?}, count {}, matches {matches}",
            outcome.step,
            SCENARIO.get(outcome.step),
            outcome.rows,
            outcome.count
        );
        if !matches {
            wrong.push((outcome, allowed));
        }
    }
    let durable_steps: std::collections::BTreeSet<usize> = SCENARIO
        .iter()
        .enumerate()
        .filter(|(_, step)| step.is_durable())
        .map(|(index, _)| index)
        .collect();
    // With concurrent flushes a write may publish a step that has already
    // returned, so which step a crash interrupts is only known without them.
    assert!(
        concurrent_flushes || durable_steps.is_subset(&interrupted),
        "a crash interrupted every seal and checkpoint: durable steps {durable_steps:?}, \
         interrupted steps {interrupted:?}"
    );
    assert!(
        wrong.is_empty(),
        "shards={shards}: of {crash_points} crash points, these reopened to rows that \
         are not a version the table had (outcome, allowed versions): {wrong:#?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_at_any_metastore_write_recovers_a_version_the_table_had() {
    crash_at_every_write(1, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_at_any_metastore_write_recovers_a_version_the_table_had_sharded() {
    crash_at_every_write(4, false).await;
}

/// The same crash points, while another task commits the table's pending
/// changes whenever it can: a seal or checkpoint staged in several calls would
/// be published in parts, and a crash between them would expose one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_at_any_metastore_write_under_concurrent_flushes_recovers_a_version_the_table_had()
{
    crash_at_every_write(1, true).await;
}

/// Regression test for #16278 on both metastores: rows in the current
/// snapshot and no protected snapshot (a full rewrite folded it), an upsert of
/// one of them in the mem tier, a seal, then a restart before any checkpoint.
/// Returns the rows served after the restart.
async fn seal_over_current_snapshot_then_restart(native: bool) -> Vec<(i64, i64)> {
    let tmp = tempfile::tempdir().expect("tempdir");
    let storage: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = || async {
        if native {
            Arc::new(
                ObjectNativeCatalog::open_or_create_at(
                    Arc::clone(&storage),
                    Path::from(PREFIX),
                    "memory",
                )
                .await
                .expect("native catalog"),
            ) as Arc<dyn MetadataCatalog>
        } else {
            let catalog = cayenne::CayenneCatalog::new(format!(
                "sqlite://{}",
                tmp.path().join("catalog.db").display()
            ))
            .expect("sqlite catalog");
            catalog.init().await.expect("init");
            Arc::new(catalog) as Arc<dyn MetadataCatalog>
        }
    };
    let first = catalog().await;
    let data = match first.as_any().downcast_ref::<ObjectNativeCatalog>() {
        Some(native) => Data::location(native),
        None => Data::Local(tmp.path().join("data")),
    };
    let mut table_options = options(&data, 1);
    // Durable writes land in Vortex files of the current snapshot.
    table_options.vortex_config.inline_max_rows = 0;
    let runtime_env = SessionContext::new().runtime_env();
    let table = Arc::new(
        data.builder(first, runtime_env)
            .create(table_options)
            .await
            .expect("create"),
    );
    table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    let initial = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![0, 1])),
            Arc::new(Int64Array::from(vec![1, 2])),
        ],
    )
    .expect("batch");
    common::insert_batch(table.as_ref(), initial)
        .await
        .expect("durable insert");
    table
        .flush_pending_maintenance()
        .await
        .expect("drain maintenance");
    assert_eq!(
        served(&table).await,
        vec![(0, 1), (1, 2)],
        "before the rewrite"
    );
    // Fold the write's protected snapshot into a new current snapshot.
    assert!(
        table.force_full_compaction().await.expect("rewrite"),
        "the full compaction must commit"
    );
    let protected = table
        .catalog()
        .get_all_snapshot_sequences(table.table_id())
        .await
        .expect("snapshots");
    assert!(
        protected.is_empty(),
        "the rewrite folded every protected snapshot: {protected:?}"
    );
    assert_eq!(
        served(&table).await,
        vec![(0, 1), (1, 2)],
        "before the upsert"
    );
    run_step(&table, Step::Upsert(&[(0, 10)])).await;
    assert_eq!(
        served(&table).await,
        vec![(0, 10), (1, 2)],
        "live after the upsert"
    );
    run_step(&table, Step::Seal).await;
    assert_eq!(
        served(&table).await,
        vec![(0, 10), (1, 2)],
        "live after the seal"
    );
    drop(table);
    let reopened_catalog = catalog().await;
    let reopened = open_table(reopened_catalog, &data, 1, false).await;
    served(&reopened).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seal_after_a_full_rewrite_serves_each_key_once_after_a_restart() {
    let sqlite = seal_over_current_snapshot_then_restart(false).await;
    let native = seal_over_current_snapshot_then_restart(true).await;
    assert_eq!(
        (sqlite, native),
        (vec![(0, 10), (1, 2)], vec![(0, 10), (1, 2)]),
        "(SQLite, object-native) rows after the restart"
    );
}

/// How a checkpoint's commit goes wrong in
/// [`checkpoint_then_retry_and_reopen`].
#[derive(Clone, Copy, Debug)]
enum CheckpointFault {
    /// Nothing goes wrong: the control.
    None,
    /// The dataset log's head write lands, but its reply is lost and the head
    /// cannot be read back while the checkpoint resolves it, so the checkpoint
    /// cannot tell whether it committed.
    LostReply,
    /// The head write's reply is lost, and the head can be read again once the
    /// dataset is reading its state back, so the checkpoint finds that it
    /// committed.
    LostReplyReadBack,
    /// Writing the source position the checkpoint covers fails once.
    Position,
}

/// A source that records each epoch it is acknowledged for, and fails the
/// first position write when told to.
struct RecordingSource {
    fail_position: std::sync::atomic::AtomicBool,
    acknowledged: parking_lot::Mutex<Vec<u64>>,
}

#[async_trait::async_trait]
impl SlotAdvancer for RecordingSource {
    async fn record_position(&self, _durable_epoch: u64) -> Result<(), String> {
        if self.fail_position.swap(false, Ordering::SeqCst) {
            Err("injected source-position failure".to_string())
        } else {
            Ok(())
        }
    }

    async fn on_checkpoint_durable(&self, durable_epoch: u64) {
        self.acknowledged.lock().push(durable_epoch);
    }
}

/// What [`checkpoint_then_retry_and_reopen`] observed.
#[derive(Debug, PartialEq, Eq)]
struct AfterCheckpoint {
    /// Whether the faulted checkpoint, then its retry, returned `Ok`.
    results: (bool, bool),
    /// The rows the table serves after the retry, or `None` if it refuses to
    /// serve them.
    served: Option<Vec<(i64, i64)>>,
    /// Committed snapshots after the retry, as a replica reads them.
    snapshots: usize,
    /// The rows a replica opened from the store serves.
    reopened: Vec<(i64, i64)>,
    /// Whether the source was acknowledged for any epoch after the faulted
    /// checkpoint, then after its retry.
    acknowledged: (bool, bool),
}

/// The rows `table` serves, or `None` when the query fails.
async fn try_served(table: &Arc<CayenneTableProvider>) -> Option<Vec<(i64, i64)>> {
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("register");
    let batches = ctx
        .sql(&format!("SELECT id, value FROM {TABLE} ORDER BY id"))
        .await
        .expect("plan")
        .collect()
        .await
        .ok()?;
    Some(
        batches
            .iter()
            .flat_map(|batch| {
                let column = |index: usize| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("Int64 column")
                        .clone()
                };
                let (ids, values) = (column(0), column(1));
                (0..ids.len())
                    .map(|row| (ids.value(row), values.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect(),
    )
}

/// Upserts two keys into the mem tier, checkpoints them under `fault`, then
/// checkpoints again, as the table's next flush does, and opens a replica from
/// what reached the store.
async fn checkpoint_then_retry_and_reopen(fault: CheckpointFault) -> AfterCheckpoint {
    use object_store_sim::{
        Op,
        fault::{Fault, FaultStore},
    };
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let native = Arc::new(
        ObjectNativeCatalog::create_with_config(
            Arc::clone(&store),
            Path::from(PREFIX),
            NativeCatalogConfig {
                publish_attempts: 2,
                retry_delay: std::time::Duration::from_millis(10),
                read_back_wait: std::time::Duration::from_millis(300),
                ..config()
            },
        )
        .await
        .expect("catalog"),
    );
    let data = Data::location(&native);
    let table = open_table(
        Arc::clone(&native) as Arc<dyn MetadataCatalog>,
        &data,
        1,
        true,
    )
    .await;
    let source = Arc::new(RecordingSource {
        fail_position: std::sync::atomic::AtomicBool::new(matches!(
            fault,
            CheckpointFault::Position
        )),
        acknowledged: parking_lot::Mutex::new(Vec::new()),
    });
    table.install_slot_advancer(Arc::clone(&source) as Arc<dyn SlotAdvancer>);
    run_step(&table, Step::Upsert(&[(1, 10), (2, 20)])).await;
    assert_eq!(
        served(&table).await,
        vec![(1, 10), (2, 20)],
        "the upsert is live before the checkpoint"
    );

    let first = if matches!(
        fault,
        CheckpointFault::LostReply | CheckpointFault::LostReplyReadBack
    ) {
        let head_path = native.dataset_log(TABLE).expect("dataset log").join("head");
        let is_head = move |path: &Path| path == &head_path;
        faults.arm(Op::Cas, is_head.clone(), Fault::Hold);
        let checkpoint = tokio::spawn({
            let table = Arc::clone(&table);
            async move { table.checkpoint_mem_tier().await }
        });
        let held_request =
            tokio::time::timeout(std::time::Duration::from_secs(20), faults.wait_held(None))
                .await
                .expect("the checkpoint writes the head");
        faults.fail_while(Op::Get, is_head);
        faults
            .deliver(held_request)
            .await
            .expect("the head write lands");
        faults.drop_response(held_request).expect("lose its reply");
        if matches!(fault, CheckpointFault::LostReplyReadBack) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
            while !native.is_reading_back(TABLE) {
                assert!(
                    !checkpoint.is_finished(),
                    "the checkpoint returned before its outcome was known"
                );
                assert!(
                    std::time::Instant::now() < deadline,
                    "the dataset did not start reading its state back within 15 s"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            faults.clear_rules();
        }
        let first = checkpoint.await.expect("checkpoint task");
        faults.clear_rules();
        first
    } else {
        table.checkpoint_mem_tier().await
    };
    let acknowledged_first = !source.acknowledged.lock().is_empty();
    let retry = table.checkpoint_mem_tier().await;

    let served_after = try_served(&table).await;
    let replica: Arc<dyn MetadataCatalog> = Arc::new(
        ObjectNativeCatalog::open_with_config(
            store,
            Path::from(PREFIX),
            NativeCatalogConfig {
                access: cayenne::metastore::object_native::Access::Replica,
                ..config()
            },
        )
        .await
        .expect("replica catalog"),
    );
    let reopened = open_table(Arc::clone(&replica), &data, 1, false).await;
    // Read from the replica: the writer's catalog answers nothing while it
    // resolves an unknown outcome.
    let snapshots = replica
        .get_all_snapshot_sequences(reopened.table_id())
        .await
        .expect("snapshots")
        .len();
    AfterCheckpoint {
        results: (first.is_ok(), retry.is_ok()),
        served: served_after,
        snapshots,
        reopened: served(&reopened).await,
        acknowledged: (acknowledged_first, !source.acknowledged.lock().is_empty()),
    }
}

/// The control: a checkpoint that commits publishes its rows once and
/// acknowledges the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_publishes_its_rows_once() {
    assert_eq!(
        checkpoint_then_retry_and_reopen(CheckpointFault::None).await,
        AfterCheckpoint {
            results: (true, true),
            served: Some(vec![(1, 10), (2, 20)]),
            snapshots: 1,
            reopened: vec![(1, 10), (2, 20)],
            acknowledged: (true, true),
        }
    );
}

/// A checkpoint whose commit may have landed leaves the table refusing writes
/// until it reloads, so its next flush cannot commit the same rows a second
/// time, and the source is not acknowledged: it replays from its last
/// acknowledged position into the reloaded table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_with_an_unknown_outcome_never_commits_its_rows_twice() {
    let after = checkpoint_then_retry_and_reopen(CheckpointFault::LostReply).await;
    assert_eq!(
        (
            after.results,
            after.snapshots,
            &after.reopened,
            after.acknowledged
        ),
        ((false, false), 1, &vec![(1, 10), (2, 20)], (false, false)),
        "{after:?}"
    );
    assert!(
        after
            .served
            .as_ref()
            .is_none_or(|rows| rows == &vec![(1, 10), (2, 20)]),
        "the table serves each key once, or refuses: {after:?}"
    );
}

/// A checkpoint that cannot record its source position still commits its
/// rows, once, but does not acknowledge the source for them until a later
/// checkpoint records the position, even with no new rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_that_cannot_record_its_position_commits_once_and_acknowledges_once_it_can() {
    assert_eq!(
        checkpoint_then_retry_and_reopen(CheckpointFault::Position).await,
        AfterCheckpoint {
            results: (true, true),
            served: Some(vec![(1, 10), (2, 20)]),
            snapshots: 1,
            reopened: vec![(1, 10), (2, 20)],
            acknowledged: (false, true),
        }
    );
}

/// A checkpoint whose commit reported a failure but landed is published once
/// its snapshot is read back, so its rows are stored once and the table keeps
/// serving them. The source is acknowledged for them only by the next
/// checkpoint, which records their position again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_found_committed_after_a_lost_reply_publishes_its_rows_once() {
    assert_eq!(
        checkpoint_then_retry_and_reopen(CheckpointFault::LostReplyReadBack).await,
        AfterCheckpoint {
            results: (true, true),
            served: Some(vec![(1, 10), (2, 20)]),
            snapshots: 1,
            reopened: vec![(1, 10), (2, 20)],
            acknowledged: (false, true),
        }
    );
}

/// A checkpoint stopped once its record has committed, on a metastore that
/// commits as it writes (SQLite), leaves the table refusing changes until it
/// reloads: its retry stores nothing, and a reopened table serves each key
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_stopped_after_its_record_committed_never_commits_its_rows_twice() {
    use std::future::Future;
    let tmp = tempfile::tempdir().expect("tempdir");
    let catalog = cayenne::CayenneCatalog::new(format!(
        "sqlite://{}",
        tmp.path().join("catalog.db").display()
    ))
    .expect("sqlite catalog");
    catalog.init().await.expect("init");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
    let data = Data::Local(tmp.path().join("data"));
    let table = open_table(Arc::clone(&catalog), &data, 1, true).await;
    run_step(&table, Step::Upsert(&[(1, 10), (2, 20)])).await;

    // Poll the checkpoint by hand, and stop it as soon as its snapshot is
    // committed: it is not polled again after that, so it has not seen the
    // commit's answer.
    let mut checkpoint = Box::pin(table.checkpoint_mem_tier());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let committed = catalog
            .get_all_snapshot_sequences(table.table_id())
            .await
            .expect("snapshots");
        if !committed.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the checkpoint did not commit within 30 s"
        );
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        assert!(
            checkpoint.as_mut().poll(&mut cx).is_pending(),
            "the checkpoint finished before its record was seen committed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    drop(checkpoint);

    let retry = table.checkpoint_mem_tier().await;
    let snapshots = catalog
        .get_all_snapshot_sequences(table.table_id())
        .await
        .expect("snapshots")
        .len();
    drop(table);
    let reopened = open_table(catalog, &data, 1, false).await;
    assert_eq!(
        (retry.is_ok(), snapshots, served(&reopened).await),
        (false, 1, vec![(1, 10), (2, 20)]),
        "(retry succeeded, committed snapshots, rows after reopening); retry: {retry:?}"
    );
}

/// A checkpoint cancelled while its commit is in flight asks for its table to
/// be reopened, as a write whose outcome it cannot learn does. The commit can
/// still land after the cancel, so the replacement must be opened from the
/// state that holds it: the source replays the rows it never acknowledged into
/// the replacement, and each key is stored once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_reopened_after_a_cancelled_checkpoint_stores_replayed_rows_once() {
    use object_store_sim::{
        Op,
        fault::{Fault, FaultStore},
    };
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let native = Arc::new(
        ObjectNativeCatalog::create_with_config(Arc::clone(&store), Path::from(PREFIX), config())
            .await
            .expect("catalog"),
    );
    let data = Data::location(&native);
    let table = open_table(
        Arc::clone(&native) as Arc<dyn MetadataCatalog>,
        &data,
        1,
        true,
    )
    .await;
    let mut reopens = native.reopen_watch(TABLE).expect("reopen watch");
    run_step(&table, Step::Upsert(&[(1, 10), (2, 20)])).await;

    let head_path = native.dataset_log(TABLE).expect("dataset log").join("head");
    faults.arm(Op::Cas, move |path: &Path| path == &head_path, Fault::Hold);
    let checkpoint = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.checkpoint_mem_tier().await }
    });
    let held_request =
        tokio::time::timeout(std::time::Duration::from_secs(20), faults.wait_held(None))
            .await
            .expect("the checkpoint writes the head");
    checkpoint.abort();
    assert!(
        checkpoint
            .await
            .expect_err("the checkpoint is cancelled")
            .is_cancelled(),
        "the checkpoint stopped while its commit was in flight"
    );

    // The runtime replaces the table when asked to reopen it. Give the request
    // up to 2 s to arrive while the commit is still held, then let the commit
    // land.
    let mut replacing = tokio::spawn({
        let native = Arc::clone(&native);
        let data = data.clone();
        async move {
            reopens
                .changed()
                .await
                .expect("the reopen watch stays open");
            open_table(native as Arc<dyn MetadataCatalog>, &data, 1, false).await
        }
    });
    let early = tokio::time::timeout(std::time::Duration::from_secs(2), &mut replacing)
        .await
        .ok();
    let opened_while_held = early.is_some();
    faults
        .deliver(held_request)
        .await
        .expect("the head write lands");
    faults.respond(held_request).expect("answer the head write");
    faults.clear_rules();
    let replacement = match early {
        Some(opened) => opened,
        None => tokio::time::timeout(std::time::Duration::from_secs(30), replacing)
            .await
            .expect("the table is reopened once the commit lands"),
    }
    .expect("replacement task");

    // The source was never acknowledged for the rows, so it replays them.
    run_step(&replacement, Step::Upsert(&[(1, 10), (2, 20)])).await;
    let replayed = replacement.checkpoint_mem_tier().await;
    let replica: Arc<dyn MetadataCatalog> = Arc::new(
        ObjectNativeCatalog::open_with_config(
            store,
            Path::from(PREFIX),
            NativeCatalogConfig {
                access: cayenne::metastore::object_native::Access::Replica,
                ..config()
            },
        )
        .await
        .expect("replica catalog"),
    );
    let reopened = open_table(replica, &data, 1, false).await;
    assert_eq!(
        (
            opened_while_held,
            replayed.is_ok(),
            served(&replacement).await,
            served(&reopened).await
        ),
        (false, true, vec![(1, 10), (2, 20)], vec![(1, 10), (2, 20)]),
        "(replaced before the commit landed, replay checkpoint succeeded, rows the replacement serves, rows a replica serves); replay checkpoint: {replayed:?}"
    );
}

/// A source that stops at its position write, after the checkpoint's record is
/// buffered and before it is committed, and must never be acknowledged.
struct PausedPosition(Arc<tokio::sync::Notify>);

#[async_trait::async_trait]
impl SlotAdvancer for PausedPosition {
    async fn record_position(&self, _durable_epoch: u64) -> Result<(), String> {
        self.0.notify_one();
        std::future::pending().await
    }

    async fn on_checkpoint_durable(&self, durable_epoch: u64) {
        panic!("a cancelled checkpoint acknowledged epoch {durable_epoch}");
    }
}

/// A checkpoint cancelled while its record is buffered behind another commit
/// on its dataset's log, before its own commit starts, leaves that record to
/// commit later. The table is reopened only once it has, so the replacement
/// serves its rows, and the source replaying them stores each key once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_reopened_after_a_checkpoint_cancelled_while_buffered_stores_replayed_rows_once() {
    use object_store_sim::{
        Op,
        fault::{Fault, FaultStore},
    };
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let native = Arc::new(
        ObjectNativeCatalog::create_with_config(Arc::clone(&store), Path::from(PREFIX), config())
            .await
            .expect("catalog"),
    );
    let data = Data::location(&native);
    let table = open_table(
        Arc::clone(&native) as Arc<dyn MetadataCatalog>,
        &data,
        1,
        true,
    )
    .await;
    run_step(&table, Step::Upsert(&[(1, 10), (2, 20)])).await;
    let position_reached = Arc::new(tokio::sync::Notify::new());
    table.install_slot_advancer(Arc::new(PausedPosition(Arc::clone(&position_reached))));
    let mut reopens = native.reopen_watch(TABLE).expect("reopen watch");

    // Another change on the table's log commits first, and its head write is held.
    let head_path = native.dataset_log(TABLE).expect("dataset log").join("head");
    faults.arm(Op::Cas, move |path: &Path| path == &head_path, Fault::Hold);
    let earlier = tokio::spawn({
        let native = Arc::clone(&native);
        async move {
            cayenne::catalog::with_deferred_commits(async {
                native
                    .set_sidecar_value(&format!("probe/{TABLE}"), Some(vec![7]))
                    .await
                    .expect("buffer the earlier change");
                native.commit_pending().await.expect("the earlier commit");
            })
            .await;
        }
    });
    let held_request =
        tokio::time::timeout(std::time::Duration::from_secs(20), faults.wait_held(None))
            .await
            .expect("the earlier commit writes the head");

    let checkpoint = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.checkpoint_mem_tier().await }
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        position_reached.notified(),
    )
    .await
    .expect("the checkpoint buffers its record and reaches its position write");
    assert_eq!(
        native
            .get_all_snapshot_sequences(table.table_id())
            .await
            .expect("snapshots"),
        std::collections::HashMap::new(),
        "the checkpoint's record is buffered, not committed"
    );
    checkpoint.abort();
    assert!(
        checkpoint
            .await
            .expect_err("the checkpoint is cancelled")
            .is_cancelled(),
        "the checkpoint stopped with its record buffered"
    );

    // The runtime replaces the table when asked to reopen it. Give the request
    // up to 2 s to arrive while the earlier commit is held, then let it land.
    let mut replacing = tokio::spawn({
        let native = Arc::clone(&native);
        let data = data.clone();
        async move {
            reopens
                .changed()
                .await
                .expect("the reopen watch stays open");
            open_table(native as Arc<dyn MetadataCatalog>, &data, 1, false).await
        }
    });
    let early = tokio::time::timeout(std::time::Duration::from_secs(2), &mut replacing)
        .await
        .ok();
    let opened_while_held = early.is_some();
    faults
        .deliver(held_request)
        .await
        .expect("the earlier head write lands");
    faults.respond(held_request).expect("answer the head write");
    faults.clear_rules();
    earlier.await.expect("earlier commit task");
    let replacement = match early {
        Some(opened) => opened,
        None => tokio::time::timeout(std::time::Duration::from_secs(30), replacing)
            .await
            .expect("the table is reopened once the buffered record settles"),
    }
    .expect("replacement task");
    let before_replay = served(&replacement).await;

    // The source was never acknowledged for the rows, so it replays them.
    run_step(&replacement, Step::Upsert(&[(1, 10), (2, 20)])).await;
    let replayed = replacement.checkpoint_mem_tier().await;
    let replica: Arc<dyn MetadataCatalog> = Arc::new(
        ObjectNativeCatalog::open_with_config(
            store,
            Path::from(PREFIX),
            NativeCatalogConfig {
                access: cayenne::metastore::object_native::Access::Replica,
                ..config()
            },
        )
        .await
        .expect("replica catalog"),
    );
    let reopened = open_table(replica, &data, 1, false).await;
    assert_eq!(
        (
            opened_while_held,
            before_replay,
            replayed.is_ok(),
            served(&reopened).await
        ),
        (false, vec![(1, 10), (2, 20)], true, vec![(1, 10), (2, 20)]),
        "(replaced before the buffered record settled, rows the replacement serves before replay, replay checkpoint succeeded, rows a replica serves); replay checkpoint: {replayed:?}"
    );
}
