// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A merge of key deletion vectors records the merged vector at the highest key
//! sequence it holds. A bake prunes the in-memory deletion index by each key's
//! sequence, while the deletion-vector sweep and the tombstone clears remove a
//! vector by its recorded sequence. A key deleted and then inserted again must be
//! visible after a restart, whatever cutoff those passes take.

use super::*;
use crate::metadata::DeletionMode;
use crate::metastore::object_native::{NativeCatalogConfig, ObjectNativeCatalog};
use datafusion::prelude::{col, lit};
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::{ObjectStore, memory::InMemory, path::Path as ObjectPath};
use std::path::PathBuf;

const TABLE: &str = "dv_merge_cutoff";

/// A local object-native location: the catalog in an in-memory store, the data
/// in a `file://` dataset folder.
struct Location {
    root: TempDir,
    data: PathBuf,
    prefix: String,
    store: Arc<dyn ObjectStore>,
    /// A `file://` datalake folder, for a table with a cold tier.
    cold: Option<PathBuf>,
}

impl Location {
    fn with_cold_tier() -> Self {
        let mut location = Self::new();
        let cold = location.root.path().join("cold");
        std::fs::create_dir_all(&cold).expect("cold dir");
        location.cold = Some(cold);
        location
    }

    fn new() -> Self {
        let root =
            tempfile::tempdir_in(std::env::current_dir().expect("cwd")).expect("workspace tempdir");
        let location = root.path().join("state").join("cayenne").join("v1");
        let data = location
            .join("datasets")
            .join(crate::metastore::object_native::new_dataset_folder(TABLE))
            .join("data");
        Self {
            prefix: format!("{}/catalog", location.to_string_lossy().trim_matches('/')),
            data,
            root,
            store: Arc::new(InMemory::new()),
            cold: None,
        }
    }

    async fn catalog(&self, create: bool) -> Arc<dyn MetadataCatalog> {
        let config = NativeCatalogConfig {
            checkpoint_after_batches: usize::MAX,
            ..NativeCatalogConfig::default()
        };
        let prefix = ObjectPath::from(self.prefix.as_str());
        Arc::new(if create {
            ObjectNativeCatalog::create_with_config(Arc::clone(&self.store), prefix, config)
                .await
                .expect("create catalog")
        } else {
            ObjectNativeCatalog::open_with_config(Arc::clone(&self.store), prefix, config)
                .await
                .expect("open catalog")
        })
    }

    fn builder(&self, catalog: Arc<dyn MetadataCatalog>) -> CayenneTableProviderBuilder {
        CayenneTableProviderBuilder::new(catalog, SessionContext::new().runtime_env())
            .with_object_store(crate::metadata::ObjectStoreConfig {
                url: url::Url::from_directory_path(&self.data).expect("data url"),
                store: crate::dataset_storage::local_directory_store(),
            })
    }

    async fn create(&self) -> Arc<CayenneTableProvider> {
        self.create_with(Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".into(),
        ]))))
        .await
    }

    /// A table with no `on_conflict`: an insert of new keys while it holds no
    /// pending deletes is appended into the current snapshot.
    async fn create_appending(&self) -> Arc<CayenneTableProvider> {
        self.create_with(None).await
    }

    async fn create_with(&self, on_conflict: Option<OnConflict>) -> Arc<CayenneTableProvider> {
        let table = self
            .builder(self.catalog(true).await)
            .create(CreateTableOptions {
                table_name: TABLE.into(),
                schema: schema(),
                primary_key: vec!["id".into()],
                on_conflict,
                base_path: url::Url::from_file_path(&self.data)
                    .expect("data url")
                    .to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    deletion_mode: DeletionMode::Key,
                    // Every insert is a protected snapshot and every delete a vector.
                    inline_max_rows: 0,
                    // The bake folds all but the newest protected snapshot.
                    compaction_trigger_protected_snapshots: 3,
                    compaction_background_interval_ms: 3_600_000,
                    cold_tier_location: self
                        .cold
                        .as_ref()
                        .map(|cold| format!("file://{}", cold.to_string_lossy())),
                    cold_tier_warm_max_files: 1,
                    cold_tier_gc_interval_ms: 300_000,
                    cold_tier_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create table");
        Arc::new(table)
    }

    async fn reopen(&self) -> Arc<CayenneTableProvider> {
        Arc::new(
            self.builder(self.catalog(false).await)
                .open(TABLE)
                .await
                .expect("reopen"),
        )
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn insert(table: &CayenneTableProvider, rows: &[(i64, i64)]) {
    let ids: Vec<i64> = rows.iter().map(|row| row.0).collect();
    let values: Vec<i64> = rows.iter().map(|row| row.1).collect();
    insert_batch(table, id_value_batch(schema(), &ids, &values)).await;
}

async fn delete(table: &CayenneTableProvider, id: i64) {
    let ctx = SessionContext::new();
    let plan = table
        .delete_from(&ctx.state(), vec![col("id").eq(lit(id))])
        .await
        .expect("delete planned");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("delete runs");
}

async fn rows(table: &Arc<CayenneTableProvider>) -> Vec<(i64, i64)> {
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
    let mut out = Vec::new();
    for batch in batches {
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
        for row in 0..batch.num_rows() {
            out.push((ids.value(row), values.value(row)));
        }
    }
    out
}

/// The table's key deletion vectors as `(recorded sequence, delete count)`.
async fn vectors(table: &CayenneTableProvider) -> Vec<(i64, i64)> {
    let mut out: Vec<(i64, i64)> = table
        .catalog
        .get_table_delete_files(&table.table_metadata.table_id)
        .await
        .expect("list vectors")
        .into_iter()
        .filter(|file| file.source_data_file_path.is_none())
        .map(|file| (file.sequence_number, file.delete_count))
        .collect();
    out.sort_unstable();
    out
}

/// The delete sequence the in-memory deletion index holds for each of `ids`.
fn tombstones(table: &CayenneTableProvider, ids: &[i64]) -> Vec<Option<i64>> {
    let index = int64_tombstones(table);
    ids.iter()
        .map(|id| index.get(*id).map(|tombstone| tombstone.delete_sequence))
        .collect()
}

/// Rows the SQL semantics give after the schedule below: key 0 deleted and
/// inserted again with value 999, key 1 deleted.
const EXPECTED: [(i64, i64); 9] = [
    (0, 999),
    (2, 20),
    (3, 30),
    (10, 100),
    (11, 110),
    (20, 200),
    (21, 210),
    (30, 300),
    (40, 400),
];

/// Snapshots at sequences 1 to 3 hold the rows; key 0 is deleted at 4,
/// sequences 5 and 6 are reserved, and key 1 is deleted at 7. With `merge`, the
/// two deletes merge into one vector recorded at 7 that holds key 0 at 4: no
/// snapshot is published between them yet. The snapshots at 5 and 6 then
/// publish, as a write that reserved its sequence before the merge read the
/// table's state and publishes after it does. A bake folds the snapshots at 1
/// to 5 (cutoff 5, between the two deletes) and keeps the one at 6, so the
/// sweep keeps every vector recorded above 6. Key 0 is inserted again with no
/// cached key set, and the table restarts.
async fn bake_between_two_deletes(merge: bool) -> Vec<(i64, i64)> {
    let location = Location::new();
    let table = location.create().await;
    insert(&table, &[(0, 0), (1, 10), (2, 20), (3, 30)]).await;
    insert(&table, &[(10, 100), (11, 110)]).await;
    insert(&table, &[(20, 200), (21, 210)]).await;
    delete(&table, 0).await;
    let reserved = table
        .reserve_sequences_local(2)
        .await
        .expect("reserve two sequences");
    delete(&table, 1).await;
    assert_eq!(
        reserved, 5,
        "precondition: the reserved sequences are 5 and 6"
    );
    assert_eq!(
        vectors(&table).await,
        [(4, 1), (7, 1)],
        "precondition: one vector per delete, at sequences 4 and 7"
    );
    if merge {
        assert_eq!(
            table.merge_key_deletion_vectors().await.expect("merge"),
            KeyDeletionVectorMerge::Committed,
            "precondition: nothing at sequence 5 or 6 is published yet, so the deletes merge"
        );
        assert_eq!(vectors(&table).await, [(7, 2)], "one merged vector");
    }
    for (offset, id) in [(0, 30), (1, 40)] {
        table
            .seed_protected_snapshot_at_sequence(
                single_batch_stream(id_value_batch(schema(), &[id], &[id * 10])),
                reserved + offset,
                1,
                None,
            )
            .await
            .expect("publish a snapshot at a reserved sequence");
    }
    assert!(
        table
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("bake"),
        "precondition: the bake commits"
    );
    let index_after_bake = tombstones(&table, &[0, 1]);
    // Without the merge, the bake prunes key 0 (deleted at 4) at its cutoff 5.
    // With it, the cutoff is lowered below the merged vector's lowest key, so
    // key 0 stays in memory as long as the vector stays live.
    assert_eq!(
        index_after_bake,
        if merge {
            vec![Some(4), Some(7)]
        } else {
            vec![None, Some(7)]
        },
        "merge={merge}: the deletion index after the bake"
    );
    table.drain_orphan_dv_sweep(1).await;
    let vectors_after_sweep = vectors(&table).await;
    // Without the merge, key 0's own vector (at 4) leaves memory and the catalog
    // together; key 1's (at 7) stays in both. With it, the merged vector stays.
    assert_eq!(
        vectors_after_sweep,
        if merge { vec![(7, 2)] } else { vec![(7, 1)] },
        "merge={merge}: the vectors the sweep keeps"
    );
    table.clear_cached_pk_keyset();
    insert(&table, &[(0, 999)]).await;
    let live = rows(&table).await;
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    let recovered = rows(&reopened).await;
    reopened.quiesce().await;
    eprintln!(
        "merge={merge}: index after bake {index_after_bake:?}; vectors after sweep \
         {vectors_after_sweep:?}; live {live:?}; after restart {recovered:?}"
    );
    assert_eq!(live, EXPECTED, "merge={merge}: live rows");
    recovered
}

/// A merged vector recorded at sequence 7 that holds key 0 at 4 outlives a
/// bake whose cutoff (5) is between its keys. A prune at that cutoff would drop
/// key 0 from memory: the insert of key 0 would then record no re-insert, and
/// the restart would hide it. Without the merge, the sweep removes key 0's own
/// vector after the bake.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_inserted_again_after_a_bake_between_merged_deletes_survives_restart() {
    assert_eq!(
        bake_between_two_deletes(false).await,
        EXPECTED,
        "without a merge: rows after restart"
    );
    assert_eq!(
        bake_between_two_deletes(true).await,
        EXPECTED,
        "with a merge: rows after restart"
    );
}

/// Append key 60 into the current snapshot. A rewrite beside datalake files
/// rewrites only the current snapshot's own files and leaves the protected
/// snapshots, where every upsert and every write behind a pending delete lands.
async fn append_into_the_current_snapshot(table: &CayenneTableProvider) {
    insert(table, &[(60, 600)]).await;
    let current = table
        .catalog
        .get_snapshot_files(
            &table.table_metadata.table_id,
            &table.get_current_snapshot_id(),
        )
        .await
        .expect("list the current snapshot's files");
    assert!(
        !current.is_empty(),
        "precondition: key 60 is in the current snapshot, so the rewrite has rows to write"
    );
}

/// How a test removes tombstones from a table with a cold tier.
#[derive(Debug, Clone, Copy)]
enum ColdTombstoneRemoval {
    /// The clear a datalake compaction runs once no cold row needs them.
    Clear,
    /// A current-snapshot rewrite, which clears up to the oldest cold file.
    Rewrite,
}

/// A table with a cold tier holds a mem-tier checkpoint's vector for two
/// sequences: absorbed deletes of keys 50 and 51 (never inserted), at a
/// sequence below the newest datalake file and at one above it, recorded at the
/// higher. `removal` then removes the tombstones at or below a cutoff from the
/// datalake files' sequences, between the two keys. The vector must then leave
/// the catalog, or both of its keys must stay in memory, which is what a
/// restart reads back. Key 50 is inserted, and the table restarts.
async fn checkpoint_vector_across_a_cold_cutoff(
    removal: ColdTombstoneRemoval,
) -> (Vec<(i64, i64)>, Vec<(i64, i64)>) {
    let location = Location::with_cold_tier();
    let table = match removal {
        ColdTombstoneRemoval::Clear => location.create().await,
        ColdTombstoneRemoval::Rewrite => location.create_appending().await,
    };
    insert(&table, &[(0, 0), (1, 10)]).await;
    let low = table
        .reserve_sequences_local(1)
        .await
        .expect("reserve a sequence");
    insert(&table, &[(2, 20), (3, 30)]).await;
    assert!(
        table.promote_warm_to_cold().await.expect("promotion"),
        "precondition: the promotion moves the rows to the datalake"
    );
    if matches!(removal, ColdTombstoneRemoval::Rewrite) {
        append_into_the_current_snapshot(&table).await;
    }
    let high = table
        .reserve_sequences_local(1)
        .await
        .expect("reserve a sequence");
    let key = |id: i64| -> Box<[u8]> { id.to_be_bytes().to_vec().into_boxed_slice() };
    let written = table
        .write_key_deletion_vectors_by_sequence(vec![(low, vec![key(50)]), (high, vec![key(51)])])
        .await
        .expect("write the checkpoint's vector");
    assert_eq!(
        written.len(),
        1,
        "precondition: one vector for both sequences"
    );
    table
        .catalog
        .commit_on_conflict_deletions(
            written,
            &table.table_metadata.table_id,
            Vec::new(),
            high,
            None,
        )
        .await
        .expect("commit the checkpoint's vector");
    table.quiesce().await;
    drop(table);
    let table = location.reopen().await;
    assert_eq!(
        tombstones(&table, &[50, 51]),
        [Some(low), Some(high)],
        "precondition: both keys load"
    );
    match removal {
        ColdTombstoneRemoval::Clear => table.clear_tombstones_no_cold_row_needs().await,
        ColdTombstoneRemoval::Rewrite => assert!(
            table.force_full_compaction().await.expect("rewrite"),
            "precondition: the rewrite commits"
        ),
    }
    let vectors_after = vectors(&table).await;
    let index_after = tombstones(&table, &[50, 51]);
    table.clear_cached_pk_keyset();
    insert(&table, &[(50, 500)]).await;
    let live = rows(&table).await;
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    let recovered = rows(&reopened).await;
    reopened.quiesce().await;
    eprintln!(
        "{removal:?}: low {low}, high {high}; vectors after {vectors_after:?}, index after \
         {index_after:?}; live {live:?}; after restart {recovered:?}"
    );
    assert!(
        vectors_after.is_empty() || index_after == [Some(low), Some(high)],
        "{removal:?}: the vector stays ({vectors_after:?}) with only {index_after:?} of its \
         keys in memory"
    );
    (live, recovered)
}

/// A datalake compaction's tombstone clear at a cutoff inside a mem-tier
/// checkpoint's vector must not drop the vector's low keys from memory while
/// the vector stays: an insert of such a key would record no re-insert, and the
/// restart would hide it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_tombstone_clear_inside_a_checkpoint_vector_keeps_a_later_insert() {
    let expected = vec![(0, 0), (1, 10), (2, 20), (3, 30), (50, 500)];
    let (live, recovered) =
        checkpoint_vector_across_a_cold_cutoff(ColdTombstoneRemoval::Clear).await;
    assert_eq!(live, expected, "live rows");
    assert_eq!(recovered, expected, "rows after restart");
}

/// The same for a current-snapshot rewrite, whose clear is capped at the
/// oldest datalake file's sequence: the restart shows the rows the table showed
/// before it, key 50 included.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_capped_rewrite_inside_a_checkpoint_vector_keeps_a_later_insert() {
    let (live, recovered) =
        checkpoint_vector_across_a_cold_cutoff(ColdTombstoneRemoval::Rewrite).await;
    assert_eq!(
        live,
        [(0, 0), (1, 10), (2, 20), (3, 30), (50, 500), (60, 600)],
        "live rows"
    );
    assert_eq!(recovered, live, "rows after restart");
}

/// Plant deletes of keys 50 at `low` and 51 at `high` that are still in the mem
/// tier, as an apply that reserved `low` before the promotion's checkpoint and
/// landed after it would leave them.
fn plant_pending_deletes(table: &CayenneTableProvider, low: i64, high: i64) {
    for (sequence, id) in [(low, 50), (high, 51)] {
        let mut tombstones = crate::provider::mem_tier::SegmentTombstones::from_int64_keys([id]);
        tombstones.stamp(sequence);
        let shard = table.mem_tier.shard(0);
        let next = shard
            .load()
            .append_segment(Arc::new(vec![]), sequence, tombstones, 0, 0, 0);
        shard.store(Arc::new(next));
    }
}

/// A test seam that runs a mem-tier checkpoint at the seam, after planting the
/// deletes `plant` names there when it names any: to completion when `held`
/// says the pass holds nothing a checkpoint waits for, else in a task that waits
/// for the pass to let it go, left in the returned slot for the test to await
/// afterwards (running it inline then would deadlock).
type CheckpointSlot = Arc<ParkingMutex<Option<tokio::task::JoinHandle<()>>>>;
fn checkpoint_at_seam(
    table: &CayenneTableProvider,
    plant: Option<(i64, i64)>,
    held: impl FnOnce() -> bool + Send + 'static,
) -> (TestPostCaptureHook, CheckpointSlot) {
    let checkpointing = table.clone_for_write();
    let slot: CheckpointSlot = Arc::new(ParkingMutex::new(None));
    let spawned = Arc::clone(&slot);
    let hook: TestPostCaptureHook = Box::new(move || {
        Box::pin(async move {
            if let Some((low, high)) = plant {
                plant_pending_deletes(&checkpointing, low, high);
            }
            let run = async move {
                checkpointing
                    .checkpoint_mem_tier()
                    .await
                    .expect("the checkpoint at the seam");
            };
            if held() {
                *spawned.lock() = Some(tokio::spawn(run));
            } else {
                run.await;
            }
        })
    });
    (hook, slot)
}

async fn await_checkpoint(slot: &CheckpointSlot) -> bool {
    let handle = slot.lock().take();
    match handle {
        Some(handle) => {
            handle.await.expect("the checkpoint task");
            true
        }
        None => false,
    }
}

/// A mem-tier checkpoint that starts between the span read and the prune of a
/// datalake compaction's tombstone clear must not have its vector split by that
/// clear. Deletes of keys 50 and 51 are still in the mem tier, 50 below the
/// newest datalake file and 51 above it, so the checkpoint writes one vector for
/// both, recorded at 51's sequence. The clear holds `mem_checkpoint_lock` from
/// its span read to its prune, so the checkpoint waits for it; without that the
/// checkpoint publishes in the window. The vector must leave the catalog, or
/// both of its keys must stay in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_during_a_cold_tombstone_clear_keeps_its_vector_whole() {
    let location = Location::with_cold_tier();
    let table = location.create().await;
    insert(&table, &[(0, 0), (1, 10)]).await;
    let low = table
        .reserve_sequences_local(1)
        .await
        .expect("reserve a sequence");
    insert(&table, &[(2, 20), (3, 30)]).await;
    assert!(
        table.promote_warm_to_cold().await.expect("promotion"),
        "precondition: the promotion moves the rows to the datalake"
    );
    let high = table
        .reserve_sequences_local(1)
        .await
        .expect("reserve a sequence");
    plant_pending_deletes(&table, low, high);
    let lock = table.mem_checkpoint_lock_for_writer();
    let (hook, slot) = checkpoint_at_seam(&table, None, move || lock.try_lock().is_err());
    *table.test_cold_tombstone_clear_hook.lock() = Some(hook);
    table.clear_tombstones_no_cold_row_needs().await;
    assert!(
        table.test_cold_tombstone_clear_hook.lock().is_none(),
        "precondition: the seam fired inside the clear"
    );
    let waited = await_checkpoint(&slot).await;
    let vectors_after = vectors(&table).await;
    let index_after = tombstones(&table, &[50, 51]);
    table.clear_cached_pk_keyset();
    insert(&table, &[(50, 500)]).await;
    let live = rows(&table).await;
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    let recovered = rows(&reopened).await;
    reopened.quiesce().await;
    eprintln!(
        "low {low}, high {high}; checkpoint waited for the clear: {waited}; vectors after \
         {vectors_after:?}, index after {index_after:?}; live {live:?}; after restart \
         {recovered:?}"
    );
    assert_eq!(
        vectors_after,
        [(high, 2)],
        "precondition: the checkpoint wrote one vector for both deletes"
    );
    assert_eq!(
        index_after,
        [Some(low), Some(high)],
        "the vector stays, so both of its keys stay in memory"
    );
    let expected = vec![(0, 0), (1, 10), (2, 20), (3, 30), (50, 500)];
    assert_eq!(live, expected, "live rows");
    assert_eq!(recovered, expected, "rows after restart");
}

/// The same for a current-snapshot rewrite of a table with a datalake, whose
/// clear is capped at the oldest datalake file. The rewrite runs beside
/// writers, so the deletes land in the mem tier after it captured its state,
/// and a checkpoint starts right after it reads the cap. The rewrite reads the
/// cap, commits and clears the index under `listing_fence`, where a checkpoint
/// publishes its keys, so the checkpoint publishes after the clear.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_during_a_cold_capped_rewrite_keeps_its_vector_whole() {
    let location = Location::with_cold_tier();
    let table = location.create_appending().await;
    insert(&table, &[(0, 0), (1, 10)]).await;
    let low = table
        .reserve_sequences_local(1)
        .await
        .expect("reserve a sequence");
    insert(&table, &[(2, 20), (3, 30)]).await;
    assert!(
        table.promote_warm_to_cold().await.expect("promotion"),
        "precondition: the promotion moves the rows to the datalake"
    );
    let high = table
        .reserve_sequences_local(1)
        .await
        .expect("reserve a sequence");
    append_into_the_current_snapshot(&table).await;
    let fence = Arc::clone(&table.listing_fence);
    let (hook, slot) = checkpoint_at_seam(&table, Some((low, high)), move || {
        fence.try_write().is_err()
    });
    *table.test_cold_cap_read_hook.lock() = Some(hook);
    let rewrote = table.force_full_compaction().await.expect("rewrite");
    assert!(
        table.test_cold_cap_read_hook.lock().is_none(),
        "precondition: the seam fired inside the rewrite"
    );
    let waited = await_checkpoint(&slot).await;
    let vectors_after = vectors(&table).await;
    let index_after = tombstones(&table, &[50, 51]);
    table.clear_cached_pk_keyset();
    insert(&table, &[(50, 500)]).await;
    let live = rows(&table).await;
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    let recovered = rows(&reopened).await;
    reopened.quiesce().await;
    eprintln!(
        "low {low}, high {high}; rewrote {rewrote}; checkpoint waited for the rewrite: \
         {waited}; vectors after {vectors_after:?}, index after {index_after:?}; live \
         {live:?}; after restart {recovered:?}"
    );
    assert_eq!(
        vectors_after,
        [(high, 2)],
        "precondition: the checkpoint wrote one vector for both deletes"
    );
    assert_eq!(
        index_after,
        [Some(low), Some(high)],
        "the vector stays, so both of its keys stay in memory"
    );
    assert_eq!(
        live,
        [(0, 0), (1, 10), (2, 20), (3, 30), (50, 500), (60, 600)],
        "live rows"
    );
    assert_eq!(recovered, live, "rows after restart");
}

/// A re-insert published while a merge runs must stay visible after the sweep
/// and a restart. Key 0 is deleted at 4. An upsert of key 0 reserves 5 for
/// its delete and 6 for its insert, key 1 is deleted at 7, and the merge lists
/// the vectors at 4 and 7. The upsert then publishes, as a pipelined upsert
/// that commits its deletes with its data does: its row at 6 and a vector that
/// deletes key 0 at 5 and re-inserts it at 6. A vector recorded at 7 that holds
/// key 0 would outlive that re-insert: a bake keeps the snapshot at 6, so the
/// sweep removes the vectors at or below 6, and the restart would read key 0's
/// delete with no re-insert.
///
/// `before_lock` lands the upsert after the merge's check with no lock held,
/// so only its check under the commit's locks sees it; otherwise it lands
/// before that first check.
async fn reinsert_published_during_a_merge(before_lock: bool) {
    let location = Location::new();
    let table = location.create().await;
    insert(&table, &[(0, 0), (1, 10), (2, 20), (3, 30)]).await;
    insert(&table, &[(10, 100), (11, 110)]).await;
    insert(&table, &[(20, 200), (21, 210)]).await;
    delete(&table, 0).await;
    let reserved = table
        .reserve_sequences_local(2)
        .await
        .expect("reserve the upsert's sequences");
    delete(&table, 1).await;
    assert_eq!(reserved, 5, "precondition: the upsert holds 5 and 6");
    assert_eq!(vectors(&table).await, [(4, 1), (7, 1)], "precondition");
    let upserting = table.clone_for_write();
    let hook: TestPostCaptureHook = Box::new(move || {
        Box::pin(async move {
            upserting
                .seed_protected_snapshot_at_sequence(
                    single_batch_stream(id_value_batch(schema(), &[0], &[999])),
                    reserved + 1,
                    1,
                    None,
                )
                .await
                .expect("publish the upsert's row");
            let key: Box<[u8]> = 0_i64.to_be_bytes().to_vec().into_boxed_slice();
            let written = upserting
                .write_key_deletion_vectors(reserved, vec![key.clone()])
                .await
                .expect("write the upsert's vector")
                .expect("one vector");
            // The catalog records the vector's re-insert at the insert sequence
            // because it names the re-inserted key.
            upserting
                .catalog
                .commit_on_conflict_deletions(
                    written
                        .into_iter()
                        .map(|result| result.delete_file)
                        .collect(),
                    &upserting.table_metadata.table_id,
                    vec![key.to_vec()],
                    reserved + 1,
                    None,
                )
                .await
                .expect("commit the upsert's vector");
            upserting
                .refresh_deletion_cache()
                .await
                .expect("publish the upsert's vector in memory");
        })
    });
    if before_lock {
        *table.test_key_vector_merge_pre_lock_hook.lock() = Some(hook);
    } else {
        *table.test_key_vector_merge_pre_commit_hook.lock() = Some(hook);
    }
    let merge = table.merge_key_deletion_vectors().await.expect("merge");
    assert!(
        table.test_key_vector_merge_pre_lock_hook.lock().is_none()
            && table.test_key_vector_merge_pre_commit_hook.lock().is_none(),
        "precondition: the upsert published inside the merge"
    );
    let vectors_after_merge = vectors(&table).await;
    assert!(
        table
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("bake"),
        "precondition: the bake commits"
    );
    table.drain_orphan_dv_sweep(1).await;
    let vectors_after_sweep = vectors(&table).await;
    let expected = vec![
        (0, 999),
        (2, 20),
        (3, 30),
        (10, 100),
        (11, 110),
        (20, 200),
        (21, 210),
    ];
    let live = rows(&table).await;
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    let recovered = rows(&reopened).await;
    reopened.quiesce().await;
    eprintln!(
        "before_lock={before_lock}: merge {merge:?}; vectors after merge {vectors_after_merge:?}, after sweep \
         {vectors_after_sweep:?}; live {live:?}; after restart {recovered:?}"
    );
    assert_eq!(live, expected, "live rows");
    assert_eq!(recovered, expected, "rows after restart");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reinsert_published_during_a_merge_survives_the_sweep_and_restart() {
    reinsert_published_during_a_merge(false).await;
}

/// The same, with the upsert landing between the merge's two checks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reinsert_published_before_the_merge_locks_survives_the_sweep_and_restart() {
    reinsert_published_during_a_merge(true).await;
}

/// Two vectors that span sequences, written by two mem-tier checkpoints of one
/// running table, must both hold back a prune. The first holds key 50 below the
/// newest datalake file and 51 above it, the second keys 52 and 53 above it.
/// The datalake compaction's clear then takes its cutoff from the datalake
/// files, inside the first vector's span: both of its keys must stay in memory
/// while it stays, and the insert of key 50 must survive a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_checkpoint_vectors_both_hold_back_a_cold_tombstone_clear() {
    let location = Location::with_cold_tier();
    let table = location.create().await;
    insert(&table, &[(0, 0), (1, 10)]).await;
    let low = table
        .reserve_sequences_local(1)
        .await
        .expect("reserve a sequence");
    insert(&table, &[(2, 20), (3, 30)]).await;
    assert!(
        table.promote_warm_to_cold().await.expect("promotion"),
        "precondition: the promotion moves the rows to the datalake"
    );
    let high = table
        .reserve_sequences_local(1)
        .await
        .expect("reserve a sequence");
    plant_pending_deletes(&table, low, high);
    table
        .checkpoint_mem_tier()
        .await
        .expect("the first checkpoint");
    let later = table
        .reserve_sequences_local(2)
        .await
        .expect("reserve two sequences");
    for (sequence, id) in [(later, 52), (later + 1, 53)] {
        let mut tombstones = crate::provider::mem_tier::SegmentTombstones::from_int64_keys([id]);
        tombstones.stamp(sequence);
        let shard = table.mem_tier.shard(0);
        let next = shard
            .load()
            .append_segment(Arc::new(vec![]), sequence, tombstones, 0, 0, 0);
        shard.store(Arc::new(next));
    }
    table
        .checkpoint_mem_tier()
        .await
        .expect("the second checkpoint");
    assert_eq!(
        vectors(&table).await,
        [(high, 2), (later + 1, 2)],
        "precondition: one vector for each checkpoint"
    );
    table.clear_tombstones_no_cold_row_needs().await;
    let vectors_after = vectors(&table).await;
    let index_after = tombstones(&table, &[50, 51, 52, 53]);
    table.clear_cached_pk_keyset();
    insert(&table, &[(50, 500)]).await;
    let live = rows(&table).await;
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    let recovered = rows(&reopened).await;
    reopened.quiesce().await;
    eprintln!(
        "low {low}, high {high}, later {later}; vectors after {vectors_after:?}, index after \
         {index_after:?}; live {live:?}; after restart {recovered:?}"
    );
    assert_eq!(
        vectors_after,
        [(high, 2), (later + 1, 2)],
        "precondition: the clear keeps both vectors"
    );
    assert_eq!(
        index_after,
        [Some(low), Some(high), Some(later), Some(later + 1)],
        "both vectors stay, so all of their keys stay in memory"
    );
    let expected = vec![(0, 0), (1, 10), (2, 20), (3, 30), (50, 500)];
    assert_eq!(live, expected, "live rows");
    assert_eq!(recovered, expected, "rows after restart");
}
