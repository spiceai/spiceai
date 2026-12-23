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
    _root: TempDir,
    data: PathBuf,
    prefix: String,
    store: Arc<dyn ObjectStore>,
}

impl Location {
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
            _root: root,
            store: Arc::new(InMemory::new()),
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
        let table = self
            .builder(self.catalog(true).await)
            .create(CreateTableOptions {
                table_name: TABLE.into(),
                schema: schema(),
                primary_key: vec!["id".into()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec!["id".into()]))),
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

/// Rows the SQL semantics give after the schedules below: key 0 deleted and
/// inserted again with value 999, key 1 deleted.
const EXPECTED: [(i64, i64); 7] = [
    (0, 999),
    (2, 20),
    (3, 30),
    (10, 100),
    (11, 110),
    (20, 200),
    (21, 210),
];

/// Snapshots at sequences 1, 3 and 4 hold the rows; key 0 is deleted at 2 and
/// key 1 at 5. With `merge`, maintenance then tries to merge the two vectors.
/// The bake folds the snapshots at 1 and 3, so it prunes key 0 (cutoff 3) and
/// keeps key 1; the sweep then removes the vectors the snapshot at 4 no longer
/// needs. Key 0 is inserted again with no tombstone left in memory and no
/// cached key set, so the insert records no re-insert, and the table restarts.
async fn bake_between_two_deletes(merge: bool) -> Vec<(i64, i64)> {
    let location = Location::new();
    let table = location.create().await;
    insert(&table, &[(0, 0), (1, 10), (2, 20), (3, 30)]).await;
    delete(&table, 0).await;
    insert(&table, &[(10, 100), (11, 110)]).await;
    insert(&table, &[(20, 200), (21, 210)]).await;
    delete(&table, 1).await;
    assert_eq!(
        vectors(&table).await,
        [(2, 1), (5, 1)],
        "precondition: one vector per delete, at sequences 2 and 5"
    );
    if merge {
        table.merge_key_deletion_vectors().await.expect("merge");
    }
    let vectors_before_bake = vectors(&table).await;
    assert!(
        table
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("bake"),
        "precondition: the bake commits"
    );
    assert_eq!(
        table.deletion_index_len(),
        1,
        "precondition: the bake pruned key 0 and kept key 1"
    );
    table.drain_orphan_dv_sweep(1).await;
    table.clear_cached_pk_keyset();
    insert(&table, &[(0, 999)]).await;
    let live = rows(&table).await;
    let vectors_after = vectors(&table).await;
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    let recovered = rows(&reopened).await;
    reopened.quiesce().await;
    eprintln!(
        "merge={merge}: vectors before the bake {vectors_before_bake:?}, at restart \
         {vectors_after:?}; live {live:?}; after restart {recovered:?}"
    );
    assert_eq!(live, EXPECTED, "merge={merge}: live rows");
    recovered
}

/// A merged vector recorded at sequence 5 that holds key 0 at 2 would outlive
/// the bake's cutoff 3, which prunes key 0 from memory: the insert of key 0
/// then records no re-insert, and the restart hides it. Without the merge, the
/// sweep removes key 0's own vector after the bake.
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

/// Two deletes with no other state between them merge, and a tombstone clear at
/// a cutoff between the two keys' sequences keeps the re-insert of a key the
/// merged vector holds: the re-insert commits after the merge, above every
/// merged sequence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clear_between_merged_deletes_keeps_a_later_reinsert() {
    let location = Location::new();
    let table = location.create().await;
    insert(&table, &[(0, 0), (1, 10), (2, 20), (3, 30)]).await;
    insert(&table, &[(10, 100), (11, 110)]).await;
    insert(&table, &[(20, 200), (21, 210)]).await;
    delete(&table, 0).await;
    delete(&table, 1).await;
    assert_eq!(vectors(&table).await, [(4, 1), (5, 1)], "precondition");
    assert_eq!(
        table.merge_key_deletion_vectors().await.expect("merge"),
        KeyDeletionVectorMerge::Committed,
        "two deletes with nothing between them merge"
    );
    assert_eq!(vectors(&table).await, [(5, 2)], "one merged vector");
    insert(&table, &[(0, 999)]).await;
    // The pair the cold tier's tombstone clear runs, at a cutoff between the
    // merged keys' sequences.
    table
        .catalog
        .clear_key_tombstones_at_or_below(&table.table_metadata.table_id, 4)
        .await
        .expect("clear");
    table.prune_deletion_index_at_or_below(4);
    assert_eq!(rows(&table).await, EXPECTED, "live rows");
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    assert_eq!(rows(&reopened).await, EXPECTED, "rows after restart");
    reopened.quiesce().await;
}

/// A cutoff source can appear after a merge commits: writes that reserved their
/// sequences before the merge read the table's state, and publish their
/// snapshots after it, put data files inside the merged vector's sequence range.
/// Here key 0 is deleted at 4, sequences 5 and 6 are reserved, key 1 is deleted
/// at 7, and the two deletes merge into one vector recorded at 7. The snapshots
/// at 5 and 6 then publish. A bake folds the one at 5 (cutoff 5, between the
/// merged keys) and keeps the one at 6, so the sweep keeps the merged vector.
/// Key 0 is then inserted again. After a restart, the merged vector must not
/// hide that insert.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_published_inside_a_merged_vector_keeps_a_later_reinsert() {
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
    assert_eq!(vectors(&table).await, [(4, 1), (7, 1)], "precondition");
    assert_eq!(
        table.merge_key_deletion_vectors().await.expect("merge"),
        KeyDeletionVectorMerge::Committed,
        "precondition: nothing at sequence 5 or 6 is published yet, so the deletes merge"
    );
    assert_eq!(vectors(&table).await, [(7, 2)], "one merged vector");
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
    let index_after_bake = table.deletion_index_len();
    table.drain_orphan_dv_sweep(1).await;
    let vectors_after_sweep = vectors(&table).await;
    table.clear_cached_pk_keyset();
    insert(&table, &[(0, 999)]).await;
    let expected = vec![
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
    let live = rows(&table).await;
    table.quiesce().await;
    drop(table);
    let reopened = location.reopen().await;
    let recovered = rows(&reopened).await;
    reopened.quiesce().await;
    eprintln!(
        "index after bake {index_after_bake}; vectors after sweep {vectors_after_sweep:?}; \
         live {live:?}; after restart {recovered:?}"
    );
    assert_eq!(
        vectors_after_sweep,
        [(7, 2)],
        "precondition: the merged vector outlives the bake"
    );
    assert_eq!(live, expected, "live rows");
    assert_eq!(recovered, expected, "rows after restart");
}
