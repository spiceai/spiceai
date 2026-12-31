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

//! A deleted key hides its rows only in files from before the delete. A row
//! written for it afterwards is read, also when it is alone in its file and the
//! write recorded no re-insert for the key: on a table without `on_conflict`,
//! and when the write replaced a row kept inline.

use super::*;
use crate::metadata::{DeletionMode, ObjectStoreConfig, PkConflictDetection};
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use crate::provider::transaction::CayenneTransaction;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;

const TABLE: &str = "accounts";
/// The ids from here on only give a table the bytes a small-file pass needs.
const FILLER: i64 = 1_000;
const MODES: [DeletionMode; 3] = [
    DeletionMode::Auto,
    DeletionMode::Key,
    DeletionMode::Position,
];

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// Where a table lives, to open it again.
struct Location {
    object_native: bool,
    config: VortexConfig,
    dir: TempDir,
    bucket: Arc<dyn ObjectStore>,
    folder: String,
}

impl Location {
    fn new(object_native: bool, datalake: bool, config: VortexConfig) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        std::fs::create_dir(dir.path().join("datalake")).expect("datalake directory");
        let config = VortexConfig {
            target_vortex_file_size_mb: 1,
            compaction_background_interval_ms: 0,
            compaction_trigger_files: 2,
            compaction_trigger_protected_snapshots: 2,
            cold_tier_location: datalake
                .then(|| format!("file://{}", dir.path().join("datalake").display())),
            cold_tier_warm_max_files: 1,
            cold_tier_background_interval_ms: 3_600_000,
            ..config
        };
        Self {
            object_native,
            config,
            dir,
            bucket: Arc::new(InMemory::new()),
            folder: new_dataset_folder(TABLE),
        }
    }

    async fn builder(&self, access: Access) -> (CayenneTableProviderBuilder, String) {
        let ctx = SessionContext::new();
        let (catalog, base_path, store) = if self.object_native {
            let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
                Arc::clone(&self.bucket),
                ObjectStorePath::from("state/cayenne/v1/catalog"),
                "s3://bucket/state/cayenne/v1",
                NativeCatalogConfig {
                    access,
                    ..NativeCatalogConfig::default()
                },
            )
            .await
            .expect("open the object-native catalog");
            let data_url = format!(
                "s3://bucket/{}/{}/data",
                catalog.datasets_prefix(),
                self.folder
            );
            let store = ObjectStoreConfig {
                url: url::Url::parse(&data_url).expect("data url"),
                store: Arc::clone(&self.bucket),
            };
            let catalog: Arc<dyn MetadataCatalog> = Arc::new(catalog);
            (catalog, data_url, Some(store))
        } else {
            let root = self.dir.path().to_str().expect("UTF-8 path");
            let catalog: Arc<dyn MetadataCatalog> = Arc::new(
                CayenneCatalog::new(format!("sqlite://{root}/cayenne.db")).expect("catalog"),
            );
            (catalog, format!("{root}/data"), None)
        };
        catalog.init().await.expect("init the catalog");
        let mut builder = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
            .with_context(CayenneContext::new(&self.config, ctx.runtime_env(), TABLE));
        if let Some(store) = store {
            builder = builder.with_object_store(store);
        }
        (builder, base_path)
    }

    async fn create(&self, on_conflict: Option<OnConflict>) -> CayenneTableProvider {
        let (builder, base_path) = self.builder(Access::Writer).await;
        let table = builder
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: schema(),
                primary_key: vec!["id".to_string()],
                on_conflict,
                base_path,
                partition_column: None,
                vortex_config: self.config.clone(),
            })
            .await
            .expect("create the table");
        without_own_passes(table)
    }

    async fn open(&self) -> CayenneTableProvider {
        let (builder, _) = self.builder(Access::Writer).await;
        without_own_passes(builder.open(TABLE).await.expect("open the table"))
    }

    /// The table on a second server, which reads what the first one writes.
    async fn open_follower(&self) -> CayenneTableProvider {
        let (builder, _) = self.builder(Access::Replica).await;
        let follower = builder.open(TABLE).await.expect("open the follower");
        assert!(follower.serves_from_writer(), "the follower does not write");
        follower.set_replica_view_lag(Duration::ZERO);
        follower
    }
}

/// Keeps the passes a write would start from running, so that a test's own
/// calls find what there is to rewrite.
fn without_own_passes(table: CayenneTableProvider) -> CayenneTableProvider {
    table
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    table
}

/// The rows below [`FILLER`].
async fn read(provider: &CayenneTableProvider) -> Vec<(i64, i64)> {
    let mut rows = scan_id_values(provider).await;
    rows.retain(|(id, _)| *id < FILLER);
    rows
}

async fn insert(provider: &CayenneTableProvider, rows: &[(i64, i64)]) {
    let (ids, values): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
    insert_batch(provider, id_value_batch(schema(), &ids, &values)).await;
}

/// Who deletes a key.
#[derive(Clone, Copy, Debug, PartialEq)]
enum DeletedBy {
    Client,
    /// The source, whose deletes take a path of their own where the table has
    /// one for its deletion mode.
    Source,
}

impl DeletedBy {
    async fn delete(self, provider: &CayenneTableProvider, id: i64) {
        let filter = match self {
            Self::Client => col("id").eq(lit_i64(id)),
            Self::Source => col("id").in_list(vec![lit_i64(id)], false),
        };
        if self == Self::Source
            && provider
                .delete_from_cdc_fast(std::slice::from_ref(&filter))
                .await
                .expect("delete from the source")
                .is_some()
        {
            return;
        }
        let ctx = SessionContext::new();
        let plan = provider
            .delete_from(&ctx.state(), vec![filter])
            .await
            .expect("plan the delete");
        collect(plan, ctx.task_ctx()).await.expect("delete");
    }
}

/// Which server reads the rows.
#[derive(Clone, Copy, Debug, PartialEq)]
enum ReadBy {
    Writer,
    Follower,
}

/// What moves rows into other files between two steps.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Rewrite {
    None,
    SmallFiles,
    ProtectedSnapshots,
    Full,
    Datalake,
}

impl Rewrite {
    /// Whether it rewrote anything.
    async fn run(self, provider: &CayenneTableProvider) -> bool {
        // The maintenance that earlier writes queued holds the compaction lock
        // while it rebuilds the manifest, and a pass that finds the lock held
        // rewrites nothing. A rebuild that found the lock held itself runs
        // again on a task the flush does not wait for.
        provider
            .flush_pending_maintenance()
            .await
            .expect("finish the maintenance of earlier writes");
        while provider
            .manifest_rebuild_retry_scheduled
            .load(Ordering::Acquire)
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let result = match self {
            Self::None => return false,
            Self::SmallFiles => provider.compact_current_snapshot_small_files().await,
            Self::ProtectedSnapshots => {
                provider
                    .compact_protected_snapshots_subset(usize::MAX)
                    .await
            }
            Self::Full => provider.rewrite_current_snapshot_for_compaction().await,
            Self::Datalake => provider.promote_warm_to_cold().await,
        };
        result.unwrap_or_else(|error| panic!("{self:?}: {error}"))
    }
}

/// Files of rows that do not compress: one that is too large for a small-file
/// pass to pick, and four that are small and together enough for one.
async fn insert_filler(provider: &CayenneTableProvider) {
    let mut start = FILLER;
    for rows in [40_000, 10_000, 10_000, 10_000, 10_000] {
        let rows: Vec<(i64, i64)> = (start..start + rows)
            .map(|id| (id, id.wrapping_mul(0x1E37_79B9_7F4A_7C15).rotate_left(29)))
            .collect();
        insert(provider, &rows).await;
        start += 40_000;
    }
}

#[derive(Clone, Copy, Debug)]
struct Case {
    object_native: bool,
    mode: DeletionMode,
    rewrite: Rewrite,
    deleted_by: DeletedBy,
    read_by: ReadBy,
}

/// Deletes and writes of single keys, each key in a file of its own, with a
/// rewrite in between.
async fn write_delete_and_write_again(case: Case) {
    let Case {
        object_native,
        mode,
        rewrite,
        deleted_by,
        read_by,
    } = case;
    let config = VortexConfig {
        inline_max_rows: 0,
        deletion_mode: mode,
        pk_conflict_detection: PkConflictDetection::None,
        ..VortexConfig::default()
    };
    let location = Location::new(object_native, rewrite == Rewrite::Datalake, config);
    let mut table = location.create(None).await;
    let follower = match read_by {
        ReadBy::Writer => None,
        ReadBy::Follower => Some(location.open_follower().await),
    };
    if rewrite == Rewrite::SmallFiles {
        insert_filler(&table).await;
    }
    for id in 0..3 {
        insert(&table, &[(id, 1)]).await;
    }
    let rows = read(follower.as_ref().unwrap_or(&table)).await;
    assert_eq!(rows, [(0, 1), (1, 1), (2, 1)], "{case:?}");

    let mut rewrites = 0;
    for (value, rewrite_before) in [(2, true), (3, false)] {
        deleted_by.delete(&table, 0).await;
        let left = [(1, 1), (2, 1)];
        let rows = read(follower.as_ref().unwrap_or(&table)).await;
        assert_eq!(rows, left, "{case:?}: deleted before {value}");
        if rewrite_before {
            rewrites += usize::from(rewrite.run(&table).await);
            let rows = read(follower.as_ref().unwrap_or(&table)).await;
            assert_eq!(rows, left, "{case:?}: rewritten before {value}");
            if rewrite == Rewrite::SmallFiles && mode == DeletionMode::Key {
                let path = table.last_small_file_compact_path();
                assert_eq!(path, LastSmallFileCompactPath::Subset, "{case:?}");
            }
        }

        insert(&table, &[(0, value)]).await;
        let back = [(0, value), (1, 1), (2, 1)];
        let rows = read(follower.as_ref().unwrap_or(&table)).await;
        assert_eq!(rows, back, "{case:?}: written again");
        rewrites += usize::from(rewrite.run(&table).await);
        let rows = read(follower.as_ref().unwrap_or(&table)).await;
        assert_eq!(rows, back, "{case:?}: rewritten");
        drop(table);
        table = location.open().await;
        let rows = read(follower.as_ref().unwrap_or(&table)).await;
        assert_eq!(rows, back, "{case:?}: opened again");
    }

    deleted_by.delete(&table, 0).await;
    deleted_by.delete(&table, 1).await;
    insert(&table, &[(0, 4), (3, 4)]).await;
    let among_others = [(0, 4), (2, 1), (3, 4)];
    let rows = read(follower.as_ref().unwrap_or(&table)).await;
    assert_eq!(rows, among_others, "{case:?}: with a new key");
    rewrites += usize::from(rewrite.run(&table).await);
    drop(table);
    let table = location.open().await;
    let rows = read(follower.as_ref().unwrap_or(&table)).await;
    assert_eq!(rows, among_others, "{case:?}: at the end");
    assert_eq!(rewrites > 0, rewrite != Rewrite::None, "{case:?}");
}

/// [`write_delete_and_write_again`] on each catalog and in each deletion mode.
/// Only a table with a local catalog that does not delete by position moves
/// rows to the datalake here, and only one with an object-native catalog has a
/// follower.
async fn a_deleted_key_that_is_written_again_is_read_by(
    read_by: ReadBy,
    deleted_by: DeletedBy,
    rewrites: &[Rewrite],
) {
    let cases = rewrites.iter().flat_map(|rewrite| {
        [false, true].into_iter().flat_map(move |object_native| {
            MODES.map(|mode| Case {
                object_native,
                mode,
                rewrite: *rewrite,
                deleted_by,
                read_by,
            })
        })
    });
    let tables = cases
        .filter(|case| {
            case.rewrite != Rewrite::Datalake
                || (!case.object_native && case.mode != DeletionMode::Position)
        })
        .filter(|case| case.read_by == ReadBy::Writer || case.object_native)
        .map(write_delete_and_write_again);
    futures::future::join_all(tables).await;
}

async fn a_deleted_key_that_is_written_again_is_read(rewrite: Rewrite) {
    a_deleted_key_that_is_written_again_is_read_by(ReadBy::Writer, DeletedBy::Client, &[rewrite])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_key_that_is_written_again_is_read_where_it_was_written() {
    a_deleted_key_that_is_written_again_is_read(Rewrite::None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_key_that_is_written_again_is_read_with_small_file_compactions() {
    a_deleted_key_that_is_written_again_is_read(Rewrite::SmallFiles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_key_that_is_written_again_is_read_with_protected_snapshot_merges() {
    a_deleted_key_that_is_written_again_is_read(Rewrite::ProtectedSnapshots).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_key_that_is_written_again_is_read_with_full_compactions() {
    a_deleted_key_that_is_written_again_is_read(Rewrite::Full).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_key_that_is_written_again_is_read_with_moves_to_the_datalake() {
    a_deleted_key_that_is_written_again_is_read(Rewrite::Datalake).await;
}

async fn sorted_string_table(datalake: bool) -> (Location, CayenneTableProvider, SchemaRef) {
    let location = Location::new(
        true,
        datalake,
        VortexConfig {
            inline_max_rows: 0,
            deletion_mode: DeletionMode::Key,
            pk_conflict_detection: PkConflictDetection::None,
            sort_columns: vec!["ScopeName".to_owned()],
            write_concurrency: Some(1),
            ..VortexConfig::default()
        },
    );
    let (builder, base_path) = location.builder(Access::Writer).await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ScopeName", DataType::Utf8, false),
    ]));
    let table = builder
        .create(CreateTableOptions {
            table_name: TABLE.to_owned(),
            schema: Arc::clone(&schema),
            primary_key: vec!["id".to_owned()],
            on_conflict: None,
            base_path,
            partition_column: None,
            vortex_config: location.config.clone(),
        })
        .await
        .expect("create the sorted table");
    (location, without_own_passes(table), schema)
}

async fn planned_files(table: &CayenneTableProvider, value: &str) -> usize {
    fn count(plan: &Arc<dyn ExecutionPlan>) -> usize {
        if let Some(exec) = plan.downcast_ref::<datafusion_datasource::source::DataSourceExec>()
            && let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>()
        {
            return config.file_groups.iter().map(FileGroup::len).sum();
        }
        plan.children().into_iter().map(count).sum()
    }
    let ctx = SessionContext::new();
    let filter = datafusion_expr::ident("ScopeName").eq(datafusion_expr::lit(value));
    let plan = table
        .scan(&ctx.state(), None, &[filter], None)
        .await
        .expect("plan scan");
    count(&plan)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_value_list_prunes_inside_bounds_on_a_replica_and_after_a_warm_merge() {
    let (location, table, schema) = sorted_string_table(false).await;
    insert_batch(&table, id_name_batch(&schema, &[1, 2, 3], &["a", "b", "zzz"])).await;
    let reader = location.open_follower().await;
    assert_eq!(planned_files(&reader, "zz").await, 0);
    assert_eq!(planned_files(&reader, "b").await, 1);

    insert_batch(&table, id_name_batch(&schema, &[4, 5, 6], &["a", "zz", "zzz"])).await;
    assert_eq!(planned_files(&reader, "zz").await, 1);
    assert_eq!(planned_files(&reader, "a").await, 2);
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, reader.shared_handle())
        .expect("register replica");
    let batches = ctx
        .sql(r#"SELECT id FROM accounts WHERE "ScopeName" = 'zz'"#)
        .await
        .expect("filtered scan")
        .collect()
        .await
        .expect("query result");
    let ids: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch.column(0).as_any().downcast_ref::<Int64Array>().expect("ids").iter()
        })
        .collect();
    assert_eq!(ids, [Some(5)]);
    assert_eq!(scan_sorted_ids(&reader).await, [1, 2, 3, 4, 5, 6]);

    assert!(Rewrite::Full.run(&table).await);
    assert_eq!(planned_files(&reader, "a").await, 1);
    assert_eq!(planned_files(&reader, "zz").await, 1);
    assert_eq!(planned_files(&reader, "y").await, 0);
    assert_eq!(scan_sorted_ids(&reader).await, [1, 2, 3, 4, 5, 6]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_value_list_on_a_cold_merge_contains_only_surviving_values() {
    let (location, table, schema) = sorted_string_table(true).await;
    for (id, value) in [(1, "a"), (2, "removed"), (3, "c"), (4, "a")] {
        insert_batch(&table, id_name_batch(&schema, &[id], &[value])).await;
        assert!(Rewrite::Datalake.run(&table).await);
    }
    DeletedBy::Client.delete(&table, 2).await;
    assert!(
        table
            .compact_cold_tier()
            .await
            .expect("merge four generations")
    );

    let reader = location.open_follower().await;
    assert_eq!(scan_sorted_ids(&reader).await, [1, 3, 4]);
    assert_eq!(planned_files(&reader, "b").await, 0);
    assert_eq!(planned_files(&reader, "a").await, 1);
    let files = reader
        .catalog
        .list_cold_tier_files(reader.table_id())
        .await
        .expect("read the merged manifest on a new instance");
    assert_eq!(files.len(), 1);
    let list = files[0].key_value_list.as_ref().expect("a merged list");
    assert_eq!(list.column, "ScopeName");
    let mut expected = ["a", "c"].map(|value| hash_index::hash_key_bytes(&[value.as_bytes()]));
    expected.sort_unstable();
    assert_eq!(list.hashes, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_the_source_deleted_and_that_is_written_again_is_read() {
    a_deleted_key_that_is_written_again_is_read_by(
        ReadBy::Writer,
        DeletedBy::Source,
        &[Rewrite::None, Rewrite::ProtectedSnapshots, Rewrite::Full],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_key_that_is_written_again_is_read_by_a_server_that_follows() {
    for deleted_by in [DeletedBy::Client, DeletedBy::Source] {
        a_deleted_key_that_is_written_again_is_read_by(
            ReadBy::Follower,
            deleted_by,
            &[Rewrite::None, Rewrite::ProtectedSnapshots, Rewrite::Full],
        )
        .await;
    }
}

/// Commit `rows` in a transaction, which writes them to a file of their own.
async fn commit_upsert(provider: &CayenneTableProvider, rows: &[(i64, i64)]) {
    let txn = CayenneTransaction::new();
    let table_id = provider.table_id();
    txn.register(
        table_id.to_string(),
        provider.transaction_write_token().await,
        provider.clone_for_write_operations(),
    );
    let (ids, values): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
    let batch = id_value_batch(schema(), &ids, &values);
    let token = txn.take_token(table_id).expect("a registered table");
    let staged = provider
        .begin_staged_upsert_occ(token, single_batch_stream(batch), rows.len())
        .await
        .expect("stage the upsert");
    txn.set_staged(table_id, staged);
    txn.commit().await.expect("commit");
}

/// A row in a file, a change of it from the source that is kept inline, and a
/// client's write of the key to a file: the client's row is the one that is
/// read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_written_over_an_inline_change_is_read() {
    for object_native in [false, true] {
        for mode in MODES {
            let what = format!("object-native {object_native}, {mode:?}");
            let config = VortexConfig {
                inline_max_rows: 1024,
                deletion_mode: mode,
                ..VortexConfig::default()
            };
            let location = Location::new(object_native, false, config);
            let key = ColumnReference::new(vec!["id".to_string()]);
            let table = location.create(Some(OnConflict::Upsert(key))).await;
            commit_upsert(&table, &[(12, 1)]).await;
            for value in [2, 4] {
                let ctx = SessionContext::new();
                let change = id_value_batch(schema(), &[12], &[value]);
                table
                    .write_cdc_append_stream(single_batch_stream(change), &ctx.task_ctx())
                    .await
                    .expect("write the change")
                    .finish()
                    .await
                    .expect("commit the change");
                assert_eq!(scan_id_values(&table).await, [(12, value)], "{what}");
                commit_upsert(&table, &[(12, value + 1)]).await;
                let read = scan_id_values(&table).await;
                assert_eq!(read, [(12, value + 1)], "{what}: written over {value}");
            }
            drop(table);
            let read = scan_id_values(&location.open().await).await;
            assert_eq!(read, [(12, 5)], "{what}: opened again");
        }
    }
}
