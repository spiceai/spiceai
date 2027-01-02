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

//! A dataset whose `runtime.state.location` is a local directory is placed in
//! its dataset folder there and takes the same data path as one in an `s3://`
//! location: the table path is the folder's `data` prefix, every write puts its
//! files once at their final keys (no staging prefix, staging WAL, copy or
//! rename), and a reopen from the directory alone serves the exact rows after
//! appends, upserts, deletes and a compaction.
//!
//! The store is the one the runtime builds for a `file://` location
//! (`runtime_state_location::build_object_store`): a durable
//! `LocalConditionalPut` keyed by absolute paths, so the `file://` URL of the
//! dataset folder names the objects the catalog's keys name.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use cayenne::metadata::{CreateTableOptions, ObjectStoreConfig, VortexConfig};
use cayenne::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use cayenne::{CayenneTableProvider, MetadataCatalog};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use datafusion_table_providers::util::{
    column_reference::ColumnReference, on_conflict::OnConflict,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store_occ::LocalConditionalPut;
use object_store_sim::Op;
use object_store_sim::fault::FaultStore;

/// A `runtime.state.location` and the store the runtime builds for it.
enum Location {
    /// A local directory: a durable `LocalConditionalPut` keyed by absolute paths.
    Local(std::path::PathBuf),
    /// An `s3://` bucket, in memory.
    Bucket(Arc<InMemory>),
}

impl Location {
    /// The location's store, under a `FaultStore` with no faults armed, whose
    /// log records every request the catalog and table make. Each call is a new
    /// client over the same objects, as a restart builds.
    fn store(&self) -> Arc<FaultStore> {
        let inner: Arc<dyn ObjectStore> = match self {
            Self::Local(state) => {
                std::fs::create_dir_all(state).expect("state directory");
                Arc::new(
                    LocalConditionalPut::new_durable_keyed_by_absolute_path(state)
                        .expect("durable local store"),
                )
            }
            Self::Bucket(objects) => Arc::clone(objects) as Arc<dyn ObjectStore>,
        };
        Arc::new(FaultStore::new(inner))
    }

    /// The location's key prefix in its store, and the URL the store's keys are
    /// relative to.
    fn prefix_and_root(&self) -> (String, &'static str) {
        match self {
            Self::Local(state) => (
                state.to_string_lossy().trim_matches('/').to_string(),
                "file://",
            ),
            Self::Bucket(_) => ("state".to_string(), "s3://bucket"),
        }
    }

    async fn open_catalog(&self, store: &Arc<FaultStore>) -> ObjectNativeCatalog {
        let (prefix, root) = self.prefix_and_root();
        let catalog = ObjectNativeCatalog::open_or_create_at(
            Arc::clone(store) as Arc<dyn ObjectStore>,
            Path::from(format!("{prefix}/cayenne/v1/catalog")),
            &format!("{root}/{prefix}/cayenne/v1"),
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init");
        catalog
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn object_store_config(store: &Arc<FaultStore>, data_url: &str) -> ObjectStoreConfig {
    ObjectStoreConfig {
        url: url::Url::parse(data_url).expect("data url"),
        store: Arc::clone(store) as Arc<dyn ObjectStore>,
    }
}

async fn rows(ctx: &SessionContext, name: &str) -> BTreeMap<i64, i64> {
    let batches = ctx
        .sql(&format!("SELECT id, v FROM {name}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    let mut rows = BTreeMap::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("v column");
        for row in 0..batch.num_rows() {
            assert!(
                rows.insert(ids.value(row), values.value(row)).is_none(),
                "{name}: id {} scanned twice",
                ids.value(row)
            );
        }
    }
    rows
}

async fn run(ctx: &SessionContext, sql: &str) {
    ctx.sql(sql)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("execute");
}

/// Every `.vortex` file under `directory`, as paths relative to it.
fn vortex_files(directory: &std::path::Path) -> Vec<String> {
    fn walk(root: &std::path::Path, directory: &std::path::Path, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(directory).expect("read directory") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(root, &path, found);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "vortex")
            {
                found.push(
                    path.strip_prefix(root)
                        .expect("under the root")
                        .to_string_lossy()
                        .to_string(),
                );
            }
        }
    }
    let mut found = Vec::new();
    walk(directory, directory, &mut found);
    found.sort();
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_location_places_data_and_takes_the_object_store_path() {
    let directory = tempfile::tempdir().expect("temp dir");
    placed_writes_and_reopen(&Location::Local(directory.path().join("state"))).await;
    // On disk the data files are in the datasets' folders in the location, and
    // nowhere else in the directory.
    let files = vortex_files(directory.path());
    assert!(!files.is_empty(), "no data file on disk");
    let outside: Vec<&String> = files
        .iter()
        .filter(|file| {
            !((file.starts_with("state/cayenne/v1/datasets/events-")
                || file.starts_with("state/cayenne/v1/datasets/orders-"))
                && file.contains("/data/"))
        })
        .collect();
    assert!(
        outside.is_empty(),
        "data files outside the dataset folders: {outside:?}"
    );
}

/// The same scenario in an `s3://` location, the path a local one must match.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bucket_location_places_data_and_takes_the_object_store_path() {
    placed_writes_and_reopen(&Location::Bucket(Arc::new(InMemory::new()))).await;
}

/// A dataset placed in a location: its table and the URL of its data folder.
struct Placed {
    name: &'static str,
    data_url: String,
    table: Arc<CayenneTableProvider>,
}

/// Create `name` in `catalog`, placed in a new dataset folder of `location`,
/// with `id` as its primary key (upserting) when `keyed`.
async fn create_placed(
    location: &Location,
    store: &Arc<FaultStore>,
    catalog: &Arc<dyn MetadataCatalog>,
    datasets_prefix: &str,
    ctx: &SessionContext,
    name: &'static str,
    keyed: bool,
) -> Placed {
    let (_, root) = location.prefix_and_root();
    let data_url = format!("{root}/{datasets_prefix}/{}/data", new_dataset_folder(name));
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(catalog),
            ctx.runtime_env(),
            object_store_config(store, &data_url),
        )
        .create({
            let mut options = placed_options(
                name,
                &data_url,
                keyed,
                cayenne::metadata::SettingsChangeAction::default(),
            );
            options.vortex_config.deletion_mode = cayenne::metadata::DeletionMode::default();
            options
        })
        .await
        .expect("create the table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register");
    // Placed: the table path the metastore records is the dataset folder's
    // `data` prefix in the location, the test the table makes for
    // `data_in_object_native_location`. The folder holds the dataset's log.
    let recorded = catalog.get_table(name).await.expect("stored table").path;
    let log = catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("object-native catalog")
        .dataset_log(name)
        .expect("the dataset's log");
    assert!(
        log.as_ref().starts_with(&format!("{datasets_prefix}/")),
        "{name}: '{log}' is not in '{datasets_prefix}'"
    );
    assert_eq!(
        recorded,
        format!("{root}/{log}/data"),
        "{name}: the recorded table path is beside the dataset's log"
    );
    assert_eq!(
        table.table_path_str(),
        recorded,
        "{name}: the table opened at the recorded path"
    );
    assert!(
        cayenne::metastore_layout::is_object_native_data_path(&recorded),
        "{name}: '{recorded}' is not a dataset folder's data prefix in the location"
    );
    Placed {
        name,
        data_url: recorded,
        table,
    }
}

/// Run `sql` on `placed`, check the exact rows against `expected`, and check
/// that the write took the object-store data path: it staged no file, wrote no
/// staging WAL and renamed nothing into place, and listed nothing.
async fn write(
    store: &Arc<FaultStore>,
    ctx: &SessionContext,
    placed: &Placed,
    step: &str,
    sql: &str,
    expected: &BTreeMap<i64, i64>,
) {
    let seen = store.log().len();
    run(ctx, sql).await;
    placed
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    assert_eq!(
        &rows(ctx, placed.name).await,
        expected,
        "{}: rows after {step}",
        placed.name
    );
    let staged: Vec<String> = store.log()[seen..]
        .iter()
        .filter(|applied| {
            matches!(applied.op, Op::Rename | Op::List)
                || applied.path.as_ref().contains("_staging")
                || applied.path.as_ref().ends_with("_wal.json")
        })
        .map(|applied| format!("{:?} {}", applied.op, applied.path))
        .collect();
    assert!(
        staged.is_empty(),
        "{}: {step} wrote at final keys, but staged, renamed or listed: {staged:?}",
        placed.name
    );
}

/// The current snapshot of the table `name` and the files it names.
async fn snapshot_and_files(
    catalog: &Arc<dyn MetadataCatalog>,
    name: &str,
) -> (String, std::collections::BTreeSet<String>) {
    let table = catalog.get_table(name).await.expect("stored table");
    let files = catalog
        .get_snapshot_files(&table.table_id, &table.current_snapshot_id)
        .await
        .expect("the snapshot's files")
        .into_iter()
        .map(|file| file.file_path)
        .collect();
    (table.current_snapshot_id, files)
}

/// Whether a compaction ran since `before` (a snapshot id) while the files in
/// `seen` were named: it replaced the snapshot, or, committed in place on a
/// table with no primary key, kept it and took a file out of it. An append
/// only adds files.
fn compacted_since(
    before: &str,
    seen: &std::collections::BTreeSet<String>,
    (snapshot, files): &(String, std::collections::BTreeSet<String>),
) -> bool {
    snapshot != before || !seen.is_subset(files)
}

/// Two datasets placed in `location`, one keyed, one not: placement, writes at
/// final keys, and exact rows after appends, an upsert, deletes, a compaction
/// and a reopen from the location alone.
async fn placed_writes_and_reopen(location: &Location) {
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let datasets_prefix = native.datasets_prefix().to_string();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let events = create_placed(
        location,
        &store,
        &catalog,
        &datasets_prefix,
        &ctx,
        "events",
        false,
    )
    .await;
    let orders = create_placed(
        location,
        &store,
        &catalog,
        &datasets_prefix,
        &ctx,
        "orders",
        true,
    )
    .await;

    // Appends, then a compaction of the current snapshot's small files (after a
    // write, or the pass below), which rewrites it under a new snapshot id or,
    // for this table with no primary key, in place, then a delete.
    let (before_compaction, mut seen) = snapshot_and_files(&catalog, "events").await;
    let mut events_rows = BTreeMap::new();
    for append in 0..5_i64 {
        let (first, last) = (append * 1000 + 1, append * 1000 + 1000);
        events_rows.extend((first..=last).map(|id| (id, id * 10)));
        write(
            &store,
            &ctx,
            &events,
            &format!("append {append}"),
            &format!("INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"),
            &events_rows,
        )
        .await;
        seen.extend(snapshot_and_files(&catalog, "events").await.1);
    }
    let mut passed = false;
    for _ in 0..40 {
        if compacted_since(
            &before_compaction,
            &seen,
            &snapshot_and_files(&catalog, "events").await,
        ) {
            break;
        }
        passed = events
            .table
            .compact_current_snapshot_small_files()
            .await
            .expect("compact");
        if passed {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    events
        .table
        .drain_in_flight_maintenance()
        .await
        .expect("drain");
    let after = snapshot_and_files(&catalog, "events").await;
    assert!(
        compacted_since(&before_compaction, &seen, &after),
        "the small files were compacted (the pass below rewrote: {passed}; snapshot {} -> {}; \
         files seen {seen:?}, now {:?})",
        before_compaction,
        after.0,
        after.1
    );
    assert_eq!(
        rows(&ctx, "events").await,
        events_rows,
        "events: rows after the compaction"
    );
    eprintln!(
        "copies after the compaction: {}",
        store
            .log()
            .iter()
            .filter(|applied| matches!(applied.op, Op::Copy))
            .count()
    );
    events_rows.retain(|id, _| !(1001..=1500).contains(id));
    write(
        &store,
        &ctx,
        &events,
        "delete",
        "DELETE FROM events WHERE id >= 1001 AND id <= 1500",
        &events_rows,
    )
    .await;

    // A keyed dataset: appends, an upsert over part of them and new keys, a delete.
    let mut orders_rows = BTreeMap::new();
    for append in 0..2_i64 {
        let (first, last) = (append * 1000 + 1, append * 1000 + 1000);
        orders_rows.extend((first..=last).map(|id| (id, id * 10)));
        write(
            &store,
            &ctx,
            &orders,
            &format!("append {append}"),
            &format!("INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"),
            &orders_rows,
        )
        .await;
    }
    orders_rows.extend((1500..=2500).map(|id| (id, id * 100)));
    write(
        &store,
        &ctx,
        &orders,
        "upsert",
        "INSERT INTO orders SELECT value AS id, value * 100 AS v FROM generate_series(1500, 2500)",
        &orders_rows,
    )
    .await;
    orders_rows.retain(|id, _| id % 7 != 0);
    write(
        &store,
        &ctx,
        &orders,
        "delete",
        "DELETE FROM orders WHERE id % 7 = 0",
        &orders_rows,
    )
    .await;

    // Reopen from the location alone: a new client, catalog and tables.
    let urls = [
        (events.name, events.data_url.clone(), events_rows),
        (orders.name, orders.data_url.clone(), orders_rows),
    ];
    drop(events);
    drop(orders);
    drop(ctx);
    drop(catalog);
    let store = location.store();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(location.open_catalog(&store).await);
    let ctx = SessionContext::new();
    for (name, data_url, expected) in urls {
        let table = Arc::new(
            crate::common::table_builder_on_store(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                object_store_config(&store, &data_url),
            )
            .open(name)
            .await
            .expect("reopen the table"),
        );
        table.wait_for_orphan_sweep().await;
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        assert_eq!(
            rows(&ctx, name).await,
            expected,
            "{name}: rows after the reopen"
        );
        assert_eq!(
            catalog.get_table(name).await.expect("stored table").path,
            data_url,
            "{name}: the reopened table is still placed"
        );
    }
}

/// The options a placed table is created and reopened with.
fn placed_options(
    name: &str,
    data_url: &str,
    keyed: bool,
    settings_change: cayenne::metadata::SettingsChangeAction,
) -> CreateTableOptions {
    CreateTableOptions {
        table_name: name.to_string(),
        schema: schema(),
        primary_key: if keyed {
            vec!["id".to_string()]
        } else {
            Vec::new()
        },
        on_conflict: keyed
            .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
        base_path: data_url.to_string(),
        partition_column: None,
        vortex_config: VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            target_vortex_file_size_mb: 1,
            compaction_trigger_files: 3,
            compaction_max_levels: 3,
            compaction_max_files_per_pick: 3,
            compaction_background_interval_ms: 0,
            deletion_mode: if keyed {
                cayenne::metadata::DeletionMode::Key
            } else {
                cayenne::metadata::DeletionMode::default()
            },
            settings_change,
            ..VortexConfig::default()
        },
    }
}

/// Placed datasets in a local directory, one appended to and compacted, one
/// keyed and key-deleted, reopen through the catalog's reopen with
/// `settings_change: rebuild`: their files are flat under each table's
/// directory, so the startup check of stored data files (which compares a
/// snapshot folder) does not apply and no rebuild is asked for, and the rows
/// are exact. The key delete writes its deletion vector as an object, so the
/// keyed table's directory holds a `deletions` folder the check must pass over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compacted_and_key_deleted_local_dataset_reopens_without_a_rebuild() {
    use cayenne::metadata::SettingsChangeAction;
    use cayenne::provider::InlineDeletionVectors;
    let directory = tempfile::tempdir().expect("temp dir");
    let location = Location::Local(directory.path().join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let datasets_prefix = native.datasets_prefix().to_string();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let (_, root) = location.prefix_and_root();
    let mut placed = Vec::new();
    for (name, keyed) in [("events", false), ("orders", true)] {
        let data_url = format!("{root}/{datasets_prefix}/{}/data", new_dataset_folder(name));
        let table = Arc::new(
            crate::common::table_builder_on_store(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                object_store_config(&store, &data_url),
            )
            .with_inline_deletion_vectors(InlineDeletionVectors::Never)
            .create(placed_options(
                name,
                &data_url,
                keyed,
                SettingsChangeAction::Rebuild,
            ))
            .await
            .expect("create the table"),
        );
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register");
        placed.push((name, keyed, table.table_path_str().to_string(), table));
    }
    // Appends commit into the current snapshot; a compaction (after a write,
    // or the pass below) rewrites it under a new id or, for this table with no
    // primary key, in place.
    let events = Arc::clone(&placed[0].3);
    let orders = Arc::clone(&placed[1].3);
    let (before_compaction, mut seen) = snapshot_and_files(&catalog, "events").await;
    let mut events_rows = BTreeMap::new();
    for append in 0..5_i64 {
        let (first, last) = (append * 1000 + 1, append * 1000 + 1000);
        events_rows.extend((first..=last).map(|id| (id, id * 10)));
        run(
            &ctx,
            &format!("INSERT INTO events SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"),
        )
        .await;
        seen.extend(snapshot_and_files(&catalog, "events").await.1);
        events.drain_in_flight_maintenance().await.expect("drain");
    }
    for _ in 0..40 {
        if compacted_since(
            &before_compaction,
            &seen,
            &snapshot_and_files(&catalog, "events").await,
        ) || events
            .compact_current_snapshot_small_files()
            .await
            .expect("compact")
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    events.drain_in_flight_maintenance().await.expect("drain");
    let compacted = compacted_since(
        &before_compaction,
        &seen,
        &snapshot_and_files(&catalog, "events").await,
    );

    // A keyed dataset: appends, then a key delete.
    let mut orders_rows = BTreeMap::new();
    for append in 0..2_i64 {
        let (first, last) = (append * 1000 + 1, append * 1000 + 1000);
        orders_rows.extend((first..=last).map(|id| (id, id * 10)));
        run(
            &ctx,
            &format!("INSERT INTO orders SELECT value AS id, value * 10 AS v FROM generate_series({first}, {last})"),
        )
        .await;
    }
    orders_rows.retain(|id, _| id % 7 != 0);
    run(&ctx, "DELETE FROM orders WHERE id % 7 = 0").await;
    orders.drain_in_flight_maintenance().await.expect("drain");
    let deletion_vectors = catalog
        .get_table_delete_files(orders.table_id())
        .await
        .expect("deletion vectors")
        .len();

    // On disk each table's directory holds no folder but `deletions`.
    let mut folders = Vec::new();
    for (name, _, data_url, table) in &placed {
        let table_dir =
            std::path::PathBuf::from(data_url.strip_prefix("file://").expect("a local data url"))
                .join(table.table_id());
        let mut found: Vec<String> = std::fs::read_dir(&table_dir)
            .expect("table directory")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.is_dir())
            .filter_map(|path| {
                path.file_name()
                    .map(|name| name.to_string_lossy().to_string())
            })
            .collect();
        found.sort();
        folders.push((*name, found));
    }

    let reopen: Vec<(&str, bool, String)> = placed
        .iter()
        .map(|(name, keyed, data_url, _)| (*name, *keyed, data_url.clone()))
        .collect();
    drop((placed, events, orders, ctx, catalog));
    let store = location.store();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(location.open_catalog(&store).await);
    let ctx = SessionContext::new();
    let mut after = Vec::new();
    for (name, keyed, data_url) in reopen {
        let reopened = crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .with_inline_deletion_vectors(InlineDeletionVectors::Never)
        .create(placed_options(
            name,
            &data_url,
            keyed,
            SettingsChangeAction::Rebuild,
        ))
        .await;
        after.push(match reopened {
            Ok(table) => {
                let table = Arc::new(table);
                table.wait_for_orphan_sweep().await;
                ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
                    .expect("register");
                Ok(rows(&ctx, name).await)
            }
            Err(error) => Err(error.to_string()),
        });
    }
    // Each table's metastore blobs (its schema, at least) are in its own
    // directory's `blobs/`, beside its deletion vectors.
    let blobs = || "blobs".to_string();
    assert_eq!(
        (compacted, deletion_vectors > 0, folders, after),
        (
            true,
            true,
            vec![
                ("events", vec![blobs()]),
                ("orders", vec![blobs(), "deletions".to_string()])
            ],
            vec![Ok(events_rows), Ok(orders_rows)],
        ),
        "compacted, a deletion vector written, each table directory's folders, rows after the reopen"
    );
}

/// A copy an earlier build created with the in-memory CDC tier
/// (`cdc_durability: memory`) reopens with the durability it is configured with:
/// in the state location that is `file`, so a CDC row is visible only once it is
/// committed there. Regression test: the reopen kept the stored durability, so an
/// upgraded writer kept serving rows its replicas could not see.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_created_with_memory_cdc_durability_reopens_with_the_configured_durability() {
    use cayenne::metadata::{CdcDurability, SettingsChangeAction};
    let directory = tempfile::tempdir().expect("temp dir");
    let location = Location::Local(directory.path().join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let datasets_prefix = native.datasets_prefix().to_string();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let (_, root) = location.prefix_and_root();
    let name = "orders";
    let data_url = format!("{root}/{datasets_prefix}/{}/data", new_dataset_folder(name));
    let options = |durability| {
        let mut options = placed_options(name, &data_url, true, SettingsChangeAction::default());
        options.vortex_config.cdc_durability = durability;
        options
    };
    let open = |durability| {
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .create(options(durability))
    };

    let created = open(CdcDurability::Memory).await.expect("create the table");
    assert_eq!(created.cdc_durability(), CdcDurability::Memory);
    drop(created);

    let reopened = open(CdcDurability::File).await.expect("reopen the table");
    assert_eq!(
        reopened.cdc_durability(),
        CdcDurability::File,
        "the reopened table takes the configured durability"
    );
    assert_eq!(
        catalog
            .get_table(name)
            .await
            .expect("stored table")
            .vortex_config
            .cdc_durability,
        CdcDurability::File,
        "the catalog records the configured durability"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_text_runs_follow_file_publication_on_local_object_storage() {
    use arrow::array::{AsArray, RecordBatch};
    use cayenne::full_text_index::{FullTextWrite, object_path};
    use cayenne::metadata::SettingsChangeAction;
    use cayenne_text_search::query::{
        FileVisibility, RunHeaderCache, RunObject, SearchRequest, Snapshot, TextSearchConfig,
        search,
    };
    use cayenne_text_search::{FullTextColumn, Header};
    use futures::StreamExt;
    use object_store::ObjectStoreExt;
    use tantivy::tokenizer::{SimpleTokenizer, TextAnalyzer};
    use vortex::VortexSessionDefault;
    use vortex::array::VortexSessionExecute;
    use vortex::arrow::ExecuteArrowExt;
    use vortex::file::OpenOptionsSessionExt;
    use vortex_session::VortexSession;

    let directory = tempfile::tempdir().expect("temporary state directory");
    let location = Location::Local(directory.path().join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let name = "articles";
    let data_url = format!(
        "{root}/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let mut options = placed_options(name, &data_url, false, SettingsChangeAction::default());
    options.schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let builder =
        |catalog: Arc<dyn MetadataCatalog>, ctx: &SessionContext, store: &Arc<FaultStore>| {
            crate::common::table_builder_on_store(
                catalog,
                ctx.runtime_env(),
                object_store_config(store, &data_url),
            )
            .with_secondary_indexes(vec![vec!["id".to_string()]])
            .with_full_text_write(FullTextWrite::new(
                "body".to_string(),
                "test-simple-v1".to_string(),
                |text, emit| {
                    for (position, term) in text.split_whitespace().enumerate() {
                        emit(term, position as u64)?;
                    }
                    Ok(())
                },
            ))
        };
    let table = Arc::new(
        builder(Arc::clone(&catalog), &ctx, &store)
            .create(options.clone())
            .await
            .expect("create indexed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register indexed table");

    let table_id = table.table_id().to_string();
    let table_url = url::Url::parse(table.table_path_str()).expect("table URL");
    let table_root = Path::from(table_url.path()).join(table_id.as_str());
    let index_key = FullTextColumn {
        name: "body",
        analyzer: "test-simple-v1",
    }
    .index_key();
    let runs = |catalog: Arc<dyn MetadataCatalog>| {
        let table_id = table_id.clone();
        let index_key = index_key.clone();
        async move {
            let mut records = catalog
                .list_index_runs(&table_id)
                .await
                .expect("list index runs");
            records.retain(|record| record.index_key == index_key);
            records.sort_unstable_by(|left, right| left.run_name.cmp(&right.run_name));
            records
        }
    };
    let exec = |sql: &'static str| {
        let ctx = &ctx;
        async move { ctx.sql(sql).await.expect("plan statement").collect().await }
    };
    exec("INSERT INTO articles VALUES (10, 'red blue red')")
        .await
        .expect("append one article");

    let committed = runs(Arc::clone(&catalog)).await;
    let [run] = committed.as_slice() else {
        panic!("expected one full-text run, got {committed:?}");
    };
    assert_eq!(run.row_count, 1);
    let bytes = store
        .get(&object_path(&table_root, run))
        .await
        .expect("read run from local object store")
        .bytes()
        .await
        .expect("read run bytes");
    let header = Header::decode(&bytes, run.size_bytes).expect("decode run header");
    let snapshot = catalog.get_table(name).await.expect("table metadata");
    let files = catalog
        .get_snapshot_files(&table_id, &snapshot.current_snapshot_id)
        .await
        .expect("snapshot manifest");
    let [file] = files.as_slice() else {
        panic!("expected one Vortex file, got {files:?}");
    };
    assert_eq!(
        header
            .files
            .iter()
            .map(|file| (file.name, file.row_count))
            .collect::<Vec<_>>(),
        vec![(file.file_path.as_str(), 1)]
    );
    let word = |offset: u64| {
        let offset = usize::try_from(offset).expect("test offset");
        u64::from_le_bytes(bytes[offset..offset + 8].try_into().expect("u64 word"))
    };
    assert_eq!(word(header.files[0].row_lengths_bytes.start), 12);
    assert_eq!(
        header
            .terms
            .iter()
            .map(|entry| entry.term.as_str())
            .collect::<Vec<_>>(),
        vec!["blue", "red"],
    );
    let posting = &header.terms[1].listings[0];
    let slice = |range: &std::ops::Range<u64>| {
        let start = usize::try_from(range.start).expect("test offset");
        let end = usize::try_from(range.end).expect("test offset");
        bytes[start..end].to_vec()
    };
    // One posting: row 0 and frequency 2 (stored minus one), then positions 0 and 2 (stored
    // as the gap 2 - 0 - 1).
    assert_eq!(
        (
            posting.file_id,
            slice(&posting.rows_bytes),
            slice(&posting.positions_bytes)
        ),
        (0, vec![1, 0, 1], vec![0, 1])
    );

    store.fail_while(Op::Create, |path: &Path| {
        path.as_ref().contains("/_fts_index/")
    });
    let error = exec("INSERT INTO articles VALUES (20, 'write blocked')")
        .await
        .expect_err("the index upload fault rejects the write");
    assert!(
        error.to_string().contains("write a full-text run"),
        "{error}"
    );
    store.clear_rules();
    assert_eq!(runs(Arc::clone(&catalog)).await, committed);
    assert_eq!(
        catalog
            .get_snapshot_files(&table_id, &snapshot.current_snapshot_id)
            .await
            .expect("manifest after failed append")
            .iter()
            .map(|record| record.file_path.as_str())
            .collect::<Vec<_>>(),
        vec![file.file_path.as_str()],
    );
    let ids = || async {
        exec("SELECT id FROM articles ORDER BY id")
            .await
            .expect("scan visible articles")
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id array")
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(ids().await, vec![10]);
    exec("INSERT INTO articles VALUES (20, 'write blocked')")
        .await
        .expect("retry the failed append");
    assert_eq!(ids().await, vec![10, 20]);
    let after_retry = runs(Arc::clone(&catalog)).await;
    assert_eq!(after_retry.len(), 2);
    assert!(after_retry.contains(run));

    // Search the runs produced by SQL, then read the physical Vortex row
    // from the returned address. The fixture has no concurrent writes or deletions.
    let live_snapshot = catalog
        .get_table(name)
        .await
        .expect("live snapshot for search");
    let visible_files: BTreeMap<_, _> = catalog
        .get_snapshot_files(&table_id, &live_snapshot.current_snapshot_id)
        .await
        .expect("read the live manifest for search")
        .into_iter()
        .map(|file| {
            (
                file.file_path,
                FileVisibility {
                    row_count: u64::try_from(file.row_count).expect("physical row count"),
                    deleted_rows: &[],
                },
            )
        })
        .collect();
    assert_eq!(visible_files.len(), 2);
    let run_objects: Vec<_> = after_retry
        .iter()
        .map(|record| RunObject {
            path: object_path(&table_root, record),
            size_bytes: record.size_bytes,
        })
        .collect();
    let hits = search(
        store.as_ref(),
        &RunHeaderCache::new(std::num::NonZeroU64::new(1 << 20).expect("nonzero cache size")),
        &run_objects,
        &Snapshot {
            files: &visible_files,
            total_field_bytes: 25,
        },
        &mut TextAnalyzer::from(SimpleTokenizer::default()),
        &SearchRequest::new(r#""blue red""#, "body", 10),
        &TextSearchConfig::default(),
    )
    .await
    .expect("search the FTS runs written by Cayenne");
    let [hit] = hits.as_slice() else {
        panic!("expected exactly one phrase match, got {hits:?}");
    };
    assert_eq!((hit.file.as_str(), hit.row), (file.file_path.as_str(), 0));

    let data = store
        .get(&table_root.clone().join(hit.file.as_str()))
        .await
        .expect("read the matching Vortex file")
        .bytes()
        .await
        .expect("Vortex bytes");
    let session = VortexSession::default();
    let vortex_file = session
        .open_options()
        .open_buffer(data.to_vec())
        .expect("open Vortex file");
    let stream = vortex_file
        .scan()
        .expect("scan matching file")
        .into_array_stream()
        .expect("Vortex row stream");
    futures::pin_mut!(stream);
    let mut ids_in_file = Vec::new();
    while let Some(chunk) = stream.next().await {
        let mut execution = session.create_execution_ctx();
        let arrow = chunk
            .expect("read Vortex rows")
            .execute_arrow(None, &mut execution)
            .expect("convert the Vortex rows");
        let batch = RecordBatch::from(arrow.as_struct().clone());
        let id = batch
            .column_by_name("id")
            .expect("id in Vortex file")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 id");
        ids_in_file.extend(id.iter());
    }
    let row = usize::try_from(hit.row).expect("test row number");
    assert_eq!(ids_in_file.get(row), Some(&Some(10)));
    eprintln!("Native Cayenne FTS matched article 10 for the phrase \"blue red\"");

    exec("INSERT OVERWRITE articles VALUES (30, NULL)")
        .await
        .expect("overwrite with one null article");
    let after_overwrite = runs(Arc::clone(&catalog)).await;
    let replacement = after_overwrite
        .iter()
        .find(|record| !after_retry.contains(record))
        .expect("overwrite publishes a replacement run");
    assert_eq!(after_overwrite.len(), 3);
    let bytes = store
        .get(&object_path(&table_root, replacement))
        .await
        .expect("read replacement run")
        .bytes()
        .await
        .expect("read replacement bytes");
    let header = Header::decode(&bytes, replacement.size_bytes).expect("decode replacement header");
    let snapshot = catalog.get_table(name).await.expect("replacement metadata");
    let files = catalog
        .get_snapshot_files(&table_id, &snapshot.current_snapshot_id)
        .await
        .expect("replacement manifest");
    let [file] = files.as_slice() else {
        panic!("expected one replacement Vortex file, got {files:?}");
    };
    assert_eq!(
        header
            .files
            .iter()
            .map(|file| (file.name, file.row_count))
            .collect::<Vec<_>>(),
        vec![(file.file_path.as_str(), 1)]
    );
    assert_eq!(replacement.row_count, 1);
    assert!(header.terms.is_empty(), "NULL produces no postings");
    assert_eq!(
        &bytes[usize::try_from(header.files[0].row_lengths_bytes.start)
            .expect("row length offset")..],
        &0_u64.to_le_bytes()
    );

    drop(ctx);
    drop(table);
    drop(catalog);
    let store = location.store();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(location.open_catalog(&store).await);
    let ctx = SessionContext::new();
    let table = builder(Arc::clone(&catalog), &ctx, &store)
        .create(options)
        .await
        .expect("reopen with the lookup and FTS indexes");
    assert_eq!(table.table_id(), table_id);
    assert_eq!(runs(catalog).await, after_overwrite);
}

/// `text_match` on the native index returns every matching row with the table's schema,
/// across data files, and evaluates regex clauses. `text_search` reads a regex as words.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_text_match_returns_every_match_and_evaluates_regexes() {
    use arrow::array::AsArray;
    use cayenne::full_text_index::FullTextWrite;
    use cayenne::metadata::SettingsChangeAction;

    let directory = tempfile::tempdir().expect("temporary state directory");
    let location = Location::Local(directory.path().join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let name = "notes";
    let data_url = format!(
        "{root}/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let mut options = placed_options(name, &data_url, false, SettingsChangeAction::default());
    options.schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
        .create(options)
        .await
        .expect("create indexed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register table");
    // Three appends: three data files, each with its own index run.
    for sql in [
        "INSERT INTO notes VALUES (1, 'red apple'), (2, 'blue sky'), (3, 'red car')",
        "INSERT INTO notes VALUES (4, 'red sun'), (5, 'green leaf'), (6, 'rod iron')",
        "INSERT INTO notes VALUES (7, 'red wine'), (8, NULL), (9, 'blue brick')",
    ] {
        ctx.sql(sql)
            .await
            .expect("plan insert")
            .collect()
            .await
            .expect("insert");
    }

    let ids = |provider: Arc<dyn TableProvider>| {
        let ctx = &ctx;
        async move {
            let batches = ctx
                .read_table(provider)
                .expect("read provider")
                .select_columns(&["id"])
                .expect("select id")
                .collect()
                .await
                .expect("run query");
            let mut ids: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            ids.sort_unstable();
            ids
        }
    };

    let red = table.local_text_match("red").expect("native text match");
    assert_eq!(red.schema(), table.table_schema(), "no _score column");
    assert_eq!(ids(red).await, vec![1, 3, 4, 7]);
    let regex = table.local_text_match("body:/r.d/").expect("regex match");
    assert_eq!(ids(regex).await, vec![1, 3, 4, 6, 7]);
    let regex = table
        .local_text_match("body:/bl.*/")
        .expect("prefix regex match");
    assert_eq!(ids(regex).await, vec![2, 9]);
    // text_search keeps Tantivy's query parser rule: without regexes allowed, the clause is
    // read as words, and no row contains them.
    let search = table
        .local_text_search("body:/bl.*/", None, false)
        .expect("native text search");
    assert_eq!(ids(search).await, Vec::<i64>::new());

    // Every file has a red hit. Replacing any one inode changes its ETag.
    let files = vortex_files(directory.path());
    assert_eq!(files.len(), 3);
    let path = directory.path().join(&files[0]);
    let copy = path.with_extension("copy");
    tokio::fs::copy(&path, &copy).await.expect("copy data file");
    tokio::fs::rename(copy, path)
        .await
        .expect("replace in place");
    let red = table.local_text_match("red").expect("native text match");
    let error = ctx
        .read_table(red)
        .expect("read table")
        .collect()
        .await
        .expect_err("refuse to hydrate hits from a replaced file");
    assert!(
        error.to_string().contains("changed after Spice wrote it"),
        "{error}"
    );
}

/// A full-text search across a compaction committed in place returns exactly
/// the rows that match, in a local directory and in an `s3://` bucket. The
/// compaction takes files out of the current snapshot without replacing it, so
/// its outputs are live only through the record that names them; a search
/// needs a run covering every live file and fails without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_search_after_a_compaction_in_place_finds_every_matching_row_local() {
    let directory = tempfile::tempdir().expect("temporary state directory");
    text_search_across_a_compaction_in_place(&Location::Local(directory.path().join("state")))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_search_after_a_compaction_in_place_finds_every_matching_row_in_a_bucket() {
    text_search_across_a_compaction_in_place(&Location::Bucket(Arc::new(InMemory::new()))).await;
}

async fn text_search_across_a_compaction_in_place(location: &Location) {
    use arrow::array::AsArray;
    use cayenne::full_text_index::FullTextWrite;
    use cayenne::metadata::SettingsChangeAction;

    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let name = "notes";
    let data_url = format!(
        "{root}/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let mut options = placed_options(name, &data_url, false, SettingsChangeAction::default());
    options.schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
        .create(options)
        .await
        .expect("create indexed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register table");

    // Each append is one data file with its own run. Row `id` holds `fizz` when
    // `id` is a multiple of 3, `buzz` otherwise, and `every` always; NULL bodies
    // (multiples of 10) match nothing.
    let (before, mut seen) = snapshot_and_files(&catalog, name).await;
    for append in 0..5_i64 {
        let (first, last) = (append * 20 + 1, append * 20 + 20);
        run(
            &ctx,
            &format!(
                "INSERT INTO notes SELECT value AS id, CASE WHEN value % 10 = 0 THEN NULL \
                 WHEN value % 3 = 0 THEN 'fizz every' ELSE 'buzz every' END AS body \
                 FROM generate_series({first}, {last})"
            ),
        )
        .await;
        seen.extend(snapshot_and_files(&catalog, name).await.1);
        table.drain_in_flight_maintenance().await.expect("drain");
    }
    for _ in 0..40 {
        if compacted_since(&before, &seen, &snapshot_and_files(&catalog, name).await)
            || table
                .compact_current_snapshot_small_files()
                .await
                .expect("compact")
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    table.drain_in_flight_maintenance().await.expect("drain");
    let after = snapshot_and_files(&catalog, name).await;
    assert_eq!(
        after.0, before,
        "a table with no primary key compacts in place, keeping its snapshot"
    );
    assert!(
        !seen.is_subset(&after.1),
        "a compaction took appended files out of the snapshot: appended {seen:?}, now {:?}",
        after.1
    );

    let ids = |provider: Arc<dyn TableProvider>| {
        let ctx = &ctx;
        async move {
            let batches = ctx
                .read_table(provider)
                .expect("read provider")
                .select_columns(&["id"])
                .expect("select id")
                .collect()
                .await
                .expect("run the text query");
            let mut ids: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            ids.sort_unstable();
            ids
        }
    };
    // Expected hits from the rule the rows were written by, not from the table.
    let model =
        |matches: fn(i64) -> bool| -> Vec<i64> { (1..=100).filter(|id| matches(*id)).collect() };
    let fizz = model(|id| id % 10 != 0 && id % 3 == 0);
    let buzz = model(|id| id % 10 != 0 && id % 3 != 0);
    let every = model(|id| id % 10 != 0);
    assert_eq!(
        ids(table.local_text_match("fizz").expect("text match")).await,
        fizz
    );
    assert_eq!(
        ids(table.local_text_match("every").expect("text match")).await,
        every
    );
    assert_eq!(
        ids(table
            .local_text_search("buzz", None, false)
            .expect("text search"))
        .await,
        buzz
    );
    assert_eq!(
        ids(table
            .local_text_search("every", Some(1000), false)
            .expect("text search"))
        .await,
        every
    );
}

/// A full-text search after a full compaction of a table with a primary key
/// returns exactly the rows that match. Before it publishes its new snapshot,
/// that compaction reads the snapshot back to checkpoint its keys, when no
/// manifest row or index run names the snapshot's files yet: a search must read
/// the files' row counts and runs from the commit that published them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_search_after_a_full_compaction_of_a_keyed_table_finds_every_matching_row() {
    use cayenne::full_text_index::FullTextWrite;
    use cayenne::metadata::SettingsChangeAction;

    let directory = tempfile::tempdir().expect("temporary state directory");
    let location = Location::Local(directory.path().join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let name = "notes";
    let data_url = format!(
        "{root}/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let mut options = placed_options(name, &data_url, true, SettingsChangeAction::default());
    options.schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
        .create(options)
        .await
        .expect("create indexed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register table");

    // Row `id` holds `fizz` when `id` is a multiple of 3, `buzz` otherwise.
    for append in 0..2_i64 {
        let (first, last) = (append * 20 + 1, append * 20 + 20);
        run(
            &ctx,
            &format!(
                "INSERT INTO notes SELECT value AS id, \
                 CASE WHEN value % 3 = 0 THEN 'fizz' ELSE 'buzz' END AS body \
                 FROM generate_series({first}, {last})"
            ),
        )
        .await;
        table.drain_in_flight_maintenance().await.expect("drain");
    }
    let (before, _) = snapshot_and_files(&catalog, name).await;
    assert!(
        table.force_full_compaction().await.expect("compact"),
        "the full compaction committed"
    );
    let (after, _) = snapshot_and_files(&catalog, name).await;
    assert_ne!(after, before, "a full compaction publishes a new snapshot");
    let table_id = catalog
        .get_table(name)
        .await
        .expect("stored table")
        .table_id;
    let checkpoint = catalog
        .get_pk_index(&table_id)
        .await
        .expect("key checkpoint");
    assert_eq!(
        checkpoint.map(|(snapshot, _)| snapshot),
        Some(after),
        "precondition: the compaction read the new snapshot back"
    );

    let fizz: Vec<i64> = (1..=40).filter(|id| id % 3 == 0).collect();
    assert_eq!(text_match_ids(&ctx, &table, "fizz").await, fizz);
    let scored = ctx
        .read_table(
            table
                .local_text_search("fizz", None, false)
                .expect("text search"),
        )
        .expect("read provider")
        .count()
        .await
        .expect("run the text search");
    assert_eq!(scored, fizz.len());
}

/// A text query that captured its scan view before a compaction committed in
/// place returns exactly the rows of the files it captured, in a local
/// directory and in an `s3://` bucket. The compaction keeps the snapshot id and
/// changes its file set, so the query must not pair its view with a file set
/// read later under the same id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_query_spanning_a_compaction_in_place_returns_its_view_local() {
    let directory = tempfile::tempdir().expect("temporary state directory");
    text_query_spanning_a_compaction_in_place(&Location::Local(directory.path().join("state")))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_query_spanning_a_compaction_in_place_returns_its_view_in_a_bucket() {
    text_query_spanning_a_compaction_in_place(&Location::Bucket(Arc::new(InMemory::new()))).await;
}

async fn text_query_spanning_a_compaction_in_place(location: &Location) {
    use arrow::array::AsArray;
    use cayenne::full_text_index::FullTextWrite;
    use cayenne::metadata::SettingsChangeAction;

    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let name = "notes";
    let data_url = format!(
        "{root}/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let mut options = placed_options(name, &data_url, false, SettingsChangeAction::default());
    options.schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
        .create(options)
        .await
        .expect("create indexed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register table");

    // Three appends, three files, no compaction yet: maintenance is held.
    table.drain_in_flight_maintenance().await.expect("drain");
    let maintenance = table
        .hold_post_write_maintenance()
        .expect("no maintenance pass is scheduled");
    for append in 0..3_i64 {
        let (first, last) = (append * 20 + 1, append * 20 + 20);
        run(
            &ctx,
            &format!(
                "INSERT INTO notes SELECT value AS id, CASE WHEN value % 3 = 0 \
                 THEN 'fizz every' ELSE 'buzz every' END AS body \
                 FROM generate_series({first}, {last})"
            ),
        )
        .await;
    }
    let (before, appended) = snapshot_and_files(&catalog, name).await;
    assert_eq!(appended.len(), 3, "fixture: one file per append");

    // The query captures its view, then waits.
    let mut hold = table.hold_text_queries_after_view().await;
    let query = {
        let ctx = ctx.clone();
        let provider = table.local_text_match("fizz").expect("text match");
        tokio::spawn(async move {
            let batches = ctx
                .read_table(provider)
                .expect("read provider")
                .select_columns(&["id"])
                .expect("select id")
                .collect()
                .await?;
            let mut ids: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            ids.sort_unstable();
            Ok::<_, datafusion::error::DataFusionError>(ids)
        })
    };
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        hold.wait_until_reached(),
    )
    .await
    .expect("the query reached its view within 30s")
    .expect("the table is open");

    // A compaction commits in place while the query waits.
    drop(maintenance);
    let committed = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        table.compact_current_snapshot_small_files(),
    )
    .await
    .expect("the compaction finished within 60s while the query waited")
    .expect("compact");
    let after = snapshot_and_files(&catalog, name).await;
    assert!(committed, "the compaction committed");
    assert_eq!(after.0, before, "precondition: it committed in place");
    assert!(
        appended.is_disjoint(&after.1),
        "precondition: it replaced the files the query captured: {appended:?} -> {:?}",
        after.1
    );

    // Rows appended under the same snapshot id after the commit are not in the
    // view the query captured, so its hits tell its view from the files a
    // later read of the snapshot names.
    run(
        &ctx,
        "INSERT INTO notes SELECT value AS id, CASE WHEN value % 3 = 0 \
         THEN 'fizz every' ELSE 'buzz every' END AS body \
         FROM generate_series(61, 80)",
    )
    .await;
    assert_eq!(
        snapshot_and_files(&catalog, name).await.0,
        before,
        "precondition: the append kept the snapshot id"
    );

    drop(hold);
    let ids = query
        .await
        .expect("the query task ran")
        .expect("the text query over its captured view");
    let later = text_match_ids(&ctx, &table, "fizz").await;
    // Expected from the rule the rows were written by.
    let fizz = |last: i64| -> Vec<i64> { (1..=last).filter(|id| id % 3 == 0).collect() };
    assert_eq!(
        (ids, later),
        (fizz(60), fizz(80)),
        "(the held query's hits: its captured view; a query after the append: every row)"
    );
}

/// The ids a `fizz`-style native text match over `table` returns, sorted.
async fn text_match_ids(
    ctx: &SessionContext,
    table: &Arc<CayenneTableProvider>,
    text: &str,
) -> Vec<i64> {
    use arrow::array::AsArray;

    let batches = ctx
        .read_table(table.local_text_match(text).expect("text match"))
        .expect("read provider")
        .select_columns(&["id"])
        .expect("select id")
        .collect()
        .await
        .expect("run the text match");
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// Text queries leave out the rows an ordinary scan hides as past the retention period, before
/// retention deletes them: neither the limit nor a score counts them, and a row with no time
/// stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_query_leaves_out_expired_rows_that_retention_has_not_deleted() {
    use arrow::array::AsArray;
    use arrow::datatypes::{Float64Type, Int64Type};
    use cayenne::TimeRetentionFilterBuilder;
    use cayenne::full_text_index::FullTextWrite;
    use cayenne::metadata::SettingsChangeAction;

    const LIVE: i64 = 4_000_000_000;
    const EXPIRED: i64 = 1_000_000_000;

    let directory = tempfile::tempdir().expect("temporary state directory");
    let location = Location::Local(directory.path().join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let datasets = native.datasets_prefix().to_string();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let table_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("At", DataType::Int64, true),
    ]));
    let create = async |name: &str, retention: bool| {
        let data_url = format!("{root}/{datasets}/{}/data", new_dataset_folder(name));
        let mut options = placed_options(name, &data_url, false, SettingsChangeAction::default());
        options.schema = Arc::clone(&table_schema);
        // Every insert stays its own file.
        options.vortex_config.compaction_trigger_files = 1_000;
        let mut builder = crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .with_full_text_write(FullTextWrite::for_local_search("body".to_string()));
        if retention {
            builder = builder.with_time_retention_filter_builder(
                TimeRetentionFilterBuilder::try_new_with_unix_scale(
                    "At",
                    86_400,
                    &table_schema,
                    Some(1_000_000_000),
                )
                .expect("retention on a unix_seconds column"),
            );
        }
        let table = Arc::new(builder.create(options).await.expect("create indexed table"));
        ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register table");
        table
    };
    // `(id, score)` of each hit, best first, ties by id.
    let search = async |table: &Arc<CayenneTableProvider>, limit: Option<usize>| {
        let found = table
            .local_text_search("apple", limit, true)
            .expect("plan text search");
        let batches = ctx
            .read_table(found)
            .expect("read search")
            .select_columns(&["id", "_score"])
            .expect("select")
            .collect()
            .await
            .expect("run text search");
        let mut hits: Vec<(i64, f64)> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch.column(0).as_primitive::<Int64Type>().values();
                let scores = batch.column(1).as_primitive::<Float64Type>().values();
                ids.iter().copied().zip(scores.iter().copied())
            })
            .collect();
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        hits
    };

    let live_rows = [
        format!("(1, 'apple pie with cream', {LIVE})"),
        "(2, 'one apple in a long list of fruit', NULL)".to_string(),
        format!("(3, 'pear', {LIVE})"),
        format!("(4, 'apple', {LIVE})"),
    ];
    // The oracle never held an expired row.
    let oracle = create("oracle", false).await;
    let table = create("notes", true).await;
    run(
        &ctx,
        &format!("INSERT INTO oracle VALUES {}", live_rows.join(", ")),
    )
    .await;
    for rows in [
        // A file of expired and live rows, and a row with no time.
        format!(
            "{}, (10, 'apple apple apple', {EXPIRED}), {}, (11, 'apple apple', {EXPIRED})",
            live_rows[0], live_rows[1]
        ),
        // A file whose rows have all expired.
        format!("(12, 'apple apple apple', {EXPIRED}), (13, 'plum', {EXPIRED})"),
        // A file whose rows are all live.
        format!("{}, {}", live_rows[2], live_rows[3]),
    ] {
        run(&ctx, &format!("INSERT INTO notes VALUES {rows}")).await;
    }
    assert_eq!(
        vortex_files(directory.path()).len(),
        4,
        "one file for the oracle and three for the table, which still hold the expired rows"
    );

    let expected = search(&oracle, None).await;
    assert_eq!(
        expected.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![4, 1, 2]
    );
    assert_eq!(search(&table, None).await, expected);
    assert_eq!(search(&table, Some(2)).await, expected[..2]);

    let matched = ctx
        .read_table(table.local_text_match("apple").expect("plan text match"))
        .expect("read match")
        .select_columns(&["id"])
        .expect("select")
        .collect()
        .await
        .expect("run text match");
    let mut matched: Vec<i64> = matched
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    matched.sort_unstable();
    assert_eq!(matched, vec![1, 2, 4]);

    // Recorded statistics settle the files whose rows are all expired or all live: a search for
    // a word only an expired file holds opens only the mixed file, to read its times.
    table.drain_in_flight_maintenance().await.expect("drain");
    let opened = Arc::new(std::sync::Mutex::new(std::collections::BTreeSet::new()));
    let seen = Arc::clone(&opened);
    store.gate_reads(move |path: &Path| {
        if path.as_ref().ends_with(".vortex") {
            seen.lock().expect("opened files").insert(path.to_string());
        }
        false
    });
    let plum = ctx
        .read_table(
            table
                .local_text_search("plum", None, false)
                .expect("plan text search"),
        )
        .expect("read search")
        .count()
        .await
        .expect("run text search");
    store.open_reads();
    assert_eq!(plum, 0);
    let opened = opened.lock().expect("opened files").clone();
    assert_eq!(opened.len(), 1, "only the mixed file is read: {opened:?}");

    // With every row expired, there is nothing to find.
    let expired = create("expired", true).await;
    run(
        &ctx,
        &format!("INSERT INTO expired VALUES (1, 'apple', {EXPIRED})"),
    )
    .await;
    assert_eq!(search(&expired, None).await, Vec::new());
}

/// A text query returns the rows an ordinary scan of the same table returns, for each type of
/// time column a retention period can be set on, and reads the times of only the files whose
/// recorded statistics leave some row in doubt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_query_and_a_scan_agree_on_expired_rows_for_every_time_column_type() {
    use arrow::array::AsArray;
    use arrow::datatypes::{Int64Type, TimeUnit};
    use cayenne::TimeRetentionFilterBuilder;
    use cayenne::full_text_index::FullTextWrite;
    use cayenne::metadata::SettingsChangeAction;

    let directory = tempfile::tempdir().expect("temporary state directory");
    let location = Location::Local(directory.path().join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let datasets = native.datasets_prefix().to_string();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();

    let utc = Some(Arc::from("UTC"));
    // Each type, its unix scale, an expired and a live value, and the files whose times are
    // read. A bound on text is not a bound on the instants it names, so the live text file is
    // read too.
    let cases = [
        (
            DataType::Int64,
            Some(1_000_000_000),
            "1000000000",
            "4000000000",
            2,
        ),
        (
            DataType::Float64,
            Some(1_000_000_000),
            "1000000000.5",
            "4000000000.5",
            2,
        ),
        (
            DataType::Timestamp(TimeUnit::Microsecond, None),
            None,
            "'2001-01-01T00:00:00'",
            "'2096-01-01T00:00:00'",
            2,
        ),
        (
            DataType::Timestamp(TimeUnit::Millisecond, utc),
            None,
            "'2001-01-01T00:00:00Z'",
            "'2096-01-01T00:00:00Z'",
            2,
        ),
        (DataType::Date32, None, "'2001-01-01'", "'2096-01-01'", 2),
        (
            DataType::Utf8,
            None,
            "'2001-01-01T00:00:00+02:00'",
            "'2096-01-01 00:00:00'",
            3,
        ),
    ];
    for (case, (time_type, scale, expired, live, doubtful)) in cases.into_iter().enumerate() {
        let name = format!("t{case}");
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
            Field::new("At", time_type.clone(), true),
        ]));
        let data_url = format!("{root}/{datasets}/{}/data", new_dataset_folder(&name));
        let mut options = placed_options(&name, &data_url, false, SettingsChangeAction::default());
        options.schema = Arc::clone(&table_schema);
        // Every insert stays its own file.
        options.vortex_config.compaction_trigger_files = 1_000;
        let table = Arc::new(
            crate::common::table_builder_on_store(
                Arc::clone(&catalog),
                ctx.runtime_env(),
                object_store_config(&store, &data_url),
            )
            .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
            .with_time_retention_filter_builder(
                TimeRetentionFilterBuilder::try_new_with_unix_scale(
                    "At",
                    86_400,
                    &table_schema,
                    scale,
                )
                .expect("retention on the time column"),
            )
            .create(options)
            .await
            .expect("create indexed table"),
        );
        ctx.register_table(&name, Arc::clone(&table) as Arc<dyn TableProvider>)
            .expect("register table");

        let mut files = vec![
            // Read: expired and live rows; an expired row and one with no time.
            vec![(1, expired), (2, live), (3, "NULL")],
            vec![(4, expired), (5, "NULL")],
            // Settled by statistics: all expired, all live, no times.
            vec![(6, expired), (7, expired)],
            vec![(8, live), (9, live)],
            vec![(10, "NULL"), (11, "NULL")],
        ];
        let mut kept = vec![2, 3, 5, 8, 9, 10, 11];
        let mut doubtful = doubtful;
        if time_type == DataType::Float64 {
            files.push(vec![(12, "'NaN'"), (13, expired)]);
            // NaN sorts after every number, so it never expires.
            kept.push(12);
            doubtful += 1;
        }
        for rows in &files {
            let rows: Vec<String> = rows
                .iter()
                .map(|(id, at)| format!("({id}, 'apple', arrow_cast({at}, '{time_type}'))"))
                .collect();
            run(
                &ctx,
                &format!("INSERT INTO {name} VALUES {}", rows.join(", ")),
            )
            .await;
        }

        let ids = async |frame: datafusion::prelude::DataFrame| {
            let batches = frame
                .select_columns(&["id"])
                .expect("select id")
                .collect()
                .await
                .expect("run query");
            let mut ids: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            ids.sort_unstable();
            ids
        };
        let scanned = ids(ctx.table(&name).await.expect("table")).await;
        assert_eq!(scanned, kept, "{time_type}: an ordinary scan");
        let searched = table
            .local_text_search("apple", None, false)
            .expect("search");
        assert_eq!(
            ids(ctx.read_table(searched).expect("read search")).await,
            kept,
            "{time_type}: text_search"
        );
        let matched = table.local_text_match("apple").expect("match");
        assert_eq!(
            ids(ctx.read_table(matched).expect("read match")).await,
            kept,
            "{time_type}: text_match"
        );

        table.drain_in_flight_maintenance().await.expect("drain");
        let opened = Arc::new(std::sync::Mutex::new(std::collections::BTreeSet::new()));
        let seen = Arc::clone(&opened);
        store.gate_reads(move |path: &Path| {
            if path.as_ref().ends_with(".vortex") {
                seen.lock().expect("opened files").insert(path.to_string());
            }
            false
        });
        let nothing = table
            .local_text_search("pear", None, false)
            .expect("search");
        let nothing = ids(ctx.read_table(nothing).expect("read search")).await;
        store.open_reads();
        assert_eq!(nothing, Vec::<i64>::new());
        let opened = opened.lock().expect("opened files").clone();
        assert_eq!(
            opened.len(),
            doubtful,
            "{time_type}: files whose times are read: {opened:#?}"
        );
    }
}

/// The native `text_match` applies row filters on table columns exactly, so `DataFusion` pushes
/// a `LIMIT` into its scan. Other filters are left to `DataFusion`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_text_match_applies_exact_filters_and_limits() {
    use arrow::array::AsArray;
    use cayenne::full_text_index::FullTextWrite;
    use cayenne::metadata::SettingsChangeAction;
    use datafusion::logical_expr::{TableProviderFilterPushDown, col, lit};

    let directory = tempfile::tempdir().expect("temporary state directory");
    let location = Location::Local(directory.path().join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let name = "notes";
    let data_url = format!(
        "{root}/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let mut options = placed_options(name, &data_url, false, SettingsChangeAction::default());
    options.schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]));
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
        .create(options)
        .await
        .expect("create indexed table"),
    );
    ctx.register_table(name, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register table");
    // Three appends: three data files, each with its own run.
    for sql in [
        "INSERT INTO notes VALUES (1, 'red apple'), (2, 'blue sky'), (3, 'red car')",
        "INSERT INTO notes VALUES (4, 'red sun'), (5, 'green leaf'), (6, 'red rose')",
        "INSERT INTO notes VALUES (7, 'red wine'), (8, NULL), (9, 'red brick')",
    ] {
        ctx.sql(sql)
            .await
            .expect("plan insert")
            .collect()
            .await
            .expect("insert");
    }

    let matches = table.local_text_match("red").expect("native text match");
    let row_filter = col("id").gt(lit(3_i64));
    let random_filter = datafusion::functions::math::expr_fn::random().lt(lit(2.0));
    assert_eq!(
        matches
            .supports_filters_pushdown(&[&row_filter, &random_filter])
            .expect("filter support"),
        vec![
            TableProviderFilterPushDown::Exact,
            TableProviderFilterPushDown::Unsupported
        ],
    );
    ctx.register_table("red_notes", matches)
        .expect("register matches");
    let ids = |sql: &'static str| {
        let ctx = &ctx;
        async move {
            let mut ids: Vec<i64> = ctx
                .sql(sql)
                .await
                .expect("plan query")
                .collect()
                .await
                .expect("run query")
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            ids.sort_unstable();
            ids
        }
    };
    assert_eq!(
        ids("SELECT id FROM red_notes").await,
        vec![1, 3, 4, 6, 7, 9]
    );
    assert_eq!(
        ids("SELECT id FROM red_notes WHERE id > 3").await,
        vec![4, 6, 7, 9]
    );
    // A qualified column loses its table qualifier before the scan evaluates it.
    assert_eq!(
        ids("SELECT id FROM red_notes WHERE red_notes.id > 3").await,
        vec![4, 6, 7, 9]
    );
    assert_eq!(
        ids("SELECT id FROM red_notes WHERE id > 3 AND random() < 2.0").await,
        vec![4, 6, 7, 9]
    );
    let limited = ids("SELECT id FROM red_notes WHERE id > 3 LIMIT 2").await;
    assert_eq!(limited.len(), 2);
    assert!(
        limited.iter().all(|id| [4, 6, 7, 9].contains(id)),
        "{limited:?}"
    );
    let count = ctx
        .sql("SELECT count(*) FROM red_notes WHERE id > 3")
        .await
        .expect("plan count")
        .collect()
        .await
        .expect("run count");
    assert_eq!(
        count[0]
            .column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0),
        4
    );
    let count = ctx
        .sql("SELECT count(*) FROM red_notes")
        .await
        .expect("plan count")
        .collect()
        .await
        .expect("run count");
    assert_eq!(
        count[0]
            .column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0),
        6
    );

    // A TopK above the match: its dynamic filter may skip rows early, never the top ones.
    // The ids are unique, so the rows at the LIMIT cut-off are exact.
    let top = |sql: &'static str| {
        let ctx = &ctx;
        async move {
            ctx.sql(sql)
                .await
                .expect("plan query")
                .collect()
                .await
                .expect("run query")
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect::<Vec<i64>>()
        }
    };
    let set = |sql: &'static str| {
        let ctx = &ctx;
        async move {
            ctx.sql(sql)
                .await
                .expect("plan setting")
                .collect()
                .await
                .expect("apply setting");
        }
    };
    assert_eq!(
        top("SELECT id FROM red_notes ORDER BY id DESC LIMIT 2").await,
        vec![9, 7]
    );
    assert_eq!(
        top("SELECT id FROM red_notes WHERE id < 7 ORDER BY id LIMIT 3").await,
        vec![1, 3, 4]
    );
    let plan = ctx
        .sql("EXPLAIN SELECT id FROM red_notes ORDER BY id DESC LIMIT 2")
        .await
        .expect("plan explain")
        .collect()
        .await
        .expect("run explain");
    let plan = arrow::util::pretty::pretty_format_batches(&plan)
        .expect("format plan")
        .to_string();
    // The TopK's dynamic filter reaches the match, and every file has column statistics.
    assert!(
        plan.contains("NativeMatchExec") && plan.contains("pushed=1"),
        "{plan}"
    );
    assert!(plan.contains("with_statistics=3"), "{plan}");

    // One partition reads the three files one after another, so the TopK's threshold
    // tightens while the scan runs. The results equal those without the dynamic filter.
    set("SET datafusion.execution.target_partitions = 1").await;
    let queries = [
        "SELECT id FROM red_notes ORDER BY id DESC LIMIT 2",
        "SELECT id FROM red_notes ORDER BY id LIMIT 2",
        "SELECT id FROM red_notes WHERE id > 2 ORDER BY id DESC LIMIT 3",
    ];
    let mut pushed = Vec::new();
    for sql in queries {
        pushed.push(top(sql).await);
    }
    set("SET datafusion.optimizer.enable_topk_dynamic_filter_pushdown = false").await;
    for (sql, with_pushdown) in queries.into_iter().zip(&pushed) {
        assert_eq!(&top(sql).await, with_pushdown, "{sql}");
    }
    assert_eq!(pushed, [vec![9, 7], vec![1, 3], vec![9, 7, 6]]);
    set("SET datafusion.optimizer.enable_topk_dynamic_filter_pushdown = true").await;
}

/// A table "logs" indexed on `body`, where every insert stays its own file.
async fn indexed_logs(
    directory: &std::path::Path,
    schema: Schema,
) -> (SessionContext, Arc<CayenneTableProvider>) {
    use cayenne::full_text_index::FullTextWrite;
    use cayenne::metadata::SettingsChangeAction;

    let location = Location::Local(directory.join("state"));
    let store = location.store();
    let native = location.open_catalog(&store).await;
    let (_, root) = location.prefix_and_root();
    let datasets = native.datasets_prefix().to_string();
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let data_url = format!("{root}/{datasets}/{}/data", new_dataset_folder("logs"));
    let mut options = placed_options("logs", &data_url, false, SettingsChangeAction::default());
    options.schema = Arc::new(schema);
    options.vortex_config.compaction_trigger_files = 1_000;
    let table = Arc::new(
        crate::common::table_builder_on_store(
            Arc::clone(&catalog),
            ctx.runtime_env(),
            object_store_config(&store, &data_url),
        )
        .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
        .create(options)
        .await
        .expect("create indexed table"),
    );
    ctx.register_table("logs", Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register table");
    (ctx, table)
}

/// `(id, score)` of each hit of `"connection refused"` in `table`, best first.
async fn refused(
    ctx: &SessionContext,
    table: &Arc<CayenneTableProvider>,
    limit: Option<usize>,
    filter: Option<datafusion::prelude::Expr>,
) -> Vec<(i64, f64)> {
    use arrow::array::AsArray;
    use arrow::datatypes::{Float64Type, Int64Type};

    let found = table
        .local_text_search("\"connection refused\"", limit, true)
        .expect("plan text search");
    let mut frame = ctx.read_table(found).expect("read search");
    if let Some(filter) = filter {
        frame = frame.filter(filter).expect("filter");
    }
    frame
        .select_columns(&["id", "_score"])
        .expect("select")
        .collect()
        .await
        .expect("run text search")
        .iter()
        .flat_map(|batch| {
            let ids = batch.column(0).as_primitive::<Int64Type>().values();
            let scores = batch.column(1).as_primitive::<Float64Type>().values();
            ids.iter()
                .copied()
                .zip(scores.iter().copied())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// `text_search` ranks only the rows that pass the query's filters on table columns, so its
/// limit does not hide them behind better hits that the filters drop. A filter on `_score`
/// applies to the ranked hits.
#[tokio::test]
async fn a_text_search_filters_rows_before_its_limit() {
    use datafusion::prelude::{cast, col, lit};

    let directory = tempfile::tempdir().expect("temporary state directory");
    let (ctx, table) = indexed_logs(
        directory.path(),
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
            Field::new("service", DataType::Utf8, true),
            Field::new("code", DataType::Utf8, true),
        ]),
    )
    .await;
    // "cart" rows are longer, so every "web" row outranks them.
    for file in 0..3_i64 {
        let rows = (0..20_i64)
            .map(|row| {
                let id = file * 100 + row;
                if row < 15 {
                    format!("({id}, 'connection refused', 'web', '{row}')")
                } else {
                    format!(
                        "({id}, 'connection refused{}', 'cart', '{row}')",
                        " by peer".repeat(usize::try_from(row).expect("row"))
                    )
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        run(&ctx, &format!("INSERT INTO logs VALUES {rows}")).await;
    }
    // Row 1000 has both words, but not the phrase.
    run(
        &ctx,
        "INSERT INTO logs VALUES (999, 'connection refused', NULL, '0'), \
         (1000, 'refused connection', 'cart', 'not a number')",
    )
    .await;

    let all = refused(&ctx, &table, None, None).await;
    assert_eq!(all.len(), 61);
    let cart = |id: i64| id < 999 && id % 100 >= 15;
    let best = |keep: &dyn Fn(i64) -> bool| {
        all.iter()
            .copied()
            .filter(|(id, _)| keep(*id))
            .take(10)
            .collect::<Vec<_>>()
    };
    let service = || col("service").eq(lit("cart"));
    assert_eq!(best(&cart).len(), 10);
    for (filter, expected) in [
        (service(), best(&cart)),
        // One file, by its statistics, and some of its rows.
        (
            service().and(col("id").gt_eq(lit(217_i64))),
            best(&|id| cart(id) && id >= 217),
        ),
        (col("service").is_null(), best(&|id| id == 999)),
        (col("id").gt(lit(5_000_i64)), Vec::new()),
        // The cast fails on row 1000, which the search does not return.
        (
            cast(col("code"), DataType::Int64).gt_eq(lit(16_i64)),
            best(&|id| id < 999 && id % 100 >= 16),
        ),
        // The best 10 hits are all "web", so none scores as low as the last "cart" row.
        (
            col("_score").lt_eq(lit(all.last().expect("hits").1)),
            Vec::new(),
        ),
    ] {
        assert_eq!(
            refused(&ctx, &table, Some(10), Some(filter.clone())).await,
            expected,
            "{filter}"
        );
    }
}

/// A function that is evaluated asynchronously filters the hits of a search.
#[tokio::test]
async fn a_text_search_is_filtered_by_an_asynchronous_function() {
    use arrow::array::{ArrayRef, AsArray, BooleanArray};
    use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion::logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
    };
    use datafusion::prelude::col;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct IsCart(Signature);

    impl ScalarUDFImpl for IsCart {
        fn name(&self) -> &'static str {
            "is_cart"
        }

        fn signature(&self) -> &Signature {
            &self.0
        }

        fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> {
            Ok(DataType::Boolean)
        }

        fn invoke_with_args(
            &self,
            _: ScalarFunctionArgs,
        ) -> datafusion::error::Result<ColumnarValue> {
            datafusion::common::not_impl_err!("is_cart is asynchronous")
        }
    }

    #[async_trait::async_trait]
    impl AsyncScalarUDFImpl for IsCart {
        async fn invoke_async_with_args(
            &self,
            args: ScalarFunctionArgs,
        ) -> datafusion::error::Result<ColumnarValue> {
            let services = args.args[0].to_array(args.number_rows)?;
            let services = arrow::compute::cast(&services, &DataType::Utf8)?;
            let found: BooleanArray = services
                .as_string::<i32>()
                .iter()
                .map(|service| Some(service == Some("cart")))
                .collect();
            Ok(ColumnarValue::Array(Arc::new(found) as ArrayRef))
        }
    }

    let directory = tempfile::tempdir().expect("temporary state directory");
    let (ctx, table) = indexed_logs(
        directory.path(),
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8, true),
            Field::new("service", DataType::Utf8, true),
        ]),
    )
    .await;
    run(
        &ctx,
        "INSERT INTO logs VALUES (1, 'connection refused', 'web'), (2, 'connection refused', 'cart')",
    )
    .await;
    let is_cart = AsyncScalarUDF::new(Arc::new(IsCart(Signature::exact(
        vec![DataType::Utf8],
        Volatility::Stable,
    ))))
    .into_scalar_udf();
    let found = refused(
        &ctx,
        &table,
        Some(10),
        Some(is_cart.call(vec![col("service")])),
    )
    .await;
    assert_eq!(found.iter().map(|(id, _)| *id).collect::<Vec<_>>(), vec![2]);
}

/// A search reads a column that its data files were written without as NULL, and a column
/// that was widened since at its new type.
#[tokio::test]
async fn a_text_search_filters_on_added_and_widened_columns() {
    use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};
    use datafusion::arrow::datatypes::TimeUnit;
    use datafusion::common::ScalarValue;
    use datafusion::functions::core::expr_ext::FieldAccessor;
    use datafusion::prelude::{col, lit};

    let meta = |unit| {
        let at = Field::new("at", DataType::Timestamp(unit, None), true);
        Field::new("meta", DataType::Struct(vec![at].into()), true)
    };
    let directory = tempfile::tempdir().expect("temporary state directory");
    let before = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("size", DataType::Int32, true),
        Field::new("at", DataType::Timestamp(TimeUnit::Second, None), true),
        Field::new("cost", DataType::Decimal128(10, 2), true),
        meta(TimeUnit::Second),
    ]);
    let after = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("size", DataType::Int64, true),
        Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("cost", DataType::Decimal128(14, 4), true),
        meta(TimeUnit::Microsecond),
        Field::new("region", DataType::Utf8, true),
    ]));
    let (ctx, table) = indexed_logs(directory.path(), before.clone()).await;
    run(
        &ctx,
        "INSERT INTO logs VALUES \
         (1, 'connection refused', 1, '2026-01-01T00:00:01', 1.25, \
          named_struct('at', TIMESTAMP '2026-01-01T00:00:01')), \
         (2, 'connection refused', 2, '2026-01-01T00:00:02', 2.50, \
          named_struct('at', TIMESTAMP '2026-01-01T00:00:02'))",
    )
    .await;
    let planned_before = table
        .local_text_search("refused", Some(1), false)
        .expect("plan text search");
    let plan = match classify(
        &before,
        &after,
        &EvolutionContext {
            constraint_columns: &[],
        },
    ) {
        SchemaEvolution::Widening(plan) => plan,
        other => panic!("expected a widening, got {other:?}"),
    };
    table
        .evolve_schema_live(&plan)
        .await
        .expect("widen the schema");
    run(
        &ctx,
        "INSERT INTO logs VALUES \
         (3, 'connection refused', 5000000000, '2026-01-01T00:00:03.5', 3.1234, \
          named_struct('at', TIMESTAMP '2026-01-01T00:00:03.5'), 'west')",
    )
    .await;

    // A search that reads neither `at` nor another column that changed is not affected.
    let unaffected = ctx
        .read_table(Arc::clone(&planned_before))
        .expect("read search")
        .select_columns(&["id"])
        .expect("select")
        .count()
        .await
        .expect("a search of a column that did not change");
    assert_eq!(unaffected, 1);
    // Row 3 is at 3.5 s, which the schema this search was planned with can't hold.
    let error = ctx
        .read_table(planned_before)
        .expect("read search")
        .filter(col("at").eq(lit(ScalarValue::TimestampSecond(Some(1_767_225_603), None))))
        .expect("filter")
        .collect()
        .await
        .expect_err("a search planned before the column was widened");
    assert!(
        error
            .to_string()
            .contains("Column 'at' of table 'logs' changed"),
        "{error}"
    );

    for (filter, expected) in [
        (col("region").is_null(), vec![1, 2]),
        (col("region").eq(lit("west")), vec![3]),
        (col("size").gt(lit(1_i64)), vec![2, 3]),
        (
            col("at").gt_eq(lit(ScalarValue::TimestampMicrosecond(
                Some(1_767_225_602_000_000),
                None,
            ))),
            vec![2, 3],
        ),
        (
            col("meta")
                .field("at")
                .gt_eq(lit(ScalarValue::TimestampMicrosecond(
                    Some(1_767_225_602_000_000),
                    None,
                ))),
            vec![2, 3],
        ),
        (
            col("cost").lt(lit(ScalarValue::Decimal128(Some(25_001), 14, 4))),
            vec![1, 2],
        ),
        (
            col("region").is_null().and(col("size").gt(lit(1_i64))),
            vec![2],
        ),
    ] {
        let ids = refused(&ctx, &table, Some(10), Some(filter.clone()))
            .await
            .into_iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        assert_eq!(ids, expected, "{filter}");
    }
    let found = table
        .local_text_search("refused", None, false)
        .expect("plan text search");
    let rows = ctx
        .read_table(found)
        .expect("read search")
        .drop_columns(&["meta"])
        .expect("drop meta")
        .sort(vec![col("id").sort(true, false)])
        .expect("sort")
        .collect()
        .await
        .expect("read every column of every hit");
    datafusion::assert_batches_eq!(
        [
            "+----+--------------------+------------+-------------------------+--------+--------+",
            "| id | body               | size       | at                      | cost   | region |",
            "+----+--------------------+------------+-------------------------+--------+--------+",
            "| 1  | connection refused | 1          | 2026-01-01T00:00:01     | 1.2500 |        |",
            "| 2  | connection refused | 2          | 2026-01-01T00:00:02     | 2.5000 |        |",
            "| 3  | connection refused | 5000000000 | 2026-01-01T00:00:03.500 | 3.1234 | west   |",
            "+----+--------------------+------------+-------------------------+--------+--------+",
        ],
        &rows
    );

    // `_score` is the search's score, not a column of that name added after it was planned.
    let found = table
        .local_text_search("refused", None, true)
        .expect("plan text search");
    let scored = Arc::new(Schema::new(
        after
            .fields()
            .iter()
            .cloned()
            .chain([Arc::new(Field::new("_score", DataType::Float64, true))])
            .collect::<Vec<_>>(),
    ));
    let plan = match classify(
        &after,
        &scored,
        &EvolutionContext {
            constraint_columns: &[],
        },
    ) {
        SchemaEvolution::Widening(plan) => plan,
        other => panic!("expected a widening, got {other:?}"),
    };
    table.evolve_schema_live(&plan).await.expect("add _score");
    let count = ctx
        .read_table(found)
        .expect("read search")
        .filter(col("_score").gt(lit(0.0)))
        .expect("filter")
        .select_columns(&["id"])
        .expect("select")
        .count()
        .await
        .expect("count hits");
    assert_eq!(count, 3);
}
