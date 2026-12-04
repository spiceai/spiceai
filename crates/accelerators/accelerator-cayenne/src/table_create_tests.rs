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

//! What starting a file-mode dataset leaves behind, driven through the calls the
//! runtime makes: `init`, then the table create, then the dataset checkpoint lookup
//! that decides whether the initial load is skipped. Each start is a fresh accelerator
//! over the same directories.

use std::path::Path;
use std::sync::Arc;

use app::AppBuilder;
use arrow::array::{Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use data_accelerator_api::{AccelerationSource, AcceleratorEngineRegistry, DataAccelerator};
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::collect;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use runtime_acceleration::Engine;
use runtime_acceleration::acceleration::{Acceleration, Mode, RefreshMode};
use runtime_acceleration::sidecar::OpenOption;
use runtime_acceleration::snapshot::SnapshotBehavior;
use runtime_acceleration::testing::TestAccelerationSource;
use spicepod::component::runtime::RuntimeState;

use crate::{CayenneAccelerator, metastore::CAYENNE_VNEXT_PARAM};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// `name` under `runtime.params.cayenne_vnext: {flag}`, in `mode`, with its data and
/// metastore under `base`.
fn dataset(base: &Path, name: &str, flag: &str, mode: Mode) -> TestAccelerationSource {
    let mut app = AppBuilder::new("metastore-move")
        .with_runtime_params(
            [(CAYENNE_VNEXT_PARAM.to_string(), flag.to_string())]
                .into_iter()
                .collect(),
        )
        .build();
    // The state location is set whatever the flag, as an app keeps it when the flag
    // changes: a local directory here. With the flag on a table's data is there; with
    // it off it stays at `cayenne_file_path`.
    let state = base.join("state");
    std::fs::create_dir_all(&state).expect("state directory");
    app.runtime.state = Some(RuntimeState {
        location: url::Url::from_directory_path(&state)
            .expect("state location URL")
            .to_string(),
        params: None,
    });
    let mut params = vec![(
        "cayenne_metadata_dir".to_string(),
        base.join("metadata").to_string_lossy().into_owned(),
    )];
    if flag != "enabled" {
        params.push((
            "cayenne_file_path".to_string(),
            base.join("data").to_string_lossy().into_owned(),
        ));
    }
    TestAccelerationSource::new(name)
        .with_app(Arc::new(app))
        .with_acceleration(Acceleration {
            enabled: true,
            engine: Engine::Cayenne,
            mode,
            refresh_mode: Some(RefreshMode::Full),
            params: params.into_iter().collect(),
            ..Default::default()
        })
}

/// A start: a fresh accelerator runs `init` and creates the table, as the runtime does.
async fn start(
    source: &TestAccelerationSource,
) -> (Arc<CayenneAccelerator>, Arc<dyn TableProvider>) {
    start_with(Arc::new(CayenneAccelerator::new()), source).await
}

async fn start_with(
    accelerator: Arc<CayenneAccelerator>,
    source: &TestAccelerationSource,
) -> (Arc<CayenneAccelerator>, Arc<dyn TableProvider>) {
    let registry = Arc::new(AcceleratorEngineRegistry::new());
    registry
        .register_accelerator_engine(
            Engine::Cayenne,
            Arc::clone(&accelerator) as Arc<dyn DataAccelerator>,
        )
        .await;
    accelerator.init(source).await.expect("init");
    let acceleration = source.acceleration().expect("acceleration").clone();
    let table = registry
        .create_accelerator_table(
            TableReference::bare(source.name().to_string()),
            schema(),
            None,
            &acceleration,
            source.secrets(),
            Some(source),
            Arc::new(SessionContext::new()),
        )
        .await
        .expect("create the table");
    (accelerator, table)
}

/// A flag change must refuse the existing acceleration until explicitly recreated.
async fn assert_native_move_refused(source: &TestAccelerationSource) {
    let error = CayenneAccelerator::new()
        .init(source)
        .await
        .expect_err("a flag change alone must not move an existing acceleration");
    assert!(matches!(
        error.downcast_ref::<crate::Error>(),
        Some(crate::Error::InvalidConfiguration { .. })
    ));
    let message = error.to_string();
    assert!(
        message.contains(&format!(
            "Dataset '{}' is accelerated in the object-native Cayenne metastore",
            source.name()
        )),
        "{message}"
    );
    assert!(
        message.contains("`runtime.params.cayenne_vnext` is not enabled"),
        "{message}"
    );
    assert!(
        message.contains("`acceleration.mode: file_create`"),
        "{message}"
    );
    eprintln!("refused implicit metastore move: {message}");
}

/// What the runtime does after a load: write the rows, then record the load.
async fn load(
    accelerator: &CayenneAccelerator,
    source: &TestAccelerationSource,
    table: &Arc<dyn TableProvider>,
    ids: std::ops::Range<i64>,
) {
    let ids: Vec<i64> = ids.collect();
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("batch");
    let ctx = SessionContext::new();
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None).expect("input");
    let plan = table
        .insert_into(&ctx.state(), input, InsertOp::Overwrite)
        .await
        .expect("plan the load");
    collect(plan, ctx.task_ctx()).await.expect("load");
    accelerator
        .sidecar(source, OpenOption::CreateIfNotExists)
        .await
        .expect("sidecar")
        .dataset_checkpointer(SnapshotBehavior::Disabled)
        .await
        .expect("checkpointer")
        .checkpoint(&schema(), None)
        .await
        .expect("record the load");
}

/// Whether the runtime would take the table as loaded and skip its initial load.
async fn marked_loaded(accelerator: &CayenneAccelerator, source: &TestAccelerationSource) -> bool {
    match accelerator.sidecar(source, OpenOption::OpenExisting).await {
        Ok(sidecar) => {
            sidecar
                .dataset_checkpointer(SnapshotBehavior::Disabled)
                .await
                .expect("checkpointer")
                .exists()
                .await
        }
        Err(_) => false,
    }
}

async fn row_count(table: &Arc<dyn TableProvider>) -> usize {
    let ctx = SessionContext::new();
    let plan = table
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan the scan");
    collect(plan, ctx.task_ctx())
        .await
        .expect("scan")
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

/// Every file under `base` but the state location, with its contents.
fn files_outside_the_location(base: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    let mut pending = vec![base.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).expect("list a directory") {
            let path = entry.expect("directory entry").path();
            if path == base.join("state") {
                continue;
            }
            if path.is_dir() {
                pending.push(path);
            } else {
                let relative = path
                    .strip_prefix(base)
                    .expect("under base")
                    .to_string_lossy()
                    .into_owned();
                files.insert(relative, std::fs::read(&path).expect("read a file"));
            }
        }
    }
    files
}

/// The files outside the location once nothing writes them any more: a dropped
/// start's connections close in the background, and the last one checkpoints the
/// metastore's write-ahead log into it. A release process has exited before an
/// upgrade starts; here its start is settled when the files have not changed for
/// two seconds.
async fn settled_files_outside_the_location(
    base: &Path,
) -> std::collections::BTreeMap<String, Vec<u8>> {
    const QUIET: std::time::Duration = std::time::Duration::from_secs(2);
    const POLL: std::time::Duration = std::time::Duration::from_millis(100);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut files = files_outside_the_location(base);
    let mut unchanged_since = std::time::Instant::now();
    while unchanged_since.elapsed() < QUIET {
        assert!(
            std::time::Instant::now() < deadline,
            "the files outside the location kept changing for 30 s: {:?}",
            files.keys().collect::<Vec<_>>()
        );
        tokio::time::sleep(POLL).await;
        let now = files_outside_the_location(base);
        if now != files {
            files = now;
            unchanged_since = std::time::Instant::now();
        }
    }
    files
}

/// An upgrade: a dataset kept on `SQLite` (the flag off, as a release keeps it) starts
/// with `runtime.params.cayenne_vnext` on, and loads into the object-native metastore as
/// a new dataset does. Its `SQLite` copy is not opened, so every file of it is unchanged;
/// the new table starts empty, and the load recorded for the `SQLite` copy does not mark
/// it loaded, so the runtime loads the source before reporting a ready dataset. Turning
/// the flag off again serves the `SQLite` copy as it was, as a rollback to the release
/// does, and a `file_create` start then recreates the dataset on `SQLite` alone.
#[tokio::test]
async fn an_upgrade_loads_from_the_source_and_leaves_the_sqlite_copy_untouched() {
    let base = tempfile::tempdir().expect("temp dir");
    let name = "before_flag";

    let release = dataset(base.path(), name, "disabled", Mode::File);
    let (accelerator, table) = start(&release).await;
    load(&accelerator, &release, &table, 0..2_000).await;
    accelerator.shutdown().await.expect("shut down");
    drop((accelerator, table));
    let previous_copy = settled_files_outside_the_location(base.path()).await;
    assert!(
        previous_copy
            .keys()
            .any(|path| path.ends_with("cayenne.db"))
            && previous_copy.keys().any(|path| path.ends_with(".vortex")),
        "the SQLite copy has a metastore and data files: {:?}",
        previous_copy.keys().collect::<Vec<_>>()
    );

    let upgraded = dataset(base.path(), name, "enabled", Mode::File);
    let (accelerator, table) = start(&upgraded).await;
    assert_eq!(
        (
            row_count(&table).await,
            marked_loaded(&accelerator, &upgraded).await
        ),
        (0, false),
        "the upgraded table is new in the object-native metastore, empty and not loaded"
    );
    load(&accelerator, &upgraded, &table, 0..2_500).await;
    drop((accelerator, table));
    let after = files_outside_the_location(base.path());
    for (path, contents) in &previous_copy {
        assert!(
            after.get(path) == Some(contents),
            "the upgrade changed or removed '{path}' of the SQLite copy"
        );
    }

    let rolled_back = dataset(base.path(), name, "disabled", Mode::File);
    let (accelerator, table) = start(&rolled_back).await;
    assert_eq!(
        (
            row_count(&table).await,
            marked_loaded(&accelerator, &rolled_back).await
        ),
        (2_000, true),
        "the flag off serves the SQLite copy as the release left it"
    );
    drop((accelerator, table));

    // Recreated on SQLite with both metastores holding the dataset: both copies are
    // dropped, so the new table is empty and unloaded, and the next start finds the
    // dataset on SQLite alone rather than refusing it as one the object-native
    // metastore holds.
    let recreated = dataset(base.path(), name, "disabled", Mode::FileCreate);
    let (accelerator, table) = start(&recreated).await;
    assert_eq!(
        (
            row_count(&table).await,
            marked_loaded(&accelerator, &recreated).await
        ),
        (0, false),
        "file_create on SQLite starts empty and unloaded"
    );
    load(&accelerator, &recreated, &table, 0..1_500).await;
    drop((accelerator, table));
    let (accelerator, table) = start(&rolled_back).await;
    assert_eq!(
        (
            row_count(&table).await,
            marked_loaded(&accelerator, &rolled_back).await
        ),
        (1_500, true),
        "the next start serves the recreated SQLite table"
    );
}

/// A dropped object-native table's source positions do not outlive it: the drop
/// forgets them in the commit that ends the dataset's log, so the next start, which
/// creates the table anew and empty, has no Kafka offsets to resume from and starts the
/// topic from the beginning rather than past messages the empty table never received.
#[tokio::test]
async fn a_new_object_native_table_does_not_resume_from_a_dropped_tables_offsets() {
    use runtime_checkpoint_api::kafka::{KafkaCheckpoint, KafkaOffset};

    let base = tempfile::tempdir().expect("temp dir");
    let name = "orders";
    let flag_on = dataset(base.path(), name, "enabled", Mode::File);

    let (accelerator, table) = start(&flag_on).await;
    load(&accelerator, &flag_on, &table, 0..300).await;
    accelerator
        .sidecar(&flag_on, OpenOption::OpenExisting)
        .await
        .expect("sidecar")
        .kafka_checkpoint_store()
        .expect("kafka store")
        .upsert(&KafkaCheckpoint {
            consumer_group_id: "group".to_string(),
            topic: "orders".to_string(),
            schema_json: "{}".to_string(),
            offsets: vec![KafkaOffset {
                topic: "orders".to_string(),
                partition: 0,
                offset: 299,
            }],
        })
        .await
        .expect("record the offsets");
    let native = Arc::clone(accelerator.native_catalog.get().expect("native catalog"));
    assert!(
        cayenne::MetadataCatalog::drop_table(native.as_ref(), name)
            .await
            .expect("drop the table"),
        "the table existed"
    );
    accelerator.shutdown().await.expect("shut down");
    drop((accelerator, table, native));

    let (accelerator, table) = start(&flag_on).await;
    let resumed = accelerator
        .sidecar(&flag_on, OpenOption::OpenExisting)
        .await
        .expect("sidecar")
        .kafka_checkpoint_store()
        .expect("kafka store")
        .get()
        .await
        .expect("read the offsets")
        .map(|checkpoint| {
            checkpoint
                .offsets
                .into_iter()
                .map(|o| (o.topic, o.partition, o.offset))
                .collect::<Vec<_>>()
        });
    assert_eq!(
        (row_count(&table).await, resumed),
        (0, None),
        "the new table is empty, so its source has no offsets to resume from"
    );
}

/// `name` under `runtime.params.cayenne_vnext: enabled` and an `s3://` state location,
/// with no `cayenne_file_path`, so a new table keeps its data files in the location.
fn placed_dataset(base: &Path, name: &str, mode: Mode) -> TestAccelerationSource {
    in_location(base, name, "enabled", mode)
}

/// `name` under `runtime.params.cayenne_vnext: {flag}` and an `s3://` state location,
/// with no `cayenne_file_path`.
fn in_location(base: &Path, name: &str, flag: &str, mode: Mode) -> TestAccelerationSource {
    let mut app = AppBuilder::new("placement")
        .with_runtime_params(
            [(CAYENNE_VNEXT_PARAM.to_string(), flag.to_string())]
                .into_iter()
                .collect(),
        )
        .build();
    app.runtime.state = Some(RuntimeState {
        location: "s3://bucket/state/".to_string(),
        params: None,
    });
    TestAccelerationSource::new(name)
        .with_app(Arc::new(app))
        .with_acceleration(Acceleration {
            enabled: true,
            engine: Engine::Cayenne,
            mode,
            refresh_mode: Some(RefreshMode::Full),
            params: [
                (
                    "cayenne_metadata_dir".to_string(),
                    base.join("metadata").to_string_lossy().into_owned(),
                ),
                // Rows in data files, so the location holds them as files.
                ("cayenne_inline_max_rows".to_string(), "0".to_string()),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        })
}

/// A fresh accelerator whose object-native catalog is the one in `store`, an in-memory
/// store standing in for the location's bucket.
async fn placed_accelerator(store: &Arc<dyn ObjectStore>) -> Arc<CayenneAccelerator> {
    let catalog = cayenne::metastore::object_native::ObjectNativeCatalog::open_or_create_at(
        Arc::clone(store),
        StorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the catalog")
    .with_data_store(Arc::clone(store));
    cayenne::MetadataCatalog::init(&catalog)
        .await
        .expect("init the catalog");
    let accelerator = Arc::new(CayenneAccelerator::new());
    assert!(
        accelerator.native_catalog.set(Arc::new(catalog)).is_ok(),
        "the location's catalog is the accelerator's"
    );
    accelerator
}

/// The number of data files of `name` in the location.
async fn data_files_in_location(store: &Arc<dyn ObjectStore>, name: &str) -> usize {
    let mut data_files = 0;
    let mut listing = store.list(Some(&StorePath::from("state/cayenne/v1/datasets")));
    while let Some(meta) = futures::StreamExt::next(&mut listing).await {
        let meta = meta.expect("list the location");
        let key = meta.location.as_ref();
        if key.contains(&format!("/{name}-")) && key.contains("/data/") && key.ends_with(".vortex")
        {
            data_files += 1;
        }
    }
    data_files
}

/// A dataset whose data files go to the state location has no local data directory:
/// its start creates none under `.spice/data`, and its rows land in the location.
#[tokio::test]
async fn a_dataset_placed_in_the_state_location_creates_no_local_data_directory() {
    let base = tempfile::tempdir().expect("temp dir");
    let name = format!("placed_{}", uuid::Uuid::now_v7().simple());
    let local_dir = Path::new(&data_accelerator_api::spice_data_base_path()).join(&name);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = placed_dataset(base.path(), &name, Mode::File);

    let (accelerator, table) = start_with(placed_accelerator(&store).await, &source).await;
    load(&accelerator, &source, &table, 0..500).await;
    let created_locally = local_dir.exists();
    if created_locally {
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    assert_eq!(
        (
            row_count(&table).await,
            created_locally,
            data_files_in_location(&store, &name).await > 0
        ),
        (500, false, true),
        "the rows are in the location, and no '{}' is created",
        local_dir.display()
    );
}

/// A `mode: file_create` start of a dataset whose data is in the state location says,
/// at the default log level, that its previous folder is deleted: the line is under
/// the operator-facing target, not the accelerator crate's own, which shows only
/// warnings by default.
#[tokio::test]
async fn a_placed_dataset_dropped_for_file_create_says_so_at_the_default_level() {
    let base = tempfile::tempdir().expect("temp dir");
    let name = format!("placed_{}", uuid::Uuid::now_v7().simple());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    let source = placed_dataset(base.path(), &name, Mode::File);
    let (accelerator, table) = start_with(placed_accelerator(&store).await, &source).await;
    load(&accelerator, &source, &table, 0..100).await;
    drop((accelerator, table));

    let logs = crate::tests::capture_logs();
    let recreate = placed_dataset(base.path(), &name, Mode::FileCreate);
    let (_accelerator, table) = start_with(placed_accelerator(&store).await, &recreate).await;
    assert_eq!(row_count(&table).await, 0, "file_create starts empty");
    assert_eq!(
        logs.occurrences_of(&format!(
            "spiced::acceleration::cayenne: Dataset '{name}' (cayenne) dropped its acceleration for `mode: file_create`"
        )),
        1,
        "the drop is reported once, under the operator-facing target"
    );
}

/// The other direction of the `cayenne-vnext` sequence: created in the object-native
/// metastore with the flag on, explicitly recreated on `SQLite` with the flag off,
/// then moved back by a `file_create` start with the flag on. A flag change alone is
/// refused; each explicit move starts empty and unloaded instead of serving a stale
/// copy from the other metastore.
#[tokio::test]
async fn a_file_create_move_back_to_the_object_native_metastore_starts_empty() {
    let base = tempfile::tempdir().expect("temp dir");
    let name = "after_flag";

    let flag_on = dataset(base.path(), name, "enabled", Mode::File);
    let (accelerator, table) = start(&flag_on).await;
    load(&accelerator, &flag_on, &table, 0..3_000).await;
    drop((accelerator, table));

    let flag_off = dataset(base.path(), name, "disabled", Mode::File);
    assert_native_move_refused(&flag_off).await;
    let flag_off = dataset(base.path(), name, "disabled", Mode::FileCreate);
    let (accelerator, table) = start(&flag_off).await;
    assert_eq!(
        (
            row_count(&table).await,
            marked_loaded(&accelerator, &flag_off).await
        ),
        (0, false),
        "file_create moves to SQLite empty and unloaded"
    );
    load(&accelerator, &flag_off, &table, 0..2_900).await;
    drop((accelerator, table));

    let moved_back = dataset(base.path(), name, "enabled", Mode::FileCreate);
    let (accelerator, table) = start(&moved_back).await;
    assert_eq!(
        (
            row_count(&table).await,
            marked_loaded(&accelerator, &moved_back).await
        ),
        (0, false),
        "file_create starts empty and unloaded, not from the older object-native copy"
    );
}

/// The same move back with the older object-native copy's data in the state location,
/// which a local directory removal does not reach: `file_create` must not serve its
/// rows, which missed every change made while the flag was off.
#[tokio::test]
async fn a_file_create_move_back_does_not_serve_the_older_copy_in_the_location() {
    let base = tempfile::tempdir().expect("temp dir");
    let name = format!("moved_{}", uuid::Uuid::now_v7().simple());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    let flag_on = in_location(base.path(), &name, "enabled", Mode::File);
    let (accelerator, table) = start_with(placed_accelerator(&store).await, &flag_on).await;
    load(&accelerator, &flag_on, &table, 0..3_000).await;
    drop((accelerator, table));

    // A flag change alone is refused while the object-native catalog holds the table,
    // so the move to SQLite is an explicit `file_create`.
    let flag_off = in_location(base.path(), &name, "disabled", Mode::FileCreate);
    let (accelerator, table) = start_with(placed_accelerator(&store).await, &flag_off).await;
    load(&accelerator, &flag_off, &table, 0..2_900).await;
    drop((accelerator, table));

    let moved_back = in_location(base.path(), &name, "enabled", Mode::FileCreate);
    let (accelerator, table) = start_with(placed_accelerator(&store).await, &moved_back).await;
    let served = row_count(&table).await;
    let loaded = marked_loaded(&accelerator, &moved_back).await;
    let local_dir = Path::new(&data_accelerator_api::spice_data_base_path()).join(&name);
    let _ = std::fs::remove_dir_all(&local_dir);
    assert_eq!(
        (served, loaded),
        (0, false),
        "file_create starts empty and unloaded, not from the older copy in the location"
    );
}

async fn cluster_rows(table: &Arc<dyn TableProvider>) -> Vec<(i64, i64)> {
    use arrow::array::Array;
    let ctx = SessionContext::new();
    let plan = table
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("scan");
    let batches = collect(plan, ctx.task_ctx()).await.expect("rows");
    let mut rows = Vec::new();
    for batch in batches {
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
        assert_eq!(ids.null_count(), 0);
        assert_eq!(values.null_count(), 0);
        rows.extend((0..batch.num_rows()).map(|row| (ids.value(row), values.value(row))));
    }
    rows.sort_unstable();
    rows
}

fn cluster_source(base: &Path, mode: Mode, refresh_mode: RefreshMode) -> TestAccelerationSource {
    let mut source = placed_dataset(base, "cluster_orders", mode);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.refresh_mode = Some(refresh_mode);
    acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
        name: "id".into(),
        expression: "id".into(),
    }];
    source.set_acceleration(acceleration);
    source
}

async fn cluster_accelerator(
    store: &Arc<dyn ObjectStore>,
    role: runtime_component::ClusterRole,
    identity: &'static str,
) -> Arc<CayenneAccelerator> {
    use cayenne::metastore::object_native::ObjectNativeCatalog;
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(store),
        StorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
        crate::metastore::native_catalog_config(Some(&role), Some(identity)),
    )
    .await
    .expect("cluster catalog")
    .with_data_store(Arc::clone(store));
    let accelerator = Arc::new(CayenneAccelerator::from_runtime_config(
        &data_accelerator_api::CayenneRuntimeConfig {
            cluster_role: Some(role),
            ..Default::default()
        },
    ));
    assert!(
        accelerator.native_catalog.set(Arc::new(catalog)).is_ok(),
        "catalog installed once"
    );
    accelerator
}

/// Drive the runtime registry, including expression parsing and accelerator creation.
async fn create_cluster_append_table(
    accelerator: Arc<CayenneAccelerator>,
    source: &TestAccelerationSource,
    constraints: Option<&datafusion::common::Constraints>,
) -> Result<Arc<dyn TableProvider>, data_accelerator_api::Error> {
    let registry = AcceleratorEngineRegistry::new();
    registry
        .register_accelerator_engine(
            Engine::Cayenne,
            Arc::clone(&accelerator) as Arc<dyn DataAccelerator>,
        )
        .await;
    accelerator.init(source).await.expect("init");
    let ctx = SessionContext::new();
    runtime_datafusion::udf::register_core_scalar_udfs(&ctx);
    registry
        .create_accelerator_table(
            TableReference::bare(source.name().to_string()),
            schema(),
            constraints,
            source.acceleration().expect("acceleration"),
            source.secrets(),
            Some(source),
            Arc::new(ctx),
        )
        .await
}

#[test]
fn cluster_movable_key_append_error_text() {
    // Exact wording approved in refuse-spec.md / Enhancement #16979.
    assert_eq!(
        crate::cluster_movable_key_refusal("orders", "region", "id, tenant", "id"),
        "Failed to load dataset 'orders' (cayenne): partition column 'region' is not part of `primary_key` (id, tenant), so in a Spice cluster a row whose 'region' changes would move to a partition another executor writes. Add 'region' to `primary_key`, or partition by an expression of the primary key columns, for example `bucket(4, id)`. See: https://spiceai.org/docs/features/data-acceleration/constraints"
    );
}

#[tokio::test]
async fn cluster_movable_key_append_is_refused_on_executor_and_scheduler() {
    use datafusion::common::{Constraint, Constraints};
    use runtime_component::ClusterRole;
    // The key is declared as `primary_key`, or only by the source (for
    // example a `DynamoDB` partition key on `id`, column 0), which the table infers.
    let source_key = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
    for role in [ClusterRole::Executor, ClusterRole::Scheduler] {
        for key_from_source in [false, true] {
            let base = tempfile::tempdir().expect("directory");
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut source = cluster_source(base.path(), Mode::File, RefreshMode::Append);
            let mut acceleration = source.acceleration().expect("acceleration").clone();
            acceleration.primary_key =
                (!key_from_source).then(|| ColumnReference::new(vec!["id".into()]));
            acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
                name: "value_partition".into(),
                expression: "v".into(),
            }];
            source.set_acceleration(acceleration);
            let accelerator = cluster_accelerator(&store, role.clone(), "refused-append").await;
            let error = create_cluster_append_table(
                accelerator,
                &source,
                key_from_source.then_some(&source_key),
            )
            .await
            .expect_err("movable-key cluster append must refuse table creation");
            assert!(
                !error.is_retriable(),
                "{role:?} key_from_source={key_from_source}: configuration refusal must not retry"
            );
            let expected = crate::cluster_movable_key_refusal("cluster_orders", "v", "id", "id");
            // Registry adds context; the structured Cayenne error remains in its source chain.
            let mut cause: &(dyn std::error::Error + 'static) = &error;
            while let Some(source) = cause.source() {
                cause = source;
            }
            assert!(
                matches!(
                    cause.downcast_ref::<crate::Error>(),
                    Some(crate::Error::ClusterMovableKeyAppend { .. })
                ),
                "{role:?} key_from_source={key_from_source}: {error}"
            );
            assert_eq!(cause.to_string(), expected);
        }
    }
}

#[tokio::test]
async fn cluster_movable_key_append_unaffected_configurations_load() {
    use runtime_component::ClusterRole;
    for role in [ClusterRole::Executor, ClusterRole::Scheduler] {
        for case in [
            "full",
            "changes",
            "no-key",
            "key-expression",
            "source-key-expression",
            "composite-key",
            "single",
            "sqlite",
        ] {
            let base = tempfile::tempdir().expect("directory");
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut source = if case == "sqlite" {
                dataset(base.path(), "cluster_orders", "disabled", Mode::File)
            } else {
                cluster_source(base.path(), Mode::File, RefreshMode::Append)
            };
            let mut acceleration = source.acceleration().expect("acceleration").clone();
            acceleration.refresh_mode = Some(match case {
                "full" => RefreshMode::Full,
                "changes" => RefreshMode::Changes,
                _ => RefreshMode::Append,
            });
            acceleration.primary_key = match case {
                "no-key" | "source-key-expression" => None,
                "composite-key" => Some(ColumnReference::new(vec!["id".into(), "v".into()])),
                _ => Some(ColumnReference::new(vec!["id".into()])),
            };
            acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
                name: "value_partition".into(),
                expression: if matches!(case, "key-expression" | "source-key-expression") {
                    "bucket(2, id)"
                } else {
                    "v"
                }
                .into(),
            }];
            source.set_acceleration(acceleration);
            let accelerator = if case == "single" {
                placed_accelerator(&store).await
            } else if case == "sqlite" {
                Arc::new(CayenneAccelerator::from_runtime_config(
                    &data_accelerator_api::CayenneRuntimeConfig {
                        cluster_role: Some(role.clone()),
                        ..Default::default()
                    },
                ))
            } else {
                cluster_accelerator(&store, role.clone(), "accepted-append").await
            };
            // The source declares `id` (column 0) its primary key.
            let source_key = datafusion::common::Constraints::new_unverified(vec![
                datafusion::common::Constraint::PrimaryKey(vec![0]),
            ]);
            let table = create_cluster_append_table(
                Arc::clone(&accelerator),
                &source,
                (case == "source-key-expression").then_some(&source_key),
            )
            .await
            .unwrap_or_else(|error| panic!("{role:?} {case}: {error}"));
            assert_eq!(
                table.schema().fields(),
                schema().fields(),
                "{role:?} {case}"
            );
            assert_eq!(row_count(&table).await, 0, "{role:?} {case}");
            accelerator.release_writer_leases().await;
        }
    }
}

async fn assign_ids(
    accelerator: &CayenneAccelerator,
    source: &TestAccelerationSource,
    table: &Arc<dyn TableProvider>,
    ids: &[i64],
) {
    let assignments = ids
        .iter()
        .map(|id| datafusion::prelude::col("id").eq(datafusion::prelude::lit(id.to_string())))
        .collect::<Vec<_>>();
    accelerator
        .hold_partitions(source, &assignments)
        .await
        .expect("hold assigned partitions");
    spice_table::find_concrete::<runtime_table_partition::provider::PartitionTableProvider>(
        table.as_ref(),
        spice_table::LayerWalk::Write,
    )
    .expect("partitioned executor")
    .reload_partitions()
    .await
    .expect("open assigned partitions");
}

#[tokio::test]
async fn cluster_full_and_append_use_partition_logs_and_refuse_nonheld_sql_writes() {
    use cayenne::metastore::object_native::LogShape;
    use runtime_component::ClusterRole;
    for mode in [RefreshMode::Full, RefreshMode::Append] {
        let base = tempfile::tempdir().expect("directory");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let source = cluster_source(base.path(), Mode::File, mode);
        let first = cluster_accelerator(&store, ClusterRole::Executor, "executor-a").await;
        let (_, table) = start_with(Arc::clone(&first), &source).await;
        let native = first.native_catalog.get().expect("native catalog");
        native
            .ensure_log_shape("cluster_orders", LogShape::Partition)
            .await
            .expect("partition-log shape");
        assert!(
            first.writer_role(&source).await.is_none(),
            "partition leases decide writers"
        );
        assert_eq!(
            first.shared_location_id(&source).await.expect("location"),
            None
        );
        assign_ids(&first, &source, &table, &[1, 2]).await;
        load(&first, &source, &table, 1..3).await;
        assert_eq!(cluster_rows(&table).await, vec![(1, 10), (2, 20)]);
        assign_ids(&first, &source, &table, &[1]).await;
        assert_eq!(row_count(&table).await, 1);
        let ctx = SessionContext::new();
        ctx.register_table("orders", Arc::clone(&table))
            .expect("register SQL target");
        for sql in [
            "INSERT INTO orders VALUES (2, 99)",
            "INSERT INTO orders VALUES (1, 99), (2, 99)",
            "UPDATE orders SET v = 99 WHERE id = 2",
            "DELETE FROM orders WHERE id = 2",
            "UPDATE orders SET id = 2 WHERE id = 1",
            "UPDATE orders SET v = 99",
            "DELETE FROM orders",
        ] {
            let result = async { ctx.sql(sql).await?.collect().await }.await;
            let message = result
                .expect_err("SQL must refuse a partition this executor does not hold")
                .to_string();
            assert!(
                message.contains("Dataset 'cluster_orders'"),
                "{sql}: {message}"
            );
            assert!(
                message.contains("partition id='v1.i64.v32' is not assigned to this executor"),
                "{sql}: {message}"
            );
        }
        assert_eq!(cluster_rows(&table).await, vec![(1, 10)]);
        // Holding both partitions, an UPDATE that would move a row between them is
        // refused too: UPDATE rewrites rows within their partition.
        assign_ids(&first, &source, &table, &[1, 2]).await;
        assert_eq!(cluster_rows(&table).await, vec![(1, 10), (2, 20)]);
        for sql in [
            "UPDATE orders SET id = 2 WHERE id = 1",
            "UPDATE orders SET id = id + 1 WHERE id = 1",
        ] {
            let message = async { ctx.sql(sql).await?.collect().await }
                .await
                .expect_err("an UPDATE must not move a row to another partition")
                .to_string();
            assert!(
                message.contains(
                    "Dataset 'cluster_orders' (cayenne) cannot run an UPDATE that changes 'id', because its rows would move to another partition."
                ),
                "{sql}: {message}"
            );
        }
        let updated = async {
            ctx.sql("UPDATE orders SET v = 11 WHERE id = 1")
                .await?
                .collect()
                .await
        }
        .await
        .expect("an UPDATE within a held partition");
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&updated)
                .expect("format")
                .to_string(),
            "+-------+\n| count |\n+-------+\n| 1     |\n+-------+"
        );
        assert_eq!(cluster_rows(&table).await, vec![(1, 11), (2, 20)]);
        first.release_writer_leases().await;
    }
}

#[tokio::test]
async fn cluster_changes_keeps_one_dataset_log_and_one_writer() {
    use cayenne::metastore::object_native::LogShape;
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Changes);
    let first = cluster_accelerator(&store, ClusterRole::Executor, "changes-a").await;
    let (_, first_table) = start_with(Arc::clone(&first), &source).await;
    let second = cluster_accelerator(&store, ClusterRole::Executor, "changes-b").await;
    let (_, second_table) = start_with(Arc::clone(&second), &source).await;
    first
        .native_catalog
        .get()
        .expect("catalog")
        .ensure_log_shape("cluster_orders", LogShape::Dataset)
        .await
        .expect("one dataset log");
    assert!(
        *first
            .writer_role(&source)
            .await
            .expect("writer role")
            .writes
            .borrow()
    );
    assert!(
        !*second
            .writer_role(&source)
            .await
            .expect("replica role")
            .writes
            .borrow()
    );
    assert!(!first.partitions_on_executor(&source));
    assert_eq!(
        first.shared_location_id(&source).await.expect("location"),
        second.shared_location_id(&source).await.expect("location")
    );
    assert_eq!(row_count(&first_table).await, 0);
    assert_eq!(row_count(&second_table).await, 0);
    first.release_writer_leases().await;
    second.release_writer_leases().await;
}

#[tokio::test]
async fn cluster_scheduler_opens_read_only_and_never_writes_the_location() {
    use object_store::ObjectStoreExt;
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let counted = Arc::new(object_store_sim::crash::CrashStore::new(Arc::new(
        InMemory::new(),
    )));
    let faults = Arc::new(object_store_sim::fault::FaultStore::new(
        Arc::clone(&counted) as Arc<dyn ObjectStore>,
    ));
    let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Full);
    let seed = cluster_accelerator(&store, ClusterRole::Executor, "scheduler-seed").await;
    let (_, seed_table) = start_with(Arc::clone(&seed), &source).await;
    assign_ids(&seed, &source, &seed_table, &[1]).await;
    load(&seed, &source, &seed_table, 1..2).await;
    seed.release_writer_leases().await;
    drop((seed_table, seed));
    faults.set_clock_back(std::time::Duration::from_hours(2));
    store
        .put(
            &StorePath::from("state/cayenne/v1/datasets/abandoned/head"),
            object_store::PutPayload::new(),
        )
        .await
        .expect("old orphan log");
    faults.set_clock_back(std::time::Duration::ZERO);
    let before = counted.writes();
    let before_requests = faults.log().len();
    let source = cluster_source(base.path(), Mode::FileCreate, RefreshMode::Full);
    let scheduler = cluster_accelerator(&store, ClusterRole::Scheduler, "scheduler").await;
    let (_, table) = start_with(Arc::clone(&scheduler), &source).await;
    assert!(
        table
            .downcast_ref::<datafusion::datasource::empty::EmptyTable>()
            .is_some()
    );
    let sidecar = scheduler
        .sidecar(&source, OpenOption::CreateIfNotExists)
        .await
        .expect("read-only sidecar");
    let error = sidecar
        .dataset_checkpointer(SnapshotBehavior::Disabled)
        .await
        .expect("checkpointer")
        .checkpoint(&schema(), None)
        .await
        .expect_err("scheduler checkpoints are read-only");
    assert!(
        error
            .to_string()
            .contains("Dataset 'cluster_orders' (cayenne) is read-only on this cluster scheduler"),
        "{error}"
    );
    assert_eq!(
        scheduler
            .shared_location_id(&source)
            .await
            .expect("location"),
        None
    );
    assert!(scheduler.writer_role(&source).await.is_none());
    assert_eq!(
        counted.writes(),
        before,
        "scheduler must issue zero store writes"
    );
    let partition_requests = faults
        .log()
        .into_iter()
        .skip(before_requests)
        .filter(|request| request.path.as_ref().contains("/partitions/"))
        .map(|request| (request.op, request.path))
        .collect::<Vec<_>>();
    assert_eq!(
        partition_requests,
        vec![],
        "scheduler must not open partition logs"
    );
}

#[tokio::test]
async fn cluster_file_create_recreates_only_the_first_held_partitions() {
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Full);
    let first = cluster_accelerator(&store, ClusterRole::Executor, "create-a").await;
    let (_, table) = start_with(Arc::clone(&first), &source).await;
    assign_ids(&first, &source, &table, &[1, 2]).await;
    load(&first, &source, &table, 1..3).await;
    let log = first
        .native_catalog
        .get()
        .expect("catalog")
        .dataset_log("cluster_orders");
    first.release_writer_leases().await;
    drop((table, first));
    let recreate = cluster_source(base.path(), Mode::FileCreate, RefreshMode::Full);
    let second = cluster_accelerator(&store, ClusterRole::Executor, "create-b").await;
    let (_, table) = start_with(Arc::clone(&second), &recreate).await;
    assign_ids(&second, &recreate, &table, &[1]).await;
    assert_eq!(
        row_count(&table).await,
        0,
        "the first held partition is recreated"
    );
    assert_eq!(
        second
            .native_catalog
            .get()
            .expect("catalog")
            .dataset_log("cluster_orders"),
        log,
        "shared dataset log survives file_create"
    );
    assign_ids(&second, &recreate, &table, &[1, 2]).await;
    assert_eq!(
        row_count(&table).await,
        1,
        "a partition gained after the first hold keeps its rows"
    );
    assert_eq!(cluster_rows(&table).await, vec![(2, 20)]);
    assign_ids(&second, &recreate, &table, &[1, 2]).await;
    assert_eq!(
        row_count(&table).await,
        1,
        "repeated assignments do not recreate again"
    );
    second.release_writer_leases().await;
}

#[tokio::test]
async fn cluster_two_executors_checkpoint_their_own_partitions() {
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Full);
    let first = cluster_accelerator(&store, ClusterRole::Executor, "checkpoint-a").await;
    let (_, first_table) = start_with(Arc::clone(&first), &source).await;
    assign_ids(&first, &source, &first_table, &[1]).await;
    load(&first, &source, &first_table, 1..2).await;
    let second = cluster_accelerator(&store, ClusterRole::Executor, "checkpoint-b").await;
    let (_, second_table) = start_with(Arc::clone(&second), &source).await;
    assign_ids(&second, &source, &second_table, &[2]).await;
    load(&second, &source, &second_table, 2..3).await;
    assert_eq!(cluster_rows(&first_table).await, vec![(1, 10)]);
    assert_eq!(cluster_rows(&second_table).await, vec![(2, 20)]);
    assert!(marked_loaded(&first, &source).await);
    assert!(marked_loaded(&second, &source).await);
    first.release_writer_leases().await;
    second.release_writer_leases().await;
}

struct AssignmentCheckpoint {
    inner: Arc<dyn runtime_acceleration::dataset_checkpoint::DatasetCheckpointer>,
    first: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    finished: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl runtime_acceleration::dataset_checkpoint::DatasetCheckpointer for AssignmentCheckpoint {
    async fn exists(&self) -> bool {
        self.inner.exists().await
    }
    async fn checkpoint(
        &self,
        schema: &SchemaRef,
        sql: Option<&str>,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        let first = self.first.swap(false, std::sync::atomic::Ordering::AcqRel);
        if first {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.checkpoint(schema, sql).await?;
        if first {
            self.finished.notify_one();
        }
        Ok(())
    }
    async fn get_schema(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<SchemaRef>> {
        self.inner.get_schema().await
    }
    async fn last_checkpoint_time(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<std::time::SystemTime>> {
        self.inner.last_checkpoint_time().await
    }
    async fn get_refresh_sql(
        &self,
    ) -> runtime_acceleration::dataset_checkpoint::Result<Option<String>> {
        self.inner.get_refresh_sql().await
    }
    async fn set_schema(
        &self,
        schema: &SchemaRef,
    ) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        self.inner.set_schema(schema).await
    }
    async fn delete(&self) -> runtime_acceleration::dataset_checkpoint::Result<()> {
        self.inner.delete().await
    }
}

#[tokio::test]
async fn cluster_assignment_waits_for_the_previous_refresh_checkpoint() {
    use datafusion::prelude::{col, lit};
    use runtime_component::ClusterRole;
    use runtime_table::accelerated::refresh::{Refresh, RefreshSQL, RefreshSQLColumns};
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Full);
    let accelerator =
        cluster_accelerator(&store, ClusterRole::Executor, "checkpoint-handoff").await;
    let (_, storage) = start_with(Arc::clone(&accelerator), &source).await;
    assign_ids(&accelerator, &source, &storage, &[1]).await;
    let checkpoint = Arc::new(AssignmentCheckpoint {
        inner: accelerator
            .sidecar(&source, OpenOption::CreateIfNotExists)
            .await
            .expect("sidecar")
            .dataset_checkpointer(SnapshotBehavior::Disabled)
            .await
            .expect("checkpointer"),
        first: std::sync::atomic::AtomicBool::new(true),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        finished: tokio::sync::Notify::new(),
    });
    let rows = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
    )
    .expect("source rows");
    let read: Arc<dyn TableProvider> = Arc::new(
        datafusion::datasource::MemTable::try_new(schema(), vec![vec![rows]]).expect("source"),
    );
    let mut sql = RefreshSQL::new(source.name().clone(), RefreshSQLColumns::All, vec![], None);
    sql.set_partition_filters(Some(vec![col("id").eq(lit("1"))]));
    let mut builder = runtime_table::accelerated::AcceleratedTable::builder(
        runtime_status::RuntimeStatus::new(),
        source.name().clone(),
        Arc::new(runtime_table::federated::FederatedTable::new_unchecked(
            read,
        )),
        "mem_table".into(),
        Arc::clone(&storage),
        Refresh::new(RefreshMode::Full).refresh_sql(sql),
        tokio::runtime::Handle::current(),
    );
    builder.checkpointer(Arc::clone(&checkpoint)
        as Arc<dyn runtime_acceleration::dataset_checkpoint::DatasetCheckpointer>);
    let callback_entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered = Arc::clone(&callback_entered);
    let engine = Arc::clone(&accelerator);
    let assigned_source = source.clone();
    let target = Arc::clone(&storage);
    builder.partition_assignment(Arc::new(move |partitions| {
        entered.store(true, std::sync::atomic::Ordering::Release);
        let engine = Arc::clone(&engine);
        let source = assigned_source.clone();
        let target = Arc::clone(&target);
        Box::pin(async move {
            use runtime_table_partition::provider::PartitionTableProvider;
            engine
                .hold_partitions(&source, &partitions)
                .await
                .map_err(datafusion::error::DataFusionError::External)?;
            let partitioned = spice_table::find_concrete::<PartitionTableProvider>(
                target.as_ref(),
                spice_table::LayerWalk::Write,
            )
            .expect("partitioned target");
            partitioned
                .reload_partitions()
                .await
                .map_err(|source| datafusion::error::DataFusionError::External(Box::new(source)))?;
            Ok(())
        })
    }));
    let table = builder.build().await.expect("accelerated table");
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        checkpoint.entered.notified(),
    )
    .await
    .expect("first refresh reached checkpoint");
    assert_eq!(cluster_rows(&storage).await, vec![(1, 10)]);
    let mut update = Box::pin(table.update_partition_filters(Some(vec![col("id").eq(lit("2"))])));
    let mut completed = match futures::poll!(update.as_mut()) {
        std::task::Poll::Ready(result) => Some(result),
        std::task::Poll::Pending => None,
    };
    let entered_before_checkpoint = callback_entered.load(std::sync::atomic::Ordering::Acquire);
    if entered_before_checkpoint {
        if let Some(result) = completed.take() {
            result.expect("update");
        } else {
            tokio::time::timeout(std::time::Duration::from_secs(30), update.as_mut())
                .await
                .expect("assignment completed before checkpoint control")
                .expect("update");
        }
    }
    checkpoint.release.notify_one();
    if !entered_before_checkpoint {
        tokio::time::timeout(std::time::Duration::from_secs(30), update.as_mut())
            .await
            .expect("assignment resumed after checkpoint")
            .expect("update");
    }
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        checkpoint.finished.notified(),
    )
    .await
    .expect("first checkpoint completed");
    let loaded = marked_loaded(&accelerator, &source).await;
    let rows = cluster_rows(&storage).await;
    eprintln!(
        "assignment entered before checkpoint: {entered_before_checkpoint}; newly assigned id=2 marked loaded: {loaded}; stored rows: {rows:?}"
    );
    assert_eq!(
        (entered_before_checkpoint, loaded, rows),
        (false, false, vec![]),
        "an old refresh must not mark a newly assigned empty partition loaded"
    );
    let completion = table.refresher().refresh_completion().expect("completion");
    let waiter = completion.next();
    table
        .trigger_refresh(None)
        .await
        .expect("load new assignment");
    tokio::time::timeout(std::time::Duration::from_secs(30), waiter.wait())
        .await
        .expect("new refresh completes");
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !marked_loaded(&accelerator, &source).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("new assignment checkpoint");
    assert_eq!(cluster_rows(&storage).await, vec![(2, 20)]);
    accelerator.release_writer_leases().await;
}

/// [`cluster_accelerator`] with a writer lease short enough that a renewal
/// comes every 200ms.
async fn cluster_accelerator_short_lease(
    store: &Arc<dyn ObjectStore>,
    identity: &'static str,
) -> Arc<CayenneAccelerator> {
    use cayenne::metastore::object_native::{Access, LeaseSettings, ObjectNativeCatalog};
    let role = runtime_component::ClusterRole::Executor;
    let mut config = crate::metastore::native_catalog_config(Some(&role), Some(identity));
    config.access = Access::Leased(LeaseSettings {
        duration: std::time::Duration::from_millis(600),
        identity: Some(identity),
    });
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(store),
        StorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
        config,
    )
    .await
    .expect("cluster catalog")
    .with_data_store(Arc::clone(store));
    let accelerator = Arc::new(CayenneAccelerator::from_runtime_config(
        &data_accelerator_api::CayenneRuntimeConfig {
            cluster_role: Some(role),
            ..Default::default()
        },
    ));
    assert!(
        accelerator.native_catalog.set(Arc::new(catalog)).is_ok(),
        "catalog installed once"
    );
    accelerator
}

/// An executor assigned a partition whose takeover fails once still takes the
/// assignment: holding it is not an error (at startup that would fail the
/// dataset), the partition it lost leaves its table and the one it gained is
/// served at once from what its previous writer committed, and its unit takes
/// it over at its next renewal, so the reload the assignment owes succeeds
/// without another assignment.
#[tokio::test]
async fn cluster_assignment_whose_takeover_fails_once_is_held_and_loaded_at_renewal() {
    use datafusion::prelude::{col, lit};
    use object_store_sim::{Op, fault::Fault, fault::FaultStore};
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faults = Arc::new(FaultStore::new(Arc::clone(&store)));
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Full);
    let a =
        cluster_accelerator_short_lease(&(Arc::clone(&faults) as Arc<dyn ObjectStore>), "a").await;
    let (_, a_table) = start_with(Arc::clone(&a), &source).await;
    assign_ids(&a, &source, &a_table, &[1]).await;
    load(&a, &source, &a_table, 1..2).await;
    let b = cluster_accelerator_short_lease(&store, "b").await;
    let (_, b_table) = start_with(Arc::clone(&b), &source).await;
    assign_ids(&b, &source, &b_table, &[2]).await;
    load(&b, &source, &b_table, 2..3).await;
    assert_eq!(cluster_rows(&a_table).await, vec![(1, 10)]);

    // A is assigned 2 instead of 1, and its first two conditional writes of
    // 2's head fail: the takeover when A opens 2's log, and the one the hold
    // tries next. Only a renewal of 2's lease takes it over.
    let key = runtime_table_partition::creator::filename::encode_key(
        &datafusion::common::ScalarValue::Int64(Some(2)),
    )
    .expect("partition key");
    let head = b
        .native_catalog
        .get()
        .expect("catalog")
        .partition_log("cluster_orders", std::slice::from_ref(&key))
        .expect("partition 2's log")
        .join("head");
    for _ in 0..2 {
        let head = head.clone();
        faults.arm(Op::Cas, move |path| path == &head, Fault::Fail);
    }
    a.hold_partitions(&source, &[col("id").eq(lit("2"))])
        .await
        .expect("an assignment whose takeover fails is held, and retried at renewal");
    let writes = a
        .native_catalog
        .get()
        .expect("catalog")
        .partition_writer_watch("cluster_orders", std::slice::from_ref(&key))
        .expect("A opened partition 2's log");
    assert!(!*writes.borrow(), "the takeover has not finished yet");
    spice_table::find_concrete::<runtime_table_partition::provider::PartitionTableProvider>(
        a_table.as_ref(),
        spice_table::LayerWalk::Write,
    )
    .expect("partitioned executor")
    .reload_partitions()
    .await
    .expect("open the assigned partitions");
    assert_eq!(
        cluster_rows(&a_table).await,
        vec![(2, 20)],
        "A serves exactly its new assignment, from what B committed"
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut writes = writes;
        while !*writes.borrow() {
            writes.changed().await.expect("writer watch");
        }
    })
    .await
    .expect("A takes partition 2 over at a renewal, with no new assignment");
    // The table opens partition 2 again once A writes it; the reload the
    // assignment owes is retried until then, as the refresh retries it.
    let reload = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Int64Array::from(vec![21])),
        ],
    )
    .expect("batch");
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let ctx = SessionContext::new();
            let input = MemorySourceConfig::try_new_exec(&[vec![reload.clone()]], schema(), None)
                .expect("input");
            let written = async {
                let plan = a_table
                    .insert_into(&ctx.state(), input, InsertOp::Overwrite)
                    .await?;
                collect(plan, ctx.task_ctx()).await
            }
            .await;
            match written {
                Ok(_) => break,
                Err(error) => {
                    assert!(
                        error
                            .to_string()
                            .contains("accepts no change from this table"),
                        "{error}"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            }
        }
    })
    .await
    .expect("A's reload of partition 2 is accepted once A writes it");
    assert_eq!(cluster_rows(&a_table).await, vec![(2, 21)]);
    a.release_writer_leases().await;
    b.release_writer_leases().await;
}

/// regression test: the hold an executor makes at startup before it has an
/// assignment holds nothing, and is not its first hold for `file_create`: the
/// partitions of its first assignment are recreated.
#[tokio::test]
async fn cluster_file_create_after_an_empty_startup_hold_recreates_the_first_assignment() {
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Full);
    let first = cluster_accelerator(&store, ClusterRole::Executor, "empty-a").await;
    let (_, table) = start_with(Arc::clone(&first), &source).await;
    assign_ids(&first, &source, &table, &[1, 2]).await;
    load(&first, &source, &table, 1..3).await;
    first.release_writer_leases().await;
    drop((table, first));
    let recreate = cluster_source(base.path(), Mode::FileCreate, RefreshMode::Full);
    let second = cluster_accelerator(&store, ClusterRole::Executor, "empty-b").await;
    let (_, table) = start_with(Arc::clone(&second), &recreate).await;
    assign_ids(&second, &recreate, &table, &[]).await;
    assign_ids(&second, &recreate, &table, &[1]).await;
    assert_eq!(
        row_count(&table).await,
        0,
        "the first assignment's partition is recreated"
    );
    second.release_writer_leases().await;
}

/// A cluster dataset with no `partition_by`, whose acceleration is one shared
/// dataset log, in `mode`, refreshed by `append`.
fn shared_log_source(base: &Path, mode: Mode) -> TestAccelerationSource {
    let mut source = placed_dataset(base, "cluster_orders", mode);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.refresh_mode = Some(RefreshMode::Append);
    source.set_acceleration(acceleration);
    source
}

/// The load state the runtime keeps for `source` beside its rows: whether the
/// dataset checkpoint marks it loaded, its append cursor, and the source
/// positions of a change stream (Kafka offsets here).
async fn load_state(
    accelerator: &CayenneAccelerator,
    source: &TestAccelerationSource,
) -> (bool, Option<String>, Vec<(String, i32, i64)>) {
    let sidecar = accelerator
        .sidecar(source, OpenOption::OpenExisting)
        .await
        .expect("sidecar");
    let cursor = sidecar
        .blob_checkpoint_store(runtime_checkpoint_api::APPEND_CURSOR_TABLE)
        .expect("append cursor store")
        .get()
        .await
        .expect("append cursor")
        .map(|cursor| cursor.data);
    let offsets = sidecar
        .kafka_checkpoint_store()
        .expect("offsets store")
        .get()
        .await
        .expect("offsets")
        .map(|checkpoint| {
            checkpoint
                .offsets
                .into_iter()
                .map(|offset| (offset.topic, offset.partition, offset.offset))
                .collect()
        })
        .unwrap_or_default();
    (marked_loaded(accelerator, source).await, cursor, offsets)
}

/// Load ids `ids` into a shared dataset log and record the load state a runtime
/// leaves beside it: the checkpoint, an append cursor and source positions.
async fn load_with_state(
    accelerator: &CayenneAccelerator,
    source: &TestAccelerationSource,
    table: &Arc<dyn TableProvider>,
    ids: std::ops::Range<i64>,
) {
    load(accelerator, source, table, ids).await;
    let sidecar = accelerator
        .sidecar(source, OpenOption::CreateIfNotExists)
        .await
        .expect("sidecar");
    sidecar
        .blob_checkpoint_store(runtime_checkpoint_api::APPEND_CURSOR_TABLE)
        .expect("append cursor store")
        .upsert("appended-through-2")
        .await
        .expect("record the append cursor");
    sidecar
        .kafka_checkpoint_store()
        .expect("offsets store")
        .upsert(&runtime_checkpoint_api::kafka::KafkaCheckpoint {
            consumer_group_id: "orders".to_string(),
            topic: "orders".to_string(),
            schema_json: String::new(),
            offsets: vec![runtime_checkpoint_api::kafka::KafkaOffset {
                topic: "orders".to_string(),
                partition: 0,
                offset: 7,
            }],
        })
        .await
        .expect("record the source positions");
}

fn writes(accelerator: &CayenneAccelerator, name: &str) -> Option<bool> {
    accelerator
        .native_catalog
        .get()
        .and_then(|catalog| catalog.writer_watch(name))
        .map(|watch| *watch.borrow())
}

/// regression test: `mode: file_create` on the executor that writes a cluster
/// dataset's one shared dataset log empties it and forgets its load state (the
/// checkpoint, the append cursor and the source positions), so the reload
/// starts from nothing: no row it had loaded survives to be appended again,
/// and no state claims a load the rows do not hold.
#[tokio::test]
async fn cluster_file_create_on_the_writer_empties_a_shared_dataset_log_and_its_load_state() {
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = shared_log_source(base.path(), Mode::File);
    let first = cluster_accelerator(&store, ClusterRole::Executor, "shared-a").await;
    let (_, table) = start_with(Arc::clone(&first), &source).await;
    load_with_state(&first, &source, &table, 1..3).await;
    assert_eq!(
        load_state(&first, &source).await,
        (
            true,
            Some("appended-through-2".to_string()),
            vec![("orders".to_string(), 0, 7)]
        )
    );
    first.release_writer_leases().await;
    drop((table, first));

    let recreate = shared_log_source(base.path(), Mode::FileCreate);
    let second = cluster_accelerator(&store, ClusterRole::Executor, "shared-b").await;
    let (_, table) = start_with(Arc::clone(&second), &recreate).await;
    assert_eq!(writes(&second, "cluster_orders"), Some(true), "B writes it");
    let rows = cluster_rows(&table).await;
    let state = load_state(&second, &recreate).await;
    eprintln!("after file_create on the writer: rows {rows:?}, load state {state:?}");
    assert_eq!((rows, state), (vec![], (false, None, vec![])));

    // The reload appends the source once.
    load(&second, &recreate, &table, 1..3).await;
    assert_eq!(cluster_rows(&table).await, vec![(1, 10), (2, 20)]);
    second.release_writer_leases().await;
}

/// `mode: file_create` on an executor that does not write the shared dataset
/// log changes nothing: the writer keeps serving and loading what it wrote.
#[tokio::test]
async fn cluster_file_create_on_a_replica_leaves_the_shared_dataset_log_alone() {
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = shared_log_source(base.path(), Mode::File);
    let writer = cluster_accelerator(&store, ClusterRole::Executor, "writer").await;
    let (_, writer_table) = start_with(Arc::clone(&writer), &source).await;
    load_with_state(&writer, &source, &writer_table, 1..3).await;

    let recreate = shared_log_source(base.path(), Mode::FileCreate);
    let replica = cluster_accelerator(&store, ClusterRole::Executor, "replica").await;
    let (_, replica_table) = start_with(Arc::clone(&replica), &recreate).await;
    assert_eq!(writes(&replica, "cluster_orders"), Some(false));
    assert_eq!(cluster_rows(&replica_table).await, vec![(1, 10), (2, 20)]);
    assert_eq!(cluster_rows(&writer_table).await, vec![(1, 10), (2, 20)]);
    assert_eq!(
        load_state(&writer, &source).await,
        (
            true,
            Some("appended-through-2".to_string()),
            vec![("orders".to_string(), 0, 7)]
        )
    );
    writer.release_writer_leases().await;
    replica.release_writer_leases().await;
}

/// What a replica serves across a writer's `mode: file_create` start: the
/// emptied dataset with no load recorded from the recreate's commit, then the
/// whole reload once it commits.
#[tokio::test]
async fn cluster_file_create_is_seen_by_a_replica_as_empty_until_the_reload_commits() {
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = shared_log_source(base.path(), Mode::File);
    let first = cluster_accelerator(&store, ClusterRole::Executor, "first").await;
    let (_, table) = start_with(Arc::clone(&first), &source).await;
    load_with_state(&first, &source, &table, 1..3).await;
    first.release_writer_leases().await;
    drop((table, first));

    let recreate = shared_log_source(base.path(), Mode::FileCreate);
    let writer = cluster_accelerator(&store, ClusterRole::Executor, "writer").await;
    let (_, writer_table) = start_with(Arc::clone(&writer), &recreate).await;
    let replica = cluster_accelerator(&store, ClusterRole::Executor, "replica").await;
    let (_, replica_table) = start_with(Arc::clone(&replica), &recreate).await;
    assert_eq!(writes(&replica, "cluster_orders"), Some(false));
    assert_eq!(
        (
            cluster_rows(&replica_table).await,
            load_state(&replica, &recreate).await
        ),
        (vec![], (false, None, vec![])),
        "the replica serves the emptied dataset, with no load recorded"
    );
    load(&writer, &recreate, &writer_table, 1..4).await;
    let reloaded = vec![(1, 10), (2, 20), (3, 30)];
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while cluster_rows(&replica_table).await != reloaded {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the replica serves the whole reload once it commits");
    writer.release_writer_leases().await;
    replica.release_writer_leases().await;
}

/// The empty overwrite and the cleared load state are one record: when that
/// record fails to publish, the dataset keeps both its rows and the state
/// that describes them, and never one without the other.
#[tokio::test]
async fn cluster_file_create_whose_recreate_fails_keeps_rows_and_state_together() {
    use object_store_sim::{Op, fault::Fault, fault::FaultStore};
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = shared_log_source(base.path(), Mode::File);
    let first = cluster_accelerator(&store, ClusterRole::Executor, "first").await;
    let (_, table) = start_with(Arc::clone(&first), &source).await;
    load_with_state(&first, &source, &table, 1..3).await;
    first.release_writer_leases().await;
    drop((table, first));

    let faults = Arc::new(FaultStore::new(Arc::clone(&store)));
    let recreate = shared_log_source(base.path(), Mode::FileCreate);
    let failing = cluster_accelerator(
        &(Arc::clone(&faults) as Arc<dyn ObjectStore>),
        ClusterRole::Executor,
        "failing",
    )
    .await;
    assert_eq!(
        writes(&failing, "cluster_orders"),
        Some(true),
        "the executor writes the dataset before its recreate"
    );
    // From here, every write of the dataset's head that names the append
    // cursor fails (the head carries the record that removes it), however
    // often the log retries.
    let key = format!(
        "{}/cluster_orders",
        runtime_checkpoint_api::APPEND_CURSOR_TABLE
    );
    for _ in 0..64 {
        let key = key.clone();
        faults.arm_put(
            Op::Cas,
            move |_, payload| {
                let bytes: Vec<u8> = payload.iter().flat_map(|chunk| chunk.to_vec()).collect();
                bytes
                    .windows(key.len())
                    .any(|window| window == key.as_bytes())
            },
            Fault::Fail,
        );
    }
    let started = async {
        let registry = Arc::new(AcceleratorEngineRegistry::new());
        registry
            .register_accelerator_engine(
                Engine::Cayenne,
                Arc::clone(&failing) as Arc<dyn DataAccelerator>,
            )
            .await;
        failing.init(&recreate).await.expect("init");
        let acceleration = recreate.acceleration().expect("acceleration").clone();
        registry
            .create_accelerator_table(
                TableReference::bare("cluster_orders"),
                schema(),
                None,
                &acceleration,
                recreate.secrets(),
                Some(&recreate),
                Arc::new(SessionContext::new()),
            )
            .await
    }
    .await;
    let error = started
        .as_ref()
        .map(|_| ())
        .expect_err("the recreate fails with its record")
        .to_string();
    eprintln!("recreate with its record failing: {error}");
    failing.release_writer_leases().await;
    drop((started, failing));

    let after = cluster_accelerator(&store, ClusterRole::Executor, "after").await;
    let (_, table) = start_with(Arc::clone(&after), &source).await;
    let rows = cluster_rows(&table).await;
    let state = load_state(&after, &source).await;
    eprintln!("after the failed recreate: rows {rows:?}, load state {state:?}");
    assert!(
        (rows.is_empty() && state == (false, None, vec![]))
            || (rows == vec![(1, 10), (2, 20)]
                && state
                    == (
                        true,
                        Some("appended-through-2".to_string()),
                        vec![("orders".to_string(), 0, 7)]
                    )),
        "rows and load state agree: {rows:?} {state:?}"
    );
    after.release_writer_leases().await;
}

/// Single-instance UPDATE uses the same partition boundary on either metastore.
#[tokio::test]
async fn single_instance_update_refuses_partition_moves() {
    for flag in ["disabled", "enabled"] {
        let base = tempfile::tempdir().expect("directory");
        let mut source = dataset(base.path(), "orders", flag, Mode::File);
        let mut acceleration = source.acceleration().expect("acceleration").clone();
        acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
            name: "id".into(),
            expression: "id".into(),
        }];
        source.set_acceleration(acceleration);
        let (accelerator, table) = start(&source).await;
        load(&accelerator, &source, &table, 1..3).await;
        let ctx = SessionContext::new();
        ctx.register_table("orders", Arc::clone(&table))
            .expect("register");
        for sql in [
            "UPDATE orders SET id = 2 WHERE id = 1",
            "UPDATE orders SET id = 4 WHERE id = 1",
            "UPDATE orders SET id = id + 1 WHERE id = 1",
        ] {
            let error = async { ctx.sql(sql).await?.collect().await }
                .await
                .expect_err("partition move must be refused")
                .to_string();
            assert!(
                error.contains("cannot run an UPDATE that changes 'id'"),
                "{flag}: {sql}: {error}"
            );
        }
        ctx.sql("UPDATE orders SET v = 99 WHERE id = 1")
            .await
            .expect("plan non-partition update")
            .collect()
            .await
            .expect("update value");
        ctx.sql("UPDATE orders SET id = id WHERE id = 1")
            .await
            .expect("plan identity update")
            .collect()
            .await
            .expect("identity update");
        assert_eq!(row_count(&table).await, 2);
    }
}

/// Keys outside the partition expression have one visible copy after each write.
#[tokio::test]
async fn partition_moves_upsert_and_plain_insert() {
    use datafusion_table_providers::util::column_reference::ColumnReference;
    use datafusion_table_providers::util::constraints::UpsertOptions;
    use runtime_acceleration::acceleration::OnConflictBehavior;

    for flag in ["disabled", "enabled"] {
        for upsert in [false, true] {
            let base = tempfile::tempdir().expect("directory");
            let mut source = dataset(base.path(), "orders", flag, Mode::File);
            let mut acceleration = source.acceleration().expect("acceleration").clone();
            let key = ColumnReference::new(vec!["id".into()]);
            acceleration.primary_key = Some(key.clone());
            if upsert {
                acceleration
                    .on_conflict
                    .insert(key, OnConflictBehavior::Upsert(UpsertOptions::default()));
            }
            let plain_base = tempfile::tempdir().expect("plain directory");
            let mut plain_source = dataset(plain_base.path(), "plain_orders", flag, Mode::File);
            let mut plain_acceleration = plain_source
                .acceleration()
                .expect("plain acceleration")
                .clone();
            plain_acceleration
                .primary_key
                .clone_from(&acceleration.primary_key);
            plain_acceleration
                .on_conflict
                .clone_from(&acceleration.on_conflict);
            plain_source.set_acceleration(plain_acceleration);
            let (plain_accelerator, plain_table) = start(&plain_source).await;
            load(&plain_accelerator, &plain_source, &plain_table, 1..3).await;
            acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
                name: "v".into(),
                expression: "v".into(),
            }];
            source.set_acceleration(acceleration);
            let (accelerator, table) = start(&source).await;
            load(&accelerator, &source, &table, 1..3).await;
            let ctx = SessionContext::new();
            ctx.register_table("orders", Arc::clone(&table))
                .expect("register");
            for value in [20, 30, 10] {
                let batch = RecordBatch::try_new(
                    schema(),
                    vec![
                        Arc::new(Int64Array::from(vec![1])),
                        Arc::new(Int64Array::from(vec![value])),
                    ],
                )
                .expect("batch");
                let plain_input =
                    MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], schema(), None)
                        .expect("plain input");
                let plain_plan = plain_table
                    .insert_into(&ctx.state(), plain_input, InsertOp::Append)
                    .await
                    .expect("plain append plan");
                collect(plain_plan, ctx.task_ctx())
                    .await
                    .expect("plain append");
                let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None)
                    .expect("input");
                let plan = table
                    .insert_into(&ctx.state(), input, InsertOp::Append)
                    .await
                    .expect("append plan");
                collect(plan, ctx.task_ctx()).await.expect("append");
                let rows = cluster_rows(&table).await;
                assert_eq!(
                    rows,
                    cluster_rows(&plain_table).await,
                    "partitioned and plain keyed INSERT agree"
                );
                assert_eq!(rows, vec![(1, value), (2, 20)], "{flag}, upsert={upsert}");
            }
            if upsert {
                // Resolve a key across batches before routing its last arrival.
                let batches = [40, 50].map(|value| {
                    RecordBatch::try_new(
                        schema(),
                        vec![
                            Arc::new(Int64Array::from(vec![1])),
                            Arc::new(Int64Array::from(vec![value])),
                        ],
                    )
                    .expect("batch")
                });
                let input = MemorySourceConfig::try_new_exec(&[batches.to_vec()], schema(), None)
                    .expect("input");
                let plan = table
                    .insert_into(&ctx.state(), input, InsertOp::Append)
                    .await
                    .expect("append plan");
                collect(plan, ctx.task_ctx())
                    .await
                    .expect("append repeated key");
                assert_eq!(cluster_rows(&table).await, vec![(1, 50), (2, 20)]);

                let reader_table = Arc::clone(&table);
                let reader = tokio::spawn(async move {
                    for _ in 0..20 {
                        let rows = cluster_rows(&reader_table).await;
                        assert_eq!(
                            rows.iter().filter(|(id, _)| *id == 1).count(),
                            1,
                            "{rows:?}"
                        );
                        assert_eq!(rows.len(), 2, "{rows:?}");
                        tokio::task::yield_now().await;
                    }
                });
                for value in [10, 20, 30, 10] {
                    ctx.sql(&format!("INSERT INTO orders VALUES (1, {value})"))
                        .await
                        .expect("move plan")
                        .collect()
                        .await
                        .expect("move");
                }
                reader.await.expect("atomic reader");
            }
            // A failed statement must leave both sides of the move untouched.
            let before = cluster_rows(&table).await;
            async {
                ctx.sql("INSERT INTO orders VALUES (1, 40), (NULL, 50)")
                    .await?
                    .collect()
                    .await
            }
            .await
            .expect_err("a NULL primary key fails the whole statement");
            assert_eq!(cluster_rows(&table).await, before);
            let parent = spice_table::find_concrete::<
                runtime_table_partition::provider::PartitionTableProvider,
            >(table.as_ref(), spice_table::LayerWalk::Write)
            .expect("partitioned table");
            for partition in parent.partition_table_providers().await {
                partition
                    .downcast_ref::<cayenne::CayenneTableProvider>()
                    .expect("child")
                    .force_full_compaction()
                    .await
                    .expect("compact child");
            }
            assert_eq!(
                cluster_rows(&table).await,
                before,
                "compaction preserves moved keys"
            );
            accelerator.release_writer_leases().await;
            // A second accelerator in this process opens the configured paths
            // only once the first has shut down.
            accelerator
                .shutdown()
                .await
                .expect("shut the first accelerator down");
            let (_, reopened) = start(&source).await;
            assert_eq!(
                cluster_rows(&reopened).await,
                before,
                "reopen preserves moved keys"
            );
        }
    }
}

/// A partitioned `orders` table keyed by `id` alone, partitioned by `v` and
/// upserting, loaded with `ids` at `v = id * 10`.
async fn movable_orders(
    base: &Path,
    flag: &str,
    ids: std::ops::Range<i64>,
) -> (
    Arc<CayenneAccelerator>,
    Arc<dyn TableProvider>,
    SessionContext,
) {
    movable_orders_with(base, flag, ids, &[]).await
}

/// [`movable_orders`], with `params` added to the acceleration's.
async fn movable_orders_with(
    base: &Path,
    flag: &str,
    ids: std::ops::Range<i64>,
    params: &[(&str, &str)],
) -> (
    Arc<CayenneAccelerator>,
    Arc<dyn TableProvider>,
    SessionContext,
) {
    use datafusion_table_providers::util::column_reference::ColumnReference;
    use datafusion_table_providers::util::constraints::UpsertOptions;
    use runtime_acceleration::acceleration::OnConflictBehavior;

    let mut source = dataset(base, "orders", flag, Mode::File);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    for (name, value) in params {
        acceleration
            .params
            .insert((*name).to_string(), (*value).to_string());
    }
    let key = ColumnReference::new(vec!["id".into()]);
    acceleration.primary_key = Some(key.clone());
    acceleration
        .on_conflict
        .insert(key, OnConflictBehavior::Upsert(UpsertOptions::default()));
    acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
        name: "v".into(),
        expression: "v".into(),
    }];
    source.set_acceleration(acceleration);
    let (accelerator, table) = start(&source).await;
    load(&accelerator, &source, &table, ids).await;
    let ctx = SessionContext::new();
    ctx.register_table("orders", Arc::clone(&table))
        .expect("register");
    (accelerator, table, ctx)
}

/// The child table of `table` that holds the rows with `v = value`.
async fn partition_holding(table: &Arc<dyn TableProvider>, value: i64) -> Arc<dyn TableProvider> {
    let parent = spice_table::find_concrete::<
        runtime_table_partition::provider::PartitionTableProvider,
    >(table.as_ref(), spice_table::LayerWalk::Write)
    .expect("partitioned table");
    for partition in parent.partition_table_providers().await {
        let rows = cluster_rows(&partition).await;
        if !rows.is_empty() && rows.iter().all(|(_, v)| *v == value) {
            return partition;
        }
    }
    panic!("no partition holds v = {value}");
}

/// Insert `(id, v)` straight into one child table, as a writer that does not go
/// through the partitioned table would.
async fn insert_into_partition(partition: Arc<dyn TableProvider>, id: i64, v: i64) {
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(Int64Array::from(vec![v])),
        ],
    )
    .expect("batch");
    let ctx = SessionContext::new();
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None).expect("input");
    let plan = partition
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("plan the partition write");
    collect(plan, ctx.task_ctx())
        .await
        .expect("write the partition");
}

fn child_table_id(partition: &Arc<dyn TableProvider>) -> String {
    partition
        .downcast_ref::<cayenne::CayenneTableProvider>()
        .expect("child")
        .table_id()
        .to_string()
}

/// A statement that writes one partition and moves no key holds every other
/// partition's write lock from its probe until it has committed: a write to a
/// probed partition cannot publish one of its keys in between.
#[tokio::test]
async fn an_unmoved_key_write_excludes_writes_to_probed_partitions_until_it_commits() {
    type Acquire = futures::future::BoxFuture<'static, cayenne::HeldWriteLock>;
    for flag in ["disabled", "enabled"] {
        let base = tempfile::tempdir().expect("directory");
        let (accelerator, table, ctx) = movable_orders(base.path(), flag, 1..3).await;
        let probed = partition_holding(&table, 20).await;
        // A competing write to the probed partition, queued on its write lock
        // after the probe. A tokio mutex hands a released lock to the waiter at
        // the head of its queue, so polling this once tells, with no scheduling
        // involved, whether the statement has released the lock.
        let acquire: Arc<parking_lot::Mutex<Option<Acquire>>> = Arc::default();
        // Whether the competitor held the lock when the statement's commit had
        // returned; `None` until the statement reaches its commit.
        let at_commit: Arc<parking_lot::Mutex<Option<bool>>> = Arc::default();
        let queue = Arc::clone(&acquire);
        let lock_target = Arc::clone(&probed);
        crate::partitioned_insert_strategy::AFTER_PARTITION_KEY_PROBE
            .lock()
            .push((
                child_table_id(&probed),
                Box::pin(async move {
                    let mut waiting: Acquire = Box::pin(tokio::task::unconstrained(async move {
                        lock_target
                            .downcast_ref::<cayenne::CayenneTableProvider>()
                            .expect("child")
                            .hold_write_lock()
                            .await
                    }));
                    // Polling the actual child lock to Pending establishes
                    // arrival in its wait queue.
                    assert!(
                        matches!(futures::poll!(&mut waiting), std::task::Poll::Pending),
                        "a probed partition's lock was free after the probe"
                    );
                    *queue.lock() = Some(waiting);
                }),
            ));
        let queue = Arc::clone(&acquire);
        let seen = Arc::clone(&at_commit);
        crate::partitioned_insert_strategy::AT_UNMOVED_COMMIT
            .lock()
            .push((
                child_table_id(&probed),
                Box::pin(async move {
                    let mut waiting = queue.lock().take().expect("queued after the probe");
                    let acquired =
                        matches!(futures::poll!(&mut waiting), std::task::Poll::Ready(_));
                    *seen.lock() = Some(acquired);
                    if !acquired {
                        *queue.lock() = Some(waiting);
                    }
                }),
            ));
        // Key 3 is new, so the statement's row is visible only once it commits.
        ctx.sql("INSERT INTO orders VALUES (3, 10)")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("an unmoved key's write");
        assert_eq!(
            *at_commit.lock(),
            Some(false),
            "{flag}: a write to a probed partition acquired its lock before the statement committed"
        );
        let waiting = acquire
            .lock()
            .take()
            .expect("the competitor still waits on the probed partition");
        let lock = waiting.await;
        assert!(
            cluster_rows(&table).await.contains(&(3, 10)),
            "{flag}: the statement's row is not visible once it has released the probed partition"
        );
        drop(lock);
        // The partition write goes through no partition check, so it leaves
        // its own copy beside the statement's.
        insert_into_partition(Arc::clone(&probed), 3, 20).await;
        assert_eq!(
            cluster_rows(&table).await,
            vec![(1, 10), (2, 20), (3, 10), (3, 20)],
            "{flag}"
        );
        accelerator.release_writer_leases().await;
    }
}

/// A statement that writes several partitions registers every partition it
/// probed but does not write: one that changes after its probe makes the
/// statement fail, rather than commit beside a copy of its key.
#[tokio::test]
async fn a_write_across_partitions_refuses_a_partition_changed_after_its_probe() {
    for flag in ["disabled", "enabled"] {
        let base = tempfile::tempdir().expect("directory");
        let (accelerator, table, ctx) = movable_orders(base.path(), flag, 1..4).await;
        let probed = partition_holding(&table, 30).await;
        let write_target = Arc::clone(&probed);
        crate::partitioned_insert_strategy::AFTER_PARTITION_KEY_PROBE
            .lock()
            .push((
                child_table_id(&probed),
                Box::pin(insert_into_partition(write_target, 4, 30)),
            ));
        let error = async {
            ctx.sql("INSERT INTO orders VALUES (4, 10), (5, 20)")
                .await?
                .collect()
                .await
        }
        .await
        .expect_err("partition 30 changed after its probe");
        assert!(
            error.to_string().contains("Transaction write conflict"),
            "{flag}: {error}"
        );
        assert_eq!(
            cluster_rows(&table).await,
            vec![(1, 10), (2, 20), (3, 30), (4, 30)],
            "{flag}: the statement left nothing behind"
        );
        accelerator.release_writer_leases().await;
    }
}

async fn scanned_ids(table: &Arc<dyn TableProvider>) -> Vec<i64> {
    let ctx = SessionContext::new();
    let plan = table
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan the scan");
    let batches = collect(plan, ctx.task_ctx()).await.expect("scan");
    let mut ids = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        ids.extend(column.iter().map(|v| v.expect("id is not null")));
    }
    ids.sort_unstable();
    ids
}

/// Two accelerator instances, same table name, different data and metadata
/// directories: each must serve only the rows it loaded.
#[tokio::test]
async fn two_accelerators_same_table_name_different_dirs_keep_separate_rows() {
    let left_dir = tempfile::tempdir().expect("left dir");
    let right_dir = tempfile::tempdir().expect("right dir");
    let left = dataset(left_dir.path(), "orders", "disabled", Mode::File);
    let right = dataset(right_dir.path(), "orders", "disabled", Mode::File);

    let (left_acc, left_table) = start(&left).await;
    load(&left_acc, &left, &left_table, 1..4).await;
    let (right_acc, right_table) = start(&right).await;
    load(&right_acc, &right, &right_table, 10..12).await;

    assert_eq!(
        scanned_ids(&left_table).await,
        vec![1, 2, 3],
        "left accelerator must not serve the right accelerator's rows"
    );
    assert_eq!(
        scanned_ids(&right_table).await,
        vec![10, 11],
        "right accelerator must not serve the left accelerator's rows"
    );
}

/// One accelerator, two sources with the same table name and different
/// directories. The catalog `OnceCell` must not bind both to the first
/// metadata directory.
#[tokio::test]
async fn one_accelerator_same_table_name_different_dirs_keep_separate_rows() {
    let left_dir = tempfile::tempdir().expect("left dir");
    let right_dir = tempfile::tempdir().expect("right dir");
    let left = dataset(left_dir.path(), "orders", "disabled", Mode::File);
    let right = dataset(right_dir.path(), "orders", "disabled", Mode::File);
    let accelerator = Arc::new(CayenneAccelerator::new());

    let (accelerator, left_table) = start_with(Arc::clone(&accelerator), &left).await;
    load(&accelerator, &left, &left_table, 1..4).await;
    let (accelerator, right_table) = start_with(accelerator, &right).await;
    load(&accelerator, &right, &right_table, 10..12).await;

    assert_eq!(
        scanned_ids(&left_table).await,
        vec![1, 2, 3],
        "the first table must keep its own rows after a second table of the same name is created on another directory"
    );
    assert_eq!(
        scanned_ids(&right_table).await,
        vec![10, 11],
        "the second table must not open the first table's catalog entry"
    );
}

/// Two accelerator instances with no `cayenne_file_path` / `cayenne_metadata_dir`
/// share the process default `.spice/data` catalog. Same table name must still
/// not mix rows: that is the in-process `ClusterHarness` and multi-Runtime case.
#[tokio::test]
async fn two_accelerators_same_table_name_default_dirs_keep_separate_rows() {
    assert!(
        std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test"),
        "this test changes the working directory, so it must run in a process of its own: run it with `cargo nextest run -p accelerator-cayenne --lib`"
    );
    let cwd = tempfile::tempdir().expect("cwd");
    std::env::set_current_dir(cwd.path()).expect("change the working directory");

    let left = TestAccelerationSource::new("orders").with_acceleration(Acceleration {
        enabled: true,
        engine: Engine::Cayenne,
        mode: Mode::File,
        refresh_mode: Some(RefreshMode::Full),
        ..Default::default()
    });
    let right = TestAccelerationSource::new("orders").with_acceleration(Acceleration {
        enabled: true,
        engine: Engine::Cayenne,
        mode: Mode::File,
        refresh_mode: Some(RefreshMode::Full),
        ..Default::default()
    });

    let (left_acc, left_table) = start(&left).await;
    load(&left_acc, &left, &left_table, 1..4).await;
    let (right_acc, right_table) = start(&right).await;
    load(&right_acc, &right, &right_table, 10..12).await;

    assert_eq!(
        scanned_ids(&left_table).await,
        vec![1, 2, 3],
        "default-path left accelerator must not serve the right accelerator's rows"
    );
    assert_eq!(
        scanned_ids(&right_table).await,
        vec![10, 11],
        "default-path right accelerator must not serve the left accelerator's rows"
    );
}

/// Two accelerator instances, same table name, same explicit data and metadata
/// directories, both alive: the in-process `ClusterHarness` copies one app onto
/// every executor, so the configured paths collide. Each must still serve only
/// the rows it loaded.
#[tokio::test]
async fn two_accelerators_same_explicit_dirs_keep_separate_rows() {
    let dir = tempfile::tempdir().expect("shared dir");
    let left = dataset(dir.path(), "orders", "disabled", Mode::File);
    let right = dataset(dir.path(), "orders", "disabled", Mode::File);

    let (left_acc, left_table) = start(&left).await;
    load(&left_acc, &left, &left_table, 1..4).await;
    let (right_acc, right_table) = start(&right).await;
    load(&right_acc, &right, &right_table, 10..12).await;

    assert_eq!(
        scanned_ids(&left_table).await,
        vec![1, 2, 3],
        "left accelerator must not serve the right accelerator's rows when configured paths collide"
    );
    assert_eq!(
        scanned_ids(&right_table).await,
        vec![10, 11],
        "right accelerator must not serve the left accelerator's rows when configured paths collide"
    );
}

/// A restart drops the previous accelerator and opens the same directories
/// again. The instance that released the path must not leave a suffix that
/// would miss the files still on disk.
#[tokio::test]
async fn dropped_accelerator_releases_dir_so_restart_reuses_path() {
    let dir = tempfile::tempdir().expect("dir");
    let source = dataset(dir.path(), "orders", "disabled", Mode::File);

    let first = CayenneAccelerator::new();
    let first_data = first.cayenne_data_dir(&source).expect("first data dir");
    let first_meta = first.metadata_dir_for(source.acceleration());
    drop(first);

    let second = CayenneAccelerator::new();
    let second_data = second.cayenne_data_dir(&source).expect("second data dir");
    let second_meta = second.metadata_dir_for(source.acceleration());

    assert_eq!(
        first_data, second_data,
        "a restart must reopen the original data directory, not an instance-suffixed sibling"
    );
    assert_eq!(
        first_meta, second_meta,
        "a restart must reopen the original metadata directory, not an instance-suffixed sibling"
    );
    assert!(
        !second_data.contains("-instance-"),
        "restart path must be the configured directory: {second_data}"
    );
    assert!(
        first_data.ends_with('/'),
        "a Cayenne data directory ends with '/': {first_data}"
    );
}

/// A restart inside one process shuts the previous `Runtime` down while its
/// tables and background tasks still hold the accelerator, so that instance is
/// not dropped. Shutting it down must release its directories: the next
/// accelerator reopens the configured paths and serves the rows already on
/// disk, not an empty instance-suffixed sibling.
#[tokio::test]
async fn shut_down_accelerator_releases_dir_while_still_referenced() {
    let dir = tempfile::tempdir().expect("dir");
    let source = dataset(dir.path(), "orders", "disabled", Mode::File);

    let (first, first_table) = start(&source).await;
    load(&first, &source, &first_table, 1..4).await;
    let first_data = first.cayenne_data_dir(&source).expect("first data dir");
    let first_meta = first.metadata_dir_for(source.acceleration());
    first
        .shutdown()
        .await
        .expect("shut the first accelerator down");

    // `first` and its table stay alive past the restart, as they do after
    // `Runtime::shutdown`.
    let (second, second_table) = start(&source).await;
    assert_eq!(
        second.cayenne_data_dir(&source).expect("second data dir"),
        first_data,
        "a restart after shutdown must reopen the original data directory"
    );
    assert_eq!(
        second.metadata_dir_for(source.acceleration()),
        first_meta,
        "a restart after shutdown must reopen the original metadata directory"
    );
    assert_eq!(
        scanned_ids(&second_table).await,
        vec![1, 2, 3],
        "the restarted accelerator must serve the rows the first one loaded"
    );
    drop((first, first_table));
}

/// The SQL primary-key contract refuses a key another partition keeps and
/// leaves both original rows intact, on either metastore.
async fn check_key_update_across_partitions(flag: &str) {
    let base = tempfile::tempdir().expect("directory");
    let (accelerator, table, ctx) = movable_orders(base.path(), flag, 1..3).await;
    let result = async {
        ctx.sql("UPDATE orders SET id = 2 WHERE id = 1")
            .await?
            .collect()
            .await
    }
    .await;
    let rows = cluster_rows(&table).await;
    assert_eq!(rows, vec![(1, 10), (2, 20)], "{flag}: result={result:?}");
    let error = result
        .expect_err("a stored key must refuse the UPDATE")
        .to_string();
    assert!(error.contains("Failed to update dataset 'orders': the new 'id' of 1 row matches a key already stored, so nothing was changed."), "{flag}: {error}");
    ctx.sql("UPDATE orders SET id = 3 WHERE id = 1")
        .await
        .expect("plan valid key update")
        .collect()
        .await
        .expect("write a new key");
    assert_eq!(cluster_rows(&table).await, vec![(2, 20), (3, 10)], "{flag}");
    // The old key of another selected row is reusable, as on the plain table.
    ctx.sql("UPDATE orders SET id = id + 1")
        .await
        .expect("plan key shift")
        .collect()
        .await
        .expect("shift both selected keys");
    assert_eq!(cluster_rows(&table).await, vec![(3, 20), (4, 10)], "{flag}");
    // A duplicate key can span two partitions. Selecting one
    // copy must not hide the untouched copy from collision validation.
    insert_into_partition(partition_holding(&table, 20).await, 4, 20).await;
    let before = vec![(3, 20), (4, 10), (4, 20)];
    assert_eq!(
        cluster_rows(&table).await,
        before,
        "{flag}: legacy duplicate setup"
    );
    let result = async {
        ctx.sql("UPDATE orders SET id = CASE WHEN v = 10 THEN 5 ELSE 4 END WHERE (id = 4 AND v = 10) OR id = 3")
            .await?.collect().await
    }.await;
    let error = result
        .expect_err("the untouched duplicate must remain visible")
        .to_string();
    assert!(
        error.contains("the new 'id' of 1 row matches a key already stored"),
        "{flag}: {error}"
    );
    assert_eq!(cluster_rows(&table).await, before, "{flag}");
    accelerator.release_writer_leases().await;
}

/// Every directory under `root` whose name is `name`, with every directory below
/// each.
fn directories_named(root: &Path, name: &str) -> Vec<std::path::PathBuf> {
    fn below(dir: &Path, found: &mut Vec<std::path::PathBuf>) {
        found.push(dir.to_path_buf());
        for entry in std::fs::read_dir(dir).expect("read directory").flatten() {
            if entry.file_type().expect("file type").is_dir() {
                below(&entry.path(), found);
            }
        }
    }
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).expect("read directory").flatten() {
            if !entry.file_type().expect("file type").is_dir() {
                continue;
            }
            if entry.file_name().to_string_lossy() == name {
                below(&entry.path(), &mut found);
            } else {
                pending.push(entry.path());
            }
        }
    }
    found
}

fn set_writable(directories: &[std::path::PathBuf], writable: bool) {
    use std::os::unix::fs::PermissionsExt;
    for directory in directories {
        std::fs::set_permissions(
            directory,
            std::fs::Permissions::from_mode(if writable { 0o755 } else { 0o555 }),
        )
        .expect("set directory permissions");
    }
}

/// A key UPDATE that fails while writing one partition changes no partition: the
/// partition written before it keeps its rows too.
async fn check_key_update_failure_changes_no_partition(flag: &str) {
    let base = tempfile::tempdir().expect("directory");
    // Every write goes to the partition's files: none is kept in the metastore.
    let (accelerator, table, ctx) = movable_orders_with(
        base.path(),
        flag,
        1..3,
        &[
            ("cayenne_inline_max_rows", "0"),
            ("cayenne_inline_max_bytes", "0"),
            ("cayenne_inline_max_buffer_bytes", "0"),
        ],
    )
    .await;
    let before = vec![(1, 10), (2, 20)];
    assert_eq!(cluster_rows(&table).await, before, "{flag}: setup");
    // Partitions are written in table-id order; the later one's write fails.
    let ids = [
        child_table_id(&partition_holding(&table, 10).await),
        child_table_id(&partition_holding(&table, 20).await),
    ];
    let later = ids.iter().max().expect("two partitions");
    let directories = directories_named(base.path(), later);
    assert!(
        !directories.is_empty(),
        "{flag}: no data directory for partition {later}"
    );
    set_writable(&directories, false);
    let result = async {
        ctx.sql("UPDATE orders SET id = id + 10")
            .await?
            .collect()
            .await
    }
    .await;
    set_writable(&directories, true);
    let rows = cluster_rows(&table).await;
    assert!(
        result.is_err(),
        "{flag}: the write to a read-only partition must fail; rows={rows:?}"
    );
    assert_eq!(rows, before, "{flag}: result={result:?}");
    // The failed statement leaves no partition unable to take the next write.
    ctx.sql("UPDATE orders SET id = id + 10")
        .await
        .expect("plan key update")
        .collect()
        .await
        .expect("update every key");
    assert_eq!(
        cluster_rows(&table).await,
        vec![(11, 10), (12, 20)],
        "{flag}"
    );
    accelerator.release_writer_leases().await;
}

#[tokio::test]
async fn a_failed_key_update_changes_no_partition_sqlite() {
    check_key_update_failure_changes_no_partition("disabled").await;
}

#[tokio::test]
async fn a_failed_key_update_changes_no_partition_object_native() {
    check_key_update_failure_changes_no_partition("enabled").await;
}

#[tokio::test]
async fn a_key_update_refuses_a_key_stored_in_another_partition_sqlite() {
    check_key_update_across_partitions("disabled").await;
}

#[tokio::test]
async fn a_key_update_refuses_a_key_stored_in_another_partition_object_native() {
    check_key_update_across_partitions("enabled").await;
}

/// Create `source`'s table from a source that reports `source_schema` and
/// `constraints`, through the runtime registry.
async fn create_table_from_source(
    source: &TestAccelerationSource,
    source_schema: SchemaRef,
    constraints: &datafusion::common::Constraints,
) -> Result<Arc<dyn TableProvider>, data_accelerator_api::Error> {
    let accelerator = Arc::new(CayenneAccelerator::new());
    let registry = AcceleratorEngineRegistry::new();
    registry
        .register_accelerator_engine(
            Engine::Cayenne,
            Arc::clone(&accelerator) as Arc<dyn DataAccelerator>,
        )
        .await;
    accelerator.init(source).await.expect("init");
    registry
        .create_accelerator_table(
            TableReference::bare(source.name().to_string()),
            source_schema,
            Some(constraints),
            source.acceleration().expect("acceleration"),
            source.secrets(),
            Some(source),
            Arc::new(SessionContext::new()),
        )
        .await
}

/// An append dataset that keeps only its supported columns
/// (`unsupported_type_action: ignore`).
fn ignoring_unsupported_columns(base: &Path) -> TestAccelerationSource {
    let mut source = dataset(base, "keyed_orders", "disabled", Mode::File);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.refresh_mode = Some(RefreshMode::Append);
    acceleration
        .params
        .insert("unsupported_type_action".to_string(), "ignore".to_string());
    source.set_acceleration(acceleration);
    source
}

/// Append `(id, v)` rows to `table`.
async fn append_rows(table: &Arc<dyn TableProvider>, rows: &[(i64, i64)]) {
    try_append_rows(table, rows).await.expect("append");
}

async fn try_append_rows(
    table: &Arc<dyn TableProvider>,
    rows: &[(i64, i64)],
) -> datafusion::error::Result<()> {
    write_rows(table, rows, InsertOp::Append).await
}

/// Write `(id, v)` rows to `table` with `op`.
async fn write_rows(
    table: &Arc<dyn TableProvider>,
    rows: &[(i64, i64)],
    op: InsertOp,
) -> datafusion::error::Result<()> {
    let batch = RecordBatch::try_new(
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
    .expect("batch");
    let ctx = SessionContext::new();
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None).expect("input");
    let plan = table.insert_into(&ctx.state(), input, op).await?;
    collect(plan, ctx.task_ctx()).await.map(drop)
}

/// A source declares its key by position in the schema it reports. When
/// `unsupported_type_action: ignore` drops an unsupported column ahead of the
/// key, the table still upserts on the key column, not on the column that
/// moved into the key's position.
#[tokio::test]
async fn a_source_key_after_a_dropped_column_keys_the_table_on_that_column() {
    use datafusion::common::{Constraint, Constraints};
    let base = tempfile::tempdir().expect("temp dir");
    let source = ignoring_unsupported_columns(base.path());
    let source_schema = Arc::new(Schema::new(vec![
        Field::new(
            "elapsed",
            DataType::Duration(arrow::datatypes::TimeUnit::Second),
            true,
        ),
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    // `id` is column 1 of the source's schema.
    let source_key = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![1])]);
    let table = create_table_from_source(&source, source_schema, &source_key)
        .await
        .expect("create the table");
    assert_eq!(
        table
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["id", "v"],
        "the unsupported column is dropped"
    );
    assert_eq!(
        table.constraints(),
        Some(&Constraints::new_unverified(vec![Constraint::PrimaryKey(
            vec![0]
        )])),
        "the table's key is `id`"
    );

    append_rows(&table, &[(1, 10), (2, 20)]).await;
    append_rows(&table, &[(1, 30)]).await;
    // Keyed on `id`, the second append replaces row 1; keyed on `v`, it would
    // add a second row 1.
    assert_eq!(cluster_rows(&table).await, vec![(1, 30), (2, 20)]);
}

/// When `unsupported_type_action: ignore` drops the key column itself, the
/// table has no column to upsert on, and its creation is refused.
#[tokio::test]
async fn a_source_key_on_a_dropped_column_is_refused() {
    use datafusion::common::{Constraint, Constraints};
    let base = tempfile::tempdir().expect("temp dir");
    let source = ignoring_unsupported_columns(base.path());
    let source_schema = Arc::new(Schema::new(vec![
        Field::new(
            "elapsed",
            DataType::Duration(arrow::datatypes::TimeUnit::Second),
            false,
        ),
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    // The source's key is `elapsed`, column 0, which the table drops.
    let source_key = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
    let Err(error) = create_table_from_source(&source, source_schema, &source_key).await else {
        panic!("a table whose key column is dropped must not be created");
    };
    assert!(
        error
            .to_string()
            .contains("Primary key column 'elapsed' not found in schema"),
        "{error}"
    );
}

/// Rows in `table` with `v = 10` and with `v = 20`, from one scan.
async fn pair_counts(table: &Arc<dyn TableProvider>) -> (usize, usize) {
    let rows = cluster_rows(table).await;
    (
        rows.iter().filter(|(_, v)| *v == 10).count(),
        rows.iter().filter(|(_, v)| *v == 20).count(),
    )
}

/// Append `writes` statements, each one row to the `v = 10` partition and one
/// to the `v = 20` partition, while scans run, and return every scan that saw
/// the partitions at different statements.
async fn torn_scans_during_pair_appends(
    table: &Arc<dyn TableProvider>,
    writes: i64,
    op: InsertOp,
) -> (usize, Vec<(usize, usize)>) {
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let table = Arc::clone(table);
        let done = Arc::clone(&done);
        tokio::spawn(async move {
            let mut scans = 0;
            let mut torn = Vec::new();
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                let (ten, twenty) = pair_counts(&table).await;
                scans += 1;
                if ten != twenty {
                    torn.push((ten, twenty));
                }
            }
            (scans, torn)
        })
    };
    for i in 0..writes {
        // An overwrite replaces every row with one more pair than the last.
        let first = if op == InsertOp::Overwrite { 0 } else { i };
        let rows: Vec<(i64, i64)> = (first..=i)
            .flat_map(|pair| [(1_000 + 2 * pair, 10), (1_001 + 2 * pair, 20)])
            .collect();
        write_rows(table, &rows, op).await.expect("write a pair");
        tokio::task::yield_now().await;
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    reader.await.expect("reader")
}

/// One statement that appends to or overwrites two partitions shows in both or
/// neither, to a scan on the instance that writes them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_sees_a_write_across_partitions_in_both_or_neither() {
    use datafusion_table_providers::util::column_reference::ColumnReference;
    use datafusion_table_providers::util::constraints::UpsertOptions;
    use runtime_acceleration::acceleration::OnConflictBehavior;
    let mut failures = Vec::new();
    for (flag, keyed, op) in [
        ("disabled", false, InsertOp::Append),
        ("disabled", true, InsertOp::Append),
        ("enabled", false, InsertOp::Append),
        ("enabled", true, InsertOp::Append),
        ("disabled", false, InsertOp::Overwrite),
        ("disabled", true, InsertOp::Overwrite),
        ("enabled", false, InsertOp::Overwrite),
        ("enabled", true, InsertOp::Overwrite),
    ] {
        {
            let base = tempfile::tempdir().expect("directory");
            let mut source = dataset(base.path(), "orders", flag, Mode::File);
            let mut acceleration = source.acceleration().expect("acceleration").clone();
            if keyed {
                let key = ColumnReference::new(vec!["id".into()]);
                acceleration.primary_key = Some(key.clone());
                acceleration
                    .on_conflict
                    .insert(key, OnConflictBehavior::Upsert(UpsertOptions::default()));
            }
            acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
                name: "v".into(),
                expression: "v".into(),
            }];
            source.set_acceleration(acceleration);
            let (accelerator, table) = start(&source).await;
            load(&accelerator, &source, &table, 1..3).await;
            let writes = if op == InsertOp::Overwrite { 100 } else { 300 };
            let (scans, torn) = torn_scans_during_pair_appends(&table, writes, op).await;
            eprintln!(
                "flag={flag} keyed={keyed} op={op}: {scans} scans, {} torn, first {:?}",
                torn.len(),
                torn.first()
            );
            assert!(scans > 0, "{flag} keyed={keyed} {op}: no scan ran");
            let expected = if op == InsertOp::Overwrite { 100 } else { 301 };
            assert_eq!(
                pair_counts(&table).await,
                (expected, expected),
                "{flag} keyed={keyed} {op}"
            );
            if !torn.is_empty() {
                failures.push(format!(
                    "flag={flag} keyed={keyed} op={op}: {} of {scans} scans saw one partition's half of a write, first {:?}",
                    torn.len(),
                    torn.first()
                ));
            }
            accelerator.release_writer_leases().await;
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Rows with `v = 10` and with `v = 20` in one scan of `table`, or the scan's
/// error.
async fn try_pair_counts(table: &Arc<dyn TableProvider>) -> Result<(usize, usize), String> {
    let ctx = SessionContext::new();
    let plan = table
        .scan(&ctx.state(), None, &[], None)
        .await
        .map_err(|error| error.to_string())?;
    let batches = collect(plan, ctx.task_ctx())
        .await
        .map_err(|error| error.to_string())?;
    let (mut ten, mut twenty) = (0, 0);
    for batch in batches {
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("v");
        ten += values.iter().filter(|v| *v == Some(10)).count();
        twenty += values.iter().filter(|v| *v == Some(20)).count();
    }
    Ok((ten, twenty))
}

/// What `readers` concurrent scans on a replica saw while the writer ran
/// `writes` statements, each appending one row to the `v = 10` partition and
/// one to the `v = 20` partition: how many scans ran, those that saw one
/// partition's half of a statement, and those that failed.
async fn replica_scans_during_pair_appends(
    name: &'static str,
    readers: usize,
    statements: i64,
) -> (usize, Vec<(usize, usize)>, Vec<String>) {
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut source = placed_dataset(base.path(), name, Mode::File);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.refresh_mode = Some(RefreshMode::Changes);
    acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
        name: "v".into(),
        expression: "v".into(),
    }];
    source.set_acceleration(acceleration);
    let writer = cluster_accelerator(&store, ClusterRole::Executor, "pairs-writer").await;
    let (_, writer_table) = start_with(Arc::clone(&writer), &source).await;
    append_rows(&writer_table, &[(1, 10), (2, 20)]).await;
    let replica = cluster_accelerator(&store, ClusterRole::Executor, "pairs-replica").await;
    let (_, replica_table) = start_with(Arc::clone(&replica), &source).await;
    assert_eq!(writes(&writer, name), Some(true));
    assert_eq!(writes(&replica, name), Some(false));
    let mut seen = (0, 0);
    let served = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            seen = pair_counts(&replica_table).await;
            if seen == (1, 1) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        served.is_ok(),
        "the replica serves both partitions: {seen:?}"
    );

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let scanners: Vec<_> = (0..readers)
        .map(|_| {
            let table = Arc::clone(&replica_table);
            let done = Arc::clone(&done);
            tokio::spawn(async move {
                let mut scans = 0;
                let mut torn = Vec::new();
                let mut failed = Vec::new();
                while !done.load(std::sync::atomic::Ordering::Acquire) {
                    scans += 1;
                    match try_pair_counts(&table).await {
                        Ok((ten, twenty)) if ten != twenty => torn.push((ten, twenty)),
                        Ok(_) => {}
                        Err(error) => failed.push(error),
                    }
                }
                (scans, torn, failed)
            })
        })
        .collect();
    for i in 0..statements {
        let id = 1_000 + 2 * i;
        append_rows(&writer_table, &[(id, 10), (id + 1, 20)]).await;
        tokio::task::yield_now().await;
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    let (mut scans, mut torn, mut failed) = (0, Vec::new(), Vec::new());
    for scanner in scanners {
        let (s, t, f) = scanner.await.expect("reader");
        scans += s;
        torn.extend(t);
        failed.extend(f);
    }
    let expected = usize::try_from(statements + 1).expect("count");
    let served = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            seen = pair_counts(&replica_table).await;
            if seen == (expected, expected) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(served.is_ok(), "the replica serves every write: {seen:?}");
    writer.release_writer_leases().await;
    replica.release_writer_leases().await;
    (scans, torn, failed)
}

/// A cluster dataset refreshed by `changes` is one shared dataset log with one
/// writer. Scans on the other executor, which follows the log as a replica,
/// show each of the writer's statements in both partitions or in neither, and
/// are answered, with one reader or several at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replica_scan_sees_a_write_across_partitions_in_both_or_neither() {
    let mut problems = Vec::new();
    for readers in [1, 4] {
        let (scans, torn, failed) =
            replica_scans_during_pair_appends("cluster_pairs", readers, 300).await;
        eprintln!(
            "replica readers={readers}: {scans} scans, {} torn, {} failed, first torn {:?}, first failure {:?}",
            torn.len(),
            failed.len(),
            torn.first(),
            failed.first()
        );
        assert!(scans >= readers, "readers={readers}: every reader scanned");
        if !torn.is_empty() || !failed.is_empty() {
            problems.push(format!(
                "readers={readers}: of {scans} scans {} saw one partition's half of a write (first {:?}) and {} failed (first {:?})",
                torn.len(),
                torn.first(),
                failed.len(),
                failed.first()
            ));
        }
    }
    assert!(problems.is_empty(), "{problems:#?}");
}

/// A cluster dataset refreshed by `changes` is one shared dataset log with one
/// writer. A partition the writer creates after the other executor opened the
/// dataset is served by that executor, which follows the log as a replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_serves_a_partition_the_writer_creates_after_it_opened() {
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut source = placed_dataset(base.path(), "cluster_new_partition", Mode::File);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.refresh_mode = Some(RefreshMode::Changes);
    acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
        name: "v".into(),
        expression: "v".into(),
    }];
    source.set_acceleration(acceleration);
    let writer = cluster_accelerator(&store, ClusterRole::Executor, "new-writer").await;
    let (_, writer_table) = start_with(Arc::clone(&writer), &source).await;
    append_rows(&writer_table, &[(1, 10)]).await;
    let replica = cluster_accelerator(&store, ClusterRole::Executor, "new-replica").await;
    let (_, replica_table) = start_with(Arc::clone(&replica), &source).await;
    assert_eq!(writes(&replica, "cluster_new_partition"), Some(false));
    append_rows(&writer_table, &[(2, 10), (3, 20)]).await;
    assert_eq!(
        cluster_rows(&writer_table).await,
        vec![(1, 10), (2, 10), (3, 20)]
    );
    let expected = vec![(1, 10), (2, 10), (3, 20)];
    let mut seen = Vec::new();
    let served = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            seen = cluster_rows(&replica_table).await;
            if seen == expected {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        served.is_ok(),
        "the replica serves the new partition's rows: {seen:?}"
    );
    writer.release_writer_leases().await;
    replica.release_writer_leases().await;
}

/// A scan on a replica of a shared dataset log whose read of the log's head
/// the location never answers fails within the follow deadline, naming the
/// unanswered read, rather than waiting for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_scan_whose_log_read_stalls_fails_within_the_deadline() {
    use object_store_sim::fault::FaultStore;
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faults = Arc::new(FaultStore::new(Arc::clone(&store)));
    let mut source = placed_dataset(base.path(), "cluster_stall", Mode::File);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.refresh_mode = Some(RefreshMode::Changes);
    acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
        name: "v".into(),
        expression: "v".into(),
    }];
    source.set_acceleration(acceleration);
    let writer = cluster_accelerator(&store, ClusterRole::Executor, "stall-writer").await;
    let (_, writer_table) = start_with(Arc::clone(&writer), &source).await;
    append_rows(&writer_table, &[(1, 10), (2, 20)]).await;
    let replica = cluster_accelerator(
        &(Arc::clone(&faults) as Arc<dyn ObjectStore>),
        ClusterRole::Executor,
        "stall-replica",
    )
    .await;
    let (_, replica_table) = start_with(Arc::clone(&replica), &source).await;
    assert_eq!(writes(&replica, "cluster_stall"), Some(false));
    assert_eq!(cluster_rows(&replica_table).await, vec![(1, 10), (2, 20)]);

    faults.gate_polls(|path: &StorePath| {
        let path = path.as_ref();
        path.contains("datasets/") && path.ends_with("head")
    });
    let started = std::time::Instant::now();
    let scan = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        try_pair_counts(&replica_table),
    )
    .await;
    let elapsed = started.elapsed();
    faults.open_reads();
    let error = scan
        .expect("the scan fails rather than wait for the stalled read")
        .expect_err("the scan fails");
    assert!(
        error.contains("no answer within 10 second"),
        "the scan names the unanswered read: {error}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(20),
        "the scan failed after {elapsed:?}"
    );
    writer.release_writer_leases().await;
    replica.release_writer_leases().await;
}

/// regression test: an executor overwrites two partitions it writes, and has
/// staged both when another executor takes one of them over, before the
/// overwrite takes the table's publication fence. A scan of the partitioned
/// table then holds that fence while it serves the partition taken over as a
/// replica, which waits for the partition's write lock the overwrite holds;
/// the overwrite must not wait for that scan's fence in turn. Both finish: the
/// overwrite refused, the scan answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_takeover_during_an_overwrite_across_partitions_lets_both_finish() {
    use cayenne::MetadataCatalog;
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Full);
    let a = cluster_accelerator(&store, ClusterRole::Executor, "overwrite-a").await;
    let (_, table) = start_with(Arc::clone(&a), &source).await;
    assign_ids(&a, &source, &table, &[1, 2]).await;
    load(&a, &source, &table, 1..3).await;
    assert_eq!(cluster_rows(&table).await, vec![(1, 10), (2, 20)]);
    let parent = a
        .native_catalog
        .get()
        .expect("catalog")
        .get_table("cluster_orders")
        .await
        .expect("the dataset")
        .table_id;

    let staged = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    crate::partitioned_insert_strategy::insert::BEFORE_PARTITION_OVERWRITE_FENCE
        .lock()
        .push((parent, {
            let staged = Arc::clone(&staged);
            let resume = Arc::clone(&resume);
            Box::pin(async move {
                staged.notify_one();
                resume.notified().await;
            })
        }));
    let overwrite = tokio::spawn({
        let table = Arc::clone(&table);
        async move { write_rows(&table, &[(1, 11), (2, 21)], InsertOp::Overwrite).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), staged.notified())
        .await
        .expect("the overwrite stages both partitions");

    let b = cluster_accelerator(&store, ClusterRole::Executor, "overwrite-b").await;
    let (_, b_table) = start_with(Arc::clone(&b), &source).await;
    assign_ids(&b, &source, &b_table, &[1]).await;

    let scan = tokio::spawn({
        let table = Arc::clone(&table);
        async move { cluster_rows_or_error(&table).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    resume.notify_one();
    let finished = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        (overwrite.await, scan.await)
    })
    .await;
    let (overwrite, scan) = finished.expect("the overwrite and the scan both finish");
    let overwrite = overwrite.expect("overwrite task");
    let scan = scan.expect("scan task");
    eprintln!("overwrite: {overwrite:?}\nscan: {scan:?}");
    assert!(
        overwrite.is_err(),
        "the overwrite is refused: {overwrite:?}"
    );
    assert_eq!(
        scan,
        Ok(vec![(1, 10), (2, 20)]),
        "the scan serves the rows before it"
    );
    a.release_writer_leases().await;
    b.release_writer_leases().await;
}

/// [`cluster_rows`], or the scan's error.
async fn cluster_rows_or_error(table: &Arc<dyn TableProvider>) -> Result<Vec<(i64, i64)>, String> {
    let ctx = SessionContext::new();
    let plan = table
        .scan(&ctx.state(), None, &[], None)
        .await
        .map_err(|error| error.to_string())?;
    let batches = collect(plan, ctx.task_ctx())
        .await
        .map_err(|error| error.to_string())?;
    let mut rows = Vec::new();
    for batch in batches {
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
        rows.extend((0..batch.num_rows()).map(|row| (ids.value(row), values.value(row))));
    }
    rows.sort_unstable();
    Ok(rows)
}

/// regression test: an executor overwrites two partitions it writes, and has
/// staged both when one partition's writes are suspended (its lease renewal
/// is late) before the overwrite takes the table's publication fence. A scan
/// of the partitioned table then holds that fence while it serves the
/// suspended partition from its committed state, which waits for the
/// partition's write lock the overwrite holds. The renewal then resumes
/// writes, so the overwrite never sees them refused. Both still finish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_suspended_and_resumed_partition_during_an_overwrite_lets_both_finish() {
    use cayenne::MetadataCatalog;
    use runtime_component::ClusterRole;
    let base = tempfile::tempdir().expect("directory");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = cluster_source(base.path(), Mode::File, RefreshMode::Full);
    let a = cluster_accelerator(&store, ClusterRole::Executor, "suspend-a").await;
    let (_, table) = start_with(Arc::clone(&a), &source).await;
    assign_ids(&a, &source, &table, &[1, 2]).await;
    load(&a, &source, &table, 1..3).await;
    assert_eq!(cluster_rows(&table).await, vec![(1, 10), (2, 20)]);
    let parent = a
        .native_catalog
        .get()
        .expect("catalog")
        .get_table("cluster_orders")
        .await
        .expect("the dataset")
        .table_id;
    let gate = partition_holding(&table, 10)
        .await
        .downcast_ref::<cayenne::CayenneTableProvider>()
        .expect("a partition's Cayenne table")
        .write_gate();

    let staged = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    crate::partitioned_insert_strategy::insert::BEFORE_PARTITION_OVERWRITE_FENCE
        .lock()
        .push((parent, {
            let staged = Arc::clone(&staged);
            let resume = Arc::clone(&resume);
            Box::pin(async move {
                staged.notify_one();
                resume.notified().await;
            })
        }));
    let overwrite = tokio::spawn({
        let table = Arc::clone(&table);
        async move { write_rows(&table, &[(1, 11), (2, 21)], InsertOp::Overwrite).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), staged.notified())
        .await
        .expect("the overwrite stages both partitions");

    gate.suspend();
    let scan = tokio::spawn({
        let table = Arc::clone(&table);
        async move { cluster_rows_or_error(&table).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    gate.set(true);
    resume.notify_one();
    let finished = tokio::time::timeout(std::time::Duration::from_secs(90), async {
        (overwrite.await, scan.await)
    })
    .await;
    let (overwrite, scan) = finished.expect("the overwrite and the scan both finish");
    let overwrite = overwrite.expect("overwrite task");
    let scan = scan.expect("scan task");
    eprintln!("overwrite: {overwrite:?}\nscan: {scan:?}");
    assert!(
        overwrite.is_ok(),
        "the overwrite commits once writes resume: {overwrite:?}"
    );
    let scan = scan.expect("the scan is answered");
    assert!(
        scan == vec![(1, 10), (2, 20)] || scan == vec![(1, 11), (2, 21)],
        "the scan shows the overwrite in both partitions or neither: {scan:?}"
    );
    assert_eq!(cluster_rows(&table).await, vec![(1, 11), (2, 21)]);
    a.release_writer_leases().await;
}
