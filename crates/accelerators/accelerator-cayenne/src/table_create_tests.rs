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
    dataset_on(base, base, name, flag, mode)
}

/// [`dataset`] on an instance whose metastore and local data are under `host`, with
/// the state location under `base`.
fn dataset_on(
    base: &Path,
    host: &Path,
    name: &str,
    flag: &str,
    mode: Mode,
) -> TestAccelerationSource {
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
        host.join("metadata").to_string_lossy().into_owned(),
    )];
    if flag != "enabled" {
        params.push((
            "cayenne_file_path".to_string(),
            host.join("data").to_string_lossy().into_owned(),
        ));
    }
    let check = runtime_state_location::StateLocationCheck::new(
        &app.runtime.state.as_ref().expect("state location").location,
    );
    check.pass(runtime_state_location::StateLocationRole::Writer);
    TestAccelerationSource::new(name)
        .with_app(Arc::new(app))
        .with_state_location_check(check)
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
    let table = create_with(&accelerator, source, schema())
        .await
        .expect("create the table");
    (accelerator, table)
}

/// A start whose source has `schema`: `init`, then the create the runtime runs,
/// which reopens a table that exists.
async fn create_with(
    accelerator: &Arc<CayenneAccelerator>,
    source: &TestAccelerationSource,
    schema: SchemaRef,
) -> data_accelerator_api::Result<Arc<dyn TableProvider>> {
    let registry = Arc::new(AcceleratorEngineRegistry::new());
    registry
        .register_accelerator_engine(
            Engine::Cayenne,
            Arc::clone(accelerator) as Arc<dyn DataAccelerator>,
        )
        .await;
    accelerator.init(source).await.expect("init");
    let acceleration = source.acceleration().expect("acceleration").clone();
    registry
        .create_accelerator_table(
            TableReference::bare(source.name().to_string()),
            schema,
            None,
            &acceleration,
            source.secrets(),
            Some(source),
            Arc::new(SessionContext::new()),
        )
        .await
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
    let native = accelerator
        .opened_native_catalog(&flag_on)
        .expect("native catalog");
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
    let check = runtime_state_location::StateLocationCheck::new(
        &app.runtime.state.as_ref().expect("state location").location,
    );
    check.pass(runtime_state_location::StateLocationRole::Writer);
    TestAccelerationSource::new(name)
        .with_app(Arc::new(app))
        .with_state_location_check(check)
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
    use cayenne::metastore::object_native::NativeCatalogConfig;

    placed_accelerator_with(store, NativeCatalogConfig::default()).await
}

async fn placed_accelerator_with(
    store: &Arc<dyn ObjectStore>,
    config: cayenne::metastore::object_native::NativeCatalogConfig,
) -> Arc<CayenneAccelerator> {
    use cayenne::metastore::object_native::ObjectNativeCatalog;

    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(store),
        StorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
        config,
    )
    .await
    .expect("open the catalog")
    .with_data_store(Arc::clone(store));
    cayenne::MetadataCatalog::init(&catalog)
        .await
        .expect("init the catalog");
    let accelerator = Arc::new(CayenneAccelerator::new());
    assert!(
        accelerator
            .native_catalogs
            .write()
            .entry("s3://bucket/state".to_string())
            .or_default()
            .set(Arc::new(catalog))
            .is_ok(),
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

async fn state_objects(
    store: &dyn ObjectStore,
    label: &str,
) -> std::collections::BTreeMap<StorePath, (u64, bytes::Bytes)> {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;

    let mut listing = store.list(None);
    let mut objects = std::collections::BTreeMap::new();
    while let Some(meta) = listing.try_next().await.expect("list the state objects") {
        let contents = store
            .get(&meta.location)
            .await
            .expect("get the state object")
            .bytes()
            .await
            .expect("read the state object");
        objects.insert(meta.location, (meta.size, contents));
    }
    eprintln!("{label} state objects (key, bytes):");
    for (key, (size, _)) in &objects {
        eprintln!("  {key} {size}");
    }
    objects
}

#[tokio::test]
async fn dropping_a_table_on_a_read_replica_preserves_its_saved_state() {
    use cayenne::metastore::object_native::{
        NativeCatalogConfig, ObjectNativeCatalog, ReplicatedLocation,
    };
    use object_store::ObjectStoreExt;
    use runtime_state_location::{StateFeature, StateLocationCheck, StateLocationRole};

    const TABLE: &str = "orders";
    const COPY: &str = "s3://copy/state";
    let writer_dir = tempfile::tempdir().expect("writer directory");
    let replica_dir = tempfile::tempdir().expect("replica directory");
    let writer_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let replica_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer_address: Arc<str> = Arc::from("s3://bucket/state");
    let writer_source = placed_dataset(writer_dir.path(), TABLE, Mode::File);
    let (writer, table) = start_with(placed_accelerator(&writer_store).await, &writer_source).await;
    load(&writer, &writer_source, &table, 1..4).await;

    let writer_objects = state_objects(writer_store.as_ref(), "writer").await;
    assert!(
        writer_objects
            .keys()
            .any(|key| key.as_ref().ends_with(".vortex")),
        "the writer must have stored a data file in the state location"
    );
    for (key, (_, contents)) in &writer_objects {
        replica_store
            .put(key, contents.clone().into())
            .await
            .expect("replicate the state object");
    }

    let replica_source = placed_dataset(replica_dir.path(), TABLE, Mode::File);
    let mut app = replica_source.app().as_ref().clone();
    app.runtime.state.as_mut().expect("state location").location = COPY.to_string();
    let mut acceleration = replica_source
        .acceleration()
        .expect("file acceleration")
        .clone();
    acceleration.params.insert(
        "cayenne_file_path".to_string(),
        replica_dir
            .path()
            .join("local-data")
            .to_string_lossy()
            .into_owned(),
    );
    let check = StateLocationCheck::new(COPY);
    check.pass(StateLocationRole::ReadReplica {
        recorded_address: Arc::clone(&writer_address),
    });
    let catalog = ObjectNativeCatalog::open_read_replica_at(
        check.guard(StateFeature::CayenneMetastore, Arc::clone(&replica_store)),
        StorePath::from("state/cayenne/v1/catalog"),
        ReplicatedLocation {
            recorded_address: Arc::clone(&writer_address),
            configured_address: Arc::from(COPY),
        },
        NativeCatalogConfig::default(),
    )
    .await
    .expect("open the copied catalog")
    .with_data_store(check.guard(StateFeature::CayenneData, Arc::clone(&replica_store)));
    cayenne::MetadataCatalog::init(&catalog)
        .await
        .expect("init the copied catalog");
    let replica_source = replica_source
        .with_app(app)
        .with_acceleration(acceleration)
        .with_state_location_check(check);
    let replica = Arc::new(CayenneAccelerator::new());
    assert!(
        replica
            .native_catalogs
            .write()
            .entry(COPY.to_string())
            .or_default()
            .set(Arc::new(catalog))
            .is_ok(),
        "the copied catalog is the replica accelerator's"
    );
    let role = replica
        .writer_role(&replica_source)
        .await
        .expect("replica role");
    assert!(!*role.writes.borrow());
    assert_eq!(role.read_replica_of.as_ref(), Some(&writer_address));

    let local_data = replica
        .cayenne_data_dir(&replica_source)
        .expect("local data path");
    let local_data = Path::new(&local_data);
    std::fs::create_dir_all(local_data).expect("create a local data directory");
    let marker = local_data.join("keep");
    std::fs::write(&marker, b"keep").expect("mark the local data directory");

    let before = state_objects(replica_store.as_ref(), "before drop").await;
    assert_eq!(before, writer_objects);
    let error = replica
        .drop_table(TABLE, &replica_source)
        .await
        .expect_err("drop must fail on a replicated copy");
    eprintln!("drop error: {error}");

    let after = state_objects(replica_store.as_ref(), "after drop").await;
    assert_eq!(after, before);
    assert_eq!(
        std::fs::read(&marker).expect("local data survives the drop"),
        b"keep"
    );
    eprintln!("local data directory marker: keep");

    let table = create_with(&replica, &replica_source, schema())
        .await
        .expect("open the replica table after the drop");
    let ctx = SessionContext::new();
    let plan = table
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan the replica scan");
    let batches = collect(plan, ctx.task_ctx())
        .await
        .expect("scan the replica");
    let expected = [
        "+----+----+",
        "| id | v  |",
        "+----+----+",
        "| 1  | 10 |",
        "| 2  | 20 |",
        "| 3  | 30 |",
        "+----+----+",
    ];
    datafusion::assert_batches_sorted_eq!(expected, &batches);
    eprintln!(
        "replica rows after drop:\n{}",
        arrow::util::pretty::pretty_format_batches(&batches).expect("format the replica rows")
    );

    assert_eq!(
        error.to_string(),
        "Invalid operation: Dataset 'orders' (cayenne) is written by another Spice instance; this instance serves its queries from the saved state and accepts no change."
    );
}

/// `mode: file_create` leaves a dataset another instance writes as it is, and says what
/// it waits for. Once this instance writes the dataset, the same start drops it.
#[tokio::test]
async fn a_file_create_of_a_dataset_another_instance_writes_waits_for_the_lease() {
    use cayenne::metastore::object_native::{Access, LeaseSettings, NativeCatalogConfig};

    const TABLE: &str = "orders";
    let instance = |identity| NativeCatalogConfig {
        access: Access::Leased(LeaseSettings {
            duration: std::time::Duration::from_secs(2),
            identity,
            process: None,
        }),
        ..NativeCatalogConfig::default()
    };
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = tempfile::tempdir().expect("temp dir");
    let written = placed_dataset(base.path(), TABLE, Mode::File);
    let other = placed_accelerator_with(&store, instance(Some("other"))).await;
    let (other, table) = start_with(other, &written).await;
    load(&other, &written, &table, 1..4).await;

    let recreated = placed_dataset(base.path(), TABLE, Mode::FileCreate);
    let accelerator = placed_accelerator_with(&store, instance(None)).await;
    let Err(refused) = accelerator.init(&recreated).await else {
        panic!("the other instance writes the dataset");
    };
    assert!(
        std::iter::successors(
            Some(refused.as_ref() as &(dyn std::error::Error + 'static)),
            |error| error.source()
        )
        .any(<dyn std::error::Error>::is::<data_accelerator_api::RecreateAwaitsWriter>),
        "{refused:?}"
    );
    assert_eq!(
        refused.to_string(),
        "Acceleration initialization failed: Dataset 'orders' (cayenne) is written by another Spice instance, so `mode: file_create` cannot replace its copy yet. This instance loads the dataset once the other instance stops writing it."
    );
    assert_eq!(row_count(&table).await, 3, "the refusal changes nothing");

    other.release_writer_leases().await;
    let mut role = accelerator
        .writer_role(&recreated)
        .await
        .expect("the dataset is shared");
    tokio::time::timeout(
        std::time::Duration::from_secs(60),
        role.writes.wait_for(|writes| *writes),
    )
    .await
    .expect("this instance takes the lease over")
    .expect("the dataset is open");
    let (_, table) = start_with(accelerator, &recreated).await;
    assert_eq!(row_count(&table).await, 0, "the copy is recreated");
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

/// With the flag disabled, only an instance whose metadata directory has used the
/// object-native metastore reads the state location for a dataset. An instance with
/// a new metadata directory does not, so a dataset only the object-native metastore
/// holds loads there from its source into `SQLite`, as a new dataset does, rather
/// than being refused; an instance that has used that metastore refuses it.
#[tokio::test]
async fn with_the_flag_off_a_new_metadata_directory_loads_from_the_source_into_sqlite() {
    let base = tempfile::tempdir().expect("temp dir");
    let name = "flag_off_new_host";

    let flag_on = dataset(base.path(), name, "enabled", Mode::File);
    let (accelerator, table) = start(&flag_on).await;
    load(&accelerator, &flag_on, &table, 0..1_000).await;
    drop((accelerator, table));
    assert_native_move_refused(&dataset(base.path(), name, "disabled", Mode::File)).await;

    let host = tempfile::tempdir().expect("temp dir");
    let new_host = dataset_on(base.path(), host.path(), name, "disabled", Mode::File);
    let (accelerator, table) = start(&new_host).await;
    let on_sqlite = files_outside_the_location(host.path())
        .keys()
        .any(|path| path.ends_with("cayenne.db"));
    assert_eq!(
        (
            row_count(&table).await,
            marked_loaded(&accelerator, &new_host).await,
            on_sqlite
        ),
        (0, false, true),
        "the new instance creates the dataset on SQLite, empty and not loaded"
    );
    load(&accelerator, &new_host, &table, 0..500).await;
    assert_eq!(row_count(&table).await, 500, "it loads from its source");
}

/// Whether `outcome` refuses `source` as a move between metastores: `refused`, or
/// `starts` for a success, or the error it fails with.
fn flag_off_outcome<T>(
    source: &TestAccelerationSource,
    outcome: std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>,
) -> String {
    let Err(error) = outcome else {
        return "starts".to_string();
    };
    let mut messages = vec![error.to_string()];
    let mut cause = error.source();
    while let Some(inner) = cause {
        messages.push(inner.to_string());
        cause = inner.source();
    }
    let refusal = format!(
        "Dataset '{}' is accelerated in the object-native Cayenne metastore",
        source.name()
    );
    if messages.iter().any(|message| message.contains(&refusal)) {
        "refused".to_string()
    } else {
        format!("fails: {}", messages.join(": "))
    }
}

/// What a flag-off `init` of `source` on `accelerator` does with a dataset only
/// the object-native metastore holds.
async fn flag_off_init(
    accelerator: &CayenneAccelerator,
    source: &TestAccelerationSource,
) -> String {
    flag_off_outcome(source, accelerator.init(source).await)
}

/// What creating the table of `source`, after its `init`, does on `accelerator`.
async fn flag_off_create(
    accelerator: &Arc<CayenneAccelerator>,
    source: &TestAccelerationSource,
) -> String {
    let registry = Arc::new(AcceleratorEngineRegistry::new());
    registry
        .register_accelerator_engine(
            Engine::Cayenne,
            Arc::clone(accelerator) as Arc<dyn DataAccelerator>,
        )
        .await;
    let acceleration = source.acceleration().expect("acceleration").clone();
    let created = registry
        .create_accelerator_table(
            TableReference::bare(source.name().to_string()),
            schema(),
            None,
            &acceleration,
            source.secrets(),
            Some(source),
            Arc::new(SessionContext::new()),
        )
        .await;
    flag_off_outcome(source, created.map_err(Into::into))
}

/// With the flag disabled, an instance asks the object-native metastore about a
/// dataset whose metadata directory has used it and that its `SQLite` metastore
/// does not hold, opening that metastore, and from then on about every dataset it
/// starts or creates. The runtime initializes every dataset before it creates
/// their tables, so a dataset with a new metadata directory that only the
/// object-native metastore holds is refused when it creates its table, even when
/// its `init` ran first; on an instance that never opens that metastore it loads
/// into `SQLite`, including beside a dataset its `SQLite` metastore holds whose
/// directory has also used the object-native one.
#[tokio::test]
async fn with_the_flag_off_a_new_metadata_directory_is_refused_once_the_instance_has_opened_the_object_native_metastore()
 {
    let base = tempfile::tempdir().expect("temp dir");
    let (used, fresh) = ("flag_off_used_directory", "flag_off_new_directory");
    // A dataset with a copy on each metastore: loaded with the flag off, then on.
    let both = "flag_off_sqlite_and_used_directory";
    {
        let flag_off = dataset(base.path(), both, "disabled", Mode::File);
        let (accelerator, table) = start(&flag_off).await;
        load(&accelerator, &flag_off, &table, 0..1_000).await;
    }
    {
        let accelerator = Arc::new(CayenneAccelerator::new());
        for name in [used, fresh, both] {
            let flag_on = dataset(base.path(), name, "enabled", Mode::File);
            let (accelerator, table) = start_with(Arc::clone(&accelerator), &flag_on).await;
            load(&accelerator, &flag_on, &table, 0..1_000).await;
        }
    }
    let used_directory = dataset(base.path(), used, "disabled", Mode::File);
    let fresh_on = |host: &Path| dataset_on(base.path(), host, fresh, "disabled", Mode::File);

    // The runtime's order: each dataset's `init`, the new directory's first,
    // then each table.
    let first_host = tempfile::tempdir().expect("temp dir");
    let fresh_first = fresh_on(first_host.path());
    let accelerator = Arc::new(CayenneAccelerator::new());
    let fresh_init_first = flag_off_init(&accelerator, &fresh_first).await;
    let used_init_after = flag_off_init(&accelerator, &used_directory).await;
    let fresh_created_after = flag_off_create(&accelerator, &fresh_first).await;
    drop(accelerator);

    // The dataset whose directory has used the metastore first.
    let second_host = tempfile::tempdir().expect("temp dir");
    let accelerator = Arc::new(CayenneAccelerator::new());
    let used_init_first = flag_off_init(&accelerator, &used_directory).await;
    let fresh_init_after = flag_off_init(&accelerator, &fresh_on(second_host.path())).await;
    drop(accelerator);

    // An instance with only the dataset with a new metadata directory.
    let third_host = tempfile::tempdir().expect("temp dir");
    let fresh_alone = fresh_on(third_host.path());
    let accelerator = Arc::new(CayenneAccelerator::new());
    let fresh_init_alone = flag_off_init(&accelerator, &fresh_alone).await;
    let fresh_created_alone = flag_off_create(&accelerator, &fresh_alone).await;
    let on_sqlite = files_outside_the_location(third_host.path())
        .keys()
        .any(|path| path.ends_with("cayenne.db"));
    drop(accelerator);

    // Beside a dataset its SQLite metastore holds, whose directory has used the
    // object-native one: served from SQLite, it does not open that metastore.
    let fourth_host = tempfile::tempdir().expect("temp dir");
    let fresh_beside = fresh_on(fourth_host.path());
    let accelerator = Arc::new(CayenneAccelerator::new());
    let both_init = flag_off_init(
        &accelerator,
        &dataset(base.path(), both, "disabled", Mode::File),
    )
    .await;
    let fresh_init_beside = flag_off_init(&accelerator, &fresh_beside).await;
    let fresh_created_beside = flag_off_create(&accelerator, &fresh_beside).await;

    assert_eq!(
        (
            [
                fresh_init_first.as_str(),
                used_init_after.as_str(),
                fresh_created_after.as_str()
            ],
            [used_init_first.as_str(), fresh_init_after.as_str()],
            [fresh_init_alone.as_str(), fresh_created_alone.as_str()],
            on_sqlite,
            [
                both_init.as_str(),
                fresh_init_beside.as_str(),
                fresh_created_beside.as_str()
            ],
        ),
        (
            ["starts", "refused", "refused"],
            ["refused", "refused"],
            ["starts", "starts"],
            true,
            ["starts", "starts", "starts"],
        ),
        "the new directory's dataset is refused once the instance has opened the object-native metastore, at its table when its `init` ran first, and loads into SQLite on an instance that never opens it, a dataset served from SQLite included"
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

/// `name` under `runtime.params.cayenne_vnext`, refreshed with `refresh_mode` and
/// partitioned by `expressions`, the field of each named `k{index}`.
fn partitioned_in_location(
    base: &Path,
    name: &str,
    mode: Mode,
    refresh_mode: RefreshMode,
    expressions: &[&str],
) -> TestAccelerationSource {
    let mut source = dataset(base, name, "enabled", mode);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.refresh_mode = Some(refresh_mode);
    acceleration.partition_by = expressions
        .iter()
        .enumerate()
        .map(
            |(index, expression)| spicepod::partitioning::PartitionedBy {
                name: format!("k{index}"),
                expression: (*expression).to_string(),
            },
        )
        .collect();
    source.set_acceleration(acceleration);
    source
}

/// The data files a plan opens.
fn planned_files(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> usize {
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::datasource::source::DataSourceExec;
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
    {
        return config
            .file_groups
            .iter()
            .map(datafusion_datasource::file_groups::FileGroup::len)
            .sum();
    }
    plan.children()
        .iter()
        .map(|child| planned_files(child.as_ref()))
        .sum()
}

/// The ids `SELECT id FROM t WHERE {filter}` returns, sorted, and the data files its
/// plan opens. Planned through SQL, so the filter reaches the table the way a query
/// pushes it down.
async fn ids_and_files_where(table: &Arc<dyn TableProvider>, filter: &str) -> (Vec<i64>, usize) {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(table))
        .expect("register the table");
    let frame = ctx
        .sql(&format!("SELECT id FROM t WHERE {filter}"))
        .await
        .expect("plan the query");
    let plan = frame
        .clone()
        .create_physical_plan()
        .await
        .expect("physical plan");
    let files = planned_files(plan.as_ref());
    let mut ids = Vec::new();
    for batch in frame.collect().await.expect("run the query") {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        ids.extend(column.iter().map(|id| id.expect("id is not null")));
    }
    ids.sort_unstable();
    (ids, files)
}

/// The partition key each data file of the dataset's current snapshot records.
async fn file_tags(
    accelerator: &CayenneAccelerator,
    source: &TestAccelerationSource,
) -> Vec<Option<Vec<String>>> {
    let catalog = accelerator
        .catalog_for_source(source)
        .await
        .expect("the dataset's catalog");
    let table = catalog
        .get_table(&source.name().to_string())
        .await
        .expect("the dataset's table");
    catalog
        .get_snapshot_files(&table.table_id, &table.current_snapshot_id)
        .await
        .expect("the snapshot's files")
        .into_iter()
        .map(|file| file.partition_values)
        .collect()
}

/// A partitioned dataset under `runtime.params.cayenne_vnext` keeps its rows in one
/// table: every data file holds the rows of one key and records that key, and a
/// query whose filter fixes the key opens only that key's files and returns exactly
/// the rows the filter selects.
#[tokio::test]
async fn a_partitioned_dataset_in_the_location_opens_only_the_files_of_its_filtered_key() {
    let base = tempfile::tempdir().expect("temp dir");
    let source = partitioned_in_location(
        base.path(),
        "tagged",
        Mode::File,
        RefreshMode::Append,
        &["id % 4"],
    );
    let (accelerator, table) = start(&source).await;
    load(&accelerator, &source, &table, 0..3_000).await;

    let tags = file_tags(&accelerator, &source).await;
    assert!(
        tags.iter().all(Option::is_some),
        "every file records its key: {tags:?}"
    );
    let distinct: std::collections::BTreeSet<_> = tags.iter().flatten().collect();
    assert_eq!(distinct.len(), 4, "one key per residue of id % 4: {tags:?}");
    let all_files = tags.len();

    // Expected rows come from the loaded ids, not from the table.
    let loaded = 0..3_000_i64;
    let expect = |keep: &dyn Fn(i64) -> bool| loaded.clone().filter(|id| keep(*id)).collect();
    let files_of_one_key = all_files / 4;
    for (filter, expected, files, why) in [
        (
            "true",
            expect(&|_| true),
            all_files,
            "no filter opens every file",
        ),
        (
            "id % 4 = 1",
            expect(&|id| id % 4 == 1),
            files_of_one_key,
            "a filter on the key expression opens its key's files",
        ),
        (
            "id = 5",
            vec![5],
            files_of_one_key,
            "an equality on the column opens the files of its key",
        ),
        (
            "id IN (5, 6)",
            vec![5, 6],
            2 * files_of_one_key,
            "an IN list opens the files of each of its keys",
        ),
        (
            "id = 5 OR id = 9",
            vec![5, 9],
            files_of_one_key,
            "an OR of equalities opens the files of their keys",
        ),
        (
            "id % 4 IN (2, 3) AND id < 20",
            expect(&|id| id % 4 >= 2 && id < 20),
            2 * files_of_one_key,
            "a conjunction keeps the keys its key filter allows",
        ),
        (
            "id > 2990",
            expect(&|id| id > 2990),
            all_files,
            "a range filter fixes no key, so no file is skipped by its key",
        ),
        (
            "id % 4 = 7",
            Vec::new(),
            0,
            "a key no row has opens no file",
        ),
    ] {
        assert_eq!(
            ids_and_files_where(&table, filter).await,
            (expected, files),
            "{why} (WHERE {filter})"
        );
    }
}

/// A partitioned dataset under `runtime.params.cayenne_vnext` keeps its rows in one
/// table with one schema, so its schema evolves in place as an unpartitioned
/// dataset's does, except for a column its key reads: each file's tag was computed
/// at that column's type.
#[tokio::test]
async fn a_partitioned_dataset_in_the_location_evolves_in_place_except_its_key_columns() {
    use arrow_tools::schema_evolution::WideningPlan;

    let base = tempfile::tempdir().expect("temp dir");
    let name = "evolving";
    let source = partitioned_in_location(
        base.path(),
        name,
        Mode::File,
        RefreshMode::Append,
        &["id % 4"],
    );
    let (accelerator, table) = start(&source).await;
    load(&accelerator, &source, &table, 0..3_000).await;

    let relax_key = WideningPlan {
        added_columns: Vec::new(),
        widened_columns: Vec::new(),
        relaxed_nullability: vec!["id".to_string()],
        evolved_schema: Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ])),
    };
    let error = accelerator
        .evolve_table_schema(name, &source, &relax_key)
        .await
        .expect_err("a column the key reads keeps its type");
    assert_eq!(
        error.to_string(),
        format!(
            "Invalid Cayenne acceleration configuration: Cannot evolve Cayenne schema for '{name}' in place: The column `id` is part of the dataset's primary key, a unique or index constraint, or its `partition_by`, and cannot be relaxed from non-nullable to nullable"
        ),
    );

    let add_and_relax = WideningPlan {
        added_columns: vec![Arc::new(Field::new("added", DataType::Utf8, true))],
        widened_columns: Vec::new(),
        relaxed_nullability: vec!["v".to_string()],
        evolved_schema: Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, true),
            Field::new("added", DataType::Utf8, true),
        ])),
    };
    accelerator
        .evolve_table_schema(name, &source, &add_and_relax)
        .await
        .expect("a column the key does not read evolves in place");
    let stored = accelerator
        .catalog_for_source(&source)
        .await
        .expect("the dataset's catalog")
        .get_table(name)
        .await
        .expect("the dataset's table");
    let fields: Vec<(&str, bool)> = stored
        .schema
        .fields()
        .iter()
        .map(|field| (field.name().as_str(), field.is_nullable()))
        .collect();
    assert_eq!(
        (fields, stored.vortex_config.partition_spec.is_some()),
        (vec![("id", false), ("v", true), ("added", true)], true),
        "the stored schema evolved and the table kept its key"
    );
}

/// A dataset under `runtime.params.cayenne_vnext` refuses to gain a column under
/// the prefix of the columns its files store for JSON keys, at a restart that
/// evolves its schema and at a reopen that widens it: the files written before
/// it would read the stored values for it instead of NULL.
#[tokio::test]
async fn a_dataset_in_the_location_refuses_a_column_under_the_json_key_column_prefix() {
    use arrow_tools::schema_evolution::WideningPlan;

    let base = tempfile::tempdir().expect("temp dir");
    let name = "reserved";
    let source = dataset(base.path(), name, "enabled", Mode::File);
    let (accelerator, table) = start(&source).await;
    load(&accelerator, &source, &table, 0..100).await;

    let reserved = "__cayenne_json_key:v1:10:attributes:url.path";
    let add_reserved = WideningPlan {
        added_columns: vec![Arc::new(Field::new(reserved, DataType::Utf8, true))],
        widened_columns: Vec::new(),
        relaxed_nullability: Vec::new(),
        evolved_schema: Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new(reserved, DataType::Utf8, true),
        ])),
    };
    let error = accelerator
        .evolve_table_schema(name, &source, &add_reserved)
        .await
        .expect_err("a column under the reserved prefix is refused");
    assert_eq!(
        error.to_string(),
        format!(
            "Invalid Cayenne acceleration configuration: Cannot evolve Cayenne schema for '{name}' in place: column '{reserved}' starts with `__cayenne_json_key:`, a prefix Cayenne reserves for the columns it stores for JSON keys. Rename the column in the source. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        ),
    );

    let stored = accelerator
        .catalog_for_source(&source)
        .await
        .expect("the dataset's catalog")
        .get_table(name)
        .await
        .expect("the dataset's table");
    assert!(
        cayenne::metastore_layout::is_object_native_data_path(&stored.path),
        "the dataset's data is in the location: {}",
        stored.path
    );
    let fields: Vec<(&str, &DataType)> = stored
        .schema
        .fields()
        .iter()
        .map(|field| (field.name().as_str(), field.data_type()))
        .collect();
    assert_eq!(
        fields,
        vec![("id", &DataType::Int64), ("v", &DataType::Int64)],
        "a refused schema change leaves the stored schema as it was"
    );

    // A start whose source has gained the column, under a policy that evolves
    // the schema, reopens the table with it: the reopen refuses it too.
    drop(table);
    drop(accelerator);
    let evolving = dataset(base.path(), name, "enabled", Mode::File)
        .with_on_schema_change(runtime_acceleration::OnSchemaChange::AppendNewColumns);
    let Err(error) = create_with(
        &Arc::new(CayenneAccelerator::new()),
        &evolving,
        Arc::clone(&add_reserved.evolved_schema),
    )
    .await
    else {
        panic!("a reopen that adds a column under the reserved prefix is refused");
    };
    let refusal = format!(
        "Invalid operation: Cannot evolve the schema of table '{name}' in place: column '{reserved}' starts with `__cayenne_json_key:`, a prefix Cayenne reserves for the columns it stores for JSON keys. Rename the column in the source. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    );
    assert!(
        error.to_string().contains(&refusal),
        "the reopen's refusal names the column and the fix: {error}"
    );

    // The table opens as it was, with its rows.
    let (accelerator, table) = start(&source).await;
    assert_eq!(row_count(&table).await, 100, "the table keeps its rows");
    let stored = accelerator
        .catalog_for_source(&source)
        .await
        .expect("the dataset's catalog")
        .get_table(name)
        .await
        .expect("the dataset's table");
    let fields: Vec<(&str, &DataType)> = stored
        .schema
        .fields()
        .iter()
        .map(|field| (field.name().as_str(), field.data_type()))
        .collect();
    assert_eq!(
        fields,
        vec![("id", &DataType::Int64), ("v", &DataType::Int64)],
        "a refused reopen leaves the stored schema as it was"
    );
}

/// A partitioned dataset under `runtime.params.cayenne_vnext` keeps the key its
/// files are tagged with. A reformatted expression is the same key; any other key,
/// or none, is refused with the fix unless the dataset is rebuilt from its source,
/// and `mode: file_create` reloads it under the new key.
#[tokio::test]
async fn a_partitioned_dataset_in_the_location_keeps_its_key_until_reloaded() {
    let base = tempfile::tempdir().expect("temp dir");
    let name = "rekeyed";
    let first = partitioned_in_location(
        base.path(),
        name,
        Mode::File,
        RefreshMode::Append,
        &["id % 4"],
    );
    let (accelerator, table) = start(&first).await;
    load(&accelerator, &first, &table, 0..3_000).await;
    drop((accelerator, table));

    let reformatted = partitioned_in_location(
        base.path(),
        name,
        Mode::File,
        RefreshMode::Append,
        &["  id   %  4 "],
    );
    let (accelerator, table) = start(&reformatted).await;
    assert_eq!(
        row_count(&table).await,
        3_000,
        "a reformatted key keeps the table"
    );
    drop((accelerator, table));

    for (expressions, configured) in [
        (&["id % 8"][..], r#"'partition_by: [{"k0": "id % 8"}]'"#),
        (&[][..], "no 'partition_by'"),
    ] {
        let changed = partitioned_in_location(
            base.path(),
            name,
            Mode::File,
            RefreshMode::Append,
            expressions,
        );
        let accelerator = Arc::new(CayenneAccelerator::new());
        let registry = Arc::new(AcceleratorEngineRegistry::new());
        registry
            .register_accelerator_engine(
                Engine::Cayenne,
                Arc::clone(&accelerator) as Arc<dyn DataAccelerator>,
            )
            .await;
        accelerator.init(&changed).await.expect("init");
        let acceleration = changed.acceleration().expect("acceleration").clone();
        let error = registry
            .create_accelerator_table(
                TableReference::bare(name),
                schema(),
                None,
                &acceleration,
                changed.secrets(),
                Some(&changed),
                Arc::new(SessionContext::new()),
            )
            .await
            .expect_err("another key is refused");
        let data_accelerator_api::Error::EngineRejectedConfiguration { source } = error else {
            panic!("refused as configuration, not retried: {error:?}");
        };
        assert_eq!(
            source.to_string(),
            format!(
                r#"Failed to load dataset {name} (cayenne): its acceleration data was written with 'partition_by: [{{"k0": "id % 4"}}]', but the dataset now sets {configured}. Cayenne does not re-partition existing acceleration data. To keep using the existing data, set 'partition_by: [{{"k0": "id % 4"}}]'. To apply the new 'partition_by' instead, start Spice once with `acceleration.mode: file_create` to reload the dataset from the source. See: https://spiceai.org/docs/features/data-acceleration/partitioning"#
            ),
            "partition_by {expressions:?}"
        );
    }

    let rebuilt = partitioned_in_location(
        base.path(),
        name,
        Mode::File,
        RefreshMode::Full,
        &["id % 8"],
    );
    let accelerator = Arc::new(CayenneAccelerator::new());
    let registry = Arc::new(AcceleratorEngineRegistry::new());
    registry
        .register_accelerator_engine(
            Engine::Cayenne,
            Arc::clone(&accelerator) as Arc<dyn DataAccelerator>,
        )
        .await;
    accelerator.init(&rebuilt).await.expect("init");
    let acceleration = rebuilt.acceleration().expect("acceleration").clone();
    let error = registry
        .create_accelerator_table(
            TableReference::bare(name),
            schema(),
            None,
            &acceleration,
            rebuilt.secrets(),
            Some(&rebuilt),
            Arc::new(SessionContext::new()),
        )
        .await
        .expect_err("a dataset rebuilt from its source is rebuilt under the new key");
    assert!(
        matches!(error, data_accelerator_api::Error::RebuildRequired { .. }),
        "the runtime rebuilds it: {error:?}"
    );
    drop((accelerator, registry));

    let reloaded = partitioned_in_location(
        base.path(),
        name,
        Mode::FileCreate,
        RefreshMode::Append,
        &["id % 8"],
    );
    let (accelerator, table) = start(&reloaded).await;
    assert_eq!(row_count(&table).await, 0, "file_create starts empty");
    load(&accelerator, &reloaded, &table, 0..800).await;
    let tags = file_tags(&accelerator, &reloaded).await;
    let distinct: std::collections::BTreeSet<_> = tags.iter().flatten().collect();
    assert_eq!(
        (tags.iter().all(Option::is_some), distinct.len()),
        (true, 8),
        "reloaded under the new key: {tags:?}"
    );
}

/// The planner must recognize a keyless write through the registration
/// layers, and keep counting superseded rows for a keyed write.
#[tokio::test]
async fn append_duplicate_handling_matches_the_opened_table() {
    use datafusion_table_providers::util::column_reference::ColumnReference;

    for (key, expected_ids) in [(None, vec![1, 1]), (Some("id"), vec![1])] {
        let base = tempfile::tempdir().expect("directory");
        let mut source = dataset(base.path(), "orders", "disabled", Mode::File);
        let mut acceleration = source.acceleration().expect("acceleration").clone();
        acceleration.primary_key = key.map(|name| ColumnReference::new(vec![name.to_string()]));
        source.set_acceleration(acceleration);
        let (_accelerator, table) = start(&source).await;
        assert_eq!(
            data_accelerator_api::hooks::append_keeps_duplicates(table.as_ref()),
            key.is_none(),
            "key {key:?}"
        );

        let ctx = SessionContext::new();
        ctx.register_table("orders", Arc::clone(&table))
            .expect("register");
        ctx.sql("INSERT INTO orders VALUES (1, 10), (1, 11)")
            .await
            .expect("plan the insert")
            .collect()
            .await
            .expect("append two copies of the key");
        assert_eq!(scanned_ids(&table).await, expected_ids, "key {key:?}");
    }
}

/// regression test: an `UPDATE` of a partitioned table's primary key, planned
/// before an `INSERT` creates another partition, checks its new key against
/// that partition when it runs. Partitioned by `v`, so the row inserted after
/// planning is in a partition the plan never saw.
#[tokio::test]
async fn a_partitioned_key_update_checks_a_partition_created_after_it_was_planned() {
    let base = tempfile::tempdir().expect("directory");
    let mut source = dataset(base.path(), "orders", "disabled", Mode::File);
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.primary_key = Some(
        datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
            "id".to_string(),
        ]),
    );
    acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
        name: "v".into(),
        expression: "v".into(),
    }];
    source.set_acceleration(acceleration);
    let (accelerator, table) = start(&source).await;
    load(&accelerator, &source, &table, 1..2).await;
    let ctx = SessionContext::new();
    ctx.register_table("orders", Arc::clone(&table))
        .expect("register");

    let update = ctx
        .sql("UPDATE orders SET id = 2 WHERE id = 1")
        .await
        .expect("plan the update")
        .create_physical_plan()
        .await
        .expect("plan the update");
    ctx.sql("INSERT INTO orders VALUES (2, 20)")
        .await
        .expect("plan the insert")
        .collect()
        .await
        .expect("insert into a new partition");

    let error = collect(update, ctx.task_ctx())
        .await
        .expect_err("the new key is stored in the partition created after planning")
        .to_string();
    assert!(
        error.contains(
            "Failed to update dataset 'orders': the new 'id' of 1 row matches a key already stored, so nothing was changed."
        ),
        "{error}"
    );
    assert_eq!(scanned_ids(&table).await, vec![1, 2]);
}

/// Log-shaped rows for an append-only log table, hourly partitions, clustered
/// on one string column: a timestamp, a severity, a body of a few hundred bytes,
/// a scope name (the cluster column), resource and log attributes rendered as
/// JSON text, and trace and span ids. Seeded, so every run writes the same rows.
mod log_rows {
    use super::{Arc, Field, RecordBatch, Schema, SchemaRef};
    use arrow::array::{Int32Array, StringArray, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, TimeUnit};

    pub(super) const SCOPES: [&str; 8] = [
        "io.opentelemetry.http-server",
        "io.opentelemetry.grpc-client",
        "io.opentelemetry.jdbc",
        "app.checkout.service",
        "app.inventory.worker",
        "app.payments.gateway",
        "app.search.indexer",
        "app.auth.session",
    ];
    const SERVICES: [&str; 6] = [
        "checkout",
        "inventory",
        "payments",
        "search",
        "auth",
        "frontend",
    ];
    const SEVERITIES: [(&str, i32); 4] = [("INFO", 9), ("WARN", 13), ("ERROR", 17), ("DEBUG", 5)];
    const PHRASES: [&str; 6] = [
        "upstream responded after retry with a partial payload and the cache was refreshed",
        "connection pool saturated, request queued behind in-flight work for the same tenant",
        "user session validated against the identity provider and the token was renewed",
        "background job checkpointed its cursor and scheduled the next batch of work items",
        "slow query detected on the primary replica, plan cached for subsequent executions",
        "rate limiter admitted the request after the burst window drained to its floor",
    ];

    pub(super) fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("severity_text", DataType::Utf8, false),
            Field::new("severity_number", DataType::Int32, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("scope_name", DataType::Utf8, false),
            Field::new("service_name", DataType::Utf8, false),
            Field::new("resource_attributes", DataType::Utf8, false),
            Field::new("log_attributes", DataType::Utf8, false),
            Field::new("trace_id", DataType::Utf8, false),
            Field::new("span_id", DataType::Utf8, false),
        ]))
    }

    /// `SplitMix64`: deterministic, dependency-free.
    fn mix(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    fn pick<T: Copy>(values: &[T], r: u64) -> T {
        values[usize::try_from(r % values.len() as u64).expect("index fits")]
    }

    /// The timestamp of row `row` of a corpus of `total` rows spread evenly
    /// over `hours` hours, in microseconds: distinct for every row while
    /// `total` is below one row per microsecond, so it identifies the row.
    pub(super) fn timestamp_micros(row: u64, total: u64, hours: u64) -> i64 {
        const BASE_MICROS: i64 = 1_765_000_800_000_000; // an hour boundary
        BASE_MICROS + i64::try_from(row * (hours * 3_600_000_000) / total).expect("fits")
    }

    /// Rows `first..first + count` of a corpus of `total` rows whose
    /// timestamps spread evenly over `hours` hours.
    pub(super) fn batch(seed: u64, first: u64, count: u64, total: u64, hours: u64) -> RecordBatch {
        let capacity = usize::try_from(count).expect("a row count that fits in memory");
        let mut ts = Vec::with_capacity(capacity);
        let mut sev_text = Vec::with_capacity(capacity);
        let mut sev_num = Vec::with_capacity(capacity);
        let mut body = Vec::with_capacity(capacity);
        let mut scope = Vec::with_capacity(capacity);
        let mut service = Vec::with_capacity(capacity);
        let mut resource = Vec::with_capacity(capacity);
        let mut attrs = Vec::with_capacity(capacity);
        let mut trace = Vec::with_capacity(capacity);
        let mut span = Vec::with_capacity(capacity);
        for row in first..first + count {
            let r = mix(seed ^ row);
            let r2 = mix(r);
            let r3 = mix(r2);
            ts.push(timestamp_micros(row, total, hours));
            let (text, number) = pick(&SEVERITIES, r);
            sev_text.push(text);
            sev_num.push(number);
            let svc = pick(&SERVICES, r >> 8);
            service.push(svc);
            scope.push(pick(&SCOPES, r >> 16));
            body.push(format!(
                "{svc}: {} {} /api/v1/orders/{} status={} duration_ms={} tenant=t-{:04} region=us-west-{} attempt={} detail=\"{}; {}\"",
                pick(&["GET", "POST", "PUT", "DELETE"], r >> 24),
                pick(&["completed", "failed", "retried"], r >> 28),
                r2 % 10_000_000,
                pick(&[200, 201, 204, 400, 404, 500, 503], r >> 32),
                r2 % 5_000,
                r3 % 2_000,
                r3 % 3,
                r3 % 4,
                pick(&PHRASES, r2 >> 8),
                pick(&PHRASES, r3 >> 8),
            ));
            resource.push(format!(
                "{{\"service.name\":\"{svc}\",\"service.version\":\"1.{}.{}\",\"host.name\":\"node-{:03}\",\"k8s.pod.name\":\"{svc}-{:08x}\",\"k8s.namespace.name\":\"prod\",\"cloud.region\":\"us-west-{}\"}}",
                r % 7, r2 % 20, r3 % 128, r3 >> 32, r3 % 3
            ));
            attrs.push(format!(
                "{{\"http.method\":\"GET\",\"http.status_code\":{},\"thread.id\":{},\"code.function\":\"handle_{}\"}}",
                pick(&[200, 404, 500], r2 >> 40),
                r3 % 512,
                r2 % 64
            ));
            trace.push(format!("{r:016x}{r2:016x}"));
            span.push(format!("{r3:016x}"));
        }
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(TimestampMicrosecondArray::from(ts).with_timezone("UTC")),
                Arc::new(StringArray::from(sev_text)),
                Arc::new(Int32Array::from(sev_num)),
                Arc::new(StringArray::from(body)),
                Arc::new(StringArray::from(scope)),
                Arc::new(StringArray::from(service)),
                Arc::new(StringArray::from(resource)),
                Arc::new(StringArray::from(attrs)),
                Arc::new(StringArray::from(trace)),
                Arc::new(StringArray::from(span)),
            ],
        )
        .expect("log batch")
    }
}

/// An append-only log table under `runtime.params.cayenne_vnext`: hourly
/// partitions on `date_trunc('hour', timestamp)`, clustered on `scope_name`,
/// with `extra` acceleration params.
fn log_table(base: &Path, name: &str, extra: &[(&str, &str)]) -> TestAccelerationSource {
    let mut source = partitioned_in_location(
        base,
        name,
        Mode::File,
        RefreshMode::Append,
        &["date_trunc('hour', timestamp)"],
    );
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration
        .params
        .insert("cayenne_cluster_by".to_string(), "scope_name".to_string());
    for (key, value) in extra {
        acceleration
            .params
            .insert((*key).to_string(), (*value).to_string());
    }
    source.set_acceleration(acceleration);
    // A `sink:` dataset, as the OTLP logs endpoint writes: its appends take the
    // stream-append write profile, which inlines them.
    source.with_connector_name("sink")
}

/// The inline tier's own counts, read from the metastore.
async fn inline_stats(
    accelerator: &CayenneAccelerator,
    source: &TestAccelerationSource,
) -> (cayenne::metadata::InlinedDataStats, usize) {
    let catalog = accelerator
        .catalog_for_source(source)
        .await
        .expect("the dataset's catalog");
    let table = catalog
        .get_table(&source.name().to_string())
        .await
        .expect("the dataset's table");
    let stats = catalog
        .get_inlined_data_stats(&table.table_id)
        .await
        .expect("inline stats");
    let files = catalog
        .get_snapshot_files(&table.table_id, &table.current_snapshot_id)
        .await
        .expect("the snapshot's files")
        .len();
    (stats, files)
}

/// Regression test for #17599: reopening an append-only log table (hourly
/// partitions, clustered on one string column) whose inline tier holds far more
/// rows than its flush caps allow.
///
/// The inline tier is filled while its flush caps are raised out of reach, the
/// state a flush that stopped moving rows leaves behind. The table is then
/// reopened, as a restart would, with flush caps about a quarter of the tier's
/// rows, and scanned once.
/// Decoding the whole inline tier into the inline view cache takes about six
/// times its stored bytes for these rows, and nothing bounded it, so a large
/// enough tier exhausted the process at every start. After the reopen and a
/// scan, the scan returns every appended row exactly once, the cache holds at
/// most four times the stored bytes, and a further reopen still returns every
/// row exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reopening_a_large_inline_tier_keeps_the_inline_cache_within_budget() {
    const ROWS: u64 = 250_000;
    const ROWS_PER_APPEND: u64 = 4_096;
    const HOURS: u64 = 3;
    const BUDGET_PER_STORED_BYTE: u64 = 4;
    // Large enough that no cap trips while filling.
    const NEVER: &str = "1000000000000";
    let base = tempfile::tempdir().expect("temp dir");
    let name = "otel_logs";
    let holding = log_table(
        base.path(),
        name,
        &[
            ("cayenne_inline_flush_max_rows", NEVER),
            ("cayenne_inline_flush_max_segments", NEVER),
            ("cayenne_inline_flush_max_bytes", NEVER),
        ],
    );
    let accelerator = Arc::new(CayenneAccelerator::new());
    let table = create_with(&accelerator, &holding, log_rows::schema())
        .await
        .expect("create the log table");
    // The change-stream append the OTLP sink drives (`change_sink.rs`).
    let writer = spice_table::find_concrete::<cayenne::CayenneTableProvider>(
        table.as_ref(),
        spice_table::LayerWalk::Passthrough,
    )
    .expect("the dataset is a Cayenne table");
    let ctx = SessionContext::new();
    let mut first = 0;
    while first < ROWS {
        let count = ROWS_PER_APPEND.min(ROWS - first);
        let batch = log_rows::batch(0x5EED, first, count, ROWS, HOURS);
        let input: datafusion::physical_plan::SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                log_rows::schema(),
                futures::stream::iter([Ok(batch)]),
            ),
        );
        writer
            .write_cdc_append_stream(input, &ctx.task_ctx())
            .await
            .expect("append")
            .finish()
            .await
            .expect("finish the append");
        first += count;
    }
    let (stats, files_before) = inline_stats(&accelerator, &holding).await;
    assert_eq!(
        (
            u64::try_from(stats.record_count).expect("non-negative"),
            files_before
        ),
        (ROWS, 0),
        "every appended row must be in the inline tier, and none in a data file, before the \
         reopen, or this test does not reach the state it is about"
    );
    // The process the inline tier outlives: everything in memory is gone.
    // Background work can keep the dropped accelerator alive for a while, and
    // the writer lease tells two runs of an instance apart by process, so
    // unless it hands the lease back, its next renewal takes the lease from
    // the reopened table.
    accelerator.release_writer_leases().await;
    drop((table, accelerator));
    let budget_bytes =
        u64::try_from(stats.ipc_bytes).expect("non-negative") * BUDGET_PER_STORED_BYTE;

    // The reopened table's flush caps are set, so that the tier is over them
    // on every host. Left unset they follow the host's memory and the class
    // of its storage, and on a host with enough memory and a local SSD they
    // are above this tier's rows: the reopen then has nothing to flush, and
    // the scan decodes the whole tier into the cache.
    let reopened = log_table(
        base.path(),
        name,
        &[
            ("cayenne_inline_flush_max_rows", "65536"),
            ("cayenne_inline_flush_max_segments", "256"),
            ("cayenne_inline_flush_max_bytes", "67108864"),
        ],
    );
    let accelerator = Arc::new(CayenneAccelerator::new());
    let table = create_with(&accelerator, &reopened, log_rows::schema())
        .await
        .expect("reopen the log table");
    let ctx = SessionContext::new();
    ctx.register_table("otel_logs", Arc::clone(&table))
        .expect("register");
    // The rows' identities: the seeded timestamps are distinct, so the scan
    // must return exactly the appended timestamps, each once. A missing row and
    // a duplicated one cannot offset.
    let expected: std::collections::HashSet<i64> = (0..ROWS)
        .map(|row| log_rows::timestamp_micros(row, ROWS, HOURS))
        .collect();
    assert_eq!(
        expected.len(),
        usize::try_from(ROWS).expect("fits"),
        "the seeded timestamps must be distinct to identify the rows"
    );
    assert_eq!(
        row_identities(&ctx).await,
        (expected.clone(), 0),
        "the first scan after the reopen must see every appended row exactly once"
    );
    let provider = spice_table::find_concrete::<cayenne::CayenneTableProvider>(
        table.as_ref(),
        spice_table::LayerWalk::Passthrough,
    )
    .expect("the dataset is a Cayenne table");
    let cache_bytes = provider.inline_cache_resident_bytes();
    let (after, files_after) = inline_stats(&accelerator, &reopened).await;
    assert!(
        cache_bytes <= budget_bytes,
        "after reopening {ROWS} inline rows ({} stored bytes) and scanning them, the inline \
         cache holds {cache_bytes} bytes against a {budget_bytes} byte budget, with {} rows \
         still inline and {} data files",
        stats.ipc_bytes,
        after.record_count,
        files_after,
    );

    // Whatever the reopen moved out of the inline tier is durable: a further
    // reopen still sees every row exactly once.
    accelerator.release_writer_leases().await;
    drop((ctx, table, accelerator));
    let accelerator = Arc::new(CayenneAccelerator::new());
    let table = create_with(&accelerator, &reopened, log_rows::schema())
        .await
        .expect("reopen the log table again");
    let ctx = SessionContext::new();
    ctx.register_table("otel_logs", Arc::clone(&table))
        .expect("register");
    assert_eq!(
        row_identities(&ctx).await,
        (expected, 0),
        "a second reopen must see every appended row exactly once"
    );
}

/// The distinct timestamps `otel_logs` returns, in microseconds, and how many
/// rows repeated one. Streams the scan, so the test holds no copy of the rows
/// beside the inline cache it measures.
async fn row_identities(ctx: &SessionContext) -> (std::collections::HashSet<i64>, u64) {
    let mut stream = ctx
        .sql("SELECT timestamp FROM otel_logs")
        .await
        .expect("plan the identity scan")
        .execute_stream()
        .await
        .expect("start the identity scan");
    let mut seen = std::collections::HashSet::new();
    let mut repeated = 0_u64;
    while let Some(batch) = futures::StreamExt::next(&mut stream).await {
        let batch = batch.expect("scan batch");
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .expect("a microsecond timestamp column");
        for value in values {
            if !seen.insert(value.expect("timestamps are not null")) {
                repeated += 1;
            }
        }
    }
    (seen, repeated)
}
