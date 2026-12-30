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

//! Rows a partitioned Cayenne acceleration deleted stay deleted, and the
//! acceleration opens, whatever is written and restarted afterwards (#18359).
//! An append to a partition without a primary key copies the partition's files
//! into a new snapshot, and the deletes, which name a file by its path, have to
//! follow them. Each test compares every row with a list it keeps itself, and
//! runs the shapes that need no copy beside the one that does.
//!
//! `mode: memory` is not among the shapes: Cayenne refuses `partition_by` there.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use accelerator_cayenne::CayenneAccelerator;
use arrow::{
    array::{Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray},
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use cayenne::MetadataCatalog;
use data_accelerator_api::{AccelerationSource, AcceleratorEngineRegistry, DataAccelerator};
use datafusion::{
    common::TableReference,
    datasource::TableProvider,
    execution::context::SessionContext,
    physical_plan::collect,
    prelude::{col, lit},
};
use datafusion_table_providers::util::column_reference::ColumnReference;
use runtime_acceleration::{
    Engine,
    acceleration::{Acceleration, Mode, RefreshMode},
    change_sink::{ChangeBatch, ChangeSink, ChangeSinkContext, Recovery, WriteOptions},
    testing::TestAccelerationSource,
};

use crate::partitioned_keyed_writes::{
    Row, children, crash_partitioned_append, partitioned_wals, rows, schema, sql,
};
use crate::snapshot_restore_over_leftovers::{manager, process, publish};

/// Where a table's data files and their records are: a folder per snapshot
/// beside a `SQLite` metastore, or the state location `runtime.params.cayenne_vnext`
/// uses, where a snapshot names its files and none is copied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Storage {
    Sqlite,
    StateLocation,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Shape {
    pub(crate) partitioned: bool,
    pub(crate) keyed: bool,
    pub(crate) storage: Storage,
}

/// The shape whose appends copy files that deletes name.
const PARTITIONED_WITHOUT_KEY: Shape = Shape {
    partitioned: true,
    keyed: false,
    storage: Storage::Sqlite,
};

fn shapes() -> Vec<Shape> {
    let mut shapes = Vec::new();
    for storage in [Storage::Sqlite, Storage::StateLocation] {
        for partitioned in [true, false] {
            for keyed in [false, true] {
                shapes.push(Shape {
                    partitioned,
                    keyed,
                    storage,
                });
            }
        }
    }
    shapes
}

/// The file-mode acceleration `t (id, w, v)` in `shape`, stored under `dir`.
pub(crate) fn source(dir: &Path, shape: Shape) -> TestAccelerationSource {
    let mut params = vec![(
        "cayenne_metadata_dir".to_string(),
        dir.join("metadata").to_string_lossy().into_owned(),
    )];
    let mut source = TestAccelerationSource::new("t");
    match shape.storage {
        Storage::Sqlite => params.push((
            "cayenne_file_path".to_string(),
            dir.join("data").to_string_lossy().into_owned(),
        )),
        Storage::StateLocation => {
            let state = dir.join("state");
            std::fs::create_dir_all(&state).expect("state directory");
            let location = url::Url::from_directory_path(&state)
                .expect("state location URL")
                .to_string();
            let mut app = app::AppBuilder::new("test")
                .with_runtime_params(
                    [("cayenne_vnext".to_string(), "enabled".to_string())]
                        .into_iter()
                        .collect(),
                )
                .build();
            let check = runtime_state_location::StateLocationCheck::new(&location);
            check.pass(runtime_state_location::StateLocationRole::Writer);
            app.runtime.state = Some(spicepod::component::runtime::RuntimeState {
                location,
                params: None,
            });
            source = source
                .with_app(Arc::new(app))
                .with_state_location_check(check);
        }
    }
    source.with_acceleration(Acceleration {
        enabled: true,
        engine: Engine::Cayenne,
        mode: Mode::File,
        refresh_mode: Some(RefreshMode::Append),
        primary_key: shape
            .keyed
            .then(|| ColumnReference::new(vec!["id".to_string()])),
        partition_by: shape
            .partitioned
            .then(|| spicepod::partitioning::PartitionedBy {
                name: "w".to_string(),
                expression: "w".to_string(),
            })
            .into_iter()
            .collect(),
        params: params.into_iter().collect(),
        ..Default::default()
    })
}

/// `t` in `shape`, stored under `dir`, as a start of the runtime creates or
/// reopens it.
pub(crate) async fn open(
    ctx: &SessionContext,
    dir: &Path,
    shape: Shape,
) -> Result<Arc<dyn TableProvider>, String> {
    open_source(ctx, &source(dir, shape), schema()).await
}

/// The table of `source`, with `schema`, registered as `t`.
async fn open_source(
    ctx: &SessionContext,
    source: &TestAccelerationSource,
    schema: SchemaRef,
) -> Result<Arc<dyn TableProvider>, String> {
    open_in(process().await, ctx, source, schema).await
}

/// The table of `source` in the process of `accelerator`, registered as `t`.
pub(crate) async fn open_in(
    (accelerator, registry): (Arc<CayenneAccelerator>, Arc<AcceleratorEngineRegistry>),
    ctx: &SessionContext,
    source: &TestAccelerationSource,
    schema: SchemaRef,
) -> Result<Arc<dyn TableProvider>, String> {
    accelerator
        .init(source)
        .await
        .map_err(|error| error.to_string())?;
    let acceleration = source.acceleration().expect("acceleration").clone();
    let table = registry
        .create_accelerator_table(
            TableReference::bare("t"),
            schema,
            None,
            &acceleration,
            source.secrets(),
            Some(source),
            Arc::new(ctx.clone()),
        )
        .await
        .map_err(|error| error.to_string())?;
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");
    Ok(table)
}

/// Open `t` again from what is stored, as a restart does.
pub(crate) async fn restart(
    ctx: &SessionContext,
    dir: &Path,
    shape: Shape,
    table: Arc<dyn TableProvider>,
) -> Result<Arc<dyn TableProvider>, String> {
    drop(table);
    ctx.deregister_table("t").expect("deregister");
    open(ctx, dir, shape).await
}

/// The rows of `ids`, as [`insert`] writes them.
fn written(ids: std::ops::RangeInclusive<i64>) -> impl Iterator<Item = Row> {
    ids.map(|id| (id, id % 2, 0))
}

/// The rows of `ids`, as SQL `VALUES`.
fn values(ids: std::ops::RangeInclusive<i64>) -> String {
    written(ids)
        .map(|(id, w, v)| format!("({id}, {w}, {v})"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Append the rows of `ids` to `t` and to `expected`.
pub(crate) async fn insert(
    ctx: &SessionContext,
    expected: &mut Vec<Row>,
    ids: std::ops::RangeInclusive<i64>,
) {
    sql(
        ctx,
        &format!("INSERT INTO t VALUES {}", values(ids.clone())),
    )
    .await;
    expected.extend(written(ids));
}

/// What removes or replaces the rows with `id <= 5`.
#[derive(Clone, Copy, Debug)]
enum Change {
    Delete,
    Update,
    /// The delete a retention pass runs on the acceleration.
    Retention,
}

async fn change(
    ctx: &SessionContext,
    table: &Arc<dyn TableProvider>,
    expected: &mut Vec<Row>,
    change: Change,
) {
    match change {
        Change::Delete => {
            sql(ctx, "DELETE FROM t WHERE id <= 5").await;
            expected.retain(|(id, _, _)| *id > 5);
        }
        Change::Update => {
            sql(ctx, "UPDATE t SET v = 7 WHERE id <= 5").await;
            for (id, _, v) in expected {
                if *id <= 5 {
                    *v = 7;
                }
            }
        }
        Change::Retention => {
            let plan = table
                .delete_from(&ctx.state(), vec![col("id").lt_eq(lit(5_i64))])
                .await
                .expect("plan the retention delete");
            collect(plan, ctx.task_ctx())
                .await
                .expect("the retention delete");
            expected.retain(|(id, _, _)| *id > 5);
        }
    }
}

/// `None` when `t` holds exactly `expected`; otherwise the ids that differ.
pub(crate) async fn difference(ctx: &SessionContext, expected: &[Row]) -> Option<String> {
    let mut expected = expected.to_vec();
    expected.sort_unstable();
    let found = rows(ctx).await;
    if found == expected {
        return None;
    }
    let ids = |rows: &[Row], other: &[Row]| rows.iter().filter(|row| !other.contains(row)).count();
    Some(format!(
        "{} rows instead of {}: {} that should not be there, {} missing",
        found.len(),
        expected.len(),
        ids(&found, &expected),
        ids(&expected, &found)
    ))
}

/// `changed` is followed by an append, a restart, another append and another
/// restart; every step is compared with the list of rows the statements leave.
async fn rows_stay_changed(changed: Change) {
    let mut wrong = Vec::new();
    for shape in shapes() {
        let dir = tempfile::tempdir().expect("dir");
        let ctx = SessionContext::new();
        let mut expected = Vec::new();
        let mut check = async |step: &str, ctx: &SessionContext, expected: &[Row]| {
            if let Some(difference) = difference(ctx, expected).await {
                wrong.push(format!("{shape:?} after {step}: {difference}"));
            }
        };
        let table = open(&ctx, dir.path(), shape).await.expect("create");
        insert(&ctx, &mut expected, 1..=20).await;
        change(&ctx, &table, &mut expected, changed).await;
        check("the change", &ctx, &expected).await;
        insert(&ctx, &mut expected, 21..=24).await;
        check("an append", &ctx, &expected).await;
        let table = restart(&ctx, dir.path(), shape, table)
            .await
            .expect("restart");
        check("a restart", &ctx, &expected).await;
        insert(&ctx, &mut expected, 25..=28).await;
        check("a second append", &ctx, &expected).await;
        // A delete that names files the appends copied.
        sql(&ctx, "DELETE FROM t WHERE id IN (6, 7, 21)").await;
        expected.retain(|(id, _, _)| ![6, 7, 21].contains(id));
        insert(&ctx, &mut expected, 29..=30).await;
        check("a second delete and a third append", &ctx, &expected).await;
        restart(&ctx, dir.path(), shape, table)
            .await
            .expect("second restart");
        check("a second restart", &ctx, &expected).await;
    }
    assert!(wrong.is_empty(), "{changed:?}:\n{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_rows_stay_deleted_after_appends_and_restarts() {
    rows_stay_changed(Change::Delete).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn updated_rows_stay_updated_after_appends_and_restarts() {
    rows_stay_changed(Change::Update).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_retention_removed_stay_removed_after_appends_and_restarts() {
    rows_stay_changed(Change::Retention).await;
}

/// The table id and current snapshot id of each partition of `t`.
async fn partition_snapshots(table: &Arc<dyn TableProvider>) -> Vec<(String, String)> {
    children(table)
        .await
        .into_iter()
        .map(|(_, child)| {
            let child = child
                .downcast_ref::<cayenne::CayenneTableProvider>()
                .expect("Cayenne partition");
            (child.table_id().to_string(), child.current_snapshot_id())
        })
        .collect()
}

/// The metastore of the table stored under `dir`.
pub(crate) fn catalog(dir: &Path) -> cayenne::CayenneCatalog {
    cayenne::CayenneCatalog::new(format!(
        "sqlite://{}/cayenne.db",
        dir.join("metadata").display()
    ))
    .expect("catalog")
}

/// The folder of the snapshot each partition of `t`, stored under `dir`, reads.
async fn snapshot_folders(dir: &Path, table: &Arc<dyn TableProvider>) -> Vec<PathBuf> {
    let wanted: Vec<_> = partition_snapshots(table)
        .await
        .into_iter()
        .map(|(table_id, snapshot_id)| Path::new(&table_id).join(snapshot_id))
        .collect();
    let mut found = Vec::new();
    let mut pending = vec![dir.join("data")];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(next).expect("read dir").flatten() {
            let path = entry.path();
            if wanted.iter().any(|folder| path.ends_with(folder)) {
                found.push(path);
            } else if path.is_dir() {
                pending.push(path);
            }
        }
    }
    assert_eq!(found.len(), wanted.len(), "a folder for each of {wanted:?}");
    found
}

/// Wait until the cleanup of replaced snapshots removed every folder in `old`.
async fn wait_until_removed(old: &[PathBuf]) {
    for _ in 0..300 {
        if old.iter().all(|folder| !folder.exists()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let left: Vec<_> = old.iter().filter(|folder| folder.exists()).collect();
    panic!("the cleanup of replaced snapshots left {left:?}");
}

/// An append after a delete replaces the partition's snapshot, and the next one
/// replaces that one, whose folder the cleanup then removes. Nothing recorded
/// for it may ask for it at the next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_table_with_deletes_opens_after_its_replaced_snapshots_are_removed() {
    let shape = PARTITIONED_WITHOUT_KEY;
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let mut expected = Vec::new();
    let table = open(&ctx, dir.path(), shape).await.expect("create");
    insert(&ctx, &mut expected, 1..=20).await;
    change(&ctx, &table, &mut expected, Change::Delete).await;
    insert(&ctx, &mut expected, 21..=24).await;
    let replaced = snapshot_folders(dir.path(), &table).await;
    insert(&ctx, &mut expected, 25..=28).await;
    for (table_id, _) in partition_snapshots(&table).await {
        let recorded = catalog(dir.path())
            .get_all_snapshot_sequences(&table_id)
            .await
            .expect("recorded snapshots");
        assert!(
            recorded.is_empty(),
            "records of replaced snapshots: {recorded:?}"
        );
    }
    wait_until_removed(&replaced).await;
    restart(&ctx, dir.path(), shape, table)
        .await
        .expect("the table opens");
    assert_eq!(difference(&ctx, &expected).await, None);
}

/// A table stored with a sequence record for a snapshot that is gone, as versions
/// up to 2.4.5 left one, opens with all its rows: the record of a partition
/// without a primary key stands for no rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_table_stored_with_a_record_of_a_removed_snapshot_opens() {
    let shape = PARTITIONED_WITHOUT_KEY;
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let mut expected = Vec::new();
    let table = open(&ctx, dir.path(), shape).await.expect("create");
    insert(&ctx, &mut expected, 1..=20).await;
    let replaced = snapshot_folders(dir.path(), &table).await;
    let catalog = catalog(dir.path());
    for (table_id, snapshot_id) in partition_snapshots(&table).await {
        catalog
            .set_snapshot_sequence(&table_id, &snapshot_id, 1_000, None)
            .await
            .expect("record the snapshot's sequence");
    }
    insert(&ctx, &mut expected, 21..=24).await;
    wait_until_removed(&replaced).await;
    restart(&ctx, dir.path(), shape, table)
        .await
        .expect("the table opens");
    assert_eq!(difference(&ctx, &expected).await, None);
}

/// An append interrupted before or after the catalog committed it is undone or
/// finished at the next start, and the rows deleted before it stay deleted
/// either way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_rows_stay_deleted_after_an_interrupted_append() {
    let shape = PARTITIONED_WITHOUT_KEY;
    let mut wrong = Vec::new();
    for committed in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let ctx = SessionContext::new();
        let mut expected = Vec::new();
        let table = open(&ctx, dir.path(), shape).await.expect("create");
        insert(&ctx, &mut expected, 1..=20).await;
        change(&ctx, &table, &mut expected, Change::Delete).await;

        let added = [(0, vec![(22, 0, 0)]), (1, vec![(21, 1, 0), (23, 1, 0)])];
        let overlays = crash_partitioned_append(dir.path(), &table, &added, committed).await;
        assert_eq!(overlays, [false, false]);
        assert_eq!(partitioned_wals(dir.path()), 1);
        if committed {
            expected.extend(added.into_iter().flat_map(|(_, rows)| rows));
        }

        restart(&ctx, dir.path(), shape, table)
            .await
            .expect("restart");
        assert_eq!(partitioned_wals(dir.path()), 0);
        let mut check = async |step: &str, expected: &[Row]| {
            if let Some(difference) = difference(&ctx, expected).await {
                wrong.push(format!(
                    "committed: {committed}, after {step}: {difference}"
                ));
            }
        };
        check("the restart", &expected).await;
        insert(&ctx, &mut expected, 25..=28).await;
        check("the next append", &expected).await;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A restore from a snapshot puts a partition's files under another folder, and
/// a full refresh replaces them. Rows deleted before a restore stay deleted, and
/// so do those deleted after either, past the next append and restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleted_rows_stay_deleted_after_a_restore_and_a_refresh() {
    let shape = PARTITIONED_WITHOUT_KEY;
    let root = tempfile::tempdir().expect("dir");
    let (dir, restored) = (root.path().join("writer"), root.path().join("reader"));
    let ctx = SessionContext::new();
    let mut expected = Vec::new();
    let table = open(&ctx, &dir, shape).await.expect("create");
    insert(&ctx, &mut expected, 1..=20).await;
    change(&ctx, &table, &mut expected, Change::Delete).await;
    insert(&ctx, &mut expected, 21..=24).await;
    sql(&ctx, "DELETE FROM t WHERE id IN (6, 21)").await;
    expected.retain(|(id, _, _)| ![6, 21].contains(id));

    let location = root.path().join("snapshots");
    std::fs::create_dir_all(&location).expect("snapshot location");
    let secrets = Arc::new(tokio::sync::RwLock::new(runtime_secrets::Secrets::new()));
    ctx.deregister_table("t").expect("deregister");
    drop(table);
    let (accelerator, _registry) = process().await;
    let writer = manager(&accelerator, &source(&dir, shape), &location, &secrets).await;
    let count = i64::try_from(expected.len()).expect("a row count");
    publish(&writer, &schema(), count).await;
    let (accelerator, registry) = process().await;
    manager(&accelerator, &source(&restored, shape), &location, &secrets)
        .await
        .download_latest_snapshot()
        .await
        .expect("restore")
        .expect("a snapshot is published");
    drop(accelerator);
    drop(registry);
    let table = open(&ctx, &restored, shape)
        .await
        .expect("open the restore");
    assert_eq!(difference(&ctx, &expected).await, None, "after a restore");
    insert(&ctx, &mut expected, 25..=28).await;
    assert_eq!(
        difference(&ctx, &expected).await,
        None,
        "after a restore and an append"
    );

    sql(
        &ctx,
        &format!("INSERT OVERWRITE t VALUES {}", values(200..=220)),
    )
    .await;
    expected = written(200..=220).collect();
    assert_eq!(difference(&ctx, &expected).await, None, "after a refresh");
    sql(&ctx, "DELETE FROM t WHERE id < 210").await;
    expected.retain(|(id, _, _)| *id >= 210);
    insert(&ctx, &mut expected, 221..=222).await;
    restart(&ctx, &restored, shape, table)
        .await
        .expect("restart");
    assert_eq!(
        difference(&ctx, &expected).await,
        None,
        "after a refresh, a delete, an append and a restart"
    );
}

/// The columns of a log table this module's log test reads.
fn log_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("severity_number", DataType::Int32, false),
        Field::new("body", DataType::Utf8, false),
    ]))
}

const MINUTE_MICROS: i64 = 60_000_000;

/// Append log records through the change sink, as the OTLP logs endpoint does,
/// one a minute from minute `minutes.start` on, and their bodies to `expected`.
/// Every second record has severity 5 (DEBUG), the others 9 (INFO).
async fn export(
    sink: &ChangeSink,
    expected: &mut Vec<(i64, String)>,
    minutes: std::ops::Range<i64>,
) {
    let bodies: Vec<_> = minutes.clone().map(|i| format!("record {i:04}")).collect();
    let batch = RecordBatch::try_new(
        log_schema(),
        vec![
            Arc::new(
                TimestampMicrosecondArray::from_iter_values(
                    minutes.clone().map(|i| i * MINUTE_MICROS),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Int32Array::from_iter_values(
                minutes.clone().map(|i| if i % 2 == 0 { 5 } else { 9 }),
            )),
            Arc::new(StringArray::from_iter_values(&bodies)),
        ],
    )
    .expect("log records");
    let receipt = sink
        .reserve()
        .await
        .expect("capacity")
        .submit(
            ChangeBatch::append(log_schema(), vec![batch]).expect("append"),
            WriteOptions {
                recovery: Recovery::Replayable,
                ..WriteOptions::default()
            },
        )
        .expect("admission")
        .wait()
        .await
        .expect("receipt");
    receipt.published().await.expect("published");
    expected.extend(minutes.zip(bodies));
}

/// The bodies `t` returns, sorted.
async fn bodies(ctx: &SessionContext) -> Vec<String> {
    let batches = ctx
        .sql("SELECT body FROM t ORDER BY body")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("bodies");
    let mut bodies = Vec::new();
    for batch in &batches {
        let column = arrow::compute::cast(batch.column(0), &DataType::Utf8).expect("text");
        let column = column.as_any().downcast_ref::<StringArray>().expect("text");
        bodies.extend(column.iter().flatten().map(str::to_string));
    }
    bodies
}

/// A log table in hourly partitions, written as the OTLP logs endpoint writes:
/// records a `DELETE` or a `retention_sql` pass removed stay removed after the
/// next export and a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_log_records_stay_deleted_after_the_next_export() {
    let dir = tempfile::tempdir().expect("dir");
    let mut source = source(dir.path(), PARTITIONED_WITHOUT_KEY).with_connector_name("sink");
    let mut acceleration = source.acceleration().expect("acceleration").clone();
    acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
        name: "expr0".to_string(),
        expression: "date_trunc('hour', timestamp)".to_string(),
    }];
    source.set_acceleration(acceleration);
    let ctx = SessionContext::new();
    let table = open_source(&ctx, &source, log_schema())
        .await
        .expect("create");
    let sink = CayenneAccelerator::new()
        .change_sink(
            ChangeSinkContext::new(TableReference::bare("t"), Arc::clone(&table)),
            &tokio::runtime::Handle::current(),
            2,
        )
        .await
        .expect("bind")
        .expect("sink");
    let kept = |expected: &[(i64, String)]| {
        let mut bodies: Vec<_> = expected.iter().map(|(_, body)| body.clone()).collect();
        bodies.sort_unstable();
        bodies
    };

    // Three hours of records.
    let mut expected = Vec::new();
    export(&sink, &mut expected, 0..180).await;
    let partitioned = spice_table::find_concrete::<
        runtime_table_partition::provider::PartitionTableProvider,
    >(table.as_ref(), spice_table::LayerWalk::Write)
    .expect("partitioned table");
    assert_eq!(partitioned.partition_table_providers().await.len(), 3);
    sql(&ctx, "DELETE FROM t WHERE severity_number = 5").await;
    expected.retain(|(minute, _)| minute % 2 != 0);
    export(&sink, &mut expected, 120..240).await;
    assert_eq!(
        bodies(&ctx).await,
        kept(&expected),
        "after a DELETE and an export"
    );

    // Half of the second hour expires; exports still reach it.
    let cutoff = lit(datafusion::scalar::ScalarValue::TimestampMicrosecond(
        Some(90 * MINUTE_MICROS),
        Some("UTC".into()),
    ));
    let retention = table
        .delete_from(&ctx.state(), vec![col("timestamp").lt(cutoff)])
        .await
        .expect("plan the retention delete");
    collect(retention, ctx.task_ctx())
        .await
        .expect("the retention delete");
    expected.retain(|(minute, _)| *minute >= 90);
    export(&sink, &mut expected, 100..260).await;
    assert_eq!(
        bodies(&ctx).await,
        kept(&expected),
        "after a retention pass and an export"
    );
    sink.begin_close().wait().await.expect("close");

    ctx.deregister_table("t").expect("deregister");
    drop(table);
    open_source(&ctx, &source, log_schema())
        .await
        .expect("restart");
    assert_eq!(bodies(&ctx).await, kept(&expected), "after a restart");
}
