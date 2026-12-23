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

//! Writes to a partitioned Cayenne acceleration with a primary key keep one row
//! per key, whether the key arrives again in an `INSERT` or a CDC update, and
//! the table reopens holding the same rows (#14947). Each table is created
//! through `AcceleratorEngineRegistry::create_accelerator_table`, the runtime's
//! own path, so it carries the constraints and `on_conflict` a dataset gets, and
//! every write goes through the cross-partition coordinator.

use std::{path::Path, sync::Arc};

use accelerator_cayenne::CayenneAccelerator;
use arrow::{
    array::{Array, Int64Array, ListArray, StringArray, StructArray},
    buffer::OffsetBuffer,
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use data_accelerator_api::{AccelerationSource, AcceleratorEngineRegistry, DataAccelerator};
use data_components::cdc;
use datafusion::{
    common::TableReference, datasource::TableProvider, execution::context::SessionContext,
};
use datafusion_table_providers::util::column_reference::ColumnReference;
use runtime_acceleration::{
    Engine,
    acceleration::{Acceleration, Mode, RefreshMode},
    change_sink::{ChangeBatch, ChangeSink, ChangeSinkContext, Recovery, WriteOptions},
    testing::TestAccelerationSource,
};
use tokio::runtime::Handle;

type Row = (i64, i64, i64);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// A file-mode Cayenne acceleration of `t (id, w, v)` partitioned on `w`, keyed
/// on `id` when `keyed`, as the runtime creates it for a `refresh_mode: changes`
/// dataset.
async fn partitioned_table(
    ctx: &SessionContext,
    dir: &Path,
    keyed: bool,
) -> Arc<dyn TableProvider> {
    try_partitioned_table(ctx, dir, keyed, &[])
        .await
        .expect("partitioned table")
}

/// [`partitioned_table`] with extra acceleration `params`, returning the error
/// creating or reopening it reports.
async fn try_partitioned_table(
    ctx: &SessionContext,
    dir: &Path,
    keyed: bool,
    params: &[(&str, &str)],
) -> Result<Arc<dyn TableProvider>, String> {
    let source = TestAccelerationSource::new("t").with_acceleration(partitioned_acceleration(
        dir,
        keyed,
        RefreshMode::Changes,
        params,
    ));
    create_table(ctx, &source).await
}

/// The file-mode acceleration of `t` partitioned on `w`, keyed on `id` when
/// `keyed`, with extra `params`.
fn partitioned_acceleration(
    dir: &Path,
    keyed: bool,
    refresh_mode: RefreshMode,
    params: &[(&str, &str)],
) -> Acceleration {
    Acceleration {
        enabled: true,
        engine: Engine::Cayenne,
        mode: Mode::File,
        refresh_mode: Some(refresh_mode),
        primary_key: keyed.then(|| ColumnReference::new(vec!["id".to_string()])),
        partition_by: vec![spicepod::partitioning::PartitionedBy {
            name: "w".to_string(),
            expression: "w".to_string(),
        }],
        params: [
            (
                "cayenne_file_path".to_string(),
                dir.join("data").to_string_lossy().into_owned(),
            ),
            (
                "cayenne_metadata_dir".to_string(),
                dir.join("metadata").to_string_lossy().into_owned(),
            ),
        ]
        .into_iter()
        .chain(
            params
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
        )
        .collect(),
        ..Default::default()
    }
}

/// Create `source`'s acceleration through the runtime's own path.
async fn create_table(
    ctx: &SessionContext,
    source: &TestAccelerationSource,
) -> Result<Arc<dyn TableProvider>, String> {
    let registry = AcceleratorEngineRegistry::new();
    registry
        .register_accelerator_engine(Engine::Cayenne, Arc::new(CayenneAccelerator::new()))
        .await;
    let acceleration = source.acceleration().expect("acceleration").clone();
    registry
        .create_accelerator_table(
            TableReference::bare("t"),
            schema(),
            None,
            &acceleration,
            source.secrets(),
            Some(source),
            Arc::new(ctx.clone()),
        )
        .await
        .map_err(|error| error.to_string())
}

/// Every row of `t`, ordered.
async fn rows(ctx: &SessionContext) -> Vec<Row> {
    let batches = ctx
        .sql("SELECT id, w, v FROM t ORDER BY id, w, v")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("rows");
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
            let (id, w, v) = (column(batch, 0), column(batch, 1), column(batch, 2));
            (0..batch.num_rows())
                .map(|row| (id.value(row), w.value(row), v.value(row)))
                .collect::<Vec<_>>()
        })
        .collect()
}

async fn sql(ctx: &SessionContext, statement: &str) {
    ctx.sql(statement)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("statement");
}

/// Reopen `t` from its data directory, as a restart does.
async fn reopen(ctx: &SessionContext, dir: &Path, keyed: bool, table: Arc<dyn TableProvider>) {
    drop(table);
    ctx.deregister_table("t").expect("deregister");
    let reopened = partitioned_table(ctx, dir, keyed).await;
    ctx.register_table("t", reopened)
        .expect("register reopened");
}

/// A CDC change batch: `op` (`u` or `d`) for each row.
fn changes(schema: &SchemaRef, op: &str, rows: &[Row]) -> cdc::ChangeBatch {
    let data = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .expect("source rows");
    let count = i32::try_from(rows.len()).expect("row count");
    let keys = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Utf8, false)),
        OffsetBuffer::new((0..=count).collect::<Vec<_>>().into()),
        Arc::new(StringArray::from(vec!["id"; rows.len()])),
        None,
    )
    .expect("source primary keys");
    let record = RecordBatch::try_new(
        Arc::new(cdc::changes_schema(schema)),
        vec![
            Arc::new(StringArray::from(vec![op; rows.len()])),
            Arc::new(keys),
            Arc::new(StructArray::from(data)),
        ],
    )
    .expect("source changes");
    cdc::ChangeBatch::try_new(record).expect("CDC batch")
}

async fn apply(sink: &ChangeSink, batch: cdc::ChangeBatch) {
    let receipt = sink
        .reserve()
        .await
        .expect("capacity")
        .submit(
            ChangeBatch::cdc(batch),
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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_insert_of_a_stored_key_replaces_its_row() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let table = partitioned_table(&ctx, dir.path(), true).await;
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");

    sql(&ctx, "INSERT INTO t VALUES (1, 1, 0), (2, 0, 0), (3, 1, 0)").await;
    sql(&ctx, "INSERT INTO t VALUES (1, 1, 1)").await;
    assert_eq!(rows(&ctx).await, [(1, 1, 1), (2, 0, 0), (3, 1, 0)]);
    sql(&ctx, "INSERT INTO t VALUES (1, 1, 2), (2, 0, 2)").await;
    assert_eq!(rows(&ctx).await, [(1, 1, 2), (2, 0, 2), (3, 1, 0)]);

    reopen(&ctx, dir.path(), true, table).await;
    assert_eq!(rows(&ctx).await, [(1, 1, 2), (2, 0, 2), (3, 1, 0)]);
}

/// A keyed, partitioned sink dataset (as an OTLP metrics dataset is) validates
/// every write's keys through each partition's automatic primary-key index,
/// from a partition's first write on, and still keeps one row per key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_sink_validates_every_write_through_the_index() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let source = TestAccelerationSource::new("t")
        .with_connector_name(runtime_acceleration::acceleration::SINK_CONNECTOR)
        .with_allows_write(true)
        .with_acceleration(partitioned_acceleration(
            dir.path(),
            true,
            RefreshMode::Append,
            &[],
        ));
    let table = create_table(&ctx, &source)
        .await
        .expect("partitioned sink table");
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");

    sql(&ctx, "INSERT INTO t VALUES (1, 0, 0), (2, 0, 0)").await;
    sql(&ctx, "INSERT INTO t VALUES (1, 0, 1), (3, 0, 1)").await;
    sql(&ctx, "INSERT INTO t VALUES (2, 0, 2), (4, 1, 2)").await;
    assert_eq!(
        rows(&ctx).await,
        [(1, 0, 1), (2, 0, 2), (3, 0, 1), (4, 1, 2)]
    );

    let validated: Vec<(i64, u64)> = children(&table)
        .await
        .into_iter()
        .map(|(w, child)| {
            let provider = spice_table::find_concrete::<cayenne::CayenneTableProvider>(
                child.as_ref(),
                spice_table::LayerWalk::Write,
            )
            .expect("a Cayenne partition");
            (w, provider.indexed_upsert_batches())
        })
        .collect();
    assert_eq!(
        validated,
        [(0, 3), (1, 1)],
        "each partition validates every write it takes through its index"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_updates_and_deletes_keep_one_row_per_key() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let table = partitioned_table(&ctx, dir.path(), true).await;
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");
    let sink = CayenneAccelerator::new()
        .change_sink(
            ChangeSinkContext::new(TableReference::bare("t"), Arc::clone(&table)),
            &Handle::current(),
            2,
        )
        .await
        .expect("bind")
        .expect("sink");
    let schema = schema();

    let initial: Vec<Row> = (1..=8).map(|id| (id, id % 2, 0)).collect();
    apply(&sink, changes(&schema, "u", &initial)).await;
    apply(&sink, changes(&schema, "u", &[(1, 1, 1), (2, 0, 1)])).await;
    apply(&sink, changes(&schema, "u", &[(1, 1, 2), (4, 0, 2)])).await;
    apply(&sink, changes(&schema, "d", &[(3, 1, 0), (6, 0, 0)])).await;
    // A deleted key that comes back is one row again.
    apply(&sink, changes(&schema, "u", &[(3, 1, 9)])).await;

    let expected = [
        (1, 1, 2),
        (2, 0, 1),
        (3, 1, 9),
        (4, 0, 2),
        (5, 1, 0),
        (7, 1, 0),
        (8, 0, 0),
    ];
    assert_eq!(rows(&ctx).await, expected);
    sink.begin_close().wait().await.expect("close");

    reopen(&ctx, dir.path(), true, table).await;
    assert_eq!(rows(&ctx).await, expected);
}

/// Each round updates every key, so each partition publishes one more
/// protected snapshot per round.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_updates_of_every_key_keep_one_row_per_key() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let table = partitioned_table(&ctx, dir.path(), true).await;
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");
    let sink = CayenneAccelerator::new()
        .change_sink(
            ChangeSinkContext::new(TableReference::bare("t"), Arc::clone(&table)),
            &Handle::current(),
            2,
        )
        .await
        .expect("bind")
        .expect("sink");
    let schema = schema();

    let round = |v: i64| (1..=40).map(|id| (id, id % 4, v)).collect::<Vec<Row>>();
    for v in 0..12 {
        apply(&sink, changes(&schema, "u", &round(v))).await;
    }
    assert_eq!(rows(&ctx).await, round(11));
    sink.begin_close().wait().await.expect("close");

    reopen(&ctx, dir.path(), true, table).await;
    assert_eq!(rows(&ctx).await, round(11));
}

/// Without a primary key, a partitioned table appends: a repeated row is
/// stored again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unkeyed_partitioned_table_keeps_every_row() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let table = partitioned_table(&ctx, dir.path(), false).await;
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");

    sql(&ctx, "INSERT INTO t VALUES (1, 1, 0), (2, 0, 0)").await;
    sql(&ctx, "INSERT INTO t VALUES (1, 1, 0), (3, 1, 5)").await;
    let expected = [(1, 1, 0), (1, 1, 0), (2, 0, 0), (3, 1, 5)];
    assert_eq!(rows(&ctx).await, expected);

    reopen(&ctx, dir.path(), false, table).await;
    assert_eq!(rows(&ctx).await, expected);
}

/// The partition children of `table`, each with the `w` its rows hold.
async fn children(table: &Arc<dyn TableProvider>) -> Vec<(i64, Arc<dyn TableProvider>)> {
    let partitioned = spice_table::find_concrete::<
        runtime_table_partition::provider::PartitionTableProvider,
    >(table.as_ref(), spice_table::LayerWalk::Write)
    .expect("partitioned table");
    let mut children = Vec::new();
    for child in partitioned.partition_table_providers().await {
        let ctx = SessionContext::new();
        ctx.register_table("c", Arc::clone(&child))
            .expect("register child");
        let batches = ctx
            .sql("SELECT DISTINCT w FROM c")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("partition value");
        let w = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("w")
            .value(0);
        children.push((w, child));
    }
    children.sort_by_key(|(w, _)| *w);
    children
}

/// Stop the cross-partition coordinator's steps for one write partway, as a
/// crash would: write the top-level partitioned WAL and move each partition's
/// staged files into its target, then, when `committed`, run the shared catalog
/// transaction. The receipts and their payloads are leaked, not dropped, so no
/// cleanup runs.
async fn crash_partitioned_append(
    dir: &Path,
    table: &Arc<dyn TableProvider>,
    writes: &[(i64, Vec<Row>)],
    committed: bool,
) -> Vec<bool> {
    use cayenne::{CayenneCatalog, CayenneTableProvider, PartitionedWal, PartitionedWalEntry};

    let catalog = CayenneCatalog::new(format!(
        "sqlite://{}/cayenne.db",
        dir.join("metadata").display()
    ))
    .expect("catalog");
    let children = children(table).await;
    let schema = schema();
    let mut prepared = Vec::new();
    for (w, rows) in writes {
        let (_, child) = children
            .iter()
            .find(|(value, _)| value == w)
            .expect("a partition for each write");
        let cayenne = child
            .downcast_ref::<CayenneTableProvider>()
            .expect("Cayenne partition");
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .expect("rows");
        let stream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter(vec![Ok(batch)]),
            ),
        );
        prepared.push(
            cayenne
                .begin_deferred_snapshot_append(stream, 1)
                .await
                .expect("stage partition append"),
        );
    }
    let table_root = dir.join("data").join("t");
    PartitionedWal::new(
        uuid::Uuid::now_v7().to_string(),
        table_root.to_string_lossy().to_string(),
        prepared
            .iter()
            .map(|receipt| PartitionedWalEntry {
                table_id: receipt.table_id().to_string(),
                target_snapshot_id: Some(receipt.target_snapshot_id().to_string()),
                overlay: receipt.publishes_overlay(),
                staging_wal_path: Some(receipt.staging_wal_path().to_string_lossy().to_string()),
            })
            .collect(),
    )
    .write_to(&table_root)
    .await
    .expect("top-level WAL");
    for receipt in &mut prepared {
        let fence = receipt.lock_listing_fence_write_owned().await;
        receipt
            .apply_under_held_barrier()
            .await
            .expect("move staged files");
        drop(fence);
        receipt.prepare_deferred_manifest().await.expect("manifest");
        // Every file the deferred manifest names carries the content digest the
        // open-time check compares, the files this append wrote included. An
        // overlay commits one too, so its files are checked from the moment it
        // is visible.
        if receipt.publishes_overlay() {
            assert!(
                receipt
                    .deferred_manifest()
                    .is_some_and(|manifest| !manifest.is_empty()),
                "an overlay commits a manifest of the files it wrote"
            );
        }
        for file in receipt.deferred_manifest().unwrap_or_default() {
            assert!(
                file.digest.is_some(),
                "deferred manifest row {} has no digest",
                file.file_path
            );
        }
    }
    let overlays = prepared
        .iter()
        .map(cayenne::PreparedStagedAppend::publishes_overlay)
        .collect();
    if committed {
        let mut payloads: Vec<_> = prepared
            .iter_mut()
            .map(cayenne::PreparedStagedAppend::take_prepared_on_conflict)
            .collect();
        let mut txn = catalog.begin_transaction().await.expect("begin");
        let pointers: Vec<(&str, &str)> = prepared
            .iter()
            .filter(|receipt| !receipt.publishes_overlay())
            .map(|receipt| (receipt.table_id(), receipt.target_snapshot_id()))
            .collect();
        catalog
            .set_current_snapshots_in_txn(&mut *txn, &pointers)
            .await
            .expect("pointers");
        for payload in payloads.iter_mut().flatten() {
            catalog
                .apply_prepared_on_conflict_in_txn(&mut *txn, payload)
                .await
                .expect("on-conflict payload");
        }
        for receipt in &prepared {
            if let Some(manifest) = receipt.deferred_manifest() {
                catalog
                    .replace_snapshot_files_in_txn(
                        &mut *txn,
                        receipt.table_id(),
                        receipt.target_snapshot_id(),
                        manifest,
                    )
                    .await
                    .expect("manifest");
            }
            if receipt.publishes_overlay() {
                catalog
                    .clear_table_statistics_in_txn(&mut *txn, receipt.table_id())
                    .await
                    .expect("statistics");
            }
        }
        txn.commit().await.expect("commit");
        for mut payload in payloads.into_iter().flatten() {
            payload.mark_catalog_committed();
            std::mem::forget(payload);
        }
    }
    for receipt in prepared {
        std::mem::forget(receipt);
    }
    overlays
}

/// The cross-partition WALs left at the table root.
fn partitioned_wals(dir: &Path) -> usize {
    std::fs::read_dir(dir.join("data").join("t").join("_partitioned_wal"))
        .map_or(0, Iterator::count)
}

/// A restart after a crash before the shared catalog transaction rolls every
/// partition's overlay back and removes the top-level WAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_rolls_back_a_partitioned_append_the_catalog_never_committed() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let table = partitioned_table(&ctx, dir.path(), true).await;
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");
    sql(&ctx, "INSERT INTO t VALUES (1, 1, 0), (2, 0, 0), (3, 1, 0)").await;

    let overlays = crash_partitioned_append(
        dir.path(),
        &table,
        &[(0, vec![(2, 0, 7), (4, 0, 7)]), (1, vec![(1, 1, 7)])],
        false,
    )
    .await;
    assert_eq!(overlays, [true, true]);
    assert_eq!(partitioned_wals(dir.path()), 1);

    reopen(&ctx, dir.path(), true, table).await;
    assert_eq!(rows(&ctx).await, [(1, 1, 0), (2, 0, 0), (3, 1, 0)]);
    assert_eq!(partitioned_wals(dir.path()), 0);
}

/// A restart after a crash between the shared catalog transaction and the
/// in-memory publication rolls every partition's overlay forward.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_rolls_forward_a_partitioned_append_the_catalog_committed() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let table = partitioned_table(&ctx, dir.path(), true).await;
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");
    sql(&ctx, "INSERT INTO t VALUES (1, 1, 0), (2, 0, 0), (3, 1, 0)").await;

    let overlays = crash_partitioned_append(
        dir.path(),
        &table,
        &[(0, vec![(2, 0, 7), (4, 0, 7)]), (1, vec![(1, 1, 7)])],
        true,
    )
    .await;
    assert_eq!(overlays, [true, true]);

    reopen(&ctx, dir.path(), true, table).await;
    assert_eq!(
        rows(&ctx).await,
        [(1, 1, 7), (2, 0, 7), (3, 1, 0), (4, 0, 7)]
    );
    assert_eq!(partitioned_wals(dir.path()), 0);
}

/// Every `.vortex` data file under `dir`.
fn vortex_files(dir: &Path) -> std::collections::BTreeSet<std::path::PathBuf> {
    let mut found = std::collections::BTreeSet::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(next).expect("read dir").flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "vortex") {
                found.insert(path);
            }
        }
    }
    found
}

/// A data file an overlay committed whose bytes changed but whose size did not
/// is found on the next open: the overlay commits a digest for each file it
/// wrote, so the open-time check has one to compare from the moment the overlay
/// is visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_rejects_a_same_size_damaged_file_of_a_committed_overlay() {
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let table = partitioned_table(&ctx, dir.path(), true).await;
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");
    sql(&ctx, "INSERT INTO t VALUES (1, 1, 0), (2, 0, 0), (3, 1, 0)").await;
    let before = vortex_files(dir.path());

    let overlays = crash_partitioned_append(
        dir.path(),
        &table,
        &[(0, vec![(2, 0, 7), (4, 0, 7)]), (1, vec![(1, 1, 7)])],
        true,
    )
    .await;
    assert_eq!(overlays, [true, true]);
    let added: Vec<_> = vortex_files(dir.path())
        .difference(&before)
        .cloned()
        .collect();
    assert!(!added.is_empty(), "the overlays wrote data files");
    for file in &added {
        let mut bytes = std::fs::read(file).expect("read an overlay file");
        let size = bytes.len();
        let start = size / 3;
        for byte in &mut bytes[start..(start + 64).min(size)] {
            *byte ^= 0xFF;
        }
        std::fs::write(file, &bytes).expect("damage it, keeping its size");
    }

    drop(table);
    ctx.deregister_table("t").expect("deregister");
    let error = try_partitioned_table(&ctx, dir.path(), true, &[])
        .await
        .expect_err("a table with a damaged overlay file must not open as it is");
    assert!(error.contains("damaged"), "{error}");
}

/// One write can commit an overlay in one partition and move another
/// partition's pointer: with primary-key conflict detection off, only a
/// partition that already holds tombstones publishes on-conflict state. A
/// restart after the shared transaction committed must read both as committed;
/// judging the overlay by its unmoved pointer would call the commit mixed and
/// refuse to open the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_reads_a_committed_overlay_and_pointer_move_as_one_commit() {
    let params = [("cayenne_pk_conflict_detection", "none")];
    let dir = tempfile::tempdir().expect("dir");
    let ctx = SessionContext::new();
    let table = try_partitioned_table(&ctx, dir.path(), true, &params)
        .await
        .expect("partitioned table");
    ctx.register_table("t", Arc::clone(&table))
        .expect("register");
    sql(&ctx, "INSERT INTO t VALUES (1, 1, 0), (2, 0, 0), (3, 1, 0)").await;
    // A tombstone in partition w = 1 only.
    sql(&ctx, "DELETE FROM t WHERE id = 3").await;

    let overlays = crash_partitioned_append(
        dir.path(),
        &table,
        &[(0, vec![(4, 0, 7)]), (1, vec![(5, 1, 7)])],
        true,
    )
    .await;
    assert_eq!(overlays, [false, true]);

    drop(table);
    ctx.deregister_table("t").expect("deregister");
    let reopened = try_partitioned_table(&ctx, dir.path(), true, &params)
        .await
        .expect("a committed write reopens");
    ctx.register_table("t", reopened)
        .expect("register reopened");
    assert_eq!(
        rows(&ctx).await,
        [(1, 1, 0), (2, 0, 0), (4, 0, 7), (5, 1, 7)]
    );
    assert_eq!(partitioned_wals(dir.path()), 0);
}
