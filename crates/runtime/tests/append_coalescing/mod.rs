/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Concurrent appends to one Cayenne-accelerated `sink` dataset, the shape the
//! OpenTelemetry ingest writes, are written together as one write when they
//! queue behind each other. Every append here goes through
//! `DataFusion::write_data`, so the dataset's accelerator write lock and the
//! accelerated table are in the loop.
//!
//! Each test takes the dataset's append turn, sends appends one at a time until
//! each is queued (so the queue order is known), releases the turn, and checks
//! what each caller was told, which rows the dataset holds, and that the appends
//! really shared writes.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use app::AppBuilder;
use arrow::array::{Decimal128Array, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::common::TableReference;
use runtime::Runtime;
use runtime::dataupdate::{DataUpdate, UpdateType};
use spicepod::acceleration::{Acceleration, Mode, RefreshMode};
use spicepod::component::access::AccessMode;
use spicepod::component::dataset::Dataset;
use spicepod::param::Params;

use crate::{
    configure_test_datafusion, init_tracing,
    utils::{register_test_connectors, run_query, runtime_ready_check},
};

type Rows = Vec<(i64, i64)>;

/// A `sink` dataset accelerated by Cayenne in file mode, as OpenTelemetry metric
/// datasets are, keyed on `id` when `keyed`. `params` adds acceleration params.
fn make_dataset(name: &str, dir: &Path, keyed: bool, params: &[(&str, &str)]) -> Dataset {
    let mut acceleration_params = HashMap::from([
        (
            "cayenne_file_path".to_string(),
            dir.join(name).join("data").to_string_lossy().to_string(),
        ),
        (
            "cayenne_metadata_dir".to_string(),
            dir.join(name)
                .join("metadata")
                .to_string_lossy()
                .to_string(),
        ),
    ]);
    for (key, value) in params {
        acceleration_params.insert((*key).to_string(), (*value).to_string());
    }
    let mut dataset = Dataset::new(format!("sink:{name}"), name.to_string());
    dataset.access = AccessMode::ReadWrite;
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Some(Mode::File),
        // An append refresh needs a key or a time column; a dataset without a key
        // keeps the default refresh mode, and takes appends all the same.
        refresh_mode: keyed.then_some(RefreshMode::Append),
        primary_key: keyed.then(|| "id".to_string()),
        params: Some(Params::from_string_map(acceleration_params)),
        ..Acceleration::default()
    });
    dataset
}

/// A `sink` dataset partitioned by `partition_by`, accelerated by Cayenne in file
/// mode, keyed on `id` when `keyed`. Under the object-native metastore
/// ([`object_native_runtime`]) it is one table whose files each hold one key;
/// under the SQLite metastore each key is a child table.
fn make_partitioned_dataset(name: &str, dir: &Path, keyed: bool, partition_by: &str) -> Dataset {
    let mut dataset = make_dataset(name, dir, keyed, &[]);
    if let Some(acceleration) = dataset.acceleration.as_mut() {
        acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
            name: "key".to_string(),
            expression: partition_by.to_string(),
        }];
    }
    dataset
}

/// A runtime whose Cayenne datasets keep their state in the object-native
/// metastore at `state_dir`.
fn object_native_runtime(state_dir: &Path) -> spicepod::component::runtime::Runtime {
    spicepod::component::runtime::Runtime {
        params: HashMap::from([("cayenne_vnext".to_string(), "enabled".to_string())]),
        state: Some(spicepod::component::runtime::RuntimeState {
            location: format!("file://{}", state_dir.display()),
            params: None,
        }),
        ..Default::default()
    }
}

async fn start_runtime(datasets: Vec<Dataset>) -> Arc<Runtime> {
    start_runtime_with(None, datasets).await
}

async fn start_runtime_with(
    runtime: Option<spicepod::component::runtime::Runtime>,
    datasets: Vec<Dataset>,
) -> Arc<Runtime> {
    let mut app = AppBuilder::new("append_coalescing");
    if let Some(runtime) = runtime {
        app = app.with_runtime(runtime);
    }
    for dataset in datasets {
        app = app.with_dataset(dataset);
    }
    configure_test_datafusion();
    let rt = Arc::new(Runtime::builder().with_app(app.build()).build().await);
    let loading = Arc::clone(&rt);
    tokio::select! {
        () = tokio::time::sleep(Duration::from_mins(1)) => panic!("timed out loading components"),
        () = loading.load_components() => {}
    }
    runtime_ready_check(&rt).await;
    rt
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
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch")
}

fn rows_of(ids: std::ops::RangeInclusive<i64>, value: i64) -> Rows {
    ids.map(|id| (id, value)).collect()
}

async fn append(rt: &Runtime, table: &TableReference, rows: &[(i64, i64)]) -> anyhow::Result<()> {
    rt.datafusion()
        .write_data(
            table,
            DataUpdate {
                schema: schema(),
                data: vec![batch(rows)],
                update_type: UpdateType::Append,
            },
        )
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))
}

fn spawn_append(
    rt: &Arc<Runtime>,
    table: &TableReference,
    rows: Rows,
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let rt = Arc::clone(rt);
    let table = table.clone();
    tokio::spawn(async move { append(&rt, &table, &rows).await })
}

/// Poll until exactly `expected` appends to `table` wait to be written together.
async fn wait_for_queued(rt: &Runtime, table: &TableReference, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let (queued, _, _) = rt.datafusion().append_queue_counts(table);
        if queued == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected {expected} queued appends to {table}, found {queued} after 30s"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Take `table`'s append turn and queue `appends` behind it, in order.
async fn queue_appends(
    rt: &Arc<Runtime>,
    table: &TableReference,
    appends: Vec<Rows>,
) -> (
    tokio::sync::OwnedMutexGuard<()>,
    Vec<tokio::task::JoinHandle<anyhow::Result<()>>>,
) {
    let turn = rt
        .datafusion()
        .hold_append_turn(table)
        .await
        .expect("appends to a file-mode Cayenne sink dataset are written together");
    let mut handles = Vec::with_capacity(appends.len());
    for (queued, rows) in appends.into_iter().enumerate() {
        handles.push(spawn_append(rt, table, rows));
        wait_for_queued(rt, table, queued + 1).await;
    }
    (turn, handles)
}

/// Release the turn and return what each queued append's caller is told.
async fn release(
    turn: tokio::sync::OwnedMutexGuard<()>,
    handles: Vec<tokio::task::JoinHandle<anyhow::Result<()>>>,
) -> Vec<anyhow::Result<()>> {
    drop(turn);
    let mut results = Vec::with_capacity(handles.len());
    for handle in handles {
        results.push(
            tokio::time::timeout(Duration::from_mins(1), handle)
                .await
                .expect("the queued append finished")
                .expect("append task"),
        );
    }
    results
}

/// Every row the dataset holds, sorted.
async fn stored_rows(rt: &Arc<Runtime>, table: &str) -> Rows {
    let batches = run_query(rt, &format!("SELECT id, value FROM {table}"))
        .await
        .expect("query the dataset");
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value column");
        rows.extend(
            ids.values()
                .iter()
                .copied()
                .zip(values.values().iter().copied()),
        );
    }
    rows.sort_unstable();
    rows
}

fn last_copy_of_each_key<'a>(writes: impl IntoIterator<Item = &'a Rows>) -> Rows {
    let mut model = BTreeMap::new();
    for rows in writes {
        for &(id, value) in rows {
            model.insert(id, value);
        }
    }
    model.into_iter().collect()
}

/// Appends that share keys keep the last-queued copy of each key, exactly as the
/// same appends written one after another do, and an append that shares a key
/// with an earlier member starts a new group.
#[cfg(not(windows))]
#[tokio::test]
async fn later_queued_append_wins_each_key_it_shares_with_an_earlier_one() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime(vec![
        make_dataset("coalesced", dir.path(), true, &[]),
        make_dataset("serial", dir.path(), true, &[]),
    ])
    .await;
    let coalesced = TableReference::bare("coalesced");
    let serial = TableReference::bare("serial");

    // Key 5 is stored before the appends, which then replace it.
    let seed = [rows_of(1000..=1009, 0), vec![(5, 0)]].concat();
    // The second shares keys 200..=300 with the first, so the first is written
    // alone; the third and fourth share no key with the second or each other, so
    // they join it. The fourth repeats key 700 itself.
    let appends = vec![
        rows_of(1..=300, 1),
        rows_of(200..=500, 2),
        rows_of(600..=650, 3),
        [rows_of(1..=50, 4), vec![(700, 70), (700, 71)]].concat(),
    ];
    for table in [&coalesced, &serial] {
        append(&rt, table, &seed).await.expect("seed");
    }

    let (turn, handles) = queue_appends(&rt, &coalesced, appends.clone()).await;
    for result in release(turn, handles).await {
        result.expect("queued append");
    }
    let (queued, groups, members) = rt.datafusion().append_queue_counts(&coalesced);
    assert_eq!(
        (queued, groups, members),
        (0, 2, 4),
        "the first append was written alone and the other three together"
    );

    // The oracle: the same appends, each written alone, one after another.
    for rows in &appends {
        append(&rt, &serial, rows).await.expect("serial append");
    }
    let (_, groups, members) = rt.datafusion().append_queue_counts(&serial);
    assert_eq!(groups, members, "no oracle append shared a write");

    let expected = last_copy_of_each_key(std::iter::once(&seed).chain(&appends));
    assert_eq!(
        expected.len(),
        562,
        "1..=500, 600..=650, 700, and 10 seeded"
    );
    assert_eq!(expected.iter().find(|row| row.0 == 5), Some(&(5, 4)));
    assert_eq!(expected.iter().find(|row| row.0 == 250), Some(&(250, 2)));
    assert_eq!(expected.iter().find(|row| row.0 == 700), Some(&(700, 71)));
    assert_eq!(stored_rows(&rt, "serial").await, expected);
    assert_eq!(stored_rows(&rt, "coalesced").await, expected);

    rt.shutdown().await;
}

/// Appends to a dataset without a key store every row they send, duplicates
/// included, when written together.
#[cfg(not(windows))]
#[tokio::test]
async fn queued_appends_to_a_dataset_without_a_key_store_every_row() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime(vec![make_dataset("unkeyed", dir.path(), false, &[])]).await;
    let table = TableReference::bare("unkeyed");
    append(&rt, &table, &[(-2, -2)]).await.expect("seed");

    let appends: Vec<Rows> = (0..8)
        .map(|writer| {
            [
                rows_of(writer * 100..=writer * 100 + 99, writer),
                vec![(-1, -1), (-1, -1)],
            ]
            .concat()
        })
        .collect();
    let (turn, handles) = queue_appends(&rt, &table, appends.clone()).await;
    for result in release(turn, handles).await {
        result.expect("queued append");
    }
    let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
    assert_eq!(
        (groups, members),
        (1, 8),
        "the eight appends were written as one"
    );

    let mut expected: Rows = std::iter::once(vec![(-2, -2)])
        .chain(appends)
        .flatten()
        .collect();
    expected.sort_unstable();
    assert_eq!(expected.len(), 817);
    assert_eq!(stored_rows(&rt, "unkeyed").await, expected);

    rt.shutdown().await;
}

/// A shared write that fails fails every append in it, and stores none of their
/// rows.
#[cfg(not(windows))]
#[tokio::test]
async fn a_failed_shared_write_fails_every_append_in_it_and_stores_none() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    // Every write goes to a Vortex file, so it needs the data directory.
    let rt = start_runtime(vec![make_dataset(
        "failing",
        dir.path(),
        true,
        &[("cayenne_inline_max_rows", "0")],
    )])
    .await;
    let table = TableReference::bare("failing");
    let seed = rows_of(1..=10, 0);
    append(&rt, &table, &seed).await.expect("seed");
    let data_dir = dir.path().join("failing").join("data");
    assert!(
        data_dir.is_dir(),
        "{} holds the dataset",
        data_dir.display()
    );

    let (turn, handles) = queue_appends(
        &rt,
        &table,
        vec![
            rows_of(1..=100, 1),
            rows_of(200..=300, 2),
            rows_of(400..=410, 3),
        ],
    )
    .await;
    // A file where the data directory was: the shared write cannot create the
    // directory its new files go in, whoever runs the test.
    let aside = dir.path().join("failing").join("data_aside");
    std::fs::rename(&data_dir, &aside).expect("move the data directory aside");
    std::fs::write(&data_dir, b"not a directory").expect("block the data directory");
    let results = release(turn, handles).await;
    std::fs::remove_file(&data_dir).expect("unblock the data directory");
    std::fs::rename(&aside, &data_dir).expect("restore the data directory");

    let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
    assert_eq!(
        (groups, members),
        (1, 3),
        "the three appends were written as one"
    );
    let errors: Vec<String> = results
        .into_iter()
        .map(|result| {
            result
                .expect_err("no append of a failed write is told it succeeded")
                .to_string()
        })
        .collect();
    assert!(
        errors.iter().all(|error| *error == errors[0]),
        "every append reports the shared write's error: {errors:?}"
    );
    assert!(
        !errors[0].contains("stopped before reporting"),
        "the shared write reported its own failure: {}",
        errors[0]
    );
    assert_eq!(
        stored_rows(&rt, "failing").await,
        seed,
        "the failed write stored none of its rows"
    );

    rt.shutdown().await;
}

/// A backlog the size of a data file, written as one group, fails as one:
/// every append in it is told of the failure, and none of its rows is stored.
#[cfg(not(windows))]
#[tokio::test]
async fn a_failed_group_the_size_of_a_data_file_fails_every_append_in_it() {
    const APPENDS: i64 = 33;
    const ROWS_EACH: i64 = 8_000;
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    // Every write goes to a Vortex file, so it needs the data directory.
    let rt = start_runtime(vec![make_dataset(
        "failing_large",
        dir.path(),
        false,
        &[("cayenne_inline_max_rows", "0")],
    )])
    .await;
    let table = TableReference::bare("failing_large");
    let seed = rows_of(1..=10, 0);
    append(&rt, &table, &seed).await.expect("seed");
    let data_dir = dir.path().join("failing_large").join("data");
    assert!(
        data_dir.is_dir(),
        "{} holds the dataset",
        data_dir.display()
    );

    // 264,000 rows in all: past the 262,144 from which a backlog is written
    // as one group.
    let appends: Vec<Rows> = (0..APPENDS)
        .map(|append| {
            rows_of(
                (1_000 + append * ROWS_EACH + 1)..=(1_000 + (append + 1) * ROWS_EACH),
                append,
            )
        })
        .collect();
    let (turn, handles) = queue_appends(&rt, &table, appends).await;
    // A file where the data directory was: the shared write cannot create the
    // directory its new files go in, whoever runs the test.
    let aside = dir.path().join("failing_large").join("data_aside");
    std::fs::rename(&data_dir, &aside).expect("move the data directory aside");
    std::fs::write(&data_dir, b"not a directory").expect("block the data directory");
    let results = release(turn, handles).await;
    std::fs::remove_file(&data_dir).expect("unblock the data directory");
    std::fs::rename(&aside, &data_dir).expect("restore the data directory");

    let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
    assert_eq!(
        (groups, members),
        (1, 33),
        "the 33 appends were written as one group"
    );
    let errors: Vec<String> = results
        .into_iter()
        .map(|result| {
            result
                .expect_err("no append of a failed write is told it succeeded")
                .to_string()
        })
        .collect();
    assert_eq!(errors.len(), 33, "every append is answered");
    assert!(
        errors.iter().all(|error| *error == errors[0]),
        "every append reports the shared write's error: {errors:?}"
    );
    assert!(
        !errors[0].contains("stopped before reporting"),
        "the shared write reported its own failure: {}",
        errors[0]
    );
    assert_eq!(
        stored_rows(&rt, "failing_large").await,
        seed,
        "the failed write stored none of its rows"
    );

    rt.shutdown().await;
}

/// An append too large to share a write still waits behind the appends queued
/// before it, so its copy of a key they share is the one kept, as when the two
/// are written one after another.
#[cfg(not(windows))]
#[tokio::test]
async fn an_append_too_large_to_share_a_write_keeps_its_place_in_the_queue() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime(vec![make_dataset("large", dir.path(), true, &[])]).await;
    let table = TableReference::bare("large");
    let seed = rows_of(100_000..=100_001, 0);
    append(&rt, &table, &seed).await.expect("seed");

    let earlier = rows_of(1..=10, 1);
    // More rows than one append may bring to a shared write, and key 5 again.
    let later = rows_of(1..=9_000, 2);
    let turn = rt
        .datafusion()
        .hold_append_turn(&table)
        .await
        .expect("appends to a file-mode Cayenne sink dataset are written together");
    let first = spawn_append(&rt, &table, earlier.clone());
    wait_for_queued(&rt, &table, 1).await;
    let second = spawn_append(&rt, &table, later.clone());
    // Queued behind the first rather than written ahead of it.
    wait_for_queued(&rt, &table, 2).await;
    assert!(
        !second.is_finished(),
        "the large append waits for the one queued before it"
    );
    drop(turn);

    first.await.expect("append task").expect("earlier append");
    second.await.expect("append task").expect("later append");
    let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
    assert_eq!(
        (groups, members),
        (2, 2),
        "each written from the queue, in its own write"
    );
    let expected = last_copy_of_each_key([&seed, &earlier, &later]);
    assert_eq!(expected.iter().find(|row| row.0 == 5), Some(&(5, 2)));
    assert_eq!(stored_rows(&rt, "large").await, expected);

    rt.shutdown().await;
}

/// An append whose caller goes away after its rows were claimed into a shared
/// write still gets the work every committed write gets, its broadcast to
/// subscribers among it: the shared write commits its rows whether or not the
/// caller waits.
#[cfg(not(windows))]
#[tokio::test]
async fn an_append_cancelled_after_its_rows_were_claimed_is_still_broadcast() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime(vec![make_dataset("followup", dir.path(), true, &[])]).await;
    let table = TableReference::bare("followup");
    append(&rt, &table, &rows_of(1000..=1001, 0))
        .await
        .expect("seed");
    let mut updates = rt
        .datafusion()
        .data_update_broadcaster()
        .subscribe(&TableReference::full("spice", "public", "followup"))
        .await;

    let cancelled_rows = rows_of(1..=10, 1);
    let kept_rows = rows_of(11..=20, 2);
    let (turn, mut handles) =
        queue_appends(&rt, &table, vec![cancelled_rows.clone(), kept_rows.clone()]).await;
    // Hold the write back behind the dataset's write lock once it is claimed.
    let write_lock = rt
        .datafusion()
        .hold_accelerator_write_lock(&table)
        .await
        .expect("an accelerated dataset");
    drop(turn);
    wait_for_queued(&rt, &table, 0).await;
    let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
    assert_eq!(
        (groups, members),
        (1, 2),
        "both appends were claimed together"
    );

    let kept = handles.pop().expect("kept append");
    let cancelled = handles.pop().expect("cancelled append");
    cancelled.abort();
    assert!(
        cancelled
            .await
            .expect_err("aborted while its write waits")
            .is_cancelled(),
        "the first append's caller went away"
    );
    drop(write_lock);
    kept.await.expect("append task").expect("kept append");

    // The shared write stored both appends' rows.
    let expected = last_copy_of_each_key([&rows_of(1000..=1001, 0), &cancelled_rows, &kept_rows]);
    assert_eq!(stored_rows(&rt, "followup").await, expected);

    // And both were broadcast, the cancelled one's included.
    let mut broadcast: Rows = Vec::new();
    while broadcast.len() < cancelled_rows.len() + kept_rows.len() {
        let update = tokio::time::timeout(Duration::from_secs(10), updates.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("only these rows were broadcast after the shared write: {broadcast:?}")
            })
            .expect("broadcast channel open");
        for batch in &update.data {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column");
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value column");
            broadcast.extend(
                ids.values()
                    .iter()
                    .copied()
                    .zip(values.values().iter().copied()),
            );
        }
    }
    broadcast.sort_unstable();
    let mut sent = [cancelled_rows, kept_rows].concat();
    sent.sort_unstable();
    assert_eq!(broadcast, sent);

    rt.shutdown().await;
}

/// A query answered from the cache before a shared write is answered afresh
/// after it: the write's one cache invalidation covers every member's rows.
#[cfg(not(windows))]
#[tokio::test]
async fn a_shared_write_is_not_answered_from_a_cache_filled_before_it() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime(vec![make_dataset("cached_group", dir.path(), true, &[])]).await;
    let table = TableReference::bare("cached_group");
    let seed = rows_of(1000..=1001, 0);
    append(&rt, &table, &seed).await.expect("seed");
    // The same statement twice, so the second answer can come from the cache.
    assert_eq!(stored_rows(&rt, "cached_group").await, seed);
    assert_eq!(stored_rows(&rt, "cached_group").await, seed);

    let first = rows_of(1..=10, 1);
    let second = rows_of(11..=20, 2);
    let (turn, handles) = queue_appends(&rt, &table, vec![first.clone(), second.clone()]).await;
    for result in release(turn, handles).await {
        result.expect("append");
    }
    let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
    assert_eq!(
        (groups, members),
        (1, 2),
        "both appends were written together"
    );

    assert_eq!(
        stored_rows(&rt, "cached_group").await,
        last_copy_of_each_key([&seed, &first, &second]),
        "the statement cached before the shared write was answered from the cache"
    );

    rt.shutdown().await;
}

/// An append whose caller goes away while it is queued is never written.
#[cfg(not(windows))]
#[tokio::test]
async fn an_append_dropped_while_queued_is_never_written() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime(vec![make_dataset("cancelled", dir.path(), true, &[])]).await;
    let table = TableReference::bare("cancelled");
    let seed = rows_of(1000..=1001, 0);
    append(&rt, &table, &seed).await.expect("seed");

    let turn = rt
        .datafusion()
        .hold_append_turn(&table)
        .await
        .expect("appends to a file-mode Cayenne sink dataset are written together");
    let kept = spawn_append(&rt, &table, rows_of(1..=10, 1));
    wait_for_queued(&rt, &table, 1).await;
    let dropped = spawn_append(&rt, &table, rows_of(11..=20, 2));
    wait_for_queued(&rt, &table, 2).await;
    dropped.abort();
    assert!(
        dropped
            .await
            .expect_err("aborted while queued")
            .is_cancelled(),
        "the second append was cancelled, not finished"
    );
    wait_for_queued(&rt, &table, 1).await;
    drop(turn);

    kept.await.expect("append task").expect("kept append");
    let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
    assert_eq!(
        (groups, members),
        (1, 1),
        "the kept append was written from the queue, alone"
    );
    let mut expected = [seed, rows_of(1..=10, 1)].concat();
    expected.sort_unstable();
    assert_eq!(stored_rows(&rt, "cancelled").await, expected);

    rt.shutdown().await;
}

/// A partitioned dataset in the object-native metastore is one table whose
/// files each hold one key, so its appends are written together like an
/// unpartitioned dataset's. Appends that share a key keep the last-queued copy
/// of it, as the same appends written one after another do. In `tagged` the
/// key's row moves to another partition: every append writes its own `value`,
/// the partition key. In `ranged` it stays in its partition, a range of `id`, as
/// a range of an epoch column is.
#[cfg(not(windows))]
#[tokio::test]
async fn appends_to_a_partitioned_one_table_dataset_are_written_together() {
    const RANGE_OF_ID: &str = "id / 100";
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![
            make_partitioned_dataset("tagged", dir.path(), true, "value"),
            make_partitioned_dataset("tagged_serial", dir.path(), true, "value"),
            make_partitioned_dataset("ranged", dir.path(), true, RANGE_OF_ID),
            make_partitioned_dataset("ranged_serial", dir.path(), true, RANGE_OF_ID),
            make_partitioned_dataset("tagged_unkeyed", dir.path(), false, "value"),
        ],
    )
    .await;

    // As in `later_queued_append_wins_each_key_it_shares_with_an_earlier_one`:
    // the first append is written alone, the other three together.
    let seed = [rows_of(1000..=1009, 0), vec![(5, 0)]].concat();
    let appends = vec![
        rows_of(1..=300, 1),
        rows_of(200..=500, 2),
        rows_of(600..=650, 3),
        [rows_of(1..=50, 4), vec![(700, 70), (700, 71)]].concat(),
    ];
    let expected = last_copy_of_each_key(std::iter::once(&seed).chain(&appends));
    assert_eq!(
        expected.len(),
        562,
        "1..=500, 600..=650, 700, and 10 seeded"
    );
    assert_eq!(expected.iter().find(|row| row.0 == 5), Some(&(5, 4)));
    assert_eq!(expected.iter().find(|row| row.0 == 250), Some(&(250, 2)));
    for (name, serial_name) in [("tagged", "tagged_serial"), ("ranged", "ranged_serial")] {
        let coalesced = TableReference::bare(name);
        let serial = TableReference::bare(serial_name);
        for table in [&coalesced, &serial] {
            append(&rt, table, &seed).await.expect("seed");
        }
        let (turn, handles) = queue_appends(&rt, &coalesced, appends.clone()).await;
        for result in release(turn, handles).await {
            result.expect("queued append");
        }
        assert_eq!(
            rt.datafusion().append_queue_counts(&coalesced),
            (0, 2, 4),
            "{name}: the first append was written alone and the other three together"
        );
        // The oracle: the same appends, each written alone, one after another.
        for rows in &appends {
            append(&rt, &serial, rows).await.expect("serial append");
        }
        let (_, groups, members) = rt.datafusion().append_queue_counts(&serial);
        assert_eq!(
            groups, members,
            "{serial_name}: no oracle append shared a write"
        );
        assert_eq!(stored_rows(&rt, serial_name).await, expected);
        assert_eq!(stored_rows(&rt, name).await, expected, "{name}");
    }
    // A filter on the partition key reads the rows of that key.
    let value_two = expected.iter().filter(|row| row.1 == 2).count();
    assert!(
        value_two > 0,
        "premise: the second append's partition holds rows"
    );
    let batches = run_query(&rt, "SELECT count(*) FROM tagged WHERE value = 2")
        .await
        .expect("count one partition");
    let counted = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column")
        .value(0);
    assert_eq!(usize::try_from(counted).expect("count"), value_two);

    // Without a key every append keeps all its rows, and eight queued appends
    // of eight partitions are one write.
    let unkeyed = TableReference::bare("tagged_unkeyed");
    append(&rt, &unkeyed, &[(-2, -2)]).await.expect("seed");
    let appends: Vec<Rows> = (0..8)
        .map(|writer| {
            [
                rows_of(writer * 100..=writer * 100 + 99, writer),
                vec![(-1, -1), (-1, -1)],
            ]
            .concat()
        })
        .collect();
    let (turn, handles) = queue_appends(&rt, &unkeyed, appends.clone()).await;
    for result in release(turn, handles).await {
        result.expect("queued append");
    }
    let (_, groups, members) = rt.datafusion().append_queue_counts(&unkeyed);
    assert_eq!(
        (groups, members),
        (1, 8),
        "the eight appends were written as one"
    );
    let mut expected: Rows = std::iter::once(vec![(-2, -2)])
        .chain(appends)
        .flatten()
        .collect();
    expected.sort_unstable();
    assert_eq!(expected.len(), 817);
    assert_eq!(stored_rows(&rt, "tagged_unkeyed").await, expected);

    rt.shutdown().await;
}

/// A partitioned dataset refuses a row whose partition key cannot be computed
/// on the other paths that would store it, and stays as it was: an update that
/// would give a stored row such a key fails before it deletes the row, and an
/// overwrite with such a row fails before it replaces the rows stored.
#[cfg(not(windows))]
#[tokio::test]
async fn an_update_or_overwrite_to_an_uncomputable_partition_key_changes_nothing() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![make_partitioned_dataset(
            "divided_dml",
            dir.path(),
            false,
            "1000 / value",
        )],
    )
    .await;
    let table = TableReference::bare("divided_dml");
    let seed = rows_of(1..=4, 5);
    append(&rt, &table, &seed).await.expect("seed");

    let updated = run_query(&rt, "UPDATE divided_dml SET value = 0 WHERE id = 1")
        .await
        .map(|_| ())
        .map_err(|error| error.to_string());
    assert!(
        matches!(
            &updated,
            Err(error) if error.contains(
                "its `partition_by` expression '1000 / value' cannot be computed for a row the statement writes, so nothing was changed. Cause: Arrow error: Divide by zero error"
            )
        ),
        "an update to a value the partition key divides by is refused for the key, with the division as its cause: {updated:?}"
    );
    assert_eq!(
        stored_rows(&rt, "divided_dml").await,
        seed,
        "the row the failed update matched is stored as it was"
    );

    let overwritten = rt
        .datafusion()
        .write_data(
            &table,
            DataUpdate {
                schema: schema(),
                data: vec![batch(&rows_of(10..=11, 0))],
                update_type: UpdateType::Overwrite,
            },
        )
        .await;
    let overwritten = overwritten.map_err(|error| error.to_string());
    assert!(
        matches!(&overwritten, Err(error) if error.contains("Divide by zero")),
        "an overwrite with a value the partition key divides by fails on the division: {overwritten:?}"
    );
    assert_eq!(
        stored_rows(&rt, "divided_dml").await,
        seed,
        "the rows the failed overwrite would have replaced are stored as they were"
    );

    // What the dataset stores can still be changed and read.
    let changed = run_query(&rt, "UPDATE divided_dml SET value = 4 WHERE id = 1").await;
    assert!(
        changed.is_ok(),
        "an update to a value it can divide by: {changed:?}"
    );
    assert_eq!(
        stored_rows(&rt, "divided_dml").await,
        vec![(1, 4), (2, 5), (3, 5), (4, 5)],
    );
    rt.shutdown().await;
}

/// An update is checked against its dataset's partition key over the rows as
/// the table stores them: a key that compares a string column with a literal
/// is computed for the rows the update read as string views, and the update
/// is stored.
#[cfg(not(windows))]
#[tokio::test]
async fn an_update_computes_a_string_partition_key_over_the_stored_rows() {
    use arrow::array::StringArray;

    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![{
            // Rows are read as string views, the layout an update materializes.
            let mut dataset = make_dataset(
                "by_region",
                dir.path(),
                false,
                &[("cayenne_force_view_types", "true")],
            );
            if let Some(acceleration) = dataset.acceleration.as_mut() {
                acceleration.partition_by = vec![spicepod::partitioning::PartitionedBy {
                    name: "key".to_string(),
                    expression: "region = 'eu'".to_string(),
                }];
            }
            dataset
        }],
    )
    .await;
    let table = TableReference::bare("by_region");
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]));
    let seed = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["eu", "us"])),
        ],
    )
    .expect("batch");
    write_batch(&rt, &table, seed).await.expect("seed");

    let updated = run_query(&rt, "UPDATE by_region SET id = 10 WHERE id = 1")
        .await
        .map(|_| ())
        .map_err(|error| error.to_string());
    assert_eq!(updated, Ok(()), "the update is stored");
    let stored = run_query(&rt, "SELECT id, region FROM by_region ORDER BY id")
        .await
        .expect("query the dataset");
    let rows: Vec<(i64, String)> = stored
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column")
                .values()
                .to_vec();
            let regions = arrow::compute::cast(batch.column(1), &DataType::Utf8).expect("strings");
            let regions = regions
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("region column")
                .iter()
                .map(|region| region.unwrap_or_default().to_string())
                .collect::<Vec<_>>();
            ids.into_iter().zip(regions)
        })
        .collect();
    assert_eq!(
        rows,
        vec![(2, "us".to_string()), (10, "eu".to_string())],
        "the updated row is stored with its new id"
    );
    rt.shutdown().await;
}

/// Appends that queue past what the accelerator stores inline for one write are
/// written in groups it does store inline until the backlog is the size of a
/// data file, and as one group from then on. Either way they store what the
/// same appends store written one after another. Whether the accelerator keeps
/// a write inline or writes data files is its own admission, which its own
/// tests judge.
#[cfg(not(windows))]
#[tokio::test]
async fn only_a_backlog_the_size_of_a_data_file_is_written_as_one_group() {
    const ROWS_EACH: i64 = 8_000;
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![
            make_dataset("backlog", dir.path(), false, &[]),
            make_partitioned_dataset("backlog_tagged", dir.path(), false, "value"),
        ],
    )
    .await;
    // The appends numbered `appends`, 8,000 rows each, of ids no other holds.
    let appends_of = |appends: std::ops::Range<i64>| -> Vec<Rows> {
        appends
            .map(|append| {
                rows_of(
                    (append * ROWS_EACH + 1)..=((append + 1) * ROWS_EACH),
                    append % 3,
                )
            })
            .collect()
    };
    // 48,000 rows: past the 32,768 one inline write admits, short of the
    // 262,144 of a data file.
    let small = appends_of(0..6);
    // 264,000 rows: a data file.
    let large = appends_of(6..39);
    // A sink dataset's table is made by its first append.
    let seed = vec![(0, 0)];
    let mut expected: Rows = [seed.clone(), small.concat(), large.concat()].concat();
    expected.sort_unstable();
    for name in ["backlog", "backlog_tagged"] {
        let table = TableReference::bare(name);
        append(&rt, &table, &seed).await.expect("seed");
        let (turn, handles) = queue_appends(&rt, &table, small.clone()).await;
        for result in release(turn, handles).await {
            result.expect("queued append");
        }
        assert_eq!(
            rt.datafusion().append_queue_counts(&table),
            (0, 2, 6),
            "{name}: six appends short of a data file were written as two groups"
        );
        let (turn, handles) = queue_appends(&rt, &table, large.clone()).await;
        for result in release(turn, handles).await {
            result.expect("queued append");
        }
        assert_eq!(
            rt.datafusion().append_queue_counts(&table),
            (0, 3, 39),
            "{name}: 33 appends the size of a data file were written as one group"
        );
        assert_eq!(
            stored_rows(&rt, name).await,
            expected,
            "{name}: every row of every append is stored once"
        );
    }
    rt.shutdown().await;
}

/// A keyed dataset's group replaces the stored copy of each key it holds, both
/// past what the accelerator stores inline for one write, which a group in one
/// partition reaches, and short of it. An append queued behind it that sends
/// some of its keys again is written after it: the last-queued copy of every key
/// is stored once.
#[cfg(not(windows))]
#[tokio::test]
async fn a_full_keyed_group_keeps_the_last_copy_of_each_key() {
    const ROWS_EACH: i64 = 8_000;
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![
            make_partitioned_dataset("replaced", dir.path(), true, "id / 64000"),
            make_partitioned_dataset("replaced_split", dir.path(), true, "id / 24000"),
            make_dataset("replaced_whole", dir.path(), true, &[]),
        ],
    )
    .await;
    // Stored first: every third key.
    let seed: Rows = (0..24_000).map(|id| (id * 3, 0)).collect();
    // 72,000 rows of keys no other of these appends holds: a group is 64,000 of
    // them where those are one partition and 32,000 elsewhere, and the last 8,000
    // start the next. The tenth append repeats keys of the first and the ninth.
    let mut appends: Vec<Rows> = (0..9)
        .map(|append| rows_of((append * ROWS_EACH)..=((append + 1) * ROWS_EACH - 1), 1))
        .collect();
    appends.push([rows_of(0..=99, 2), rows_of(71_900..=72_099, 2)].concat());
    let expected = last_copy_of_each_key(std::iter::once(&seed).chain(&appends));
    assert_eq!(expected.len(), 72_100);
    assert_eq!(expected.iter().filter(|row| row.1 == 2).count(), 300);
    assert_eq!(expected.iter().filter(|row| row.1 == 0).count(), 0);
    for (name, groups, stored_as_files) in [
        ("replaced", 3, true),
        ("replaced_split", 4, false),
        ("replaced_whole", 4, false),
    ] {
        let table = TableReference::bare(name);
        append(&rt, &table, &seed).await.expect("seed");
        let files_before = data_files_under(dir.path());
        let (turn, handles) = queue_appends(&rt, &table, appends.clone()).await;
        for result in release(turn, handles).await {
            result.expect("queued append");
        }
        assert_eq!(
            rt.datafusion().append_queue_counts(&table),
            (0, groups, 10),
            "{name}: full groups of the first eight appends, and the last two share a key"
        );
        assert!(
            !stored_as_files || data_files_under(dir.path()) > files_before,
            "{name}: a group past what one write keeps inline is stored as data files"
        );
        let counted = run_query(&rt, &format!("SELECT count(*) FROM {name}"))
            .await
            .expect("count the rows");
        assert_eq!(
            counted[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count column")
                .values()
                .to_vec(),
            vec![72_100],
            "{name}: the row count leaves out the copies replaced"
        );
        assert!(
            stored_rows(&rt, name).await == expected,
            "{name}: the last-queued copy of every key is stored once"
        );
    }
    rt.shutdown().await;
}

/// The data files under `dir`, at any depth.
fn data_files_under(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| entry.path())
        .map(|path| {
            if path.is_dir() {
                data_files_under(&path)
            } else {
                usize::from(path.extension().is_some_and(|ext| ext == "vortex"))
            }
        })
        .sum()
}

/// Rows `ids` wide enough that a data file's worth of them is several encode
/// shards: `(id, value)` and `payload`, the id as text padded to 160 characters.
fn wide_batch(ids: std::ops::RangeInclusive<i64>, value: i64) -> RecordBatch {
    const PAYLOAD_BYTES: usize = 160;
    let ids: Vec<i64> = ids.collect();
    let mut payloads =
        arrow::array::StringBuilder::with_capacity(ids.len(), ids.len() * PAYLOAD_BYTES);
    for id in &ids {
        payloads.append_value(format!("{id:0PAYLOAD_BYTES$}"));
    }
    let values = Int64Array::from(vec![value; ids.len()]);
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(values),
            Arc::new(payloads.finish()),
        ],
    )
    .expect("batch")
}

/// A group the size of a data file tells the accelerator the size of its rows,
/// and the accelerator writes as many data files, encoded side by side, as the
/// rows fill, up to the dataset's write concurrency. Sized instead from the rows
/// one inline write admits, which is all the accelerator has read when it starts
/// the data files, the same group is one file on one encoder.
#[cfg(not(windows))]
#[tokio::test]
async fn a_group_the_size_of_a_data_file_is_written_as_the_files_its_rows_fill() {
    const ROWS_EACH: i64 = 8_000;
    const APPENDS: i64 = 33;
    const SEED_ROWS: i64 = 40_000;
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![make_dataset(
            "sized",
            dir.path(),
            false,
            &[
                // One encode shard is 16 MiB of rows at this file size, and no
                // file below is large enough to be split in two.
                ("cayenne_target_file_size_mb", "256"),
                ("cayenne_write_concurrency", "2"),
                // No compaction pass merges the files before they are counted.
                ("cayenne_compaction_trigger_files", "1000"),
            ],
        )],
    )
    .await;
    let table = TableReference::bare("sized");
    // A sink dataset's table is made by its first append. This one is past the
    // 32,768 rows an inline write admits, so the table holds no inline rows for
    // a later write to move into a data file of their own.
    write_batch(&rt, &table, wide_batch(1..=SEED_ROWS, 0))
        .await
        .expect("seed");
    let files_before = data_files_under(dir.path());
    assert!(
        files_before > 0,
        "premise: the seed append is stored as data files"
    );

    // 33 appends of 8,000 rows: 264,000 rows, a data file, and about 47 MiB in
    // memory, which fills two encode shards. The 40,000 rows one inline write
    // admits before the data files start are about 7 MiB, which fills none.
    let turn = rt
        .datafusion()
        .hold_append_turn(&table)
        .await
        .expect("appends to a file-mode Cayenne sink dataset are written together");
    let mut handles = Vec::new();
    for append in 0..APPENDS {
        let first = SEED_ROWS + append * ROWS_EACH + 1;
        let batch = wide_batch(first..=(first + ROWS_EACH - 1), 1);
        handles.push(tokio::spawn({
            let (rt, table) = (Arc::clone(&rt), table.clone());
            async move { write_batch(&rt, &table, batch).await }
        }));
        wait_for_queued(&rt, &table, handles.len()).await;
    }
    for result in release(turn, handles).await {
        result.expect("queued append");
    }
    assert_eq!(
        rt.datafusion().append_queue_counts(&table),
        (0, 1, 33),
        "33 appends the size of a data file were written as one group"
    );
    assert_eq!(
        data_files_under(dir.path()) - files_before,
        2,
        "the group's rows fill two encode shards, and are written as two data files"
    );

    let batches = run_query(
        &rt,
        "SELECT count(*), count(DISTINCT id), min(id), max(id), \
         count(*) FILTER (WHERE payload = lpad(CAST(id AS VARCHAR), 160, '0')), \
         count(*) FILTER (WHERE value = CASE WHEN id <= 40000 THEN 0 ELSE 1 END) FROM sized",
    )
    .await
    .expect("query the dataset");
    let stored: Vec<i64> = (0..6)
        .map(|column| {
            batches[0]
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("an integer column")
                .value(0)
        })
        .collect();
    let rows = SEED_ROWS + APPENDS * ROWS_EACH;
    assert_eq!(
        stored,
        vec![rows, rows, 1, rows, rows, rows],
        "every row of every append is stored once, with its own payload and value"
    );
    rt.shutdown().await;
}

/// A row of a dataset partitioned by month: `(id, value, at)`, `at` in
/// microseconds since the epoch.
type TimedRow = (i64, i64, i64);

fn timed_batch(rows: &[TimedRow]) -> RecordBatch {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(TimestampMicrosecondArray::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("batch")
}

/// An append whose rows the partition key fails on is written alone and fails
/// alone, so the appends queued around it are still written together and
/// stored. Here the key truncates a microsecond timestamp to its month, which
/// converts it to nanoseconds first and so fails for a time past what a
/// nanosecond timestamp can hold, as one append's is.
#[cfg(not(windows))]
#[tokio::test]
async fn an_append_whose_partition_key_fails_is_written_alone() {
    // 2026-01-01T00:00:00Z, and 9999-12-31T00:00:00Z, which in nanoseconds
    // overflows an i64.
    const DAY_US: i64 = 86_400_000_000;
    const IN_2026_US: i64 = 1_767_225_600_000_000;
    const IN_9999_US: i64 = 253_402_214_400_000_000;
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![make_partitioned_dataset(
            "monthly",
            dir.path(),
            false,
            "date_trunc('month', at)",
        )],
    )
    .await;
    let table = TableReference::bare("monthly");
    let rows = |ids: std::ops::RangeInclusive<i64>, value: i64, at: i64| {
        ids.map(|id| (id, value, at)).collect::<Vec<TimedRow>>()
    };
    let seed = rows(1000..=1001, 5, IN_2026_US);
    write_batch(&rt, &table, timed_batch(&seed))
        .await
        .expect("seed");

    let appends = [
        rows(1..=10, 1, IN_2026_US),
        rows(11..=20, 2, IN_2026_US + DAY_US),
        rows(21..=30, 3, IN_9999_US),
        rows(31..=40, 4, IN_2026_US + 2 * DAY_US),
        rows(41..=50, 5, IN_2026_US),
    ];
    let turn = rt
        .datafusion()
        .hold_append_turn(&table)
        .await
        .expect("appends to a dataset partitioned by month are written together");
    let mut handles = Vec::with_capacity(appends.len());
    for (queued, rows) in appends.iter().enumerate() {
        let writer = Arc::clone(&rt);
        let written = table.clone();
        let batch = timed_batch(rows);
        handles.push(tokio::spawn(async move {
            write_batch(&writer, &written, batch).await
        }));
        wait_for_queued(&rt, &table, queued + 1).await;
    }
    let results = release(turn, handles).await;
    let failed: Vec<bool> = results.iter().map(Result::is_err).collect();
    assert_eq!(
        failed,
        [false, false, true, false, false],
        "only the append in the year 9999 failed: {results:?}"
    );
    let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
    assert_eq!(
        (groups, members),
        (3, 5),
        "the two appends before it were written together, it alone, and the two after it together"
    );
    let mut expected: Rows = [&seed, &appends[0], &appends[1], &appends[3], &appends[4]]
        .into_iter()
        .flatten()
        .map(|&(id, value, _)| (id, value))
        .collect();
    expected.sort_unstable();
    assert_eq!(stored_rows(&rt, "monthly").await, expected);

    rt.shutdown().await;
}

/// A dataset partitioned by an expression the runtime does not compute before
/// an append joins a group, as one dividing by a column, writes each append
/// alone: the append whose rows the key fails on fails alone, and every other
/// one is stored.
#[cfg(not(windows))]
#[tokio::test]
async fn appends_to_a_dataset_partitioned_by_any_other_expression_are_written_alone() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![make_partitioned_dataset(
            "divided",
            dir.path(),
            false,
            "1000 / value",
        )],
    )
    .await;
    let table = TableReference::bare("divided");
    // A sink dataset is registered by its first append.
    let seed = rows_of(1000..=1001, 5);
    append(&rt, &table, &seed).await.expect("seed");
    assert!(
        rt.datafusion().hold_append_turn(&table).await.is_none(),
        "a dataset partitioned by a division by a column writes each append alone"
    );

    let appends = [
        rows_of(1..=10, 1),
        rows_of(11..=20, 2),
        rows_of(21..=30, 0),
        rows_of(31..=40, 3),
    ];
    let handles: Vec<_> = appends
        .iter()
        .map(|rows| spawn_append(&rt, &table, rows.clone()))
        .collect();
    let mut failed = Vec::with_capacity(handles.len());
    for handle in handles {
        failed.push(
            tokio::time::timeout(Duration::from_mins(1), handle)
                .await
                .expect("the append finished")
                .expect("append task")
                .is_err(),
        );
    }
    assert_eq!(
        failed,
        [false, false, true, false],
        "only the append dividing by zero failed"
    );
    assert_eq!(
        rt.datafusion().append_queue_counts(&table),
        (0, 0, 0),
        "no append waited to be written with another"
    );
    let mut expected: Rows = [
        seed,
        appends[0].clone(),
        appends[1].clone(),
        appends[3].clone(),
    ]
    .concat();
    expected.sort_unstable();
    assert_eq!(stored_rows(&rt, "divided").await, expected);

    rt.shutdown().await;
}

/// A row of a dataset with an `amount` column: `(id, value, amount)`.
type PricedRow = (i64, Option<i64>, i128);

/// A batch of `rows` whose `value` may be null when `value_nullable`, with
/// `amount` as a decimal of `amount_precision` digits.
fn priced_batch(rows: &[PricedRow], value_nullable: bool, amount_precision: u8) -> RecordBatch {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, value_nullable),
        Field::new("amount", DataType::Decimal128(amount_precision, 0), true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(
                Decimal128Array::from(rows.iter().map(|row| row.2).collect::<Vec<_>>())
                    .with_precision_and_scale(amount_precision, 0)
                    .expect("amount precision"),
            ),
        ],
    )
    .expect("batch")
}

async fn write_batch(
    rt: &Runtime,
    table: &TableReference,
    batch: RecordBatch,
) -> anyhow::Result<()> {
    rt.datafusion()
        .write_data(
            table,
            DataUpdate {
                schema: batch.schema(),
                data: vec![batch],
                update_type: UpdateType::Append,
            },
        )
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))
}

/// An append with a row the table refuses to store is written alone, so it
/// fails on its own and the appends queued with it are stored: a null in a
/// column the table holds as NOT NULL, or an `amount` too large for the
/// table's decimal, which the appends' wider decimal can hold. In a table
/// partitioned by `value`, and in one that is not partitioned.
#[cfg(not(windows))]
#[tokio::test]
async fn an_append_with_a_row_the_table_refuses_is_written_alone() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime_with(
        Some(object_native_runtime(&dir.path().join("state"))),
        vec![
            make_partitioned_dataset("refusing_partitioned", dir.path(), false, "value"),
            make_dataset("refusing", dir.path(), false, &[]),
        ],
    )
    .await;
    for name in ["refusing_partitioned", "refusing"] {
        let table = TableReference::bare(name);
        // The first append's schema is the table's: `value` NOT NULL, and
        // `amount` a decimal of three digits.
        let seed: Vec<PricedRow> = (1000..=1001).map(|id| (id, Some(5), 1)).collect();
        write_batch(&rt, &table, priced_batch(&seed, false, 3))
            .await
            .expect("seed");
        let rows = |ids: std::ops::RangeInclusive<i64>, value: Option<i64>, amount: i128| {
            ids.map(|id| (id, value, amount))
                .collect::<Vec<PricedRow>>()
        };
        let rounds = [
            (
                "a null value",
                [
                    rows(1..=10, Some(1), 1),
                    rows(11..=20, Some(2), 1),
                    rows(21..=30, None, 1),
                    rows(31..=40, Some(3), 1),
                    rows(41..=50, Some(4), 1),
                ],
            ),
            (
                "an amount of five digits",
                [
                    rows(51..=60, Some(5), 1),
                    rows(61..=70, Some(6), 1),
                    rows(71..=80, Some(7), 12_345),
                    rows(81..=90, Some(8), 1),
                    rows(91..=100, Some(9), 1),
                ],
            ),
        ];
        let mut expected: Rows = seed
            .iter()
            .map(|&(id, value, _)| (id, value.expect("seed value")))
            .collect();
        for (round, (refused, appends)) in rounds.iter().enumerate() {
            let turn = rt
                .datafusion()
                .hold_append_turn(&table)
                .await
                .expect("appends to the dataset are written together");
            let mut handles = Vec::with_capacity(appends.len());
            for (queued, rows) in appends.iter().enumerate() {
                let writer = Arc::clone(&rt);
                let written = table.clone();
                let batch = priced_batch(rows, true, 5);
                handles.push(tokio::spawn(async move {
                    write_batch(&writer, &written, batch).await
                }));
                wait_for_queued(&rt, &table, queued + 1).await;
            }
            let results = release(turn, handles).await;
            let failed: Vec<bool> = results.iter().map(Result::is_err).collect();
            assert_eq!(
                failed,
                [false, false, true, false, false],
                "{name}: only the append with {refused} failed: {results:?}"
            );
            let (_, groups, members) = rt.datafusion().append_queue_counts(&table);
            let rounds_done = u64::try_from(round + 1).expect("round");
            assert_eq!(
                (groups, members),
                (3 * rounds_done, 5 * rounds_done),
                "{name}: the two appends before the one with {refused} were written together, \
                 it alone, and the two after it together"
            );
            for (index, rows) in appends.iter().enumerate() {
                if index != 2 {
                    expected.extend(
                        rows.iter()
                            .map(|&(id, value, _)| (id, value.expect("a stored value"))),
                    );
                }
            }
            expected.sort_unstable();
            assert_eq!(stored_rows(&rt, name).await, expected, "{name}: {refused}");
        }
    }

    rt.shutdown().await;
}

/// A partitioned dataset in the SQLite metastore keeps each key in a child
/// table, and its appends are each written alone.
#[cfg(not(windows))]
#[tokio::test]
async fn appends_to_a_dataset_partitioned_into_child_tables_are_written_alone() {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir().expect("temp dir");
    register_test_connectors().await;
    let rt = start_runtime(vec![make_partitioned_dataset(
        "children",
        dir.path(),
        false,
        "value",
    )])
    .await;
    let table = TableReference::bare("children");
    // A sink dataset is registered by its first append.
    let first = rows_of(1..=10, 1);
    append(&rt, &table, &first).await.expect("first append");
    assert_eq!(
        stored_rows(&rt, "children").await,
        first,
        "premise: the first append registered the dataset"
    );
    assert!(
        rt.datafusion().hold_append_turn(&table).await.is_none(),
        "a dataset partitioned into child tables writes each append alone"
    );
    let appends = [
        rows_of(11..=20, 2),
        rows_of(21..=30, 3),
        rows_of(31..=40, 1),
    ];
    let handles: Vec<_> = appends
        .iter()
        .map(|rows| spawn_append(&rt, &table, rows.clone()))
        .collect();
    for handle in handles {
        tokio::time::timeout(Duration::from_mins(1), handle)
            .await
            .expect("the append finished")
            .expect("append task")
            .expect("append");
    }
    assert_eq!(
        rt.datafusion().append_queue_counts(&table),
        (0, 0, 0),
        "no append waited to be written with another"
    );
    let mut expected: Rows = [first, appends.concat()].concat();
    expected.sort_unstable();
    assert_eq!(stored_rows(&rt, "children").await, expected);

    rt.shutdown().await;
}
