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

//! A write that replaces an inline row with a new protected snapshot commits
//! the row's tombstone active, then publishes the snapshot in memory. Between
//! the two, or for good when the commit's outcome is unknown, the catalog hides
//! the old row while the writer's scanned snapshots lack the replacement. These
//! tests hold a write in that state and require that every query on the writer
//! returns exactly one row for the key.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use crate::provider::transaction::{CayenneTransaction, test_seams};
use arrow::array::Int64Array;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const TABLE: &str = "t";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// A keyed table in the object-native location of an in-memory store, holding
/// ids `1..=100` with `v = id * 10`, all inline.
async fn inline_table() -> (CayenneTableProvider, Arc<dyn ObjectStore>, String) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 1_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    ctx.register_table(TABLE, Arc::new(provider.clone_for_write()))
        .expect("register");
    ctx.sql(&format!(
        "INSERT INTO {TABLE} SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)"
    ))
    .await
    .expect("plan the insert")
    .collect()
    .await
    .expect("insert 1..=100");
    assert_eq!(
        provider.cached_inlined_row_count(),
        100,
        "precondition: every row is inline"
    );
    (provider, bucket, data_url)
}

/// `(count(*), count(DISTINCT id), sum(v))` through a full scan.
async fn rows_keys_sum(provider: &CayenneTableProvider) -> (i64, i64, i64) {
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::new(provider.clone_for_write()))
        .expect("register");
    let batches = ctx
        .sql(&format!(
            "SELECT count(*), count(DISTINCT id), sum(v) FROM {TABLE}"
        ))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    let value = |column: usize| {
        batches[0]
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64")
            .value(0)
    };
    (value(0), value(1), value(2))
}

/// Rows with `id = 1` in the table's inline cache.
fn cached_inline_rows_of_id_1(provider: &CayenneTableProvider) -> usize {
    provider
        .inlined_cache
        .load()
        .batches()
        .map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id");
            ids.iter().filter(|id| *id == Some(1)).count()
        })
        .sum()
}

/// Upserts `id = 1, v = 0` in one transaction, held after its catalog commit
/// until `release` fires; `committed` fires once it is held there.
fn transaction_held_after_commit(
    provider: &CayenneTableProvider,
) -> (
    tokio::task::JoinHandle<()>,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (committed_tx, committed) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    test_seams::pause_after_commit(
        provider.table_id(),
        Box::new(move || {
            Box::pin(async move {
                let _ = committed_tx.send(());
                let _ = released.await;
            })
        }),
    );
    let table = provider.clone_for_write_operations();
    let task = tokio::spawn(async move {
        let txn = CayenneTransaction::new();
        let token = table.transaction_write_token().await;
        txn.register(
            table.table_id().to_string(),
            token.clone(),
            table.clone_for_write_operations(),
        );
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(vec![1_i64])),
                Arc::new(Int64Array::from(vec![0_i64])),
            ],
        )
        .expect("batch");
        let stream: SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema(),
                futures::stream::iter([Ok(batch)]),
            ),
        );
        let staged = table
            .begin_staged_upsert_occ(token, stream, 1)
            .await
            .expect("stage the upsert");
        txn.set_staged(table.table_id(), staged);
        txn.commit().await.expect("the transaction commits");
    });
    (task, committed, release)
}

/// Between the transaction's catalog commit and its publish, an inline-cache
/// rebuild keeps the old row (its tombstone is held until the publish), a query
/// on the writer waits for the publish (the transaction holds the listing
/// fence), and the publish moves the inline generation past the cache built
/// meanwhile, so every query returns exactly one row for the key: the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_writer_query_is_served_between_a_transactions_commit_and_its_publish() {
    let (provider, _bucket, _data_url) = inline_table().await;
    let before = (100, 100, (1..=100).map(|id| id * 10).sum::<i64>());
    assert_eq!(rows_keys_sum(&provider).await, before, "before");
    assert_eq!(cached_inline_rows_of_id_1(&provider), 1, "before: cached");

    let (task, committed, release) = transaction_held_after_commit(&provider);
    tokio::time::timeout(std::time::Duration::from_secs(30), committed)
        .await
        .expect("the transaction reaches its commit")
        .expect("the pause ran");

    // A full rebuild of the inline view in the window (a miss after a
    // structural change) reads the catalog, which already holds the active
    // tombstone; the tombstone is held until the publish, so the rebuilt view
    // keeps the old row.
    provider.bump_inlined_structural_epoch();
    let window_generation = provider.inlined_generation.load(Ordering::Acquire);
    provider
        .populate_inlined_cache(window_generation)
        .await
        .expect("rebuild the inline cache in the window");
    assert_eq!(
        cached_inline_rows_of_id_1(&provider),
        1,
        "a rebuild in the window keeps the old row until the publish"
    );

    // A query started in the window waits for the publish.
    let scan = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { rows_keys_sum(&provider).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !scan.is_finished(),
        "a query on the writer does not run between the commit and the publish"
    );

    release.send(()).expect("release the transaction");
    task.await.expect("the transaction task");
    assert!(
        provider.inlined_generation.load(Ordering::Acquire) > window_generation,
        "the publish retires the inline view built in the window"
    );
    let after = (100, 100, before.2 - 10);
    assert_eq!(
        scan.await.expect("the query started in the window"),
        after,
        "the query started in the window"
    );
    assert_eq!(rows_keys_sum(&provider).await, after, "after");
}

/// A keyed table on the `SQLite` metastore holding ids `1..=100` with
/// `v = id * 10`, all inline.
async fn sqlite_inline_table() -> (CayenneTableProvider, TempDir) {
    let (provider, _catalog, dir) = create_cdc_table_with_schema(
        TABLE,
        SessionContext::new().runtime_env(),
        schema(),
        vec!["id".to_string()],
        VortexConfig {
            inline_max_rows: 1_000,
            stream_publish_interval_ms: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
        OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()])),
    )
    .await;
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::new(provider.clone_for_write()))
        .expect("register");
    ctx.sql(&format!(
        "INSERT INTO {TABLE} SELECT value AS id, value * 10 AS v FROM generate_series(1, 100)"
    ))
    .await
    .expect("plan the insert")
    .collect()
    .await
    .expect("insert 1..=100");
    assert_eq!(
        provider.cached_inlined_row_count(),
        100,
        "precondition: every row is inline"
    );
    (provider, dir)
}

/// `ids` with `v = 0`, as one stream.
fn zeroed(ids: std::ops::RangeInclusive<i64>) -> SendableRecordBatchStream {
    let ids: Vec<i64> = ids.collect();
    let zeros = vec![0_i64; ids.len()];
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(zeros)),
        ],
    )
    .expect("batch");
    Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema(),
            futures::stream::iter([Ok(batch)]),
        ),
    )
}

/// After a write whose commit outcome is unknown, the table refuses writes but
/// keeps serving reads, from the rows before the write: its replacement is not
/// published, so an inline-cache rebuild must not apply the tombstone the
/// commit may have made active either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_outcome_keeps_serving_the_rows_before_the_write() {
    use crate::provider::append_commit::test_seams::{self as commit_seams, CommitFault};
    use datafusion::logical_expr::dml::InsertOp;

    let before = (100, 100, (1..=100).map(|id| id * 10).sum::<i64>());
    for path in ["transaction", "resolved append"] {
        let (provider, _dir) = sqlite_inline_table().await;
        assert_eq!(rows_keys_sum(&provider).await, before, "{path}: before");
        commit_seams::inject(provider.table_id(), CommitFault::CommittedUnreadable);
        let error = if path == "transaction" {
            let txn = CayenneTransaction::new();
            let token = provider.transaction_write_token().await;
            txn.register(
                provider.table_id().to_string(),
                token.clone(),
                provider.clone_for_write_operations(),
            );
            let staged = provider
                .begin_staged_upsert_occ(token, zeroed(1..=1), 1)
                .await
                .expect("stage the upsert");
            txn.set_staged(provider.table_id(), staged);
            txn.commit()
                .await
                .expect_err("an unknown outcome fails")
                .to_string()
        } else {
            // More rows than the inline limit, so they go to a data file and
            // the rows they replace are hidden by an inline tombstone.
            let ctx = SessionContext::new();
            let source = Arc::new(
                datafusion::datasource::memory::MemTable::try_new(
                    schema(),
                    vec![
                        datafusion::physical_plan::common::collect(zeroed(1..=1_100))
                            .await
                            .expect("rows"),
                    ],
                )
                .expect("source"),
            );
            let input = source
                .scan(&ctx.state(), None, &[], None)
                .await
                .expect("source plan");
            let plan = provider
                .insert_into(&ctx.state(), input, InsertOp::Append)
                .await
                .expect("insert plan");
            datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect_err("an unknown outcome fails")
                .to_string()
        };
        assert!(
            error.contains("reading back whether it committed failed too"),
            "{path}: {error}"
        );
        // A full rebuild of the inline view (a miss after a structural
        // change) now reads the catalog.
        provider.bump_inlined_structural_epoch();
        let generation = provider.inlined_generation.load(Ordering::Acquire);
        provider
            .populate_inlined_cache(generation)
            .await
            .expect("rebuild the inline cache");
        assert_eq!(
            rows_keys_sum(&provider).await,
            before,
            "{path}: the rows before the write"
        );
    }
}

/// `(count(*), sum(v))` of the rows with `id = 1`: `(1, 0)` once the
/// transaction's replacement is served, `(1, 10)` while the old row is.
async fn rows_of_id_1(provider: &CayenneTableProvider) -> (i64, i64) {
    let ctx = SessionContext::new();
    ctx.register_table(TABLE, Arc::new(provider.clone_for_write()))
        .expect("register");
    let batches = ctx
        .sql(&format!(
            "SELECT count(*), CAST(coalesce(sum(v), -1) AS BIGINT) FROM {TABLE} WHERE id = 1"
        ))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    let value = |column: usize| {
        batches[0]
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("an int64 column")
            .value(0)
    };
    (value(0), value(1))
}

/// The table opened from the store alone by a new catalog with `access`.
async fn opened(
    bucket: &Arc<dyn ObjectStore>,
    data_url: &str,
    access: Access,
) -> CayenneTableProvider {
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
        NativeCatalogConfig {
            access,
            ..NativeCatalogConfig::default()
        },
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let ctx = SessionContext::new();
    CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(data_url).expect("data url"),
            store: Arc::clone(bucket),
        })
        .open(TABLE)
        .await
        .expect("open the table")
}

/// A transaction whose caller goes away after its catalog commit (a client
/// that disconnects) still publishes, so the table keeps one row per key: on
/// the writer after an inline checkpoint, on a replica, and when reopened.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_dropped_after_its_commit_still_publishes() {
    let (provider, bucket, data_url) = inline_table().await;
    let (task, committed, release) = transaction_held_after_commit(&provider);
    tokio::time::timeout(std::time::Duration::from_secs(30), committed)
        .await
        .expect("the transaction reaches its commit")
        .expect("the pause ran");
    task.abort();
    assert!(
        task.await.expect_err("the caller is gone").is_cancelled(),
        "the caller is dropped after the commit"
    );
    drop(release);

    // Once whatever the commit left running is done, flush the inline rows to
    // a data file, as maintenance does.
    let write_guard = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        provider.write_lock_arc().lock_owned(),
    )
    .await
    .expect("the write lock is released");
    provider
        .checkpoint_inlined_data()
        .await
        .expect("checkpoint the inline rows");
    drop(write_guard);

    assert_eq!(rows_of_id_1(&provider).await, (1, 0), "the writer");
    let replica = opened(&bucket, &data_url, Access::Replica).await;
    assert_eq!(rows_of_id_1(&replica).await, (1, 0), "a replica");
    provider.quiesce().await;
    let reopened = opened(&bucket, &data_url, Access::Writer).await;
    assert_eq!(rows_of_id_1(&reopened).await, (1, 0), "reopened");
}
