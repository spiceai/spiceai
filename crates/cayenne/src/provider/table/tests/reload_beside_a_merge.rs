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

//! A write can commit its deletes and fail before it publishes them. A reload from the
//! catalog then loads them, and lets merges pass them. A merge that reads the deletes
//! before the reload and what holds it back after would mark rows as clean of a delete
//! it never applied.

use super::*;
use crate::metadata::DeletionMode;
use arrow::array::Int64Array;
use datafusion_table_providers::util::column_reference::ColumnReference;

fn upsert(ids: std::ops::Range<i64>, v: i64) -> SendableRecordBatchStream {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let rows = ids.end - ids.start;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(Int64Array::from_iter_values((0..rows).map(|_| v))),
        ],
    )
    .expect("a batch");
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter([Ok(batch)]),
    ))
}

/// Appends as a partition's coordinator does. Without `publishes`, it stops with an
/// error once the catalog transaction committed.
async fn append(
    catalog: &CayenneCatalog,
    table: &CayenneTableProvider,
    ids: std::ops::Range<i64>,
    v: i64,
    publishes: bool,
) {
    let mut prepared = table
        .begin_deferred_snapshot_append(upsert(ids, v), 1)
        .await
        .expect("stage the append");
    let fence = prepared.lock_listing_fence_write_owned().await;
    prepared
        .apply_under_held_barrier()
        .await
        .expect("move the staged files");
    drop(fence);
    prepared
        .prepare_deferred_manifest()
        .await
        .expect("the manifest");
    let mut on_conflict = prepared.take_prepared_on_conflict().expect("the deletes");
    let fence = prepared.lock_listing_fence_write_owned().await;
    let mut txn = catalog.begin_transaction().await.expect("begin");
    catalog
        .apply_prepared_on_conflict_in_txn(&mut *txn, &mut on_conflict)
        .await
        .expect("the deletes' record");
    txn.commit().await.expect("commit");
    on_conflict.mark_catalog_committed();
    if !publishes {
        drop(on_conflict);
        drop(fence);
        drop(prepared);
        return;
    }
    let sequence = on_conflict.snapshot_sequence();
    prepared.publish_on_conflict_under_held_fence(on_conflict);
    prepared.publish_validated_file_keys(Some(sequence));
    drop(fence);
    prepared
        .remove_committed_staging_wal()
        .await
        .expect("remove the staging WAL");
    prepared.finish_deferred_snapshot_maintenance();
    prepared.finish().await.expect("finish");
}

/// What `step` ends with, or a panic that names `what` when it does not end.
async fn within<T>(what: &str, step: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), step)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting until {what}"))
}

/// A keyed table whose merges run only when a test asks for them.
async fn table(
    name: &str,
) -> (
    tempfile::TempDir,
    Arc<CayenneCatalog>,
    Arc<CayenneTableProvider>,
) {
    let dir = tempfile::tempdir().expect("a directory");
    let catalog = Arc::new(
        CayenneCatalog::new(format!("sqlite://{}", dir.path().join("c.db").display()))
            .expect("a catalog"),
    );
    catalog.init().await.expect("init the catalog");
    let table = CayenneTableProviderBuilder::new(
        Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
        SessionContext::new().runtime_env(),
    )
    .create(CreateTableOptions {
        table_name: name.to_string(),
        schema: upsert(0..1, 0).schema(),
        primary_key: vec!["id".to_string()],
        on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".to_string(),
        ]))),
        base_path: dir.path().join("data").to_string_lossy().into_owned(),
        partition_column: None,
        vortex_config: VortexConfig {
            deletion_mode: DeletionMode::Key,
            compaction_background_interval_ms: 0,
            // A merge has enough runs without those a staged delete holds back.
            compaction_trigger_protected_snapshots: 4,
            ..VortexConfig::default()
        },
    })
    .await
    .expect("create the table");
    let table = Arc::new(table);
    table
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    (dir, catalog, table)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_between_a_merges_reads_brings_no_replaced_row_back() {
    for bake in [true, false] {
        let name = if bake {
            "reload_beside_a_bake"
        } else {
            "reload_beside_a_merge"
        };
        let (_dir, catalog, table) = table(name).await;
        append(&catalog, &table, 0..100, 0, true).await;
        for v in 2..9 {
            if v == 6 {
                // Newer than what a bake takes, so it does not keep the bake from pruning.
                append(&catalog, &table, 0..10, 1, false).await;
            }
            append(&catalog, &table, 50..100, v, true).await;
        }
        assert!(table.staged_key_deletes.oldest().is_some(), "still held");

        let reload: Arc<ParkingMutex<Option<tokio::task::JoinHandle<Result<()>>>>> = Arc::default();
        *table.test_merge_deletes_read_hook.lock() = Some(Box::new({
            let (table, reload) = (Arc::clone(&table), Arc::clone(&reload));
            move || {
                Box::pin(async move {
                    let (loaded, load_ends) = tokio::sync::oneshot::channel();
                    *table.test_reload_before_publish_hook.lock() = Some(Box::new(move || {
                        Box::pin(async move {
                            loaded.send(()).expect("the merge waits");
                        })
                    }));
                    let task = tokio::spawn({
                        let table = Arc::clone(&table);
                        async move { table.refresh(&table).await }
                    });
                    within("the reload read the catalog", load_ends)
                        .await
                        .expect("the reload read the catalog");
                    // A queued writer keeps new readers out.
                    within("the reload published or waits for the fence", async {
                        while !task.is_finished() && table.listing_fence.try_read().is_ok() {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await;
                    *reload.lock() = Some(task);
                })
            }
        }));
        let merge = async || {
            if bake {
                table.bake_seq_prefix_protected_snapshots().await
            } else {
                table.compact_protected_snapshots_subset(usize::MAX).await
            }
        };
        let merged = within("a merge ran beside the reload", async {
            loop {
                let merged = merge().await.expect("a merge beside the reload");
                if merged || reload.lock().is_some() {
                    break merged;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(merged, "premise: it merged");
        let reload = reload
            .lock()
            .take()
            .expect("premise: the reload ran beside it");
        within("the reload ends", reload)
            .await
            .expect("join")
            .expect("reload");
        let expected: Vec<(i64, i64)> = (0..100)
            .map(|id| {
                (
                    id,
                    if id < 10 {
                        1
                    } else if id < 50 {
                        0
                    } else {
                        8
                    },
                )
            })
            .collect();
        let ctx = SessionContext::new();
        assert_eq!(collect_id_value_pairs(&ctx, &table, name).await, expected);
        assert!(table.staged_key_deletes.oldest().is_none(), "let go");
        within("a merge passes the loaded delete", async {
            while !merge().await.expect("a merge") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        let ctx = SessionContext::new();
        assert_eq!(collect_id_value_pairs(&ctx, &table, name).await, expected);
    }
}

/// A reload that read the snapshots before a bake replaced some puts none of them back
/// once the bake pruned the deletes that hid their rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_puts_no_snapshot_back_that_a_bake_replaced() {
    let name = "reload_across_a_bake";
    let (_dir, catalog, table) = table(name).await;
    append(&catalog, &table, 0..100, 0, true).await;
    append(&catalog, &table, 50..100, 1, true).await;
    for v in 2..8 {
        append(&catalog, &table, v * 100..v * 100 + 10, v, true).await;
    }
    let deletes = table.deletion_index_len();

    let (planned, plan_ends) = tokio::sync::oneshot::channel();
    let (bake, bake_waits) = tokio::sync::oneshot::channel::<()>();
    *table.test_bake_input_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            planned.send(()).expect("the test waits");
            bake_waits.await.expect("the test goes on");
        })
    }));
    let (loaded, load_ends) = tokio::sync::oneshot::channel();
    let (publish, reload_waits) = tokio::sync::oneshot::channel::<()>();
    *table.test_reload_before_publish_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            loaded.send(()).expect("the test waits");
            reload_waits.await.expect("the test goes on");
        })
    }));
    let baking = tokio::spawn({
        let table = Arc::clone(&table);
        async move {
            loop {
                if table.bake_seq_prefix_protected_snapshots().await? {
                    return Ok::<_, Error>(());
                }
                // An append's own upkeep can hold the compaction lock.
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });
    within("the bake chose its inputs", plan_ends)
        .await
        .expect("the bake chose its inputs");
    let reloading = tokio::spawn({
        let table = Arc::clone(&table);
        async move { table.refresh(&table).await }
    });
    within("the reload read the snapshots", load_ends)
        .await
        .expect("the reload read the snapshots");
    bake.send(()).expect("the bake waits");
    within("the bake ends", baking)
        .await
        .expect("join")
        .expect("bake");
    assert!(table.deletion_index_len() < deletes, "premise: it pruned");
    let left = table.protected_snapshot_ids();
    publish.send(()).expect("the reload waits");
    within("the reload ends", reloading)
        .await
        .expect("join")
        .expect("reload");

    let mut expected: Vec<(i64, i64)> = (0..100).map(|id| (id, i64::from(id >= 50))).collect();
    expected.extend((2..8).flat_map(|v| (v * 100..v * 100 + 10).map(move |id| (id, v))));
    let ctx = SessionContext::new();
    assert_eq!(collect_id_value_pairs(&ctx, &table, name).await, expected);
    assert_eq!(table.protected_snapshot_ids(), left);
}

/// Runs one merge each time a reload has read the snapshots, until none is due.
fn merge_after_each_read(table: Arc<CayenneTableProvider>, merges: Arc<AtomicU64>) {
    let hook = Arc::clone(&table.test_reload_before_publish_hook);
    *hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let least = table.context.compaction_trigger_protected_snapshots();
            while table.protected_snapshots.load().len() >= least {
                if table
                    .compact_protected_snapshots_subset(least)
                    .await
                    .expect("a merge")
                {
                    merges.fetch_add(1, Ordering::Relaxed);
                    merge_after_each_read(table, merges);
                    return;
                }
                // Another maintenance pass can hold the compaction lock.
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    }));
}

/// A reload reads again for each merge that lands beside it, and ends once none does:
/// it holds the write lock, so no append adds a snapshot to merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_ends_after_merges_replaced_each_of_its_reads() {
    let name = "reload_across_merges";
    let (_dir, catalog, table) = table(name).await;
    append(&catalog, &table, 0..100, 0, true).await;
    for v in 1..30 {
        append(&catalog, &table, 50..100, v, true).await;
    }
    let merges = Arc::new(AtomicU64::new(0));
    merge_after_each_read(Arc::clone(&table), Arc::clone(&merges));
    within("the reload ends", table.refresh(&table))
        .await
        .expect("reload");

    let merges = merges.load(Ordering::Relaxed);
    assert!(merges > 1, "premise: {merges} merges ran beside the reload");
    let expected: Vec<(i64, i64)> = (0..100)
        .map(|id| (id, if id < 50 { 0 } else { 29 }))
        .collect();
    let ctx = SessionContext::new();
    assert_eq!(collect_id_value_pairs(&ctx, &table, name).await, expected);
    let kept = CayenneTableProvider::load_protected_snapshots(
        Arc::clone(&table.catalog),
        &table.table_metadata.table_id,
        &table.pk_deletion_strategy,
        false,
    )
    .await
    .expect("the catalog's snapshots");
    assert_eq!(**table.protected_snapshots.load(), kept);
}

/// A checkpoint that flushes only deletes publishes them without a snapshot. A reload that
/// read the deletes before it must not publish what it read over them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_beside_a_checkpoint_of_deletes_brings_no_deleted_row_back() {
    beside_a_checkpoint_of_deletes("reload_beside_deletes", false).await;
}

/// The same for the recovery of a commit whose publication was cut short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_beside_a_checkpoint_of_deletes_brings_no_deleted_row_back() {
    beside_a_checkpoint_of_deletes("recovery_beside_deletes", true).await;
}

async fn beside_a_checkpoint_of_deletes(name: &str, recovers: bool) {
    let dir = tempfile::tempdir().expect("a directory");
    let catalog = Arc::new(
        CayenneCatalog::new(format!("sqlite://{}", dir.path().join("c.db").display()))
            .expect("a catalog"),
    ) as Arc<dyn MetadataCatalog>;
    catalog.init().await.expect("init the catalog");
    let ctx = SessionContext::new();
    let schema = upsert(0..1, 0).schema();
    let table = Arc::new(
        CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec!["id".to_string()],
                on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                base_path: dir.path().join("data").to_string_lossy().into_owned(),
                partition_column: None,
                vortex_config: VortexConfig {
                    cdc_durability: crate::metadata::CdcDurability::Memory,
                    cdc_mem_tier_shards: 1,
                    deletion_mode: DeletionMode::Key,
                    compaction_background_interval_ms: 3_600_000,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the table"),
    );
    table.install_slot_advancer(Arc::new(NoopSlotAdvancer));
    table
        .write_cdc_append_stream(upsert(7..9, 70), &ctx.task_ctx())
        .await
        .expect("the rows")
        .finish()
        .await
        .expect("the rows");
    table.checkpoint_mem_tier().await.expect("store the rows");
    table
        .write_cdc_append_stream(upsert(7..8, 71), &ctx.task_ctx())
        .await
        .expect("an update in memory")
        .finish()
        .await
        .expect("an update in memory");
    table
        .write_cdc_delete_keys_in_memory(&int64_id_batch(&[7]))
        .await
        .expect("a delete")
        .expect("premise: the delete stays in memory");
    assert_eq!(scan_id_values(&table).await, [(8, 70)], "premise: deleted");

    let protected = table.protected_snapshot_ids();
    let checkpointed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook = if recovers {
        &table.test_recovery_before_publish_hook
    } else {
        &table.test_reload_before_publish_hook
    };
    *hook.lock() = Some(Box::new({
        let (table, checkpointed) = (Arc::clone(&table), Arc::clone(&checkpointed));
        move || {
            Box::pin(async move {
                let rows = within(
                    "the checkpoint ends beside the reload",
                    table.checkpoint_mem_tier(),
                )
                .await
                .expect("the checkpoint");
                assert_eq!(rows, 0, "premise: it flushed only deletes");
                checkpointed.store(true, Ordering::Release);
            })
        }
    }));
    let reload = async {
        if recovers {
            let _write = table.write_lock_arc().lock_owned().await;
            table.publish_recovered_protected_snapshots().await
        } else {
            table.refresh(&table).await
        }
    };
    within("the reload ends", reload).await.expect("the reload");
    assert!(checkpointed.load(Ordering::Acquire), "premise: it ran");
    assert_eq!(
        table.protected_snapshot_ids(),
        protected,
        "premise: the checkpoint added no snapshot"
    );
    assert_eq!(scan_id_values(&table).await, [(8, 70)]);
}
