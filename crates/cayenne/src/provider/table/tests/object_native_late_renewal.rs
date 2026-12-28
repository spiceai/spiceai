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

//! A query confirms the head between buffering an inline change and committing it.
//! A late renewal alone must not move the read boundary past that change.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::Int64Array;
use datafusion::prelude::{col, lit};
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;
use object_store_sim::{
    Op,
    fault::{Fault, FaultStore},
};

const TABLE: &str = "logs";

async fn open_catalog(bucket: &Arc<dyn ObjectStore>) -> Arc<ObjectNativeCatalog> {
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open catalog");
    catalog.init().await.expect("init catalog");
    Arc::new(catalog)
}

async fn insert(ctx: &SessionContext, values: &str) {
    ctx.sql(&format!("INSERT INTO logs VALUES {values}"))
        .await
        .expect("plan insert")
        .collect()
        .await
        .expect("insert");
}

async fn rows(ctx: &SessionContext) -> Vec<(i64, i64)> {
    let mut result = Vec::new();
    let batches = ctx
        .sql(r#"SELECT "LogId", v FROM logs ORDER BY "LogId", v"#)
        .await
        .expect("plan scan")
        .collect()
        .await
        .expect("scan");
    for batch in batches {
        let column = |i| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
        };
        result.extend((0..batch.num_rows()).map(|i| (column(0).value(i), column(1).value(i))));
    }
    result
}

#[derive(Clone, Copy, Debug)]
enum Operation {
    Scan,
    UpdateKey,
    UpdateRange,
    Delete,
    Insert,
    LostReply { takeover: bool },
}

async fn after_renewal(keyed: bool, op: Operation) {
    let storage: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faults = Arc::new(FaultStore::new(Arc::clone(&storage)));
    let bucket = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let catalog = open_catalog(&bucket).await;
    let url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let builder = |ctx: &SessionContext, catalog: Arc<ObjectNativeCatalog>| {
        CayenneTableProviderBuilder::new(catalog, ctx.runtime_env()).with_object_store(
            ObjectStoreConfig {
                url: url::Url::parse(&url).expect("data URL"),
                store: Arc::clone(&bucket),
            },
        )
    };
    let ctx = SessionContext::new();
    let key = keyed
        .then(|| "LogId".to_string())
        .into_iter()
        .collect::<Vec<_>>();
    let provider = builder(&ctx, Arc::clone(&catalog))
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: Arc::new(Schema::new(vec![
                Field::new("LogId", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
            ])),
            primary_key: key.clone(),
            on_conflict: keyed.then(|| OnConflict::Upsert(ColumnReference::new(key))),
            base_path: url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 1000,
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create table");
    ctx.register_table(TABLE, Arc::new(provider.clone_for_write()))
        .expect("register");
    insert(&ctx, "(1,10),(2,20)").await;
    assert_eq!(
        provider.checkpoint_inlined_data().await.expect("seed file"),
        2
    );
    faults.arm(
        Op::Cas,
        |path| path.filename() == Some("head"),
        Fault::DropResponse,
    );
    insert(&ctx, "(3,30)").await;
    let initial = [(1, 10), (2, 20), (3, 30)];
    assert_eq!(rows(&ctx).await, initial);

    let reopen = async |store: Arc<dyn ObjectStore>| {
        let ctx = SessionContext::new();
        let build = builder(&ctx, open_catalog(&store).await);
        let table = build.open(TABLE).await.expect("reopen from storage");
        ctx.register_table(TABLE, Arc::new(table))
            .expect("register reopened");
        ctx
    };

    // Stop at the same boundary as the change sink, after releasing the write lock.
    // The writer can renew without another instance taking over.
    let values = match op {
        Operation::LostReply { .. } => "(2,21),(3,31),(4,40)",
        _ if keyed => "(2,21),(4,40)",
        _ => "(4,40)",
    };
    let ((), write) = crate::catalog::with_same_record_commits(insert(&ctx, values)).await;
    provider.seal_unpublished(write.scope());
    if let Operation::LostReply { takeover } = op {
        // Lose the reply to this upsert, then hold the writer's read-back
        // until its lease is late. A successor reads the same store directly.
        let is_head = |path: &ObjectStorePath| path.filename() == Some("head");
        let before = faults.log().len();
        faults.arm(Op::Cas, is_head, Fault::DropResponse);
        faults.gate_polls(is_head);
        let mut expected = vec![(1, 10), (2, 21), (3, 31), (4, 40)];
        let next = {
            let commit = write.commit_pending_for(catalog.as_ref(), provider.table_id());
            tokio::pin!(commit);
            tokio::select! {
                result = &mut commit => panic!("commit did not wait for read-back: {result:?}"),
                gated = tokio::time::timeout(Duration::from_secs(10), faults.wait_gated(1)) => {
                    gated.expect("read back the head");
                }
            }
            assert!(
                faults.log()[before..]
                    .iter()
                    .any(|entry| matches!(entry.op, Op::Cas)
                        && is_head(&entry.path)
                        && entry.result.is_ok()),
                "the upsert reached storage before the lease lapsed"
            );
            provider.table_writes.hold_until_boot_ns(0);
            let next = if takeover {
                let next = reopen(Arc::clone(&storage)).await;
                assert_eq!(rows(&next).await, expected);
                Some(next)
            } else {
                None
            };
            faults.open_reads();
            commit.await.expect("the write landed");
            next
        };
        // Let the successor advance the head after the old writer has
        // resolved its commit, but before it publishes its buffered rows.
        if let Some(next) = &next {
            insert(next, "(5,50)").await;
            expected.push((5, 50));
        }
        let during = rows(&ctx).await;
        if takeover {
            assert_eq!(during, expected);
            assert!(provider.table_writes.ended());
        } else {
            // No successor. The committed write has not yet published locally.
            assert_eq!(during, initial);
            provider.table_writes.hold_until_boot_ns(u64::MAX);
        }
        write.run().await;
        assert_eq!(rows(&ctx).await, expected);
        if let Some(next) = next {
            let attempt = async {
                ctx.sql("INSERT INTO logs VALUES (6,60)")
                    .await?
                    .collect()
                    .await
            }
            .await;
            assert!(attempt.is_err(), "former writer accepted another row");
            assert_eq!(rows(&next).await, expected);
        }
        assert_eq!(rows(&reopen(storage).await).await, expected);
        return;
    }
    provider.table_writes.hold_until_boot_ns(0);
    assert_eq!(rows(&ctx).await, initial);
    provider.table_writes.hold_until_boot_ns(u64::MAX);
    write
        .commit_pending_for(catalog.as_ref(), provider.table_id())
        .await
        .expect("commit");
    write.run().await;

    // Check each operation independently. In particular, a failed scan must not
    // prevent testing which values a subsequent UPDATE actually persisted.
    let mut expected = vec![(1, 10), (2, if keyed { 21 } else { 20 }), (3, 30), (4, 40)];
    match op {
        Operation::Scan | Operation::LostReply { .. } => (),
        Operation::Insert => {
            insert(&ctx, "(2,200)").await;
            if keyed {
                expected[1].1 = 200;
            } else {
                expected.insert(2, (2, 200));
            }
        }
        Operation::Delete | Operation::UpdateKey | Operation::UpdateRange => {
            let id = col(r#""LogId""#);
            let target = if keyed { 2i64 } else { 4i64 };
            let plan = if matches!(op, Operation::Delete) {
                expected.retain(|(k, _)| *k != target);
                provider
                    .delete_from(&ctx.state(), vec![id.eq(lit(target))])
                    .await
            } else {
                let range = matches!(op, Operation::UpdateRange);
                for (k, v) in &mut expected {
                    if *k == target || (range && *k > 1) {
                        *v += 100;
                    }
                }
                let filter = if range {
                    id.gt(lit(1i64))
                } else {
                    id.eq(lit(target))
                };
                provider
                    .update(
                        &ctx.state(),
                        vec![("v".to_string(), col("v") + lit(100i64))],
                        vec![filter],
                    )
                    .await
            }
            .expect("plan mutation");
            datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("apply mutation");
        }
    }
    let live = rows(&ctx).await;
    provider.checkpoint_inlined_data().await.expect("flush");
    provider.force_full_compaction().await.expect("compact");
    let next = reopen(Arc::clone(&bucket)).await;
    assert_eq!(
        rows(&next).await,
        expected,
        "reopen after {op:?}, keyed={keyed}"
    );
    assert_eq!(live, expected, "live after {op:?}, keyed={keyed}");
}

#[tokio::test]
async fn short_live_keyed_scan() {
    after_renewal(true, Operation::Scan).await;
}

#[tokio::test]
async fn short_live_append_scan() {
    after_renewal(false, Operation::Scan).await;
}

#[tokio::test]
async fn short_live_keyed_update_key() {
    after_renewal(true, Operation::UpdateKey).await;
}

#[tokio::test]
async fn short_live_append_update_key() {
    after_renewal(false, Operation::UpdateKey).await;
}

#[tokio::test]
async fn short_live_keyed_update_range() {
    after_renewal(true, Operation::UpdateRange).await;
}

#[tokio::test]
async fn short_live_append_update_range() {
    after_renewal(false, Operation::UpdateRange).await;
}

#[tokio::test]
async fn short_live_keyed_delete() {
    after_renewal(true, Operation::Delete).await;
}

#[tokio::test]
async fn short_live_append_delete() {
    after_renewal(false, Operation::Delete).await;
}

#[tokio::test]
async fn short_live_keyed_upsert() {
    after_renewal(true, Operation::Insert).await;
}

#[tokio::test]
async fn short_live_append_insert() {
    after_renewal(false, Operation::Insert).await;
}

/// A single upsert replaces a row from a file and one still inline.
/// Neither old version may survive the commit or return on reopen.
#[rstest::rstest]
#[case::late_renewal(false)]
#[case::takeover(true)]
#[tokio::test(flavor = "multi_thread")]
async fn keyed_inline_upsert_after_a_lost_reply_serves_each_version_once(#[case] takeover: bool) {
    after_renewal(true, Operation::LostReply { takeover }).await;
}
