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

//! A replica extends the inline view it holds by the entries a followed commit
//! added. Tables of one log share its state, so another table's follow can move
//! it on while this one reloads.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use arrow::array::Int64Array;
use object_store::memory::InMemory;
use tokio::sync::Notify;

const TABLE: &str = "logs";
const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";

async fn open_catalog(bucket: &Arc<dyn ObjectStore>, access: Access) -> Arc<ObjectNativeCatalog> {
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
    Arc::new(catalog)
}

fn builder(
    bucket: &Arc<dyn ObjectStore>,
    data_url: &str,
    catalog: &Arc<ObjectNativeCatalog>,
    ctx: &SessionContext,
) -> CayenneTableProviderBuilder {
    CayenneTableProviderBuilder::new(
        Arc::clone(catalog) as Arc<dyn MetadataCatalog>,
        ctx.runtime_env(),
    )
    .with_object_store(ObjectStoreConfig {
        url: url::Url::parse(data_url).expect("data url"),
        store: Arc::clone(bucket),
    })
}

fn register(ctx: &SessionContext, table: &Arc<CayenneTableProvider>) {
    ctx.register_table(TABLE, Arc::clone(table) as Arc<dyn TableProvider>)
        .expect("register the table");
}

async fn insert(ctx: &SessionContext, first: i64, last: i64) {
    ctx.sql(&format!(
        "INSERT INTO {TABLE} SELECT value AS id FROM generate_series({first}, {last})"
    ))
    .await
    .expect("plan the insert")
    .collect()
    .await
    .expect("insert");
}

async fn ids(ctx: &SessionContext) -> Vec<i64> {
    ctx.sql(&format!("SELECT id FROM {TABLE} ORDER BY id"))
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("query")
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 ids")
                .values()
                .to_vec()
        })
        .collect()
}

/// A writer's table and a strict replica of it, which serves rows 1 to 30 in
/// three waiting entries.
struct Pair {
    writer: SessionContext,
    written: Arc<CayenneTableProvider>,
    replica: SessionContext,
    replica_catalog: Arc<ObjectNativeCatalog>,
    followed: Arc<CayenneTableProvider>,
}

async fn writer_and_replica() -> Pair {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer_catalog = open_catalog(&bucket, Access::Writer).await;
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        writer_catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let writer = SessionContext::new();
    let written = Arc::new(
        builder(&bucket, &data_url, &writer_catalog, &writer)
            .create(CreateTableOptions {
                table_name: TABLE.to_string(),
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config: VortexConfig {
                    compaction_background_interval_ms: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create the writer's table"),
    );
    register(&writer, &written);
    insert(&writer, 1, 10).await;

    let replica = SessionContext::new();
    let replica_catalog = open_catalog(&bucket, Access::Replica).await;
    let followed = Arc::new(
        builder(&bucket, &data_url, &replica_catalog, &replica)
            .open(TABLE)
            .await
            .expect("open the replica's table"),
    );
    followed.set_replica_view_lag(Duration::ZERO);
    register(&replica, &followed);
    for first in [11, 21] {
        insert(&writer, first, first + 9).await;
        assert_eq!(ids(&replica).await, Vec::from_iter(1..=first + 9));
    }
    Pair {
        writer,
        written,
        replica,
        replica_catalog,
        followed,
    }
}

/// The writer flushes and appends, and another table's follow of the same log
/// reaches both while this table reloads the append before them: every row is
/// served once.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_followed_while_a_replica_reloads_an_append_serves_every_row_once() {
    let Pair {
        writer,
        written,
        replica,
        replica_catalog,
        followed,
    } = writer_and_replica().await;

    insert(&writer, 31, 40).await;
    let flushed = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (rows, table_id) = (Arc::clone(&flushed), written.table_id().to_string());
    let (flush, session) = (Arc::clone(&written), writer.clone());
    *followed.test_followed_inline_entries_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let taken = flush.checkpoint_inlined_data().await.expect("flush");
            rows.store(taken, Ordering::Release);
            insert(&session, 41, 50).await;
            replica_catalog
                .follow_commits(&table_id, 0)
                .await
                .expect("another table follows the flush");
        })
    }));
    // The first query serves the commit it followed, which held 40 rows.
    for last in [40, 50] {
        assert_eq!(ids(&replica).await, Vec::from_iter(1..=last));
    }
    assert_eq!(
        flushed.load(Ordering::Acquire),
        40,
        "the flush ran meanwhile"
    );
}

/// A flush takes the entries waiting when it began. The replica drops those from
/// the view it holds and does not decode the ones left again.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_keeps_the_decoded_rows_a_followed_flush_left() {
    let Pair {
        writer,
        written,
        replica,
        followed,
        ..
    } = writer_and_replica().await;
    let (session, follower) = (writer.clone(), replica.clone());
    *written.test_inline_flush_post_write_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            insert(&session, 31, 40).await;
            assert_eq!(ids(&follower).await, Vec::from_iter(1..=40));
        })
    }));
    let flushed = written.checkpoint_inlined_data().await.expect("flush");
    assert!(flushed >= 30, "the flush takes the first entries");

    insert(&writer, 41, 50).await;
    let before = followed.inline_entries_decoded();
    assert_eq!(ids(&replica).await, Vec::from_iter(1..=50));
    assert_eq!(
        followed.inline_entries_decoded() - before,
        1,
        "only the entry appended after the flush is decoded"
    );
}

/// While the replica takes a followed commit over, a query serves one whole
/// commit: the one before, from a view young enough to reuse, or the followed
/// one, which a query that accepts no lag waits for.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_during_a_replicas_reload_serves_a_whole_commit() {
    let Pair {
        writer,
        replica,
        followed,
        ..
    } = writer_and_replica().await;
    followed.set_replica_view_lag(Duration::from_secs(60));
    assert_eq!(ids(&replica).await, Vec::from_iter(1..=30));
    insert(&writer, 31, 40).await;
    assert_eq!(
        ids(&replica).await,
        Vec::from_iter(1..=30),
        "the view is reused within its lag"
    );

    let (reached, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (at, go) = (Arc::clone(&reached), Arc::clone(&resume));
    *followed.test_followed_inline_entries_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            at.notify_one();
            go.notified().await;
        })
    }));
    let table = Arc::clone(&followed);
    let reload = tokio::spawn(async move { table.follow_committed_revision().await });
    reached.notified().await;
    let reused = tokio::time::timeout(Duration::from_secs(30), ids(&replica))
        .await
        .expect("a view within its lag needs no reload");
    assert_eq!(reused, Vec::from_iter(1..=30), "the commit before, whole");
    followed.set_replica_view_lag(Duration::ZERO);
    let query = tokio::spawn(async move { ids(&replica).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let waited = !query.is_finished();
    resume.notify_one();
    reload.await.expect("join").expect("follow");
    let served = query.await.expect("join");
    assert!(waited, "the query waits for the reload");
    assert_eq!(served, Vec::from_iter(1..=40));
}

/// Several clients query a replica that may serve a view for a while. Once one
/// of them has seen a followed commit, no query that starts later serves an
/// older one, although a view of it is still within its lag.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_never_goes_back_to_an_older_commit() {
    const COMMITS: i64 = 25;
    let Pair {
        writer,
        replica,
        followed,
        ..
    } = writer_and_replica().await;
    followed.set_replica_view_lag(Duration::from_millis(40));
    let (seen, done) = (
        Arc::new(AtomicI64::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let clients: Vec<_> = (0..4)
        .map(|_| {
            let (replica, seen, done) = (replica.clone(), Arc::clone(&seen), Arc::clone(&done));
            tokio::spawn(async move {
                while !done.load(Ordering::Acquire) {
                    let at_least = seen.load(Ordering::Acquire);
                    let served = ids(&replica).await;
                    let last = i64::try_from(served.len()).expect("count");
                    assert_eq!(served, Vec::from_iter(1..=last), "one whole commit");
                    assert!(last >= at_least, "{last} rows after a query saw {at_least}");
                    seen.fetch_max(last, Ordering::AcqRel);
                }
            })
        })
        .collect();
    for commit in 3..3 + COMMITS {
        insert(&writer, commit * 10 + 1, (commit + 1) * 10).await;
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    done.store(true, Ordering::Release);
    for client in clients {
        client.await.expect("a client never goes back");
    }
    followed.set_replica_view_lag(Duration::ZERO);
    assert_eq!(
        ids(&replica).await,
        Vec::from_iter(1..=(3 + COMMITS) * 10),
        "every commit"
    );
}
