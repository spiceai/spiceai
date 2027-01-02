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

//! A native text search reads what an ordinary scan of its view reads: the
//! full-text runs and manifest row counts captured with the view's files, and
//! no object after the view's read deadline.

use super::*;
use crate::full_text_index::FullTextWrite;
use crate::metadata::{IndexRunRecord, ObjectStoreConfig};
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use arrow::array::AsArray;
use object_store::memory::InMemory;

const TABLE: &str = "notes";
const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
/// One append, one data file and one full-text run each.
const APPENDS: [&str; 3] = [
    "INSERT INTO notes VALUES (1, 'red apple'), (2, 'blue sky'), (3, 'red car')",
    "INSERT INTO notes VALUES (4, 'red sun'), (5, 'green leaf'), (6, 'rod iron')",
    "INSERT INTO notes VALUES (7, 'red wine'), (8, NULL), (9, 'blue brick')",
];
/// The ids whose body has the word `red`.
const RED: [i64; 4] = [1, 3, 4, 7];

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]))
}

fn config() -> VortexConfig {
    VortexConfig {
        compaction_background_interval_ms: 0,
        // No pass runs unprompted: a test drives its own rewrite.
        compaction_trigger_files: 1_000,
        inline_max_rows: 0,
        inline_max_bytes: 0,
        stream_publish_interval_ms: 0,
        ..VortexConfig::default()
    }
}

async fn open_catalog(bucket: &Arc<dyn ObjectStore>, access: Access) -> ObjectNativeCatalog {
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
    catalog
}

fn builder(
    bucket: &Arc<dyn ObjectStore>,
    data_url: &str,
    catalog: ObjectNativeCatalog,
    ctx: &SessionContext,
) -> CayenneTableProviderBuilder {
    CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(data_url).expect("data url"),
            store: Arc::clone(bucket),
        })
        .with_context(CayenneContext::new(&config(), ctx.runtime_env(), TABLE))
        .with_full_text_write(FullTextWrite::for_local_search("body".to_string()))
}

/// A writer's table with a native full-text index on `body` and three data
/// files, each with its own run, and the location's store and data path.
async fn writer() -> (
    Arc<dyn ObjectStore>,
    String,
    SessionContext,
    Arc<CayenneTableProvider>,
) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = open_catalog(&bucket, Access::Writer).await;
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(TABLE)
    );
    let ctx = SessionContext::new();
    let table = builder(&bucket, &data_url, catalog, &ctx)
        .create(CreateTableOptions {
            table_name: TABLE.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: config(),
        })
        .await
        .expect("create the writer's table");
    let table = Arc::new(table);
    ctx.register_table(TABLE, Arc::clone(&table) as Arc<dyn TableProvider>)
        .expect("register the writer's table");
    for sql in APPENDS {
        ctx.sql(sql)
            .await
            .expect("plan the insert")
            .collect()
            .await
            .expect("insert");
    }
    table
        .drain_in_flight_maintenance()
        .await
        .expect("drain the writes' maintenance");
    assert_eq!(
        text_runs(&table).await.len(),
        APPENDS.len(),
        "precondition: each append registered one run"
    );
    (bucket, data_url, ctx, table)
}

/// The table's registered full-text runs.
async fn text_runs(table: &CayenneTableProvider) -> Vec<IndexRunRecord> {
    table
        .catalog()
        .list_index_runs(table.table_id())
        .await
        .expect("list the index runs")
        .into_iter()
        .filter(|run| run.index_key.starts_with("fts-"))
        .collect()
}

/// Unregister `runs` through the catalog, as a retirement would.
async fn unregister(table: &CayenneTableProvider, runs: &[IndexRunRecord]) {
    for run in runs {
        table
            .catalog()
            .remove_index_run(table.table_id(), &run.index_key, &run.run_name)
            .await
            .expect("unregister a run");
    }
}

/// Run `step` once a text search of `table` has captured its view, before
/// the search reads anything.
fn after_text_view(
    table: &CayenneTableProvider,
    step: impl FnOnce() -> futures::future::BoxFuture<'static, ()> + Send + 'static,
) {
    *table.test_post_scan_view_selection_hook.lock() = Some(Box::new(step));
}

/// The sorted ids of every row `text_match(red)` returns on `ctx`.
async fn red_ids(
    ctx: &SessionContext,
    table: &Arc<CayenneTableProvider>,
) -> datafusion_common::Result<Vec<i64>> {
    let provider = table.local_text_match("red")?;
    let batches = ctx.read_table(provider)?.collect().await?;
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
    Ok(ids)
}

/// A run unregistered after a search captured its view does not take the
/// coverage of the view's files away: the search reads the runs it captured.
#[tokio::test]
async fn a_text_search_reads_the_runs_its_view_captured() {
    let (_bucket, _data_url, ctx, table) = writer().await;
    let runs = text_runs(&table).await;
    let held = Arc::clone(&table);
    after_text_view(&table, move || {
        Box::pin(async move { unregister(&held, &runs).await })
    });

    let ids = red_ids(&ctx, &table)
        .await
        .expect("a search reads the runs its view captured");
    assert!(
        text_runs(&table).await.is_empty(),
        "precondition: every run was unregistered after the view was captured"
    );
    assert_eq!(ids, RED);
}

/// A compaction that commits after a search captured its view does not change
/// what the search reads: the files, runs and row counts of its view.
#[tokio::test]
async fn a_text_search_stays_exact_across_a_compaction_after_its_capture() {
    let (_bucket, _data_url, ctx, table) = writer().await;
    let held = Arc::clone(&table);
    after_text_view(&table, move || {
        Box::pin(async move {
            assert!(
                held.force_full_compaction().await.expect("compact"),
                "precondition: the compaction committed"
            );
        })
    });

    let ids = red_ids(&ctx, &table)
        .await
        .expect("a search across a compaction");
    // A table with no primary key compacts in place, under the same snapshot
    // id, so the new run of its output shows that the compaction committed.
    assert!(
        text_runs(&table).await.len() > APPENDS.len(),
        "precondition: the compaction registered the run of its output"
    );
    assert_eq!(ids, RED);
    assert_eq!(
        red_ids(&ctx, &table)
            .await
            .expect("a search of the compacted table"),
        RED
    );
}

/// A compaction that commits after a search captured its view, and the
/// unregistration of the runs of the files it replaced, as a retirement of
/// those runs would do: the search still reads the files and runs of its
/// view.
#[tokio::test]
async fn a_text_search_stays_exact_when_a_compaction_retires_its_runs() {
    let (_bucket, _data_url, ctx, table) = writer().await;
    let replaced = text_runs(&table).await;
    let held = Arc::clone(&table);
    after_text_view(&table, move || {
        Box::pin(async move {
            assert!(
                held.force_full_compaction().await.expect("compact"),
                "precondition: the compaction committed"
            );
            unregister(&held, &replaced).await;
        })
    });

    let ids = red_ids(&ctx, &table)
        .await
        .expect("a search reads the runs its view captured");
    assert_eq!(ids, RED);
}

/// A replica's text search stops at its view's read deadline, as a scan
/// does: once the data-file retention has passed since the view was last
/// confirmed current, the writer may have deleted the files and runs the
/// view names.
#[tokio::test]
async fn a_replica_text_search_stops_at_its_read_deadline() {
    let (bucket, data_url, _writer, _table) = writer().await;
    let replica = SessionContext::new();
    let table = Arc::new(
        builder(
            &bucket,
            &data_url,
            open_catalog(&bucket, Access::Replica).await,
            &replica,
        )
        .open(TABLE)
        .await
        .expect("open the replica's table"),
    );
    assert!(
        table.serves_from_writer(),
        "precondition: the replica serves the writer's commits"
    );
    assert_eq!(
        red_ids(&replica, &table)
            .await
            .expect("a replica's search within its deadline"),
        RED
    );

    let retention = Duration::from_secs(1);
    let _retention = crate::metastore_layout::test_retention::set(retention);
    after_text_view(&table, move || {
        Box::pin(async move {
            tokio::time::sleep(retention + Duration::from_millis(200)).await;
        })
    });
    let error = red_ids(&replica, &table)
        .await
        .expect_err("a search that starts reading past its deadline");
    let expected = crate::dataset_storage::query_outlived_files_message(TABLE, retention);
    assert!(
        error.to_string().contains(&expected),
        "expected '{expected}', got: {error}"
    );
}
