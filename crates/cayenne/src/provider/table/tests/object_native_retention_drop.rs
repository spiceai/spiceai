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

//! A delete by an upper bound on a table with no primary key in the
//! object-native location takes a file out of the snapshot unread only when the
//! file's record has statistics that prove every row matches. A file whose
//! writer recorded none is read, and the delete is as exact.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::Int64Array;
use datafusion_expr::lit;
use object_store::memory::InMemory;
use object_store_sim::Op;
use object_store_sim::fault::FaultStore;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

/// The name and recorded statistics of each file of the current snapshot.
async fn files(provider: &CayenneTableProvider) -> HashMap<String, bool> {
    provider
        .catalog()
        .get_snapshot_files(provider.table_id(), &provider.get_current_snapshot_id())
        .await
        .expect("the snapshot's manifest")
        .into_iter()
        .map(|file| {
            let name = file.file_path.rsplit('/').next().unwrap_or_default();
            (name.to_string(), file.recorded_statistics.is_some())
        })
        .collect()
}

/// Appends ids `first..first + 100` as one file, and returns its name.
async fn append(provider: &CayenneTableProvider, first: i64) -> String {
    let before = files(provider).await;
    let ids = Int64Array::from_iter_values(first..first + 100);
    let batch = RecordBatch::try_new(schema(), vec![Arc::new(ids)]).expect("batch");
    insert_batch(provider, batch).await;
    let added: Vec<String> = files(provider)
        .await
        .into_keys()
        .filter(|name| !before.contains_key(name))
        .collect();
    assert_eq!(added.len(), 1, "one file per append");
    added[0].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_file_with_no_recorded_statistics_is_read() {
    let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let bucket = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder("logs")
    );
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: bucket,
        })
        .create(CreateTableOptions {
            table_name: "logs".to_string(),
            schema: schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                compaction_trigger_files: 1_000,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the placed table");

    let recorded = append(&provider, 0).await;
    provider
        .test_skip_file_statistics
        .store(true, Ordering::Release);
    let unrecorded = append(&provider, 100).await;
    provider
        .test_skip_file_statistics
        .store(false, Ordering::Release);
    let boundary = append(&provider, 200).await;
    let live = append(&provider, 300).await;
    assert_eq!(
        files(&provider).await,
        HashMap::from([
            (recorded.clone(), true),
            (unrecorded.clone(), false),
            (boundary.clone(), true),
            (live.clone(), true),
        ]),
        "fixture: one file has no recorded statistics"
    );

    let from = requests.log().len();
    let plan = provider
        .delete_from(&ctx.state(), vec![col("id").lt(lit(250_i64))])
        .await
        .expect("plan the delete");
    let deleted = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("delete");
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .expect("count")
        .value(0);
    let reads = |file: &str| {
        requests
            .log()
            .iter()
            .skip(from)
            .filter(|request| matches!(request.op, Op::Get | Op::GetConditional | Op::Head))
            .filter(|request| request.path.filename() == Some(file))
            .count()
    };
    assert_eq!(count, 250);
    assert_eq!(reads(&recorded), 0, "its statistics prove it expired");
    assert_ne!(reads(&unrecorded), 0, "nothing proves it");
    assert_ne!(reads(&boundary), 0, "boundary file straddles the cutoff");
    assert_eq!(reads(&live), 0, "its statistics prove no row matches");
    assert_eq!(
        files(&provider).await,
        HashMap::from([(boundary, true), (live, true)]),
        "both files the delete emptied left the snapshot"
    );
    let expected: Vec<i64> = (250..400).collect();
    assert_eq!(scan_sorted_ids(&provider).await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_file_with_nulls_and_all_null_file_are_skipped_unread() {
    let nullable_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let bucket = Arc::clone(&requests) as Arc<dyn ObjectStore>;
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder("logs_nullable")
    );
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: bucket,
        })
        .create(CreateTableOptions {
            table_name: "logs_nullable".to_string(),
            schema: Arc::clone(&nullable_schema),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                compaction_trigger_files: 1_000,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the placed table");

    let insert_opts = |values: Vec<Option<i64>>| {
        let schema = Arc::clone(&nullable_schema);
        let provider = &provider;
        async move {
            let before = files(provider).await;
            let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))])
                .expect("batch");
            insert_batch(provider, batch).await;
            files(provider)
                .await
                .into_keys()
                .find(|name| !before.contains_key(name))
                .expect("one file per append")
        }
    };

    let expired_clean = insert_opts((0..10).map(Some).collect()).await;
    let expired_with_null = insert_opts(vec![Some(10), None, Some(20)]).await;
    let live_with_null = insert_opts(vec![Some(100), None, Some(200)]).await;
    let all_null = insert_opts(vec![None, None, None]).await;

    let from = requests.log().len();
    let plan = provider
        .delete_from(&ctx.state(), vec![col("id").lt(lit(100_i64))])
        .await
        .expect("plan the delete");
    let deleted = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("delete");
    let count = deleted[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .expect("count")
        .value(0);
    let reads = |file: &str| {
        requests
            .log()
            .iter()
            .skip(from)
            .filter(|request| matches!(request.op, Op::Get | Op::GetConditional | Op::Head))
            .filter(|request| request.path.filename() == Some(file))
            .count()
    };
    assert_eq!(
        count, 12,
        "10 from expired_clean + 2 non-NULL from expired_with_null"
    );
    assert_eq!(
        reads(&expired_clean),
        0,
        "expired clean file removed unread"
    );
    assert_ne!(
        reads(&expired_with_null),
        0,
        "expired file with NULL must be read so its NULL row survives"
    );
    assert_eq!(
        reads(&live_with_null),
        0,
        "live file with NULL skipped unread"
    );
    assert_eq!(reads(&all_null), 0, "all-NULL file skipped unread");

    let remaining_files = files(&provider).await;
    assert!(!remaining_files.contains_key(&expired_clean));
    assert!(remaining_files.contains_key(&expired_with_null));
    assert!(remaining_files.contains_key(&live_with_null));
    assert!(remaining_files.contains_key(&all_null));

    let batches = datafusion::physical_plan::collect(
        provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan"),
        ctx.task_ctx(),
    )
    .await
    .expect("collect");
    let mut vals: Vec<Option<i64>> = batches
        .iter()
        .flat_map(|b| {
            let arr = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id");
            (0..arr.len()).map(move |i| (!arr.is_null(i)).then(|| arr.value(i)))
        })
        .collect();
    vals.sort();
    assert_eq!(
        vals,
        vec![None, None, None, None, None, Some(100), Some(200)],
        "all 5 NULLs and both live values survive"
    );
}
