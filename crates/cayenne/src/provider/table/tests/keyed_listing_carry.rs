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

//! A keyed table's cached listing carried over the appends it publishes.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::partition_key::PartitionKeyField;
use arrow::array::{Int64Array, TimestampMicrosecondArray};
use object_store::memory::InMemory;

const HOUR_MICROS: i64 = 3_600_000_000;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]))
}

/// Rows `(id, ts)`, `ts` in microseconds since the epoch.
fn rows(rows: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|(id, _)| *id))),
            Arc::new(
                TimestampMicrosecondArray::from_iter_values(rows.iter().map(|(_, ts)| *ts))
                    .with_timezone("UTC"),
            ),
        ],
    )
    .expect("a batch")
}

/// `count` rows from id `first` on, spread over hour `hour`.
fn in_hour(first: i64, count: i64, hour: i64) -> Vec<(i64, i64)> {
    (first..first + count)
        .map(|id| (id, hour * HOUR_MICROS + (id * 7_919 % 3_600) * 1_000_000))
        .collect()
}

/// An object-native table keyed by `date_trunc('hour', ts)`, with a scan-view
/// cache as the runtime gives it, registered in the returned context as `t`.
async fn hour_keyed_table(name: &str) -> (Arc<CayenneTableProvider>, SessionContext) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the object-native catalog");
    native.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: bucket,
        })
        .with_partition_key(vec![PartitionKeyField {
            name: "hour".to_string(),
            expression: "date_trunc('hour', ts)".to_string(),
            expr: datafusion::functions::expr_fn::date_trunc(
                datafusion::prelude::lit("hour"),
                col("ts"),
            ),
        }])
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                compaction_background_interval_ms: 3_600_000,
                compaction_trigger_files: usize::MAX,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    let provider = Arc::new(provider);
    provider.init_scan_view_cache();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)
        .expect("register the table");
    (provider, ctx)
}

/// The ids of the rows `WHERE filter`, sorted.
async fn ids_where(ctx: &SessionContext, filter: &str) -> Vec<i64> {
    let batches = ctx
        .sql(&format!("SELECT id FROM t WHERE {filter}"))
        .await
        .expect("plan")
        .collect()
        .await
        .expect("run");
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids")
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// The files of the cached listing, by location, with their statistics.
fn cached_listing(provider: &CayenneTableProvider) -> (u64, BTreeMap<String, Option<Statistics>>) {
    let listing = provider
        .cached_snapshot_listing
        .load_full()
        .expect("a cached listing");
    (
        listing.dir_generation,
        listing
            .files
            .iter()
            .map(|file| {
                (
                    file.object_meta.location.to_string(),
                    file.statistics.as_deref().cloned(),
                )
            })
            .collect(),
    )
}

/// After an append into the latest hour and a late one into the first, every
/// range answers with the appended rows, and no scan lists the table again:
/// the publish carried the listing to the new files. The listing it carried is
/// the one a rebuild lists, statistics included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_carries_a_keyed_listing_to_the_files_it_adds() {
    let (provider, ctx) = hour_keyed_table("keyed_listing_carry").await;
    let mut written = Vec::new();
    for append in 0..3 {
        let batch: Vec<(i64, i64)> = (0..4)
            .flat_map(|hour| in_hour(append * 1_000 + hour * 100, 50, hour))
            .collect();
        insert_batch(&provider, rows(&batch)).await;
        written.extend(batch);
    }
    let ranges = [
        "ts >= TIMESTAMP '1970-01-01T03:00:00Z'",
        "ts >= TIMESTAMP '1970-01-01T01:30:00Z' AND ts < TIMESTAMP '1970-01-01T03:00:00Z'",
        "ts < TIMESTAMP '1970-01-01T01:00:00Z'",
        "ts BETWEEN TIMESTAMP '1970-01-01T00:00:00Z' AND TIMESTAMP '1970-01-01T09:00:00Z'",
    ];
    let expected = |rows: &[(i64, i64)], low: i64, high: i64| {
        let mut ids: Vec<i64> = rows
            .iter()
            .filter(|(_, ts)| (low..high).contains(ts))
            .map(|(id, _)| *id)
            .collect();
        ids.sort_unstable();
        ids
    };
    let bounds = [
        (3 * HOUR_MICROS, i64::MAX),
        (3 * HOUR_MICROS / 2, 3 * HOUR_MICROS),
        (i64::MIN, HOUR_MICROS),
        (0, 9 * HOUR_MICROS + 1),
    ];
    for (filter, (low, high)) in ranges.iter().zip(bounds) {
        assert_eq!(
            ids_where(&ctx, filter).await,
            expected(&written, low, high),
            "{filter}"
        );
    }
    let builds = snapshot_listing_builds(&provider);

    for (append, hour) in [(10, 3), (11, 0), (12, 4)] {
        let batch = in_hour(append * 1_000, 40, hour);
        insert_batch(&provider, rows(&batch)).await;
        written.extend(batch);
        for (filter, (low, high)) in ranges.iter().zip(bounds) {
            assert_eq!(
                ids_where(&ctx, filter).await,
                expected(&written, low, high),
                "after appending to hour {hour}: {filter}"
            );
        }
    }
    assert_eq!(
        snapshot_listing_builds(&provider),
        builds,
        "every scan after the appends reads the carried listing"
    );
    let (generation, carried) = cached_listing(&provider);
    assert_eq!(
        generation,
        provider.current_dir_generation.load(Ordering::Acquire),
        "the listing is the current generation's"
    );

    provider.drop_cached_snapshot_listing();
    provider.notify_scan_input_change();
    assert_eq!(
        ids_where(&ctx, ranges[3]).await,
        expected(&written, bounds[3].0, bounds[3].1)
    );
    assert_eq!(snapshot_listing_builds(&provider), builds + 1, "a rebuild");
    assert_eq!(cached_listing(&provider).1, carried, "the rebuilt listing");
}
