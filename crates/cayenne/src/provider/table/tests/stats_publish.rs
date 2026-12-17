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

//! Which column statistics (bounds and null counts) a statistics record
//! publishes: the published bytes again, which uploads no blob, until the row
//! count or a null count moves by `STATISTICS_PUBLISH_CHANGE_PERCENT` or a
//! column gains a bound, with the merged statistics carried for the next
//! record and served to this instance's estimates meanwhile.

use super::*;
use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use futures::TryStreamExt;

fn nullable_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, true),
    ]))
}

/// Ids `start..start + rows`; `value` is `id * 10`, or NULL for the first
/// `nulls` of them.
fn batch(schema: &SchemaRef, start: i64, rows: i64, nulls: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + rows).collect();
    let values: Vec<Option<i64>> = ids
        .iter()
        .map(|id| (*id >= start + nulls).then_some(id * 10))
        .collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("id/value batch is valid")
}

fn accumulator(schema: &SchemaRef, start: i64, rows: i64, nulls: i64) -> ColumnStatsAccumulator {
    let accumulator = ColumnStatsAccumulator::new(schema).expect("supported schema");
    accumulator.update(&batch(schema, start, rows, nulls));
    accumulator
}

/// The statistics blob of one write.
fn blob(schema: &SchemaRef, start: i64, rows: i64, nulls: i64) -> Vec<u8> {
    accumulator(schema, start, rows, nulls)
        .to_file_statistics_blob_with_row_count()
        .expect("the write has statistics")
        .0
}

/// `onto` with one more write merged in.
fn merged(schema: &SchemaRef, onto: &[u8], start: i64, rows: i64, nulls: i64) -> Vec<u8> {
    accumulator(schema, start, rows, nulls)
        .merged_file_statistics_blob(onto)
        .expect("the statistics merge")
}

/// `(min id, max id, value nulls)` of a blob.
fn summary(schema: &SchemaRef, blob: &[u8]) -> (Option<i64>, Option<i64>, Option<usize>) {
    let columns = crate::stats::file_statistics_to_df(
        &crate::stats::deserialize_file_statistics(blob, schema).expect("the blob reads"),
        schema,
        0,
    )
    .column_statistics;
    let int = |value: Option<&ScalarValue>| match value {
        Some(ScalarValue::Int64(v)) => *v,
        other => panic!("an Int64 bound, got {other:?}"),
    };
    (
        int(columns[0].min_value.get_value()),
        int(columns[0].max_value.get_value()),
        columns[1].null_count.get_value().copied(),
    )
}

fn prepare_at(
    schema: &SchemaRef,
    published: (&[u8], i64),
    carried: Option<CarriedStats>,
    merged: Vec<u8>,
    num_rows: i64,
    now: std::time::Instant,
) -> PreparedStats {
    CayenneTableProvider::prepare_stats_blob(
        schema,
        Some(published),
        carried,
        merged,
        num_rows,
        true,
        now,
    )
}

/// Writes that move the row count and the null counts by less than 10%
/// republish the published bytes and carry the merge; the write that takes
/// the carried total to 10% publishes everything merged since, so no write's
/// nulls are lost or counted twice.
#[test]
fn small_moves_republish_and_carry_until_the_threshold() {
    let schema = nullable_schema();
    let now = std::time::Instant::now();
    // 1_000 rows, 100 NULL values.
    let published = blob(&schema, 0, 1_000, 100);

    // 50 rows (5%), 5 nulls (5%).
    let first = merged(&schema, &published, 1_000, 50, 5);
    let prepared = prepare_at(&schema, (&published, 1_000), None, first.clone(), 1_050, now);
    assert_eq!(prepared.record, published, "a 5% move republishes");
    let carried = prepared.carried.expect("the merge is carried");
    assert_eq!(carried.base, published);
    assert_eq!(carried.merged, first);
    assert_eq!(carried.base_rows, 1_000);
    assert_eq!(summary(&schema, &carried.merged), (Some(0), Some(1_049), Some(105)));

    // Another 50 rows onto the carried merge: 10% since the published ones.
    let second = merged(&schema, &carried.merged, 1_050, 50, 5);
    let prepared = prepare_at(
        &schema,
        (&published, 1_050),
        Some(carried),
        second.clone(),
        1_100,
        now,
    );
    assert!(prepared.carried.is_none(), "nothing is carried once published");
    assert_eq!(prepared.record, second, "the 10% move publishes the merge");
    assert_eq!(
        summary(&schema, &prepared.record),
        (Some(0), Some(1_099), Some(110)),
        "both writes' rows and nulls, each once"
    );
}

/// The row count the threshold measures from is the one the published column
/// statistics were published with, not the latest record's: every record
/// states its count, so measuring from it would never reach 10%.
#[test]
fn the_row_threshold_measures_from_the_published_statistics() {
    let schema = nullable_schema();
    let now = std::time::Instant::now();
    let published = blob(&schema, 0, 1_000, 0);
    let carried = CarriedStats {
        base: published.clone(),
        merged: merged(&schema, &published, 1_000, 90, 0),
        base_rows: 1_000,
        since: now,
    };
    let next = merged(&schema, &carried.merged, 1_090, 10, 0);
    // The latest record states 1_090 rows; this write takes it to 1_100.
    let prepared = prepare_at(&schema, (&published, 1_090), Some(carried), next.clone(), 1_100, now);
    assert_eq!(prepared.record, next, "10% since the published statistics publishes");
}

/// A null count that moves 10% publishes even when the row count barely
/// moves.
#[test]
fn a_null_count_move_publishes() {
    let schema = nullable_schema();
    let published = blob(&schema, 0, 1_000, 100);
    // 20 rows (2%), all NULL: 100 -> 120 nulls (20%).
    let next = merged(&schema, &published, 1_000, 20, 20);
    let prepared = prepare_at(
        &schema,
        (&published, 1_000),
        None,
        next.clone(),
        1_020,
        std::time::Instant::now(),
    );
    assert_eq!(prepared.record, next);
    assert!(prepared.carried.is_none());

    // From no nulls, any null publishes.
    let published = blob(&schema, 0, 1_000, 0);
    let next = merged(&schema, &published, 1_000, 1, 1);
    let prepared = prepare_at(
        &schema,
        (&published, 1_000),
        None,
        next.clone(),
        1_001,
        std::time::Instant::now(),
    );
    assert_eq!(prepared.record, next, "a first null publishes");
}

/// A column whose published statistics have no bounds (every value NULL)
/// publishes the first write that gives it some.
#[test]
fn a_column_gaining_a_bound_publishes() {
    let schema = nullable_schema();
    let published = blob(&schema, 0, 1_000, 1_000);
    assert_eq!(
        crate::stats::file_statistics_to_df(
            &crate::stats::deserialize_file_statistics(&published, &schema).expect("reads"),
            &schema,
            0,
        )
        .column_statistics[1]
            .max_value
            .get_value(),
        None,
        "precondition: an all-NULL column has no bounds"
    );
    // One row (0.1%), with a value; nulls stay 1_000 (0%).
    let next = merged(&schema, &published, 1_000, 1, 0);
    let prepared = prepare_at(
        &schema,
        (&published, 1_000),
        None,
        next.clone(),
        1_001,
        std::time::Instant::now(),
    );
    assert_eq!(prepared.record, next);
}

/// A merge carried `STATISTICS_PUBLISH_MAX_AGE` publishes with the next
/// record however little it moved; younger, it stays carried.
#[test]
fn carried_statistics_publish_once_old_enough() {
    let schema = nullable_schema();
    let since = std::time::Instant::now();
    let published = blob(&schema, 0, 1_000, 0);
    let carried = CarriedStats {
        base: published.clone(),
        merged: merged(&schema, &published, 1_000, 1, 0),
        base_rows: 1_000,
        since,
    };
    let next = merged(&schema, &carried.merged, 1_001, 1, 0);
    let young = prepare_at(
        &schema,
        (&published, 1_001),
        Some(carried.clone()),
        next.clone(),
        1_002,
        since + STATISTICS_PUBLISH_MAX_AGE - Duration::from_secs(1),
    );
    assert_eq!(young.record, published, "younger than the age, it stays carried");
    assert_eq!(
        young.carried.map(|c| c.since),
        Some(since),
        "the age runs from the first carried write"
    );
    let aged = prepare_at(
        &schema,
        (&published, 1_001),
        Some(carried),
        next.clone(),
        1_002,
        since + STATISTICS_PUBLISH_MAX_AGE,
    );
    assert_eq!(aged.record, next);
    assert!(aged.carried.is_none());
}

/// A record that may not carry (outside an object-native location, or one
/// that replaces the aggregate) publishes every change.
#[test]
fn a_record_that_cannot_carry_publishes_every_change() {
    let schema = nullable_schema();
    let published = blob(&schema, 0, 1_000, 0);
    let next = merged(&schema, &published, 1_000, 1, 0);
    let prepared = CayenneTableProvider::prepare_stats_blob(
        &schema,
        Some((&published, 1_000)),
        None,
        next.clone(),
        1_001,
        false,
        std::time::Instant::now(),
    );
    assert_eq!(prepared.record, next);
    assert!(prepared.carried.is_none());
}

/// A carried merge of other bytes than the published ones is dropped: the
/// record it extended has been replaced, and its age no longer applies.
#[test]
fn statistics_carried_from_replaced_bytes_are_dropped() {
    let schema = nullable_schema();
    let since = std::time::Instant::now();
    let replaced = blob(&schema, 0, 1_000, 0);
    let published = blob(&schema, 5_000, 1_000, 0);
    let carried = CarriedStats {
        base: replaced.clone(),
        merged: merged(&schema, &replaced, 1_000, 1, 0),
        base_rows: 1_000,
        since,
    };
    let next = merged(&schema, &published, 6_000, 1, 0);
    let prepared = prepare_at(
        &schema,
        (&published, 1_000),
        Some(carried),
        next.clone(),
        1_001,
        since + STATISTICS_PUBLISH_MAX_AGE,
    );
    assert_eq!(prepared.record, published, "carried from the published bytes, by age now");
    let carried = prepared.carried.expect("the merge is carried");
    assert_eq!(carried.base, published);
    assert_eq!(carried.merged, next);
    assert_eq!(
        carried.since,
        since + STATISTICS_PUBLISH_MAX_AGE,
        "the age restarts with the published bytes"
    );
}

/// An object-native table on an in-memory bucket, with the bucket.
async fn object_native_table(
    name: &str,
    ctx: &SessionContext,
) -> (CayenneTableProvider, Arc<dyn object_store::ObjectStore>) {
    use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};

    let bucket: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        object_store::path::Path::from("state/cayenne/v1/catalog"),
        "s3://bucket/state/cayenne/v1",
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(name)
    );
    ctx.runtime_env().register_object_store(
        &url::Url::parse("s3://bucket").expect("bucket url"),
        Arc::clone(&bucket),
    );
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(crate::metadata::ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: nullable_schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the object-native table");
    assert!(provider.data_in_object_native_location());
    (provider, bucket)
}

/// The statistics blobs in `bucket`.
async fn statistics_blobs(bucket: &Arc<dyn object_store::ObjectStore>) -> Vec<String> {
    let mut blobs: Vec<String> = bucket
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .expect("list the bucket")
        .into_iter()
        .filter(|path| path.contains("/blobs/"))
        .collect();
    blobs.sort();
    blobs
}

/// `(num_rows, min id, max id, value nulls)` of the table's statistics record.
async fn recorded(provider: &CayenneTableProvider) -> (i64, Option<i64>, Option<i64>, Option<usize>) {
    let record = provider
        .catalog
        .get_table_statistics(&provider.table_metadata.table_id)
        .await
        .expect("statistics record reads")
        .expect("the table has a statistics record");
    let (min, max, nulls) = summary(&provider.table_schema(), &record.statistics_blob);
    (record.num_rows, min, max, nulls)
}

/// `(num_rows, max id, value nulls)` of the statistics the table serves its
/// planner.
fn served(provider: &CayenneTableProvider) -> (Option<usize>, Option<i64>, Option<usize>) {
    let stats = provider
        .optimizer_table_statistics()
        .expect("the table serves statistics");
    let max = match stats.column_statistics[0].max_value.get_value() {
        Some(ScalarValue::Int64(v)) => *v,
        other => panic!("an Int64 bound, got {other:?}"),
    };
    (
        stats.num_rows.get_value().copied(),
        max,
        stats.column_statistics[1].null_count.get_value().copied(),
    )
}

/// A steady stream of small writes, through the insert path, uploads no
/// statistics blob: each record states the new row count, and republishes the
/// published column statistics. The table's own estimates hold every write
/// meanwhile, and a quiesce publishes them.
#[tokio::test]
async fn small_writes_upload_no_statistics_blob() {
    let ctx = SessionContext::new();
    let (provider, bucket) = object_native_table("stats_publish_small_writes", &ctx).await;
    let schema = provider.table_schema();
    insert_batch(&provider, batch(&schema, 0, 10_000, 1_000)).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("record the baseline statistics");
    assert_eq!(
        recorded(&provider).await,
        (10_000, Some(0), Some(9_999), Some(1_000)),
        "precondition: the baseline is published"
    );
    let baseline_blobs = statistics_blobs(&bucket).await;
    assert!(
        !baseline_blobs.is_empty(),
        "precondition: the baseline record uploaded its blobs"
    );

    // Five writes of 100 rows (1% each), 10 NULL values each.
    for write in 0..5 {
        let start = 10_000 + write * 100;
        insert_batch(&provider, batch(&schema, start, 100, 10)).await;
        provider
            .flush_pending_maintenance()
            .await
            .expect("record the write's statistics");
        let rows = start + 100;
        assert_eq!(
            recorded(&provider).await,
            (rows, Some(0), Some(9_999), Some(1_000)),
            "write {write}: the record states the row count, and keeps the published column statistics"
        );
        assert_eq!(
            served(&provider),
            (
                Some(usize::try_from(rows).expect("fits")),
                Some(rows - 1),
                Some(usize::try_from(1_000 + (write + 1) * 10).expect("fits"))
            ),
            "write {write}: the table's estimates hold every write"
        );
    }
    assert_eq!(
        statistics_blobs(&bucket).await,
        baseline_blobs,
        "no write uploaded a statistics blob"
    );

    provider.quiesce().await;
    assert_eq!(
        recorded(&provider).await,
        (10_500, Some(0), Some(10_499), Some(1_050)),
        "the quiesce publishes the carried column statistics, each write once"
    );
}

/// A write that moves the row count 10% publishes, with the writes carried
/// before it.
#[tokio::test]
async fn a_write_past_the_threshold_publishes_the_carried_writes() {
    let ctx = SessionContext::new();
    let (provider, _bucket) = object_native_table("stats_publish_threshold", &ctx).await;
    let schema = provider.table_schema();
    insert_batch(&provider, batch(&schema, 0, 10_000, 1_000)).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("record the baseline statistics");
    insert_batch(&provider, batch(&schema, 10_000, 600, 60)).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("record the first write's statistics");
    assert_eq!(
        recorded(&provider).await,
        (10_600, Some(0), Some(9_999), Some(1_000)),
        "precondition: a 6% write is carried"
    );
    insert_batch(&provider, batch(&schema, 10_600, 600, 60)).await;
    provider
        .flush_pending_maintenance()
        .await
        .expect("record the second write's statistics");
    assert_eq!(
        recorded(&provider).await,
        (11_200, Some(0), Some(11_199), Some(1_120)),
        "12% since the published statistics publishes both writes, each once"
    );
}
