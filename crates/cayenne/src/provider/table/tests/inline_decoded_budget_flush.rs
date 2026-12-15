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

//! A keyless, partitioned table with `inline_flush_max_decoded_bytes` flushes
//! its inline rows once their decoded size reaches that budget, measured at the
//! row width of its previous flush, and a `cluster_by` table writes each flush
//! in cluster order. A table with a primary key, without a partition key or
//! with `sort_columns` keeps the configured row and entry limits.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::partition_key::PartitionKeyField;
use arrow::array::{AsArray, Int64Array};
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const KEYS: i64 = 4;
/// The configured row limit. It holds until a flush measures the row width.
const MAX_ROWS: i64 = 1_000;
/// The configured entry limit.
const MAX_SEGMENTS: i64 = 16;
/// Decoded bytes of inline rows the covered tables flush at. Its entry limit
/// is `DECODED_BUDGET / 256 KiB` = 32, above `MAX_SEGMENTS`.
const DECODED_BUDGET: i64 = 8 * 1024 * 1024;
/// Rows per write that fill the inline tier: few enough that the inline
/// admission's buffer cap takes each write whole.
const WRITE: i64 = 50_000;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("pad", DataType::Int64, false),
    ]))
}

/// A value in no particular order relative to `id`, so a file holds its rows in
/// `v` order only when its write ordered them.
fn scramble(id: i64) -> i64 {
    let mixed = u64::from_ne_bytes(id.to_ne_bytes())
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .rotate_left(29)
        .wrapping_mul(0xBF58_476D_1CE4_E5B9);
    i64::from_ne_bytes(mixed.to_ne_bytes())
}

fn rows(ids: std::ops::Range<i64>) -> RecordBatch {
    let ids: Vec<i64> = ids.collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| scramble(*id)).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                ids.iter().map(|id| scramble(!*id)).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("a batch")
}

/// What the table is, beyond a keyless table partitioned by `id % KEYS`.
#[derive(Clone, Copy, Debug)]
enum Shape {
    Keyless,
    ClusteredByV,
    PrimaryKey,
    Unpartitioned,
    SortedByV,
}

struct Table {
    name: String,
    provider: CayenneTableProvider,
    bucket: Arc<dyn ObjectStore>,
    data_prefix: String,
    data_url: String,
    partitioned: bool,
}

fn partition_key() -> Vec<PartitionKeyField> {
    vec![PartitionKeyField {
        name: "slot".to_string(),
        expression: format!("id % {KEYS}"),
        expr: col("id") % datafusion::prelude::lit(KEYS),
    }]
}

async fn open_catalog(bucket: &Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
    ObjectNativeCatalog::open_or_create_at(
        Arc::clone(bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("open the object-native catalog")
}

/// A table of `shape` in the object-native location whose writes are inlined
/// and whose inline flush has a decoded-bytes budget.
async fn table(name: &str, shape: Shape) -> Table {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let native = open_catalog(&bucket).await;
    native.init().await.expect("init the catalog");
    let data_prefix = format!(
        "{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let data_url = format!("s3://bucket/{data_prefix}");
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let partitioned = !matches!(shape, Shape::Unpartitioned);
    let mut builder = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        });
    if partitioned {
        builder = builder.with_partition_key(partition_key());
    }
    let provider = builder
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: match shape {
                Shape::PrimaryKey => vec!["id".to_string()],
                _ => Vec::new(),
            },
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                sort_columns: match shape {
                    Shape::SortedByV => vec!["v".to_string()],
                    _ => Vec::new(),
                },
                cluster_by: match shape {
                    Shape::ClusteredByV => vec!["v".to_string()],
                    _ => Vec::new(),
                },
                inline_max_rows: 1_000_000,
                inline_max_bytes: 64 * 1024 * 1024,
                inline_max_buffer_bytes: 64 * 1024 * 1024,
                inline_flush_max_rows: MAX_ROWS,
                inline_flush_max_segments: MAX_SEGMENTS,
                inline_flush_max_bytes: 1024 * 1024 * 1024,
                inline_flush_max_decoded_bytes: DECODED_BUDGET,
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    Table {
        name: name.to_string(),
        provider,
        bucket,
        data_prefix,
        data_url,
        partitioned,
    }
}

impl Table {
    /// Inserts `ids` as one write and waits for the inline flush it may start.
    async fn insert(&self, ids: std::ops::Range<i64>) {
        insert_batch(&self.provider, rows(ids)).await;
        self.provider
            .drain_in_flight_maintenance()
            .await
            .expect("drain the write's maintenance");
    }

    async fn inline_rows(&self) -> i64 {
        self.provider
            .catalog
            .get_inlined_data_stats(&self.provider.table_metadata.table_id)
            .await
            .expect("read the inline stats")
            .record_count
    }

    async fn flush(&self) {
        self.provider
            .checkpoint_inlined_data()
            .await
            .expect("flush the inline rows");
    }

    async fn files(&self) -> Vec<String> {
        self.provider
            .list_snapshot_files_with_sizes(&self.provider.get_current_snapshot_id())
            .await
            .expect("list the current snapshot")
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }

    /// The table as a new process opens it from the store alone, after this
    /// one's maintenance has settled.
    async fn reopen(&self) -> CayenneTableProvider {
        self.provider.quiesce().await;
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(open_catalog(&self.bucket).await);
        let ctx = SessionContext::new();
        let mut builder = CayenneTableProviderBuilder::new(catalog, ctx.runtime_env())
            .with_object_store(ObjectStoreConfig {
                url: url::Url::parse(&self.data_url).expect("data url"),
                store: Arc::clone(&self.bucket),
            });
        if self.partitioned {
            builder = builder.with_partition_key(partition_key());
        }
        builder.open(&self.name).await.expect("reopen the table")
    }

    /// Column `v` of the file `name`, in the order the file holds its rows.
    async fn values_in_file_order(&self, name: &str) -> Vec<i64> {
        use futures::StreamExt;
        use vortex::VortexSessionDefault;
        use vortex::array::VortexSessionExecute;
        use vortex::arrow::ArrowSessionExt;
        use vortex::file::OpenOptionsSessionExt;
        use vortex_session::VortexSession;

        let prefix = ObjectStorePath::from(self.data_prefix.as_str());
        let mut found = Vec::new();
        let mut listing = self.bucket.list(Some(&prefix));
        while let Some(object) = listing.next().await {
            let object = object.expect("list the data files");
            if object.location.filename() == Some(name) {
                found.push(object.location);
            }
        }
        assert_eq!(found.len(), 1, "one object holds the data file {name}");
        let path = found.remove(0);
        let bytes = self
            .bucket
            .get(&path)
            .await
            .expect("read the data file")
            .bytes()
            .await
            .expect("the data file's bytes");
        let session = VortexSession::default();
        let file = session
            .open_options()
            .open_buffer(bytes.to_vec())
            .expect("open the data file");
        let stream = file
            .scan()
            .expect("scan the data file")
            .into_array_stream()
            .expect("the data file's stream");
        futures::pin_mut!(stream);
        let mut values = Vec::new();
        while let Some(chunk) = stream.next().await {
            let mut ctx = session.create_execution_ctx();
            let arrow_session = ctx.session().clone();
            let arrow = arrow_session
                .arrow()
                .execute_arrow(chunk.expect("a chunk"), None, &mut ctx)
                .expect("decode a chunk");
            let batch = RecordBatch::from(arrow.as_struct().clone());
            values.extend(
                batch
                    .column_by_name("v")
                    .expect("the file holds v")
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .values()
                    .iter()
                    .copied(),
            );
        }
        values
    }
}

/// Rows per `id % KEYS` key.
fn rows_per_key(ids: &[i64]) -> Vec<usize> {
    let mut counts = vec![0; usize::try_from(KEYS).expect("key count")];
    for id in ids {
        counts[usize::try_from(id % KEYS).expect("a key")] += 1;
    }
    counts
}

#[tokio::test]
async fn a_clustered_tables_flush_writes_each_keys_file_in_cluster_order() {
    let table = table("clustered", Shape::ClusteredByV).await;
    table.insert(0..400).await;
    assert_eq!(
        (table.inline_rows().await, table.files().await.len()),
        (400, 0),
        "premise: the rows are inline"
    );

    table.flush().await;

    let files = table.files().await;
    assert_eq!(
        files.len(),
        usize::try_from(KEYS).expect("key count"),
        "one file per key: {files:?}"
    );
    for name in &files {
        let values = table.values_in_file_order(name).await;
        assert_eq!(values.len(), 100, "the file {name} holds its key's rows");
        assert!(
            values.is_sorted(),
            "the file {name} holds its rows in cluster order: {values:?}"
        );
    }
}

#[tokio::test]
async fn the_decoded_budget_sets_the_row_limit_once_a_flush_measures_the_row_width() {
    let table = table("budgeted", Shape::Keyless).await;
    assert_eq!(
        table.provider.inline_flush_limits().0,
        MAX_ROWS,
        "before a flush measures the row width, the configured row limit holds"
    );
    table.insert(0..400).await;
    table.flush().await;

    let row_bytes = table
        .provider
        .inline_flush_row_bytes
        .load(Ordering::Relaxed);
    let row_limit = table.provider.inline_flush_limits().0;
    assert!(row_bytes > 0, "the flush measured the row width");
    assert_eq!(
        row_limit,
        DECODED_BUDGET / i64::try_from(row_bytes).expect("a row width"),
        "the row limit is the rows that fill the budget"
    );
    // Under the budget, past the configured row limit: the rows stay inline.
    let mut next = 400;
    let mut inline = 0;
    while inline + WRITE < row_limit {
        table.insert(next..next + WRITE).await;
        next += WRITE;
        inline += WRITE;
        assert_eq!(
            table.inline_rows().await,
            inline,
            "under the budget the rows stay inline"
        );
    }
    assert!(
        inline > MAX_ROWS,
        "premise: the inline rows are past the configured row limit: {inline}"
    );

    // The write that crosses the budget flushes the rows.
    table.insert(next..next + WRITE).await;
    next += WRITE;
    assert_eq!(table.inline_rows().await, 0, "the budget flushed the rows");
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        (0..next).collect::<Vec<_>>(),
        "every row once"
    );
}

#[tokio::test]
async fn the_decoded_budget_raises_the_entry_limit() {
    let table = table("entries", Shape::Keyless).await;
    let entry_limit = table.provider.inline_flush_limits().1;
    assert_eq!(
        entry_limit,
        DECODED_BUDGET / (256 * 1024),
        "the budget allows one entry per 256 KiB, past the configured entry limit"
    );
    for write in 0..entry_limit {
        insert_batch(&table.provider, rows(write * 10..(write + 1) * 10)).await;
    }
    table
        .provider
        .drain_in_flight_maintenance()
        .await
        .expect("drain the writes' maintenance");
    assert_eq!(
        table.inline_rows().await,
        entry_limit * 10,
        "more entries than the configured limit, up to the budget's, stay inline"
    );

    table.insert(entry_limit * 10..(entry_limit + 1) * 10).await;
    assert_eq!(
        table.inline_rows().await,
        0,
        "the entry past the budget's limit flushed the rows"
    );
}

#[rstest::rstest]
#[case::primary_key(Shape::PrimaryKey)]
#[case::unpartitioned(Shape::Unpartitioned)]
#[case::sort_columns(Shape::SortedByV)]
#[tokio::test]
async fn tables_the_budget_does_not_cover_keep_the_configured_limits(#[case] shape: Shape) {
    let table = table("uncovered", shape).await;
    table.insert(0..400).await;
    table.flush().await;
    assert_eq!(
        table.provider.inline_flush_limits(),
        (MAX_ROWS, MAX_SEGMENTS, 1024 * 1024 * 1024),
        "{shape:?}: the configured limits"
    );

    table.insert(400..400 + 2 * MAX_ROWS).await;
    assert_eq!(
        table.inline_rows().await,
        0,
        "{shape:?}: the configured row limit flushed the rows"
    );
}

#[tokio::test]
async fn a_reopened_table_reads_every_row_of_a_full_inline_tier() {
    let table = table("reopened", Shape::ClusteredByV).await;
    table.insert(0..400).await;
    table.flush().await;
    let row_limit = table.provider.inline_flush_limits().0;

    // Fill the inline tier to one row under the budget, in four writes.
    let inline = row_limit - 1;
    let mut next = 400;
    for write in 0..4 {
        let rows = inline / 4 + i64::from(write < inline % 4);
        table.insert(next..next + rows).await;
        next += rows;
    }
    assert_eq!(
        table.inline_rows().await,
        inline,
        "premise: the inline tier holds the rows, one under the budget"
    );

    let reopened = table.reopen().await;
    let expected: Vec<i64> = (0..next).collect();
    let scanned = scan_sorted_ids(&reopened).await;
    assert_eq!(
        rows_per_key(&scanned),
        rows_per_key(&expected),
        "each key's row count"
    );
    assert_eq!(scanned, expected, "every row once");
}
