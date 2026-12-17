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

//! The inline tier's decoded-bytes flush budget, and the cluster order of a
//! keyless, partitioned table's inline flush.
//!
//! Expected sizes come from Arrow's own IPC stream writer, not from Cayenne.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::partition_key::PartitionKeyField;
use arrow::array::{AsArray, Int64Array, StringArray};
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const KEYS: i64 = 4;
/// The row limit of a table without a decoded budget.
const MAX_ROWS: i64 = 1_000;
/// The entry limit of a table without a decoded budget.
const MAX_SEGMENTS: i64 = 16;
/// The decoded budget of the budgeted tables. Its row limit at the ~1 KiB/row
/// width assumed before any row is measured is 8,192 rows.
const DECODED_BUDGET: i64 = 8 * 1024 * 1024;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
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

fn rows_of(ids: Vec<i64>, pad: usize) -> RecordBatch {
    let values: Vec<i64> = ids.iter().map(|id| scramble(*id)).collect();
    let pads = vec!["x".repeat(pad); ids.len()];
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
            Arc::new(StringArray::from(pads)),
        ],
    )
    .expect("a batch")
}

fn rows(ids: std::ops::Range<i64>, pad: usize) -> RecordBatch {
    rows_of(ids.collect(), pad)
}

/// Bytes of the Arrow IPC stream holding `batch`.
fn stream_bytes(batch: &RecordBatch) -> i64 {
    let mut stream = Vec::new();
    let mut writer =
        arrow::ipc::writer::StreamWriter::try_new(&mut stream, &batch.schema()).expect("a writer");
    writer.write(batch).expect("write the batch");
    writer.finish().expect("finish the stream");
    i64::try_from(stream.len()).expect("a stream length")
}

/// Decoded bytes a write of `ids` adds to a table partitioned by `id % KEYS`:
/// one entry, so one stream, per key.
fn decoded_bytes_per_key(ids: std::ops::Range<i64>, pad: usize) -> i64 {
    (0..KEYS)
        .map(|key| {
            let ids: Vec<i64> = ids.clone().filter(|id| id % KEYS == key).collect();
            if ids.is_empty() {
                0
            } else {
                stream_bytes(&rows_of(ids, pad))
            }
        })
        .sum()
}

/// What the table is, beyond a keyless table partitioned by `id % KEYS`.
#[derive(Clone, Copy, Debug)]
enum Shape {
    Keyless,
    ClusteredByV,
    Unpartitioned,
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

/// A table of `shape` in the object-native location whose writes are inlined,
/// with `decoded_budget` decoded inline bytes as its flush budget (0: none) and
/// the row and entry limits the accelerator derives from it.
async fn table(name: &str, shape: Shape, decoded_budget: i64) -> Table {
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
    let (max_rows, max_segments) = if decoded_budget > 0 {
        crate::metadata::inline_flush_limits_for_budget(decoded_budget, 1024, 128 * 1024)
    } else {
        (MAX_ROWS, MAX_SEGMENTS)
    };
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
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                cluster_by: match shape {
                    Shape::ClusteredByV => vec!["v".to_string()],
                    _ => Vec::new(),
                },
                inline_max_rows: 1_000_000,
                inline_max_bytes: 64 * 1024 * 1024,
                inline_max_buffer_bytes: 64 * 1024 * 1024,
                inline_flush_max_rows: max_rows,
                inline_flush_max_segments: max_segments,
                inline_flush_max_bytes: 1024 * 1024 * 1024,
                inline_flush_max_decoded_bytes: decoded_budget,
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
    /// Inserts `ids`, each row padded with `pad` bytes, as one write and waits
    /// for the inline flush it may start.
    async fn insert(&self, ids: std::ops::Range<i64>, pad: usize) {
        insert_batch(&self.provider, rows(ids, pad)).await;
        self.provider
            .drain_in_flight_maintenance()
            .await
            .expect("drain the write's maintenance");
    }

    async fn inline_stats(&self) -> InlinedDataStats {
        self.provider
            .catalog
            .get_inlined_data_stats(&self.provider.table_metadata.table_id)
            .await
            .expect("read the inline stats")
    }

    async fn inline_rows(&self) -> i64 {
        self.inline_stats().await.record_count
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
    /// one's maintenance has settled and it has closed.
    async fn reopen(self) -> Self {
        self.provider.quiesce().await;
        drop(self.provider);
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
        Self {
            provider: builder.open(&self.name).await.expect("reopen the table"),
            ..self
        }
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

/// The order follows the table's layout, whatever sizes its flush: this table
/// has no decoded budget.
#[tokio::test]
async fn a_clustered_tables_flush_writes_each_keys_file_in_cluster_order() {
    let table = table("clustered", Shape::ClusteredByV, 0).await;
    table.insert(0..400, 0).await;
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

/// Each entry counts the stream it stores decoded: a compressed entry's stored
/// bytes are fewer.
#[tokio::test]
async fn the_inline_stats_count_each_entrys_stream_decoded() {
    let table = table("stats", Shape::Unpartitioned, DECODED_BUDGET).await;
    // Under the 64 KiB from which an entry is compressed, then well over it.
    let small = rows(0..100, 0);
    let large = rows(100..2_100, 100);
    let (small_bytes, large_bytes) = (stream_bytes(&small), stream_bytes(&large));
    assert!(
        small_bytes < 64 * 1024 && large_bytes > 64 * 1024,
        "premise: {small_bytes} and {large_bytes}"
    );

    table.insert(0..100, 0).await;
    let stats = table.inline_stats().await;
    assert_eq!(
        (stats.decoded_bytes, stats.ipc_bytes),
        (small_bytes, small_bytes),
        "a raw entry stores its stream as it is"
    );

    table.insert(100..2_100, 100).await;
    let stats = table.inline_stats().await;
    assert_eq!(stats.decoded_bytes, small_bytes + large_bytes);
    assert!(
        stats.ipc_bytes < stats.decoded_bytes - large_bytes / 2,
        "the large entry is stored compressed: {stats:?}"
    );
}

/// Before any flush, the row limit is the budget at an assumed ~1 KiB/row:
/// 8,192 rows. Narrow rows stay inline past it, because the limit follows the
/// width the inline rows measure, until their decoded bytes reach the budget.
#[tokio::test]
async fn the_row_limit_follows_the_inline_rows_width() {
    const WRITE: i64 = 100_000;
    let table = table("narrow", Shape::Keyless, DECODED_BUDGET).await;
    let mut next = 0;
    let mut decoded = 0;
    loop {
        let write = decoded_bytes_per_key(next..next + WRITE, 0);
        if decoded + write >= DECODED_BUDGET {
            break;
        }
        table.insert(next..next + WRITE, 0).await;
        next += WRITE;
        decoded += write;
        assert_eq!(
            table.inline_rows().await,
            next,
            "under the budget the rows stay inline ({decoded} bytes)"
        );
    }
    assert!(
        next > 8_192,
        "premise: past the unmeasured row limit: {next}"
    );

    // The write whose bytes reach the budget flushes the rows.
    table.insert(next..next + WRITE, 0).await;
    next += WRITE;
    assert_eq!(table.inline_rows().await, 0, "the budget flushed the rows");
    assert_eq!(
        scan_sorted_ids(&table.provider).await,
        (0..next).collect::<Vec<_>>(),
        "every row once"
    );
}

/// Rows so wide that the row limit's floor of 64 rows holds more than the
/// budget: 256 KiB rows, of which 32 fill 8 MiB. The decoded bytes still flush
/// them at the budget.
#[tokio::test]
async fn rows_too_wide_for_the_row_limit_flush_at_the_decoded_budget() {
    const PAD: usize = 256 * 1024;
    let table = table("wide", Shape::Keyless, DECODED_BUDGET).await;
    let mut next = 0;
    let mut decoded = 0;
    loop {
        let write = decoded_bytes_per_key(next..next + 4, PAD);
        if decoded + write >= DECODED_BUDGET {
            break;
        }
        table.insert(next..next + 4, PAD).await;
        next += 4;
        decoded += write;
        assert_eq!(
            table.inline_rows().await,
            next,
            "under the budget the rows stay inline ({decoded} bytes)"
        );
    }
    assert!(next < 64, "premise: under the row limit's floor: {next}");

    table.insert(next..next + 4, PAD).await;
    assert_eq!(table.inline_rows().await, 0, "the budget flushed the rows");
}

/// A reopened table counts the decoded bytes its inline rows already hold:
/// narrow rows stay inline until they reach the budget, not until the row
/// limit an unmeasured width sets.
#[tokio::test]
async fn a_reopened_table_flushes_at_the_decoded_budget() {
    let table = table("reopened", Shape::ClusteredByV, DECODED_BUDGET).await;
    let half = 4 * 20_000;
    let mut decoded = 0;
    for start in (0..half).step_by(20_000) {
        table.insert(start..start + 20_000, 0).await;
        decoded += decoded_bytes_per_key(start..start + 20_000, 0);
    }
    assert!(
        decoded < DECODED_BUDGET / 2,
        "premise: under half the budget: {decoded}"
    );
    assert_eq!(
        table.inline_rows().await,
        half,
        "premise: the rows are inline"
    );

    let reopened = table.reopen().await;
    let expected: Vec<i64> = (0..half).collect();
    let scanned = scan_sorted_ids(&reopened.provider).await;
    assert_eq!(
        rows_per_key(&scanned),
        rows_per_key(&expected),
        "each key's row count"
    );
    assert_eq!(scanned, expected, "every row once");

    // Past the unmeasured row limit, under the budget.
    reopened.insert(half..half + 20_000, 0).await;
    assert_eq!(
        reopened.inline_rows().await,
        half + 20_000,
        "under the budget the rows stay inline"
    );
}
