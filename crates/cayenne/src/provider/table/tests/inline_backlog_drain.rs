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

//! A table without a primary key whose inline corpus decodes into more memory
//! than its pool allows opens: before it serves, it flushes the corpus in
//! slices the pool counts, and it then serves every row once.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use object_store::memory::InMemory;

const NAME: &str = "inline_backlog_drain";
/// Inline entries the backlog holds, one per append.
const ENTRIES: i64 = 64;
const ROWS_PER_ENTRY: i64 = 1_000;
/// Bytes of each row's payload: the backlog decodes into about 17 MiB.
const PAYLOAD_BYTES: usize = 256;
/// The memory pool of the reopened table: a quarter of the decoded backlog.
const POOL_BYTES: usize = 3 * 1024 * 1024;
/// The reopened table's inline flush cap, far under the backlog.
const FLUSH_MAX_BYTES: i64 = 64 * 1024;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

fn entry_batch(entry: i64) -> RecordBatch {
    let ids: Vec<i64> = (entry * ROWS_PER_ENTRY..(entry + 1) * ROWS_PER_ENTRY).collect();
    let payloads: Vec<String> = ids
        .iter()
        .map(|id| format!("{id:0>PAYLOAD_BYTES$}"))
        .collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(arrow::array::Int64Array::from(ids)),
            Arc::new(arrow::array::StringArray::from(payloads)),
        ],
    )
    .expect("entry batch")
}

fn config(inline_flush_max_bytes: i64) -> VortexConfig {
    VortexConfig {
        inline_max_rows: 100_000,
        inline_max_bytes: 64 * 1024 * 1024,
        inline_max_buffer_bytes: 64 * 1024 * 1024,
        inline_flush_max_rows: i64::MAX,
        inline_flush_max_segments: i64::MAX,
        inline_flush_max_bytes,
        compaction_background_interval_ms: 3_600_000,
        ..VortexConfig::default()
    }
}

/// A greedy pool that records the largest reservation an inline flush held.
#[derive(Debug)]
struct FlushPeakPool {
    inner: GreedyMemoryPool,
    flush_peak: AtomicUsize,
}

impl FlushPeakPool {
    fn record(&self, reservation: &MemoryReservation, additional: usize) {
        if reservation
            .consumer()
            .name()
            .starts_with("cayenne_inline_flush:")
        {
            self.flush_peak
                .fetch_max(reservation.size() + additional, Ordering::Relaxed);
        }
    }
}

impl std::fmt::Display for FlushPeakPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FlushPeakPool({})", self.inner)
    }
}

impl MemoryPool for FlushPeakPool {
    fn name(&self) -> &'static str {
        "FlushPeakPool"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.record(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DataFusionResult<()> {
        self.inner.try_grow(reservation, additional)?;
        self.record(reservation, additional);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

/// Where a table keeps its catalog and its data files.
struct Location {
    catalog: Arc<dyn MetadataCatalog>,
    data: Option<ObjectStoreConfig>,
    base_path: String,
    _dir: tempfile::TempDir,
}

impl Location {
    /// A `SQLite` catalog over a local data directory.
    async fn sqlite() -> Self {
        let dir = tempfile::tempdir().expect("temp dir created");
        let catalog = Arc::new(
            CayenneCatalog::new(format!(
                "sqlite://{}/cayenne.db",
                dir.path().to_str().expect("temp path should be UTF-8")
            ))
            .expect("catalog created"),
        ) as Arc<dyn MetadataCatalog>;
        catalog.init().await.expect("catalog initialized");
        Self {
            catalog,
            data: None,
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            _dir: dir,
        }
    }

    /// An object-native catalog and its data in one object store.
    async fn object_native() -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let native = ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&bucket),
            ObjectStorePath::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("open the object-native catalog");
        native.init().await.expect("init the catalog");
        let base_path = format!(
            "s3://bucket/{}/{}/data",
            native.datasets_prefix(),
            new_dataset_folder(NAME)
        );
        Self {
            catalog: Arc::new(native),
            data: Some(ObjectStoreConfig {
                url: url::Url::parse(&base_path).expect("data url"),
                store: bucket,
            }),
            base_path,
            _dir: tempfile::tempdir().expect("temp dir created"),
        }
    }

    fn builder(&self, runtime_env: Arc<RuntimeEnv>) -> CayenneTableProviderBuilder {
        let builder = CayenneTableProviderBuilder::new(Arc::clone(&self.catalog), runtime_env);
        match &self.data {
            Some(data) => builder.with_object_store(data.clone()),
            None => builder,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_backlog_over_the_memory_pool_drains_in_counted_slices_at_open() {
    drains_in_counted_slices_at_open(Location::sqlite().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_native_inline_backlog_over_the_memory_pool_drains_in_counted_slices_at_open() {
    drains_in_counted_slices_at_open(Location::object_native().await).await;
}

/// Writes the backlog through a table with an unbounded pool and inline caps,
/// and returns that table, its id and its inline stats.
async fn write_backlog(location: &Location) -> (CayenneTableProvider, String, InlinedDataStats) {
    let ctx = SessionContext::new();
    let provider = location
        .builder(ctx.runtime_env())
        .create(CreateTableOptions {
            table_name: NAME.to_string(),
            schema: schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: location.base_path.clone(),
            partition_column: None,
            vortex_config: config(i64::MAX),
        })
        .await
        .expect("table created");
    for entry in 0..ENTRIES {
        insert_batch(&provider, entry_batch(entry)).await;
    }
    let table_id = provider.table_id().to_string();
    let backlog = location
        .catalog
        .get_inlined_data_stats(&table_id)
        .await
        .expect("inline stats");
    assert_eq!(
        (backlog.record_count, backlog.entry_count),
        (ENTRIES * ROWS_PER_ENTRY, ENTRIES),
        "premise: every append stayed inline, one entry each"
    );
    let decoded = (0..ENTRIES)
        .map(|entry| arrow_tools::batch_bytes::RetainedBytes::of(&[entry_batch(entry)]))
        .sum::<u64>();
    assert!(
        decoded > 4 * u64::try_from(POOL_BYTES).expect("fits u64"),
        "premise: the backlog decodes into more than four pools: {decoded} bytes"
    );
    (provider, table_id, backlog)
}

/// A runtime whose memory pool is [`POOL_BYTES`], with the pool that records
/// the largest inline flush reservation.
fn small_pool() -> (Arc<FlushPeakPool>, Arc<RuntimeEnv>) {
    let pool = Arc::new(FlushPeakPool {
        inner: GreedyMemoryPool::new(POOL_BYTES),
        flush_peak: AtomicUsize::new(0),
    });
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()
        .expect("runtime env");
    (pool, runtime_env)
}

async fn drains_in_counted_slices_at_open(location: Location) {
    let catalog = Arc::clone(&location.catalog);
    let (_writer, table_id, backlog) = write_backlog(&location).await;
    let (pool, runtime_env) = small_pool();
    let context = CayenneContext::new(&config(FLUSH_MAX_BYTES), Arc::clone(&runtime_env), NAME);
    let reopened = location
        .builder(runtime_env)
        .with_context(context)
        .with_inline_backlog_drain()
        .open(NAME)
        .await
        .expect("the table opens over its inline backlog");

    let left = catalog
        .get_inlined_data_stats(&table_id)
        .await
        .expect("inline stats");
    assert!(
        left.ipc_bytes < FLUSH_MAX_BYTES,
        "the open flushed the inline corpus under its cap before serving: {} of {} stored bytes left",
        left.ipc_bytes,
        backlog.ipc_bytes
    );
    assert_eq!(
        reopened.inline_cache_refills(),
        0,
        "the open never decoded the whole corpus into the inline view"
    );
    let flush_peak = pool.flush_peak.load(Ordering::Relaxed);
    assert!(
        flush_peak > 0 && flush_peak <= POOL_BYTES,
        "each flush held at most the pool, counted in it: peak {flush_peak} bytes"
    );
    assert_eq!(
        scan_sorted_ids(&reopened).await,
        (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every row once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_flushes_an_inline_backlog_over_the_memory_pool_whole() {
    checkpoint_flushes_the_whole_backlog(Location::sqlite().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_native_checkpoint_flushes_an_inline_backlog_over_the_memory_pool_whole() {
    checkpoint_flushes_the_whole_backlog(Location::object_native().await).await;
}

/// DELETE, overwrite and schema changes rely on `checkpoint_inlined_data`
/// leaving no row inline, though each flush takes only a slice the pool fits.
async fn checkpoint_flushes_the_whole_backlog(location: Location) {
    let (_writer, table_id, backlog) = write_backlog(&location).await;
    let (pool, runtime_env) = small_pool();
    let context = CayenneContext::new(&config(i64::MAX), Arc::clone(&runtime_env), NAME);
    let reopened = location
        .builder(runtime_env)
        .with_context(context)
        .open(NAME)
        .await
        .expect("the table opens over its inline backlog");

    let flushed = reopened
        .checkpoint_inlined_data()
        .await
        .expect("the checkpoint flushes the inline corpus");
    let left = location
        .catalog
        .get_inlined_data_stats(&table_id)
        .await
        .expect("inline stats");
    assert_eq!(
        (left.record_count, left.entry_count),
        (0, 0),
        "the checkpoint left no row inline: {} of {} rows left",
        left.record_count,
        backlog.record_count
    );
    assert_eq!(
        i64::try_from(flushed).expect("fits i64"),
        backlog.record_count,
        "the checkpoint reports every row it flushed"
    );
    let flush_peak = pool.flush_peak.load(Ordering::Relaxed);
    assert!(
        flush_peak > 0 && flush_peak <= POOL_BYTES,
        "each flush held at most the pool, counted in it: peak {flush_peak} bytes"
    );
    assert_eq!(
        scan_sorted_ids(&reopened).await,
        (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every row once"
    );
}

#[test]
fn a_page_of_inline_entries_ends_at_the_end_of_a_write() {
    use crate::catalog::inlined_page_end;
    // (sequence number, stored bytes): the write at 2 has two entries.
    let entries = [(1, 10), (2, 10), (2, 10), (3, 10), (4, 10)];
    assert_eq!(
        inlined_page_end(entries, 15),
        Some(2),
        "every entry of the write that reaches the budget"
    );
    assert_eq!(inlined_page_end(entries, 30), Some(2));
    assert_eq!(inlined_page_end(entries, 31), Some(3));
    assert_eq!(inlined_page_end(entries, 0), Some(1), "at least one write");
    assert_eq!(
        inlined_page_end(entries, usize::MAX),
        Some(4),
        "the whole range"
    );
    assert_eq!(inlined_page_end([], 15), None);
}
