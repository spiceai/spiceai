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

/// What one kind of inline reservation holds in a pool, now and at most.
#[derive(Debug, Default)]
struct Held {
    now: AtomicUsize,
    peak: AtomicUsize,
}

impl Held {
    fn grow(&self, bytes: usize) {
        let now = self.now.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(now, Ordering::Relaxed);
    }

    fn shrink(&self, bytes: usize) {
        self.now.fetch_sub(bytes, Ordering::Relaxed);
    }

    fn now(&self) -> usize {
        self.now.load(Ordering::Relaxed)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }
}

/// A greedy pool that records what inline flushes and inline views hold in
/// it, by the consumer each reserves under.
#[derive(Debug)]
struct InlinePool {
    inner: GreedyMemoryPool,
    flush: Held,
    view: Held,
}

impl InlinePool {
    fn held(&self, reservation: &MemoryReservation) -> Option<&Held> {
        let name = reservation.consumer().name();
        if name.starts_with("cayenne_inline_flush:") {
            Some(&self.flush)
        } else if name.starts_with("cayenne_inline_cache:") {
            Some(&self.view)
        } else {
            None
        }
    }
}

impl std::fmt::Display for InlinePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "InlinePool({})", self.inner)
    }
}

impl MemoryPool for InlinePool {
    fn name(&self) -> &'static str {
        "InlinePool"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        if let Some(held) = self.held(reservation) {
            held.grow(additional);
        }
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
        if let Some(held) = self.held(reservation) {
            held.shrink(shrink);
        }
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DataFusionResult<()> {
        self.inner.try_grow(reservation, additional)?;
        if let Some(held) = self.held(reservation) {
            held.grow(additional);
        }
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

/// An overwrite replaces what the write buffer holds, and the table's count
/// of its entries and stored bytes follows it: one entry while the
/// replacement rows are kept inline, none once an overwrite leaves no row.
/// No flush is due in between (every flush cap is at its maximum), so each
/// count is what the overwrite itself left, not what a later pass read back
/// from the catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overwrite_counts_what_it_leaves_in_the_write_buffer() {
    overwrite_counts_what_it_leaves(Location::sqlite().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_native_overwrite_counts_what_it_leaves_in_the_write_buffer() {
    overwrite_counts_what_it_leaves(Location::object_native().await).await;
}

async fn overwrite_with(provider: &CayenneTableProvider, batch: RecordBatch) {
    let ctx = SessionContext::new();
    let source = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None)
        .expect("memory exec created");
    let plan = provider
        .insert_into(&ctx.state(), source, InsertOp::Overwrite)
        .await
        .expect("overwrite plan created");
    collect(plan, ctx.task_ctx()).await.expect("overwrite done");
}

async fn overwrite_counts_what_it_leaves(location: Location) {
    let provider = create_table(&location, SessionContext::new().runtime_env(), i64::MAX).await;
    for entry in 0..3 {
        insert_batch(&provider, entry_batch(entry)).await;
    }
    let appended = counts_what_the_catalog_holds(&location, &provider, "after three appends").await;
    assert_eq!(
        (appended.entry_count, appended.record_count),
        (3, 3 * ROWS_PER_ENTRY),
        "precondition: three entries wait in the write buffer"
    );

    for round in 1..=2 {
        overwrite_with(&provider, entry_batch(7 + round)).await;
        let kept = counts_what_the_catalog_holds(
            &location,
            &provider,
            &format!("after overwrite {round} of rows kept inline"),
        )
        .await;
        assert_eq!(
            (kept.entry_count, kept.record_count),
            (1, ROWS_PER_ENTRY),
            "overwrite {round} leaves its rows as the one entry of the write buffer"
        );
        assert!(
            kept.ipc_bytes > 0,
            "that entry has a stored payload: {kept:?}"
        );
    }

    overwrite_with(&provider, RecordBatch::new_empty(schema())).await;
    let emptied =
        counts_what_the_catalog_holds(&location, &provider, "after an overwrite of no rows").await;
    assert_eq!(
        (emptied.entry_count, emptied.record_count, emptied.ipc_bytes),
        (0, 0, 0),
        "an overwrite of no rows leaves the write buffer empty"
    );
}

/// Writes the backlog through a table with an unbounded pool and inline caps,
/// and returns that table, its id and its inline stats.
/// `provider` counts in its write buffer the entries and stored bytes its
/// catalog holds, `when`. No flush may be running: one between the two reads
/// would move one and not the other.
async fn counts_what_the_catalog_holds(
    location: &Location,
    provider: &CayenneTableProvider,
    when: &str,
) -> InlinedDataStats {
    let stats = location
        .catalog
        .get_inlined_data_stats(provider.table_id())
        .await
        .expect("inline stats");
    assert_eq!(
        provider.counted_inline_entries_and_stored_bytes(),
        (stats.entry_count, stats.ipc_bytes),
        "the table counts the entries and stored bytes its catalog holds, {when}: {stats:?}"
    );
    stats
}

async fn write_backlog(location: &Location) -> (CayenneTableProvider, String, InlinedDataStats) {
    let provider = create_table(location, SessionContext::new().runtime_env(), i64::MAX).await;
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

/// The table, created in `location` with `runtime_env` and the inline flush
/// cap `inline_flush_max_bytes`.
async fn create_table(
    location: &Location,
    runtime_env: Arc<RuntimeEnv>,
    inline_flush_max_bytes: i64,
) -> CayenneTableProvider {
    location
        .builder(runtime_env)
        .create(CreateTableOptions {
            table_name: NAME.to_string(),
            schema: schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: location.base_path.clone(),
            partition_column: None,
            vortex_config: config(inline_flush_max_bytes),
        })
        .await
        .expect("table created")
}

/// The bytes the cached inline view holds: each entry's decoded rows, the
/// stored payload it keeps and the values its statistics copy.
async fn view_bytes(provider: &CayenneTableProvider) -> usize {
    provider
        .cached_inlined_view()
        .await
        .expect("the inline view")
        .iter()
        .map(|entry| {
            crate::provider::inlined_cache::inline_entry_bytes(
                &entry.batches,
                &entry.envelope,
                &entry.statistics,
            )
        })
        .sum()
}

/// A runtime whose memory pool is [`POOL_BYTES`].
fn small_pool() -> (Arc<InlinePool>, Arc<RuntimeEnv>) {
    pool_of(POOL_BYTES)
}

/// A runtime whose memory pool is `bytes`, with the pool that records what
/// inline flushes and views hold in it.
fn pool_of(bytes: usize) -> (Arc<InlinePool>, Arc<RuntimeEnv>) {
    let pool = Arc::new(InlinePool {
        inner: GreedyMemoryPool::new(bytes),
        flush: Held::default(),
        view: Held::default(),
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
    assert!(
        left.entry_count < backlog.entry_count,
        "premise: the open flushed some of the {} entries and left {}",
        backlog.entry_count,
        left.entry_count
    );
    counts_what_the_catalog_holds(&location, &reopened, "after the flushes of its open").await;
    assert_eq!(
        reopened.inline_cache_refills(),
        0,
        "the open never decoded the whole corpus into the inline view"
    );
    let flush_peak = pool.flush.peak();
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

    let opened = counts_what_the_catalog_holds(&location, &reopened, "as it opens").await;
    assert_eq!(
        (opened.entry_count, opened.ipc_bytes),
        (backlog.entry_count, backlog.ipc_bytes),
        "premise: the table opened over the whole backlog"
    );
    let flushed = reopened
        .checkpoint_inlined_data()
        .await
        .expect("the checkpoint flushes the inline corpus");
    assert_eq!(
        reopened.counted_inline_entries_and_stored_bytes(),
        (0, 0),
        "the table counts no entry and no stored byte once the checkpoint flushed them all a slice at a time"
    );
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
    let flush_peak = pool.flush.peak();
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

/// A provider that serves the table without draining it at open, as a replica
/// does, or as a writer does when its drain fails.
async fn open_without_drain(
    location: &Location,
    runtime_env: Arc<RuntimeEnv>,
    inline_flush_max_bytes: i64,
) -> CayenneTableProvider {
    let context = CayenneContext::new(
        &config(inline_flush_max_bytes),
        Arc::clone(&runtime_env),
        NAME,
    );
    location
        .builder(runtime_env)
        .with_context(context)
        .open(NAME)
        .await
        .expect("the table opens over its inline backlog")
}

async fn try_scan_ids(provider: &CayenneTableProvider) -> DataFusionResult<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let plan = provider
        .scan(&ctx.state(), Some(&vec![0]), &[], None)
        .await?;
    datafusion::physical_plan::collect(plan, ctx.task_ctx()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_of_an_undrained_inline_backlog_over_the_memory_pool_fails_naming_the_dataset() {
    scan_of_backlog_over_pool_fails(Location::sqlite().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_native_scan_of_an_undrained_inline_backlog_over_the_memory_pool_fails_naming_the_dataset()
 {
    scan_of_backlog_over_pool_fails(Location::object_native().await).await;
}

/// Regression test for #17599 on the paths that do not drain: the scan reads
/// the inline view only into memory the pool grants, and fails, naming the
/// dataset and its backlog, when the backlog does not fit, instead of
/// decoding it whole outside the pool.
async fn scan_of_backlog_over_pool_fails(location: Location) {
    let (_writer, table_id, backlog) = write_backlog(&location).await;
    let (pool, runtime_env) = small_pool();
    let reopened = open_without_drain(&location, runtime_env, FLUSH_MAX_BYTES).await;

    let error = try_scan_ids(&reopened)
        .await
        .expect_err("the backlog's view does not fit in the pool");
    let message = error.to_string();
    assert!(
        matches!(
            error.find_root(),
            datafusion_common::DataFusionError::ResourcesExhausted(_)
        ) && message.contains(&format!(
            "Failed to read dataset '{NAME}' (cayenne): its write buffer holds {} recently written rows",
            backlog.record_count
        )),
        "the scan fails as out of query memory, naming the dataset and its backlog: {message}"
    );
    assert_eq!(
        (reopened.inline_cache_resident_bytes(), pool.reserved()),
        (0, 0),
        "the failed read caches nothing and returns what it reserved"
    );
    let left = location
        .catalog
        .get_inlined_data_stats(&table_id)
        .await
        .expect("inline stats");
    assert_eq!(
        (left.record_count, left.entry_count),
        (backlog.record_count, backlog.entry_count),
        "the failed read leaves the backlog inline for the writer to flush"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_undrained_inline_backlog_that_fits_the_pool_is_read_into_memory_the_pool_counts() {
    backlog_that_fits_is_counted(Location::sqlite().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_native_undrained_inline_backlog_that_fits_the_pool_is_read_into_memory_the_pool_counts()
 {
    backlog_that_fits_is_counted(Location::object_native().await).await;
}

/// With room in the pool, the backlog's view is built, every row is served
/// once, and the view holds its reservation while it is cached.
async fn backlog_that_fits_is_counted(location: Location) {
    let (_writer, _table_id, backlog) = write_backlog(&location).await;
    let (pool, runtime_env) = pool_of(256 * 1024 * 1024);
    let reopened = open_without_drain(&location, runtime_env, FLUSH_MAX_BYTES).await;

    assert_eq!(
        scan_sorted_ids(&reopened).await,
        (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every row once"
    );
    let held = view_bytes(&reopened).await;
    let stored = usize::try_from(backlog.ipc_bytes).expect("fits usize");
    assert!(
        held > stored,
        "premise: the view holds decoded rows beside the {stored} stored bytes: {held} bytes"
    );
    assert_eq!(
        pool.view.now(),
        held,
        "the pool counts every byte the cached view holds"
    );
}

/// The table is quiet: only the read can notice that its view takes the pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_within_the_flush_caps_works_whatever_the_pool_and_has_its_rows_flushed() {
    let location = Location::sqlite().await;
    let (_writer, _table_id, _backlog) = write_backlog(&location).await;
    let (pool, runtime_env) = small_pool();
    // Caps the tier is within: what a running table holds between flushes.
    let reopened = open_without_drain(&location, runtime_env, i64::MAX).await;

    assert_eq!(
        scan_sorted_ids(&reopened).await,
        (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every row once"
    );
    assert!(
        pool.view.peak() > POOL_BYTES,
        "premise: the view held more than the pool, which counted it"
    );
    wait_until_idle(&reopened).await;
    assert_eq!(
        scan_sorted_ids(&reopened).await,
        (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every row once after the flush"
    );
    assert!(
        pool.view.now() < POOL_BYTES / 4,
        "the next read finds most of the pool free: {} bytes held",
        pool.view.now()
    );
}

/// Waits until no automatic flush runs.
async fn wait_until_idle(provider: &CayenneTableProvider) {
    let idle = async {
        while provider.inline_checkpoint_state.load(Ordering::Acquire) != COALESCED_TASK_IDLE {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), idle)
        .await
        .expect("the flushes end");
}

/// Logs arrive, stop, and the table is queried, eight times over, or for the first
/// time after six of them, while its flush caps allow every row to wait inline:
/// queries find most of the pool free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quiet_table_answers_queries_however_few_rows_its_flush_caps_move() {
    use arrow::array::AsArray;
    const POOL: usize = 16 * 1024 * 1024;
    const ROUND: i64 = ENTRIES / 8;
    for (location, first_read) in [
        (Location::sqlite().await, 1),
        (Location::sqlite().await, 6),
        (Location::object_native().await, 1),
    ] {
        let (_pool, runtime_env) = pool_of(POOL);
        let provider = Arc::new(create_table(&location, Arc::clone(&runtime_env), i64::MAX).await);
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new().with_target_partitions(2),
            runtime_env,
        );
        ctx.register_table("logs", Arc::clone(&provider) as Arc<dyn TableProvider>)
            .expect("register the table");
        let mut written = 0;
        for round in first_read..=8 {
            for entry in written..round * ROUND {
                insert_batch(&provider, entry_batch(entry)).await;
            }
            written = round * ROUND;
            wait_until_idle(&provider).await;
            let newest = ctx
                .sql("SELECT id, payload FROM logs ORDER BY id DESC LIMIT 20")
                .await
                .expect("plan")
                .collect()
                .await
                .unwrap_or_else(|error| panic!("round {round}: the quiet table refused: {error}"));
            let ids: Vec<i64> = newest
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<arrow::datatypes::Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            let end = round * ROUND * ROWS_PER_ENTRY;
            assert_eq!(ids, (end - 20..end).rev().collect::<Vec<i64>>());
        }
        assert_eq!(
            scan_sorted_ids(&provider).await,
            (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
            "every row once"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_pool_counts_an_inline_view_as_appends_extend_it() {
    let location = Location::sqlite().await;
    let (pool, runtime_env) = pool_of(1024 * 1024 * 1024);
    let provider = create_table(&location, runtime_env, i64::MAX).await;
    for entry in 0..ENTRIES / 2 {
        insert_batch(&provider, entry_batch(entry)).await;
    }
    let read = view_bytes(&provider).await;
    assert!(read > 0, "premise: the read built a view");
    assert_eq!(
        pool.view.now(),
        read,
        "the pool counts the view a read built"
    );
    for entry in ENTRIES / 2..ENTRIES {
        insert_batch(&provider, entry_batch(entry)).await;
    }
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every row once"
    );
    let extended = view_bytes(&provider).await;
    assert!(
        extended > read,
        "premise: the appends extended the view: {read} -> {extended} bytes"
    );
    assert_eq!(
        pool.view.now(),
        extended,
        "the pool counts the rows the appends added to the view"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_rows_a_planned_scan_holds_stay_counted_after_a_flush_replaces_them() {
    let location = Location::sqlite().await;
    let (pool, runtime_env) = pool_of(1024 * 1024 * 1024);
    let provider = create_table(&location, runtime_env, i64::MAX).await;
    for entry in 0..ENTRIES / 4 {
        insert_batch(&provider, entry_batch(entry)).await;
    }
    let ctx = SessionContext::new();
    // Planned, not run: the plan holds the inline rows it will read.
    let reader = provider
        .scan(&ctx.state(), Some(&vec![0]), &[], None)
        .await
        .expect("the scan is planned");
    let held = view_bytes(&provider).await;
    assert!(held > 0, "premise: the scan holds rows");

    provider
        .checkpoint_inlined_data()
        .await
        .expect("the flush moves every row into a file");
    assert!(
        provider
            .cached_inlined_view()
            .await
            .expect("the inline view")
            .is_empty(),
        "premise: the flush emptied the cached view"
    );
    // A scan after the flush replaces the table's cached scan input, so only
    // the planned scan holds the flushed rows now.
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..ENTRIES / 4 * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every row once, from the flushed file"
    );
    assert_eq!(
        pool.view.now(),
        held,
        "the rows a planned scan still holds stay counted"
    );
    let rows = datafusion::physical_plan::collect(Arc::clone(&reader), ctx.task_ctx())
        .await
        .expect("the planned scan runs")
        .iter()
        .map(RecordBatch::num_rows)
        .sum::<usize>();
    assert_eq!(
        rows,
        usize::try_from(ENTRIES / 4 * ROWS_PER_ENTRY).expect("fits usize"),
        "the planned scan reads the rows it holds"
    );
    drop(reader);
    assert_eq!(pool.view.now(), 0, "the last holder returns them");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_whose_flushes_stopped_reads_its_inline_view_only_into_memory_the_pool_grants() {
    let location = Location::sqlite().await;
    let (pool, runtime_env) = small_pool();
    let provider = create_table(&location, runtime_env, FLUSH_MAX_BYTES).await;
    // A read before the appends caches the view they extend, so the read
    // after them extends it with what they added rather than rebuilding it.
    assert!(
        try_scan_ids(&provider)
            .await
            .expect("the empty table reads")
            .iter()
            .all(|batch| batch.num_rows() == 0),
        "premise: the table starts empty"
    );
    // The first flush stops while it encodes its file, before it changes the
    // inline tier, so no flush moves the appends that follow: a writer whose
    // flushes stopped.
    let hold = provider.hold_inline_flush_encode().await;
    for entry in 0..ENTRIES {
        insert_batch(&provider, entry_batch(entry)).await;
    }
    let backlog = location
        .catalog
        .get_inlined_data_stats(provider.table_id())
        .await
        .expect("inline stats");
    assert!(
        backlog.ipc_bytes > 4 * FLUSH_MAX_BYTES
            && backlog.ipc_bytes > i64::try_from(POOL_BYTES).expect("fits i64"),
        "premise: the appends left more than four flush caps and the pool inline: {} bytes",
        backlog.ipc_bytes
    );

    let error = try_scan_ids(&provider)
        .await
        .expect_err("the view of the appends does not fit in the pool");
    let message = error.to_string();
    assert!(
        matches!(
            error.find_root(),
            datafusion_common::DataFusionError::ResourcesExhausted(_)
        ) && message.contains(&format!("Failed to read dataset '{NAME}' (cayenne)")),
        "the scan fails as out of query memory, naming the dataset: {message}"
    );
    assert!(
        pool.view.peak() <= POOL_BYTES,
        "the view never held more than the pool: peak {} bytes",
        pool.view.peak()
    );

    // Once flushes run again, they move the appends into files and the table
    // serves every row.
    drop(hold);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        if let Ok(batches) = try_scan_ids(&provider).await {
            let mut ids: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow::array::Int64Array>()
                        .expect("id column")
                        .values()
                        .to_vec()
                })
                .collect();
            ids.sort_unstable();
            assert_eq!(
                ids,
                (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
                "every row once"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the flushes did not bring the inline tier back within the pool"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Regression test for #17599 on entries that compress: the read reserves
/// what a page decodes into, read from each entry's header, before it decodes
/// it, so a backlog whose stored payload fits but whose rows do not is refused
/// after decoding at most what the pool holds, not all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_of_an_inline_backlog_that_compresses_reserves_its_rows_before_it_decodes_them() {
    let location = Location::object_native().await;
    let (_writer, _table_id, backlog) = write_backlog(&location).await;
    let entry_bytes = usize::try_from(arrow_tools::batch_bytes::RetainedBytes::of(&[entry_batch(
        0,
    )]))
    .expect("fits usize");
    let stored = usize::try_from(backlog.ipc_bytes).expect("fits usize");
    // Room for the stored payload and the rows of four entries.
    let fitting_entries = 4;
    let pool_bytes = stored + fitting_entries * entry_bytes;
    let (pool, runtime_env) = pool_of(pool_bytes);
    assert!(
        backlog.ipc_bytes > 4 * FLUSH_MAX_BYTES
            && stored * 4 < usize::try_from(ENTRIES).expect("fits usize") * entry_bytes,
        "premise: the backlog is past four flush caps and decodes into over four times \
         its {stored} stored bytes"
    );
    let reopened = open_without_drain(&location, runtime_env, FLUSH_MAX_BYTES).await;

    let error = try_scan_ids(&reopened)
        .await
        .expect_err("the backlog's rows do not fit in the pool");
    assert!(
        matches!(
            error.find_root(),
            datafusion_common::DataFusionError::ResourcesExhausted(_)
        ),
        "the scan fails as out of query memory: {error}"
    );
    let decoded = reopened.inline_entries_decoded();
    assert!(
        decoded <= u64::try_from(fitting_entries).expect("fits u64"),
        "the read decoded at most what the pool holds before it was refused, not the \
         backlog's {ENTRIES} entries: {decoded} decoded"
    );
    assert_eq!(
        (pool.view.now(), pool.view.peak() <= pool_bytes),
        (0, true),
        "the refused read returns what it reserved, and never held more than the pool"
    );
}

/// A read the pool grants some pages of and then refuses: the pages it
/// decoded join the view charged, the refusal returns every charge, and the
/// pool never holds more than its size.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_the_pool_refuses_part_way_returns_what_it_decoded() {
    let location = Location::sqlite().await;
    let (_writer, _table_id, backlog) = write_backlog(&location).await;
    let stored = usize::try_from(backlog.ipc_bytes).expect("fits usize");
    // The stored payload, and room to decode about half the backlog's rows.
    let pool_bytes = stored + 12 * 1024 * 1024;
    let (pool, runtime_env) = pool_of(pool_bytes);
    let reopened = open_without_drain(&location, runtime_env, FLUSH_MAX_BYTES).await;

    let error = try_scan_ids(&reopened)
        .await
        .expect_err("the backlog's rows do not fit in the pool");
    assert!(
        matches!(
            error.find_root(),
            datafusion_common::DataFusionError::ResourcesExhausted(_)
        ),
        "the scan fails as out of query memory: {error}"
    );
    let decoded = reopened.inline_entries_decoded();
    assert!(
        decoded > 0 && decoded < u64::try_from(ENTRIES).expect("fits u64"),
        "premise: the pool granted some of the backlog's pages and refused the rest: \
         {decoded} of {ENTRIES} entries decoded"
    );
    assert!(
        pool.view.peak() > stored && pool.view.peak() <= pool_bytes,
        "the decoded pages were charged, within the pool: peak {} of {pool_bytes} bytes",
        pool.view.peak()
    );
    assert_eq!(
        (pool.view.now(), reopened.inline_cache_resident_bytes()),
        (0, 0),
        "the refused read returns every charge and caches nothing"
    );
}

/// Rows per entry of a log over one flush's capture: more than a scan's batch, so
/// a scan of an entry would hand it on in slices.
const WIDE_ENTRY_ROWS: i64 = 10_000;
const WIDE_ENTRIES: i64 = 8;
const WIDE_PAYLOAD_BYTES: usize = 4_096;

fn wide_config() -> VortexConfig {
    VortexConfig {
        sort_columns: vec!["id DESC".to_string()],
        inline_max_bytes: 1024 * 1024 * 1024,
        inline_max_buffer_bytes: 1024 * 1024 * 1024,
        ..config(i64::MAX)
    }
}

/// A table sorted by descending id, whose log of [`WIDE_ENTRIES`] entries decodes
/// into more than one flush takes, in a runtime that cannot spill: a sort that
/// needs to fails its flush.
async fn wide_log(location: &Location) -> (CayenneTableProvider, Arc<RuntimeEnv>) {
    use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024 * 1024)))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()
        .expect("runtime env");
    let provider = location
        .builder(Arc::clone(&runtime_env))
        .create(CreateTableOptions {
            table_name: NAME.to_string(),
            schema: schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: location.base_path.clone(),
            partition_column: None,
            vortex_config: wide_config(),
        })
        .await
        .expect("table created");
    let payload = "x".repeat(WIDE_PAYLOAD_BYTES);
    let mut decoded = 0;
    for entry in 0..WIDE_ENTRIES {
        let ids: Vec<i64> = (entry * WIDE_ENTRY_ROWS..(entry + 1) * WIDE_ENTRY_ROWS).collect();
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(arrow::array::Int64Array::from(ids)),
                Arc::new(arrow::array::StringArray::from_iter_values(
                    std::iter::repeat_n(
                        payload.as_str(),
                        usize::try_from(WIDE_ENTRY_ROWS).expect("fits usize"),
                    ),
                )),
            ],
        )
        .expect("wide batch");
        decoded += arrow_tools::batch_bytes::RetainedBytes::of(std::slice::from_ref(&batch));
        insert_batch(&provider, batch).await;
    }
    assert!(
        decoded > util::stream_utils::MAX_MEASURED_WRITE_SORT_BYTES / 2,
        "premise: the log decodes into more than one sort keeps in memory: {decoded} bytes"
    );
    assert_eq!(
        provider.cached_inlined_row_count(),
        WIDE_ENTRIES * WIDE_ENTRY_ROWS,
        "premise: every append stayed inline"
    );
    (provider, runtime_env)
}

/// One flush that owns the write lock, as the automatic pass runs it.
async fn flush_once(provider: &CayenneTableProvider) -> InlineFlushOutcome {
    let guard = provider.write_lock_arc().lock_owned().await;
    provider
        .flush_inline_corpus(InlineFlushLocking::Owned(guard))
        .await
        .expect("the flush sorts its rows in memory")
}

/// A log of more than one capture is flushed oldest rows first, one capture at a
/// time, each sorted without spilling; the rows a flush leaves are read from the
/// log, survive a restart, and go with the next flushes; a delete then takes rows
/// from files and log alike. Every file records its order.
async fn a_log_over_one_capture_flushes_in_parts(location: Location, cached_view: bool) {
    let (provider, runtime_env) = wide_log(&location).await;
    let rows = WIDE_ENTRIES * WIDE_ENTRY_ROWS;
    let every: Vec<i64> = (0..rows).collect();
    if cached_view {
        provider.cached_inlined_view().await.expect("view");
    }
    assert_eq!(
        provider.inlined_cache.load().generation != u64::MAX,
        cached_view,
        "premise: whether a view is cached"
    );

    let first = flush_once(&provider).await;
    let left = provider.cached_inlined_row_count();
    assert!(
        first.partial && first.rows > 0 && left == rows - i64::try_from(first.rows).expect("rows"),
        "the first flush took part of the log: {first:?}, {left} rows left"
    );
    let left_ids: Vec<i64> = provider
        .read_inlined_batches()
        .await
        .expect("the rows left")
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("ids")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(
        left_ids,
        (rows - left..rows).collect::<Vec<i64>>(),
        "the oldest rows were flushed and the newest are left, in order"
    );
    assert_eq!(scan_sorted_ids(&provider).await, every, "after one flush");
    let after_first =
        counts_what_the_catalog_holds(&location, &provider, "after a flush of part of the log")
            .await;
    assert_eq!(
        after_first.record_count, left,
        "the catalog holds the rows the first flush left"
    );

    provider.quiesce().await;
    let context = CayenneContext::new(&wide_config(), Arc::clone(&runtime_env), NAME);
    let reopened = location
        .builder(runtime_env)
        .with_context(context)
        .open(NAME)
        .await
        .expect("the table reopens between two flushes");
    assert_eq!(scan_sorted_ids(&reopened).await, every, "after a restart");
    counts_what_the_catalog_holds(&location, &reopened, "reopened between two flushes").await;

    let second = flush_once(&reopened).await;
    assert!(second.rows > 0, "the next flush takes rows the first left");
    assert_eq!(scan_sorted_ids(&reopened).await, every, "after two flushes");
    counts_what_the_catalog_holds(&location, &reopened, "after a second flush").await;

    let ctx = SessionContext::new();
    let delete = {
        use datafusion_expr::{col, lit};
        reopened
            .delete_from(
                &ctx.state(),
                vec![col("id").lt(lit(5_i64)).or(col("id").gt_eq(lit(rows - 5)))],
            )
            .await
            .expect("delete plan")
    };
    datafusion::physical_plan::collect(delete, ctx.task_ctx())
        .await
        .expect("delete");
    reopened
        .checkpoint_inlined_data()
        .await
        .expect("flush what is left");
    assert_eq!(
        reopened.cached_inlined_row_count(),
        0,
        "nothing is left inline"
    );
    let emptied = counts_what_the_catalog_holds(&location, &reopened, "after the last flush").await;
    assert_eq!(
        (emptied.entry_count, emptied.ipc_bytes),
        (0, 0),
        "the catalog holds no entry of the log"
    );
    assert_eq!(
        scan_sorted_ids(&reopened).await,
        (5..rows - 5).collect::<Vec<i64>>(),
        "after a delete from both ends"
    );
    let plan = reopened
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("scan plan");
    assert!(
        plan.properties().output_ordering().is_some(),
        "every flushed file records its order"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_native_log_over_one_capture_flushes_its_cached_view_in_parts() {
    a_log_over_one_capture_flushes_in_parts(Location::object_native().await, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_over_one_capture_with_no_cached_view_flushes_in_parts() {
    a_log_over_one_capture_flushes_in_parts(Location::sqlite().await, false).await;
}

/// A flush publishes while the cached view is behind the log: the view keeps the
/// entries the flush left, and the next read decodes only the ones above it.
/// `base_holds` of the four entries A, B, C and D are in the cached view; the
/// flush took A and B.
async fn a_flush_carries_a_view_behind_the_log(base_holds: usize, decoded_after: u64) {
    let location = Location::object_native().await;
    let provider = create_table(&location, SessionContext::new().runtime_env(), i64::MAX).await;
    let mut views = Vec::new();
    for entry in 0..2 {
        insert_batch(&provider, entry_batch(entry)).await;
        provider.cached_inlined_view().await.expect("view");
        views.push(provider.inlined_cache.load_full());
    }
    let mut hold = provider.hold_inline_flush_encode().await;
    let flush = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { flush_once(&provider).await }
    });
    hold.wait_until_encoding().await.expect("the flush encodes");
    for entry in 2..4 {
        insert_batch(&provider, entry_batch(entry)).await;
        provider.cached_inlined_view().await.expect("view");
        views.push(provider.inlined_cache.load_full());
    }
    let base = Arc::clone(&views[base_holds - 1]);
    provider.inlined_cache.store(Arc::clone(&base));
    drop(hold);
    let flushed = flush.await.expect("flush task");
    assert_eq!(flushed.rows, 2 * ROWS_PER_ENTRY as u64, "it took A and B");

    let before = provider.inline_entries_decoded();
    let every: Vec<i64> = (0..4 * ROWS_PER_ENTRY).collect();
    assert_eq!(scan_sorted_ids(&provider).await, every, "each row once");
    assert_eq!(
        provider.inline_entries_decoded() - before,
        decoded_after,
        "the read after the flush decodes only entries the view did not hold"
    );
    let rest = flush_once(&provider).await;
    assert_eq!(
        rest.rows,
        2 * ROWS_PER_ENTRY as u64,
        "the next takes C and D"
    );
    assert_eq!(scan_sorted_ids(&provider).await, every, "and each row once");
}

/// B was published after the view and flushed; C and D after it and not flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_of_entries_above_the_cached_view_leaves_the_rest_readable_once() {
    a_flush_carries_a_view_behind_the_log(1, 2).await;
}

/// C is in the view and not flushed, D above it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_keeps_the_unflushed_entries_of_a_view_behind_the_log() {
    a_flush_carries_a_view_behind_the_log(3, 1).await;
}

/// The view is current.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_keeps_the_unflushed_entries_of_a_current_view() {
    a_flush_carries_a_view_behind_the_log(4, 0).await;
}

/// Appends, flushes and readers that extend the view race: a reader sees every row
/// acknowledged before it started, once, and no gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn flushes_racing_view_extensions_lose_and_repeat_no_row() {
    const APPENDS: i64 = 300;
    const ROWS: i64 = 10;
    let location = Location::object_native().await;
    let provider = create_table(&location, SessionContext::new().runtime_env(), i64::MAX).await;
    let acknowledged = Arc::new(std::sync::atomic::AtomicI64::new(0));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tasks = Vec::new();
    for reader in 0..3 {
        let (provider, acknowledged, done) = (
            provider.clone_for_write(),
            Arc::clone(&acknowledged),
            Arc::clone(&done),
        );
        tasks.push(tokio::spawn(async move {
            let mut reads = 0_u64;
            while !done.load(Ordering::Acquire) {
                let at_least = acknowledged.load(Ordering::Acquire);
                if reader == 0 {
                    provider.cached_inlined_view().await.expect("view");
                    tokio::task::yield_now().await;
                }
                let ids = scan_sorted_ids(&provider).await;
                let seen = i64::try_from(ids.len()).expect("fits i64");
                assert!(seen >= at_least, "{seen} rows of {at_least} acknowledged");
                assert_eq!(ids, (0..seen).collect::<Vec<i64>>(), "each row once");
                reads += 1;
            }
            reads
        }));
    }
    let flusher = tokio::spawn({
        let (provider, done) = (provider.clone_for_write(), Arc::clone(&done));
        async move {
            let mut flushes = 0_u64;
            while !done.load(Ordering::Acquire) {
                flushes += u64::from(flush_once(&provider).await.rows > 0);
                tokio::task::yield_now().await;
            }
            flushes
        }
    });
    for append in 0..APPENDS {
        let ids: Vec<i64> = (append * ROWS..(append + 1) * ROWS).collect();
        let payloads: Vec<String> = ids.iter().map(ToString::to_string).collect();
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(arrow::array::Int64Array::from(ids)),
                Arc::new(arrow::array::StringArray::from(payloads)),
            ],
        )
        .expect("batch");
        insert_batch(&provider, batch).await;
        acknowledged.store((append + 1) * ROWS, Ordering::Release);
    }
    done.store(true, Ordering::Release);
    for task in tasks {
        assert!(task.await.expect("reader") > 0, "premise: it read");
    }
    assert!(
        flusher.await.expect("flusher") > 1,
        "premise: flushes ran beside the appends"
    );
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..APPENDS * ROWS).collect::<Vec<i64>>()
    );
}

/// A scan brings the view up to date before it takes the listing fence, and a flush
/// publishes before the scan stores that view: the view the flush left stays
/// cached, so the scan rebuilds none while it holds the fence, for which every
/// commit waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_that_a_flush_overtook_rebuilds_no_view_under_the_listing_fence() {
    use std::sync::atomic::AtomicBool;
    let location = Location::object_native().await;
    let provider = create_table(&location, SessionContext::new().runtime_env(), i64::MAX).await;
    insert_batch(&provider, entry_batch(0)).await;
    provider.cached_inlined_view().await.expect("view");
    let behind = provider.inlined_cache.load_full();
    insert_batch(&provider, entry_batch(1)).await;
    provider.inlined_cache.store(behind);

    let (built, is_built) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    *provider.test_before_inline_store_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = built.send(());
            let _ = released.await;
        })
    }));
    let scan = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { scan_sorted_ids(&provider).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), is_built)
        .await
        .expect("premise: the scan brings a view behind the log up to date")
        .expect("the scan built its view");

    let mut hold = provider.hold_inline_flush_encode().await;
    let flush = tokio::spawn({
        let provider = provider.clone_for_write();
        async move { flush_once(&provider).await }
    });
    hold.wait_until_encoding().await.expect("the flush encodes");
    insert_batch(&provider, entry_batch(2)).await;
    provider.cached_inlined_view().await.expect("view");
    drop(hold);
    let flushed = flush.await.expect("flush task");
    assert_eq!(flushed.rows, 2 * ROWS_PER_ENTRY as u64, "it left one entry");

    let under_fence = Arc::new(AtomicBool::new(false));
    *provider.test_before_inline_store_hook.lock() = Some(Box::new({
        let (provider, under_fence) = (provider.clone_for_write(), Arc::clone(&under_fence));
        move || {
            Box::pin(async move {
                under_fence.store(
                    provider.listing_fence.try_write().is_err(),
                    Ordering::Release,
                );
            })
        }
    }));
    release.send(()).expect("the scan waits");
    assert_eq!(
        scan.await.expect("scan"),
        (0..3 * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "each row once"
    );
    assert!(
        !under_fence.load(Ordering::Acquire),
        "the scan rebuilt the view while it held the listing fence"
    );
}

/// Appends made while a flush encodes, before it stops holding back the others.
const LATER_ENTRIES: i64 = 8;

/// Another consumer's memory: all of a pool of `bytes` but `free`, so nothing
/// else in it is granted more than `free`, whatever the table gives back.
fn occupy(pool: &Arc<InlinePool>, bytes: usize, free: usize) -> MemoryReservation {
    let pool = Arc::clone(pool) as Arc<dyn MemoryPool>;
    let query = MemoryConsumer::new("a_query").register(&pool);
    query.grow(bytes - free);
    query
}

/// Waits, without writing to the table, until its automatic flushes have brought
/// its inline corpus under its flush caps.
async fn wait_until_drained(location: &Location, provider: &CayenneTableProvider) {
    let drained = async {
        loop {
            let left = location
                .catalog
                .get_inlined_data_stats(provider.table_id())
                .await
                .expect("inline stats");
            if left.ipc_bytes < FLUSH_MAX_BYTES {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), drained)
        .await
        .expect("the automatic flushes bring the inline corpus under its caps");
}

async fn assert_read_refused(provider: &CayenneTableProvider) {
    let error = try_scan_ids(provider)
        .await
        .expect_err("premise: the pool has no room to bring the view up to date");
    assert!(
        matches!(
            error.find_root(),
            datafusion_common::DataFusionError::ResourcesExhausted(_)
        ),
        "premise: the read is refused for memory: {error}"
    );
}

/// The view is cached and the pool full while a flush encodes and appends go on:
/// the flushes that follow cannot extend the view, and still move every
/// acknowledged row into files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_behind_a_held_flush_drain_from_a_cached_view_a_full_pool_cannot_extend() {
    let location = Location::object_native().await;
    let (pool, runtime_env) = small_pool();
    let provider = create_table(&location, runtime_env, FLUSH_MAX_BYTES).await;
    insert_batch(&provider, entry_batch(0)).await;
    provider.cached_inlined_view().await.expect("view");
    let query = occupy(&pool, POOL_BYTES, 0);
    let mut hold = provider.hold_inline_flush_encode().await;
    for entry in 1..ENTRIES {
        insert_batch(&provider, entry_batch(entry)).await;
    }
    hold.wait_until_encoding().await.expect("a flush encodes");
    assert_read_refused(&provider).await;

    drop(hold);
    wait_until_drained(&location, &provider).await;
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every acknowledged row once, while the pool is still full"
    );
    drop(query);
}

/// No view is cached and the pool has one page free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_behind_a_held_flush_drain_with_no_cached_view_and_one_page_free() {
    let location = Location::object_native().await;
    let (_writer, _table_id, _backlog) = write_backlog(&location).await;
    let pool_bytes = 2 * INLINE_FLUSH_PAGE_BYTES;
    let (pool, runtime_env) = pool_of(pool_bytes);
    let provider = open_without_drain(&location, runtime_env, FLUSH_MAX_BYTES).await;
    let query = occupy(&pool, pool_bytes, INLINE_FLUSH_PAGE_BYTES);
    assert_eq!(
        provider.inlined_cache.load().generation,
        u64::MAX,
        "premise: no view is cached"
    );
    let mut hold = provider.hold_inline_flush_encode().await;
    insert_batch(&provider, entry_batch(ENTRIES)).await;
    hold.wait_until_encoding().await.expect("a flush encodes");
    for entry in ENTRIES + 1..ENTRIES + LATER_ENTRIES {
        insert_batch(&provider, entry_batch(entry)).await;
    }

    drop(hold);
    wait_until_drained(&location, &provider).await;
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..(ENTRIES + LATER_ENTRIES) * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every acknowledged row once, with one page free"
    );
    drop(query);
}

/// The pool refuses to extend the cached view before any flush has captured it,
/// and no append follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backlog_drains_when_the_first_flush_cannot_extend_the_cached_view() {
    let location = Location::object_native().await;
    let (pool, runtime_env) = small_pool();
    let provider = create_table(&location, runtime_env, FLUSH_MAX_BYTES).await;
    assert!(
        coalesced_task_try_claim(&provider.inline_checkpoint_state),
        "premise: no automatic flush runs before the appends end"
    );
    insert_batch(&provider, entry_batch(0)).await;
    provider.cached_inlined_view().await.expect("view");
    let query = occupy(&pool, POOL_BYTES, 0);
    for entry in 1..ENTRIES {
        insert_batch(&provider, entry_batch(entry)).await;
    }
    assert_read_refused(&provider).await;
    assert_eq!(
        provider.cached_inlined_row_count(),
        ENTRIES * ROWS_PER_ENTRY,
        "premise: nothing was flushed"
    );

    provider
        .inline_checkpoint_state
        .store(COALESCED_TASK_IDLE, Ordering::Release);
    provider.schedule_inline_checkpoint_if_memtable_pressure_exceeded();
    wait_until_drained(&location, &provider).await;
    assert_eq!(
        scan_sorted_ids(&provider).await,
        (0..ENTRIES * ROWS_PER_ENTRY).collect::<Vec<i64>>(),
        "every row once, while the pool is still full"
    );
    drop(query);
}
