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

//! Which existence check a keyed write takes when memory is short: the
//! primary-key index, or the keyset and the Bloom filter it degrades to.
//!
//! A Bloom filter answers "maybe" for keys the table never held, and every such
//! answer on an upsert writes a delete record that hides no row. So the tests
//! compare the delete records of writes that repeat no key against zero, and the
//! rows against an independent model.

#![expect(
    clippy::expect_used,
    reason = "a test fails by panicking on a broken fixture"
)]

#[path = "common/indexed_upsert.rs"]
#[expect(dead_code, reason = "this file uses part of the shared fixture")]
mod fixture;
use crate::common::{require_process_per_test, table_builder_on_store};
use async_trait::async_trait;
use bytes::Bytes;
use cayenne::CayenneTableProvider;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use fixture::{Fixture, TestResult, context, read, rows, seed};
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart, memory::InMemory,
    path::Path,
};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const MIB: usize = 1024 * 1024;
const BUDGET_REASON: &str = "this test sets the process-wide primary-key keyset budget";

/// An in-memory store that keeps copies of what it is sent, as a remote store
/// does. [`InMemory`] keeps the caller's own buffers, and an index run's buffer
/// holds its pool reservation for as long as it lives.
#[derive(Debug)]
struct CopyingStore(InMemory);

impl std::fmt::Display for CopyingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CopyingStore({})", self.0)
    }
}

/// Copies each part of an upload before the inner store keeps it.
#[derive(Debug)]
struct CopyingUpload(Box<dyn MultipartUpload>);

#[async_trait]
impl MultipartUpload for CopyingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.0.put_part(copied(&data))
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.0.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.0.abort().await
    }
}

fn copied(payload: &PutPayload) -> PutPayload {
    PutPayload::from_iter(payload.iter().map(|part| Bytes::copy_from_slice(part)))
}

#[async_trait]
impl ObjectStore for CopyingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.0.put_opts(location, copied(&payload), options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let upload = self.0.put_multipart_opts(location, options).await?;
        Ok(Box::new(CopyingUpload(upload)))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// A fixture on a [`CopyingStore`] and a query memory pool of `pool` bytes.
async fn fixture_with_pool(pool: usize) -> TestResult<Fixture> {
    let mut fixture = Fixture::on_store(Arc::new(CopyingStore(InMemory::new()))).await?;
    fixture.limit_memory(pool)?;
    Ok(fixture)
}

/// One row per key in `keys`, its payload `payload(key)`.
fn keyed(keys: Range<i64>, payload: impl Fn(i64) -> i64) -> arrow::record_batch::RecordBatch {
    rows(&keys.map(|key| (key, payload(key))).collect::<Vec<_>>())
}

/// Rows, distinct keys and payload total, computed by scanning the table.
async fn totals(table: &Arc<CayenneTableProvider>) -> TestResult<Vec<i64>> {
    Ok(read(
        &context(table)?,
        "SELECT COUNT(\"Payload\"), COUNT(DISTINCT \"OrderId\"), SUM(\"Payload\") FROM t",
    )
    .await?
    .remove(0))
}

/// Upserts that memory kept from using the index.
fn refused(table: &Arc<CayenneTableProvider>) -> u64 {
    table
        .lookup_index_counters()
        .expect("index")
        .upserts_refused
}

/// A first load past the keyset budget caches a Bloom filter. Once the index
/// covers the table, writes validate through it and the filter is let go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bloom_filter_gives_way_to_the_index() -> TestResult {
    const LOADED: i64 = 1_000_000;
    const ADDED: i64 = 20_000;
    let mut fixture = Fixture::new().await?;
    fixture.key_budget_mb = Some(1);
    let table = fixture.open("bloom", true, true, None).await?;
    seed(&table, keyed(0..LOADED, |key| key)).await?;
    table.catch_up_lookup_index().await;
    let held = table.accounted_memory_bytes();
    let index = usize::try_from(table.lookup_index_counters().expect("index").index_bytes)?;
    assert!(
        held >= index + MIB,
        "the load must leave a 1 MiB filter beside the index: {held} held, {index} for the index"
    );

    for write in 0..2 {
        let start = LOADED + write * ADDED;
        seed(&table, keyed(start..start + ADDED, |key| key)).await?;
    }
    let validated = table.indexed_upsert_batches();
    let deletes = table.deletion_index_len();
    let end = LOADED + 2 * ADDED;
    assert_eq!(
        totals(&table).await?,
        vec![end, end, end * (end - 1) / 2],
        "every row is stored once"
    );
    assert_eq!(
        (validated > 0, deletes),
        (true, 0),
        "writes of new keys must validate through the index and delete nothing \
         ({validated} batches validated through the index, {deletes} delete records)"
    );
    let held = table.accounted_memory_bytes();
    let index = usize::try_from(table.lookup_index_counters().expect("index").index_bytes)?;
    assert!(
        held < index + MIB,
        "the filter is let go once the index answers: {held} held, {index} for the index"
    );

    // Keys the table does hold are still replaced, not duplicated.
    seed(&table, keyed(0..ADDED, |_| 0)).await?;
    assert_eq!(
        totals(&table).await?,
        vec![end, end, (ADDED..end).sum::<i64>()],
        "rewritten keys keep one row each"
    );
    assert_eq!(table.deletion_index_len(), usize::try_from(ADDED)?);
    assert_eq!(refused(&table), 0, "nothing was refused for memory");
    Ok(())
}

/// Tables share the keyset budget. One that fills it leaves another table's
/// index check alone: that check holds its own memory, from the query pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_that_fills_the_keyset_budget_leaves_another_tables_index_alone() -> TestResult {
    const LOADED: i64 = 50_000;
    const ADDED: i64 = 5_000;
    require_process_per_test(BUDGET_REASON);
    let fixture = Fixture::new().await?;
    let table = fixture.open("indexed", true, true, None).await?;
    seed(&table, keyed(0..LOADED, |key| key)).await?;
    let hold = table.persist_lookup_index_for_snapshot().await;
    drop(hold);
    drop(table);

    // Reopened, the table has its persisted index and no keyset.
    let fixture = Fixture::on_store(Arc::clone(&fixture.store)).await?;
    let table = fixture.open("indexed", true, true, None).await?;
    cayenne::set_global_pk_keyset_bytes(512 * 1024);
    let sibling = fixture.open("sibling", false, false, None).await?;
    seed(&sibling, keyed(0..LOADED, |key| key)).await?;
    keyset_budget_filled().await;

    seed(&table, keyed(LOADED..LOADED + ADDED, |key| key)).await?;
    // Both tables at once, each to its own exact outcome.
    let (one, two) = tokio::join!(
        seed(&table, keyed(0..ADDED, |_| 0)),
        seed(&sibling, keyed(0..ADDED, |_| 1)),
    );
    one?;
    two?;
    let end = LOADED + ADDED;
    assert_eq!(
        totals(&table).await?,
        vec![end, end, (ADDED..end).sum::<i64>()]
    );
    assert_eq!(
        totals(&sibling).await?,
        vec![LOADED, LOADED, (ADDED..LOADED).sum::<i64>() + ADDED]
    );
    let validated = table.indexed_upsert_batches();
    let deletes = table.deletion_index_len();
    assert_eq!(
        (validated >= 2, deletes),
        (true, usize::try_from(ADDED)?),
        "both writes must validate through the index, and only the rewritten keys be deleted \
         ({validated} batches validated through the index, {deletes} delete records)"
    );
    assert_eq!(refused(&table), 0, "nothing was refused for memory");
    Ok(())
}

/// Waits until the tables' keysets fill the shared budget: a first load's keyset is
/// read in the background.
async fn keyset_budget_filled() {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while cayenne::global_pk_keyset_used().expect("budget")
            < cayenne::global_pk_keyset_total().expect("budget")
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the sibling must fill the budget");
}

/// A table without an index whose keys are read again while other tables fill the
/// keyset budget: only the rewritten keys are deleted, not every new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_keyset_budget_leaves_a_reopened_table_a_working_keyset() -> TestResult {
    const BUDGET: u64 = 512 * 1024;
    const KEYS: i64 = 1_000;
    require_process_per_test(BUDGET_REASON);
    let fixture = Fixture::new().await?;
    let table = fixture.open("small", false, false, None).await?;
    seed(&table, keyed(0..KEYS, |key| key)).await?;
    drop(table);

    cayenne::set_global_pk_keyset_bytes(BUDGET);
    while cayenne::provider::try_reserve_keyset_bytes(1024) {}
    let fixture = Fixture::on_store(Arc::clone(&fixture.store)).await?;
    let table = fixture.open("small", false, false, None).await?;
    seed(&table, keyed(KEYS..2 * KEYS, |key| key)).await?;
    assert_eq!(table.deletion_index_len(), 0, "every key was new");
    seed(&table, keyed(0..10, |_| 0)).await?;
    assert_eq!(table.deletion_index_len(), 10);
    Ok(())
}

/// Many more keys than the keyset budget holds: every key is stored once, and
/// the delete records of false matches do not use up queries' memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_past_its_keyset_budget_leaves_queries_memory() -> TestResult {
    const POOL: usize = 48 * MIB;
    const WRITES: i64 = 12;
    const PER_WRITE: i64 = 200_000;
    let mut fixture = fixture_with_pool(POOL).await?;
    fixture.key_budget_mb = Some(1);
    let table = fixture.open("large", true, true, None).await?;
    for write in 0..WRITES {
        let start = write * PER_WRITE;
        seed(&table, keyed(start..start + PER_WRITE, |key| key)).await?;
    }
    // Rewrite keys of the first and last writes, and add new ones.
    seed(&table, keyed(0..1_000, |_| 0)).await?;
    let end = WRITES * PER_WRITE;
    seed(&table, keyed(end - 1_000..end + 1_000, |_| 0)).await?;
    assert_eq!(
        totals(&table).await?,
        vec![end + 1_000, end + 1_000, (1_000..end - 1_000).sum::<i64>()],
        "every key keeps one row, its last"
    );

    let index = usize::try_from(table.lookup_index_counters().expect("index").index_bytes)?;
    let reserved = fixture.runtime.memory_pool.reserved();
    // A join whose build side needs about a quarter of the pool, on the pool
    // the table's state is charged to.
    let ctx = SessionContext::new_with_config_rt(
        SessionConfig::new().with_target_partitions(1),
        Arc::clone(&fixture.runtime),
    );
    ctx.register_table(
        "t",
        Arc::clone(&table) as Arc<dyn datafusion::datasource::TableProvider>,
    )?;
    let joined = read(
        &ctx,
        "SELECT COUNT(*) FROM (SELECT \"OrderId\" FROM t WHERE \"OrderId\" < 250000) a \
         JOIN (SELECT \"OrderId\" FROM t WHERE \"OrderId\" < 250000) b \
         ON a.\"OrderId\" = b.\"OrderId\"",
    )
    .await;
    assert!(
        joined.is_ok(),
        "a query must find memory beside the table's state ({index} bytes of index, {reserved} of {POOL} \
         reserved): {joined:?}"
    );
    assert_eq!(joined?, vec![vec![250_000]]);
    Ok(())
}

/// A memory pool that records the most index builds held at once.
#[derive(Debug)]
struct BuildPeak {
    pool: GreedyMemoryPool,
    held: AtomicUsize,
    peak: AtomicUsize,
}

impl BuildPeak {
    fn builds(reservation: &MemoryReservation) -> bool {
        reservation
            .consumer()
            .name()
            .starts_with("cayenne_index_build:")
    }

    fn grown(&self, reservation: &MemoryReservation, additional: usize) {
        if Self::builds(reservation) {
            let held = self.held.fetch_add(additional, Ordering::AcqRel) + additional;
            self.peak.fetch_max(held, Ordering::AcqRel);
        }
    }
}

impl std::fmt::Display for BuildPeak {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.pool.fmt(f)
    }
}

impl MemoryPool for BuildPeak {
    fn name(&self) -> &'static str {
        "build-peak"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.pool.grow(reservation, additional);
        self.grown(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.pool.shrink(reservation, shrink);
        if Self::builds(reservation) {
            self.held.fetch_sub(shrink, Ordering::AcqRel);
        }
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion_common::Result<()> {
        self.pool.try_grow(reservation, additional)?;
        self.grown(reservation, additional);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.pool.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.pool.memory_limit()
    }
}

/// Two tables whose files no index covers, together needing several times the
/// memory index builds may take. Built at the same time, they stay within a
/// quarter of the pool and still index every file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn index_builds_of_all_tables_stay_within_a_quarter_of_the_pool() -> TestResult {
    const POOL: usize = 64 * MIB;
    const WRITES: i64 = 8;
    const PER_WRITE: i64 = 100_000;
    // Loaded with memory to spare: the keyset of a load is not what this measures.
    let loading = Fixture::on_store(Arc::new(CopyingStore(InMemory::new()))).await?;
    // Held to the end: a compaction due by then must not merge the files.
    let mut holds = Vec::new();
    for name in ["a", "b"] {
        let table = loading.open(name, false, false, None).await?;
        let hold = table.hold_compaction().await;
        for write in 0..WRITES {
            let start = write * PER_WRITE;
            seed(&table, keyed(start..start + PER_WRITE, |key| key)).await?;
        }
        holds.push(hold);
    }
    let mut fixture = Fixture::on_store(Arc::clone(&loading.store)).await?;
    let pool = Arc::new(BuildPeak {
        pool: GreedyMemoryPool::new(POOL),
        held: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
    });
    fixture.runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let a = fixture.open("a", true, true, None).await?;
    let b = fixture.open("b", true, true, None).await?;
    holds.push(a.hold_compaction().await);
    holds.push(b.hold_compaction().await);
    for table in [&a, &b] {
        let files = table.verify_lookup_index_against_read_back().await?;
        assert!(
            files.files == 0 && files.uncovered_files >= usize::try_from(WRITES)?,
            "a file or more for each write, none of them indexed: {files:?}"
        );
    }
    pool.peak
        .store(pool.held.load(Ordering::Acquire), Ordering::Release);
    tokio::join!(a.catch_up_lookup_index(), b.catch_up_lookup_index());

    let end = WRITES * PER_WRITE;
    for table in [&a, &b] {
        seed(table, keyed(end..end + 1_000, |key| key)).await?;
        let total = end + 1_000;
        assert_eq!(
            totals(table).await?,
            vec![total, total, total * (total - 1) / 2]
        );
        assert_eq!(
            (
                table.indexed_upsert_batches() > 0,
                table.deletion_index_len()
            ),
            (true, 0),
            "the index must cover every file and answer the write: {:?}",
            table.lookup_index_counters()
        );
    }
    let peak = pool.peak.load(Ordering::Acquire);
    assert!(
        peak > 0 && peak <= POOL / 4,
        "builds held {peak} of {POOL} at once"
    );
    Ok(())
}

/// A file whose index cannot be built within the builds' share of the pool is left
/// out, and the files after it are still indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_too_large_to_index_does_not_hold_back_the_others() -> TestResult {
    const POOL: usize = 32 * MIB;
    const LARGE: i64 = 2_000_000;
    const SMALL: i64 = 1_000;
    const WRITES: i64 = 4;
    let loading = Fixture::on_store(Arc::new(CopyingStore(InMemory::new()))).await?;
    let table = loading.open("mixed", false, false, None).await?;
    let _loading_hold = table.hold_compaction().await;
    seed(&table, keyed(0..SMALL, |key| key)).await?;
    let mut end = SMALL;
    seed(&table, keyed(end..end + LARGE, |key| key)).await?;
    end += LARGE;
    for _ in 0..WRITES {
        seed(&table, keyed(end..end + SMALL, |key| key)).await?;
        end += SMALL;
    }
    drop(table);

    let mut fixture = Fixture::on_store(Arc::clone(&loading.store)).await?;
    fixture.limit_memory(POOL)?;
    let table = fixture.open("mixed", true, true, None).await?;
    let _hold = table.hold_compaction().await;
    let before = table.verify_lookup_index_against_read_back().await?;
    table.catch_up_lookup_index().await;
    let after = table.verify_lookup_index_against_read_back().await?;
    assert!(after.agrees(), "{after:?}");
    // The writer may split the large write over several files.
    let small_files = usize::try_from(WRITES + 1)?;
    assert_eq!(before.files, 0, "{before:?}");
    assert!(
        after.files >= small_files && after.uncovered_files > 0,
        "the small files must be indexed and a large one left out: {before:?} {after:?}"
    );
    Ok(())
}

/// An index that fills most of its share of the pool. Reopening the table loads it
/// whole, although decoding it takes more than the share for a moment.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_near_its_share_of_the_pool_loads_again() -> TestResult {
    const POOL: usize = 32 * MIB;
    const WRITES: i64 = 10;
    const PER_WRITE: i64 = 100_000;
    let fixture = Fixture::on_store(Arc::new(CopyingStore(InMemory::new()))).await?;
    let table = fixture.open("loaded", true, true, None).await?;
    let hold = table.hold_compaction().await;
    for write in 0..WRITES {
        let start = write * PER_WRITE;
        seed(&table, keyed(start..start + PER_WRITE, |key| key)).await?;
    }
    let index_bytes = table.lookup_index_counters().expect("index").index_bytes;
    assert!(
        index_bytes > (POOL / 3) as u64 && index_bytes <= (POOL / 2) as u64,
        "the index must fill most of its share: {index_bytes} of {POOL}"
    );
    drop(table.persist_lookup_index_for_snapshot().await);
    drop(hold);
    drop(table);

    let mut reopened = Fixture::on_store(Arc::clone(&fixture.store)).await?;
    reopened.limit_memory(POOL)?;
    let table = reopened.open("loaded", true, true, None).await?;
    let counters = table.lookup_index_counters().expect("index");
    assert_eq!(
        (
            counters.index_bytes > (POOL / 3) as u64,
            counters.builds_started
        ),
        (true, 0),
        "the persisted index must load, not be built again: {counters:?}"
    );
    let end = WRITES * PER_WRITE;
    seed(&table, keyed(end..end + 1_000, |key| key)).await?;
    assert_eq!(
        (
            table.indexed_upsert_batches() > 0,
            table.deletion_index_len()
        ),
        (true, 0)
    );
    Ok(())
}

/// An index whose runs fit its share of the pool, but not together with the filter
/// over all of them. Reopening the table leaves it out, holds no memory for it, and
/// writes stay correct.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_just_past_its_share_of_the_pool_is_left_out() -> TestResult {
    const WRITES: i64 = 10;
    const PER_WRITE: i64 = 100_000;
    let fixture = Fixture::on_store(Arc::new(CopyingStore(InMemory::new()))).await?;
    let table = fixture.open("loaded", true, true, None).await?;
    let hold = table.hold_compaction().await;
    for write in 0..WRITES {
        let start = write * PER_WRITE;
        seed(&table, keyed(start..start + PER_WRITE, |key| key)).await?;
    }
    let index_bytes = usize::try_from(table.lookup_index_counters().expect("index").index_bytes)?;
    drop(table.persist_lookup_index_for_snapshot().await);
    drop(hold);
    drop(table);

    // The filter over every run takes two bytes for each row: half of it is past
    // the share.
    let pool = 2 * (index_bytes - usize::try_from(WRITES * PER_WRITE)?);
    let mut reopened = Fixture::on_store(Arc::clone(&fixture.store)).await?;
    reopened.limit_memory(pool)?;
    let table = reopened.open("loaded", true, true, None).await?;
    let _hold = table.hold_compaction().await;
    settle(&reopened, &[&table]).await;
    let loaded = usize::try_from(table.lookup_index_counters().expect("index").index_bytes)?;
    assert!(loaded <= pool / 2, "{loaded} of {pool}");
    let end = WRITES * PER_WRITE;
    seed(&table, keyed(end - 500..end + 500, |key| key + 1)).await?;
    assert_eq!(
        read(&context(&table)?, "SELECT count(*) FROM t").await?,
        vec![vec![end + 500]]
    );
    Ok(())
}

/// Waits until the pool holds only what `tables` account for: a background index
/// build takes working memory of its own while it runs.
async fn settle(fixture: &Fixture, tables: &[&Arc<CayenneTableProvider>]) {
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while fixture.runtime.memory_pool.reserved()
            > tables
                .iter()
                .map(|table| table.accounted_memory_bytes())
                .sum::<usize>()
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("background index builds must end and give their memory back");
}

/// Two tables whose indexes would together fill the pool. Together they stop at
/// half of it, so a query still runs, and both tables stay correct on the files
/// left out of their indexes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexes_of_all_tables_leave_half_the_pool_to_queries() -> TestResult {
    fill_the_indexes_share(false).await
}

/// The same while compaction replaces the files. It may merge most rows into a file
/// too large to index in this pool, so how large the indexes end up varies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexes_of_compacted_tables_leave_half_the_pool_to_queries() -> TestResult {
    fill_the_indexes_share(true).await
}

async fn fill_the_indexes_share(compacts: bool) -> TestResult {
    const POOL: usize = 32 * MIB;
    const WRITES: i64 = 28;
    const PER_WRITE: i64 = 50_000;
    const JOIN: &str = "SELECT COUNT(*) FROM (SELECT \"OrderId\" FROM a WHERE \"OrderId\" < 100000) x \
         JOIN (SELECT \"OrderId\" FROM b WHERE \"OrderId\" < 100000) y \
         ON x.\"OrderId\" = y.\"OrderId\"";
    let mut fixture = fixture_with_pool(POOL).await?;
    fixture.key_budget_mb = Some(2);
    let a = fixture.open("a", true, true, None).await?;
    let b = fixture.open("b", true, true, None).await?;
    let mut holds = Vec::new();
    if !compacts {
        holds.push(a.hold_compaction().await);
        holds.push(b.hold_compaction().await);
    }
    for write in 0..WRITES {
        let start = write * PER_WRITE;
        let batch = keyed(start..start + PER_WRITE, |key| key);
        let (one, two) = tokio::join!(seed(&a, batch.clone()), seed(&b, batch));
        one?;
        two?;
    }
    let end = WRITES * PER_WRITE;
    // Rewrites of early and late keys, and new keys, different in each table.
    let (one, two) = tokio::join!(
        seed(&a, keyed(0..1_000, |_| 0)),
        seed(&b, keyed(end - 1_000..end + 1_000, |_| 0)),
    );
    one?;
    two?;
    settle(&fixture, &[&a, &b]).await;
    // Compaction may have left files for the background builds to index.
    tokio::join!(a.catch_up_lookup_index(), b.catch_up_lookup_index());
    settle(&fixture, &[&a, &b]).await;
    assert_eq!(totals(&a).await?, vec![end, end, (1_000..end).sum::<i64>()]);
    assert_eq!(
        totals(&b).await?,
        vec![end + 1_000, end + 1_000, (0..end - 1_000).sum::<i64>()]
    );

    let held = |table: &Arc<CayenneTableProvider>| {
        usize::try_from(table.lookup_index_counters().expect("index").index_bytes)
            .expect("index bytes")
    };
    let (index_a, index_b) = (held(&a), held(&b));
    let ctx = SessionContext::new_with_config_rt(
        SessionConfig::new().with_target_partitions(1),
        Arc::clone(&fixture.runtime),
    );
    ctx.register_table(
        "a",
        Arc::clone(&a) as Arc<dyn datafusion::datasource::TableProvider>,
    )?;
    ctx.register_table(
        "b",
        Arc::clone(&b) as Arc<dyn datafusion::datasource::TableProvider>,
    )?;
    let reserved = fixture.runtime.memory_pool.reserved();
    let joined = read(&ctx, JOIN).await;
    assert!(
        joined.is_ok(),
        "a query must find memory beside the indexes ({index_a} and {index_b} bytes, {reserved} \
         of {POOL} reserved): {joined:?}"
    );
    assert_eq!(joined?, vec![vec![100_000]]);
    assert!(
        (compacts || index_a + index_b > POOL / 4) && index_a + index_b <= POOL / 2,
        "the indexes must be large and hold at most half the pool: {index_a} and {index_b} of \
         {POOL}: {:?} {:?}",
        a.lookup_index_counters(),
        b.lookup_index_counters()
    );
    assert!(
        refused(&a) > 0 && refused(&b) > 0,
        "each table reports the writes its index could not check: {} and {}",
        refused(&a),
        refused(&b)
    );
    Ok(())
}
