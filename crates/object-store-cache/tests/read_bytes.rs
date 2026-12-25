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

//! The bytes each read of a cacheable path returned, by where they were
//! served from: blocks resident on the cache's disk (warm) or the object
//! store (cold). Every byte is counted once, split block by block; a read
//! passed to the store is cold; HEAD requests and reads of paths the cache
//! never holds add nothing. A range read is counted when it returns, a
//! streamed body one chunk at a time as it reaches each chunk (so a body
//! dropped early can count up to one chunk more than was read), and a body
//! passed to the store as each of its pieces is read.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutPayload};
use object_store_cache::testing::{self, BlockStore, SlabStore, Tuning};
use object_store_cache::{Cacheable, NodeCache, NodeCacheStats};
use tokio::sync::Notify;

use crate::support::{
    BodyShape, FaultStore, MIB, TestStore, all_paths, assert_same, config, data, put, slice,
};

const PATH: &str = "d/a.vortex";

/// A cache over a store holding a `len`-byte object at [`PATH`], read through
/// a block store that can fail or stall its reads, with `tuning`.
struct Rig {
    _tmp: tempfile::TempDir,
    store: Arc<TestStore>,
    disk: Arc<FaultStore>,
    cache: Arc<NodeCache>,
    cached: Arc<dyn ObjectStore>,
    object: Bytes,
}

impl Rig {
    async fn new(len: u64, tuning: Tuning, get_delay: Duration) -> Self {
        let store = Arc::new(TestStore::default());
        let object = data(41, len);
        put(&store, PATH, &object).await;
        let tmp = tempfile::tempdir().expect("tempdir");
        let slab = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slab");
        let disk = Arc::new(FaultStore {
            get_delay,
            ..FaultStore::new(slab)
        });
        let cache = testing::with_block_store(
            config(tmp.path()),
            tuning,
            Arc::clone(&disk) as Arc<dyn BlockStore>,
        )
        .expect("cache");
        let cached = cache.wrap(
            "s3://bucket/",
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            all_paths(),
        );
        Self {
            _tmp: tmp,
            store,
            disk,
            cache,
            cached,
            object,
        }
    }

    async fn plain(len: u64) -> Self {
        Self::new(len, Tuning::default(), Duration::ZERO).await
    }

    /// Reads `range` and checks its bytes against the object's.
    async fn read(&self, range: Range<u64>, what: &str) {
        let got = self
            .cached
            .get_range(&Path::from(PATH), range.clone())
            .await
            .expect(what);
        assert_same(&got, &slice(&self.object, range), what);
    }

    /// Makes the blocks `range` touches resident.
    async fn seed(&self, range: Range<u64>) {
        self.read(range, "seed").await;
        self.cache.wait_idle().await;
    }
}

/// The read bytes counted between `before` and `after` are `warm` and `cold`,
/// which add up to the `requested` bytes: each counted once.
fn assert_read_bytes(
    before: &NodeCacheStats,
    after: &NodeCacheStats,
    warm: u64,
    cold: u64,
    requested: u64,
) {
    let got_warm = after.warm_read_bytes - before.warm_read_bytes;
    let got_cold = after.cold_read_bytes - before.cold_read_bytes;
    assert_eq!(
        (got_warm, got_cold),
        (warm, cold),
        "(warm, cold) read bytes: {after:?}"
    );
    assert_eq!(
        got_warm + got_cold,
        requested,
        "every requested byte is counted once: {after:?}"
    );
}

/// A first read of 10 KiB in a 1 MiB block counts the 10 KiB as cold, not
/// the block the cache fetched.
#[tokio::test]
async fn first_read_counts_the_requested_bytes_as_cold() {
    let rig = Rig::plain(3 * MIB).await;
    let range = MIB + 4096..MIB + 4096 + 10 * 1024;
    let before = rig.cache.stats();

    rig.read(range.clone(), "cold read").await;

    let after = rig.cache.stats();
    assert_eq!(
        after.fetched_bytes_query, MIB,
        "one block fetched: {after:?}"
    );
    assert_read_bytes(&before, &after, 0, 10 * 1024, 10 * 1024);
}

/// The same read again is served from the disk and counted as warm.
#[tokio::test]
async fn repeated_read_counts_the_requested_bytes_as_warm() {
    let rig = Rig::plain(3 * MIB).await;
    let range = MIB + 4096..MIB + 4096 + 10 * 1024;
    rig.seed(range.clone()).await;
    let gets = rig.store.gets();
    let before = rig.cache.stats();

    rig.read(range.clone(), "warm read").await;

    assert_eq!(rig.store.gets(), gets, "the warm read reached no store");
    assert_read_bytes(&before, &rig.cache.stats(), 10 * 1024, 0, 10 * 1024);
}

/// A range over resident blocks 0 and 2 and absent block 1 splits block by
/// block: the requested bytes of blocks 0 and 2 are warm, block 1's cold.
#[tokio::test]
async fn range_over_resident_and_absent_blocks_is_split_by_block() {
    let rig = Rig::plain(3 * MIB).await;
    rig.seed(0..1).await;
    rig.seed(2 * MIB..2 * MIB + 1).await;
    let range = MIB - 137..2 * MIB + 263;
    let before = rig.cache.stats();

    rig.read(range.clone(), "split read").await;

    let after = rig.cache.stats();
    assert_eq!(after.hits - before.hits, 2, "blocks 0 and 2 hit: {after:?}");
    assert_read_bytes(&before, &after, 137 + 263, MIB, range.end - range.start);
}

/// Two reads of an absent block, the second waiting on the first's GET: each
/// read's own requested bytes are cold.
async fn concurrent_reads_of_an_absent_block_are_both_cold(size_known: bool) {
    let rig = Rig::plain(3 * MIB).await;
    let p = Path::from(PATH);
    if size_known {
        // A resident block makes the object's size known, so the reads look
        // their blocks up rather than probing for the size.
        rig.seed(2 * MIB..2 * MIB + 1).await;
    }
    let gate = Arc::new(Notify::new());
    *rig.store.stall.lock() = Some((p.clone(), Arc::clone(&gate)));
    let (leader_range, follower_range) = (123..45_678, 1_000..9_000);
    let gets = rig.store.gets();
    let before = rig.cache.stats();

    let started = rig.store.get_started.notified();
    let leader = {
        let cached = Arc::clone(&rig.cached);
        let (p, range) = (p.clone(), leader_range.clone());
        tokio::spawn(async move { cached.get_range(&p, range).await })
    };
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("the leader's GET reached the store");
    // One poll claims the block and starts waiting on the leader's GET.
    let mut follower = Box::pin(rig.cached.get_range(&p, follower_range.clone()));
    assert!(
        futures::poll!(follower.as_mut()).is_pending(),
        "the follower waits on the leader"
    );
    gate.notify_one();
    let follower_bytes = tokio::time::timeout(Duration::from_secs(5), follower)
        .await
        .expect("the follower was served by the leader's GET")
        .expect("follower bytes");
    let led = leader.await.expect("join").expect("leader bytes");
    assert_same(&led, &slice(&rig.object, leader_range.clone()), "leader");
    assert_same(
        &follower_bytes,
        &slice(&rig.object, follower_range.clone()),
        "follower",
    );

    let after = rig.cache.stats();
    assert_eq!(rig.store.gets() - gets, 1, "one GET served both reads");
    assert_eq!(
        after.hits - before.hits,
        1,
        "the follower took the leader's block: {after:?}"
    );
    let requested =
        (leader_range.end - leader_range.start) + (follower_range.end - follower_range.start);
    assert_read_bytes(&before, &after, 0, requested, requested);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reads_of_an_absent_block_are_both_cold_size_unknown() {
    concurrent_reads_of_an_absent_block_are_both_cold(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reads_of_an_absent_block_are_both_cold_size_known() {
    concurrent_reads_of_an_absent_block_are_both_cold(true).await;
}

/// A path the cache never holds is passed to the store and adds nothing.
#[tokio::test]
async fn read_of_a_path_the_cache_does_not_hold_adds_nothing() {
    let store = Arc::new(TestStore::default());
    let object = data(42, 2 * MIB);
    put(&store, "d/_head", &object).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cacheable: Cacheable = Arc::new(|p: &Path| p.filename() != Some("_head"));
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        cacheable,
    );
    let range = 17..10_017;
    let before = cache.stats();

    let got = cached
        .get_range(&Path::from("d/_head"), range.clone())
        .await
        .expect("bypass read");
    assert_same(&got, &slice(&object, range), "bypass read");

    let after = cache.stats();
    assert_eq!(after.bypass_reads - before.bypass_reads, 1, "{after:?}");
    assert_read_bytes(&before, &after, 0, 0, 0);
}

/// A resident block the disk fails to read is served from the store: cold.
#[tokio::test]
async fn disk_read_error_counts_the_store_read_as_cold() {
    let rig = Rig::plain(2 * MIB).await;
    let range = 101..20_101;
    rig.seed(range.clone()).await;
    rig.disk.fail_gets.store(true, Ordering::SeqCst);
    let gets = rig.store.gets();
    let before = rig.cache.stats();

    rig.read(range.clone(), "read with a failing disk").await;

    let after = rig.cache.stats();
    assert_eq!(after.read_errors - before.read_errors, 1, "{after:?}");
    assert_eq!(rig.store.gets() - gets, 1, "served from the store");
    assert_read_bytes(&before, &after, 0, 20_000, 20_000);
}

/// A resident block the disk does not read within the lookup deadline is
/// served from the store: cold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lookup_timeout_counts_the_store_read_as_cold() {
    let wait = Duration::from_millis(200);
    let tuning = Tuning {
        lookup_deadline: wait,
        shared_fetch_wait: wait,
        ..Tuning::default()
    };
    let rig = Rig::new(2 * MIB, tuning, Duration::from_secs(30)).await;
    let range = MIB - 5..MIB + 5;
    rig.seed(0..2 * MIB).await;
    rig.disk.slow_gets.store(true, Ordering::SeqCst);
    let gets = rig.store.gets();
    let before = rig.cache.stats();

    tokio::time::timeout(
        Duration::from_secs(10),
        rig.read(range.clone(), "read with a stalled disk"),
    )
    .await
    .expect("the read returned while the disk stalls");

    let after = rig.cache.stats();
    assert_eq!(
        after.lookup_timeouts - before.lookup_timeouts,
        2,
        "{after:?}"
    );
    assert_eq!(rig.store.gets() - gets, 1, "served from the store");
    assert_read_bytes(&before, &after, 0, 10, 10);
}

/// A suffix read of an object whose size the cache does not know goes to
/// the store: the suffix is cold.
#[tokio::test]
async fn suffix_read_of_an_object_of_unknown_size_is_cold() {
    let rig = Rig::plain(2 * MIB).await;
    let before = rig.cache.stats();

    let got = rig
        .cached
        .get_opts(
            &Path::from(PATH),
            GetOptions {
                range: Some(GetRange::Suffix(5_000)),
                ..GetOptions::default()
            },
        )
        .await
        .expect("suffix read")
        .bytes()
        .await
        .expect("bytes");
    assert_same(
        &got,
        &slice(&rig.object, 2 * MIB - 5_000..2 * MIB),
        "suffix",
    );

    let after = rig.cache.stats();
    assert_eq!(after.bypass_reads - before.bypass_reads, 1, "{after:?}");
    assert_read_bytes(&before, &after, 0, 5_000, 5_000);
}

/// A second condition requires the store even when the `ETag` matches.
/// A HEAD of the same path adds nothing.
#[tokio::test]
async fn conditional_read_is_cold_and_head_adds_nothing() {
    let rig = Rig::plain(2 * MIB).await;
    let p = Path::from(PATH);
    rig.seed(0..2 * MIB).await;
    let e_tag = rig.store.inner.head(&p).await.expect("head").e_tag;
    let before = rig.cache.stats();

    let got = rig
        .cached
        .get_opts(
            &p,
            GetOptions {
                if_match: e_tag,
                if_none_match: Some("other".to_string()),
                range: Some(GetRange::Bounded(MIB - 50..MIB + 50)),
                ..GetOptions::default()
            },
        )
        .await
        .expect("conditional read")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &slice(&rig.object, MIB - 50..MIB + 50), "conditional");
    let head = rig.cached.head(&p).await.expect("head");
    assert_eq!(head.size, 2 * MIB);

    let after = rig.cache.stats();
    assert_eq!(
        after.bypass_reads - before.bypass_reads,
        2,
        "the conditional read and the HEAD: {after:?}"
    );
    assert_read_bytes(&before, &after, 0, 100, 100);
}

/// Once the cache is off for the namespace (an eviction could not be made
/// durable), reads of resident objects go to the store: cold.
#[tokio::test]
async fn read_in_a_namespace_the_cache_is_off_for_is_cold() {
    let rig = Rig::plain(2 * MIB).await;
    rig.seed(0..2 * MIB).await;
    let other = Path::from("d/b.vortex");
    rig.cached
        .put(&other, PutPayload::from_static(b"other"))
        .await
        .expect("put");
    rig.disk.fail_remove.store(true, Ordering::SeqCst);
    rig.cached.delete(&other).await.expect("delete forwarded");
    assert_eq!(rig.cache.disabled().len(), 1, "the namespace is off");
    let gets = rig.store.gets();
    let before = rig.cache.stats();

    rig.read(10..MIB + 10, "read with the cache off").await;

    let after = rig.cache.stats();
    assert_eq!(rig.store.gets() - gets, 1, "served from the store");
    assert_eq!(after.bypass_reads - before.bypass_reads, 1, "{after:?}");
    assert_read_bytes(&before, &after, 0, MIB, MIB);
}

/// `get_ranges` with a range past the end goes to the store, which returns
/// what there is. Of an object of unknown size, the first range is read
/// through the cache first, to learn the size, and then dropped: only the
/// store's answer is counted, once.
async fn ranges_past_the_end_count_the_store_answer_once(size_known: bool) {
    let rig = Rig::plain(2 * MIB).await;
    let p = Path::from(PATH);
    if size_known {
        rig.seed(0..2 * MIB).await;
    }
    let ranges = [0..1_000, 2 * MIB - 10..2 * MIB + 10];
    let want = rig
        .store
        .inner
        .get_ranges(&p, &ranges)
        .await
        .expect("store answer");
    let gets = rig.store.gets();
    let before = rig.cache.stats();

    let got = rig
        .cached
        .get_ranges(&p, &ranges)
        .await
        .expect("get_ranges");
    assert_eq!(got, want, "the store's answer");

    let after = rig.cache.stats();
    let probed = u64::from(!size_known);
    assert_eq!(rig.store.gets() - gets, 1 + probed, "{after:?}");
    assert_eq!(after.bypass_reads - before.bypass_reads, 1, "{after:?}");
    assert_read_bytes(&before, &after, 0, 1_010, 1_010);
}

#[tokio::test]
async fn ranges_past_the_end_count_the_store_answer_once_size_unknown() {
    ranges_past_the_end_count_the_store_answer_once(false).await;
}

#[tokio::test]
async fn ranges_past_the_end_count_the_store_answer_once_size_known() {
    ranges_past_the_end_count_the_store_answer_once(true).await;
}

/// A stream whose object's blocks are evicted after its first chunk reads
/// the rest from the store: the first chunk is warm, the rest cold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_evicted_after_its_first_chunk_reads_the_rest_cold() {
    let tuning = Tuning {
        block_bytes: MIB,
        max_get_bytes: MIB,
        ..Tuning::default()
    };
    let rig = Rig::new(4 * MIB, tuning, Duration::ZERO).await;
    let p = Path::from(PATH);
    rig.seed(0..4 * MIB).await;
    let before = rig.cache.stats();

    let mut stream = rig.cached.get(&p).await.expect("get").into_stream();
    let mut got = BytesMut::new();
    got.extend_from_slice(&stream.next().await.expect("first chunk").expect("bytes"));
    assert_eq!(got.len() as u64, MIB, "the first chunk is one block");
    let removed = rig
        .cache
        .evict_unreferenced("s3://bucket/", &Path::from("d"), |_| false)
        .await;
    assert_eq!(removed, 4 * MIB, "the streamed object's blocks are removed");
    while let Some(part) = stream.next().await {
        got.extend_from_slice(&part.expect("rest"));
    }
    assert_same(&got.freeze(), &rig.object, "the whole object");

    let after = rig.cache.stats();
    assert_eq!(
        after.bypass_reads - before.bypass_reads,
        3,
        "the last 3 chunks read the store: {after:?}"
    );
    assert_read_bytes(&before, &after, MIB, 3 * MIB, 4 * MIB);
}

/// A suffix read of an object of unknown size: passed to the store, whose
/// body arrives in 1,000-byte chunks shaped by `fail_after`.
async fn chunked_suffix_read(rig: &Rig, fail_after: Option<usize>) -> object_store::GetResult {
    *rig.store.body.lock() = Some(BodyShape {
        chunk: 1_000,
        fail_after,
    });
    rig.cached
        .get_opts(
            &Path::from(PATH),
            GetOptions {
                range: Some(GetRange::Suffix(5_000)),
                ..GetOptions::default()
            },
        )
        .await
        .expect("suffix read")
}

/// A passed read's body that fails after its first chunk counts only the
/// chunk it yielded.
#[tokio::test]
async fn passed_stream_that_fails_counts_only_the_chunks_yielded() {
    let rig = Rig::plain(2 * MIB).await;
    let before = rig.cache.stats();

    let mut body = chunked_suffix_read(&rig, Some(1)).await.into_stream();
    let first = body.next().await.expect("a chunk").expect("first chunk");
    assert_same(
        &first,
        &slice(&rig.object, 2 * MIB - 5_000..2 * MIB - 4_000),
        "chunk",
    );
    body.next()
        .await
        .expect("an item")
        .expect_err("the body fails after its first chunk");

    assert_read_bytes(&before, &rig.cache.stats(), 0, 1_000, 1_000);
}

/// A passed read's body dropped after one chunk counts only that chunk.
#[tokio::test]
async fn passed_stream_dropped_early_counts_only_the_chunks_yielded() {
    let rig = Rig::plain(2 * MIB).await;
    let before = rig.cache.stats();

    let mut body = chunked_suffix_read(&rig, None).await.into_stream();
    body.next().await.expect("a chunk").expect("first chunk");
    drop(body);

    assert_read_bytes(&before, &rig.cache.stats(), 0, 1_000, 1_000);
}

/// A passed read's chunked body read to its end counts every byte.
#[tokio::test]
async fn passed_stream_read_to_the_end_counts_every_byte() {
    let rig = Rig::plain(2 * MIB).await;
    let before = rig.cache.stats();

    let got = chunked_suffix_read(&rig, None)
        .await
        .bytes()
        .await
        .expect("bytes");
    assert_same(
        &got,
        &slice(&rig.object, 2 * MIB - 5_000..2 * MIB),
        "suffix",
    );

    assert_read_bytes(&before, &rig.cache.stats(), 0, 5_000, 5_000);
}

/// A passed read of a local file store returns a file, which the caller
/// reads unobserved: it counts the range the store reports.
#[tokio::test]
async fn passed_file_body_counts_the_reported_range() {
    let files = tempfile::tempdir().expect("tempdir");
    let local = Arc::new(
        object_store::local::LocalFileSystem::new_with_prefix(files.path()).expect("local"),
    );
    let object = data(43, 2 * MIB);
    local
        .put(&Path::from(PATH), PutPayload::from_bytes(object.clone()))
        .await
        .expect("put");
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "file:///",
        Arc::clone(&local) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let before = cache.stats();

    let got = cached
        .get_opts(
            &Path::from(PATH),
            GetOptions {
                range: Some(GetRange::Suffix(5_000)),
                ..GetOptions::default()
            },
        )
        .await
        .expect("suffix read");
    assert!(
        matches!(got.payload, object_store::GetResultPayload::File(..)),
        "a local file store answers with a file"
    );
    let got = got.bytes().await.expect("bytes");
    assert_same(&got, &slice(&object, 2 * MIB - 5_000..2 * MIB), "suffix");

    let after = cache.stats();
    assert_eq!(after.bypass_reads - before.bypass_reads, 1, "{after:?}");
    assert_read_bytes(&before, &after, 0, 5_000, 5_000);
}
