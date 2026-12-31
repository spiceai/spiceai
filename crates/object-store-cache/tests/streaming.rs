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

//! Reads through the cache stream one GET-sized chunk at a time and never hand out
//! bytes of two versions of an object.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use object_store_cache::NodeCache;
use object_store_cache::testing::{self, BlockStore, SlabStore, Tuning};

use crate::support::{FaultStore, MIB, TestStore, all_paths, config, data, put, to_usize};

const SIZE: u64 = 4 * MIB;

/// A query already read the short tail. Only the missing 10 MiB count as
/// prefetched, in two GETs, with no reclaim for the next file.
#[tokio::test]
async fn prefetch_fills_missing_chunks_below_the_low_watermark() {
    let dir = tempfile::tempdir().expect("directory");
    let mut budget = config(dir.path());
    budget.budget_bytes = 12 * MIB;
    let cache = NodeCache::open(budget).await.expect("open");
    let store = Arc::new(TestStore::default());
    let cached = wrap(&cache, &store);
    let path = Path::from("a.vortex");
    let size = 10 * MIB + 17;
    let bytes = data(11, size);
    put(&store, path.as_ref(), &bytes).await;
    let tail = cached
        .get_range(&path, size - 17..size)
        .await
        .expect("tail");
    assert_eq!(tail, bytes.slice(to_usize(size - 17)..));
    cache.wait_idle().await;
    assert_eq!(store.gets(), 1);
    cache
        .prefetch("s3://bucket/", cached.as_ref(), &path, size, None)
        .await
        .expect("fill");
    assert_eq!(cache.stats().prefetched_files, 1);
    assert_eq!(cache.stats().prefetched_bytes, 10 * MIB);
    assert_eq!(store.gets(), 3);
    let next = Path::from("b.vortex");
    put(&store, next.as_ref(), &data(12, MIB)).await;
    cache
        .prefetch("s3://bucket/", cached.as_ref(), &next, MIB, None)
        .await
        .expect("skip");
    assert_eq!(cache.stats().prefetched_files, 1);
    assert_eq!(cache.stats().prefetched_bytes, 10 * MIB);
    assert_eq!(store.gets(), 3);
    assert_eq!(cache.stats().evicted_bytes_size, 0);
    store.fail.store(true, Ordering::SeqCst);
    assert_eq!(drain(&cached, &path).await, (bytes, false));
}

#[tokio::test]
async fn prefetch_stops_on_a_changed_object_and_counts_only_the_first_chunk() {
    let dir = tempfile::tempdir().expect("directory");
    let cache = open(dir.path()).await;
    let store = Arc::new(TestStore::default());
    let cached = wrap(&cache, &store);
    let path = Path::from("a.vortex");
    put(&store, path.as_ref(), &data(1, SIZE)).await;
    let replacement = data(2, SIZE);
    *store.swap_before_get.lock() = Some((2, path.clone(), replacement.clone()));
    let error = cache
        .prefetch("s3://bucket/", cached.as_ref(), &path, SIZE, None)
        .await
        .expect_err("second chunk must match the first");
    assert!(
        matches!(error, object_store::Error::Precondition { .. }),
        "{error}"
    );
    assert_eq!(cache.stats().prefetched_files, 0);
    assert_eq!(cache.stats().prefetched_bytes, MIB);
    assert_eq!(drain(&cached, &path).await, (replacement, false));
}

/// One block per GET and one GET at a time: every chunk is one GET, so
/// each chunk boundary is a point where the object can change.
async fn open(dir: &std::path::Path) -> Arc<NodeCache> {
    testing::open_with(
        config(dir),
        Tuning {
            block_bytes: MIB,
            max_get_bytes: MIB,
            gets_in_flight: 1,
            ..Tuning::default()
        },
    )
    .await
    .expect("open cache")
}

fn wrap(cache: &Arc<NodeCache>, store: &Arc<TestStore>) -> Arc<dyn ObjectStore> {
    cache.wrap(
        "s3://bucket/",
        Arc::clone(store) as Arc<dyn ObjectStore>,
        all_paths(),
    )
}

/// The bytes a streamed read handed out, and whether it ended with an error.
async fn drain(cached: &Arc<dyn ObjectStore>, p: &Path) -> (Bytes, bool) {
    drain_stream(cached.get(p).await.expect("get").into_stream()).await
}

/// The rest of `stream`, and whether it ended with an error.
async fn drain_stream(
    mut stream: BoxStream<'static, object_store::Result<Bytes>>,
) -> (Bytes, bool) {
    let mut got = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(chunk) => got.extend_from_slice(&chunk),
            Err(_) => return (got.freeze(), true),
        }
    }
    (got.freeze(), false)
}

/// Appends the next `n` items of `stream` to `got`.
async fn take(
    stream: &mut BoxStream<'static, object_store::Result<Bytes>>,
    got: &mut BytesMut,
    n: usize,
) {
    for _ in 0..n {
        let item = stream.next().await.expect("an item").expect("bytes");
        got.extend_from_slice(&item);
    }
}

/// True when `got` is all of `a`, all of `b`, or, for a read that ended with
/// an error, a prefix of one of them: never bytes of both.
fn one_version(got: &Bytes, failed: bool, a: &Bytes, b: &Bytes) -> bool {
    let whole = |v: &Bytes| got == v;
    let prefix = |v: &Bytes| failed && v.starts_with(got);
    whole(a) || whole(b) || prefix(a) || prefix(b)
}

/// A caller that takes two chunks under the default read-ahead and drops
/// the stream: the store sees the first chunk's GET and at most
/// `gets_in_flight` read-ahead GETs, and none after the drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_stream_stops_fetching() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let tuning = Tuning::default();
    let ahead = tuning.gets_in_flight as u64;
    let chunk = tuning.max_get_bytes;
    let blocks_per_chunk = usize::try_from(chunk / tuning.block_bytes).expect("blocks");
    // Twice as many chunks as the first two plus the read-ahead window.
    let size = 2 * (2 + ahead) * chunk;
    let a = data(1, size);
    put(&store, p.as_ref(), &a).await;
    let cache = testing::open_with(config(tmp.path()), tuning)
        .await
        .expect("open cache");
    let cached = wrap(&cache, &store);
    let mut stream = cached.get(&p).await.expect("get").into_stream();
    let mut got = BytesMut::new();
    take(&mut stream, &mut got, 2 * blocks_per_chunk).await;
    assert_eq!(got.freeze(), a.slice(..to_usize(2 * chunk)));
    drop(stream);
    tokio::time::sleep(Duration::from_millis(100)).await;
    cache.wait_idle().await;
    let (gets, fetched) = (store.gets(), cache.stats().fetched_bytes_query);
    assert!(
        (2..=1 + ahead).contains(&gets),
        "{gets} GETs: the first chunk and at most {ahead} read ahead"
    );
    assert!(
        fetched <= (1 + ahead) * chunk,
        "{fetched} bytes fetched, more than {} chunks of {chunk}",
        1 + ahead
    );
    // Past one shared wait, when any part a dropped read left would give up.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    cache.wait_idle().await;
    assert_eq!(store.gets(), gets, "no GET after the stream was dropped");
    assert_eq!(cache.stats().fetched_bytes_query, fetched);
    // The path is free: an overwrite through the wrapper completes and is
    // served.
    let b = data(2, SIZE);
    cached
        .put(&p, PutPayload::from_bytes(b.clone()))
        .await
        .expect("overwrite");
    assert_eq!(drain(&cached, &p).await, (b, false));
}

/// An upload of the path through the wrapper that starts while a read
/// streams ends the read with an error; it never hands out bytes of both
/// versions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_during_a_streamed_read_never_mixes_versions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let (a, b) = (data(3, SIZE), data(4, SIZE));
    put(&store, p.as_ref(), &a).await;
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let mut stream = cached.get(&p).await.expect("get").into_stream();
    let mut got = BytesMut::new();
    got.extend_from_slice(&stream.next().await.expect("chunk").expect("chunk"));
    cached
        .put(&p, PutPayload::from_bytes(b.clone()))
        .await
        .expect("overwrite");
    let mut failed = false;
    while let Some(chunk) = stream.next().await {
        let Ok(chunk) = chunk else {
            failed = true;
            break;
        };
        got.extend_from_slice(&chunk);
    }
    let got = got.freeze();
    assert!(
        one_version(&got, failed, &a, &b),
        "{} bytes, failed: {failed}: not one version",
        got.len()
    );
    assert!(failed, "the read stops once the object changed");
    assert_eq!(drain(&cached, &p).await, (b, false), "the next read");
}

/// A same-size overwrite behind the wrapper's back, between two GETs of
/// one streamed read, never yields bytes of both versions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_size_overwrite_between_two_gets_never_mixes_versions() {
    let (a, b) = (data(5, SIZE), data(6, SIZE));
    // The second GET of the read finds version B.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let p = Path::from("t/a.vortex");
        put(&store, p.as_ref(), &a).await;
        *store.swap_before_get.lock() = Some((2, p.clone(), b.clone()));
        let cache = open(tmp.path()).await;
        let cached = wrap(&cache, &store);
        let (got, failed) = drain(&cached, &p).await;
        assert!(
            one_version(&got, failed, &a, &b),
            "get_opts: {} bytes, failed: {failed}: not one version",
            got.len()
        );
        cache.wait_idle().await;
        assert!(
            drain(&cached, &p).await == (b.clone(), false),
            "the next read is all version B"
        );
    }
}

/// The same for `get_ranges`: two ranges fetched by separate GETs are of
/// one version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_size_overwrite_between_two_ranges_never_mixes_versions() {
    let (a, b) = (data(5, SIZE), data(6, SIZE));
    // Two ranges, each its own GET; the second finds version B.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let p = Path::from("t/a.vortex");
        put(&store, p.as_ref(), &a).await;
        let cache = open(tmp.path()).await;
        let cached = wrap(&cache, &store);
        // Sized by a HEAD first, as a reader that listed the table would be.
        cached.head(&p).await.expect("head");
        *store.swap_before_get.lock() = Some((2, p.clone(), b.clone()));
        let got = cached
            .get_ranges(&p, &[0..MIB, 2 * MIB..3 * MIB])
            .await
            .expect("ranges");
        let from = |v: &Bytes| vec![v.slice(..1 << 20), v.slice(2 << 20..3 << 20)];
        assert!(
            got == from(&a) || got == from(&b),
            "get_ranges: the ranges are of different versions"
        );
    }
}

/// Default read-ahead, one block per GET: a stream of [`LONG`] bytes has
/// more chunks than its read-ahead window past the second one.
fn read_ahead() -> Tuning {
    Tuning {
        block_bytes: MIB,
        max_get_bytes: MIB,
        ..Tuning::default()
    }
}

const LONG: u64 = 24 * MIB;

/// What happens to the cache while a stream of a file that does not change
/// is past its first chunk.
#[derive(Debug, Clone, Copy)]
enum Invalidation {
    /// A reconcile whose snapshot does not keep the streamed file.
    ReconcileThis,
    /// A delete of another file through the wrapper whose eviction fails,
    /// turning the namespace off.
    DeleteOtherFailing,
    /// A reconcile of another file whose eviction fails, turning the
    /// namespace off.
    ReconcileOtherFailing,
}

/// Streams a warm `LONG` file, invalidates the cache after the second chunk
/// with read-ahead in flight, and checks the stream hands out every byte of
/// the file and ends cleanly.
async fn stream_across(invalidation: Invalidation) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let (p, other) = (Path::from("t/a.vortex"), Path::from("t/b.vortex"));
    let (a, b) = (data(7, LONG), data(8, 2 * MIB));
    put(&store, p.as_ref(), &a).await;
    put(&store, other.as_ref(), &b).await;
    let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
    let faults = Arc::new(FaultStore::new(slabs));
    let cache = testing::with_block_store(
        config(tmp.path()),
        read_ahead(),
        Arc::clone(&faults) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = wrap(&cache, &store);
    assert_eq!(drain(&cached, &p).await, (a.clone(), false), "warm-up");
    assert_eq!(drain(&cached, &other).await, (b, false), "warm-up");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 26, "both files resident");

    let mut stream = cached.get(&p).await.expect("get").into_stream();
    let mut got = BytesMut::new();
    take(&mut stream, &mut got, 2).await;
    let gets = store.gets();
    match invalidation {
        Invalidation::ReconcileThis => {
            let removed = cache
                .evict_unreferenced("s3://bucket/", &Path::from("t"), |f| f == &other)
                .await;
            assert_eq!(removed, LONG, "the streamed file's blocks are removed");
        }
        Invalidation::DeleteOtherFailing => {
            faults.fail_remove.store(true, Ordering::SeqCst);
            cached.delete(&other).await.expect("delete forwarded");
            assert_eq!(cache.disabled().len(), 1, "the namespace is off");
        }
        Invalidation::ReconcileOtherFailing => {
            faults.fail_remove.store(true, Ordering::SeqCst);
            cache
                .evict_unreferenced("s3://bucket/", &Path::from("t"), |f| f == &p)
                .await;
            assert_eq!(cache.disabled().len(), 1, "the namespace is off");
        }
    }
    let (rest, failed) = drain_stream(stream).await;
    got.extend_from_slice(&rest);
    assert!(
        !failed,
        "{invalidation:?}: the stream of an unchanged file ended with an error after {} bytes",
        got.len()
    );
    assert_eq!(got.freeze(), a, "{invalidation:?}: every byte of the file");
    // Chunks past the read-ahead window could only come from the store.
    let fetched = store.gets() - gets;
    assert!(
        (7..=22).contains(&fetched),
        "{invalidation:?}: {fetched} GETs for the rest of the stream"
    );
    cache.wait_idle().await;
    if matches!(invalidation, Invalidation::ReconcileThis) {
        assert_eq!(
            cache.stats().entries,
            2,
            "no fill of the stream lands after the eviction"
        );
    }
}

/// A reconcile that evicts the file a stream reads, while it is past its
/// first chunk, leaves the stream to finish from the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconcile_during_a_streamed_read_serves_every_byte() {
    stream_across(Invalidation::ReconcileThis).await;
}

/// The cache turning itself off for the namespace mid-stream, after a delete
/// of another file failed its eviction, leaves the stream to finish from
/// the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespace_off_during_a_streamed_read_serves_every_byte() {
    stream_across(Invalidation::DeleteOtherFailing).await;
}

/// The same when a reconcile of another file failed its eviction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_reconcile_during_a_streamed_read_serves_every_byte() {
    stream_across(Invalidation::ReconcileOtherFailing).await;
}

/// A delete of the streamed file through the wrapper, with read-ahead in
/// flight, ends the stream with an error after a prefix of the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_during_a_streamed_read_ends_it() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let a = data(9, LONG);
    put(&store, p.as_ref(), &a).await;
    let cache = testing::open_with(config(tmp.path()), read_ahead())
        .await
        .expect("open cache");
    let cached = wrap(&cache, &store);
    let mut stream = cached.get(&p).await.expect("get").into_stream();
    let mut got = BytesMut::new();
    take(&mut stream, &mut got, 2).await;
    cached.delete(&p).await.expect("delete");
    let (rest, failed) = drain_stream(stream).await;
    got.extend_from_slice(&rest);
    assert!(failed, "the stream ends once the file is deleted");
    assert!(
        a.starts_with(&got) && (got.len() as u64) < LONG,
        "{} bytes: a strict prefix of the file",
        got.len()
    );
}

/// A consumer that stops polling a stream holds no claim on the blocks its
/// read-ahead covers: another read of one of them is served from the cache
/// at once, not after a shared wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paused_stream_holds_no_block_claims() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let a = data(10, 8 * MIB);
    put(&store, p.as_ref(), &a).await;
    let cache = testing::open_with(config(tmp.path()), read_ahead())
        .await
        .expect("open cache");
    let cached = wrap(&cache, &store);
    assert_eq!(drain(&cached, &p).await, (a.clone(), false), "warm-up");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 8);

    let mut stream = cached.get(&p).await.expect("get").into_stream();
    let mut got = BytesMut::new();
    // The first chunk, then one read ahead: the rest are in flight.
    take(&mut stream, &mut got, 2).await;
    // The consumer pauses; its read-ahead claimed blocks 2..8.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (before, gets) = (cache.stats(), store.gets());
    let started = std::time::Instant::now();
    let other = cached
        .get_range(&p, 5 * MIB..6 * MIB)
        .await
        .expect("other read");
    let took = started.elapsed();
    assert_eq!(other, a.slice(to_usize(5 * MIB)..to_usize(6 * MIB)));
    let after = cache.stats();
    assert_eq!(
        after.shared_wait_timeouts - before.shared_wait_timeouts,
        0,
        "the other read waited out a claim of the paused stream ({took:?})"
    );
    assert_eq!(store.gets(), gets, "served from the cache");
    assert!(
        took < Duration::from_millis(500),
        "the other read took {took:?}"
    );
    let (rest, failed) = drain_stream(stream).await;
    got.extend_from_slice(&rest);
    assert_eq!((got.freeze(), failed), (a, false), "the stream resumes");
}

/// `get_ranges` of the one range `r`.
async fn one_range(
    cached: &Arc<dyn ObjectStore>,
    p: &Path,
    r: std::ops::Range<u64>,
) -> object_store::Result<Vec<Bytes>> {
    cached.get_ranges(p, std::slice::from_ref(&r)).await
}

/// Slices `[from, to)` MiB of each version, for comparing `get_ranges`
/// results.
fn mib(v: &Bytes, from: u64, to: u64) -> Bytes {
    v.slice(to_usize(from * MIB)..to_usize(to * MIB))
}

/// A read that finds the object rewritten behind the wrapper's back with
/// the same size evicts what the cache held of it: a later read of a range
/// whose blocks were resident returns the new bytes, never the old ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn detected_same_size_rewrite_evicts_resident_blocks() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let (a, b) = (data(11, SIZE), data(12, SIZE));
    put(&store, p.as_ref(), &a).await;
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    // Sized by a HEAD, so every GET is pinned to version A.
    cached.head(&p).await.expect("head");
    assert_eq!(
        cached.get_range(&p, 0..MIB).await.expect("block 0"),
        mib(&a, 0, 1)
    );
    cache.wait_idle().await;
    put(&store, p.as_ref(), &b).await;
    // Block 1 is not resident: its pinned GET finds version B.
    assert_eq!(
        cached.get_range(&p, MIB..2 * MIB).await.expect("block 1"),
        mib(&b, 1, 2)
    );
    cache.wait_idle().await;
    assert_eq!(
        cached.get_range(&p, 0..MIB).await.expect("block 0 again"),
        mib(&b, 0, 1),
        "get_opts served block 0 from version A's resident block"
    );
    assert_eq!(
        one_range(&cached, &p, 0..MIB)
            .await
            .expect("block 0 by get_ranges"),
        vec![mib(&b, 0, 1)],
        "get_ranges served block 0 from version A's resident block"
    );
}

/// The same when the rewrite changed the object's size: the resident blocks
/// hold the old size, so they are evicted and never served for the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn detected_size_change_evicts_resident_blocks() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let (a, b) = (data(13, SIZE), data(14, SIZE + MIB));
    put(&store, p.as_ref(), &a).await;
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    assert_eq!(
        one_range(&cached, &p, 0..MIB).await.expect("block 0"),
        vec![mib(&a, 0, 1)]
    );
    cache.wait_idle().await;
    put(&store, p.as_ref(), &b).await;
    assert_eq!(
        one_range(&cached, &p, MIB..2 * MIB).await.expect("block 1"),
        vec![mib(&b, 1, 2)]
    );
    cache.wait_idle().await;
    assert_eq!(
        one_range(&cached, &p, 0..MIB).await.expect("block 0 again"),
        vec![mib(&b, 0, 1)],
        "block 0 served from version A's resident block"
    );
    assert_eq!(
        cached.head(&p).await.expect("head").size,
        SIZE + MIB,
        "the new size"
    );
}

/// A cold object (no HEAD, so no e-tag to pin to) read by one `get_ranges`
/// range of several GETs, rewritten behind the wrapper's back between them:
/// the range is one version, and nothing of version A stays resident.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_range_of_several_gets_never_mixes_versions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let (a, b) = (data(15, SIZE), data(16, SIZE));
    put(&store, p.as_ref(), &a).await;
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    // One block per GET: the range takes four GETs; the second finds B.
    *store.swap_before_get.lock() = Some((2, p.clone(), b.clone()));
    let got = one_range(&cached, &p, 0..SIZE).await;
    match &got {
        Ok(got) => assert!(
            got == &vec![a.clone()] || got == &vec![b.clone()],
            "the range mixes versions A and B"
        ),
        Err(e) => eprintln!("the range failed: {e}"),
    }
    cache.wait_idle().await;
    assert_eq!(
        one_range(&cached, &p, 0..SIZE).await.expect("again"),
        vec![b.clone()],
        "the next read is all version B"
    );
}

/// The same split by a resident block: the range needs two GETs either side
/// of it, and the second finds B.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_range_split_by_a_resident_block_never_mixes_versions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let (a, b) = (data(17, SIZE), data(18, SIZE));
    put(&store, p.as_ref(), &a).await;
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    assert_eq!(
        one_range(&cached, &p, MIB..2 * MIB).await.expect("block 1"),
        vec![mib(&a, 1, 2)]
    );
    cache.wait_idle().await;
    let before = store.gets();
    *store.swap_before_get.lock() = Some((before + 2, p.clone(), b.clone()));
    let got = one_range(&cached, &p, 0..3 * MIB).await;
    match &got {
        Ok(got) => assert!(
            got == &vec![mib(&a, 0, 3)] || got == &vec![mib(&b, 0, 3)],
            "the range mixes versions A and B"
        ),
        Err(e) => eprintln!("the range failed: {e}"),
    }
    cache.wait_idle().await;
    assert_eq!(
        one_range(&cached, &p, 0..SIZE).await.expect("again"),
        vec![b.clone()],
        "the next read is all version B"
    );
}

/// After one read of a cold object, later reads are pinned
/// to the version it fetched: a rewrite behind the wrapper's back is
/// detected, never mixed with resident blocks of version A.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_read_pins_later_reads() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let (a, b) = (data(19, SIZE), data(20, SIZE));
    put(&store, p.as_ref(), &a).await;
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    assert_eq!(
        one_range(&cached, &p, 0..MIB).await.expect("block 0"),
        vec![mib(&a, 0, 1)]
    );
    cache.wait_idle().await;
    put(&store, p.as_ref(), &b).await;
    // Block 0 is resident (A), block 1 is fetched.
    let got = cached
        .get_ranges(&p, &[0..MIB, MIB..2 * MIB])
        .await
        .expect("both blocks");
    assert_eq!(
        got,
        vec![mib(&b, 0, 1), mib(&b, 1, 2)],
        "resident block 0 of A mixed with fetched block 1 of B"
    );
    cache.wait_idle().await;
    assert_eq!(
        one_range(&cached, &p, 0..MIB).await.expect("block 0 again"),
        vec![mib(&b, 0, 1)],
        "block 0 served from version A's resident block"
    );
}
