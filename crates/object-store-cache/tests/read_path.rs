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

//! The node cache's read path over an in-memory object store: results equal
//! the store's for every range shape, the store's namespace is part of the
//! key (two backends behind one URL never share blocks), HEAD and rejected
//! paths bypass, only a matching `ETag` can hit, cache errors (corrupt,
//! unwritable, deleted, failing block store) serve from the store, an
//! unreachable store still serves cached ranges and fails the rest, entry
//! writes stay off the read path, and a wait on a stalled shared fetch is
//! bounded.

use std::fmt;
use std::ops::Range;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use object_store_cache::testing::{self, BlockStore, SlabStore, Tuning};
use object_store_cache::{Cacheable, NodeCache, NodeCacheConfig, NodeCacheStats};
use tokio::sync::Notify;

use crate::support::{
    FaultStore, MIB, TestStore, ThreadGate, all_paths, assert_same, blocks_dir, config, dat_bytes,
    data, find_in_slabs, flip_byte, put, slab_dir, slab_names, slice,
};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next() % n }
    }
}

/// Copies the slab files of `tests/fixtures/previous-format`, written by the
/// previous entry (3) and index (4) formats, into `dir/slabs`: one sealed,
/// indexed slab holding block 0 of `d/old-indexed.vortex` (4096 bytes of
/// 0xA1) and one slab without an index, as a crash leaves it, holding block
/// 0 of `d/old-unindexed.vortex` (4096 bytes of 0xB2); 4096-byte blocks,
/// both objects 4096 bytes.
fn copy_previous_format(dir: &std::path::Path) {
    let from = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/previous-format/slabs");
    let to = dir.join("slabs");
    std::fs::create_dir_all(&to).expect("slab dir");
    for entry in std::fs::read_dir(&from).expect("list fixture") {
        let path = entry.expect("entry").path();
        std::fs::copy(&path, to.join(path.file_name().expect("name"))).expect("copy fixture");
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Op {
    Range(Range<u64>),
    Ranges(Vec<Range<u64>>),
    Opts(Option<GetRange>),
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    /// Returned bytes (and for `get_opts`, the reported range and size).
    Bytes(Vec<Bytes>, Option<(Range<u64>, u64)>),
    Error(String),
}

impl Outcome {
    /// Bytes a cached read of this outcome serves: all of them when the read
    /// succeeded with a non-empty answer, none otherwise.
    fn served_bytes(&self) -> u64 {
        match self {
            Outcome::Bytes(parts, _) if parts.iter().all(|p| !p.is_empty()) => {
                parts.iter().map(|p| p.len() as u64).sum()
            }
            _ => 0,
        }
    }

    /// Bytes the read returned: none when it failed.
    fn returned_bytes(&self) -> u64 {
        match self {
            Outcome::Bytes(parts, _) => parts.iter().map(|p| p.len() as u64).sum(),
            Outcome::Error(_) => 0,
        }
    }
}

/// The read bytes counted between `before` and `after`, for a read that
/// returned `want`: warm and cold together are every byte it returned, and
/// none is cold when `warm_only`, unless the read was passed to the store.
/// True when the read was passed to the store and returned bytes.
fn check_read_bytes(
    before: &NodeCacheStats,
    after: &NodeCacheStats,
    want: &Outcome,
    warm_only: bool,
    what: &str,
) -> bool {
    let warm = after.warm_read_bytes - before.warm_read_bytes;
    let cold = after.cold_read_bytes - before.cold_read_bytes;
    assert_eq!(
        warm + cold,
        want.returned_bytes(),
        "{what}: every returned byte is counted once"
    );
    let passed = after.bypass_reads > before.bypass_reads;
    if warm_only && !passed {
        assert_eq!(cold, 0, "{what}: a resident read is warm");
    }
    passed && want.returned_bytes() > 0
}

async fn run_op(store: &dyn ObjectStore, path: &Path, op: &Op) -> Outcome {
    match op {
        Op::Range(r) => match store.get_range(path, r.clone()).await {
            Ok(b) => Outcome::Bytes(vec![b], None),
            Err(e) => Outcome::Error(e.to_string()),
        },
        Op::Ranges(rs) => match store.get_ranges(path, rs).await {
            Ok(v) => Outcome::Bytes(v, None),
            Err(e) => Outcome::Error(e.to_string()),
        },
        Op::Opts(range) => {
            let options = GetOptions {
                range: range.clone(),
                ..GetOptions::default()
            };
            match store.get_opts(path, options).await {
                Ok(r) => {
                    let meta = (r.range.clone(), r.meta.size);
                    match r.bytes().await {
                        Ok(b) => Outcome::Bytes(vec![b], Some(meta)),
                        Err(e) => Outcome::Error(e.to_string()),
                    }
                }
                Err(e) => Outcome::Error(e.to_string()),
            }
        }
    }
}

fn random_range(rng: &mut Rng, size: u64) -> Range<u64> {
    // Starts anywhere in 0..=size (start == size is an invalid range), lengths
    // up to 3 MiB, some running past the end of the object.
    let start = rng.below(size + 1);
    let len = 1 + rng.below(3 * MIB);
    start..start + len
}

fn random_op(rng: &mut Rng, size: u64) -> Op {
    match rng.below(6) {
        0 => Op::Range(random_range(rng, size)),
        1 => Op::Ranges(
            (0..=rng.below(4))
                .map(|_| random_range(rng, size))
                .collect(),
        ),
        2 => Op::Opts(Some(GetRange::Bounded(random_range(rng, size)))),
        3 => Op::Opts(Some(GetRange::Offset(rng.below(size + 1)))),
        4 => Op::Opts(Some(GetRange::Suffix(rng.below(size + 2)))),
        _ => Op::Opts(None),
    }
}

/// The store reads `op` costs once every block it reads is resident, given
/// the store's answer `want` for an object of `size` bytes. A read with no
/// bytes to serve, and `get_ranges` with a range past the end, reach the
/// store. An empty object never has a resident block, so its size is never
/// known: a read that needs the size first sends a GET to learn it, finds
/// nothing to serve, and then reaches the store.
fn store_reads(op: &Op, size: u64, want: &Outcome) -> u64 {
    let past_end = matches!(op, Op::Ranges(rs) if rs.iter().any(|r| r.end > size));
    let passed = u64::from(want.served_bytes() == 0 || past_end);
    let probed = size == 0
        && match op {
            Op::Range(r) | Op::Opts(Some(GetRange::Bounded(r))) => r.start < r.end,
            Op::Ranges(rs) => rs.first().is_some_and(|r| r.start < r.end),
            Op::Opts(Some(GetRange::Suffix(_))) => false,
            Op::Opts(Some(GetRange::Offset(_)) | None) => true,
        };
    passed + u64::from(probed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ranges_match_inner_store() {
    let seed: u64 = std::env::var("OSC_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x05EE_D0B1);
    eprintln!("ranges_match_inner_store seed={seed} (rerun with OSC_SEED={seed})");
    // Mix the seed so nearby seeds give unrelated sequences (xorshift needs a
    // non-zero state).
    let mut rng = Rng((seed ^ 0x9E37_79B9_7F4A_7C15).wrapping_mul(0xBF58_476D_1CE4_E5B9) | 1);

    // Two stores with the same paths and sizes but different bytes: a key
    // without the store URL would serve one store's bytes for the other.
    let stores = [
        Arc::new(TestStore::default()),
        Arc::new(TestStore::default()),
    ];
    let mut objects = Vec::new();
    for i in 0..10u64 {
        let size = match i {
            0 => 0,
            1 => 1,
            2 => 2 * MIB,
            3 => 9 * MIB,
            _ => rng.below(9 * MIB + 1),
        };
        let path = format!("tables/t/data/obj-{i}.vortex");
        for (s, store) in stores.iter().enumerate() {
            put(store, &path, &data(seed ^ (i << 8) ^ s as u64, size)).await;
        }
        objects.push((Path::from(path), size));
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let options = Tuning {
        write_queue: 4096,
        ..Tuning::default()
    };
    let cache = testing::open_with(config(tmp.path()), options)
        .await
        .expect("open");
    let cached: Vec<Arc<dyn ObjectStore>> = vec![
        cache.wrap(
            "s3://bucket-a/",
            Arc::clone(&stores[0]) as Arc<dyn ObjectStore>,
            all_paths(),
        ),
        cache.wrap(
            "s3://bucket-b/",
            Arc::clone(&stores[1]) as Arc<dyn ObjectStore>,
            all_paths(),
        ),
    ];

    let ops: Vec<(usize, usize, Op)> = (0..2000)
        .map(|_| {
            let s = usize::try_from(rng.below(2)).expect("index");
            let o = usize::try_from(rng.below(objects.len() as u64)).expect("index");
            let op = random_op(&mut rng, objects[o].1);
            (s, o, op)
        })
        .collect();

    let mut store_reads_per_pass = 0u64;
    let mut passed_reads = 0;
    let mut before = NodeCacheStats::default();
    for pass in 0..2 {
        let gets_before: u64 = stores.iter().map(|s| s.gets()).sum();
        for (n, (s, o, op)) in ops.iter().enumerate() {
            let path = &objects[*o].0;
            let want = run_op(&stores[*s].inner, path, op).await;
            let read_before = cache.stats();
            let got = run_op(cached[*s].as_ref(), path, op).await;
            assert!(
                got == want,
                "seed {seed} pass {pass} op {n}: store {s} {path} (size {}) {op:?}: cached {} vs store {}",
                objects[*o].1,
                summarize(&got),
                summarize(&want)
            );
            // The second pass finds every block resident.
            passed_reads += usize::from(check_read_bytes(
                &read_before,
                &cache.stats(),
                &want,
                pass == 1,
                &format!("seed {seed} pass {pass} op {n}: {op:?}"),
            ));
            if pass == 0 {
                store_reads_per_pass += store_reads(op, objects[*o].1, &want);
            }
        }
        cache.wait_idle().await;
        let stats = cache.stats();
        eprintln!("pass {pass}: {stats:?}");
        assert_eq!(
            stats.dropped_bytes_total(),
            0,
            "seed {seed}: bytes were dropped"
        );
        assert_eq!(
            (stats.read_errors, stats.fill_errors, stats.evict_errors),
            (0, 0, 0),
            "seed {seed}: cache errors"
        );
        // One fetch and one write per block, also when the ranges of one
        // `get_ranges` call share blocks.
        assert_eq!(
            stats.fetched_bytes_query, stats.resident_bytes,
            "seed {seed}: a block was fetched twice"
        );
        assert_eq!(
            stats.fill_bytes, stats.resident_bytes,
            "seed {seed}: a block was written twice"
        );
        if pass == 1 {
            // Everything the first pass read is resident: the second pass
            // serves every non-empty answer from the cache and fetches nothing
            // to fill it; only reads that bypass reach the store.
            assert_eq!(
                stats.fetched_bytes_query, before.fetched_bytes_query,
                "seed {seed}"
            );
            assert!(stats.accesses > before.accesses, "seed {seed}");
            assert_eq!(
                stats.hits - before.hits,
                stats.accesses - before.accesses,
                "seed {seed}: every block read through the cache is a hit"
            );
            let gets_after: u64 = stores.iter().map(|s| s.gets()).sum();
            assert_eq!(
                gets_after - gets_before,
                store_reads_per_pass,
                "seed {seed}"
            );
        }
        before = stats;
    }
    assert!(before.hits > 0);
    eprintln!("seed {seed}: {passed_reads} reads passed to the store returned bytes");
    assert!(passed_reads > 0, "seed {seed}: no read passed to the store");
}

/// Every read of a cold object (no size known, so the read learns it from
/// its first GET, which may end past the object) answers as the store does,
/// and so does the same read once its blocks are resident: a fresh object
/// per op, sizes at and around block boundaries, ranges that end past the
/// object or start at its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_reads_match_inner_store() {
    let seed: u64 = std::env::var("OSC_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x0C01_D5EE);
    eprintln!("cold_reads_match_inner_store seed={seed} (rerun with OSC_SEED={seed})");
    let mut rng = Rng((seed ^ 0x9E37_79B9_7F4A_7C15).wrapping_mul(0xBF58_476D_1CE4_E5B9) | 1);
    let store = Arc::new(TestStore::default());
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let sizes = [0, 1, MIB - 1, MIB, MIB + 1, 2 * MIB, 3 * MIB - 1];
    let mut served = 0;
    let mut passed_reads = 0;
    for n in 0..400u64 {
        let size = match rng.below(2) {
            0 => sizes[usize::try_from(rng.below(sizes.len() as u64)).expect("index")],
            _ => rng.below(5 * MIB),
        };
        let path = Path::from(format!("d/cold-{n}.vortex"));
        put(&store, path.as_ref(), &data(seed ^ n, size)).await;
        let op = random_op(&mut rng, size);
        let want = run_op(&store.inner, &path, &op).await;
        for read in ["cold", "resident"] {
            let before = cache.stats();
            let got = run_op(cached.as_ref(), &path, &op).await;
            assert!(
                got == want,
                "seed {seed} op {n} ({read}): {path} (size {size}) {op:?}: cached {} vs store {}",
                summarize(&got),
                summarize(&want)
            );
            passed_reads += usize::from(check_read_bytes(
                &before,
                &cache.stats(),
                &want,
                read == "resident",
                &format!("seed {seed} op {n} ({read}): {op:?}"),
            ));
            cache.wait_idle().await;
        }
        served += want.served_bytes();
    }
    let stats = cache.stats();
    eprintln!("{stats:?}");
    assert!(
        served > 0 && stats.hits > 0,
        "seed {seed}: nothing served: {stats:?}"
    );
    eprintln!("seed {seed}: {passed_reads} reads passed to the store returned bytes");
    assert!(passed_reads > 0, "seed {seed}: no read passed to the store");
    assert_eq!(
        (stats.read_errors, stats.fill_errors, stats.evict_errors),
        (0, 0, 0),
        "seed {seed}: cache errors"
    );
}

fn summarize(o: &Outcome) -> String {
    match o {
        Outcome::Bytes(parts, meta) => format!(
            "Ok({:?} bytes, range/size {meta:?})",
            parts.iter().map(Bytes::len).collect::<Vec<_>>()
        ),
        Outcome::Error(e) => format!("Err({e})"),
    }
}

#[tokio::test]
async fn head_and_conditional_reads_bypass_except_matching_if_match() {
    let store = Arc::new(TestStore::default());
    let head_v1 = data(1, 4096);
    let head_v2 = data(2, 4096);
    put(&store, "t/head", &head_v1).await;
    let obj = data(3, 3 * MIB);
    put(&store, "t/data/a.vortex", &obj).await;

    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    // The table's head object is mutable: the predicate rejects it, as the
    // caller's allowlist of immutable kinds would.
    let cacheable: Cacheable = Arc::new(|p: &Path| p.filename() != Some("head"));
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        cacheable,
    );

    let head = Path::from("t/head");
    let got = cached
        .get(&head)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &head_v1, "head v1");
    // Same-size overwrite of the head: the next read sees the new bytes.
    put(&store, "t/head", &head_v2).await;
    let got = cached
        .get(&head)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &head_v2, "head v2");

    let a = Path::from("t/data/a.vortex");
    let wrong_tag = GetOptions {
        if_match: Some("\"not-the-etag\"".to_string()),
        ..GetOptions::default()
    };
    let before = store.gets();
    let cold = cached.get_opts(&a, wrong_tag.clone()).await;
    assert!(
        matches!(cold, Err(object_store::Error::Precondition { .. })),
        "cold if_match: {cold:?}"
    );
    assert_eq!(store.gets() - before, 1);
    let etag = store.inner.head(&a).await.expect("head").e_tag;
    let before = store.gets();
    let got = cached
        .get_opts(
            &a,
            GetOptions::new()
                .with_if_match(etag.clone())
                .with_range(Some(10..1000)),
        )
        .await
        .expect("range")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &obj.slice(10..1000), "cacheable range");
    assert_eq!(store.gets() - before, 1);
    cache.wait_idle().await;
    let etag_before_rewrite = etag.clone();

    // Only a matching ETag by itself can be answered from resident blocks.
    let not_modified = cached
        .get_opts(
            &a,
            GetOptions {
                if_none_match: etag.clone(),
                ..GetOptions::default()
            },
        )
        .await;
    assert!(
        matches!(not_modified, Err(object_store::Error::NotModified { .. })),
        "if_none_match: {not_modified:?}"
    );
    let before = store.gets();
    let precondition = cached.get_opts(&a, wrong_tag).await;
    assert!(
        matches!(precondition, Err(object_store::Error::Precondition { .. })),
        "if_match: {precondition:?}"
    );
    assert_eq!(store.gets() - before, 1);
    let before = store.gets();
    let warm = cache.stats().warm_read_bytes;
    let matching = cached
        .get_opts(
            &a,
            GetOptions {
                if_match: etag,
                range: Some(GetRange::Bounded(0..100)),
                ..GetOptions::default()
            },
        )
        .await
        .expect("if_match with the current etag")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&matching, &obj.slice(0..100), "if_match current");
    assert_eq!(store.gets() - before, 0);
    assert_eq!(cache.stats().warm_read_bytes - warm, 100);

    // A HEAD request reports the store's current metadata, not the metadata
    // the wrapper sized its blocks by: rewrite the object with the same size
    // (new etag and modification time) and HEAD it through the wrapper. A
    // same size matters: a new size would also be caught by the size check
    // on the next fetch.
    put(&store, "t/data/a.vortex", &data(4, 3 * MIB)).await;
    let via_cache = cached.head(&a).await.expect("head via cache");
    let direct = store.inner.head(&a).await.expect("head direct");
    assert_ne!(
        direct.e_tag, etag_before_rewrite,
        "the rewrite changed the etag"
    );
    assert_eq!(via_cache, direct);

    let stats = cache.stats();
    // get(head) x2, if_none_match, if_match (wrong with a record), HEAD.
    assert_eq!(stats.bypass_reads, 5, "{stats:?}");
    // Only the cacheable range was cached: one block.
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 1);

    // A missing block of the pinned file must surface the store's 412 once.
    let before = store.gets();
    let stale = cached
        .get_opts(
            &a,
            GetOptions {
                if_match: etag_before_rewrite,
                range: Some(GetRange::Bounded(MIB..MIB + 100)),
                ..GetOptions::default()
            },
        )
        .await;
    assert!(
        matches!(stale, Err(object_store::Error::Precondition { .. })),
        "stale if_match: {stale:?}"
    );
    assert_eq!(store.gets() - before, 1);
}

#[tokio::test]
async fn same_url_in_another_namespace_is_a_miss() {
    // Two backends behind the same URL (one bucket name on two endpoints)
    // hold an object at the same path with the same size but other bytes.
    // Wrapped under namespaces that name the endpoint, a read through the
    // second never serves the first's blocks.
    let url = "s3://bucket/";
    let (a, b) = (
        Arc::new(TestStore::default()),
        Arc::new(TestStore::default()),
    );
    let p = Path::from("t/same.vortex");
    let (a_bytes, b_bytes) = (data(90, 2 * MIB), data(91, 2 * MIB));
    put(&a, p.as_ref(), &a_bytes).await;
    put(&b, p.as_ref(), &b_bytes).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let through = |store: &Arc<TestStore>, endpoint: &str| {
        cache.wrap(
            &format!("{url} at {endpoint}"),
            Arc::clone(store) as Arc<dyn ObjectStore>,
            all_paths(),
        )
    };
    let (cached_a, cached_b) = (
        through(&a, "https://a.example"),
        through(&b, "https://b.example"),
    );
    let got = cached_a.get_range(&p, 0..2 * MIB).await.expect("read a");
    assert_same(&got, &a_bytes, "a");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 2);
    let got = cached_b.get_range(&p, 0..2 * MIB).await.expect("read b");
    assert_same(&got, &b_bytes, "b, after a's blocks were cached");
    assert_eq!(b.gets(), 1, "b's read was a miss");
    cache.wait_idle().await;
    assert_eq!(
        cache.stats().entries,
        4,
        "each namespace keeps its own blocks"
    );
    // Each keeps serving its own bytes from the cache.
    let (a_gets, b_gets) = (a.gets(), b.gets());
    assert_same(
        &cached_a.get_range(&p, 0..2 * MIB).await.expect("read a"),
        &a_bytes,
        "a again",
    );
    assert_same(
        &cached_b.get_range(&p, 0..2 * MIB).await.expect("read b"),
        &b_bytes,
        "b again",
    );
    assert_eq!((a.gets() - a_gets, b.gets() - b_gets), (0, 0));
}

#[tokio::test]
async fn rejected_path_is_not_cached() {
    let store = Arc::new(TestStore::default());
    let wal = data(5, 2 * MIB);
    put(&store, "x/_wal.json", &wal).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cacheable: Cacheable = Arc::new(|p: &Path| p.filename() != Some("_wal.json"));
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        cacheable,
    );
    let p = Path::from("x/_wal.json");

    let got = cached
        .get(&p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &wal, "first read");
    let got = cached.get_range(&p, 100..MIB + 100).await.expect("range");
    assert_same(
        &got,
        &wal.slice(100..usize::try_from(MIB).expect("mib") + 100),
        "second read",
    );
    cache.wait_idle().await;

    let stats = cache.stats();
    assert_eq!(stats.entries, 0, "{stats:?}");
    assert_eq!(stats.fill_bytes, 0, "{stats:?}");
    assert_eq!(stats.bypass_reads, 2, "{stats:?}");
    assert_eq!(store.gets(), 2);
    assert_eq!(store.heads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unwritable_dir_serves_from_store() {
    let store = Arc::new(TestStore::default());
    let obj = data(6, 3 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let slabs = slab_dir(&blocks_dir(tmp.path()));
    std::fs::set_permissions(&slabs, std::fs::Permissions::from_mode(0o555)).expect("chmod");

    let p = Path::from("d/a.vortex");
    for round in 1..=2u64 {
        let got = cached
            .get(&p)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("bytes");
        assert_same(&got, &obj, "read with an unwritable cache directory");
        cache.wait_idle().await;
        let stats = cache.stats();
        // Every block's entry write failed and was counted; nothing cached.
        assert_eq!(stats.fill_errors, 3 * round, "{stats:?}");
        assert_eq!(stats.entries, 0, "{stats:?}");
        assert_eq!(store.gets(), round);
    }

    // Opening a cache whose directory cannot be created is an error, not a
    // panic.
    let blocked = slabs.join("nested");
    let err = NodeCache::open(config(&blocked))
        .await
        .expect_err("open in unwritable dir");
    assert!(
        matches!(
            err,
            object_store_cache::Error::Io {
                action: "create",
                ..
            }
        ),
        "{err:?}"
    );
    std::fs::set_permissions(&slabs, std::fs::Permissions::from_mode(0o755)).expect("chmod back");
}

#[tokio::test]
async fn deleted_dir_serves_from_store() {
    let store = Arc::new(TestStore::default());
    let obj = data(7, 3 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path().join("cache");
    let cache = NodeCache::open(config(&dir)).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    std::fs::remove_dir_all(&dir).expect("delete cache dir");

    let p = Path::from("d/a.vortex");
    for round in 1..=2u64 {
        let got = cached
            .get(&p)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("bytes");
        assert_same(&got, &obj, "read with a deleted cache directory");
        cache.wait_idle().await;
        let stats = cache.stats();
        assert_eq!(stats.fill_errors, 3 * round, "{stats:?}");
        assert_eq!(stats.entries, 0, "{stats:?}");
        assert_eq!(store.gets(), round);
    }

    // A directory deleted under a warm cache: cached and new ranges still read
    // the right bytes. An 8 MiB budget makes 2 MiB slabs, one 1 MiB block
    // each, so every new block needs a new slab file in the deleted directory.
    let dir2 = tmp.path().join("warm_cache");
    let warm_config = NodeCacheConfig {
        budget_bytes: 8 * MIB,
        ..config(&dir2)
    };
    let warm_cache = testing::open_with(warm_config, Tuning::default())
        .await
        .expect("open");
    let warm_store = warm_cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let first = warm_store.get_range(&p, 0..2 * MIB).await.expect("fill");
    assert_same(&first, &obj.slice(0..2 << 20), "fill");
    warm_cache.wait_idle().await;
    let filled = warm_cache.stats();
    assert_eq!(filled.entries, 2, "{filled:?}");
    assert_eq!(
        (filled.read_errors, filled.fill_errors, filled.evict_errors),
        (0, 0, 0),
        "{filled:?}"
    );
    std::fs::remove_dir_all(&dir2).expect("delete warm cache dir");

    for round in 1..=2u64 {
        let gets_before = store.gets();
        let hits_before = warm_cache.stats().hits;
        let all = warm_store
            .get(&p)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("bytes");
        assert_same(&all, &obj, "warm cache after deletion");
        warm_cache.wait_idle().await;
        let stats = warm_cache.stats();
        // Blocks 0 and 1 are served from the open slab files; block 2 is
        // fetched once and its write, which needs a new slab file, fails.
        assert_eq!(stats.hits - hits_before, 2, "{stats:?}");
        assert_eq!(store.gets() - gets_before, 1, "round {round}");
        assert_eq!(stats.fill_errors, round, "{stats:?}");
        assert_eq!(stats.entries, 2, "{stats:?}");
        assert_eq!(stats.fill_bytes, 2 * MIB, "{stats:?}");
    }
}

#[tokio::test]
async fn failing_block_store_serves_from_store() {
    let store = Arc::new(TestStore::default());
    let obj = data(8, 3 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let slab = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slab");
    let failing = Arc::new(FaultStore::new(slab));
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning::default(),
        Arc::clone(&failing) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let p = Path::from("d/a.vortex");
    let got = cached
        .get(&p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &obj, "fill");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 3);
    assert_eq!(store.gets(), 1);

    failing.fail_gets.store(true, Ordering::SeqCst);
    let got = cached
        .get(&p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &obj, "read with failing block-store reads");
    let stats = cache.stats();
    assert_eq!(stats.read_errors, 3, "{stats:?}");
    assert_eq!(store.gets(), 2);
}

#[tokio::test]
async fn unreachable_store_serves_cached_ranges_only() {
    let store = Arc::new(TestStore::default());
    let obj = data(9, 4 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    put(&store, "d/b.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let a = Path::from("d/a.vortex");
    let warm = cached.get_range(&a, 0..2 * MIB).await.expect("fill");
    assert_same(&warm, &obj.slice(0..2 << 20), "fill");
    cache.wait_idle().await;

    store.fail.store(true, Ordering::SeqCst);
    let hit = cached
        .get_range(&a, 100..2 * MIB - 5)
        .await
        .expect("cached range");
    assert_same(
        &hit,
        &obj.slice(100..(2 << 20) - 5),
        "cached range with the store down",
    );
    let ranges = cached
        .get_ranges(&a, &[0..10, MIB..MIB + 10])
        .await
        .expect("cached ranges");
    assert_same(&ranges[0], &obj.slice(0..10), "cached ranges[0]");
    assert_same(
        &ranges[1],
        &obj.slice(1 << 20..(1 << 20) + 10),
        "cached ranges[1]",
    );

    let unreachable = |r: &object_store::Result<Bytes>| {
        matches!(
            r,
            Err(object_store::Error::Generic {
                store: "TestStore",
                ..
            })
        )
    };
    let miss = cached.get_range(&a, 3 * MIB..3 * MIB + 10).await;
    assert!(unreachable(&miss), "uncached range: {miss:?}");
    let straddle = cached.get_range(&a, 2 * MIB - 10..2 * MIB + 10).await;
    assert!(unreachable(&straddle), "half-cached range: {straddle:?}");
    let mixed = cached.get_ranges(&a, &[0..10, 3 * MIB..3 * MIB + 10]).await;
    assert!(
        matches!(
            mixed,
            Err(object_store::Error::Generic {
                store: "TestStore",
                ..
            })
        ),
        "{mixed:?}"
    );
    // An object never read in this process: its size is unknown, so the HEAD
    // fails with the store's error.
    let never = cached.get_range(&Path::from("d/b.vortex"), 0..10).await;
    assert!(unreachable(&never), "never-read object: {never:?}");
}

#[tokio::test]
async fn corrupt_block_same_length_is_refetched() {
    let store = Arc::new(TestStore::default());
    let obj = data(10, 3 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let p = Path::from("d/a.vortex");
    let got = cached
        .get(&p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &obj, "fill");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 3);
    assert_eq!(store.gets(), 1);

    // Flip one byte inside block 1's data, in place: same length.
    let block1 = &obj[1 << 20..(1 << 20) + 64];
    let (slab, at) = find_in_slabs(&blocks_dir(tmp.path()), block1);
    flip_byte(&slab, at + 777, 0x5A);

    let got = cached
        .get(&p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &obj, "read after corruption");
    let stats = cache.stats();
    assert_eq!(stats.read_errors, 1, "{stats:?}");
    assert_eq!(store.gets(), 2, "the corrupt block is fetched again");

    // The block was rewritten: the next read is all hits.
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 3);
    let hits_before = cache.stats().hits;
    let got = cached
        .get(&p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &obj, "read after refetch");
    assert_eq!(store.gets(), 2);
    assert_eq!(cache.stats().hits - hits_before, 3);
}

#[tokio::test]
async fn corrupt_requested_chunk_is_dropped_and_refetched() {
    const CHUNK: u64 = 64 << 10;
    let store = Arc::new(TestStore::default());
    let obj = data(0x00C0_FFEE, MIB);
    put(&store, "d/chunk.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let path = Path::from("d/chunk.vortex");
    let filled = cached.get_range(&path, 0..MIB).await.expect("fill");
    assert_same(&filled, &obj, "fill bytes");
    cache.wait_idle().await;
    assert_eq!(store.gets(), 1);

    let (slab, data_at) = find_in_slabs(&blocks_dir(tmp.path()), &obj[..64]);
    let corrupt_at = 5 * CHUNK + 123;
    flip_byte(&slab, data_at + corrupt_at, 0x80);

    let range = 5 * CHUNK + 100..5 * CHUNK + 16_484;
    let got = cached.get_range(&path, range.clone()).await.expect("read");
    let expected = usize::try_from(range.start).expect("range start")
        ..usize::try_from(range.end).expect("range end");
    assert_same(&got, &obj.slice(expected), "read after chunk corruption");
    let stats = cache.stats();
    assert_eq!(stats.read_errors, 1, "{stats:?}");
    assert_eq!(stats.evicted_bytes_corrupt, MIB, "{stats:?}");
    assert_eq!(store.gets(), 2, "corrupt chunk did not fall back");
}

#[tokio::test]
async fn old_format_directory_is_quarantined_and_refilled() {
    // The store holds other bytes under the fixture's paths, so a block of
    // the previous format that was served would show.
    let store = Arc::new(TestStore::default());
    let paths = ["d/old-indexed.vortex", "d/old-unindexed.vortex"];
    let objects: Vec<Bytes> = (0..2).map(|i| data(0x0D1D_F04D + i, 4096)).collect();
    for (p, obj) in paths.iter().zip(&objects) {
        put(&store, p, obj).await;
    }
    let tmp = tempfile::tempdir().expect("tempdir");
    copy_previous_format(&blocks_dir(tmp.path()));

    let tuning = Tuning {
        block_bytes: 4096,
        ..Tuning::default()
    };
    let cache = testing::open_with(config(tmp.path()), tuning)
        .await
        .expect("open cache");
    let stats = cache.stats();
    assert_eq!(stats.slabs_at_open, 2, "{stats:?}");
    assert_eq!(stats.quarantined_slabs, 2, "{stats:?}");
    assert_eq!(stats.entries, 0, "old entries were listed: {stats:?}");
    assert_eq!(
        slab_names(&blocks_dir(tmp.path())),
        Vec::<String>::new(),
        "the old slabs' files"
    );
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    for (i, (p, obj)) in paths.iter().zip(&objects).enumerate() {
        let path = Path::from(*p);
        let got = cached.get_range(&path, 7..4000).await.expect("refill");
        assert_same(&got, &obj.slice(7..4000), "refilled bytes");
        assert_eq!(store.gets(), i as u64 + 1, "{p}: an old entry was served");
    }
    cache.wait_idle().await;
    let hits = cache.stats().hits;
    for (p, obj) in paths.iter().zip(&objects) {
        let got = cached
            .get_range(&Path::from(*p), 7..4000)
            .await
            .expect("hit");
        assert_same(&got, &obj.slice(7..4000), "bytes after refill");
    }
    assert_eq!(store.gets(), 2, "a refilled entry missed");
    assert_eq!(
        cache.stats().hits - hits,
        2,
        "refilled entries were not hit"
    );
}

#[tokio::test]
async fn seeded_subranges_match_source_across_chunk_and_block_boundaries() {
    const CHUNK: u64 = 64 << 10;
    const SEED: u64 = 0x51A8_7EED_1A2B_3C4D;
    eprintln!("random sub-range seed: {SEED:#018x}");
    let store = Arc::new(TestStore::default());
    let obj = data(SEED, 5 * MIB + 12_345);
    put(&store, "d/ranges.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let path = Path::from("d/ranges.vortex");
    let fill = cached
        .get(&path)
        .await
        .expect("fill")
        .bytes()
        .await
        .expect("fill bytes");
    assert_same(&fill, &obj, "fill");
    cache.wait_idle().await;
    let before = cache.stats();
    assert_eq!(store.gets(), 1);

    let mut rng = Rng(SEED);
    for case in 0..256 {
        let boundary = if case % 2 == 0 {
            let block = rng.below(5);
            let chunk = 1 + rng.below(15);
            block * MIB + chunk * CHUNK
        } else {
            (1 + rng.below(4)) * MIB
        };
        let start = boundary - 1 - rng.below(CHUNK - 1);
        let end = (boundary + 1 + rng.below(CHUNK - 1)).min(obj.len() as u64);
        let got = cached
            .get_range(&path, start..end)
            .await
            .unwrap_or_else(|error| panic!("seed {SEED:#018x} case {case}: {error}"));
        let expected =
            usize::try_from(start).expect("range start")..usize::try_from(end).expect("range end");
        assert_same(
            &got,
            &obj.slice(expected),
            &format!("seed {SEED:#018x} case {case} range {start}..{end}"),
        );
    }
    let after = cache.stats();
    assert_eq!(store.gets(), 1, "a random sub-range missed");
    assert_eq!(after.read_errors - before.read_errors, 0, "{after:?}");
    assert_eq!(
        after.hits - before.hits,
        after.accesses - before.accesses,
        "not every block access was a cache hit: {after:?}"
    );
    assert!(
        after.accesses - before.accesses > 256,
        "block boundaries were not crossed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_entry_write_does_not_delay_read() {
    let store = Arc::new(TestStore::default());
    *store.get_delay.lock() = Duration::from_millis(50);
    let obj = data(11, 4 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let slab = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slab");
    let slow = Arc::new(FaultStore {
        put_delay: Duration::from_secs(2),
        ..FaultStore::new(slab)
    });
    let cache =
        testing::with_block_store(config(tmp.path()), Tuning::default(), slow).expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let p = Path::from("d/a.vortex");

    let t0 = Instant::now();
    let got = cached
        .get(&p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    let elapsed = t0.elapsed();
    assert_same(&got, &obj, "cold read");
    // One HEAD and one 4 MiB GET at 50 ms each; the 2 s entry writes are not
    // waited for.
    assert!(
        elapsed < Duration::from_millis(1000),
        "the read took {elapsed:?}; entry writes take 2 s each"
    );
    assert_eq!(cache.stats().entries, 0, "no entry should be written yet");

    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.entries, 4, "{stats:?}");
    assert_eq!(stats.fill_bytes, 4 * MIB, "{stats:?}");
}

/// Bytes reads add to the cache count only blocks written: with entry writes
/// stalled and a one-entry write queue, the 7-block GET after the first block
/// does not fit and is dropped whole, fetched but not counted as added.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_fill_bytes_exclude_dropped_bytes() {
    let store = Arc::new(TestStore::default());
    let obj = data(19, 8 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let slab = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slab");
    let gated = Arc::new(FaultStore::new(slab));
    gated.gate_puts.store(true, Ordering::SeqCst);
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            write_queue: 1,
            concurrent_writes: 1,
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let path = Path::from("d/a.vortex");
    let put_started = gated.put_started.notified();
    let first = cached.get_range(&path, 0..MIB).await.expect("first block");
    assert_same(&first, &slice(&obj, 0..MIB), "first block");
    tokio::time::timeout(Duration::from_secs(5), put_started)
        .await
        .expect("the first entry write reached the gate");
    let rest = cached
        .get_range(&path, MIB..8 * MIB)
        .await
        .expect("remaining blocks");
    assert_same(&rest, &slice(&obj, MIB..8 * MIB), "remaining blocks");
    gated.open_gate();
    cache.wait_idle().await;

    let stats = cache.stats();
    assert_eq!(stats.fetched_bytes_query, 8 * MIB, "{stats:?}");
    assert_eq!(stats.dropped_bytes_queue_full, 7 * MIB, "{stats:?}");
    let diag = testing::take_write_path(&cache);
    assert_eq!(
        (
            diag.dropped_fill_queue_bytes,
            diag.dropped_backlog_full_bytes,
            diag.dropped_partial_after_gap_bytes,
        ),
        (7 * MIB, 0, 0),
        "the drops are the fill queue's: {diag:?}"
    );
    assert_eq!(stats.dropped_bytes_no_room, 0, "{stats:?}");
    assert_eq!(stats.dropped_bytes_changed, 0, "{stats:?}");
    assert_eq!(stats.read_fill_bytes, stats.entries * MIB, "{stats:?}");
    assert_eq!(stats.fill_bytes, stats.read_fill_bytes, "{stats:?}");
    assert_eq!(
        stats.read_fill_bytes + stats.dropped_bytes_queue_full,
        stats.fetched_bytes_query,
        "each fetched block is added or dropped: {stats:?}"
    );
}

/// One cold read fetches 16 GETs of 8 blocks at once; with the default
/// tuning the write queue holds that whole burst even while no entry write
/// finishes, so every block is admitted and none is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_read_burst_fits_the_write_queue() {
    const BLOCKS: u64 = 16 * 8;
    let store = Arc::new(TestStore::default());
    let obj = data(29, BLOCKS * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let slab = SlabStore::open(tmp.path(), 2 * BLOCKS * MIB)
        .await
        .expect("slab");
    let gated = Arc::new(FaultStore::new(slab));
    // Entry writes wait at the gate until the read returned: the disk is
    // slower than the store for the whole burst.
    gated.gate_puts.store(true, Ordering::SeqCst);
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning::default(),
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let path = Path::from("d/a.vortex");
    let read = cached
        .get_range(&path, 0..BLOCKS * MIB)
        .await
        .expect("cold read");
    assert_same(&read, &obj, "cold read");
    let stats = cache.stats();
    assert_eq!(stats.entries, 0, "no entry write finished yet: {stats:?}");
    assert_eq!(stats.dropped_bytes_queue_full, 0, "{stats:?}");
    gated.open_gate();
    cache.wait_idle().await;

    let stats = cache.stats();
    assert_eq!(stats.fetched_bytes_query, BLOCKS * MIB, "{stats:?}");
    assert_eq!(stats.dropped_bytes_queue_full, 0, "{stats:?}");
    assert_eq!(stats.entries, BLOCKS, "every block is admitted: {stats:?}");
    assert_eq!(stats.read_fill_bytes, BLOCKS * MIB, "{stats:?}");
}

/// The fills a read queues keep alive no more GET buffers than the write
/// queue's bound: an 8-block GET that finds fewer than 8 free slots is
/// dropped whole, rather than queueing one block that keeps its whole 8 MiB
/// buffer alive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_fills_hold_at_most_the_queue_bound() {
    const QUEUE: u64 = 8;
    const STEPS: u64 = 8;
    let live = Arc::new(AtomicU64::new(0));
    let store = Arc::new(TestStore::default());
    for i in 0..=QUEUE {
        put(&store, &format!("d/small{i}.vortex"), &data(i, MIB)).await;
    }
    for i in 1..=STEPS {
        put(&store, &format!("d/big{i}.vortex"), &data(100 + i, 8 * MIB)).await;
    }
    *store.live_get_bytes.lock() = Some(Arc::clone(&live));
    let tmp = tempfile::tempdir().expect("tempdir");
    let slab = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slab");
    let gated = Arc::new(FaultStore::new(slab));
    gated.gate_puts.store(true, Ordering::SeqCst);
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            write_queue: usize::try_from(QUEUE).expect("queue"),
            concurrent_writes: 1,
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let read = |name: String, size: u64| {
        let cached = Arc::clone(&cached);
        async move {
            cached
                .get_range(&Path::from(name), 0..size)
                .await
                .expect("read");
        }
    };
    // Waits until `n` entry writes have reached the gate: the single writer
    // then holds the next queued block, which frees one queue slot.
    let at_gate = |n: u64| {
        let gated = Arc::clone(&gated);
        async move {
            let deadline = Instant::now() + Duration::from_secs(10);
            while gated.gated_puts.load(Ordering::SeqCst) < n {
                assert!(
                    Instant::now() < deadline,
                    "{n} writes never reached the gate"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    };

    // One 1-block fill at the gate and `QUEUE` queued behind it.
    read("d/small0.vortex".to_string(), MIB).await;
    at_gate(1).await;
    for i in 1..=QUEUE {
        read(format!("d/small{i}.vortex"), MIB).await;
    }
    // Each step finishes one write, so the writer takes the next queued block
    // and frees a slot, then reads a cold 8-block file in one GET. Steps 1 to
    // 7 find 1 to 7 free slots and drop their GET; step 8 finds 8 and queues
    // it whole.
    for i in 1..=STEPS {
        gated.release_puts.notify_waiters();
        at_gate(1 + i).await;
        read(format!("d/big{i}.vortex"), 8 * MIB).await;
    }

    // Bound: the queued blocks' bytes plus one GET buffer for the write order
    // and one per running write.
    let bound = QUEUE * MIB + 2 * 8 * MIB;
    let held = live.load(Ordering::SeqCst);
    let stats = cache.stats();
    assert!(
        held <= bound,
        "the cache holds {held} bytes of GET buffers, over the bound {bound}: {stats:?}"
    );
    // The last small block, at the gate, and the last GET, queued whole.
    assert_eq!(held, MIB + 8 * MIB, "{stats:?}");
    assert_eq!(
        stats.dropped_bytes_queue_full,
        (STEPS - 1) * 8 * MIB,
        "{stats:?}"
    );

    gated.open_gate();
    cache.wait_idle().await;
    assert_eq!(live.load(Ordering::SeqCst), 0, "every GET buffer is freed");
    let stats = cache.stats();
    assert_eq!(stats.entries, QUEUE + 1 + 8, "{stats:?}");
}

/// A read of resident blocks whose lookup in the block store stalls (a hung
/// cache disk) reads them from the store once the shared-fetch deadline
/// passes, returns the right bytes, and leaves no claim behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_resident_lookup_reads_from_the_store() {
    let store = Arc::new(TestStore::default());
    let obj = data(13, 3 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let slab = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slab");
    let stalling = Arc::new(FaultStore {
        get_delay: Duration::from_secs(30),
        ..FaultStore::new(slab)
    });
    let wait = Duration::from_millis(200);
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            shared_fetch_wait: wait,
            lookup_deadline: wait,
            ..Tuning::default()
        },
        Arc::clone(&stalling) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let p = Path::from("d/a.vortex");
    assert_same(
        &cached
            .get(&p)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("bytes"),
        &obj,
        "fill",
    );
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 3);
    assert_eq!(store.gets(), 1);

    stalling.slow_gets.store(true, Ordering::SeqCst);
    for (i, range) in [0..3 * MIB, MIB + 7..2 * MIB + 9].into_iter().enumerate() {
        let t0 = Instant::now();
        let got =
            tokio::time::timeout(Duration::from_secs(10), cached.get_range(&p, range.clone()))
                .await
                .expect("the read returned while the cache's disk stalls")
                .expect("bytes");
        let elapsed = t0.elapsed();
        assert_same(
            &got,
            &obj.slice(
                usize::try_from(range.start).expect("start")
                    ..usize::try_from(range.end).expect("end"),
            ),
            "read with a stalled lookup",
        );
        assert!(
            elapsed >= wait && elapsed < wait + Duration::from_secs(1),
            "read {i} took {elapsed:?}"
        );
        assert_eq!(store.gets(), 2 + i as u64, "read {i} went to the store");
        assert_eq!(testing::pending_claims(&cache), 0, "read {i} left a claim");
    }
    let stats = cache.stats();
    assert_eq!(stats.shared_wait_timeouts, 0, "{stats:?}");
    // Every block of both reads is resident: 3 blocks, then 2. A timeout is
    // neither a hit nor a read error.
    assert_eq!(stats.lookup_timeouts, 3 + 2, "{stats:?}");
    assert_eq!(stats.hits, 0, "{stats:?}");
    assert_eq!(stats.read_errors, 0, "{stats:?}");
    // Blocks already resident are not written again.
    cache.wait_idle().await;
    assert_eq!(cache.stats().fill_bytes, 3 * MIB, "{:?}", cache.stats());

    stalling.slow_gets.store(false, Ordering::SeqCst);
    let gets = store.gets();
    assert_same(
        &cached
            .get(&p)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("bytes"),
        &obj,
        "hit",
    );
    assert_eq!(
        store.gets(),
        gets,
        "served from the cache once the disk answers"
    );
}

/// A cache of `BLOCKS` resident blocks of `BLOCK` bytes in one object, with
/// the slab store it reads from, and the object's bytes.
async fn warm_cache_for_slot_tests(
    tmp: &std::path::Path,
    store: &Arc<TestStore>,
    deadline: Duration,
) -> (Arc<NodeCache>, Arc<SlabStore>, Arc<dyn ObjectStore>, Bytes) {
    const BLOCK: u64 = SLOT_TEST_BLOCK;
    const BLOCKS: u64 = 128;
    let obj = data(17, BLOCKS * BLOCK);
    put(store, "d/a.vortex", &obj).await;
    let slab = SlabStore::open(tmp, 64 * MIB).await.expect("slab");
    let cache = testing::with_block_store(
        config(tmp),
        Tuning {
            block_bytes: BLOCK,
            lookup_deadline: deadline,
            // Every block of the cold read is written.
            write_queue: usize::try_from(2 * BLOCKS).expect("write queue length"),
            ..Tuning::default()
        },
        Arc::clone(&slab) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let whole = cached
        .get(&Path::from("d/a.vortex"))
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&whole, &obj, "cold read");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, BLOCKS);
    (cache, slab, cached, obj)
}

const SLOT_TEST_BLOCK: u64 = 4096;

/// On a healthy but slow disk, more concurrent lookups than there are reader
/// threads wait for one within the lookup deadline and are all served from
/// the cache: none goes to the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reads_beyond_the_read_slots_hit_a_healthy_disk() {
    const WAVE: u64 = 100;
    let store = Arc::new(TestStore::default());
    let tmp = tempfile::tempdir().expect("tempdir");
    let (cache, slab, cached, obj) =
        warm_cache_for_slot_tests(tmp.path(), &store, Duration::from_secs(5)).await;
    slab.set_read_hook(Some(testing::ReadHook(Arc::new(|| {
        std::thread::sleep(Duration::from_millis(20));
    }))));
    let before = cache.stats();
    let gets_before = store.gets();
    let p = Path::from("d/a.vortex");
    let block = |i: u64| i * SLOT_TEST_BLOCK..(i + 1) * SLOT_TEST_BLOCK;
    let wave: Vec<_> = (0..WAVE)
        .map(|i| {
            let cached = Arc::clone(&cached);
            let p = p.clone();
            tokio::spawn(async move { (i, cached.get_range(&p, block(i)).await) })
        })
        .collect();
    for read in wave {
        let (i, got) = read.await.expect("read task");
        assert_same(&got.expect("read"), &slice(&obj, block(i)), "read");
    }
    let stats = cache.stats();
    assert_eq!(store.gets() - gets_before, 0, "no read went to the store");
    assert_eq!(stats.bypass_reads - before.bypass_reads, 0, "{stats:?}");
    assert_eq!(stats.read_errors - before.read_errors, 0, "{stats:?}");
}

/// A hung cache disk holds at most its reader threads:
/// a lookup waits for a reader thread only until the lookup deadline, then its
/// read goes to the store, with the right bytes, and no further blocking
/// read starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_disk_holds_a_bounded_number_of_blocking_reads() {
    const WAVE: u64 = 100;
    const LATER: u64 = 3;
    let store = Arc::new(TestStore::default());
    let tmp = tempfile::tempdir().expect("tempdir");
    let deadline = Duration::from_secs(1);
    let (cache, slab, cached, obj) = warm_cache_for_slot_tests(tmp.path(), &store, deadline).await;

    let threads = slab.reader_threads() as u64;
    assert!(
        threads < WAVE,
        "the wave outnumbers the {threads} reader threads"
    );
    let gate = ThreadGate::new();
    let _open = gate.open_on_drop();
    slab.set_read_hook(Some(testing::ReadHook(Arc::new({
        let gate = Arc::clone(&gate);
        move || gate.wait()
    }))));
    let before = cache.stats();
    let p = Path::from("d/a.vortex");
    let block = |i: u64| i * SLOT_TEST_BLOCK..(i + 1) * SLOT_TEST_BLOCK;
    let wave: Vec<_> = (0..WAVE)
        .map(|i| {
            let cached = Arc::clone(&cached);
            let p = p.clone();
            tokio::spawn(async move { (i, cached.get_range(&p, block(i)).await) })
        })
        .collect();
    for read in wave {
        let (i, got) = read.await.expect("read task");
        assert_same(&got.expect("read"), &slice(&obj, block(i)), "stalled read");
    }
    assert_eq!(
        gate.arrivals.load(Ordering::SeqCst),
        threads,
        "blocking reads stuck on the disk"
    );
    for i in WAVE..WAVE + LATER {
        let t0 = Instant::now();
        let got = cached.get_range(&p, block(i)).await.expect("read");
        let took = t0.elapsed();
        assert_same(&got, &slice(&obj, block(i)), "read with every slot stuck");
        assert!(
            took < 3 * deadline,
            "block {i} took {took:?}; the lookup deadline is {deadline:?}"
        );
    }
    assert_eq!(
        gate.arrivals.load(Ordering::SeqCst),
        threads,
        "no more blocking reads started"
    );
    let stats = cache.stats();
    assert_eq!(
        stats.lookup_timeouts - before.lookup_timeouts,
        WAVE + LATER,
        "lookups that timed out, one resident block each: {stats:?}"
    );
    assert_eq!(
        stats.read_errors - before.read_errors,
        0,
        "a timeout is not a read error: {stats:?}"
    );
    assert_eq!(
        stats.bypass_reads - before.bypass_reads,
        0,
        "no lookup gave up before its deadline: {stats:?}"
    );
}

/// Each warm tier has its own reader threads: one whose disk is stalled,
/// with every reader thread stuck, leaves another warm tier in the same
/// process serving all of its reads from its own disk, at the same time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_warm_tier_leaves_another_ones_reads_alone() {
    const WAVE: u64 = 100;
    let stalled_store = Arc::new(TestStore::default());
    let healthy_store = Arc::new(TestStore::default());
    let stalled_dir = tempfile::tempdir().expect("tempdir");
    let healthy_dir = tempfile::tempdir().expect("tempdir");
    let deadline = Duration::from_secs(1);
    let (stalled, stalled_slab, stalled_cached, stalled_obj) =
        warm_cache_for_slot_tests(stalled_dir.path(), &stalled_store, deadline).await;
    let (healthy, _healthy_slab, healthy_cached, healthy_obj) =
        warm_cache_for_slot_tests(healthy_dir.path(), &healthy_store, Duration::from_secs(5)).await;

    let threads = stalled_slab.reader_threads() as u64;
    assert!(
        threads < WAVE,
        "the wave outnumbers the {threads} reader threads"
    );
    let gate = ThreadGate::new();
    let _open = gate.open_on_drop();
    stalled_slab.set_read_hook(Some(testing::ReadHook(Arc::new({
        let gate = Arc::clone(&gate);
        move || gate.wait()
    }))));
    let stalled_before = stalled.stats();
    let healthy_before = healthy.stats();
    let healthy_gets = healthy_store.gets();
    let p = Path::from("d/a.vortex");
    let block = |i: u64| i * SLOT_TEST_BLOCK..(i + 1) * SLOT_TEST_BLOCK;
    let spawn_wave = |is_stalled: bool| {
        let cached = if is_stalled {
            &stalled_cached
        } else {
            &healthy_cached
        };
        (0..WAVE)
            .map(|i| {
                let (p, cached) = (p.clone(), Arc::clone(cached));
                tokio::spawn(async move { (i, cached.get_range(&p, block(i)).await) })
            })
            .collect::<Vec<_>>()
    };
    // Every reader thread of the stalled warm tier is stuck before the
    // healthy one is read, and stays stuck until the test ends.
    let stalled_reads = spawn_wave(true);
    let stuck = tokio::time::Instant::now() + Duration::from_secs(10);
    while gate.arrivals.load(Ordering::SeqCst) < threads {
        assert!(
            tokio::time::Instant::now() < stuck,
            "the stalled warm tier's reader threads never all got stuck"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for read in spawn_wave(false) {
        let (i, got) = read.await.expect("read task");
        assert_same(&got.expect("read"), &slice(&healthy_obj, block(i)), "read");
    }
    for read in stalled_reads {
        let (i, got) = read.await.expect("read task");
        assert_same(&got.expect("read"), &slice(&stalled_obj, block(i)), "read");
    }
    assert_eq!(
        gate.arrivals.load(Ordering::SeqCst),
        threads,
        "the stalled warm tier's reader threads are all stuck"
    );
    let stalled_stats = stalled.stats();
    assert_eq!(
        stalled_stats.lookup_timeouts - stalled_before.lookup_timeouts,
        WAVE,
        "every stalled lookup timed out: {stalled_stats:?}"
    );
    let healthy_stats = healthy.stats();
    assert_eq!(
        healthy_store.gets() - healthy_gets,
        0,
        "no read of the healthy warm tier went to the store"
    );
    assert_eq!(
        healthy_stats.hits - healthy_before.hits,
        WAVE,
        "{healthy_stats:?}"
    );
    assert_eq!(
        healthy_stats.lookup_timeouts - healthy_before.lookup_timeouts,
        0,
        "{healthy_stats:?}"
    );
}

/// A lookup that times out counts only the blocks the index lists: a read of
/// five blocks, three resident and two not, on a stuck cache disk counts
/// three timeouts, no hit and no read error, and returns the right bytes from
/// the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lookup_timeouts_count_only_resident_blocks() {
    let store = Arc::new(TestStore::default());
    let obj = data(23, 5 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let slab = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slab");
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            lookup_deadline: Duration::from_millis(200),
            ..Tuning::default()
        },
        Arc::clone(&slab) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let p = Path::from("d/a.vortex");
    let filled = cached.get_range(&p, 0..3 * MIB).await.expect("fill");
    assert_same(&filled, &slice(&obj, 0..3 * MIB), "fill");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 3);

    let gate = ThreadGate::new();
    let _open = gate.open_on_drop();
    slab.set_read_hook(Some(testing::ReadHook(Arc::new({
        let gate = Arc::clone(&gate);
        move || gate.wait()
    }))));
    let before = cache.stats();
    let got = cached.get_range(&p, 0..5 * MIB).await.expect("read");
    assert_same(&got, &obj, "read with a stuck cache disk");
    assert!(
        gate.arrivals.load(Ordering::SeqCst) > 0,
        "the resident blocks' disk read started"
    );
    let stats = cache.stats();
    assert_eq!(stats.accesses - before.accesses, 5, "{stats:?}");
    assert_eq!(
        stats.lookup_timeouts - before.lookup_timeouts,
        3,
        "{stats:?}"
    );
    assert_eq!(stats.hits - before.hits, 0, "{stats:?}");
    assert_eq!(stats.read_errors - before.read_errors, 0, "{stats:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_shared_fetch_wait_is_bounded() {
    let store = Arc::new(TestStore::default());
    let obj = data(12, 2 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let gate = Arc::new(Notify::new());
    let p = Path::from("d/a.vortex");
    *store.stall.lock() = Some((p.clone(), Arc::clone(&gate)));

    let tmp = tempfile::tempdir().expect("tempdir");
    let options = Tuning {
        shared_fetch_wait: Duration::from_millis(200),
        ..Tuning::default()
    };
    let cache = testing::open_with(config(tmp.path()), options)
        .await
        .expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );

    // Reader 1 leads the fetch of block 0, which stalls in the store.
    let started = store.get_started.notified();
    let leader = {
        let cached = Arc::clone(&cached);
        let p = p.clone();
        tokio::spawn(async move { cached.get_range(&p, 0..1000).await })
    };
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("the leader's GET reached the store");

    // Reader 2 wants the same block: it waits 200 ms, then reads the store.
    let t0 = Instant::now();
    let follower =
        tokio::time::timeout(Duration::from_secs(5), cached.get_range(&p, 500..1500)).await;
    let elapsed = t0.elapsed();
    let follower = follower
        .expect("the second reader returned within 5 s while the shared fetch stalled")
        .expect("follower bytes");
    assert_same(&follower, &obj.slice(500..1500), "follower");
    assert!(
        elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(2),
        "follower took {elapsed:?}"
    );
    let stats = cache.stats();
    assert_eq!(stats.shared_wait_timeouts, 1, "{stats:?}");
    assert_eq!(store.gets(), 2);

    gate.notify_one();
    let led = leader.await.expect("join").expect("leader bytes");
    assert_same(&led, &obj.slice(0..1000), "leader");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_shared_fetch_wait_is_bounded_across_blocks() {
    let store = Arc::new(TestStore::default());
    let obj = data(14, 4 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let gate = Arc::new(Notify::new());
    let p = Path::from("d/a.vortex");
    *store.stall.lock() = Some((p.clone(), Arc::clone(&gate)));
    let tmp = tempfile::tempdir().expect("tempdir");
    let options = Tuning {
        shared_fetch_wait: Duration::from_millis(300),
        ..Tuning::default()
    };
    let cache = testing::open_with(config(tmp.path()), options)
        .await
        .expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );

    // Reader 1 leads blocks 0 and 1 in one GET, which stalls.
    let started = store.get_started.notified();
    let leader = {
        let cached = Arc::clone(&cached);
        let p = p.clone();
        tokio::spawn(async move { cached.get_range(&p, 0..2 * MIB).await })
    };
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("the leader's GET reached the store");

    // Reader 2 waits on blocks 0 and 1 under one deadline (300 ms in all, not
    // 300 ms per block) and leads block 2.
    let t0 = Instant::now();
    let follower = tokio::time::timeout(
        Duration::from_secs(5),
        cached.get_range(&p, MIB / 2..3 * MIB),
    )
    .await;
    let elapsed = t0.elapsed();
    let follower = follower
        .expect("the second reader returned within 5 s")
        .expect("follower bytes");
    assert_same(
        &follower,
        &obj.slice((1 << 20) / 2..3 << 20),
        "follower across blocks",
    );
    assert!(
        elapsed >= Duration::from_millis(300) && elapsed < Duration::from_millis(550),
        "follower took {elapsed:?}: one shared deadline is 300 ms, a wait per block 600 ms"
    );
    let stats = cache.stats();
    assert_eq!(stats.shared_wait_timeouts, 2, "{stats:?}");
    // The stalled GET, the follower's fill of block 2, and one direct GET of
    // blocks 0 and 1 together.
    assert_eq!(store.gets(), 3);

    gate.notify_one();
    let led = leader.await.expect("join").expect("leader bytes");
    assert_same(&led, &obj.slice(0..2 << 20), "leader");
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_shared_fetch_wakes_waiters() {
    let store = Arc::new(TestStore::default());
    let obj = data(15, 2 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let gate = Arc::new(Notify::new());
    let p = Path::from("d/a.vortex");
    let tmp = tempfile::tempdir().expect("tempdir");
    // A wait long enough that only the leader's failure can end it in time.
    let options = Tuning {
        shared_fetch_wait: Duration::from_secs(30),
        ..Tuning::default()
    };
    let cache = testing::open_with(config(tmp.path()), options)
        .await
        .expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    // Block 1 resident, so the object's size is known and the leader's
    // failed fetch is the read's answer.
    cached.get_range(&p, MIB..MIB + 10).await.expect("block 1");
    cache.wait_idle().await;
    *store.stall.lock() = Some((p.clone(), Arc::clone(&gate)));
    store.fail_stalled.store(true, Ordering::SeqCst);

    let started = store.get_started.notified();
    let leader = {
        let cached = Arc::clone(&cached);
        let p = p.clone();
        tokio::spawn(async move { cached.get_range(&p, 0..1000).await })
    };
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("the leader's GET reached the store");

    // One poll claims the block and starts waiting on the leader's fetch.
    let mut follower = Box::pin(cached.get_range(&p, 500..1500));
    assert!(
        futures::poll!(follower.as_mut()).is_pending(),
        "the follower waits on the leader"
    );
    let t0 = Instant::now();
    gate.notify_one();
    let got = tokio::time::timeout(Duration::from_secs(5), follower)
        .await
        .expect("the follower was woken by the failed fetch")
        .expect("follower bytes");
    assert_same(&got, &obj.slice(500..1500), "follower");
    assert!(t0.elapsed() < Duration::from_secs(5));
    let led = leader.await.expect("join");
    assert!(
        matches!(
            led,
            Err(object_store::Error::Generic {
                store: "TestStore",
                ..
            })
        ),
        "leader: {led:?}"
    );
    let stats = cache.stats();
    assert_eq!(stats.shared_wait_timeouts, 0, "{stats:?}");
    assert_eq!(store.gets(), 3);
    // The follower read the store directly: nothing more was written.
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abandoned_stalled_fill_is_released() {
    let store = Arc::new(TestStore::default());
    let obj = data(16, 2 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    // The first GET stalls forever: the gate is never opened.
    let gate = Arc::new(Notify::new());
    let p = Path::from("d/a.vortex");
    *store.stall.lock() = Some((p.clone(), Arc::clone(&gate)));
    let tmp = tempfile::tempdir().expect("tempdir");
    let wait = Duration::from_millis(400);
    let options = Tuning {
        shared_fetch_wait: wait,
        ..Tuning::default()
    };
    let cache = testing::open_with(config(tmp.path()), options)
        .await
        .expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );

    let started = store.get_started.notified();
    let leader = {
        let cached = Arc::clone(&cached);
        let p = p.clone();
        tokio::spawn(async move { cached.get_range(&p, 0..1000).await })
    };
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .expect("the leader's GET reached the store");
    // The query that led the fetch is cancelled.
    leader.abort();
    assert!(leader.await.expect_err("aborted").is_cancelled());
    let abandoned = Instant::now();

    // Time is under test: an abandoned fetch keeps its blocks for exactly one
    // shared wait (400 ms) after its reader is gone. A reader arriving half
    // a wait later waits on it until then (about 200 ms), which is before
    // its own wait would time out (600 ms after the abandonment).
    tokio::time::sleep(wait / 2).await;
    let t0 = Instant::now();
    let got = tokio::time::timeout(Duration::from_secs(5), cached.get_range(&p, 500..1500))
        .await
        .expect("the next reader returned")
        .expect("bytes");
    let waited = t0.elapsed();
    assert_same(&got, &obj.slice(500..1500), "next reader");
    let stats = cache.stats();
    assert_eq!(
        stats.shared_wait_timeouts,
        0,
        "the abandoned fetch held its block past the next reader's wait (released after {:?}): {stats:?}",
        abandoned.elapsed()
    );
    assert!(
        waited >= wait / 4,
        "the abandoned fetch had let its block go within {:?} of being abandoned, before one shared wait",
        abandoned.elapsed().saturating_sub(waited)
    );
    // The stalled GET, then the next reader's own GET once the block was let
    // go; that read went to the store directly, so nothing was written.
    assert_eq!(store.gets(), 2);
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 0);
}

/// A cold read sends no HEAD: with every HEAD refused, `get`, `get_range`
/// and `get_ranges` are still served through the cache, and fill it.
#[tokio::test]
async fn cold_read_needs_no_head() {
    let store = Arc::new(TestStore::default());
    let obj = data(17, 3 * MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let p = Path::from("d/a.vortex");
    store.fail_heads.store(true, Ordering::SeqCst);

    let got = cached
        .get(&p)
        .await
        .expect("get with HEAD refused")
        .bytes()
        .await
        .expect("bytes");
    assert_same(&got, &obj, "get");
    let got = cached
        .get_range(&p, 10..MIB + 10)
        .await
        .expect("get_range with HEAD refused");
    assert_same(&got, &obj.slice(10..(1 << 20) + 10), "get_range");
    let got = cached
        .get_ranges(&p, &[0..10, 2 * MIB..2 * MIB + 10])
        .await
        .expect("get_ranges with HEAD refused");
    assert_same(&got[0], &obj.slice(0..10), "get_ranges[0]");
    assert_same(
        &got[1],
        &obj.slice(2 << 20..(2 << 20) + 10),
        "get_ranges[1]",
    );
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.bypass_reads, 0, "{stats:?}");
    assert_eq!(stats.entries, 3, "{stats:?}");
    assert_eq!(store.heads.load(Ordering::SeqCst), 0, "HEADs sent");
}

/// The first read of each object, by `get`, `get_range` or `get_ranges`,
/// sends one GET and no HEAD, and `get` returns the store's metadata.
#[tokio::test]
async fn cold_read_sends_no_head() {
    let store = Arc::new(TestStore::default());
    let paths = ["d/get.vortex", "d/range.vortex", "d/ranges.vortex"];
    let objects: Vec<Bytes> = (0..3).map(|i| data(60 + i, 2 * MIB + 17)).collect();
    for (p, obj) in paths.iter().zip(&objects) {
        put(&store, p, obj).await;
    }
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let [get, range, ranges] = paths.map(Path::from);

    let result = cached.get(&get).await.expect("get");
    let want = store.inner.head(&get).await.expect("store head");
    assert_eq!(result.meta, want, "metadata");
    assert_eq!(result.range, 0..2 * MIB + 17);
    assert_same(&result.bytes().await.expect("bytes"), &objects[0], "get");
    let got = cached
        .get_range(&range, MIB..2 * MIB + 3)
        .await
        .expect("range");
    assert_same(
        &got,
        &objects[1].slice((1 << 20)..(2 << 20) + 3),
        "get_range",
    );
    let got = cached
        .get_ranges(&ranges, &[0..10, 20..30])
        .await
        .expect("ranges");
    assert_same(&got[0], &objects[2].slice(0..10), "get_ranges[0]");
    assert_same(&got[1], &objects[2].slice(20..30), "get_ranges[1]");
    assert_eq!(store.heads.load(Ordering::SeqCst), 0, "HEADs");
    assert_eq!(store.gets(), 3, "GETs: one per object");
}

#[tokio::test]
async fn empty_get_ranges_reaches_the_store() {
    let store = Arc::new(TestStore::default());
    let obj = data(18, MIB);
    put(&store, "d/a.vortex", &obj).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let outcome = |r: object_store::Result<Vec<Bytes>>| match r {
        Ok(v) => Ok(v.len()),
        Err(e) => Err(e.to_string()),
    };
    for (path, down) in [
        ("d/a.vortex", false),
        ("d/missing.vortex", false),
        ("d/a.vortex", true),
    ] {
        let path = Path::from(path);
        store.fail.store(down, Ordering::SeqCst);
        let want = outcome(store.get_ranges(&path, &[]).await);
        let gets_before = store.gets();
        let got = outcome(cached.get_ranges(&path, &[]).await);
        assert_eq!(got, want, "{path} with the store down: {down}");
        if !down {
            assert_eq!(
                store.gets() - gets_before,
                1,
                "{path}: the call reached the store"
            );
        }
    }
}

/// A store with one object of `u64::MAX` bytes whose byte at offset `i` is
/// `i % 251`. Reads of more than 64 MiB fail.
#[derive(Debug)]
struct HugeStore {
    meta: ObjectMeta,
}

impl fmt::Display for HugeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HugeStore")
    }
}

fn huge_bytes(range: Range<u64>) -> Bytes {
    range
        .map(|i| u8::try_from(i % 251).expect("byte"))
        .collect::<Vec<u8>>()
        .into()
}

fn not_supported() -> object_store::Error {
    object_store::Error::Generic {
        store: "HugeStore",
        source: "not supported".into(),
    }
}

#[async_trait]
impl ObjectStore for HugeStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(not_supported())
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(not_supported())
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if *location != self.meta.location {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "no such object".into(),
            });
        }
        let size = self.meta.size;
        let range = match (&options.range, options.head) {
            (_, true) => 0..0,
            (None, false) => 0..size,
            (Some(r), false) => r.as_range(size).map_err(|e| object_store::Error::Generic {
                store: "HugeStore",
                source: e.into(),
            })?,
        };
        if range.end - range.start > 64 * MIB {
            return Err(object_store::Error::Generic {
                store: "HugeStore",
                source: format!("read of {range:?} is too large").into(),
            });
        }
        let bytes = huge_bytes(range.clone());
        Ok(GetResult {
            payload: object_store::GetResultPayload::Stream(
                futures::stream::once(async move { Ok(bytes) }).boxed(),
            ),
            meta: self.meta.clone(),
            range,
            attributes: object_store::Attributes::default(),
            extensions: object_store::Extensions::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations.map(|_| Err(not_supported())).boxed()
    }

    fn list(&self, _prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        futures::stream::empty().boxed()
    }

    async fn list_with_delimiter(
        &self,
        _prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        Err(not_supported())
    }

    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> object_store::Result<()> {
        Err(not_supported())
    }
}

#[tokio::test]
async fn huge_object_ranges_do_not_overflow() {
    // An `ObjectMeta` from a real store, resized to u64::MAX.
    let mem = InMemory::new();
    let p = Path::from("d/huge.vortex");
    mem.put(&p, PutPayload::from_static(b"x"))
        .await
        .expect("put");
    let mut meta = mem.head(&p).await.expect("head");
    meta.size = u64::MAX;
    let huge = Arc::new(HugeStore { meta });

    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&huge) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let max = u64::MAX;
    let ops = [
        Op::Range(max - 10..max),
        Op::Range(0..10),
        Op::Ranges(vec![max - 5000..max - 4000, max - 2..max]),
        Op::Opts(Some(GetRange::Suffix(3 * MIB + 5))),
        Op::Opts(Some(GetRange::Offset(max - 100))),
    ];
    for pass in 0..2 {
        for op in &ops {
            let want = run_op(huge.as_ref(), &p, op).await;
            let got = run_op(cached.as_ref(), &p, op).await;
            assert!(
                got == want,
                "pass {pass} {op:?}: cached {} vs store {}",
                summarize(&got),
                summarize(&want)
            );
            assert!(
                matches!(got, Outcome::Bytes(..)),
                "{op:?}: {}",
                summarize(&got)
            );
        }
        cache.wait_idle().await;
    }
    let stats = cache.stats();
    assert_eq!(
        (stats.read_errors, stats.fill_errors, stats.evict_errors),
        (0, 0, 0),
        "{stats:?}"
    );
    // The last four blocks and the first one are resident.
    assert_eq!(stats.entries, 5, "{stats:?}");
}

#[tokio::test]
async fn failed_reclaim_keeps_disk_within_budget() {
    // 256 KiB blocks under a 4 MiB budget: 1 MiB slabs of three entries, and
    // the 16th entry needs a reclaim. Writes run one at a time so the order
    // is fixed.
    const BLOCK: u64 = 256 << 10;
    let store = Arc::new(TestStore::default());
    let objects: Vec<(Path, Bytes)> = (0..3u64)
        .map(|i| {
            (
                Path::from(format!("d/obj-{i}.vortex")),
                data(30 + i, 16 * BLOCK),
            )
        })
        .collect();
    for (p, bytes) in &objects {
        put(&store, p.as_ref(), bytes).await;
    }
    let tmp = tempfile::tempdir().expect("tempdir");
    let budget = 4 * MIB;
    let cache = testing::open_with(
        NodeCacheConfig {
            budget_bytes: budget,
            ..config(tmp.path())
        },
        Tuning {
            block_bytes: BLOCK,
            concurrent_writes: 1,
            slab_bytes: Some(budget / 4),
            ..Tuning::default()
        },
    )
    .await
    .expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let slabs = slab_dir(&blocks_dir(tmp.path()));
    let read = |i: usize, r: Range<u64>| {
        let cached = Arc::clone(&cached);
        let (p, bytes) = objects[i].clone();
        async move {
            let got = cached.get_range(&p, r.clone()).await.expect("read");
            assert_same(
                &got,
                &bytes.slice(
                    usize::try_from(r.start).expect("start")..usize::try_from(r.end).expect("end"),
                ),
                "read",
            );
        }
    };

    // 13 entries: slabs 0 to 3 full, slab 4 open with room for two more.
    read(0, 0..13 * BLOCK).await;
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 13);

    // Unlinking fails while three more blocks are written: the 16th needs a
    // reclaim, which cannot remove slab 0's files.
    std::fs::set_permissions(&slabs, std::fs::Permissions::from_mode(0o555)).expect("chmod");
    read(0, 13 * BLOCK..16 * BLOCK).await;
    cache.wait_idle().await;
    std::fs::set_permissions(&slabs, std::fs::Permissions::from_mode(0o755)).expect("chmod back");
    // The failed reclaim left slab 0 as it was, its three entries listed.
    let stats = cache.stats();
    assert_eq!(stats.entries, 15, "{stats:?}");
    assert_eq!(stats.dropped_bytes_no_room, BLOCK, "{stats:?}");
    assert!(slabs.join("slab-00000000.dat").exists());

    // Keep filling: slab 0 is reclaimed again, and disk stays within budget.
    read(1, 0..16 * BLOCK).await;
    read(2, 0..16 * BLOCK).await;
    cache.wait_idle().await;
    let on_disk = dat_bytes(&blocks_dir(tmp.path()));
    let stats = cache.stats();
    eprintln!("slab files {on_disk} bytes, budget {budget}: {stats:?}");
    assert!(
        !slabs.join("slab-00000000.dat").exists(),
        "slab 0, whose reclaim failed, is still on disk"
    );
    assert!(
        on_disk <= budget,
        "slab files {on_disk} bytes > budget {budget}"
    );
}

/// A store with one object whose bytes are generated as they are streamed,
/// in 1 MiB chunks, counting the bytes it has produced. Word `w` (8 bytes,
/// little-endian) of the object is `w * 0x9E37_79B9_7F4A_7C15`, so no two
/// blocks hold the same bytes.
#[derive(Debug)]
struct GeneratedStore {
    meta: ObjectMeta,
    pulled: Arc<AtomicU64>,
    /// GETs starting at or past the offset wait for a permit.
    gate: Option<(u64, Arc<tokio::sync::Semaphore>)>,
}

const GEN_CHUNK: u64 = 1 << 20;

/// The generated bytes of `range`.
fn generated(range: Range<u64>) -> Bytes {
    let first = range.start / 8;
    let last = range.end.div_ceil(8);
    let mut out = Vec::with_capacity(usize::try_from((last - first) * 8).expect("len"));
    for w in first..last {
        out.extend_from_slice(&w.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_le_bytes());
    }
    let skip = usize::try_from(range.start - first * 8).expect("skip");
    let len = usize::try_from(range.end - range.start).expect("len");
    Bytes::from(out).slice(skip..skip + len)
}

impl fmt::Display for GeneratedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GeneratedStore")
    }
}

#[async_trait]
impl ObjectStore for GeneratedStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(not_supported())
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(not_supported())
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if *location != self.meta.location {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: "no such object".into(),
            });
        }
        let size = self.meta.size;
        let range = match (&options.range, options.head) {
            (_, true) => 0..0,
            (None, false) => 0..size,
            (Some(r), false) => r.as_range(size).map_err(|e| object_store::Error::Generic {
                store: "GeneratedStore",
                source: e.into(),
            })?,
        };
        if let Some((from, gate)) = &self.gate
            && range.start >= *from
        {
            drop(
                gate.acquire()
                    .await
                    .map_err(|e| object_store::Error::Generic {
                        store: "GeneratedStore",
                        source: e.into(),
                    })?,
            );
        }
        let pulled = Arc::clone(&self.pulled);
        let end = range.end;
        let chunks = futures::stream::unfold(range.start, move |at| {
            let pulled = Arc::clone(&pulled);
            async move {
                if at >= end {
                    return None;
                }
                let next = (at + GEN_CHUNK).min(end);
                pulled.fetch_add(next - at, Ordering::SeqCst);
                Some((Ok(generated(at..next)), next))
            }
        });
        Ok(GetResult {
            payload: object_store::GetResultPayload::Stream(chunks.boxed()),
            meta: self.meta.clone(),
            range,
            attributes: object_store::Attributes::default(),
            extensions: object_store::Extensions::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations.map(|_| Err(not_supported())).boxed()
    }

    fn list(&self, _prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        futures::stream::empty().boxed()
    }

    async fn list_with_delimiter(
        &self,
        _prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        Err(not_supported())
    }

    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> object_store::Result<()> {
        Err(not_supported())
    }
}

/// A read of an object far larger than 64 MiB (and than a slab of the
/// budget) streams through the cache: when the caller holds its first chunk
/// the store has produced at most one GET, a paused caller stops further
/// fetches, every block is either admitted or counted as dropped bytes (a
/// full write queue never delays the read), and a second read fetches from the
/// store exactly the blocks that were not admitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_read_streams_through_the_cache_and_is_admitted() {
    for (size, budget) in [(256 * MIB, 512 * MIB), (200 * MIB, 2 << 30)] {
        let mem = InMemory::new();
        let p = Path::from("t/big.vortex");
        mem.put(&p, PutPayload::from_static(b"x"))
            .await
            .expect("put");
        let mut meta = mem.head(&p).await.expect("head");
        meta.size = size;
        let pulled = Arc::new(AtomicU64::new(0));
        let generated_store = Arc::new(GeneratedStore {
            meta,
            pulled: Arc::clone(&pulled),
            gate: None,
        });
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache = NodeCache::open(NodeCacheConfig {
            budget_bytes: budget,
            ..config(tmp.path())
        })
        .await
        .expect("open");
        let cached = cache.wrap(
            "s3://bucket/",
            Arc::clone(&generated_store) as Arc<dyn ObjectStore>,
            all_paths(),
        );
        // The first chunk is one GET of at most 8 MiB.
        let window = 8 * MIB;
        let result = cached.get(&p).await.expect("get");
        assert_eq!(result.meta.size, size);
        assert_eq!(result.range, 0..size);
        let mut stream = result.into_stream();
        let first = stream.next().await.expect("a chunk").expect("chunk");
        let at_first = pulled.load(Ordering::SeqCst);
        assert!(
            at_first <= window,
            "{size}: the store produced {at_first} bytes before the caller got its first chunk"
        );
        let mut at = first.len() as u64;
        assert_same(&first, &generated(0..at), "first chunk");
        // Past the first chunk, so the later chunks are read ahead.
        while at <= window {
            let chunk = stream.next().await.expect("a chunk").expect("chunk");
            let end = at + chunk.len() as u64;
            assert_same(&chunk, &generated(at..end), &format!("{at}..{end}"));
            at = end;
        }
        // Once the GETs in flight landed, a paused caller fetches nothing more,
        // and holds at most the read-ahead: 16 GETs of 8 MiB.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let landed = pulled.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            pulled.load(Ordering::SeqCst),
            landed,
            "{size}: a paused caller fetches nothing more"
        );
        assert!(
            landed - at <= 16 * 8 * MIB,
            "{size}: {} bytes fetched ahead of the caller",
            landed - at
        );
        assert!(landed > at, "{size}: the read fetched ahead");
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.expect("chunk");
            let end = at + chunk.len() as u64;
            assert_same(&chunk, &generated(at..end), &format!("{at}..{end}"));
            at = end;
        }
        assert_eq!(at, size, "{size}");
        cache.wait_idle().await;
        let stats = cache.stats();
        assert!(stats.entries > 0, "{size}: blocks are admitted: {stats:?}");
        assert_eq!(
            stats.entries + stats.dropped_bytes_queue_full / MIB,
            size / MIB,
            "{size}: every block is admitted or counted as dropped: {stats:?}"
        );

        let before = pulled.load(Ordering::SeqCst);
        let mut stream = cached.get(&p).await.expect("get again").into_stream();
        let mut at = 0;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.expect("chunk");
            let end = at + chunk.len() as u64;
            assert_same(&chunk, &generated(at..end), &format!("again {at}..{end}"));
            at = end;
        }
        assert_eq!(at, size);
        assert_eq!(
            pulled.load(Ordering::SeqCst) - before,
            stats.dropped_bytes_queue_full,
            "{size}: the second read fetches only the blocks the first did not admit"
        );
    }
}

/// A caller that stops pulling pins at most the read-ahead (16 GETs of
/// 8 MiB) fetched ahead of what it was handed, at every point of a long read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_caller_pins_at_most_the_read_ahead() {
    let size = 256 * MIB;
    let bound = 16 * 8 * MIB;
    let mem = InMemory::new();
    let p = Path::from("t/big.vortex");
    mem.put(&p, PutPayload::from_static(b"x"))
        .await
        .expect("put");
    let mut meta = mem.head(&p).await.expect("head");
    meta.size = size;
    let pulled = Arc::new(AtomicU64::new(0));
    let generated_store = Arc::new(GeneratedStore {
        meta,
        pulled: Arc::clone(&pulled),
        gate: None,
    });
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(NodeCacheConfig {
        budget_bytes: 2 << 30,
        ..config(tmp.path())
    })
    .await
    .expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&generated_store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let mut stream = cached.get(&p).await.expect("get").into_stream();
    let mut handed = 0u64;
    let mut most = 0u64;
    let mut pauses = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("chunk");
        assert_same(
            &chunk,
            &generated(handed..handed + chunk.len() as u64),
            "chunk",
        );
        handed += chunk.len() as u64;
        // Pause every 16 MiB, long enough for every GET in flight to land.
        if handed.is_multiple_of(16 * MIB) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            pauses += 1;
            let held = pulled.load(Ordering::SeqCst) - handed;
            most = most.max(held);
            assert!(
                held <= bound,
                "{held} bytes fetched ahead of the caller at {handed}"
            );
        }
    }
    assert_eq!(handed, size);
    assert_eq!(pauses, 16);
    assert!(most > 0, "the read fetched ahead at least once");
}

/// A streamed read hands out each GET's bytes as it lands: the first chunk,
/// and the second, while every later GET is still held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_bytes_are_handed_out_before_later_gets_finish() {
    let size = 64 * MIB;
    let mem = InMemory::new();
    let p = Path::from("t/big.vortex");
    mem.put(&p, PutPayload::from_static(b"x"))
        .await
        .expect("put");
    let mut meta = mem.head(&p).await.expect("head");
    meta.size = size;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let generated_store = Arc::new(GeneratedStore {
        meta,
        pulled: Arc::new(AtomicU64::new(0)),
        gate: Some((16 * MIB, Arc::clone(&gate))),
    });
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&generated_store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let mut stream = tokio::time::timeout(Duration::from_secs(10), async {
        cached.get(&p).await.expect("get").into_stream()
    })
    .await
    .expect("the read starts while every GET past the second is held");
    // The first two chunks (16 MiB) arrive while every later GET is held.
    let mut at = 0u64;
    while at < 16 * MIB {
        let chunk = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("the first two chunks arrive while every later GET is held")
            .expect("a chunk")
            .expect("chunk");
        let end = at + chunk.len() as u64;
        assert_same(&chunk, &generated(at..end), &format!("{at}..{end}"));
        at = end;
    }
    assert_eq!(at, 16 * MIB);
    gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS >> 1);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("chunk");
        let end = at + chunk.len() as u64;
        assert_same(&chunk, &generated(at..end), &format!("{at}..{end}"));
        at = end;
    }
    assert_eq!(at, size);
}

/// After a restart, an object with resident blocks is served from them
/// with no request, and objects without are read with one GET each and no
/// HEAD: the size comes from the blocks' metadata or from the GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[expect(clippy::single_range_in_vec_init, reason = "lists of one byte range")]
async fn resident_object_after_a_restart_needs_no_head_or_get() {
    let store = Arc::new(TestStore::default());
    let a = Path::from("d/a.vortex");
    let b = Path::from("d/b.vortex");
    let c = Path::from("d/c.vortex");
    let (a_bytes, b_bytes, c_bytes) = (data(40, 3 * MIB), data(41, 2 * MIB), data(42, MIB));
    put(&store, a.as_ref(), &a_bytes).await;
    put(&store, b.as_ref(), &b_bytes).await;
    put(&store, c.as_ref(), &c_bytes).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    {
        let cache = NodeCache::open(config(tmp.path())).await.expect("open");
        let cached = cache.wrap(
            "s3://bucket/",
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            all_paths(),
        );
        let got = cached.get_range(&a, 0..3 * MIB).await.expect("read a");
        assert_same(&got, &a_bytes, "a");
        cache.wait_idle().await;
        cache.close().await.expect("close");
    }
    // The dropped cache releases the directory once its last task ends.
    let deadline = Instant::now() + Duration::from_secs(5);
    let cache = loop {
        match NodeCache::open(config(tmp.path())).await {
            Ok(cache) => break cache,
            Err(object_store_cache::Error::Locked { .. }) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(e) => panic!("reopen: {e:?}"),
        }
    };
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let calls = || {
        (
            store.heads.load(Ordering::SeqCst),
            store.gets.load(Ordering::SeqCst),
        )
    };
    let usize_of = |n: u64| usize::try_from(n).expect("usize");

    // Resident blocks: no request at all.
    let before = calls();
    let got = cached
        .get_ranges(&a, &[0..10, MIB..2 * MIB + 7])
        .await
        .expect("ranges of a");
    assert_same(&got[0], &a_bytes.slice(0..10), "a 0..10");
    assert_same(
        &got[1],
        &a_bytes.slice(usize_of(MIB)..usize_of(2 * MIB + 7)),
        "a block 1",
    );
    let got = cached.get_range(&a, 5..MIB).await.expect("range of a");
    assert_same(&got, &a_bytes.slice(5..usize_of(MIB)), "a 5..MiB");
    assert_eq!(calls(), before, "(HEADs, GETs) for resident blocks");

    // No resident blocks: one GET each, no HEAD, by `get_ranges` and by
    // `get_opts` (whose metadata comes from the GET).
    let got = cached.get_ranges(&b, &[0..2 * MIB]).await.expect("b");
    assert_same(&got[0], &b_bytes, "b");
    assert_eq!(calls(), (before.0, before.1 + 1), "(HEADs, GETs) for b");
    let result = cached
        .get_opts(&c, GetOptions::new().with_range(Some(0..MIB)))
        .await
        .expect("c");
    let want_meta = store.inner.head(&c).await.expect("head c");
    assert_eq!(result.meta.size, MIB);
    assert_eq!(result.meta.last_modified, want_meta.last_modified);
    assert_eq!(result.meta.e_tag, want_meta.e_tag);
    assert_same(&result.bytes().await.expect("c bytes"), &c_bytes, "c");
    assert_eq!(calls(), (before.0, before.1 + 2), "(HEADs, GETs) for c");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stats_count_blocks_bytes_and_errors() {
    let store = Arc::new(TestStore::default());
    let a = Path::from("d/a.vortex");
    let b = Path::from("d/b.vortex");
    let (a_bytes, b_bytes) = (data(43, 3 * MIB), data(44, 2 * MIB));
    put(&store, a.as_ref(), &a_bytes).await;
    put(&store, b.as_ref(), &b_bytes).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
    let failing = Arc::new(FaultStore::new(slabs));
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning::default(),
        Arc::clone(&failing) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let read = |p: &Path, r: Range<u64>| {
        let cached = Arc::clone(&cached);
        let p = p.clone();
        async move { cached.get_range(&p, r).await.expect("read") }
    };

    // A miss on three blocks, then hits on them.
    read(&a, 0..3 * MIB).await;
    cache.wait_idle().await;
    let s = cache.stats();
    assert_eq!((s.accesses, s.hits), (3, 0), "{s:?}");
    assert_eq!(s.fetched_bytes_query, 3 * MIB, "{s:?}");
    read(&a, 0..3 * MIB).await;
    read(&a, 10..20).await;
    let s = cache.stats();
    assert_eq!((s.accesses, s.hits), (7, 4), "{s:?}");
    assert_eq!(s.fetched_bytes_query, 3 * MIB, "{s:?}");

    // A miss on another object's two blocks.
    read(&b, 0..2 * MIB).await;
    cache.wait_idle().await;
    let s = cache.stats();
    assert_eq!((s.accesses, s.hits), (9, 4), "{s:?}");
    assert_eq!(s.fetched_bytes_query, 5 * MIB, "{s:?}");
    assert_eq!(s.entries, 5, "{s:?}");
    assert_eq!(s.used_bytes, 5 * (MIB + 4096), "{s:?}");
    assert_eq!(s.capacity_bytes, 1 << 30, "{s:?}");
    assert_eq!(
        (s.read_errors, s.fill_errors, s.evict_errors),
        (0, 0, 0),
        "{s:?}"
    );
    assert_eq!(cache.last_error(), None);

    // Eviction by reference.
    let evicted = cache
        .evict_unreferenced("s3://bucket/", &Path::from("d"), |p| *p != b)
        .await;
    assert_eq!(evicted, 2 * MIB);
    assert_eq!(cache.stats().evicted_bytes_unreferenced, 2 * MIB);

    // A corrupt entry is dropped and read from the store.
    let block0 = a_bytes.slice(0..usize::try_from(MIB).expect("MiB"));
    let (slab, at) = find_in_slabs(tmp.path(), &block0[..4096]);
    // The slab holds `block0` at `at`, so this writes `block0[100] ^ 0xFF`.
    flip_byte(&slab, at + 100, 0xFF);
    let got = read(&a, 0..MIB).await;
    assert_same(&got, &block0, "a block 0 after corruption");
    let s = cache.stats();
    assert_eq!(s.evicted_bytes_corrupt, MIB, "{s:?}");
    assert_eq!(s.read_errors, 1, "{s:?}");

    // A failing disk read is a fallback, and its error is reported.
    failing.fail_gets.store(true, Ordering::SeqCst);
    let got = read(&a, MIB..2 * MIB).await;
    assert_same(
        &got,
        &a_bytes
            .slice(usize::try_from(MIB).expect("MiB")..usize::try_from(2 * MIB).expect("2 MiB")),
        "a block 1",
    );
    assert_eq!(cache.stats().read_errors, 2);
    let last = cache.last_error().expect("an error");
    assert!(last.contains("injected read failure"), "{last}");
}

#[tokio::test]
#[expect(clippy::single_range_in_vec_init, reason = "lists of one byte range")]
async fn get_ranges_past_the_end_match_the_store() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("store");
    std::fs::create_dir_all(&root).expect("mkdir");
    let local: Arc<dyn ObjectStore> = Arc::new(
        object_store::local::LocalFileSystem::new_with_prefix(&root).expect("local store"),
    );
    let p = Path::from("d/a.vortex");
    let size = 3 * MIB;
    local
        .put(&p, PutPayload::from_bytes(data(45, size)))
        .await
        .expect("put");
    let cache = NodeCache::open(config(&tmp.path().join("cache")))
        .await
        .expect("open");
    let cached = cache.wrap("file:///store/", Arc::clone(&local), all_paths());
    // Fill the blocks, so the size is known and the bytes resident.
    cached.get_range(&p, 0..size).await.expect("fill");
    cache.wait_idle().await;
    for ranges in [
        vec![0..10, size - 5..size + 5],
        vec![size - 1..size + MIB],
        vec![size..size + 1],
        vec![0..size + 1],
    ] {
        let want = local.get_ranges(&p, &ranges).await;
        let got = cached.get_ranges(&p, &ranges).await;
        match (&want, &got) {
            (Err(w), Err(g)) => {
                assert_eq!(
                    std::mem::discriminant(w),
                    std::mem::discriminant(g),
                    "{ranges:?}: want {w}, got {g}"
                );
                assert_eq!(w.to_string(), g.to_string(), "{ranges:?}");
            }
            (Ok(w), Ok(g)) => assert_eq!(w, g, "{ranges:?}"),
            _ => panic!("{ranges:?}: want {want:?}, got {got:?}"),
        }
    }
}

/// The version a versioned store reports survives a restart: a read served
/// from resident blocks reports the store's version, not none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn version_survives_a_restart() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    store.versioned.store(true, Ordering::SeqCst);
    let p = Path::from("t/versioned.vortex");
    let bytes = data(50, 3 * MIB);
    put(&store, p.as_ref(), &bytes).await;
    let want = store.head(&p).await.expect("head").version;
    assert!(want.is_some(), "the store reports a version");
    {
        let cache = NodeCache::open(config(tmp.path())).await.expect("open");
        let cached = cache.wrap(
            "s3://bucket/",
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            all_paths(),
        );
        let result = cached.get(&p).await.expect("get");
        assert_eq!(result.meta.version, want, "first read");
        assert_same(&result.bytes().await.expect("bytes"), &bytes, "first read");
        cache.wait_idle().await;
    }
    let cache = loop {
        match NodeCache::open(config(tmp.path())).await {
            Ok(cache) => break cache,
            Err(object_store_cache::Error::Locked { .. }) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => panic!("reopen: {e}"),
        }
    };
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let gets = store.gets();
    let result = cached.get(&p).await.expect("get after a restart");
    assert_eq!(result.meta.version, want, "after a restart");
    assert_same(
        &result.bytes().await.expect("bytes"),
        &bytes,
        "after a restart",
    );
    assert_eq!(store.gets(), gets, "served from the cache");
}

/// On a versioned bucket, reads through the cache work with permission to
/// read only an object's current version: once a fetch reported the version,
/// later fills pin it by e-tag, never by version id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fills_need_no_permission_to_read_object_versions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    store.versioned.store(true, Ordering::SeqCst);
    store.deny_version_gets.store(true, Ordering::SeqCst);
    let p = Path::from("t/versioned.vortex");
    let bytes = data(51, 3 * MIB);
    put(&store, p.as_ref(), &bytes).await;
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    for i in 0..3 {
        let r = i * MIB..(i + 1) * MIB;
        let got = cached
            .get_range(&p, r.clone())
            .await
            .unwrap_or_else(|e| panic!("read of block {i}: {e}"));
        assert_same(&got, &slice(&bytes, r), "block read");
    }
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 3, "{:?}", cache.stats());
    assert_eq!(
        store.version_gets.load(Ordering::SeqCst),
        0,
        "GETs naming a version"
    );
}

/// A read miss never waits for the cache's disk: with every entry write
/// stuck, a read of far more blocks than the write queue holds still
/// returns all its bytes, and the fills that did not fit are dropped and
/// counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_miss_does_not_wait_for_the_write_queue() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
    let stuck = Arc::new(FaultStore {
        gate_puts: AtomicBool::new(true),
        ..FaultStore::new(slabs)
    });
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning::default(),
        Arc::clone(&stuck) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/big.vortex");
    // More blocks than the write queue (256) and the writes stuck at the
    // gate (4) hold.
    let bytes = data(52, 320 * MIB);
    put(&store, p.as_ref(), &bytes).await;
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let got = tokio::time::timeout(Duration::from_secs(10), async {
        cached
            .get(&p)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("bytes")
    })
    .await
    .expect("the read finishes while every entry write is stuck");
    assert_same(&got, &bytes, "whole object");
    let stats = cache.stats();
    assert!(
        stats.dropped_bytes_queue_full > 0,
        "fills that did not fit are counted: {stats:?}"
    );
    stuck.open_gate();
}

/// A small range fetched on a miss holds only its own bytes, not the GET's
/// buffer of up to 8 MiB, as a small resident read holds only its chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_miss_holds_only_its_own_bytes() {
    let store = Arc::new(TestStore::default());
    let path = Path::from("d/large.vortex");
    let bytes = data(44, 8 * MIB);
    put(&store, path.as_ref(), &bytes).await;
    let tmp = tempfile::tempdir().expect("tempdir");
    let cache = NodeCache::open(config(tmp.path())).await.expect("open");
    let cached = cache.wrap(
        "s3://bucket/",
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        all_paths(),
    );
    let range = 3 * MIB + 100..3 * MIB + 100 + 4096;
    let mut got = cached
        .get_ranges(&path, std::slice::from_ref(&range))
        .await
        .expect("read");
    assert_eq!(store.gets.load(Ordering::SeqCst), 1, "the range missed");
    let got = got.pop().expect("one range");
    assert_same(
        &got,
        &bytes.slice(
            usize::try_from(range.start).expect("start")..usize::try_from(range.end).expect("end"),
        ),
        "small miss",
    );
    // A slice of a larger buffer is not uniquely owned (the store keeps the
    // in-memory object), so only a copy converts.
    let held = got
        .try_into_mut()
        .map_err(|shared| format!("{} bytes share a larger buffer", shared.len()))
        .expect("the range owns its buffer outright");
    assert_eq!(
        held.capacity(),
        4096,
        "a 4 KiB miss holds {} bytes",
        held.capacity()
    );
    cache.wait_idle().await;
}
