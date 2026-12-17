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

//! The benchmark's test-only knobs in `testing::Tuning`: each one, set, changes
//! what the cache does, and its default is the shipped behaviour.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use object_store_cache::testing::{Eviction, Tuning, entry_len};
use object_store_cache::{NodeCache, NodeCacheConfig};

use crate::support::{
    MIB, TestStore, TestVolume, all_paths, assert_same, blocks_dir, data, open_retrying, put,
    slab_files, slab_names, slice,
};

async fn open(dir: &std::path::Path, budget: u64, tuning: Tuning) -> Arc<NodeCache> {
    let config = NodeCacheConfig {
        dir: dir.to_path_buf(),
        budget_bytes: budget,
        volume: Arc::new(TestVolume::roomy()),
        in_container: false,
        file_bytes: None,
    };
    open_retrying(config, tuning).await
}

fn wrap(cache: &Arc<NodeCache>, store: &Arc<TestStore>) -> Arc<dyn ObjectStore> {
    cache.wrap(
        "bucket",
        Arc::clone(store) as Arc<dyn ObjectStore>,
        all_paths(),
    )
}

fn dat_files(dir: &std::path::Path) -> usize {
    slab_names(&blocks_dir(dir))
        .iter()
        .filter(|n| {
            std::path::Path::new(n)
                .extension()
                .is_some_and(|e| e == "dat")
        })
        .count()
}

/// Reads every block of `path` (`len` bytes) through `cached`, one block per
/// read, and checks the bytes.
async fn read_blocks(cached: &Arc<dyn ObjectStore>, path: &str, want: &Bytes) {
    let path = Path::from(path);
    let len = want.len() as u64;
    for start in (0..len).step_by(usize::try_from(MIB).expect("MiB")) {
        let range = start..(start + MIB).min(len);
        let got = cached.get_range(&path, range.clone()).await.expect("read");
        assert_same(&got, &slice(want, range), path.as_ref());
    }
}

/// 12 one-MiB blocks fill two default slabs (an eighth of 64 MiB holds 7
/// entries), and four slabs of three entries each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slab_size_override_sets_the_slab_size() {
    let mut files = Vec::new();
    for slab_bytes in [None, Some(3 * entry_len(MIB))] {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let want = data(1, 12 * MIB);
        put(&store, "t/a.vortex", &want).await;
        let cache = open(
            dir.path(),
            64 * MIB,
            Tuning {
                slab_bytes,
                ..Tuning::default()
            },
        )
        .await;
        read_blocks(&wrap(&cache, &store), "t/a.vortex", &want).await;
        cache.wait_idle().await;
        assert_eq!(cache.stats().entries, 12);
        files.push(dat_files(dir.path()));
    }
    assert_eq!(files, vec![2, 4], "slab files: default, then 3-entry slabs");
}

/// `NodeCacheConfig::file_bytes` sets the size of new slab files: 12 one-MiB
/// blocks in 3-entry files make four files, none longer than the setting. A
/// reopen with 5-entry files serves every old block with no GET and writes a
/// new object's 10 blocks as two full 5-entry files (the automatic 8 MiB size
/// would give 7 + 3, the old size 3 + 3 + 3 + 1); a reopen with none serves
/// both objects with no GET. Old files keep their length.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_size_sets_new_files_and_old_files_keep_theirs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let want = data(1, 12 * MIB);
    let more = data(2, 10 * MIB);
    put(&store, "t/a.vortex", &want).await;
    put(&store, "t/b.vortex", &more).await;
    let file = 3 * entry_len(MIB);
    let open_with_size = |file_bytes: Option<u64>| {
        open_retrying(
            NodeCacheConfig {
                dir: dir.path().to_path_buf(),
                budget_bytes: 64 * MIB,
                volume: Arc::new(TestVolume::roomy()),
                in_container: false,
                file_bytes,
            },
            Tuning::default(),
        )
    };
    let files = || -> std::collections::BTreeMap<std::path::PathBuf, u64> {
        slab_files(&blocks_dir(dir.path()), "dat")
            .into_iter()
            .collect()
    };

    let cache = open_with_size(Some(file)).await;
    let cached = wrap(&cache, &store);
    read_blocks(&cached, "t/a.vortex", &want).await;
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 12);
    cache.close().await.expect("close");
    drop((cached, cache));
    let first = files();
    assert_eq!(first.len(), 4, "four 3-entry files: {first:?}");
    assert!(
        first.values().all(|len| *len <= file),
        "{first:?} within {file}"
    );

    let cache = open_with_size(Some(5 * entry_len(MIB))).await;
    let cached = wrap(&cache, &store);
    let before = store.gets();
    read_blocks(&cached, "t/a.vortex", &want).await;
    assert_eq!(store.gets(), before, "old blocks served with no GET");
    read_blocks(&cached, "t/b.vortex", &more).await;
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 22);
    cache.close().await.expect("close");
    drop((cached, cache));
    let second = files();
    let new: Vec<u64> = second
        .iter()
        .filter(|(path, _)| !first.contains_key(*path))
        .map(|(_, len)| *len)
        .collect();
    assert_eq!(
        new,
        vec![5 * entry_len(MIB); 2],
        "two full 5-entry files of the new size"
    );
    for (path, len) in &first {
        assert_eq!(second.get(path), Some(len), "{path:?} keeps its length");
    }

    let cache = open_with_size(None).await;
    let cached = wrap(&cache, &store);
    let before = store.gets();
    read_blocks(&cached, "t/a.vortex", &want).await;
    read_blocks(&cached, "t/b.vortex", &more).await;
    assert_eq!(store.gets(), before, "every block served with no GET");
    cache.close().await.expect("close");
    drop((cached, cache));
    assert_eq!(files(), second, "files on disk keep their length");
}

/// A file size over an eighth of the budget, not a multiple of 4 KiB, or too
/// small for one entry is refused; an eighth and exactly one entry are
/// accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_size_is_validated() {
    let budget = 64 * MIB;
    let mut seen = Vec::new();
    for file in [
        budget / 8 + 4096,
        budget / 8 + 1,
        4096,
        4 * MIB + 1,
        budget / 8,
        entry_len(MIB),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = NodeCacheConfig {
            dir: dir.path().to_path_buf(),
            budget_bytes: budget,
            volume: Arc::new(TestVolume::roomy()),
            in_container: false,
            file_bytes: Some(file),
        };
        let result = object_store_cache::testing::open_with(config, Tuning::default()).await;
        seen.push(matches!(
            result,
            Err(object_store_cache::Error::InvalidConfig { .. })
        ));
        if let Ok(cache) = result {
            cache.close().await.expect("close");
        }
    }
    assert_eq!(seen, vec![true, true, true, true, false, false]);
}

/// An upload through the wrapper is copied into the cache by default and not
/// at all with write-through off, so its first read fetches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_through_off_copies_no_upload() {
    let mut seen = Vec::new();
    for write_through in [true, false] {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let cache = open(
            dir.path(),
            64 * MIB,
            Tuning {
                write_through,
                ..Tuning::default()
            },
        )
        .await;
        let cached = wrap(&cache, &store);
        let want = data(2, 3 * MIB);
        cached
            .put(
                &Path::from("t/new.vortex"),
                PutPayload::from_bytes(want.clone()),
            )
            .await
            .expect("put");
        cache.wait_idle().await;
        let stats = cache.stats();
        read_blocks(&cached, "t/new.vortex", &want).await;
        seen.push((stats.written_through_bytes, stats.fill_bytes, store.gets()));
    }
    assert_eq!(
        seen,
        vec![(3 * MIB, 3 * MIB, 0), (0, 0, 3)],
        "(written through, filled, GETs of the first read): on, then off"
    );
}

/// With write-through off nothing is queued for the upload's blocks, so a read
/// that arrives right after the commit fetches and stores them: the second
/// read needs no GET.
#[tokio::test(flavor = "current_thread")]
async fn write_through_off_first_read_after_commit_stores_what_it_fetched() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let cache = open(
        dir.path(),
        64 * MIB,
        Tuning {
            write_through: false,
            ..Tuning::default()
        },
    )
    .await;
    let cached = wrap(&cache, &store);
    let want = data(2, 3 * MIB);
    cached
        .put(
            &Path::from("t/new.vortex"),
            PutPayload::from_bytes(want.clone()),
        )
        .await
        .expect("put");
    read_blocks(&cached, "t/new.vortex", &want).await;
    cache.wait_idle().await;
    let first_gets = store.gets();
    assert_eq!(
        cache.stats().fill_bytes,
        3 * MIB,
        "bytes the first read stored"
    );
    read_blocks(&cached, "t/new.vortex", &want).await;
    assert_eq!(
        (first_gets, store.gets() - first_gets),
        (3, 0),
        "(GETs of the first read, GETs of the second read)"
    );
}

/// Eight concurrent cold reads of one block: one GET with single flight, one
/// per read without.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_flight_off_fetches_once_per_read() {
    let mut seen = Vec::new();
    for single_flight in [true, false] {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let want = data(3, MIB);
        put(&store, "t/a.vortex", &want).await;
        *store.get_delay.lock() = Duration::from_millis(200);
        let cache = open(
            dir.path(),
            64 * MIB,
            Tuning {
                single_flight,
                ..Tuning::default()
            },
        )
        .await;
        let cached = wrap(&cache, &store);
        let reads = (0..8u64).map(|i| {
            let cached = Arc::clone(&cached);
            async move {
                cached
                    .get_range(&Path::from("t/a.vortex"), i * 1024..i * 1024 + 100)
                    .await
                    .expect("read")
            }
        });
        for (i, got) in futures::future::join_all(reads).await.iter().enumerate() {
            let start = i as u64 * 1024;
            assert_same(got, &slice(&want, start..start + 100), "concurrent read");
        }
        seen.push((store.gets(), cache.stats().hits));
    }
    assert_eq!(seen, vec![(1, 7), (8, 0)], "(GETs, hits): on, then off");
}

/// A cold 4 MiB read is one ranged GET by default; with merging and read-ahead
/// off (largest GET one block, one GET in flight) it is one GET per block.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_off_fetches_one_block_per_get() {
    let mut gets = Vec::new();
    for merge in [true, false] {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let want = data(4, 4 * MIB);
        put(&store, "t/a.vortex", &want).await;
        let tuning = if merge {
            Tuning::default()
        } else {
            Tuning {
                max_get_bytes: MIB,
                gets_in_flight: 1,
                ..Tuning::default()
            }
        };
        let cache = open(dir.path(), 64 * MIB, tuning).await;
        let got = wrap(&cache, &store)
            .get_range(&Path::from("t/a.vortex"), 0..4 * MIB)
            .await
            .expect("read");
        assert_same(&got, &want, "4 MiB read");
        gets.push(store.gets());
    }
    assert_eq!(gets, vec![1, 4], "GETs: merged, then one per block");
}

/// Slabs of three blocks under a budget of four, one object per slab. `a` is
/// read five times, `b` three, `c` and `d` once, then `a` once more (a hit),
/// and `e` forces one reclaim. By value per byte the coldest slab goes (`c`),
/// by recency the one read longest ago (`b`); oldest-first would take `a`.
/// Then `a` and `b` are read again, counting GETs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn least_recently_read_reclaims_the_slab_read_longest_ago() {
    let mut refetched = Vec::new();
    for eviction in [Eviction::ValuePerByte, Eviction::LeastRecentlyRead] {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let objects: Vec<(String, Bytes)> = ["a", "b", "c", "d", "e"]
            .iter()
            .enumerate()
            .map(|(i, n)| (format!("t/{n}.vortex"), data(10 + i as u64, 3 * MIB)))
            .collect();
        for (p, b) in &objects {
            put(&store, p, b).await;
        }
        let slab = 3 * entry_len(MIB);
        let cache = open(
            dir.path(),
            4 * slab,
            Tuning {
                slab_bytes: Some(slab),
                eviction,
                ..Tuning::default()
            },
        )
        .await;
        let cached = wrap(&cache, &store);
        for i in [0, 0, 0, 0, 0, 1, 1, 1, 2, 3, 0, 4] {
            read_blocks(&cached, &objects[i].0, &objects[i].1).await;
            cache.wait_idle().await;
        }
        assert!(cache.stats().evicted_bytes_size > 0, "a slab was reclaimed");
        let mut gets = Vec::new();
        for i in [0, 1] {
            let before = store.gets();
            read_blocks(&cached, &objects[i].0, &objects[i].1).await;
            cache.wait_idle().await;
            gets.push(store.gets() - before);
        }
        refetched.push(gets);
    }
    assert_eq!(
        refetched,
        vec![vec![0, 0], vec![0, 3]],
        "GETs re-reading a, then b: value per byte, then least recently read"
    );
}

/// A slab override larger than half the budget, not a multiple of 4 KiB, or
/// too small for one entry is refused; one that fits is accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slab_size_override_is_validated() {
    let budget = 64 * MIB;
    let mut seen = Vec::new();
    for slab in [
        budget / 2 + 4096,
        budget / 2 + 1,
        4096,
        budget / 2,
        3 * entry_len(MIB),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = NodeCacheConfig {
            dir: dir.path().to_path_buf(),
            budget_bytes: budget,
            volume: Arc::new(TestVolume::roomy()),
            in_container: false,
            file_bytes: None,
        };
        let tuning = Tuning {
            slab_bytes: Some(slab),
            ..Tuning::default()
        };
        let result = object_store_cache::testing::open_with(config, tuning).await;
        seen.push(matches!(
            result,
            Err(object_store_cache::Error::InvalidConfig { .. })
        ));
        if let Ok(cache) = result {
            cache.close().await.expect("close");
        }
    }
    assert_eq!(
        seen,
        vec![true, true, true, false, false],
        "refused: over half the budget, unaligned, too small; accepted: half, three entries"
    );
}
