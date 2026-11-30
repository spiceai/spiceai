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

//! `cache-bench selftest`: the disk cache's correctness rules, checked against
//! a scratch directory. Each check was seen failing with its rule removed.

use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::{Context, Result, bail};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use vortex_datafusion::SegmentDiskTier as _;

use crate::column_map::ColumnMap;
use crate::disk_cache::{Admission, CachedStore, Completion, DiskCache, DiskCacheOptions, Readahead};
use crate::modeled::{ModeledStore, Profile, Regions, TailPolicy};
use crate::seg_disk::{SegDisk, SegDiskTier, SegOptions, SegStore, seg_key};

fn opts(reuse: bool) -> DiskCacheOptions {
    DiskCacheOptions {
        block: 1024,
        budget_bytes: 1 << 30,
        reuse,
        completion: Completion::Off,
        admission: Admission::All,
        column_aware: false,
        bg_inflight: 8,
        bg_pause: true,
        page_cache: crate::page_cache::PageCache::Use,
        readahead: crate::disk_cache::Readahead::Off,
        eviction: crate::disk_cache::Eviction::TinyLfu,
        ra_window: 16,
        ra_inflight: 24,
        protected_pct: 0,
    }
}

async fn open(raw: &Arc<dyn ObjectStore>, id: &str, dir: &FsPath, reuse: bool) -> Result<Arc<DiskCache>> {
    Ok(DiskCache::open(Arc::clone(raw), id, dir.to_path_buf(), &opts(reuse)).await?)
}

pub async fn selftest(dir: PathBuf) -> Result<()> {
    if dir.exists() {
        std::fs::remove_dir_all(&dir)?;
    }
    let bucket = dir.join("bucket");
    let cache = dir.join("cache");
    std::fs::create_dir_all(&bucket)?;
    let raw: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&bucket)?);
    let check = |name: &str, ok: bool| {
        println!("{} {name}", if ok { "PASS" } else { "FAIL" });
        ok
    };
    let mut all = true;
    let blob = |byte: u8, len: usize| bytes::Bytes::from(vec![byte; len]);

    // 1. The head is mutable: a same-size overwrite must be seen at once.
    let head = Path::from("ds/head");
    raw.put(&head, PutPayload::from(blob(1, 4096))).await?;
    let d = open(&raw, "s3://t", &cache, false).await?;
    let store = CachedStore(Arc::clone(&d));
    let a = store.get_range(&head, 0..4096).await?;
    raw.put(&head, PutPayload::from(blob(2, 4096))).await?;
    let b = store.get_range(&head, 0..4096).await?;
    all &= check("head is read from the store after a same-size overwrite", a[0] == 1 && b[0] == 2);

    // 2. A data file is served from the cache with the stored bytes, across block
    //    boundaries, and a second read makes no fetch.
    let file = Path::from("ds/data/0001.vortex");
    let content: Vec<u8> = (0..10_000u32).map(|i| u8::try_from(i % 251).unwrap_or(0)).collect();
    raw.put(&file, PutPayload::from(bytes::Bytes::from(content.clone()))).await?;
    let r1 = store.get_range(&file, 1000..9000).await?;
    let fetched = d.stats.fetched_bytes.load(Ordering::Relaxed);
    let r2 = store.get_range(&file, 1500..8500).await?;
    let fetched2 = d.stats.fetched_bytes.load(Ordering::Relaxed);
    all &= check(
        "cached bytes equal the stored bytes",
        r1[..] == content[1000..9000] && r2[..] == content[1500..8500],
    );
    all &= check("a resident range makes no fetch", fetched2 == fetched);

    // 3. A restart keeps the entries and serves the same bytes without fetching.
    drop(store);
    drop(d);
    let d = open(&raw, "s3://t", &cache, true).await?;
    let store = CachedStore(Arc::clone(&d));
    let r3 = store.get_range(&file, 0..10_000).await;
    let refetched = d.stats.fetched_bytes.load(Ordering::Relaxed);
    all &= check(
        "a restarted cache serves resident bytes",
        r3.as_ref().is_ok_and(|r| r[1024..8192] == content[1024..8192]),
    );
    all &= check("after a restart only non-resident blocks are fetched", refetched <= 2 * 1024 + 10_000 - 9216);

    // 4. A damaged entry is a miss, not wrong bytes.
    for e in std::fs::read_dir(&cache)? {
        let p = e?.path();
        std::fs::write(&p, b"x")?;
    }
    let r4 = store.get_range(&file, 2000..3000).await?;
    all &= check("a truncated entry falls back to the store", r4[..] == content[2000..3000]);

    // 5. A failed fill (cache directory not writable) is a miss, never a failed read.
    drop(store);
    drop(d);
    let ro = dir.join("ro-cache");
    std::fs::create_dir_all(&ro)?;
    let d = open(&raw, "s3://t", &ro, true).await?;
    let mut perm = std::fs::metadata(&ro)?.permissions();
    perm.set_readonly(true);
    std::fs::set_permissions(&ro, perm.clone())?;
    let store = CachedStore(Arc::clone(&d));
    let r5 = store.get_range(&file, 0..5000).await;
    #[expect(clippy::permissions_set_readonly_false, reason = "restores the scratch directory the check made read-only")]
    perm.set_readonly(false);
    std::fs::set_permissions(&ro, perm)?;
    all &= check(
        "a read succeeds when the cache cannot be written",
        r5.as_ref().is_ok_and(|r| r[..] == content[0..5000]) && d.stats.fallback_reads.load(Ordering::Relaxed) >= 1,
    );

    // 6. Two stores with the same path never share entries.
    let other_bucket = dir.join("bucket2");
    std::fs::create_dir_all(&other_bucket)?;
    let other: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&other_bucket)?);
    other.put(&file, PutPayload::from(blob(7, 10_000))).await?;
    let shared = dir.join("shared-cache");
    let d1 = open(&raw, "s3://t", &shared, false).await?;
    let _ = CachedStore(d1).get_range(&file, 0..4096).await?;
    let d2 = open(&other, "s3://other", &shared, true).await?;
    let r6 = CachedStore(d2).get_range(&file, 0..4096).await?;
    all &= check("same path in another store is a different entry", r6.iter().all(|b| *b == 7));

    // 7. Page-cache bypass (`page_cache=off`): the same bytes, across block
    //    boundaries and after a restart.
    if crate::page_cache::ensure_supported().is_ok() {
        let nc = dir.join("nocache-cache.noindex");
        let o = |reuse| DiskCacheOptions {
            page_cache: crate::page_cache::PageCache::Bypass,
            ..opts(reuse)
        };
        let d = DiskCache::open(Arc::clone(&raw), "s3://t", nc.clone(), &o(false)).await?;
        let a = CachedStore(d).get_range(&file, 700..9300).await?;
        let d = DiskCache::open(Arc::clone(&raw), "s3://t", nc, &o(true)).await?;
        let b = CachedStore(Arc::clone(&d)).get_range(&file, 0..10_000).await?;
        all &= check(
            "with the page-cache bypass, bytes equal the stored bytes, also after a restart",
            a[..] == content[700..9300] && b[..] == content[..] && d.stats.hit_bytes.load(Ordering::Relaxed) > 0,
        );
    }

    // 8. Admission class `bypass`: a read larger than budget/8 returns the
    //    stored bytes, across block boundaries, and admits nothing; a small
    //    read is admitted as usual.
    let big = Path::from("ds/data/0002.vortex");
    let big_content: Vec<u8> = (0..100_000u32).map(|i| u8::try_from(i % 241).unwrap_or(0)).collect();
    raw.put(&big, PutPayload::from(bytes::Bytes::from(big_content.clone()))).await?;
    let adm = |admission, reuse| DiskCacheOptions {
        budget_bytes: 64 * 1024,
        admission,
        ..opts(reuse)
    };
    let d = DiskCache::open(Arc::clone(&raw), "s3://t", dir.join("bypass-cache"), &adm(Admission::Bypass, false)).await?;
    let st = CachedStore(Arc::clone(&d));
    d.begin_query();
    let small = st.get_range(&big, 100..2000).await?;
    let entries_small = d.entries().await;
    d.begin_query();
    let large = st.get_range(&big, 1500..60_000).await?;
    all &= check(
        "a large read with admission=bypass returns the stored bytes and admits nothing",
        small[..] == big_content[100..2000]
            && large[..] == big_content[1500..60_000]
            && entries_small == 2
            && d.entries().await == entries_small
            && d.stats.transient_bytes.load(Ordering::Relaxed) > 0,
    );

    // 9. Admission class `probation`: a read past budget/8 within one query
    //    is admitted to probation and serves the stored bytes; a later small
    //    query read of a probation block promotes it and still serves the
    //    stored bytes, also after a restart.
    let pdir = dir.join("probation-cache");
    let d = DiskCache::open(Arc::clone(&raw), "s3://t", pdir.clone(), &adm(Admission::Probation, false)).await?;
    let st = CachedStore(Arc::clone(&d));
    d.begin_query();
    let first = st.get_range(&big, 0..6000).await?;
    let a = st.get_range(&big, 10_000..14_000).await?;
    let in_probation = d.probation_bytes().await;
    d.begin_query();
    let b = st.get_range(&big, 10_500..11_500).await?;
    let promoted = d.stats.promotions.load(Ordering::Relaxed);
    drop(st);
    drop(d);
    let d = DiskCache::open(Arc::clone(&raw), "s3://t", pdir, &adm(Admission::Probation, true)).await?;
    let fetched_before = d.stats.fetched_bytes.load(Ordering::Relaxed);
    d.begin_query();
    let c = CachedStore(Arc::clone(&d)).get_range(&big, 10_000..14_000).await?;
    all &= check(
        "with admission=probation, large reads go to probation, a query hit promotes, bytes stay equal",
        first[..] == big_content[0..6000]
            && a[..] == big_content[10_000..14_000]
            && b[..] == big_content[10_500..11_500]
            && c[..] == big_content[10_000..14_000]
            && d.stats.large_reads.load(Ordering::Relaxed) == 0
            && in_probation > 0
            && promoted >= 1
            && d.stats.fetched_bytes.load(Ordering::Relaxed) == fetched_before,
    );

    // 10. A fill the index rejects or evicts before the request reads it back
    //     (a budget far smaller than the read) is served from the bytes the
    //     fill downloaded: the store sees each byte once, and the bytes equal
    //     the stored bytes.
    let counted = Arc::new(ModeledStore::new(
        Arc::clone(&raw),
        Profile::by_name("none").context("profile none")?,
        0,
    ));
    let tiny = DiskCacheOptions {
        budget_bytes: 4 * 1024,
        ..opts(false)
    };
    let d = DiskCache::open(
        Arc::clone(&counted) as Arc<dyn ObjectStore>,
        "s3://t",
        dir.join("tiny-cache"),
        &tiny,
    )
    .await?;
    let st = CachedStore(Arc::clone(&d));
    let whole = st.get_range(&big, 0..100_000).await?;
    let part = st.get_range(&big, 30_500..70_500).await?;
    let (_, get_bytes, _, _) = counted.stats.snapshot();
    let resident = d.entries().await;
    println!("  (check 10: store bytes {get_bytes}, entries left {resident} of 98)");
    all &= check(
        "a fill evicted before its read-back is served from the downloaded bytes, fetched once",
        whole[..] == big_content[..]
            && part[..] == big_content[30_500..70_500]
            && resident < 98
            && get_bytes <= 100_000 + 41 * 1024,
    );

    all &= check(
        "sequential readahead fetches the next blocks; reading them is served from resident blocks; bytes equal",
        sequential_check(&raw, &dir, &big, &big_content).await?,
    );
    all &= check(
        "with a protected class, the last block survives eviction pressure and a restart; bytes equal",
        protected_check(&raw, &dir, &big, &big_content).await?,
    );
    all &= check(
        "with a heavy tail, retry and hedge send second attempts, return the stored bytes, and cut slow requests",
        tail_check(&raw, &big, &big_content).await?,
    );

    // 14. On a real Vortex file (needs `<CACHE_BENCH_DATA_DIR>/lineitem_engine`):
    //     column readahead fetches the next ranges of a column read twice in
    //     order, a later read of them is served from resident blocks, bytes
    //     equal; and the modeled store counts a footer GET, a zone-map GET and
    //     a data GET by region.
    match std::env::var_os("CACHE_BENCH_DATA_DIR").map(PathBuf::from) {
        Some(data) if data.join("lineitem_engine").is_dir() => {
            all &= check(
                "column readahead on a Vortex file fetches the column's next ranges; GETs counted by region",
                vortex_checks(&data, &dir).await?,
            );
        }
        _ => println!("SKIP column readahead and region counters (no CACHE_BENCH_DATA_DIR/lineitem_engine)"),
    }

    // 16. On the same Vortex file: prefetch at open of the footer and zone-map
    //     blocks (A11e) puts them in the main index, also under bypass
    //     admission (nothing left in probation), and a later read of the
    //     footer and of every zone map makes no GET and returns the stored
    //     bytes.
    match std::env::var_os("CACHE_BENCH_DATA_DIR").map(PathBuf::from) {
        Some(data) if data.join("lineitem_engine").is_dir() => {
            all &= check(
                "footer and zone-map prefetch at open: main index, no GET on a later read of them; bytes equal",
                meta_check(&data, &dir).await?,
            );
        }
        _ => println!("SKIP footer and zone-map prefetch (no CACHE_BENCH_DATA_DIR/lineitem_engine)"),
    }

    // 17. The segment tier (`seg`) on the same Vortex file: a footer read is
    //     served from the tail entry (no GET the second time); a merged read
    //     writes every whole segment inside it (neighbours), each served with
    //     its stored bytes and alignment; a restart keeps segments and tail
    //     and serves them without a GET; a damaged segment entry is a miss;
    //     past budget/8 within one query nothing is admitted (bypass), and the
    //     next query admits again; column-aware prefetch at open fetches the
    //     file-level metadata only, then every segment of a column once a
    //     query reads it, and none of another column.
    // 18. Block cache with completion off, prefetch at open and column-aware:
    //     a column read after open is fetched for every opened file.
    match std::env::var_os("CACHE_BENCH_DATA_DIR").map(PathBuf::from) {
        Some(data) if data.join("lineitem_engine").is_dir() => {
            all &= check(
                "segment tier: tails, neighbours, restart, damaged entry, bypass, column-aware prefetch; bytes equal",
                seg_check(&data, &dir).await?,
            );
            all &= check(
                "block cache, completion off + prefetch at open + column-aware: a column read later is fetched for every opened file",
                reprefetch_check(&data).await?,
            );
        }
        _ => println!("SKIP segment tier and column re-prefetch (no CACHE_BENCH_DATA_DIR/lineitem_engine)"),
    }

    println!("{}", if all { "ALL PASS" } else { "SOME FAILED" });
    if !all {
        bail!("selftest failed");
    }
    Ok(())
}

/// Polls `cond` every 10 ms for up to 5 s (background work in a check).
async fn wait_for(cond: impl Fn() -> bool) {
    for _ in 0..500 {
        if cond() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Check 14 on the first file of `<data>/lineitem_engine`.
async fn vortex_checks(data: &FsPath, dir: &FsPath) -> Result<bool> {
    let raw: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(data)?);
    let mut files: Vec<PathBuf> = std::fs::read_dir(data.join("lineitem_engine"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "vortex"))
        .collect();
    files.sort();
    let file = files.first().context("no Vortex file in lineitem_engine")?;
    let name = file.file_name().context("file name")?.to_string_lossy().to_string();
    let loc = Path::from(format!("lineitem_engine/{name}"));
    let size = std::fs::metadata(file)?.len();
    let content = std::fs::read(file)?;
    let map = ColumnMap::read(&raw, &loc, size).await?;

    // Region counters: one GET each of the footer, a zone-map range and a
    // data range that overlaps neither.
    let counted = Arc::new(ModeledStore::new(Arc::clone(&raw), Profile::by_name("none").context("profile none")?, 0));
    counted.set_regions(std::collections::HashMap::from([(
        loc.clone(),
        Regions {
            footer: map.tail.clone(),
            stats: map.stats.clone(),
        },
    )]));
    let overlaps = |r: &std::ops::Range<u64>| {
        map.stats.iter().any(|s| s.start < r.end && r.start < s.end) || (map.tail.start < r.end && r.start < map.tail.end)
    };
    let stats_range = map.stats.first().cloned().context("no zone maps in the file")?;
    let data_range = map
        .ranges
        .iter()
        .flatten()
        .find(|r| !overlaps(r))
        .cloned()
        .context("no data range outside the zone maps")?;
    counted.get_range(&loc, map.tail.clone()).await?;
    counted.get_range(&loc, stats_range).await?;
    counted.get_range(&loc, data_range).await?;
    let reg = counted.stats.regions_snapshot();
    let regions_ok = reg[0] == 1 && reg[1] == 1 && reg[2] == 1;

    // Column readahead: read ranges 0 and 1 of the column with the most
    // ranges; the next `ra_window` (4) ranges are fetched in the background.
    let c = (0..map.names.len()).max_by_key(|c| map.ranges[*c].len()).context("no columns")?;
    let ranges = &map.ranges[c];
    anyhow::ensure!(ranges.len() >= 8, "column {} has {} ranges", map.names[c], ranges.len());
    let d = DiskCache::open(
        Arc::clone(&raw),
        "s3://t",
        dir.join("colra-cache"),
        &DiskCacheOptions {
            block: 64 * 1024,
            readahead: Readahead::Column,
            ra_window: 4,
            ..opts(false)
        },
    )
    .await?;
    let st = CachedStore(Arc::clone(&d));
    let mut equal = true;
    for r in &ranges[..2] {
        let b = st.get_range(&loc, r.clone()).await?;
        equal &= b[..] == content[usize::try_from(r.start)?..usize::try_from(r.end)?];
    }
    let target: u64 = ranges[2..6].iter().map(|r| r.end - r.start).sum();
    wait_for(|| d.stats.readahead_bytes.load(Ordering::Relaxed) >= target).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let hits = d.stats.hit_bytes.load(Ordering::Relaxed);
    for r in &ranges[2..6] {
        let b = st.get_range(&loc, r.clone()).await?;
        equal &= b[..] == content[usize::try_from(r.start)?..usize::try_from(r.end)?];
    }
    let ahead = d.stats.readahead_bytes.load(Ordering::Relaxed);
    let served = d.stats.hit_bytes.load(Ordering::Relaxed) - hits;
    println!(
        "  (check 14: GETs by region [footer, zone maps, data] {:?}; column {} readahead {ahead} B for {target} B in ranges 2..6; served from resident blocks by reading them: {served} B)",
        &reg[..3],
        map.names[c],
    );
    Ok(regions_ok && equal && ahead >= target && served == target)
}

/// The first Vortex file of `<data>/lineitem_engine`: its path in the store,
/// size and bytes.
fn first_vortex_file(data: &FsPath) -> Result<(Path, u64, Vec<u8>)> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(data.join("lineitem_engine"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "vortex"))
        .collect();
    files.sort();
    let file = files.first().context("no Vortex file in lineitem_engine")?;
    let name = file.file_name().context("file name")?.to_string_lossy().to_string();
    Ok((Path::from(format!("lineitem_engine/{name}")), std::fs::metadata(file)?.len(), std::fs::read(file)?))
}

/// Check 16 on the first file of `<data>/lineitem_engine`.
async fn meta_check(data: &FsPath, dir: &FsPath) -> Result<bool> {
    let raw: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(data)?);
    let (loc, size, content) = first_vortex_file(data)?;
    let map = ColumnMap::read(&raw, &loc, size).await?;
    let counted = Arc::new(ModeledStore::new(Arc::clone(&raw), Profile::by_name("none").context("profile none")?, 0));
    let d = DiskCache::open(
        Arc::clone(&counted) as Arc<dyn ObjectStore>,
        "s3://t",
        dir.join("meta-cache"),
        &DiskCacheOptions {
            // Small blocks, so the footer read that builds the column map
            // does not already cover the zone maps.
            block: 4 * 1024,
            budget_bytes: 64 << 20,
            admission: Admission::Bypass,
            ..opts(false)
        },
    )
    .await?;
    d.prefetch_meta(std::slice::from_ref(&loc)).await?;
    // Before any query read: a query hit would promote a probation block.
    // Blocks the footer read touched outside the footer and the zone maps may
    // stay in probation; those of the two regions must be in the main index.
    let in_main = map.stats.iter().chain(std::iter::once(&map.tail)).all(|r| d.in_main_index(&loc, size, r));
    let probation = d.probation_bytes().await;
    let (gets_before, ..) = counted.stats.snapshot();
    let st = CachedStore(Arc::clone(&d));
    let mut equal = true;
    for r in map.stats.iter().chain(std::iter::once(&map.tail)) {
        let b = st.get_range(&loc, r.clone()).await?;
        equal &= b[..] == content[usize::try_from(r.start)?..usize::try_from(r.end)?];
    }
    let (gets_after, ..) = counted.stats.snapshot();
    let fetched = d.stats.meta_fill_bytes.load(Ordering::Relaxed);
    println!(
        "  (check 16: {} zone-map ranges and the footer; prefetched {fetched} B; GETs on reading them {}; all of their blocks in the main index after the prefetch: {in_main}; probation {probation} B)",
        map.stats.len(),
        gets_after - gets_before,
    );
    // A file that is not Vortex (no footer to read): only its last block is
    // fetched, and it goes to the main index too.
    let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let blob = Path::from("x/not-vortex.bin");
    mem.put(&blob, PutPayload::from(vec![5u8; 10_000])).await?;
    let d2 = DiskCache::open(
        Arc::clone(&mem),
        "s3://m",
        dir.join("meta-cache-2"),
        &DiskCacheOptions {
            block: 4 * 1024,
            budget_bytes: 64 << 20,
            admission: Admission::Bypass,
            ..opts(false)
        },
    )
    .await?;
    d2.prefetch_meta(std::slice::from_ref(&blob)).await?;
    let last_in_main = d2.in_main_index(&blob, 10_000, &(8192..10_000));
    println!("  (check 16: last block of a non-Vortex object in the main index: {last_in_main})");
    Ok(equal && gets_after == gets_before && in_main && fetched > 0 && last_in_main)
}

/// Check 11. Sequential readahead: forward adjacent reads fetch the next
/// blocks ahead of the reader, a later read of them is served from resident
/// blocks, and the bytes equal the stored bytes.
async fn sequential_check(raw: &Arc<dyn ObjectStore>, dir: &FsPath, big: &Path, content: &[u8]) -> Result<bool> {
    let cache = DiskCache::open(
        Arc::clone(raw),
        "s3://t",
        dir.join("seq-cache"),
        &DiskCacheOptions {
            readahead: Readahead::Sequential,
            ..opts(false)
        },
    )
    .await?;
    let st = CachedStore(Arc::clone(&cache));
    let mut equal = true;
    for start in [0u64, 1024, 2048] {
        let got = st.get_range(big, start..start + 1024).await?;
        equal &= got[..] == content[usize::try_from(start)?..usize::try_from(start + 1024)?];
    }
    let stats = &cache.stats;
    wait_for(|| stats.readahead_runs.load(Ordering::Relaxed) >= 2 && stats.readahead_bytes.load(Ordering::Relaxed) >= 4 * 1024).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let hits = stats.hit_bytes.load(Ordering::Relaxed);
    let ahead = stats.readahead_bytes.load(Ordering::Relaxed);
    let later = st.get_range(big, 3072..6144).await?;
    Ok(equal && later[..] == content[3072..6144] && ahead >= 4 * 1024 && stats.hit_bytes.load(Ordering::Relaxed) - hits == 3072)
}

/// Check 12. Protected class: the last block of an object stays resident while
/// repeated reads of the rest overflow a small budget, also after a restart,
/// and serves the stored bytes.
async fn protected_check(raw: &Arc<dyn ObjectStore>, dir: &FsPath, big: &Path, content: &[u8]) -> Result<bool> {
    let pdir = dir.join("pin-cache");
    let options = |reuse| DiskCacheOptions {
        budget_bytes: 50 * 1024,
        protected_pct: 2,
        ..opts(reuse)
    };
    let cache = DiskCache::open(Arc::clone(raw), "s3://t", pdir.clone(), &options(false)).await?;
    let st = CachedStore(Arc::clone(&cache));
    let first = st.get_range(big, 99_500..100_000).await?;
    for _ in 0..3 {
        for start in (0..99_000).step_by(3000) {
            st.get_range(big, start..start + 3000).await?;
        }
    }
    let fetched = cache.stats.fetched_bytes.load(Ordering::Relaxed);
    let second = st.get_range(big, 99_350..100_000).await?;
    let kept = cache.stats.fetched_bytes.load(Ordering::Relaxed) == fetched;
    drop(st);
    drop(cache);
    let cache = DiskCache::open(Arc::clone(raw), "s3://t", pdir, &options(true)).await?;
    let third = CachedStore(Arc::clone(&cache)).get_range(big, 99_400..100_000).await?;
    Ok(first[..] == content[99_500..]
        && second[..] == content[99_350..]
        && third[..] == content[99_400..]
        && kept
        && cache.pinned_bytes().await > 0
        && cache.stats.fetched_bytes.load(Ordering::Relaxed) == 0)
}

/// Check 13. Tail policies on the modeled store: with a heavy tail, `Retry`
/// re-sends every slow first attempt and `Hedge` sends second attempts that
/// win; both return the stored bytes, and both have fewer slow requests than
/// no policy on the same seed.
async fn tail_check(raw: &Arc<dyn ObjectStore>, big: &Path, content: &[u8]) -> Result<bool> {
    let fast_tail = Profile {
        name: "selftest-tail",
        modeled: true,
        median_ms: 1.0,
        p99_ms: 2.0,
        per_request_mb_s: 1.0e6,
        link_mb_s: 1.0e6,
        tail_prob: 0.1,
        tail_min_ms: 300.0,
        tail_max_ms: 400.0,
    };
    let mut slow = Vec::new();
    let mut counters = Vec::new();
    let mut equal = true;
    for policy in [
        TailPolicy::None,
        TailPolicy::Retry {
            first_attempt: std::time::Duration::from_millis(20),
        },
        TailPolicy::Hedge { quantile: 0.95 },
    ] {
        let store = Arc::new(ModeledStore::new(Arc::clone(raw), fast_tail.clone(), 42));
        store.set_policy(policy);
        let results = futures::future::try_join_all((0..100u64).map(|idx| {
            let store = Arc::clone(&store);
            let big = big.clone();
            async move {
                let started = std::time::Instant::now();
                let got = store.get_range(&big, idx * 100..idx * 100 + 500).await?;
                Ok::<_, object_store::Error>((started.elapsed(), got, idx))
            }
        }))
        .await?;
        equal &= results.iter().all(|(_, got, idx)| {
            let at = usize::try_from(idx * 100).unwrap_or(0);
            got[..] == content[at..at + 500]
        });
        slow.push(results.iter().filter(|(elapsed, _, _)| elapsed.as_millis() >= 250).count());
        counters.push(store.stats.regions_snapshot());
    }
    println!(
        "  (check 13: slow requests none/retry/hedge {slow:?}; [slow draws, extra attempts, second wins] {:?})",
        counters.iter().map(|c| [c[5], c[6], c[7]]).collect::<Vec<_>>()
    );
    Ok(equal
        && counters[0][5] > 0
        && counters[0][6] == 0
        && counters[1][6] == counters[1][5]
        && counters[2][6] > 0
        && counters[2][7] > 0
        && slow[1] < slow[0]
        && slow[2] < slow[0])
}

fn seg_opts(reuse: bool, budget_bytes: u64, column_aware: bool, prefetch_open: bool) -> SegOptions {
    SegOptions {
        budget_bytes,
        reuse,
        prefetch_open,
        column_aware,
        bypass: true,
        neighbours: true,
        tails: true,
        bg_inflight: 8,
    }
}

/// Check 17 on the first file of `<data>/lineitem_engine`.
async fn seg_check(data: &FsPath, dir: &FsPath) -> Result<bool> {
    let raw: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(data)?);
    let (loc, size, content) = first_vortex_file(data)?;
    let at = |r: &std::ops::Range<u64>| -> Result<&[u8]> {
        Ok(&content[usize::try_from(r.start)?..usize::try_from(r.end)?])
    };
    let counted = Arc::new(ModeledStore::new(Arc::clone(&raw), Profile::by_name("none").context("profile none")?, 0));
    let remote = || Arc::clone(&counted) as Arc<dyn ObjectStore>;
    let sdir = dir.join("seg-cache");
    let unbounded = u64::MAX / 2;
    let disk = SegDisk::open(remote(), sdir.clone(), &seg_opts(false, unbounded, false, false)).await?;
    let st = SegStore(Arc::clone(&disk));
    let tier = SegDiskTier(Arc::clone(&disk));

    // Tails.
    let foot = size - 65_535..size;
    let first_read = st.get_range(&loc, foot.clone()).await?;
    let (g1, ..) = counted.stats.snapshot();
    let second_read = st.get_range(&loc, foot.clone()).await?;
    let (g2, ..) = counted.stats.snapshot();
    let tails = first_read[..] == *at(&foot)? && second_read[..] == *at(&foot)? && g2 == g1;

    // Neighbours: one read of the first 2 MiB; every whole segment inside it
    // becomes resident with its bytes and alignment.
    let map = disk.file_map(&loc, size).await.context("segment map")?;
    let head_range = 0..size.min(2 << 20);
    let ids = map.inside(&head_range);
    st.get_range(&loc, head_range.clone()).await?;
    wait_for(|| ids.iter().all(|id| disk.has_segment(loc.as_ref(), *id))).await;
    let mut neighbours = !ids.is_empty();
    for id in &ids {
        let s = &map.segs[*id as usize];
        let want = at(&s.range)?;
        neighbours &= matches!(tier.get("s3://t", loc.as_ref(), *id).await,
            Some((bytes, align)) if bytes[..] == *want && align == s.alignment.max(1));
    }

    // Restart: segments and tail served without a GET.
    drop((st, tier, map));
    drop(disk);
    let disk = SegDisk::open(remote(), sdir.clone(), &seg_opts(true, unbounded, false, false)).await?;
    let st = SegStore(Arc::clone(&disk));
    let tier = SegDiskTier(Arc::clone(&disk));
    let (g3, ..) = counted.stats.snapshot();
    let third_read = st.get_range(&loc, foot.clone()).await?;
    let map = disk.file_map(&loc, size).await.context("segment map after restart")?;
    let mut restart = third_read[..] == *at(&foot)?;
    for id in &ids {
        let want = at(&map.segs[*id as usize].range)?;
        restart &= matches!(tier.get("s3://t", loc.as_ref(), *id).await, Some((bytes, _)) if bytes[..] == *want);
    }
    let (g4, ..) = counted.stats.snapshot();
    restart &= g4 == g3;

    // A damaged entry (truncated) is a miss.
    let victim = *ids.first().context("no segment in the first 2 MiB")?;
    let entry = sdir.join("seg").join(seg_key(loc.as_ref(), victim));
    // (No entry to damage, when the neighbours rule did not write it: fail.)
    let damaged = match std::fs::metadata(&entry) {
        Ok(m) => {
            std::fs::OpenOptions::new().write(true).open(&entry)?.set_len(m.len() / 2)?;
            tier.get("s3://t", loc.as_ref(), victim).await.is_none()
        }
        Err(_) => false,
    };
    drop((st, tier, map));
    drop(disk);

    // Bypass: budget 8 MiB, so a query past 1 MiB admits nothing more.
    let disk = SegDisk::open(remote(), dir.join("seg-bypass"), &seg_opts(false, 8 << 20, false, false)).await?;
    let tier = SegDiskTier(Arc::clone(&disk));
    let map = disk.file_map(&loc, size).await.context("segment map (bypass)")?;
    let seg_len = |id: u32| map.segs[id as usize].range.end - map.segs[id as usize].range.start;
    // Segments of at most 512 KiB, so the first ones fit under 1 MiB.
    let by_len: Vec<u32> = (0..u32::try_from(map.segs.len())?)
        .filter(|id| (1..=512 * 1024).contains(&seg_len(*id)))
        .collect();
    disk.begin_query();
    let mut put_bytes = 0u64;
    let mut admitted_before = 0usize;
    let mut skipped_after = 0usize;
    let mut used = 0usize;
    for id in &by_len {
        if put_bytes > 2 << 20 {
            break;
        }
        used += 1;
        let s = &map.segs[*id as usize];
        tier.put("s3://t", loc.as_ref(), *id, bytes::Bytes::copy_from_slice(at(&s.range)?), s.alignment)
            .await;
        put_bytes += seg_len(*id);
        let resident = disk.has_segment(loc.as_ref(), *id);
        if put_bytes <= 1 << 20 {
            admitted_before += usize::from(resident);
        } else {
            skipped_after += usize::from(!resident);
        }
    }
    let skipped = disk.stats.admission_skipped.load(Ordering::Relaxed);
    disk.begin_query();
    let next = *by_len.get(used).context("segments")?;
    let s = &map.segs[next as usize];
    tier.put("s3://t", loc.as_ref(), next, bytes::Bytes::copy_from_slice(at(&s.range)?), s.alignment)
        .await;
    let bypass = put_bytes > 1 << 20
        && admitted_before > 0
        && skipped_after > 0
        && skipped > 0
        && disk.has_segment(loc.as_ref(), next);
    drop((tier, map));
    drop(disk);

    // Column-aware prefetch at open.
    let disk = SegDisk::open(remote(), dir.join("seg-columns"), &seg_opts(false, unbounded, true, true)).await?;
    disk.on_open(std::slice::from_ref(&loc));
    let mut map = None;
    for _ in 0..500 {
        map = disk.map(&loc);
        if map.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let map = map.context("segment map (column-aware)")?;
    let n_segs = u32::try_from(map.segs.len())?;
    let meta_ids: Vec<u32> = (0..n_segs).filter(|id| map.segs[*id as usize].column.is_none()).collect();
    wait_for(|| meta_ids.iter().all(|id| disk.has_segment(loc.as_ref(), *id))).await;
    // Time for an open-time prefetch that planned more than the metadata
    // (none here: every segment of this file sits under a column) to show.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let only_meta = (0..n_segs).all(|id| disk.has_segment(loc.as_ref(), id) == map.segs[id as usize].column.is_none());
    let prefetched_before = disk.stats.prefetch_bytes.load(Ordering::Relaxed);
    let col = map.columns.names.iter().position(|n| n == "l_quantity").unwrap_or(0);
    let first = (0..n_segs)
        .find(|id| map.segs[*id as usize].column == Some(col))
        .context("a segment of the column")?;
    let tier = SegDiskTier(Arc::clone(&disk));
    let s = &map.segs[first as usize];
    disk.begin_query();
    tier.put("s3://t", loc.as_ref(), first, bytes::Bytes::copy_from_slice(at(&s.range)?), s.alignment)
        .await;
    let wanted = |id: u32| map.segs[id as usize].column.is_none_or(|c| c == col);
    wait_for(|| (0..n_segs).filter(|id| wanted(*id)).all(|id| disk.has_segment(loc.as_ref(), id))).await;
    let prefetched_after = disk.stats.prefetch_bytes.load(Ordering::Relaxed);
    let column_aware = only_meta
        && prefetched_after > prefetched_before
        && (0..n_segs).all(|id| disk.has_segment(loc.as_ref(), id) == wanted(id));
    let mut col_bytes_equal = true;
    for id in (0..n_segs).filter(|id| map.segs[*id as usize].column == Some(col)).take(5) {
        let want = at(&map.segs[id as usize].range)?;
        col_bytes_equal &= matches!(tier.get("s3://t", loc.as_ref(), id).await, Some((bytes, _)) if bytes[..] == *want);
    }
    println!(
        "  (check 17: tails {tails} (GETs on the second footer read {}); neighbours {neighbours} ({} segments in the first 2 MiB); restart {restart} (GETs {}); damaged entry a miss {damaged}; bypass {bypass} (admitted before 1 MiB {admitted_before}, skipped after {skipped_after}); column-aware {column_aware} (metadata segments {}, column '{}', prefetched before the read {prefetched_before} B, after {prefetched_after} B); bytes equal {col_bytes_equal})",
        g2 - g1,
        ids.len(),
        g4 - g3,
        meta_ids.len(),
        map.columns.names[col],
    );
    Ok(tails && neighbours && restart && damaged && bypass && column_aware && col_bytes_equal)
}

/// Check 18: the first Vortex file under two names in memory.
async fn reprefetch_check(data: &FsPath) -> Result<bool> {
    let (_, size, content) = first_vortex_file(data)?;
    let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let files = [Path::from("t/a.vortex"), Path::from("t/b.vortex")];
    for f in &files {
        mem.put(f, PutPayload::from(content.clone())).await?;
    }
    let map = ColumnMap::read(&mem, &files[0], size).await?;
    let dir = std::env::temp_dir().join(format!("cache-bench-selftest-reprefetch-{}", std::process::id()));
    let d = DiskCache::open(
        Arc::clone(&mem),
        "s3://r",
        dir.clone(),
        &DiskCacheOptions {
            block: 64 * 1024,
            budget_bytes: 4 << 30,
            column_aware: true,
            ..opts(false)
        },
    )
    .await?;
    for f in &files {
        d.prefetch_at_open(f);
    }
    let meta: Vec<std::ops::Range<u64>> = map.other.iter().cloned().chain(std::iter::once(map.tail.clone())).collect();
    wait_for(|| files.iter().all(|f| meta.iter().all(|r| d.in_main_index(f, size, r)))).await;
    let col = map.names.iter().position(|n| n == "l_quantity").unwrap_or(0);
    let ranges = map.ranges[col].clone();
    let first = ranges.first().context("column ranges")?;
    let before = files.iter().all(|f| !ranges.iter().all(|r| d.in_main_index(f, size, r)));
    let st = CachedStore(Arc::clone(&d));
    let probe = first.start..first.end.min(first.start + 4096);
    let got = st.get_range(&files[0], probe.clone()).await?;
    let equal = got[..] == content[usize::try_from(probe.start)?..usize::try_from(probe.end)?];
    wait_for(|| files.iter().all(|f| ranges.iter().all(|r| d.in_main_index(f, size, r)))).await;
    let after: Vec<bool> = files.iter().map(|f| ranges.iter().all(|r| d.in_main_index(f, size, r))).collect();
    println!(
        "  (check 18: column '{}' ({} ranges) resident before the read in neither file {before}; after, per file {after:?}; bytes equal {equal})",
        map.names[col],
        ranges.len()
    );
    drop(st);
    drop(d);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(before && equal && after.iter().all(|a| *a))
}
